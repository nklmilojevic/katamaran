use super::{component, docker_path, http::BODY_LIMIT};
use crate::daemon::rpc_async;
use anyhow::{Context, Result, ensure};
use reqwest::{Client, redirect::Policy};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};
use tokio::sync::{mpsc, watch};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Source {
    System(String),
    Container(String),
}

pub enum Update {
    Clear,
    End,
    Append(Vec<u8>),
}

type Sink = mpsc::Sender<Update>;
type Selection = Option<(Source, Sink)>;

pub struct Worker(watch::Sender<Selection>);

impl Worker {
    pub fn start() -> Result<Self> {
        let (tx, rx) = watch::channel(None);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        std::thread::Builder::new()
            .name("kat-logs".into())
            .spawn(move || runtime.block_on(run(rx)))?;
        Ok(Self(tx))
    }

    pub fn select(&self, source: Source) -> mpsc::Receiver<Update> {
        let (sink, rx) = mpsc::channel(32);
        self.0.send_replace(Some((source, sink)));
        rx
    }

    pub fn stop(&self) {
        self.0.send_replace(None);
    }
}

async fn run(mut next: watch::Receiver<Selection>) {
    loop {
        let selection = next.borrow_and_update().clone();
        if let Some((source, sink)) = selection {
            tokio::select! {
                biased;
                changed = next.changed() => {
                    if changed.is_err() { return; }
                    continue;
                },
                _ = follow(source,&sink) => (),
            }
        }
        if next.changed().await.is_err() {
            return;
        }
    }
}

async fn follow(source: Source, sink: &Sink) {
    loop {
        let result = match &source {
            Source::System(id) => system(id, sink).await,
            Source::Container(id) => container(id, sink).await,
        };
        match result {
            Ok(()) => {
                let _ = sink.send(Update::End).await;
                return;
            }
            Err(e) => {
                let _ = sink
                    .send(Update::Append(format!("\n{e:#}\n").into_bytes()))
                    .await;
                tokio::time::sleep(Duration::from_secs(3)).await;
                let _ = sink.send(Update::Clear).await;
            }
        }
    }
}

fn params(id: &str, offset: Option<u64>) -> Value {
    match offset {
        None => json!({"source":id,"lines":1000,"follow":false}),
        Some(offset) => json!({"source":id,"offset":offset,"follow":false}),
    }
}

async fn system(id: &str, sink: &Sink) -> Result<()> {
    let mut offset = None;
    loop {
        let result = rpc_async("logs", params(id, offset), 3).await?;
        let next = result["offset"].as_u64().context("Missing log offset")?;
        let data = result["data"].as_str().context("Missing log data")?;
        append_system(sink, offset, next, data).await?;
        offset = Some(next);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn append_system(sink: &Sink, offset: Option<u64>, next: u64, data: &str) -> Result<()> {
    if let Some(old) = offset {
        if old > next {
            sink.send(Update::Clear).await?;
        } else if next - old > kat_proto::MAX_DAEMON_LOG_CHUNK.min(data.len() as u64) {
            send(sink, b"\n[Some log output was skipped]\n").await?;
        }
    }
    send(sink, data.as_bytes()).await
}

async fn container(id: &str, sink: &Sink) -> Result<()> {
    let id = component(id)?;
    let socket = docker_path(&rpc_async("status", json!({}), 3).await?)?;
    stream(&socket, &id, sink).await
}

async fn stream(socket: &Path, id: &str, sink: &Sink) -> Result<()> {
    ensure!(socket.is_absolute(), "Invalid Docker socket path");
    let path = format!("http://docker/containers/{id}");
    let client = Client::builder()
        .unix_socket(socket.to_owned())
        .no_proxy()
        .redirect(Policy::none())
        .connect_timeout(Duration::from_secs(3))
        .build()?;
    let mut inspect = client
        .get(format!("{path}/json"))
        .timeout(Duration::from_secs(15))
        .send()
        .await?;
    ensure!(
        inspect.status().is_success(),
        "Docker inspect returned {}",
        inspect.status()
    );
    let mut body = Vec::new();
    while let Some(chunk) = inspect.chunk().await? {
        ensure!(
            chunk.len() <= BODY_LIMIT as usize - body.len(),
            "Response too large"
        );
        body.extend_from_slice(&chunk);
    }
    let tty = serde_json::from_slice::<Value>(&body)?["Config"]["Tty"]
        .as_bool()
        .context("Missing Docker TTY mode")?;
    drop(body);
    let mut response = tokio::time::timeout(
        Duration::from_secs(15),
        client
            .get(format!("{path}/logs?follow=1&stdout=1&stderr=1&tail=2000"))
            .send(),
    )
    .await??;
    ensure!(
        response.status().is_success(),
        "Docker logs returned {}",
        response.status()
    );
    let mut frames = Frames::default();
    while let Some(chunk) = response.chunk().await? {
        for input in chunk.chunks(CHUNK) {
            if tty {
                send(sink, input).await?;
            } else {
                let bytes = frames.decode(input)?;
                send(sink, &bytes).await?;
            }
        }
    }
    frames.finish()
}

const CHUNK: usize = 32 * 1024;

async fn send(sink: &Sink, data: &[u8]) -> Result<()> {
    for chunk in data.chunks(CHUNK) {
        sink.send(Update::Append(chunk.to_vec())).await?;
    }
    Ok(())
}

#[derive(Default)]
struct Frames {
    header: [u8; 8],
    filled: usize,
    remaining: usize,
}

impl Frames {
    fn decode(&mut self, mut input: &[u8]) -> Result<Vec<u8>> {
        let mut output = Vec::with_capacity(input.len());
        while !input.is_empty() {
            if self.remaining > 0 {
                let n = self.remaining.min(input.len());
                output.extend_from_slice(&input[..n]);
                self.remaining -= n;
                input = &input[n..];
                continue;
            }
            let n = (8 - self.filled).min(input.len());
            self.header[self.filled..self.filled + n].copy_from_slice(&input[..n]);
            self.filled += n;
            input = &input[n..];
            if self.filled == 8 {
                ensure!(
                    self.header[0] <= 3 && self.header[1..4] == [0; 3],
                    "Invalid Docker stream header"
                );
                self.remaining = u32::from_be_bytes(self.header[4..].try_into()?) as usize;
                ensure!(
                    self.remaining <= BODY_LIMIT as usize,
                    "Oversized Docker stream frame"
                );
                self.filled = 0;
            }
        }
        Ok(output)
    }

    fn finish(&self) -> Result<()> {
        ensure!(
            self.remaining == 0 && self.filled == 0,
            "Incomplete Docker log frame"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::UnixListener,
    };

    #[test]
    fn system_logs_only_tail_the_selected_source_once() {
        assert_eq!(
            params("daemon", None),
            json!({"source":"daemon","lines":1000,"follow":false})
        );
        assert_eq!(
            params("vm", Some(0)),
            json!({"source":"vm","offset":0,"follow":false})
        );
        assert_eq!(
            params("vm", Some(12345)),
            json!({"source":"vm","offset":12345,"follow":false})
        );
    }

    #[tokio::test]
    async fn system_log_gaps_are_marked_and_rotation_resets_the_view() -> Result<()> {
        let (sink, mut rx) = mpsc::channel(8);
        append_system(&sink, None, 500, "tail").await?;
        append_system(&sink, Some(500), 501, "a").await?;
        append_system(&sink, Some(501), 700_000, "b").await?;
        append_system(&sink, Some(700_000), 1, "c").await?;
        for expected in ["tail", "a", "\n[Some log output was skipped]\n", "b"] {
            assert!(
                matches!(rx.try_recv()?, Update::Append(bytes) if bytes == expected.as_bytes())
            );
        }
        assert!(matches!(rx.try_recv()?, Update::Clear));
        assert!(matches!(rx.try_recv()?, Update::Append(bytes) if bytes == b"c"));
        Ok(())
    }

    #[tokio::test]
    async fn lossy_utf8_cannot_mask_a_gap_in_raw_offsets() -> Result<()> {
        let (sink, mut rx) = mpsc::channel(32);
        let limit = kat_proto::MAX_DAEMON_LOG_CHUNK;
        let mut bytes = vec![b'x'; limit as usize];
        bytes[0] = 0xa9;
        let data = String::from_utf8_lossy(&bytes);
        assert!(data.len() as u64 > limit + 1);
        append_system(&sink, Some(0), limit + 1, &data).await?;
        assert!(
            matches!(rx.try_recv()?, Update::Append(bytes) if bytes.starts_with(b"\n[Some log output"))
        );
        Ok(())
    }

    #[tokio::test]
    async fn replacement_and_stop_cancel_the_previous_source() -> Result<()> {
        let worker = Worker::start()?;
        let mut first = worker.select(Source::Container("..".into()));
        let limit = Duration::from_secs(2);
        assert!(matches!(
            tokio::time::timeout(limit, first.recv()).await?,
            Some(Update::Append(_))
        ));
        let mut second = worker.select(Source::Container(".".into()));
        assert!(tokio::time::timeout(limit, first.recv()).await?.is_none());
        assert!(matches!(
            tokio::time::timeout(limit, second.recv()).await?,
            Some(Update::Append(_))
        ));
        worker.stop();
        assert!(tokio::time::timeout(limit, second.recv()).await?.is_none());
        Ok(())
    }

    #[test]
    fn stream_frames_are_checked_across_arbitrary_boundaries() -> Result<()> {
        let bytes = b"\x01\0\0\0\0\0\0\x03out\x02\0\0\0\0\0\0\x03err";
        for split in 0..=bytes.len() {
            let mut frames = Frames::default();
            let mut decoded = frames.decode(&bytes[..split])?;
            assert_eq!(frames.finish().is_ok(), matches!(split, 0 | 11 | 22));
            decoded.extend(frames.decode(&bytes[split..])?);
            assert_eq!(decoded, b"outerr");
            frames.finish()?;
        }
        for bad in [b"\x01\0\0\0\xff\xff\xff\xff", b"\x01\x01\0\0\0\0\0\0"] {
            assert!(Frames::default().decode(bad).is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn follows_bursts_beyond_the_snapshot_cap_without_buffering_the_body() -> Result<()> {
        let dir = tempfile::tempdir_in("/tmp")?;
        let socket = dir.path().join("logs.sock");
        let listener = UnixListener::bind(&socket)?;
        let (sink, mut rx) = mpsc::channel(2);
        let server = async {
            for path in ["json", "logs?follow=1&stdout=1&stderr=1&tail=2000"] {
                let (conn, _) = listener.accept().await?;
                let mut reader = BufReader::new(conn);
                let mut line = String::new();
                reader.read_line(&mut line).await?;
                assert_eq!(line, format!("GET /containers/a%3Ab/{path} HTTP/1.1\r\n"));
                loop {
                    line.clear();
                    ensure!(reader.read_line(&mut line).await? > 0, "early EOF");
                    if line == "\r\n" {
                        break;
                    }
                }
                let mut conn = reader.into_inner();
                conn.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n")
                    .await?;
                if path == "json" {
                    conn.write_all(br#"{"Config":{"Tty":false}}"#).await?;
                } else {
                    let mut frame = vec![b'x'; 8 + 9216];
                    frame[..8].copy_from_slice(b"\x01\0\0\0\0\0\x24\0");
                    frame[8 + 9215] = b'\n';
                    for _ in 0..2001 {
                        conn.write_all(&frame).await?;
                    }
                }
            }
            Ok::<_, anyhow::Error>(())
        };
        let client = async move { stream(&socket, &component("a:b")?, &sink).await };
        let drain = async {
            let mut total = 0;
            let mut lines = 0;
            while let Some(Update::Append(bytes)) = rx.recv().await {
                assert!(bytes.len() <= CHUNK);
                total += bytes.len();
                lines += bytes.iter().filter(|b| **b == b'\n').count();
            }
            assert_eq!(total, 2001 * 9216);
            assert_eq!(lines, 2001);
            Ok::<_, anyhow::Error>(())
        };
        tokio::time::timeout(Duration::from_secs(15), async {
            tokio::try_join!(server, client, drain)
        })
        .await??;
        Ok(())
    }
}
