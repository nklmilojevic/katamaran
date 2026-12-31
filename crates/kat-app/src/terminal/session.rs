use crate::client::{docker_json, segment};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::{mpsc, watch},
    time::timeout,
};

pub type Size = (u16, u16);
pub enum Event {
    Ready,
    Output(Vec<u8>),
    Closed(String),
}

static WORKERS: AtomicUsize = AtomicUsize::new(0);

struct Worker;

impl Worker {
    fn reserve() -> Result<Self> {
        let active = WORKERS.fetch_add(1, Ordering::AcqRel);
        let worker = Self;
        ensure!(active < 32, "Too many Docker sessions are still closing");
        Ok(worker)
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        WORKERS.fetch_sub(1, Ordering::Release);
    }
}

pub fn idle() -> bool {
    WORKERS.load(Ordering::Acquire) == 0
}

pub struct Session {
    input: mpsc::Sender<Vec<u8>>,
    size: watch::Sender<Size>,
    pub events: mpsc::Receiver<Event>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.events.close();
    }
}

impl Session {
    pub fn start(socket: PathBuf, container: String, token: String, initial: Size) -> Result<Self> {
        let worker = Worker::reserve()?;
        let (input, keys) = mpsc::channel(64);
        let (size, grid) = watch::channel(initial);
        let (output, events) = mpsc::channel(64);
        std::thread::Builder::new()
            .name("docker-exec".into())
            .spawn(move || {
                let _worker = worker;
                let shell = Shell {
                    socket,
                    container,
                    token,
                    output,
                };
                let result = shell.run(keys, grid);
                let message = match result {
                    Ok(Some(code)) => format!("Session ended (exit code {code})."),
                    Ok(None) => "Session ended.".into(),
                    Err(e) => format!("Could not open a shell: {e}"),
                };
                let _ = shell.output.blocking_send(Event::Closed(message));
            })?;
        Ok(Self {
            input,
            size,
            events,
        })
    }

    pub fn send(&self, bytes: Vec<u8>) -> bool {
        bytes.is_empty() || (bytes.len() <= 1024 * 1024 && self.input.try_send(bytes).is_ok())
    }

    pub fn resize(&self, size: Size) {
        self.size.send_if_modified(|v| {
            let changed = *v != size;
            *v = size;
            changed
        });
    }
}

struct Shell {
    socket: PathBuf,
    container: String,
    token: String,
    output: mpsc::Sender<Event>,
}

fn exec_id(body: &Value) -> Result<String> {
    let id = body["Id"].as_str().context("Missing Docker exec ID")?;
    ensure!(!id.contains(['/', '\\']), "Invalid Docker exec ID");
    segment(id)
}

fn create_body(token: &str, (cols, rows): Size) -> Value {
    json!({
        "AttachStdin":true, "AttachStdout":true, "AttachStderr":true, "Tty":true,
        "Cmd":["sh","-c","command -v bash >/dev/null 2>&1 && exec bash || exec sh"],
        "Env":["TERM=xterm-256color","COLORTERM=truecolor",token],
        "ConsoleSize":[rows.max(1),cols.max(1)]
    })
}

impl Shell {
    fn create(&self, body: Value) -> Result<String> {
        let path = format!("/containers/{}/exec", segment(&self.container)?);
        exec_id(&docker_json(&self.socket, "POST", &path, Some(body))?)
    }

    fn run(
        &self,
        keys: mpsc::Receiver<Vec<u8>>,
        mut grid: watch::Receiver<Size>,
    ) -> Result<Option<i64>> {
        let initial = *grid.borrow_and_update();
        let id = self.create(create_body(&self.token, initial))?;
        if self.output.is_closed() {
            return Ok(None);
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let result = runtime.block_on(self.stream(&id, initial, keys, grid));
        runtime.shutdown_background();
        if self.output.is_closed() || result.is_err() {
            let _ = self.hang_up();
        }
        result?;
        let path = format!("/exec/{id}/json");
        for _ in 0..10 {
            if self.output.is_closed() {
                break;
            }
            let Ok(info) = docker_json(&self.socket, "GET", &path, None) else {
                break;
            };
            if info["Running"] != true {
                return Ok(info["ExitCode"].as_i64());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        Ok(None)
    }

    fn hang_up(&self) -> Result<()> {
        let script = r#"for p in /proc/[0-9]*; do tr '\0' '\n' < "$p/environ" 2>/dev/null | grep -Fqx -- "$1" && kill -HUP "${p#/proc/}"; done"#;
        let id = self.create(json!({"Cmd":["sh","-c",script,"sh",self.token],"Tty":false}))?;
        docker_json(
            &self.socket,
            "POST",
            &format!("/exec/{id}/start"),
            Some(json!({"Detach":true,"Tty":false})),
        )?;
        Ok(())
    }

    async fn stream(
        &self,
        id: &str,
        initial: Size,
        mut keys: mpsc::Receiver<Vec<u8>>,
        mut grid: watch::Receiver<Size>,
    ) -> Result<()> {
        let (mut socket, rest) = tokio::select! {
            result = timeout(Duration::from_secs(15), upgrade(&self.socket,id,initial))=> result??,
            _ = self.output.closed()=>return Ok(()),
        };
        self.output.send(Event::Ready).await?;
        if !rest.is_empty() {
            self.output.send(Event::Output(rest)).await?;
        }
        let (mut reader, mut writer) = socket.split();
        let receive = async {
            let mut buffer = [0u8; 16384];
            loop {
                let len = reader.read(&mut buffer).await?;
                if len == 0 {
                    return Ok(());
                }
                self.output
                    .send(Event::Output(buffer[..len].to_vec()))
                    .await?;
            }
        };
        let send = async {
            while let Some(bytes) = keys.recv().await {
                timeout(Duration::from_secs(5), writer.write_all(&bytes)).await??;
            }
            Ok(())
        };
        let resize = async {
            while grid.changed().await.is_ok() {
                tokio::time::sleep(Duration::from_millis(80)).await;
                let (w, h) = *grid.borrow_and_update();
                let path = format!("/exec/{id}/resize?h={h}&w={w}");
                let socket = self.socket.clone();
                let _ =
                    tokio::task::spawn_blocking(move || docker_json(&socket, "POST", &path, None))
                        .await;
            }
            Ok(())
        };
        tokio::select! {
            result = receive => result,
            result = send => result,
            result = resize => result,
            _ = self.output.closed() => Ok(()),
        }
    }
}

async fn upgrade(socket: &Path, id: &str, (cols, rows): Size) -> Result<(UnixStream, Vec<u8>)> {
    let mut stream = UnixStream::connect(socket).await?;
    let body =
        json!({"Detach":false,"Tty":true,"ConsoleSize":[rows.max(1),cols.max(1)]}).to_string();
    let request = format!(
        "POST /exec/{id}/start HTTP/1.1\r\nHost: docker\r\nConnection: Upgrade\r\nUpgrade: tcp\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await?;
    let mut buffer = vec![0; 65536];
    let mut end = 0;
    loop {
        ensure!(end < buffer.len(), "Docker response headers too large");
        let count = stream.read(&mut buffer[end..]).await?;
        ensure!(count > 0, "Incomplete Docker upgrade");
        let start = end.saturating_sub(3);
        end += count;
        if !buffer[start..end].windows(4).any(|s| s == b"\r\n\r\n") {
            continue;
        }
        let mut headers = [httparse::EMPTY_HEADER; 128];
        let mut head = httparse::Response::new(&mut headers);
        let httparse::Status::Complete(offset) = head.parse(&buffer[..end])? else {
            bail!("Incomplete Docker headers")
        };
        ensure!(
            head.code == Some(101),
            "Docker refused shell upgrade (HTTP {})",
            head.code.unwrap_or_default()
        );
        let has_token = |name: &str, expected: &[u8]| {
            head.headers.iter().any(|header| {
                header.name.eq_ignore_ascii_case(name)
                    && header
                        .value
                        .split(|b| *b == b',')
                        .any(|token| token.trim_ascii().eq_ignore_ascii_case(expected))
            })
        };
        ensure!(
            has_token("Connection", b"upgrade") && has_token("Upgrade", b"tcp"),
            "Incomplete Docker upgrade handshake"
        );
        return Ok((stream, buffer[offset..end].to_vec()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::UnixListener;

    #[test]
    fn create_uses_row_first_dimensions_and_session_marker() {
        let body = create_body("KATAMARAN_SESSION=test", (72, 0));
        assert_eq!(body["ConsoleSize"], json!([1, 72]));
        assert_eq!(body["Env"][2], "KATAMARAN_SESSION=test");
        assert_eq!(body["AttachStdin"], true);
        for id in ["", ".", "..", "a/b", "a\\b", "bad\r\nHeader"] {
            assert!(exec_id(&json!({"Id":id})).is_err());
        }
    }

    #[tokio::test]
    async fn only_upgraded_stream_delivers_initial_bytes() -> Result<()> {
        for status in [101, 200, 403] {
            let temp = tempfile::tempdir()?;
            let path = temp.path().join("exec.sock");
            let listener = UnixListener::bind(&path)?;
            let server = async {
                let (mut socket, _) = listener.accept().await?;
                let mut request = [0u8; 1024];
                let n = socket.read(&mut request).await?;
                assert!(request[..n].starts_with(b"POST /exec/test/start "));
                socket
                    .write_all(
                        format!("HTTP/1.1 {status} Test\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\nhello").as_bytes(),
                    )
                    .await
            };
            let (result, server) = tokio::join!(upgrade(&path, "test", (80, 24)), server);
            std::fs::remove_file(&path)?;
            server?;
            if status == 101 {
                let (mut socket, mut bytes) = result?;
                socket.read_to_end(&mut bytes).await?;
                assert_eq!(bytes, b"hello");
            } else {
                assert!(result.is_err());
            }
        }
        Ok(())
    }
    async fn accept(listener: &UnixListener, expected: &str, response: &str) -> Result<UnixStream> {
        let (mut stream, _) = listener.accept().await?;
        let mut buffer = [0u8; 4096];
        let mut end = 0;
        loop {
            let count = stream.read(&mut buffer[end..]).await?;
            ensure!(count > 0, "Truncated request");
            end += count;
            let mut headers = [httparse::EMPTY_HEADER; 32];
            let mut request = httparse::Request::new(&mut headers);
            if let httparse::Status::Complete(offset) = request.parse(&buffer[..end])? {
                assert_eq!(request.path, Some(expected));
                let len = request
                    .headers
                    .iter()
                    .find(|h| h.name.eq_ignore_ascii_case("content-length"))
                    .map(|h| {
                        std::str::from_utf8(h.value)
                            .unwrap()
                            .parse::<usize>()
                            .unwrap()
                    })
                    .unwrap_or_default();
                if end >= offset + len {
                    break;
                }
            }
        }
        stream.write_all(response.as_bytes()).await?;
        Ok(stream)
    }

    const CREATED: &str = "HTTP/1.1 201 Created\r\nConnection: close\r\n\r\n{\"Id\":\"exec\"}";
    const READY: &str =
        "HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: tcp\r\n\r\n$";
    const OK: &str = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
    const EXIT: &str =
        "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{\"Running\":false,\"ExitCode\":42}";

    async fn attached(path: PathBuf) -> Result<(Session, UnixListener, UnixStream)> {
        let listener = UnixListener::bind(&path)?;
        let mut session = Session::start(
            path,
            "container".into(),
            "KATAMARAN_SESSION=test".into(),
            (80, 24),
        )?;
        accept(&listener, "/containers/container/exec", CREATED).await?;
        let socket = accept(&listener, "/exec/exec/start", READY).await?;
        assert!(matches!(session.events.recv().await, Some(Event::Ready)));
        assert!(matches!(session.events.recv().await,Some(Event::Output(bytes)) if bytes==b"$"));
        Ok((session, listener, socket))
    }

    #[tokio::test]
    async fn interactive_session_resizes_and_reports_exit_code() -> Result<()> {
        let temp = tempfile::tempdir()?;
        timeout(Duration::from_secs(5), async {
            let (mut session, listener, mut socket) =
                attached(temp.path().join("exec.sock")).await?;
            assert!(session.send(b"echo ok\r".to_vec()));
            let mut typed = [0u8; 8];
            socket.read_exact(&mut typed).await?;
            assert_eq!(&typed, b"echo ok\r");
            session.resize((100, 40));
            accept(&listener, "/exec/exec/resize?h=40&w=100", OK).await?;
            drop(socket);
            accept(&listener, "/exec/exec/json", EXIT).await?;
            let end = session.events.recv().await;
            assert!(matches!(end,Some(Event::Closed(message)) if message.contains("exit code 42")));
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn closing_an_attached_terminal_hangs_up_the_shell() -> Result<()> {
        let temp = tempfile::tempdir()?;
        timeout(Duration::from_secs(5), async {
            let (session, listener, mut socket) = attached(temp.path().join("exec.sock")).await?;
            drop(session);
            let mut buffer = [0u8; 8];
            assert_eq!(socket.read(&mut buffer).await?, 0);
            accept(&listener, "/containers/container/exec", CREATED).await?;
            accept(&listener, "/exec/exec/start", OK).await?;
            Ok(())
        })
        .await?
    }
}
