use std::collections::BTreeSet;
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crate::linux::amd64;
use crate::linux::reaper::Reaper;
use crate::linux::service::DOCKER_SOCKET;

use super::log;

pub(super) mod ctr;
pub(super) mod plan;
pub(super) mod purge;
pub(super) mod sync;

pub(super) use purge::clear_k8s_images;
pub(super) use sync::sync_moby_images;
use sync::sync_moby_images_inner;

pub(super) fn spawn_image_sync(reaper: Reaper, stop: Arc<AtomicBool>) {
    let _ = thread::Builder::new()
        .name("k8s-img-sync".into())
        .spawn(move || {
            run_image_sync_loop(&stop, Duration::from_secs(5), || {
                watch_docker_image_events(Path::new(DOCKER_SOCKET), &reaper, &stop)
            });
        });
}

pub(in super::super) fn run_image_sync_loop(
    stop: &AtomicBool,
    backoff: Duration,
    mut watch_once: impl FnMut() -> io::Result<()>,
) {
    while !stop.load(Ordering::Relaxed) {
        if let Err(e) = watch_once() {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            log(&format!("image sync watcher: {e}"));
        }
        if stop.load(Ordering::Relaxed) {
            return;
        }
        sleep_interruptible(stop, backoff);
    }
}

fn sleep_interruptible(stop: &AtomicBool, total: Duration) {
    let deadline = Instant::now() + total;
    while !stop.load(Ordering::Relaxed) {
        let Some(left) = deadline.checked_duration_since(Instant::now()) else {
            return;
        };
        if left.is_zero() {
            return;
        }
        thread::sleep(left.min(Duration::from_millis(250)));
    }
}

fn watch_docker_image_events(
    socket_path: &Path,
    reaper: &Reaper,
    stop: &AtomicBool,
) -> io::Result<()> {
    watch_docker_image_events_with(socket_path, stop, || {
        if let Err(e) = sync_moby_images_inner(reaper, Some(stop)) {
            log(&format!("background image sync: {e}"));
        }
    })
}

const MAX_EVENT_HEADER_BYTES: usize = 16 << 10;
const MAX_EVENT_HEADERS: usize = 128;
pub(in super::super) const MAX_EVENT_LINE_BYTES: usize = 256 << 10;
const MAX_COALESCED_EVENTS: usize = 256;

struct EventLineReader {
    stream: UnixStream,
    buf: Vec<u8>,
    eof: bool,
}

enum ReadLineStatus {
    Line(String),
    WouldBlock,
    EofOrStopped,
}

impl EventLineReader {
    fn new(stream: UnixStream) -> Self {
        Self {
            stream,
            buf: Vec::new(),
            eof: false,
        }
    }

    fn take_buffered_line(&mut self, max_bytes: usize) -> io::Result<Option<String>> {
        if let Some(pos) = self.buf.iter().position(|&b| b == b'\n') {
            if pos + 1 > max_bytes {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Docker /events line exceeded {max_bytes} bytes"),
                ));
            }
            let line = String::from_utf8_lossy(&self.buf[..pos + 1]).into_owned();
            self.buf.drain(..pos + 1);
            return Ok(Some(line));
        }
        if self.buf.len() >= max_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Docker /events line exceeded {max_bytes} bytes"),
            ));
        }
        if self.eof && !self.buf.is_empty() {
            let line = String::from_utf8_lossy(&self.buf).into_owned();
            self.buf.clear();
            return Ok(Some(line));
        }
        Ok(None)
    }

    fn read_line(
        &mut self,
        max_bytes: usize,
        stop: &AtomicBool,
        nonblock: bool,
    ) -> io::Result<ReadLineStatus> {
        let mut tmp = [0u8; 8192];
        loop {
            if stop.load(Ordering::Acquire) {
                return Ok(ReadLineStatus::EofOrStopped);
            }
            if let Some(line) = self.take_buffered_line(max_bytes)? {
                return Ok(ReadLineStatus::Line(line));
            }
            if self.eof {
                return Ok(ReadLineStatus::EofOrStopped);
            }
            let room = max_bytes.saturating_sub(self.buf.len()).min(tmp.len());
            let read_res = if nonblock {
                let rc = unsafe {
                    libc::recv(
                        self.stream.as_raw_fd(),
                        tmp.as_mut_ptr().cast(),
                        room,
                        libc::MSG_DONTWAIT,
                    )
                };
                if rc >= 0 {
                    Ok(rc as usize)
                } else {
                    Err(io::Error::last_os_error())
                }
            } else {
                self.stream.read(&mut tmp[..room])
            };
            match read_res {
                Ok(0) => {
                    self.eof = true;
                    if let Some(line) = self.take_buffered_line(max_bytes)? {
                        return Ok(ReadLineStatus::Line(line));
                    }
                    return Ok(ReadLineStatus::EofOrStopped);
                }
                Ok(n) => {
                    self.buf.extend_from_slice(&tmp[..n]);
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e)
                    if e.kind() == io::ErrorKind::WouldBlock
                        || e.kind() == io::ErrorKind::TimedOut =>
                {
                    if nonblock {
                        return Ok(ReadLineStatus::WouldBlock);
                    }
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
    }
}

pub(in super::super) fn watch_docker_image_events_with(
    socket_path: &Path,
    stop: &AtomicBool,
    mut on_sync: impl FnMut(),
) -> io::Result<()> {
    let mut stream = crate::unix_connect::connect_unix_until(
        socket_path,
        Instant::now() + Duration::from_secs(5),
    )?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    // HTTP/1.0 avoids chunked framing; Docker streams one JSON object per line.
    write!(
        stream,
        "GET /events?filters=%7B%22type%22%3A%5B%22image%22%5D%7D HTTP/1.0\r\nHost: docker\r\n\r\n"
    )?;
    stream.flush()?;
    let mut reader = EventLineReader::new(stream);
    // Read HTTP response status line and headers before running the initial
    // sync so we never sync against a failed subscription and never miss a
    // Docker change made while the sync runs.
    let mut saw_status = false;
    let mut header_count = 0usize;
    loop {
        match reader.read_line(MAX_EVENT_HEADER_BYTES, stop, false)? {
            ReadLineStatus::EofOrStopped => return Ok(()),
            ReadLineStatus::WouldBlock => continue,
            ReadLineStatus::Line(line) if !saw_status => {
                saw_status = true;
                if line.split_whitespace().nth(1) != Some("200") {
                    return Err(io::Error::other(format!(
                        "unexpected Docker /events status: {}",
                        line.trim()
                    )));
                }
            }
            ReadLineStatus::Line(line) if line == "\r\n" || line == "\n" => break,
            ReadLineStatus::Line(_) => {
                header_count += 1;
                if header_count > MAX_EVENT_HEADERS {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "too many Docker /events response headers",
                    ));
                }
            }
        }
    }
    if stop.load(Ordering::Relaxed) {
        return Ok(());
    }
    // Subscribed: run the initial / post-reconnect sync now. Changes made
    // while this sync runs buffer as events on this stream.
    on_sync();
    loop {
        match reader.read_line(MAX_EVENT_LINE_BYTES, stop, false)? {
            ReadLineStatus::EofOrStopped => return Ok(()),
            ReadLineStatus::WouldBlock => continue,
            ReadLineStatus::Line(line) => {
                if !is_docker_image_sync_event(&line) {
                    continue;
                }
                let mut drained = 0usize;
                let mut eof_after_sync = false;
                while drained < MAX_COALESCED_EVENTS {
                    match reader.read_line(MAX_EVENT_LINE_BYTES, stop, true)? {
                        ReadLineStatus::Line(next_line) => {
                            let _ = is_docker_image_sync_event(&next_line);
                            drained += 1;
                        }
                        ReadLineStatus::WouldBlock => break,
                        ReadLineStatus::EofOrStopped => {
                            eof_after_sync = true;
                            break;
                        }
                    }
                }
                on_sync();
                if eof_after_sync {
                    return Ok(());
                }
            }
        }
    }
}

fn is_docker_image_sync_event(line: &str) -> bool {
    if line.trim().is_empty() {
        return false;
    }
    let v = match serde_json::from_str::<serde_json::Value>(line) {
        Ok(v) => v,
        Err(e) => {
            log(&format!("malformed Docker event JSON: {e}"));
            return false;
        }
    };
    let action = v
        .get("Action")
        .or_else(|| v.get("status"))
        .and_then(|a| a.as_str())
        .unwrap_or("");
    matches!(action, "tag" | "pull" | "load" | "import" | "commit")
}

/// Label recording which `moby` image a re-platformed `k8s.io` copy was made
/// from, since the copy's own digest differs (see [`crate::oci_rewrite`]).
pub(super) const SOURCE_DIGEST_LABEL: &str = "io.katamaran.k8s.source-digest";

/// The guest's platform architecture, the only one containerd's CRI accepts.
pub(super) const NATIVE_ARCH: &str = "arm64";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EmulationMode {
    Enabled,
    Disabled,
    Unknown,
}

pub(super) const MAX_SYNC_RETRIES: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum SyncNoticeKind {
    SkipDigestAmd64,
    KeepMirrorEmulationOff,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct SyncNotice {
    pub(super) kind: SyncNoticeKind,
    pub(super) name: String,
    pub(super) digest: String,
}

/// Deduplicates non-failure informational sync logs (`SkipDigestAmd64`,
/// `KeepMirrorEmulationOff`) to once per `(kind, image, digest)` while active.
pub(in super::super) struct SyncLogState {
    logged: BTreeSet<SyncNotice>,
}

impl SyncLogState {
    pub(in super::super) const fn new() -> Self {
        Self {
            logged: BTreeSet::new(),
        }
    }

    pub(super) fn should_log(&mut self, notice: SyncNotice) -> bool {
        self.logged.insert(notice)
    }

    pub(super) fn retain_active(&mut self, active: &BTreeSet<SyncNotice>) {
        self.logged.retain(|n| active.contains(n));
    }
}

pub(super) fn current_emulation_mode(logged_unknown: &mut Vec<String>) -> EmulationMode {
    match amd64::status() {
        amd64::EmulationStatus::Enabled => EmulationMode::Enabled,
        amd64::EmulationStatus::Disabled => EmulationMode::Disabled,
        amd64::EmulationStatus::Unknown(e) => {
            // Not a sync failure by itself: native images still mirror
            // normally, while amd64 tags are held back and reported per image.
            let msg = format!("amd64 emulation state unknown ({e}); not rewriting amd64 images");
            if !logged_unknown.contains(&msg) {
                log(&msg);
                logged_unknown.push(msg);
            }
            EmulationMode::Unknown
        }
    }
}
