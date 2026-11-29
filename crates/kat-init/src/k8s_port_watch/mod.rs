//! List-then-watch client for Kubernetes Services over the guest's root-only
//! `kubectl proxy` Unix socket.
//!
//! Replaces the old 2-second `k3s kubectl get svc -A` subprocess poll loop:
//! LISTs `/api/v1/services` once to obtain the initial `NodePort`/`LoadBalancer`
//! TCP port set and `resourceVersion`, then streams
//! `/api/v1/services?watch=1&allowWatchBookmarks=true&resourceVersion=<rv>&timeoutSeconds=<N>`
//! and updates forwarded ports incrementally on `ADDED`/`MODIFIED`/`DELETED`.
//!
//! All framing, headers, chunks, and NDJSON lines are strictly bounded and
//! panic-free (`kat-init` runs as PID 1 with `panic = "abort"`).

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crate::unix_connect::connect_unix_until;

mod http;
#[cfg(test)]
mod tests;

use http::{BodyReader, ReadStep, ResponseHead, read_response_head, read_some};

const MAX_LIST_BODY_BYTES: usize = 16 << 20;
const MAX_WATCH_LINE_BYTES: usize = 4 << 20;
const READ_BUF_BYTES: usize = 16 << 10;

/// Timing and retry configuration for [`run_service_port_watch_loop`].
#[derive(Debug, Clone)]
pub struct WatchConfig {
    pub connect_timeout: Duration,
    pub list_timeout: Duration,
    /// Socket `SO_RCVTIMEO` slice used so `stop` is checked promptly even on an
    /// idle watch stream.
    pub poll_interval: Duration,
    /// Server-side `timeoutSeconds` query parameter on watch requests.
    pub watch_timeout_secs: u64,
    /// Client-side idle watchdog slightly above `watch_timeout_secs` to recover
    /// from a silently stalled proxy socket.
    pub watch_read_timeout: Duration,
    /// Minimum lifetime for a 0-event clean watch EOF to be treated as normal.
    pub min_clean_watch_duration: Duration,
    pub base_backoff: Duration,
    pub max_backoff: Duration,
    /// Fallback re-LIST interval if the API response omits `resourceVersion`.
    pub fallback_relist_interval: Duration,
}

impl Default for WatchConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(5),
            list_timeout: Duration::from_secs(15),
            poll_interval: Duration::from_millis(250),
            watch_timeout_secs: 300,
            watch_read_timeout: Duration::from_secs(330),
            min_clean_watch_duration: Duration::from_secs(1),
            base_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_secs(5),
            fallback_relist_interval: Duration::from_secs(2),
        }
    }
}

/// Continuously maintains the set of forwarded Kubernetes `NodePort` /
/// `LoadBalancer` TCP ports by running list-then-watch against `socket_path`
/// until `stop` becomes true.
pub fn run_service_port_watch_loop(
    socket_path: &Path,
    internal_ports: &[u16],
    stop: &AtomicBool,
    config: &WatchConfig,
    mut on_ports: impl FnMut(BTreeSet<u16>),
    mut on_log: impl FnMut(&str),
) {
    let mut table = ServicePortTable::new();
    let mut rv: Option<String> = None;
    let mut list_failures: u32 = 0;
    let mut watch_failures: u32 = 0;

    while !stop.load(Ordering::Acquire) {
        if rv.is_none() {
            match list_services(
                socket_path,
                internal_ports,
                stop,
                config,
                &mut table,
                &mut on_ports,
            ) {
                ListOutcome::Stopped => return,
                ListOutcome::Ok(Some(new_rv)) => {
                    list_failures = 0;
                    rv = Some(new_rv);
                }
                ListOutcome::Ok(None) => {
                    list_failures = 0;
                    sleep_interruptible(stop, config.fallback_relist_interval);
                }
                ListOutcome::Err(e) => {
                    list_failures = list_failures.saturating_add(1);
                    // `spawn_api_proxy` starts concurrently with this watcher, so
                    // avoid noisy startup logs for the first couple of ENOENT/
                    // ECONNREFUSED attempts while `kubectl proxy` binds its socket.
                    let startup_transient = list_failures <= 4
                        && matches!(
                            e.kind(),
                            io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                        );
                    if !startup_transient && !stop.load(Ordering::Acquire) {
                        on_log(&format!("service port list: {e}"));
                    }
                    sleep_interruptible(stop, compute_backoff(config, list_failures));
                }
            }
            continue;
        }

        let Some(cur_rv) = rv.clone() else {
            continue;
        };
        match watch_services(
            socket_path,
            &cur_rv,
            internal_ports,
            stop,
            config,
            &mut table,
            &mut watch_failures,
            &mut on_ports,
        ) {
            WatchOutcome::Stopped => return,
            WatchOutcome::CleanEof {
                next_rv,
                saw_event,
                elapsed,
            } => {
                if (saw_event || elapsed >= config.min_clean_watch_duration) && !next_rv.is_empty()
                {
                    watch_failures = 0;
                    rv = Some(next_rv);
                } else {
                    rv = None;
                    watch_failures = watch_failures.saturating_add(1);
                    sleep_interruptible(stop, compute_backoff(config, watch_failures));
                }
            }
            WatchOutcome::Expired => {
                rv = None;
                watch_failures = watch_failures.saturating_add(1);
                if watch_failures > 1 {
                    sleep_interruptible(stop, compute_backoff(config, watch_failures - 1));
                }
            }
            WatchOutcome::Err(msg) => {
                rv = None;
                watch_failures = watch_failures.saturating_add(1);
                if !stop.load(Ordering::Acquire) {
                    on_log(&format!("service port watch: {msg}"));
                }
                sleep_interruptible(stop, compute_backoff(config, watch_failures));
            }
        }
    }
}

fn compute_backoff(config: &WatchConfig, failures: u32) -> Duration {
    let shift = failures.saturating_sub(1).min(10);
    let factor = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    config
        .base_backoff
        .saturating_mul(factor)
        .min(config.max_backoff)
}

fn sleep_interruptible(stop: &AtomicBool, total: Duration) {
    let deadline = Instant::now() + total;
    while !stop.load(Ordering::Acquire) {
        let Some(left) = deadline.checked_duration_since(Instant::now()) else {
            return;
        };
        if left.is_zero() {
            return;
        }
        thread::sleep(left.min(Duration::from_millis(50)));
    }
}

// MARK: - Service port extraction & state table

/// Extracts forwarded TCP ports (`NodePort` and `LoadBalancer`) from a single
/// Kubernetes `Service` JSON object, excluding `internal_ports`.
pub fn extract_service_ports(svc: &serde_json::Value, internal_ports: &[u16]) -> BTreeSet<u16> {
    let mut ports = BTreeSet::new();
    let Some(spec) = svc.get("spec") else {
        return ports;
    };
    let kind = spec.get("type").and_then(|v| v.as_str()).unwrap_or("");
    if kind != "NodePort" && kind != "LoadBalancer" {
        return ports;
    }
    let Some(spec_ports) = spec.get("ports").and_then(|v| v.as_array()) else {
        return ports;
    };
    for entry in spec_ports {
        let proto = entry.get("protocol").and_then(|v| v.as_str()).unwrap_or("");
        if !proto.is_empty() && !proto.eq_ignore_ascii_case("TCP") {
            continue;
        }
        let node_port = entry
            .get("nodePort")
            .and_then(|v| v.as_u64())
            .and_then(|n| u16::try_from(n).ok())
            .unwrap_or(0);
        let svc_port = entry
            .get("port")
            .and_then(|v| v.as_u64())
            .and_then(|n| u16::try_from(n).ok())
            .unwrap_or(0);
        if node_port != 0 && !internal_ports.contains(&node_port) {
            ports.insert(node_port);
        }
        if kind == "LoadBalancer" && svc_port != 0 && !internal_ports.contains(&svc_port) {
            ports.insert(svc_port);
        }
    }
    ports
}

fn extract_service_identity(svc: &serde_json::Value) -> Option<((String, String), Option<String>)> {
    let meta = svc.get("metadata")?;
    let name = meta.get("name")?.as_str()?;
    if name.is_empty() {
        return None;
    }
    let ns = meta
        .get("namespace")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("default");
    let uid = meta
        .get("uid")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    Some(((ns.to_string(), name.to_string()), uid))
}

fn extract_resource_version(obj: &serde_json::Value) -> Option<String> {
    obj.get("metadata")?
        .get("resourceVersion")?
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

#[derive(Debug, Default)]
pub struct ServicePortTable {
    services: BTreeMap<(String, String), (Option<String>, BTreeSet<u16>)>,
    last_published: Option<BTreeSet<u16>>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum WatchLineOutcome {
    Updated {
        rv: Option<String>,
        ports: Option<BTreeSet<u16>>,
    },
    Expired,
    Error(String),
}

impl ServicePortTable {
    pub fn new() -> Self {
        Self::default()
    }

    fn union_ports(&self) -> BTreeSet<u16> {
        let mut out = BTreeSet::new();
        for (_, ports) in self.services.values() {
            out.extend(ports.iter().copied());
        }
        out
    }

    fn take_if_changed(&mut self) -> Option<BTreeSet<u16>> {
        let current = self.union_ports();
        if self.last_published.as_ref() == Some(&current) {
            return None;
        }
        self.last_published = Some(current.clone());
        Some(current)
    }

    pub fn apply_list(
        &mut self,
        body: &[u8],
        internal_ports: &[u16],
    ) -> Result<(Option<String>, Option<BTreeSet<u16>>), String> {
        let root: serde_json::Value =
            serde_json::from_slice(body).map_err(|e| format!("decode ServiceList: {e}"))?;
        let rv = extract_resource_version(&root);
        let items = root
            .get("items")
            .and_then(|v| v.as_array())
            .ok_or_else(|| "ServiceList missing items array".to_string())?;
        let mut next = BTreeMap::new();
        for svc in items {
            let Some((key, uid)) = extract_service_identity(svc) else {
                continue;
            };
            let ports = extract_service_ports(svc, internal_ports);
            if !ports.is_empty() {
                next.insert(key, (uid, ports));
            }
        }
        self.services = next;
        let published = self.take_if_changed();
        Ok((rv, published))
    }

    pub fn apply_watch_line(&mut self, line: &[u8], internal_ports: &[u16]) -> WatchLineOutcome {
        if line
            .iter()
            .all(|&b| matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
        {
            return WatchLineOutcome::Updated {
                rv: None,
                ports: None,
            };
        }
        let root: serde_json::Value = match serde_json::from_slice(line) {
            Ok(v) => v,
            Err(e) => return WatchLineOutcome::Error(format!("decode watch event: {e}")),
        };
        let Some(kind) = root.get("type").and_then(|v| v.as_str()) else {
            return WatchLineOutcome::Error("watch event missing type".into());
        };
        let Some(object) = root.get("object") else {
            return WatchLineOutcome::Error("watch event missing object".into());
        };
        match kind {
            "BOOKMARK" => WatchLineOutcome::Updated {
                rv: extract_resource_version(object),
                ports: None,
            },
            "ERROR" => {
                let code = object.get("code").and_then(|v| v.as_u64());
                let reason = object.get("reason").and_then(|v| v.as_str());
                if code == Some(410) || reason == Some("Expired") {
                    WatchLineOutcome::Expired
                } else {
                    let msg = object
                        .get("message")
                        .and_then(|v| v.as_str())
                        .or(reason)
                        .unwrap_or("Kubernetes watch error");
                    WatchLineOutcome::Error(msg.to_string())
                }
            }
            "ADDED" | "MODIFIED" => {
                let rv = extract_resource_version(object);
                if let Some((key, uid)) = extract_service_identity(object) {
                    let ports = extract_service_ports(object, internal_ports);
                    if ports.is_empty() {
                        self.services.remove(&key);
                    } else {
                        self.services.insert(key, (uid, ports));
                    }
                }
                WatchLineOutcome::Updated {
                    rv,
                    ports: self.take_if_changed(),
                }
            }
            "DELETED" => {
                let rv = extract_resource_version(object);
                if let Some((key, uid)) = extract_service_identity(object) {
                    let should_remove = match self.services.get(&key) {
                        Some((existing_uid, _)) => match (existing_uid, &uid) {
                            (Some(a), Some(b)) => a == b,
                            _ => true,
                        },
                        None => false,
                    };
                    if should_remove {
                        self.services.remove(&key);
                    }
                }
                WatchLineOutcome::Updated {
                    rv,
                    ports: self.take_if_changed(),
                }
            }
            _ => WatchLineOutcome::Updated {
                rv: None,
                ports: None,
            },
        }
    }
}

// MARK: - HTTP/1.1 over Unix socket

pub fn encode_watch_path(rv: &str, timeout_secs: u64) -> io::Result<String> {
    if rv.is_empty() || rv.bytes().any(|b| b < 0x20 || b == 0x7F) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid resourceVersion",
        ));
    }
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut encoded = String::with_capacity(rv.len());
    for b in rv.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            encoded.push(b as char);
        } else {
            encoded.push('%');
            encoded.push(HEX[(b >> 4) as usize] as char);
            encoded.push(HEX[(b & 0x0F) as usize] as char);
        }
    }
    let mut path =
        format!("/api/v1/services?watch=1&allowWatchBookmarks=true&resourceVersion={encoded}");
    if timeout_secs > 0 {
        path.push_str(&format!("&timeoutSeconds={timeout_secs}"));
    }
    Ok(path)
}

enum ListOutcome {
    Ok(Option<String>),
    Stopped,
    Err(io::Error),
}

enum WatchOutcome {
    CleanEof {
        next_rv: String,
        saw_event: bool,
        elapsed: Duration,
    },
    Expired,
    Stopped,
    Err(String),
}

fn open_request(
    socket_path: &Path,
    path: &str,
    config: &WatchConfig,
    stop: &AtomicBool,
) -> Result<Option<(UnixStream, ResponseHead, Vec<u8>)>, io::Error> {
    if stop.load(Ordering::Acquire) {
        return Ok(None);
    }
    let deadline = Instant::now() + config.connect_timeout;
    let mut stream = connect_unix_until(socket_path, deadline)?;
    stream.set_write_timeout(Some(config.connect_timeout))?;
    stream.set_read_timeout(Some(config.poll_interval))?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes())?;
    stream.flush()?;

    let head_deadline = Instant::now() + config.list_timeout;
    let Some((head, initial)) = read_response_head(&mut stream, stop, head_deadline)? else {
        return Ok(None);
    };
    Ok(Some((stream, head, initial)))
}

fn list_services(
    socket_path: &Path,
    internal_ports: &[u16],
    stop: &AtomicBool,
    config: &WatchConfig,
    table: &mut ServicePortTable,
    on_ports: &mut impl FnMut(BTreeSet<u16>),
) -> ListOutcome {
    let opened = match open_request(socket_path, "/api/v1/services", config, stop) {
        Ok(Some(v)) => v,
        Ok(None) => return ListOutcome::Stopped,
        Err(e) => return ListOutcome::Err(e),
    };
    let (mut stream, head, initial) = opened;
    if head.status != 200 {
        return ListOutcome::Err(io::Error::other(format!(
            "unexpected HTTP status {}",
            head.status
        )));
    }
    let deadline = Instant::now() + config.list_timeout;
    let mut reader = BodyReader::new(head.framing, Some(MAX_LIST_BODY_BYTES));
    let mut body = Vec::new();
    match reader.feed(&initial, &mut |chunk| {
        body.extend_from_slice(chunk);
        Ok(())
    }) {
        Ok(()) => {}
        Err(e) => return ListOutcome::Err(e),
    }
    let mut tmp = [0u8; READ_BUF_BYTES];
    while !reader.is_finished() {
        match read_some(&mut stream, &mut tmp, stop, deadline) {
            Ok(ReadStep::Stopped) => return ListOutcome::Stopped,
            Ok(ReadStep::Eof) => {
                if let Err(e) = reader.finish_eof() {
                    return ListOutcome::Err(e);
                }
                break;
            }
            Ok(ReadStep::Bytes(n)) => {
                if let Err(e) = reader.feed(&tmp[..n], &mut |chunk| {
                    body.extend_from_slice(chunk);
                    Ok(())
                }) {
                    return ListOutcome::Err(e);
                }
            }
            Err(e) => return ListOutcome::Err(e),
        }
    }
    match table.apply_list(&body, internal_ports) {
        Ok((rv, ports)) => {
            if let Some(p) = ports {
                on_ports(p);
            }
            ListOutcome::Ok(rv)
        }
        Err(msg) => ListOutcome::Err(io::Error::new(io::ErrorKind::InvalidData, msg)),
    }
}

#[allow(clippy::too_many_arguments)]
fn watch_services(
    socket_path: &Path,
    rv: &str,
    internal_ports: &[u16],
    stop: &AtomicBool,
    config: &WatchConfig,
    table: &mut ServicePortTable,
    watch_failures: &mut u32,
    on_ports: &mut impl FnMut(BTreeSet<u16>),
) -> WatchOutcome {
    let path = match encode_watch_path(rv, config.watch_timeout_secs) {
        Ok(p) => p,
        Err(e) => return WatchOutcome::Err(e.to_string()),
    };
    let started = Instant::now();
    let opened = match open_request(socket_path, &path, config, stop) {
        Ok(Some(v)) => v,
        Ok(None) => return WatchOutcome::Stopped,
        Err(e) => return WatchOutcome::Err(e.to_string()),
    };
    let (mut stream, head, initial) = opened;
    if head.status == 410 {
        return WatchOutcome::Expired;
    }
    if head.status != 200 {
        return WatchOutcome::Err(format!("unexpected HTTP status {}", head.status));
    }

    let mut reader = BodyReader::new(head.framing, None);
    let mut line_state = WatchLineState {
        table,
        internal_ports,
        watch_failures,
        on_ports,
        line_buf: Vec::new(),
        latest_rv: rv.to_string(),
        saw_event: false,
        early_stop: None,
    };

    if let Err(e) = reader.feed(&initial, &mut |chunk| line_state.feed(chunk)) {
        return WatchOutcome::Err(e.to_string());
    }
    if let Some(outcome) = line_state.early_stop.take() {
        return outcome;
    }

    let mut tmp = [0u8; READ_BUF_BYTES];
    let mut read_deadline = Instant::now() + config.watch_read_timeout;
    while !reader.is_finished() {
        match read_some(&mut stream, &mut tmp, stop, read_deadline) {
            Ok(ReadStep::Stopped) => return WatchOutcome::Stopped,
            Ok(ReadStep::Eof) => {
                if let Err(e) = reader.finish_eof() {
                    return WatchOutcome::Err(e.to_string());
                }
                break;
            }
            Ok(ReadStep::Bytes(n)) => {
                read_deadline = Instant::now() + config.watch_read_timeout;
                if let Err(e) = reader.feed(&tmp[..n], &mut |chunk| line_state.feed(chunk)) {
                    return WatchOutcome::Err(e.to_string());
                }
                if let Some(outcome) = line_state.early_stop.take() {
                    return outcome;
                }
            }
            Err(e) => return WatchOutcome::Err(e.to_string()),
        }
    }

    // Flush any trailing non-newline-terminated event on a clean EOF.
    if let Some(outcome) = line_state.flush_trailing() {
        return outcome;
    }

    WatchOutcome::CleanEof {
        next_rv: line_state.latest_rv,
        saw_event: line_state.saw_event,
        elapsed: started.elapsed(),
    }
}

struct WatchLineState<'a, F> {
    table: &'a mut ServicePortTable,
    internal_ports: &'a [u16],
    watch_failures: &'a mut u32,
    on_ports: &'a mut F,
    line_buf: Vec<u8>,
    latest_rv: String,
    saw_event: bool,
    early_stop: Option<WatchOutcome>,
}

impl<F: FnMut(BTreeSet<u16>)> WatchLineState<'_, F> {
    fn process_line(&mut self, line: &[u8]) {
        let trimmed = line.strip_suffix(b"\r").unwrap_or(line);
        match self.table.apply_watch_line(trimmed, self.internal_ports) {
            WatchLineOutcome::Updated { rv: ev_rv, ports } => {
                if ev_rv.is_some() || ports.is_some() {
                    self.saw_event = true;
                    *self.watch_failures = 0;
                }
                if let Some(next) = ev_rv {
                    self.latest_rv = next;
                }
                if let Some(p) = ports {
                    (self.on_ports)(p);
                }
            }
            WatchLineOutcome::Expired => {
                self.early_stop = Some(WatchOutcome::Expired);
            }
            WatchLineOutcome::Error(msg) => {
                self.early_stop = Some(WatchOutcome::Err(msg));
            }
        }
    }

    fn feed(&mut self, bytes: &[u8]) -> io::Result<()> {
        if self.early_stop.is_some() {
            return Ok(());
        }
        let mut pos = 0usize;
        while pos < bytes.len() {
            if let Some(rel) = bytes[pos..].iter().position(|&b| b == b'\n') {
                let piece = &bytes[pos..pos + rel];
                if self.line_buf.len().saturating_add(piece.len()) > MAX_WATCH_LINE_BYTES {
                    self.line_buf.clear();
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "watch line too long",
                    ));
                }
                if self.line_buf.is_empty() {
                    self.process_line(piece);
                } else {
                    self.line_buf.extend_from_slice(piece);
                    let line = std::mem::take(&mut self.line_buf);
                    self.process_line(&line);
                }
                if self.early_stop.is_some() {
                    return Ok(());
                }
                pos += rel + 1;
            } else {
                let rest = &bytes[pos..];
                if self.line_buf.len().saturating_add(rest.len()) > MAX_WATCH_LINE_BYTES {
                    self.line_buf.clear();
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "watch line too long",
                    ));
                }
                self.line_buf.extend_from_slice(rest);
                break;
            }
        }
        Ok(())
    }

    fn flush_trailing(&mut self) -> Option<WatchOutcome> {
        if self.line_buf.is_empty() {
            return None;
        }
        let line = std::mem::take(&mut self.line_buf);
        self.process_line(&line);
        self.early_stop.take()
    }
}
