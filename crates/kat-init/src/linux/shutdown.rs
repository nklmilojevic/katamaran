//! The order the guest stops in when the host asks it to power off, each
//! step bounded so the whole sequence fits the host's wait:
//!
//! 1. stop running containers through the Docker API (`t` seconds each, in
//!    parallel);
//! 2. stop the NFS server;
//! 3. stop dockerd, then containerd (SIGTERM, then SIGKILL on timeout);
//! 4. SIGTERM every remaining process, then SIGKILL;
//! 5. detach leftover Kubernetes mounts, then sync and unmount the data
//!    disk, so btrfs is clean;
//! 6. power off (the caller).

use std::fs;
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use super::nfs::Nfsd;
use super::service::{DOCKER_SOCKET, DockerStack};
use super::{DATA_MOUNTS, sys};

/// Seconds Docker gives each container between SIGTERM and SIGKILL.
const CONTAINER_STOP_SECS: u64 = 8;
const CONTAINERS_TIMEOUT: Duration = Duration::from_secs(CONTAINER_STOP_SECS + 2);
/// Worst case of the whole sequence: up to `k8s::SHUTDOWN_K8S_BUDGET` (18 s,
/// overlapping the container stop) for Kubernetes, then dockerd's 10 s and
/// containerd's 5 s, the process sweep, and the sync — under the host's 45 s
/// shutdown deadline. Keep new steps within that margin.
const MACHINES_BUDGET: Duration = Duration::from_secs(14);
const TRIM_IDLE_TIMEOUT: Duration = Duration::from_secs(3);
const PROCESSES_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_STOP_WORKERS: usize = 16;
const MAX_DOCKER_LIST_BYTES: usize = 8 << 20;

pub fn run(stack: Option<&DockerStack>, nfs: Option<&Nfsd>, system: bool) {
    let t = Instant::now();
    // Machines halt in parallel with the containers; each has
    // `lxc::STOP_SECS` before it is killed.
    // The k8s stop runs on its own thread and is waited for at most
    // `SHUTDOWN_K8S_BUDGET`, so nothing in the guest Kubernetes service (a
    // reset still holding its lock, a slow k3s exit, serial `ctr` cleanup)
    // can delay the Docker stop, process sweep, or data-disk sync.
    super::k8s::begin_shutdown();
    super::machines::begin_shutdown();
    super::trim::begin_shutdown();

    let k8s_budget = Instant::now() + super::k8s::SHUTDOWN_K8S_BUDGET;
    let (k8s_tx, k8s_rx) = std::sync::mpsc::channel();
    let k8s_stop = thread::Builder::new()
        .name("shutdown-k8s".into())
        .spawn(move || {
            let t = Instant::now();
            super::k8s::stop_for_shutdown();
            let _ = k8s_tx.send(t.elapsed());
        });

    let machines_budget = Instant::now() + MACHINES_BUDGET;
    let (m_tx, m_rx) = std::sync::mpsc::channel();
    let machines = thread::Builder::new()
        .name("shutdown-machines".into())
        .spawn(move || {
            let t = Instant::now();
            let n = super::machines::stop_all();
            let _ = m_tx.send((n, t.elapsed()));
        });

    if stack.is_some() {
        step("containers", || {
            let n = stop_containers(CONTAINERS_TIMEOUT);
            format!("{n} stopped")
        });
    }
    if let Some(nfs) = nfs {
        nfs.stop();
    }
    match k8s_stop {
        Ok(_detached) => {
            match k8s_rx.recv_timeout(k8s_budget.saturating_duration_since(Instant::now())) {
                Ok(took) => {
                    super::log(&format!("shutdown: k8s stopped in {} ms", took.as_millis()));
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    super::k8s::abandon_shutdown_stop();
                    super::log(&format!(
                        "shutdown: k8s stop still running after {} s; cutting off Kubernetes cleanup and continuing",
                        super::k8s::SHUTDOWN_K8S_BUDGET.as_secs()
                    ));
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    super::k8s::abandon_shutdown_stop();
                    super::log(
                        "shutdown: k8s stop thread failed; leaving k3s to the process sweep",
                    );
                }
            }
        }
        Err(e) => {
            // Without a thread the stop could not be bounded: leave k3s to the
            // process sweep rather than risk delaying the data-disk sync.
            super::log(&format!(
                "shutdown: spawn k8s stop thread: {e}; leaving k3s to the process sweep"
            ));
            super::k8s::abandon_shutdown_stop();
        }
    }
    match machines {
        Ok(_detached) => {
            match m_rx.recv_timeout(machines_budget.saturating_duration_since(Instant::now())) {
                Ok((n, took)) => {
                    super::log(&format!(
                        "shutdown: machines: {n} stopped in {} ms",
                        took.as_millis()
                    ));
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    super::log(&format!(
                        "shutdown: machines still stopping after {} s; leaving to process sweep",
                        MACHINES_BUDGET.as_secs()
                    ));
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    super::log("shutdown: machines stop thread failed; leaving to process sweep");
                }
            }
        }
        Err(e) => {
            super::log(&format!(
                "shutdown: spawn machines stop thread: {e}; leaving to process sweep"
            ));
        }
    }
    if let Some(stack) = stack {
        stack.stop();
    }
    if system {
        if !super::trim::wait_for_idle(TRIM_IDLE_TIMEOUT) {
            super::log("shutdown: trim still active after 3 s; proceeding to unmount");
        }
        step("processes", || {
            let left = stop_processes(PROCESSES_TIMEOUT);
            format!("{left} killed")
        });
        step("k8s mounts", super::k8s::detach_mounts_for_shutdown);
        step("submounts", detach_data_submounts);
        step("data disk", || {
            unsafe { libc::sync() };
            unmount_data()
        });
    }
    super::log(&format!("shutdown: done in {} ms", t.elapsed().as_millis()));
}

fn detach_data_submounts() -> String {
    let text = match fs::read_to_string("/proc/self/mountinfo") {
        Ok(t) => t,
        Err(e) => return format!("read /proc/self/mountinfo: {e}"),
    };
    let mounts = data_submounts_to_detach(&text);
    let mut failed = 0usize;
    for mp in &mounts {
        if let Err(e) = sys::umount_detach(mp) {
            super::log(&format!("shutdown: {e}"));
            failed += 1;
        }
    }
    format!("{} detached, {failed} failed", mounts.len() - failed)
}

fn data_submounts_to_detach(mountinfo: &str) -> Vec<String> {
    let mut mounts = sys::submounts_for_shutdown(
        mountinfo,
        &[
            "/var/lib/katamaran",
            "/var/lib/docker",
            "/var/lib/containerd",
            "/var/lib/katamaran/k3s/data",
        ],
        &["/run/containerd/io.containerd.runtime.v2.task"],
    );
    mounts.retain(|mp| !super::DATA_MOUNTS.iter().any(|(_, target)| mp == target));
    mounts
}

fn step(name: &str, f: impl FnOnce() -> String) {
    let t = Instant::now();
    let what = f();
    super::log(&format!(
        "shutdown: {name}: {what} in {} ms",
        t.elapsed().as_millis()
    ));
}

/// Stop every running container in parallel with bounded worker concurrency.
/// Returns how many were asked.
fn stop_containers(timeout: Duration) -> usize {
    stop_containers_on(Path::new(DOCKER_SOCKET), timeout)
}

fn stop_containers_on(socket_path: &Path, timeout: Duration) -> usize {
    let deadline = Instant::now() + timeout;
    let Some(list) = docker_request_on_until(socket_path, "GET /containers/json", deadline) else {
        return 0;
    };
    let ids = container_ids(&list);
    if ids.is_empty() {
        return 0;
    }
    let worker_count = ids.len().min(MAX_STOP_WORKERS);
    let ids_arc = Arc::new(ids);
    let next_idx = Arc::new(AtomicUsize::new(0));
    let streams = Arc::new(Mutex::new(Vec::with_capacity(ids_arc.len())));
    let mut workers = Vec::with_capacity(worker_count);

    for _ in 0..worker_count {
        let ids_ref = Arc::clone(&ids_arc);
        let idx_ref = Arc::clone(&next_idx);
        let streams_ref = Arc::clone(&streams);
        let sock = socket_path.to_path_buf();
        match thread::Builder::new()
            .name("shutdown-container".into())
            .spawn(move || {
                loop {
                    let i = idx_ref.fetch_add(1, Ordering::Relaxed);
                    let Some(id) = ids_ref.get(i) else {
                        break;
                    };
                    let req = format!("POST /containers/{id}/stop?t={CONTAINER_STOP_SECS}");
                    if let Some(stream) = send_docker_request_on(&sock, &req, deadline) {
                        streams_ref
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .push(stream);
                    }
                }
            }) {
            Ok(w) => workers.push(w),
            Err(e) => {
                super::log(&format!("shutdown: spawn container stop thread: {e}"));
                break;
            }
        }
    }
    // If no worker could be spawned (or some items remain if a spawn failed),
    // send remaining stop requests directly without blocking on responses.
    loop {
        if workers.len() == worker_count {
            break;
        }
        let i = next_idx.fetch_add(1, Ordering::Relaxed);
        let Some(id) = ids_arc.get(i) else {
            break;
        };
        let req = format!("POST /containers/{id}/stop?t={CONTAINER_STOP_SECS}");
        if let Some(stream) = send_docker_request_on(socket_path, &req, deadline) {
            streams
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(stream);
        }
    }
    for w in workers {
        while !w.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        if w.is_finished() {
            let _ = w.join();
        }
    }
    let open_streams = {
        let mut guard = streams.lock().unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut *guard)
    };
    if !open_streams.is_empty() {
        drain_streams_until(open_streams, deadline);
    }
    ids_arc.len()
}

/// Connect to a Unix domain stream socket without blocking past `deadline`.
pub(super) fn connect_unix_until(path: &str, deadline: Instant) -> Option<UnixStream> {
    crate::unix_connect::connect_unix_until(Path::new(path), deadline).ok()
}

/// Send an HTTP/1.0 request without a body over `socket_path`, bounded by
/// `deadline`, and return the open socket so the caller can read or poll its
/// response without exceeding the shared time budget.
fn send_docker_request_on(
    socket_path: &Path,
    request_line: &str,
    deadline: Instant,
) -> Option<UnixStream> {
    let mut s = crate::unix_connect::connect_unix_until(socket_path, deadline).ok()?;
    let rem = deadline.checked_duration_since(Instant::now())?;
    if rem.is_zero() {
        return None;
    }
    s.set_write_timeout(Some(rem)).ok()?;
    write!(s, "{request_line} HTTP/1.0\r\nHost: docker\r\n\r\n").ok()?;
    Some(s)
}

/// A request without a body over `socket_path`, strictly bounded by
/// `deadline` across both write and read I/O. HTTP/1.0 keeps the response
/// unchunked, so the body can be scanned as is.
fn docker_request_on_until(
    socket_path: &Path,
    request_line: &str,
    deadline: Instant,
) -> Option<String> {
    let mut s = send_docker_request_on(socket_path, request_line, deadline)?;
    let mut resp = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        let rem = deadline.checked_duration_since(Instant::now())?;
        if rem.is_zero() {
            break;
        }
        s.set_read_timeout(Some(rem)).ok()?;
        match s.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                if resp.len().saturating_add(n) > MAX_DOCKER_LIST_BYTES {
                    return None;
                }
                resp.extend_from_slice(&buf[..n]);
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return None,
        }
    }
    String::from_utf8(resp).ok()
}

/// Poll and drain fallback stop sockets concurrently until all finish or the
/// shared `deadline` expires.
fn drain_streams_until(mut streams: Vec<UnixStream>, deadline: Instant) {
    let mut buf = [0u8; 4096];
    while !streams.is_empty() {
        let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
            break;
        };
        if rem.is_zero() {
            break;
        }
        let mut pfds: Vec<libc::pollfd> = streams
            .iter()
            .map(|s| libc::pollfd {
                fd: s.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            })
            .collect();
        let timeout_ms = rem.as_millis().min(i32::MAX as u128) as i32;
        let rc = unsafe { libc::poll(pfds.as_mut_ptr(), pfds.len() as libc::nfds_t, timeout_ms) };
        if rc < 0 {
            if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if rc == 0 {
            break;
        }
        let mut i = 0;
        while i < streams.len() {
            if pfds[i].revents != 0 {
                let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                    return;
                };
                if rem.is_zero() {
                    return;
                }
                let _ = streams[i].set_read_timeout(Some(rem));
                match streams[i].read(&mut buf) {
                    Ok(n) if n > 0 => i += 1,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => i += 1,
                    _ => {
                        streams.swap_remove(i);
                        pfds.swap_remove(i);
                    }
                }
            } else {
                i += 1;
            }
        }
    }
}

/// The `"Id"` of each container in a `/containers/json` response.
fn container_ids(resp: &str) -> Vec<String> {
    let body = if resp.starts_with("HTTP/") {
        let split = [
            resp.find("\r\n\r\n").map(|i| (i, 4)),
            resp.find("\n\n").map(|i| (i, 2)),
        ]
        .into_iter()
        .flatten()
        .min_by_key(|&(i, _)| i)
        .map(|(i, len)| (&resp[..i], &resp[i + len..]));
        let Some((headers, body)) = split else {
            return Vec::new();
        };
        if headers
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            != Some("200")
        {
            return Vec::new();
        }
        body
    } else {
        resp
    };
    let Ok(serde_json::Value::Array(items)) = serde_json::from_str::<serde_json::Value>(body)
    else {
        return Vec::new();
    };
    items
        .into_iter()
        .filter_map(|item| {
            let id = item.get("Id")?.as_str()?;
            if !id.is_empty() && id.len() <= 128 && id.bytes().all(|b| b.is_ascii_hexdigit()) {
                Some(id.to_string())
            } else {
                None
            }
        })
        .collect()
}

/// SIGTERM everything but PID 1, wait for user processes to go, then
/// SIGKILL what is left. Returns how many had to be killed.
fn stop_processes(timeout: Duration) -> usize {
    unsafe { libc::kill(-1, libc::SIGTERM) };
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if user_processes() == 0 {
            return 0;
        }
        thread::sleep(Duration::from_millis(20));
    }
    let left = user_processes();
    unsafe { libc::kill(-1, libc::SIGKILL) };
    let deadline = Instant::now() + Duration::from_secs(1);
    while user_processes() > 0 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    left
}

/// Live user-space processes other than PID 1. Kernel threads and zombies
/// have an empty command line.
fn user_processes() -> usize {
    let Ok(dir) = fs::read_dir("/proc") else {
        return 0;
    };
    dir.filter_map(Result::ok)
        .filter_map(|e| e.file_name().to_str()?.parse::<u32>().ok())
        .filter(|&pid| pid > 1)
        .filter(|pid| fs::read(format!("/proc/{pid}/cmdline")).is_ok_and(|c| !c.is_empty()))
        .count()
}

/// Unmount the data disk's subvolumes. If one stays busy, remount the file
/// system read-only, which still writes everything out.
fn unmount_data() -> String {
    let mut busy = Vec::new();
    for (_, target) in DATA_MOUNTS.iter().rev() {
        if let Err(e) = sys::umount(target) {
            super::log(&format!("{e}"));
            busy.push(*target);
        }
    }
    if let Some(target) = busy.first() {
        let ro = libc::MS_REMOUNT | libc::MS_RDONLY;
        if let Err(e) = sys::mount("none", target, "btrfs", ro, None) {
            return format!("{} busy, read-only remount failed: {e}", busy.join(", "));
        }
        return format!("{} busy, remounted read-only", busy.join(", "));
    }
    "unmounted".into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_container_ids() {
        let resp = "HTTP/1.0 200 OK\r\nContent-Type: application/json\r\n\r\n\
            [{\"Id\":\"8dfafdbc3a40\",\"Names\":[\"/a\"]},{\"Id\": \"9cd87474be90\",\"Env\":[\"FOO=\\\"Id\\\":\\\"deadbeef\\\"\"],\"Image\":\"x\"}]";
        assert_eq!(container_ids(resp), vec!["8dfafdbc3a40", "9cd87474be90"]);
        assert!(container_ids("HTTP/1.0 200 OK\r\n\r\n[]").is_empty());
        assert!(
            container_ids("HTTP/1.0 500 Internal Server Error\r\n\r\n[{\"Id\":\"8dfafdbc3a40\"}]")
                .is_empty()
        );
        assert!(container_ids("[{\"Id\":\"../etc\"}]").is_empty());
        assert!(container_ids("not json").is_empty());
    }

    #[test]
    fn container_ids_handles_lf_headers_before_crlf_body_whitespace() {
        let resp =
            "HTTP/1.0 200 OK\nContent-Type: application/json\n\n[\r\n\r\n{\"Id\":\"deadbeef\"}]";
        assert_eq!(container_ids(resp), vec!["deadbeef"]);
    }

    #[test]
    fn stop_containers_on_bounds_workers_and_stops_all_containers() {
        use std::os::unix::net::UnixListener;

        let path = std::env::temp_dir().join(format!(
            "kat-stop-containers-{}-{}.sock",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let total = 24usize;
        let stopped = Arc::new(Mutex::new(Vec::new()));
        let stopped2 = stopped.clone();
        let server = thread::spawn(move || {
            for _ in 0..=total {
                let (mut s, _) = listener.accept().unwrap();
                let mut req = [0u8; 512];
                let n = s.read(&mut req).unwrap_or(0);
                let req_str = String::from_utf8_lossy(&req[..n]);
                if req_str.starts_with("GET /containers/json ") {
                    let body: Vec<String> = (0..total)
                        .map(|i| format!("{{\"Id\":\"{:012x}\"}}", i + 1))
                        .collect();
                    let resp = format!(
                        "HTTP/1.0 200 OK\r\nContent-Type: application/json\r\n\r\n[{}]",
                        body.join(",")
                    );
                    let _ = s.write_all(resp.as_bytes());
                } else if let Some(rest) = req_str.strip_prefix("POST /containers/")
                    && let Some((id, _)) = rest.split_once("/stop")
                {
                    stopped2.lock().unwrap().push(id.to_string());
                    let _ = s.write_all(b"HTTP/1.0 204 No Content\r\n\r\n");
                }
            }
        });

        let count = stop_containers_on(&path, Duration::from_secs(5));
        assert_eq!(count, total);
        server.join().unwrap();
        assert_eq!(stopped.lock().unwrap().len(), total);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn drain_streams_respects_shared_deadline() {
        let (a1, _a2) = UnixStream::pair().unwrap();
        let (b1, _b2) = UnixStream::pair().unwrap();
        let t = Instant::now();
        drain_streams_until(vec![a1, b1], t + Duration::from_millis(60));
        assert!(t.elapsed() < Duration::from_millis(500));
    }

    #[test]
    fn connect_unix_until_connects_and_honors_expired_deadline() {
        let path = std::env::temp_dir().join(format!("kat-shutdown-{}.sock", std::process::id()));
        let _ = fs::remove_file(&path);
        let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
        let path_str = path.to_str().unwrap();
        assert!(connect_unix_until(path_str, Instant::now()).is_none());
        let stream = connect_unix_until(path_str, Instant::now() + Duration::from_secs(1));
        assert!(stream.is_some());
        drop(stream);
        drop(listener);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn data_submounts_to_detach_preserves_k3s_data_mountpoint_for_unmount_data() {
        let mountinfo = "\
22 1 0:21 /katamaran /var/lib/katamaran rw,relatime - btrfs /dev/vdb rw
23 22 0:21 /k3s /var/lib/katamaran/k3s/data rw,relatime - btrfs /dev/vdb rw
24 23 0:22 / /var/lib/katamaran/k3s/data/agent/kubelet/pods/p1/volumes/kubernetes.io~empty-dir/d rw - tmpfs tmpfs rw
25 1 0:21 /docker /var/lib/docker rw,relatime - btrfs /dev/vdb rw
26 25 0:23 / /var/lib/docker/overlay2/abc/merged rw - overlay overlay rw
27 1 0:24 / /run/containerd/io.containerd.runtime.v2.task/k8s.io/pod1/rootfs rw - overlay overlay rw
";
        let got = data_submounts_to_detach(mountinfo);
        assert_eq!(
            got,
            vec![
                "/var/lib/katamaran/k3s/data/agent/kubelet/pods/p1/volumes/kubernetes.io~empty-dir/d",
                "/run/containerd/io.containerd.runtime.v2.task/k8s.io/pod1/rootfs",
                "/var/lib/docker/overlay2/abc/merged",
            ]
        );
    }
}
