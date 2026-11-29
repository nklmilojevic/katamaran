use std::collections::BTreeSet;
use std::fs;
use std::io::{self, Read, Write};
use std::net::{IpAddr, Shutdown, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use kat_proto::k8s::{self, CHUNK, K8sMsg};

use super::{
    ACTIVE, BIN, FORWARDED, INTERNAL_PORTS, K8s, KUBECONFIG, PATH, PROXY_DIR, PROXY_SOCKET, log,
};
use crate::linux::reaper::{Reaper, RunBoundedOpts};
use crate::linux::service::describe_status;

impl K8s {
    pub(super) fn connect(&self, mut conn: UnixStream, addr: &str, port: u16) {
        let Ok(ip) = addr.parse::<IpAddr>() else {
            let _ = k8s::write(&mut conn, &K8sMsg::Error(format!("invalid IP {addr:?}")));
            return;
        };
        if port == 0 {
            let _ = k8s::write(&mut conn, &K8sMsg::Error("port must be non-zero".into()));
            return;
        }
        let upstream = match TcpStream::connect_timeout(&(ip, port).into(), Duration::from_secs(10))
        {
            Ok(s) => s,
            Err(e) => {
                let _ = k8s::write(
                    &mut conn,
                    &K8sMsg::Error(format!("connect {ip}:{port}: {e}")),
                );
                return;
            }
        };
        let _ = upstream.set_nodelay(true);
        relay_guest_stream(conn, upstream);
    }
}

trait GuestStream: Read + Write + Send + Sized + 'static {
    fn try_clone(&self) -> io::Result<Self>;
    fn shutdown(&self, how: Shutdown) -> io::Result<()>;
}

impl GuestStream for TcpStream {
    fn try_clone(&self) -> io::Result<Self> {
        TcpStream::try_clone(self)
    }
    fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        TcpStream::shutdown(self, how)
    }
}

impl GuestStream for UnixStream {
    fn try_clone(&self) -> io::Result<Self> {
        UnixStream::try_clone(self)
    }
    fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        UnixStream::shutdown(self, how)
    }
}

pub(super) fn relay_unix_proxy(mut conn: UnixStream, socket_path: &Path) {
    let upstream = match UnixStream::connect(socket_path) {
        Ok(s) => s,
        Err(e) => {
            let _ = k8s::write(
                &mut conn,
                &K8sMsg::Error(format!("connect {}: {e}", socket_path.display())),
            );
            return;
        }
    };
    relay_guest_stream(conn, upstream);
}

fn relay_guest_stream<S: GuestStream>(mut conn: UnixStream, upstream: S) {
    if k8s::write(&mut conn, &K8sMsg::Done).is_err() {
        return;
    }
    let Ok(mut up_read) = upstream.try_clone() else {
        return;
    };
    let Ok(mut conn_write) = conn.try_clone() else {
        return;
    };
    let down = match thread::Builder::new()
        .name("k8s-connect-down".into())
        .spawn(move || {
            let mut buf = vec![0u8; CHUNK];
            loop {
                match up_read.read(&mut buf) {
                    Ok(0) => {
                        let _ = k8s::write(&mut conn_write, &K8sMsg::DataEnd);
                        return;
                    }
                    Ok(n) => {
                        if k8s::write(&mut conn_write, &K8sMsg::Data(buf[..n].to_vec())).is_err() {
                            return;
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => {
                        let _ = k8s::write(&mut conn_write, &K8sMsg::DataEnd);
                        return;
                    }
                }
            }
        }) {
        Ok(h) => h,
        Err(e) => {
            log(&format!("spawn k8s-connect-down: {e}"));
            let _ = upstream.shutdown(Shutdown::Both);
            return;
        }
    };
    let mut up_write = upstream;
    let mut clean_eof = false;
    loop {
        match k8s::read(&mut conn) {
            Ok(Some(K8sMsg::Data(d))) => {
                if up_write.write_all(&d).is_err() {
                    break;
                }
            }
            Ok(Some(K8sMsg::DataEnd)) => {
                clean_eof = true;
                break;
            }
            Ok(Some(_)) | Ok(None) | Err(_) => break,
        }
    }
    if clean_eof {
        let _ = up_write.shutdown(Shutdown::Write);
    } else {
        let _ = up_write.shutdown(Shutdown::Both);
    }
    let _ = down.join();
}

pub(super) fn prepare_proxy_dir(dir: &Path) -> io::Result<()> {
    if let Some(parent) = dir.parent() {
        fs::create_dir_all(parent)?;
    }
    match fs::symlink_metadata(dir) {
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err(io::Error::other(format!(
                "refusing symlinked proxy directory {}",
                dir.display()
            )));
        }
        Ok(meta) if !meta.file_type().is_dir() => {
            return Err(io::Error::other(format!(
                "proxy directory {} is not a directory",
                dir.display()
            )));
        }
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            fs::create_dir(dir)?;
        }
        Err(e) => return Err(e),
    }
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
}

/// Keeps `kubectl proxy` running on a root-only Unix socket (`PROXY_SOCKET`)
/// until `stop`, restarting it if it exits, and removes the socket when `stop`
/// is set. Running on a private Unix socket keeps the credentialed proxy off
/// the guest loopback shared with `hostNetwork: true` pods and containers.
pub(super) fn spawn_api_proxy(
    reaper: Reaper,
    stop: Arc<AtomicBool>,
) -> Option<thread::JoinHandle<()>> {
    match thread::Builder::new()
        .name("k8s-proxy".into())
        .spawn(move || {
            while !stop.load(Ordering::Acquire) {
                if let Err(e) = prepare_proxy_dir(Path::new(PROXY_DIR)) {
                    log(&format!("prepare {PROXY_DIR}: {e}"));
                    sleep_unless(&stop, Duration::from_secs(2));
                    continue;
                }
                let _ = fs::remove_file(PROXY_SOCKET);
                let mut cmd = Command::new(BIN);
                cmd.args([
                    "kubectl",
                    "--kubeconfig",
                    KUBECONFIG,
                    "proxy",
                    &format!("--unix-socket={PROXY_SOCKET}"),
                ])
                .env("PATH", PATH)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
                // Restrict socket permissions from birth (no group/other bits).
                unsafe {
                    cmd.pre_exec(|| {
                        libc::umask(0o077);
                        Ok(())
                    });
                }
                let (target, status_rx) = match reaper.spawn_pidfd(&mut cmd) {
                    Ok(v) => v,
                    Err(e) => {
                        log(&format!("spawn kubectl proxy: {e}"));
                        sleep_unless(&stop, Duration::from_secs(2));
                        continue;
                    }
                };
                loop {
                    if stop.load(Ordering::Acquire) {
                        if status_rx.try_recv().is_err() {
                            reaper.signal_target(&target, libc::SIGTERM);
                            if status_rx.recv_timeout(Duration::from_secs(3)).is_err() {
                                reaper.signal_target(&target, libc::SIGKILL);
                                let _ = status_rx.recv_timeout(Duration::from_secs(1));
                            }
                        }
                        let _ = fs::remove_file(PROXY_SOCKET);
                        return;
                    }
                    match status_rx.recv_timeout(Duration::from_millis(250)) {
                        Ok(status) => {
                            log(&format!("kubectl proxy {}", describe_status(status)));
                            break;
                        }
                        Err(mpsc::RecvTimeoutError::Timeout) => {}
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                }
                let _ = fs::remove_file(PROXY_SOCKET);
                sleep_unless(&stop, Duration::from_secs(1));
            }
            let _ = fs::remove_file(PROXY_SOCKET);
        }) {
        Ok(h) => Some(h),
        Err(e) => {
            log(&format!("spawn k8s-proxy thread: {e}"));
            None
        }
    }
}

fn sleep_unless(stop: &AtomicBool, d: Duration) {
    let end = Instant::now() + d;
    while !stop.load(Ordering::Acquire) && Instant::now() < end {
        thread::sleep(Duration::from_millis(100));
    }
}

/// Periodically read NodePort and LoadBalancer ports from Kubernetes services
/// so `ports::watch` forwards them on `127.0.0.1:<port>` on macOS (kube-proxy
/// in nftables mode and ServiceLB use DNAT rules rather than listening sockets).
pub(super) fn spawn_service_port_watcher(svc: Arc<K8s>, my_gen: u64, stop: Arc<AtomicBool>) {
    let _ = thread::Builder::new()
        .name("k8s-ports".into())
        .spawn(move || {
            let update_if_current = |ports: Option<BTreeSet<u16>>| {
                let st = svc.state.lock().unwrap_or_else(PoisonError::into_inner);
                if ACTIVE.load(Ordering::SeqCst) && st.generation == my_gen {
                    let mut fwd = FORWARDED.lock().unwrap_or_else(PoisonError::into_inner);
                    match ports {
                        Some(p) => *fwd = p,
                        None => fwd.clear(),
                    }
                }
            };
            while !stop.load(Ordering::Relaxed) {
                if let Some(ports) = query_service_ports(&svc.reaper)
                    && !stop.load(Ordering::Relaxed)
                {
                    update_if_current(Some(ports));
                }
                for _ in 0..8 {
                    if stop.load(Ordering::Relaxed) {
                        update_if_current(None);
                        return;
                    }
                    thread::sleep(Duration::from_millis(250));
                }
            }
            update_if_current(None);
        });
}

fn query_service_ports(reaper: &Reaper) -> Option<BTreeSet<u16>> {
    let mut cmd = Command::new(BIN);
    cmd.args([
        "kubectl",
        "--kubeconfig",
        KUBECONFIG,
        "get",
        "svc",
        "-A",
        "-o",
        "jsonpath={range .items[*]}{.spec.type}{\" \"}{range .spec.ports[*]}{.protocol}:{.port}:{.nodePort}{\" \"}{end}{\"\\n\"}{end}",
    ]);
    let out = reaper
        .run_bounded(&mut cmd, RunBoundedOpts::new(Duration::from_secs(5)))
        .ok()?;
    if out.code != 0 {
        return None;
    }
    Some(parse_service_ports(&out.stdout_lossy()))
}

pub(super) fn parse_service_ports(out: &str) -> BTreeSet<u16> {
    let mut ports = BTreeSet::new();
    for line in out.lines() {
        let mut fields = line.split_whitespace();
        let Some(kind) = fields.next() else {
            continue;
        };
        if kind != "NodePort" && kind != "LoadBalancer" {
            continue;
        }
        for spec in fields {
            let mut parts = spec.split(':');
            let proto = parts.next().unwrap_or("TCP");
            let svc_port = parts
                .next()
                .and_then(|s| s.parse::<u16>().ok())
                .unwrap_or(0);
            let node_port = parts
                .next()
                .and_then(|s| s.parse::<u16>().ok())
                .unwrap_or(0);
            if !proto.is_empty() && !proto.eq_ignore_ascii_case("TCP") {
                continue;
            }
            if node_port != 0 && !INTERNAL_PORTS.contains(&node_port) {
                ports.insert(node_port);
            }
            if kind == "LoadBalancer" && svc_port != 0 && !INTERNAL_PORTS.contains(&svc_port) {
                ports.insert(svc_port);
            }
        }
    }
    ports
}
