use std::fs;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use anyhow::{Context, bail};
use kat_proto::k8s::{self, CHUNK, K8sMsg};

use super::{
    ConnGuard, DEFAULT_API_PORT, MAX_CONNS, api_socket_path, connect_handshake, proxy_socket_path,
};

pub(super) fn set_nonblock_cloexec(fd: RawFd) -> io::Result<()> {
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let fd_flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if fd_flags < 0 {
        return Err(io::Error::last_os_error());
    }
    if unsafe { libc::fcntl(fd, libc::F_SETFD, fd_flags | libc::FD_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(super) fn wakeup_pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [-1 as libc::c_int; 2];
    if unsafe { libc::pipe(fds.as_mut_ptr()) } < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: freshly created pipe descriptors checked >= 0.
    let r = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let w = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    set_nonblock_cloexec(r.as_raw_fd())?;
    set_nonblock_cloexec(w.as_raw_fd())?;
    Ok((r, w))
}

pub(super) fn wake_and_close(wake_w: &mut Option<OwnedFd>) {
    if let Some(w) = wake_w.take() {
        let _ = unsafe { libc::write(w.as_raw_fd(), [1u8].as_ptr().cast(), 1) };
        drop(w);
    }
}

pub(super) fn poll_readable_or_wake(fd: RawFd, wake_r: RawFd) -> io::Result<bool> {
    let mut pfds = [
        libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: wake_r,
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    loop {
        let n = unsafe { libc::poll(pfds.as_mut_ptr(), 2, -1) };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if pfds[1].revents != 0 {
            return Ok(false);
        }
        if pfds[0].revents != 0 {
            return Ok(true);
        }
    }
}

/// Relays `127.0.0.1:<port>` on macOS to `<home>/run/k8s-api.sock`, and
/// `<home>/run/k8s-proxy.sock` to the guest's `kubectl proxy`.
pub struct ApiProxy {
    pub port: u16,
    stop: Arc<AtomicBool>,
    wake_w: Option<OwnedFd>,
    thread: Option<JoinHandle<()>>,
    rest: Option<RestProxy>,
}

impl ApiProxy {
    pub fn start(home: &Path) -> io::Result<ApiProxy> {
        let rest = RestProxy::start(home)?;
        let api_socket = api_socket_path(home);
        let listener = TcpListener::bind(("127.0.0.1", DEFAULT_API_PORT))
            .or_else(|_| TcpListener::bind(("127.0.0.1", 0)))?;
        set_nonblock_cloexec(listener.as_raw_fd())?;
        let port = listener.local_addr()?.port();
        let (wake_r, wake_w) = wakeup_pipe()?;
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let active = Arc::new(AtomicUsize::new(0));
        let thread = thread::Builder::new()
            .name(format!("k8s-api-{port}"))
            .spawn(move || {
                loop {
                    if flag.load(Ordering::Acquire) {
                        return;
                    }
                    match poll_readable_or_wake(listener.as_raw_fd(), wake_r.as_raw_fd()) {
                        Ok(true) => {}
                        Ok(false) | Err(_) => return,
                    }
                    loop {
                        if flag.load(Ordering::Acquire) {
                            return;
                        }
                        let client = match listener.accept() {
                            Ok((c, _)) => c,
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                            Err(e) => {
                                eprintln!("katamaran: k8s api accept: {e}");
                                thread::sleep(Duration::from_millis(50));
                                break;
                            }
                        };
                        let _ = client.set_nonblocking(false);
                        let Some(guard) = ConnGuard::try_acquire(&active, MAX_CONNS) else {
                            eprintln!("katamaran: k8s api: connection limit ({MAX_CONNS}) reached");
                            continue;
                        };
                        let sock = api_socket.clone();
                        if let Err(e) =
                            thread::Builder::new()
                                .name("k8s-api-conn".into())
                                .spawn(move || {
                                    let _guard = guard;
                                    let _ = relay_tcp_to_unix(client, &sock);
                                })
                        {
                            eprintln!("katamaran: k8s api spawn worker: {e}");
                        }
                    }
                }
            })?;
        Ok(ApiProxy {
            port,
            stop,
            wake_w: Some(wake_w),
            thread: Some(thread),
            rest: Some(rest),
        })
    }

    pub fn rest_socket(&self) -> Option<&Path> {
        self.rest.as_ref().map(|r| r.path.as_path())
    }

    pub fn stop(&mut self) {
        self.stop.store(true, Ordering::Release);
        wake_and_close(&mut self.wake_w);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
        self.rest = None;
    }
}

/// Serves `<home>/run/k8s-proxy.sock`, each connection relayed to the
/// guest's root-only `kubectl proxy` Unix socket via `K8sMsg::Proxy`.
pub(super) struct RestProxy {
    pub(super) path: PathBuf,
    stop: Arc<AtomicBool>,
    wake_w: Option<OwnedFd>,
    thread: Option<JoinHandle<()>>,
}

impl RestProxy {
    pub(super) fn start(home: &Path) -> io::Result<RestProxy> {
        use std::os::unix::net::UnixListener;

        let path = proxy_socket_path(home);
        let _ = fs::remove_file(&path);
        let listener = UnixListener::bind(&path)?;
        if let Err(e) = fs::set_permissions(&path, fs::Permissions::from_mode(0o600)) {
            let _ = fs::remove_file(&path);
            return Err(e);
        }
        if let Err(e) = set_nonblock_cloexec(listener.as_raw_fd()) {
            let _ = fs::remove_file(&path);
            return Err(e);
        }
        let (wake_r, wake_w) = match wakeup_pipe() {
            Ok(p) => p,
            Err(e) => {
                let _ = fs::remove_file(&path);
                return Err(e);
            }
        };
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let home = home.to_path_buf();
        let active = Arc::new(AtomicUsize::new(0));
        let thread = match thread::Builder::new()
            .name("k8s-rest".into())
            .spawn(move || {
                loop {
                    if flag.load(Ordering::Acquire) {
                        return;
                    }
                    match poll_readable_or_wake(listener.as_raw_fd(), wake_r.as_raw_fd()) {
                        Ok(true) => {}
                        Ok(false) | Err(_) => return,
                    }
                    loop {
                        if flag.load(Ordering::Acquire) {
                            return;
                        }
                        let client = match listener.accept() {
                            Ok((c, _)) => c,
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                            Err(e) => {
                                eprintln!("katamaran: k8s rest accept: {e}");
                                thread::sleep(Duration::from_millis(50));
                                break;
                            }
                        };
                        let _ = client.set_nonblocking(false);
                        if !crate::peer_is_current_user(&client) {
                            eprintln!("katamaran: k8s rest: rejecting peer with mismatched UID");
                            continue;
                        }
                        let Some(guard) = ConnGuard::try_acquire(&active, MAX_CONNS) else {
                            eprintln!(
                                "katamaran: k8s rest: connection limit ({MAX_CONNS}) reached"
                            );
                            continue;
                        };
                        let home = home.clone();
                        if let Err(e) =
                            thread::Builder::new()
                                .name("k8s-rest-conn".into())
                                .spawn(move || {
                                    let _guard = guard;
                                    if let Err(e) = relay_k8s_proxy(&home, client) {
                                        eprintln!("katamaran: k8s rest: {e:#}");
                                    }
                                })
                        {
                            eprintln!("katamaran: k8s rest spawn worker: {e}");
                        }
                    }
                }
            }) {
            Ok(t) => t,
            Err(e) => {
                let _ = fs::remove_file(&path);
                return Err(e);
            }
        };
        Ok(RestProxy {
            path,
            stop,
            wake_w: Some(wake_w),
            thread: Some(thread),
        })
    }
}

impl Drop for RestProxy {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        wake_and_close(&mut self.wake_w);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
        let _ = fs::remove_file(&self.path);
    }
}

/// A byte stream the k8s relays can split into a reader and a writer.
pub trait Duplex: Read + Write + Send + Sized + 'static {
    fn try_clone(&self) -> io::Result<Self>;
    fn shutdown(&self, how: Shutdown) -> io::Result<()>;
}

impl Duplex for TcpStream {
    fn try_clone(&self) -> io::Result<Self> {
        TcpStream::try_clone(self)
    }
    fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        TcpStream::shutdown(self, how)
    }
}

impl Duplex for UnixStream {
    fn try_clone(&self) -> io::Result<Self> {
        UnixStream::try_clone(self)
    }
    fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        UnixStream::shutdown(self, how)
    }
}

impl Drop for ApiProxy {
    fn drop(&mut self) {
        self.stop();
    }
}

fn relay_tcp_to_unix(client: TcpStream, sock: &Path) -> io::Result<()> {
    let _ = client.set_nodelay(true);
    let upstream = UnixStream::connect(sock)?;
    let (mut c_read, mut u_write) = (client.try_clone()?, upstream.try_clone()?);
    let up = thread::Builder::new()
        .name("k8s-api-up".into())
        .spawn(move || {
            let _ = io::copy(&mut c_read, &mut u_write);
            let _ = u_write.shutdown(Shutdown::Write);
        })?;
    let (mut u_read, mut c_write) = (upstream, client);
    let _ = io::copy(&mut u_read, &mut c_write);
    let _ = c_write.shutdown(Shutdown::Write);
    let _ = up.join();
    Ok(())
}

/// Forward a local TCP port on macOS directly to `guest_addr:guest_port`
/// (e.g. a Pod IP `10.42.x.x` or ClusterIP Service `10.43.x.x`) over vsock.
pub fn forward_guest_tcp(
    home: &Path,
    guest_addr: String,
    guest_port: u16,
    local_port: u16,
) -> anyhow::Result<()> {
    let listener = crate::net::LoopbackTcpListener::bind(local_port)
        .with_context(|| format!("bind 127.0.0.1:{local_port}"))?;
    let bound = listener.local_addr()?.port();
    println!("Forwarding 127.0.0.1:{bound} -> {guest_addr}:{guest_port} (Ctrl-C to stop)");
    let active = Arc::new(AtomicUsize::new(0));
    loop {
        let client = match listener.accept() {
            Ok((c, _)) => c,
            Err(e) => {
                eprintln!("katamaran: k8s forward accept: {e}");
                thread::sleep(Duration::from_millis(50));
                continue;
            }
        };
        let Some(guard) = ConnGuard::try_acquire(&active, MAX_CONNS) else {
            eprintln!("katamaran: k8s forward: connection limit ({MAX_CONNS}) reached");
            continue;
        };
        let home = home.to_path_buf();
        let addr = guest_addr.clone();
        if let Err(e) = thread::Builder::new()
            .name("k8s-fwd-conn".into())
            .spawn(move || {
                let _guard = guard;
                let _ = client.set_nodelay(true);
                if let Err(e) = relay_k8s_connect(&home, client, &addr, guest_port) {
                    eprintln!("katamaran: k8s forward {addr}:{guest_port}: {e}");
                }
            })
        {
            eprintln!("katamaran: k8s forward spawn worker: {e}");
        }
    }
}

pub fn relay_k8s_connect<S: Duplex>(
    home: &Path,
    client: S,
    addr: &str,
    port: u16,
) -> anyhow::Result<()> {
    relay_k8s_stream(
        home,
        client,
        &K8sMsg::Connect {
            addr: addr.into(),
            port,
        },
    )
}

pub fn relay_k8s_proxy<S: Duplex>(home: &Path, client: S) -> anyhow::Result<()> {
    relay_k8s_stream(home, client, &K8sMsg::Proxy)
}

fn relay_k8s_stream<S: Duplex>(home: &Path, client: S, req: &K8sMsg) -> anyhow::Result<()> {
    let (mut sock, _) = connect_handshake(home)?;
    k8s::write(&mut sock, req)?;
    match k8s::read(&mut sock)? {
        Some(K8sMsg::Done) => {}
        Some(K8sMsg::Error(e)) => bail!("{e}"),
        other => bail!("unexpected connect reply {other:?}"),
    }
    let mut sock_write = sock.try_clone()?;
    let mut client_read = client.try_clone()?;
    let up = thread::Builder::new()
        .name("k8s-fwd-up".into())
        .spawn(move || {
            let mut buf = vec![0u8; CHUNK];
            loop {
                match client_read.read(&mut buf) {
                    Ok(0) => {
                        let _ = k8s::write(&mut sock_write, &K8sMsg::DataEnd);
                        return;
                    }
                    Ok(n) => {
                        if k8s::write(&mut sock_write, &K8sMsg::Data(buf[..n].to_vec())).is_err() {
                            return;
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => {
                        let _ = k8s::write(&mut sock_write, &K8sMsg::DataEnd);
                        return;
                    }
                }
            }
        })
        .context("spawn k8s forward reader")?;
    let mut client_write = client;
    let mut clean_eof = false;
    loop {
        match k8s::read(&mut sock) {
            Ok(Some(K8sMsg::Data(d))) => {
                if client_write.write_all(&d).is_err() {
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
        let _ = client_write.shutdown(Shutdown::Write);
    } else {
        let _ = client_write.shutdown(Shutdown::Both);
    }
    let _ = up.join();
    Ok(())
}
