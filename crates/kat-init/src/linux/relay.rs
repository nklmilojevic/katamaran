//! Serves a guest Unix socket on a vsock port. libkrun listens on a Unix
//! socket on the Mac and connects each client to this port.

use super::sys::{self, ConnGuard};
use std::io;
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::thread;
use std::time::{Duration, Instant};

const MAX_CONNS: usize = 256;
const ACCEPT_ERR_BACKOFF: Duration = Duration::from_millis(50);
const DIAL_TIMEOUT: Duration = Duration::from_secs(5);

fn serve_vsock(
    port: u32,
    name: String,
    handler: impl Fn(OwnedFd) + Send + Sync + 'static,
) -> io::Result<()> {
    let listener = sys::vsock_listen(port)?;
    let handler = Arc::new(handler);
    let active = Arc::new(AtomicUsize::new(0));
    thread::Builder::new().name(name).spawn(move || {
        loop {
            match sys::vsock_accept_host(&listener) {
                Ok(conn) => {
                    let Some(guard) = ConnGuard::try_acquire(&active, MAX_CONNS) else {
                        eprintln!("kat-init: relay {port}: connection limit ({MAX_CONNS}) reached");
                        continue;
                    };
                    let handler = handler.clone();
                    let spawned = thread::Builder::new()
                        .name(format!("relay-{port}-conn"))
                        .spawn(move || {
                            let _guard = guard;
                            handler(conn);
                        });
                    if let Err(e) = spawned {
                        eprintln!("kat-init: relay {port}: spawn: {e}");
                    }
                }
                Err(e) => {
                    eprintln!("kat-init: accept on vsock {port}: {e}");
                    thread::sleep(ACCEPT_ERR_BACKOFF);
                }
            }
        }
    })?;
    Ok(())
}

pub fn serve_unix_on_vsock(port: u32, target: &'static str) -> io::Result<()> {
    serve_vsock(port, format!("relay-{port}"), move |conn| {
        if let Err(e) = relay(conn, target) {
            eprintln!("kat-init: relay {port} -> {target}: {e}");
        }
    })
}

fn relay(conn: OwnedFd, target: &str) -> io::Result<()> {
    relay_with_timeout(conn, target, DIAL_TIMEOUT)
}

fn relay_with_timeout(conn: OwnedFd, target: &str, dial_timeout: Duration) -> io::Result<()> {
    // A vsock fd supports read, write and shutdown like any stream socket.
    let client = UnixStream::from(conn);
    let upstream =
        crate::unix_connect::connect_unix_until(Path::new(target), Instant::now() + dial_timeout)?;
    let (mut c_read, mut u_write) = (client.try_clone()?, upstream.try_clone()?);
    let up = thread::Builder::new()
        .name("relay-up".into())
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

/// Serves a guest TCP endpoint (e.g. `127.0.0.1:6443`) on a vsock port.
pub fn serve_tcp_on_vsock(port: u32, target: &'static str) -> io::Result<()> {
    serve_vsock(port, format!("relay-tcp-{port}"), move |conn| {
        let _ = relay_tcp(conn, target);
    })
}

fn relay_tcp(conn: OwnedFd, target: &str) -> io::Result<()> {
    let client = UnixStream::from(conn);
    let addr = target.to_socket_addrs()?.next().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("no address for {target}"),
        )
    })?;
    let upstream = TcpStream::connect_timeout(&addr, DIAL_TIMEOUT)?;
    let _ = upstream.set_nodelay(true);
    let (mut c_read, mut u_write) = (client.try_clone()?, upstream.try_clone()?);
    let up = thread::Builder::new()
        .name("relay-tcp-up".into())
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::ffi::OsStrExt;

    #[test]
    fn relay_unix_times_out_when_target_backlog_is_full() {
        let path =
            std::env::temp_dir().join(format!("kat-relay-backlog-{}.sock", std::process::id()));
        let _ = fs::remove_file(&path);
        let bytes = path.as_os_str().as_bytes();
        let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        for (dst, &src) in addr.sun_path.iter_mut().zip(bytes) {
            *dst = src as libc::c_char;
        }
        let addr_len = (std::mem::offset_of!(libc::sockaddr_un, sun_path) + bytes.len() + 1)
            as libc::socklen_t;

        let listen_fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
        assert!(listen_fd >= 0);
        let listen_fd = unsafe { OwnedFd::from_raw_fd(listen_fd) };
        assert_eq!(
            unsafe {
                libc::bind(
                    listen_fd.as_raw_fd(),
                    (&addr as *const libc::sockaddr_un).cast(),
                    addr_len,
                )
            },
            0
        );
        assert_eq!(unsafe { libc::listen(listen_fd.as_raw_fd(), 1) }, 0);

        let mut held = Vec::new();
        let mut backlog_full = false;
        for _ in 0..64 {
            match crate::unix_connect::connect_unix_until(
                &path,
                Instant::now() + Duration::from_millis(30),
            ) {
                Ok(stream) => held.push(stream),
                Err(e)
                    if e.kind() == io::ErrorKind::TimedOut
                        || e.raw_os_error() == Some(libc::ECONNREFUSED) =>
                {
                    backlog_full = true;
                    break;
                }
                Err(e) => panic!("unexpected connect error while filling backlog: {e}"),
            }
        }
        assert!(backlog_full, "expected listener backlog to fill");

        let path_str = path.to_str().unwrap();
        let (_peer, client) = UnixStream::pair().unwrap();
        let start = Instant::now();
        let err = relay_with_timeout(OwnedFd::from(client), path_str, Duration::from_millis(50))
            .unwrap_err();
        assert!(
            err.kind() == io::ErrorKind::TimedOut || err.raw_os_error() == Some(libc::ECONNREFUSED),
            "unexpected relay error: {err}"
        );
        assert!(start.elapsed() < Duration::from_millis(500));
        drop(held);
        drop(listen_fd);
        let _ = fs::remove_file(&path);
    }
}
