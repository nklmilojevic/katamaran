use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, Read, Write};
use std::net::Ipv4Addr;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use kat_proto::PortProto;

use super::SUN_PATH_MAX;
use super::forwarder::addrs_label;

/// Why a forwarder API call failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForwardError {
    /// gvproxy could not be reached yet (socket not up / transient I/O).
    Transient(String),
    /// The daemon's listener descriptor budget is currently full; retain the
    /// port and retry when another listener closes.
    CapacityExhausted(String),
    /// gvproxy or the host refused the port (e.g. already in use).
    Refused(String),
}

impl std::fmt::Display for ForwardError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ForwardError::Transient(m)
            | ForwardError::CapacityExhausted(m)
            | ForwardError::Refused(m) => f.write_str(m),
        }
    }
}

/// What the reconciler needs from gvproxy; a trait so tests can fake it.
pub trait ForwardApi {
    fn expose(&mut self, proto: PortProto, port: u16) -> Result<(), ForwardError>;
    fn unexpose(&mut self, proto: PortProto, port: u16) -> Result<(), ForwardError>;
    /// Re-verify or recreate an active forward whose previous `unexpose` failed
    /// ambiguously. Returns `Ok(())` once the forward is confirmed live again.
    fn ensure_exposed(&mut self, proto: PortProto, port: u16) -> Result<(), ForwardError> {
        match self.expose(proto, port) {
            Ok(()) => Ok(()),
            Err(ref e) if is_proxy_already_running(e) => Ok(()),
            Err(e) => Err(e),
        }
    }
    /// Whether a failed `expose` may still own upstream state (for example a
    /// gvproxy Unix listener whose rollback failed) that must be cleaned up via
    /// [`Self::unexpose`] when the guest removes the port.
    fn has_pending_cleanup(&self, _proto: PortProto, _port: u16) -> bool {
        false
    }
    /// Shared listener descriptor budget backing this API, if any, so the
    /// worker can wake and retry capacity-blocked ports when listeners close.
    fn listener_budget(&self) -> Option<crate::autofwd::RelayBudget> {
        None
    }
    /// The Mac addresses `port` is actually listening on (or configured to
    /// listen on when not yet active).
    fn port_addrs(&self, _proto: PortProto, _port: u16) -> Vec<Ipv4Addr> {
        vec![Ipv4Addr::LOCALHOST]
    }
    /// The Mac addresses `port` is actually listening on, for log lines.
    fn port_label(&self, proto: PortProto, port: u16) -> String {
        addrs_label(&self.port_addrs(proto, port))
    }
}

pub(super) fn is_proxy_already_running(err: &ForwardError) -> bool {
    matches!(
        err,
        ForwardError::Refused(msg) if msg.to_ascii_lowercase().contains("already running")
    )
}

pub(super) fn is_proxy_not_found(err: &ForwardError) -> bool {
    matches!(
        err,
        ForwardError::Refused(msg) if msg.to_ascii_lowercase().contains("proxy not found")
    )
}

/// gvproxy's forwarder API over its `-services` Unix socket.
pub struct GvproxyApi {
    pub socket: PathBuf,
    pub guest: Ipv4Addr,
    uncertain: BTreeSet<(PortProto, u16)>,
}

impl GvproxyApi {
    pub fn new(socket: PathBuf, guest: Ipv4Addr) -> Self {
        Self {
            socket,
            guest,
            uncertain: BTreeSet::new(),
        }
    }
}

impl ForwardApi for GvproxyApi {
    fn expose(&mut self, proto: PortProto, port: u16) -> Result<(), ForwardError> {
        let body = format!(
            r#"{{"local":"127.0.0.1:{port}","remote":"{}:{port}","protocol":"{}"}}"#,
            self.guest,
            proto.as_str()
        );
        match post(&self.socket, "/services/forwarder/expose", &body) {
            Ok(()) => {
                self.uncertain.remove(&(proto, port));
                Ok(())
            }
            Err(e @ ForwardError::Transient(_)) => {
                self.uncertain.insert((proto, port));
                Err(e)
            }
            Err(ref e) if is_proxy_already_running(e) => {
                if self.uncertain.remove(&(proto, port)) {
                    Ok(())
                } else {
                    Err(ForwardError::Refused(e.to_string()))
                }
            }
            Err(e) => {
                self.uncertain.remove(&(proto, port));
                Err(e)
            }
        }
    }

    fn unexpose(&mut self, proto: PortProto, port: u16) -> Result<(), ForwardError> {
        let body = format!(
            r#"{{"local":"127.0.0.1:{port}","protocol":"{}"}}"#,
            proto.as_str()
        );
        // gvproxy reports "proxy not found" when the listener is already gone,
        // e.g. a retry after the reply to a successful unexpose was lost.
        match post(&self.socket, "/services/forwarder/unexpose", &body) {
            Ok(()) => {
                self.uncertain.remove(&(proto, port));
                Ok(())
            }
            Err(ref e) if is_proxy_not_found(e) => {
                self.uncertain.remove(&(proto, port));
                Ok(())
            }
            Err(e) => {
                self.uncertain.insert((proto, port));
                Err(e)
            }
        }
    }

    fn has_pending_cleanup(&self, proto: PortProto, port: u16) -> bool {
        self.uncertain.contains(&(proto, port))
    }
}

impl GvproxyApi {
    /// Have gvproxy serve the guest's TCP `port` on the Unix socket `local`.
    /// Callers must handle stale-socket cleanup separately so retries never
    /// unlink a live socket whose first expose response was lost.
    fn expose_unix(&self, local: &Path, port: u16) -> Result<(), ForwardError> {
        if local.as_os_str().len() >= SUN_PATH_MAX {
            return Err(ForwardError::Refused(format!(
                "socket path {} is too long for macOS",
                local.display()
            )));
        }
        let Some(local_str) = local.to_str() else {
            return Err(ForwardError::Refused(format!(
                "socket path {} is not UTF-8",
                local.display()
            )));
        };
        let body = serde_json::json!({
            "local": local_str,
            "remote": format!("tcp://{}:{port}", self.guest),
            "protocol": "unix",
        });
        post(
            &self.socket,
            "/services/forwarder/expose",
            &body.to_string(),
        )
    }

    fn unexpose_unix(&self, local: &Path) -> Result<(), ForwardError> {
        let Some(local_str) = local.to_str() else {
            return Err(ForwardError::Refused(format!(
                "socket path {} is not UTF-8",
                local.display()
            )));
        };
        let body = serde_json::json!({ "local": local_str, "protocol": "unix" });
        post(
            &self.socket,
            "/services/forwarder/unexpose",
            &body.to_string(),
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UpstreamState {
    /// gvproxy is confirmed to be serving this port's Unix socket.
    Exposed,
    /// A previous expose, unexpose, or rollback returned an ambiguous error,
    /// so gvproxy may or may not still hold this pathname in its proxy map.
    Uncertain,
}

/// Published ports when the forward addresses are not just `127.0.0.1`.
/// gvproxy listens on one address per expose, and below port 1024 macOS
/// lets only one wildcard socket own a port, so gvproxy cannot serve
/// `127.0.0.1:443` and `172.16.1.200:443` at once. Instead gvproxy serves
/// the guest port on a Unix socket, and the daemon listens on every forward
/// address and relays to it.
pub struct AddressesApi {
    gvproxy: GvproxyApi,
    sockets: PathBuf,
    listeners: crate::autofwd::AutoForwards,
    upstream: BTreeMap<u16, UpstreamState>,
}

impl AddressesApi {
    /// `sockets` is the (private) directory for gvproxy's per-port sockets.
    #[cfg(test)]
    pub fn new(gvproxy: GvproxyApi, sockets: &Path, addrs: &[Ipv4Addr]) -> Self {
        Self::with_budget(
            gvproxy,
            sockets,
            addrs,
            crate::autofwd::RelayBudget::from_process_limits(),
        )
    }

    /// Like [`Self::new`], sharing `budget` with the daemon's automatic
    /// forwarder so combined relays respect one process-wide descriptor cap.
    pub fn with_budget(
        gvproxy: GvproxyApi,
        sockets: &Path,
        addrs: &[Ipv4Addr],
        budget: crate::autofwd::RelayBudget,
    ) -> Self {
        AddressesApi {
            gvproxy,
            sockets: sockets.to_path_buf(),
            listeners: crate::autofwd::AutoForwards::with_budget(
                crate::autofwd::Upstream::PerPort(sockets.to_path_buf()),
                addrs,
                budget,
            ),
            upstream: BTreeMap::new(),
        }
    }

    fn ensure_upstream_exposed(&mut self, port: u16, sock: &Path) -> Result<(), ForwardError> {
        if self.upstream.get(&port) == Some(&UpstreamState::Exposed) && sock.exists() {
            return Ok(());
        }
        // Only clean up a stale file left by an earlier crashed VM before the
        // first expose attempt for this port in this session; never unlink a
        // pathname whose live gvproxy registration may still exist.
        if !self.upstream.contains_key(&port) {
            let _ = fs::remove_file(sock);
        }
        match self.gvproxy.expose_unix(sock, port) {
            Ok(()) => {
                self.upstream.insert(port, UpstreamState::Exposed);
                Ok(())
            }
            Err(e @ ForwardError::Transient(_)) => {
                self.upstream.insert(port, UpstreamState::Uncertain);
                Err(e)
            }
            Err(ref e) if is_proxy_already_running(e) => {
                if sock.exists() {
                    // The previous expose succeeded in gvproxy before its reply
                    // was lost, and the socket pathname is still intact.
                    self.upstream.insert(port, UpstreamState::Exposed);
                    return Ok(());
                }
                // gvproxy still tracks the proxy but its pathname is missing;
                // explicitly remove the registration before recreating it.
                self.unexpose_upstream(port, sock)?;
                let _ = fs::remove_file(sock);
                match self.gvproxy.expose_unix(sock, port) {
                    Ok(()) => {
                        self.upstream.insert(port, UpstreamState::Exposed);
                        Ok(())
                    }
                    Err(e2 @ ForwardError::Transient(_)) => {
                        self.upstream.insert(port, UpstreamState::Uncertain);
                        Err(e2)
                    }
                    Err(e2) => Err(e2),
                }
            }
            Err(e) => {
                // If an earlier attempt left state uncertain and a dead socket
                // file is blocking bind, confirm gvproxy does not own it before
                // removing the file and retrying once.
                if self.upstream.get(&port) == Some(&UpstreamState::Uncertain) && sock.exists() {
                    match self.gvproxy.unexpose_unix(sock) {
                        Ok(()) => {
                            self.upstream.remove(&port);
                            let _ = fs::remove_file(sock);
                        }
                        Err(ref ue) if is_proxy_not_found(ue) => {
                            self.upstream.remove(&port);
                            let _ = fs::remove_file(sock);
                        }
                        Err(te @ ForwardError::Transient(_)) => return Err(te),
                        Err(_) => return Err(e),
                    }
                    return match self.gvproxy.expose_unix(sock, port) {
                        Ok(()) => {
                            self.upstream.insert(port, UpstreamState::Exposed);
                            Ok(())
                        }
                        Err(e2 @ ForwardError::Transient(_)) => {
                            self.upstream.insert(port, UpstreamState::Uncertain);
                            Err(e2)
                        }
                        Err(e2) => Err(e2),
                    };
                }
                Err(e)
            }
        }
    }

    fn unexpose_upstream(&mut self, port: u16, sock: &Path) -> Result<(), ForwardError> {
        match self.gvproxy.unexpose_unix(sock) {
            Ok(()) => {
                self.upstream.remove(&port);
                Ok(())
            }
            Err(ref e) if is_proxy_not_found(e) => {
                // Confirmed absent in gvproxy (e.g. a previous unexpose closed
                // the socket before its HTTP reply was lost).
                self.upstream.remove(&port);
                Ok(())
            }
            Err(e) => {
                self.upstream.insert(port, UpstreamState::Uncertain);
                Err(e)
            }
        }
    }
}

impl ForwardApi for AddressesApi {
    fn expose(&mut self, proto: PortProto, port: u16) -> Result<(), ForwardError> {
        if proto != PortProto::Tcp {
            return self.gvproxy.expose(proto, port);
        }
        let sock = crate::autofwd::Upstream::socket(&self.sockets, port);
        if self.listeners.contains(port) {
            // If an earlier unexpose was ambiguous, verify or recreate gvproxy's
            // Unix socket before reporting the already-bound listener healthy.
            return match self.ensure_upstream_exposed(port, &sock) {
                Ok(()) => Ok(()),
                Err(e @ ForwardError::Transient(_)) => Err(e),
                Err(e @ ForwardError::CapacityExhausted(_)) => Err(e),
                Err(e @ ForwardError::Refused(_)) => {
                    self.listeners.remove(port);
                    Err(e)
                }
            };
        }
        // Fail fast before creating a gvproxy Unix socket when fewer than the
        // minimum descriptors needed by any valid bind remain; `listeners.add`
        // below acquires exact per-socket permits and rolls back on failure.
        if let Err(crate::autofwd::AddError::CapacityExhausted(why)) =
            self.listeners.check_listener_capacity()
        {
            return Err(ForwardError::CapacityExhausted(why));
        }
        // Have gvproxy listen on the per-port Unix socket before opening the
        // Mac's TCP listeners, so the very first accepted connection never
        // races socket creation and transient gvproxy errors do not churn
        // TCP binds.
        self.ensure_upstream_exposed(port, &sock)?;
        match self.listeners.add(port) {
            Ok(_) => Ok(()),
            Err(crate::autofwd::AddError::CapacityExhausted(why)) => {
                if self.unexpose_upstream(port, &sock).is_ok() {
                    let _ = fs::remove_file(&sock);
                }
                Err(ForwardError::CapacityExhausted(why))
            }
            Err(crate::autofwd::AddError::Io(e)) => {
                if self.unexpose_upstream(port, &sock).is_ok() {
                    let _ = fs::remove_file(&sock);
                }
                Err(ForwardError::Refused(e.to_string()))
            }
        }
    }

    fn unexpose(&mut self, proto: PortProto, port: u16) -> Result<(), ForwardError> {
        if proto != PortProto::Tcp {
            return self.gvproxy.unexpose(proto, port);
        }
        let sock = crate::autofwd::Upstream::socket(&self.sockets, port);
        if self.listeners.remove(port) {
            // Closing the Mac listeners is the removal: the guest no longer
            // serves the port, so it is released on the Mac whatever gvproxy
            // says. If gvproxy cannot drop its private Unix socket,
            // `unexpose_upstream` marks it Uncertain so `Forwards::remove`
            // keeps it in `cleanup_pending` for quiet background retries; a
            // re-add cancels the retry and reconciles via
            // `ensure_upstream_exposed`, and `Drop` cleans up at session end.
            if self.unexpose_upstream(port, &sock).is_ok() {
                let _ = fs::remove_file(&sock);
            }
            return Ok(());
        }
        // No Mac listener (a refused port): this call only cleans up gvproxy's
        // socket, so report failures and let the worker retry.
        self.unexpose_upstream(port, &sock)?;
        let _ = fs::remove_file(&sock);
        Ok(())
    }

    fn ensure_exposed(&mut self, proto: PortProto, port: u16) -> Result<(), ForwardError> {
        if proto != PortProto::Tcp {
            return self.gvproxy.ensure_exposed(proto, port);
        }
        self.expose(proto, port)
    }

    fn has_pending_cleanup(&self, proto: PortProto, port: u16) -> bool {
        if proto != PortProto::Tcp {
            return self.gvproxy.has_pending_cleanup(proto, port);
        }
        self.upstream.contains_key(&port)
    }

    fn listener_budget(&self) -> Option<crate::autofwd::RelayBudget> {
        Some(self.listeners.budget().clone())
    }

    fn port_addrs(&self, proto: PortProto, port: u16) -> Vec<Ipv4Addr> {
        if proto != PortProto::Tcp {
            return vec![Ipv4Addr::LOCALHOST];
        }
        self.listeners
            .bound_addrs(port)
            .map(<[Ipv4Addr]>::to_vec)
            .unwrap_or_else(|| self.listeners.addrs().to_vec())
    }
}

impl Drop for AddressesApi {
    fn drop(&mut self) {
        let mut ports: BTreeSet<u16> = self.listeners.ports().into_iter().collect();
        ports.extend(self.upstream.keys().copied());
        self.listeners.clear();
        for port in ports {
            let _ = fs::remove_file(crate::autofwd::Upstream::socket(&self.sockets, port));
        }
    }
}

const API_IO_TIMEOUT: Duration = Duration::from_secs(5);
pub(super) const MAX_API_RESP_BYTES: usize = 64 * 1024;

pub(super) fn connect_unix_timeout(socket: &Path, timeout: Duration) -> io::Result<UnixStream> {
    use std::os::unix::ffi::OsStrExt;

    let path_bytes = socket.as_os_str().as_bytes();
    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    if path_bytes.len() >= addr.sun_path.len() || path_bytes.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unix socket path too long or contains NUL",
        ));
    }
    addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
    for (dst, &src) in addr.sun_path.iter_mut().zip(path_bytes.iter()) {
        *dst = src as libc::c_char;
    }
    let addr_len = (std::mem::offset_of!(libc::sockaddr_un, sun_path) + path_bytes.len() + 1)
        as libc::socklen_t;

    let fd_raw = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
    if fd_raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd_raw` is a valid freshly opened socket checked >= 0.
    let owned = unsafe { OwnedFd::from_raw_fd(fd_raw) };
    let fd_flags = unsafe { libc::fcntl(owned.as_raw_fd(), libc::F_GETFD) };
    if fd_flags < 0
        || unsafe {
            libc::fcntl(
                owned.as_raw_fd(),
                libc::F_SETFD,
                fd_flags | libc::FD_CLOEXEC,
            )
        } < 0
    {
        return Err(io::Error::last_os_error());
    }
    let fl = unsafe { libc::fcntl(owned.as_raw_fd(), libc::F_GETFL) };
    if fl < 0 || unsafe { libc::fcntl(owned.as_raw_fd(), libc::F_SETFL, fl | libc::O_NONBLOCK) } < 0
    {
        return Err(io::Error::last_os_error());
    }
    let rc = unsafe {
        libc::connect(
            owned.as_raw_fd(),
            (&raw const addr).cast::<libc::sockaddr>(),
            addr_len,
        )
    };
    if rc != 0 {
        let err = io::Error::last_os_error();
        if err.raw_os_error() != Some(libc::EINPROGRESS) && err.kind() != io::ErrorKind::WouldBlock
        {
            return Err(err);
        }
        let deadline = Instant::now() + timeout;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "unix socket connect timed out",
                ));
            }
            let mut pfd = libc::pollfd {
                fd: owned.as_raw_fd(),
                events: libc::POLLOUT,
                revents: 0,
            };
            let ms = left.as_millis().min(libc::c_int::MAX as u128) as libc::c_int;
            let prc = unsafe { libc::poll(&mut pfd, 1, ms) };
            if prc < 0 {
                let pe = io::Error::last_os_error();
                if pe.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(pe);
            }
            if prc == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "unix socket connect timed out",
                ));
            }
            let mut so_err: libc::c_int = 0;
            let mut so_len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
            if unsafe {
                libc::getsockopt(
                    owned.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_ERROR,
                    (&raw mut so_err).cast(),
                    &raw mut so_len,
                )
            } != 0
            {
                return Err(io::Error::last_os_error());
            }
            if so_err != 0 {
                return Err(io::Error::from_raw_os_error(so_err));
            }
            break;
        }
    }
    let stream = UnixStream::from(owned);
    stream.set_nonblocking(false)?;
    Ok(stream)
}

pub(super) fn post(socket: &Path, path: &str, body: &str) -> Result<(), ForwardError> {
    let send = || -> io::Result<String> {
        let mut s = connect_unix_timeout(socket, API_IO_TIMEOUT)?;
        s.set_read_timeout(Some(API_IO_TIMEOUT))?;
        s.set_write_timeout(Some(API_IO_TIMEOUT))?;
        s.write_all(http_post(path, body).as_bytes())?;
        let mut resp = String::new();
        (&s).take((MAX_API_RESP_BYTES + 1) as u64)
            .read_to_string(&mut resp)?;
        if resp.len() > MAX_API_RESP_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "gvproxy API response too large",
            ));
        }
        Ok(resp)
    };
    let resp = send().map_err(|e| ForwardError::Transient(format!("gvproxy API: {e}")))?;
    parse_response(&resp)
}

pub(super) fn http_post(path: &str, body: &str) -> String {
    format!(
        "POST {path} HTTP/1.1\r\nHost: gvproxy\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// `Ok` on a 200; `Refused` on a parsed non-200 HTTP response (whose body
/// carries gvproxy's error); `Transient` on a truncated or malformed response.
pub(super) fn parse_response(resp: &str) -> Result<(), ForwardError> {
    let Some((head, body)) = resp.split_once("\r\n\r\n") else {
        return Err(ForwardError::Transient(format!(
            "gvproxy API: malformed response {resp:?}"
        )));
    };
    let status_line = head.lines().next().unwrap_or("");
    let mut parts = status_line.split_whitespace();
    let version = parts.next().unwrap_or("");
    let status = if version.starts_with("HTTP/") {
        parts.next().and_then(|c| c.parse::<u16>().ok())
    } else {
        None
    };
    match status {
        Some(200) => Ok(()),
        Some(code) => {
            let body = body.trim();
            Err(ForwardError::Refused(if body.is_empty() {
                format!("HTTP {code}")
            } else {
                body.to_string()
            }))
        }
        None => Err(ForwardError::Transient(format!(
            "gvproxy API: malformed response {resp:?}"
        ))),
    }
}
