use std::collections::BTreeSet;
use std::io;
#[cfg(test)]
use std::net::TcpStream;
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
#[cfg(test)]
use std::os::fd::RawFd;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
#[cfg(test)]
use std::sync::Mutex;

/// Whether `addr` is assigned to a loopback interface (`lo0`), so listening
/// on it cannot expose a port to the network.
pub fn is_loopback_interface_addr(addr: Ipv4Addr) -> bool {
    let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
    if unsafe { libc::getifaddrs(&mut head) } != 0 {
        return addr.is_loopback();
    }
    let mut found = false;
    let mut cur = head;
    while !cur.is_null() {
        // SAFETY: `cur` walks the list `getifaddrs` returned, freed below.
        let ifa = unsafe { &*cur };
        cur = ifa.ifa_next;
        if ifa.ifa_addr.is_null()
            || ifa.ifa_flags & libc::IFF_LOOPBACK as libc::c_uint == 0
            || i32::from(unsafe { (*ifa.ifa_addr).sa_family }) != libc::AF_INET
        {
            continue;
        }
        // SAFETY: an AF_INET `ifa_addr` points at a `sockaddr_in`.
        let sin = unsafe { &*ifa.ifa_addr.cast::<libc::sockaddr_in>() };
        if Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr)) == addr {
            found = true;
            break;
        }
    }
    unsafe { libc::freeifaddrs(head) };
    found
}

/// TCP listeners on `<addr>:<port>` for each Mac address forwards use
/// (`127.0.0.1` by default, see `forward_addresses`).
///
/// On macOS, XNU's default receive model (`net.inet.ip.check_interface`) can
/// accept packets for a non-127/8 `lo0` alias arriving on a physical interface,
/// so specific-address alias sockets are also scoped to `lo0` via `IP_BOUND_IF`
/// before binding and validated per accepted peer in [`Self::accept_on`].
///
/// Below port 1024, XNU rejects unprivileged binds on specific addresses such
/// as `127.0.0.1`, while permitting wildcard (`0.0.0.0`) binds, and only one
/// wildcard socket can own a port. When binding a low port is denied, fall back
/// to a single `0.0.0.0:<port>` socket scoped to `lo0` via `IP_BOUND_IF`, and
/// drop any accepted connection whose local address is not one of the forward
/// addresses or whose remote address is not loopback.
pub struct LoopbackTcpListener {
    inner: Vec<TcpListener>,
    /// The addresses this listener is bound for.
    addrs: Vec<Ipv4Addr>,
    /// Per-socket flag indicating whether accepted connections must pass
    /// [`is_allowed_v4_pair`] (true for the macOS `0.0.0.0` wildcard fallback
    /// and for specific-address alias sockets).
    pub(super) filter_endpoints: Vec<bool>,
}

/// Parts returned by [`LoopbackTcpListener::into_parts`]: `(listener, filter_endpoints)`
/// pairs and the allowed IPv4 loopback/alias addresses.
pub type ListenerParts = (Vec<(TcpListener, bool)>, Vec<Ipv4Addr>);

/// Result of a single underlying `accept()` call on [`LoopbackTcpListener`].
#[cfg(test)]
pub enum AcceptOne {
    /// Accepted a connection whose local and peer addresses passed filtering.
    Accepted(TcpStream, SocketAddr),
    /// Accepted and dropped a connection rejected by the loopback endpoint filter.
    Rejected,
}

/// Why [`LoopbackTcpListener::bind_on_reserved`] failed.
#[derive(Debug)]
pub(crate) enum BindError {
    CapacityExhausted,
    Io(io::Error),
}

impl LoopbackTcpListener {
    pub fn bind(port: u16) -> io::Result<Self> {
        Self::bind_on(&[Ipv4Addr::LOCALHOST], port)
    }

    /// Listen on `port` of each of `addrs`. An address not assigned to a
    /// loopback interface is skipped, so a typo never opens a port to the
    /// network; so is one whose port is taken, as long as one address binds.
    pub fn bind_on(addrs: &[Ipv4Addr], port: u16) -> io::Result<Self> {
        Self::bind_on_inner(addrs, port, false, &mut || Some(()))
            .map(|(l, _)| l)
            .map_err(|e| match e {
                BindError::Io(io_err) => io_err,
                BindError::CapacityExhausted => unreachable!(),
            })
    }

    /// Like [`Self::bind_on`], but acquires one reservation via `acquire_slot`
    /// before opening each socket and drops failed or discarded reservations
    /// (including when switching to a single macOS privileged wildcard socket).
    pub(crate) fn bind_on_reserved<P>(
        addrs: &[Ipv4Addr],
        port: u16,
        mut acquire_slot: impl FnMut() -> Option<P>,
    ) -> Result<(Self, Vec<P>), BindError> {
        Self::bind_on_inner(addrs, port, false, &mut acquire_slot)
    }

    pub(super) fn bind_on_inner<P>(
        addrs: &[Ipv4Addr],
        port: u16,
        force_lo0_scope: bool,
        acquire_slot: &mut impl FnMut() -> Option<P>,
    ) -> Result<(Self, Vec<P>), BindError> {
        let mut seen = BTreeSet::new();
        let addrs: Vec<Ipv4Addr> = addrs
            .iter()
            .copied()
            .filter(|a| seen.insert(*a) && is_loopback_interface_addr(*a))
            .collect();
        if addrs.is_empty() {
            return Err(BindError::Io(io::Error::new(
                io::ErrorKind::AddrNotAvailable,
                "no forward address is assigned to lo0",
            )));
        }
        Self::bind_eligible_addrs_reserved(
            addrs,
            port,
            force_lo0_scope,
            acquire_slot,
            &mut bind_specific,
        )
    }

    pub(super) fn bind_eligible_addrs_reserved<P>(
        addrs: Vec<Ipv4Addr>,
        port: u16,
        force_lo0_scope: bool,
        acquire_slot: &mut impl FnMut() -> Option<P>,
        bind_fn: &mut impl FnMut(Ipv4Addr, u16, bool) -> io::Result<TcpListener>,
    ) -> Result<(Self, Vec<P>), BindError> {
        let mut inner = Vec::with_capacity(addrs.len());
        let mut permits = Vec::with_capacity(addrs.len());
        let mut bound = Vec::with_capacity(addrs.len());
        let mut filter_endpoints = Vec::with_capacity(addrs.len());
        let mut failed = Vec::new();
        let mut bind_port = port;
        for (idx, &a) in addrs.iter().enumerate() {
            let is_alias = a != Ipv4Addr::LOCALHOST;
            let scope_lo0 = is_alias || force_lo0_scope;
            let Some(slot) = acquire_slot() else {
                if inner.is_empty() {
                    return Err(BindError::CapacityExhausted);
                }
                // Probe remaining addresses one at a time without closing the
                // already-bound listeners: Tokio accept tasks use `watch`
                // channels for shutdown (zero wakeup-pipe FDs), so one temporary
                // probe socket checks whether any remaining address is still
                // eligible before rejecting with `CapacityExhausted`.
                for &rem in &addrs[idx..] {
                    let rem_scope = rem != Ipv4Addr::LOCALHOST || force_lo0_scope;
                    match bind_fn(rem, bind_port, rem_scope) {
                        Ok(probe_listener) => {
                            drop(probe_listener);
                            drop(inner);
                            drop(permits);
                            return Err(BindError::CapacityExhausted);
                        }
                        #[cfg(target_os = "macos")]
                        Err(e)
                            if port > 0
                                && port < 1024
                                && e.kind() == io::ErrorKind::PermissionDenied =>
                        {
                            drop(inner);
                            let keep = permits.pop().expect("inner is non-empty");
                            drop(permits);
                            let wildcard = match bind_darwin_lo0(Ipv4Addr::UNSPECIFIED, port) {
                                Ok(l) => l,
                                Err(we) => {
                                    drop(keep);
                                    return Err(BindError::Io(we));
                                }
                            };
                            return Ok((
                                Self {
                                    inner: vec![wildcard],
                                    addrs,
                                    filter_endpoints: vec![true],
                                },
                                vec![keep],
                            ));
                        }
                        Err(e) => failed.push((rem, e)),
                    }
                }
                break;
            };
            match bind_fn(a, bind_port, scope_lo0) {
                Ok(l) => {
                    if bind_port == 0 {
                        bind_port = match l.local_addr() {
                            Ok(sa) => sa.port(),
                            Err(e) => {
                                drop(l);
                                drop(slot);
                                drop(inner);
                                drop(permits);
                                return Err(BindError::Io(e));
                            }
                        };
                    }
                    inner.push(l);
                    permits.push(slot);
                    bound.push(a);
                    filter_endpoints.push(scope_lo0);
                }
                #[cfg(target_os = "macos")]
                Err(e)
                    if port > 0 && port < 1024 && e.kind() == io::ErrorKind::PermissionDenied =>
                {
                    drop(inner);
                    drop(permits);
                    let wildcard = match bind_darwin_lo0(Ipv4Addr::UNSPECIFIED, port) {
                        Ok(l) => l,
                        Err(we) => {
                            drop(slot);
                            return Err(BindError::Io(we));
                        }
                    };
                    return Ok((
                        Self {
                            inner: vec![wildcard],
                            addrs,
                            filter_endpoints: vec![true],
                        },
                        vec![slot],
                    ));
                }
                Err(e) => {
                    drop(slot);
                    failed.push((a, e));
                }
            }
        }
        if inner.is_empty() {
            return Err(BindError::Io(failed.swap_remove(0).1));
        }
        for (a, e) in failed {
            eprintln!("katamaran: cannot listen on {a}:{port} ({e}); skipped");
        }
        Ok((
            Self {
                inner,
                addrs: bound,
                filter_endpoints,
            },
            permits,
        ))
    }

    #[cfg(test)]
    pub(crate) fn from_listeners_filtered_for_test(
        inner: Vec<TcpListener>,
        addrs: Vec<Ipv4Addr>,
        filter_endpoints: Vec<bool>,
    ) -> Self {
        assert_eq!(inner.len(), filter_endpoints.len());
        Self {
            inner,
            addrs,
            filter_endpoints,
        }
    }

    pub fn addrs(&self) -> &[Ipv4Addr] {
        &self.addrs
    }

    pub fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
        self.inner
            .iter()
            .try_for_each(|l| l.set_nonblocking(nonblocking))
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner[0].local_addr()
    }

    /// The listening sockets, to poll; accept with [`Self::accept_one_on`] or
    /// [`Self::accept_on`].
    #[cfg(test)]
    pub fn raw_fds(&self) -> Vec<RawFd> {
        self.inner.iter().map(AsRawFd::as_raw_fd).collect()
    }

    #[cfg(test)]
    pub fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        self.accept_on(0)
    }

    /// Perform one underlying `accept()` on the `i`th socket of
    /// [`Self::raw_fds`]. Connections dropped by endpoint filtering return
    /// [`AcceptOne::Rejected`] rather than looping internally, so callers can
    /// bound accept batches and observe shutdown flags even under a flood of
    /// rejected peers.
    #[cfg(test)]
    pub fn accept_one_on(&self, i: usize) -> io::Result<AcceptOne> {
        let (stream, peer) = self.inner[i].accept()?;
        if !self.filter_endpoints[i] {
            return Ok(AcceptOne::Accepted(stream, peer));
        }
        if let Ok(local) = stream.local_addr()
            && is_allowed_v4_pair(&self.addrs, local, peer)
        {
            return Ok(AcceptOne::Accepted(stream, peer));
        }
        let _ = stream.shutdown(std::net::Shutdown::Both);
        Ok(AcceptOne::Rejected)
    }

    /// Consume this wrapper and yield its `(listener, filter_endpoints)` pairs
    /// along with the allowed IPv4 addresses, after setting `nonblocking(true)`.
    pub fn into_parts(self) -> io::Result<ListenerParts> {
        self.set_nonblocking(true)?;
        Ok((
            self.inner.into_iter().zip(self.filter_endpoints).collect(),
            self.addrs,
        ))
    }

    pub fn is_allowed_v4_endpoint(
        allowed: &[Ipv4Addr],
        local: SocketAddr,
        peer: SocketAddr,
    ) -> bool {
        is_allowed_v4_pair(allowed, local, peer)
    }

    /// Accept on the `i`th socket of [`Self::raw_fds`], skipping rejected peers.
    #[cfg(test)]
    pub fn accept_on(&self, i: usize) -> io::Result<(TcpStream, SocketAddr)> {
        loop {
            if let AcceptOne::Accepted(stream, peer) = self.accept_one_on(i)? {
                return Ok((stream, peer));
            }
        }
    }
}

pub(super) fn bind_specific(
    addr: Ipv4Addr,
    port: u16,
    scope_to_lo0: bool,
) -> io::Result<TcpListener> {
    #[cfg(target_os = "macos")]
    if scope_to_lo0 {
        return bind_darwin_lo0(addr, port);
    }
    let _ = scope_to_lo0;
    TcpListener::bind((addr, port))
}

/// A connection filtered listeners keep: strictly `AF_INET` IPv4 (rejecting
/// `::1` and IPv4-mapped IPv6 `::ffff:*`) to one of `allowed`, from loopback
/// or from a `lo0` address (a client of an `lo0` alias has that alias or
/// another `lo0` address as its source).
pub(super) fn is_allowed_v4_pair(
    allowed: &[Ipv4Addr],
    local: SocketAddr,
    peer: SocketAddr,
) -> bool {
    is_allowed_v4_pair_with(allowed, local, peer, is_loopback_interface_addr)
}

pub(super) fn is_allowed_v4_pair_with(
    allowed: &[Ipv4Addr],
    local: SocketAddr,
    peer: SocketAddr,
    is_lo_addr: impl FnOnce(Ipv4Addr) -> bool,
) -> bool {
    matches!(
        (local, peer),
        (SocketAddr::V4(l), SocketAddr::V4(p))
            if allowed.contains(l.ip())
                && (p.ip().is_loopback() || allowed.contains(p.ip()) || is_lo_addr(*p.ip()))
    )
}

#[cfg(target_os = "macos")]
pub(super) const IP_BOUND_IF: libc::c_int = 25;

#[cfg(target_os = "macos")]
pub(super) fn bind_darwin_lo0(ip: Ipv4Addr, port: u16) -> io::Result<TcpListener> {
    let lo0 = unsafe { libc::if_nametoindex(c"lo0".as_ptr()) };
    if lo0 == 0 {
        return Err(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            "lo0 interface not found",
        ));
    }

    let raw = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0) };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `raw` is a fresh open socket descriptor owned by this function.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };

    let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFD) };
    if flags < 0
        || unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, flags | libc::FD_CLOEXEC) } < 0
    {
        return Err(io::Error::last_os_error());
    }

    if !ip.is_unspecified() {
        let one: libc::c_int = 1;
        if unsafe {
            libc::setsockopt(
                fd.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_REUSEADDR,
                (&one as *const libc::c_int).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        } < 0
        {
            return Err(io::Error::last_os_error());
        }
    }

    let if_idx: libc::c_uint = lo0;
    if unsafe {
        libc::setsockopt(
            fd.as_raw_fd(),
            libc::IPPROTO_IP,
            IP_BOUND_IF,
            (&if_idx as *const libc::c_uint).cast(),
            std::mem::size_of::<libc::c_uint>() as libc::socklen_t,
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }

    let addr = libc::sockaddr_in {
        sin_len: std::mem::size_of::<libc::sockaddr_in>() as u8,
        sin_family: libc::AF_INET as libc::sa_family_t,
        sin_port: port.to_be(),
        sin_addr: libc::in_addr {
            s_addr: u32::from(ip).to_be(),
        },
        sin_zero: [0; 8],
    };
    if unsafe {
        libc::bind(
            fd.as_raw_fd(),
            (&addr as *const libc::sockaddr_in).cast(),
            std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }

    if unsafe { libc::listen(fd.as_raw_fd(), 128) } < 0 {
        return Err(io::Error::last_os_error());
    }

    Ok(TcpListener::from(fd))
}

/// Hand out distinct privileged ports in `512..=1023` across parallel tests
/// without opening a throwaway probe socket (which a parallel test subprocess
/// could inherit during macOS's non-atomic `socket()` + `FIOCLEX` window).
#[cfg(test)]
pub(crate) fn try_test_low_port<T, E: std::fmt::Debug>(
    mut f: impl FnMut(u16) -> Result<T, E>,
) -> (u16, T) {
    static NEXT: Mutex<u16> = Mutex::new(1023);
    let mut last_err = None;
    for _ in 0..512 {
        let port = {
            let mut next = NEXT.lock().unwrap_or_else(|e| e.into_inner());
            let p = *next;
            *next = if p <= 512 { 1023 } else { p - 1 };
            p
        };
        match f(port) {
            Ok(v) => return (port, v),
            Err(e) => last_err = Some(e),
        }
    }
    panic!("no free privileged port in 512..=1023: {last_err:?}");
}
