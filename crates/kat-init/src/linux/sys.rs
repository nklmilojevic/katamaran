//! Thin wrappers over the syscalls PID 1 needs.

use std::ffi::CString;
use std::fs;
use std::io::{self, Read, Write};
use std::mem;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

pub fn mount(
    src: &str,
    target: &str,
    fstype: &str,
    flags: libc::c_ulong,
    data: Option<&str>,
) -> io::Result<()> {
    mkdir(target)?;
    let src = CString::new(src)?;
    let target_c = CString::new(target)?;
    let fstype = CString::new(fstype)?;
    let data = data.map(CString::new).transpose()?;
    let rc = unsafe {
        libc::mount(
            src.as_ptr(),
            target_c.as_ptr(),
            fstype.as_ptr(),
            flags,
            data.as_ref()
                .map_or(std::ptr::null(), |d| d.as_ptr().cast()),
        )
    };
    if rc < 0 {
        let e = io::Error::last_os_error();
        return Err(io::Error::new(e.kind(), format!("mount {target}: {e}")));
    }
    Ok(())
}

/// Move an existing mount to `target`.
pub fn move_mount(src: &str, target: &str) -> io::Result<()> {
    mkdir(target)?;
    let src_c = CString::new(src)?;
    let target_c = CString::new(target)?;
    let rc = unsafe {
        libc::mount(
            src_c.as_ptr(),
            target_c.as_ptr(),
            std::ptr::null(),
            libc::MS_MOVE,
            std::ptr::null(),
        )
    };
    if rc < 0 {
        let e = io::Error::last_os_error();
        return Err(io::Error::new(
            e.kind(),
            format!("move {src} -> {target}: {e}"),
        ));
    }
    Ok(())
}

pub fn umount(target: &str) -> io::Result<()> {
    let c = CString::new(target)?;
    if unsafe { libc::umount2(c.as_ptr(), 0) } < 0 {
        let e = io::Error::last_os_error();
        return Err(io::Error::new(e.kind(), format!("umount {target}: {e}")));
    }
    Ok(())
}

pub fn umount_detach(target: &str) -> io::Result<()> {
    let c = CString::new(target)?;
    if unsafe { libc::umount2(c.as_ptr(), libc::MNT_DETACH) } < 0 {
        let e = io::Error::last_os_error();
        return Err(io::Error::new(
            e.kind(),
            format!("umount(MNT_DETACH) {target}: {e}"),
        ));
    }
    Ok(())
}

/// Unescape octal escape sequences (`\040`, `\011`, `\012`, `\134`) used in
/// `/proc/self/mountinfo` mount point paths.
pub fn unescape_mountinfo_path(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 3 < bytes.len() {
            let d0 = bytes[i + 1];
            let d1 = bytes[i + 2];
            let d2 = bytes[i + 3];
            if (b'0'..=b'3').contains(&d0)
                && (b'0'..=b'7').contains(&d1)
                && (b'0'..=b'7').contains(&d2)
            {
                let val = ((d0 - b'0') << 6) | ((d1 - b'0') << 3) | (d2 - b'0');
                out.push(val);
                i += 4;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub fn is_under_prefix(path: &str, prefix: &str) -> bool {
    let prefix = prefix.trim_end_matches('/');
    path == prefix
        || path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

pub fn is_strict_submount(path: &str, prefix: &str) -> bool {
    let prefix = prefix.trim_end_matches('/');
    path.strip_prefix(prefix)
        .is_some_and(|rest| rest.starts_with('/'))
}

/// Parse `/proc/self/mountinfo` and return all mount points matching any of
/// `prefixes` (retaining repeated/stacked mounts), sorted deepest nested mount
/// first and topmost stacked mount first.
#[cfg(test)]
pub fn mounts_under_prefixes(mountinfo: &str, prefixes: &[&str]) -> Vec<String> {
    let mut mounts: Vec<(usize, String)> = Vec::new();
    for (idx, line) in mountinfo.lines().enumerate() {
        let Some(raw_mp) = line.split_whitespace().nth(4) else {
            continue;
        };
        let mp = unescape_mountinfo_path(raw_mp);
        if prefixes.iter().any(|p| is_under_prefix(&mp, p)) {
            mounts.push((idx, mp));
        }
    }
    mounts.sort_by(|(ia, a), (ib, b)| b.len().cmp(&a.len()).then_with(|| ib.cmp(ia)));
    mounts.into_iter().map(|(_, mp)| mp).collect()
}

/// Parse `/proc/self/mountinfo` and return mount points strictly nested under
/// `strict_prefixes` (excluding the prefix mount point itself) OR matching/under
/// `inclusive_prefixes`, sorted deepest nested mount first and topmost stacked
/// mount first.
pub fn submounts_for_shutdown(
    mountinfo: &str,
    strict_prefixes: &[&str],
    inclusive_prefixes: &[&str],
) -> Vec<String> {
    let mut mounts: Vec<(usize, String)> = Vec::new();
    for (idx, line) in mountinfo.lines().enumerate() {
        let Some(raw_mp) = line.split_whitespace().nth(4) else {
            continue;
        };
        let mp = unescape_mountinfo_path(raw_mp);
        if strict_prefixes.iter().any(|p| is_strict_submount(&mp, p))
            || inclusive_prefixes.iter().any(|p| is_under_prefix(&mp, p))
        {
            mounts.push((idx, mp));
        }
    }
    mounts.sort_by(|(ia, a), (ib, b)| b.len().cmp(&a.len()).then_with(|| ib.cmp(ia)));
    mounts.into_iter().map(|(_, mp)| mp).collect()
}

/// Make `new_root` the root of the filesystem, as `switch_root` does: move it
/// over `/` and chroot into it. The initramfs stays underneath, unreachable.
/// Unlike pivot_root this works from an initramfs, and because the new root
/// is a real mount, containers can still pivot_root inside it.
pub fn switch_root(new_root: &str) -> io::Result<()> {
    let root = CString::new(new_root)?;
    let dot = CString::new(".")?;
    let slash = CString::new("/")?;
    unsafe {
        if libc::chdir(root.as_ptr()) < 0 {
            return Err(io::Error::last_os_error());
        }
        if libc::mount(
            dot.as_ptr(),
            slash.as_ptr(),
            std::ptr::null(),
            libc::MS_MOVE,
            std::ptr::null(),
        ) < 0
        {
            return Err(io::Error::last_os_error());
        }
        if libc::chroot(dot.as_ptr()) < 0 {
            return Err(io::Error::last_os_error());
        }
        if libc::chdir(slash.as_ptr()) < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

pub fn mkdir(path: &str) -> io::Result<()> {
    match fs::create_dir_all(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(io::Error::new(e.kind(), format!("mkdir {path}: {e}"))),
    }
}

pub fn exists(path: &str) -> bool {
    Path::new(path).exists()
}

pub fn sethostname(name: &str) -> io::Result<()> {
    if unsafe { libc::sethostname(name.as_ptr().cast(), name.len()) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub fn validate_ifname(name: &str) -> io::Result<()> {
    if name.is_empty() || name.len() >= libc::IFNAMSIZ || name.bytes().any(|b| b == 0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid interface name {name:?}"),
        ));
    }
    Ok(())
}

/// Bring a network interface up (`ip link set <name> up`).
pub fn link_up(name: &str) -> io::Result<()> {
    validate_ifname(name)?;
    unsafe {
        let fd = libc::socket(libc::AF_INET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0);
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let fd = OwnedFd::from_raw_fd(fd);
        let mut req: libc::ifreq = mem::zeroed();
        for (dst, src) in req.ifr_name.iter_mut().zip(name.bytes()) {
            *dst = src as libc::c_char;
        }
        if libc::ioctl(fd.as_raw_fd(), libc::SIOCGIFFLAGS as _, &mut req) < 0 {
            return Err(io::Error::last_os_error());
        }
        req.ifr_ifru.ifru_flags |= libc::IFF_UP as libc::c_short;
        if libc::ioctl(fd.as_raw_fd(), libc::SIOCSIFFLAGS as _, &req) < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

pub fn set_realtime(unix_ns: u64) -> io::Result<()> {
    let ts = libc::timespec {
        tv_sec: (unix_ns / 1_000_000_000) as _,
        tv_nsec: (unix_ns % 1_000_000_000) as _,
    };
    if unsafe { libc::clock_settime(libc::CLOCK_REALTIME, &ts) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub fn boottime_ns() -> u64 {
    let mut ts: libc::timespec = unsafe { mem::zeroed() };
    unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut ts) };
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

pub fn kernel_release() -> String {
    let mut u: libc::utsname = unsafe { mem::zeroed() };
    if unsafe { libc::uname(&mut u) } < 0 {
        return String::new();
    }
    unsafe { std::ffi::CStr::from_ptr(u.release.as_ptr()) }
        .to_string_lossy()
        .into_owned()
}

pub fn vsock_connect(cid: u32, port: u32) -> io::Result<OwnedFd> {
    let fd = vsock_socket()?;
    let addr = vsock_addr(cid, port);
    let rc = unsafe {
        libc::connect(
            fd.as_raw_fd(),
            &addr as *const libc::sockaddr_vm as *const libc::sockaddr,
            mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t,
        )
    };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(fd)
}

pub fn vsock_listen(port: u32) -> io::Result<OwnedFd> {
    let fd = vsock_socket()?;
    let addr = vsock_addr(libc::VMADDR_CID_ANY, port);
    unsafe {
        if libc::bind(
            fd.as_raw_fd(),
            &addr as *const libc::sockaddr_vm as *const libc::sockaddr,
            mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t,
        ) < 0
        {
            return Err(io::Error::last_os_error());
        }
        if libc::listen(fd.as_raw_fd(), 128) < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(fd)
}

/// Returns `true` when `accept4` on an `AF_VSOCK` listener populated a valid
/// `sockaddr_vm` whose peer CID is [`libc::VMADDR_CID_HOST`] (`2`).
pub fn vsock_peer_is_host(addr: &libc::sockaddr_vm, len: libc::socklen_t) -> bool {
    len as usize == mem::size_of::<libc::sockaddr_vm>()
        && addr.svm_family == libc::AF_VSOCK as libc::sa_family_t
        && addr.svm_cid == libc::VMADDR_CID_HOST
}

/// Accept a vsock connection with `SOCK_CLOEXEC`, rejecting any peer whose
/// `svm_family != AF_VSOCK` or `svm_cid != VMADDR_CID_HOST`.
pub fn vsock_accept_host(listener: &OwnedFd) -> io::Result<OwnedFd> {
    loop {
        let mut addr: libc::sockaddr_vm = unsafe { mem::zeroed() };
        let mut len = mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t;
        let fd = unsafe {
            libc::accept4(
                listener.as_raw_fd(),
                (&mut addr as *mut libc::sockaddr_vm).cast::<libc::sockaddr>(),
                &mut len,
                libc::SOCK_CLOEXEC,
            )
        };
        if fd >= 0 {
            let conn = unsafe { OwnedFd::from_raw_fd(fd) };
            if vsock_peer_is_host(&addr, len) {
                return Ok(conn);
            }
            eprintln!(
                "kat-init: rejecting non-host vsock peer (family={}, cid={}, len={len})",
                addr.svm_family, addr.svm_cid
            );
            drop(conn);
            continue;
        }
        let e = io::Error::last_os_error();
        if matches!(
            e.kind(),
            io::ErrorKind::Interrupted
                | io::ErrorKind::WouldBlock
                | io::ErrorKind::ConnectionAborted
        ) || e.raw_os_error() == Some(libc::EPROTO)
        {
            continue;
        }
        return Err(e);
    }
}

/// CAS-bounded active connection counter guard.
pub struct ConnGuard(Arc<AtomicUsize>);

impl ConnGuard {
    pub fn try_acquire(active: &Arc<AtomicUsize>, limit: usize) -> Option<Self> {
        let mut cur = active.load(Ordering::Acquire);
        loop {
            if cur >= limit {
                return None;
            }
            match active.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Some(Self(Arc::clone(active))),
                Err(next) => cur = next,
            }
        }
    }
}

impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Wait up to `timeout` for `fd` to become readable without setting persistent
/// socket timeouts (`SO_RCVTIMEO`). Returns `Ok(true)` if readable/hangup/error
/// is signaled, `Ok(false)` on timeout.
pub fn poll_readable(fd: RawFd, timeout: Duration) -> io::Result<bool> {
    let deadline = Instant::now() + timeout;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Ok(false);
        }
        let timeout_ms = left.as_millis().clamp(1, i32::MAX as u128) as i32;
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let rc = unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
        if rc > 0 {
            return Ok(true);
        }
        if rc == 0 {
            if Instant::now() >= deadline {
                return Ok(false);
            }
            continue;
        }
        let e = io::Error::last_os_error();
        if e.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(e);
    }
}

/// Enforces a single wall-clock `deadline` across every read/write syscall on
/// `conn` using `poll` + `MSG_DONTWAIT`, so an idle or trickling peer cannot
/// retain a connection slot past the handshake budget and no persistent socket
/// timeouts remain on the descriptor once the session starts.
pub struct DeadlineStream<'a> {
    conn: &'a mut UnixStream,
    deadline: Instant,
    label: &'static str,
}

impl<'a> DeadlineStream<'a> {
    pub fn new(conn: &'a mut UnixStream, deadline: Instant, label: &'static str) -> Self {
        Self {
            conn,
            deadline,
            label,
        }
    }

    fn remaining_ms(&self) -> io::Result<i32> {
        let left = self.deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("{} timed out", self.label),
            ))
        } else {
            Ok(left.as_millis().clamp(1, i32::MAX as u128) as i32)
        }
    }

    fn poll_ready(&self, events: libc::c_short) -> io::Result<()> {
        loop {
            let timeout_ms = self.remaining_ms()?;
            let mut pfd = libc::pollfd {
                fd: self.conn.as_raw_fd(),
                events,
                revents: 0,
            };
            let rc = unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
            if rc > 0 {
                return Ok(());
            }
            if rc == 0 {
                if Instant::now() >= self.deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("{} timed out", self.label),
                    ));
                }
                continue;
            }
            let e = io::Error::last_os_error();
            if e.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(e);
        }
    }
}

impl Read for DeadlineStream<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            self.remaining_ms()?;
            return Ok(0);
        }
        loop {
            self.poll_ready(libc::POLLIN)?;
            let rc = unsafe {
                libc::recv(
                    self.conn.as_raw_fd(),
                    buf.as_mut_ptr().cast(),
                    buf.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if rc >= 0 {
                return Ok(rc as usize);
            }
            let e = io::Error::last_os_error();
            if matches!(
                e.kind(),
                io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
            ) {
                continue;
            }
            return Err(e);
        }
    }
}

impl Write for DeadlineStream<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            self.remaining_ms()?;
            return Ok(0);
        }
        loop {
            self.poll_ready(libc::POLLOUT)?;
            let rc = unsafe {
                libc::send(
                    self.conn.as_raw_fd(),
                    buf.as_ptr().cast(),
                    buf.len(),
                    libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
                )
            };
            if rc >= 0 {
                return Ok(rc as usize);
            }
            let e = io::Error::last_os_error();
            if matches!(
                e.kind(),
                io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
            ) {
                continue;
            }
            return Err(e);
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.remaining_ms()?;
        Ok(())
    }
}

pub fn pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0; 2];
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
}

pub fn set_nonblocking(fd: &OwnedFd) -> io::Result<()> {
    let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub fn pidfd_open(pid: i32) -> io::Result<OwnedFd> {
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0u32) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd as i32) })
}

pub fn pidfd_send_signal(pidfd: &OwnedFd, sig: i32) -> io::Result<()> {
    let rc = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            pidfd.as_raw_fd(),
            sig,
            std::ptr::null::<libc::siginfo_t>(),
            0u32,
        )
    };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Whether the process referred to by `pidfd` has not yet exited.
pub fn pidfd_alive(pidfd: &OwnedFd) -> bool {
    let mut pfd = libc::pollfd {
        fd: pidfd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    loop {
        let rc = unsafe { libc::poll(&mut pfd, 1, 0) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return false;
        }
        return rc == 0;
    }
}

/// Linux signals are `1..=64` (`_NSIG - 1`, i.e. up to `SIGRTMAX`).
pub fn valid_signal(sig: i32) -> bool {
    (1..=64).contains(&sig)
}

pub fn winsize(rows: u16, cols: u16) -> libc::winsize {
    libc::winsize {
        ws_row: rows.max(1),
        ws_col: cols.max(1),
        ws_xpixel: 0,
        ws_ypixel: 0,
    }
}

/// Allocate a PTY master/slave pair with `O_CLOEXEC` set atomically on both
/// descriptors so concurrent forks in other threads can never inherit them.
pub fn openpty(rows: u16, cols: u16) -> io::Result<(OwnedFd, OwnedFd)> {
    let flags = libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC;
    let master_raw = unsafe { libc::open(c"/dev/ptmx".as_ptr(), flags) };
    if master_raw < 0 {
        return Err(io::Error::last_os_error());
    }
    let master = unsafe { OwnedFd::from_raw_fd(master_raw) };

    let unlock: libc::c_int = 0;
    if unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCSPTLCK as _, &unlock) } < 0 {
        return Err(io::Error::last_os_error());
    }

    let slave_raw = unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCGPTPEER as _, flags) };
    if slave_raw < 0 {
        return Err(io::Error::last_os_error());
    }
    let slave = unsafe { OwnedFd::from_raw_fd(slave_raw) };

    let ws = winsize(rows, cols);
    if unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ as _, &ws) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((master, slave))
}

fn vsock_socket() -> io::Result<OwnedFd> {
    let fd = unsafe { libc::socket(libc::AF_VSOCK, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn vsock_addr(cid: u32, port: u32) -> libc::sockaddr_vm {
    let mut addr: libc::sockaddr_vm = unsafe { mem::zeroed() };
    addr.svm_family = libc::AF_VSOCK as libc::sa_family_t;
    addr.svm_cid = cid;
    addr.svm_port = port;
    addr
}

pub fn power_off() -> ! {
    unsafe {
        libc::sync();
        libc::reboot(libc::RB_POWER_OFF);
    }
    loop {
        std::thread::sleep(std::time::Duration::from_secs(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vsock_peer_is_host_accepts_only_host_cid() {
        let len = mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t;
        let make = |family: i32, cid: u32| {
            let mut addr: libc::sockaddr_vm = unsafe { mem::zeroed() };
            addr.svm_family = family as libc::sa_family_t;
            addr.svm_cid = cid;
            addr
        };
        assert!(vsock_peer_is_host(
            &make(libc::AF_VSOCK, libc::VMADDR_CID_HOST),
            len
        ));
        assert!(!vsock_peer_is_host(
            &make(libc::AF_VSOCK, libc::VMADDR_CID_LOCAL),
            len
        ));
        assert!(!vsock_peer_is_host(&make(libc::AF_VSOCK, 3), len));
        assert!(!vsock_peer_is_host(
            &make(libc::AF_VSOCK, libc::VMADDR_CID_HYPERVISOR),
            len
        ));
        assert!(!vsock_peer_is_host(
            &make(libc::AF_VSOCK, libc::VMADDR_CID_ANY),
            len
        ));
        assert!(!vsock_peer_is_host(
            &make(libc::AF_UNIX, libc::VMADDR_CID_HOST),
            len
        ));
        assert!(!vsock_peer_is_host(&make(0, libc::VMADDR_CID_HOST), len));
        assert!(!vsock_peer_is_host(
            &make(libc::AF_VSOCK, libc::VMADDR_CID_HOST),
            0
        ));
        assert!(!vsock_peer_is_host(
            &make(libc::AF_VSOCK, libc::VMADDR_CID_HOST),
            len - 1
        ));
        assert!(!vsock_peer_is_host(
            &make(libc::AF_VSOCK, libc::VMADDR_CID_HOST),
            len + 1
        ));
    }

    #[test]
    fn conn_guard_caps_and_releases() {
        let active = Arc::new(AtomicUsize::new(0));
        let g1 = ConnGuard::try_acquire(&active, 2).unwrap();
        let g2 = ConnGuard::try_acquire(&active, 2).unwrap();
        assert!(ConnGuard::try_acquire(&active, 2).is_none());
        drop(g1);
        assert!(ConnGuard::try_acquire(&active, 2).is_some());
        drop(g2);
        assert_eq!(active.load(Ordering::Acquire), 0);
    }

    #[test]
    fn deadline_stream_times_out_silent_peer_without_modifying_socket_timeouts() {
        let (_peer, mut local) = UnixStream::pair().unwrap();
        let mut ds = DeadlineStream::new(
            &mut local,
            Instant::now() + Duration::from_millis(25),
            "test handshake",
        );
        let mut buf = [0u8; 4];
        let err = ds.read_exact(&mut buf).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(local.read_timeout().unwrap().is_none());
        assert!(local.write_timeout().unwrap().is_none());
    }

    #[test]
    fn poll_readable_detects_data_and_timeout() {
        let (mut peer, local) = UnixStream::pair().unwrap();
        assert!(!poll_readable(local.as_raw_fd(), Duration::from_millis(15)).unwrap());
        peer.write_all(b"x").unwrap();
        assert!(poll_readable(local.as_raw_fd(), Duration::from_millis(100)).unwrap());
    }

    #[test]
    fn validate_ifname_enforces_ifnamsiz_nonempty_and_no_nul() {
        assert!(validate_ifname("lo").is_ok());
        assert!(validate_ifname(&"a".repeat(libc::IFNAMSIZ - 1)).is_ok());
        assert_eq!(
            validate_ifname("").unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            validate_ifname(&"a".repeat(libc::IFNAMSIZ))
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            validate_ifname("eth0\0").unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            link_up(&"a".repeat(libc::IFNAMSIZ)).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn winsize_clamps_and_openpty_sets_cloexec_atomically() {
        let ws = winsize(0, 0);
        assert_eq!(ws.ws_row, 1);
        assert_eq!(ws.ws_col, 1);
        assert!(valid_signal(1));
        assert!(valid_signal(64));
        assert!(!valid_signal(0));
        assert!(!valid_signal(-1));
        assert!(!valid_signal(65));

        let Ok((master, slave)) = openpty(0, 0) else {
            return;
        };
        let mf = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFD) };
        let sf = unsafe { libc::fcntl(slave.as_raw_fd(), libc::F_GETFD) };
        assert!(mf >= 0 && (mf & libc::FD_CLOEXEC) != 0);
        assert!(sf >= 0 && (sf & libc::FD_CLOEXEC) != 0);
        let mut got: libc::winsize = unsafe { mem::zeroed() };
        assert_eq!(
            unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCGWINSZ as _, &mut got) },
            0
        );
        assert_eq!(got.ws_row, 1);
        assert_eq!(got.ws_col, 1);
    }

    #[test]
    fn submounts_for_shutdown_excludes_exact_strict_prefixes_and_sorts_deepest_first() {
        let mountinfo = "\
22 1 0:21 /katamaran /var/lib/katamaran rw,relatime - btrfs /dev/vdb rw
23 1 0:21 /docker /var/lib/docker rw,relatime - btrfs /dev/vdb rw
24 23 0:22 / /var/lib/docker/overlay2/abc/merged rw - overlay overlay rw
25 22 0:23 / /var/lib/katamaran/machines/dev/rootfs/proc rw - proc proc rw
26 1 0:24 / /run/containerd/io.containerd.runtime.v2.task rw - tmpfs tmpfs rw
27 26 0:25 / /run/containerd/io.containerd.runtime.v2.task/moby/abc/rootfs rw - overlay overlay rw
28 1 0:26 / /var/lib/docker-other/sub rw - tmpfs tmpfs rw
";
        let got = submounts_for_shutdown(
            mountinfo,
            &[
                "/var/lib/katamaran",
                "/var/lib/docker",
                "/var/lib/containerd",
            ],
            &["/run/containerd/io.containerd.runtime.v2.task"],
        );
        assert_eq!(
            got,
            vec![
                "/run/containerd/io.containerd.runtime.v2.task/moby/abc/rootfs",
                "/run/containerd/io.containerd.runtime.v2.task",
                "/var/lib/katamaran/machines/dev/rootfs/proc",
                "/var/lib/docker/overlay2/abc/merged",
            ]
        );
    }
}
