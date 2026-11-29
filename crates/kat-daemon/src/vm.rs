//! Starting a `katamaran-vm` process and completing the guest handshake.

use std::fs;
use std::io::{self, BufRead};
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use kat_proto::{Hello, Msg, PROTOCOL_VERSION, read_msg, write_msg};
use kat_vmm::VmConfig;

pub struct RunningVm {
    pub child: Child,
    pub conn: UnixStream,
    pub hello: Hello,
    pub t_spawn: Instant,
    /// Spawn until the guest's `Hello`.
    pub t_hello: Duration,
}

/// Write `cfg` next to its control socket, listen, spawn the VM process and
/// wait for the guest's `Hello`. On error the VM process is killed.
pub fn start(cfg: &VmConfig, vm_bin: &Path, timeout: Duration) -> anyhow::Result<RunningVm> {
    cfg.validate()?;
    let dir = cfg
        .control_socket
        .parent()
        .context("control socket has no parent directory")?;
    let cfg_path = dir.join("vm.json");
    fs::write(&cfg_path, serde_json::to_vec_pretty(cfg)?)?;

    // Listen before the VM starts, so the guest's first dial succeeds and
    // neither side has to poll.
    let _ = fs::remove_file(&cfg.control_socket);
    let listener = UnixListener::bind(&cfg.control_socket)
        .with_context(|| format!("bind {}", cfg.control_socket.display()))?;
    if let Err(e) = fs::set_permissions(&cfg.control_socket, fs::Permissions::from_mode(0o600)) {
        let _ = fs::remove_file(&cfg.control_socket);
        return Err(e).with_context(|| format!("chmod 0600 {}", cfg.control_socket.display()));
    }
    listener.set_nonblocking(true)?;

    let vm_log = fs::File::create(dir.join("vm.log"))?;
    let t_spawn = Instant::now();
    let mut child = Command::new(vm_bin)
        .arg(&cfg_path)
        .stdin(Stdio::null())
        .stdout(vm_log.try_clone()?)
        .stderr(vm_log)
        .spawn()
        .with_context(|| format!("spawn {}", vm_bin.display()))?;

    match handshake(&listener, &mut child, timeout) {
        Ok((conn, hello)) => Ok(RunningVm {
            child,
            conn,
            hello,
            t_spawn,
            t_hello: t_spawn.elapsed(),
        }),
        Err(e) => {
            child.kill().ok();
            child.wait().ok();
            Err(e)
        }
    }
}

/// Enforces a single wall-clock `deadline` across every `read`/`write` syscall
/// during a handshake using `poll` + nonblocking `recv`/`send`, so an idle or
/// trickling peer cannot extend the timeout and no persistent socket timeouts
/// are left on the descriptor (avoiding macOS `EINVAL` on `setsockopt` after
/// peer close). Sets `O_NONBLOCK` for the guard's lifetime because macOS XNU
/// ignores `MSG_DONTWAIT` on `AF_UNIX` `SOCK_STREAM` sends.
pub(crate) struct DeadlineStream<'a> {
    conn: &'a mut UnixStream,
    deadline: Instant,
    timeout_msg: String,
    restore_blocking: bool,
}

impl<'a> DeadlineStream<'a> {
    pub(crate) fn new(conn: &'a mut UnixStream, deadline: Instant, timeout_msg: String) -> Self {
        let fd = conn.as_raw_fd();
        let orig = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        let restore_blocking = if orig >= 0 && (orig & libc::O_NONBLOCK) == 0 {
            unsafe { libc::fcntl(fd, libc::F_SETFL, orig | libc::O_NONBLOCK) == 0 }
        } else {
            false
        };
        Self {
            conn,
            deadline,
            timeout_msg,
            restore_blocking,
        }
    }

    fn remaining_ms(&self) -> io::Result<i32> {
        let left = self.deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                self.timeout_msg.clone(),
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
                        self.timeout_msg.clone(),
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

impl io::Read for DeadlineStream<'_> {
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

impl io::Write for DeadlineStream<'_> {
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

    fn flush(&mut self) -> io::Result<()> {
        self.remaining_ms()?;
        Ok(())
    }
}

impl Drop for DeadlineStream<'_> {
    fn drop(&mut self) {
        if self.restore_blocking {
            let fd = self.conn.as_raw_fd();
            unsafe {
                let cur = libc::fcntl(fd, libc::F_GETFL);
                if cur >= 0 {
                    let _ = libc::fcntl(fd, libc::F_SETFL, cur & !libc::O_NONBLOCK);
                }
            }
        }
    }
}

fn handshake(
    listener: &UnixListener,
    child: &mut Child,
    timeout: Duration,
) -> anyhow::Result<(UnixStream, Hello)> {
    let deadline = Instant::now() + timeout;
    let mut conn = accept_guest(listener, child, deadline, timeout)?;
    let hello = handshake_io(&mut conn, deadline, timeout)?;
    Ok((conn, hello))
}

fn handshake_io(
    conn: &mut UnixStream,
    deadline: Instant,
    timeout: Duration,
) -> anyhow::Result<Hello> {
    conn.set_nonblocking(false)?;
    let mut ds = DeadlineStream::new(
        conn,
        deadline,
        format!("guest handshake timed out after {}s", timeout.as_secs()),
    );
    let hello = match read_msg(&mut ds)? {
        Some(Msg::Hello(h)) => h,
        Some(other) => bail!("expected Hello, got {other:?}"),
        None => bail!("guest closed the control channel before Hello"),
    };
    if hello.protocol != PROTOCOL_VERSION {
        bail!(
            "guest speaks protocol {}, host speaks {PROTOCOL_VERSION}",
            hello.protocol
        );
    }
    write_msg(
        &mut ds,
        &Msg::SetTime {
            unix_ns: unix_now_ns(),
        },
    )?;
    drop(ds);
    // `DeadlineStream` sets no socket timeouts; clearing them is best-effort
    // (macOS `setsockopt` fails with `EINVAL` once the peer has closed).
    let _ = conn.set_read_timeout(None);
    let _ = conn.set_write_timeout(None);
    Ok(hello)
}

const SHUTDOWN_WRITE_TIMEOUT: Duration = Duration::from_secs(2);

impl RunningVm {
    /// Ask the guest to power off and wait for the VM process to exit.
    pub fn shutdown(&mut self, timeout: Duration) -> anyhow::Result<(ExitStatus, Duration)> {
        let t = Instant::now();
        let deadline = t + timeout;
        let write_budget = timeout.min(SHUTDOWN_WRITE_TIMEOUT);
        let write_deadline = t + write_budget;
        let write_res = {
            let mut ds = DeadlineStream::new(
                &mut self.conn,
                write_deadline,
                format!(
                    "sending shutdown to guest timed out after {}s",
                    write_budget.as_secs()
                ),
            );
            write_msg(&mut ds, &Msg::Shutdown)
        };
        if write_res.is_err() {
            let _ = self.conn.shutdown(std::net::Shutdown::Both);
        }
        let status = wait_with_timeout(
            &mut self.child,
            deadline.saturating_duration_since(Instant::now()),
        )?;
        write_res.context("send shutdown to guest")?;
        Ok((status, t.elapsed()))
    }
}

impl Drop for RunningVm {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn peer_is_vm_child(conn: &UnixStream, expected_pid: u32) -> bool {
    if !crate::peer_is_current_user(conn) {
        return false;
    }
    #[cfg(target_os = "macos")]
    {
        let mut pid: libc::pid_t = 0;
        let mut len = std::mem::size_of::<libc::pid_t>() as libc::socklen_t;
        let rc = unsafe {
            libc::getsockopt(
                conn.as_raw_fd(),
                libc::SOL_LOCAL,
                libc::LOCAL_PEERPID,
                (&mut pid as *mut libc::pid_t).cast(),
                &mut len,
            )
        };
        rc == 0
            && len == std::mem::size_of::<libc::pid_t>() as libc::socklen_t
            && pid > 0
            && pid as u32 == expected_pid
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = expected_pid;
        true
    }
}

fn accept_guest(
    listener: &UnixListener,
    child: &mut Child,
    deadline: Instant,
    timeout: Duration,
) -> anyhow::Result<UnixStream> {
    loop {
        match listener.accept() {
            Ok((conn, _)) => {
                if peer_is_vm_child(&conn, child.id()) {
                    return Ok(conn);
                }
                eprintln!(
                    "katamaran: ignoring unexpected connection on control socket (expected vm pid {})",
                    child.id()
                );
                drop(conn);
                continue;
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => return Err(e).context("accept guest connection"),
        }
        if let Some(status) = child.try_wait()? {
            bail!("katamaran-vm exited before the guest connected ({status})");
        }
        if Instant::now() >= deadline {
            bail!("guest did not connect within {}s", timeout.as_secs());
        }
        thread::sleep(Duration::from_micros(200));
    }
}

pub fn wait_with_timeout(child: &mut Child, timeout: Duration) -> anyhow::Result<ExitStatus> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(status);
        }
        if Instant::now() >= deadline {
            child.kill().ok();
            child.wait().ok();
            bail!("VM did not power off within {}s", timeout.as_secs());
        }
        thread::sleep(Duration::from_micros(200));
    }
}

pub fn vm_bin(explicit: Option<&Path>) -> anyhow::Result<PathBuf> {
    match explicit {
        Some(p) => Ok(p.to_path_buf()),
        None => Ok(std::env::current_exe()?
            .canonicalize()?
            .with_file_name("katamaran-vm")),
    }
}

pub fn unix_now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64)
}

pub fn absolute(p: &Path) -> anyhow::Result<PathBuf> {
    std::path::absolute(p).with_context(|| format!("resolve {}", p.display()))
}

pub fn ms(d: Duration) -> String {
    format!("{:.1} ms", d.as_secs_f64() * 1e3)
}

pub fn print_tail(label: &str, path: &Path) {
    let Ok(f) = fs::File::open(path) else { return };
    let lines: Vec<String> = io::BufReader::new(f)
        .lines()
        .map_while(Result::ok)
        .collect();
    if lines.is_empty() {
        return;
    }
    eprintln!("--- last lines of {label} ({}) ---", path.display());
    for l in &lines[lines.len().saturating_sub(40)..] {
        eprintln!("{l}");
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    #[test]
    fn handshake_enforces_total_deadline_against_trickling_peer() {
        let (mut host, mut guest) = UnixStream::pair().unwrap();
        let trickle = thread::spawn(move || {
            // Advertise a 100-byte frame, then trickle 1 byte every 40 ms so a
            // per-read socket timeout would keep resetting indefinitely.
            let header = 100u32.to_le_bytes();
            for &b in &header {
                if guest.write_all(&[b]).is_err() {
                    return;
                }
                thread::sleep(Duration::from_millis(40));
            }
            for _ in 0..100 {
                if guest.write_all(&[0u8]).is_err() {
                    return;
                }
                thread::sleep(Duration::from_millis(40));
            }
        });

        let timeout = Duration::from_millis(150);
        let t = Instant::now();
        let err = handshake_io(&mut host, t + timeout, timeout).unwrap_err();
        let elapsed = t.elapsed();
        drop(host);
        let _ = trickle.join();

        assert!(
            elapsed < Duration::from_secs(1),
            "trickling peer extended handshake to {elapsed:?}: {err:#}"
        );
    }

    #[test]
    fn handshake_clears_socket_timeouts_on_success() {
        let (mut host, mut guest) = UnixStream::pair().unwrap();
        let peer = thread::spawn(move || {
            write_msg(
                &mut guest,
                &Msg::Hello(Hello {
                    protocol: PROTOCOL_VERSION,
                    kernel_release: "6.18".into(),
                    mem_total_kib: 1024,
                    init_start_ns: 1,
                    ready_ns: 2,
                }),
            )
            .unwrap();
            assert!(matches!(
                read_msg(&mut guest).unwrap(),
                Some(Msg::SetTime { .. })
            ));
        });

        let timeout = Duration::from_secs(5);
        let hello = handshake_io(&mut host, Instant::now() + timeout, timeout).unwrap();
        assert_eq!(hello.kernel_release, "6.18");
        assert_eq!(host.read_timeout().unwrap(), None);
        assert_eq!(host.write_timeout().unwrap(), None);
        peer.join().unwrap();
    }

    #[test]
    fn running_vm_shutdown_times_out_write_and_kills_hung_child() {
        let (host, _unread_guest) = UnixStream::pair().unwrap();
        // Saturate the host socket's send buffer so `Msg::Shutdown` blocks.
        host.set_nonblocking(true).unwrap();
        let buf = [0u8; 4096];
        loop {
            match (&host).write(&buf) {
                Ok(0) => break,
                Ok(_) => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("unexpected write error saturating buffer: {e}"),
            }
        }
        host.set_nonblocking(false).unwrap();

        let child = Command::new("sleep")
            .arg("60")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        let mut vm = RunningVm {
            child,
            conn: host,
            hello: Hello {
                protocol: PROTOCOL_VERSION,
                kernel_release: "6.18".into(),
                mem_total_kib: 1024,
                init_start_ns: 1,
                ready_ns: 2,
            },
            t_spawn: Instant::now(),
            t_hello: Duration::from_millis(10),
        };

        let start = Instant::now();
        let err = vm.shutdown(Duration::from_millis(150)).unwrap_err();
        let elapsed = start.elapsed();

        assert!(
            elapsed < Duration::from_secs(2),
            "shutdown hung for {elapsed:?}: {err:#}"
        );
        assert!(
            vm.child.try_wait().unwrap().is_some(),
            "hung child process was not killed and reaped"
        );
    }

    #[test]
    fn control_socket_rejects_non_child_peer_pid() {
        let dir = std::env::temp_dir().join(format!("kat-vm-ctrl-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        crate::ensure_private_dir(&dir).unwrap();
        let sock = dir.join("control.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        fs::set_permissions(&sock, fs::Permissions::from_mode(0o600)).unwrap();
        listener.set_nonblocking(true).unwrap();

        let (a, _b) = UnixStream::pair().unwrap();
        assert!(peer_is_vm_child(&a, std::process::id()));
        assert!(!peer_is_vm_child(&a, std::process::id().wrapping_add(1)));

        let mut child = Command::new("sleep")
            .arg("60")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        // A rogue connection from the test process (pid != child.id()) must be
        // dropped without being returned, causing accept_guest to time out.
        let _rogue = UnixStream::connect(&sock).unwrap();
        let timeout = Duration::from_millis(40);
        let err =
            accept_guest(&listener, &mut child, Instant::now() + timeout, timeout).unwrap_err();
        assert!(
            err.to_string().contains("guest did not connect"),
            "expected timeout after dropping rogue peer, got: {err:#}"
        );

        let _ = child.kill();
        let _ = child.wait();
        let _ = fs::remove_dir_all(&dir);
    }
}
