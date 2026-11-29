use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Read};
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::sync::mpsc::{RecvTimeoutError, TryRecvError};
use std::time::{Duration, Instant};

use super::{Reaper, describe_status};
use crate::linux::sys;

pub const DEFAULT_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";
pub const DEFAULT_OUTPUT_LIMIT: usize = 1 << 20;
pub const DEFAULT_STDERR_LIMIT: usize = 64 << 10;
pub const DEFAULT_POST_EXIT_DRAIN: Duration = Duration::from_millis(500);
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
const KILL_WAIT: Duration = Duration::from_secs(2);

/// Options for [`Reaper::run_bounded`].
pub struct RunBoundedOpts<'a> {
    pub timeout: Duration,
    pub stdout_limit: usize,
    pub stderr_limit: usize,
    pub combine_output: bool,
    pub post_exit_drain: Duration,
    pub heartbeat_interval: Duration,
    pub abort: Option<&'a dyn Fn() -> bool>,
    pub on_wait: Option<&'a mut dyn FnMut()>,
}

impl<'a> RunBoundedOpts<'a> {
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            stdout_limit: DEFAULT_OUTPUT_LIMIT,
            stderr_limit: DEFAULT_STDERR_LIMIT,
            combine_output: false,
            post_exit_drain: DEFAULT_POST_EXIT_DRAIN,
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL,
            abort: None,
            on_wait: None,
        }
    }

    pub fn combined(timeout: Duration) -> Self {
        Self {
            combine_output: true,
            ..Self::new(timeout)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundedOutput {
    pub code: i32,
    pub wait_status: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
}

impl BoundedOutput {
    pub fn stdout_lossy(&self) -> String {
        String::from_utf8_lossy(&self.stdout).into_owned()
    }

    pub fn stderr_lossy(&self) -> String {
        String::from_utf8_lossy(&self.stderr).into_owned()
    }

    pub fn detail(&self) -> String {
        let err = self.stderr_lossy();
        let trimmed = err.trim();
        if !trimmed.is_empty() {
            trimmed.to_string()
        } else {
            self.stdout_lossy().trim().to_string()
        }
    }

    pub fn into_checked_result(self, program: &OsStr) -> io::Result<Self> {
        if self.code != 0 {
            return Err(io::Error::other(format!(
                "{program:?} {}: {}",
                describe_status(self.wait_status),
                self.detail()
            )));
        }
        Ok(self)
    }
}

impl Reaper {
    /// Run `cmd` in its own process group under this reaper, capturing bounded
    /// `stdout` and `stderr` in a single nonblocking `poll()` loop without
    /// spawning helper reader threads. On timeout or `abort`, kills both the
    /// process group and target child and waits briefly for reaping.
    pub fn run_bounded(
        &self,
        cmd: &mut Command,
        mut opts: RunBoundedOpts<'_>,
    ) -> io::Result<BoundedOutput> {
        if !cmd.get_envs().any(|(k, _)| k == OsStr::new("PATH")) {
            cmd.env("PATH", DEFAULT_PATH);
        }
        let (out_r, out_w) = sys::pipe()?;
        sys::set_nonblocking(&out_r)?;
        let err_r = if opts.combine_output {
            cmd.stdin(Stdio::null())
                .stdout(Stdio::from(out_w.try_clone()?))
                .stderr(Stdio::from(out_w));
            None
        } else {
            let (err_r, err_w) = sys::pipe()?;
            sys::set_nonblocking(&err_r)?;
            cmd.stdin(Stdio::null())
                .stdout(Stdio::from(out_w))
                .stderr(Stdio::from(err_w));
            Some(File::from(err_r))
        };
        // SAFETY: setpgid is async-signal-safe.
        unsafe {
            cmd.pre_exec(|| {
                if libc::setpgid(0, 0) < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let (target, pgrp, exited) = self.spawn_pidfd_pgrp(cmd)?;
        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());

        let mut stdout = Some(File::from(out_r));
        let mut stderr = err_r;
        let mut out_buf = Vec::new();
        let mut err_buf = Vec::new();
        let mut out_truncated = false;
        let mut err_truncated = false;
        let deadline = Instant::now() + opts.timeout;
        let mut last_beat = Instant::now();
        let kill_both = || {
            self.signal_pgrp_target(pgrp, libc::SIGKILL);
            self.signal_target(&target, libc::SIGKILL);
            let _ = exited.recv_timeout(KILL_WAIT);
        };
        const MAX_READS_PER_PASS: usize = 16;

        let wait_status = loop {
            let more_out = drain_nonblocking_checked(
                &mut stdout,
                &mut out_buf,
                opts.stdout_limit,
                &mut out_truncated,
                MAX_READS_PER_PASS,
            );
            let more_err = drain_nonblocking_checked(
                &mut stderr,
                &mut err_buf,
                opts.stderr_limit,
                &mut err_truncated,
                MAX_READS_PER_PASS,
            );
            match exited.try_recv() {
                Ok(s) => break s,
                Err(TryRecvError::Disconnected) => break -1,
                Err(TryRecvError::Empty) => {}
            }
            if opts.abort.is_some_and(|ab| ab()) {
                kill_both();
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "aborted: VM is shutting down",
                ));
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                kill_both();
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("{:?} timed out", cmd.get_program()),
                ));
            }
            if let Some(cb) = opts.on_wait.as_deref_mut()
                && last_beat.elapsed() >= opts.heartbeat_interval
            {
                cb();
                last_beat = Instant::now();
            }
            if more_out || more_err {
                continue;
            }
            let mut pfds = [
                libc::pollfd {
                    fd: stdout.as_ref().map_or(-1, AsRawFd::as_raw_fd),
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: stderr.as_ref().map_or(-1, AsRawFd::as_raw_fd),
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            let step = left
                .min(opts.heartbeat_interval)
                .min(Duration::from_millis(50));
            if pfds[0].fd >= 0 || pfds[1].fd >= 0 {
                let step_ms = step.as_millis().clamp(1, i32::MAX as u128) as i32;
                let _ = unsafe { libc::poll(pfds.as_mut_ptr(), 2, step_ms) };
            } else {
                match exited.recv_timeout(step) {
                    Ok(s) => break s,
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => break -1,
                }
            }
        };

        let post_deadline = Instant::now() + opts.post_exit_drain;
        loop {
            let drain_out = stdout.is_some();
            let drain_err = stderr.is_some();
            if !drain_out && !drain_err {
                break;
            }
            let more_out = drain_nonblocking_checked(
                &mut stdout,
                &mut out_buf,
                opts.stdout_limit,
                &mut out_truncated,
                MAX_READS_PER_PASS,
            );
            let more_err = drain_nonblocking_checked(
                &mut stderr,
                &mut err_buf,
                opts.stderr_limit,
                &mut err_truncated,
                MAX_READS_PER_PASS,
            );
            if stdout.is_none() && stderr.is_none() {
                break;
            }
            if !more_out && !more_err {
                let rem = post_deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    break;
                }
                let mut pfds = [
                    libc::pollfd {
                        fd: stdout.as_ref().map_or(-1, AsRawFd::as_raw_fd),
                        events: libc::POLLIN,
                        revents: 0,
                    },
                    libc::pollfd {
                        fd: stderr.as_ref().map_or(-1, AsRawFd::as_raw_fd),
                        events: libc::POLLIN,
                        revents: 0,
                    },
                ];
                let step_ms = rem.as_millis().clamp(1, i32::MAX as u128) as i32;
                let rc = unsafe { libc::poll(pfds.as_mut_ptr(), 2, step_ms) };
                if rc < 0 {
                    if io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                        continue;
                    }
                    break;
                }
                if rc == 0 {
                    break;
                }
            } else if Instant::now() >= post_deadline {
                if more_out {
                    out_truncated = true;
                }
                if more_err {
                    err_truncated = true;
                }
                break;
            }
        }

        let code = if libc::WIFEXITED(wait_status) {
            libc::WEXITSTATUS(wait_status)
        } else {
            128 + libc::WTERMSIG(wait_status)
        };
        Ok(BoundedOutput {
            code,
            wait_status,
            stdout: out_buf,
            stderr: err_buf,
            stdout_truncated: out_truncated,
            stderr_truncated: err_truncated,
        })
    }
}

fn drain_nonblocking_checked<R: Read>(
    stream: &mut Option<R>,
    buf: &mut Vec<u8>,
    limit: usize,
    truncated: &mut bool,
    max_reads: usize,
) -> bool {
    let Some(r) = stream.as_mut() else {
        return false;
    };
    let mut chunk = [0u8; 8192];
    for _ in 0..max_reads {
        match r.read(&mut chunk) {
            Ok(0) => {
                *stream = None;
                return false;
            }
            Ok(n) => {
                let room = limit.saturating_sub(buf.len());
                if room > 0 {
                    buf.extend_from_slice(&chunk[..n.min(room)]);
                }
                if n > room {
                    *truncated = true;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return false,
            Err(_) => {
                *truncated = true;
                *stream = None;
                return false;
            }
        }
    }
    true
}

/// Drain `r` to EOF, retaining at most `max_bytes` and discarding the rest so a
/// verbose child never blocks on a full pipe. When `wake_r` is provided and
/// closes (signaling child exit), waits at most `post_exit` more for remaining
/// output so a leaked fd in a grandchild can never hang the caller forever.
pub fn drain_pipe_capped(
    r: OwnedFd,
    wake_r: Option<OwnedFd>,
    max_bytes: usize,
    post_exit: Duration,
) -> Vec<u8> {
    let _ = sys::set_nonblocking(&r);
    let mut out = Vec::new();
    let mut buf = [0u8; 8192];
    let mut deadline: Option<Instant> = None;
    let mut wake_open = wake_r.is_some();

    loop {
        let timeout_ms = match deadline {
            None => -1,
            Some(dl) => {
                let rem = dl.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    break;
                }
                rem.as_millis().clamp(1, i32::MAX as u128) as i32
            }
        };
        let mut pfds = [
            libc::pollfd {
                fd: r.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: wake_r.as_ref().map_or(-1, AsRawFd::as_raw_fd),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let nfds = if wake_open { 2 } else { 1 };
        let rc = unsafe { libc::poll(pfds.as_mut_ptr(), nfds, timeout_ms) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if rc == 0 {
            break;
        }
        if wake_open && pfds[1].revents != 0 {
            wake_open = false;
            deadline = Some(Instant::now() + post_exit);
        }
        if pfds[0].revents != 0 {
            const MAX_READS_PER_PASS: usize = 16;
            for _ in 0..MAX_READS_PER_PASS {
                if deadline.is_some_and(|dl| Instant::now() >= dl) {
                    return out;
                }
                let n = unsafe { libc::read(r.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
                if n > 0 {
                    let n = n as usize;
                    let keep = max_bytes.saturating_sub(out.len()).min(n);
                    if keep > 0 {
                        out.extend_from_slice(&buf[..keep]);
                    }
                } else if n == 0 {
                    return out;
                } else {
                    let e = io::Error::last_os_error();
                    match e.kind() {
                        io::ErrorKind::Interrupted => continue,
                        io::ErrorKind::WouldBlock => break,
                        _ => return out,
                    }
                }
            }
        }
    }
    out
}
