use std::ffi::CString;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::PoisonError;
use std::sync::mpsc::{self, Receiver};
use std::time::Duration;

use super::{
    ChildTarget, ChildWaitState, PgrpTarget, Reaper, last_errno, pid_wait_state, pidfd_wait_state,
};
use crate::linux::sys;

/// Specification for [`Reaper::spawn_unlocked`], which spawns a child directly
/// via `fork` + `execve` without holding PID 1's shared reaper lock across
/// `fork`, `chdir`, `cgroup.procs`, or `execve`, and leaves `reap_loop` as the
/// sole child-reaping owner on both success and failure.
pub struct UnlockedSpawnSpec {
    pub program: String,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
    pub stdin: OwnedFd,
    pub stdout: OwnedFd,
    pub stderr: OwnedFd,
    /// Working directory entered by the child (after `fork`, while the parent
    /// monitors `cancel_fd`), so a stalled filesystem never blocks the caller.
    pub cwd: CString,
    pub cgroup_procs_fd: Option<OwnedFd>,
    /// True for PTY sessions (`setsid` + `TIOCSCTTY` + `pidfd_open`); false
    /// for piped sessions (`setpgid(0, 0)`).
    pub pty: bool,
    /// Optional peer socket/pipe monitored for hangup (`POLLRDHUP | POLLHUP |
    /// POLLERR`) while waiting for the child to complete `execve`, so a stalled
    /// spawn aborts, kills the child, and releases its session slot promptly if
    /// the caller disconnects.
    pub cancel_fd: Option<RawFd>,
}

fn cancel_fd_closed(fd: Option<RawFd>) -> bool {
    let Some(fd) = fd else {
        return false;
    };
    let mut pfd = libc::pollfd {
        fd,
        events: libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR,
        revents: 0,
    };
    let rc = unsafe { libc::poll(&mut pfd, 1, 0) };
    rc > 0
        && (pfd.revents & (libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0
}

const CHILD_ERR_CHDIR: libc::c_int = 1 << 24;
pub(super) const EXEC_NAME_MAX: usize = 255;
pub(super) const EXEC_PATH_MAX: usize = 4096;

unsafe fn fail_child(err_fd: RawFd, errno: libc::c_int) -> ! {
    let bytes = errno.to_ne_bytes();
    let mut off = 0usize;
    while off < bytes.len() {
        let rc = unsafe { libc::write(err_fd, bytes[off..].as_ptr().cast(), bytes.len() - off) };
        if rc > 0 {
            off += rc as usize;
        } else if rc < 0 && last_errno() == libc::EINTR {
            continue;
        } else {
            break;
        }
    }
    unsafe { libc::_exit(127) }
}

unsafe fn dup_ge7(fd: RawFd, err_fd: RawFd) -> RawFd {
    let r = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 7) };
    if r < 0 {
        unsafe { fail_child(err_fd, last_errno()) };
    }
    r
}

unsafe fn dup2_retry(src: RawFd, dst: RawFd, err_fd: RawFd) {
    loop {
        let rc = unsafe { libc::dup2(src, dst) };
        if rc >= 0 {
            return;
        }
        let e = last_errno();
        if e != libc::EINTR {
            unsafe { fail_child(err_fd, e) };
        }
    }
}

unsafe fn dup2_cloexec(src: RawFd, dst: RawFd, err_fd: RawFd) {
    unsafe { dup2_retry(src, dst, err_fd) };
    if unsafe { libc::fcntl(dst, libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
        unsafe { fail_child(err_fd, last_errno()) };
    }
}

unsafe fn close_fds_from(first: u32, max_fd: u32) {
    const SYS_CLOSE_RANGE: libc::c_long = 436;
    let rc = unsafe { libc::syscall(SYS_CLOSE_RANGE, first as libc::c_uint, u32::MAX, 0u32) };
    if rc < 0 {
        for fd in first..max_fd {
            unsafe {
                let _ = libc::close(fd as RawFd);
            }
        }
    }
}

unsafe fn write_all_raw(fd: RawFd, data: &[u8]) -> Result<(), libc::c_int> {
    let mut off = 0usize;
    while off < data.len() {
        let rc = unsafe { libc::write(fd, data[off..].as_ptr().cast(), data.len() - off) };
        if rc > 0 {
            off += rc as usize;
        } else if rc == 0 {
            return Err(libc::EIO);
        } else {
            let e = last_errno();
            if e != libc::EINTR {
                return Err(e);
            }
        }
    }
    Ok(())
}

pub(super) struct PreparedExec {
    pub(super) program: CString,
    pub(super) path_env: Option<Vec<u8>>,
    pub(super) scratch: Vec<u8>,
    pub(super) argv: Vec<CString>,
    pub(super) envp: Vec<CString>,
}

pub(super) fn prepare_exec_tables(
    program: &str,
    args: &[String],
    env: &[(String, String)],
) -> io::Result<PreparedExec> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "NUL byte in exec spec");
    if program.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "empty executable",
        ));
    }
    let bare = !program.contains('/');
    if bare && program.len() > EXEC_NAME_MAX {
        return Err(io::Error::from_raw_os_error(libc::ENAMETOOLONG));
    }

    let program_c = CString::new(program).map_err(|_| invalid())?;
    let mut dedup_env: Vec<(&str, &str)> = Vec::with_capacity(env.len());
    for (k, v) in env {
        if let Some(existing) = dedup_env.iter_mut().find(|(ek, _)| *ek == k.as_str()) {
            existing.1 = v.as_str();
        } else {
            dedup_env.push((k.as_str(), v.as_str()));
        }
    }

    let path_env = if bare {
        dedup_env
            .iter()
            .find(|(k, _)| *k == "PATH")
            .map(|(_, v)| v.as_bytes().to_vec())
    } else {
        None
    };

    let mut argv = Vec::with_capacity(1 + args.len());
    argv.push(program_c.clone());
    for a in args {
        argv.push(CString::new(a.as_str()).map_err(|_| invalid())?);
    }

    let mut envp = Vec::with_capacity(dedup_env.len());
    for (k, v) in dedup_env {
        envp.push(CString::new(format!("{k}={v}")).map_err(|_| invalid())?);
    }

    let scratch = if path_env.is_some() {
        vec![0u8; EXEC_PATH_MAX]
    } else {
        Vec::new()
    };

    Ok(PreparedExec {
        program: program_c,
        path_env,
        scratch,
        argv,
        envp,
    })
}

fn child_dead_before_gate(target: &ChildTarget) -> bool {
    match target {
        ChildTarget::Exited => true,
        ChildTarget::PidFd(fd) => pidfd_wait_state(fd) != ChildWaitState::Alive,
        ChildTarget::Pid { pid, .. } => pid_wait_state(*pid) != ChildWaitState::Alive,
    }
}

fn decode_child_errno(err_buf: [u8; 4], cwd_display: &str) -> io::Error {
    let raw = i32::from_ne_bytes(err_buf);
    if raw & CHILD_ERR_CHDIR != 0 {
        let e = io::Error::from_raw_os_error(raw & !CHILD_ERR_CHDIR);
        io::Error::new(e.kind(), format!("workdir {cwd_display:?}: {e}"))
    } else {
        io::Error::from_raw_os_error(raw)
    }
}

pub(super) fn drain_err_pipe_nonblocking(err_r: &OwnedFd) -> ([u8; 4], usize) {
    let mut err_buf = [0u8; 4];
    let mut err_off = 0usize;
    while err_off < err_buf.len() {
        let rc = unsafe {
            libc::read(
                err_r.as_raw_fd(),
                err_buf[err_off..].as_mut_ptr().cast(),
                err_buf.len() - err_off,
            )
        };
        if rc > 0 {
            err_off += rc as usize;
        } else if rc == 0 {
            break;
        } else if last_errno() == libc::EINTR {
            continue;
        } else {
            break;
        }
    }
    (err_buf, err_off)
}

impl Reaper {
    pub fn spawn_unlocked(
        &self,
        spec: UnlockedSpawnSpec,
    ) -> io::Result<(ChildTarget, PgrpTarget, Receiver<i32>)> {
        self.spawn_unlocked_inner(spec, None)
    }

    pub(super) fn spawn_unlocked_inner(
        &self,
        spec: UnlockedSpawnSpec,
        before_reg: Option<Box<dyn FnOnce(libc::pid_t)>>,
    ) -> io::Result<(ChildTarget, PgrpTarget, Receiver<i32>)> {
        let cancel_fd = spec.cancel_fd;
        if cancel_fd_closed(cancel_fd) {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "peer disconnected before spawn",
            ));
        }
        let mut prepared = prepare_exec_tables(&spec.program, &spec.args, &spec.env)?;
        let mut argv_ptrs: Vec<*const libc::c_char> =
            prepared.argv.iter().map(|c| c.as_ptr()).collect();
        argv_ptrs.push(std::ptr::null());
        let mut envp_ptrs: Vec<*const libc::c_char> =
            prepared.envp.iter().map(|c| c.as_ptr()).collect();
        envp_ptrs.push(std::ptr::null());

        let (go_r, go_w) = sys::pipe()?;
        let (err_r, err_w) = sys::pipe()?;
        sys::set_nonblocking(&err_r)?;
        let sc = unsafe { libc::sysconf(libc::_SC_OPEN_MAX) };
        let max_fd: u32 = if sc > 0 {
            (sc as u64).clamp(1024, 65536) as u32
        } else {
            4096
        };

        let stdin_raw = spec.stdin.as_raw_fd();
        let stdout_raw = spec.stdout.as_raw_fd();
        let stderr_raw = spec.stderr.as_raw_fd();
        let go_r_raw = go_r.as_raw_fd();
        let err_w_raw = err_w.as_raw_fd();
        let cwd_ptr = spec.cwd.as_ptr();
        let cwd_display = spec.cwd.to_string_lossy().into_owned();
        let procs_raw = spec.cgroup_procs_fd.as_ref().map(AsRawFd::as_raw_fd);
        let pty = spec.pty;

        let mut pidfd_raw: libc::c_int = -1;
        let mut cl_args: libc::clone_args = unsafe { std::mem::zeroed() };
        cl_args.flags = libc::CLONE_PIDFD as u64;
        cl_args.pidfd = (&mut pidfd_raw as *mut libc::c_int) as u64;
        cl_args.exit_signal = libc::SIGCHLD as u64;
        let clone_rc = unsafe {
            libc::syscall(
                libc::SYS_clone3,
                &mut cl_args as *mut libc::clone_args,
                std::mem::size_of::<libc::clone_args>(),
            )
        };
        let pid = if clone_rc >= 0 {
            clone_rc as libc::pid_t
        } else {
            let e = last_errno();
            if e == libc::ENOSYS || e == libc::EPERM {
                pidfd_raw = -1;
                let fpid = unsafe { libc::fork() };
                if fpid < 0 {
                    return Err(io::Error::last_os_error());
                }
                fpid
            } else {
                return Err(io::Error::from_raw_os_error(e));
            }
        };
        if pid == 0 {
            unsafe {
                let r_err = dup_ge7(err_w_raw, err_w_raw);
                let r_in = dup_ge7(stdin_raw, r_err);
                let r_out = dup_ge7(stdout_raw, r_err);
                let r_stderr = dup_ge7(stderr_raw, r_err);
                let r_go = dup_ge7(go_r_raw, r_err);
                let r_procs = procs_raw.map(|fd| dup_ge7(fd, r_err));

                dup2_retry(r_in, 0, r_err);
                dup2_retry(r_out, 1, r_err);
                dup2_retry(r_stderr, 2, r_err);
                dup2_cloexec(r_go, 3, r_err);
                dup2_cloexec(r_err, 4, r_err);
                let close_from: u32 = if let Some(rp) = r_procs {
                    dup2_cloexec(rp, 5, 4);
                    6
                } else {
                    5
                };
                close_fds_from(close_from, max_fd);

                let mut empty: libc::sigset_t = std::mem::zeroed();
                libc::sigemptyset(&mut empty);
                libc::sigprocmask(libc::SIG_SETMASK, &empty, std::ptr::null_mut());
                libc::signal(libc::SIGPIPE, libc::SIG_DFL);

                let mut gate = [0u8; 1];
                loop {
                    let rc = libc::read(3, gate.as_mut_ptr().cast(), 1);
                    if rc == 1 {
                        if gate[0] != 1 {
                            libc::_exit(127);
                        }
                        break;
                    }
                    if rc == 0 {
                        libc::_exit(127);
                    }
                    let e = last_errno();
                    if e != libc::EINTR {
                        fail_child(4, e);
                    }
                }
                let _ = libc::close(3);

                if r_procs.is_some() {
                    if let Err(e) = write_all_raw(5, b"0\n") {
                        fail_child(4, e);
                    }
                    let _ = libc::close(5);
                }
                if libc::chdir(cwd_ptr) < 0 {
                    fail_child(4, CHILD_ERR_CHDIR | last_errno());
                }

                if pty {
                    if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY, 0) < 0 {
                        fail_child(4, last_errno());
                    }
                } else if libc::setpgid(0, 0) < 0 {
                    fail_child(4, last_errno());
                }

                let Some(path_bytes) = prepared.path_env.as_deref() else {
                    libc::execve(
                        prepared.program.as_ptr(),
                        argv_ptrs.as_ptr(),
                        envp_ptrs.as_ptr(),
                    );
                    fail_child(4, last_errno());
                };

                let prog_bytes = prepared.program.as_bytes();
                let scratch = &mut prepared.scratch;
                let mut saved_eacces: Option<libc::c_int> = None;
                let mut final_err = libc::ENOENT;
                let mut tried_any = false;
                let mut saw_too_long = false;

                for dir in path_bytes.split(|&b| b == b':') {
                    let cand_ptr = if dir.is_empty() {
                        prepared.program.as_ptr()
                    } else {
                        let need_slash = !dir.ends_with(b"/");
                        let total = dir
                            .len()
                            .checked_add(usize::from(need_slash))
                            .and_then(|n| n.checked_add(prog_bytes.len()))
                            .and_then(|n| n.checked_add(1));
                        if total.is_none_or(|n| n > scratch.len()) {
                            saw_too_long = true;
                            continue;
                        }
                        let mut pos = dir.len();
                        scratch[..pos].copy_from_slice(dir);
                        if need_slash {
                            scratch[pos] = b'/';
                            pos += 1;
                        }
                        scratch[pos..pos + prog_bytes.len()].copy_from_slice(prog_bytes);
                        scratch[pos + prog_bytes.len()] = 0;
                        scratch.as_ptr().cast::<libc::c_char>()
                    };
                    tried_any = true;
                    libc::execve(cand_ptr, argv_ptrs.as_ptr(), envp_ptrs.as_ptr());
                    let e = last_errno();
                    match e {
                        libc::ENOENT | libc::ENOTDIR | libc::ENAMETOOLONG => final_err = e,
                        libc::EACCES | libc::EPERM | libc::EISDIR => saved_eacces = Some(e),
                        other => {
                            final_err = other;
                            saved_eacces = None;
                            break;
                        }
                    }
                }
                if !tried_any && saw_too_long {
                    fail_child(4, libc::ENAMETOOLONG);
                }
                fail_child(4, saved_eacces.unwrap_or(final_err));
            }
        }

        let clone_pidfd = if pidfd_raw >= 0 {
            Some(unsafe { OwnedFd::from_raw_fd(pidfd_raw) })
        } else {
            None
        };
        drop(go_r);
        drop(err_w);
        drop(spec);

        if let Some(hook) = before_reg {
            hook(pid);
        }

        let (target, pgrp, rx) = {
            let mut table = self.watched.lock().unwrap_or_else(PoisonError::into_inner);
            match clone_pidfd {
                Some(fd) => {
                    if pidfd_wait_state(&fd) != ChildWaitState::Reaped {
                        let (token, rx) = table.register(pid);
                        (ChildTarget::PidFd(fd), PgrpTarget { pid, token }, rx)
                    } else {
                        let (_tx, rx) = mpsc::channel();
                        (ChildTarget::Exited, PgrpTarget { pid, token: 0 }, rx)
                    }
                }
                None => match sys::pidfd_open(pid) {
                    Ok(fd) if pidfd_wait_state(&fd) != ChildWaitState::Reaped => {
                        let (token, rx) = table.register(pid);
                        (ChildTarget::PidFd(fd), PgrpTarget { pid, token }, rx)
                    }
                    Ok(_) => {
                        let (_tx, rx) = mpsc::channel();
                        (ChildTarget::Exited, PgrpTarget { pid, token: 0 }, rx)
                    }
                    Err(e) if e.raw_os_error() == Some(libc::ESRCH) => {
                        let (_tx, rx) = mpsc::channel();
                        (ChildTarget::Exited, PgrpTarget { pid, token: 0 }, rx)
                    }
                    Err(_) if pid_wait_state(pid) == ChildWaitState::Reaped => {
                        let (_tx, rx) = mpsc::channel();
                        (ChildTarget::Exited, PgrpTarget { pid, token: 0 }, rx)
                    }
                    Err(_) => {
                        let (token, rx) = table.register(pid);
                        (
                            ChildTarget::Pid { pid, token },
                            PgrpTarget { pid, token },
                            rx,
                        )
                    }
                },
            }
        };

        // Do not rely on `write(go_w)` returning EPIPE if the child died before
        // gate release: a concurrent `fork()`/`clone3()` in another thread can
        // transiently hold `go_r`/`err_w` open in the sibling child.
        if child_dead_before_gate(&target) {
            drop(go_w);
            let (err_buf, err_off) = drain_err_pipe_nonblocking(&err_r);
            drop(err_r);
            self.finish_failed_unlocked_child(pgrp, &target, &rx);
            if err_off == 4 {
                return Err(decode_child_errno(err_buf, &cwd_display));
            }
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "child terminated before gate release",
            ));
        }

        let go_byte = [1u8];
        let mut gate_err = None;
        loop {
            let rc = unsafe { libc::write(go_w.as_raw_fd(), go_byte.as_ptr().cast(), 1) };
            if rc == 1 {
                break;
            }
            if rc == 0 {
                gate_err = Some(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "short write to child registration gate",
                ));
                break;
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                gate_err = Some(e);
                break;
            }
        }
        drop(go_w);

        let mut err_buf = [0u8; 4];
        let mut err_off = 0usize;
        while err_off < err_buf.len() {
            if cancel_fd_closed(cancel_fd) {
                self.signal_target(&target, libc::SIGKILL);
                let _ = self.signal_pgrp_target(pgrp, libc::SIGKILL);
                self.finish_failed_unlocked_child(pgrp, &target, &rx);
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "peer disconnected during spawn",
                ));
            }
            let rc = unsafe {
                libc::read(
                    err_r.as_raw_fd(),
                    err_buf[err_off..].as_mut_ptr().cast(),
                    err_buf.len() - err_off,
                )
            };
            if rc > 0 {
                err_off += rc as usize;
                continue;
            }
            if rc == 0 {
                break;
            }
            let e = io::Error::last_os_error();
            match e.kind() {
                io::ErrorKind::Interrupted => continue,
                io::ErrorKind::WouldBlock => {
                    let mut pfds = [
                        libc::pollfd {
                            fd: err_r.as_raw_fd(),
                            events: libc::POLLIN,
                            revents: 0,
                        },
                        libc::pollfd {
                            fd: cancel_fd.unwrap_or(-1),
                            events: libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR,
                            revents: 0,
                        },
                    ];
                    let nfds = if cancel_fd.is_some() { 2 } else { 1 };
                    let prc = unsafe { libc::poll(pfds.as_mut_ptr(), nfds, -1) };
                    if prc < 0 {
                        let pe = io::Error::last_os_error();
                        if pe.kind() == io::ErrorKind::Interrupted {
                            continue;
                        }
                        self.signal_target(&target, libc::SIGKILL);
                        let _ = self.signal_pgrp_target(pgrp, libc::SIGKILL);
                        self.finish_failed_unlocked_child(pgrp, &target, &rx);
                        return Err(pe);
                    }
                    if nfds == 2
                        && (pfds[1].revents
                            & (libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR | libc::POLLNVAL))
                            != 0
                    {
                        self.signal_target(&target, libc::SIGKILL);
                        let _ = self.signal_pgrp_target(pgrp, libc::SIGKILL);
                        self.finish_failed_unlocked_child(pgrp, &target, &rx);
                        return Err(io::Error::new(
                            io::ErrorKind::BrokenPipe,
                            "peer disconnected during spawn",
                        ));
                    }
                }
                _ => {
                    self.signal_target(&target, libc::SIGKILL);
                    let _ = self.signal_pgrp_target(pgrp, libc::SIGKILL);
                    self.finish_failed_unlocked_child(pgrp, &target, &rx);
                    return Err(e);
                }
            }
        }
        drop(err_r);

        if err_off == 0 {
            if let Some(e) = gate_err {
                self.signal_target(&target, libc::SIGKILL);
                let _ = self.signal_pgrp_target(pgrp, libc::SIGKILL);
                self.finish_failed_unlocked_child(pgrp, &target, &rx);
                return Err(io::Error::new(
                    e.kind(),
                    format!("failed to release child registration gate: {e}"),
                ));
            }
            debug_assert!(!matches!(target, ChildTarget::Exited));
            if cancel_fd_closed(cancel_fd) {
                self.signal_target(&target, libc::SIGKILL);
                let _ = self.signal_pgrp_target(pgrp, libc::SIGKILL);
                self.finish_failed_unlocked_child(pgrp, &target, &rx);
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "peer disconnected during spawn",
                ));
            }
            return Ok((target, pgrp, rx));
        }

        self.finish_failed_unlocked_child(pgrp, &target, &rx);
        if err_off == 4 {
            Err(decode_child_errno(err_buf, &cwd_display))
        } else {
            Err(io::Error::other("child terminated before completing exec"))
        }
    }

    fn finish_failed_unlocked_child(
        &self,
        pgrp: PgrpTarget,
        target: &ChildTarget,
        rx: &Receiver<i32>,
    ) {
        if !matches!(target, ChildTarget::Exited) {
            let _ = rx.recv_timeout(Duration::from_millis(500));
        }
        let mut table = self.watched.lock().unwrap_or_else(PoisonError::into_inner);
        if table.matches(pgrp.pid, pgrp.token) {
            table.children.remove(&pgrp.pid);
        }
    }
}
