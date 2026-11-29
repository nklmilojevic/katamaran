//! Process reaping, PIDFD-pinned child spawning, and bounded command execution
//! for PID 1.
//!
//! Because PID 1 inherits every orphan and `reap_loop` collects exits via
//! `waitid(P_ALL)`, every child must be spawned through [`Reaper`].

mod bounded;
mod spawn_unlocked;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::io;
use std::os::fd::{AsRawFd, OwnedFd};
use std::process::Command;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::Duration;

use super::sys;

pub use bounded::{
    BoundedOutput, DEFAULT_PATH, DEFAULT_POST_EXIT_DRAIN, RunBoundedOpts, drain_pipe_capped,
};
pub use spawn_unlocked::UnlockedSpawnSpec;

struct WatchedChild {
    token: u64,
    tx: Sender<i32>,
}

#[derive(Default)]
struct WatchTable {
    next_token: u64,
    children: HashMap<i32, WatchedChild>,
}

impl WatchTable {
    fn register(&mut self, pid: i32) -> (u64, Receiver<i32>) {
        self.next_token += 1;
        let token = self.next_token;
        let (tx, rx) = mpsc::channel();
        self.children.insert(pid, WatchedChild { token, tx });
        (token, rx)
    }

    fn matches(&self, pid: i32, token: u64) -> bool {
        self.children.get(&pid).is_some_and(|w| w.token == token)
    }
}

/// Reaps all children. PID 1 inherits every orphan, so something must wait
/// for them; processes started through [`Reaper::spawn_pidfd`] also get their
/// exit status delivered on a channel.
#[derive(Clone)]
pub struct Reaper {
    watched: Arc<Mutex<WatchTable>>,
}

/// Identity-pinned handle for a child spawned in its own process group.
/// `token` uniquely identifies this spawn inside [`Reaper`], so once the
/// leader is reaped a recycled PID can never match this handle.
#[derive(Clone, Copy, Debug)]
pub struct PgrpTarget {
    pid: i32,
    token: u64,
}

impl PgrpTarget {
    /// Process-group (and, for PTY sessions, session) id. Only for comparing
    /// against kernel-reported ids; signal through [`Reaper`], which pins the
    /// token against PID reuse.
    pub fn id(&self) -> i32 {
        self.pid
    }
}

/// How to signal a spawned child without racing PID reuse.
#[derive(Debug)]
pub enum ChildTarget {
    /// Kernel pidfd: `pidfd_send_signal` returns `ESRCH` once reaped.
    PidFd(OwnedFd),
    /// Fallback when `pidfd_open` is unavailable on the kernel.
    /// `token` pins this specific spawn so a recycled PID can never match.
    Pid { pid: i32, token: u64 },
    /// The child had already exited and been reaped before `pidfd_open` ran.
    Exited,
}

fn last_errno() -> libc::c_int {
    io::Error::last_os_error()
        .raw_os_error()
        .unwrap_or(libc::EIO)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ChildWaitState {
    Alive,
    Zombie,
    Reaped,
}

fn waitid_state(idtype: libc::idtype_t, id: libc::id_t) -> ChildWaitState {
    loop {
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let rc = unsafe {
            libc::waitid(
                idtype,
                id,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if rc == 0 {
            return if unsafe { info.si_pid() } > 0 {
                ChildWaitState::Zombie
            } else {
                ChildWaitState::Alive
            };
        }
        let e = last_errno();
        if e == libc::EINTR {
            continue;
        }
        if matches!(e, libc::ECHILD | libc::ESRCH) {
            return ChildWaitState::Reaped;
        }
        return ChildWaitState::Alive;
    }
}

pub(super) fn pidfd_wait_state(pidfd: &OwnedFd) -> ChildWaitState {
    waitid_state(libc::P_PIDFD, pidfd.as_raw_fd() as libc::id_t)
}

pub(super) fn pid_wait_state(pid: libc::pid_t) -> ChildWaitState {
    if pid <= 0 {
        return ChildWaitState::Reaped;
    }
    waitid_state(libc::P_PID, pid as libc::id_t)
}

impl Reaper {
    pub fn start() -> io::Result<Reaper> {
        let r = Reaper {
            watched: Arc::new(Mutex::new(WatchTable::default())),
        };
        let watched = r.watched.clone();
        thread::Builder::new()
            .name("reaper".into())
            .spawn(move || reap_loop(&watched))?;
        Ok(r)
    }

    /// Process-wide shared [`Reaper`] for unit tests. Only reaps PIDs
    /// registered in `watched` so parallel tests spawning unrelated children
    /// (such as `Command::new("sqlite3").output()`) never lose their child
    /// exit status to `waitid(P_ALL)`.
    #[cfg(test)]
    pub fn shared_for_tests() -> Reaper {
        static TEST_REAPER: std::sync::LazyLock<Reaper> = std::sync::LazyLock::new(|| {
            let r = Reaper {
                watched: Arc::new(Mutex::new(WatchTable::default())),
            };
            let watched = r.watched.clone();
            thread::Builder::new()
                .name("test-reaper".into())
                .spawn(move || reap_loop_watched(&watched))
                .expect("spawn test reaper thread");
            r
        });
        TEST_REAPER.clone()
    }

    pub fn spawn_pidfd(&self, cmd: &mut Command) -> io::Result<(ChildTarget, Receiver<i32>)> {
        let (target, _, rx) = self.spawn_pidfd_pgrp(cmd)?;
        Ok((target, rx))
    }

    pub fn spawn_pidfd_pgrp(
        &self,
        cmd: &mut Command,
    ) -> io::Result<(ChildTarget, PgrpTarget, Receiver<i32>)> {
        let mut table = self.watched.lock().unwrap_or_else(PoisonError::into_inner);
        let child = cmd.spawn()?;
        let pid = child.id() as i32;
        let (token, rx) = table.register(pid);
        let target = match sys::pidfd_open(pid) {
            Ok(fd) => ChildTarget::PidFd(fd),
            Err(e) if e.raw_os_error() == Some(libc::ESRCH) => ChildTarget::Exited,
            Err(_) => ChildTarget::Pid { pid, token },
        };
        Ok((target, PgrpTarget { pid, token }, rx))
    }

    pub fn signal_target(&self, target: &ChildTarget, sig: i32) {
        match target {
            ChildTarget::PidFd(fd) => {
                let _ = sys::pidfd_send_signal(fd, sig);
            }
            ChildTarget::Pid { pid, token } => {
                let table = self.watched.lock().unwrap_or_else(PoisonError::into_inner);
                if table.matches(*pid, *token) {
                    unsafe { libc::kill(*pid, sig) };
                }
            }
            ChildTarget::Exited => {}
        }
    }

    pub fn signal_pgrp_target(&self, target: PgrpTarget, sig: i32) -> bool {
        let table = self.watched.lock().unwrap_or_else(PoisonError::into_inner);
        if table.matches(target.pid, target.token) {
            unsafe { libc::kill(-target.pid, sig) };
            true
        } else {
            false
        }
    }
}

fn reap_loop(watched: &Mutex<WatchTable>) {
    loop {
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::waitid(libc::P_ALL, 0, &mut info, libc::WEXITED | libc::WNOWAIT) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            thread::sleep(Duration::from_millis(50));
            continue;
        }
        let pid = unsafe { info.si_pid() };
        if pid <= 0 {
            continue;
        }
        let mut status = 0;
        let tx = {
            let mut table = watched.lock().unwrap_or_else(PoisonError::into_inner);
            let reaped = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
            if reaped > 0 {
                table.children.remove(&reaped).map(|w| w.tx)
            } else {
                None
            }
        };
        if let Some(tx) = tx {
            let _ = tx.send(status);
        }
    }
}

#[cfg(test)]
fn reap_loop_watched(watched: &Mutex<WatchTable>) {
    loop {
        let mut done = Vec::new();
        {
            let mut table = watched.lock().unwrap_or_else(PoisonError::into_inner);
            let pids: Vec<i32> = table.children.keys().copied().collect();
            for pid in pids {
                let mut status = 0;
                let reaped = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
                if reaped > 0
                    && let Some(w) = table.children.remove(&reaped)
                {
                    done.push((w.tx, status));
                }
            }
        }
        let had_work = !done.is_empty();
        for (tx, status) in done {
            let _ = tx.send(status);
        }
        if !had_work {
            thread::sleep(Duration::from_millis(5));
        }
    }
}

pub fn describe_status(status: i32) -> String {
    if libc::WIFEXITED(status) {
        format!("exited with status {}", libc::WEXITSTATUS(status))
    } else if libc::WIFSIGNALED(status) {
        format!("killed by signal {}", libc::WTERMSIG(status))
    } else {
        format!("wait status {status}")
    }
}
