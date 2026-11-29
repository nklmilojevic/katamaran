use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use super::spawn_unlocked::{
    EXEC_NAME_MAX, EXEC_PATH_MAX, drain_err_pipe_nonblocking, prepare_exec_tables,
};
use super::*;

#[test]
fn describes_wait_status() {
    assert_eq!(describe_status(1 << 8), "exited with status 1");
    assert_eq!(describe_status(9), "killed by signal 9");
}

#[test]
fn watch_table_token_rejects_recycled_pid() {
    let mut table = WatchTable::default();
    let (tok1, _rx1) = table.register(4242);
    assert!(table.matches(4242, tok1));
    table.children.remove(&4242);
    assert!(!table.matches(4242, tok1));
    let (tok2, _rx2) = table.register(4242);
    assert_ne!(tok1, tok2);
    assert!(!table.matches(4242, tok1));
    assert!(table.matches(4242, tok2));
}

fn open_devnull_fd() -> OwnedFd {
    let fd = unsafe { libc::open(c"/dev/null".as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) };
    assert!(fd >= 0);
    unsafe { OwnedFd::from_raw_fd(fd) }
}

#[test]
fn spawn_unlocked_closes_unrelated_fds_before_gate_avoiding_deadlock() {
    let reaper = Reaper::shared_for_tests();
    let (at_gate_tx, at_gate_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();

    let (extra_r, extra_w) = sys::pipe().unwrap();
    let (out_r, out_w) = sys::pipe().unwrap();

    let r2 = reaper.clone();
    let unlocked = thread::spawn(move || {
        let spec = UnlockedSpawnSpec {
            program: "/bin/sh".into(),
            args: vec!["-c".into(), "echo ok".into()],
            env: vec![("PATH".into(), DEFAULT_PATH.into())],
            stdin: open_devnull_fd(),
            stdout: out_w,
            stderr: open_devnull_fd(),
            cwd: c"/".into(),
            cgroup_procs_fd: None,
            pty: false,
            cancel_fd: None,
        };
        r2.spawn_unlocked_inner(
            spec,
            Some(Box::new(move |_pid| {
                let _ = at_gate_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_secs(5));
            })),
        )
    });

    at_gate_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    drop(extra_w);
    let mut pfd = libc::pollfd {
        fd: extra_r.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    assert!(unsafe { libc::poll(&mut pfd, 1, 1000) } > 0);

    let (_, rx_other) = reaper.spawn_pidfd(&mut Command::new("/bin/true")).unwrap();
    assert_eq!(rx_other.recv_timeout(Duration::from_secs(2)).unwrap(), 0);

    let _ = release_tx.send(());
    let (_, _, rx_unlocked) = unlocked.join().unwrap().unwrap();
    assert_eq!(rx_unlocked.recv_timeout(Duration::from_secs(2)).unwrap(), 0);
    drop(out_r);
}

#[test]
fn spawn_unlocked_exec_failure_reaps_without_panicking_and_reaper_continues() {
    let reaper = Reaper::shared_for_tests();
    for _ in 0..8 {
        let spec = UnlockedSpawnSpec {
            program: "/no/such/binary-kat-test".into(),
            args: vec![],
            env: vec![("PATH".into(), DEFAULT_PATH.into())],
            stdin: open_devnull_fd(),
            stdout: open_devnull_fd(),
            stderr: open_devnull_fd(),
            cwd: c"/".into(),
            cgroup_procs_fd: None,
            pty: false,
            cancel_fd: None,
        };
        let err = reaper.spawn_unlocked(spec).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound, "{err}");
    }
    let (_, rx) = reaper.spawn_pidfd(&mut Command::new("/bin/true")).unwrap();
    assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), 0);
}

#[test]
fn spawn_unlocked_skips_registration_when_child_already_reaped_before_lock() {
    let reaper = Reaper::shared_for_tests();
    let spec = UnlockedSpawnSpec {
        program: "/bin/true".into(),
        args: vec![],
        env: vec![("PATH".into(), DEFAULT_PATH.into())],
        stdin: open_devnull_fd(),
        stdout: open_devnull_fd(),
        stderr: open_devnull_fd(),
        cwd: c"/".into(),
        cgroup_procs_fd: None,
        pty: false,
        cancel_fd: None,
    };
    let (pid_tx, pid_rx) = mpsc::channel();
    let err = match reaper.spawn_unlocked_inner(
        spec,
        Some(Box::new(move |pid| {
            let _ = pid_tx.send(pid);
            unsafe {
                libc::kill(pid, libc::SIGKILL);
                let mut st = 0;
                while libc::waitpid(pid, &mut st, 0) < 0 {
                    if io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
                        break;
                    }
                }
            }
        })),
    ) {
        Ok(_) => panic!("already-reaped child must not report spawn success"),
        Err(e) => e,
    };
    assert_eq!(err.kind(), io::ErrorKind::BrokenPipe, "{err}");
    let observed_pid = pid_rx.recv().unwrap();
    assert!(
        !reaper
            .watched
            .lock()
            .unwrap()
            .children
            .contains_key(&observed_pid)
    );
}

#[test]
fn spawn_unlocked_fails_when_child_dies_before_gate_release() {
    let reaper = Reaper::shared_for_tests();
    let spec = UnlockedSpawnSpec {
        program: "/bin/true".into(),
        args: vec![],
        env: vec![("PATH".into(), DEFAULT_PATH.into())],
        stdin: open_devnull_fd(),
        stdout: open_devnull_fd(),
        stderr: open_devnull_fd(),
        cwd: c"/".into(),
        cgroup_procs_fd: None,
        pty: false,
        cancel_fd: None,
    };
    let err = match reaper.spawn_unlocked_inner(
        spec,
        Some(Box::new(|pid| {
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
            let deadline = Instant::now() + Duration::from_secs(2);
            while Instant::now() < deadline {
                if unsafe { libc::kill(pid, 0) } < 0
                    && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
                {
                    break;
                }
                if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat"))
                    && stat
                        .rsplit_once(") ")
                        .is_some_and(|(_, rest)| rest.starts_with('Z'))
                {
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }
        })),
    ) {
        Ok(_) => panic!("child killed before gate release must not report spawn success"),
        Err(e) => e,
    };
    assert_eq!(err.kind(), io::ErrorKind::BrokenPipe, "{err}");
}

#[test]
fn wait_state_distinguishes_alive_zombie_and_reaped_and_err_drain_is_nonblocking() {
    let (r, w) = sys::pipe().unwrap();
    sys::set_nonblocking(&r).unwrap();
    // Simulate a sibling holding err_w open: drain must return immediately without blocking.
    let (_, off) = drain_err_pipe_nonblocking(&r);
    assert_eq!(off, 0);
    let bytes = libc::ENOENT.to_ne_bytes();
    assert_eq!(
        unsafe { libc::write(w.as_raw_fd(), bytes.as_ptr().cast(), bytes.len()) },
        4
    );
    let (buf, off) = drain_err_pipe_nonblocking(&r);
    assert_eq!(off, 4);
    assert_eq!(i32::from_ne_bytes(buf), libc::ENOENT);
    drop(w);
    drop(r);

    let mut child = Command::new("/bin/sleep").arg("10").spawn().unwrap();
    let pid = child.id() as libc::pid_t;
    let pidfd = sys::pidfd_open(pid).ok();
    assert_eq!(pid_wait_state(pid), ChildWaitState::Alive);
    if let Some(ref fd) = pidfd {
        assert_eq!(pidfd_wait_state(fd), ChildWaitState::Alive);
    }

    let _ = child.kill();
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline && pid_wait_state(pid) == ChildWaitState::Alive {
        thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(pid_wait_state(pid), ChildWaitState::Zombie);
    if let Some(ref fd) = pidfd {
        assert_eq!(pidfd_wait_state(fd), ChildWaitState::Zombie);
    }

    let _ = child.wait().unwrap();
    assert_eq!(pid_wait_state(pid), ChildWaitState::Reaped);
    if let Some(ref fd) = pidfd {
        assert_eq!(pidfd_wait_state(fd), ChildWaitState::Reaped);
    }
}

#[test]
fn spawn_unlocked_pre_gate_death_fails_cleanly_under_concurrent_fork_racers() {
    use std::sync::Arc;

    let reaper = Reaper::shared_for_tests();
    let stop = Arc::new(AtomicBool::new(false));
    let mut racers = Vec::new();
    for _ in 0..4 {
        let stop = stop.clone();
        racers.push(thread::spawn(move || {
            let req = libc::timespec {
                tv_sec: 0,
                tv_nsec: 200_000,
            };
            while !stop.load(Ordering::Relaxed) {
                let pid = unsafe { libc::fork() };
                if pid == 0 {
                    unsafe {
                        libc::nanosleep(&req, std::ptr::null_mut());
                        libc::_exit(0);
                    }
                } else if pid > 0 {
                    let mut st = 0;
                    unsafe {
                        while libc::waitpid(pid, &mut st, 0) < 0 {
                            if io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
                                break;
                            }
                        }
                    }
                } else {
                    thread::sleep(Duration::from_millis(1));
                }
            }
        }));
    }

    for iter in 0..40 {
        let reap_in_hook = iter % 2 == 0;
        let spec = UnlockedSpawnSpec {
            program: "/bin/true".into(),
            args: vec![],
            env: vec![("PATH".into(), DEFAULT_PATH.into())],
            stdin: open_devnull_fd(),
            stdout: open_devnull_fd(),
            stderr: open_devnull_fd(),
            cwd: c"/".into(),
            cgroup_procs_fd: None,
            pty: false,
            cancel_fd: None,
        };
        let (pid_tx, pid_rx) = mpsc::channel();
        let err = match reaper.spawn_unlocked_inner(
            spec,
            Some(Box::new(move |pid| {
                let _ = pid_tx.send(pid);
                unsafe {
                    libc::kill(pid, libc::SIGKILL);
                }
                if reap_in_hook {
                    let mut st = 0;
                    unsafe {
                        while libc::waitpid(pid, &mut st, 0) < 0 {
                            if io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
                                break;
                            }
                        }
                    }
                } else {
                    let deadline = Instant::now() + Duration::from_secs(2);
                    while Instant::now() < deadline {
                        if unsafe { libc::kill(pid, 0) } < 0
                            && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
                        {
                            break;
                        }
                        if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat"))
                            && stat
                                .rsplit_once(") ")
                                .is_some_and(|(_, rest)| rest.starts_with('Z'))
                        {
                            break;
                        }
                        thread::sleep(Duration::from_millis(1));
                    }
                }
            })),
        ) {
            Ok(_) => panic!(
                "pre-gate child death must fail even with concurrent fork() racers (iter={iter}, reap_in_hook={reap_in_hook})"
            ),
            Err(e) => e,
        };
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe, "{err}");
        let observed_pid = pid_rx.recv().unwrap();
        assert!(
            !reaper
                .watched
                .lock()
                .unwrap()
                .children
                .contains_key(&observed_pid)
        );
    }

    stop.store(true, Ordering::Relaxed);
    for r in racers {
        r.join().unwrap();
    }
}

#[test]
fn prepare_exec_tables_bounds_path_lookup_memory_and_rejects_overlong_basename() {
    let huge_path = "/no-such-dir:".repeat(20_000);
    let overlong = "a".repeat(EXEC_NAME_MAX + 1);
    let err = prepare_exec_tables(&overlong, &[], &[("PATH".into(), huge_path.clone())])
        .err()
        .expect("overlong bare basename should be rejected");
    assert_eq!(err.raw_os_error(), Some(libc::ENAMETOOLONG));

    let max_name = "b".repeat(EXEC_NAME_MAX);
    let prepared =
        prepare_exec_tables(&max_name, &[], &[("PATH".into(), huge_path.clone())]).unwrap();
    assert_eq!(prepared.scratch.len(), EXEC_PATH_MAX);
    assert_eq!(prepared.path_env.as_deref(), Some(huge_path.as_bytes()));

    let reaper = Reaper::shared_for_tests();
    let path_with_overlong = format!("{}:/bin:/usr/bin", "/x".repeat(EXEC_PATH_MAX));
    let spec = UnlockedSpawnSpec {
        program: "true".into(),
        args: vec![],
        env: vec![("PATH".into(), path_with_overlong)],
        stdin: open_devnull_fd(),
        stdout: open_devnull_fd(),
        stderr: open_devnull_fd(),
        cwd: c"/".into(),
        cgroup_procs_fd: None,
        pty: false,
        cancel_fd: None,
    };
    let (_, _, rx) = reaper.spawn_unlocked(spec).unwrap();
    assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), 0);
}

#[test]
fn spawn_unlocked_enters_workdir_in_child_and_reports_failures() {
    let reaper = Reaper::shared_for_tests();
    let spawn = |cwd: &std::ffi::CStr| {
        reaper.spawn_unlocked(UnlockedSpawnSpec {
            program: "/bin/true".into(),
            args: vec![],
            env: vec![("PATH".into(), DEFAULT_PATH.into())],
            stdin: open_devnull_fd(),
            stdout: open_devnull_fd(),
            stderr: open_devnull_fd(),
            cwd: cwd.into(),
            cgroup_procs_fd: None,
            pty: false,
            cancel_fd: None,
        })
    };
    let err = spawn(c"/nonexistent-kat-workdir").unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotFound, "{err}");
    let err = spawn(c"/etc/passwd").unwrap_err();
    assert!(err.to_string().contains("workdir"), "{err}");
    let (_, _, rx) = spawn(c"/tmp").unwrap();
    assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), 0);
}

#[test]
fn spawn_unlocked_aborts_and_reaps_when_cancel_fd_closes() {
    let reaper = Reaper::shared_for_tests();
    let (peer_a, peer_b) = std::os::unix::net::UnixStream::pair().unwrap();
    drop(peer_a);
    let spec = UnlockedSpawnSpec {
        program: "/bin/true".into(),
        args: vec![],
        env: vec![("PATH".into(), DEFAULT_PATH.into())],
        stdin: open_devnull_fd(),
        stdout: open_devnull_fd(),
        stderr: open_devnull_fd(),
        cwd: c"/".into(),
        cgroup_procs_fd: None,
        pty: false,
        cancel_fd: Some(peer_b.as_raw_fd()),
    };
    let err = reaper.spawn_unlocked(spec).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::BrokenPipe, "{err}");

    let (peer_a, peer_b) = std::os::unix::net::UnixStream::pair().unwrap();
    let (stall_r, stall_w) = sys::pipe().unwrap();
    unsafe {
        let fl = libc::fcntl(stall_w.as_raw_fd(), libc::F_GETFL);
        assert!(
            fl >= 0 && libc::fcntl(stall_w.as_raw_fd(), libc::F_SETFL, fl | libc::O_NONBLOCK) == 0
        );
        let chunk = [b'x'; 4096];
        while libc::write(stall_w.as_raw_fd(), chunk.as_ptr().cast(), chunk.len()) > 0 {}
        assert_eq!(libc::fcntl(stall_w.as_raw_fd(), libc::F_SETFL, fl), 0);
    }
    let r2 = reaper.clone();
    let cancel_raw = peer_b.as_raw_fd();
    let spawner = thread::spawn(move || {
        let spec = UnlockedSpawnSpec {
            program: "/bin/true".into(),
            args: vec![],
            env: vec![("PATH".into(), DEFAULT_PATH.into())],
            stdin: open_devnull_fd(),
            stdout: open_devnull_fd(),
            stderr: open_devnull_fd(),
            cwd: c"/".into(),
            cgroup_procs_fd: Some(stall_w),
            pty: false,
            cancel_fd: Some(cancel_raw),
        };
        r2.spawn_unlocked(spec)
    });
    thread::sleep(Duration::from_millis(40));
    let t = Instant::now();
    drop(peer_a);
    let err = spawner.join().unwrap().unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::BrokenPipe, "{err}");
    assert!(t.elapsed() < Duration::from_secs(2));
    drop(peer_b);
    drop(stall_r);
}

#[test]
fn run_bounded_splits_streams_truncates_and_kills_grandchild_pgrp() {
    let reaper = Reaper::shared_for_tests();
    let mut cmd = Command::new("/bin/sh");
    cmd.args(["-c", "printf 'hello'; printf 'oops' >&2"]);
    let out = reaper
        .run_bounded(&mut cmd, RunBoundedOpts::new(Duration::from_secs(5)))
        .unwrap();
    assert_eq!(out.code, 0);
    assert_eq!(out.stdout_lossy(), "hello");
    assert_eq!(out.stderr_lossy(), "oops");
    assert!(!out.stdout_truncated);

    let mut big = Command::new("/bin/sh");
    big.args(["-c", "head -c 2048 /dev/zero | tr '\\0' 'x'"]);
    let mut opts = RunBoundedOpts::new(Duration::from_secs(5));
    opts.stdout_limit = 64;
    let out = reaper.run_bounded(&mut big, opts).unwrap();
    assert_eq!(out.code, 0);
    assert_eq!(out.stdout.len(), 64);
    assert!(out.stdout_truncated);

    let mut fail = Command::new("/bin/sh");
    fail.args(["-c", "echo out; echo err >&2; exit 7"]);
    let err = reaper
        .run_bounded(&mut fail, RunBoundedOpts::combined(Duration::from_secs(5)))
        .unwrap()
        .into_checked_result(OsStr::new("sh"))
        .unwrap_err();
    assert!(err.to_string().contains("exited with status 7"), "{err}");
    assert!(err.to_string().contains("err"), "{err}");

    let mut hang = Command::new("/bin/sh");
    hang.args(["-c", "sleep 30 & wait"]);
    let t = Instant::now();
    let err = reaper
        .run_bounded(&mut hang, RunBoundedOpts::new(Duration::from_millis(80)))
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    assert!(t.elapsed() < Duration::from_secs(2));
}

#[test]
fn run_bounded_aborts_and_invokes_heartbeat() {
    let reaper = Reaper::shared_for_tests();
    let abort = AtomicBool::new(false);
    let beats = AtomicUsize::new(0);
    let mut cmd = Command::new("/bin/sh");
    cmd.args(["-c", "sleep 30"]);
    let mut opts = RunBoundedOpts::new(Duration::from_secs(10));
    opts.heartbeat_interval = Duration::from_millis(20);
    let abort_fn = || abort.load(Ordering::SeqCst);
    opts.abort = Some(&abort_fn);
    let mut on_wait = || {
        if beats.fetch_add(1, Ordering::SeqCst) >= 2 {
            abort.store(true, Ordering::SeqCst);
        }
    };
    opts.on_wait = Some(&mut on_wait);
    let err = reaper.run_bounded(&mut cmd, opts).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Interrupted);
    assert!(beats.load(Ordering::SeqCst) >= 3);
}

#[test]
fn drain_pipe_capped_bounds_output_and_leaked_grandchild_fd() {
    let (r, w) = sys::pipe().unwrap();
    let (wake_r, wake_w) = sys::pipe().unwrap();
    let total = 256 * 1024;
    let writer = thread::spawn(move || {
        let mut wf = File::from(w);
        let chunk = vec![b'x'; 8192];
        let mut left = total;
        while left > 0 {
            let n = left.min(chunk.len());
            wf.write_all(&chunk[..n]).unwrap();
            left -= n;
        }
    });
    let captured = drain_pipe_capped(r, Some(wake_r), 64 << 10, DEFAULT_POST_EXIT_DRAIN);
    drop(wake_w);
    writer.join().unwrap();
    assert_eq!(captured.len(), 64 << 10);

    let (r, w) = sys::pipe().unwrap();
    let (wake_r, wake_w) = sys::pipe().unwrap();
    let mut wf = File::from(w);
    wf.write_all(b"partial stderr").unwrap();
    drop(wake_w);
    let t = Instant::now();
    let captured = drain_pipe_capped(r, Some(wake_r), 64 << 10, Duration::from_millis(80));
    assert_eq!(String::from_utf8_lossy(&captured), "partial stderr");
    assert!(t.elapsed() < Duration::from_secs(1));
    drop(wf);

    // Continuous writer exceeding `max_bytes` must still respect `post_exit` deadline
    // instead of spinning in the inner read loop without hitting `WouldBlock`.
    let (r, w) = sys::pipe().unwrap();
    let (wake_r, wake_w) = sys::pipe().unwrap();
    let stop = std::sync::Arc::new(AtomicBool::new(false));
    let stop_writer = stop.clone();
    let writer = thread::spawn(move || {
        let wf = File::from(w);
        let chunk = [b'y'; 8192];
        while !stop_writer.load(Ordering::Relaxed) {
            let rc = unsafe { libc::write(wf.as_raw_fd(), chunk.as_ptr().cast(), chunk.len()) };
            if rc < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
        }
    });
    drop(wake_w);
    let t = Instant::now();
    let captured = drain_pipe_capped(r, Some(wake_r), 64 << 10, Duration::from_millis(80));
    assert!(
        t.elapsed() < Duration::from_secs(1),
        "drain_pipe_capped stalled on continuous writer: {:?}",
        t.elapsed()
    );
    assert_eq!(captured.len(), 64 << 10);
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
}
