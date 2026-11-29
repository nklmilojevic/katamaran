//! `Exec` and `Connect` on the machine port: a process in a machine (through
//! lxc-attach and a login `su`) or a TCP connection to one, relayed over the
//! vsock stream as `Data`/`Stdout`/`Stderr` frames.

use std::fs::File;
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, Ipv6Addr, Shutdown, SocketAddrV4, SocketAddrV6, TcpStream};
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::Duration;

use kat_proto::machine::{self, CHUNK, ExecSpec, MachineMsg};

use super::super::reaper::{ChildTarget, DEFAULT_PATH, Reaper};
use super::super::sys;
use super::{lxc, truncate_error};

struct ExecWriter {
    stream: UnixStream,
    closed: bool,
}

type Writer = Arc<Mutex<ExecWriter>>;

fn send(w: &Writer, m: &MachineMsg) -> io::Result<()> {
    let mut guard = w.lock().unwrap_or_else(PoisonError::into_inner);
    if guard.closed {
        return Err(io::Error::new(io::ErrorKind::BrokenPipe, "exec closed"));
    }
    machine::write(&mut guard.stream, m)
}

fn send_exit_and_close(w: &Writer, code: i32) -> io::Result<()> {
    let mut guard = w.lock().unwrap_or_else(PoisonError::into_inner);
    guard.closed = true;
    machine::write(&mut guard.stream, &MachineMsg::Exit { code })
}

fn signal_child(reaper: &Reaper, target: &Mutex<Option<ChildTarget>>, sig: i32) {
    let guard = target.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(t) = guard.as_ref() {
        reaper.signal_target(t, sig);
    }
}

enum PollFrame {
    Msg(MachineMsg),
    WouldBlock,
    Eof,
}

/// Incremental nonblocking frame decoder using per-call `MSG_DONTWAIT` so the
/// shared socket file description stays blocking for `ExecWriter` writes.
#[derive(Default)]
struct FrameReader {
    len_buf: [u8; 4],
    len_read: usize,
    body: Vec<u8>,
    body_read: usize,
}

impl FrameReader {
    fn poll_frame(&mut self, fd: RawFd) -> io::Result<PollFrame> {
        while self.len_read < 4 {
            match recv_nonblock(fd, &mut self.len_buf[self.len_read..])? {
                None => return Ok(PollFrame::WouldBlock),
                Some(0) if self.len_read == 0 => return Ok(PollFrame::Eof),
                Some(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "truncated frame length",
                    ));
                }
                Some(n) => self.len_read += n,
            }
            if self.len_read == 4 {
                let len = u32::from_le_bytes(self.len_buf) as usize;
                if len < 2 {
                    return Err(kat_proto::ProtoError::Truncated.into());
                }
                if len > kat_proto::MAX_FRAME {
                    return Err(kat_proto::ProtoError::FrameTooLarge(len).into());
                }
                self.body = vec![0u8; len];
                self.body_read = 0;
            }
        }
        while self.body_read < self.body.len() {
            match recv_nonblock(fd, &mut self.body[self.body_read..])? {
                None => return Ok(PollFrame::WouldBlock),
                Some(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "truncated frame body",
                    ));
                }
                Some(n) => self.body_read += n,
            }
        }
        let k = u16::from_le_bytes([self.body[0], self.body[1]]);
        let msg = MachineMsg::decode(k, &self.body[2..])?;
        self.len_read = 0;
        self.body.clear();
        self.body_read = 0;
        Ok(PollFrame::Msg(msg))
    }
}

fn recv_nonblock(fd: RawFd, buf: &mut [u8]) -> io::Result<Option<usize>> {
    loop {
        let rc = unsafe { libc::recv(fd, buf.as_mut_ptr().cast(), buf.len(), libc::MSG_DONTWAIT) };
        if rc >= 0 {
            return Ok(Some(rc as usize));
        }
        let e = io::Error::last_os_error();
        match e.kind() {
            io::ErrorKind::Interrupted => continue,
            io::ErrorKind::WouldBlock => return Ok(None),
            _ => return Err(e),
        }
    }
}

enum WriteOutcome {
    Ok,
    Cancelled,
    Closed,
}

fn cancel_signaled(cancel_fd: RawFd) -> bool {
    let mut pfd = libc::pollfd {
        fd: cancel_fd,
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
        return rc > 0 && pfd.revents != 0;
    }
}

fn write_stdin_or_cancel(fd: RawFd, cancel_fd: RawFd, data: &[u8]) -> WriteOutcome {
    let mut off = 0usize;
    while off < data.len() {
        if cancel_signaled(cancel_fd) {
            return WriteOutcome::Cancelled;
        }
        let rc = unsafe { libc::write(fd, data[off..].as_ptr().cast(), data.len() - off) };
        if rc > 0 {
            off += rc as usize;
            continue;
        }
        if rc == 0 {
            return WriteOutcome::Closed;
        }
        let e = io::Error::last_os_error();
        match e.kind() {
            io::ErrorKind::Interrupted => continue,
            io::ErrorKind::WouldBlock => {
                let mut pfds = [
                    libc::pollfd {
                        fd: cancel_fd,
                        events: libc::POLLIN,
                        revents: 0,
                    },
                    libc::pollfd {
                        fd,
                        events: libc::POLLOUT,
                        revents: 0,
                    },
                ];
                let prc = unsafe { libc::poll(pfds.as_mut_ptr(), 2, -1) };
                if prc < 0 {
                    if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    return WriteOutcome::Closed;
                }
                if pfds[0].revents != 0 {
                    return WriteOutcome::Cancelled;
                }
                if (pfds[1].revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0
                    && (pfds[1].revents & libc::POLLOUT) == 0
                {
                    return WriteOutcome::Closed;
                }
            }
            _ => return WriteOutcome::Closed,
        }
    }
    WriteOutcome::Ok
}

fn stdin_worker(
    reader: UnixStream,
    cancel_r: OwnedFd,
    mut stdin: Option<File>,
    master: Option<OwnedFd>,
    tty: bool,
    reaper: Reaper,
    target: Arc<Mutex<Option<ChildTarget>>>,
) {
    let mut frames = FrameReader::default();
    'outer: loop {
        let mut pfds = [
            libc::pollfd {
                fd: cancel_r.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: reader.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let rc = unsafe { libc::poll(pfds.as_mut_ptr(), 2, -1) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if pfds[0].revents != 0 {
            // Child already exited (or spawn failed): drop `stdin`/`master`
            // cleanly without sending SIGHUP.
            return;
        }
        if pfds[1].revents != 0 {
            loop {
                if cancel_signaled(cancel_r.as_raw_fd()) {
                    return;
                }
                match frames.poll_frame(reader.as_raw_fd()) {
                    Ok(PollFrame::Msg(m)) => match m {
                        MachineMsg::Data(d) => {
                            if let Some(s) = stdin.as_ref() {
                                match write_stdin_or_cancel(s.as_raw_fd(), cancel_r.as_raw_fd(), &d)
                                {
                                    WriteOutcome::Ok => {}
                                    WriteOutcome::Cancelled => return,
                                    WriteOutcome::Closed => stdin = None,
                                }
                            }
                        }
                        // A pty has no EOF of its own; the line discipline's ^D
                        // is the closest.
                        MachineMsg::DataEnd if tty => {
                            if let Some(s) = stdin.as_ref() {
                                match write_stdin_or_cancel(
                                    s.as_raw_fd(),
                                    cancel_r.as_raw_fd(),
                                    &[4],
                                ) {
                                    WriteOutcome::Ok => {}
                                    WriteOutcome::Cancelled => return,
                                    WriteOutcome::Closed => stdin = None,
                                }
                            }
                        }
                        MachineMsg::DataEnd => stdin = None,
                        MachineMsg::Resize { rows, cols } => {
                            if let Some(m) = &master {
                                let ws = sys::winsize(rows, cols);
                                unsafe { libc::ioctl(m.as_raw_fd(), libc::TIOCSWINSZ, &ws) };
                            }
                        }
                        MachineMsg::Signal { signal } if sys::valid_signal(signal) => {
                            signal_child(&reaper, &target, signal);
                        }
                        _ => {}
                    },
                    Ok(PollFrame::WouldBlock) => break,
                    Ok(PollFrame::Eof) | Err(_) => break 'outer,
                }
            }
        }
    }
    drop(stdin);
    drop(master);
    // The client went away: hang up the session like a closed terminal,
    // unless the child has already been reaped.
    signal_child(&reaper, &target, libc::SIGHUP);
}

/// Copy `from` into `kind` frames until EOF (or EIO: a pty whose last
/// slave closed).
fn pump(mut from: File, w: Writer, kind: fn(Vec<u8>) -> MachineMsg) {
    let mut buf = vec![0u8; CHUNK];
    loop {
        match from.read(&mut buf) {
            Ok(0) => return,
            Ok(n) => {
                if send(&w, &kind(buf[..n].to_vec())).is_err() {
                    return;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                let mut pfd = libc::pollfd {
                    fd: from.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                };
                let rc = unsafe { libc::poll(&mut pfd, 1, -1) };
                if rc < 0 && io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
                    return;
                }
            }
            Err(_) => return,
        }
    }
}

/// Run `spec` (already resolved to a machine and user) and relay it until
/// it exits.
pub fn exec(reaper: &Reaper, conn: UnixStream, spec: &ExecSpec, user: &str) -> io::Result<()> {
    let script = lxc::script(&spec.cwd, &spec.env, &spec.argv);
    let term = spec
        .tty
        .as_ref()
        .map(|t| t.term.as_str())
        .filter(|t| !t.is_empty());
    let args = lxc::attach_args(&spec.machine, user, term, &script);
    let mut c = Command::new(&args[0]);
    c.args(&args[1..]).env_clear().env("PATH", DEFAULT_PATH);
    if let Some(t) = term {
        c.env("TERM", t);
    }
    let w: Writer = Arc::new(Mutex::new(ExecWriter {
        stream: conn.try_clone()?,
        closed: false,
    }));
    let reader = conn;

    let (target, exited, stdin, master, out_fds) = match &spec.tty {
        Some(t) => {
            let (master, slave) = sys::openpty(t.rows, t.cols)?;
            sys::set_nonblocking(&master)?;
            c.stdin(Stdio::from(slave.try_clone()?))
                .stdout(Stdio::from(slave.try_clone()?))
                .stderr(Stdio::from(slave));
            unsafe {
                c.pre_exec(|| {
                    if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY, 0) < 0 {
                        return Err(io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            let (target, exited) = reaper.spawn_pidfd(&mut c)?;
            drop(c);
            let out = File::from(master.try_clone()?);
            let stdin = Some(File::from(master.try_clone()?));
            (
                target,
                exited,
                stdin,
                Some(master),
                vec![(out, MachineMsg::Stdout as fn(Vec<u8>) -> MachineMsg)],
            )
        }
        None => {
            let (in_r, in_w) = sys::pipe()?;
            sys::set_nonblocking(&in_w)?;
            let (out_r, out_w) = sys::pipe()?;
            let (err_r, err_w) = sys::pipe()?;
            c.stdin(Stdio::from(in_r))
                .stdout(Stdio::from(out_w))
                .stderr(Stdio::from(err_w));
            let (target, exited) = reaper.spawn_pidfd(&mut c)?;
            drop(c);
            (
                target,
                exited,
                Some(File::from(in_w)),
                None,
                vec![
                    (
                        File::from(out_r),
                        MachineMsg::Stdout as fn(Vec<u8>) -> MachineMsg,
                    ),
                    (File::from(err_r), MachineMsg::Stderr),
                ],
            )
        }
    };

    let target = Arc::new(Mutex::new(Some(target)));

    let (cancel_r, cancel_w) = match sys::pipe() {
        Ok(p) => p,
        Err(e) => {
            signal_child(reaper, &target, libc::SIGKILL);
            *target.lock().unwrap_or_else(PoisonError::into_inner) = None;
            let _ = exited.recv_timeout(Duration::from_secs(2));
            return Err(e);
        }
    };

    // Input from the host until it hangs up or the child exits.
    let tty = spec.tty.is_some();
    let target_in = target.clone();
    let reaper_in = reaper.clone();
    let stdin_thread = thread::Builder::new()
        .name("exec-in".into())
        .spawn(move || {
            stdin_worker(reader, cancel_r, stdin, master, tty, reaper_in, target_in);
        });
    let stdin_thread = match stdin_thread {
        Ok(h) => h,
        Err(e) => {
            signal_child(reaper, &target, libc::SIGKILL);
            *target.lock().unwrap_or_else(PoisonError::into_inner) = None;
            drop(cancel_w);
            let _ = exited.recv_timeout(Duration::from_secs(2));
            return Err(e);
        }
    };

    let mut outputs = Vec::with_capacity(out_fds.len());
    for (out, kind) in out_fds {
        let w2 = w.clone();
        match thread::Builder::new()
            .name("exec-out".into())
            .spawn(move || pump(out, w2, kind))
        {
            Ok(h) => outputs.push(h),
            Err(e) => {
                signal_child(reaper, &target, libc::SIGKILL);
                *target.lock().unwrap_or_else(PoisonError::into_inner) = None;
                w.lock().unwrap_or_else(PoisonError::into_inner).closed = true;
                drop(cancel_w);
                let _ = stdin_thread.join();
                let _ = exited.recv_timeout(Duration::from_secs(2));
                return Err(e);
            }
        }
    }

    let status = exited.recv().unwrap_or(-1);
    // Clear the child handle before waking the stdin reader so it never sends
    // SIGHUP or Signal after the reaper has reaped the process.
    *target.lock().unwrap_or_else(PoisonError::into_inner) = None;
    drop(cancel_w);
    let _ = stdin_thread.join();

    // A pty's reader ends when the last slave closes, which background
    // processes in the machine can delay; don't wait for it forever.
    for o in outputs {
        for _ in 0..200 {
            if o.is_finished() {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
    }
    let code = if libc::WIFEXITED(status) {
        libc::WEXITSTATUS(status)
    } else {
        128 + libc::WTERMSIG(status)
    };
    send_exit_and_close(&w, code)
}

/// Dial `127.0.0.1:port`, falling back to `[::1]:port`, in the current
/// network namespace.
fn dial_loopback(port: u16) -> io::Result<TcpStream> {
    let timeout = Duration::from_secs(5);
    TcpStream::connect_timeout(
        &SocketAddrV4::new(Ipv4Addr::LOCALHOST, port).into(),
        timeout,
    )
    .or_else(|_| {
        TcpStream::connect_timeout(
            &SocketAddrV6::new(Ipv6Addr::LOCALHOST, port, 0, 0).into(),
            timeout,
        )
    })
}

/// Dial `127.0.0.1:port` (or `[::1]:port`) inside the machine's pinned network
/// namespace fd, so services bound to the machine's loopback are reachable
/// without ever racing PID reuse. The socket keeps the namespace it was made
/// in; the short-lived thread that switched namespaces then exits.
fn dial_in_netns(netns: &Arc<OwnedFd>, port: u16) -> io::Result<TcpStream> {
    let ns = netns.clone();
    thread::Builder::new()
        .name("machine-dial".into())
        .spawn(move || {
            if unsafe { libc::setns(ns.as_raw_fd(), libc::CLONE_NEWNET) } < 0 {
                return Err(io::Error::last_os_error());
            }
            dial_loopback(port)
        })?
        .join()
        .unwrap_or_else(|_| Err(io::Error::other("dial thread panicked")))
}

/// Relay a TCP connection to `port` in a machine: on its loopback, or on
/// its address when nothing listens there.
pub fn connect(conn: UnixStream, netns: Arc<OwnedFd>, ip: Ipv4Addr, port: u16) -> io::Result<()> {
    let tcp = match dial_in_netns(&netns, port).or_else(|_| {
        TcpStream::connect_timeout(&SocketAddrV4::new(ip, port).into(), Duration::from_secs(5))
    }) {
        Ok(t) => t,
        Err(e) => {
            let mut c = conn;
            return machine::write(
                &mut c,
                &MachineMsg::Error(truncate_error(&format!("connect {ip}:{port}: {e}"))),
            );
        }
    };
    let w: Writer = Arc::new(Mutex::new(ExecWriter {
        stream: conn.try_clone()?,
        closed: false,
    }));
    send(&w, &MachineMsg::Done)?;
    let mut tcp_w = tcp.try_clone()?;
    let mut reader = conn;
    let up = thread::Builder::new()
        .name("machine-connect".into())
        .spawn(move || {
            while let Ok(Some(m)) = machine::read(&mut reader) {
                match m {
                    MachineMsg::Data(d) => {
                        if tcp_w.write_all(&d).is_err() {
                            break;
                        }
                    }
                    MachineMsg::DataEnd => break,
                    _ => {}
                }
            }
            let _ = tcp_w.shutdown(Shutdown::Write);
        })?;
    let mut tcp_r = tcp;
    let mut buf = vec![0u8; CHUNK];
    loop {
        match tcp_r.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if send(&w, &MachineMsg::Data(buf[..n].to_vec())).is_err() {
                    break;
                }
            }
        }
    }
    let _ = send(&w, &MachineMsg::DataEnd);
    let _ = up.join();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn stdin_worker_wakes_on_cancel_pipe_even_with_partial_frame_and_joins_without_sighup() {
        let reaper = Reaper::shared_for_tests();
        let (mut host, guest) = UnixStream::pair().unwrap();
        let (cancel_r, cancel_w) = sys::pipe().unwrap();
        let (in_r, in_w) = sys::pipe().unwrap();
        let target = Arc::new(Mutex::new(None));
        let target2 = target.clone();
        let h = thread::spawn(move || {
            stdin_worker(
                guest,
                cancel_r,
                Some(File::from(in_w)),
                None,
                false,
                reaper,
                target2,
            );
        });
        // Send only 2 bytes of a 4-byte frame length prefix so FrameReader sits
        // mid-frame, then close the cancel pipe without closing `host`.
        host.write_all(&[10, 0]).unwrap();
        thread::sleep(Duration::from_millis(20));
        let t = Instant::now();
        drop(cancel_w);
        h.join().unwrap();
        assert!(t.elapsed() < Duration::from_secs(1));
        // `in_w` must have been dropped when `stdin_worker` exited.
        let mut buf = [0u8; 1];
        assert_eq!(File::from(in_r).read(&mut buf).unwrap(), 0);
        drop(host);
    }

    #[test]
    fn stdin_worker_decodes_split_frames_and_clamps_resize() {
        let reaper = Reaper::shared_for_tests();
        let (mut host, guest) = UnixStream::pair().unwrap();
        let (cancel_r, cancel_w) = sys::pipe().unwrap();
        let (in_r, in_w) = sys::pipe().unwrap();
        let Ok((master, slave)) = sys::openpty(24, 80) else {
            return;
        };
        let master_check = master.try_clone().unwrap();
        let target = Arc::new(Mutex::new(None));
        let h = thread::spawn(move || {
            stdin_worker(
                guest,
                cancel_r,
                Some(File::from(in_w)),
                Some(master),
                false,
                reaper,
                target,
            );
        });

        let data_frame = MachineMsg::Data(b"hi".to_vec()).encode();
        host.write_all(&data_frame[..3]).unwrap();
        thread::sleep(Duration::from_millis(10));
        host.write_all(&data_frame[3..]).unwrap();

        let mut got = [0u8; 2];
        File::from(in_r).read_exact(&mut got).unwrap();
        assert_eq!(&got, b"hi");

        let resize_frame = MachineMsg::Resize { rows: 0, cols: 0 }.encode();
        host.write_all(&resize_frame).unwrap();
        thread::sleep(Duration::from_millis(20));
        let mut ws: libc::winsize = unsafe { std::mem::zeroed() };
        assert_eq!(
            unsafe { libc::ioctl(master_check.as_raw_fd(), libc::TIOCGWINSZ as _, &mut ws) },
            0
        );
        assert_eq!(ws.ws_row, 1);
        assert_eq!(ws.ws_col, 1);

        drop(cancel_w);
        h.join().unwrap();
        drop(slave);
        drop(host);
    }

    #[test]
    fn stdin_worker_exits_promptly_on_cancel_while_stalled_writing_large_stdin_without_sighup() {
        let reaper = Reaper::shared_for_tests();
        let (mut host, guest) = UnixStream::pair().unwrap();
        let (cancel_r, cancel_w) = sys::pipe().unwrap();
        let (in_r, in_w) = sys::pipe().unwrap();
        sys::set_nonblocking(&in_w).unwrap();

        let mut child_cmd = Command::new("/bin/sh");
        child_cmd.args(["-c", "sleep 30"]);
        let (child_target, exited) = reaper.spawn_pidfd(&mut child_cmd).unwrap();
        let target = Arc::new(Mutex::new(Some(child_target)));
        let target2 = target.clone();
        let reaper_worker = reaper.clone();

        let h = thread::spawn(move || {
            stdin_worker(
                guest,
                cancel_r,
                Some(File::from(in_w)),
                None,
                false,
                reaper_worker,
                target2,
            );
        });

        let writer = thread::spawn(move || {
            let chunk = vec![b'a'; 64 * 1024];
            for _ in 0..128 {
                if machine::write(&mut host, &MachineMsg::Data(chunk.clone())).is_err() {
                    break;
                }
            }
        });

        // Wait until `stdin_worker` has started writing to `in_w` and filled
        // the unread pipe buffer, then cancel while `in_r` stays open unread.
        let mut pfd = libc::pollfd {
            fd: in_r.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let prc = unsafe { libc::poll(&mut pfd, 1, 1000) };
        assert!(prc > 0, "expected stdin_worker to write to in_w");
        thread::sleep(Duration::from_millis(30));

        let t = Instant::now();
        drop(cancel_w);
        h.join().unwrap();
        assert!(t.elapsed() < Duration::from_secs(1));

        // Cancel path must return without sending SIGHUP to the child.
        assert!(exited.try_recv().is_err());

        drop(in_r);
        writer.join().unwrap();
        signal_child(&reaper, &target, libc::SIGKILL);
        let _ = exited.recv_timeout(Duration::from_secs(2));
    }

    #[test]
    fn pump_reads_nonblocking_fd_across_wouldblock_and_exits_on_eof_or_eio() {
        // 1. Non-blocking pipe: waits across WouldBlock and exits cleanly on EOF.
        let (out_r, out_w) = sys::pipe().unwrap();
        sys::set_nonblocking(&out_r).unwrap();
        let (mut host, guest) = UnixStream::pair().unwrap();
        let w = Arc::new(Mutex::new(ExecWriter {
            stream: guest,
            closed: false,
        }));
        let h = thread::spawn(move || pump(File::from(out_r), w, MachineMsg::Stdout));

        let mut wf = File::from(out_w);
        thread::sleep(Duration::from_millis(20));
        wf.write_all(b"first-").unwrap();
        thread::sleep(Duration::from_millis(20));
        wf.write_all(b"second").unwrap();
        drop(wf);

        let t = Instant::now();
        h.join().unwrap();
        assert!(t.elapsed() < Duration::from_secs(1));

        let mut got = Vec::new();
        while let Ok(Some(msg)) = machine::read(&mut host) {
            if let MachineMsg::Stdout(d) = msg {
                got.extend_from_slice(&d);
            }
        }
        assert_eq!(got, b"first-second");

        // 2. Non-blocking PTY master: reads across WouldBlock and exits on EIO
        // when the last slave closes.
        let Ok((master, slave)) = sys::openpty(24, 80) else {
            return;
        };
        sys::set_nonblocking(&master).unwrap();
        let (mut pty_host, pty_guest) = UnixStream::pair().unwrap();
        let pw = Arc::new(Mutex::new(ExecWriter {
            stream: pty_guest,
            closed: false,
        }));
        let ph = thread::spawn(move || pump(File::from(master), pw, MachineMsg::Stdout));

        let mut sf = File::from(slave);
        thread::sleep(Duration::from_millis(20));
        sf.write_all(b"pty-ok\n").unwrap();
        thread::sleep(Duration::from_millis(20));
        drop(sf);

        let pt = Instant::now();
        ph.join().unwrap();
        assert!(pt.elapsed() < Duration::from_secs(1));

        let mut pty_got = Vec::new();
        while let Ok(Some(msg)) = machine::read(&mut pty_host) {
            if let MachineMsg::Stdout(d) = msg {
                pty_got.extend_from_slice(&d);
            }
        }
        let pty_str = String::from_utf8_lossy(&pty_got);
        assert!(
            pty_str.contains("pty-ok"),
            "unexpected pty output: {pty_str:?}"
        );
    }

    #[test]
    fn dial_loopback_connects_ipv4_and_falls_back_to_ipv6() {
        use std::net::TcpListener;
        use std::os::fd::FromRawFd;

        // 1. IPv4 loopback listener connects directly.
        let v4 = TcpListener::bind("127.0.0.1:0").unwrap();
        let v4_port = v4.local_addr().unwrap().port();
        let mut s4 = dial_loopback(v4_port).unwrap();
        let (mut a4, _) = v4.accept().unwrap();
        s4.write_all(b"v4").unwrap();
        let mut buf = [0u8; 2];
        a4.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"v4");

        // 2. IPv6-only `[::1]:port` listener (IPV6_V6ONLY=1) succeeds via fallback.
        unsafe {
            let fd = libc::socket(libc::AF_INET6, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
            if fd < 0 {
                eprintln!(
                    "skipping IPv6 dial_loopback check (socket AF_INET6 failed: {})",
                    io::Error::last_os_error()
                );
                return;
            }
            let owned = OwnedFd::from_raw_fd(fd);
            let one: libc::c_int = 1;
            assert_eq!(
                libc::setsockopt(
                    owned.as_raw_fd(),
                    libc::IPPROTO_IPV6,
                    libc::IPV6_V6ONLY,
                    (&raw const one).cast(),
                    std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                ),
                0,
                "setsockopt(IPV6_V6ONLY=1) failed: {}",
                io::Error::last_os_error()
            );
            let mut sa: libc::sockaddr_in6 = std::mem::zeroed();
            sa.sin6_family = libc::AF_INET6 as libc::sa_family_t;
            sa.sin6_addr.s6_addr[15] = 1; // ::1
            if libc::bind(
                owned.as_raw_fd(),
                (&raw const sa).cast(),
                std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t,
            ) != 0
            {
                eprintln!(
                    "skipping IPv6 dial_loopback check (bind ::1 failed: {})",
                    io::Error::last_os_error()
                );
                return;
            }
            if libc::listen(owned.as_raw_fd(), 4) != 0 {
                eprintln!(
                    "skipping IPv6 dial_loopback check (listen ::1 failed: {})",
                    io::Error::last_os_error()
                );
                return;
            }
            let mut out: libc::sockaddr_in6 = std::mem::zeroed();
            let mut len = std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t;
            assert_eq!(
                libc::getsockname(owned.as_raw_fd(), (&raw mut out).cast(), &mut len),
                0
            );
            let v6_port = u16::from_be(out.sin6_port);
            let v6_listener = TcpListener::from(owned);
            let mut s6 = dial_loopback(v6_port).unwrap();
            let (mut a6, _) = v6_listener.accept().unwrap();
            s6.write_all(b"v6").unwrap();
            a6.read_exact(&mut buf).unwrap();
            assert_eq!(&buf, b"v6");
        }
    }
}
