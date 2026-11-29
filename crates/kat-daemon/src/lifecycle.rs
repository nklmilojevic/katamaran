//! Keeping a running VM healthy: the guest clock after sleep, a watchdog
//! for a hung guest, pausing across sleep, and restarting a VM process that
//! died.

use std::collections::VecDeque;
use std::io::{self, Write};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use kat_proto::Msg;
use kat_proto::backoff::Backoff;

use crate::vm::unix_now_ns;

/// How long the host waits for the guest's ordered shutdown (about 30 s in
/// the worst case, see kat-init `shutdown.rs`) before killing the VM.
pub const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(45);

const CONTROL_QUEUE_FRAMES: usize = 256;
const CONTROL_QUEUE_BYTES: usize = 4 << 20;
const CONTROL_WRITE_SLICE: Duration = Duration::from_millis(250);
const CONTROL_SEND_TIMEOUT: Duration = Duration::from_secs(2);

struct QueuedFrame {
    bytes: Vec<u8>,
    shutdown_seq: Option<u64>,
}

#[derive(Default)]
struct QueueState {
    queue: VecDeque<QueuedFrame>,
    queued_bytes: usize,
    paused: bool,
    closed: bool,
    draining: bool,
    shutting_down: bool,
    writer_exited: bool,
    shutdown_seq: u64,
    shutdown_flushed_seq: u64,
    #[cfg(test)]
    blocked_senders: usize,
}

impl QueueState {
    fn has_capacity(&self, bytes: usize) -> bool {
        self.queue.is_empty()
            || (self.queue.len() < CONTROL_QUEUE_FRAMES
                && self.queued_bytes.saturating_add(bytes) <= CONTROL_QUEUE_BYTES)
    }

    fn push(&mut self, frame: QueuedFrame) {
        self.queued_bytes = self.queued_bytes.saturating_add(frame.bytes.len());
        self.queue.push_back(frame);
    }

    fn pop(&mut self) -> Option<QueuedFrame> {
        let frame = self.queue.pop_front()?;
        self.queued_bytes = self.queued_bytes.saturating_sub(frame.bytes.len());
        Some(frame)
    }

    fn clear_queue(&mut self) {
        self.queue.clear();
        self.queued_bytes = 0;
    }
}

struct ControlShared {
    sock: UnixStream,
    state: Mutex<QueueState>,
    cvar: Condvar,
}

struct ControlHandle {
    shared: Arc<ControlShared>,
    writer: Mutex<Option<thread::JoinHandle<()>>>,
}

impl Drop for ControlHandle {
    fn drop(&mut self) {
        {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.draining = true;
            self.shared.cvar.notify_all();
        }
        let handle = self.writer.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(h) = handle {
            let _ = h.join();
        }
    }
}

/// The host side of the control channel, shared by the threads that write
/// to it. Frames are serialized by a single background writer thread so no
/// caller ever holds a mutex across blocking socket I/O and shutdown can
/// abort stalled writes without toggling `O_NONBLOCK` on the shared socket.
#[derive(Clone)]
pub struct Control {
    handle: Arc<ControlHandle>,
}

impl Control {
    pub fn new(conn: &UnixStream) -> io::Result<Control> {
        let sock = conn.try_clone()?;
        let mut writer_sock = conn.try_clone()?;
        if let Err(e) = writer_sock.set_write_timeout(Some(CONTROL_WRITE_SLICE))
            && e.raw_os_error() != Some(libc::EINVAL)
        {
            return Err(e);
        }
        let shared = Arc::new(ControlShared {
            sock,
            state: Mutex::new(QueueState::default()),
            cvar: Condvar::new(),
        });
        let w_shared = shared.clone();
        let writer_thread = thread::Builder::new()
            .name("control-writer".into())
            .spawn(move || writer_loop(&w_shared, &mut writer_sock))?;
        Ok(Control {
            handle: Arc::new(ControlHandle {
                shared,
                writer: Mutex::new(Some(writer_thread)),
            }),
        })
    }

    pub fn send(&self, msg: &Msg) -> io::Result<()> {
        let frame = encode_msg(msg)?;
        let bytes = frame.len();
        let deadline = Instant::now() + CONTROL_SEND_TIMEOUT;
        let shared = &self.handle.shared;
        let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if st.closed || st.draining || st.shutting_down || st.writer_exited {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "control channel closed",
                ));
            }
            if st.has_capacity(bytes) {
                st.push(QueuedFrame {
                    bytes: frame,
                    shutdown_seq: None,
                });
                shared.cvar.notify_all();
                return Ok(());
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "control send queue full",
                ));
            }
            #[cfg(test)]
            {
                st.blocked_senders += 1;
            }
            st = shared
                .cvar
                .wait_timeout(st, left)
                .unwrap_or_else(|e| e.into_inner())
                .0;
            #[cfg(test)]
            {
                st.blocked_senders -= 1;
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn blocked_senders(&self) -> usize {
        self.handle
            .shared
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .blocked_senders
    }

    pub fn try_send(&self, msg: &Msg) -> io::Result<()> {
        let frame = encode_msg(msg)?;
        let bytes = frame.len();
        let shared = &self.handle.shared;
        let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.closed || st.draining || st.shutting_down || st.writer_exited {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "control channel closed",
            ));
        }
        if !st.has_capacity(bytes) {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "control send queue full",
            ));
        }
        st.push(QueuedFrame {
            bytes: frame,
            shutdown_seq: None,
        });
        shared.cvar.notify_all();
        Ok(())
    }

    pub fn set_paused(&self, paused: bool) {
        let shared = &self.handle.shared;
        let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        st.paused = paused;
        shared.cvar.notify_all();
    }

    pub fn send_shutdown(&self, timeout: Duration) -> io::Result<()> {
        let frame = encode_msg(&Msg::Shutdown)?;
        let deadline = Instant::now() + timeout;
        let shared = &self.handle.shared;
        let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.closed || st.draining || st.writer_exited {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "control channel closed",
            ));
        }
        st.shutting_down = true;
        st.paused = false;
        st.clear_queue();
        st.shutdown_seq += 1;
        let seq = st.shutdown_seq;
        st.push(QueuedFrame {
            bytes: frame,
            shutdown_seq: Some(seq),
        });
        shared.cvar.notify_all();

        while st.shutdown_flushed_seq < seq {
            if st.closed || st.writer_exited {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "control channel closed before shutdown flushed",
                ));
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                drop(st);
                self.close();
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "timed out sending shutdown to guest",
                ));
            }
            st = shared
                .cvar
                .wait_timeout(st, left)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        Ok(())
    }

    pub fn close(&self) {
        let shared = &self.handle.shared;
        {
            let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.closed = true;
            st.shutting_down = true;
            st.clear_queue();
            shared.cvar.notify_all();
        }
        let _ = shared.sock.shutdown(Shutdown::Both);
    }
}

fn encode_msg(msg: &Msg) -> io::Result<Vec<u8>> {
    msg.encode()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))
}

fn writer_loop(shared: &ControlShared, sock: &mut UnixStream) {
    'outer: loop {
        let frame = {
            let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if st.closed {
                    break 'outer;
                }
                if st.paused && !st.draining && !st.shutting_down {
                    st = shared.cvar.wait(st).unwrap_or_else(|e| e.into_inner());
                    continue;
                }
                if let Some(frame) = st.pop() {
                    shared.cvar.notify_all();
                    break frame;
                }
                if st.draining {
                    break 'outer;
                }
                st = shared.cvar.wait(st).unwrap_or_else(|e| e.into_inner());
            }
        };

        let mut written = 0;
        while written < frame.bytes.len() {
            {
                let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                while st.paused && !st.closed && !st.draining && !st.shutting_down {
                    st = shared.cvar.wait(st).unwrap_or_else(|e| e.into_inner());
                }
                if st.closed {
                    break 'outer;
                }
            }
            match sock.write(&frame.bytes[written..]) {
                Ok(0) => {
                    let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.closed = true;
                    break 'outer;
                }
                Ok(n) => written += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.closed || st.draining {
                        st.closed = true;
                        break 'outer;
                    }
                }
                Err(_) => {
                    let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.closed = true;
                    break 'outer;
                }
            }
        }

        if let Some(seq) = frame.shutdown_seq {
            let _ = sock.flush();
            let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.shutdown_flushed_seq = st.shutdown_flushed_seq.max(seq);
            shared.cvar.notify_all();
        }
    }

    let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
    st.writer_exited = true;
    st.closed = true;
    st.clear_queue();
    shared.cvar.notify_all();
}

// ---------------------------------------------------------------------------
// Clock

/// How often the drift detector samples.
const CLOCK_CHECK: Duration = Duration::from_secs(5);
/// Wall time running ahead of the guest's clock by more than this means
/// the Mac slept (or its clock was set).
const CLOCK_DRIFT: Duration = Duration::from_secs(1);
/// Resync at least this often even without drift.
const CLOCK_PERIOD: Duration = Duration::from_secs(10 * 60);

/// Detects that the guest's clock fell behind. The guest counts time with
/// the same counter as the host's `CLOCK_UPTIME_RAW`, which stops while the
/// Mac sleeps; wall time does not. A gap between the two means the guest
/// needs `SetTime` (kiri's wall-vs-monotonic check).
#[derive(Debug)]
pub struct DriftDetector {
    last: Option<(u64, u64)>,
    threshold_ns: u64,
}

impl DriftDetector {
    pub fn new(threshold: Duration) -> DriftDetector {
        DriftDetector {
            last: None,
            threshold_ns: threshold.as_nanos() as u64,
        }
    }

    /// Feed a sample of wall and uptime clocks; returns the drift since the
    /// previous sample if it exceeds the threshold.
    pub fn check(&mut self, wall_ns: u64, uptime_ns: u64) -> Option<i64> {
        let prev = self.last.replace((wall_ns, uptime_ns));
        let (w0, u0) = prev?;
        let drift = (wall_ns as i128 - w0 as i128) - (uptime_ns as i128 - u0 as i128);
        let drift = drift.clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        (drift.unsigned_abs() > self.threshold_ns).then_some(drift)
    }
}

fn uptime_ns() -> u64 {
    let mut ts: libc::timespec = unsafe { std::mem::zeroed() };
    unsafe { libc::clock_gettime(libc::CLOCK_UPTIME_RAW, &mut ts) };
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

/// Keeps the guest's wall clock right: on demand ([`ClockSync::resync`],
/// for example on wake), when drift is detected, and periodically.
pub struct ClockSync {
    nudge: Sender<&'static str>,
}

impl ClockSync {
    pub fn start(control: Control) -> io::Result<ClockSync> {
        let (nudge, rx) = mpsc::channel::<&'static str>();
        thread::Builder::new().name("clock".into()).spawn(move || {
            let mut detector = DriftDetector::new(CLOCK_DRIFT);
            detector.check(unix_now_ns(), uptime_ns());
            let mut synced = Instant::now();
            loop {
                let why = match rx.recv_timeout(CLOCK_CHECK) {
                    Ok(why) => Some(why.to_string()),
                    Err(RecvTimeoutError::Disconnected) => return,
                    Err(RecvTimeoutError::Timeout) => {
                        match detector.check(unix_now_ns(), uptime_ns()) {
                            Some(d) => Some(format!("drift of {:.1} s", d as f64 / 1e9)),
                            None if synced.elapsed() >= CLOCK_PERIOD => None,
                            None => continue,
                        }
                    }
                };
                if control
                    .send(&Msg::SetTime {
                        unix_ns: unix_now_ns(),
                    })
                    .is_err()
                {
                    return;
                }
                detector.check(unix_now_ns(), uptime_ns());
                synced = Instant::now();
                if let Some(why) = why {
                    println!("katamaran: guest clock synced ({why})");
                }
            }
        })?;
        Ok(ClockSync { nudge })
    }

    pub fn resync(&self, why: &'static str) {
        let _ = self.nudge.send(why);
    }
}

// ---------------------------------------------------------------------------
// Watchdog

const PING_EVERY: Duration = Duration::from_secs(5);
const HANG_AFTER: Duration = Duration::from_secs(20);

/// Tracks answers to pings. A guest that has not answered for `hang_after`
/// is reported once, and its recovery once.
#[derive(Debug)]
pub struct HangDetector {
    hang_after: Duration,
    last_answer: Instant,
    hung: bool,
}

impl HangDetector {
    pub fn new(hang_after: Duration, now: Instant) -> HangDetector {
        HangDetector {
            hang_after,
            last_answer: now,
            hung: false,
        }
    }

    /// `Some(silence)` the first time the guest has been silent too long.
    pub fn check(&mut self, now: Instant) -> Option<Duration> {
        let silent = now.saturating_duration_since(self.last_answer);
        if !self.hung && silent >= self.hang_after {
            self.hung = true;
            return Some(silent);
        }
        None
    }

    /// The guest answered. `Some(silence)` if it had been reported hung.
    pub fn answered(&mut self, now: Instant) -> Option<Duration> {
        let silent = now.saturating_duration_since(self.last_answer);
        self.last_answer = now;
        std::mem::replace(&mut self.hung, false).then_some(silent)
    }

    /// Forget silence that was expected (the VM was paused).
    pub fn reset(&mut self, now: Instant) {
        self.last_answer = now;
        self.hung = false;
    }
}

/// Pings the guest and logs when it stops answering.
pub struct Watchdog {
    detector: Arc<Mutex<HangDetector>>,
    paused: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
}

impl Watchdog {
    pub fn start(control: Control) -> io::Result<Watchdog> {
        let w = Watchdog {
            detector: Arc::new(Mutex::new(HangDetector::new(HANG_AFTER, Instant::now()))),
            paused: Arc::new(AtomicBool::new(false)),
            stop: Arc::new(AtomicBool::new(false)),
        };
        let (detector, paused, stop) = (w.detector.clone(), w.paused.clone(), w.stop.clone());
        thread::Builder::new()
            .name("watchdog".into())
            .spawn(move || {
                let mut seq = 0;
                while !stop.load(Ordering::SeqCst) {
                    thread::sleep(PING_EVERY);
                    if stop.load(Ordering::SeqCst) {
                        return;
                    }
                    if paused.load(Ordering::SeqCst) {
                        detector
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .reset(Instant::now());
                        continue;
                    }
                    seq += 1;
                    if control.send(&Msg::Ping { seq }).is_err() {
                        return;
                    }
                    if let Some(silent) = detector
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .check(Instant::now())
                    {
                        eprintln!("katamaran: guest not responding for {} s", silent.as_secs());
                    }
                }
            })?;
        Ok(w)
    }

    pub fn pong(&self) {
        if let Some(silent) = self
            .detector
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .answered(Instant::now())
        {
            println!(
                "katamaran: guest responding again after {} s",
                silent.as_secs()
            );
        }
    }

    pub fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::SeqCst);
        self.detector
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reset(Instant::now());
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        self.stop();
    }
}

// ---------------------------------------------------------------------------
// Pause and restart

/// Freeze or thaw the VM's vCPUs (handled in `kat_vmm::vmctl`). Returns
/// how long the signal took to deliver.
pub fn set_vm_paused(pid: i32, paused: bool) -> io::Result<Duration> {
    if pid <= 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid VM pid {pid}"),
        ));
    }
    let t = Instant::now();
    let sig = if paused {
        kat_vmm::vmctl::PAUSE_SIGNAL
    } else {
        kat_vmm::vmctl::RESUME_SIGNAL
    };
    if unsafe { libc::kill(pid, sig) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(t.elapsed())
}

/// When to restart a VM process that died: 1 s doubling to 1 min, starting
/// over after 5 min of uptime, and giving up after 8 quick deaths in a row.
pub struct Restarts {
    backoff: Backoff,
    max: u32,
}

impl Default for Restarts {
    fn default() -> Restarts {
        Restarts {
            backoff: Backoff::new(
                Duration::from_secs(1),
                Duration::from_secs(60),
                Duration::from_secs(5 * 60),
            ),
            max: 8,
        }
    }
}

impl Restarts {
    /// The delay before the next start, or `None` to give up.
    pub fn next(&mut self, ran_for: Duration) -> Option<Duration> {
        let delay = self.backoff.next(ran_for);
        (self.backoff.failures() <= self.max).then_some(delay)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    const S: u64 = 1_000_000_000;

    #[test]
    fn drift_needs_two_samples_and_a_gap() {
        let mut d = DriftDetector::new(Duration::from_secs(1));
        assert_eq!(d.check(1000 * S, 50 * S), None);
        // Both advanced 5 s: no drift.
        assert_eq!(d.check(1005 * S, 55 * S), None);
        // Wall advanced an hour while uptime advanced 5 s: the Mac slept.
        assert_eq!(d.check(4610 * S, 60 * S), Some(3600 * S as i64));
        // Wall stepped back (clock set): also a resync.
        assert_eq!(d.check(4600 * S, 65 * S), Some(-15 * S as i64));
        // Small slew is ignored.
        assert_eq!(d.check(4605 * S + S / 2, 70 * S), None);
    }

    #[test]
    fn hang_is_reported_once_and_recovery_once() {
        let t0 = Instant::now();
        let mut h = HangDetector::new(Duration::from_secs(20), t0);
        assert_eq!(h.check(t0 + Duration::from_secs(19)), None);
        assert_eq!(
            h.check(t0 + Duration::from_secs(20)),
            Some(Duration::from_secs(20))
        );
        assert_eq!(h.check(t0 + Duration::from_secs(25)), None);
        assert_eq!(
            h.answered(t0 + Duration::from_secs(30)),
            Some(Duration::from_secs(30))
        );
        assert_eq!(h.answered(t0 + Duration::from_secs(31)), None);
        assert_eq!(h.check(t0 + Duration::from_secs(50)), None);
    }

    #[test]
    fn pause_resets_the_hang_clock() {
        let t0 = Instant::now();
        let mut h = HangDetector::new(Duration::from_secs(20), t0);
        h.reset(t0 + Duration::from_secs(100));
        assert_eq!(h.check(t0 + Duration::from_secs(110)), None);
    }

    #[test]
    fn restarts_back_off_and_give_up() {
        let mut r = Restarts::default();
        let quick = Duration::from_secs(2);
        let delays: Vec<_> = (0..8).map(|_| r.next(quick).unwrap().as_secs()).collect();
        assert_eq!(delays, [1, 2, 4, 8, 16, 32, 60, 60]);
        assert_eq!(r.next(quick), None);
        // A long run starts over.
        assert_eq!(
            r.next(Duration::from_secs(600)),
            Some(Duration::from_secs(1))
        );
    }

    #[test]
    fn control_writes_whole_frames() {
        let (a, mut b) = UnixStream::pair().unwrap();
        let c = Control::new(&a).unwrap();
        // More than the socket buffer holds, so the reader runs alongside.
        let reader = thread::spawn(move || {
            let mut n = 0;
            while let Some(m) = kat_proto::read_msg(&mut b).unwrap() {
                assert!(matches!(m, Msg::Ping { .. }));
                n += 1;
            }
            n
        });
        let threads: Vec<_> = (0..8)
            .map(|i| {
                let c = c.clone();
                thread::spawn(move || {
                    for seq in 0..100 {
                        c.send(&Msg::Ping {
                            seq: i * 1000 + seq,
                        })
                        .unwrap();
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        drop((a, c));
        assert_eq!(reader.join().unwrap(), 800);
    }

    #[test]
    fn set_vm_paused_rejects_nonpositive_pid_without_stale_errno() {
        for stale_errno in [0, libc::ENOENT, libc::EPERM] {
            unsafe {
                *libc::__error() = stale_errno;
            }
            let err0 = set_vm_paused(0, true).unwrap_err();
            assert_eq!(err0.kind(), io::ErrorKind::InvalidInput);
            assert_eq!(err0.raw_os_error(), None);

            unsafe {
                *libc::__error() = stale_errno;
            }
            let err_neg = set_vm_paused(-42, false).unwrap_err();
            assert_eq!(err_neg.kind(), io::ErrorKind::InvalidInput);
            assert_eq!(err_neg.raw_os_error(), None);
        }
    }

    pub(crate) fn saturate_send_buffer(sock: &UnixStream) {
        sock.set_nonblocking(true).unwrap();
        for chunk_size in [4096usize, 64, 1] {
            let junk = vec![0u8; chunk_size];
            loop {
                match (&*sock).write(&junk) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) => panic!("saturate_send_buffer write failed: {e}"),
                }
            }
        }
        sock.set_nonblocking(false).unwrap();
    }

    pub(crate) fn saturate_control_queue(c: &Control) -> Msg {
        let make_event = |len: usize| {
            Msg::FsEvents(vec![kat_proto::FsEvent {
                id: 1,
                ino: 1,
                op: kat_proto::FsOp::Modify,
                cookie: 0,
                dir: false,
                name: "a".repeat(len),
            }])
        };

        // Pause the writer while filling so `"control-writer"` cannot pop frames
        // mid-fill. Put one 16 KiB head frame (larger than the kernel socket
        // buffer) first, then fill `CONTROL_QUEUE_BYTES` (4 MiB) down to <14 B
        // free and return a 512 KiB `blocked_msg`: even after unpausing,
        // `"control-writer"` can pop at most the 16 KiB head frame before hitting
        // the saturated kernel socket, so `blocked_msg` (512 KiB) can never fit.
        c.set_paused(true);
        let head_event = make_event(16 * 1024);
        c.try_send(&head_event).unwrap();

        let blocked_msg = make_event(512 * 1024);
        for (msg, max_tries) in [
            (blocked_msg.clone(), 16usize),
            (make_event(16 * 1024), 64),
            (make_event(1024), 64),
        ] {
            for _ in 0..max_tries {
                match c.try_send(&msg) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) => panic!("unexpected try_send error: {e}"),
                }
            }
        }

        let mut saw_would_block = false;
        for _ in 0..256 {
            match c.try_send(&Msg::StatsRequest) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    saw_would_block = true;
                    break;
                }
                Err(e) => panic!("unexpected try_send error: {e}"),
            }
        }
        assert!(
            saw_would_block,
            "expected bounded queue to return WouldBlock"
        );
        let stats_err = c.try_send(&Msg::StatsRequest).unwrap_err();
        assert_eq!(stats_err.kind(), io::ErrorKind::WouldBlock);
        let blocked_err = c.try_send(&blocked_msg).unwrap_err();
        assert_eq!(blocked_err.kind(), io::ErrorKind::WouldBlock);
        c.set_paused(false);
        blocked_msg
    }

    #[test]
    fn control_send_and_shutdown_do_not_deadlock_when_peer_stops_reading() {
        use std::os::fd::AsRawFd;

        let (a, _unread_peer) = UnixStream::pair().unwrap();
        saturate_send_buffer(&a);
        let c = Control::new(&a).unwrap();

        // `Control` must never toggle `O_NONBLOCK` on the shared open file
        // description used by `run.rs`'s blocking reader thread.
        let flags = unsafe { libc::fcntl(a.as_raw_fd(), libc::F_GETFL) };
        assert_eq!(flags & libc::O_NONBLOCK, 0);

        let blocked_msg = saturate_control_queue(&c);

        let c_blocked = c.clone();
        let (entered_tx, entered_rx) = mpsc::channel();
        let blocked_sender = thread::spawn(move || {
            let _ = entered_tx.send(());
            c_blocked.send(&blocked_msg)
        });
        entered_rx.recv().unwrap();
        thread::sleep(Duration::from_millis(20));

        let t = Instant::now();
        let err = c.send_shutdown(Duration::from_millis(120)).unwrap_err();
        assert!(
            matches!(
                err.kind(),
                io::ErrorKind::TimedOut | io::ErrorKind::BrokenPipe
            ),
            "unexpected send_shutdown error: {err}"
        );
        assert!(
            t.elapsed() < Duration::from_secs(5),
            "send_shutdown took too long: {:?}",
            t.elapsed()
        );

        let sender_err = blocked_sender.join().unwrap().unwrap_err();
        assert_eq!(sender_err.kind(), io::ErrorKind::BrokenPipe);

        let drop_start = Instant::now();
        drop(c);
        drop(a);
        assert!(
            drop_start.elapsed() < Duration::from_secs(5),
            "Control drop hung: {:?}",
            drop_start.elapsed()
        );
    }

    #[test]
    fn control_recovers_from_transient_pause_without_corrupting_frames() {
        let (a, mut b) = UnixStream::pair().unwrap();
        let c = Control::new(&a).unwrap();

        let big_payload = Msg::FsEvents(vec![kat_proto::FsEvent {
            id: 1,
            ino: 1,
            op: kat_proto::FsOp::Modify,
            cookie: 0,
            dir: false,
            name: "x".repeat(16 * 1024),
        }]);

        // 1. Pause Control while peer is not draining; queue absorbs frames,
        //    and writer pauses cleanly without partial writes or spinning.
        c.set_paused(true);
        for seq in 0..10u64 {
            c.send(&Msg::Ping { seq }).unwrap();
        }
        c.set_paused(false);

        // 2. Now send enough large frames to saturate the kernel send buffer
        //    while the peer waits longer than `CONTROL_WRITE_SLICE` (250 ms)
        //    so the writer hits SO_SNDTIMEO mid-burst and must retry without
        //    corrupting frame boundaries.
        for _ in 0..8 {
            c.send(&big_payload).unwrap();
        }
        thread::sleep(Duration::from_millis(350));
        let reader = thread::spawn(move || {
            let mut pings = Vec::new();
            let mut big_count = 0;
            while let Some(msg) = kat_proto::read_msg(&mut b).unwrap() {
                match msg {
                    Msg::Ping { seq } => pings.push(seq),
                    Msg::FsEvents(_) => big_count += 1,
                    other => panic!("unexpected msg: {other:?}"),
                }
            }
            (big_count, pings)
        });
        c.send(&Msg::Ping { seq: 777 }).unwrap();
        drop((a, c));

        let (big_count, pings) = reader.join().unwrap();
        assert_eq!(big_count, 8);
        let expected: Vec<u64> = (0..10).chain(std::iter::once(777)).collect();
        assert_eq!(pings, expected);
    }
}
