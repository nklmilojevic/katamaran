//! Discard the data disk's free space (FITRIM), which libkrun turns into
//! `F_PUNCHHOLE` on the sparse image so APFS gets the space back.
//!
//! btrfs already discards freed extents itself (`discard=async`); this is the
//! safety net for anything that path missed, run some minutes after boot,
//! then daily, and when the host asks with `Msg::Trim`.

use std::ffi::CString;
use std::io;
use std::sync::{Condvar, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use kat_proto::Msg;

use super::service::Notifier;

#[derive(Default)]
struct TrimState {
    active: bool,
    shutting_down: bool,
}

struct TrimCoordinator {
    state: Mutex<TrimState>,
    cv: Condvar,
}

/// Serializes on-demand and periodic `FITRIM` runs and coordinates with VM shutdown.
static TRIM: TrimCoordinator = TrimCoordinator::new();

#[derive(Debug, PartialEq, Eq)]
enum AcquireError {
    Active,
    ShuttingDown,
}

struct TrimGuard<'a> {
    coord: &'a TrimCoordinator,
}

impl Drop for TrimGuard<'_> {
    fn drop(&mut self) {
        let mut st = self
            .coord
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        st.active = false;
        self.coord.cv.notify_all();
    }
}

impl TrimCoordinator {
    const fn new() -> Self {
        Self {
            state: Mutex::new(TrimState {
                active: false,
                shutting_down: false,
            }),
            cv: Condvar::new(),
        }
    }

    fn try_acquire(&self) -> Result<TrimGuard<'_>, AcquireError> {
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if st.shutting_down {
            return Err(AcquireError::ShuttingDown);
        }
        if st.active {
            return Err(AcquireError::Active);
        }
        st.active = true;
        Ok(TrimGuard { coord: self })
    }

    fn begin_shutdown(&self) {
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        st.shutting_down = true;
        self.cv.notify_all();
    }

    fn wait_for_idle(&self, timeout: Duration) -> bool {
        let guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let (guard, _) = self
            .cv
            .wait_timeout_while(guard, timeout, |st| st.active)
            .unwrap_or_else(PoisonError::into_inner);
        !guard.active
    }

    fn wait_or_shutdown(&self, delay: Duration) -> bool {
        let guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let (guard, _) = self
            .cv
            .wait_timeout_while(guard, delay, |st| !st.shutting_down)
            .unwrap_or_else(PoisonError::into_inner);
        !guard.shutting_down
    }
}

pub fn begin_shutdown() {
    TRIM.begin_shutdown();
}

/// Wait up to `timeout` for any in-flight `FITRIM` ioctl to finish before
/// unmounting the data disk. Returns `true` if idle.
pub fn wait_for_idle(timeout: Duration) -> bool {
    TRIM.wait_for_idle(timeout)
}

/// Any mount of the data disk; FITRIM on btrfs covers the whole file system.
const DATA_MOUNT: &str = "/var/lib/docker";
const FIRST: Duration = Duration::from_secs(5 * 60);
const EVERY: Duration = Duration::from_secs(24 * 60 * 60);

#[repr(C)]
struct FstrimRange {
    start: u64,
    len: u64,
    minlen: u64,
}

/// `_IOWR('X', 121, struct fstrim_range)`
const FITRIM: libc::c_ulong = 0xC018_5879;

/// Trim the data disk. Returns the bytes the file system trimmed.
pub fn trim() -> io::Result<u64> {
    let path = CString::new(DATA_MOUNT)?;
    let fd = unsafe {
        libc::open(
            path.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut range = FstrimRange {
        start: 0,
        len: u64::MAX,
        minlen: 0,
    };
    let rc = unsafe { libc::ioctl(fd, FITRIM as _, &mut range) };
    let err = io::Error::last_os_error();
    unsafe { libc::close(fd) };
    if rc < 0 {
        return Err(err);
    }
    Ok(range.len)
}

/// Trim and report the result to the host.
pub fn trim_and_report(notifier: &Notifier) {
    let t = Instant::now();
    let msg = match trim() {
        Ok(bytes) => {
            super::log(&format!(
                "trimmed {} MiB in {} ms",
                bytes >> 20,
                t.elapsed().as_millis()
            ));
            Msg::TrimDone {
                bytes,
                error: String::new(),
            }
        }
        Err(e) => Msg::TrimDone {
            bytes: 0,
            error: e.to_string(),
        },
    };
    notifier.send(&msg);
}

/// Run one trim in a background thread and report to the host, rejecting
/// overlapping requests or trims requested during shutdown.
pub fn start_once(notifier: Notifier) {
    start_once_on(&TRIM, notifier);
}

fn start_once_on(coord: &'static TrimCoordinator, notifier: Notifier) {
    let guard = match coord.try_acquire() {
        Ok(g) => g,
        Err(AcquireError::ShuttingDown) => {
            notifier.send(&Msg::TrimDone {
                bytes: 0,
                error: "VM is shutting down".into(),
            });
            return;
        }
        Err(AcquireError::Active) => {
            notifier.send(&Msg::TrimDone {
                bytes: 0,
                error: "trim already in progress".into(),
            });
            return;
        }
    };
    let n = notifier.clone();
    let r = thread::Builder::new()
        .name("trim-once".into())
        .spawn(move || {
            let _guard = guard;
            trim_and_report(&n);
        });
    if let Err(e) = r {
        super::log(&format!("trim thread not started: {e}"));
        notifier.send(&Msg::TrimDone {
            bytes: 0,
            error: format!("start trim: {e}"),
        });
    }
}

/// Trim on a timer, for the life of the guest.
pub fn start_periodic() {
    let r = thread::Builder::new().name("trim".into()).spawn(|| {
        if !TRIM.wait_or_shutdown(FIRST) {
            return;
        }
        loop {
            match TRIM.try_acquire() {
                Ok(_guard) => {
                    if let Err(e) = trim() {
                        super::log(&format!("periodic trim failed: {e}"));
                    }
                }
                Err(AcquireError::ShuttingDown) => return,
                Err(AcquireError::Active) => {}
            }
            if !TRIM.wait_or_shutdown(EVERY) {
                return;
            }
        }
    });
    if let Err(e) = r {
        super::log(&format!("periodic trim not started: {e}"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::sync::Arc;

    #[test]
    fn shutdown_blocks_new_trims_and_wait_for_idle_waits_for_guard_drop() {
        let coord = Arc::new(TrimCoordinator::new());
        let guard = coord.try_acquire().unwrap();
        assert_eq!(coord.try_acquire().err(), Some(AcquireError::Active));
        assert!(!coord.wait_for_idle(Duration::from_millis(20)));

        coord.begin_shutdown();
        let coord2 = coord.clone();
        let waiter = thread::spawn(move || coord2.wait_for_idle(Duration::from_secs(2)));
        thread::sleep(Duration::from_millis(20));
        drop(guard);
        assert!(waiter.join().unwrap());
        assert_eq!(coord.try_acquire().err(), Some(AcquireError::ShuttingDown));
    }

    #[test]
    fn start_once_reports_shutting_down_error() {
        static TEST_COORD: TrimCoordinator = TrimCoordinator::new();
        TEST_COORD.begin_shutdown();
        let (tx, rx) = UnixStream::pair().unwrap();
        let mut rx_file = File::from(OwnedFd::from(rx));
        let notifier = Notifier(Arc::new(Mutex::new(File::from(OwnedFd::from(tx)))));
        start_once_on(&TEST_COORD, notifier);
        assert_eq!(
            kat_proto::read_msg(&mut rx_file).unwrap(),
            Some(Msg::TrimDone {
                bytes: 0,
                error: "VM is shutting down".into(),
            })
        );
    }
}
