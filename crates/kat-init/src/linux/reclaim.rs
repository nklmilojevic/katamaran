use std::fs;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use kat_proto::Msg;

use super::service::Notifier;

static RECLAIMING: AtomicBool = AtomicBool::new(false);

// EXTERNAL: Linux mm/page_reporting.c delays reporting freed blocks by PAGE_REPORTING_DELAY (2s).
const REPORT_WAIT: Duration = Duration::from_secs(3);

struct Guard;

impl Drop for Guard {
    fn drop(&mut self) {
        RECLAIMING.store(false, Ordering::Release);
    }
}

fn mem_free_kib() -> u64 {
    fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|m| super::stats::meminfo_kib(&m, "MemFree:"))
        .unwrap_or(0)
}

fn reclaim() -> Result<u64, String> {
    let before = mem_free_kib();
    // SAFETY: sync(2) takes no arguments and cannot fail.
    unsafe { libc::sync() };
    fs::write("/proc/sys/vm/drop_caches", "3").map_err(|e| format!("drop_caches: {e}"))?;
    fs::write("/proc/sys/vm/compact_memory", "1").map_err(|e| format!("compact_memory: {e}"))?;
    thread::sleep(REPORT_WAIT);
    Ok(mem_free_kib().saturating_sub(before) << 10)
}

pub fn start_once(notifier: Notifier) {
    if RECLAIMING
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        notifier.send(&Msg::ReclaimDone {
            bytes: 0,
            error: "reclaim already in progress".into(),
        });
        return;
    }
    let n = notifier.clone();
    let r = thread::Builder::new()
        .name("reclaim".into())
        .spawn(move || {
            let _guard = Guard;
            let t = Instant::now();
            let msg = match reclaim() {
                Ok(bytes) => {
                    super::log(&format!(
                        "reclaimed {} MiB in {} ms",
                        bytes >> 20,
                        t.elapsed().as_millis()
                    ));
                    Msg::ReclaimDone {
                        bytes,
                        error: String::new(),
                    }
                }
                Err(error) => Msg::ReclaimDone { bytes: 0, error },
            };
            n.send(&msg);
        });
    if let Err(e) = r {
        RECLAIMING.store(false, Ordering::Release);
        notifier.send(&Msg::ReclaimDone {
            bytes: 0,
            error: format!("start reclaim: {e}"),
        });
    }
}
