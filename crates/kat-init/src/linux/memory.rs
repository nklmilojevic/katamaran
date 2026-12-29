use std::ffi::CString;
use std::fs;
use std::io::{self, Write};
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const MIB: u64 = 1 << 20;
const TICK: Duration = Duration::from_secs(2);
const REPORTING_ORDER: usize = 4;
const PAGE: u64 = 4096;

const KSM_SYSFS: &str = "/sys/kernel/mm/ksm";
const KSM_SLEEP_MS: &str = "200";
static KSM_ENABLED: AtomicBool = AtomicBool::new(false);

const ZRAM_DEV: &str = "/dev/zram0";
const ZRAM_SYSFS: &str = "/sys/block/zram0";
const ZRAM_MIN_BYTES: u64 = 16 * MIB;
const SWAP_FLAG_PREFER: libc::c_int = 0x8000;
const SWAP_FLAG_PRIO_MASK: libc::c_int = 0x7fff;
const SWAP_FLAG_DISCARD: libc::c_int = 0x10000;
const SWAP_FLAG_DISCARD_PAGES: libc::c_int = 0x40000;
const ZRAM_SWAP_PRIO: libc::c_int = 100;

pub fn tune() {
    let settings = [
        (
            "/sys/module/page_reporting/parameters/page_reporting_order",
            REPORTING_ORDER.to_string(),
        ),
        ("/proc/sys/vm/compaction_proactiveness", "0".into()),
    ];
    for (path, value) in settings {
        if let Err(e) = fs::write(path, &value) {
            super::log(&format!("memory: {path} = {value}: {e}"));
        }
    }
    match setup_zram_swap() {
        Ok(Some(bytes)) => {
            for (path, value) in [
                ("/proc/sys/vm/page-cluster", "0"),
                ("/proc/sys/vm/swappiness", "100"),
            ] {
                if let Err(e) = fs::write(path, value) {
                    super::log(&format!("memory: {path} = {value}: {e}"));
                }
            }
            super::log(&format!(
                "memory: enabled {} MiB lz4 zram swap on {ZRAM_DEV}",
                bytes / MIB
            ));
        }
        Ok(None) => {}
        Err(e) => super::log(&format!("memory: zram swap not enabled: {e}")),
    }
}

pub fn ksm_enabled(cmdline: &str) -> bool {
    let mut enabled = false;
    for arg in cmdline.split_whitespace() {
        if let Some(value) = arg.strip_prefix("kat.ksm=") {
            match value {
                "1" => enabled = true,
                "0" => enabled = false,
                _ => {}
            }
        }
    }
    enabled
}

pub fn tune_ksm(cmdline: &str) -> Result<(), String> {
    tune_ksm_in(cmdline, Path::new(KSM_SYSFS), &KSM_ENABLED, || {
        // SAFETY: prctl(PR_GET_MEMORY_MERGE, 0, 0, 0, 0) takes no pointers and only queries the calling process's merge flag.
        let rc = unsafe { libc::prctl(libc::PR_GET_MEMORY_MERGE, 0, 0, 0, 0) };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(rc)
        }
    })
}

fn tune_ksm_in(
    cmdline: &str,
    sysfs: &Path,
    enabled: &AtomicBool,
    get_memory_merge: impl FnOnce() -> io::Result<libc::c_int>,
) -> Result<(), String> {
    tune_ksm_with(
        cmdline,
        sysfs,
        enabled,
        |path, value| fs::write(path, value),
        get_memory_merge,
    )
}

fn tune_ksm_with(
    cmdline: &str,
    sysfs: &Path,
    enabled: &AtomicBool,
    mut write_file: impl FnMut(&Path, &str) -> io::Result<()>,
    get_memory_merge: impl FnOnce() -> io::Result<libc::c_int>,
) -> Result<(), String> {
    if !ksm_enabled(cmdline) {
        return Ok(());
    }
    let run_path = sysfs.join("run");
    if !run_path.exists() {
        return Err(format!(
            "{} missing (CONFIG_KSM not enabled in guest kernel)",
            run_path.display()
        ));
    }
    get_memory_merge().map_err(|e| format!("prctl(PR_GET_MEMORY_MERGE): {e}"))?;
    let sleep_path = sysfs.join("sleep_millisecs");
    if let Err(e) = write_file(&sleep_path, KSM_SLEEP_MS) {
        super::log(&format!(
            "memory: {} = {KSM_SLEEP_MS}: {e}",
            sleep_path.display()
        ));
    }
    write_file(&run_path, "1").map_err(|e| format!("write {}: {e}", run_path.display()))?;
    enabled.store(true, Ordering::Release);
    super::log("memory: enabled KSM (sleep_millisecs=200, run=1, PR_SET_MEMORY_MERGE)");
    Ok(())
}

pub fn configure_ksm_merge(cmd: &mut Command) {
    if !KSM_ENABLED.load(Ordering::Acquire) {
        return;
    }
    // SAFETY: the closure only calls async-signal-safe prctl(2) and write(2) with static data.
    unsafe {
        cmd.pre_exec(|| {
            if libc::prctl(libc::PR_SET_MEMORY_MERGE, 1, 0, 0, 0) < 0 {
                const MSG: &[u8] =
                    b"kat-init: prctl(PR_SET_MEMORY_MERGE) failed; KSM will not merge this service\n";
                let _ = libc::write(2, MSG.as_ptr().cast(), MSG.len());
            }
            Ok(())
        });
    }
}

pub fn zram_disksize(total_bytes: u64) -> Option<u64> {
    let max_bytes = u64::from(u32::MAX) * PAGE;
    let aligned = (total_bytes.min(max_bytes) / PAGE) * PAGE;
    (aligned >= ZRAM_MIN_BYTES).then_some(aligned)
}

pub fn swap_header(size_bytes: u64) -> Option<[u8; PAGE as usize]> {
    let pages = size_bytes / PAGE;
    if pages < 10 || pages > u64::from(u32::MAX) {
        return None;
    }
    let mut page = [0u8; PAGE as usize];
    // EXTERNAL: `version = 1` at offset 1024, `last_page = pages - 1` at offset 1028,
    // `nr_badpages = 0` at offset 1032, `SWAPSPACE2` magic at PAGE_SIZE - 10.
    page[1024..1028].copy_from_slice(&1u32.to_ne_bytes());
    page[1028..1032].copy_from_slice(&((pages - 1) as u32).to_ne_bytes());
    page[PAGE as usize - 10..].copy_from_slice(b"SWAPSPACE2");
    Some(page)
}

fn setup_zram_swap() -> io::Result<Option<u64>> {
    let sysfs = Path::new(ZRAM_SYSFS);
    let dev = Path::new(ZRAM_DEV);
    if !sysfs.join("disksize").exists() || !dev.exists() {
        return Ok(None);
    }
    let total = read_sample()
        .map(|s| s.total)
        .ok_or_else(|| io::Error::other("could not read MemTotal"))?;
    setup_zram_swap_with(sysfs, dev, total, |path, flags| {
        let dev_c = CString::new(path.as_os_str().as_encoded_bytes())?;
        if unsafe { libc::swapon(dev_c.as_ptr(), flags) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    })
}

fn setup_zram_swap_with(
    sysfs: &Path,
    dev_path: &Path,
    total: u64,
    swapon: impl FnOnce(&Path, libc::c_int) -> io::Result<()>,
) -> io::Result<Option<u64>> {
    let disksize_path = sysfs.join("disksize");
    if !disksize_path.exists() || !dev_path.exists() {
        return Ok(None);
    }
    if fs::read_to_string(&disksize_path)
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .is_some_and(|n| n > 0)
    {
        return Ok(None);
    }
    let Some(size) = zram_disksize(total) else {
        return Ok(None);
    };
    let comp_path = sysfs.join("comp_algorithm");
    if let Err(e) = fs::write(&comp_path, "lz4") {
        super::log(&format!("memory: {} = lz4: {e}", comp_path.display()));
    }
    fs::write(&disksize_path, size.to_string())?;
    let init = (|| -> io::Result<()> {
        let header = swap_header(size).ok_or_else(|| io::Error::other("invalid zram swap size"))?;
        {
            let mut dev = fs::OpenOptions::new().write(true).open(dev_path)?;
            dev.write_all(&header)?;
            dev.flush()?;
        }
        let flags = SWAP_FLAG_PREFER
            | (ZRAM_SWAP_PRIO & SWAP_FLAG_PRIO_MASK)
            | SWAP_FLAG_DISCARD
            | SWAP_FLAG_DISCARD_PAGES;
        swapon(dev_path, flags)
    })();
    if let Err(e) = init {
        let _ = fs::write(sysfs.join("reset"), "1");
        return Err(e);
    }
    Ok(Some(size))
}

pub fn start() {
    let r = thread::Builder::new()
        .name("memory".into())
        .spawn(|| run(Policy::for_total(read_sample().map_or(0, |s| s.total))));
    if let Err(e) = r {
        super::log(&format!("memory controller not started: {e}"));
    }
}

fn run(policy: Policy) -> ! {
    let mut state = State::default();
    loop {
        thread::sleep(TICK);
        let Some(sample) = read_sample() else {
            continue;
        };
        for action in policy.decide(&sample, &mut state, Instant::now()) {
            let t = Instant::now();
            let r = match action {
                Action::Reclaim(bytes) => {
                    // EXTERNAL: Trim only idle file/slab cache (`swappiness=0`) so proactive
                    // cache trimming never pushes active container anonymous pages
                    // into zram; natural memory pressure still swaps via vm.swappiness.
                    fs::write(
                        "/sys/fs/cgroup/memory.reclaim",
                        format!("{bytes} swappiness=0"),
                    )
                }
                Action::Compact => fs::write("/proc/sys/vm/compact_memory", "1"),
            };
            // EXTERNAL: EAGAIN means the kernel reclaimed less than asked; the rest is
            // in use, which the next sample shows.
            match r {
                Err(e) if e.raw_os_error() != Some(libc::EAGAIN) => {
                    super::log(&format!("memory: {action:?}: {e}"))
                }
                _ if t.elapsed() > Duration::from_millis(200) => super::log(&format!(
                    "memory: {action:?} took {} ms",
                    t.elapsed().as_millis()
                )),
                _ => {}
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Reclaim(u64),
    Compact,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Sample {
    pub total: u64,
    pub free: u64,
    pub file: u64,
    pub fragmented: u64,
    pub pressure: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Policy {
    pub cache_budget: u64,
    pub settle: Duration,
    pub growth: u64,
    pub step: u64,
    pub reclaim_every: Duration,
    pub fragmented: u64,
    pub compact_every: Duration,
    pub max_pressure: u32,
}

impl Policy {
    pub fn for_total(total: u64) -> Policy {
        Policy {
            cache_budget: (total / 128).clamp(96 * MIB, 128 * MIB),
            settle: Duration::from_secs(10),
            growth: 32 * MIB,
            step: 1024 * MIB,
            reclaim_every: Duration::from_secs(2),
            fragmented: 64 * MIB,
            compact_every: Duration::from_secs(30),
            max_pressure: 100,
        }
    }

    pub fn decide(&self, s: &Sample, st: &mut State, now: Instant) -> Vec<Action> {
        match st.file_mark {
            Some((mark, _)) if s.file <= mark + self.growth => {}
            _ => st.file_mark = Some((s.file, now)),
        }
        if let Some((mark, since)) = st.file_mark
            && s.file < mark
        {
            st.file_mark = Some((s.file, since));
        }
        if s.pressure >= self.max_pressure {
            return Vec::new();
        }
        let mut actions = Vec::new();
        let quiet = st
            .file_mark
            .is_some_and(|(_, since)| now.duration_since(since) >= self.settle);
        let due =
            |last: Option<Instant>, every| last.is_none_or(|t| now.duration_since(t) >= every);
        if quiet && s.file > self.cache_budget && due(st.last_reclaim, self.reclaim_every) {
            actions.push(Action::Reclaim((s.file - self.cache_budget).min(self.step)));
            st.last_reclaim = Some(now);
        }
        if let Some((prev_frag, prev_free)) = st.last_compact_stats {
            st.last_compact_stats = Some((prev_frag.min(s.fragmented), prev_free.min(s.free)));
        }
        let compact_worthwhile = match st.last_compact_stats {
            None => true,
            Some((prev_frag, prev_free)) => {
                s.fragmented >= prev_frag + 32 * MIB || s.free >= prev_free + 64 * MIB
            }
        };
        if s.fragmented >= self.fragmented
            && compact_worthwhile
            && due(st.last_compact, self.compact_every)
        {
            actions.push(Action::Compact);
            st.last_compact = Some(now);
            st.last_compact_stats = Some((s.fragmented, s.free));
        }
        actions
    }
}

#[derive(Debug, Default)]
pub struct State {
    file_mark: Option<(u64, Instant)>,
    last_reclaim: Option<Instant>,
    last_compact: Option<Instant>,
    last_compact_stats: Option<(u64, u64)>,
}

fn read_sample() -> Option<Sample> {
    let meminfo = fs::read_to_string("/proc/meminfo").ok()?;
    let buddy = fs::read_to_string("/proc/buddyinfo").unwrap_or_default();
    let psi = fs::read_to_string("/proc/pressure/memory").unwrap_or_default();
    Some(parse_sample(&meminfo, &buddy, &psi))
}

pub fn parse_sample(meminfo: &str, buddyinfo: &str, psi: &str) -> Sample {
    let kib = |key: &str| -> u64 {
        meminfo
            .lines()
            .find_map(|l| l.strip_prefix(key)?.strip_prefix(':'))
            .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
            .unwrap_or(0)
            * 1024
    };
    let free = kib("MemFree");
    Sample {
        total: kib("MemTotal"),
        free,
        file: kib("Active(file)") + kib("Inactive(file)") + kib("SReclaimable"),
        fragmented: free.saturating_sub(reportable(buddyinfo)),
        pressure: parse_psi_some_avg10(psi),
    }
}

fn reportable(buddyinfo: &str) -> u64 {
    buddyinfo
        .lines()
        .filter_map(|l| l.split_once("zone"))
        .flat_map(|(_, rest)| {
            rest.split_whitespace()
                .skip(1)
                .enumerate()
                .filter(|(order, _)| *order >= REPORTING_ORDER)
                .filter_map(|(order, n)| Some(n.parse::<u64>().ok()? * (PAGE << order)))
        })
        .sum()
}

fn parse_psi_some_avg10(psi: &str) -> u32 {
    psi.lines()
        .find_map(|l| l.strip_prefix("some "))
        .and_then(|l| l.split_whitespace().find_map(|f| f.strip_prefix("avg10=")))
        .and_then(|v| v.parse::<f64>().ok())
        .map_or(0, |v| (v * 100.0).round() as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;

    fn policy() -> Policy {
        Policy::for_total(4 * GIB)
    }

    fn sample(file: u64) -> Sample {
        Sample {
            total: 4 * GIB,
            free: GIB,
            file,
            fragmented: 0,
            pressure: 0,
        }
    }

    #[test]
    fn budget_scales_with_memory() {
        assert_eq!(Policy::for_total(2 * GIB).cache_budget, 96 * MIB);
        assert_eq!(Policy::for_total(14 * GIB).cache_budget, 112 * MIB);
        assert_eq!(Policy::for_total(64 * GIB).cache_budget, 128 * MIB);
    }

    #[test]
    fn reclaims_idle_cache_down_to_budget_in_steps() {
        let p = policy();
        let mut st = State::default();
        let t0 = Instant::now();
        let s = sample(3 * GIB);
        assert!(p.decide(&s, &mut st, t0).is_empty(), "not settled yet");
        assert!(
            p.decide(&s, &mut st, t0 + Duration::from_secs(9))
                .is_empty()
        );
        assert_eq!(
            p.decide(&s, &mut st, t0 + Duration::from_secs(10)),
            vec![Action::Reclaim(GIB)],
            "a step at most"
        );
        assert!(
            p.decide(&s, &mut st, t0 + Duration::from_secs(11))
                .is_empty(),
            "rate limited"
        );
        let s = sample(p.cache_budget + 100 * MIB);
        assert_eq!(
            p.decide(&s, &mut st, t0 + Duration::from_secs(12)),
            vec![Action::Reclaim(100 * MIB)],
            "shrinking keeps the cache settled"
        );
        let s = sample(p.cache_budget);
        assert!(
            p.decide(&s, &mut st, t0 + Duration::from_secs(20))
                .is_empty()
        );
    }

    #[test]
    fn growing_cache_is_left_alone() {
        let p = policy();
        let mut st = State::default();
        let t0 = Instant::now();
        for i in 0..30u64 {
            let s = sample(GIB + i * 64 * MIB);
            assert!(
                p.decide(&s, &mut st, t0 + Duration::from_secs(i))
                    .is_empty()
            );
        }
        let s = sample(GIB + 29 * 64 * MIB + 16 * MIB);
        assert!(
            p.decide(&s, &mut st, t0 + Duration::from_secs(35))
                .is_empty()
        );
        assert!(
            !p.decide(&s, &mut st, t0 + Duration::from_secs(39))
                .is_empty()
        );
    }

    #[test]
    fn pressure_blocks_everything() {
        let p = policy();
        let mut st = State::default();
        let t0 = Instant::now();
        let mut s = sample(3 * GIB);
        s.fragmented = GIB;
        s.pressure = 250;
        p.decide(&s, &mut st, t0);
        assert!(
            p.decide(&s, &mut st, t0 + Duration::from_secs(60))
                .is_empty()
        );
        s.pressure = 0;
        assert_eq!(
            p.decide(&s, &mut st, t0 + Duration::from_secs(61)),
            vec![Action::Reclaim(GIB), Action::Compact]
        );
    }

    #[test]
    fn compacts_fragmented_memory_rate_limited() {
        let p = policy();
        let mut st = State::default();
        let t0 = Instant::now();
        let mut s = sample(0);
        s.fragmented = 32 * MIB;
        assert!(p.decide(&s, &mut st, t0).is_empty());
        s.fragmented = 200 * MIB;
        assert_eq!(p.decide(&s, &mut st, t0), vec![Action::Compact]);
        assert!(
            p.decide(&s, &mut st, t0 + Duration::from_secs(29))
                .is_empty()
        );
        assert!(
            p.decide(&s, &mut st, t0 + Duration::from_secs(30))
                .is_empty()
        );
        s.fragmented = 240 * MIB;
        assert_eq!(
            p.decide(&s, &mut st, t0 + Duration::from_secs(30)),
            vec![Action::Compact]
        );
    }

    #[test]
    fn compaction_recovers_after_high_water_spike() {
        let p = policy();
        let mut st = State::default();
        let t0 = Instant::now();
        let mut s = sample(0);
        s.fragmented = 500 * MIB;
        s.free = 2 * GIB;
        assert_eq!(p.decide(&s, &mut st, t0), vec![Action::Compact]);
        s.fragmented = 20 * MIB;
        s.free = 512 * MIB;
        assert!(
            p.decide(&s, &mut st, t0 + Duration::from_secs(10))
                .is_empty()
        );
        s.fragmented = 100 * MIB;
        assert_eq!(
            p.decide(&s, &mut st, t0 + Duration::from_secs(30)),
            vec![Action::Compact]
        );
    }

    #[test]
    fn parses_proc_files() {
        let meminfo = "MemTotal:        4102520 kB\nMemFree:         3276380 kB\n\
            Cached:           682924 kB\nActive(file):     600000 kB\nInactive(file):    82924 kB\n\
            SReclaimable:      10000 kB\n";
        let buddy = "Node 0, zone      DMA      3      1      1      2      1      2      4      3      1      1    414 \n\
            Node 0, zone   Normal    296    159    151    119     84     66     23     14      7     20    364 \n";
        let psi = "some avg10=1.25 avg60=0.00 avg300=0.00 total=10\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n";
        let s = parse_sample(meminfo, buddy, psi);
        assert_eq!(s.total, 4102520 * 1024);
        assert_eq!(s.file, (682924 + 10000) * 1024);
        assert_eq!(s.pressure, 125);
        let kib = |counts: [u64; 7]| -> u64 {
            counts
                .iter()
                .enumerate()
                .map(|(i, n)| n * (64 << i))
                .sum::<u64>()
                * 1024
        };
        let reportable = kib([1, 2, 4, 3, 1, 1, 414]) + kib([84, 66, 23, 14, 7, 20, 364]);
        assert_eq!(s.fragmented, 3276380 * 1024 - reportable);
    }

    #[test]
    fn zram_size_and_swap_header_layout() {
        assert_eq!(zram_disksize(8 * MIB), None);
        assert_eq!(zram_disksize(2 * GIB + 1234), Some(2 * GIB));
        assert_eq!(zram_disksize(16 * GIB), Some(16 * GIB));

        assert!(swap_header(0).is_none());
        assert!(swap_header(8 * PAGE).is_none());
        let hdr = swap_header(2 * GIB).expect("valid swap header");
        assert_eq!(
            u32::from_ne_bytes(hdr[1024..1028].try_into().unwrap()),
            1,
            "swap version"
        );
        assert_eq!(
            u32::from_ne_bytes(hdr[1028..1032].try_into().unwrap()),
            ((2 * GIB / PAGE) - 1) as u32,
            "last_page"
        );
        assert_eq!(
            u32::from_ne_bytes(hdr[1032..1036].try_into().unwrap()),
            0,
            "nr_badpages"
        );
        assert_eq!(&hdr[PAGE as usize - 10..], b"SWAPSPACE2");
    }

    #[test]
    fn zram_setup_resets_device_on_header_or_swapon_failure() {
        let base = std::env::temp_dir().join(format!("kat-zram-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let sysfs = base.join("sysfs");
        fs::create_dir_all(&sysfs).unwrap();

        let dir_dev = base.join("dev-is-dir");
        fs::create_dir_all(&dir_dev).unwrap();
        fs::write(sysfs.join("disksize"), "0\n").unwrap();
        fs::write(sysfs.join("comp_algorithm"), "[lzo-rle] lz4\n").unwrap();
        let err = setup_zram_swap_with(&sysfs, &dir_dev, 2 * GIB, |_, _| Ok(())).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::IsADirectory);
        assert_eq!(fs::read_to_string(sysfs.join("reset")).unwrap(), "1");

        let file_dev = base.join("zram0");
        fs::write(&file_dev, b"").unwrap();
        fs::write(sysfs.join("disksize"), "0\n").unwrap();
        let _ = fs::remove_file(sysfs.join("reset"));
        let err = setup_zram_swap_with(&sysfs, &file_dev, 2 * GIB, |_, _| {
            Err(io::Error::from_raw_os_error(libc::EINVAL))
        })
        .unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EINVAL));
        assert_eq!(fs::read_to_string(sysfs.join("reset")).unwrap(), "1");

        fs::write(sysfs.join("disksize"), "0\n").unwrap();
        let _ = fs::remove_file(sysfs.join("reset"));
        let mut got_flags = 0;
        let sized = setup_zram_swap_with(&sysfs, &file_dev, 2 * GIB, |_, flags| {
            got_flags = flags;
            Ok(())
        })
        .unwrap();
        assert_eq!(sized, Some(2 * GIB));
        assert_eq!(
            got_flags,
            SWAP_FLAG_PREFER
                | (ZRAM_SWAP_PRIO & SWAP_FLAG_PRIO_MASK)
                | SWAP_FLAG_DISCARD
                | SWAP_FLAG_DISCARD_PAGES
        );
        assert!(!sysfs.join("reset").exists());
        assert_eq!(fs::read(&file_dev).unwrap().len(), PAGE as usize);

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn ksm_enabled_parses_cmdline_last_wins() {
        assert!(!ksm_enabled(""));
        assert!(!ksm_enabled("console=hvc0 kat.nofile=1048576"));
        assert!(ksm_enabled("kat.ksm=1"));
        assert!(ksm_enabled("console=hvc0 kat.ksm=0 kat.ksm=1"));
        assert!(!ksm_enabled("kat.ksm=1 kat.ksm=0"));
        assert!(ksm_enabled("kat.ksm=1 kat.ksm=invalid"));
        assert!(!ksm_enabled("kat.ksm=yes"));
        assert!(!ksm_enabled("kat.ksm=10"));
    }

    #[test]
    fn tune_ksm_handles_disabled_missing_ordering_and_prctl_failure() {
        let base = std::env::temp_dir().join(format!("kat-ksm-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let sysfs = base.join("ksm");
        fs::create_dir_all(&sysfs).unwrap();

        let flag = AtomicBool::new(false);
        let mut probed = false;
        tune_ksm_in("kat.ksm=1 kat.ksm=0", &base.join("missing"), &flag, || {
            probed = true;
            Ok(0)
        })
        .unwrap();
        assert!(!probed);
        assert!(!flag.load(Ordering::Acquire));

        let err = tune_ksm_in("kat.ksm=1", &sysfs, &flag, || {
            probed = true;
            Ok(0)
        })
        .unwrap_err();
        assert!(err.contains("CONFIG_KSM"), "{err}");
        assert!(!probed);
        assert!(!flag.load(Ordering::Acquire));

        fs::write(sysfs.join("run"), "0\n").unwrap();
        fs::write(sysfs.join("sleep_millisecs"), "20\n").unwrap();

        let mut writes = Vec::new();
        let err = tune_ksm_with(
            "kat.ksm=1",
            &sysfs,
            &flag,
            |path, val| {
                writes.push((
                    path.file_name().unwrap().to_string_lossy().into_owned(),
                    val.to_string(),
                ));
                fs::write(path, val)
            },
            || Err(io::Error::from_raw_os_error(libc::EINVAL)),
        )
        .unwrap_err();
        assert!(err.contains("PR_GET_MEMORY_MERGE"), "{err}");
        assert!(writes.is_empty(), "{writes:?}");
        assert!(!flag.load(Ordering::Acquire));

        writes.clear();
        tune_ksm_with(
            "kat.ksm=1",
            &sysfs,
            &flag,
            |path, val| {
                writes.push((
                    path.file_name().unwrap().to_string_lossy().into_owned(),
                    val.to_string(),
                ));
                if path.file_name().and_then(|n| n.to_str()) == Some("sleep_millisecs") {
                    return Err(io::Error::from_raw_os_error(libc::EACCES));
                }
                fs::write(path, val)
            },
            || Ok(0),
        )
        .unwrap();
        assert_eq!(
            writes,
            vec![
                ("sleep_millisecs".to_string(), "200".to_string()),
                ("run".to_string(), "1".to_string()),
            ]
        );
        assert!(flag.load(Ordering::Acquire));

        let ok_flag = AtomicBool::new(false);
        tune_ksm_in("kat.ksm=1", &sysfs, &ok_flag, || Ok(0)).unwrap();
        assert_eq!(
            fs::read_to_string(sysfs.join("sleep_millisecs")).unwrap(),
            "200"
        );
        assert_eq!(fs::read_to_string(sysfs.join("run")).unwrap(), "1");
        assert!(ok_flag.load(Ordering::Acquire));

        let _ = fs::remove_dir_all(&base);
    }
}
