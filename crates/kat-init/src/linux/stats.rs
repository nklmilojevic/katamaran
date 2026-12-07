use kat_proto::GuestStats;

pub fn read() -> GuestStats {
    let mut st = GuestStats::default();
    if let Ok(m) = std::fs::read_to_string("/proc/meminfo") {
        st.mem_total_kib = meminfo_kib(&m, "MemTotal:").unwrap_or(0);
        st.mem_available_kib = meminfo_kib(&m, "MemAvailable:").unwrap_or(0);
    }
    if let Ok(s) = std::fs::read_to_string("/proc/stat") {
        let ticks = cpu_ticks(&s);
        st.cpu_busy_ticks = ticks.busy;
        st.cpu_total_ticks = ticks.total;
        st.cpus = ticks.cpus;
    }
    st
}

pub(super) fn meminfo_kib(meminfo: &str, key: &str) -> Option<u64> {
    meminfo
        .lines()
        .find_map(|l| l.strip_prefix(key))
        .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
}

#[derive(Debug, PartialEq, Eq)]
struct CpuTicks {
    busy: u64,
    total: u64,
    cpus: u32,
}

fn cpu_ticks(stat: &str) -> CpuTicks {
    const IDLE_COL: usize = 3;
    const IOWAIT_COL: usize = 4;
    const NON_GUEST_COL_COUNT: usize = 8;

    let mut busy = 0;
    let mut total = 0;
    let mut cpus = 0;
    for line in stat.lines() {
        let mut fields = line.split_ascii_whitespace();
        match fields.next() {
            Some("cpu") => {
                for (i, v) in fields.filter_map(|f| f.parse::<u64>().ok()).enumerate() {
                    // EXTERNAL: guest and guest_nice are already counted in user and nice.
                    if i >= NON_GUEST_COL_COUNT {
                        break;
                    }
                    total += v;
                    if i != IDLE_COL && i != IOWAIT_COL {
                        busy += v;
                    }
                }
            }
            Some(c) if c.starts_with("cpu") => cpus += 1,
            _ => {}
        }
    }
    CpuTicks { busy, total, cpus }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_meminfo() {
        let m = "MemTotal:        4028396 kB\nMemFree:  100 kB\nMemAvailable:    3000000 kB\n";
        assert_eq!(meminfo_kib(m, "MemTotal:"), Some(4028396));
        assert_eq!(meminfo_kib(m, "MemAvailable:"), Some(3000000));
        assert_eq!(meminfo_kib(m, "Cached:"), None);
    }

    #[test]
    fn parses_cpu_ticks() {
        let s = "cpu  10 2 30 400 5 6 7 8 9 10\ncpu0 5 1 15 200 2 3 3 4 0 0\ncpu1 5 1 15 200 3 3 4 4 0 0\nintr 1 2\n";
        assert_eq!(
            cpu_ticks(s),
            CpuTicks {
                busy: 63,
                total: 468,
                cpus: 2,
            }
        );
    }
}
