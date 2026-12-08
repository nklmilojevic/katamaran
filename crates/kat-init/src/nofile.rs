pub const DEFAULT: u64 = kat_proto::DEFAULT_NOFILE as u64;
pub const MIN: u64 = kat_proto::MIN_NOFILE as u64;
pub const MAX: u64 = kat_proto::MAX_NOFILE as u64;

pub fn from_cmdline(cmdline: &str) -> u64 {
    cmdline
        .split_whitespace()
        .filter_map(|a| a.strip_prefix("kat.nofile="))
        .next_back()
        .and_then(|v| v.parse::<u64>().ok())
        .map_or(DEFAULT, |n| n.clamp(MIN, MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_docker_desktop_limit() {
        assert_eq!(from_cmdline(""), DEFAULT);
        assert_eq!(from_cmdline("console=hvc0 kat.k8s=1"), DEFAULT);
        assert_eq!(from_cmdline("kat.nofile=lots"), DEFAULT);
    }

    #[test]
    fn reads_the_host_value() {
        assert_eq!(from_cmdline("kat.k8s=1 kat.nofile=65536"), 65536);
        assert_eq!(from_cmdline("kat.nofile=1 kat.nofile=262144"), 262144);
        assert_eq!(from_cmdline("kat.nofile=10"), MIN);
        assert_eq!(from_cmdline("kat.nofile=2147483648"), MAX);
    }
}
