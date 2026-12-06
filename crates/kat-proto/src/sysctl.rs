//! Guest kernel sysctl validation, defaults, and command-line/CLI codecs.
//!
//! Shared between the macOS host (`kat-daemon`) and Linux guest PID 1
//! (`kat-init`) so both sides enforce the exact same syntax, length, and
//! path-safety invariants.

use std::collections::BTreeMap;

/// Default minimum guest sysctls applied at boot before any service starts,
/// unless explicitly overridden in the user's `sysctls` configuration.
///
/// - `fs.inotify.max_user_instances = 8192`: Linux defaults to 128, which
///   Kubernetes + file watchers (or nested k3d/kind clusters) quickly exhaust
///   with `EMFILE` ("too many open files").
/// - `fs.inotify.max_user_watches = 1048576`: matches `nofile` and desktop
///   Docker/k8s VMs; watches only charge kernel memory (~1 KiB) when created.
/// - `vm.max_map_count = 262144`: required by Elasticsearch, OpenSearch, and
///   similar workloads (Linux defaults to 65530).
pub const DEFAULT_MINS: [(&str, u64); 3] = [
    ("fs.inotify.max_user_instances", 8192),
    ("fs.inotify.max_user_watches", 1_048_576),
    ("vm.max_map_count", 262_144),
];

/// Kernel command-line token prefix for each configured sysctl.
pub const CMDLINE_PREFIX: &str = "kat.sysctl=";
/// Maximum number of configured sysctl entries.
pub const MAX_ENTRIES: usize = 32;
/// Maximum byte length of a sysctl key.
pub const MAX_KEY_LEN: usize = 128;
/// Maximum dot-separated segments in a sysctl key.
pub const MAX_KEY_SEGMENTS: usize = 8;
/// Maximum byte length of a sysctl value.
pub const MAX_VALUE_LEN: usize = 128;
/// Maximum total byte length of all rendered `kat.sysctl=...` cmdline tokens
/// (including separating spaces), keeping the guest cmdline comfortably inside
/// aarch64's 2048-byte `COMMAND_LINE_SIZE` / `CMDLINE_MAX_SIZE`.
pub const MAX_CMDLINE_BYTES: usize = 1024;

/// Validate a canonical dotted sysctl key (for example
/// `fs.inotify.max_user_instances`).
pub fn validate_key(key: &str) -> Result<(), String> {
    if key.is_empty() {
        return Err("sysctl key must not be empty".into());
    }
    if key.len() > MAX_KEY_LEN {
        return Err(format!(
            "sysctl key {key:?} exceeds maximum length of {MAX_KEY_LEN} bytes"
        ));
    }
    if key.contains('/') {
        return Err(format!(
            "sysctl key {key:?} must use '.' separators instead of '/'"
        ));
    }
    let mut segments = 0usize;
    for seg in key.split('.') {
        segments += 1;
        if seg.is_empty() {
            return Err(format!(
                "sysctl key {key:?} must not contain empty segments"
            ));
        }
        if !seg
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(format!(
                "sysctl key {key:?} contains invalid characters; expected letters, digits, '.', '_' or '-'"
            ));
        }
    }
    if segments < 2 {
        return Err(format!(
            "sysctl key {key:?} must include a subsystem prefix (for example \"vm.max_map_count\")"
        ));
    }
    if segments > MAX_KEY_SEGMENTS {
        return Err(format!(
            "sysctl key {key:?} has too many segments (maximum {MAX_KEY_SEGMENTS})"
        ));
    }
    Ok(())
}

/// Validate a sysctl value (printable ASCII, non-empty, no outer whitespace).
pub fn validate_value(key: &str, value: &str) -> Result<(), String> {
    if value.is_empty() {
        return Err(format!("sysctl {key}: value must not be empty"));
    }
    if value.len() > MAX_VALUE_LEN {
        return Err(format!(
            "sysctl {key}: value exceeds maximum length of {MAX_VALUE_LEN} bytes"
        ));
    }
    if value.trim() != value {
        return Err(format!(
            "sysctl {key}: value must not have leading or trailing whitespace"
        ));
    }
    if !value.bytes().all(|b| (0x20..=0x7e).contains(&b)) {
        return Err(format!(
            "sysctl {key}: value must contain only printable ASCII characters"
        ));
    }
    Ok(())
}

/// Validate a single `key = value` sysctl pair.
pub fn validate_entry(key: &str, value: &str) -> Result<(), String> {
    validate_key(key)?;
    validate_value(key, value)
}

/// Validate a full sysctl map against entry rules, count cap, and cmdline size
/// budget.
pub fn validate_map(sysctls: &BTreeMap<String, String>) -> Result<(), String> {
    if sysctls.len() > MAX_ENTRIES {
        return Err(format!(
            "sysctls has {} entries (maximum {MAX_ENTRIES})",
            sysctls.len()
        ));
    }
    for (k, v) in sysctls {
        validate_entry(k, v)?;
    }
    let cmdline_bytes = encoded_cmdline_len(sysctls);
    if cmdline_bytes > MAX_CMDLINE_BYTES {
        return Err(format!(
            "sysctls exceed maximum kernel command-line size of {MAX_CMDLINE_BYTES} bytes"
        ));
    }
    Ok(())
}

fn is_cmdline_unreserved(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b':' | b'+' | b',' | b'/')
}

fn encoded_value_len(value: &str) -> usize {
    value.bytes().fold(0usize, |acc, b| {
        acc.saturating_add(if is_cmdline_unreserved(b) { 1 } else { 3 })
    })
}

fn encode_value(value: &str, out: &mut String) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for b in value.bytes() {
        if is_cmdline_unreserved(b) {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn decode_value(encoded: &str) -> Result<String, String> {
    if encoded.is_empty() {
        return Err("value must not be empty".into());
    }
    if encoded.len() > MAX_VALUE_LEN * 3 {
        return Err(format!(
            "encoded value exceeds maximum length of {} bytes",
            MAX_VALUE_LEN * 3
        ));
    }
    let bytes = encoded.as_bytes();
    let mut out = Vec::with_capacity(bytes.len().min(MAX_VALUE_LEN));
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'%' {
            if i + 2 >= bytes.len() {
                return Err("truncated percent-escape in value".into());
            }
            let hi =
                hex_val(bytes[i + 1]).ok_or_else(|| "invalid hex escape in value".to_string())?;
            let lo =
                hex_val(bytes[i + 2]).ok_or_else(|| "invalid hex escape in value".to_string())?;
            out.push((hi << 4) | lo);
            i += 3;
        } else if (0x21..=0x7e).contains(&b) {
            out.push(b);
            i += 1;
        } else {
            return Err("invalid raw byte in encoded value".into());
        }
        if out.len() > MAX_VALUE_LEN {
            return Err(format!(
                "value exceeds maximum length of {MAX_VALUE_LEN} bytes"
            ));
        }
    }
    String::from_utf8(out).map_err(|_| "value is not valid UTF-8".into())
}

/// Exact byte length of [`encode_cmdline`] for `sysctls`.
pub fn encoded_cmdline_len(sysctls: &BTreeMap<String, String>) -> usize {
    let mut total = 0usize;
    for (i, (k, v)) in sysctls.iter().enumerate() {
        if i > 0 {
            total = total.saturating_add(1);
        }
        total = total
            .saturating_add(CMDLINE_PREFIX.len())
            .saturating_add(k.len())
            .saturating_add(1)
            .saturating_add(encoded_value_len(v));
    }
    total
}

/// Render `sysctls` as space-separated `kat.sysctl=<key>=<encoded_value>`
/// kernel command-line tokens. Values are percent-encoded so spaces, quotes,
/// and `=` cannot inject extra kernel parameters.
pub fn encode_cmdline(sysctls: &BTreeMap<String, String>) -> String {
    let mut out = String::with_capacity(encoded_cmdline_len(sysctls));
    for (i, (k, v)) in sysctls.iter().enumerate() {
        if i > 0 {
            out.push(' ');
        }
        out.push_str(CMDLINE_PREFIX);
        out.push_str(k);
        out.push('=');
        encode_value(v, &mut out);
    }
    out
}

/// Result of parsing `kat.sysctl=...` tokens from `/proc/cmdline`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParsedCmdline {
    /// Validated `(key, value)` pairs in order, with later duplicates winning.
    pub entries: Vec<(String, String)>,
    /// Descriptions of any malformed or excess `kat.sysctl=...` tokens.
    pub errors: Vec<String>,
}

/// Parse all `kat.sysctl=<key>=<encoded_value>` tokens from a kernel command
/// line. Never panics on malformed input; invalid tokens are recorded in
/// [`ParsedCmdline::errors`] while valid tokens are preserved.
pub fn parse_cmdline(cmdline: &str) -> ParsedCmdline {
    let mut parsed = ParsedCmdline::default();
    let mut capped = false;
    let mut token_count = 0usize;

    for raw in cmdline
        .split_whitespace()
        .filter_map(|tok| tok.strip_prefix(CMDLINE_PREFIX))
    {
        token_count += 1;
        if token_count > MAX_ENTRIES * 2 {
            if !capped {
                parsed.errors.push(format!(
                    "too many {CMDLINE_PREFIX} entries (maximum {MAX_ENTRIES})"
                ));
            }
            break;
        }
        let Some((key, enc_val)) = raw.split_once('=') else {
            parsed.errors.push(format!(
                "invalid {CMDLINE_PREFIX}{raw:?}: expected key=value"
            ));
            continue;
        };
        if let Err(e) = validate_key(key) {
            parsed.errors.push(e);
            continue;
        }
        let val = match decode_value(enc_val) {
            Ok(v) => v,
            Err(e) => {
                parsed.errors.push(format!("sysctl {key}: {e}"));
                continue;
            }
        };
        if let Err(e) = validate_value(key, &val) {
            parsed.errors.push(e);
            continue;
        }
        if let Some(existing) = parsed.entries.iter_mut().find(|(k, _)| k == key) {
            existing.1 = val;
        } else if parsed.entries.len() >= MAX_ENTRIES {
            if !capped {
                parsed.errors.push(format!(
                    "too many {CMDLINE_PREFIX} entries (maximum {MAX_ENTRIES})"
                ));
                capped = true;
            }
        } else {
            parsed.entries.push((key.to_string(), val));
        }
    }

    parsed
}

/// Parse comma-separated `key=value` sysctl pairs for `kat config set sysctls=...`.
///
/// An empty or whitespace-only string clears all custom sysctls. Inside a
/// value, `\,` represents a literal comma and `\\` represents a literal
/// backslash. Duplicate keys are rejected.
pub fn parse_cli(input: &str) -> Result<BTreeMap<String, String>, String> {
    if input.trim().is_empty() {
        return Ok(BTreeMap::new());
    }
    let mut items = Vec::new();
    let mut cur = String::new();
    let mut chars = input.chars();
    while let Some(c) = chars.next() {
        match c {
            ',' => {
                if items.len() >= MAX_ENTRIES {
                    return Err(format!(
                        "sysctls has too many entries (maximum {MAX_ENTRIES})"
                    ));
                }
                items.push(std::mem::take(&mut cur));
            }
            '\\' => match chars.next() {
                Some(esc @ (',' | '\\')) => cur.push(esc),
                Some(other) => {
                    return Err(format!(
                        "sysctls: unsupported escape '\\{other}' (use '\\,' or '\\\\')"
                    ));
                }
                None => return Err("sysctls: trailing backslash".into()),
            },
            other => cur.push(other),
        }
    }
    items.push(cur);

    let mut out = BTreeMap::new();
    for raw in items {
        let entry = raw.trim();
        if entry.is_empty() {
            return Err("sysctls: empty entry (remove extra commas)".into());
        }
        let Some((raw_key, raw_val)) = entry.split_once('=') else {
            return Err(format!("sysctls: expected key=value, got {entry:?}"));
        };
        let key = raw_key.trim();
        let val = raw_val.trim();
        validate_entry(key, val)?;
        if out.contains_key(key) {
            return Err(format!("sysctls: duplicate key {key:?}"));
        }
        out.insert(key.to_string(), val.to_string());
    }
    validate_map(&out)?;
    Ok(out)
}

/// Format `sysctls` as comma-separated `key=value` pairs for `kat config get`.
/// Escapes `\` as `\\` and `,` as `\,` in values so [`parse_cli`] round-trips
/// losslessly.
pub fn format_cli(sysctls: &BTreeMap<String, String>) -> String {
    let mut out = String::new();
    for (i, (k, v)) in sysctls.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(k);
        out.push('=');
        for c in v.chars() {
            match c {
                '\\' => out.push_str("\\\\"),
                ',' => out.push_str("\\,"),
                other => out.push(other),
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_mins_are_valid() {
        let mut map = BTreeMap::new();
        for (k, v) in DEFAULT_MINS {
            map.insert(k.to_string(), v.to_string());
        }
        validate_map(&map).unwrap();
    }

    #[test]
    fn key_validation_accepts_valid_and_rejects_traversal() {
        for ok in [
            "fs.inotify.max_user_instances",
            "fs.inotify.max_user_watches",
            "vm.max_map_count",
            "vm.page-cluster",
            "net.bridge.bridge-nf-call-iptables",
            "net.ipv4.conf.eth0.rp_filter",
            "net.ipv4.ip_local_port_range",
            "a.b.c.d.e.f.g.h",
        ] {
            validate_key(ok).unwrap_or_else(|e| panic!("expected {ok} to be valid: {e}"));
        }
        for bad in [
            "",
            "vm",
            ".vm.max_map_count",
            "vm.max_map_count.",
            "vm..max_map_count",
            "../etc/passwd",
            "fs/inotify/max_user_instances",
            "fs.inotify/max_user_instances",
            "vm.max map_count",
            "vm.max_map_count\0",
            "vm.max_map_count\n",
            "a.b.c.d.e.f.g.h.i",
        ] {
            assert!(validate_key(bad).is_err(), "expected {bad:?} to fail");
        }
        assert!(validate_key(&format!("vm.{}", "a".repeat(MAX_KEY_LEN))).is_err());
    }

    #[test]
    fn value_validation_rejects_empty_outer_space_and_controls() {
        for ok in [
            "8192",
            "1048576",
            "1024 65535",
            "4096 87380 6291456",
            "cubic",
            "8080,8443,9000-9100",
        ] {
            validate_value("k.v", ok)
                .unwrap_or_else(|e| panic!("expected {ok:?} to be valid: {e}"));
        }
        for bad in [
            "", " 8192", "8192 ", "8192\n", "8192\r", "8192\t1", "8192\0", "é",
        ] {
            assert!(
                validate_value("k.v", bad).is_err(),
                "expected {bad:?} to fail"
            );
        }
        assert!(validate_value("k.v", &"1".repeat(MAX_VALUE_LEN + 1)).is_err());
    }

    #[test]
    fn cmdline_round_trips_and_blocks_parameter_injection() {
        let mut map = BTreeMap::new();
        map.insert("fs.inotify.max_user_instances".into(), "8192".into());
        map.insert("net.ipv4.ip_local_port_range".into(), "1024 65535".into());
        map.insert("vm.max_map_count".into(), "262144".into());
        map.insert("kernel.core_pattern".into(), "|/bin/false %p %e".into());
        validate_map(&map).unwrap();

        let encoded = encode_cmdline(&map);
        assert_eq!(encoded.len(), encoded_cmdline_len(&map));
        // Exactly 4 whitespace-separated tokens: no embedded spaces or quotes can leak.
        assert_eq!(encoded.split_whitespace().count(), 4);
        assert!(encoded.contains("kat.sysctl=fs.inotify.max_user_instances=8192"));
        assert!(encoded.contains("kat.sysctl=net.ipv4.ip_local_port_range=1024%2065535"));
        assert!(!encoded.contains('"'));

        let full = format!("console=hvc0 {encoded} quiet");
        let parsed = parse_cmdline(&full);
        assert!(parsed.errors.is_empty(), "{:?}", parsed.errors);
        let back: BTreeMap<String, String> = parsed.entries.into_iter().collect();
        assert_eq!(back, map);
    }

    #[test]
    fn parse_cmdline_handles_duplicates_and_reports_malformed_tokens() {
        let cmdline = concat!(
            "console=hvc0 ",
            "kat.sysctl=vm.max_map_count=262144 ",
            "kat.sysctl=bad ",
            "kat.sysctl=../etc/passwd=1 ",
            "kat.sysctl=vm.swappiness=%ZZ ",
            "kat.sysctl=vm.swappiness=10%0A20 ",
            "kat.sysctl=vm.max_map_count=524288 ",
            "kat.sysctl=fs.inotify.max_user_instances=16384"
        );
        let parsed = parse_cmdline(cmdline);
        assert_eq!(
            parsed.entries,
            vec![
                ("vm.max_map_count".into(), "524288".into()),
                ("fs.inotify.max_user_instances".into(), "16384".into()),
            ]
        );
        assert_eq!(parsed.errors.len(), 4, "{:?}", parsed.errors);
    }

    #[test]
    fn cli_parse_and_format_round_trip() {
        assert!(parse_cli("").unwrap().is_empty());
        assert!(parse_cli("   ").unwrap().is_empty());

        let map = parse_cli(
            "fs.inotify.max_user_instances=8192, vm.max_map_count = 262144, net.ipv4.ip_local_port_range=1024 65535, net.ipv4.ip_local_reserved_ports=8080\\,8443",
        )
        .unwrap();
        assert_eq!(map["fs.inotify.max_user_instances"], "8192");
        assert_eq!(map["vm.max_map_count"], "262144");
        assert_eq!(map["net.ipv4.ip_local_port_range"], "1024 65535");
        assert_eq!(map["net.ipv4.ip_local_reserved_ports"], "8080,8443");

        let formatted = format_cli(&map);
        assert_eq!(parse_cli(&formatted).unwrap(), map);

        // Simple values format cleanly without escapes.
        let simple =
            parse_cli("vm.max_map_count=262144,fs.inotify.max_user_instances=8192").unwrap();
        assert_eq!(
            format_cli(&simple),
            "fs.inotify.max_user_instances=8192,vm.max_map_count=262144"
        );

        for bad in [
            "vm.max_map_count",
            "vm.max_map_count=",
            "=1",
            "vm.max_map_count=1,",
            ",vm.max_map_count=1",
            "vm.max_map_count=1,vm.max_map_count=2",
            "vm.max_map_count=1\\x",
            "vm.max_map_count=1\\",
            "fs/inotify/max_user_instances=8192",
        ] {
            assert!(parse_cli(bad).is_err(), "expected {bad:?} to fail");
        }
    }

    #[test]
    fn enforces_entry_count_and_cmdline_size_caps() {
        let mut too_many = BTreeMap::new();
        for i in 0..=MAX_ENTRIES {
            too_many.insert(format!("vm.k{i}"), "1".into());
        }
        assert!(validate_map(&too_many).is_err());

        let mut too_big = BTreeMap::new();
        for i in 0..16 {
            too_big.insert(format!("vm.key_{i:02}"), "1".repeat(80));
        }
        assert!(encoded_cmdline_len(&too_big) > MAX_CMDLINE_BYTES);
        assert!(validate_map(&too_big).is_err());
    }
}
