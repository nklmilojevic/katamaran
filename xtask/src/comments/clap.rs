use super::CLAP_CRATE_PREFIXES;
use super::lex::{skip_quoted_string, try_skip_rust_char_literal, try_skip_rust_raw_string};
use super::rust_scope::{rust_bracket_delta, rust_line_brace_counts};

pub(super) fn is_clap_crate(rel: &str) -> bool {
    CLAP_CRATE_PREFIXES.iter().any(|p| rel.starts_with(p))
}

fn derive_body_has_clap(derive_body: &str) -> bool {
    derive_body.split(',').any(|entry| {
        let path = entry.trim();
        matches!(
            path,
            "Parser"
                | "Subcommand"
                | "Args"
                | "ValueEnum"
                | "clap::Parser"
                | "clap::Subcommand"
                | "clap::Args"
                | "clap::ValueEnum"
        )
    })
}

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let bytes = s.as_bytes();
    let n = bytes.len();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut depth = 0i32;

    while i < n {
        let b = bytes[i];
        if let Some((next_i, _)) = try_skip_rust_raw_string(bytes, i) {
            i = next_i;
            continue;
        }
        if b == b'\'' {
            if let Some(next_i) = try_skip_rust_char_literal(s, i) {
                i = next_i;
                continue;
            }
            i += 1;
            continue;
        }
        if b == b'"' {
            let (next_i, _) = skip_quoted_string(bytes, i);
            i = next_i;
            continue;
        }
        match b {
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth -= 1,
            b',' if depth == 0 => {
                parts.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    if start <= n {
        parts.push(&s[start..]);
    }
    parts
}

fn attr_has_clap_derive(attr: &str) -> bool {
    let Some(inner) = attr
        .trim()
        .strip_prefix("#[")
        .and_then(|s| s.strip_suffix(']'))
        .map(str::trim)
    else {
        return false;
    };
    if let Some(rest) = inner.strip_prefix("derive(")
        && let Some(body) = rest.strip_suffix(')')
    {
        return derive_body_has_clap(body);
    }
    if let Some(rest) = inner.strip_prefix("cfg_attr(")
        && let Some(body) = rest.strip_suffix(')')
    {
        let args = split_top_level_commas(body);
        return args.iter().skip(1).any(|arg| {
            let trimmed = arg.trim();
            trimmed
                .strip_prefix("derive(")
                .and_then(|d| d.strip_suffix(')'))
                .is_some_and(derive_body_has_clap)
        });
    }
    false
}

pub(super) fn find_clap_doc_lines(src: &str) -> Vec<usize> {
    let lines: Vec<&str> = src.lines().collect();
    let brace_counts = rust_line_brace_counts(src);
    let mut allowed = Vec::new();
    let mut in_clap = false;
    let mut brace_depth: i32 = 0;
    let mut pending_clap = false;
    let mut attr_buf = String::new();
    let mut attr_start_idx: Option<usize> = None;
    let mut attr_brackets: i32 = 0;

    for (idx, line) in lines.iter().enumerate() {
        let lineno = idx + 1;
        let trimmed = line.trim();

        let mut clap_derive_found_at = None;
        if attr_start_idx.is_some() {
            attr_buf.push(' ');
            attr_buf.push_str(trimmed);
            attr_brackets += rust_bracket_delta(trimmed);
            if attr_brackets <= 0 {
                if attr_has_clap_derive(&attr_buf) {
                    clap_derive_found_at = attr_start_idx;
                }
                attr_buf.clear();
                attr_start_idx = None;
                attr_brackets = 0;
            }
        } else if trimmed.starts_with("#[") {
            let delta = rust_bracket_delta(trimmed);
            if delta > 0 {
                attr_buf.clear();
                attr_buf.push_str(trimmed);
                attr_start_idx = Some(idx);
                attr_brackets = delta;
            } else if attr_has_clap_derive(trimmed) {
                clap_derive_found_at = Some(idx);
            }
        }

        if let Some(start_idx) = clap_derive_found_at {
            pending_clap = true;
            let mut back = start_idx;
            let mut back_attr_depth: i32 = 0;
            while back > 0 {
                back -= 1;
                let prev = lines[back].trim();
                if back_attr_depth < 0 {
                    back_attr_depth += rust_bracket_delta(prev);
                    if back_attr_depth >= 0 && !prev.starts_with("#[") {
                        break;
                    }
                    continue;
                }
                if prev.is_empty() {
                    continue;
                }
                if prev.starts_with("///") {
                    allowed.push(back + 1);
                } else if prev.starts_with("#[") {
                    continue;
                } else if prev.ends_with(']') {
                    let delta = rust_bracket_delta(prev);
                    if delta < 0 {
                        back_attr_depth = delta;
                        continue;
                    }
                    break;
                } else {
                    break;
                }
            }
        }

        let (opens, closes) = brace_counts.get(idx).copied().unwrap_or((0, 0));
        if pending_clap {
            if trimmed.starts_with("///") {
                allowed.push(lineno);
            }
            if opens > 0 {
                in_clap = true;
                brace_depth = opens - closes;
                pending_clap = false;
                if brace_depth <= 0 {
                    in_clap = false;
                }
            } else if trimmed.ends_with(';') {
                pending_clap = false;
            }
        } else if in_clap {
            if trimmed.starts_with("///") {
                allowed.push(lineno);
            }
            brace_depth += opens - closes;
            if brace_depth <= 0 {
                in_clap = false;
                brace_depth = 0;
            }
        }
    }

    allowed.sort_unstable();
    allowed.dedup();
    allowed
}
