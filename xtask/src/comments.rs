use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};

const SCAN_DIRS: &[&str] = &["crates", "app/Sources", "app/Tests", "app/Icon", "xtask"];
const SCAN_FILES: &[&str] = &["app/Package.swift"];
const PUBLIC_LIB_PREFIXES: &[&str] = &[
    "crates/kat-proto/src/",
    "crates/kat-term/src/",
    "crates/kat-vmm/src/",
    "crates/kat-nfs/src/",
];
const CLAP_CRATE_PREFIXES: &[&str] = &["crates/kat-daemon/src/", "xtask/src/"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lang {
    Rust,
    Swift,
    CHeader,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommentKind {
    Line,
    OuterDoc,
    InnerDoc,
    Block,
}

#[derive(Debug, Clone)]
struct CommentToken {
    line: usize,
    kind: CommentKind,
    text: String,
    inline: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    pub path: PathBuf,
    pub line: usize,
    pub message: String,
}

pub fn check(root: &Path) -> anyhow::Result<()> {
    let files = collect_files(root)?;
    let mut violations = Vec::new();
    for path in &files {
        let rel = path.strip_prefix(root).unwrap_or(path);
        let rel_str = rel.to_string_lossy().replace('\\', "/");
        let src = fs::read_to_string(path).with_context(|| format!("read {rel_str}"))?;
        let Some(lang) = lang_for_path(&rel_str) else {
            continue;
        };
        violations.extend(check_source(&rel_str, lang, &src));
    }

    if !violations.is_empty() {
        for v in &violations {
            eprintln!("{}:{}: {}", v.path.display(), v.line, v.message);
        }
        bail!(
            "{} comment violation(s) found.\n\
             Delete unnecessary comments and make the code self-documenting.\n\
             Only `// SAFETY: ...`, `// EXTERNAL: ...`, `// HOLD: ...`, license headers, \
             SwiftPM directives, Clap `--help` docstrings, and public library API docs are allowed.",
            violations.len()
        );
    }

    println!(
        "katamaran: comment lint passed ({} first-party files clean)",
        files.len()
    );
    Ok(())
}

fn lang_for_path(rel: &str) -> Option<Lang> {
    if rel.ends_with(".rs") {
        Some(Lang::Rust)
    } else if rel.ends_with(".swift") {
        Some(Lang::Swift)
    } else if rel.ends_with(".h") || rel.ends_with(".c") {
        Some(Lang::CHeader)
    } else {
        None
    }
}

fn collect_files(root: &Path) -> anyhow::Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    for dir in SCAN_DIRS {
        let p = root.join(dir);
        if p.is_dir() {
            walk_dir(&p, &mut out)?;
        }
    }
    for file in SCAN_FILES {
        let p = root.join(file);
        if p.is_file() {
            out.push(p);
        }
    }
    out.sort();
    Ok(out)
}

fn walk_dir(dir: &Path, out: &mut Vec<PathBuf>) -> anyhow::Result<()> {
    for entry in fs::read_dir(dir).with_context(|| format!("read_dir {}", dir.display()))? {
        let entry = entry?;
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') || name == "target" || name == "node_modules" {
            continue;
        }
        let ft = entry.file_type()?;
        if ft.is_dir() {
            walk_dir(&path, out)?;
        } else if ft.is_file() && lang_for_path(&name).is_some() {
            out.push(path);
        }
    }
    Ok(())
}

fn check_source(rel: &str, lang: Lang, src: &str) -> Vec<Violation> {
    let tokens = scan_comments(src, lang);
    let clap_doc_lines = if lang == Lang::Rust && is_clap_crate(rel) {
        find_clap_doc_lines(src)
    } else {
        Vec::new()
    };
    let pub_lib_doc_lines = if lang == Lang::Rust && is_public_lib_file(rel) {
        find_public_lib_doc_lines(src)
    } else {
        Vec::new()
    };
    let mut violations = Vec::new();
    let mut active_line_block_end: Option<usize> = None;

    for tok in tokens {
        match tok.kind {
            CommentKind::Block => {
                active_line_block_end = None;
                if lang != Lang::CHeader {
                    violations.push(Violation {
                        path: PathBuf::from(rel),
                        line: tok.line,
                        message: "block comments (`/* ... */`) are not allowed; delete or use `// EXTERNAL:` / `// SAFETY:`".into(),
                    });
                }
            }
            CommentKind::OuterDoc | CommentKind::InnerDoc => {
                active_line_block_end = None;
                if tok.inline {
                    violations.push(Violation {
                        path: PathBuf::from(rel),
                        line: tok.line,
                        message: "inline comments are not allowed".into(),
                    });
                    continue;
                }
                if pub_lib_doc_lines.binary_search(&tok.line).is_ok() {
                    continue;
                }
                if tok.kind == CommentKind::OuterDoc
                    && clap_doc_lines.binary_search(&tok.line).is_ok()
                {
                    continue;
                }
                violations.push(Violation {
                    path: PathBuf::from(rel),
                    line: tok.line,
                    message: "doc comments are only allowed on public library crate APIs and Clap CLI `--help` items; delete or use `// EXTERNAL:` / `// SAFETY:`".into(),
                });
            }
            CommentKind::Line => {
                if tok.inline {
                    active_line_block_end = None;
                    violations.push(Violation {
                        path: PathBuf::from(rel),
                        line: tok.line,
                        message: "inline comments are not allowed; delete or move an external/safety note onto its own line".into(),
                    });
                    continue;
                }
                if active_line_block_end == Some(tok.line.saturating_sub(1)) {
                    active_line_block_end = Some(tok.line);
                    continue;
                }
                if is_allowed_line_comment_head(rel, tok.line, &tok.text) {
                    active_line_block_end = Some(tok.line);
                } else {
                    active_line_block_end = None;
                    violations.push(Violation {
                        path: PathBuf::from(rel),
                        line: tok.line,
                        message: format!(
                            "untagged comment is not allowed (found `{}`); delete it or tag a genuine external/unsafe invariant with `// EXTERNAL: ...` or `// SAFETY: ...`",
                            truncate_preview(&tok.text)
                        ),
                    });
                }
            }
        }
    }

    violations
}

fn is_public_lib_file(rel: &str) -> bool {
    PUBLIC_LIB_PREFIXES.iter().any(|p| rel.starts_with(p))
        && !rel.ends_with("/tests.rs")
        && !rel.contains("/tests/")
}

fn find_public_lib_doc_lines(src: &str) -> Vec<usize> {
    let lines: Vec<&str> = src.lines().collect();
    let mut allowed = Vec::new();
    let mut brace_depth: i32 = 0;
    let mut test_mod_depth: Option<i32> = None;
    let mut pending_test_mod = false;
    let mut pub_member_container_depth: Option<i32> = None;
    let mut pending_pub_container = false;

    for (idx, line) in lines.iter().enumerate() {
        let lineno = idx + 1;
        let trimmed = line.trim();

        if trimmed.starts_with("#[cfg(test)]") {
            pending_test_mod = true;
        }

        let in_test = test_mod_depth.is_some();
        if !in_test {
            if trimmed.starts_with("//!") {
                allowed.push(lineno);
            } else if trimmed.starts_with("///") && !trimmed.starts_with("////") {
                let inside_pub_enum_or_trait =
                    pub_member_container_depth.is_some_and(|d| brace_depth >= d);
                if inside_pub_enum_or_trait || next_item_is_public(&lines, idx) {
                    allowed.push(lineno);
                }
            }
        }

        if !trimmed.starts_with("//") {
            if !in_test
                && (trimmed.starts_with("pub enum ")
                    || trimmed.starts_with("pub trait ")
                    || trimmed.starts_with("pub unsafe trait "))
            {
                pending_pub_container = true;
            }
            let opens = trimmed.matches('{').count() as i32;
            let closes = trimmed.matches('}').count() as i32;
            if pending_test_mod && opens > 0 {
                test_mod_depth = Some(brace_depth + 1);
                pending_test_mod = false;
            } else if pending_test_mod && trimmed.ends_with(';') {
                pending_test_mod = false;
            }
            if pending_pub_container && opens > 0 {
                pub_member_container_depth = Some(brace_depth + 1);
                pending_pub_container = false;
            } else if pending_pub_container && trimmed.ends_with(';') {
                pending_pub_container = false;
            }
            brace_depth += opens - closes;
            if let Some(d) = test_mod_depth
                && brace_depth < d
            {
                test_mod_depth = None;
            }
            if let Some(d) = pub_member_container_depth
                && brace_depth < d
            {
                pub_member_container_depth = None;
            }
        }
    }

    allowed.sort_unstable();
    allowed.dedup();
    allowed
}

fn next_item_is_public(lines: &[&str], doc_idx: usize) -> bool {
    let mut attr_brackets: i32 = 0;
    for line in &lines[doc_idx + 1..] {
        let t = line.trim();
        if t.is_empty() || t.starts_with("///") || t.starts_with("//") {
            continue;
        }
        if attr_brackets > 0 {
            attr_brackets += t.matches('[').count() as i32;
            attr_brackets -= t.matches(']').count() as i32;
            continue;
        }
        if t.starts_with("#[") {
            attr_brackets = t.matches('[').count() as i32 - t.matches(']').count() as i32;
            continue;
        }
        return t.starts_with("pub ");
    }
    false
}

fn is_clap_crate(rel: &str) -> bool {
    CLAP_CRATE_PREFIXES.iter().any(|p| rel.starts_with(p))
}

fn is_allowed_line_comment_head(rel: &str, line: usize, raw: &str) -> bool {
    let body = raw.strip_prefix("//").unwrap_or("").trim();
    if rel == "app/Package.swift" && line == 1 && body.starts_with("swift-tools-version:") {
        return true;
    }
    for prefix in ["SAFETY:", "EXTERNAL:", "HOLD:"] {
        if let Some(rest) = body.strip_prefix(prefix) {
            return !rest.trim().is_empty();
        }
    }
    line <= 10
        && (body.starts_with("SPDX-License-Identifier:")
            || body.starts_with("Copyright ")
            || body.starts_with("Licensed under ")
            || body.contains("Apache-2.0")
            || body.contains("MIT License"))
}

fn truncate_preview(s: &str) -> String {
    let trimmed = s.trim();
    let mut out = String::new();
    for (i, ch) in trimmed.chars().enumerate() {
        if i >= 60 {
            out.push_str("...");
            break;
        }
        out.push(ch);
    }
    out
}

fn is_clap_derive_line(trimmed: &str) -> bool {
    trimmed.contains("derive(")
        && (trimmed.contains("Parser")
            || trimmed.contains("Subcommand")
            || trimmed.contains("Args")
            || trimmed.contains("ValueEnum"))
}

fn find_clap_doc_lines(src: &str) -> Vec<usize> {
    let lines: Vec<&str> = src.lines().collect();
    let mut allowed = Vec::new();
    let mut in_clap = false;
    let mut brace_depth: i32 = 0;
    let mut pending_clap = false;

    for (idx, line) in lines.iter().enumerate() {
        let lineno = idx + 1;
        let trimmed = line.trim();
        if is_clap_derive_line(trimmed) {
            pending_clap = true;
            let mut back = idx;
            while back > 0 {
                back -= 1;
                let prev = lines[back].trim();
                if prev.starts_with("///") {
                    allowed.push(back + 1);
                } else if prev.starts_with("#[") {
                    continue;
                } else {
                    break;
                }
            }
        }
        if pending_clap {
            if trimmed.starts_with("///") {
                allowed.push(lineno);
            }
            let opens = trimmed.matches('{').count() as i32;
            let closes = trimmed.matches('}').count() as i32;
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
            brace_depth += trimmed.matches('{').count() as i32;
            brace_depth -= trimmed.matches('}').count() as i32;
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

fn scan_comments(src: &str, lang: Lang) -> Vec<CommentToken> {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut line_has_code = false;
    let mut out = Vec::new();

    while i < n {
        let b = bytes[i];
        if b == b'\n' {
            line += 1;
            line_has_code = false;
            i += 1;
            continue;
        }
        if b == b' ' || b == b'\t' || b == b'\r' {
            i += 1;
            continue;
        }

        if lang == Lang::Rust {
            if let Some((next_i, added_lines)) = try_skip_rust_raw_string(bytes, i) {
                line_has_code = true;
                line += added_lines;
                i = next_i;
                continue;
            }
            if b == b'\'' {
                if let Some(next_i) = try_skip_rust_char_literal(bytes, i) {
                    line_has_code = true;
                    i = next_i;
                    continue;
                }
                line_has_code = true;
                i += 1;
                continue;
            }
        }

        if lang == Lang::Swift
            && let Some((next_i, added_lines)) = try_skip_swift_string(bytes, i)
        {
            line_has_code = true;
            line += added_lines;
            i = next_i;
            continue;
        }

        if lang != Lang::Swift && b == b'"' {
            line_has_code = true;
            let (next_i, added_lines) = skip_quoted_string(bytes, i);
            line += added_lines;
            i = next_i;
            continue;
        }

        if lang == Lang::CHeader && b == b'\'' {
            line_has_code = true;
            let (next_i, added_lines) = skip_c_char_literal(bytes, i);
            line += added_lines;
            i = next_i;
            continue;
        }

        if i + 1 < n && b == b'/' && bytes[i + 1] == b'/' {
            let start = i;
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            let raw = &src[start..i];
            let kind = if raw.starts_with("///") && !raw.starts_with("////") {
                CommentKind::OuterDoc
            } else if raw.starts_with("//!") {
                CommentKind::InnerDoc
            } else {
                CommentKind::Line
            };
            out.push(CommentToken {
                line,
                kind,
                text: raw.to_string(),
                inline: line_has_code,
            });
            continue;
        }

        if i + 1 < n && b == b'/' && bytes[i + 1] == b'*' {
            let start = i;
            let start_line = line;
            let nested = lang != Lang::CHeader;
            let mut depth = 1usize;
            i += 2;
            while i < n && depth > 0 {
                if nested && i + 1 < n && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if i + 1 < n && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    if bytes[i] == b'\n' {
                        line += 1;
                    }
                    i += 1;
                }
            }
            out.push(CommentToken {
                line: start_line,
                kind: CommentKind::Block,
                text: src[start..i].to_string(),
                inline: line_has_code,
            });
            continue;
        }

        line_has_code = true;
        i += 1;
    }

    out
}

fn try_skip_rust_raw_string(bytes: &[u8], i: usize) -> Option<(usize, usize)> {
    let n = bytes.len();
    let mut j = if bytes[i] == b'r' {
        i + 1
    } else if (bytes[i] == b'b' || bytes[i] == b'c') && i + 1 < n && bytes[i + 1] == b'r' {
        i + 2
    } else {
        return None;
    };
    if i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_') {
        return None;
    }
    let mut hashes = 0usize;
    while j < n && bytes[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    if j >= n || bytes[j] != b'"' {
        return None;
    }
    j += 1;
    let mut added_lines = 0usize;
    while j < n {
        if bytes[j] == b'\n' {
            added_lines += 1;
            j += 1;
            continue;
        }
        if bytes[j] == b'"' {
            let mut k = 0usize;
            while k < hashes && j + 1 + k < n && bytes[j + 1 + k] == b'#' {
                k += 1;
            }
            if k == hashes {
                return Some((j + 1 + hashes, added_lines));
            }
        }
        j += 1;
    }
    Some((n, added_lines))
}

fn try_skip_rust_char_literal(bytes: &[u8], i: usize) -> Option<usize> {
    let n = bytes.len();
    if i + 1 >= n {
        return None;
    }
    if bytes[i + 1] == b'\\' {
        if i + 2 >= n || bytes[i + 2] == b'\n' {
            return None;
        }
        let mut j = i + 3;
        while j < n && bytes[j] != b'\n' {
            if bytes[j] == b'\'' {
                return Some(j + 1);
            }
            j += 1;
        }
        return None;
    }
    let rest = std::str::from_utf8(&bytes[i + 1..]).ok()?;
    let ch = rest.chars().next()?;
    let end = i + 1 + ch.len_utf8();
    if end < n && bytes[end] == b'\'' {
        Some(end + 1)
    } else {
        None
    }
}

fn skip_quoted_string(bytes: &[u8], mut i: usize) -> (usize, usize) {
    let n = bytes.len();
    let mut added_lines = 0usize;
    i += 1;
    while i < n {
        if bytes[i] == b'\\' && i + 1 < n {
            if bytes[i + 1] == b'\n' {
                added_lines += 1;
            }
            i += 2;
            continue;
        }
        if bytes[i] == b'\n' {
            added_lines += 1;
        }
        if bytes[i] == b'"' {
            return (i + 1, added_lines);
        }
        i += 1;
    }
    (n, added_lines)
}

fn skip_c_char_literal(bytes: &[u8], mut i: usize) -> (usize, usize) {
    let n = bytes.len();
    let mut added_lines = 0usize;
    i += 1;
    while i < n {
        if bytes[i] == b'\\' && i + 1 < n {
            if bytes[i + 1] == b'\n' {
                added_lines += 1;
            }
            i += 2;
            continue;
        }
        if bytes[i] == b'\n' {
            added_lines += 1;
        }
        if bytes[i] == b'\'' {
            return (i + 1, added_lines);
        }
        i += 1;
    }
    (n, added_lines)
}

fn try_skip_swift_string(bytes: &[u8], i: usize) -> Option<(usize, usize)> {
    let n = bytes.len();
    let mut j = i;
    let mut hashes = 0usize;
    while j < n && bytes[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    if j >= n || bytes[j] != b'"' {
        return None;
    }
    let multiline = j + 2 < n && bytes[j + 1] == b'"' && bytes[j + 2] == b'"';
    j += if multiline { 3 } else { 1 };
    let mut added_lines = 0usize;

    while j < n {
        if bytes[j] == b'\\' {
            let mut k = 0usize;
            while k < hashes && j + 1 + k < n && bytes[j + 1 + k] == b'#' {
                k += 1;
            }
            if k == hashes && j + 1 + hashes < n {
                let after = j + 1 + hashes;
                if bytes[after] == b'(' {
                    let (next_j, interp_lines) = skip_swift_interpolation(bytes, after + 1);
                    added_lines += interp_lines;
                    j = next_j;
                    continue;
                }
                if bytes[after] == b'\n' {
                    added_lines += 1;
                }
                j = after + 1;
                continue;
            }
        }
        if bytes[j] == b'\n' {
            added_lines += 1;
            j += 1;
            continue;
        }
        if multiline {
            if j + 2 < n
                && bytes[j] == b'"'
                && bytes[j + 1] == b'"'
                && bytes[j + 2] == b'"'
                && has_n_hashes(bytes, j + 3, hashes)
            {
                return Some((j + 3 + hashes, added_lines));
            }
        } else if bytes[j] == b'"' && has_n_hashes(bytes, j + 1, hashes) {
            return Some((j + 1 + hashes, added_lines));
        }
        j += 1;
    }

    Some((n, added_lines))
}

fn skip_swift_interpolation(bytes: &[u8], mut i: usize) -> (usize, usize) {
    let n = bytes.len();
    let mut depth = 1usize;
    let mut added_lines = 0usize;
    while i < n && depth > 0 {
        if let Some((next_i, str_lines)) = try_skip_swift_string(bytes, i) {
            added_lines += str_lines;
            i = next_i;
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => depth -= 1,
            b'\n' => added_lines += 1,
            _ => {}
        }
        i += 1;
    }
    (i, added_lines)
}

fn has_n_hashes(bytes: &[u8], start: usize, count: usize) -> bool {
    if start + count > bytes.len() {
        return false;
    }
    bytes[start..start + count].iter().all(|&b| b == b'#')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_untagged_inline_block_and_private_doc_comments() {
        let src = r#"
// plain narration
fn foo() {
    let x = 1; // trailing note
    /* block comment */
    let _ = x;
}
/// private doc comment in binary crate
fn bar() {}
"#;
        let v = check_source("crates/kat-daemon/src/foo.rs", Lang::Rust, src);
        assert_eq!(v.len(), 4, "got: {v:#?}");
        assert_eq!(v[0].line, 2);
        assert_eq!(v[1].line, 4);
        assert_eq!(v[2].line, 5);
        assert_eq!(v[3].line, 8);
    }

    #[test]
    fn allows_tagged_blocks_clap_docs_public_lib_docs_and_directives() {
        let daemon = r#"
// EXTERNAL: macOS XNU ignores MSG_DONTWAIT on AF_UNIX SOCK_STREAM.
// Continuation line stays part of the EXTERNAL block.
#[derive(clap::Args)]
struct RunArgs {
    /// Compiled into --help output.
    verbose: bool,
}
// SAFETY: pointer is non-null and initialized.
unsafe fn ok() {}
"#;
        let v = check_source("crates/kat-daemon/src/run.rs", Lang::Rust, daemon);
        assert!(v.is_empty(), "unexpected violations: {v:#?}");

        let lib = "/// Public API doc.\npub fn api() {}\n";
        let v = check_source("crates/kat-proto/src/lib.rs", Lang::Rust, lib);
        assert!(v.is_empty(), "unexpected violations: {v:#?}");

        let pkg = "// swift-tools-version:6.0\nimport PackageDescription\n";
        let v = check_source("app/Package.swift", Lang::Swift, pkg);
        assert!(v.is_empty(), "unexpected violations: {v:#?}");
    }

    #[test]
    fn rejects_empty_tag_stubs() {
        let src = "// EXTERNAL:\n// SAFETY:   \n";
        let v = check_source("crates/kat-init/src/foo.rs", Lang::Rust, src);
        assert_eq!(v.len(), 2, "got: {v:#?}");
    }

    #[test]
    fn rejects_private_docs_in_public_lib_crates() {
        let src = r#"
/// Public API doc.
pub fn api() {}
/// Private helper doc.
fn helper() {}
/// Crate-only doc.
pub(crate) fn internal() {}
pub enum Mode {
    /// Public enum variant doc.
    Fast,
}
#[cfg(test)]
mod tests {
    /// Test helper doc.
    pub fn test_helper() {}
}
"#;
        let v = check_source("crates/kat-proto/src/example.rs", Lang::Rust, src);
        let lines: Vec<usize> = v.iter().map(|x| x.line).collect();
        assert_eq!(lines, vec![4, 6, 14], "got: {v:#?}");

        let tests_file = "/// Doc in tests.rs.\npub fn helper() {}\n";
        let v = check_source(
            "crates/kat-vmm/src/fscache/tests.rs",
            Lang::Rust,
            tests_file,
        );
        assert_eq!(v.len(), 1, "got: {v:#?}");
    }

    #[test]
    fn handles_escaped_quote_and_backslash_char_literals() {
        let multiline =
            "fn f() {\n    let a = '\\'';\n    let b = '\\\\';\n    let c = 1; // note\n}\n";
        let v = check_source("crates/kat-daemon/src/c.rs", Lang::Rust, multiline);
        assert_eq!(v.len(), 1, "got: {v:#?}");
        assert_eq!(v[0].line, 4);

        let same_line_quote = "fn f() { let a = '\\''; // note\n}\n";
        let v = check_source("crates/kat-daemon/src/c.rs", Lang::Rust, same_line_quote);
        assert_eq!(v.len(), 1, "got: {v:#?}");
        assert_eq!(v[0].line, 1);

        let same_line_slash = "fn f() { let b = '\\\\'; // note\n}\n";
        let v = check_source("crates/kat-daemon/src/c.rs", Lang::Rust, same_line_slash);
        assert_eq!(v.len(), 1, "got: {v:#?}");
        assert_eq!(v[0].line, 1);
    }

    #[test]
    fn ignores_comment_tokens_inside_rust_and_swift_strings() {
        let rust = r##"
const A: &str = "https://example.com // not a comment";
const B: &str = r#"/* still not a comment */ // nope"#;
const C: char = '/';
"##;
        let v = check_source("crates/kat-daemon/src/s.rs", Lang::Rust, rust);
        assert!(v.is_empty(), "unexpected violations: {v:#?}");

        let swift = r####"
let url = "\(foo("http://" + sock))"
let raw = #"{"url":"https://github.com/a/b"}"#
let multi = """
// inside multiline string
/* also inside */
"""
"####;
        let v = check_source("app/Sources/KatamaranApp/S.swift", Lang::Swift, swift);
        assert!(v.is_empty(), "unexpected violations: {v:#?}");
    }
}
