mod clap;
mod lex;
mod rust_scope;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, bail};

use clap::{find_clap_doc_lines, is_clap_crate};
use lex::scan_comments;
use rust_scope::{PublicLibScope, compute_public_lib_files, find_public_lib_doc_lines};

const SCAN_DIRS: &[&str] = &["crates", "app", "xtask"];
pub(super) const PUBLIC_LIB_PREFIXES: &[&str] = &[
    "crates/kat-proto/src/",
    "crates/kat-term/src/",
    "crates/kat-vmm/src/",
    "crates/kat-nfs/src/",
];
const PUBLIC_C_HEADERS: &[&str] = &["crates/kat-term/include/kat_term.h"];
pub(super) const CLAP_CRATE_PREFIXES: &[&str] = &["crates/kat-daemon/src/", "xtask/src/"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Lang {
    Rust,
    Swift,
    C,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CommentKind {
    Line,
    OuterDoc,
    InnerDoc,
    Block,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LineCommentHead {
    SingleLineDirective,
    BlockHead,
    Disallowed,
}

#[derive(Debug, Clone)]
pub(super) struct CommentToken {
    pub(super) line: usize,
    pub(super) kind: CommentKind,
    pub(super) text: String,
    pub(super) inline: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    pub path: PathBuf,
    pub line: usize,
    pub message: String,
}

pub fn check(root: &Path) -> anyhow::Result<()> {
    let files = collect_files(root)?;
    let mut sources: HashMap<String, String> = HashMap::with_capacity(files.len());
    for path in &files {
        let rel = path.strip_prefix(root).unwrap_or(path);
        let rel_str = rel.to_string_lossy().replace('\\', "/");
        if lang_for_path(&rel_str).is_none() {
            continue;
        }
        let src = fs::read_to_string(path).with_context(|| format!("read {rel_str}"))?;
        sources.insert(rel_str, src);
    }

    let public_lib_files = compute_public_lib_files(&sources);
    let mut rel_paths: Vec<&String> = sources.keys().collect();
    rel_paths.sort();

    let mut violations = Vec::new();
    for rel_str in rel_paths {
        let Some(lang) = lang_for_path(rel_str) else {
            continue;
        };
        let src = &sources[rel_str];
        let pub_scope = public_lib_files.get(rel_str);
        violations.extend(check_source_with_visibility(rel_str, lang, src, pub_scope));
    }

    if !violations.is_empty() {
        for v in &violations {
            eprintln!("{}:{}: {}", v.path.display(), v.line, v.message);
        }
        bail!(
            "{} comment violation(s) found.\n\
             Delete unnecessary comments and make the code self-documenting.\n\
             Only `// SAFETY: ...`, `// EXTERNAL: ...`, `// HOLD: ...`, license headers, \
             SwiftPM directives, Clap `--help` docstrings, public C API headers, and public library API docs are allowed.",
            violations.len()
        );
    }

    println!(
        "katamaran: comment lint passed ({} first-party files clean)",
        sources.len()
    );
    Ok(())
}

fn lang_for_path(rel: &str) -> Option<Lang> {
    if rel.ends_with(".rs") {
        Some(Lang::Rust)
    } else if rel.ends_with(".swift") {
        Some(Lang::Swift)
    } else if rel.ends_with(".h") || rel.ends_with(".c") {
        Some(Lang::C)
    } else {
        None
    }
}

fn collect_files(root: &Path) -> anyhow::Result<Vec<PathBuf>> {
    if let Some(git_files) = collect_files_via_git(root) {
        return Ok(git_files);
    }
    let mut out = Vec::new();
    for dir in SCAN_DIRS {
        let p = root.join(dir);
        if p.is_dir() {
            walk_dir(&p, &mut out)?;
        }
    }
    out.sort();
    Ok(out)
}

fn collect_files_via_git(root: &Path) -> Option<Vec<PathBuf>> {
    let output = Command::new("git")
        .current_dir(root)
        .args([
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
            "--",
        ])
        .args(SCAN_DIRS)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let mut out = Vec::new();
    for raw in output.stdout.split(|&b| b == 0) {
        if raw.is_empty() {
            continue;
        }
        let rel = String::from_utf8_lossy(raw);
        if lang_for_path(&rel).is_none() {
            continue;
        }
        let full = root.join(rel.as_ref());
        if full.is_file() {
            out.push(full);
        }
    }
    out.sort();
    out.dedup();
    Some(out)
}

fn walk_dir(dir: &Path, out: &mut Vec<PathBuf>) -> anyhow::Result<()> {
    for entry in fs::read_dir(dir).with_context(|| format!("read_dir {}", dir.display()))? {
        let entry = entry?;
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.')
            || matches!(
                name.as_ref(),
                "target" | "node_modules" | "build" | "dist" | "DerivedData"
            )
        {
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

fn is_public_c_header(rel: &str) -> bool {
    PUBLIC_C_HEADERS.contains(&rel)
}

#[cfg(test)]
fn check_source(rel: &str, lang: Lang, src: &str) -> Vec<Violation> {
    let scope = rust_scope::is_public_lib_path_eligible(rel).then_some(PublicLibScope::Full);
    check_source_with_visibility(rel, lang, src, scope.as_ref())
}

fn check_source_with_visibility(
    rel: &str,
    lang: Lang,
    src: &str,
    pub_lib_scope: Option<&PublicLibScope>,
) -> Vec<Violation> {
    let tokens = scan_comments(src, lang);
    let clap_doc_lines = if lang == Lang::Rust && is_clap_crate(rel) {
        find_clap_doc_lines(src)
    } else {
        Vec::new()
    };
    let pub_lib_doc_lines = match (lang, pub_lib_scope) {
        (Lang::Rust, Some(scope)) => find_public_lib_doc_lines(src, scope),
        _ => Vec::new(),
    };
    let header_end_line = leading_header_end_line(src);
    let mut violations = Vec::new();
    let mut active_line_block_end: Option<usize> = None;

    for tok in tokens {
        match tok.kind {
            CommentKind::Block => {
                active_line_block_end = None;
                if !is_public_c_header(rel) {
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
                let is_continuation = active_line_block_end == Some(tok.line.saturating_sub(1))
                    && !starts_with_comment_tag(&tok.text);
                if is_continuation {
                    active_line_block_end = Some(tok.line);
                    continue;
                }
                match classify_line_comment_head(rel, tok.line, header_end_line, &tok.text) {
                    LineCommentHead::BlockHead => {
                        active_line_block_end = Some(tok.line);
                    }
                    LineCommentHead::SingleLineDirective => {
                        active_line_block_end = None;
                    }
                    LineCommentHead::Disallowed => {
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
    }

    violations
}

fn leading_header_end_line(src: &str) -> usize {
    let mut last_header_line = 0usize;
    for (idx, line) in src.lines().enumerate() {
        let lineno = idx + 1;
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with("//") {
            last_header_line = lineno;
        } else {
            break;
        }
    }
    last_header_line
}

fn starts_with_comment_tag(raw: &str) -> bool {
    let body = raw.strip_prefix("//").unwrap_or("").trim();
    ["SAFETY:", "EXTERNAL:", "HOLD:"]
        .iter()
        .any(|prefix| body.starts_with(prefix))
}

fn classify_line_comment_head(
    rel: &str,
    line: usize,
    header_end_line: usize,
    raw: &str,
) -> LineCommentHead {
    let body = raw.strip_prefix("//").unwrap_or("").trim();
    if rel == "app/Package.swift" && line == 1 && body.starts_with("swift-tools-version:") {
        return LineCommentHead::SingleLineDirective;
    }
    for prefix in ["SAFETY:", "EXTERNAL:", "HOLD:"] {
        if let Some(rest) = body.strip_prefix(prefix) {
            return if rest.trim().is_empty() {
                LineCommentHead::Disallowed
            } else {
                LineCommentHead::BlockHead
            };
        }
    }
    if line <= header_end_line && line <= 10 && is_license_or_attribution_header(body) {
        return LineCommentHead::BlockHead;
    }
    LineCommentHead::Disallowed
}

fn is_license_or_attribution_header(body: &str) -> bool {
    if body.starts_with("SPDX-License-Identifier:")
        || body.starts_with("Copyright ")
        || body.starts_with("Licensed under ")
    {
        return true;
    }
    (body.starts_with("Adapted from ")
        || body.starts_with("Ported from ")
        || body.starts_with("Derived from "))
        && (body.contains("Apache-2.0") || body.contains("MIT"))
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
