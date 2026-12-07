use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, bail};

const SCAN_DIRS: &[&str] = &["crates", "app", "xtask"];
const PUBLIC_LIB_PREFIXES: &[&str] = &[
    "crates/kat-proto/src/",
    "crates/kat-term/src/",
    "crates/kat-vmm/src/",
    "crates/kat-nfs/src/",
];
const PUBLIC_C_HEADERS: &[&str] = &["crates/kat-term/include/kat_term.h"];
const CLAP_CRATE_PREFIXES: &[&str] = &["crates/kat-daemon/src/", "xtask/src/"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lang {
    Rust,
    Swift,
    C,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommentKind {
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

#[derive(Debug, Clone, PartialEq, Eq)]
enum PublicLibScope {
    Full,
    ReexportedItems(HashSet<String>),
}

impl PublicLibScope {
    fn merge(&mut self, other: Self) -> bool {
        match (self, other) {
            (Self::Full, _) => false,
            (slot, Self::Full) => {
                *slot = Self::Full;
                true
            }
            (Self::ReexportedItems(cur), Self::ReexportedItems(more)) => {
                let before = cur.len();
                cur.extend(more);
                cur.len() != before
            }
        }
    }
}

fn compute_public_lib_files(sources: &HashMap<String, String>) -> HashMap<String, PublicLibScope> {
    let mut public_files: HashMap<String, PublicLibScope> = HashMap::new();
    let mut queue = Vec::new();
    for prefix in PUBLIC_LIB_PREFIXES {
        let lib = format!("{prefix}lib.rs");
        if sources.contains_key(&lib) {
            public_files.insert(lib.clone(), PublicLibScope::Full);
            queue.push(lib);
        }
    }

    while let Some(rel) = queue.pop() {
        let Some(src) = sources.get(&rel) else {
            continue;
        };
        let parent_dir = submodule_dir_for(&rel);
        let child_mods = find_exported_child_modules(src);
        for (name, scope) in child_mods {
            for candidate in [
                format!("{parent_dir}/{name}.rs"),
                format!("{parent_dir}/{name}/mod.rs"),
            ] {
                if !is_public_lib_path_eligible(&candidate) || !sources.contains_key(&candidate) {
                    continue;
                }
                let changed = match public_files.get_mut(&candidate) {
                    Some(existing) => existing.merge(scope.clone()),
                    None => {
                        public_files.insert(candidate.clone(), scope.clone());
                        true
                    }
                };
                if changed && matches!(public_files.get(&candidate), Some(PublicLibScope::Full)) {
                    queue.push(candidate);
                }
            }
        }
    }

    public_files
}

fn submodule_dir_for(rel: &str) -> String {
    if let Some(dir) = rel.strip_suffix("/lib.rs") {
        dir.to_string()
    } else if let Some(dir) = rel.strip_suffix("/mod.rs") {
        dir.to_string()
    } else if let Some(stem) = rel.strip_suffix(".rs") {
        stem.to_string()
    } else {
        rel.to_string()
    }
}

fn find_exported_child_modules(src: &str) -> Vec<(String, PublicLibScope)> {
    let mut pub_mods = HashSet::new();
    let mut private_mods = HashSet::new();
    let mut reexports: HashMap<String, PublicLibScope> = HashMap::new();

    let lines: Vec<&str> = src.lines().collect();
    let mut idx = 0usize;
    while idx < lines.len() {
        let t = lines[idx].trim();
        if let Some(rest) = t.strip_prefix("pub mod ")
            && let Some(name) = rest.strip_suffix(';').map(str::trim)
            && is_rust_ident(name)
        {
            pub_mods.insert(name.to_string());
        } else if let Some(rest) = t.strip_prefix("mod ")
            && let Some(name) = rest.strip_suffix(';').map(str::trim)
            && is_rust_ident(name)
        {
            private_mods.insert(name.to_string());
        } else if let Some(rest) = t.strip_prefix("pub use ") {
            let mut stmt = rest.to_string();
            while !stmt.contains(';') && idx + 1 < lines.len() {
                idx += 1;
                stmt.push(' ');
                stmt.push_str(lines[idx].trim());
            }
            let stmt = stmt.split(';').next().unwrap_or("").trim();
            let trimmed = stmt.strip_prefix("self::").unwrap_or(stmt);
            if let Some((head, tail)) = trimmed.split_once("::")
                && is_rust_ident(head)
            {
                let scope = parse_reexport_tail(tail.trim());
                match reexports.get_mut(head) {
                    Some(existing) => {
                        existing.merge(scope);
                    }
                    None => {
                        reexports.insert(head.to_string(), scope);
                    }
                }
            }
        }
        idx += 1;
    }

    let mut out = Vec::new();
    for name in pub_mods {
        out.push((name, PublicLibScope::Full));
    }
    for name in private_mods {
        if let Some(scope) = reexports.remove(&name) {
            out.push((name, scope));
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn parse_reexport_tail(tail: &str) -> PublicLibScope {
    if tail == "*" {
        return PublicLibScope::Full;
    }
    let mut names = HashSet::new();
    let inner = tail
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .unwrap_or(tail);
    for raw in inner.split(',') {
        let part = raw.trim();
        if part.is_empty() {
            continue;
        }
        if part == "*" {
            return PublicLibScope::Full;
        }
        let before_as = part.split(" as ").next().unwrap_or(part).trim();
        let ident = before_as.split("::").next().unwrap_or(before_as).trim();
        if is_rust_ident(ident) {
            names.insert(ident.to_string());
        }
    }
    PublicLibScope::ReexportedItems(names)
}

fn is_rust_ident(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

#[cfg(test)]
fn check_source(rel: &str, lang: Lang, src: &str) -> Vec<Violation> {
    let scope = is_public_lib_path_eligible(rel).then_some(PublicLibScope::Full);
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

fn is_public_lib_path_eligible(rel: &str) -> bool {
    PUBLIC_LIB_PREFIXES.iter().any(|p| rel.starts_with(p))
        && !rel.ends_with("/main.rs")
        && !rel.contains("/bin/")
        && !rel.ends_with("/tests.rs")
        && !rel.contains("/tests/")
        && !rel.contains("/examples/")
        && !rel.contains("/benches/")
}

fn rust_line_brace_counts(src: &str) -> Vec<(i32, i32)> {
    let line_count = src.lines().count().max(1);
    let mut counts = vec![(0i32, 0i32); line_count];
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    let mut line_idx = 0usize;

    while i < n {
        let b = bytes[i];
        if b == b'\n' {
            line_idx += 1;
            i += 1;
            continue;
        }
        if let Some((next_i, added_lines)) = try_skip_rust_raw_string(bytes, i) {
            line_idx += added_lines;
            i = next_i;
            continue;
        }
        if b == b'\'' {
            if let Some(next_i) = try_skip_rust_char_literal(src, i) {
                i = next_i;
                continue;
            }
            i += 1;
            continue;
        }
        if b == b'"' {
            let (next_i, added_lines) = skip_quoted_string(bytes, i);
            line_idx += added_lines;
            i = next_i;
            continue;
        }
        if i + 1 < n && b == b'/' && bytes[i + 1] == b'/' {
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if i + 1 < n && b == b'/' && bytes[i + 1] == b'*' {
            let mut depth = 1usize;
            i += 2;
            while i < n && depth > 0 {
                if i + 1 < n && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if i + 1 < n && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    if bytes[i] == b'\n' {
                        line_idx += 1;
                    }
                    i += 1;
                }
            }
            continue;
        }
        if line_idx < counts.len() {
            if b == b'{' {
                counts[line_idx].0 += 1;
            } else if b == b'}' {
                counts[line_idx].1 += 1;
            }
        }
        i += 1;
    }

    counts
}

fn rust_bracket_delta(line: &str) -> i32 {
    let bytes = line.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    let mut delta = 0i32;
    while i < n {
        let b = bytes[i];
        if let Some((next_i, _)) = try_skip_rust_raw_string(bytes, i) {
            i = next_i;
            continue;
        }
        if b == b'\'' {
            if let Some(next_i) = try_skip_rust_char_literal(line, i) {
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
        if i + 1 < n && b == b'/' && bytes[i + 1] == b'/' {
            break;
        }
        if b == b'[' {
            delta += 1;
        } else if b == b']' {
            delta -= 1;
        }
        i += 1;
    }
    delta
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScopeKind {
    TestMod,
    PrivateScope,
    PubMod,
    PubEnum,
    PubTrait,
    PubType,
}

fn find_public_lib_doc_lines(src: &str, scope: &PublicLibScope) -> Vec<usize> {
    let lines: Vec<&str> = src.lines().collect();
    let brace_counts = rust_line_brace_counts(src);
    let mut allowed = Vec::new();
    let mut brace_depth: i32 = 0;
    let mut scopes: Vec<(i32, ScopeKind)> = Vec::new();
    let mut pending_test_mod = false;
    let mut pending_scope: Option<ScopeKind> = None;

    let item_exported = |name: &str| -> bool {
        match scope {
            PublicLibScope::Full => true,
            PublicLibScope::ReexportedItems(set) => set.contains(name),
        }
    };

    for (idx, line) in lines.iter().enumerate() {
        let lineno = idx + 1;
        let trimmed = line.trim();

        if trimmed.starts_with("#[cfg(test)]") {
            pending_test_mod = true;
        }

        let in_hidden = scopes
            .iter()
            .any(|&(_, k)| matches!(k, ScopeKind::TestMod | ScopeKind::PrivateScope));
        if !in_hidden {
            if trimmed.starts_with("//!") {
                let at_module_root = brace_depth == 0
                    || scopes
                        .last()
                        .is_some_and(|&(d, k)| k == ScopeKind::PubMod && brace_depth == d);
                if at_module_root && matches!(scope, PublicLibScope::Full) {
                    allowed.push(lineno);
                }
            } else if trimmed.starts_with("///") && !trimmed.starts_with("////") {
                let in_pub_enum = scopes
                    .last()
                    .is_some_and(|&(d, k)| k == ScopeKind::PubEnum && brace_depth <= d + 1);
                let in_pub_trait_direct = scopes
                    .last()
                    .is_some_and(|&(d, k)| k == ScopeKind::PubTrait && brace_depth == d);
                let in_pub_type_direct = scopes
                    .last()
                    .is_some_and(|&(d, k)| k == ScopeKind::PubType && brace_depth == d);
                let next_pub = next_public_item(&lines, idx);
                let next_ok = match next_pub {
                    Some(PublicItem::Named(ref name)) => {
                        in_pub_type_direct
                            || (brace_depth == 0 && item_exported(name))
                            || (brace_depth > 0 && matches!(scope, PublicLibScope::Full))
                    }
                    Some(PublicItem::Other) => {
                        in_pub_type_direct || matches!(scope, PublicLibScope::Full)
                    }
                    None => false,
                };
                if in_pub_enum || in_pub_trait_direct || next_ok {
                    allowed.push(lineno);
                }
            }
        }

        let (opens, closes) = brace_counts.get(idx).copied().unwrap_or((0, 0));
        if !trimmed.starts_with("//") {
            if !in_hidden && pending_scope.is_none() {
                if let Some(name) = extract_pub_decl_name(trimmed, "pub enum ") {
                    pending_scope = Some(if item_exported(name) {
                        ScopeKind::PubEnum
                    } else {
                        ScopeKind::PrivateScope
                    });
                } else if let Some(name) = extract_pub_decl_name(trimmed, "pub trait ")
                    .or_else(|| extract_pub_decl_name(trimmed, "pub unsafe trait "))
                {
                    pending_scope = Some(if item_exported(name) {
                        ScopeKind::PubTrait
                    } else {
                        ScopeKind::PrivateScope
                    });
                } else if let Some(name) = extract_pub_decl_name(trimmed, "pub struct ") {
                    pending_scope = Some(if item_exported(name) {
                        ScopeKind::PubType
                    } else {
                        ScopeKind::PrivateScope
                    });
                } else if let Some(name) = extract_impl_target_name(trimmed) {
                    pending_scope = Some(if item_exported(name) {
                        ScopeKind::PubType
                    } else {
                        ScopeKind::PrivateScope
                    });
                } else if let Some(name) = extract_pub_decl_name(trimmed, "pub mod ") {
                    pending_scope = Some(if item_exported(name) {
                        ScopeKind::PubMod
                    } else {
                        ScopeKind::PrivateScope
                    });
                } else if trimmed.starts_with("mod ")
                    || trimmed.starts_with("pub(crate) mod ")
                    || trimmed.starts_with("pub(super) mod ")
                    || is_fn_item_head(trimmed)
                {
                    pending_scope = Some(ScopeKind::PrivateScope);
                }
            }
            if opens > 0 {
                if pending_test_mod {
                    scopes.push((brace_depth + 1, ScopeKind::TestMod));
                    pending_test_mod = false;
                    pending_scope = None;
                } else if let Some(kind) = pending_scope.take() {
                    scopes.push((brace_depth + 1, kind));
                }
            } else if trimmed.ends_with(';') {
                pending_test_mod = false;
                pending_scope = None;
            }
            brace_depth += opens - closes;
            while scopes.last().is_some_and(|&(d, _)| brace_depth < d) {
                scopes.pop();
            }
        }
    }

    allowed.sort_unstable();
    allowed.dedup();
    allowed
}

fn extract_pub_decl_name<'a>(trimmed: &'a str, prefix: &str) -> Option<&'a str> {
    let rest = trimmed.strip_prefix(prefix)?;
    take_leading_ident(rest)
}

fn extract_impl_target_name(trimmed: &str) -> Option<&str> {
    let rest = trimmed
        .strip_prefix("impl ")
        .or_else(|| trimmed.strip_prefix("impl<"))
        .or_else(|| trimmed.strip_prefix("unsafe impl "))?;
    let mut s = rest;
    if trimmed.starts_with("impl<") {
        let mut angle = 1i32;
        let mut end = None;
        for (idx, b) in s.bytes().enumerate() {
            if b == b'<' {
                angle += 1;
            } else if b == b'>' {
                angle -= 1;
                if angle == 0 {
                    end = Some(idx + 1);
                    break;
                }
            }
        }
        s = s.get(end?..)?.trim_start();
    }
    if let Some((_, rhs)) = s.split_once(" for ") {
        s = rhs.trim_start();
    }
    take_leading_ident(s)
}

fn take_leading_ident(s: &str) -> Option<&str> {
    let len = s
        .bytes()
        .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_')
        .count();
    if len > 0 { Some(&s[..len]) } else { None }
}

enum PublicItem {
    Named(String),
    Other,
}

fn next_public_item(lines: &[&str], doc_idx: usize) -> Option<PublicItem> {
    let mut attr_brackets: i32 = 0;
    let mut is_cfg_test = false;
    for line in &lines[doc_idx + 1..] {
        let t = line.trim();
        if t.is_empty() || t.starts_with("///") || t.starts_with("//") {
            continue;
        }
        if attr_brackets > 0 {
            if t.contains("cfg(test)") {
                is_cfg_test = true;
            }
            attr_brackets += rust_bracket_delta(t);
            continue;
        }
        if t.starts_with("#[") {
            if t.contains("cfg(test)") {
                is_cfg_test = true;
            }
            attr_brackets = rust_bracket_delta(t);
            continue;
        }
        if is_cfg_test || !t.starts_with("pub ") {
            return None;
        }
        let mut rest = t.strip_prefix("pub ").unwrap_or("");
        loop {
            if let Some(next) = rest
                .strip_prefix("default ")
                .or_else(|| rest.strip_prefix("async "))
                .or_else(|| rest.strip_prefix("unsafe "))
            {
                rest = next;
                continue;
            }
            if let Some(after_const) = rest.strip_prefix("const ")
                && (after_const.starts_with("fn ")
                    || after_const.starts_with("unsafe ")
                    || after_const.starts_with("extern "))
            {
                rest = after_const;
                continue;
            }
            break;
        }
        if let Some(after_extern) = rest.strip_prefix("extern ")
            && let Some(idx) = after_extern.find("fn ")
        {
            rest = &after_extern[idx..];
        }
        for item_kw in [
            "fn ", "struct ", "enum ", "trait ", "type ", "const ", "static ", "mod ",
        ] {
            if let Some(after) = rest.strip_prefix(item_kw)
                && let Some(ident) = take_leading_ident(after)
            {
                return Some(PublicItem::Named(ident.to_string()));
            }
        }
        return Some(PublicItem::Other);
    }
    None
}

fn is_fn_item_head(trimmed: &str) -> bool {
    let mut rest = trimmed;
    for prefix in [
        "pub(crate) ",
        "pub(super) ",
        "pub ",
        "default ",
        "const ",
        "async ",
        "unsafe ",
    ] {
        if let Some(next) = rest.strip_prefix(prefix) {
            rest = next;
        }
    }
    if let Some(after_extern) = rest.strip_prefix("extern ")
        && let Some(idx) = after_extern.find("fn ")
    {
        rest = &after_extern[idx..];
    }
    rest.starts_with("fn ")
}

fn is_clap_crate(rel: &str) -> bool {
    CLAP_CRATE_PREFIXES.iter().any(|p| rel.starts_with(p))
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

fn attr_has_clap_derive(attr: &str) -> bool {
    let Some(inner) = attr
        .trim()
        .strip_prefix("#[")
        .and_then(|s| s.strip_suffix(']'))
        .map(str::trim)
    else {
        return false;
    };
    let derive_body = if let Some(rest) = inner.strip_prefix("derive(") {
        rest.strip_suffix(')')
    } else if let Some(rest) = inner.strip_prefix("cfg_attr(")
        && let Some(body) = rest.strip_suffix(')')
    {
        body.split_once("derive(")
            .and_then(|(_, after)| after.split_once(')').map(|(d, _)| d))
    } else {
        None
    };
    let Some(derive_body) = derive_body else {
        return false;
    };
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

fn find_clap_doc_lines(src: &str) -> Vec<usize> {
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
                    continue;
                }
                if prev.is_empty() {
                    continue;
                }
                if prev.starts_with("///") {
                    allowed.push(back + 1);
                } else if prev.starts_with("#[") {
                    continue;
                } else {
                    let delta = rust_bracket_delta(prev);
                    if delta < 0 {
                        back_attr_depth = delta;
                        continue;
                    }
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

fn c_splice_advance(bytes: &[u8], mut i: usize) -> (usize, usize) {
    let n = bytes.len();
    let mut added_lines = 0usize;
    while i + 1 < n && bytes[i] == b'\\' {
        if bytes[i + 1] == b'\n' {
            i += 2;
            added_lines += 1;
        } else if bytes[i + 1] == b'\r' && i + 2 < n && bytes[i + 2] == b'\n' {
            i += 3;
            added_lines += 1;
        } else {
            break;
        }
    }
    (i, added_lines)
}

fn scan_comments(src: &str, lang: Lang) -> Vec<CommentToken> {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut line_has_code = false;
    let mut prev_non_ws: Option<u8> = None;
    let mut prev_word = String::new();
    let mut out = Vec::new();

    while i < n {
        let b = bytes[i];
        if b == b'\n' {
            line += 1;
            line_has_code = false;
            prev_non_ws = None;
            prev_word.clear();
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
                prev_non_ws = Some(b'"');
                prev_word.clear();
                i = next_i;
                continue;
            }
            if b == b'\'' {
                if let Some(next_i) = try_skip_rust_char_literal(src, i) {
                    line_has_code = true;
                    prev_non_ws = Some(b'\'');
                    prev_word.clear();
                    i = next_i;
                    continue;
                }
                line_has_code = true;
                prev_non_ws = Some(b'\'');
                prev_word.clear();
                i += 1;
                continue;
            }
        }

        if lang == Lang::Swift {
            if let Some((next_i, new_line)) = try_skip_swift_extended_regex(bytes, i, line) {
                line_has_code = true;
                line = new_line;
                prev_non_ws = Some(b'#');
                prev_word.clear();
                i = next_i;
                continue;
            }
            if let Some((next_i, new_line)) = try_skip_swift_string(src, i, line, &mut out) {
                line_has_code = true;
                line = new_line;
                prev_non_ws = Some(b'"');
                prev_word.clear();
                i = next_i;
                continue;
            }
            if b == b'/'
                && let Some(next_i) = try_skip_swift_bare_regex(bytes, i, prev_non_ws, &prev_word)
            {
                line_has_code = true;
                prev_non_ws = Some(b'/');
                prev_word.clear();
                i = next_i;
                continue;
            }
        }

        if lang != Lang::Swift && b == b'"' {
            line_has_code = true;
            let (next_i, added_lines) = skip_quoted_string(bytes, i);
            line += added_lines;
            prev_non_ws = Some(b'"');
            prev_word.clear();
            i = next_i;
            continue;
        }

        if lang == Lang::C && b == b'\'' {
            line_has_code = true;
            let (next_i, added_lines) = skip_c_char_literal(bytes, i);
            line += added_lines;
            prev_non_ws = Some(b'\'');
            prev_word.clear();
            i = next_i;
            continue;
        }

        if lang == Lang::C && b == b'/' {
            let (after_slash, splice_lines) = c_splice_advance(bytes, i + 1);
            if after_slash < n && bytes[after_slash] == b'/' {
                let start = i;
                let start_line = line;
                line += splice_lines;
                i = after_slash + 1;
                while i < n {
                    let (spliced_i, more_lines) = c_splice_advance(bytes, i);
                    if more_lines > 0 {
                        line += more_lines;
                        i = spliced_i;
                        continue;
                    }
                    if bytes[i] == b'\n' {
                        break;
                    }
                    i += 1;
                }
                let logical = unsplice_c_lines(&src[start..i]);
                push_line_comment(&logical, start_line, line_has_code, &mut out);
                continue;
            }
            if after_slash < n && bytes[after_slash] == b'*' {
                let (next_i, new_line) = consume_c_block_comment(
                    src,
                    i,
                    after_slash + 1,
                    line,
                    line + splice_lines,
                    line_has_code,
                    &mut out,
                );
                line = new_line;
                i = next_i;
                continue;
            }
        }

        if i + 1 < n && b == b'/' && bytes[i + 1] == b'/' {
            let start = i;
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            push_line_comment(&src[start..i], line, line_has_code, &mut out);
            continue;
        }

        if i + 1 < n && b == b'/' && bytes[i + 1] == b'*' {
            let (next_i, new_line) =
                consume_block_comment(src, i, line, lang != Lang::C, line_has_code, &mut out);
            line = new_line;
            i = next_i;
            continue;
        }

        line_has_code = true;
        prev_non_ws = Some(b);
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            prev_word.clear();
            prev_word.push_str(&src[start..i]);
            prev_non_ws = Some(bytes[i - 1]);
            continue;
        }
        prev_word.clear();
        i += 1;
    }

    out
}

fn unsplice_c_lines(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let bytes = raw.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    while i < n {
        let (next_i, lines) = c_splice_advance(bytes, i);
        if lines > 0 {
            i = next_i;
            continue;
        }
        let ch = raw[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn push_line_comment(raw: &str, line: usize, inline: bool, out: &mut Vec<CommentToken>) {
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
        inline,
    });
}

fn consume_c_block_comment(
    src: &str,
    start: usize,
    mut i: usize,
    start_line: usize,
    mut line: usize,
    inline: bool,
    out: &mut Vec<CommentToken>,
) -> (usize, usize) {
    let bytes = src.as_bytes();
    let n = bytes.len();
    while i < n {
        if bytes[i] == b'*' {
            let (after_star, splice_lines) = c_splice_advance(bytes, i + 1);
            if after_star < n && bytes[after_star] == b'/' {
                line += splice_lines;
                i = after_star + 1;
                break;
            }
        }
        if bytes[i] == b'\n' {
            line += 1;
        }
        i += 1;
    }
    out.push(CommentToken {
        line: start_line,
        kind: CommentKind::Block,
        text: src[start..i].to_string(),
        inline,
    });
    (i, line)
}

fn consume_block_comment(
    src: &str,
    start: usize,
    start_line: usize,
    nested: bool,
    inline: bool,
    out: &mut Vec<CommentToken>,
) -> (usize, usize) {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut i = start + 2;
    let mut line = start_line;
    let mut depth = 1usize;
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
        inline,
    });
    (i, line)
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

fn try_skip_rust_char_literal(src: &str, i: usize) -> Option<usize> {
    let bytes = src.as_bytes();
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
    let ch = src[i + 1..].chars().next()?;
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

fn try_skip_swift_bare_regex(
    bytes: &[u8],
    i: usize,
    prev_non_ws: Option<u8>,
    prev_word: &str,
) -> Option<usize> {
    let n = bytes.len();
    if i + 1 >= n || bytes[i] != b'/' {
        return None;
    }
    let next = bytes[i + 1];
    if matches!(
        next,
        b'/' | b'*' | b' ' | b'\t' | b'\r' | b'\n' | b')' | b',' | b';' | b']' | b'}'
    ) {
        return None;
    }
    let after_keyword = matches!(
        prev_word,
        "return" | "throw" | "case" | "in" | "where" | "try" | "await" | "yield" | "do"
    );
    let can_start_regex = after_keyword
        || match prev_non_ws {
            None => true,
            Some(b) => matches!(
                b,
                b'=' | b'(' | b',' | b':' | b'[' | b'{' | b'?' | b'!' | b'~' | b';' | b'&' | b'|'
            ),
        };
    if !can_start_regex {
        return None;
    }
    let mut j = i + 1;
    while j < n {
        let b = bytes[j];
        if b == b'\n' || b == b'\r' {
            return None;
        }
        if b == b'\\' && j + 1 < n && bytes[j + 1] != b'\n' {
            j += 2;
            continue;
        }
        if b == b'/' {
            return Some(j + 1);
        }
        j += 1;
    }
    None
}

fn try_skip_swift_extended_regex(
    bytes: &[u8],
    i: usize,
    mut line: usize,
) -> Option<(usize, usize)> {
    let n = bytes.len();
    let mut j = i;
    let mut hashes = 0usize;
    while j < n && bytes[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    if hashes == 0 || j >= n || bytes[j] != b'/' {
        return None;
    }
    j += 1;
    while j < n {
        if bytes[j] == b'\\' && j + 1 < n {
            if bytes[j + 1] == b'\n' {
                line += 1;
            }
            j += 2;
            continue;
        }
        if bytes[j] == b'\n' {
            line += 1;
            j += 1;
            continue;
        }
        if bytes[j] == b'/' && has_n_hashes(bytes, j + 1, hashes) {
            return Some((j + 1 + hashes, line));
        }
        j += 1;
    }
    Some((n, line))
}

fn try_skip_swift_string(
    src: &str,
    i: usize,
    mut line: usize,
    out: &mut Vec<CommentToken>,
) -> Option<(usize, usize)> {
    let bytes = src.as_bytes();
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

    while j < n {
        if bytes[j] == b'\\' {
            let mut k = 0usize;
            while k < hashes && j + 1 + k < n && bytes[j + 1 + k] == b'#' {
                k += 1;
            }
            if k == hashes && j + 1 + hashes < n {
                let after = j + 1 + hashes;
                if bytes[after] == b'(' {
                    let (next_j, next_line) = scan_swift_interpolation(src, after + 1, line, out);
                    line = next_line;
                    j = next_j;
                    continue;
                }
                if bytes[after] == b'\n' {
                    line += 1;
                }
                j = after + 1;
                continue;
            }
        }
        if bytes[j] == b'\n' {
            line += 1;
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
                return Some((j + 3 + hashes, line));
            }
        } else if bytes[j] == b'"' && has_n_hashes(bytes, j + 1, hashes) {
            return Some((j + 1 + hashes, line));
        }
        j += 1;
    }

    Some((n, line))
}

fn scan_swift_interpolation(
    src: &str,
    mut i: usize,
    mut line: usize,
    out: &mut Vec<CommentToken>,
) -> (usize, usize) {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut depth = 1usize;
    let mut line_has_code = true;
    let mut prev_non_ws: Option<u8> = Some(b'(');
    let mut prev_word = String::new();
    while i < n && depth > 0 {
        if let Some((next_i, next_line)) = try_skip_swift_extended_regex(bytes, i, line) {
            line_has_code = true;
            line = next_line;
            prev_non_ws = Some(b'#');
            prev_word.clear();
            i = next_i;
            continue;
        }
        if let Some((next_i, next_line)) = try_skip_swift_string(src, i, line, out) {
            line_has_code = true;
            line = next_line;
            prev_non_ws = Some(b'"');
            prev_word.clear();
            i = next_i;
            continue;
        }
        if bytes[i] == b'/'
            && let Some(next_i) = try_skip_swift_bare_regex(bytes, i, prev_non_ws, &prev_word)
        {
            line_has_code = true;
            prev_non_ws = Some(b'/');
            prev_word.clear();
            i = next_i;
            continue;
        }
        if i + 1 < n && bytes[i] == b'/' && bytes[i + 1] == b'/' {
            let start = i;
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            push_line_comment(&src[start..i], line, line_has_code, out);
            continue;
        }
        if i + 1 < n && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            let (next_i, next_line) = consume_block_comment(src, i, line, true, line_has_code, out);
            line = next_line;
            i = next_i;
            continue;
        }
        match bytes[i] {
            b'(' => {
                depth += 1;
                line_has_code = true;
                prev_non_ws = Some(b'(');
                prev_word.clear();
            }
            b')' => {
                depth -= 1;
                line_has_code = true;
                prev_non_ws = Some(b')');
                prev_word.clear();
            }
            b'\n' => {
                line += 1;
                line_has_code = false;
                prev_non_ws = None;
                prev_word.clear();
            }
            b' ' | b'\t' | b'\r' => {}
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                line_has_code = true;
                prev_word.clear();
                prev_word.push_str(&src[start..i]);
                prev_non_ws = Some(bytes[i - 1]);
                continue;
            }
            b => {
                line_has_code = true;
                prev_non_ws = Some(b);
                prev_word.clear();
            }
        }
        i += 1;
    }
    (i, line)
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
    fn rejects_empty_tag_stubs_even_after_allowed_comment_and_directive() {
        let src = "// EXTERNAL:\n// SAFETY:   \n";
        let v = check_source("crates/kat-init/src/foo.rs", Lang::Rust, src);
        assert_eq!(v.len(), 2, "got: {v:#?}");

        let chained = "// EXTERNAL: real rule.\n// SAFETY:\n";
        let v = check_source("crates/kat-init/src/foo.rs", Lang::Rust, chained);
        assert_eq!(v.len(), 1, "got: {v:#?}");
        assert_eq!(v[0].line, 2);

        let after_directive = "// swift-tools-version:6.0\n// stray comment\n";
        let v = check_source("app/Package.swift", Lang::Swift, after_directive);
        assert_eq!(v.len(), 1, "got: {v:#?}");
        assert_eq!(v[0].line, 2);
    }

    #[test]
    fn requires_real_top_of_file_license_header() {
        let ok = "// Adapted from Thurm (https://github.com/nklmilojevic/thurm), Apache-2.0.\nimport Foundation\n";
        assert!(check_source("app/Sources/KatamaranApp/A.swift", Lang::Swift, ok).is_empty());

        let fake_after_code = "import Foundation\n// TODO: check Apache-2.0 stuff\n";
        let v = check_source(
            "app/Sources/KatamaranApp/A.swift",
            Lang::Swift,
            fake_after_code,
        );
        assert_eq!(v.len(), 1, "got: {v:#?}");

        let fake_top_todo = "// TODO: fix Apache-2.0 license\nimport Foundation\n";
        let v = check_source(
            "app/Sources/KatamaranApp/A.swift",
            Lang::Swift,
            fake_top_todo,
        );
        assert_eq!(v.len(), 1, "got: {v:#?}");
    }

    #[test]
    fn rejects_ordinary_c_block_comments_and_handles_c_line_splicing() {
        let src = "/* ordinary comment */\nint x = 0;\n";
        let v = check_source("crates/kat-term/src/helper.c", Lang::C, src);
        assert_eq!(v.len(), 1, "got: {v:#?}");

        let v = check_source("crates/kat-term/include/kat_term.h", Lang::C, src);
        assert!(v.is_empty(), "unexpected violations: {v:#?}");

        let spliced = "/\\\n/ spliced comment\nint y = 1;\n";
        let v = check_source("crates/kat-term/src/helper.c", Lang::C, spliced);
        assert_eq!(v.len(), 1, "got: {v:#?}");
        assert_eq!(v[0].line, 1);

        let spliced_block = "/\\\n* spliced block *\\\n/\nint z = 2;\n";
        let v = check_source("crates/kat-term/src/helper.c", Lang::C, spliced_block);
        assert_eq!(v.len(), 1, "got: {v:#?}");
        assert_eq!(v[0].line, 1);
    }

    #[test]
    fn checks_cross_file_module_visibility_for_public_lib_crates() {
        let mut sources = HashMap::new();
        sources.insert(
            "crates/kat-vmm/src/lib.rs".into(),
            "pub mod public_mod;\nmod private_mod;\nmod reexported_mod;\npub use reexported_mod::Item;\n".into(),
        );
        sources.insert(
            "crates/kat-vmm/src/public_mod.rs".into(),
            "pub fn a() {}\n".into(),
        );
        sources.insert(
            "crates/kat-vmm/src/private_mod.rs".into(),
            "/// hidden\npub fn b() {}\n".into(),
        );
        sources.insert(
            "crates/kat-vmm/src/reexported_mod.rs".into(),
            "/// reexported\npub struct Item;\n".into(),
        );

        let pub_files = compute_public_lib_files(&sources);
        assert_eq!(
            pub_files.get("crates/kat-vmm/src/lib.rs"),
            Some(&PublicLibScope::Full)
        );
        assert_eq!(
            pub_files.get("crates/kat-vmm/src/public_mod.rs"),
            Some(&PublicLibScope::Full)
        );
        assert_eq!(
            pub_files.get("crates/kat-vmm/src/reexported_mod.rs"),
            Some(&PublicLibScope::ReexportedItems(HashSet::from([
                "Item".to_string()
            ])))
        );
        assert!(!pub_files.contains_key("crates/kat-vmm/src/private_mod.rs"));
    }

    #[test]
    fn rejects_private_and_binary_docs_in_public_lib_crates() {
        let src = r#"
/// Public API doc.
pub fn api() {
    let s = "{";
    /// Doc inside function body.
    pub fn nested() {}
}
/// Private helper doc.
fn helper() {}
/// Crate-only doc.
pub(crate) fn internal() {}
pub enum Mode {
    /// Public enum variant doc.
    Fast {
        /// Variant field doc.
        flag: bool,
    },
}
pub trait Runner {
    /// Trait item doc.
    fn run(&self) {
        /// Doc inside default trait method body.
        pub fn inner() {}
    }
}
mod private_mod {
    //! Inner doc in private module.
    /// Doc in private module.
    pub fn hidden() {}
}
#[cfg(test)]
mod tests {
    /// Test helper doc.
    pub fn test_helper() {}
}
"#;
        let v = check_source("crates/kat-proto/src/example.rs", Lang::Rust, src);
        let lines: Vec<usize> = v.iter().map(|x| x.line).collect();
        assert_eq!(lines, vec![5, 8, 10, 22, 27, 28, 33], "got: {v:#?}");

        let bin_file = "/// Binary target doc.\npub fn main() {}\n";
        let v = check_source(
            "crates/kat-vmm/src/bin/katamaran-vm.rs",
            Lang::Rust,
            bin_file,
        );
        assert_eq!(v.len(), 1, "got: {v:#?}");

        let tests_file = "/// Doc in tests.rs.\npub fn helper() {}\n";
        let v = check_source(
            "crates/kat-vmm/src/fscache/tests.rs",
            Lang::Rust,
            tests_file,
        );
        assert_eq!(v.len(), 1, "got: {v:#?}");
    }

    #[test]
    fn recognizes_exact_clap_derives_and_ignores_brackets_in_attr_strings() {
        let src = r#"
/// Top-level CLI description.
#[derive(
    Debug,
    clap::Parser,
)]
struct Cli {
    /// Uses brackets and brace in attr strings.
    #[arg(value_name = "[HOST:]PORT", default_value = "}")]
    fmt: String,
    /// Second flag after bracketed string.
    flag: bool,
}
#[derive(MyParser)]
struct NotClap {
    /// Should be rejected because MyParser is not clap::Parser.
    x: u32,
}
"#;
        let v = check_source("crates/kat-daemon/src/cli.rs", Lang::Rust, src);
        assert_eq!(v.len(), 1, "got: {v:#?}");
        assert_eq!(v[0].line, 16);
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
    fn handles_swift_bare_and_extended_regexes_and_interpolations() {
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
let rx1 = #/https://example\.com\/#still-regex/*not a comment*/#
let rx2 = /https:\/\/example\.com\/\*not-a-comment\*\//
let multi = """
// inside multiline string
/* also inside */
"""
"####;
        let v = check_source("app/Sources/KatamaranApp/S.swift", Lang::Swift, swift);
        assert!(v.is_empty(), "unexpected violations: {v:#?}");

        let swift_interp_comment = "let s = \"\\(1 /* hidden comment */ + 2)\"\n";
        let v = check_source(
            "app/Sources/KatamaranApp/S.swift",
            Lang::Swift,
            swift_interp_comment,
        );
        assert_eq!(v.len(), 1, "got: {v:#?}");
        assert_eq!(v[0].line, 1);

        let swift_return_rx = "func f() -> Any { return /https:\\/\\/a\\/\\/b/ }\n";
        assert!(
            check_source(
                "app/Sources/KatamaranApp/S.swift",
                Lang::Swift,
                swift_return_rx
            )
            .is_empty()
        );

        let swift_slash_op = "let f: (Int, Int) -> Int = (/) // trailing comment\n";
        let v = check_source(
            "app/Sources/KatamaranApp/S.swift",
            Lang::Swift,
            swift_slash_op,
        );
        assert_eq!(v.len(), 1, "got: {v:#?}");
        assert_eq!(v[0].line, 1);
    }

    #[test]
    fn enforces_reexported_item_scope_cfg_test_attrs_clap_attrs_and_spliced_c_tags() {
        let mut sources = HashMap::new();
        sources.insert(
            "crates/kat-vmm/src/lib.rs".into(),
            "mod inner;\npub use inner::{Exported, LIMIT, make_limit};\n".into(),
        );
        let inner_src = r#"//! Private module doc should fail.
/// Exported struct doc is allowed.
pub struct Exported;
/// Exported const doc is allowed.
pub const LIMIT: usize = 1;
/// Exported const fn doc is allowed.
pub const fn make_limit() -> usize { 1 }
/// Non-exported pub struct doc should fail.
pub struct InternalOnly;
/// Test-only pub fn doc should fail.
#[cfg(test)]
pub fn test_only() {}
"#;
        sources.insert("crates/kat-vmm/src/inner.rs".into(), inner_src.into());
        let pub_files = compute_public_lib_files(&sources);
        let v = check_source_with_visibility(
            "crates/kat-vmm/src/inner.rs",
            Lang::Rust,
            inner_src,
            pub_files.get("crates/kat-vmm/src/inner.rs"),
        );
        let lines: Vec<usize> = v.iter().map(|x| x.line).collect();
        assert_eq!(lines, vec![1, 8, 10], "got: {v:#?}");

        let clap_src = r#"
/// Top-level doc across preceding multiline attribute.
#[command(
    name = "kat",
    about = "demo"
)]
#[derive(clap::Parser)]
struct Cli {
    /// Flag doc.
    flag: bool,
}
#[doc = "derive(Parser)"]
struct FakeDerive {
    /// Must be rejected.
    x: u32,
}
"#;
        let v = check_source("crates/kat-daemon/src/cli.rs", Lang::Rust, clap_src);
        let lines: Vec<usize> = v.iter().map(|x| x.line).collect();
        assert_eq!(lines, vec![14], "got: {v:#?}");

        let spliced_c = "/\\\n/ SAFETY: spliced safety note\nint a = 1;\n";
        assert!(check_source("crates/kat-term/src/helper.c", Lang::C, spliced_c).is_empty());
    }
}
