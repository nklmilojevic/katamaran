use std::collections::{HashMap, HashSet};

use super::PUBLIC_LIB_PREFIXES;
use super::lex::{skip_quoted_string, try_skip_rust_char_literal, try_skip_rust_raw_string};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PublicLibScope {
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

    fn intersect_wanted(&self, wanted: &HashSet<String>) -> Option<Self> {
        match self {
            Self::Full => (!wanted.is_empty()).then(|| Self::ReexportedItems(wanted.clone())),
            Self::ReexportedItems(items) => {
                let shared: HashSet<String> = items.intersection(wanted).cloned().collect();
                (!shared.is_empty()).then_some(Self::ReexportedItems(shared))
            }
        }
    }
}

struct ChildExport {
    name: String,
    scope: PublicLibScope,
    is_reexport: bool,
}

pub(super) fn compute_public_lib_files(
    sources: &HashMap<String, String>,
) -> HashMap<String, PublicLibScope> {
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
        let Some(parent_scope) = public_files.get(&rel).cloned() else {
            continue;
        };
        let parent_dir = submodule_dir_for(&rel);
        let child_mods = find_exported_child_modules(src);
        for child in child_mods {
            let propagated = match &parent_scope {
                PublicLibScope::Full => Some(child.scope),
                PublicLibScope::ReexportedItems(wanted) => {
                    if wanted.contains(&child.name) {
                        Some(child.scope)
                    } else if child.is_reexport {
                        child.scope.intersect_wanted(wanted)
                    } else {
                        None
                    }
                }
            };
            let Some(propagated) = propagated else {
                continue;
            };
            for candidate in [
                format!("{parent_dir}/{}.rs", child.name),
                format!("{parent_dir}/{}/mod.rs", child.name),
            ] {
                if !is_public_lib_path_eligible(&candidate) || !sources.contains_key(&candidate) {
                    continue;
                }
                let changed = match public_files.get_mut(&candidate) {
                    Some(existing) => existing.merge(propagated.clone()),
                    None => {
                        public_files.insert(candidate.clone(), propagated.clone());
                        true
                    }
                };
                if changed {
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

fn find_exported_child_modules(src: &str) -> Vec<ChildExport> {
    let mut pub_mods = HashSet::new();
    let mut private_mods = HashSet::new();
    let mut reexports: HashMap<String, PublicLibScope> = HashMap::new();

    let lines: Vec<&str> = src.lines().collect();
    let brace_counts = rust_line_brace_counts(src);
    let mut brace_depth: i32 = 0;
    let mut pending_cfg_test = false;
    let mut idx = 0usize;

    while idx < lines.len() {
        let t = lines[idx].trim();
        let (opens, closes) = brace_counts.get(idx).copied().unwrap_or((0, 0));

        if brace_depth == 0 {
            if t.starts_with("#[cfg(test)]") {
                pending_cfg_test = true;
            } else if !t.is_empty() && !t.starts_with("//") && !t.starts_with("#[") {
                let skip_test = pending_cfg_test;
                if let Some(rest) = t.strip_prefix("pub mod ")
                    && let Some(name) = rest.strip_suffix(';').map(str::trim)
                    && is_rust_ident(name)
                {
                    if !skip_test {
                        pub_mods.insert(name.to_string());
                    }
                    pending_cfg_test = false;
                } else if let Some(rest) = t.strip_prefix("mod ")
                    && let Some(name) = rest.strip_suffix(';').map(str::trim)
                    && is_rust_ident(name)
                {
                    if !skip_test {
                        private_mods.insert(name.to_string());
                    }
                    pending_cfg_test = false;
                } else if let Some(rest) = t.strip_prefix("pub use ") {
                    let mut stmt = rest.to_string();
                    let mut end_idx = idx;
                    while !stmt.contains(';') && end_idx + 1 < lines.len() {
                        end_idx += 1;
                        stmt.push(' ');
                        stmt.push_str(lines[end_idx].trim());
                    }
                    if !skip_test {
                        let stmt = stmt.split(';').next().unwrap_or("").trim();
                        let trimmed = stmt.strip_prefix("self::").unwrap_or(stmt);
                        if let Some((head, tail)) = trimmed.split_once("::") {
                            if is_rust_ident(head) {
                                let scope = parse_reexport_tail(tail.trim());
                                merge_reexport(&mut reexports, head, scope);
                            }
                        } else {
                            let head = trimmed.split(" as ").next().unwrap_or(trimmed).trim();
                            if is_rust_ident(head) {
                                merge_reexport(&mut reexports, head, PublicLibScope::Full);
                            }
                        }
                    }
                    for line_i in idx..=end_idx {
                        let (o, c) = brace_counts.get(line_i).copied().unwrap_or((0, 0));
                        brace_depth += o - c;
                    }
                    pending_cfg_test = false;
                    idx = end_idx + 1;
                    continue;
                } else if opens > 0 || t.ends_with(';') {
                    pending_cfg_test = false;
                }
            }
        }

        brace_depth += opens - closes;
        idx += 1;
    }

    let mut out = Vec::new();
    for name in &pub_mods {
        out.push(ChildExport {
            name: name.clone(),
            scope: PublicLibScope::Full,
            is_reexport: false,
        });
    }
    for (name, scope) in reexports {
        if pub_mods.contains(&name) || private_mods.contains(&name) {
            out.push(ChildExport {
                name,
                scope,
                is_reexport: true,
            });
        }
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

fn merge_reexport(
    reexports: &mut HashMap<String, PublicLibScope>,
    head: &str,
    scope: PublicLibScope,
) {
    match reexports.get_mut(head) {
        Some(existing) => {
            existing.merge(scope);
        }
        None => {
            reexports.insert(head.to_string(), scope);
        }
    }
}

fn parse_reexport_tail(tail: &str) -> PublicLibScope {
    if tail == "*" || tail == "self" || tail.starts_with("self as ") {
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
        if before_as == "self" {
            return PublicLibScope::Full;
        }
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

pub(super) fn is_public_lib_path_eligible(rel: &str) -> bool {
    PUBLIC_LIB_PREFIXES.iter().any(|p| rel.starts_with(p))
        && !rel.ends_with("/main.rs")
        && !rel.contains("/bin/")
        && !rel.ends_with("/tests.rs")
        && !rel.contains("/tests/")
        && !rel.contains("/examples/")
        && !rel.contains("/benches/")
}

pub(super) fn rust_line_brace_counts(src: &str) -> Vec<(i32, i32)> {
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

pub(super) fn rust_bracket_delta(line: &str) -> i32 {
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

pub(super) fn find_public_lib_doc_lines(src: &str, scope: &PublicLibScope) -> Vec<usize> {
    let lines: Vec<&str> = src.lines().collect();
    let brace_counts = rust_line_brace_counts(src);
    let mut allowed = Vec::new();
    let mut brace_depth: i32 = 0;
    let mut scopes: Vec<(i32, ScopeKind)> = Vec::new();
    let mut pending_test_item_depth: Option<i32> = None;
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

        let in_hidden = scopes
            .iter()
            .any(|&(_, k)| matches!(k, ScopeKind::TestMod | ScopeKind::PrivateScope));
        let in_pub_mod = !in_hidden && scopes.iter().any(|&(_, k)| k == ScopeKind::PubMod);
        let scope_full_here = matches!(scope, PublicLibScope::Full) || in_pub_mod;

        if !in_hidden && trimmed.starts_with("#[cfg(test)]") {
            pending_test_item_depth = Some(brace_depth);
        }

        if !in_hidden && pending_test_item_depth.is_none() {
            if trimmed.starts_with("//!") {
                let at_module_root = brace_depth == 0
                    || scopes
                        .last()
                        .is_some_and(|&(d, k)| k == ScopeKind::PubMod && brace_depth == d);
                if at_module_root && scope_full_here {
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
                            || (brace_depth > 0 && scope_full_here)
                    }
                    Some(PublicItem::Other) => in_pub_type_direct || scope_full_here,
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
                let decl_exported = |name: &str| scope_full_here || item_exported(name);
                if let Some(name) = extract_pub_decl_name(trimmed, "pub enum ") {
                    pending_scope = Some(if decl_exported(name) {
                        ScopeKind::PubEnum
                    } else {
                        ScopeKind::PrivateScope
                    });
                } else if let Some(name) = extract_pub_decl_name(trimmed, "pub trait ")
                    .or_else(|| extract_pub_decl_name(trimmed, "pub unsafe trait "))
                {
                    pending_scope = Some(if decl_exported(name) {
                        ScopeKind::PubTrait
                    } else {
                        ScopeKind::PrivateScope
                    });
                } else if let Some(name) = extract_pub_decl_name(trimmed, "pub struct ") {
                    pending_scope = Some(if decl_exported(name) {
                        ScopeKind::PubType
                    } else {
                        ScopeKind::PrivateScope
                    });
                } else if let Some(name) = extract_impl_target_name(trimmed) {
                    pending_scope = Some(if decl_exported(name) {
                        ScopeKind::PubType
                    } else {
                        ScopeKind::PrivateScope
                    });
                } else if let Some(name) = extract_pub_decl_name(trimmed, "pub mod ") {
                    pending_scope = Some(if decl_exported(name) {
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
                if pending_test_item_depth.is_some() {
                    scopes.push((brace_depth + 1, ScopeKind::TestMod));
                    pending_test_item_depth = None;
                    pending_scope = None;
                } else if let Some(kind) = pending_scope.take() {
                    scopes.push((brace_depth + 1, kind));
                }
            } else if !trimmed.is_empty()
                && !trimmed.starts_with("#[")
                && (trimmed.ends_with(';') || trimmed.ends_with(',') || closes > 0)
            {
                pending_test_item_depth = None;
                pending_scope = None;
            }
            brace_depth += opens - closes;
            if pending_test_item_depth.is_some_and(|d| brace_depth < d) {
                pending_test_item_depth = None;
            }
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
    let after_unsafe = trimmed.strip_prefix("unsafe ").unwrap_or(trimmed);
    let after_impl = after_unsafe.strip_prefix("impl")?;
    let first = after_impl.as_bytes().first().copied()?;
    if !matches!(first, b' ' | b'\t' | b'<') {
        return None;
    }
    let mut s = after_impl.trim_start();
    if s.starts_with('<') {
        let bytes = s.as_bytes();
        let mut angle = 0i32;
        let mut idx = 0usize;
        let mut end = None;
        while idx < bytes.len() {
            if bytes[idx] == b'-' && bytes.get(idx + 1) == Some(&b'>') {
                idx += 2;
                continue;
            }
            if bytes[idx] == b'<' {
                angle += 1;
            } else if bytes[idx] == b'>' {
                angle -= 1;
                if angle == 0 {
                    end = Some(idx + 1);
                    break;
                }
            }
            idx += 1;
        }
        s = s.get(end?..)?.trim_start();
    }
    if let Some(after_for) = split_top_level_for(s) {
        s = after_for.trim_start();
    }
    take_leading_ident(s)
}

fn split_top_level_for(s: &str) -> Option<&str> {
    let bytes = s.as_bytes();
    let mut angle = 0i32;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'-' && bytes.get(i + 1) == Some(&b'>') {
            i += 2;
            continue;
        }
        if bytes[i] == b'<' {
            angle += 1;
            i += 1;
            continue;
        }
        if bytes[i] == b'>' {
            angle -= 1;
            i += 1;
            continue;
        }
        if angle == 0 && s[i..].starts_with(" for ") {
            return Some(&s[i + 5..]);
        }
        i += 1;
    }
    None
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
