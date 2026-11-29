use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::Instant;

use kat_proto::{FsEvent, FsOp};

use crate::fsevents::{self, flag};

use super::state::{BatchTargets, Change, Held, Meta, State};
use super::{HOLD, MAX_HELD, MAX_MOVED_OUT, debug};

impl State {
    /// The guest events for a batch of FSEvents, and for watched paths to
    /// look at again in full.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn process(
        &mut self,
        batch: Vec<fsevents::Event>,
        again: &[PathBuf],
        now: Instant,
    ) -> Vec<FsEvent> {
        self.process_batch(batch, again, false, now)
    }

    pub(super) fn collect_batch_targets(
        &self,
        batch: Vec<fsevents::Event>,
        again: &[PathBuf],
        rescan_all: bool,
    ) -> BatchTargets {
        let mut named: Vec<(PathBuf, OsString)> = Vec::new();
        let mut selves: Vec<PathBuf> = Vec::new();
        let mut selves_seen: HashSet<PathBuf> = HashSet::new();
        let mut flags: HashMap<PathBuf, u32> = HashMap::new();
        let mut rescan: HashSet<PathBuf> = HashSet::new();
        let mut rescan_everything = rescan_all;
        let mut rescan_paths: HashSet<PathBuf> = HashSet::new();

        for p in again {
            if let Some(node) = self.nodes.get(p) {
                if node.dir {
                    rescan.insert(p.clone());
                }
                if selves_seen.insert(p.clone()) {
                    selves.push(p.clone());
                }
            }
        }
        for (path, f) in batch {
            if f & (flag::USER_DROPPED | flag::KERNEL_DROPPED | flag::EVENT_IDS_WRAPPED) != 0 {
                rescan_everything = true;
                continue;
            }
            if f & flag::RESCAN != 0 && !rescan_everything {
                if path.as_os_str().is_empty() {
                    rescan_everything = true;
                } else {
                    rescan_paths.insert(path.clone());
                }
            }
            if let (Some(parent), Some(name)) = (path.parent(), path.file_name())
                && self.nodes.get(parent).is_some_and(|n| n.dir)
            {
                named.push((parent.to_path_buf(), name.to_os_string()));
            }
            if self.nodes.contains_key(&path) && selves_seen.insert(path.clone()) {
                selves.push(path.clone());
            }
            *flags.entry(path).or_default() |= f;
        }
        if rescan_everything {
            for (n, node) in &self.nodes {
                if node.dir {
                    rescan.insert(n.clone());
                }
                if selves_seen.insert(n.clone()) {
                    selves.push(n.clone());
                }
            }
        } else if !rescan_paths.is_empty() {
            for (n, node) in &self.nodes {
                if rescan_paths
                    .iter()
                    .any(|p| n.starts_with(p) || p.parent() == Some(n.as_path()))
                {
                    if node.dir {
                        rescan.insert(n.clone());
                    }
                    if selves_seen.insert(n.clone()) {
                        selves.push(n.clone());
                    }
                }
            }
        }
        BatchTargets {
            named,
            selves,
            flags,
            rescan,
        }
    }

    pub(super) fn process_batch(
        &mut self,
        batch: Vec<fsevents::Event>,
        again: &[PathBuf],
        rescan_all: bool,
        now: Instant,
    ) -> Vec<FsEvent> {
        // Entries to look at, by watched directory, and watched paths, in order.
        let BatchTargets {
            mut named,
            selves,
            flags,
            rescan,
        } = self.collect_batch_targets(batch, again, rescan_all);
        for dir in rescan {
            let max_children = self.max_children;
            let node = self.nodes.get_mut(&dir).unwrap();
            let mut names: HashSet<OsString> = node.children.keys().cloned().collect();
            let mut rescan_truncated = false;
            if let Ok(entries) = std::fs::read_dir(&dir) {
                for (seen_on_disk, entry) in entries.flatten().enumerate() {
                    if seen_on_disk >= max_children {
                        rescan_truncated = true;
                        break;
                    }
                    names.insert(entry.file_name());
                }
            }
            if rescan_truncated {
                node.children_truncated = true;
            }
            named.extend(names.into_iter().map(|n| (dir.clone(), n)));
        }

        let mut changes = Vec::new();
        let mut seen = HashSet::new();
        for (dir, name) in named {
            let path = dir.join(&name);
            if !seen.insert((Some(dir.clone()), path.clone())) {
                continue;
            }
            let new = Meta::at(&path);
            let max_children = self.max_children;
            let node = self.nodes.get_mut(&dir).unwrap();
            let fresh = node.fresh.remove(&name);
            let was_indexed = node.children.contains_key(&name);
            let mut old = match new {
                Some(m) => {
                    if was_indexed || node.children.len() < max_children {
                        node.children.insert(name, m)
                    } else {
                        node.children_truncated = true;
                        None
                    }
                }
                None => node.children.remove(&name),
            };
            if old.is_none() && !was_indexed && node.children_truncated {
                let f = flags.get(&path).copied().unwrap_or(0);
                if let Some(m) = new {
                    if f == 0 {
                        if m.born >= node.since {
                            changes.push(Change {
                                parent: Some(dir),
                                path,
                                old: None,
                                new: Some(m),
                                flags: 0,
                                hold: None,
                                unindexed: false,
                            });
                        } else if m.mtime >= node.since && !m.dir {
                            changes.push(Change {
                                parent: Some(dir),
                                path,
                                old: None,
                                new: Some(m),
                                flags: flag::ITEM_MODIFIED,
                                hold: None,
                                unindexed: true,
                            });
                        } else if m.ctime >= node.since {
                            changes.push(Change {
                                parent: Some(dir),
                                path,
                                old: None,
                                new: Some(m),
                                flags: flag::ITEM_INODE_META_MOD,
                                hold: None,
                                unindexed: true,
                            });
                        }
                    } else if f & (flag::ITEM_CREATED | flag::ITEM_RENAMED) != 0 {
                        changes.push(Change {
                            parent: Some(dir),
                            path,
                            old: None,
                            new: Some(m),
                            flags: f,
                            hold: Some(now + HOLD),
                            unindexed: false,
                        });
                    } else {
                        changes.push(Change {
                            parent: Some(dir),
                            path,
                            old: None,
                            new: Some(m),
                            flags: f,
                            hold: Some(now + HOLD),
                            unindexed: true,
                        });
                    }
                } else if f & (flag::ITEM_REMOVED | flag::ITEM_RENAMED) != 0 {
                    changes.push(Change {
                        parent: Some(dir),
                        path,
                        old: None,
                        new: None,
                        flags: f,
                        hold: None,
                        unindexed: true,
                    });
                }
                continue;
            }
            if fresh && old == new {
                old = new.and_then(|n| n.before(node.since)).unwrap_or(old);
            } else if fresh
                && let (Some(o), Some(n)) = (old, new)
                && o.ino == n.ino
                && (o.size, o.mtime) == (n.size, n.mtime)
                && n.born >= node.since
            {
                // Made after the guest's watch, its attributes changed after
                // the snapshot (macOS adds an xattr to a new file just after).
                old = None;
            }
            if old != new {
                // Only a path an event named can have its event still to come.
                let named = flags.contains_key(&path);
                let flags = flags.get(&path).copied().unwrap_or(0);
                changes.push(Change {
                    parent: Some(dir),
                    path,
                    old,
                    new,
                    flags,
                    hold: named.then_some(now + HOLD),
                    unindexed: false,
                });
            }
        }
        for path in selves {
            if !seen.insert((None, path.clone())) {
                continue;
            }
            let new = Meta::at(&path);
            let node = self.nodes.get_mut(&path).unwrap();
            let mut old = std::mem::replace(&mut node.meta, new);
            if std::mem::take(&mut node.fresh_self) && old == new {
                old = new.and_then(|n| n.before(node.since)).unwrap_or(old);
            }
            if old != new {
                // Only a path an event named can have its event still to come.
                let named = flags.contains_key(&path);
                let flags = flags.get(&path).copied().unwrap_or(0);
                changes.push(Change {
                    parent: None,
                    path,
                    old,
                    new,
                    flags,
                    hold: named.then_some(now + HOLD),
                    unindexed: false,
                });
            }
        }
        self.sources(&mut changes, &seen);
        let changes = self.resume(changes, &flags, now);
        self.moved_out.retain(|m| m.2 > now);
        self.events(&changes, now)
    }

    /// Held paths explained by this batch go back in, before its changes:
    /// those named again, those whose object arrived somewhere, and those
    /// whose time is up.
    pub(super) fn resume(
        &mut self,
        changes: Vec<Change>,
        flags: &HashMap<PathBuf, u32>,
        now: Instant,
    ) -> Vec<Change> {
        let arrived: HashSet<u64> = changes
            .iter()
            .filter(|c| c.parent.is_some())
            .filter_map(|c| c.arrived().map(|m| m.ino))
            .collect();
        let mut out = Vec::new();
        let due = self.held.extract_if(.., |h| {
            h.until <= now || flags.contains_key(&h.path) || arrived.contains(&h.old.ino)
        });
        for h in due {
            // Whether the path holds something again, as last looked at.
            let back = match &h.parent {
                Some(dir) => self
                    .nodes
                    .get(dir)
                    .map(|n| n.children.contains_key(h.path.file_name().unwrap())),
                None => self.nodes.get(&h.path).map(|n| n.meta.is_some()),
            };
            let Some(back) = back else {
                continue; // no longer watched
            };
            out.push(Change {
                flags: flags.get(&h.path).copied().unwrap_or(0),
                hold: (!back && h.until > now).then_some(h.until),
                parent: h.parent,
                path: h.path,
                old: Some(h.old),
                new: None,
                unindexed: false,
            });
        }
        out.extend(changes);
        out
    }

    /// An object renamed into a watched directory from a watched path this
    /// batch does not name (FSEvents' event for the source is still to come)
    /// is found by inode in the snapshots, and the source taken as changed.
    fn sources(&mut self, changes: &mut Vec<Change>, seen: &HashSet<(Option<PathBuf>, PathBuf)>) {
        let left: HashSet<u64> = changes
            .iter()
            .filter(|c| c.parent.is_some())
            .filter_map(|c| c.left().map(|m| m.ino))
            .collect();
        let wanted: HashSet<u64> = changes
            .iter()
            .filter(|c| c.parent.is_some() && c.flags & flag::ITEM_RENAMED != 0)
            .filter_map(|c| c.arrived().map(|m| m.ino))
            .filter(|ino| !left.contains(ino) && !self.held.iter().any(|h| h.old.ino == *ino))
            .collect();
        if wanted.is_empty() {
            return;
        }
        let mut found = Vec::new();
        for (dir, node) in &self.nodes {
            if let Some(m) = node.meta.filter(|m| wanted.contains(&m.ino)) {
                found.push((None, dir.clone(), m));
            }
            for (name, m) in &node.children {
                if wanted.contains(&m.ino) {
                    found.push((Some(dir.clone()), dir.join(name), *m));
                }
            }
        }
        for (parent, path, old) in found {
            if seen.contains(&(parent.clone(), path.clone())) {
                continue;
            }
            let new = Meta::at(&path);
            if new.is_some_and(|n| n.ino == old.ino) {
                continue; // another hard link
            }
            match &parent {
                Some(dir) => {
                    let max_children = self.max_children;
                    let node = self.nodes.get_mut(dir).unwrap();
                    let name = path.file_name().unwrap();
                    node.fresh.remove(name);
                    match new {
                        Some(m) => {
                            if node.children.contains_key(name)
                                || node.children.len() < max_children
                            {
                                node.children.insert(name.to_os_string(), m);
                            } else {
                                node.children_truncated = true;
                            }
                        }
                        None => {
                            node.children.remove(name);
                        }
                    };
                }
                None => {
                    let node = self.nodes.get_mut(&path).unwrap();
                    node.fresh_self = false;
                    node.meta = new;
                }
            }
            changes.push(Change {
                parent,
                path,
                old: Some(old),
                new,
                flags: 0,
                hold: None,
                unindexed: false,
            });
        }
    }

    fn events(&mut self, changes: &[Change], now: Instant) -> Vec<FsEvent> {
        // Renames: an object that left one watched entry and arrived at
        // another in the same batch. Moved-from goes out right before its
        // moved-to, at whichever of the two comes first.
        let mut left: HashMap<u64, usize> = HashMap::new();
        for (i, c) in changes.iter().enumerate() {
            if c.parent.is_some()
                && let Some(o) = c.left()
            {
                left.entry(o.ino).or_insert(i);
            }
        }
        // Source to destination and back; one change can be both, for
        // different objects (a file renamed over another that moves on).
        let mut to_of: HashMap<usize, usize> = HashMap::new();
        let mut from_of: HashMap<usize, usize> = HashMap::new();
        let mut moved_away: HashSet<u64> = HashSet::new();
        for (i, c) in changes.iter().enumerate() {
            if c.parent.is_some()
                && let Some(n) = c.arrived()
                && let Some(&j) = left.get(&n.ino)
                && j != i
                && !to_of.contains_key(&j)
            {
                to_of.insert(j, i);
                from_of.insert(i, j);
                moved_away.insert(n.ino);
            }
        }

        let mut out = Vec::new();
        // Sources whose rename went out.
        let mut done: HashSet<usize> = HashSet::new();
        for (i, c) in changes.iter().enumerate() {
            // A path keeps flags from its earlier events: a file renamed
            // into place and later removed says both.
            let removed = c.flags & flag::ITEM_REMOVED != 0;
            let renamed = c.flags & flag::ITEM_RENAMED != 0 && !removed;
            let created = c.flags & flag::ITEM_CREATED != 0;
            let Some(dir) = &c.parent else {
                // The watched path itself.
                let op = match (c.old, c.new) {
                    (Some(o), Some(n)) if o.ino == n.ino => o.change(&n).map(|op| (op, n)),
                    (Some(o), None) if moved_away.contains(&o.ino) || renamed => {
                        Some((FsOp::MovedFrom, o))
                    }
                    (Some(o), None) if !removed && c.hold.is_some() => {
                        if self.hold(c, o) {
                            None
                        } else {
                            Some((FsOp::Delete, o))
                        }
                    }
                    (Some(o), _) => Some((FsOp::Delete, o)),
                    (None, _) => None,
                };
                if let Some((op, m)) = op {
                    self.emit(&mut out, &c.path, "", op, m, 0);
                }
                continue;
            };
            let name = c.path.file_name().unwrap().to_string_lossy();
            if c.unindexed {
                if let Some(n) = c.new {
                    let op = if !n.dir && (c.flags & flag::ITEM_MODIFIED != 0) {
                        FsOp::Modify
                    } else {
                        FsOp::Attrib
                    };
                    self.emit(&mut out, dir, &name, op, n, 0);
                } else {
                    let synthetic = Meta {
                        ino: 0,
                        dir: c.flags & flag::ITEM_IS_DIR != 0,
                        file: false,
                        size: 0,
                        mtime: (0, 0),
                        ctime: (0, 0),
                        mode: 0,
                        owner: (0, 0),
                        born: (0, 0),
                    };
                    if removed {
                        self.emit(&mut out, dir, &name, FsOp::Delete, synthetic, 0);
                    } else if renamed {
                        let cookie = self.next_cookie();
                        self.emit(&mut out, dir, &name, FsOp::MovedFrom, synthetic, cookie);
                    }
                }
                continue;
            }
            if let (Some(o), Some(n)) = (c.old, c.new)
                && o.ino == n.ino
            {
                if let Some(op) = o.change(&n) {
                    self.emit(&mut out, dir, &name, op, n, 0);
                }
                continue;
            }
            if let Some(o) = c.left() {
                match to_of.get(&i) {
                    Some(&j) => {
                        if done.insert(i) {
                            let cookie = self.next_cookie();
                            self.emit(&mut out, dir, &name, FsOp::MovedFrom, o, cookie);
                            let to = &changes[j];
                            let to_name = to.path.file_name().unwrap().to_string_lossy();
                            let to_dir = to.parent.as_ref().unwrap();
                            let n = to.arrived().unwrap();
                            self.emit(&mut out, to_dir, &to_name, FsOp::MovedTo, n, cookie);
                        }
                    }
                    None if c.new.is_none() && renamed => {
                        let cookie = self.next_cookie();
                        self.emit(&mut out, dir, &name, FsOp::MovedFrom, o, cookie);
                        if self.moved_out.len() < MAX_MOVED_OUT {
                            self.moved_out.push((o.ino, cookie, now + HOLD));
                        }
                    }
                    None if c.new.is_none() && !removed && c.hold.is_some() => {
                        if !self.hold(c, o) {
                            self.emit(&mut out, dir, &name, FsOp::Delete, o, 0);
                        }
                    }
                    None if c.new.is_none() || !renamed || created => {
                        self.emit(&mut out, dir, &name, FsOp::Delete, o, 0);
                    }
                    None => {}
                }
            }
            if let Some(n) = c.arrived() {
                let moved_out = self.moved_out.iter().position(|m| m.0 == n.ino);
                match from_of.get(&i) {
                    Some(&j) => {
                        if done.insert(j) {
                            // The source comes later in the batch: emit both now.
                            let cookie = self.next_cookie();
                            let from = &changes[j];
                            let from_name = from.path.file_name().unwrap().to_string_lossy();
                            let from_dir = from.parent.as_ref().unwrap();
                            let o = from.left().unwrap();
                            self.emit(&mut out, from_dir, &from_name, FsOp::MovedFrom, o, cookie);
                            self.emit(&mut out, dir, &name, FsOp::MovedTo, n, cookie);
                        }
                    }
                    // The other half of a rename the last batch reported moved out.
                    None if moved_out.is_some() => {
                        let (_, cookie, _) = self.moved_out.swap_remove(moved_out.unwrap());
                        self.emit(&mut out, dir, &name, FsOp::MovedTo, n, cookie);
                    }
                    None if renamed && !created => {
                        let cookie = self.next_cookie();
                        self.emit(&mut out, dir, &name, FsOp::MovedTo, n, cookie);
                    }
                    None => {
                        self.emit(&mut out, dir, &name, FsOp::Create, n, 0);
                        if n.file && n.size > 0 {
                            self.emit(&mut out, dir, &name, FsOp::Modify, n, 0);
                        }
                    }
                }
            }
        }
        out
    }

    /// Wait for FSEvents to say why `c`'s path went.
    fn hold(&mut self, c: &Change, old: Meta) -> bool {
        let Some(until) = c.hold else {
            return false;
        };
        if self.held.len() >= MAX_HELD {
            return false;
        }
        debug(format_args!("hold {}", c.path.display()));
        self.held.push(Held {
            parent: c.parent.clone(),
            path: c.path.clone(),
            old,
            until,
        });
        true
    }

    fn emit(
        &self,
        out: &mut Vec<FsEvent>,
        node: &Path,
        name: &str,
        op: FsOp,
        m: Meta,
        cookie: u32,
    ) {
        for &id in self.nodes.get(node).map_or(&[][..], |n| &n.ids[..]) {
            out.push(FsEvent {
                id,
                ino: m.ino,
                cookie,
                op,
                dir: m.dir,
                name: name.to_owned(),
            });
        }
    }
}

/// Canonicalize `path`, or its longest existing ancestor with the remaining
/// non-existent normal components re-joined. Rejects dangling symlinks.
pub(super) fn canonicalize_or_ancestor(path: &Path) -> Option<PathBuf> {
    let mut cur = path.to_path_buf();
    let mut tail = Vec::new();
    loop {
        if let Ok(canon) = std::fs::canonicalize(&cur) {
            let mut resolved = canon;
            for comp in tail.into_iter().rev() {
                resolved.push(comp);
            }
            return Some(resolved);
        }
        match std::fs::symlink_metadata(&cur) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                tail.push(cur.file_name()?.to_os_string());
                if !cur.pop() {
                    return None;
                }
            }
            _ => return None,
        }
    }
}
