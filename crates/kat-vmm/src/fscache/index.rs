use std::collections::{HashMap, HashSet};
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};

use kat_proto::fscache::Inval;
use krun::CachedNode;

use crate::fsevents::{self, flag};

use super::{ENTRY_FLAGS, ITEM_IS_HARDLINK, Nodes};

fn ascii_lower(bytes: &[u8]) -> Vec<u8> {
    bytes.iter().map(u8::to_ascii_lowercase).collect()
}

type AnchorKey = (u64, Vec<u8>);

/// In-memory index of the directory tree the guest currently holds in a share,
/// used to reject FSEvents for uncached paths without touching the host
/// filesystem.
pub struct DirIndex {
    dir_seq: Option<u64>,
    root_id: Option<u64>,
    dir_ids: HashSet<u64>,
    /// `nodeid -> Option<(parent_nodeid, ascii_lower(name))>` from `GuestCache`.
    anchors: HashMap<u64, Option<AnchorKey>>,
    /// `(parent_nodeid, ascii_lower(name)) -> child dir nodeids` from `GuestCache`.
    children: HashMap<AnchorKey, Vec<u64>>,
    /// Same, learned from host-side renames of cached directories before the
    /// guest re-looks them up and refreshes their anchor.
    aliases: HashMap<AnchorKey, Vec<u64>>,
    /// Directory nodeids whose cached children include a non-ASCII name;
    /// non-ASCII event components beneath them fall back to `lstat` so Unicode
    /// case-folding and NFC/NFD normalization never false-negative.
    non_ascii_parents: HashSet<u64>,
    /// True if any cached directory cannot be traced back to a single root.
    has_orphan: bool,
    /// Cached directories observed as renamed out of a cached parent and not
    /// yet seen at a new cached parent, along with their `GuestCache` anchor
    /// at that moment.
    pub(super) moved_dirs: HashMap<u64, Option<AnchorKey>>,
    /// Host paths in uncached directories observed pointing to a cached hardlinked
    /// inode (`path -> nodeid`), so unlinking them can still invalidate `st_nlink`/`ctime`.
    pub(super) hardlink_paths: HashMap<PathBuf, u64>,
    /// Last `(nodes.len(), nodes.activity())` at which `hardlink_paths` was pruned.
    hardlink_prune_sig: Option<(usize, u64)>,
    pub(super) max_hardlink_paths: usize,
}

const MAX_HARDLINK_PATHS: usize = 4096;

impl Default for DirIndex {
    fn default() -> Self {
        Self {
            dir_seq: None,
            root_id: None,
            dir_ids: HashSet::new(),
            anchors: HashMap::new(),
            children: HashMap::new(),
            aliases: HashMap::new(),
            non_ascii_parents: HashSet::new(),
            has_orphan: false,
            moved_dirs: HashMap::new(),
            hardlink_paths: HashMap::new(),
            hardlink_prune_sig: None,
            max_hardlink_paths: MAX_HARDLINK_PATHS,
        }
    }
}

impl DirIndex {
    fn prune_hardlink_paths(&mut self, nodes: &impl Nodes) {
        let sig = (nodes.len(), nodes.activity());
        if self.hardlink_prune_sig == Some(sig) {
            return;
        }
        let live: HashSet<u64> = nodes.all().into_iter().map(|n| n.nodeid).collect();
        self.hardlink_paths.retain(|_, id| live.contains(id));
        self.hardlink_prune_sig = Some(sig);
    }

    /// Rebuild from `nodes` only when its directory sequence number has moved.
    pub fn refresh(&mut self, nodes: &impl Nodes) {
        if !nodes.has_hardlinked() {
            self.hardlink_paths.clear();
            self.hardlink_prune_sig = None;
        } else if self.hardlink_paths.len() >= self.max_hardlink_paths {
            self.prune_hardlink_paths(nodes);
        }
        let seq = nodes.dir_seq();
        if self.dir_seq == Some(seq) {
            return;
        }
        let dirs = nodes.dirs();
        self.dir_ids.clear();
        self.anchors.clear();
        self.children.clear();
        self.non_ascii_parents.clear();
        self.root_id = None;
        self.has_orphan = false;

        self.anchors.reserve(dirs.len());
        for n in &dirs {
            if !n.dir {
                continue;
            }
            self.dir_ids.insert(n.nodeid);
            match &n.anchor {
                None => {
                    if self.root_id.is_none() {
                        self.root_id = Some(n.nodeid);
                    } else {
                        self.has_orphan = true;
                    }
                    self.anchors.insert(n.nodeid, None);
                }
                Some((parent, name)) => {
                    let raw = name.as_bytes();
                    if !raw.is_ascii() {
                        self.non_ascii_parents.insert(*parent);
                    }
                    let lower = ascii_lower(raw);
                    self.children
                        .entry((*parent, lower.clone()))
                        .or_default()
                        .push(n.nodeid);
                    self.anchors.insert(n.nodeid, Some((*parent, lower)));
                }
            }
        }

        if let Some(root_id) = self.root_id {
            let max_depth = self.dir_ids.len();
            for &id in &self.dir_ids {
                let mut cur = id;
                let mut steps = 0;
                while cur != root_id {
                    steps += 1;
                    if steps > max_depth {
                        self.has_orphan = true;
                        break;
                    }
                    match self.anchors.get(&cur).and_then(|a| a.as_ref()) {
                        Some((parent, _)) if self.dir_ids.contains(parent) => cur = *parent,
                        _ => {
                            self.has_orphan = true;
                            break;
                        }
                    }
                }
                if self.has_orphan {
                    break;
                }
            }
        } else if !self.dir_ids.is_empty() {
            self.has_orphan = true;
        }

        let dir_ids = &self.dir_ids;
        let anchors = &self.anchors;
        self.aliases.retain(|(parent, name), ids| {
            if !dir_ids.contains(parent) {
                return false;
            }
            ids.retain(|id| {
                dir_ids.contains(id)
                    && anchors.get(id).and_then(|a| a.as_ref()) != Some(&(*parent, name.clone()))
            });
            !ids.is_empty()
        });
        for (parent, name) in self.aliases.keys() {
            if !name.is_ascii() {
                self.non_ascii_parents.insert(*parent);
            }
        }
        self.moved_dirs
            .retain(|id, old_anchor| dir_ids.contains(id) && anchors.get(id) == Some(old_anchor));
        self.dir_seq = Some(seq);
    }

    fn anchor_of(&self, id: u64) -> Option<AnchorKey> {
        self.anchors.get(&id).cloned().flatten()
    }

    pub(super) fn root_id(&self) -> Option<u64> {
        self.root_id
    }

    /// True if `dir` could be a directory the guest currently holds in `root`.
    /// A `false` return guarantees the guest does not hold `dir`, so callers
    /// can skip `symlink_metadata(dir)` completely.
    pub fn may_hold_dir(&self, root: &Path, dir: &Path) -> bool {
        if self.has_orphan || !self.moved_dirs.is_empty() {
            return true;
        }
        let Some(root_id) = self.root_id else {
            return false;
        };
        let Ok(rel) = dir.strip_prefix(root) else {
            return false;
        };
        if rel.as_os_str().is_empty() {
            return true;
        }
        let mut cur = vec![root_id];
        for comp in rel.components() {
            match comp {
                Component::Normal(c) => {
                    let bytes = c.as_encoded_bytes();
                    if !bytes.is_ascii() && cur.iter().any(|id| self.non_ascii_parents.contains(id))
                    {
                        return true;
                    }
                    let key = ascii_lower(bytes);
                    let mut next = Vec::new();
                    for &parent in &cur {
                        if let Some(ids) = self.children.get(&(parent, key.clone())) {
                            for &id in ids {
                                if !next.contains(&id) {
                                    next.push(id);
                                }
                            }
                        }
                        if let Some(ids) = self.aliases.get(&(parent, key.clone())) {
                            for &id in ids {
                                if !next.contains(&id) {
                                    next.push(id);
                                }
                            }
                        }
                    }
                    if next.is_empty() {
                        return false;
                    }
                    cur = next;
                }
                Component::CurDir => {}
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => return true,
            }
        }
        true
    }

    fn child_dirs(&self, parent: u64, name: &[u8]) -> Vec<u64> {
        let key = (parent, ascii_lower(name));
        let mut out = Vec::new();
        if let Some(ids) = self.children.get(&key) {
            out.extend_from_slice(ids);
        }
        if let Some(ids) = self.aliases.get(&key) {
            for &id in ids {
                if !out.contains(&id) {
                    out.push(id);
                }
            }
        }
        out
    }

    fn record_alias(&mut self, parent: u64, name: &[u8], nodeid: u64) {
        if !name.is_ascii() {
            self.non_ascii_parents.insert(parent);
        }
        let entry = self.aliases.entry((parent, ascii_lower(name))).or_default();
        if !entry.contains(&nodeid) {
            entry.push(nodeid);
        }
        self.moved_dirs.remove(&nodeid);
    }

    fn record_hardlink_path(&mut self, nodes: &impl Nodes, path: &Path, nodeid: u64) {
        if self.hardlink_paths.len() >= self.max_hardlink_paths
            && !self.hardlink_paths.contains_key(path)
        {
            self.prune_hardlink_paths(nodes);
            if self.hardlink_paths.len() >= self.max_hardlink_paths
                && let Some(evict) = self.hardlink_paths.keys().next().cloned()
            {
                self.hardlink_paths.remove(&evict);
            }
        }
        self.hardlink_paths.insert(path.to_path_buf(), nodeid);
    }
}

pub(super) fn node_at(nodes: &impl Nodes, path: &Path) -> Option<CachedNode> {
    let m = std::fs::symlink_metadata(path).ok()?;
    nodes.get(m.dev() as i32, m.ino())
}

/// What the guest must drop for a batch of FSEvents, for the share at `root`
/// (as FSEvents spells it). Paths outside it are ignored.
pub fn plan(nodes: &impl Nodes, share: u32, root: &Path, events: &[fsevents::Event]) -> Vec<Inval> {
    let mut index = DirIndex::default();
    plan_with_index(nodes, &mut index, share, root, events)
}

pub(super) fn plan_with_index(
    nodes: &impl Nodes,
    index: &mut DirIndex,
    share: u32,
    root: &Path,
    events: &[fsevents::Event],
) -> Vec<Inval> {
    index.refresh(nodes);
    let mut out = Vec::new();
    let mut sent = HashSet::new();
    let mut push = |i: Inval| {
        if sent.insert(i.clone()) {
            out.push(i);
        }
    };
    // Directory path -> the node id the guest holds it by, once per batch.
    let mut dirs: HashMap<&Path, Option<u64>> = HashMap::new();
    let mut batch_moved_out: Vec<(u64, Option<AnchorKey>)> = Vec::new();
    let mut batch_relocated: HashSet<u64> = HashSet::new();
    for (p, flags) in events {
        if flags & (flag::USER_DROPPED | flag::KERNEL_DROPPED | flag::EVENT_IDS_WRAPPED) != 0 {
            return everything(nodes, share);
        }
        let path = p.as_path();
        if flags & flag::RESCAN != 0
            && (path.as_os_str().is_empty()
                || root.starts_with(path)
                || (path.starts_with(root) && index.may_hold_dir(root, path)))
        {
            return everything(nodes, share);
        }
        let Ok(rel) = path.strip_prefix(root) else {
            continue;
        };
        // The guest holds a name only in a directory it holds.
        let parent = match (rel.as_os_str().is_empty(), path.parent(), path.file_name()) {
            (true, _, _) => None,
            (false, Some(dir), Some(name)) => {
                let held = *dirs.entry(dir).or_insert_with(|| {
                    if !index.may_hold_dir(root, dir) {
                        return None;
                    }
                    node_at(nodes, dir).map(|n| n.nodeid)
                });
                match held {
                    Some(id) => Some((id, name.as_encoded_bytes())),
                    None => {
                        // Parent directory is uncached; probe only if hardlinked inodes exist
                        // and emit `Inval::Inode` only (never `Inval::Entry` for an uncached dir).
                        if flags & ITEM_IS_HARDLINK != 0
                            || nodes.has_hardlinked()
                            || index.hardlink_paths.contains_key(path)
                        {
                            if let Some(node) = node_at(nodes, path) {
                                push(Inval::Inode {
                                    share,
                                    node: node.nodeid,
                                    data: !node.dir,
                                });
                                if !node.dir {
                                    index.record_hardlink_path(nodes, path, node.nodeid);
                                }
                            } else if let Some(nodeid) = index.hardlink_paths.remove(path) {
                                push(Inval::Inode {
                                    share,
                                    node: nodeid,
                                    data: false,
                                });
                            }
                        }
                        continue;
                    }
                }
            }
            _ => continue,
        };
        let mut entry_changed = true;
        let node = node_at(nodes, path);
        if let Some(node) = &node {
            push(Inval::Inode {
                share,
                node: node.nodeid,
                data: !node.dir,
            });
            let anchored = match (&parent, &node.anchor) {
                (None, _) => true,
                (Some((dir, name)), Some((adir, aname))) => {
                    dir == adir && *name == aname.as_bytes()
                }
                (Some(_), None) => false,
            };
            if node.dir
                && !anchored
                && let Some((dir, name)) = parent
            {
                index.record_alias(dir, name, node.nodeid);
                batch_relocated.insert(node.nodeid);
            }
            entry_changed = !anchored || flags & ENTRY_FLAGS != 0;
        }
        if let Some((dir, name)) = parent
            && flags & flag::ITEM_RENAMED != 0
        {
            for cid in index.child_dirs(dir, name) {
                if node.as_ref().is_none_or(|n| n.nodeid != cid) {
                    batch_moved_out.push((cid, index.anchor_of(cid)));
                }
            }
        }
        if entry_changed && let Some((dir, name)) = parent {
            push(Inval::Entry {
                share,
                dir,
                name: name.to_vec(),
            });
        }
    }
    for (cid, old_anchor) in batch_moved_out {
        if !batch_relocated.contains(&cid) {
            index.moved_dirs.insert(cid, old_anchor);
        }
    }
    out
}

/// Everything the guest holds of a share, after events were lost.
pub fn everything(nodes: &impl Nodes, share: u32) -> Vec<Inval> {
    nodes
        .all()
        .into_iter()
        .map(|n| {
            if n.dir {
                Inval::ExpireDir {
                    share,
                    dir: n.nodeid,
                }
            } else {
                Inval::Inode {
                    share,
                    node: n.nodeid,
                    data: true,
                }
            }
        })
        .collect()
}
