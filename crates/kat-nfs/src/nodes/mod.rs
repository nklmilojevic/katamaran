//! The node table: every file handle the server has handed out.
//!
//! The export is a small virtual tree (`/`, `docker`, `docker/volumes`,
//! `docker/containers`, `machines`) whose leaves are *anchors*: real guest
//! directories such as a volume's `_data` or a container's root. Below an
//! anchor, a node is its parent plus a name, so a path is rebuilt by walking
//! up to the anchor, and renaming a directory moves everything under it at
//! once. Each real node also remembers its `(dev, ino)` and file type; an
//! operation checks that the path still leads to that inode and answers
//! `STALE` if not.
//!
//! The root also holds a few empty read-only virtual files that keep
//! Spotlight out of the mount.
//!
//! A handle is 16 bytes: an instance number and a node id. Virtual
//! directories and files use instance 0 and fixed ids, so the mount's root
//! handle survives a server restart; every other handle names this instance
//! and goes stale when the server restarts, an anchor is retired, or a leaf
//! node is evicted from the bounded cache.

mod types;

#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::fsops;

pub use types::{
    AnchorKey, AnchorTarget, HANDLE_LEN, HandleError, Id, Ident, Kind, MAX_NODES, Node, Path, VDir,
    VFile,
};
use types::{FIRST_DYNAMIC, MAX_DEPTH, fixed};

pub struct Nodes {
    instance: u64,
    nodes: HashMap<Id, Node>,
    /// Per-anchor `(ftype, ident) -> Id`, ONLY for directories (`S_IFDIR`) and
    /// single-link files (`nlink <= 1`).
    by_ident: HashMap<Id, HashMap<(u32, Ident), Id>>,
    /// Per-anchor `(parent, name) -> Id` for every `Kind::Child` under `anchor`.
    by_path: HashMap<Id, HashMap<(Id, Vec<u8>), Id>>,
    /// Non-empty set of direct children for each parent `Id` (`Kind::Anchor` or
    /// `Kind::Child`). Empty sets are removed immediately so
    /// `!children_of.contains_key(&id)` is an O(1) leaf check.
    children_of: HashMap<Id, HashSet<Id>>,
    anchors: HashMap<AnchorKey, Id>,
    /// Intrusive O(1) doubly-linked LRU of `Kind::Child` leaves (`!children_of.contains_key(&id)`).
    lru_head: Option<Id>,
    lru_tail: Option<Id>,
    next: Id,
    max: usize,
}

impl Nodes {
    pub fn new(instance: u64) -> Nodes {
        Nodes::with_capacity(instance, MAX_NODES)
    }

    pub fn with_capacity(instance: u64, max: usize) -> Nodes {
        Nodes {
            instance: instance.max(1),
            nodes: HashMap::new(),
            by_ident: HashMap::new(),
            by_path: HashMap::new(),
            children_of: HashMap::new(),
            anchors: HashMap::new(),
            lru_head: None,
            lru_tail: None,
            next: FIRST_DYNAMIC,
            max,
        }
    }

    pub fn instance(&self) -> u64 {
        self.instance
    }

    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    pub fn handle(&self, id: Id) -> [u8; HANDLE_LEN] {
        let instance = if fixed(id) { 0 } else { self.instance };
        let mut h = [0u8; HANDLE_LEN];
        h[..8].copy_from_slice(&instance.to_be_bytes());
        h[8..].copy_from_slice(&id.to_be_bytes());
        h
    }

    pub fn resolve(&self, fh: &[u8]) -> Result<Id, HandleError> {
        let fh: &[u8; HANDLE_LEN] = fh.try_into().map_err(|_| HandleError::Bad)?;
        let instance = u64::from_be_bytes([fh[0], fh[1], fh[2], fh[3], fh[4], fh[5], fh[6], fh[7]]);
        let id = u64::from_be_bytes([fh[8], fh[9], fh[10], fh[11], fh[12], fh[13], fh[14], fh[15]]);
        if instance == 0 {
            return if fixed(id) {
                Ok(id)
            } else {
                Err(HandleError::Bad)
            };
        }
        if instance == self.instance && self.nodes.contains_key(&id) {
            Ok(id)
        } else {
            Err(HandleError::Stale)
        }
    }

    pub fn kind(&self, id: Id) -> Option<Kind> {
        if let Some(v) = VDir::from_id(id) {
            return Some(Kind::Virtual(v));
        }
        if let Some(f) = VFile::from_id(id) {
            return Some(Kind::VirtualFile(f));
        }
        self.nodes.get(&id).map(|n| n.kind.clone())
    }

    pub fn ident(&self, id: Id) -> Option<Ident> {
        self.nodes.get(&id).map(|n| n.ident)
    }

    pub fn ftype(&self, id: Id) -> Option<u32> {
        self.nodes.get(&id).map(|n| n.ftype)
    }

    fn lru_push_front(&mut self, id: Id) {
        let old_head = self.lru_head;
        if let Some(node) = self.nodes.get_mut(&id) {
            node.prev = None;
            node.next = old_head;
        } else {
            return;
        }
        if let Some(h) = old_head
            && let Some(h_node) = self.nodes.get_mut(&h)
        {
            h_node.prev = Some(id);
        }
        self.lru_head = Some(id);
        if self.lru_tail.is_none() {
            self.lru_tail = Some(id);
        }
    }

    fn lru_remove(&mut self, id: Id) {
        let Some(node) = self.nodes.get_mut(&id) else {
            return;
        };
        let is_linked = node.prev.is_some()
            || node.next.is_some()
            || self.lru_head == Some(id)
            || self.lru_tail == Some(id);
        if !is_linked {
            return;
        }
        let prev = node.prev.take();
        let next = node.next.take();
        if let Some(p) = prev {
            if let Some(pn) = self.nodes.get_mut(&p) {
                pn.next = next;
            }
        } else {
            self.lru_head = next;
        }
        if let Some(n) = next {
            if let Some(nn) = self.nodes.get_mut(&n) {
                nn.prev = prev;
            }
        } else {
            self.lru_tail = prev;
        }
    }

    fn touch(&mut self, id: Id) {
        let is_leaf = self
            .nodes
            .get(&id)
            .is_some_and(|n| matches!(n.kind, Kind::Child { .. }))
            && !self.children_of.contains_key(&id);
        if is_leaf && self.lru_head != Some(id) {
            self.lru_remove(id);
            self.lru_push_front(id);
        }
    }

    fn link_child(&mut self, parent_id: Id, child_id: Id) {
        let Some(p) = self.nodes.get(&parent_id) else {
            return;
        };
        let parent_is_child = matches!(p.kind, Kind::Child { .. });
        let entry = self.children_of.entry(parent_id).or_default();
        let was_empty = entry.is_empty();
        entry.insert(child_id);
        if parent_is_child && was_empty {
            self.lru_remove(parent_id);
        }
    }

    fn unlink_child(&mut self, parent_id: Id, child_id: Id) {
        let became_empty = if let Some(set) = self.children_of.get_mut(&parent_id) {
            let removed = set.remove(&child_id);
            if set.is_empty() {
                self.children_of.remove(&parent_id);
                removed
            } else {
                false
            }
        } else {
            false
        };
        if became_empty
            && self
                .nodes
                .get(&parent_id)
                .is_some_and(|p| matches!(p.kind, Kind::Child { .. }))
        {
            self.lru_push_front(parent_id);
        }
    }

    fn evict_leaf_if_full(&mut self, protected: Id) {
        while self.nodes.len() >= self.max {
            let Some(victim) = self.lru_tail else {
                break;
            };
            if victim == protected {
                break;
            }
            self.forget(victim);
        }
    }

    /// The node and handle for an anchor. If an anchor with the same `key`
    /// already exists with a different inode, file type, instance tag, or dead
    /// `pidfd`, the old anchor and all its descendants are retired first and a
    /// fresh `Id` is allocated.
    pub fn anchor(
        &mut self,
        key: AnchorKey,
        target: AnchorTarget,
        ident: Ident,
        ftype: u32,
    ) -> (Id, [u8; HANDLE_LEN]) {
        if let Some(&old_id) = self.anchors.get(&key) {
            let same_instance = self.nodes.get(&old_id).is_some_and(|node| {
                let same_target = match &node.kind {
                    Kind::Anchor { target: old_t, .. } => {
                        old_t.instance_tag == target.instance_tag
                            && old_t
                                .pidfd
                                .as_ref()
                                .is_none_or(|p| fsops::pidfd_is_alive(p))
                    }
                    _ => false,
                };
                node.ident == ident && node.ftype == ftype && same_target
            });
            if same_instance {
                return (old_id, self.handle(old_id));
            }
            self.retire_anchor_id(old_id);
        }
        self.evict_leaf_if_full(0);
        let id = self.next;
        self.next += 1;
        self.nodes.insert(
            id,
            Node {
                kind: Kind::Anchor {
                    key: key.clone(),
                    target,
                },
                ident,
                ftype,
                prev: None,
                next: None,
            },
        );
        self.anchors.insert(key, id);
        (id, self.handle(id))
    }

    /// Retire an anchor by its node `Id`, invalidating its handle and all
    /// descendant child handles under it.
    pub fn retire_anchor_id(&mut self, anchor_id: Id) {
        let key = match self.nodes.get(&anchor_id).map(|n| &n.kind) {
            Some(Kind::Anchor { key, .. }) => key.clone(),
            _ => return,
        };
        self.anchors.remove(&key);
        self.by_ident.remove(&anchor_id);
        self.children_of.remove(&anchor_id);
        if let Some(children) = self.by_path.remove(&anchor_id) {
            for (_, child_id) in children {
                self.children_of.remove(&child_id);
                self.lru_remove(child_id);
                self.nodes.remove(&child_id);
            }
        }
        self.nodes.remove(&anchor_id);
    }

    pub fn retire_anchor_key(&mut self, key: &AnchorKey) {
        if let Some(&id) = self.anchors.get(key) {
            self.retire_anchor_id(id);
        }
    }

    /// Retire any anchors under `v` that are not in `live_keys`.
    pub fn retain_anchors(&mut self, v: VDir, live_keys: &[AnchorKey]) {
        let stale: Vec<Id> = self
            .anchors
            .iter()
            .filter(|(k, _)| k.vdir() == v && !live_keys.contains(k))
            .map(|(_, &id)| id)
            .collect();
        for id in stale {
            self.retire_anchor_id(id);
        }
    }

    /// Retire any container anchors whose `pidfd` indicates exit.
    pub fn prune_dead_containers(&mut self) {
        let dead: Vec<Id> = self
            .anchors
            .iter()
            .filter_map(|(k, &id)| {
                if k.vdir() != VDir::Containers {
                    return None;
                }
                let node = self.nodes.get(&id)?;
                if let Kind::Anchor { target, .. } = &node.kind
                    && target
                        .pidfd
                        .as_ref()
                        .is_some_and(|p| !fsops::pidfd_is_alive(p))
                {
                    return Some(id);
                }
                None
            })
            .collect();
        for id in dead {
            self.retire_anchor_id(id);
        }
    }

    /// The node and handle for `name` in directory `parent`, whose inode is
    /// `ident` and file type is `ftype`.
    ///
    /// - Lookups first check per-anchor `by_path` `(parent, name)`.
    /// - Directories and single-link files (`nlink <= 1`) also match per-anchor
    ///   `by_ident` `(ftype, ident)` so external renames keep their handles.
    /// - Multi-link files (`nlink > 1`) get independent `(parent, name)`
    ///   entries so unlinking one hard link never stales another.
    /// - `None` if `parent` is virtual or no longer in the table.
    pub fn child(
        &mut self,
        parent: Id,
        name: &[u8],
        ftype: u32,
        ident: Ident,
        nlink: u32,
    ) -> Option<(Id, [u8; HANDLE_LEN])> {
        let anchor_id = match self.nodes.get(&parent)?.kind {
            Kind::Anchor { .. } => parent,
            Kind::Child { anchor, .. } => anchor,
            Kind::Virtual(_) | Kind::VirtualFile(_) => return None,
        };

        if let Some(&existing_id) = self
            .by_path
            .get(&anchor_id)
            .and_then(|m| m.get(&(parent, name.to_vec())))
        {
            let matches = self
                .nodes
                .get(&existing_id)
                .is_some_and(|n| n.ident == ident && n.ftype == ftype);
            if matches {
                self.touch(existing_id);
                return Some((existing_id, self.handle(existing_id)));
            }
            self.forget(existing_id);
        }

        let is_dir = ftype == fsops::TYPE_DIR;
        if !is_dir && nlink > 1 {
            if let Some(id_map) = self.by_ident.get_mut(&anchor_id) {
                id_map.remove(&(ftype, ident));
            }
        } else if let Some(&id) = self
            .by_ident
            .get(&anchor_id)
            .and_then(|m| m.get(&(ftype, ident)))
            && let Some(node) = self.nodes.get(&id)
            && let Kind::Child {
                anchor: old_anchor,
                parent: old_parent,
                name: ref old_name,
            } = node.kind
        {
            debug_assert_eq!(old_anchor, anchor_id);
            let old_name = old_name.clone();
            if !self.is_ancestor(id, parent) && (old_parent != parent || old_name != name) {
                if let Some(pm) = self.by_path.get_mut(&anchor_id) {
                    pm.remove(&(old_parent, old_name));
                    pm.insert((parent, name.to_vec()), id);
                }
                if old_parent != parent {
                    self.unlink_child(old_parent, id);
                    self.link_child(parent, id);
                }
                if let Some(node) = self.nodes.get_mut(&id) {
                    node.kind = Kind::Child {
                        anchor: anchor_id,
                        parent,
                        name: name.to_vec(),
                    };
                }
            }
            self.touch(id);
            return Some((id, self.handle(id)));
        }

        self.touch(parent);
        self.evict_leaf_if_full(parent);
        if !self.nodes.contains_key(&parent) || !self.nodes.contains_key(&anchor_id) {
            return None;
        }
        let id = self.next;
        self.next += 1;
        self.link_child(parent, id);
        self.nodes.insert(
            id,
            Node {
                kind: Kind::Child {
                    anchor: anchor_id,
                    parent,
                    name: name.to_vec(),
                },
                ident,
                ftype,
                prev: None,
                next: None,
            },
        );
        self.lru_push_front(id);
        self.by_path
            .entry(anchor_id)
            .or_default()
            .insert((parent, name.to_vec()), id);
        if is_dir || nlink <= 1 {
            self.by_ident
                .entry(anchor_id)
                .or_default()
                .insert((ftype, ident), id);
        }
        Some((id, self.handle(id)))
    }

    fn anchor_of(&self, id: Id) -> Option<Id> {
        match self.nodes.get(&id)?.kind {
            Kind::Anchor { .. } => Some(id),
            Kind::Child { anchor, .. } => Some(anchor),
            Kind::Virtual(_) | Kind::VirtualFile(_) => None,
        }
    }

    /// Whether `a` is `b` or one of its ancestors.
    fn is_ancestor(&self, a: Id, mut b: Id) -> bool {
        for _ in 0..MAX_DEPTH {
            if a == b {
                return true;
            }
            match self.nodes.get(&b).map(|n| &n.kind) {
                Some(Kind::Child { parent, .. }) => b = *parent,
                _ => return false,
            }
        }
        true
    }

    fn forget_leaf(
        &mut self,
        id: Id,
        anchor: Id,
        parent: Id,
        name: &[u8],
        ident: Ident,
        ftype: u32,
    ) {
        self.lru_remove(id);
        self.nodes.remove(&id);
        self.children_of.remove(&id);
        if let Some(pm) = self.by_path.get_mut(&anchor)
            && pm.get(&(parent, name.to_vec())) == Some(&id)
        {
            pm.remove(&(parent, name.to_vec()));
        }
        if let Some(im) = self.by_ident.get_mut(&anchor)
            && im.get(&(ftype, ident)) == Some(&id)
        {
            im.remove(&(ftype, ident));
        }
        self.unlink_child(parent, id);
    }

    pub fn forget(&mut self, id: Id) {
        let Some(node) = self.nodes.get(&id) else {
            return;
        };
        let Kind::Child {
            anchor,
            parent,
            ref name,
        } = node.kind
        else {
            return;
        };
        let (ident, ftype) = (node.ident, node.ftype);
        if !self.children_of.contains_key(&id) {
            let name = name.clone();
            self.forget_leaf(id, anchor, parent, &name, ident, ftype);
            return;
        }
        let mut doomed = vec![id];
        let mut idx = 0;
        while idx < doomed.len() {
            let p = doomed[idx];
            idx += 1;
            if let Some(children) = self.children_of.get(&p) {
                doomed.extend(children.iter().copied());
            }
        }
        for cid in doomed.into_iter().rev() {
            if let Some(cnode) = self.nodes.get(&cid)
                && let Kind::Child {
                    anchor: ca,
                    parent: cp,
                    ref name,
                } = cnode.kind
            {
                let (cident, cftype, cname) = (cnode.ident, cnode.ftype, name.clone());
                self.forget_leaf(cid, ca, cp, &cname, cident, cftype);
            }
        }
    }

    /// Forget the child node at `(parent, name)`.
    pub fn forget_child(&mut self, parent: Id, name: &[u8]) {
        let Some(anchor_id) = self.anchor_of(parent) else {
            return;
        };
        if let Some(&id) = self
            .by_path
            .get(&anchor_id)
            .and_then(|m| m.get(&(parent, name.to_vec())))
        {
            self.forget(id);
        }
    }

    /// After a rename: move the child at `(from, fname)` to `(to, tname)`.
    pub fn moved_child(
        &mut self,
        from: Id,
        fname: &[u8],
        to: Id,
        tname: &[u8],
        _ftype: u32,
        _ident: Ident,
    ) {
        let (Some(from_anchor), Some(to_anchor)) = (self.anchor_of(from), self.anchor_of(to))
        else {
            return;
        };
        let Some(&id) = self
            .by_path
            .get(&from_anchor)
            .and_then(|m| m.get(&(from, fname.to_vec())))
        else {
            return;
        };
        if self.is_ancestor(id, to) {
            return;
        }
        if let Some(&displaced) = self
            .by_path
            .get(&to_anchor)
            .and_then(|m| m.get(&(to, tname.to_vec())))
            && displaced != id
        {
            self.forget(displaced);
            if !self.nodes.contains_key(&id)
                || !self.nodes.contains_key(&from)
                || !self.nodes.contains_key(&to)
            {
                return;
            }
        }
        if let Some(pm) = self.by_path.get_mut(&from_anchor) {
            pm.remove(&(from, fname.to_vec()));
        }
        if from != to {
            self.unlink_child(from, id);
            self.link_child(to, id);
        }

        let (ident, ftype) = match self.nodes.get_mut(&id) {
            Some(node) if matches!(node.kind, Kind::Child { .. }) => {
                node.kind = Kind::Child {
                    anchor: to_anchor,
                    parent: to,
                    name: tname.to_vec(),
                };
                (node.ident, node.ftype)
            }
            _ => return,
        };
        self.by_path
            .entry(to_anchor)
            .or_default()
            .insert((to, tname.to_vec()), id);

        if from_anchor != to_anchor {
            if let Some(im) = self.by_ident.get_mut(&from_anchor)
                && im.get(&(ftype, ident)) == Some(&id)
            {
                im.remove(&(ftype, ident));
                self.by_ident
                    .entry(to_anchor)
                    .or_default()
                    .insert((ftype, ident), id);
            }
            // Re-home any cached descendants under `id` to `to_anchor`.
            if self.children_of.contains_key(&id) {
                let mut descendants = Vec::new();
                if let Some(children) = self.children_of.get(&id) {
                    descendants.extend(children.iter().copied());
                }
                let mut idx = 0;
                while idx < descendants.len() {
                    let p = descendants[idx];
                    idx += 1;
                    if let Some(children) = self.children_of.get(&p) {
                        descendants.extend(children.iter().copied());
                    }
                }
                for cid in descendants {
                    let Some(cnode) = self.nodes.get_mut(&cid) else {
                        continue;
                    };
                    let key = match &mut cnode.kind {
                        Kind::Child {
                            anchor,
                            parent,
                            name,
                        } => {
                            *anchor = to_anchor;
                            (*parent, name.clone())
                        }
                        _ => continue,
                    };
                    if let Some(pm) = self.by_path.get_mut(&from_anchor) {
                        pm.remove(&key);
                    }
                    self.by_path.entry(to_anchor).or_default().insert(key, cid);
                    if let Some(im) = self.by_ident.get_mut(&from_anchor)
                        && im.get(&(cnode.ftype, cnode.ident)) == Some(&cid)
                    {
                        im.remove(&(cnode.ftype, cnode.ident));
                        self.by_ident
                            .entry(to_anchor)
                            .or_default()
                            .insert((cnode.ftype, cnode.ident), cid);
                    }
                }
            }
        }
        self.touch(id);
    }

    /// The parent directory, as `..` sees it.
    pub fn parent(&self, id: Id) -> Option<Id> {
        match self.kind(id)? {
            Kind::Virtual(v) => Some(v.parent().id()),
            Kind::VirtualFile(_) => Some(VDir::Root.id()),
            Kind::Anchor { key, .. } => Some(key.vdir().id()),
            Kind::Child { parent, .. } => Some(parent),
        }
    }

    pub fn parent_with_handle(&self, id: Id) -> Option<(Id, [u8; HANDLE_LEN])> {
        let p = self.parent(id)?;
        Some((p, self.handle(p)))
    }

    /// Rebuild a real node's path. `None` for virtual nodes and for chains
    /// that no longer reach an anchor.
    pub fn path(&self, id: Id) -> Option<Path> {
        let mut names = Vec::new();
        let mut cur = id;
        for _ in 0..MAX_DEPTH {
            let node = self.nodes.get(&cur)?;
            match &node.kind {
                Kind::Child { parent, name, .. } => {
                    names.push(name.clone());
                    cur = *parent;
                }
                Kind::Anchor { key, target } => {
                    names.reverse();
                    return Some(Path {
                        anchor: cur,
                        anchor_key: key.clone(),
                        anchor_fd: Arc::clone(&target.fd),
                        anchor_pidfd: target.pidfd.clone(),
                        anchor_ident: node.ident,
                        names,
                    });
                }
                Kind::Virtual(_) | Kind::VirtualFile(_) => return None,
            }
        }
        None
    }
}
