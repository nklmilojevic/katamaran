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

use std::collections::HashMap;
use std::os::fd::OwnedFd;
use std::sync::Arc;

use crate::fsops;

pub type Id = u64;
pub type Ident = (u64, u64);

pub const HANDLE_LEN: usize = 16;
/// Maximum dynamic nodes kept in the table before leaf-LRU eviction runs.
pub const MAX_NODES: usize = 65_536;
/// Deepest path rebuilt; deeper (or cyclic) chains answer `STALE`.
const MAX_DEPTH: usize = 4096;
const FIRST_DYNAMIC: Id = 16;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum VDir {
    Root = 1,
    Docker = 2,
    Volumes = 3,
    Containers = 4,
    Machines = 5,
}

impl VDir {
    pub const ALL: [VDir; 5] = [
        VDir::Root,
        VDir::Docker,
        VDir::Volumes,
        VDir::Containers,
        VDir::Machines,
    ];

    pub fn id(self) -> Id {
        self as Id
    }

    pub fn from_id(id: Id) -> Option<VDir> {
        VDir::ALL.into_iter().find(|v| v.id() == id)
    }

    pub fn parent(self) -> VDir {
        match self {
            VDir::Root | VDir::Docker | VDir::Machines => VDir::Root,
            VDir::Volumes | VDir::Containers => VDir::Docker,
        }
    }

    /// Fixed subdirectories, by name.
    pub fn subdirs(self) -> &'static [(&'static str, VDir)] {
        match self {
            VDir::Root => &[("docker", VDir::Docker), ("machines", VDir::Machines)],
            VDir::Docker => &[("containers", VDir::Containers), ("volumes", VDir::Volumes)],
            _ => &[],
        }
    }
}

/// Empty read-only files in the root: their names tell Spotlight never to
/// index the mount.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum VFile {
    NeverIndex = 6,
    NeverIndexUnlessRootfs = 7,
    NeverIndexDash = 8,
}

impl VFile {
    pub const ALL: [VFile; 3] = [
        VFile::NeverIndex,
        VFile::NeverIndexUnlessRootfs,
        VFile::NeverIndexDash,
    ];

    pub fn id(self) -> Id {
        self as Id
    }

    pub fn from_id(id: Id) -> Option<VFile> {
        VFile::ALL.into_iter().find(|f| f.id() == id)
    }

    pub fn name(self) -> &'static str {
        match self {
            VFile::NeverIndex => ".metadata_never_index",
            VFile::NeverIndexUnlessRootfs => ".metadata_never_index_unless_rootfs",
            VFile::NeverIndexDash => ".metadata-never-index",
        }
    }

    /// The files in a virtual directory.
    pub fn in_dir(v: VDir) -> &'static [VFile] {
        match v {
            VDir::Root => &VFile::ALL,
            _ => &[],
        }
    }
}

/// Whether `id` is a fixed node, the same in every instance.
fn fixed(id: Id) -> bool {
    VDir::from_id(id).is_some() || VFile::from_id(id).is_some()
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum AnchorKey {
    Volume(String),
    Container(String),
    Machine(String),
}

impl AnchorKey {
    pub fn vdir(&self) -> VDir {
        match self {
            AnchorKey::Volume(_) => VDir::Volumes,
            AnchorKey::Container(_) => VDir::Containers,
            AnchorKey::Machine(_) => VDir::Machines,
        }
    }

    pub fn name(&self) -> &str {
        match self {
            AnchorKey::Volume(n) | AnchorKey::Container(n) | AnchorKey::Machine(n) => n,
        }
    }

    pub fn for_vdir(v: VDir, name: &str) -> Option<AnchorKey> {
        match v {
            VDir::Volumes => Some(AnchorKey::Volume(name.into())),
            VDir::Containers => Some(AnchorKey::Container(name.into())),
            VDir::Machines => Some(AnchorKey::Machine(name.into())),
            _ => None,
        }
    }
}

/// A pinned anchor directory descriptor (plus optional container `pidfd` and
/// container instance tag).
#[derive(Clone, Debug)]
pub struct AnchorTarget {
    pub fd: Arc<OwnedFd>,
    pub pidfd: Option<Arc<OwnedFd>>,
    pub instance_tag: Option<String>,
}

#[derive(Clone, Debug)]
pub enum Kind {
    Virtual(VDir),
    VirtualFile(VFile),
    Anchor {
        key: AnchorKey,
        target: AnchorTarget,
    },
    Child {
        anchor: Id,
        parent: Id,
        name: Vec<u8>,
    },
}

#[derive(Clone, Debug)]
pub struct Node {
    pub kind: Kind,
    pub ident: Ident,
    pub ftype: u32,
    children: u32,
    prev: Option<Id>,
    next: Option<Id>,
}

/// Where a real node lives: a pinned anchor descriptor and the names below it.
#[derive(Debug)]
pub struct Path {
    pub anchor: Id,
    pub anchor_key: AnchorKey,
    pub anchor_fd: Arc<OwnedFd>,
    pub anchor_pidfd: Option<Arc<OwnedFd>>,
    pub anchor_ident: Ident,
    pub names: Vec<Vec<u8>>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum HandleError {
    /// Not one of ours at all.
    Bad,
    /// Ours, but from another instance or forgotten.
    Stale,
}

pub struct Nodes {
    instance: u64,
    nodes: HashMap<Id, Node>,
    /// Per-anchor `(ftype, ident) -> Id`, ONLY for directories (`S_IFDIR`) and
    /// single-link files (`nlink <= 1`).
    by_ident: HashMap<Id, HashMap<(u32, Ident), Id>>,
    /// Per-anchor `(parent, name) -> Id` for every `Kind::Child` under `anchor`.
    by_path: HashMap<Id, HashMap<(Id, Vec<u8>), Id>>,
    anchors: HashMap<AnchorKey, Id>,
    /// Intrusive O(1) doubly-linked LRU of `Kind::Child` leaves (`children == 0`).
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
            .is_some_and(|n| matches!(n.kind, Kind::Child { .. }) && n.children == 0);
        if is_leaf && self.lru_head != Some(id) {
            self.lru_remove(id);
            self.lru_push_front(id);
        }
    }

    fn inc_children(&mut self, parent_id: Id) {
        let Some(p) = self.nodes.get_mut(&parent_id) else {
            return;
        };
        let was_leaf = matches!(p.kind, Kind::Child { .. }) && p.children == 0;
        p.children = p.children.saturating_add(1);
        if was_leaf {
            self.lru_remove(parent_id);
        }
    }

    fn dec_children(&mut self, parent_id: Id) {
        let Some(p) = self.nodes.get_mut(&parent_id) else {
            return;
        };
        p.children = p.children.saturating_sub(1);
        if matches!(p.kind, Kind::Child { .. }) && p.children == 0 {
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
                children: 0,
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
        if let Some(children) = self.by_path.remove(&anchor_id) {
            for (_, child_id) in children {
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
                self.dec_children(old_parent);
                self.inc_children(parent);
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
        self.inc_children(parent);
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
                children: 0,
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
        self.dec_children(parent);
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
        let (ident, ftype, has_children) = (node.ident, node.ftype, node.children > 0);
        if !has_children {
            let name = name.clone();
            self.forget_leaf(id, anchor, parent, &name, ident, ftype);
            return;
        }
        let mut doomed = vec![id];
        if let Some(pm) = self.by_path.get(&anchor) {
            let mut idx = 0;
            while idx < doomed.len() {
                let p = doomed[idx];
                idx += 1;
                for (&(child_parent, _), &child_id) in pm {
                    if child_parent == p {
                        doomed.push(child_id);
                    }
                }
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
        }
        if let Some(pm) = self.by_path.get_mut(&from_anchor) {
            pm.remove(&(from, fname.to_vec()));
        }
        self.dec_children(from);
        self.inc_children(to);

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
            let mut moved_descendants = Vec::new();
            if let Some(pm) = self.by_path.get(&from_anchor) {
                let mut queue = vec![id];
                let mut idx = 0;
                while idx < queue.len() {
                    let p = queue[idx];
                    idx += 1;
                    for (&(cp, ref cn), &cid) in pm {
                        if cp == p {
                            queue.push(cid);
                            moved_descendants.push((cp, cn.clone(), cid));
                        }
                    }
                }
            }
            for (cp, cn, cid) in moved_descendants {
                if let Some(pm) = self.by_path.get_mut(&from_anchor) {
                    pm.remove(&(cp, cn.clone()));
                }
                self.by_path
                    .entry(to_anchor)
                    .or_default()
                    .insert((cp, cn), cid);
                if let Some(cnode) = self.nodes.get_mut(&cid) {
                    if let Kind::Child { anchor, .. } = &mut cnode.kind {
                        *anchor = to_anchor;
                    }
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

#[cfg(test)]
mod tests {
    use super::*;

    const REG: u32 = fsops::TYPE_REG;
    const DIR: u32 = fsops::TYPE_DIR;

    fn vol(n: &str) -> AnchorKey {
        AnchorKey::Volume(n.into())
    }

    fn dummy_target() -> AnchorTarget {
        let fd = fsops::open_root_dir(std::path::Path::new("/")).unwrap();
        AnchorTarget {
            fd: Arc::new(fd),
            pidfd: None,
            instance_tag: None,
        }
    }

    fn tagged_target(tag: &str) -> AnchorTarget {
        let fd = fsops::open_root_dir(std::path::Path::new("/")).unwrap();
        AnchorTarget {
            fd: Arc::new(fd),
            pidfd: None,
            instance_tag: Some(tag.into()),
        }
    }

    #[test]
    fn virtual_handles_survive_restarts() {
        let a = Nodes::new(7);
        let b = Nodes::new(8);
        let h = a.handle(VDir::Volumes.id());
        assert_eq!(&h[..8], &[0; 8]);
        assert_eq!(b.resolve(&h), Ok(VDir::Volumes.id()));
        assert_eq!(b.resolve(&[0; 15]), Err(HandleError::Bad));
        let mut bad = [0u8; 16];
        bad[15] = 99;
        assert_eq!(b.resolve(&bad), Err(HandleError::Bad));
    }

    #[test]
    fn dynamic_handles_are_per_instance() {
        let mut a = Nodes::new(7);
        let (v, h) = a.anchor(vol("db"), dummy_target(), (1, 2), DIR);
        assert_eq!(a.resolve(&h), Ok(v));
        assert_eq!(Nodes::new(8).resolve(&h), Err(HandleError::Stale));
        a.forget(v); // anchors are not forgotten via Child forget
        assert_eq!(a.resolve(&h), Ok(v));
    }

    #[test]
    fn paths_rebuild_through_parents() {
        let mut n = Nodes::new(1);
        let (v, _) = n.anchor(vol("db"), dummy_target(), (1, 2), DIR);
        let (d, _) = n.child(v, b"dir", DIR, (1, 3), 2).unwrap();
        let (f, _) = n.child(d, b"file", REG, (1, 4), 1).unwrap();
        let p = n.path(f).unwrap();
        assert_eq!(p.anchor, v);
        assert_eq!(p.names, vec![b"dir".to_vec(), b"file".to_vec()]);
        assert_eq!(n.path(v).unwrap().names, Vec::<Vec<u8>>::new());
        assert!(n.path(VDir::Root.id()).is_none());
        assert_eq!(n.parent(f), Some(d));
        assert_eq!(n.parent(v), Some(VDir::Volumes.id()));
        assert_eq!(n.parent(VDir::Volumes.id()), Some(VDir::Docker.id()));
        assert_eq!(n.parent(VDir::Root.id()), Some(VDir::Root.id()));
    }

    #[test]
    fn same_inode_keeps_its_node_and_follows_renames() {
        let mut n = Nodes::new(1);
        let (v, _) = n.anchor(vol("a"), dummy_target(), (1, 1), DIR);
        let (d1, _) = n.child(v, b"d1", DIR, (1, 2), 2).unwrap();
        let (d2, _) = n.child(v, b"d2", DIR, (1, 3), 2).unwrap();
        let (f, _) = n.child(d1, b"f", REG, (1, 4), 1).unwrap();
        // Renamed by someone else and looked up again under the new name.
        assert_eq!(n.child(d2, b"g", REG, (1, 4), 1).unwrap().0, f);
        assert_eq!(
            n.path(f).unwrap().names,
            vec![b"d2".to_vec(), b"g".to_vec()]
        );
        // A rename we made moves the whole subtree.
        n.moved_child(v, b"d2", d1, b"inner", DIR, (1, 3));
        assert_eq!(
            n.path(f).unwrap().names,
            vec![b"d1".to_vec(), b"inner".to_vec(), b"g".to_vec()]
        );
        assert_eq!(n.parent(d2), Some(d1));
    }

    #[test]
    fn moves_that_would_make_cycles_are_ignored() {
        let mut n = Nodes::new(1);
        let (v, _) = n.anchor(vol("a"), dummy_target(), (1, 1), DIR);
        let (d, _) = n.child(v, b"d", DIR, (1, 2), 2).unwrap();
        let (sub, _) = n.child(d, b"sub", DIR, (1, 3), 2).unwrap();
        // `d` seen again inside its own subtree (a bind mount of itself).
        assert_eq!(n.child(sub, b"again", DIR, (1, 2), 2).unwrap().0, d);
        assert_eq!(n.path(d).unwrap().names, vec![b"d".to_vec()]);
        n.moved_child(v, b"d", sub, b"x", DIR, (1, 2));
        assert_eq!(n.path(d).unwrap().names, vec![b"d".to_vec()]);
    }

    #[test]
    fn recreating_anchor_retires_old_handles() {
        let mut n = Nodes::new(1);
        let (v1, hv1) = n.anchor(vol("data"), dummy_target(), (1, 9), DIR);
        let (d1, hd1) = n.child(v1, b"sub", DIR, (1, 11), 2).unwrap();
        let (_, hf1) = n.child(d1, b"file", REG, (1, 12), 1).unwrap();

        // Recreating volume with a new inode retires v1 and all its children.
        let (v2, hv2) = n.anchor(vol("data"), dummy_target(), (1, 10), DIR);
        assert_ne!(v2, v1);
        assert_ne!(hv2, hv1);
        assert_eq!(n.resolve(&hv1), Err(HandleError::Stale));
        assert_eq!(n.resolve(&hd1), Err(HandleError::Stale));
        assert_eq!(n.resolve(&hf1), Err(HandleError::Stale));
        assert_eq!(n.resolve(&hv2), Ok(v2));

        // Recreating container with same inode but new instance_tag also retires old anchor.
        let (c1, hc1) = n.anchor(
            AnchorKey::Container("web".into()),
            tagged_target("id-old"),
            (2, 1),
            DIR,
        );
        let (_, hcf1) = n.child(c1, b"app", REG, (2, 2), 1).unwrap();
        let (c2, hc2) = n.anchor(
            AnchorKey::Container("web".into()),
            tagged_target("id-new"),
            (2, 1),
            DIR,
        );
        assert_ne!(c2, c1);
        assert_ne!(hc2, hc1);
        assert_eq!(n.resolve(&hc1), Err(HandleError::Stale));
        assert_eq!(n.resolve(&hcf1), Err(HandleError::Stale));
        assert_eq!(n.resolve(&hc2), Ok(c2));
    }

    #[test]
    fn by_ident_isolated_across_anchors_and_hard_links() {
        let mut n = Nodes::new(1);
        let (v, hv) = n.anchor(vol("data"), dummy_target(), (1, 9), DIR);
        let (c, hc) = n.anchor(
            AnchorKey::Container("web".into()),
            tagged_target("cid-1"),
            (2, 1),
            DIR,
        );
        // Container mounts the volume at /data: must NOT reuse volume anchor Id!
        let (c_data, hc_data) = n.child(c, b"data", DIR, (1, 9), 2).unwrap();
        assert_ne!(c_data, v);
        assert_eq!(n.parent(c_data), Some(c));
        assert!(matches!(n.kind(v), Some(Kind::Anchor { .. })));

        // Retiring container leaves volume intact.
        n.retire_anchor_id(c);
        assert_eq!(n.resolve(&hc), Err(HandleError::Stale));
        assert_eq!(n.resolve(&hc_data), Err(HandleError::Stale));
        assert_eq!(n.resolve(&hv), Ok(v));

        // Hard links (nlink > 1) keep independent (parent, name) entries.
        let (a, ha) = n.child(v, b"a", REG, (1, 50), 2).unwrap();
        let (b, hb) = n.child(v, b"b", REG, (1, 50), 2).unwrap();
        assert_ne!(a, b);
        n.forget_child(v, b"b");
        assert_eq!(n.resolve(&hb), Err(HandleError::Stale));
        assert_eq!(n.resolve(&ha), Ok(a));

        // Same (dev, ino) reused with a different ftype retires old node.
        let (f, hf) = n.child(v, b"reused", REG, (1, 99), 1).unwrap();
        let (d, hd) = n.child(v, b"reused", DIR, (1, 99), 2).unwrap();
        assert_ne!(f, d);
        assert_eq!(n.resolve(&hf), Err(HandleError::Stale));
        assert_eq!(n.resolve(&hd), Ok(d));
    }

    #[test]
    fn forgotten_and_orphaned_nodes() {
        let mut n = Nodes::new(1);
        let (v, _) = n.anchor(vol("a"), dummy_target(), (1, 1), DIR);
        let (f, h) = n.child(v, b"f", REG, (1, 2), 1).unwrap();
        assert_eq!(n.resolve(&h), Ok(f));
        n.forget_child(v, b"f");
        assert_eq!(n.resolve(&h), Err(HandleError::Stale));
        assert_eq!(n.child(999, b"x", REG, (1, 5), 1), None);
    }

    #[test]
    fn leaf_lru_evicts_leaves_without_breaking_parents_or_anchors() {
        let mut n = Nodes::with_capacity(1, 4);
        let (v, hv) = n.anchor(vol("a"), dummy_target(), (1, 1), DIR);
        let (d, hd) = n.child(v, b"d", DIR, (1, 2), 2).unwrap();
        let (_, hf1) = n.child(d, b"f1", REG, (1, 3), 1).unwrap();
        let (f2, hf2) = n.child(v, b"f2", REG, (1, 4), 1).unwrap();
        assert_eq!(n.len(), 4);

        // Inserting f3 evicts oldest leaf f1, leaving anchor v, interior dir d, f2, and f3 valid.
        let (f3, hf3) = n.child(v, b"f3", REG, (1, 5), 1).unwrap();
        assert_eq!(n.len(), 4);
        assert_eq!(n.instance(), 1);
        assert_eq!(n.resolve(&hf1), Err(HandleError::Stale));
        assert_eq!(n.resolve(&hv), Ok(v));
        assert_eq!(n.resolve(&hd), Ok(d));
        assert_eq!(n.resolve(&hf2), Ok(f2));
        assert_eq!(n.resolve(&hf3), Ok(f3));
        assert_eq!(n.resolve(&n.handle(VDir::Root.id())), Ok(VDir::Root.id()));
    }
}
