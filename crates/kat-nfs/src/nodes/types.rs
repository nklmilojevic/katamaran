use std::os::fd::OwnedFd;
use std::sync::Arc;

pub type Id = u64;
pub type Ident = (u64, u64);

pub const HANDLE_LEN: usize = 16;
/// Maximum dynamic nodes kept in the table before leaf-LRU eviction runs.
pub const MAX_NODES: usize = 65_536;
/// Deepest path rebuilt; deeper (or cyclic) chains answer `STALE`.
pub(super) const MAX_DEPTH: usize = 4096;
pub(super) const FIRST_DYNAMIC: Id = 16;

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
pub(super) fn fixed(id: Id) -> bool {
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
    pub(super) prev: Option<Id>,
    pub(super) next: Option<Id>,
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
