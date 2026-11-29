use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use kat_proto::FsOp;

use crate::fsevents::{self, flag};

use super::reconcile::canonicalize_or_ancestor;
use super::{EXCLUDE, MAX_CHILDREN_PER_DIR, MAX_WATCHES, WATCH_SLACK};

/// What a path was when last looked at: enough to tell what changed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Meta {
    pub(super) ino: u64,
    pub(super) dir: bool,
    pub(super) file: bool,
    pub(super) size: u64,
    pub(super) mtime: (i64, i64),
    pub(super) ctime: (i64, i64),
    pub(super) mode: u32,
    pub(super) owner: (u32, u32),
    pub(super) born: (i64, i64),
}

pub(super) fn unix_time(t: SystemTime) -> (i64, i64) {
    t.duration_since(UNIX_EPOCH).map_or((0, 0), |d| {
        (d.as_secs() as i64, i64::from(d.subsec_nanos()))
    })
}

impl Meta {
    pub(super) fn of(m: &std::fs::Metadata) -> Meta {
        Meta {
            ino: m.ino(),
            dir: m.is_dir(),
            file: m.is_file(),
            size: m.size(),
            mtime: (m.mtime(), m.mtime_nsec()),
            ctime: (m.ctime(), m.ctime_nsec()),
            mode: m.mode(),
            owner: (m.uid(), m.gid()),
            born: m.created().map_or((0, 0), unix_time),
        }
    }

    pub(super) fn at(path: &Path) -> Option<Meta> {
        std::fs::symlink_metadata(path).ok().map(|m| Meta::of(&m))
    }

    /// The change from `self` to `new`, the same object. A directory's times
    /// move with its entries, which Linux does not report on it.
    /// What `self`, first seen after the guest began watching at `since`,
    /// was before the changes made since then (None: it was not there).
    pub(super) fn before(&self, since: (i64, i64)) -> Option<Option<Meta>> {
        if self.born >= since {
            Some(None)
        } else if self.mtime >= since {
            Some(Some(Meta {
                mtime: (0, 0),
                ..*self
            }))
        } else if self.ctime >= since {
            Some(Some(Meta {
                ctime: (0, 0),
                ..*self
            }))
        } else {
            None
        }
    }

    pub(super) fn change(&self, new: &Meta) -> Option<FsOp> {
        let attrs = (self.mode, self.owner) != (new.mode, new.owner);
        if new.dir {
            attrs.then_some(FsOp::Attrib)
        } else if self.size != new.size || self.mtime != new.mtime {
            Some(FsOp::Modify)
        } else if attrs || self.ctime != new.ctime {
            Some(FsOp::Attrib)
        } else {
            None
        }
    }
}

/// A watched host path.
#[derive(Default)]
pub(super) struct Node {
    /// Guest watch ids on it (normally one: the kernel keeps one per inode).
    pub(super) ids: Vec<u64>,
    pub(super) dir: bool,
    pub(super) meta: Option<Meta>,
    /// A watched directory's entries.
    pub(super) children: HashMap<OsString, Meta>,
    /// True when the directory had more entries than `max_children`.
    pub(super) children_truncated: bool,
    /// When the guest began watching (less the slack).
    pub(super) since: (i64, i64),
    /// Entries (and the path itself) not looked at since the snapshot was
    /// taken: one may have changed after the guest's watch and before the
    /// snapshot, so the snapshot already shows the change.
    pub(super) fresh: HashSet<OsString>,
    pub(super) fresh_self: bool,
}

pub(super) fn list(dir: &Path, max_children: usize) -> (HashMap<OsString, Meta>, bool) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return (HashMap::new(), false);
    };
    let mut out = HashMap::new();
    let mut truncated = false;
    for entry in entries.flatten() {
        let Some(meta) = entry.metadata().ok().map(|m| Meta::of(&m)) else {
            continue;
        };
        if out.len() >= max_children {
            truncated = true;
            break;
        }
        out.insert(entry.file_name(), meta);
    }
    (out, truncated)
}

/// A changed path: what it was and is.
pub(super) struct Change {
    /// The watched directory it is in, if the change is reported by name.
    pub(super) parent: Option<PathBuf>,
    pub(super) path: PathBuf,
    pub(super) old: Option<Meta>,
    pub(super) new: Option<Meta>,
    pub(super) flags: u32,
    /// Until when a path gone without a removed or renamed flag may be held.
    pub(super) hold: Option<Instant>,
    /// True when `parent` had `children_truncated` and this entry was not in `children`.
    pub(super) unindexed: bool,
}

/// A watched path that went without a removed or renamed flag: the event
/// that named it predates the change, and a rename's events may still come.
pub(super) struct Held {
    pub(super) parent: Option<PathBuf>,
    pub(super) path: PathBuf,
    pub(super) old: Meta,
    pub(super) until: Instant,
}

impl Change {
    /// The object that left the path, if one did.
    pub(super) fn left(&self) -> Option<Meta> {
        self.old.filter(|o| self.new.is_none_or(|n| n.ino != o.ino))
    }

    /// The object that arrived at the path, if one did.
    pub(super) fn arrived(&self) -> Option<Meta> {
        if self.unindexed && (self.flags & (flag::ITEM_CREATED | flag::ITEM_RENAMED) == 0) {
            return None;
        }
        self.new.filter(|n| self.old.is_none_or(|o| o.ino != n.ino))
    }
}

pub(super) struct State {
    pub(super) shares: Vec<(String, PathBuf)>,
    pub(super) watches: HashMap<u64, PathBuf>,
    pub(super) nodes: HashMap<PathBuf, Node>,
    pub(super) cookie: u32,
    pub(super) held: Vec<Held>,
    /// Objects just reported moved out with no destination seen: inode,
    /// cookie and until when a destination in a later batch gets the cookie.
    pub(super) moved_out: Vec<(u64, u32, Instant)>,
    pub(super) max_children: usize,
}

pub(super) struct BatchTargets {
    pub(super) named: Vec<(PathBuf, OsString)>,
    pub(super) selves: Vec<PathBuf>,
    pub(super) flags: HashMap<PathBuf, u32>,
    pub(super) rescan: HashSet<PathBuf>,
}

impl State {
    pub(super) fn new(shares: Vec<(String, PathBuf)>) -> State {
        State {
            shares,
            watches: HashMap::new(),
            nodes: HashMap::new(),
            cookie: 0,
            held: Vec::new(),
            moved_out: Vec::new(),
            max_children: MAX_CHILDREN_PER_DIR,
        }
    }

    /// When the first held path is due to be reported deleted.
    pub(super) fn held_until(&self) -> Option<Instant> {
        self.held.iter().map(|h| h.until).min()
    }

    /// The host path of a guest path, as the host spells it.
    pub(super) fn host_path(&self, guest: &str) -> Option<PathBuf> {
        self.shares.iter().find_map(|(g, h)| {
            let rest = guest.strip_prefix(g.trim_end_matches('/'))?;
            let rest = match rest {
                "" => "",
                r => r.strip_prefix('/')?,
            };
            let mut rel = PathBuf::new();
            for comp in Path::new(rest).components() {
                match comp {
                    Component::Normal(c) => rel.push(c),
                    Component::CurDir => {}
                    Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                        return None;
                    }
                }
            }
            let root = std::fs::canonicalize(h).ok()?;
            let host = if rel.as_os_str().is_empty() {
                root.clone()
            } else {
                root.join(&rel)
            };
            let resolved = canonicalize_or_ancestor(&host)?;
            resolved.starts_with(&root).then_some(resolved)
        })
    }

    /// Returns the host path if it was not watched before (or upgraded to a dir).
    pub(super) fn watch(&mut self, id: u64, dir: bool, guest: &str) -> Option<PathBuf> {
        let path = self.host_path(guest)?;
        self.unwatch(id);
        if self.watches.len() >= MAX_WATCHES {
            return None;
        }
        let since = unix_time(
            SystemTime::now()
                .checked_sub(WATCH_SLACK)
                .unwrap_or(UNIX_EPOCH),
        );
        if let Some(node) = self.nodes.get_mut(&path) {
            self.watches.insert(id, path.clone());
            node.ids.push(id);
            if dir && !node.dir {
                let (children, truncated) = list(&path, self.max_children);
                node.dir = true;
                node.children = children;
                node.children_truncated = truncated;
                node.fresh = node.children.keys().cloned().collect();
                node.meta = Meta::at(&path);
                node.since = since;
                node.fresh_self = true;
                return Some(path);
            }
            return None;
        }
        if self.nodes.len() >= MAX_WATCHES {
            return None;
        }
        self.watches.insert(id, path.clone());
        let (children, children_truncated) = if dir {
            list(&path, self.max_children)
        } else {
            (HashMap::new(), false)
        };
        let node = Node {
            ids: vec![id],
            dir,
            meta: Meta::at(&path),
            since,
            fresh: children.keys().cloned().collect(),
            fresh_self: true,
            children,
            children_truncated,
        };
        self.nodes.insert(path.clone(), node);
        Some(path)
    }

    pub(super) fn unwatch(&mut self, id: u64) -> bool {
        let Some(path) = self.watches.remove(&id) else {
            return false;
        };
        let Some(node) = self.nodes.get_mut(&path) else {
            return false;
        };
        node.ids.retain(|&i| i != id);
        if node.ids.is_empty() {
            self.nodes.remove(&path);
            return true;
        }
        false
    }

    pub(super) fn reset(&mut self) -> bool {
        let had = !self.nodes.is_empty();
        self.watches.clear();
        self.nodes.clear();
        self.held.clear();
        self.moved_out.clear();
        had
    }

    /// The fewest directories whose trees hold every watched path.
    pub(super) fn roots(&self) -> Vec<String> {
        let mut dirs: Vec<&Path> = self
            .nodes
            .iter()
            .filter_map(|(p, n)| if n.dir { Some(p.as_path()) } else { p.parent() })
            .collect();
        dirs.sort();
        dirs.dedup();
        let mut roots: Vec<&Path> = Vec::new();
        for d in dirs {
            if !roots.last().is_some_and(|r| d.starts_with(r)) {
                roots.push(d);
            }
        }
        roots.iter().map(|r| r.display().to_string()).collect()
    }

    /// Noisy trees under the roots that nothing watched is in.
    pub(super) fn exclusions(&self, roots: &[String]) -> Vec<String> {
        roots
            .iter()
            .flat_map(|r| EXCLUDE.iter().map(move |e| Path::new(r).join(e)))
            .filter(|ex| ex.is_dir() && !self.nodes.keys().any(|p| p.starts_with(ex)))
            .map(|ex| ex.display().to_string())
            .take(fsevents::MAX_EXCLUSIONS)
            .collect()
    }

    pub(super) fn next_cookie(&mut self) -> u32 {
        self.cookie = self.cookie.wrapping_add(1).max(1);
        self.cookie
    }
}
