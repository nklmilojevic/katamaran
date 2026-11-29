//! Host changes to the shares, dropped from the guest's caches, so the guest
//! can cache entries and attributes for long and still see
//! every change made on the Mac.
//!
//! One FSEvents stream covers every share, started lazily only once the guest
//! actually looks up or lists inside a share, and torn down again once all
//! non-root inodes are forgotten and the share stays idle. High-churn trees
//! such as `~/Library`, `~/.Trash`, and Katamaran's own state directory are
//! excluded at the FSEvents level unless the guest actually looks up inside
//! them (in which case the exclusion is dropped immediately and the stream
//! restarted with zero gap).
//!
//! For each delivered FSEvent, an in-memory directory index built from
//! `GuestCache` filters out paths whose parent directory the guest does not
//! hold before making any `lstat` syscall, avoiding host metadata probes and
//! macOS Sandbox/TCC denials on unrelated directories. For what the guest does
//! hold, it sends the guest kernel (through the agent, to `/dev/kat_fsnotify`;
//! guest/kernel/patches/0005) the FUSE node ids to drop:
//!
//! - a node at a changed path loses its attributes and page cache;
//! - a name whose object may have changed (created, removed, replaced,
//!   renamed, or not the object the guest found there) is expired in its
//!   directory, and the directory's listing with it;
//! - after lost events affecting cached subtrees, every node of the share.
//!
//! Everything is dropped lazily: the guest asks the host again only for
//! what it uses next. Each batch is looked at once more [`RECHECK`] later if
//! the guest performed further lookups in the meantime: a lookup or directory
//! listing that read the host before a change can reach the inode table only
//! after the first look. A change the guest made itself comes back from
//! FSEvents too; it costs the guest one more attribute fetch of that file,
//! and the name keeps its entry when the guest holds the same object by it.
//! (The host cannot tell from what it last sent whether the guest kept it:
//! the guest drops a reply that crossed an invalidation.)

use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use krun::{CachedNode, GuestCache, GuestCacheView};

use crate::fsevents::{self, flag};

mod index;
mod serve;
#[cfg(test)]
mod tests;

pub use index::{DirIndex, everything, plan};
pub use serve::start;

/// How long the guest caches entries and attributes of a share whose host
/// changes are invalidated. Changes made on the Mac reach the guest through
/// FSEvents within tens of milliseconds, so this only bounds how long a
/// missed event could leave something stale.
pub const ENTRY_TIMEOUT: Duration = Duration::from_secs(3600);
pub const ATTR_TIMEOUT: Duration = Duration::from_secs(3600);
/// Failed lookups: a name the Mac creates expires its cached absence.
pub const NEGATIVE_TIMEOUT: Duration = Duration::from_secs(3600);

/// How long the guest may cache a share's entries, attributes and failed
/// lookups.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Timeouts {
    pub entry: Duration,
    pub attr: Duration,
    pub negative: Duration,
}

impl Timeouts {
    /// The long timeouts, unless KATAMARAN_FS_CACHE=0 turns invalidation off
    /// (and leaves libkrun's short ones). KATAMARAN_FS_TIMEOUT and
    /// KATAMARAN_FS_NEGATIVE (seconds) override them, for measuring.
    pub fn from_env() -> Option<Timeouts> {
        Self::parse(|k| std::env::var(k).ok())
    }

    fn parse(var: impl Fn(&str) -> Option<String>) -> Option<Timeouts> {
        if var("KATAMARAN_FS_CACHE").as_deref() == Some("0") {
            return None;
        }
        let secs = |k: &str| {
            var(k)
                .and_then(|v| v.parse::<f64>().ok())
                .and_then(|v| Duration::try_from_secs_f64(v).ok())
        };
        let timeout = secs("KATAMARAN_FS_TIMEOUT");
        Some(Timeouts {
            entry: timeout.unwrap_or(ENTRY_TIMEOUT),
            attr: timeout.unwrap_or(ATTR_TIMEOUT),
            negative: secs("KATAMARAN_FS_NEGATIVE").unwrap_or(NEGATIVE_TIMEOUT),
        })
    }
}

/// The host-side Unix socket libkrun binds for [`kat_proto::FSCACHE_PORT`],
/// next to the control socket.
pub fn socket_path(control_socket: &Path) -> PathBuf {
    control_socket.with_file_name("fscache.sock")
}

/// FSEvents' latency: changes within it arrive together.
const LATENCY: f64 = 0.01;
/// When a batch is looked at again. A directory listing reads the host's
/// attributes for all its entries at once and hands them out over its
/// following requests, so this covers listings that take that long.
pub const RECHECK: Duration = Duration::from_secs(2);
/// How long all shares must hold only their root inode with no activity before
/// the FSEvents stream is stopped.
const IDLE_STOP: Duration = Duration::from_secs(5);
/// `kFSEventStreamEventFlagItemIsHardlink`: a name now links an existing object.
const ITEM_IS_HARDLINK: u32 = 0x10_0000;
/// A name that may now hold another object than the guest found there.
const ENTRY_FLAGS: u32 = flag::ITEM_REMOVED | flag::ITEM_RENAMED | ITEM_IS_HARDLINK;

/// The inodes the guest holds, by host identity.
pub trait Nodes {
    fn get(&self, dev: i32, ino: u64) -> Option<CachedNode>;
    fn all(&self) -> Vec<CachedNode>;
    fn dirs(&self) -> Vec<CachedNode>;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn activity(&self) -> u64;
    fn dir_seq(&self) -> u64;
    fn has_hardlinked(&self) -> bool;
}

impl Nodes for GuestCacheView {
    fn get(&self, dev: i32, ino: u64) -> Option<CachedNode> {
        GuestCacheView::get(self, dev, ino)
    }

    fn all(&self) -> Vec<CachedNode> {
        GuestCacheView::all(self)
    }

    fn dirs(&self) -> Vec<CachedNode> {
        GuestCacheView::dirs(self)
    }

    fn len(&self) -> usize {
        GuestCacheView::len(self)
    }

    fn activity(&self) -> u64 {
        GuestCacheView::activity(self)
    }

    fn dir_seq(&self) -> u64 {
        GuestCacheView::dir_seq(self)
    }

    fn has_hardlinked(&self) -> bool {
        GuestCacheView::has_hardlinked(self)
    }
}

pub struct Share {
    /// The shared host directory.
    pub root: PathBuf,
    pub cache: GuestCache,
}

/// A candidate high-churn directory excluded from FSEvents until the guest
/// actually looks it up.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Exclusion {
    path: PathBuf,
    dev: i32,
    ino: u64,
}

/// Build the initial list of FSEvents exclusions strictly beneath `roots`
/// (high-churn macOS directories like `~/Library` and `~/.Trash`, plus
/// Katamaran's own state/disk directories). Exclusions are dropped dynamically
/// if the guest ever looks up inside one of them.
fn candidate_exclusions(
    roots: &[PathBuf],
    extra: &[PathBuf],
    home: Option<&Path>,
) -> Vec<Exclusion> {
    let home_canon = home.and_then(|h| std::fs::canonicalize(h).ok());
    let mut raw: Vec<PathBuf> = Vec::new();
    if let Some(h) = &home_canon {
        raw.push(h.join("Library"));
        raw.push(h.join(".Trash"));
    }
    for p in extra {
        if let Ok(canon) = std::fs::canonicalize(p)
            && home_canon.as_ref().is_none_or(|h| *h != canon)
        {
            raw.push(canon);
        }
    }

    let mut dirs: Vec<PathBuf> = raw
        .into_iter()
        .filter_map(|p| std::fs::canonicalize(p).ok())
        .filter(|p| {
            std::fs::symlink_metadata(p).is_ok_and(|m| m.is_dir())
                && roots.iter().any(|r| p.starts_with(r) && p != r)
        })
        .collect();
    // Shortest paths first so a parent exclusion subsumes its descendants.
    dirs.sort_by_key(|p| (p.as_os_str().len(), p.clone()));

    let mut out: Vec<Exclusion> = Vec::new();
    for path in dirs {
        if out.iter().any(|existing| {
            path.starts_with(&existing.path)
                || path
                    .as_os_str()
                    .as_encoded_bytes()
                    .eq_ignore_ascii_case(existing.path.as_os_str().as_encoded_bytes())
        }) {
            continue;
        }
        if let Ok(m) = std::fs::symlink_metadata(&path) {
            out.push(Exclusion {
                path,
                dev: m.dev() as i32,
                ino: m.ino(),
            });
            if out.len() >= fsevents::MAX_EXCLUSIONS {
                break;
            }
        }
    }
    out
}

/// Bounded channel depth so a paused or stalled VM cannot grow memory without limit.
const QUEUE_BOUND: usize = 1024;
/// Maximum total events retained across pending `RECHECK` batches before
/// collapsing to a full rescan.
const MAX_RECHECK_EVENTS: usize = 65_536;
/// Write timeout on the guest socket so a stalled/paused guest does not wedge `serve`.
const GUEST_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
/// Read timeout for the guest's `KATF` ready handshake on connect.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);
/// Initial backoff between connect/handshake retries while the guest is booting.
const CONNECT_RETRY_BACKOFF: Duration = Duration::from_millis(25);
/// Maximum backoff between connect/handshake retries while the guest is booting.
const CONNECT_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(1);
/// Consecutive connect/handshake failures (~35s with 25ms base backoff) before logging a warning.
const CONNECT_WARN_AFTER_FAILURES: u32 = 40;

type NeedGuest = Arc<(Mutex<bool>, Condvar)>;

pub(super) enum Input {
    Guest(UnixStream),
    Fs(Vec<fsevents::Event>),
    Overflow,
    Wake,
}

pub(super) trait CacheHooks {
    fn arm_activity(&self, share: usize);
    fn disarm_activity(&self, share: usize);
    fn arm_dir_change(&self, share: usize);
    fn disarm_dir_change(&self, share: usize);
}

struct RealHooks<'a>(&'a [Share]);

impl CacheHooks for RealHooks<'_> {
    fn arm_activity(&self, share: usize) {
        self.0[share].cache.arm_activity();
    }
    fn disarm_activity(&self, share: usize) {
        self.0[share].cache.disarm_activity();
    }
    fn arm_dir_change(&self, share: usize) {
        self.0[share].cache.arm_dir_change();
    }
    fn disarm_dir_change(&self, share: usize) {
        self.0[share].cache.disarm_dir_change();
    }
}
