//! File changes on the Mac, sent to the guest for the paths guest processes
//! watch with inotify.
//!
//! The guest kernel reports each virtio-fs inode a guest process watches
//! (`FsWatch`, ref-counted in the kernel, so one id per watched inode).
//! This watches the same paths with FSEvents, one stream per directory of
//! the smallest set covering them all, keeps a snapshot (inode, size, times,
//! mode, owner) of each watched directory's entries and of each watched
//! path, and on every FSEvents batch compares the named entries with the
//! snapshot to tell what happened: FSEvents' own flags accumulate and only
//! say where to look. The result goes to the guest as `FsEvents`, by watch
//! id and child name; the guest kernel raises the inotify events and drops
//! its caches.
//!
//! Streams always start from now: a stream started from an older event id
//! replays FSEvents' history, which can take seconds. A change made between
//! the guest's watch and its stream going live is found instead by looking
//! at each newly watched path once more shortly after (see `Node::fresh`).
//!
//! An event can also come late: the path it names may already be renamed by
//! the time it is looked at, and FSEvents says so only in its next batch. A
//! path gone without a removed or renamed flag is held until its own event,
//! or its object turning up elsewhere, tells which it was (see `Held`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ffi::OsString;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use kat_proto::{FsEvent, FsOp, Msg};

use crate::fsevents::{self, Stream, flag};
use crate::lifecycle::Control;

/// FSEvents' latency: changes within it arrive together.
const LATENCY: f64 = 0.01;
/// A burst of watch changes updates the streams once, this long after the first.
const RESTART_DELAY: Duration = Duration::from_millis(5);
/// A newly watched path is looked at again this long after the watch, once
/// its stream is up and FSEvents has delivered what it saw before.
const RESCAN_DELAY: Duration = Duration::from_millis(30);
/// A path gone without saying why is reported deleted this long after, unless
/// FSEvents' following events show it renamed first. Also how long a rename
/// split across batches keeps its cookie for the destination.
const HOLD: Duration = Duration::from_millis(50);
/// Maximum serialized `FsEvent` bytes per `Msg::FsEvents` frame.
const MAX_EVENT_BYTES: usize = kat_proto::MAX_FRAME - kat_proto::HEADER;
/// Maximum queued FSEvents batches before coalescing to a full rescan.
const MAX_INPUT_QUEUE: usize = 2048;
/// Maximum watched paths/ids tracked at once.
const MAX_WATCHES: usize = 16_384;
/// Maximum directory entries indexed per watched directory.
const MAX_CHILDREN_PER_DIR: usize = 32_768;
/// Maximum held paths waiting for late rename resolution.
const MAX_HELD: usize = 4096;
/// Maximum cross-batch rename cookies retained.
const MAX_MOVED_OUT: usize = 4096;
/// A guest watch is set this long before the host hears of it, at most.
const WATCH_SLACK: Duration = Duration::from_millis(50);
/// Noisy trees left out of the streams unless a guest process watches inside them.
const EXCLUDE: [&str; 2] = [".git/objects", "node_modules/.cache"];

pub struct Watcher {
    queue: Arc<FsQueue>,
    thread: Option<JoinHandle<()>>,
}

enum ControlMsg {
    Watch { id: u64, dir: bool, path: String },
    Unwatch(u64),
    Reset,
}

#[derive(Default)]
struct InputQueue {
    reset_pending: bool,
    unwatches: BTreeSet<u64>,
    watches: BTreeMap<u64, (bool, String)>,
    fs: VecDeque<Vec<fsevents::Event>>,
    rescan_all: bool,
    stop: bool,
}

#[derive(Default)]
struct FsQueue {
    state: Mutex<InputQueue>,
    cv: Condvar,
}

impl FsQueue {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn push_control(&self, msg: ControlMsg) {
        let mut q = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if q.stop {
            return;
        }
        match msg {
            ControlMsg::Reset => {
                q.reset_pending = true;
                q.unwatches.clear();
                q.watches.clear();
            }
            ControlMsg::Unwatch(id) => {
                q.watches.remove(&id);
                if !q.reset_pending {
                    if q.unwatches.len() < MAX_WATCHES * 2 || q.unwatches.contains(&id) {
                        q.unwatches.insert(id);
                    } else {
                        eprintln!(
                            "katamaran: fswatch unwatch queue full ({}), dropping unwatch {id}",
                            MAX_WATCHES * 2
                        );
                    }
                }
            }
            ControlMsg::Watch { id, dir, path } => {
                q.unwatches.remove(&id);
                if q.watches.contains_key(&id) || q.watches.len() < MAX_WATCHES {
                    q.watches.insert(id, (dir, path));
                } else {
                    eprintln!(
                        "katamaran: fswatch watch queue full ({MAX_WATCHES}), dropping watch {id}"
                    );
                }
            }
        }
        self.cv.notify_one();
    }

    fn push_fs(&self, events: Vec<fsevents::Event>) {
        if events.is_empty() {
            return;
        }
        let mut q = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if q.stop {
            return;
        }
        if q.fs.len() >= MAX_INPUT_QUEUE {
            q.rescan_all = true;
        } else {
            q.fs.push_back(events);
        }
        self.cv.notify_one();
    }

    fn stop(&self) {
        let mut q = self.state.lock().unwrap_or_else(|e| e.into_inner());
        q.stop = true;
        self.cv.notify_all();
    }

    fn take_until(
        &self,
        deadline: Option<Instant>,
    ) -> Option<(Vec<ControlMsg>, Vec<fsevents::Event>, bool)> {
        let mut q = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if q.stop {
                return None;
            }
            if q.reset_pending
                || !q.unwatches.is_empty()
                || !q.watches.is_empty()
                || !q.fs.is_empty()
                || q.rescan_all
            {
                let mut controls = Vec::new();
                if std::mem::take(&mut q.reset_pending) {
                    controls.push(ControlMsg::Reset);
                }
                controls.extend(
                    std::mem::take(&mut q.unwatches)
                        .into_iter()
                        .map(ControlMsg::Unwatch),
                );
                controls.extend(
                    std::mem::take(&mut q.watches)
                        .into_iter()
                        .map(|(id, (dir, path))| ControlMsg::Watch { id, dir, path }),
                );
                let mut batch = Vec::new();
                for evs in q.fs.drain(..) {
                    batch.extend(evs);
                }
                let rescan_all = std::mem::take(&mut q.rescan_all);
                return Some((controls, batch, rescan_all));
            }
            match deadline {
                Some(at) => {
                    let wait = at.saturating_duration_since(Instant::now());
                    if wait.is_zero() {
                        return Some((Vec::new(), Vec::new(), false));
                    }
                    let (guard, timeout) = self
                        .cv
                        .wait_timeout(q, wait)
                        .unwrap_or_else(|e| e.into_inner());
                    q = guard;
                    if timeout.timed_out()
                        && !q.stop
                        && !q.reset_pending
                        && q.unwatches.is_empty()
                        && q.watches.is_empty()
                        && q.fs.is_empty()
                        && !q.rescan_all
                    {
                        return Some((Vec::new(), Vec::new(), false));
                    }
                }
                None => {
                    q = self.cv.wait(q).unwrap_or_else(|e| e.into_inner());
                }
            }
        }
    }
}

impl Watcher {
    /// `shares` maps guest paths to host paths. Events go out on `out`.
    pub fn start(shares: Vec<(String, PathBuf)>, out: Control) -> Watcher {
        let queue = FsQueue::new();
        let run_queue = Arc::clone(&queue);
        let thread = thread::Builder::new()
            .name("fswatch".into())
            .spawn(move || run(&run_queue, State::new(shares), out))
            .expect("spawn fswatch thread");
        Watcher {
            queue,
            thread: Some(thread),
        }
    }

    /// Take a guest watch message.
    pub fn handle(&self, msg: Msg) {
        let input = match msg {
            Msg::FsWatch { id, dir, path } => ControlMsg::Watch { id, dir, path },
            Msg::FsUnwatch { id } => ControlMsg::Unwatch(id),
            Msg::FsWatchReset => ControlMsg::Reset,
            _ => return,
        };
        self.queue.push_control(input);
    }

    /// Stop watching; no message is sent after this returns.
    pub fn stop(mut self) {
        self.shutdown();
    }

    fn shutdown(&mut self) {
        self.queue.stop();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for Watcher {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn chunk_fs_events(events: Vec<FsEvent>) -> Vec<Vec<FsEvent>> {
    let mut chunks = Vec::new();
    let mut cur = Vec::new();
    let mut cur_bytes = 0usize;
    for e in events {
        let cost = 26usize.saturating_add(e.name.len());
        if cost > MAX_EVENT_BYTES {
            eprintln!(
                "katamaran: dropping oversized fswatch event ({} bytes > {MAX_EVENT_BYTES})",
                e.name.len()
            );
            continue;
        }
        if !cur.is_empty() && cur_bytes + cost > MAX_EVENT_BYTES {
            chunks.push(std::mem::take(&mut cur));
            cur_bytes = 0;
        }
        cur_bytes += cost;
        cur.push(e);
    }
    if !cur.is_empty() {
        chunks.push(cur);
    }
    chunks
}

fn run(queue: &Arc<FsQueue>, mut st: State, out: Control) {
    let mut streams: HashMap<String, (Stream, Vec<String>)> = HashMap::new();
    let mut update_at: Option<Instant> = None;
    let mut rescans: Vec<(Instant, PathBuf)> = Vec::new();
    loop {
        let next = update_at
            .into_iter()
            .chain(rescans.iter().map(|r| r.0))
            .chain(st.held_until())
            .min();
        let Some((controls, batch, rescan_all)) = queue.take_until(next) else {
            return;
        };

        let mut changed = false;
        for input in controls {
            match input {
                ControlMsg::Watch { id, dir, path } => {
                    debug(format_args!("watch {id} {path}"));
                    if let Some(new) = st.watch(id, dir, &path) {
                        rescans.push((Instant::now() + RESCAN_DELAY, new));
                        changed = true;
                    }
                }
                ControlMsg::Unwatch(id) => changed |= st.unwatch(id),
                ControlMsg::Reset => changed |= st.reset(),
            }
        }
        if changed {
            update_at.get_or_insert(Instant::now() + RESTART_DELAY);
        }

        let now = Instant::now();
        if update_at.is_some_and(|t| t <= now) {
            update_at = None;
            let roots = st.roots();
            // Start replacement streams before dropping old ones so coverage has zero gap.
            for root in &roots {
                let excluded = st.exclusions(std::slice::from_ref(root));
                if streams
                    .get(root)
                    .is_some_and(|(_, cur_ex)| *cur_ex == excluded)
                {
                    continue;
                }
                let q = Arc::clone(queue);
                match Stream::start(std::slice::from_ref(root), &excluded, LATENCY, move |e| {
                    q.push_fs(e);
                }) {
                    Ok(s) => {
                        debug(format_args!("stream {root}"));
                        streams.insert(root.clone(), (s, excluded));
                    }
                    Err(e) => eprintln!("katamaran: cannot watch {root} for the guest: {e}"),
                }
            }
            streams.retain(|root, _| roots.contains(root));
        }

        let due: Vec<PathBuf> = rescans
            .extract_if(.., |(t, _)| *t <= now)
            .map(|(_, p)| p)
            .collect();
        let held_due = st.held_until().is_some_and(|t| t <= now);
        if !batch.is_empty() || !due.is_empty() || held_due || rescan_all {
            debug(format_args!("fsevents {batch:?} rescan {due:?}"));
            let events = st.process_batch(batch, &due, rescan_all, now);
            debug(format_args!("guest events {events:?}"));
            for chunk in chunk_fs_events(events) {
                if out.send(&Msg::FsEvents(chunk)).is_err() {
                    return;
                }
            }
        }
    }
}

/// With KATAMARAN_FSWATCH_DEBUG set, a timestamped trace on stderr.
fn debug(what: std::fmt::Arguments<'_>) {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    if *ON.get_or_init(|| std::env::var_os("KATAMARAN_FSWATCH_DEBUG").is_some()) {
        let (s, ns) = unix_time(SystemTime::now());
        eprintln!("fswatch {s}.{:03}: {what}", ns / 1_000_000);
    }
}

/// What a path was when last looked at: enough to tell what changed.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Meta {
    ino: u64,
    dir: bool,
    file: bool,
    size: u64,
    mtime: (i64, i64),
    ctime: (i64, i64),
    mode: u32,
    owner: (u32, u32),
    born: (i64, i64),
}

fn unix_time(t: SystemTime) -> (i64, i64) {
    t.duration_since(UNIX_EPOCH).map_or((0, 0), |d| {
        (d.as_secs() as i64, i64::from(d.subsec_nanos()))
    })
}

impl Meta {
    fn of(m: &std::fs::Metadata) -> Meta {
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

    fn at(path: &Path) -> Option<Meta> {
        std::fs::symlink_metadata(path).ok().map(|m| Meta::of(&m))
    }

    /// The change from `self` to `new`, the same object. A directory's times
    /// move with its entries, which Linux does not report on it.
    /// What `self`, first seen after the guest began watching at `since`,
    /// was before the changes made since then (None: it was not there).
    fn before(&self, since: (i64, i64)) -> Option<Option<Meta>> {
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

    fn change(&self, new: &Meta) -> Option<FsOp> {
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
struct Node {
    /// Guest watch ids on it (normally one: the kernel keeps one per inode).
    ids: Vec<u64>,
    dir: bool,
    meta: Option<Meta>,
    /// A watched directory's entries.
    children: HashMap<OsString, Meta>,
    /// True when the directory had more entries than `max_children`.
    children_truncated: bool,
    /// When the guest began watching (less the slack).
    since: (i64, i64),
    /// Entries (and the path itself) not looked at since the snapshot was
    /// taken: one may have changed after the guest's watch and before the
    /// snapshot, so the snapshot already shows the change.
    fresh: HashSet<OsString>,
    fresh_self: bool,
}

fn list(dir: &Path, max_children: usize) -> (HashMap<OsString, Meta>, bool) {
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
struct Change {
    /// The watched directory it is in, if the change is reported by name.
    parent: Option<PathBuf>,
    path: PathBuf,
    old: Option<Meta>,
    new: Option<Meta>,
    flags: u32,
    /// Until when a path gone without a removed or renamed flag may be held.
    hold: Option<Instant>,
    /// True when `parent` had `children_truncated` and this entry was not in `children`.
    unindexed: bool,
}

/// A watched path that went without a removed or renamed flag: the event
/// that named it predates the change, and a rename's events may still come.
struct Held {
    parent: Option<PathBuf>,
    path: PathBuf,
    old: Meta,
    until: Instant,
}

impl Change {
    /// The object that left the path, if one did.
    fn left(&self) -> Option<Meta> {
        self.old.filter(|o| self.new.is_none_or(|n| n.ino != o.ino))
    }

    /// The object that arrived at the path, if one did.
    fn arrived(&self) -> Option<Meta> {
        if self.unindexed && (self.flags & (flag::ITEM_CREATED | flag::ITEM_RENAMED) == 0) {
            return None;
        }
        self.new.filter(|n| self.old.is_none_or(|o| o.ino != n.ino))
    }
}

struct State {
    shares: Vec<(String, PathBuf)>,
    watches: HashMap<u64, PathBuf>,
    nodes: HashMap<PathBuf, Node>,
    cookie: u32,
    held: Vec<Held>,
    /// Objects just reported moved out with no destination seen: inode,
    /// cookie and until when a destination in a later batch gets the cookie.
    moved_out: Vec<(u64, u32, Instant)>,
    max_children: usize,
}

struct BatchTargets {
    named: Vec<(PathBuf, OsString)>,
    selves: Vec<PathBuf>,
    flags: HashMap<PathBuf, u32>,
    rescan: HashSet<PathBuf>,
}

impl State {
    fn new(shares: Vec<(String, PathBuf)>) -> State {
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
    fn held_until(&self) -> Option<Instant> {
        self.held.iter().map(|h| h.until).min()
    }

    /// The host path of a guest path, as the host spells it.
    fn host_path(&self, guest: &str) -> Option<PathBuf> {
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
    fn watch(&mut self, id: u64, dir: bool, guest: &str) -> Option<PathBuf> {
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

    fn unwatch(&mut self, id: u64) -> bool {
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

    fn reset(&mut self) -> bool {
        let had = !self.nodes.is_empty();
        self.watches.clear();
        self.nodes.clear();
        self.held.clear();
        self.moved_out.clear();
        had
    }

    /// The fewest directories whose trees hold every watched path.
    fn roots(&self) -> Vec<String> {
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
    fn exclusions(&self, roots: &[String]) -> Vec<String> {
        roots
            .iter()
            .flat_map(|r| EXCLUDE.iter().map(move |e| Path::new(r).join(e)))
            .filter(|ex| ex.is_dir() && !self.nodes.keys().any(|p| p.starts_with(ex)))
            .map(|ex| ex.display().to_string())
            .take(fsevents::MAX_EXCLUSIONS)
            .collect()
    }

    fn next_cookie(&mut self) -> u32 {
        self.cookie = self.cookie.wrapping_add(1).max(1);
        self.cookie
    }

    /// The guest events for a batch of FSEvents, and for watched paths to
    /// look at again in full.
    #[cfg_attr(not(test), allow(dead_code))]
    fn process(
        &mut self,
        batch: Vec<fsevents::Event>,
        again: &[PathBuf],
        now: Instant,
    ) -> Vec<FsEvent> {
        self.process_batch(batch, again, false, now)
    }

    fn collect_batch_targets(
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

    fn process_batch(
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
    fn resume(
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
fn canonicalize_or_ancestor(path: &Path) -> Option<PathBuf> {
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

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Write;
    use std::os::unix::net::UnixStream;

    use kat_proto::read_msg;

    use super::*;

    impl State {
        fn batch(&mut self, batch: Vec<fsevents::Event>) -> Vec<FsEvent> {
            self.process(batch, &[], Instant::now())
        }

        /// As if the hold ran out with no further events.
        fn later(&mut self) -> Vec<FsEvent> {
            self.process(vec![], &[], Instant::now() + HOLD)
        }
    }

    struct Tmp(PathBuf);

    impl Tmp {
        fn new(tag: &str) -> Tmp {
            let p = std::env::temp_dir().join(format!("kat-fswatch-{tag}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&p);
            fs::create_dir_all(&p).unwrap();
            Tmp(fs::canonicalize(&p).unwrap())
        }
    }

    impl Drop for Tmp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    /// A state sharing `root` at /g in the guest, with /g watched as id 1.
    fn state(root: &Path) -> State {
        let mut st = State::new(vec![("/g".into(), root.to_path_buf())]);
        assert!(st.watch(1, true, "/g").is_some());
        st
    }

    fn ev(root: &Path, name: &str, f: u32) -> fsevents::Event {
        (root.join(name), f)
    }

    fn ops(events: &[FsEvent]) -> Vec<(u64, String, FsOp)> {
        events
            .iter()
            .map(|e| (e.id, e.name.clone(), e.op))
            .collect()
    }

    fn op(id: u64, name: &str, op: FsOp) -> (u64, String, FsOp) {
        (id, name.into(), op)
    }

    #[test]
    fn create_modify_attrib_delete() {
        let t = Tmp::new("basic");
        let mut st = state(&t.0);
        fs::write(t.0.join("a"), "").unwrap();
        fs::write(t.0.join("b"), "x").unwrap();
        fs::create_dir(t.0.join("d")).unwrap();
        let out = st.batch(vec![
            ev(&t.0, "a", 0x100),
            ev(&t.0, "b", 0x100),
            ev(&t.0, "d", 0x100),
        ]);
        assert_eq!(
            ops(&out),
            [
                op(1, "a", FsOp::Create),
                op(1, "b", FsOp::Create),
                op(1, "b", FsOp::Modify),
                op(1, "d", FsOp::Create)
            ]
        );
        assert!(out[3].dir && !out[0].dir);
        assert_eq!(out[0].ino, fs::metadata(t.0.join("a")).unwrap().ino());

        // Repeated or stale events change nothing.
        assert!(st.batch(vec![ev(&t.0, "a", 0x100)]).is_empty());

        fs::OpenOptions::new()
            .append(true)
            .open(t.0.join("a"))
            .unwrap()
            .write_all(b"more")
            .unwrap();
        assert_eq!(
            ops(&st.batch(vec![ev(&t.0, "a", 0x1000)])),
            [op(1, "a", FsOp::Modify)]
        );

        fs::set_permissions(
            t.0.join("a"),
            std::os::unix::fs::PermissionsExt::from_mode(0o600),
        )
        .unwrap();
        assert_eq!(
            ops(&st.batch(vec![ev(&t.0, "a", 0x400)])),
            [op(1, "a", FsOp::Attrib)]
        );

        let ino = fs::metadata(t.0.join("a")).unwrap().ino();
        fs::remove_file(t.0.join("a")).unwrap();
        let out = st.batch(vec![ev(&t.0, "a", 0x200)]);
        assert_eq!(ops(&out), [op(1, "a", FsOp::Delete)]);
        assert_eq!(out[0].ino, ino);

        // Changes below a child directory are not the watched directory's.
        fs::write(t.0.join("d/deep"), "x").unwrap();
        assert!(st.batch(vec![ev(&t.0, "d/deep", 0x100)]).is_empty());
    }

    #[test]
    fn renames_pair_up() {
        let t = Tmp::new("rename");
        fs::write(t.0.join("old"), "x").unwrap();
        fs::write(t.0.join("target"), "old content").unwrap();
        let mut st = state(&t.0);

        fs::rename(t.0.join("old"), t.0.join("new")).unwrap();
        let out = st.batch(vec![ev(&t.0, "old", 0x800), ev(&t.0, "new", 0x800)]);
        assert_eq!(
            ops(&out),
            [op(1, "old", FsOp::MovedFrom), op(1, "new", FsOp::MovedTo)]
        );
        assert!(out[0].cookie != 0 && out[0].cookie == out[1].cookie);
        assert_eq!(out[0].ino, out[1].ino);

        // Destination named first: moved-from still comes first.
        fs::rename(t.0.join("new"), t.0.join("again")).unwrap();
        let out = st.batch(vec![ev(&t.0, "again", 0x800), ev(&t.0, "new", 0x800)]);
        assert_eq!(
            ops(&out),
            [op(1, "new", FsOp::MovedFrom), op(1, "again", FsOp::MovedTo)]
        );

        // Removed after a rename: the path still says renamed.
        fs::remove_file(t.0.join("again")).unwrap();
        let out = st.batch(vec![ev(&t.0, "again", 0xa00)]);
        assert_eq!(ops(&out), [op(1, "again", FsOp::Delete)]);

        // An editor's atomic save: a temporary file renamed over the target.
        fs::write(t.0.join(".target.swp"), "new content").unwrap();
        st.batch(vec![ev(&t.0, ".target.swp", 0x100)]);
        fs::rename(t.0.join(".target.swp"), t.0.join("target")).unwrap();
        let out = st.batch(vec![
            ev(&t.0, ".target.swp", 0x800),
            ev(&t.0, "target", 0x800),
        ]);
        assert_eq!(
            ops(&out),
            [
                op(1, ".target.swp", FsOp::MovedFrom),
                op(1, "target", FsOp::MovedTo)
            ]
        );

        // The temporary file never seen: the target is replaced.
        fs::write(t.0.join("tmp2"), "v3").unwrap();
        fs::rename(t.0.join("tmp2"), t.0.join("target")).unwrap();
        let out = st.batch(vec![ev(&t.0, "tmp2", 0x900), ev(&t.0, "target", 0x800)]);
        assert_eq!(ops(&out), [op(1, "target", FsOp::MovedTo)]);
    }

    /// Flags from a VM test run: an event from before a rename (a chmod)
    /// naming the source after it was renamed, then the rename's own events.
    const STALE: u32 = 0x1d500;
    const RENAMED_FROM: u32 = 0x1dd00;
    const RENAMED_TO: u32 = 0x10800;

    #[track_caller]
    fn moved(out: &[FsEvent], from: &str, to: &str) {
        assert_eq!(
            ops(out),
            [op(1, from, FsOp::MovedFrom), op(1, to, FsOp::MovedTo)]
        );
        assert!(out[0].cookie != 0 && out[0].cookie == out[1].cookie);
        assert_eq!(out[0].ino, out[1].ino);
    }

    #[test]
    fn a_late_event_for_a_renamed_path_waits_for_the_rename() {
        let t = Tmp::new("late");
        fs::write(t.0.join("a"), "x").unwrap();
        let mut st = state(&t.0);

        fs::rename(t.0.join("a"), t.0.join("b")).unwrap();
        assert!(st.batch(vec![ev(&t.0, "a", STALE)]).is_empty());
        assert!(st.held_until().is_some());
        let out = st.batch(vec![ev(&t.0, "a", RENAMED_FROM), ev(&t.0, "b", RENAMED_TO)]);
        moved(&out, "a", "b");
        assert!(st.held_until().is_none());
        assert!(st.later().is_empty());

        // The destination named first.
        fs::rename(t.0.join("b"), t.0.join("c")).unwrap();
        assert!(st.batch(vec![ev(&t.0, "b", STALE)]).is_empty());
        let out = st.batch(vec![ev(&t.0, "c", RENAMED_TO), ev(&t.0, "b", RENAMED_FROM)]);
        moved(&out, "b", "c");

        // The destination alone, the source's own event in a later batch.
        fs::rename(t.0.join("c"), t.0.join("d")).unwrap();
        assert!(st.batch(vec![ev(&t.0, "c", STALE)]).is_empty());
        moved(&st.batch(vec![ev(&t.0, "d", RENAMED_TO)]), "c", "d");
        assert!(st.batch(vec![ev(&t.0, "c", RENAMED_FROM)]).is_empty());

        // The source's own event alone, the destination in a later batch.
        fs::rename(t.0.join("d"), t.0.join("e")).unwrap();
        assert!(st.batch(vec![ev(&t.0, "d", STALE)]).is_empty());
        let from = st.batch(vec![ev(&t.0, "d", RENAMED_FROM)]);
        let to = st.batch(vec![ev(&t.0, "e", RENAMED_TO)]);
        moved(&[from, to].concat(), "d", "e");
        assert!(st.held_until().is_none());
        assert!(st.later().is_empty());
    }

    #[test]
    fn renames_split_across_batches_keep_their_cookie() {
        let t = Tmp::new("split");
        fs::write(t.0.join("a"), "x").unwrap();
        let mut st = state(&t.0);

        // Source in one batch, destination in the next.
        fs::rename(t.0.join("a"), t.0.join("b")).unwrap();
        let from = st.batch(vec![ev(&t.0, "a", RENAMED_FROM)]);
        let to = st.batch(vec![ev(&t.0, "b", RENAMED_TO)]);
        moved(&[from, to].concat(), "a", "b");

        // Destination first: the source is found by inode.
        fs::rename(t.0.join("b"), t.0.join("c")).unwrap();
        moved(&st.batch(vec![ev(&t.0, "c", RENAMED_TO)]), "b", "c");
        assert!(st.batch(vec![ev(&t.0, "b", RENAMED_FROM)]).is_empty());

        // Renamed over another file, the source's event still to come.
        fs::write(t.0.join("tmp"), "new").unwrap();
        st.batch(vec![ev(&t.0, "tmp", 0x10100)]);
        fs::rename(t.0.join("tmp"), t.0.join("c")).unwrap();
        moved(&st.batch(vec![ev(&t.0, "c", RENAMED_TO)]), "tmp", "c");
        assert!(st.batch(vec![ev(&t.0, "tmp", RENAMED_FROM)]).is_empty());

        // An atomic save with the target named before the temporary file.
        fs::write(t.0.join("tmp"), "newer").unwrap();
        st.batch(vec![ev(&t.0, "tmp", 0x10100)]);
        fs::rename(t.0.join("tmp"), t.0.join("c")).unwrap();
        let out = st.batch(vec![
            ev(&t.0, "c", RENAMED_TO),
            ev(&t.0, "tmp", RENAMED_FROM),
        ]);
        moved(&out, "tmp", "c");

        // A moved-out cookie is not kept forever.
        fs::rename(t.0.join("c"), t.0.join("f")).unwrap();
        let from = st.batch(vec![ev(&t.0, "c", RENAMED_FROM)]);
        assert_eq!(ops(&from), [op(1, "c", FsOp::MovedFrom)]);
        st.later();
        let to = st.process(vec![ev(&t.0, "f", RENAMED_TO)], &[], Instant::now() + HOLD);
        assert_eq!(ops(&to), [op(1, "f", FsOp::MovedTo)]);
        assert_ne!(from[0].cookie, to[0].cookie);
    }

    #[test]
    fn a_late_event_for_a_path_moved_out_or_deleted() {
        let t = Tmp::new("gone");
        let away = Tmp::new("gone-away");
        for f in ["a", "b", "c", "d"] {
            fs::write(t.0.join(f), "x").unwrap();
        }
        let mut st = state(&t.0);

        // Moved out of the watched tree.
        fs::rename(t.0.join("a"), away.0.join("a")).unwrap();
        assert!(st.batch(vec![ev(&t.0, "a", STALE)]).is_empty());
        let out = st.batch(vec![ev(&t.0, "a", RENAMED_FROM)]);
        assert_eq!(ops(&out), [op(1, "a", FsOp::MovedFrom)]);
        assert_ne!(out[0].cookie, 0);

        // Deleted: the following event says so.
        fs::remove_file(t.0.join("b")).unwrap();
        assert!(st.batch(vec![ev(&t.0, "b", STALE)]).is_empty());
        let out = st.batch(vec![ev(&t.0, "b", 0x1d700)]);
        assert_eq!(ops(&out), [op(1, "b", FsOp::Delete)]);

        // A delete that says so goes out at once.
        fs::remove_file(t.0.join("c")).unwrap();
        let out = st.batch(vec![ev(&t.0, "c", 0x10200)]);
        assert_eq!(ops(&out), [op(1, "c", FsOp::Delete)]);

        // Gone, and nothing ever says why: deleted once the hold is up.
        fs::remove_file(t.0.join("d")).unwrap();
        assert!(st.batch(vec![ev(&t.0, "d", STALE)]).is_empty());
        assert!(st.batch(vec![ev(&t.0, "d", STALE)]).is_empty());
        assert!(st.batch(vec![]).is_empty());
        assert_eq!(ops(&st.later()), [op(1, "d", FsOp::Delete)]);
        assert!(st.held_until().is_none());

        // Gone and back as another file before its next event.
        fs::write(t.0.join("e"), "x").unwrap();
        st.batch(vec![ev(&t.0, "e", 0x10100)]);
        fs::remove_file(t.0.join("e")).unwrap();
        assert!(st.batch(vec![ev(&t.0, "e", STALE)]).is_empty());
        fs::write(t.0.join("e"), "").unwrap();
        let out = st.batch(vec![ev(&t.0, "e", STALE)]);
        assert_eq!(
            ops(&out),
            [op(1, "e", FsOp::Delete), op(1, "e", FsOp::Create)]
        );
    }

    #[test]
    fn a_watched_file_with_a_late_event() {
        let t = Tmp::new("self-late");
        fs::write(t.0.join("f"), "x").unwrap();
        let mut st = state(&t.0);
        assert!(st.watch(2, false, "/g/f").is_some());

        fs::rename(t.0.join("f"), t.0.join("g")).unwrap();
        assert!(st.batch(vec![ev(&t.0, "f", STALE)]).is_empty());
        let out = st.batch(vec![ev(&t.0, "f", RENAMED_FROM), ev(&t.0, "g", RENAMED_TO)]);
        assert_eq!(
            ops(&out),
            [
                op(1, "f", FsOp::MovedFrom),
                op(1, "g", FsOp::MovedTo),
                op(2, "", FsOp::MovedFrom)
            ]
        );
        assert!(st.later().is_empty());
    }

    #[test]
    fn changes_between_the_guest_watch_and_the_snapshot_are_not_lost() {
        let t = Tmp::new("fresh");
        fs::write(t.0.join("old"), "x").unwrap();
        fs::write(t.0.join("touched"), "x").unwrap();
        std::thread::sleep(Duration::from_millis(100));
        let mut st = State::new(vec![("/g".into(), t.0.clone())]);
        // The guest watched just now; these happened before the host's snapshot.
        fs::write(t.0.join("new"), "").unwrap();
        fs::write(t.0.join("touched"), "xy").unwrap();
        st.watch(1, true, "/g");
        let out = st.batch(vec![
            ev(&t.0, "new", 0x100),
            ev(&t.0, "touched", 0x1000),
            ev(&t.0, "old", 0),
        ]);
        assert_eq!(
            ops(&out),
            [op(1, "new", FsOp::Create), op(1, "touched", FsOp::Modify)]
        );
        // Only the first look counts.
        assert!(st.batch(vec![ev(&t.0, "new", 0x100)]).is_empty());

        // Made after the watch, then changed after the snapshot: still new.
        let mut st = State::new(vec![("/g".into(), t.0.clone())]);
        fs::write(t.0.join("newer"), "").unwrap();
        st.watch(1, true, "/g");
        fs::set_permissions(
            t.0.join("newer"),
            std::os::unix::fs::PermissionsExt::from_mode(0o600),
        )
        .unwrap();
        let out = st.batch(vec![ev(&t.0, "newer", 0x18100)]);
        assert_eq!(ops(&out), [op(1, "newer", FsOp::Create)]);
    }

    #[test]
    fn a_new_watch_is_looked_at_again_without_events() {
        let t = Tmp::new("again");
        std::thread::sleep(Duration::from_millis(100));
        let mut st = State::new(vec![("/g".into(), t.0.clone())]);
        // Made after the guest's watch, before the host's snapshot, and
        // delivered by FSEvents before the stream was up: no event comes.
        fs::write(t.0.join("early"), "").unwrap();
        let path = st.watch(1, true, "/g").unwrap();
        fs::write(t.0.join("late"), "").unwrap();
        let mut out = ops(&st.process(vec![], &[path], Instant::now()));
        out.sort_by(|a, b| a.1.cmp(&b.1));
        assert_eq!(
            out,
            [op(1, "early", FsOp::Create), op(1, "late", FsOp::Create)]
        );
    }

    #[test]
    fn lost_events_rescan_the_directory() {
        let t = Tmp::new("rescan");
        fs::write(t.0.join("gone"), "x").unwrap();
        let mut st = state(&t.0);
        fs::remove_file(t.0.join("gone")).unwrap();
        fs::write(t.0.join("new"), "").unwrap();
        let mut out = ops(&st.batch(vec![(t.0.clone(), flag::MUST_SCAN_SUB_DIRS)]));
        out.sort_by(|a, b| a.1.cmp(&b.1));
        assert_eq!(
            out,
            [op(1, "gone", FsOp::Delete), op(1, "new", FsOp::Create)]
        );
    }

    #[test]
    fn watched_files_get_their_own_events() {
        let t = Tmp::new("self");
        fs::write(t.0.join("f"), "x").unwrap();
        let mut st = state(&t.0);
        assert!(st.watch(2, false, "/g/f").is_some());
        assert_eq!(st.roots(), [t.0.display().to_string()]);

        fs::write(t.0.join("f"), "xy").unwrap();
        let out = ops(&st.batch(vec![ev(&t.0, "f", 0x1000)]));
        assert_eq!(out, [op(1, "f", FsOp::Modify), op(2, "", FsOp::Modify)]);

        fs::remove_file(t.0.join("f")).unwrap();
        let out = ops(&st.batch(vec![ev(&t.0, "f", 0x200)]));
        assert_eq!(out, [op(1, "f", FsOp::Delete), op(2, "", FsOp::Delete)]);

        assert!(st.unwatch(2));
        assert!(st.unwatch(1));
        assert!(st.roots().is_empty());
    }

    #[test]
    fn roots_cover_nested_watches_once() {
        let t = Tmp::new("roots");
        fs::create_dir_all(t.0.join("a/b")).unwrap();
        fs::create_dir_all(t.0.join("c")).unwrap();
        fs::write(t.0.join("c/file"), "").unwrap();
        let mut st = State::new(vec![("/g".into(), t.0.clone())]);
        st.watch(1, true, "/g/a/b");
        st.watch(2, true, "/g/a");
        st.watch(3, false, "/g/c/file");
        let root = |p: &str| t.0.join(p).display().to_string();
        assert_eq!(st.roots(), [root("a"), root("c")]);
        assert!(st.host_path("/elsewhere/x").is_none());
        assert!(st.host_path("/gx").is_none());
        // A re-sent watch id moves; a reset forgets everything.
        st.watch(2, true, "/g/c");
        assert_eq!(st.roots(), [root("a/b"), root("c")]);
        assert!(st.reset());
        assert!(st.roots().is_empty());
    }

    #[test]
    fn noisy_trees_are_excluded_unless_watched() {
        let t = Tmp::new("exclude");
        fs::create_dir_all(t.0.join(".git/objects")).unwrap();
        let mut st = state(&t.0);
        let roots = st.roots();
        assert_eq!(
            st.exclusions(&roots),
            [t.0.join(".git/objects").display().to_string()]
        );
        st.watch(2, true, "/g/.git/objects");
        assert!(st.exclusions(&roots).is_empty());
    }

    #[test]
    fn host_path_rejects_traversal_and_symlink_escapes() {
        let share = Tmp::new("share");
        let outside = Tmp::new("outside");
        fs::create_dir_all(share.0.join("sub")).unwrap();
        fs::write(share.0.join("sub/ok.txt"), "ok").unwrap();
        fs::write(outside.0.join("secret.txt"), "secret").unwrap();

        std::os::unix::fs::symlink(&outside.0, share.0.join("escape_dir")).unwrap();
        std::os::unix::fs::symlink(outside.0.join("secret.txt"), share.0.join("escape_file"))
            .unwrap();
        std::os::unix::fs::symlink(
            outside.0.join("does-not-exist"),
            share.0.join("dangling_escape"),
        )
        .unwrap();
        std::os::unix::fs::symlink(share.0.join("sub"), share.0.join("inside_link")).unwrap();

        let st = State::new(vec![("/g".into(), share.0.clone())]);

        // Valid paths inside the share root.
        assert_eq!(st.host_path("/g"), Some(share.0.clone()));
        assert_eq!(
            st.host_path("/g/sub/ok.txt"),
            Some(share.0.join("sub/ok.txt"))
        );
        assert_eq!(
            st.host_path("/g/sub/nonexistent"),
            Some(share.0.join("sub/nonexistent"))
        );
        assert_eq!(
            st.host_path("/g/inside_link/ok.txt"),
            Some(share.0.join("sub/ok.txt"))
        );

        // ParentDir / RootDir traversal rejected.
        assert_eq!(st.host_path("/g/.."), None);
        assert_eq!(st.host_path("/g/../outside"), None);
        assert_eq!(st.host_path("/g/sub/../../outside"), None);
        assert_eq!(st.host_path("/g//etc/passwd"), None);

        // Symlinks escaping outside the share root rejected (existing, non-existent leaf, dangling).
        assert_eq!(st.host_path("/g/escape_dir"), None);
        assert_eq!(st.host_path("/g/escape_dir/secret.txt"), None);
        assert_eq!(st.host_path("/g/escape_dir/nonexistent"), None);
        assert_eq!(st.host_path("/g/escape_file"), None);
        assert_eq!(st.host_path("/g/dangling_escape"), None);
        assert_eq!(st.host_path("/g/dangling_escape/child"), None);
    }

    #[test]
    fn watcher_sends_events_from_fsevents() {
        let t = Tmp::new("watcher");
        let (host, mut guest) = UnixStream::pair().unwrap();
        let w = Watcher::start(
            vec![("/g".into(), t.0.clone())],
            Control::new(&host).unwrap(),
        );
        w.handle(Msg::FsWatch {
            id: 9,
            dir: true,
            path: "/g".into(),
        });
        // The stream starts from the event id at the watch, so a change made
        // before the stream is up is not lost.
        std::thread::sleep(Duration::from_millis(5));
        fs::write(t.0.join("hello"), "").unwrap();
        guest
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let Some(Msg::FsEvents(events)) = read_msg(&mut guest).unwrap() else {
            panic!("expected FsEvents");
        };
        assert_eq!(ops(&events), [op(9, "hello", FsOp::Create)]);
        w.stop();
    }

    #[test]
    fn dir_upgrade_from_file_watch_populates_children_and_rescan_flags() {
        let t = Tmp::new("upgrade");
        fs::create_dir(t.0.join("sub")).unwrap();
        let mut st = State::new(vec![("/g".into(), t.0.clone())]);

        assert!(st.watch(1, false, "/g/sub").is_some());
        assert_eq!(st.roots(), [t.0.display().to_string()]);

        // Upgrading same path from dir=false to dir=true must populate children and return Some(path).
        assert_eq!(st.watch(2, true, "/g/sub"), Some(t.0.join("sub")));
        assert_eq!(st.roots(), [t.0.join("sub").display().to_string()]);

        fs::write(t.0.join("sub/added"), "1").unwrap();
        let out = ops(&st.batch(vec![(t.0.join("sub/child_mnt"), flag::MOUNT)]));
        assert!(out.contains(&op(2, "added", FsOp::Create)));

        // EVENT_IDS_WRAPPED with arbitrary path triggers rescan across all watched nodes.
        fs::write(t.0.join("sub/wrapped"), "2").unwrap();
        let out = ops(&st.batch(vec![(PathBuf::from("/"), flag::EVENT_IDS_WRAPPED)]));
        assert!(out.contains(&op(2, "wrapped", FsOp::Create)));
    }

    #[test]
    fn chunk_fs_events_bounds_encoded_frame_under_max_frame() {
        let events: Vec<FsEvent> = (0..2000)
            .map(|i| FsEvent {
                id: i,
                ino: i,
                cookie: 0,
                op: FsOp::Modify,
                dir: false,
                name: "x".repeat(600),
            })
            .collect();
        let chunks = chunk_fs_events(events);
        assert!(chunks.len() >= 2);
        let mut total = 0;
        for chunk in chunks {
            total += chunk.len();
            let encoded = Msg::FsEvents(chunk)
                .encode()
                .expect("chunk must fit MAX_FRAME");
            assert!(encoded.len() - 4 <= kat_proto::MAX_FRAME);
        }
        assert_eq!(total, 2000);
    }

    #[test]
    fn input_queue_coalesces_fs_overflow_to_rescan_all() {
        let q = FsQueue::new();
        for i in 0..(MAX_INPUT_QUEUE + 10) {
            q.push_fs(vec![(PathBuf::from(format!("/tmp/f{i}")), 0x100)]);
        }
        let (_, batch, rescan_all) = q.take_until(Some(Instant::now())).unwrap();
        assert_eq!(batch.len(), MAX_INPUT_QUEUE);
        assert!(rescan_all);
    }

    #[test]
    fn hold_overflow_emits_delete_for_children_and_self() {
        let t = Tmp::new("hold-overflow");
        fs::create_dir(t.0.join("other")).unwrap();
        fs::write(t.0.join("other/solo"), "s").unwrap();
        for i in 0..=MAX_HELD {
            fs::write(t.0.join(format!("f{i}")), "x").unwrap();
        }
        let mut st = state(&t.0);
        assert!(st.watch(2, false, "/g/other/solo").is_some());

        let mut batch = Vec::with_capacity(MAX_HELD + 1);
        for i in 0..=MAX_HELD {
            let name = format!("f{i}");
            fs::remove_file(t.0.join(&name)).unwrap();
            batch.push(ev(&t.0, &name, STALE));
        }
        let t0 = Instant::now();
        let out = st.process(batch, &[], t0);
        assert_eq!(st.held.len(), MAX_HELD);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].id, 1);
        assert_eq!(out[0].op, FsOp::Delete);

        // With `held` at MAX_HELD, deleting a standalone watched file must emit Delete immediately.
        fs::remove_file(t.0.join("other/solo")).unwrap();
        let self_out = st.process(
            vec![ev(&t.0, "other/solo", STALE)],
            &[],
            t0 + Duration::from_millis(1),
        );
        assert_eq!(ops(&self_out), [op(2, "", FsOp::Delete)]);

        let rest = st.process(vec![], &[], t0 + HOLD);
        assert_eq!(rest.len(), MAX_HELD);
        assert!(rest.iter().all(|e| e.id == 1 && e.op == FsOp::Delete));
    }

    #[test]
    fn control_queue_coalesces_churn_and_preserves_reset_and_unwatch() {
        let q = FsQueue::new();
        for i in 0..(MAX_WATCHES * 3) {
            q.push_control(ControlMsg::Unwatch(1));
            q.push_control(ControlMsg::Watch {
                id: 1,
                dir: true,
                path: format!("/g/{i}"),
            });
        }
        let (controls, _, rescan_all) = q.take_until(Some(Instant::now())).unwrap();
        assert!(!rescan_all);
        assert_eq!(controls.len(), 1);
        assert!(matches!(
            &controls[0],
            ControlMsg::Watch { id: 1, dir: true, path } if path == &format!("/g/{}", MAX_WATCHES * 3 - 1)
        ));

        q.push_control(ControlMsg::Watch {
            id: 1,
            dir: false,
            path: "/g/x".into(),
        });
        q.push_control(ControlMsg::Unwatch(1));
        let (controls, _, rescan_all) = q.take_until(Some(Instant::now())).unwrap();
        assert!(!rescan_all);
        assert_eq!(controls.len(), 1);
        assert!(matches!(controls[0], ControlMsg::Unwatch(1)));

        for i in 1..=(MAX_WATCHES as u64) {
            q.push_control(ControlMsg::Watch {
                id: i,
                dir: true,
                path: format!("/g/{i}"),
            });
        }
        q.push_control(ControlMsg::Reset);
        let (controls, _, rescan_all) = q.take_until(Some(Instant::now())).unwrap();
        assert!(!rescan_all);
        assert_eq!(controls.len(), 1);
        assert!(matches!(controls[0], ControlMsg::Reset));

        for i in 1..=(MAX_WATCHES as u64) {
            q.push_control(ControlMsg::Watch {
                id: i,
                dir: true,
                path: format!("/g/{i}"),
            });
        }
        q.push_control(ControlMsg::Unwatch(0));
        let (controls, _, rescan_all) = q.take_until(Some(Instant::now())).unwrap();
        assert!(!rescan_all);
        assert_eq!(controls.len(), MAX_WATCHES + 1);
        assert!(matches!(controls[0], ControlMsg::Unwatch(0)));
    }

    #[test]
    fn truncated_dir_preserves_modify_attrib_delete_and_caps_children() {
        let t = Tmp::new("trunc");
        for i in 0..6 {
            fs::write(t.0.join(format!("f{i}")), "x").unwrap();
        }
        std::thread::sleep(Duration::from_millis(80));
        let mut st = State::new(vec![("/g".into(), t.0.clone())]);
        st.max_children = 4;
        assert!(st.watch(1, true, "/g").is_some());

        let node = &st.nodes[&t.0];
        assert_eq!(node.children.len(), 4);
        assert!(node.children_truncated);

        let unindexed: Vec<String> = (0..6)
            .map(|i| format!("f{i}"))
            .filter(|name| !node.children.contains_key(OsString::from(name).as_os_str()))
            .collect();
        assert_eq!(unindexed.len(), 2);
        let u0 = &unindexed[0];

        fs::write(t.0.join(u0), "xy").unwrap();
        assert_eq!(
            ops(&st.batch(vec![ev(&t.0, u0, flag::ITEM_MODIFIED)])),
            [op(1, u0, FsOp::Modify)]
        );

        fs::set_permissions(
            t.0.join(u0),
            std::os::unix::fs::PermissionsExt::from_mode(0o600),
        )
        .unwrap();
        assert_eq!(
            ops(&st.batch(vec![ev(&t.0, u0, flag::ITEM_INODE_META_MOD)])),
            [op(1, u0, FsOp::Attrib)]
        );

        fs::remove_file(t.0.join(u0)).unwrap();
        let del = st.batch(vec![ev(&t.0, u0, flag::ITEM_REMOVED)]);
        assert_eq!(ops(&del), [op(1, u0, FsOp::Delete)]);
        assert_eq!(del[0].ino, 0);

        fs::write(t.0.join("brand_new"), "data").unwrap();
        assert_eq!(
            ops(&st.batch(vec![ev(&t.0, "brand_new", flag::ITEM_CREATED)])),
            [
                op(1, "brand_new", FsOp::Create),
                op(1, "brand_new", FsOp::Modify)
            ]
        );
        assert!(st.nodes[&t.0].children.len() <= 4);

        // Pre-existing unindexed entries must never emit Create on rescan.
        // `brand_new` has `born >= node.since` and remains unindexed, so APFS
        // `readdir` order determines whether the capped rescan visits it.
        let rescan_out = ops(&st.batch(vec![(t.0.clone(), flag::MUST_SCAN_SUB_DIRS)]));
        assert!(
            rescan_out
                .iter()
                .all(|e| !(e.2 == FsOp::Create && e.1 != "brand_new")),
            "unexpected Create for pre-existing entry on rescan: {rescan_out:?}"
        );
        assert!(st.nodes[&t.0].children.len() <= 4);
    }

    #[test]
    fn dropped_and_wrapped_events_rescan_each_node_at_most_once() {
        let t = Tmp::new("dropped-dedup");
        let mut st = State::new(vec![("/g".into(), t.0.clone())]);
        for i in 0..32 {
            let dir = t.0.join(format!("d{i}"));
            fs::create_dir(&dir).unwrap();
            assert!(
                st.watch((i + 1) as u64, true, &format!("/g/d{i}"))
                    .is_some()
            );
        }
        fs::write(t.0.join("d0/added"), "").unwrap();
        fs::write(t.0.join("d31/added"), "").unwrap();

        let mut batch = Vec::new();
        for i in 0..200 {
            let flag = match i % 3 {
                0 => flag::USER_DROPPED,
                1 => flag::KERNEL_DROPPED,
                _ => flag::EVENT_IDS_WRAPPED,
            };
            batch.push((PathBuf::from("/"), flag));
        }
        for _ in 0..50 {
            batch.push((t.0.join("d0"), flag::MOUNT));
        }
        let targets = st.collect_batch_targets(batch.clone(), &[], false);
        assert!(
            targets.selves.len() <= 32,
            "selves.len() = {}",
            targets.selves.len()
        );
        assert_eq!(targets.rescan.len(), 32);

        let mut out = ops(&st.batch(batch));
        out.sort_by_key(|e| e.0);
        assert_eq!(
            out,
            [op(1, "added", FsOp::Create), op(32, "added", FsOp::Create)]
        );
    }
}
