use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::fs;
use std::io;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use kat_proto::fscache::{Inval, encode};
use krun::CachedNode;

use crate::fsevents::{self, flag};

use super::index::*;
use super::serve::*;
use super::*;

/// A fake inode table: host (dev, ino) -> node, tracking `activity` and `dir_seq`.
#[derive(Clone, Default)]
struct Table {
    nodes: Arc<Mutex<HashMap<(i32, u64), CachedNode>>>,
    hardlinked_nodes: Arc<Mutex<HashSet<u64>>>,
    activity: Arc<AtomicU64>,
    dir_seq: Arc<AtomicU64>,
    activity_armed: Arc<AtomicBool>,
    dir_armed: Arc<AtomicBool>,
}

impl Nodes for Table {
    fn get(&self, dev: i32, ino: u64) -> Option<CachedNode> {
        self.nodes.lock().unwrap().get(&(dev, ino)).cloned()
    }

    fn all(&self) -> Vec<CachedNode> {
        let mut v: Vec<_> = self.nodes.lock().unwrap().values().cloned().collect();
        v.sort_by_key(|n| n.nodeid);
        v
    }

    fn dirs(&self) -> Vec<CachedNode> {
        let mut v: Vec<_> = self
            .nodes
            .lock()
            .unwrap()
            .values()
            .filter(|n| n.dir)
            .cloned()
            .collect();
        v.sort_by_key(|n| n.nodeid);
        v
    }

    fn len(&self) -> usize {
        self.nodes.lock().unwrap().len()
    }

    fn activity(&self) -> u64 {
        self.activity.load(Ordering::SeqCst)
    }

    fn dir_seq(&self) -> u64 {
        self.dir_seq.load(Ordering::SeqCst)
    }

    fn has_hardlinked(&self) -> bool {
        !self.hardlinked_nodes.lock().unwrap().is_empty()
    }
}

impl CacheHooks for Table {
    fn arm_activity(&self, _share: usize) {
        self.activity_armed.store(true, Ordering::SeqCst);
    }
    fn disarm_activity(&self, _share: usize) {
        self.activity_armed.store(false, Ordering::Release);
    }
    fn arm_dir_change(&self, _share: usize) {
        self.dir_armed.store(true, Ordering::SeqCst);
    }
    fn disarm_dir_change(&self, _share: usize) {
        self.dir_armed.store(false, Ordering::Release);
    }
}

impl Table {
    /// Seed root without bumping `activity` (like `PassthroughFs::init`).
    fn hold_root(&self, path: &Path, node: u64) {
        let m = fs::symlink_metadata(path).unwrap();
        self.nodes.lock().unwrap().insert(
            (m.dev() as i32, m.ino()),
            CachedNode {
                nodeid: node,
                dir: m.is_dir(),
                anchor: None,
            },
        );
        self.dir_seq.fetch_add(1, Ordering::SeqCst);
    }

    /// The guest looked up `path` (found in `parent` by `name`) as `node`.
    fn hold(&self, path: &Path, node: u64, anchor: Option<(u64, &str)>) {
        let m = fs::symlink_metadata(path).unwrap();
        let dir = m.is_dir();
        if !dir && m.nlink() > 1 {
            self.hardlinked_nodes.lock().unwrap().insert(node);
        }
        self.nodes.lock().unwrap().insert(
            (m.dev() as i32, m.ino()),
            CachedNode {
                nodeid: node,
                dir,
                anchor: anchor.map(|(p, n)| (p, CString::new(n).unwrap())),
            },
        );
        self.activity.fetch_add(1, Ordering::SeqCst);
        if dir {
            self.dir_seq.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn forget(&self, node: u64) {
        self.hardlinked_nodes.lock().unwrap().remove(&node);
        let mut g = self.nodes.lock().unwrap();
        let mut dir_removed = false;
        g.retain(|_, v| {
            if v.nodeid == node {
                dir_removed |= v.dir;
                false
            } else {
                true
            }
        });
        drop(g);
        if dir_removed {
            self.dir_seq.fetch_add(1, Ordering::SeqCst);
        }
    }
}

struct Tmp(PathBuf);

impl Tmp {
    fn new(tag: &str) -> Tmp {
        let p = std::env::temp_dir().join(format!("kat-fscache-{tag}-{}", std::process::id()));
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

fn ev(root: &Path, rel: &str, f: u32) -> fsevents::Event {
    let p = if rel.is_empty() {
        root.to_path_buf()
    } else {
        root.join(rel)
    };
    (p, f)
}

fn inode(node: u64, data: bool) -> Inval {
    Inval::Inode {
        share: 0,
        node,
        data,
    }
}

fn entry(dir: u64, name: &str) -> Inval {
    Inval::Entry {
        share: 0,
        dir,
        name: name.into(),
    }
}

/// Root held as node 1, "d" as 2 and "d/f" as 3.
fn setup(tag: &str) -> (Tmp, Table) {
    let t = Tmp::new(tag);
    fs::create_dir(t.0.join("d")).unwrap();
    fs::write(t.0.join("d/f"), "one").unwrap();
    let table = Table::default();
    table.hold_root(&t.0, 1);
    table.hold(&t.0.join("d"), 2, Some((1, "d")));
    table.hold(&t.0.join("d/f"), 3, Some((2, "f")));
    (t, table)
}

#[test]
fn a_modified_cached_file_loses_attributes_and_data() {
    let (t, nodes) = setup("modify");
    fs::write(t.0.join("d/f"), "two!").unwrap();
    let out = plan(&nodes, 0, &t.0, &[ev(&t.0, "d/f", 0x1000)]);
    assert_eq!(out, [inode(3, true)]);
}

#[test]
fn what_the_guest_does_not_hold_costs_nothing() {
    let (t, nodes) = setup("unheld");
    // The guest's own create, echoed back: it holds the object by that
    // name, so only its attributes go.
    fs::write(t.0.join("d/mine"), "x").unwrap();
    nodes.hold(&t.0.join("d/mine"), 4, Some((2, "mine")));
    let out = plan(&nodes, 0, &t.0, &[ev(&t.0, "d/mine", 0x1100)]);
    assert_eq!(out, [inode(4, true)]);
    // Anything in a directory the guest does not hold costs nothing.
    fs::create_dir(t.0.join("other")).unwrap();
    fs::write(t.0.join("other/x"), "x").unwrap();
    assert!(plan(&nodes, 0, &t.0, &[ev(&t.0, "other/x", 0x100)]).is_empty());
    // Nor does anything outside the share.
    assert!(plan(&nodes, 0, &t.0.join("d"), &[ev(&t.0, "other/x", 0x100)]).is_empty());
}

#[test]
fn dir_index_rejects_uncached_subtrees_without_stat_and_tracks_renames() {
    let (t, nodes) = setup("dir-index");
    let mut idx = DirIndex::default();
    idx.refresh(&nodes);
    assert!(idx.may_hold_dir(&t.0, &t.0));
    assert!(idx.may_hold_dir(&t.0, &t.0.join("d")));
    // ASCII case-insensitive match on APFS.
    assert!(idx.may_hold_dir(&t.0, &t.0.join("D")));
    // Uncached trees are rejected in memory without calling lstat.
    assert!(!idx.may_hold_dir(&t.0, &t.0.join("Library")));
    assert!(!idx.may_hold_dir(&t.0, &t.0.join("Library/Caches/AppStore")));
    assert!(!idx.may_hold_dir(&t.0, &t.0.join("d/nested-uncached")));

    // Renaming a cached directory within a cached parent records an alias
    // so subsequent edits inside the renamed directory still invalidate.
    fs::rename(t.0.join("d"), t.0.join("e")).unwrap();
    let out = plan_with_index(
        &nodes,
        &mut idx,
        0,
        &t.0,
        &[ev(&t.0, "d", 0x20800), ev(&t.0, "e", 0x20800)],
    );
    assert_eq!(out, [entry(1, "d"), inode(2, false), entry(1, "e")]);
    assert!(idx.moved_dirs.is_empty(), "relocated in same batch");
    assert!(idx.may_hold_dir(&t.0, &t.0.join("e")));

    fs::write(t.0.join("e/f"), "edited after dir rename").unwrap();
    let out = plan_with_index(&nodes, &mut idx, 0, &t.0, &[ev(&t.0, "e/f", 0x1000)]);
    assert_eq!(out, [inode(3, true)]);
}

#[test]
fn moved_dir_to_uncached_parent_falls_back_until_forgotten() {
    let (t, nodes) = setup("moved-out");
    fs::create_dir(t.0.join("other")).unwrap();
    let mut idx = DirIndex::default();

    // Host moves cached dir `d` into uncached parent `other/d2`.
    fs::rename(t.0.join("d"), t.0.join("other/d2")).unwrap();
    let out = plan_with_index(
        &nodes,
        &mut idx,
        0,
        &t.0,
        &[
            ev(&t.0, "d", flag::ITEM_RENAMED),
            ev(&t.0, "other/d2", flag::ITEM_RENAMED),
        ],
    );
    assert_eq!(out, [entry(1, "d")]);
    assert!(idx.moved_dirs.contains_key(&2));

    // While node 2 is still held by the guest at an unknown host path, edits
    // inside `other/d2` still invalidate node 3 via the fallback.
    fs::write(t.0.join("other/d2/f"), "still tracked").unwrap();
    let out = plan_with_index(&nodes, &mut idx, 0, &t.0, &[ev(&t.0, "other/d2/f", 0x1000)]);
    assert_eq!(out, [inode(3, true)]);

    // Once the guest forgets node 2, fallback clears and uncached subtrees
    // are rejected in memory again.
    nodes.forget(2);
    idx.refresh(&nodes);
    assert!(idx.moved_dirs.is_empty());
    assert!(!idx.may_hold_dir(&t.0, &t.0.join("other/d2")));
}

#[test]
fn dir_index_falls_back_on_non_ascii_names_and_chained_renames() {
    let (t, nodes) = setup("non-ascii-chained");
    // NFC "café" cached, NFD "cafe\u{0301}" arrives in FSEvents -> must not false-negative.
    let nfc = "caf\u{00e9}";
    let nfd = "cafe\u{0301}";
    fs::create_dir(t.0.join(nfc)).unwrap();
    nodes.hold(&t.0.join(nfc), 10, Some((1, nfc)));
    let mut idx = DirIndex::default();
    idx.refresh(&nodes);
    assert!(idx.may_hold_dir(&t.0, &t.0.join(nfd)));
    assert!(!idx.may_hold_dir(&t.0, &t.0.join("ascii-uncached")));

    // Chained host rename: d -> e (alias), then e -> other/d2 (uncached parent).
    // Even after an unrelated dir_seq bump, moved_dirs keeps tracking node 2 because
    // it recorded node 2's real GuestCache anchor (1, "d"), not the transient alias (1, "e").
    fs::create_dir(t.0.join("other")).unwrap();
    fs::create_dir(t.0.join("unrelated")).unwrap();
    fs::rename(t.0.join("d"), t.0.join("e")).unwrap();
    let _ = plan_with_index(
        &nodes,
        &mut idx,
        0,
        &t.0,
        &[
            ev(&t.0, "d", flag::ITEM_RENAMED),
            ev(&t.0, "e", flag::ITEM_RENAMED),
        ],
    );
    assert!(idx.moved_dirs.is_empty());

    fs::rename(t.0.join("e"), t.0.join("other/d2")).unwrap();
    let _ = plan_with_index(
        &nodes,
        &mut idx,
        0,
        &t.0,
        &[
            ev(&t.0, "e", flag::ITEM_RENAMED | flag::ITEM_REMOVED),
            ev(&t.0, "other/d2", flag::ITEM_RENAMED),
        ],
    );
    assert!(idx.moved_dirs.contains_key(&2));

    // Unrelated directory lookup bumps dir_seq and refreshes DirIndex.
    nodes.hold(&t.0.join("unrelated"), 11, Some((1, "unrelated")));
    idx.refresh(&nodes);
    assert!(
        idx.moved_dirs.contains_key(&2),
        "moved_dirs must survive unrelated dir_seq refresh"
    );
    fs::write(t.0.join("other/d2/f"), "still seen").unwrap();
    let out = plan_with_index(&nodes, &mut idx, 0, &t.0, &[ev(&t.0, "other/d2/f", 0x1000)]);
    assert_eq!(out, [inode(3, true)]);
}

#[test]
fn creates_and_deletes_expire_the_name() {
    let (t, nodes) = setup("create");
    fs::write(t.0.join("d/new"), "").unwrap();
    let out = plan(&nodes, 0, &t.0, &[ev(&t.0, "d/new", 0x100)]);
    assert_eq!(out, [entry(2, "new")]);

    fs::remove_file(t.0.join("d/f")).unwrap();
    let out = plan(&nodes, 0, &t.0, &[ev(&t.0, "d/f", 0x200)]);
    assert_eq!(out, [entry(2, "f")]);
}

#[test]
fn an_atomic_save_expires_the_name() {
    let (t, nodes) = setup("save");
    fs::write(t.0.join("d/.f.tmp"), "new content").unwrap();
    fs::rename(t.0.join("d/.f.tmp"), t.0.join("d/f")).unwrap();
    let out = plan(
        &nodes,
        0,
        &t.0,
        &[ev(&t.0, "d/.f.tmp", 0x900), ev(&t.0, "d/f", 0x800)],
    );
    assert_eq!(out, [entry(2, ".f.tmp"), entry(2, "f")]);
}

#[test]
fn a_renamed_cached_object_is_dropped_under_both_names() {
    let (t, nodes) = setup("rename");
    fs::rename(t.0.join("d/f"), t.0.join("d/g")).unwrap();
    let out = plan(
        &nodes,
        0,
        &t.0,
        &[ev(&t.0, "d/f", 0x800), ev(&t.0, "d/g", 0x800)],
    );
    assert_eq!(out, [entry(2, "f"), inode(3, true), entry(2, "g")]);

    // Renamed back to the name the guest found it by, which the guest
    // may cache as missing meanwhile.
    fs::rename(t.0.join("d/g"), t.0.join("d/f")).unwrap();
    let out = plan(&nodes, 0, &t.0, &[ev(&t.0, "d/f", 0x800)]);
    assert_eq!(out, [inode(3, true), entry(2, "f")]);
}

#[test]
fn a_renamed_directory_and_the_root() {
    let (t, nodes) = setup("dir");
    fs::rename(t.0.join("d"), t.0.join("e")).unwrap();
    let out = plan(
        &nodes,
        0,
        &t.0,
        &[ev(&t.0, "d", 0x20800), ev(&t.0, "e", 0x20800)],
    );
    assert_eq!(out, [entry(1, "d"), inode(2, false), entry(1, "e")]);
    // An event on the root itself.
    fs::set_permissions(&t.0, std::os::unix::fs::PermissionsExt::from_mode(0o700)).unwrap();
    let out = plan(&nodes, 0, &t.0, &[ev(&t.0, "", 0x400)]);
    assert_eq!(out, [inode(1, false)]);
}

#[test]
fn lost_events_drop_everything_only_for_cached_subtrees() {
    let (t, nodes) = setup("lost");
    let all = [
        Inval::ExpireDir { share: 0, dir: 1 },
        Inval::ExpireDir { share: 0, dir: 2 },
        inode(3, true),
    ];
    let out = plan(
        &nodes,
        0,
        &t.0,
        &[
            ev(&t.0, "d/f", 0x1000),
            ev(&t.0, "d", flag::MUST_SCAN_SUB_DIRS),
        ],
    );
    assert_eq!(out, all);

    // USER_DROPPED, KERNEL_DROPPED, and EVENT_IDS_WRAPPED arrive with "" or "/" (outside root).
    for path in ["", "/", "/some/other/path"] {
        assert_eq!(
            plan(
                &nodes,
                0,
                &t.0,
                &[(PathBuf::from(path), flag::USER_DROPPED)]
            ),
            all,
            "USER_DROPPED on {path:?}"
        );
        assert_eq!(
            plan(
                &nodes,
                0,
                &t.0,
                &[(PathBuf::from(path), flag::KERNEL_DROPPED)]
            ),
            all,
            "KERNEL_DROPPED on {path:?}"
        );
        assert_eq!(
            plan(
                &nodes,
                0,
                &t.0,
                &[(PathBuf::from(path), flag::EVENT_IDS_WRAPPED)]
            ),
            all,
            "EVENT_IDS_WRAPPED on {path:?}"
        );
    }

    // MOUNT / UNMOUNT on root or cached dir trigger rescan.
    assert_eq!(plan(&nodes, 0, &t.0, &[ev(&t.0, "d", flag::MOUNT)]), all);
    assert_eq!(plan(&nodes, 0, &t.0, &[ev(&t.0, "d", flag::UNMOUNT)]), all);

    // MUST_SCAN_SUB_DIRS on an ancestor of root (or empty path) drops everything.
    let ancestor = t.0.parent().unwrap().to_path_buf();
    assert_eq!(
        plan(&nodes, 0, &t.0, &[(ancestor, flag::MUST_SCAN_SUB_DIRS)]),
        all
    );
    assert_eq!(
        plan(
            &nodes,
            0,
            &t.0,
            &[(PathBuf::new(), flag::MUST_SCAN_SUB_DIRS)]
        ),
        all
    );

    // MUST_SCAN_SUB_DIRS deep inside an uncached subtree under root does NOT
    // blow away the cached tree.
    assert!(
        plan(
            &nodes,
            0,
            &t.0,
            &[ev(&t.0, "uncached/deep/dir", flag::MUST_SCAN_SUB_DIRS)]
        )
        .is_empty()
    );

    // MUST_SCAN_SUB_DIRS on an unrelated sibling does not drop this share.
    let sibling = t.0.with_file_name("unrelated-sibling");
    assert!(plan(&nodes, 0, &t.0, &[(sibling, flag::MUST_SCAN_SUB_DIRS)]).is_empty());
}

#[test]
fn candidate_exclusions_filters_deduplicates_and_excludes_home_itself() {
    let t = Tmp::new("exclusions");
    let home = t.0.join("alice");
    fs::create_dir_all(home.join("Library/Caches")).unwrap();
    fs::create_dir_all(home.join(".Trash")).unwrap();
    fs::create_dir_all(home.join(".katamaran/data")).unwrap();
    let outside = std::env::temp_dir().join(format!("kat-fscache-out-{}", std::process::id()));
    let _ = fs::remove_dir_all(&outside);
    fs::create_dir_all(&outside).unwrap();

    let ex = candidate_exclusions(
        std::slice::from_ref(&t.0),
        &[
            home.clone(),                 // must not exclude HOME itself
            home.join(".katamaran"),      // kept
            home.join(".katamaran/data"), // subsumed by .katamaran
            home.join("Library/Caches"),  // subsumed by Library
            outside.clone(),              // outside share root
        ],
        Some(&home),
    );
    let paths: Vec<PathBuf> = ex.into_iter().map(|e| e.path).collect();
    assert_eq!(
        paths,
        vec![
            home.join(".Trash"),
            home.join("Library"),
            home.join(".katamaran"),
        ]
    );
    let _ = fs::remove_dir_all(&outside);
}

#[test]
fn timeouts_come_from_the_environment() {
    let env = |pairs: &'static [(&'static str, &'static str)]| {
        move |k: &str| {
            pairs
                .iter()
                .find(|(n, _)| *n == k)
                .map(|(_, v)| v.to_string())
        }
    };
    let long = Timeouts {
        entry: ENTRY_TIMEOUT,
        attr: ATTR_TIMEOUT,
        negative: NEGATIVE_TIMEOUT,
    };
    assert_eq!(Timeouts::parse(env(&[])), Some(long));
    assert_eq!(Timeouts::parse(env(&[("KATAMARAN_FS_CACHE", "0")])), None);
    assert_eq!(
        Timeouts::parse(env(&[
            ("KATAMARAN_FS_TIMEOUT", "5"),
            ("KATAMARAN_FS_NEGATIVE", "0")
        ])),
        Some(Timeouts {
            entry: Duration::from_secs(5),
            attr: Duration::from_secs(5),
            negative: Duration::ZERO,
        })
    );
    // Invalid float values fall back to defaults without panicking.
    for bad in ["-1", "NaN", "inf", "-inf", "1e400"] {
        assert_eq!(
            Timeouts::parse(|k| match k {
                "KATAMARAN_FS_TIMEOUT" | "KATAMARAN_FS_NEGATIVE" => Some(bad.to_string()),
                _ => None,
            }),
            Some(long),
            "bad value {bad:?}"
        );
    }
}

fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if pred() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn lazy_stream_starts_on_activity_drops_accessed_exclusion_and_stops_when_idle() {
    let t = Tmp::new("lazy-lifecycle");
    let home = t.0.join("alice");
    fs::create_dir_all(home.join("Library")).unwrap();
    fs::create_dir_all(home.join("proj")).unwrap();
    fs::write(home.join("proj/a"), "1").unwrap();

    let table = Table::default();
    table.hold_root(&t.0, 1);

    let exclusions = candidate_exclusions(std::slice::from_ref(&t.0), &[], Some(&home));
    assert_eq!(exclusions.len(), 1);
    assert_eq!(exclusions[0].path, home.join("Library"));

    let (mut guest_rx, host_tx) = UnixStream::pair().unwrap();
    guest_rx
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let (tx, rx) = mpsc::sync_channel(16);
    let overflow = Arc::new(AtomicBool::new(false));
    let wake_pending = Arc::new(AtomicBool::new(false));

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum StreamEvent {
        Started(Vec<String>),
        Dropped,
    }
    let log: Arc<Mutex<Vec<StreamEvent>>> = Arc::new(Mutex::new(Vec::new()));
    struct MockStream(Arc<Mutex<Vec<StreamEvent>>>);
    impl Drop for MockStream {
        fn drop(&mut self) {
            self.0.lock().unwrap().push(StreamEvent::Dropped);
        }
    }

    let root = t.0.clone();
    let table_bg = table.clone();
    let overflow_bg = Arc::clone(&overflow);
    let wake_bg = Arc::clone(&wake_pending);
    let log_bg = Arc::clone(&log);
    let ex_bg = exclusions.clone();
    let h = thread::spawn(move || {
        serve_with(
            &rx,
            &overflow_bg,
            &wake_bg,
            &[root],
            &ex_bg,
            |_| Some(table_bg.clone()),
            &table_bg,
            |_roots, ex| {
                log_bg
                    .lock()
                    .unwrap()
                    .push(StreamEvent::Started(ex.to_vec()));
                Ok(MockStream(Arc::clone(&log_bg)))
            },
            Duration::from_millis(40),
            Duration::from_millis(120),
        );
    });

    // 1. Guest connects while only root is cached -> stays dormant, no stream started.
    tx.send(Input::Guest(host_tx)).unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || {
            table.activity_armed.load(Ordering::SeqCst)
        }),
        "watcher must arm activity trigger while dormant"
    );
    thread::sleep(Duration::from_millis(50));
    assert!(
        log.lock().unwrap().is_empty(),
        "stream must not start when idle"
    );

    // 2. Guest looks up alice/proj -> wakes watcher -> starts stream with Library excluded.
    table.hold(&home, 2, Some((1, "alice")));
    table.hold(&home.join("proj"), 3, Some((2, "proj")));
    tx.send(Input::Wake).unwrap();

    let mut buf = Vec::new();
    // Catch-up rescan + delayed recheck.
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&everything(&table, 0))[0]);
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&everything(&table, 0))[0]);
    assert_eq!(
        *log.lock().unwrap(),
        vec![StreamEvent::Started(vec![
            home.join("Library").display().to_string()
        ])]
    );
    assert!(table.dir_armed.load(Ordering::SeqCst));

    // 3. Guest looks up inside excluded Library -> replacement stream starts BEFORE old drops,
    //    with empty exclusions, followed by catch-up invalidation + recheck.
    table.hold(&home.join("Library"), 4, Some((2, "Library")));
    tx.send(Input::Wake).unwrap();
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&everything(&table, 0))[0]);
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&everything(&table, 0))[0]);
    assert_eq!(
        *log.lock().unwrap(),
        vec![
            StreamEvent::Started(vec![home.join("Library").display().to_string()]),
            StreamEvent::Started(vec![]),
            StreamEvent::Dropped,
        ]
    );

    // 4. Guest forgets all non-root nodes -> after idle_stop, root ExpireDir is sent and
    //    stream is dropped, returning to dormant state.
    table.forget(4);
    table.forget(3);
    table.forget(2);
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&[Inval::ExpireDir { share: 0, dir: 1 }])[0]);
    assert!(
        wait_until(Duration::from_secs(2), || {
            log.lock().unwrap().len() == 4 && table.activity_armed.load(Ordering::SeqCst)
        }),
        "stream must stop and re-arm activity after idle teardown: {:?}",
        *log.lock().unwrap()
    );
    assert_eq!(
        *log.lock().unwrap(),
        vec![
            StreamEvent::Started(vec![home.join("Library").display().to_string()]),
            StreamEvent::Started(vec![]),
            StreamEvent::Dropped,
            StreamEvent::Dropped,
        ]
    );
    assert!(table.activity_armed.load(Ordering::SeqCst));

    drop(tx);
    h.join().unwrap();
}

#[test]
fn hardlink_in_uncached_dir_invalidates_cached_inode_only() {
    let (t, nodes) = setup("hardlink-uncached");
    fs::create_dir(t.0.join("uncached")).unwrap();
    let hl = t.0.join("uncached/hl");
    fs::hard_link(t.0.join("d/f"), &hl).unwrap();
    // Re-hold d/f now that st_nlink > 1 (simulates GuestCache observing hardlinked).
    nodes.hold(&t.0.join("d/f"), 3, Some((2, "f")));

    let mut idx = DirIndex::default();
    // Editing the hardlink in an uncached directory invalidates node 3 (Inode only, no Entry).
    fs::write(&hl, "edited via uncached hardlink").unwrap();
    let out = plan_with_index(
        &nodes,
        &mut idx,
        0,
        &t.0,
        &[ev(&t.0, "uncached/hl", 0x1000)],
    );
    assert_eq!(out, [inode(3, true)]);

    // Unlinking the hardlink in the uncached directory still invalidates node 3 attributes.
    fs::remove_file(&hl).unwrap();
    let out = plan_with_index(
        &nodes,
        &mut idx,
        0,
        &t.0,
        &[ev(&t.0, "uncached/hl", flag::ITEM_REMOVED)],
    );
    assert_eq!(out, [inode(3, false)]);
}

#[test]
fn recheck_runs_unconditionally_even_when_activity_did_not_advance() {
    let (t, table) = setup("unconditional-recheck");
    let (mut guest_rx, host_tx) = UnixStream::pair().unwrap();
    guest_rx
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let (tx, rx) = mpsc::sync_channel(16);
    let overflow = Arc::new(AtomicBool::new(false));
    let wake_pending = Arc::new(AtomicBool::new(false));

    let root = t.0.clone();
    let table_bg = table.clone();
    let overflow_bg = Arc::clone(&overflow);
    let wake_bg = Arc::clone(&wake_pending);
    let h = thread::spawn(move || {
        serve_with(
            &rx,
            &overflow_bg,
            &wake_bg,
            &[root],
            &[],
            |_| Some(table_bg.clone()),
            &table_bg,
            |_, _| Ok(()),
            Duration::from_millis(40),
            Duration::from_secs(60),
        );
    });

    let mut buf = Vec::new();
    tx.send(Input::Guest(host_tx)).unwrap();
    // Initial stream-start rescan + delayed recheck.
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );

    // Host edits cached file without any subsequent guest activity:
    // both pass 1 and the delayed recheck must run so in-flight LOOKUP replies cannot stick.
    fs::write(t.0.join("d/f"), "changed").unwrap();
    tx.send(Input::Fs(vec![ev(&t.0, "d/f", 0x1000)])).unwrap();
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&[inode(3, true)])[0]);

    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&[inode(3, true)])[0]);

    drop(tx);
    h.join().unwrap();
}

#[test]
fn recheck_runs_when_guest_activity_advances_during_window() {
    let (t, table) = setup("run-recheck");
    let (mut guest_rx, host_tx) = UnixStream::pair().unwrap();
    guest_rx
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let (tx, rx) = mpsc::sync_channel(16);
    let overflow = Arc::new(AtomicBool::new(false));
    let wake_pending = Arc::new(AtomicBool::new(false));

    let root = t.0.clone();
    let table_bg = table.clone();
    let overflow_bg = Arc::clone(&overflow);
    let wake_bg = Arc::clone(&wake_pending);
    let h = thread::spawn(move || {
        serve_with(
            &rx,
            &overflow_bg,
            &wake_bg,
            &[root],
            &[],
            |_| Some(table_bg.clone()),
            &table_bg,
            |_, _| Ok(()),
            Duration::from_millis(200),
            Duration::from_secs(60),
        );
    });

    let mut buf = Vec::new();
    tx.send(Input::Guest(host_tx)).unwrap();
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );

    // File is created on host and FSEvent arrives BEFORE the guest finishes registering it.
    fs::write(t.0.join("d/late"), "new").unwrap();
    tx.send(Input::Fs(vec![ev(&t.0, "d/late", flag::ITEM_CREATED)]))
        .unwrap();
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&[entry(2, "late")])[0]);

    // Guest registers the node during the recheck window (bumping activity).
    table.hold(&t.0.join("d/late"), 4, Some((2, "late")));

    // Delayed recheck MUST run because activity advanced, invalidating node 4.
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&[inode(4, true)])[0]);

    drop(tx);
    h.join().unwrap();
}

#[test]
fn idle_stream_stops_even_with_background_uncached_host_events() {
    let t = Tmp::new("idle-bg-events");
    fs::create_dir_all(t.0.join("proj")).unwrap();
    let table = Table::default();
    table.hold_root(&t.0, 1);
    table.hold(&t.0.join("proj"), 2, Some((1, "proj")));

    let (mut guest_rx, host_tx) = UnixStream::pair().unwrap();
    guest_rx
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let (tx, rx) = mpsc::sync_channel(32);
    let overflow = Arc::new(AtomicBool::new(false));
    let wake_pending = Arc::new(AtomicBool::new(false));

    let active = Arc::new(AtomicBool::new(false));
    struct ActiveStream(Arc<AtomicBool>);
    impl Drop for ActiveStream {
        fn drop(&mut self) {
            self.0.store(false, Ordering::SeqCst);
        }
    }

    let root = t.0.clone();
    let table_bg = table.clone();
    let overflow_bg = Arc::clone(&overflow);
    let wake_bg = Arc::clone(&wake_pending);
    let active_bg = Arc::clone(&active);
    let h = thread::spawn(move || {
        serve_with(
            &rx,
            &overflow_bg,
            &wake_bg,
            &[root],
            &[],
            |_| Some(table_bg.clone()),
            &table_bg,
            |_, _| {
                active_bg.store(true, Ordering::SeqCst);
                Ok(ActiveStream(Arc::clone(&active_bg)))
            },
            Duration::from_millis(30),
            Duration::from_millis(120),
        );
    });

    let mut buf = Vec::new();
    tx.send(Input::Guest(host_tx)).unwrap();
    // Initial rescan + delayed recheck.
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert!(active.load(Ordering::SeqCst));

    // Guest forgets non-root dir while unrelated host events keep arriving.
    table.forget(2);
    for _ in 0..8 {
        tx.send(Input::Fs(vec![ev(&t.0, "uncached/noise", 0x1000)]))
            .unwrap();
        thread::sleep(Duration::from_millis(25));
        if !active.load(Ordering::SeqCst) {
            break;
        }
    }
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&[Inval::ExpireDir { share: 0, dir: 1 }])[0]);
    assert!(
        wait_until(Duration::from_secs(2), || !active.load(Ordering::SeqCst)),
        "background uncached events must not keep the stream alive"
    );

    drop(tx);
    h.join().unwrap();
}

#[test]
fn exclusion_dropped_when_recreated_dir_accessed_by_path() {
    let t = Tmp::new("recreated-exclusion");
    let home = t.0.join("alice");
    fs::create_dir_all(home.join("Library")).unwrap();
    fs::create_dir_all(home.join("proj")).unwrap();

    let exclusions = candidate_exclusions(std::slice::from_ref(&t.0), &[], Some(&home));
    assert_eq!(exclusions.len(), 1);
    let old_ino = exclusions[0].ino;

    // Host deletes and recreates ~/Library with a new inode.
    fs::remove_dir(home.join("Library")).unwrap();
    fs::create_dir(home.join("Library")).unwrap();
    let new_ino = fs::symlink_metadata(home.join("Library")).unwrap().ino();
    assert_ne!(old_ino, new_ino);

    let table = Table::default();
    table.hold_root(&t.0, 1);
    table.hold(&home, 2, Some((1, "alice")));
    table.hold(&home.join("Library"), 3, Some((2, "Library")));

    let views = vec![Some(table)];
    let mut dir_indices = vec![DirIndex::default()];
    assert!(
        exclusion_accessed(
            &views,
            &mut dir_indices,
            std::slice::from_ref(&t.0),
            &exclusions[0]
        ),
        "path match in DirIndex must catch recreated excluded directories"
    );
}

#[test]
fn idle_deadline_does_not_busy_loop_while_rescan_recheck_is_pending() {
    let t = Tmp::new("idle-rescan-no-spin");
    fs::create_dir_all(t.0.join("proj")).unwrap();
    let table = Table::default();
    table.hold_root(&t.0, 1);
    table.hold(&t.0.join("proj"), 2, Some((1, "proj")));

    let (mut guest_rx, host_tx) = UnixStream::pair().unwrap();
    guest_rx
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let (tx, rx) = mpsc::sync_channel(16);
    let overflow = Arc::new(AtomicBool::new(false));
    let wake_pending = Arc::new(AtomicBool::new(false));
    let polls = Arc::new(AtomicU64::new(0));
    let active = Arc::new(AtomicBool::new(false));

    struct ActiveStream(Arc<AtomicBool>);
    impl Drop for ActiveStream {
        fn drop(&mut self) {
            self.0.store(false, Ordering::SeqCst);
        }
    }

    let root = t.0.clone();
    let table_bg = table.clone();
    let overflow_bg = Arc::clone(&overflow);
    let wake_bg = Arc::clone(&wake_pending);
    let polls_bg = Arc::clone(&polls);
    let active_bg = Arc::clone(&active);
    let h = thread::spawn(move || {
        serve_with(
            &rx,
            &overflow_bg,
            &wake_bg,
            &[root],
            &[],
            |_| {
                polls_bg.fetch_add(1, Ordering::Relaxed);
                Some(table_bg.clone())
            },
            &table_bg,
            |_, _| {
                active_bg.store(true, Ordering::SeqCst);
                Ok(ActiveStream(Arc::clone(&active_bg)))
            },
            Duration::from_millis(300),
            Duration::from_millis(450),
        );
    });

    let mut buf = Vec::new();
    tx.send(Input::Guest(host_tx)).unwrap();
    // Initial stream-start rescan + delayed recheck.
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );

    // Become idle and let idle_since age past idle_stop - recheck (150 ms)
    // while staying well below idle_stop (450 ms) under CI jitter.
    table.forget(2);
    tx.send(Input::Wake).unwrap();
    thread::sleep(Duration::from_millis(200));

    // Trigger overflow so rescan_again (now + 300 ms) lands AFTER idle_since + 450 ms.
    polls.store(0, Ordering::Relaxed);
    tx.send(Input::Overflow).unwrap();
    // Immediate overflow rescan.
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    // Delayed overflow recheck (~300 ms later).
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    // Root ExpireDir sent as idle teardown runs right after the recheck.
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&[Inval::ExpireDir { share: 0, dir: 1 }])[0]);
    assert!(
        wait_until(Duration::from_secs(2), || !active.load(Ordering::SeqCst)),
        "stream must tear down after idle recheck"
    );

    let n = polls.load(Ordering::Relaxed);
    assert!(
        n < 20,
        "serve_with busy-looped while rescan_again was pending ({n} iterations)"
    );

    drop(tx);
    h.join().unwrap();
}

#[test]
fn overflow_rescan_rechecks_after_delay_without_more_events() {
    let (t, nodes) = setup("overflow-recheck");
    let (mut guest_rx, host_tx) = UnixStream::pair().unwrap();
    guest_rx
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let (tx, rx) = mpsc::sync_channel(8);
    let overflow = Arc::new(AtomicBool::new(false));
    let wake_pending = Arc::new(AtomicBool::new(false));
    let root = t.0.clone();
    let nodes_bg = nodes.clone();
    let overflow_bg = Arc::clone(&overflow);
    let wake_bg = Arc::clone(&wake_pending);
    let h = thread::spawn(move || {
        serve_with(
            &rx,
            &overflow_bg,
            &wake_bg,
            &[root],
            &[],
            |_| Some(nodes_bg.clone()),
            &nodes_bg,
            |_, _| Ok(()),
            Duration::from_millis(200),
            Duration::from_secs(60),
        );
    });

    let mut buf = Vec::new();
    // Connect guest: receives initial full invalidation and its delayed recheck.
    tx.send(Input::Guest(host_tx)).unwrap();
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&everything(&nodes, 0))[0]);
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&everything(&nodes, 0))[0]);

    // Trigger overflow with no subsequent FSEvents.
    overflow.store(true, Ordering::Release);
    tx.send(Input::Overflow).unwrap();
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&everything(&nodes, 0))[0]);

    // A concurrent guest lookup populates a new node right after the first invalidation.
    fs::write(t.0.join("d/late"), "v").unwrap();
    nodes.hold(&t.0.join("d/late"), 4, Some((2, "late")));

    // Without any more events, the delayed overflow recheck invalidates everything including node 4.
    assert!(
        kat_proto::fscache::read_frame(&mut guest_rx, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&everything(&nodes, 0))[0]);

    // No further frame should be sent after the delayed recheck completes.
    guest_rx
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let err = kat_proto::fscache::read_frame(&mut guest_rx, &mut buf).unwrap_err();
    assert!(
        matches!(
            err.kind(),
            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
        ),
        "unexpected error: {err:?}"
    );

    drop(tx);
    h.join().unwrap();
}

#[test]
fn connect_loop_retries_past_reset_and_bad_handshake_and_reconnects_on_disconnect() {
    use std::io::Write;
    use std::os::unix::net::UnixListener;

    let (t, nodes) = setup("connect-loop");
    let sock = socket_path(&t.0.join("control.sock"));
    let listener = UnixListener::bind(&sock).unwrap();

    let (tx, rx) = mpsc::sync_channel(8);
    let overflow = Arc::new(AtomicBool::new(false));
    let wake_pending = Arc::new(AtomicBool::new(false));
    let need_guest: NeedGuest = Arc::new((Mutex::new(true), Condvar::new()));
    let stop = Arc::new(AtomicBool::new(false));

    let tx_c = tx.clone();
    let need_c = Arc::clone(&need_guest);
    let stop_c = Arc::clone(&stop);
    let sock_c = sock.clone();
    let conn_thread = thread::spawn(move || {
        connect_loop(
            &sock_c,
            &tx_c,
            &need_c,
            &stop_c,
            Duration::from_millis(200),
            Duration::from_millis(10),
        );
    });

    // 1. Immediate close (simulates VSOCK_OP_RST before guest listens).
    let (c1, _) = listener.accept().unwrap();
    drop(c1);

    // 2. Bad handshake magic (must be rejected and retried).
    let (mut c2, _) = listener.accept().unwrap();
    let _ = c2.write_all(b"NOPE\x01\0\0\0");
    drop(c2);

    // 3. Valid KATF ready handshake succeeds.
    let (mut c3, _) = listener.accept().unwrap();
    kat_proto::fscache::write_ready(&mut c3).unwrap();
    c3.set_read_timeout(Some(Duration::from_secs(2))).unwrap();

    let root = t.0.clone();
    let nodes_bg = nodes.clone();
    let overflow_bg = Arc::clone(&overflow);
    let wake_bg = Arc::clone(&wake_pending);
    let need_d = Arc::clone(&need_guest);
    let stop_s = Arc::clone(&stop);
    let serve_thread = thread::spawn(move || {
        serve_with_disconnect(
            &rx,
            &overflow_bg,
            &wake_bg,
            &[root],
            &[],
            |_| Some(nodes_bg.clone()),
            &nodes_bg,
            |_, _| Ok(()),
            Duration::from_millis(20),
            Duration::from_secs(60),
            move || {
                let (lock, cv) = &*need_d;
                *lock.lock().unwrap() = true;
                cv.notify_one();
            },
        );
        stop_s.store(true, Ordering::Release);
    });

    let mut buf = Vec::new();
    assert!(
        kat_proto::fscache::read_frame(&mut c3, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&everything(&nodes, 0))[0]);

    // 4. Drop c3 -> next send_invals fails, triggers on_disconnect -> connect_loop
    //    reconnects and serve_with_disconnect sends a catch-up rescan.
    drop(c3);
    listener.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut c4_opt = None;
    while Instant::now() < deadline {
        let _ = tx.try_send(Input::Overflow);
        match listener.accept() {
            Ok((c4, _)) => {
                c4_opt = Some(c4);
                break;
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("unexpected accept error: {e}"),
        }
    }
    let mut c4 = c4_opt.expect("fscache must reconnect after disconnect");
    c4.set_nonblocking(false).unwrap();
    kat_proto::fscache::write_ready(&mut c4).unwrap();
    c4.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    assert!(
        kat_proto::fscache::read_frame(&mut c4, &mut buf)
            .unwrap()
            .is_some()
    );
    assert_eq!(buf, encode(&everything(&nodes, 0))[0]);

    stop.store(true, Ordering::Release);
    {
        let (lock, cv) = &*need_guest;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
    drop(tx);
    drop(listener);
    let _ = fs::remove_file(&sock);
    serve_thread.join().unwrap();
    conn_thread.join().unwrap();
}

#[test]
fn stale_hardlink_paths_are_pruned_at_capacity_when_other_hardlinks_live() {
    struct CountingNodes<'a> {
        inner: &'a Table,
        all_calls: AtomicU64,
    }

    impl Nodes for CountingNodes<'_> {
        fn get(&self, dev: i32, ino: u64) -> Option<CachedNode> {
            self.inner.get(dev, ino)
        }
        fn all(&self) -> Vec<CachedNode> {
            self.all_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.all()
        }
        fn dirs(&self) -> Vec<CachedNode> {
            self.inner.dirs()
        }
        fn len(&self) -> usize {
            self.inner.len()
        }
        fn activity(&self) -> u64 {
            self.inner.activity()
        }
        fn dir_seq(&self) -> u64 {
            self.inner.dir_seq()
        }
        fn has_hardlinked(&self) -> bool {
            self.inner.has_hardlinked()
        }
    }

    let (t, nodes) = setup("hardlink-prune");
    fs::hard_link(t.0.join("d/f"), t.0.join("d/f_hl")).unwrap();
    nodes.hold(&t.0.join("d/f"), 3, Some((2, "f")));
    fs::create_dir(t.0.join("uncached")).unwrap();

    for i in 0..4u64 {
        let p = t.0.join(format!("uncached/h{i}"));
        let hl = t.0.join(format!("uncached/h{i}_hl"));
        fs::write(&p, "x").unwrap();
        fs::hard_link(&p, &hl).unwrap();
        nodes.hold(&p, 10 + i, Some((999, "uncached")));
    }

    let mut idx = DirIndex::default();
    idx.max_hardlink_paths = 4;

    let evs: Vec<_> = (0..4)
        .map(|i| ev(&t.0, &format!("uncached/h{i}"), ITEM_IS_HARDLINK))
        .collect();
    plan_with_index(&nodes, &mut idx, 0, &t.0, &evs);
    assert_eq!(idx.hardlink_paths.len(), 4);

    // Forget h0 and h1 while d/f (node 3) stays hardlinked; dir_seq does not change.
    let seq_before = nodes.dir_seq();
    nodes.forget(10);
    nodes.forget(11);
    assert_eq!(nodes.dir_seq(), seq_before);

    let counting = CountingNodes {
        inner: &nodes,
        all_calls: AtomicU64::new(0),
    };
    idx.refresh(&counting);
    assert_eq!(counting.all_calls.load(Ordering::SeqCst), 1);
    assert_eq!(idx.hardlink_paths.len(), 2);
    assert!(!idx.hardlink_paths.contains_key(&t.0.join("uncached/h0")));
    assert!(!idx.hardlink_paths.contains_key(&t.0.join("uncached/h1")));
    assert!(idx.hardlink_paths.contains_key(&t.0.join("uncached/h2")));
    assert!(idx.hardlink_paths.contains_key(&t.0.join("uncached/h3")));

    // Hold h4 and h5 (changing (len, activity)) and fill back to capacity (4), then verify
    // refresh scans nodes.all() once at the new signature and skips it on repeated calls.
    for i in 4..7u64 {
        let p = t.0.join(format!("uncached/h{i}"));
        let hl = t.0.join(format!("uncached/h{i}_hl"));
        fs::write(&p, "x").unwrap();
        fs::hard_link(&p, &hl).unwrap();
        nodes.hold(&p, 10 + i, Some((999, "uncached")));
    }
    plan_with_index(
        &counting,
        &mut idx,
        0,
        &t.0,
        &[
            ev(&t.0, "uncached/h4", ITEM_IS_HARDLINK),
            ev(&t.0, "uncached/h5", ITEM_IS_HARDLINK),
        ],
    );
    assert_eq!(idx.hardlink_paths.len(), 4);
    let calls_before_idle = counting.all_calls.load(Ordering::SeqCst);
    idx.refresh(&counting);
    let calls_after_first = counting.all_calls.load(Ordering::SeqCst);
    assert_eq!(calls_after_first, calls_before_idle + 1);
    idx.refresh(&counting);
    assert_eq!(counting.all_calls.load(Ordering::SeqCst), calls_after_first);

    // Mid-batch forget + new hardlink arrival prunes stale h4 instead of evicting live h2/h3/h5.
    nodes.forget(14);
    plan_with_index(
        &counting,
        &mut idx,
        0,
        &t.0,
        &[ev(&t.0, "uncached/h6", ITEM_IS_HARDLINK)],
    );
    assert_eq!(idx.hardlink_paths.len(), 4);
    assert!(!idx.hardlink_paths.contains_key(&t.0.join("uncached/h4")));
    assert!(idx.hardlink_paths.contains_key(&t.0.join("uncached/h2")));
    assert!(idx.hardlink_paths.contains_key(&t.0.join("uncached/h3")));
    assert!(idx.hardlink_paths.contains_key(&t.0.join("uncached/h5")));
    assert!(idx.hardlink_paths.contains_key(&t.0.join("uncached/h6")));

    // Unlinking h2 still invalidates node 12.
    fs::remove_file(t.0.join("uncached/h2")).unwrap();
    let out = plan_with_index(
        &counting,
        &mut idx,
        0,
        &t.0,
        &[ev(&t.0, "uncached/h2", flag::ITEM_REMOVED)],
    );
    assert_eq!(out, [inode(12, false)]);
}
