use std::ffi::OsString;
use std::fs;
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use kat_proto::{FsEvent, FsOp, Msg, read_msg};

use crate::fsevents::{self, flag};

use super::state::State;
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
    std::os::unix::fs::symlink(outside.0.join("secret.txt"), share.0.join("escape_file")).unwrap();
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
