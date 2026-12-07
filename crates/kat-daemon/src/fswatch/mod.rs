use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime};

use kat_proto::{FsEvent, Msg};

use crate::fsevents::{self, Stream};
use crate::lifecycle::Control;

mod reconcile;
mod state;
#[cfg(test)]
mod tests;

use state::{State, unix_time};

const LATENCY: f64 = 0.01;
const RESTART_DELAY: Duration = Duration::from_millis(5);
const NEW_WATCH_CATCHUP_DELAY: Duration = Duration::from_millis(30);
const HOLD: Duration = Duration::from_millis(50);
const MAX_EVENT_BYTES: usize = kat_proto::MAX_FRAME - kat_proto::HEADER;
const MAX_INPUT_QUEUE: usize = 2048;
const MAX_WATCHES: usize = 16_384;
const MAX_CHILDREN_PER_DIR: usize = 32_768;
const MAX_HELD: usize = 4096;
const MAX_MOVED_OUT: usize = 4096;
const WATCH_SLACK: Duration = Duration::from_millis(50);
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

    pub fn handle(&self, msg: Msg) {
        let input = match msg {
            Msg::FsWatch { id, dir, path } => ControlMsg::Watch { id, dir, path },
            Msg::FsUnwatch { id } => ControlMsg::Unwatch(id),
            Msg::FsWatchReset => ControlMsg::Reset,
            _ => return,
        };
        self.queue.push_control(input);
    }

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
                        rescans.push((Instant::now() + NEW_WATCH_CATCHUP_DELAY, new));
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
                let res = if out.is_paused() {
                    out.try_send(&Msg::FsEvents(chunk))
                } else {
                    out.send(&Msg::FsEvents(chunk))
                };
                match res {
                    Ok(()) => {}
                    Err(e)
                        if matches!(
                            e.kind(),
                            std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
                        ) =>
                    {
                        debug(format_args!(
                            "control queue full while sending fsevents ({e}); keeping watcher alive"
                        ));
                        break;
                    }
                    Err(_) => return,
                }
            }
        }
    }
}

fn debug(what: std::fmt::Arguments<'_>) {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    if *ON.get_or_init(|| std::env::var_os("KATAMARAN_FSWATCH_DEBUG").is_some()) {
        let (s, ns) = unix_time(SystemTime::now());
        eprintln!("fswatch {s}.{:03}: {what}", ns / 1_000_000);
    }
}
