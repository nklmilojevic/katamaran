use std::collections::VecDeque;
use std::io;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use kat_proto::fscache::{Inval, encode, write_frame};

use crate::fsevents::{self, Stream};

use super::index::{DirIndex, everything, plan_with_index};
use super::{
    CONNECT_RETRY_BACKOFF, CONNECT_RETRY_MAX_BACKOFF, CONNECT_WARN_AFTER_FAILURES, CacheHooks,
    Exclusion, GUEST_WRITE_TIMEOUT, HANDSHAKE_TIMEOUT, IDLE_STOP, Input, LATENCY,
    MAX_RECHECK_EVENTS, NeedGuest, Nodes, QUEUE_BOUND, RECHECK, RealHooks, Share,
    candidate_exclusions,
};

/// Watch every share lazily and send what the guest must drop to the agent,
/// connecting via `sock` once the guest agent is listening and sends its
/// `KATF` ready handshake. Runs for the life of the process.
pub fn start(shares: Vec<Share>, extra_exclusions: Vec<PathBuf>, sock: PathBuf) -> io::Result<()> {
    let (tx, rx) = mpsc::sync_channel(QUEUE_BOUND);
    let overflow = Arc::new(AtomicBool::new(false));
    let wake_pending = Arc::new(AtomicBool::new(false));
    let need_guest: NeedGuest = Arc::new((Mutex::new(true), Condvar::new()));
    let roots: Vec<PathBuf> = shares
        .iter()
        .map(|s| std::fs::canonicalize(&s.root).unwrap_or_else(|_| s.root.clone()))
        .collect();
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let exclusions = candidate_exclusions(&roots, &extra_exclusions, home.as_deref());

    let wake_tx = Arc::new(Mutex::new(tx.clone()));
    for share in &shares {
        let tx = Arc::clone(&wake_tx);
        let pending = Arc::clone(&wake_pending);
        share.cache.set_notifier(move || {
            pending.store(true, Ordering::Release);
            let _ = tx
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .try_send(Input::Wake);
        });
    }

    let fs_tx = Arc::new(Mutex::new(tx.clone()));
    let fs_overflow = Arc::clone(&overflow);
    let start_stream = move |watch_roots: &[String], ex: &[String]| -> io::Result<Stream> {
        let tx = Arc::clone(&fs_tx);
        let ov = Arc::clone(&fs_overflow);
        Stream::start(watch_roots, ex, LATENCY, move |events| {
            let tx = tx.lock().unwrap_or_else(|e| e.into_inner());
            if let Err(TrySendError::Full(_)) = tx.try_send(Input::Fs(events)) {
                ov.store(true, Ordering::Release);
                let _ = tx.try_send(Input::Overflow);
            }
        })
    };

    let need_for_connect = Arc::clone(&need_guest);
    let stop = Arc::new(AtomicBool::new(false));
    let stop_for_connect = Arc::clone(&stop);
    thread::Builder::new()
        .name("fscache connect".into())
        .spawn(move || {
            connect_loop(
                &sock,
                &tx,
                &need_for_connect,
                &stop_for_connect,
                HANDSHAKE_TIMEOUT,
                CONNECT_RETRY_BACKOFF,
            );
        })?;
    thread::Builder::new()
        .name("fscache".into())
        .spawn(move || {
            let hooks = RealHooks(&shares);
            serve_with_disconnect(
                &rx,
                &overflow,
                &wake_pending,
                &roots,
                &exclusions,
                |i| shares[i].cache.view(),
                &hooks,
                start_stream,
                RECHECK,
                IDLE_STOP,
                || {
                    let (lock, cv) = &*need_guest;
                    *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
                    cv.notify_one();
                },
            );
            stop.store(true, Ordering::Release);
        })?;
    Ok(())
}

pub(super) fn connect_and_handshake(sock: &Path, timeout: Duration) -> io::Result<UnixStream> {
    let mut conn = UnixStream::connect(sock)?;
    let _ = conn.set_read_timeout(Some(timeout));
    kat_proto::fscache::read_ready(&mut conn)?;
    let _ = conn.set_read_timeout(None);
    Ok(conn)
}

pub(super) fn connect_loop(
    sock: &Path,
    tx: &SyncSender<Input>,
    need_guest: &NeedGuest,
    stop: &AtomicBool,
    handshake_timeout: Duration,
    retry_backoff: Duration,
) {
    let (lock, cv) = &**need_guest;
    let mut failures: u32 = 0;
    let mut delay = retry_backoff;
    while !stop.load(Ordering::Acquire) {
        {
            let mut needed = lock.lock().unwrap_or_else(|e| e.into_inner());
            while !*needed {
                if stop.load(Ordering::Acquire) {
                    return;
                }
                needed = cv.wait(needed).unwrap_or_else(|e| e.into_inner());
            }
        }
        if stop.load(Ordering::Acquire) {
            return;
        }
        match connect_and_handshake(sock, handshake_timeout) {
            Ok(conn) => {
                failures = 0;
                delay = retry_backoff;
                *lock.lock().unwrap_or_else(|e| e.into_inner()) = false;
                if tx.send(Input::Guest(conn)).is_err() {
                    return;
                }
            }
            Err(e) => {
                failures = failures.saturating_add(1);
                log::debug!("fscache: connect/ready handshake: {e}");
                if failures == CONNECT_WARN_AFTER_FAILURES {
                    log::warn!(
                        "fscache: guest agent not ready: {e}; shares will not be invalidated until it connects"
                    );
                }
                if stop.load(Ordering::Acquire) {
                    return;
                }
                thread::sleep(delay);
                delay = delay.saturating_mul(2).min(CONNECT_RETRY_MAX_BACKOFF);
            }
        }
    }
}

/// With KATAMARAN_FSCACHE_DEBUG set, a per-batch trace on stderr.
fn debug_on() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("KATAMARAN_FSCACHE_DEBUG").is_some())
}

fn send_invals(conn: &mut UnixStream, invals: &[Inval]) -> bool {
    for chunk in encode(invals) {
        if let Err(e) = write_frame(conn, &chunk) {
            log::warn!("fscache: guest gone: {e}");
            return false;
        }
    }
    true
}

pub(super) fn exclusion_accessed<N: Nodes>(
    views: &[Option<N>],
    dir_indices: &mut [DirIndex],
    roots: &[PathBuf],
    ex: &Exclusion,
) -> bool {
    for (i, view) in views.iter().enumerate() {
        let Some(v) = view else {
            continue;
        };
        if v.get(ex.dev, ex.ino).is_some() {
            return true;
        }
        dir_indices[i].refresh(v);
        if dir_indices[i].may_hold_dir(&roots[i], &ex.path) {
            return true;
        }
    }
    false
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn serve_with<N: Nodes, S>(
    rx: &Receiver<Input>,
    overflow: &AtomicBool,
    wake_pending: &AtomicBool,
    roots: &[PathBuf],
    all_exclusions: &[Exclusion],
    view_of: impl Fn(usize) -> Option<N>,
    hooks: &impl CacheHooks,
    start_stream: impl FnMut(&[String], &[String]) -> io::Result<S>,
    recheck: Duration,
    idle_stop: Duration,
) {
    serve_with_disconnect(
        rx,
        overflow,
        wake_pending,
        roots,
        all_exclusions,
        view_of,
        hooks,
        start_stream,
        recheck,
        idle_stop,
        || {},
    );
}

#[allow(clippy::too_many_arguments)]
pub(super) fn serve_with_disconnect<N: Nodes, S>(
    rx: &Receiver<Input>,
    overflow: &AtomicBool,
    wake_pending: &AtomicBool,
    roots: &[PathBuf],
    all_exclusions: &[Exclusion],
    view_of: impl Fn(usize) -> Option<N>,
    hooks: &impl CacheHooks,
    mut start_stream: impl FnMut(&[String], &[String]) -> io::Result<S>,
    recheck: Duration,
    idle_stop: Duration,
    mut on_disconnect: impl FnMut(),
) {
    let root_strings: Vec<String> = roots.iter().map(|r| r.display().to_string()).collect();
    let n_shares = roots.len();
    let mut guest: Option<UnixStream> = None;
    let mut stream: Option<S> = None;
    let mut stream_retry_at: Option<Instant> = None;
    let mut active_exclusions: Vec<Exclusion> = Vec::new();
    let mut dir_indices: Vec<DirIndex> = (0..n_shares).map(|_| DirIndex::default()).collect();
    let mut last_activity: Vec<u64> = vec![0; n_shares];
    let mut last_dir_seq: Vec<u64> = vec![0; n_shares];
    let mut had_activity: Vec<bool> = vec![false; n_shares];
    let mut idle_since: Option<Instant> = None;
    let mut again: VecDeque<(Instant, Vec<fsevents::Event>)> = VecDeque::new();
    let mut again_events: usize = 0;
    let mut rescan_again: Option<Instant> = None;

    loop {
        let now = Instant::now();
        let idle_deadline = if stream.is_some() {
            let at = idle_since.map_or(now + idle_stop, |t| t + idle_stop);
            // Teardown waits for a pending catch-up recheck, so do not wake before it.
            Some(rescan_again.map_or(at, |r| at.max(r)))
        } else {
            stream_retry_at
        };
        let next_deadline = [
            again.front().map(|(at, _)| *at),
            rescan_again,
            idle_deadline,
        ]
        .into_iter()
        .flatten()
        .min();

        let first = if wake_pending.swap(false, Ordering::AcqRel) {
            None
        } else {
            match next_deadline {
                Some(at) => match rx.recv_timeout(at.saturating_duration_since(now)) {
                    Ok(i) => Some(i),
                    Err(RecvTimeoutError::Timeout) => None,
                    Err(RecvTimeoutError::Disconnected) => return,
                },
                None => match rx.recv() {
                    Ok(i) => Some(i),
                    Err(_) => return,
                },
            }
        };

        let mut events = Vec::new();
        let mut rescan = false;
        let mut schedule_rescan_recheck = false;
        let mut guest_connected = false;
        for input in first.into_iter().chain(rx.try_iter()) {
            match input {
                Input::Guest(conn) => {
                    let _ = conn.set_write_timeout(Some(GUEST_WRITE_TIMEOUT));
                    guest = Some(conn);
                    guest_connected = true;
                }
                Input::Fs(e) => events.extend(e),
                Input::Overflow => {
                    rescan = true;
                    schedule_rescan_recheck = true;
                }
                Input::Wake => {}
            }
        }
        wake_pending.store(false, Ordering::Release);
        if overflow.swap(false, Ordering::AcqRel) {
            rescan = true;
            schedule_rescan_recheck = true;
            again.clear();
            again_events = 0;
        }

        if guest.is_none() {
            stream = None;
            stream_retry_at = None;
            active_exclusions.clear();
            idle_since = None;
            again.clear();
            again_events = 0;
            rescan_again = None;
            for idx in &mut dir_indices {
                *idx = DirIndex::default();
            }
            for i in 0..n_shares {
                hooks.disarm_activity(i);
                hooks.disarm_dir_change(i);
            }
            continue;
        }

        let now = Instant::now();
        let views: Vec<Option<N>> = (0..n_shares).map(&view_of).collect();

        // Check whether any share currently holds non-root nodes or saw new activity.
        let mut any_active = false;
        for (i, view) in views.iter().enumerate() {
            if let Some(v) = view {
                let act = v.activity();
                if v.len() > 1 || act != last_activity[i] {
                    any_active = true;
                }
            }
        }

        if stream.is_none() {
            if !any_active {
                for i in 0..n_shares {
                    hooks.arm_activity(i);
                }
                // Dekker re-check after arming so activity racing with arming is never missed.
                for (i, view) in views.iter().enumerate() {
                    if let Some(v) = view
                        && (v.len() > 1 || v.activity() != last_activity[i])
                    {
                        any_active = true;
                        break;
                    }
                }
            }
            if !any_active {
                // Dormant: nothing cached in any share, no FSEvents stream running.
                stream_retry_at = None;
                rescan_again = None;
                if guest_connected && debug_on() {
                    eprintln!("fscache: guest connected, dormant (no cached share entries)");
                }
                continue;
            }
            for i in 0..n_shares {
                hooks.disarm_activity(i);
            }
            if stream_retry_at.is_none_or(|at| now >= at) {
                let desired: Vec<Exclusion> = all_exclusions
                    .iter()
                    .filter(|ex| !exclusion_accessed(&views, &mut dir_indices, roots, ex))
                    .cloned()
                    .collect();
                let ex_strings: Vec<String> = desired
                    .iter()
                    .map(|ex| ex.path.display().to_string())
                    .collect();
                match start_stream(&root_strings, &ex_strings) {
                    Ok(s) => {
                        stream = Some(s);
                        stream_retry_at = None;
                        active_exclusions = desired;
                        idle_since = None;
                        rescan = true;
                        schedule_rescan_recheck = true;
                        for (i, view) in views.iter().enumerate() {
                            if let Some(v) = view {
                                last_activity[i] = v.activity();
                                last_dir_seq[i] = v.dir_seq();
                                had_activity[i] = true;
                            }
                        }
                        if debug_on() {
                            eprintln!(
                                "fscache: started FSEvents stream (exclusions={:?})",
                                ex_strings
                            );
                        }
                    }
                    Err(e) => {
                        log::warn!("fscache: start FSEvents stream: {e}");
                        stream_retry_at = Some(now + idle_stop);
                        // Still invalidate whatever is currently cached so the guest doesn't stay stale.
                        rescan = true;
                        schedule_rescan_recheck = true;
                    }
                }
            }
        } else if guest_connected {
            rescan = true;
            schedule_rescan_recheck = true;
        }

        // While active, track idle time and drop exclusions if the guest looks up
        // an excluded directory.
        if stream.is_some() {
            let mut active_now = false;
            for (i, view) in views.iter().enumerate() {
                if let Some(v) = view {
                    let act = v.activity();
                    if act != last_activity[i] {
                        last_activity[i] = act;
                        had_activity[i] = true;
                        active_now = true;
                    }
                    if v.len() > 1 {
                        had_activity[i] = true;
                        active_now = true;
                    }
                }
            }
            if active_now {
                idle_since = None;
            } else {
                let since = *idle_since.get_or_insert(now);
                if now.duration_since(since) >= idle_stop && rescan_again.is_none() && !rescan {
                    // Drop any root-level negative dentries / cached directory listings
                    // and root attributes before tearing down the FSEvents stream.
                    let mut root_invals = Vec::new();
                    for (i, view) in views.iter().enumerate() {
                        if let Some(v) = view {
                            if had_activity[i] || !events.is_empty() {
                                dir_indices[i].refresh(v);
                                if let Some(root_id) = dir_indices[i].root_id() {
                                    root_invals.push(Inval::ExpireDir {
                                        share: i as u32,
                                        dir: root_id,
                                    });
                                }
                                had_activity[i] = false;
                            }
                            last_activity[i] = v.activity();
                        }
                    }
                    if !root_invals.is_empty()
                        && let Some(conn) = guest.as_mut()
                        && !send_invals(conn, &root_invals)
                    {
                        guest = None;
                        on_disconnect();
                    }
                    stream = None;
                    stream_retry_at = None;
                    active_exclusions.clear();
                    idle_since = None;
                    again.clear();
                    again_events = 0;
                    for idx in &mut dir_indices {
                        *idx = DirIndex::default();
                    }
                    for i in 0..n_shares {
                        hooks.disarm_dir_change(i);
                    }
                    if guest.is_some() {
                        for i in 0..n_shares {
                            hooks.arm_activity(i);
                        }
                        // Dekker re-check: if activity arrived during teardown, wake immediately.
                        let raced = views.iter().enumerate().any(|(i, view)| {
                            view.as_ref()
                                .is_some_and(|v| v.len() > 1 || v.activity() != last_activity[i])
                        });
                        if raced {
                            wake_pending.store(true, Ordering::Release);
                        }
                    }
                    if debug_on() {
                        eprintln!("fscache: stopped FSEvents stream (idle)");
                    }
                    continue;
                }
            }

            // Dynamically drop any exclusion that the guest has now looked up.
            if !active_exclusions.is_empty() {
                let mut recheck_exclusions = true;
                while recheck_exclusions && !active_exclusions.is_empty() {
                    recheck_exclusions = false;
                    for (i, view) in views.iter().enumerate() {
                        if let Some(v) = view {
                            last_dir_seq[i] = v.dir_seq();
                        }
                    }
                    let remaining: Vec<Exclusion> = active_exclusions
                        .iter()
                        .filter(|ex| !exclusion_accessed(&views, &mut dir_indices, roots, ex))
                        .cloned()
                        .collect();
                    if remaining.len() < active_exclusions.len() {
                        let ex_strings: Vec<String> = remaining
                            .iter()
                            .map(|ex| ex.path.display().to_string())
                            .collect();
                        // Start the replacement stream BEFORE dropping the old one so
                        // there is no coverage gap.
                        match start_stream(&root_strings, &ex_strings) {
                            Ok(new_stream) => {
                                let old_stream = stream.replace(new_stream);
                                drop(old_stream);
                                active_exclusions = remaining;
                                rescan = true;
                                schedule_rescan_recheck = true;
                                if debug_on() {
                                    eprintln!(
                                        "fscache: updated FSEvents exclusions={:?}",
                                        ex_strings
                                    );
                                }
                            }
                            Err(e) => {
                                log::warn!("fscache: restart FSEvents stream: {e}");
                                rescan = true;
                                schedule_rescan_recheck = true;
                                break;
                            }
                        }
                    }
                    if !active_exclusions.is_empty() {
                        for i in 0..n_shares {
                            hooks.arm_dir_change(i);
                        }
                        // Dekker re-check after arming.
                        if views.iter().enumerate().any(|(i, view)| {
                            view.as_ref()
                                .is_some_and(|v| v.dir_seq() != last_dir_seq[i])
                        }) {
                            for i in 0..n_shares {
                                hooks.disarm_dir_change(i);
                            }
                            recheck_exclusions = true;
                        }
                    } else {
                        for i in 0..n_shares {
                            hooks.disarm_dir_change(i);
                        }
                    }
                }
            }
        }

        if !rescan && !events.is_empty() {
            if again.len() >= QUEUE_BOUND
                || again_events.saturating_add(events.len()) > MAX_RECHECK_EVENTS
            {
                again.clear();
                again_events = 0;
                rescan = true;
                schedule_rescan_recheck = true;
            } else {
                again_events += events.len();
                again.push_back((now + recheck, events.clone()));
            }
        }
        if let Some(at) = rescan_again
            && at <= now
        {
            rescan_again = None;
            rescan = true;
        }
        if schedule_rescan_recheck {
            again.clear();
            again_events = 0;
            rescan_again = Some(now + recheck);
        }
        while let Some((_, due)) = again.pop_front_if(|(at, _)| *at <= now) {
            again_events = again_events.saturating_sub(due.len());
            events.extend(due);
        }

        if !rescan && events.is_empty() {
            continue;
        }

        let Some(conn) = guest.as_mut() else {
            continue;
        };
        let t = Instant::now();
        let mut invals = Vec::new();
        for (i, root) in roots.iter().enumerate() {
            let Some(view) = views[i].as_ref() else {
                continue;
            };
            if rescan {
                dir_indices[i].refresh(view);
                invals.extend(everything(view, i as u32));
            } else {
                invals.extend(plan_with_index(
                    view,
                    &mut dir_indices[i],
                    i as u32,
                    root,
                    &events,
                ));
            }
        }
        if debug_on() {
            eprintln!(
                "fscache: {} events -> {} invalidations in {:?}",
                events.len(),
                invals.len(),
                t.elapsed()
            );
            for e in events.iter().take(20) {
                eprintln!("fscache:   event {e:?}");
            }
            for i in invals.iter().take(20) {
                eprintln!("fscache:   inval {i:?}");
            }
        }
        if !send_invals(conn, &invals) {
            guest = None;
            on_disconnect();
            stream = None;
            stream_retry_at = None;
            active_exclusions.clear();
            idle_since = None;
            again.clear();
            again_events = 0;
            rescan_again = None;
            for idx in &mut dir_indices {
                *idx = DirIndex::default();
            }
            for i in 0..n_shares {
                hooks.disarm_activity(i);
                hooks.disarm_dir_change(i);
            }
        }
    }
}
