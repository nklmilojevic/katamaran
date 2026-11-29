use std::collections::{BTreeMap, BTreeSet};
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use kat_proto::PortProto;

use super::api::{ForwardApi, ForwardError};

/// The host's view of the forwards: which ports are exposed and which the
/// Mac refused. A refused port is reported once and retried only after the
/// guest stops and starts listening on it again.
pub struct Forwards<A: ForwardApi> {
    pub(super) api: A,
    active: BTreeSet<(PortProto, u16)>,
    /// Active ports whose last `unexpose` failed ambiguously; a re-add must
    /// verify or recreate the upstream before treating the port as live.
    remove_failed: BTreeSet<(PortProto, u16)>,
    /// Non-active ports (e.g. refused after a failed rollback, or transient
    /// expose) that may still own upstream state requiring `unexpose` on remove.
    cleanup_pending: BTreeSet<(PortProto, u16)>,
    refused: BTreeMap<(PortProto, u16), String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Forwarded(PortProto, u16, Vec<Ipv4Addr>),
    Refused(PortProto, u16, String),
    RefusedCleared(PortProto, u16),
    Transient(PortProto, u16, String),
    CapacityWait(PortProto, u16, String),
    Removed(PortProto, u16),
    RemoveFailed(PortProto, u16, String),
    /// The worker made its first attempt at `PortChange::Remove` number `.2`
    /// for the port: emitted exactly once per remove, right after that
    /// attempt's own events. A failed attempt keeps retrying in the
    /// background and reports `Removed` / `RefusedCleared` on success. The
    /// session matches it against the latest remove it sent.
    RemoveDone(PortProto, u16, u64),
}

impl<A: ForwardApi> Forwards<A> {
    pub fn new(api: A) -> Self {
        Forwards {
            api,
            active: BTreeSet::new(),
            remove_failed: BTreeSet::new(),
            cleanup_pending: BTreeSet::new(),
            refused: BTreeMap::new(),
        }
    }

    pub fn add(&mut self, proto: PortProto, port: u16) -> Option<Event> {
        let key = (proto, port);
        if self.remove_failed.contains(&key) {
            return match self.api.ensure_exposed(proto, port) {
                Ok(()) => {
                    self.remove_failed.remove(&key);
                    self.cleanup_pending.remove(&key);
                    // Re-report the forward: its failed removal was shown in
                    // status, and the listener may have been rebound.
                    Some(Event::Forwarded(
                        proto,
                        port,
                        self.api.port_addrs(proto, port),
                    ))
                }
                Err(ForwardError::Transient(e)) => Some(Event::Transient(proto, port, e)),
                Err(ForwardError::CapacityExhausted(e)) => {
                    Some(Event::CapacityWait(proto, port, e))
                }
                Err(ForwardError::Refused(e)) => {
                    self.active.remove(&key);
                    self.remove_failed.remove(&key);
                    if self.api.has_pending_cleanup(proto, port) {
                        self.cleanup_pending.insert(key);
                    } else {
                        self.cleanup_pending.remove(&key);
                    }
                    self.refused.insert(key, e.clone());
                    Some(Event::Refused(proto, port, e))
                }
            };
        }
        if self.active.contains(&key) || self.refused.contains_key(&key) {
            return None;
        }
        match self.api.expose(proto, port) {
            Ok(()) => {
                self.cleanup_pending.remove(&key);
                self.active.insert(key);
                let addrs = self.api.port_addrs(proto, port);
                Some(Event::Forwarded(proto, port, addrs))
            }
            Err(ForwardError::Refused(e)) => {
                if self.api.has_pending_cleanup(proto, port) {
                    self.cleanup_pending.insert(key);
                } else {
                    self.cleanup_pending.remove(&key);
                }
                self.refused.insert(key, e.clone());
                Some(Event::Refused(proto, port, e))
            }
            Err(ForwardError::CapacityExhausted(e)) => {
                if self.api.has_pending_cleanup(proto, port) {
                    self.cleanup_pending.insert(key);
                }
                Some(Event::CapacityWait(proto, port, e))
            }
            Err(ForwardError::Transient(e)) => {
                if self.api.has_pending_cleanup(proto, port) {
                    self.cleanup_pending.insert(key);
                }
                Some(Event::Transient(proto, port, e))
            }
        }
    }

    pub fn remove(&mut self, proto: PortProto, port: u16) -> Option<Event> {
        let key = (proto, port);
        if self.refused.remove(&key).is_some() {
            if !self.cleanup_pending.contains(&key) {
                return Some(Event::RefusedCleared(proto, port));
            }
            return Some(match self.api.unexpose(proto, port) {
                Ok(()) => {
                    self.cleanup_pending.remove(&key);
                    Event::RefusedCleared(proto, port)
                }
                Err(e) => Event::RemoveFailed(proto, port, e.to_string()),
            });
        }
        if self.cleanup_pending.contains(&key) && !self.active.contains(&key) {
            return Some(match self.api.unexpose(proto, port) {
                Ok(()) => {
                    self.cleanup_pending.remove(&key);
                    Event::RefusedCleared(proto, port)
                }
                Err(e) => Event::RemoveFailed(proto, port, e.to_string()),
            });
        }
        if !self.active.contains(&key) {
            return None;
        }
        Some(match self.api.unexpose(proto, port) {
            Ok(()) => {
                self.active.remove(&key);
                self.remove_failed.remove(&key);
                // The Mac side is gone, but gvproxy may still hold upstream
                // state (its unexpose failed after the listeners closed):
                // keep it for the worker's cleanup retry.
                if self.api.has_pending_cleanup(proto, port) {
                    self.cleanup_pending.insert(key);
                } else {
                    self.cleanup_pending.remove(&key);
                }
                Event::Removed(proto, port)
            }
            Err(e) => {
                self.remove_failed.insert(key);
                Event::RemoveFailed(proto, port, e.to_string())
            }
        })
    }

    fn port_label(&self, proto: PortProto, port: u16) -> String {
        self.api.port_label(proto, port)
    }

    /// Whether `port` is an active forward (as opposed to a refused port whose
    /// removal only cleans up gvproxy state).
    fn is_active(&self, proto: PortProto, port: u16) -> bool {
        self.active.contains(&(proto, port))
    }

    /// Whether a removed port still has gvproxy state to clean up.
    fn needs_cleanup(&self, proto: PortProto, port: u16) -> bool {
        let key = (proto, port);
        !self.active.contains(&key) && self.cleanup_pending.contains(&key)
    }

    #[cfg(test)]
    pub(super) fn active(&self) -> impl Iterator<Item = &(PortProto, u16)> {
        self.active.iter()
    }
}

pub enum PortChange {
    Add(PortProto, u16),
    /// Remove the port; `.2` is a caller-chosen sequence number echoed back
    /// in [`Event::RemoveDone`].
    Remove(PortProto, u16, u64),
}

enum WorkerMsg {
    Change(PortChange),
    CapacityAvailable,
    Shutdown,
}

/// Handle to the port-forwarder worker thread. Dropping it signals shutdown,
/// closes the command channel, and waits for any in-flight operation plus RAII
/// listener and socket cleanup before a restart can bind them again.
pub struct Forwarder {
    pub(super) shutdown: Arc<AtomicBool>,
    _capacity_sub: Option<crate::autofwd::CapacitySubscription>,
    tx: Option<Sender<WorkerMsg>>,
    thread: Option<JoinHandle<()>>,
}

impl Forwarder {
    pub fn send(&self, change: PortChange) -> Result<(), mpsc::SendError<PortChange>> {
        match &self.tx {
            Some(tx) => {
                tx.send(WorkerMsg::Change(change))
                    .map_err(|mpsc::SendError(msg)| match msg {
                        WorkerMsg::Change(c) => mpsc::SendError(c),
                        WorkerMsg::CapacityAvailable | WorkerMsg::Shutdown => unreachable!(),
                    })
            }
            None => Err(mpsc::SendError(change)),
        }
    }
}

impl Drop for Forwarder {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        self._capacity_sub.take();
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(WorkerMsg::Shutdown);
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

const TRANSIENT_RETRY_BASE: Duration = Duration::from_millis(200);
const TRANSIENT_RETRY_MAX: Duration = Duration::from_secs(2);
pub(super) const MAX_TRANSIENT_RETRIES: u32 = 30;

#[derive(Clone, Copy, PartialEq, Eq)]
enum PendingOp {
    Add,
    Remove,
}

/// Apply guest port changes on a worker thread, so a slow gvproxy call never
/// holds up the control loop. Reports each resulting [`Event`] to `on_event`.
pub fn spawn_forwarder(
    api: impl ForwardApi + Send + 'static,
    on_event: impl FnMut(Event) + Send + 'static,
) -> anyhow::Result<Forwarder> {
    spawn_forwarder_with(api, TRANSIENT_RETRY_BASE, on_event)
}

pub(super) fn spawn_forwarder_with<A: ForwardApi + Send + 'static>(
    api: A,
    retry_base: Duration,
    mut on_event: impl FnMut(Event) + Send + 'static,
) -> anyhow::Result<Forwarder> {
    let (tx, rx) = mpsc::channel::<WorkerMsg>();
    let shutdown = Arc::new(AtomicBool::new(false));
    let worker_shutdown = shutdown.clone();
    let capacity_sub = api.listener_budget().map(|budget| {
        let wake_tx = tx.clone();
        budget.subscribe_listener_release(move || {
            let _ = wake_tx.send(WorkerMsg::CapacityAvailable);
        })
    });
    let thread = thread::Builder::new()
        .name("port-forward".into())
        .spawn(move || {
            let mut fwd = Forwards::new(api);
            let mut pending: BTreeMap<(PortProto, u16), (PendingOp, Instant, u32)> =
                BTreeMap::new();
            // FIFO queue of ports waiting for daemon listener descriptors.
            let mut capacity_wait: Vec<(PortProto, u16)> = Vec::new();
            let retry_max = TRANSIENT_RETRY_MAX.max(retry_base);
            loop {
                if worker_shutdown.load(Ordering::SeqCst) {
                    return;
                }
                let next_due = pending.values().map(|(_, at, _)| *at).min();
                let got = match next_due {
                    Some(at) => rx.recv_timeout(at.saturating_duration_since(Instant::now())),
                    None => rx.recv().map_err(|_| RecvTimeoutError::Disconnected),
                };
                if worker_shutdown.load(Ordering::SeqCst) {
                    return;
                }
                match got {
                    Ok(WorkerMsg::Change(PortChange::Add(proto, port))) => {
                        let key = (proto, port);
                        pending.remove(&key);
                        capacity_wait.retain(|&k| k != key);
                        match fwd.add(proto, port) {
                            Some(e @ Event::Transient(..)) => {
                                pending
                                    .insert(key, (PendingOp::Add, Instant::now() + retry_base, 1));
                                report(&e, &fwd.port_label(proto, port));
                                on_event(e);
                            }
                            Some(e @ Event::CapacityWait(..)) => {
                                capacity_wait.push(key);
                                report(&e, &fwd.port_label(proto, port));
                                on_event(e);
                            }
                            Some(e) => {
                                report(&e, &fwd.port_label(proto, port));
                                on_event(e);
                            }
                            None => {}
                        }
                    }
                    Ok(WorkerMsg::Change(PortChange::Remove(proto, port, seq))) => {
                        let key = (proto, port);
                        pending.remove(&key);
                        capacity_wait.retain(|&k| k != key);
                        let label = fwd.port_label(proto, port);
                        let was_active = fwd.is_active(proto, port);
                        match fwd.remove(proto, port) {
                            Some(e @ Event::RemoveFailed(..)) => {
                                pending.insert(
                                    key,
                                    (PendingOp::Remove, Instant::now() + retry_base, 1),
                                );
                                report_removal_failure(&e, &label, was_active, true);
                                on_event(removal_failure(e, was_active));
                            }
                            Some(e) => {
                                report(&e, &label);
                                on_event(e);
                                if fwd.needs_cleanup(proto, port) {
                                    pending.insert(
                                        key,
                                        (PendingOp::Remove, Instant::now() + retry_base, 1),
                                    );
                                }
                            }
                            // Nothing was forwarded (the add was still being
                            // retried or waited for capacity): clear any
                            // error the cancelled add reported.
                            None => on_event(Event::RefusedCleared(proto, port)),
                        }
                        // The first attempt is done; failures keep retrying
                        // in the background and report `Removed` or
                        // `RefusedCleared` when they succeed.
                        on_event(Event::RemoveDone(proto, port, seq));
                    }
                    Ok(WorkerMsg::CapacityAvailable) => {
                        let queued = std::mem::take(&mut capacity_wait);
                        for (proto, port) in queued {
                            if worker_shutdown.load(Ordering::SeqCst) {
                                return;
                            }
                            let key = (proto, port);
                            match fwd.add(proto, port) {
                                Some(Event::CapacityWait(..)) => {
                                    capacity_wait.push(key);
                                }
                                Some(e @ Event::Transient(..)) => {
                                    pending.insert(
                                        key,
                                        (PendingOp::Add, Instant::now() + retry_base, 1),
                                    );
                                    report(&e, &fwd.port_label(proto, port));
                                    on_event(e);
                                }
                                Some(e) => {
                                    report(&e, &fwd.port_label(proto, port));
                                    on_event(e);
                                }
                                None => {}
                            }
                        }
                    }
                    Ok(WorkerMsg::Shutdown) => return,
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => return,
                }

                let now = Instant::now();
                let due: Vec<((PortProto, u16), PendingOp, u32)> = pending
                    .iter()
                    .filter(|(_, (_, at, _))| *at <= now)
                    .map(|(&k, &(op, _, attempts))| (k, op, attempts))
                    .collect();
                for ((proto, port), op, attempts) in due {
                    if worker_shutdown.load(Ordering::SeqCst) {
                        return;
                    }
                    let key = (proto, port);
                    pending.remove(&key);
                    let delay = retry_base
                        .saturating_mul(1u32 << attempts.min(4))
                        .min(retry_max);
                    match op {
                        PendingOp::Add => match fwd.add(proto, port) {
                            Some(e @ Event::Transient(..)) => {
                                if attempts < MAX_TRANSIENT_RETRIES {
                                    pending.insert(
                                        key,
                                        (PendingOp::Add, Instant::now() + delay, attempts + 1),
                                    );
                                } else {
                                    report(&e, &fwd.port_label(proto, port));
                                    on_event(e);
                                }
                            }
                            Some(e @ Event::CapacityWait(..)) => {
                                if !capacity_wait.contains(&key) {
                                    capacity_wait.push(key);
                                    report(&e, &fwd.port_label(proto, port));
                                    on_event(e);
                                }
                            }
                            Some(e) => {
                                report(&e, &fwd.port_label(proto, port));
                                on_event(e);
                            }
                            None => {}
                        },
                        PendingOp::Remove => {
                            let label = fwd.port_label(proto, port);
                            let was_active = fwd.is_active(proto, port);
                            match fwd.remove(proto, port) {
                                Some(e @ Event::RemoveFailed(..)) => {
                                    if attempts < MAX_TRANSIENT_RETRIES {
                                        pending.insert(
                                            key,
                                            (
                                                PendingOp::Remove,
                                                Instant::now() + delay,
                                                attempts + 1,
                                            ),
                                        );
                                    } else {
                                        report_removal_failure(&e, &label, was_active, false);
                                        on_event(removal_failure(e, was_active));
                                    }
                                }
                                Some(e) => {
                                    report(&e, &label);
                                    on_event(e);
                                    if fwd.needs_cleanup(proto, port)
                                        && attempts < MAX_TRANSIENT_RETRIES
                                    {
                                        pending.insert(
                                            key,
                                            (
                                                PendingOp::Remove,
                                                Instant::now() + delay,
                                                attempts + 1,
                                            ),
                                        );
                                    }
                                }
                                None => {}
                            }
                        }
                    }
                }
            }
        })?;
    Ok(Forwarder {
        shutdown,
        _capacity_sub: capacity_sub,
        tx: Some(tx),
        thread: Some(thread),
    })
}

/// The event to report for a failed remove. Only an active forward may
/// still be listening on the Mac; for a non-active port (refused, cancelled,
/// or whose Mac listeners already closed), the failure only concerns gvproxy
/// cleanup (retried in the background), so its error is cleared instead.
fn removal_failure(e: Event, was_active: bool) -> Event {
    match e {
        Event::RemoveFailed(proto, port, _) if !was_active => Event::RefusedCleared(proto, port),
        e => e,
    }
}

/// Log a failed remove: for a non-active port it only concerns gvproxy cleanup.
pub(super) fn report_removal_failure(e: &Event, addrs: &str, was_active: bool, retrying: bool) {
    match e {
        Event::RemoveFailed(proto, port, why) if !was_active => {
            let action = if retrying { "retrying" } else { "giving up" };
            eprintln!(
                "katamaran: cleaning up gvproxy state for {addrs}:{port}/{} failed ({why}); {action}",
                proto.as_str()
            );
        }
        e => report(e, addrs),
    }
}

fn report(e: &Event, addrs: &str) {
    match e {
        Event::Forwarded(proto, port, bound) => {
            println!(
                "katamaran: forwarding {}:{port}/{}",
                addrs_label(bound),
                proto.as_str()
            )
        }
        Event::Refused(proto, port, why) => eprintln!(
            "katamaran: cannot forward {addrs}:{port}/{} ({why}); skipped",
            proto.as_str()
        ),
        Event::RefusedCleared(..) | Event::RemoveDone(..) => {}
        Event::Transient(proto, port, why) => eprintln!(
            "katamaran: transient error forwarding {addrs}:{port}/{} ({why})",
            proto.as_str()
        ),
        Event::CapacityWait(proto, port, why) => eprintln!(
            "katamaran: deferring forward {addrs}:{port}/{} ({why}); will retry when a listener closes",
            proto.as_str()
        ),
        Event::Removed(proto, port) => {
            println!(
                "katamaran: stopped forwarding {addrs}:{port}/{}",
                proto.as_str()
            )
        }
        Event::RemoveFailed(proto, port, why) => eprintln!(
            "katamaran: cannot remove forward {addrs}:{port}/{} ({why})",
            proto.as_str()
        ),
    }
}

/// The Mac addresses forwards listen on, for log lines: `127.0.0.1`, or
/// `{127.0.0.1,172.16.1.200}`.
pub fn addrs_label(addrs: &[Ipv4Addr]) -> String {
    match addrs {
        [one] => one.to_string(),
        many => format!(
            "{{{}}}",
            many.iter()
                .map(Ipv4Addr::to_string)
                .collect::<Vec<_>>()
                .join(",")
        ),
    }
}
