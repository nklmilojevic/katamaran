pub mod budget;
pub mod relay;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::io;
use std::net::Ipv4Addr;
#[cfg(test)]
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use tokio::net::TcpListener as TokioTcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::net::{BindError, LoopbackTcpListener, addrs_label};

pub use budget::{
    CapacitySubscription, ConnLimit, RelayBudget, auto_conn_limit_for_budget,
    auto_listener_fd_limit_for_budget, published_conn_limit_for_budget, raise_nofile_limit,
};
use budget::{ListenerPermit, MIN_LISTENER_FDS};
#[cfg(test)]
pub use budget::{MAX_CONNS, PUBLISHED_MAX_CONNS_PER_PORT, PUBLISHED_MAX_CONNS_TOTAL};
pub use relay::Upstream;
use relay::{LimitLog, LiveRelays, RelayPermit, relay_connection};

const ACCEPT_ERR_BACKOFF: Duration = Duration::from_millis(50);

/// Why [`AutoForwards::add`] failed to start listening on a port.
#[derive(Debug)]
pub enum AddError {
    /// Process or class descriptor budget could not accommodate this port.
    CapacityExhausted(String),
    /// Binding the host loopback sockets failed.
    Io(io::Error),
}

impl std::fmt::Display for AddError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AddError::CapacityExhausted(msg) => f.write_str(msg),
            AddError::Io(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for AddError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            AddError::CapacityExhausted(_) => None,
            AddError::Io(e) => Some(e),
        }
    }
}

impl From<io::Error> for AddError {
    fn from(e: io::Error) -> Self {
        AddError::Io(e)
    }
}

struct Forward {
    shutdown_tx: watch::Sender<bool>,
    accept_tasks: Vec<JoinHandle<()>>,
    exited: Arc<AtomicBool>,
    addrs: Vec<Ipv4Addr>,
    _listener_permits: Vec<ListenerPermit>,
    budget: RelayBudget,
}

impl Drop for Forward {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        let tasks = std::mem::take(&mut self.accept_tasks);
        if !tasks.is_empty() {
            crate::runtime::block_on(async move {
                for task in tasks {
                    let _ = task.await;
                }
            });
        }
        // Release `_listener_permits` before signaling subscribers so waking
        // callers immediately observe freed descriptor budget.
        self._listener_permits.clear();
        self.budget.notify_listener_released();
    }
}

/// Host listeners mirroring guest listening ports (`127.0.0.1:<port>` or custom
/// `forward_addresses`), backed by the shared multi-thread Tokio runtime.
pub struct AutoForwards {
    upstream: Upstream,
    addrs: Vec<Ipv4Addr>,
    active: HashMap<u16, Forward>,
    /// Retained per-port relay counters outliving `remove(port)` so draining
    /// relays still count against `per_port` if a port is quickly re-added.
    port_conns: HashMap<u16, Arc<AtomicUsize>>,
    active_conns: Arc<AtomicUsize>,
    max_class_conns: usize,
    max_port_conns: Option<usize>,
    class_listener_fds: Arc<AtomicUsize>,
    max_class_listener_fds: Option<usize>,
    budget: RelayBudget,
    relays: LiveRelays,
}

impl AutoForwards {
    #[cfg(test)]
    pub fn new(guest: &Path) -> AutoForwards {
        Self::with(
            Upstream::AutoForward(guest.to_path_buf()),
            &[Ipv4Addr::LOCALHOST],
        )
    }

    #[cfg(test)]
    pub fn with(upstream: Upstream, addrs: &[Ipv4Addr]) -> AutoForwards {
        Self::with_budget(upstream, addrs, RelayBudget::default())
    }

    pub fn with_budget(
        upstream: Upstream,
        addrs: &[Ipv4Addr],
        budget: RelayBudget,
    ) -> AutoForwards {
        let (limit, max_class_listener_fds) = match upstream {
            Upstream::AutoForward(_) => {
                let published_relays = addrs != [Ipv4Addr::LOCALHOST];
                (
                    auto_conn_limit_for_budget(&budget, published_relays),
                    auto_listener_fd_limit_for_budget(&budget, published_relays),
                )
            }
            Upstream::PerPort(_) => (published_conn_limit_for_budget(&budget), None),
        };
        Self::with_limits_and_budget(upstream, addrs, limit, max_class_listener_fds, budget)
    }

    #[cfg(test)]
    pub fn with_limit(upstream: Upstream, addrs: &[Ipv4Addr], limit: ConnLimit) -> AutoForwards {
        let max_relays = match limit {
            ConnLimit::Shared(n) => n,
            ConnLimit::PerPort { total, .. } => total,
        };
        Self::with_limits_and_budget(upstream, addrs, limit, None, RelayBudget::new(max_relays))
    }

    pub fn with_limits_and_budget(
        upstream: Upstream,
        addrs: &[Ipv4Addr],
        limit: ConnLimit,
        max_class_listener_fds: Option<usize>,
        budget: RelayBudget,
    ) -> AutoForwards {
        let (max_class_conns, max_port_conns) = match limit {
            ConnLimit::Shared(total) => (total, None),
            ConnLimit::PerPort { per_port, total } => (total, Some(per_port)),
        };
        let addrs = if addrs.is_empty() {
            vec![Ipv4Addr::LOCALHOST]
        } else {
            addrs.to_vec()
        };
        AutoForwards {
            upstream,
            addrs,
            active: HashMap::new(),
            port_conns: HashMap::new(),
            active_conns: Arc::new(AtomicUsize::new(0)),
            max_class_conns,
            max_port_conns,
            class_listener_fds: Arc::new(AtomicUsize::new(0)),
            max_class_listener_fds,
            budget,
            relays: LiveRelays::default(),
        }
    }

    #[cfg(test)]
    pub fn with_limit_and_budget(
        upstream: Upstream,
        addrs: &[Ipv4Addr],
        limit: ConnLimit,
        budget: RelayBudget,
    ) -> AutoForwards {
        Self::with_limits_and_budget(upstream, addrs, limit, None, budget)
    }

    fn reap_exited(&mut self) {
        let exited: Vec<u16> = self
            .active
            .iter()
            .filter_map(|(&port, f)| f.exited.load(Ordering::Acquire).then_some(port))
            .collect();
        for port in exited {
            self.active.remove(&port);
        }
        self.port_conns
            .retain(|port, c| self.active.contains_key(port) || c.load(Ordering::Acquire) > 0);
    }

    pub fn addrs(&self) -> &[Ipv4Addr] {
        &self.addrs
    }

    pub fn bound_addrs(&self, port: u16) -> Option<&[Ipv4Addr]> {
        self.active
            .get(&port)
            .filter(|f| !f.exited.load(Ordering::Acquire))
            .map(|f| f.addrs.as_slice())
    }

    pub fn label(&self) -> String {
        addrs_label(&self.addrs)
    }

    pub fn bound_label(&self, port: u16) -> String {
        self.bound_addrs(port)
            .map_or_else(|| self.label(), addrs_label)
    }

    pub fn contains(&self, port: u16) -> bool {
        self.active
            .get(&port)
            .is_some_and(|f| !f.exited.load(Ordering::Acquire))
    }

    pub fn ports(&self) -> Vec<u16> {
        self.active
            .iter()
            .filter(|(_, f)| !f.exited.load(Ordering::Acquire))
            .map(|(&p, _)| p)
            .collect()
    }

    pub fn budget(&self) -> &RelayBudget {
        &self.budget
    }

    fn listener_limit_msg(&self) -> String {
        format!(
            "forward descriptor limit reached ({} listener / {} total fds)",
            self.budget.max_listener_fds(),
            self.budget.max_fds()
        )
    }

    /// Best-effort preflight check requiring the minimum descriptor any valid
    /// port bind needs (one socket), serialized under the shared listener bind
    /// lock so concurrent failed binds never trigger spurious rejections.
    pub fn check_listener_capacity(&mut self) -> Result<(), AddError> {
        self.reap_exited();
        let _bind_guard = self.budget.lock_listener_bind();
        if !self.budget.has_listener_headroom(
            MIN_LISTENER_FDS,
            &self.class_listener_fds,
            self.max_class_listener_fds,
        ) {
            return Err(AddError::CapacityExhausted(self.listener_limit_msg()));
        }
        Ok(())
    }

    /// Bind and forward `port`. Returns `Ok(true)` if newly added, `Ok(false)`
    /// if already forwarded cleanly.
    pub fn add(&mut self, port: u16) -> Result<bool, AddError> {
        self.reap_exited();
        if self.active.contains_key(&port) {
            return Ok(false);
        }
        let (listener, listener_permits) = {
            let _bind_guard = self.budget.lock_listener_bind();
            match LoopbackTcpListener::bind_on_reserved(&self.addrs, port, || {
                self.budget.try_acquire_listener(
                    1,
                    &self.class_listener_fds,
                    self.max_class_listener_fds,
                )
            }) {
                Ok(pair) => pair,
                Err(BindError::CapacityExhausted) => {
                    self.budget.notify_listener_released();
                    return Err(AddError::CapacityExhausted(self.listener_limit_msg()));
                }
                Err(BindError::Io(e)) => {
                    self.budget.notify_listener_released();
                    return Err(AddError::Io(e));
                }
            }
        };
        let bound_addrs = listener.addrs().to_vec();
        let label = addrs_label(&bound_addrs);
        let port_conns = self
            .port_conns
            .entry(port)
            .or_insert_with(|| Arc::new(AtomicUsize::new(0)))
            .clone();
        let (parts, allowed_addrs) = listener.into_parts()?;
        let allowed = Arc::new(allowed_addrs);
        let (shutdown_tx, _) = watch::channel(false);
        let exited = Arc::new(AtomicBool::new(false));

        let mut accept_tasks: Vec<JoinHandle<()>> = Vec::with_capacity(parts.len());
        let rt = crate::runtime::handle();
        for (std_listener, filter_endpoints) in parts {
            let tokio_listener = {
                let _guard = rt.enter();
                match TokioTcpListener::from_std(std_listener) {
                    Ok(l) => l,
                    Err(e) => {
                        let _ = shutdown_tx.send(true);
                        if !accept_tasks.is_empty() {
                            crate::runtime::block_on(async move {
                                for task in accept_tasks {
                                    task.abort();
                                    let _ = task.await;
                                }
                            });
                        }
                        drop(listener_permits);
                        self.budget.notify_listener_released();
                        return Err(e.into());
                    }
                }
            };
            let task_ctx = AcceptTaskCtx {
                listener: tokio_listener,
                filter_endpoints,
                allowed: Arc::clone(&allowed),
                upstream: self.upstream.clone(),
                label: label.clone(),
                port,
                shutdown: shutdown_tx.subscribe(),
                exited: Arc::clone(&exited),
                process_budget: self.budget.clone(),
                class_conns: Arc::clone(&self.active_conns),
                max_class_conns: self.max_class_conns,
                port_conns: Some(Arc::clone(&port_conns)),
                max_port_conns: self.max_port_conns,
                relays: self.relays.clone(),
            };
            accept_tasks.push(rt.spawn(run_accept_loop(task_ctx)));
        }

        self.active.insert(
            port,
            Forward {
                shutdown_tx,
                accept_tasks,
                exited,
                addrs: bound_addrs,
                _listener_permits: listener_permits,
                budget: self.budget.clone(),
            },
        );
        eprintln!("{} forwarding {label}:{port}", crate::daemon::timestamp());
        Ok(true)
    }

    pub fn remove(&mut self, port: u16) -> bool {
        let removed = self.active.remove(&port);
        self.reap_exited();
        let Some(fwd) = removed else {
            return false;
        };
        let label = addrs_label(&fwd.addrs);
        let was_exited = fwd.exited.load(Ordering::Acquire);
        drop(fwd);
        self.port_conns
            .retain(|&p, c| p != port || c.load(Ordering::Acquire) > 0);
        if !was_exited {
            eprintln!(
                "{} stopped forwarding {label}:{port}",
                crate::daemon::timestamp()
            );
        }
        !was_exited
    }

    pub fn clear(&mut self) {
        for (port, fwd) in self.active.drain() {
            eprintln!(
                "{} stopped forwarding {}:{port}",
                crate::daemon::timestamp(),
                addrs_label(&fwd.addrs)
            );
        }
        self.port_conns.clear();
    }
}

impl Drop for AutoForwards {
    fn drop(&mut self) {
        // Drop listeners before draining relays so no new connections arrive while
        // existing relays unwind.
        self.active.clear();
        self.relays.shutdown_and_drain();
    }
}

struct AcceptTaskCtx {
    listener: TokioTcpListener,
    filter_endpoints: bool,
    allowed: Arc<Vec<Ipv4Addr>>,
    upstream: Upstream,
    label: String,
    port: u16,
    shutdown: watch::Receiver<bool>,
    exited: Arc<AtomicBool>,
    process_budget: RelayBudget,
    class_conns: Arc<AtomicUsize>,
    max_class_conns: usize,
    port_conns: Option<Arc<AtomicUsize>>,
    max_port_conns: Option<usize>,
    relays: LiveRelays,
}

async fn run_accept_loop(mut ctx: AcceptTaskCtx) {
    let mut limit_log = LimitLog::new();
    loop {
        let accepted = tokio::select! {
            biased;
            res = ctx.shutdown.changed() => {
                if res.is_err() || *ctx.shutdown.borrow() {
                    break;
                }
                continue;
            }
            res = ctx.listener.accept() => res,
        };
        let (stream, peer) = match accepted {
            Ok(pair) => pair,
            Err(e) => {
                if !*ctx.shutdown.borrow() {
                    eprintln!(
                        "{} forward {}:{}: accept: {e}",
                        crate::daemon::timestamp(),
                        ctx.label,
                        ctx.port
                    );
                    tokio::time::sleep(ACCEPT_ERR_BACKOFF).await;
                    continue;
                }
                break;
            }
        };

        if ctx.filter_endpoints {
            let allowed = stream.local_addr().is_ok_and(|local| {
                LoopbackTcpListener::is_allowed_v4_endpoint(&ctx.allowed, local, peer)
            });
            if !allowed {
                if let Ok(s) = stream.into_std() {
                    let _ = s.shutdown(std::net::Shutdown::Both);
                }
                tokio::task::yield_now().await;
                continue;
            }
        }

        let port_limit = ctx.port_conns.as_ref().zip(ctx.max_port_conns);
        let permit = match RelayPermit::try_acquire(
            &ctx.process_budget,
            &ctx.class_conns,
            ctx.max_class_conns,
            port_limit,
        ) {
            Ok(p) => p,
            Err((kind, max)) => {
                limit_log.record(&ctx.label, ctx.port, kind, max);
                if let Ok(s) = stream.into_std() {
                    let _ = s.shutdown(std::net::Shutdown::Both);
                }
                tokio::task::yield_now().await;
                continue;
            }
        };

        let upstream = ctx.upstream.clone();
        let relays = ctx.relays.clone();
        let label = ctx.label.clone();
        let port = ctx.port;
        ctx.relays.spawn_relay(async move {
            if let Err(e) = relay_connection(stream, upstream, port, relays, permit).await {
                let kind = e.kind();
                if kind != io::ErrorKind::ConnectionReset
                    && kind != io::ErrorKind::BrokenPipe
                    && kind != io::ErrorKind::ConnectionRefused
                {
                    eprintln!("{} forward {label}:{port}: {e}", crate::daemon::timestamp());
                }
            }
        });
    }
    ctx.exited.store(true, Ordering::Release);
}
