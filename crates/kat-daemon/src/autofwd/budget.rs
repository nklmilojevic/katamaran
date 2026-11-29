use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// Maximum simultaneous connections across all auto-forwarded ports. Keeps
/// idle or stuck clients from exhausting file descriptors.
pub const MAX_CONNS: usize = 256;
/// Maximum simultaneous relayed connections for one published port so a single
/// busy service cannot starve unrelated published ports or health checks.
pub const PUBLISHED_MAX_CONNS_PER_PORT: usize = 128;
/// Maximum simultaneous relayed connections across all published ports.
pub const PUBLISHED_MAX_CONNS_TOTAL: usize = 512;
/// Hard ceiling on total concurrent relayed connections across all forwarders in
/// this daemon process (512 * 2 fds = 1024 fds <= TARGET_PROCESS_NOFILE/2).
pub(super) const PROCESS_MAX_RELAY_CONNS: usize = 512;
/// Descriptors consumed per active relayed connection (client TCP + upstream Unix).
const FDS_PER_RELAY: usize = 2;
/// Minimum descriptors consumed by one listening forward (1 listener socket;
/// Tokio watch channels consume zero FDs).
pub(super) const MIN_LISTENER_FDS: usize = 1;
/// Hard ceiling on total listener descriptors across all forwarders in this
/// daemon process so idle listeners cannot crowd out active relays.
pub(super) const PROCESS_MAX_LISTENER_FDS: usize = 1024;
/// Hard ceiling on combined forwarding descriptors (listeners + relays) in one
/// daemon process.
const PROCESS_MAX_FORWARD_FDS: usize =
    PROCESS_MAX_LISTENER_FDS + PROCESS_MAX_RELAY_CONNS * FDS_PER_RELAY;
/// Soft `RLIMIT_NOFILE` floor raised once at daemon startup (macOS `launchd`
/// defaults to 256, matching libkrun's `pins.rs`).
pub(super) const TARGET_PROCESS_NOFILE: libc::rlim_t = 10_240;

type ReleaseCb = Arc<dyn Fn() + Send + Sync>;

#[derive(Default)]
struct ReleaseSubscribers {
    next_id: u64,
    waiters: Vec<(u64, ReleaseCb)>,
}

pub struct CapacitySubscription {
    id: u64,
    subscribers: Arc<Mutex<ReleaseSubscribers>>,
}

impl Drop for CapacitySubscription {
    fn drop(&mut self) {
        self.subscribers
            .lock()
            .unwrap()
            .waiters
            .retain(|(id, _)| *id != self.id);
    }
}

/// Process-wide descriptor budget shared across all [`super::AutoForwards`]
/// instances in the daemon process. Listener descriptors (`max_listener_fds`)
/// and live client relays (`max_relays`) use disjoint pools so idle forwarded
/// ports never consume capacity reserved for active client connections, and
/// active clients never block binding or re-binding forwarded ports.
#[derive(Clone)]
pub struct RelayBudget {
    max_listener_fds: usize,
    max_relays: usize,
    listener_fds: Arc<AtomicUsize>,
    relays: Arc<AtomicUsize>,
    bind_lock: Arc<Mutex<()>>,
    subscribers: Arc<Mutex<ReleaseSubscribers>>,
}

impl std::fmt::Debug for RelayBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RelayBudget")
            .field("max_listener_fds", &self.max_listener_fds)
            .field("max_relays", &self.max_relays)
            .field("listener_fds", &self.listener_fds())
            .field("relays", &self.active())
            .finish()
    }
}

impl Default for RelayBudget {
    fn default() -> Self {
        Self::from_process_limits()
    }
}

impl RelayBudget {
    /// Derive the shared process-wide listener and relay descriptor ceilings
    /// after lifting `RLIMIT_NOFILE` past `launchd`'s default 256.
    pub fn from_process_limits() -> Self {
        let (max_listener_fds, max_relays) = process_fd_budget(raise_nofile_limit());
        Self::with_limits(max_listener_fds, max_relays)
    }

    pub fn with_limits(max_listener_fds: usize, max_relays: usize) -> Self {
        Self {
            max_listener_fds: max_listener_fds.max(MIN_LISTENER_FDS),
            max_relays: max_relays.max(1),
            listener_fds: Arc::new(AtomicUsize::new(0)),
            relays: Arc::new(AtomicUsize::new(0)),
            bind_lock: Arc::new(Mutex::new(())),
            subscribers: Arc::new(Mutex::new(ReleaseSubscribers::default())),
        }
    }

    /// Construct a budget with `max_relays` active client relay slots and the
    /// listener descriptor ceiling scaled alongside it (one minimum-sized
    /// listener per relay slot, capped at [`PROCESS_MAX_LISTENER_FDS`]).
    #[cfg(test)]
    pub fn new(max_relays: usize) -> Self {
        let max_listener_fds = PROCESS_MAX_LISTENER_FDS
            .min(max_relays.max(1).saturating_mul(MIN_LISTENER_FDS))
            .max(MIN_LISTENER_FDS);
        Self::with_limits(max_listener_fds, max_relays)
    }

    pub fn max(&self) -> usize {
        self.max_relays
    }

    pub fn max_listener_fds(&self) -> usize {
        self.max_listener_fds
    }

    pub fn max_fds(&self) -> usize {
        self.max_listener_fds
            .saturating_add(self.max_relays.saturating_mul(FDS_PER_RELAY))
    }

    pub fn active(&self) -> usize {
        self.relays.load(Ordering::Acquire)
    }

    pub fn listener_fds(&self) -> usize {
        self.listener_fds.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub fn active_fds(&self) -> usize {
        self.listener_fds()
            .saturating_add(self.active().saturating_mul(FDS_PER_RELAY))
    }

    pub fn subscribe_listener_release(
        &self,
        cb: impl Fn() + Send + Sync + 'static,
    ) -> CapacitySubscription {
        let mut subs = self.subscribers.lock().unwrap();
        subs.next_id += 1;
        let id = subs.next_id;
        subs.waiters.push((id, Arc::new(cb)));
        CapacitySubscription {
            id,
            subscribers: Arc::clone(&self.subscribers),
        }
    }

    pub(super) fn notify_listener_released(&self) {
        let waiters: Vec<_> = self
            .subscribers
            .lock()
            .unwrap()
            .waiters
            .iter()
            .map(|(_, cb)| Arc::clone(cb))
            .collect();
        for cb in waiters {
            cb();
        }
    }

    pub(super) fn lock_listener_bind(&self) -> std::sync::MutexGuard<'_, ()> {
        self.bind_lock.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn has_listener_headroom(
        &self,
        units: usize,
        class_counter: &AtomicUsize,
        class_max: Option<usize>,
    ) -> bool {
        if let Some(max) = class_max
            && class_counter.load(Ordering::Acquire).saturating_add(units) > max
        {
            return false;
        }
        self.listener_fds
            .load(Ordering::Acquire)
            .saturating_add(units)
            <= self.max_listener_fds
    }

    pub(super) fn try_acquire_listener(
        &self,
        units: usize,
        class_counter: &Arc<AtomicUsize>,
        class_max: Option<usize>,
    ) -> Option<ListenerPermit> {
        let class_guard = match class_max {
            Some(max) => Some(UnitsGuard::try_acquire(class_counter, units, max)?),
            None => {
                class_counter.fetch_add(units, Ordering::AcqRel);
                Some(UnitsGuard {
                    counter: Arc::clone(class_counter),
                    units,
                })
            }
        };
        let process_guard =
            UnitsGuard::try_acquire(&self.listener_fds, units, self.max_listener_fds)?;
        Some(ListenerPermit {
            _process: process_guard,
            _class: class_guard,
        })
    }

    pub(super) fn try_acquire_relay(&self) -> Option<UnitsGuard> {
        UnitsGuard::try_acquire(&self.relays, 1, self.max_relays)
    }
}

/// Concurrency cap strategy for an [`super::AutoForwards`] instance (within the
/// shared [`RelayBudget`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnLimit {
    /// One shared cap across all forwarded ports in this forwarder (used for
    /// automatic container forwards).
    Shared(usize),
    /// Both an independent per-port cap (so one busy service cannot starve
    /// unrelated ports) and a class aggregate cap across all published ports.
    PerPort { per_port: usize, total: usize },
}

/// Default connection policy for published ports given a process relay budget.
pub fn published_conn_limit_for_budget(budget: &RelayBudget) -> ConnLimit {
    let total = PUBLISHED_MAX_CONNS_TOTAL.min(budget.max().max(1));
    let per_port = PUBLISHED_MAX_CONNS_PER_PORT.min((total / 2).max(1));
    ConnLimit::PerPort { per_port, total }
}

/// Default connection policy for automatic container forwards given a process
/// relay budget.
pub fn auto_conn_limit_for_budget(budget: &RelayBudget, uses_published_relays: bool) -> ConnLimit {
    let cap = if uses_published_relays {
        MAX_CONNS.min((budget.max() / 2).max(1))
    } else {
        MAX_CONNS.min(budget.max().max(1))
    };
    ConnLimit::Shared(cap)
}

/// Class listener-descriptor ceiling for automatic forwards when published TCP
/// ports also use daemon listeners (reserves at least half the listener
/// descriptor budget for published Docker and Kubernetes services).
pub fn auto_listener_fd_limit_for_budget(
    budget: &RelayBudget,
    uses_published_relays: bool,
) -> Option<usize> {
    uses_published_relays.then(|| budget.max_listener_fds() / 2)
}

#[cfg(target_os = "macos")]
pub(super) fn kernel_maxfiles_per_proc() -> Option<u64> {
    let mut val: libc::c_int = 0;
    let mut len = std::mem::size_of::<libc::c_int>();
    let rc = unsafe {
        libc::sysctlbyname(
            c"kern.maxfilesperproc".as_ptr(),
            (&mut val as *mut libc::c_int).cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    (rc == 0 && val > 0).then_some(val as u64)
}

#[cfg(not(target_os = "macos"))]
pub(super) fn kernel_maxfiles_per_proc() -> Option<u64> {
    None
}

pub(super) fn effective_nofile_limit(soft: Option<u64>, kernel_max: Option<u64>) -> Option<u64> {
    match (soft, kernel_max) {
        (Some(s), Some(k)) => Some(s.min(k)),
        (Some(s), None) => Some(s),
        (None, Some(k)) => Some(k),
        (None, None) => None,
    }
}

pub(super) fn target_nofile_for_limits(
    rlim_cur: libc::rlim_t,
    rlim_max: libc::rlim_t,
    kernel_max: Option<u64>,
) -> Option<libc::rlim_t> {
    let mut want = TARGET_PROCESS_NOFILE;
    if rlim_max != libc::RLIM_INFINITY {
        want = want.min(rlim_max);
    }
    if let Some(kmax) = kernel_max {
        want = want.min(kmax as libc::rlim_t);
    }
    (want > rlim_cur).then_some(want)
}

/// Raise `RLIMIT_NOFILE` soft limit once at daemon startup so forwarding has
/// enough descriptors beyond macOS `launchd`'s default 256.
pub fn raise_nofile_limit() -> Option<u64> {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) } != 0 {
        return None;
    }
    let kmax = kernel_maxfiles_per_proc();
    if let Some(want) = target_nofile_for_limits(lim.rlim_cur, lim.rlim_max, kmax) {
        let raised = libc::rlimit {
            rlim_cur: want,
            rlim_max: lim.rlim_max,
        };
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raised) } == 0 {
            lim.rlim_cur = want;
        }
    }
    effective_nofile_limit(Some(lim.rlim_cur), kmax)
}

#[cfg(test)]
pub(super) fn current_nofile_limit() -> Option<u64> {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    let soft = if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) } == 0 {
        Some(lim.rlim_cur)
    } else {
        None
    };
    effective_nofile_limit(soft, kernel_maxfiles_per_proc())
}

/// Reserve half of the process descriptor budget for daemon control, logs, VM
/// child pipes, and k8s sockets, and split the forwarding half between
/// disjoint listener and relay pools (1/3 listeners, 2/3 relays).
pub(super) fn process_fd_budget(nofile: Option<u64>) -> (usize, usize) {
    let usable_fds = match nofile {
        Some(limit) => usize::try_from(limit / 2).unwrap_or(PROCESS_MAX_FORWARD_FDS),
        None => PROCESS_MAX_FORWARD_FDS,
    };
    let cap_fds = PROCESS_MAX_FORWARD_FDS.min(usable_fds.max(MIN_LISTENER_FDS + FDS_PER_RELAY));
    let max_listener_fds = PROCESS_MAX_LISTENER_FDS
        .min((cap_fds / 3).max(MIN_LISTENER_FDS))
        .min(cap_fds - FDS_PER_RELAY);
    let max_relays =
        PROCESS_MAX_RELAY_CONNS.min(((cap_fds - max_listener_fds) / FDS_PER_RELAY).max(1));
    (max_listener_fds, max_relays)
}

pub(super) struct UnitsGuard {
    counter: Arc<AtomicUsize>,
    units: usize,
}

impl UnitsGuard {
    pub(super) fn try_acquire(
        counter: &Arc<AtomicUsize>,
        amount: usize,
        max: usize,
    ) -> Option<Self> {
        if amount == 0 {
            return Some(Self {
                counter: Arc::clone(counter),
                units: 0,
            });
        }
        let mut cur = counter.load(Ordering::Acquire);
        loop {
            let next = cur.checked_add(amount)?;
            if next > max {
                return None;
            }
            match counter.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => {
                    return Some(Self {
                        counter: Arc::clone(counter),
                        units: amount,
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }
}

impl Drop for UnitsGuard {
    fn drop(&mut self) {
        if self.units > 0 {
            self.counter.fetch_sub(self.units, Ordering::AcqRel);
        }
    }
}

pub(super) struct ListenerPermit {
    _process: UnitsGuard,
    _class: Option<UnitsGuard>,
}
