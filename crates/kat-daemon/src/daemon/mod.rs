//! `katamaran daemon`: owns the VM lifecycle in the background and serves
//! the control API (see [`crate::api`]) on `<home>/run/daemon.sock`.
//!
//! One daemon per home: it holds `<home>/run/katamaran.lock` for its whole
//! life, the same lock `katamaran run` takes. The VM runs on a supervisor
//! thread through [`run::run_vm`]; its events update the status that API
//! clients read. SIGTERM (launchd's bootout) and SIGINT stop the VM cleanly
//! before the daemon exits.

use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use kat_proto::{GuestStats, PROTOCOL_VERSION, PortProto};
use serde_json::Value;

use crate::api::{
    self, Call, ConfigView, DaemonInfo, DockerInfo, DockerState, K8sStatus, LogChunk, LogSource,
    LogsParams, MountInfo, Port, PortError, Request, Response, RpcError, Sample, StatsResult,
    Status, Versions, VmInfo,
};
use crate::config::{Config, Host, WireConfig};
use crate::power::{self, PowerEvent};
use crate::run::{self, Control, Event, RunArgs};
use crate::state::{Transition, Trigger, VmState};

/// Write a timestamped line to the daemon log.
macro_rules! dlog {
    ($($arg:tt)*) => {
        eprintln!("{} {}", $crate::daemon::timestamp(), format_args!($($arg)*))
    };
}

mod k8s;
mod rpc;
mod status;
#[cfg(test)]
mod tests;
mod vm;

pub use status::{timestamp, unix_ms};
/// How often the daemon samples the guest's and the VM process's usage.
pub const STATS_INTERVAL: Duration = Duration::from_secs(2);
/// Five minutes of samples.
const STATS_HISTORY: usize = 150;
const STOP_TIMEOUT: Duration = Duration::from_secs(60);
const PROGRESS_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
const PROGRESS_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const KUBECONFIG_CLEANUP_TIMEOUT: Duration = Duration::from_secs(30);
/// Rotate `daemon.log` at startup beyond this size.
const LOG_ROTATE_BYTES: u64 = 4 << 20;
/// Maximum concurrent client connections served by the daemon socket.
const MAX_CLIENTS: usize = 128;
const CLIENT_READ_TIMEOUT: Duration = Duration::from_secs(30);
const ACCEPT_ERR_BACKOFF: Duration = Duration::from_millis(50);

struct ClientGuard(Arc<AtomicUsize>);

impl ClientGuard {
    fn try_acquire(counter: &Arc<AtomicUsize>, max: usize) -> Option<Self> {
        let mut cur = counter.load(Ordering::Acquire);
        loop {
            if cur >= max {
                return None;
            }
            match counter.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Some(ClientGuard(counter.clone())),
                Err(next) => cur = next,
            }
        }
    }
}

impl Drop for ClientGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

#[derive(clap::Args)]
pub struct DaemonArgs {
    /// Start the VM as soon as the daemon is up (the LaunchAgent passes this).
    #[arg(long)]
    pub start: bool,
    /// Log to stderr instead of <home>/logs/daemon.log.
    #[arg(long)]
    pub no_log_file: bool,
}

pub fn daemon(args: DaemonArgs) -> anyhow::Result<()> {
    let home = crate::state_dir()?;
    crate::ensure_private_state_dir(&home)?;
    let run_dir = home.join("run");
    let logs = home.join("logs");
    for d in [&run_dir, &logs] {
        crate::ensure_private_dir(d)?;
    }
    let lock = run::lock(&run_dir.join("katamaran.lock"))?;
    if !args.no_log_file {
        status::redirect_output(&logs.join("daemon.log"))?;
    }
    // A panic anywhere must not leave a daemon that answers but cannot
    // act; aborting lets launchd's KeepAlive restart it.
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        default_hook(info);
        std::process::abort();
    }));
    // Before any thread is spawned.
    let signals = run::block_and_watch_signals()?;
    // Lift launchd's 256-fd soft limit before opening sockets or spawning
    // gvproxy / katamaran-vm so forwarding gets its full default budget.
    crate::autofwd::raise_nofile_limit();

    let sock_path = run_dir.join(api::SOCKET_NAME);
    // Holding the lock means any socket left there is stale.
    let _ = fs::remove_file(&sock_path);
    let listener =
        UnixListener::bind(&sock_path).with_context(|| format!("bind {}", sock_path.display()))?;
    fs::set_permissions(&sock_path, fs::Permissions::from_mode(0o600))?;

    let d = Daemon::new(home.clone());
    dlog!(
        "katamaran {} daemon (pid {}) serving {}",
        env!("CARGO_PKG_VERSION"),
        std::process::id(),
        sock_path.display()
    );

    {
        let d = d.clone();
        let sock_path = sock_path.clone();
        thread::spawn(move || {
            for sig in signals {
                if let Some(event) = run::simulated_power(sig) {
                    d.power(event);
                    continue;
                }
                dlog!("signal {sig}; stopping");
                d.exit(sock_path.clone());
            }
        });
    }
    let _power = {
        let d = d.clone();
        match power::watch(move |event| d.power(event)) {
            Ok(w) => Some(w),
            Err(e) => {
                dlog!("no sleep/wake notifications: {e:#}");
                None
            }
        }
    };
    {
        let d = d.clone();
        thread::spawn(move || d.sample_loop());
    }
    if args.start
        && let Err(e) = d.start()
    {
        dlog!("start: {e}");
    }

    listener
        .set_nonblocking(true)
        .with_context(|| format!("set_nonblocking {}", sock_path.display()))?;
    let active_clients = Arc::new(AtomicUsize::new(0));
    crate::runtime::block_on(async move {
        let tokio_listener = tokio::net::UnixListener::from_std(listener)
            .with_context(|| format!("tokio UnixListener {}", sock_path.display()))?;
        loop {
            match tokio_listener.accept().await {
                Ok((conn, _)) => {
                    let std_conn = match conn.into_std() {
                        Ok(c) => c,
                        Err(e) => {
                            dlog!("accept into_std: {e}");
                            continue;
                        }
                    };
                    if let Err(e) = std_conn.set_nonblocking(false) {
                        dlog!("accept set_nonblocking(false): {e}");
                        continue;
                    }
                    if !crate::peer_is_current_user(&std_conn) {
                        dlog!("rejecting client: peer UID mismatch");
                        continue;
                    }
                    let Some(guard) = ClientGuard::try_acquire(&active_clients, MAX_CLIENTS) else {
                        dlog!("rejecting client: connection limit ({MAX_CLIENTS}) reached");
                        continue;
                    };
                    let d = d.clone();
                    tokio::task::spawn_blocking(move || {
                        let _guard = guard;
                        d.serve(std_conn);
                    });
                }
                Err(e) => {
                    dlog!("accept: {e}");
                    tokio::time::sleep(ACCEPT_ERR_BACKOFF).await;
                }
            }
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    })?;
    drop(lock);
    Ok(())
}

pub struct Daemon {
    home: PathBuf,
    inner: Mutex<Inner>,
    /// Serializes config read-modify-write updates in [`Self::set_config`].
    config_lock: Mutex<()>,
    k8s: Mutex<K8sRuntime>,
    /// Serializes Kubernetes start/stop/reset/toggle operations so rapid
    /// preference changes cannot race or overwrite newer user choices.
    k8s_op: Mutex<()>,
    changed: Condvar,
    started: SystemTime,
    launchd_label: Option<String>,
    /// Shared process-wide relay descriptor budget preserved across VM restarts.
    relay_budget: crate::autofwd::RelayBudget,
    #[cfg(test)]
    test_user_home: Option<PathBuf>,
    #[cfg(test)]
    test_kube_context: Option<String>,
    #[cfg(test)]
    test_heartbeat_interval: Option<Duration>,
    #[cfg(test)]
    test_progress_write_timeout: Option<Duration>,
    #[cfg(test)]
    test_kubeconfig_timeout: Option<Duration>,
}

struct K8sRuntime {
    epoch: u64,
    state: String,
    installed: bool,
    version: String,
    api_proxy: Option<crate::k8s::ApiProxy>,
    dns: Option<crate::k8s::DnsServer>,
    kubeconfig: Option<PathBuf>,
    started_settings: Option<crate::k8s::K8sStartSettings>,
    error: Option<String>,
    /// Set while `k8s_reset` temporarily boots a stopped VM so Docker
    /// readiness does not auto-start k3s before the reset runs.
    suppress_autostart: bool,
}

impl Default for K8sRuntime {
    fn default() -> Self {
        K8sRuntime {
            epoch: 0,
            state: "stopped".into(),
            installed: false,
            version: String::new(),
            api_proxy: None,
            dns: None,
            kubeconfig: None,
            started_settings: None,
            error: None,
            suppress_autostart: false,
        }
    }
}

impl K8sRuntime {
    fn reset_and_take_relays(
        &mut self,
        state: &str,
        error: Option<String>,
    ) -> (Option<crate::k8s::ApiProxy>, Option<crate::k8s::DnsServer>) {
        self.epoch += 1;
        let proxy = self.api_proxy.take();
        let dns = self.dns.take();
        self.kubeconfig = None;
        self.started_settings = None;
        self.state = state.into();
        self.error = error;
        (proxy, dns)
    }
}

struct Inner {
    state: VmState,
    since: SystemTime,
    error: Option<String>,
    control: Option<mpsc::Sender<Control>>,
    run: Option<Run>,
    samples: VecDeque<Sample>,
    /// Counts runs, so a late event from a finished run is ignored.
    generation: u64,
    exiting: bool,
}

/// What the daemon knows about the current VM run.
struct Run {
    applied: Config,
    /// Exact attached size of `data.img` in bytes (may exceed `applied.disk_gib`
    /// when `data.img` was already grown larger, or be fractional GiB for a
    /// custom foreground template).
    attached_disk_bytes: u64,
    /// True from [`Daemon::start`] until [`Event::DiskPrepared`] reports that
    /// `data.img` preparation finished for this run.
    disk_preparing: bool,
    /// True when the guest reported a `data-disk` resize failure on this boot,
    /// keeping `restart_required` set so the user is prompted to retry.
    disk_resize_failed: bool,
    requested: Instant,
    kernel: Option<String>,
    vm_pid: Option<u32>,
    boot: Option<Duration>,
    booted_at: Option<Instant>,
    docker: DockerState,
    docker_ready: Option<Duration>,
    mount_path: Option<PathBuf>,
    mounted: bool,
    mount_error: Option<String>,
    problem: Option<String>,
    /// Active forwards keyed by `(proto, port, origin)` so removing one origin
    /// never erases a live forward from the other origin during a handoff.
    ports: BTreeMap<(PortProto, u16, run::PortOrigin), Vec<std::net::Ipv4Addr>>,
    port_errors: BTreeMap<(PortProto, u16, run::PortOrigin), String>,
    prev_guest: Option<GuestStats>,
    prev_host: Option<(Instant, u64)>,
    host_cpu_percent: f64,
    host_footprint_mib: u64,
}

impl Run {
    fn new(applied: Config, mount_path: Option<PathBuf>, attached_disk_bytes: u64) -> Run {
        Run {
            applied,
            attached_disk_bytes,
            disk_preparing: false,
            disk_resize_failed: false,
            requested: Instant::now(),
            kernel: None,
            vm_pid: None,
            boot: None,
            booted_at: None,
            docker: DockerState::Starting,
            docker_ready: None,
            mount_path,
            mounted: false,
            mount_error: None,
            problem: None,
            ports: BTreeMap::new(),
            port_errors: BTreeMap::new(),
            prev_guest: None,
            prev_host: None,
            host_cpu_percent: 0.0,
            host_footprint_mib: 0,
        }
    }

    /// Merge published and automatic forwards into one status entry per
    /// `(proto, port)`, preferring a live published forward when both exist.
    fn merged_ports(&self) -> BTreeMap<(PortProto, u16), Vec<std::net::Ipv4Addr>> {
        let mut merged = BTreeMap::new();
        // `PortOrigin::Published < PortOrigin::Automatic`, so `Published` is
        // visited first and wins when both origins are momentarily active.
        for (&(proto, port, _origin), addrs) in &self.ports {
            merged.entry((proto, port)).or_insert_with(|| addrs.clone());
        }
        merged
    }

    /// Merge port errors per `(proto, port)`, suppressing errors for ports
    /// that currently have a live forward from either origin.
    fn merged_port_errors(
        &self,
        live: &BTreeMap<(PortProto, u16), Vec<std::net::Ipv4Addr>>,
    ) -> BTreeMap<(PortProto, u16), String> {
        let mut merged = BTreeMap::new();
        for (&(proto, port, _origin), error) in &self.port_errors {
            if live.contains_key(&(proto, port)) {
                continue;
            }
            merged.entry((proto, port)).or_insert_with(|| error.clone());
        }
        merged
    }

    fn record_problem(&mut self, msg: String) {
        match &mut self.problem {
            Some(prev) if !prev.contains(&msg) => {
                prev.push_str("; ");
                prev.push_str(&msg);
            }
            Some(_) => {}
            None => self.problem = Some(msg),
        }
    }
}

impl Daemon {
    pub fn new(home: PathBuf) -> Arc<Daemon> {
        Arc::new(Daemon {
            home,
            inner: Mutex::new(Inner {
                state: VmState::Stopped,
                since: SystemTime::now(),
                error: None,
                control: None,
                run: None,
                samples: VecDeque::new(),
                generation: 0,
                exiting: false,
            }),
            config_lock: Mutex::new(()),
            k8s: Mutex::new(K8sRuntime::default()),
            k8s_op: Mutex::new(()),
            changed: Condvar::new(),
            started: SystemTime::now(),
            launchd_label: std::env::var("XPC_SERVICE_NAME")
                .ok()
                .filter(|l| l.starts_with(crate::setup::LABEL_PREFIX)),
            relay_budget: crate::autofwd::RelayBudget::from_process_limits(),
            #[cfg(test)]
            test_user_home: None,
            #[cfg(test)]
            test_kube_context: None,
            #[cfg(test)]
            test_heartbeat_interval: None,
            #[cfg(test)]
            test_progress_write_timeout: None,
            #[cfg(test)]
            test_kubeconfig_timeout: None,
        })
    }

    #[cfg(test)]
    fn new_for_test(home: PathBuf, user_home: PathBuf, ctx: impl Into<String>) -> Arc<Daemon> {
        Arc::new(Daemon {
            home,
            inner: Mutex::new(Inner {
                state: VmState::Stopped,
                since: SystemTime::now(),
                error: None,
                control: None,
                run: None,
                samples: VecDeque::new(),
                generation: 0,
                exiting: false,
            }),
            config_lock: Mutex::new(()),
            k8s: Mutex::new(K8sRuntime::default()),
            k8s_op: Mutex::new(()),
            changed: Condvar::new(),
            started: SystemTime::now(),
            launchd_label: None,
            relay_budget: crate::autofwd::RelayBudget::from_process_limits(),
            test_user_home: Some(user_home),
            test_kube_context: Some(ctx.into()),
            test_heartbeat_interval: None,
            test_progress_write_timeout: None,
            test_kubeconfig_timeout: None,
        })
    }

    fn heartbeat_interval(&self) -> Duration {
        #[cfg(test)]
        if let Some(d) = self.test_heartbeat_interval {
            return d;
        }
        PROGRESS_HEARTBEAT_INTERVAL
    }

    fn progress_write_timeout(&self) -> Duration {
        #[cfg(test)]
        if let Some(d) = self.test_progress_write_timeout {
            return d;
        }
        PROGRESS_WRITE_TIMEOUT
    }

    fn kubeconfig_cleanup_timeout(&self) -> Duration {
        #[cfg(test)]
        if let Some(d) = self.test_kubeconfig_timeout {
            return d;
        }
        KUBECONFIG_CLEANUP_TIMEOUT
    }

    fn kube_context_name(&self) -> anyhow::Result<String> {
        #[cfg(test)]
        if let Some(ctx) = &self.test_kube_context {
            return Ok(ctx.clone());
        }
        crate::k8s::context_name()
    }

    fn remove_kubeconfig(&self, ctx: &str) -> anyhow::Result<()> {
        #[cfg(test)]
        if let Some(user_home) = &self.test_user_home {
            return crate::k8s::remove_kubeconfig_for_user_home(
                &self.home,
                Some(user_home.as_path()),
                ctx,
            );
        }
        crate::k8s::remove_kubeconfig(&self.home, ctx)
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn set_state(&self, g: &mut Inner, to: VmState) {
        if g.state != to {
            dlog!("state {} -> {}", g.state.as_str(), to.as_str());
            g.state = to;
            g.since = SystemTime::now();
            self.changed.notify_all();
        }
    }
}
