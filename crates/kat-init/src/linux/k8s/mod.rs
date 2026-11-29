//! Optional single-node Kubernetes (k3s) inside the guest, served to the
//! host on [`kat_proto::K8S_PORT`] (see [`kat_proto::k8s`]).
//!
//! Nothing runs until Kubernetes is enabled: when disabled, the only footprint
//! is the idle vsock listener. When started, `k3s` shares Katamaran's existing
//! `containerd` (`/run/containerd/containerd.sock`), uses `host-gw` flannel
//! and `nftables` kube-proxy, and mirrors locally built Docker images from the
//! `moby` namespace into `k8s.io`.

use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt, symlink};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::Receiver;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use kat_proto::K8S_PORT;
use kat_proto::k8s::{self, K8sInfo, K8sMsg};

use super::reaper::{DEFAULT_PATH as PATH, Reaper};
use super::service::{ChildTarget, DockerStack, Notifier};
use super::sys::{self, ConnGuard};

mod cri_config;
mod datastore;
mod images;
mod proxy;
mod server;
#[cfg(test)]
mod tests;
mod workloads;

pub use cri_config::ensure_containerd_cri;
pub use datastore::finalize_boot_migration;
#[cfg(test)]
pub(super) use datastore::finalize_boot_migration_at;
pub(crate) use datastore::{DATA_MIGRATED_CLEANUP_NAME, DATA_MIGRATING_NAME};
pub use workloads::detach_mounts_for_shutdown;

use datastore::ensure_no_pending_boot_migration;
use datastore::state_db::state_db_probe;
use datastore::version::{check_datastore_compatible_with, validate_k3s_release_tag};
use images::{SyncLogState, sync_moby_images};
use proxy::relay_unix_proxy;
use server::read_kubeconfig;

const ROOT: &str = "/var/lib/katamaran/k3s";
const BIN_DIR: &str = "/var/lib/katamaran/k3s/bin";
const BIN: &str = "/var/lib/katamaran/k3s/bin/k3s";
const VERSION_FILE: &str = "/var/lib/katamaran/k3s/bin/version";
const DATA_DIR: &str = "/var/lib/katamaran/k3s/data";
const DATA_VERSION_FILE: &str = "/var/lib/katamaran/k3s/data/.katamaran-version";
/// Copy of the datastore version kept beside `state.db` in `server/db/`,
/// written before every launch of k3s against an existing datastore. Unlike
/// `.katamaran-version`, it travels with any backup or restore of `server/` or
/// of the `server/db/` directory, so an unmarked datastore that a
/// tracking-enabled release ever opened still records the newest k3s that may
/// have opened it. Excluded from `snapshot_datastore`.
const SERVER_VERSION_STAMP: &str = ".katamaran-k3s-version";
const KUBELET_DIR: &str = "/var/lib/katamaran/k3s/data/agent/kubelet";
const LEGACY_KUBELET_DIR: &str = "/var/lib/kubelet";
const KUBECONFIG: &str = "/var/lib/katamaran/k3s/kubeconfig.yaml";
const KUBECONFIG_MODE: &str = "0600";
/// Katamaran-owned copy of the host's `~/.katamaran/k3s-config.yaml`, selected
/// via `K3S_CONFIG_FILE` only when supplied so any manually managed
/// `/etc/rancher/k3s/config.yaml` inside the guest is left untouched.
const K3S_CONFIG_PATH: &str = "/var/lib/katamaran/k3s/config.yaml";
const LOG_FILE: &str = "/var/log/k3s.log";
const PROXY_DIR: &str = "/run/katamaran/k8s-proxy";
const PROXY_SOCKET: &str = "/run/katamaran/k8s-proxy/proxy.sock";
const API_PORT: &str = "6443";
pub const API_ADDR: &str = "127.0.0.1:6443";

const READY_TIMEOUT: Duration = Duration::from_secs(180);
const OP_LOCK_WAIT_TIMEOUT: Duration = Duration::from_secs(210);
/// containerd's runtime state for `k8s.io` tasks (each task's rootfs mount
/// lives under `<this>/<id>/rootfs`).
const K8S_TASK_STATE_DIR: &str = "/run/containerd/io.containerd.runtime.v2.task/k8s.io";
/// How long the VM shutdown sequence waits for the k8s stop thread before it
/// cuts off Kubernetes cleanup (see [`abandon_shutdown_stop`]) and moves on.
/// Leaves room within the host's ~45 s shutdown deadline for the Docker stack
/// stop (~19 s), the process sweep, and the data-disk sync.
pub const SHUTDOWN_K8S_BUDGET: Duration = Duration::from_secs(18);
/// SIGTERM grace for k3s during VM shutdown: short enough (with the SIGKILL
/// reap) that workload cleanup still fits in [`SHUTDOWN_K8S_BUDGET`].
const SHUTDOWN_K3S_STOP_TIMEOUT: Duration = Duration::from_secs(6);
const RESET_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const STOP_TIMEOUT: Duration = Duration::from_secs(15);
const DATA_REMOVE_TIMEOUT: Duration = Duration::from_secs(120);
const IMAGE_SYNC_WAIT_TIMEOUT: Duration = Duration::from_secs(120);
const CONTAINERD_RPC_WAIT_TIMEOUT: Duration = Duration::from_secs(15);
const CONTAINERD_PROBE_TIMEOUT: Duration = Duration::from_secs(10);
const IMAGE_RM_BATCH_SIZE: usize = 64;
const IMAGE_LS_TIMEOUT: Duration = Duration::from_secs(30);
const IMAGE_LS_STDOUT_LIMIT: usize = 8 << 20;
const IMAGE_RM_BATCH_TIMEOUT: Duration = Duration::from_secs(30);
const IMAGE_RM_SYNC_TIMEOUT: Duration = Duration::from_secs(180);
const PROGRESS_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
const IMAGE_GC_LEASE_PREFIX: &str = "katamaran-k8s-reset-gc";
const IMAGE_GC_LEASE_EXPIRES: &str = "5m";
const MAX_K8S_CONNS: usize = 256;
const FIRST_FRAME_TIMEOUT: Duration = Duration::from_secs(10);

/// Internal k3s/Kubernetes control-plane ports that must not be auto-forwarded
/// to the Mac's `127.0.0.1` by `ports::watch` (`6443` has its own dedicated
/// vsock relay on `K8S_API_PORT`).
const INTERNAL_PORTS: [u16; 6] = [6443, 6444, 10250, 10256, 10257, 10259];

static SERVICE: OnceLock<Arc<K8s>> = OnceLock::new();
static ACTIVE: AtomicBool = AtomicBool::new(false);
static SHUTTING_DOWN: AtomicBool = AtomicBool::new(false);
/// Set by the shutdown sequence once it stops waiting for the k8s stop thread
/// ([`abandon_shutdown_stop`]). Kubernetes workload cleanup checks it before
/// every command, so whatever is still running in the guest k8s service stops
/// issuing `ctr` / `ip` / `nft` / unmount calls while the Docker stack stops,
/// the process sweep runs, and the data disk is synced. A command already in
/// flight fails harmlessly once containerd stops, and the sweep kills it.
static SHUTDOWN_K8S_ABANDONED: AtomicBool = AtomicBool::new(false);

thread_local! {
    /// Set on the shutdown sequence's own k8s stop thread, the only caller that
    /// keeps cleaning up after `SHUTTING_DOWN` is set.
    static IS_SHUTDOWN_STOP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether Kubernetes workload cleanup must stop issuing commands: shutdown
/// cut it off, or the VM is shutting down and this is not the shutdown stop
/// itself (a reset or stop still holding `op_lock` yields so the shutdown
/// stop can take over promptly).
fn workload_cleanup_cut_off() -> bool {
    SHUTDOWN_K8S_ABANDONED.load(Ordering::SeqCst)
        || (SHUTTING_DOWN.load(Ordering::SeqCst) && !IS_SHUTDOWN_STOP.with(|c| c.get()))
}

/// Make a workload-cleanup command refuse to `exec` once shutdown has cut
/// Kubernetes cleanup off. The check runs in the forked child, so a command
/// forked after [`abandon_shutdown_stop`] (for example after the shutdown
/// process sweep) never runs, closing the gap between the parent's
/// [`workload_cleanup_cut_off`] check and the spawn.
fn guard_cleanup_command(cmd: &mut Command) -> &mut Command {
    // SAFETY: the closure only performs an atomic load, which is
    // async-signal-safe.
    unsafe {
        cmd.pre_exec(|| {
            if SHUTDOWN_K8S_ABANDONED.load(Ordering::SeqCst) {
                return Err(io::Error::from_raw_os_error(libc::ECANCELED));
            }
            Ok(())
        })
    }
}
static FORWARDED: Mutex<BTreeSet<u16>> = Mutex::new(BTreeSet::new());
static IMAGE_SYNC_LOCK: Mutex<SyncLogState> = Mutex::new(SyncLogState::new());
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);
/// A k3s child that survived SIGKILL after its `Running` handle was dropped,
/// tracked by its own exit notification (never by a reusable pid lookup).
/// While it has not exited, nothing may read or modify the datastore.
struct UnreapedK3s {
    pid: i32,
    has_exited: Box<dyn FnMut() -> bool + Send>,
}

static UNREAPED_K3S: Mutex<Option<UnreapedK3s>> = Mutex::new(None);

fn note_unreaped_k3s(pid: i32, has_exited: impl FnMut() -> bool + Send + 'static) {
    *UNREAPED_K3S.lock().unwrap_or_else(|e| e.into_inner()) = Some(UnreapedK3s {
        pid,
        has_exited: Box::new(has_exited),
    });
}

/// Refuse datastore operations while an earlier k3s child has not exited.
fn ensure_no_unreaped_k3s() -> Result<(), String> {
    let mut slot = UNREAPED_K3S.lock().unwrap_or_else(|e| e.into_inner());
    let Some(unreaped) = slot.as_mut() else {
        return Ok(());
    };
    if (unreaped.has_exited)() {
        *slot = None;
        return Ok(());
    }
    Err(format!(
        "an earlier k3s (pid {}) did not exit and may still be using the cluster data; \
         restart the VM (`kat restart`) before starting, installing, marking, or resetting Kubernetes",
        unreaped.pid
    ))
}

/// Wrapper around `UnixStream` that checks `SHUTTING_DOWN` on socket read
/// timeouts without losing partially read frame bytes.
struct ShutdownReader<'a>(&'a mut UnixStream);

impl Read for ShutdownReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            if SHUTTING_DOWN.load(Ordering::SeqCst) {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    "VM is shutting down",
                ));
            }
            match self.0.read(buf) {
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                res => return res,
            }
        }
    }
}

pub fn is_internal_port(port: u16) -> bool {
    ACTIVE.load(Ordering::Relaxed) && INTERNAL_PORTS.contains(&port)
}

pub fn active_internal_ports() -> &'static [u16] {
    if ACTIVE.load(Ordering::Acquire) {
        &INTERNAL_PORTS
    } else {
        &[]
    }
}

/// NodePort and LoadBalancer ports exposed by Kubernetes services, reported
/// to the host by `ports::watch` so `127.0.0.1:<port>` reaches the cluster.
pub fn forwarded_ports() -> BTreeSet<u16> {
    if !ACTIVE.load(Ordering::Relaxed) {
        return BTreeSet::new();
    }
    FORWARDED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

/// The `k8s_args` and canonical JSON output of `k3s-config.yaml` (or `None`
/// when absent) a k3s instance was started with.
type StartSettings = (Vec<String>, Option<String>);

fn check_running_settings_match(
    running: &StartSettings,
    requested_args: &[String],
    requested_config_json: Option<&str>,
) -> Result<(), String> {
    if running.0 == requested_args && running.1.as_deref() == requested_config_json {
        return Ok(());
    }
    Err(
        "Kubernetes is already running with different k8s_disable, k8s_args or k3s-config.yaml settings; run `kat k8s stop` and start it again to apply them"
            .into(),
    )
}

struct Running {
    pid: i32,
    target: Arc<ChildTarget>,
    settings: StartSettings,
    exit_rx: Receiver<()>,
    exited: Arc<Mutex<Option<i32>>>,
    sync_stop: Arc<AtomicBool>,
    proxy_thread: Option<thread::JoinHandle<()>>,
}

struct State {
    generation: u64,
    phase: String,
    api_ready: bool,
    error: String,
    running: Option<Running>,
}

pub struct K8s {
    reaper: Reaper,
    notifier: Notifier,
    docker: DockerStack,
    op_lock: Mutex<()>,
    state: Mutex<State>,
}

/// Whether the host passed `kat.k8s=1` on the kernel command line.
pub fn enabled_in_cmdline(cmdline: &str) -> bool {
    cmdline.split_whitespace().any(|arg| arg == "kat.k8s=1")
}

/// Start listening on [`K8S_PORT`]. Does not start k3s itself.
pub fn start_service(
    reaper: Reaper,
    notifier: Notifier,
    docker: DockerStack,
) -> io::Result<Arc<K8s>> {
    let svc = Arc::new(K8s {
        reaper,
        notifier,
        docker,
        op_lock: Mutex::new(()),
        state: Mutex::new(State {
            generation: 0,
            phase: "stopped".into(),
            api_ready: false,
            error: String::new(),
            running: None,
        }),
    });
    let _ = SERVICE.set(svc.clone());
    let listener = sys::vsock_listen(K8S_PORT)?;
    let s = svc.clone();
    let active = Arc::new(AtomicUsize::new(0));
    thread::Builder::new().name("k8s".into()).spawn(move || {
        loop {
            match sys::vsock_accept_host(&listener) {
                Ok(fd) => {
                    let Some(guard) = ConnGuard::try_acquire(&active, MAX_K8S_CONNS) else {
                        log(&format!(
                            "connection limit ({MAX_K8S_CONNS}) reached on vsock {K8S_PORT}"
                        ));
                        continue;
                    };
                    let s = s.clone();
                    if let Err(e) =
                        thread::Builder::new()
                            .name("k8s-conn".into())
                            .spawn(move || {
                                let _guard = guard;
                                s.serve(UnixStream::from(fd));
                            })
                    {
                        log(&format!("spawn k8s-conn: {e}"));
                    }
                }
                Err(e) => {
                    log(&format!("accept on vsock {K8S_PORT}: {e}"));
                    thread::sleep(Duration::from_millis(50));
                }
            }
        }
    })?;
    Ok(svc)
}

/// Mark the VM as shutting down so every guest Kubernetes operation (reset,
/// start, helpers with `abort_on_shutdown`) stops at its next check and no new
/// one starts. The shutdown sequence calls this first, before anything that
/// could fail (such as spawning the stop thread).
pub fn begin_shutdown() {
    SHUTTING_DOWN.store(true, Ordering::SeqCst);
}

/// Stop k3s for VM shutdown. Every guest Kubernetes operation (including
/// reset) checks `SHUTTING_DOWN` between steps and runs long work in killable
/// helpers that abort on shutdown, so `op_lock` is normally released quickly.
/// The shutdown sequence runs this on its own thread and waits at most
/// [`SHUTDOWN_K8S_BUDGET`]; see [`abandon_shutdown_stop`].
pub fn stop_for_shutdown() {
    begin_shutdown();
    IS_SHUTDOWN_STOP.with(|c| c.set(true));
    if let Some(svc) = SERVICE.get() {
        let _ = svc.stop_inner(None);
    }
}

/// Called by the shutdown sequence when [`stop_for_shutdown`] did not finish
/// within [`SHUTDOWN_K8S_BUDGET`]: Kubernetes workload cleanup stops issuing
/// commands, k3s and any helpers are left to the process sweep, and leftover
/// mounts are detached by [`detach_mounts_for_shutdown`].
pub fn abandon_shutdown_stop() {
    SHUTDOWN_K8S_ABANDONED.store(true, Ordering::SeqCst);
}

fn write_atomic(target: &Path, bytes: &[u8]) -> Result<(), String> {
    write_atomic_inner(target, bytes, None)
}

fn write_atomic_mode(target: &Path, bytes: &[u8], mode: u32) -> Result<(), String> {
    write_atomic_inner(target, bytes, Some(mode))
}

fn write_atomic_inner(target: &Path, bytes: &[u8], forced_mode: Option<u32>) -> Result<(), String> {
    let parent = target
        .parent()
        .ok_or_else(|| format!("missing parent for {}", target.display()))?;
    let target_mode = match forced_mode {
        Some(mode) => mode,
        None => match fs::metadata(target) {
            Ok(meta) => meta.permissions().mode() & 0o7777,
            Err(e) if e.kind() == io::ErrorKind::NotFound => 0o600,
            Err(e) => return Err(format!("stat {}: {e}", target.display())),
        },
    };
    let name = target
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "tmp".into());
    let pid = std::process::id();
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(".{name}.katamaran.{pid}.{seq}.tmp"));
    let _ = fs::remove_file(&tmp);
    let write_res = (|| -> io::Result<()> {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        f.set_permissions(fs::Permissions::from_mode(target_mode))?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(format!("write {}: {e}", tmp.display()));
    }
    if let Err(e) = fs::rename(&tmp, target) {
        let _ = fs::remove_file(&tmp);
        return Err(format!(
            "rename {} -> {}: {e}",
            tmp.display(),
            target.display()
        ));
    }
    sync_dir(parent)
}

/// fsync `dir` so a rename or link inside it survives a crash. The datastore
/// version files must be durable before k3s is allowed to touch the datastore.
fn sync_dir(dir: &Path) -> Result<(), String> {
    File::open(dir)
        .and_then(|d| d.sync_all())
        .map_err(|e| format!("sync {}: {e}", dir.display()))
}

/// Swap the downloaded k3s binary into `bin` and record `version` in `version_file`.
fn commit_installed_binary(
    tmp: &Path,
    bin: &Path,
    version_file: &Path,
    version: &str,
) -> Result<(), String> {
    commit_installed_binary_with(tmp, bin, version_file, version, write_atomic)
}

/// Invalidate any previous version marker before swapping the executable into
/// `bin`, so a failed or interrupted marker write cannot leave the previous
/// version string describing the newly installed binary.
fn commit_installed_binary_with(
    tmp: &Path,
    bin: &Path,
    version_file: &Path,
    version: &str,
    write_version: impl FnOnce(&Path, &[u8]) -> Result<(), String>,
) -> Result<(), String> {
    match fs::remove_file(version_file) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => {
            return Err(format!("remove stale {}: {e}", version_file.display()));
        }
    }
    fs::rename(tmp, bin).map_err(|e| format!("install {}: {e}", bin.display()))?;
    write_version(version_file, format!("{version}\n").as_bytes())?;
    Ok(())
}

impl K8s {
    fn serve(self: &Arc<Self>, conn: UnixStream) {
        self.serve_with_timeout(conn, FIRST_FRAME_TIMEOUT);
    }

    fn serve_with_timeout(self: &Arc<Self>, mut conn: UnixStream, first_frame_timeout: Duration) {
        let hello = {
            let mut ds = sys::DeadlineStream::new(
                &mut conn,
                Instant::now() + first_frame_timeout,
                "k8s handshake hello",
            );
            match k8s::read(&mut ds) {
                Ok(Some(m)) => m,
                Ok(None) => return,
                Err(e) => {
                    log(&format!("read handshake: {e}"));
                    return;
                }
            }
        };
        match hello {
            K8sMsg::Hello {
                version,
                capabilities: _,
            } => {
                if version != k8s::PROTOCOL_VERSION {
                    let _ = k8s::write(
                        &mut conn,
                        &K8sMsg::Error(format!(
                            "unsupported k8s protocol version {version}; expected {}",
                            k8s::PROTOCOL_VERSION
                        )),
                    );
                    return;
                }
            }
            other => {
                let _ = k8s::write(
                    &mut conn,
                    &K8sMsg::Error(format!("expected K8sMsg::Hello, got {other:?}")),
                );
                return;
            }
        }
        if let Err(e) = k8s::write(
            &mut conn,
            &K8sMsg::HelloAck {
                version: k8s::PROTOCOL_VERSION,
                capabilities: k8s::CAP_START_CONFIG,
            },
        ) {
            log(&format!("write handshake ack: {e}"));
            return;
        }

        let req = {
            let mut ds = sys::DeadlineStream::new(
                &mut conn,
                Instant::now() + first_frame_timeout,
                "k8s request",
            );
            match k8s::read(&mut ds) {
                Ok(Some(m)) => m,
                Ok(None) => return,
                Err(e) => {
                    log(&format!("read request: {e}"));
                    return;
                }
            }
        };
        let reply = match req {
            K8sMsg::Status => Ok(K8sMsg::StatusInfo(self.info())),
            K8sMsg::Install { version } => self.install(&mut conn, &version).map(|()| K8sMsg::Done),
            K8sMsg::Start {
                extra_args,
                config_yaml,
            } => self
                .start_inner(&mut conn, &extra_args, config_yaml.as_deref())
                .map(K8sMsg::StatusInfo),
            K8sMsg::Stop => self.stop_inner(Some(&mut conn)).map(|()| K8sMsg::Done),
            K8sMsg::Reset { images } => {
                let writer = ResetConnWriter::new(&conn, RESET_WRITE_TIMEOUT);
                let msg = match self.reset_inner(&writer, images) {
                    Ok(()) => K8sMsg::Done,
                    Err(datastore::reset::ResetError::NotStarted(e)) => K8sMsg::ResetNotStarted(e),
                    Err(datastore::reset::ResetError::Failed(e)) => K8sMsg::Error(e),
                };
                if !writer.failed() {
                    let _ = k8s::write(&conn, &msg);
                }
                return;
            }
            K8sMsg::Kubeconfig => read_kubeconfig().map(K8sMsg::KubeconfigData),
            K8sMsg::Connect { addr, port } => {
                self.connect(conn, &addr, port);
                return;
            }
            K8sMsg::SyncImages => sync_moby_images(&self.reaper).map(|()| K8sMsg::Done),
            K8sMsg::Proxy => {
                relay_unix_proxy(conn, Path::new(PROXY_SOCKET));
                return;
            }
            K8sMsg::MarkDatastoreVersion { version } => {
                self.mark_datastore_version(&version).map(|()| K8sMsg::Done)
            }
            other => Err(format!("unexpected request {other:?}")),
        };
        let msg = match reply {
            Ok(m) => m,
            Err(e) => K8sMsg::Error(e),
        };
        let _ = k8s::write(&mut conn, &msg);
    }

    fn info(&self) -> K8sInfo {
        let st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let installed = Path::new(BIN).is_file();
        let version = fs::read_to_string(VERSION_FILE)
            .unwrap_or_default()
            .trim()
            .to_string();
        K8sInfo {
            state: st.phase.clone(),
            installed,
            version,
            api_ready: st.api_ready,
            error: st.error.clone(),
        }
    }

    fn install(&self, conn: &mut UnixStream, version: &str) -> Result<(), String> {
        if SHUTTING_DOWN.load(Ordering::SeqCst) {
            return Err("aborted: VM is shutting down".into());
        }
        let _guard = self.op_lock.lock().unwrap_or_else(PoisonError::into_inner);
        if SHUTTING_DOWN.load(Ordering::SeqCst) {
            return Err("aborted: VM is shutting down".into());
        }
        ensure_no_unreaped_k3s()?;
        ensure_no_pending_boot_migration()?;
        validate_k3s_release_tag(version)?;
        if self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .running
            .is_some()
        {
            return Err("stop Kubernetes before installing a new k3s binary".into());
        }
        check_datastore_compatible_with(
            Path::new(DATA_DIR),
            Path::new(DATA_VERSION_FILE),
            version,
            &state_db_probe(),
            |cmd| self.run_sqlite_cmd(cmd),
        )?;
        let _ = k8s::write(
            &mut *conn,
            &K8sMsg::Progress(format!("installing k3s {version}")),
        );
        fs::create_dir_all(BIN_DIR).map_err(|e| format!("create {BIN_DIR}: {e}"))?;
        let tmp = format!("{BIN}.tmp");
        let _ = fs::remove_file(&tmp);
        let _ = conn.set_read_timeout(Some(Duration::from_millis(500)));
        let res = (|| -> Result<(), String> {
            let mut f = File::create(&tmp).map_err(|e| format!("create {tmp}: {e}"))?;
            let mut total_bytes = 0u64;
            let mut reader = ShutdownReader(&mut *conn);
            loop {
                match k8s::read(&mut reader).map_err(|e| format!("read binary stream: {e}"))? {
                    Some(K8sMsg::Data(chunk)) => {
                        total_bytes += chunk.len() as u64;
                        f.write_all(&chunk)
                            .map_err(|e| format!("write {tmp}: {e}"))?;
                    }
                    Some(K8sMsg::DataEnd) => break,
                    Some(other) => {
                        return Err(format!("expected Data/DataEnd, got {other:?}"));
                    }
                    None => {
                        return Err("unexpected EOF while receiving k3s binary".into());
                    }
                }
            }
            if total_bytes == 0 {
                return Err("received empty k3s binary".into());
            }
            if SHUTTING_DOWN.load(Ordering::SeqCst) {
                return Err("aborted: VM is shutting down".into());
            }
            f.sync_all().map_err(|e| format!("sync {tmp}: {e}"))?;
            drop(f);
            fs::set_permissions(&tmp, fs::Permissions::from_mode(0o755))
                .map_err(|e| format!("chmod {tmp}: {e}"))?;
            commit_installed_binary(
                Path::new(&tmp),
                Path::new(BIN),
                Path::new(VERSION_FILE),
                version,
            )?;
            Ok(())
        })();
        let _ = conn.set_read_timeout(None);
        if res.is_err() {
            let _ = fs::remove_file(&tmp);
        } else {
            log(&format!("installed k3s {version}"));
        }
        res
    }
}

fn ensure_symlink(link: &str, target: &str) -> Result<(), String> {
    let p = Path::new(link);
    if let Some(parent) = p.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("create {}: {e}", parent.display()))?;
    }
    match fs::symlink_metadata(p) {
        Ok(meta) if meta.file_type().is_symlink() => {
            if fs::read_link(p).ok().as_deref() == Some(Path::new(target)) {
                return Ok(());
            }
            fs::remove_file(p).map_err(|e| format!("replace symlink {link}: {e}"))?;
        }
        Ok(meta) if meta.is_dir() => {
            // Only remove an empty directory; never recursively delete unrelated files.
            fs::remove_dir(p).map_err(|e| {
                format!(
                    "refusing to replace non-empty directory {link} with symlink to {target}: {e}"
                )
            })?;
        }
        Ok(_) => {
            return Err(format!(
                "refusing to replace existing non-symlink file {link} with symlink to {target}"
            ));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("stat {link}: {e}")),
    }
    symlink(target, p).map_err(|e| format!("symlink {link} -> {target}: {e}"))
}

struct ResetConnWriter<'a> {
    conn: &'a UnixStream,
    write_failed: AtomicBool,
}

impl<'a> ResetConnWriter<'a> {
    fn new(conn: &'a UnixStream, timeout: Duration) -> Self {
        let _ = conn.set_write_timeout(Some(timeout));
        Self {
            conn,
            write_failed: AtomicBool::new(false),
        }
    }

    fn failed(&self) -> bool {
        self.write_failed.load(Ordering::Relaxed)
    }

    fn write_progress(&self, msg: &str) {
        if self.failed() {
            return;
        }
        if k8s::write(self.conn, &K8sMsg::Progress(msg.into())).is_err() {
            self.write_failed.store(true, Ordering::Relaxed);
        }
    }

    fn write_required(&self, msg: &K8sMsg) -> Result<(), String> {
        if self.failed() {
            return Err("client stream write failed".into());
        }
        k8s::write(self.conn, msg).map_err(|e| {
            self.write_failed.store(true, Ordering::Relaxed);
            e.to_string()
        })
    }
}

fn path_exists_checked(path: &Path) -> Result<bool, String> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(format!("stat {}: {e}", path.display())),
    }
}

fn try_lock_with_deadline<'a, T>(
    mutex: &'a Mutex<T>,
    timeout: Duration,
    heartbeat: Duration,
    wait_msg: &str,
    shutting_down: impl Fn() -> bool,
    progress: &mut dyn FnMut(&str),
) -> Result<std::sync::MutexGuard<'a, T>, String> {
    let deadline = Instant::now() + timeout;
    let mut last_beat: Option<Instant> = None;
    loop {
        if shutting_down() {
            return Err("aborted: VM is shutting down".into());
        }
        match mutex.try_lock() {
            Ok(g) => return Ok(g),
            Err(std::sync::TryLockError::Poisoned(e)) => return Ok(e.into_inner()),
            Err(std::sync::TryLockError::WouldBlock) => {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(format!("timed out {wait_msg}"));
                }
                if last_beat.is_none_or(|t| t.elapsed() >= heartbeat) {
                    progress(wait_msg);
                    last_beat = Some(Instant::now());
                }
                thread::sleep(left.min(heartbeat).min(Duration::from_millis(50)));
            }
        }
    }
}

fn log(msg: &str) {
    eprintln!("kat-init: k8s: {msg}");
}
