//! SSH into machines: `ssh <machine>@katamaran`, `ssh <user>@<machine>@katamaran`,
//! or `ssh katamaran` for the default machine.
//!
//! `<home>/ssh/config` names a ProxyCommand, `katamaran ssh-proxy`, which
//! is the SSH server itself: it speaks SSH on its stdin and stdout and maps
//! each session channel to an `Exec` (shell, command or sftp-server) on the
//! guest's machine service, and `direct-tcpip` (`ssh -L`) to a `Connect`.
//! The transport is a process the user runs, so no key is checked; the
//! host key in `<home>/ssh` is pinned by the config's known_hosts file.

use std::collections::{HashMap, VecDeque};
use std::ffi::{CString, OsString};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

use anyhow::{Context, bail};
use kat_proto::machine::{ExecSpec, MachineMsg, Tty};
use russh::keys::PrivateKey;
use russh::server::{Auth, ChannelOpenHandle, Msg, Session};
use russh::{Channel, ChannelId, MethodKind, MethodSet, Sig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::{AbortHandle, JoinHandle};

pub struct SshFiles {
    pub config: PathBuf,
    /// The Host name in the config: `katamaran`, or `katamaran-<suffix>`.
    pub host: String,
}

/// The ssh directory under the home: host key, known_hosts and the config
/// to Include from `~/.ssh/config`. Created on first use.
pub fn ensure_files() -> anyhow::Result<SshFiles> {
    let id = crate::setup::Identity::resolve(None)?;
    ensure_files_for(&id)
}

struct StagingDir(PathBuf);

impl Drop for StagingDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn create_private_staging_dir(parent: &Path) -> anyhow::Result<StagingDir> {
    let template = parent.join(".host_key.XXXXXX");
    let c_tmpl =
        CString::new(template.as_os_str().as_bytes()).context("ssh staging path contains NUL")?;
    let mut buf = c_tmpl.into_bytes_with_nul();
    let ptr = unsafe { libc::mkdtemp(buf.as_mut_ptr().cast()) };
    if ptr.is_null() {
        return Err(io::Error::last_os_error()).context("mkdtemp ssh staging dir");
    }
    buf.pop();
    let path = PathBuf::from(OsString::from_vec(buf));
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
    Ok(StagingDir(path))
}

fn lock_ssh_dir(dir: &Path) -> anyhow::Result<File> {
    let lock_path = dir.join(".lock");
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .open(&lock_path)
        .with_context(|| format!("open {}", lock_path.display()))?;
    loop {
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) } == 0 {
            return Ok(file);
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err).with_context(|| format!("lock {}", lock_path.display()));
    }
}

fn atomic_write_0600(path: &Path, data: &[u8]) -> anyhow::Result<()> {
    let parent = path
        .parent()
        .with_context(|| format!("missing parent for {}", path.display()))?;
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .context("non-utf8 filename")?;
    let tmp = loop {
        let n = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!("{name}.tmp.{}.{n}", std::process::id()));
        match OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&candidate)
        {
            Ok(mut f) => {
                let res = f
                    .write_all(data)
                    .and_then(|()| f.sync_all())
                    .with_context(|| format!("write {}", candidate.display()));
                drop(f);
                if let Err(e) = res {
                    let _ = fs::remove_file(&candidate);
                    return Err(e);
                }
                break candidate;
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e).with_context(|| format!("create {}", candidate.display())),
        }
    };
    if let Err(e) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(e).with_context(|| format!("rename {} -> {}", tmp.display(), path.display()));
    }
    Ok(())
}

/// Like [`ensure_files`], using an already-resolved [`crate::setup::Identity`].
pub fn ensure_files_for(id: &crate::setup::Identity) -> anyhow::Result<SshFiles> {
    let home = crate::state_dir()?;
    ensure_files_in(&home, id)
}

fn ensure_files_in(home: &Path, id: &crate::setup::Identity) -> anyhow::Result<SshFiles> {
    let host = id.context();
    crate::ensure_private_state_dir(home)?;
    let dir = home.join("ssh");
    crate::ensure_private_dir(&dir)?;
    let _lock = lock_ssh_dir(&dir)?;

    let key = dir.join("host_ed25519");
    let pub_key = key.with_extension("pub");
    if !key.is_file() || !pub_key.is_file() {
        let _ = fs::remove_file(&key);
        let _ = fs::remove_file(&pub_key);
        let staging = create_private_staging_dir(&dir)?;
        let tmp_key = staging.0.join("host_ed25519");
        let tmp_pub = staging.0.join("host_ed25519.pub");
        let out = Command::new("/usr/bin/ssh-keygen")
            .args([
                "-q",
                "-t",
                "ed25519",
                "-N",
                "",
                "-C",
                "katamaran host key",
                "-f",
            ])
            .arg(&tmp_key)
            .stdin(Stdio::null())
            .output()
            .context("run ssh-keygen")?;
        if !out.status.success() {
            bail!(
                "ssh-keygen: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        fs::set_permissions(&tmp_key, fs::Permissions::from_mode(0o600))?;
        fs::set_permissions(&tmp_pub, fs::Permissions::from_mode(0o644))?;
        File::open(&tmp_key)?.sync_all()?;
        File::open(&tmp_pub)?.sync_all()?;
        fs::rename(&tmp_pub, &pub_key)?;
        fs::rename(&tmp_key, &key)?;
    }
    let public =
        fs::read_to_string(&pub_key).with_context(|| format!("read {}", pub_key.display()))?;
    let known_hosts = dir.join("known_hosts");
    atomic_write_0600(&known_hosts, known_hosts_line(&host, &public).as_bytes())?;
    let exe = std::env::current_exe()?.canonicalize()?;
    let home_env = std::env::var_os("KATAMARAN_HOME").map(|_| home);
    let config = dir.join("config");
    let cfg = config_text(&host, &exe, home_env, &known_hosts)?;
    atomic_write_0600(&config, cfg.as_bytes())?;
    Ok(SshFiles { config, host })
}

pub fn known_hosts_line(host: &str, public: &str) -> String {
    let mut f = public.split_whitespace();
    let (alg, key) = (f.next().unwrap_or(""), f.next().unwrap_or(""));
    format!("{host} {alg} {key}\n")
}

fn validate_ssh_value(label: &str, s: &str) -> anyhow::Result<()> {
    anyhow::ensure!(!s.is_empty(), "ssh {label} must not be empty");
    anyhow::ensure!(
        !s.chars().any(|c| matches!(c, '\n' | '\r' | '"' | '\0')),
        "ssh {label} contains invalid characters"
    );
    Ok(())
}

fn escape_ssh_percent(s: &str) -> String {
    s.replace('%', "%%")
}

fn sh_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', r"'\''"))
}

pub fn config_text(
    host: &str,
    exe: &Path,
    home: Option<&Path>,
    known_hosts: &Path,
) -> anyhow::Result<String> {
    validate_ssh_value("host", host)?;
    let exe_str = exe.to_str().context("executable path is not utf-8")?;
    validate_ssh_value("executable path", exe_str)?;
    let kh_str = known_hosts
        .to_str()
        .context("known_hosts path is not utf-8")?;
    validate_ssh_value("known_hosts path", kh_str)?;

    let mut proxy = String::new();
    if let Some(h) = home {
        let h_str = h.to_str().context("KATAMARAN_HOME path is not utf-8")?;
        validate_ssh_value("KATAMARAN_HOME", h_str)?;
        proxy.push_str(&format!(
            "/usr/bin/env KATAMARAN_HOME={} ",
            sh_quote(&escape_ssh_percent(h_str))
        ));
    }
    proxy.push_str(&format!(
        "{} ssh-proxy",
        sh_quote(&escape_ssh_percent(exe_str))
    ));
    let kh_escaped = escape_ssh_percent(kh_str);
    Ok(format!(
        "# Written by katamaran; Include it from ~/.ssh/config.
# ssh {host}                     the default machine, as your Mac user
# ssh <machine>@{host}           a machine, as your Mac user
# ssh <user>@<machine>@{host}    a machine as <user> (root, ...)
Host {host}
  User default
  ProxyCommand {proxy}
  UserKnownHostsFile \"{kh_escaped}\"
  StrictHostKeyChecking yes
  IdentitiesOnly yes
  ServerAliveInterval 0
"
    ))
}

/// `default` (or nothing) → the default machine as the default user,
/// `m` → machine `m`, `u@m` → machine `m` as `u`. Returns (machine, user).
pub fn parse_login(login: &str) -> (String, String) {
    match login.rsplit_once('@') {
        Some((user, "default" | "")) => (String::new(), user.to_string()),
        Some((user, m)) => (m.to_string(), user.to_string()),
        None if login == "default" || login.is_empty() => (String::new(), String::new()),
        None => (login.to_string(), String::new()),
    }
}

fn signal_number(s: &Sig) -> Option<i32> {
    Some(match s {
        Sig::ABRT => libc::SIGABRT,
        Sig::ALRM => libc::SIGALRM,
        Sig::FPE => libc::SIGFPE,
        Sig::HUP => libc::SIGHUP,
        Sig::ILL => libc::SIGILL,
        Sig::INT => libc::SIGINT,
        Sig::KILL => libc::SIGKILL,
        Sig::PIPE => libc::SIGPIPE,
        Sig::QUIT => libc::SIGQUIT,
        Sig::SEGV => libc::SIGSEGV,
        Sig::TERM => libc::SIGTERM,
        // Linux numbering for the guest.
        Sig::USR1 => 10,
        Sig::Custom(_) => return None,
    })
}

/// Finds an sftp-server wherever the distro put it.
const SFTP: &str = "for p in /usr/lib/openssh/sftp-server /usr/libexec/openssh/sftp-server \
    /usr/lib/ssh/sftp-server /usr/libexec/sftp-server /usr/lib/sftp-server; do \
    [ -x \"$p\" ] && exec \"$p\"; done; \
    echo 'no sftp-server in this machine; install openssh-sftp-server' >&2; exit 127";

async fn connect_guest(home: &Path) -> anyhow::Result<UnixStream> {
    let path = crate::machines::socket_path(home);
    let mut s = UnixStream::connect(&path).await.with_context(|| {
        format!(
            "the VM is not running ({}); start it with `katamaran start`",
            path.display()
        )
    })?;
    crate::machines::finish_machine_handshake_write(
        write_frame(&mut s, &crate::machines::machine_hello_msg()).await,
    )?;
    crate::machines::finish_machine_handshake(read_frame(&mut s).await)?;
    Ok(s)
}

async fn write_frame<W: AsyncWriteExt + Unpin>(w: &mut W, msg: &MachineMsg) -> io::Result<()> {
    let frame = msg.encode();
    let len = frame.len() - 4;
    if len > kat_proto::MAX_FRAME {
        return Err(kat_proto::ProtoError::FrameTooLarge(len).into());
    }
    w.write_all(&frame).await?;
    w.flush().await
}

async fn read_frame<R: AsyncReadExt + Unpin>(r: &mut R) -> io::Result<Option<MachineMsg>> {
    let mut first = [0u8; 1];
    if r.read(&mut first).await? == 0 {
        return Ok(None);
    }
    let mut len = [0u8; 4];
    len[0] = first[0];
    r.read_exact(&mut len[1..]).await?;
    let len = u32::from_le_bytes(len) as usize;
    if len < 2 {
        return Err(kat_proto::ProtoError::Truncated.into());
    }
    if len > kat_proto::MAX_FRAME {
        return Err(kat_proto::ProtoError::FrameTooLarge(len).into());
    }
    let mut body = vec![0u8; len];
    r.read_exact(&mut body).await?;
    let k = u16::from_le_bytes([body[0], body[1]]);
    Ok(Some(MachineMsg::decode(k, &body[2..])?))
}

/// Validate a `direct-tcpip` (`ssh -L`) target: only localhost (`localhost`,
/// `127.0.0.1`, or `::1`, matching `kat-init`'s `dial_in_netns` loopback dialer)
/// or the machine's own non-empty name, and a non-zero TCP port.
fn valid_direct_tcpip_target(host: &str, port: u32, machine: &str) -> Option<u16> {
    let port = u16::try_from(port).ok().filter(|&p| p != 0)?;
    let allowed = matches!(host, "localhost" | "127.0.0.1" | "::1")
        || (!machine.is_empty() && host == machine);
    allowed.then_some(port)
}

/// Two-tier byte/frame-bounded per-channel host-to-guest queue so stalled
/// guest reads cannot exhaust host memory, while short-slice pacing tolerates
/// healthy slow/bursty guests without blocking multiplexed channels for 2s.
const GUEST_QUEUE_SOFT_BYTES: usize = 1 << 20;
const GUEST_QUEUE_SOFT_FRAMES: usize = 256;
const GUEST_QUEUE_HARD_BYTES: usize = 5 << 20;
const GUEST_QUEUE_HARD_FRAMES: usize = 1024;
const GUEST_WRITE_STEP_WAIT: std::time::Duration = std::time::Duration::from_millis(20);
const GUEST_STALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);
const GUEST_SIGNAL_QUEUE: usize = 16;
/// Grace period on `channel_close` to flush queued stdin/`DataEnd` to a
/// reading guest before aborting a stalled writer.
const CLOSE_FLUSH_GRACE: std::time::Duration = std::time::Duration::from_millis(250);
/// Maximum time to wait for the guest machine service to accept a new `Exec`
/// or `Connect` handshake.
const GUEST_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

struct AbortOnDrop(AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Coalescing latest-wins slot for terminal resize requests so a storm of
/// `window_change_request` events can never fill or starve `Signal` delivery.
#[derive(Default)]
struct PendingResize {
    latest: Mutex<Option<(u16, u16)>>,
    notify: Notify,
}

impl PendingResize {
    fn set(&self, rows: u16, cols: u16) {
        *self.latest.lock().unwrap_or_else(|e| e.into_inner()) = Some((rows, cols));
        self.notify.notify_one();
    }

    fn take(&self) -> Option<(u16, u16)> {
        self.latest.lock().unwrap_or_else(|e| e.into_inner()).take()
    }

    async fn next(&self) -> (u16, u16) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(size) = self.take() {
                return size;
            }
            notified.await;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EnqueueOutcome {
    Enqueued,
    Closed,
    Stalled,
}

enum QueuePop {
    Frame(MachineMsg),
    DataEnd,
    ClosedNoEof,
    Empty,
}

struct QueuedFrame {
    msg: MachineMsg,
    bytes: usize,
}

#[derive(Default)]
struct GuestWriteQueueState {
    frames: VecDeque<QueuedFrame>,
    queued_bytes: usize,
    pump_started: bool,
    full_since: Option<tokio::time::Instant>,
    eof_received: bool,
    closed: bool,
}

impl GuestWriteQueueState {
    fn can_push_soft(&self, add_bytes: usize) -> bool {
        self.queued_bytes.saturating_add(add_bytes) <= GUEST_QUEUE_SOFT_BYTES
            && self.frames.len() < GUEST_QUEUE_SOFT_FRAMES
    }

    fn can_push_hard(&self, add_bytes: usize) -> bool {
        self.queued_bytes.saturating_add(add_bytes) <= GUEST_QUEUE_HARD_BYTES
            && self.frames.len() < GUEST_QUEUE_HARD_FRAMES
    }

    fn push_frame(&mut self, msg: MachineMsg, bytes: usize) {
        self.queued_bytes = self.queued_bytes.saturating_add(bytes);
        self.frames.push_back(QueuedFrame { msg, bytes });
    }
}

fn msg_payload_bytes(msg: &MachineMsg) -> usize {
    match msg {
        MachineMsg::Data(d) | MachineMsg::Stdout(d) | MachineMsg::Stderr(d) => d.len(),
        _ => 0,
    }
}

#[derive(Default)]
struct GuestWriteQueue {
    state: Mutex<GuestWriteQueueState>,
    readable: Notify,
    writable: Notify,
}

impl GuestWriteQueue {
    async fn enqueue_data_paced(&self, msg: MachineMsg) -> EnqueueOutcome {
        self.enqueue_data_with_timeout(msg, GUEST_WRITE_STEP_WAIT, GUEST_STALL_TIMEOUT)
            .await
    }

    async fn enqueue_data_with_timeout(
        &self,
        msg: MachineMsg,
        step_wait: std::time::Duration,
        stall_timeout: std::time::Duration,
    ) -> EnqueueOutcome {
        let bytes = msg_payload_bytes(&msg);
        let mut msg = Some(msg);
        loop {
            let notified = self.writable.notified();
            tokio::pin!(notified);
            {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if state.closed || state.eof_received {
                    return EnqueueOutcome::Closed;
                }
                if state.can_push_soft(bytes) {
                    if let Some(m) = msg.take() {
                        state.push_frame(m, bytes);
                    }
                    state.full_since = None;
                    drop(state);
                    self.readable.notify_waiters();
                    return EnqueueOutcome::Enqueued;
                }
                let now = tokio::time::Instant::now();
                if state.pump_started || !state.can_push_hard(bytes) {
                    let since = *state.full_since.get_or_insert(now);
                    if now.saturating_duration_since(since) >= stall_timeout {
                        return EnqueueOutcome::Stalled;
                    }
                }
                notified.as_mut().enable();
            }

            let _ = tokio::time::timeout(step_wait, notified).await;

            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.closed || state.eof_received {
                return EnqueueOutcome::Closed;
            }
            if state.can_push_soft(bytes) {
                if let Some(m) = msg.take() {
                    state.push_frame(m, bytes);
                }
                state.full_since = None;
                drop(state);
                self.readable.notify_waiters();
                return EnqueueOutcome::Enqueued;
            }
            let now = tokio::time::Instant::now();
            if state.pump_started || !state.can_push_hard(bytes) {
                let since = *state.full_since.get_or_insert(now);
                if now.saturating_duration_since(since) >= stall_timeout {
                    return EnqueueOutcome::Stalled;
                }
            }
            if state.can_push_hard(bytes) {
                if let Some(m) = msg.take() {
                    state.push_frame(m, bytes);
                }
                drop(state);
                self.readable.notify_waiters();
                return EnqueueOutcome::Enqueued;
            }
        }
    }

    fn mark_pump_started(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.pump_started = true;
        state.full_since = None;
        drop(state);
        self.writable.notify_waiters();
    }

    fn mark_write_completed(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.full_since = None;
        drop(state);
        self.writable.notify_waiters();
    }

    fn try_pop_for_write(&self, eof_sent: bool) -> QueuePop {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(item) = state.frames.pop_front() {
            state.queued_bytes = state.queued_bytes.saturating_sub(item.bytes);
            if state.frames.is_empty() {
                state.full_since = None;
            }
            return QueuePop::Frame(item.msg);
        }
        state.full_since = None;
        if state.eof_received && !eof_sent {
            QueuePop::DataEnd
        } else if state.eof_received || state.closed {
            QueuePop::ClosedNoEof
        } else {
            QueuePop::Empty
        }
    }

    async fn wait_readable(&self) {
        let notified = self.readable.notified();
        tokio::pin!(notified);
        {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if !state.frames.is_empty() || state.eof_received || state.closed {
                return;
            }
            notified.as_mut().enable();
        }
        notified.await;
    }

    fn mark_eof(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.eof_received = true;
        drop(state);
        self.readable.notify_waiters();
    }

    fn close(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.closed = true;
        drop(state);
        self.readable.notify_waiters();
        self.writable.notify_waiters();
    }
}

struct GuestChan {
    queue: Arc<GuestWriteQueue>,
    signal_tx: Option<mpsc::Sender<i32>>,
    resize: Arc<PendingResize>,
    stop_read: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl GuestChan {
    /// Spawn a channel task off the SSH handler loop so connecting and pumping
    /// never stall other multiplexed channels.
    fn spawn_task<F, Fut>(has_signals: bool, build: F) -> Self
    where
        F: FnOnce(
            mpsc::Receiver<i32>,
            Arc<PendingResize>,
            Arc<GuestWriteQueue>,
            oneshot::Receiver<()>,
        ) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let queue = Arc::new(GuestWriteQueue::default());
        let (signal_tx, signal_rx) = mpsc::channel(GUEST_SIGNAL_QUEUE);
        let resize = Arc::new(PendingResize::default());
        let (stop_read, stop_read_rx) = oneshot::channel();
        let task = tokio::spawn(build(
            signal_rx,
            resize.clone(),
            queue.clone(),
            stop_read_rx,
        ));
        GuestChan {
            queue,
            signal_tx: has_signals.then_some(signal_tx),
            resize,
            stop_read: Some(stop_read),
            task: Some(task),
        }
    }

    /// Infallible, non-blocking client-EOF signal. Queued data frames are
    /// drained before `MachineMsg::DataEnd` is emitted.
    fn mark_eof(&self) {
        self.queue.mark_eof();
    }

    /// Record the latest terminal dimensions, coalescing any unconsumed resize.
    fn set_resize(&self, rows: u16, cols: u16) {
        self.resize.set(rows, cols);
    }

    #[cfg(test)]
    async fn enqueue_signal(&self, signal: i32, timeout: std::time::Duration) -> bool {
        let Some(tx) = self.signal_tx.as_ref() else {
            return true;
        };
        match tx.try_send(signal) {
            Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => true,
            Err(mpsc::error::TrySendError::Full(signal)) => {
                tokio::time::timeout(timeout, tx.send(signal)).await.is_ok()
            }
        }
    }

    /// Non-blocking signal enqueue for `russh` `Handler` callbacks.
    fn try_enqueue_signal(&self, signal: i32) -> bool {
        let Some(tx) = self.signal_tx.as_ref() else {
            return true;
        };
        !matches!(tx.try_send(signal), Err(mpsc::error::TrySendError::Full(_)))
    }

    /// Close on client `channel_close`: stop reading immediately, close the
    /// queue and signal sender so `pump_write` flushes already-queued stdin
    /// (and `DataEnd` if `mark_eof` was called) to a reading guest, and abort
    /// the task after `grace` if the guest is stalled.
    fn close_graceful(mut self, grace: std::time::Duration) {
        self.stop_read.take();
        self.queue.close();
        self.signal_tx.take();
        if let Some(task) = self.task.take() {
            let abort = task.abort_handle();
            tokio::spawn(async move {
                tokio::select! {
                    _ = task => {}
                    _ = tokio::time::sleep(grace) => {
                        abort.abort();
                    }
                }
            });
        }
    }

    fn abort_now(self) {
        drop(self);
    }
}

impl Drop for GuestChan {
    fn drop(&mut self) {
        self.stop_read.take();
        self.queue.close();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// Drive the guest read and write pumps concurrently until the guest closes or
/// the write side finishes draining after `close_graceful` / `HalfClose`.
#[allow(clippy::too_many_arguments)]
async fn run_pumps(
    stream: UnixStream,
    handle: russh::server::Handle,
    ch: ChannelId,
    signal_rx: mpsc::Receiver<i32>,
    resize: Arc<PendingResize>,
    queue: Arc<GuestWriteQueue>,
    has_signals: bool,
    stop_read: oneshot::Receiver<()>,
) {
    let (reader, writer) = stream.into_split();
    let reader_handle = handle.clone();
    let reader_task = tokio::spawn(async move {
        tokio::select! {
            end = pump_read(reader_handle, ch, reader) => Some(end),
            _ = stop_read => None,
        }
    });
    let _abort_reader = AbortOnDrop(reader_task.abort_handle());
    tokio::pin!(reader_task);
    let (stop_signals_tx, stop_signals_rx) = oneshot::channel::<()>();
    let mut stop_signals_tx = Some(stop_signals_tx);
    let mut write_fut = std::pin::pin!(pump_write(
        signal_rx,
        resize,
        queue,
        has_signals,
        stop_signals_rx,
        writer,
    ));
    tokio::select! {
        _ = &mut write_fut => {
            if let Ok(Some(ReadEnd::HalfClose)) = (&mut reader_task).await {
                let _ = handle.close(ch).await;
            }
        }
        res = &mut reader_task => {
            match res {
                Ok(None) => {
                    write_fut.await;
                }
                Ok(Some(ReadEnd::HalfClose)) => {
                    stop_signals_tx.take();
                    write_fut.await;
                    let _ = handle.close(ch).await;
                }
                _ => {}
            }
        }
    }
}

/// Connect to the guest's machine service and complete a `Connect` handshake
/// within `timeout`.
async fn connect_direct_tcpip(
    home: &Path,
    machine: &str,
    port: u16,
    timeout: std::time::Duration,
) -> anyhow::Result<UnixStream> {
    tokio::time::timeout(timeout, async {
        let mut s = connect_guest(home).await?;
        write_frame(
            &mut s,
            &MachineMsg::Connect {
                name: machine.to_string(),
                port,
            },
        )
        .await?;
        match read_frame(&mut s).await? {
            Some(MachineMsg::Done) => Ok(s),
            Some(MachineMsg::Error(e)) => bail!("{e}"),
            other => bail!("unexpected answer {other:?}"),
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("guest connect timed out after {}s", timeout.as_secs()))?
}

#[derive(Default)]
struct Chan {
    env: Vec<(String, String)>,
    tty: Option<Tty>,
    is_session: bool,
    client_eof: bool,
    /// The guest connection once the channel runs something.
    guest: Option<GuestChan>,
}

fn remove_finished_chan(chans: &Weak<Mutex<HashMap<ChannelId, Chan>>>, ch: ChannelId) {
    if let Some(chans) = chans.upgrade()
        && let Some(mut c) = chans.lock().unwrap_or_else(|e| e.into_inner()).remove(&ch)
        && let Some(mut g) = c.guest.take()
    {
        g.task.take();
    }
}

struct Handler {
    home: PathBuf,
    machine: String,
    user: String,
    chans: Arc<Mutex<HashMap<ChannelId, Chan>>>,
}

impl Handler {
    fn close_stalled(&self, ch: ChannelId, notice: &[u8], session: &mut Session) {
        let removed = self
            .chans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&ch);
        if let Some(c) = removed {
            if let Some(g) = c.guest {
                g.abort_now();
            }
            if c.is_session {
                let _ = session.extended_data(ch, 1, notice.to_vec());
            }
            let _ = session.close(ch);
        }
    }

    fn send_resize(&self, ch: ChannelId, rows: u16, cols: u16) {
        let chans = self.chans.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(g) = chans.get(&ch).and_then(|c| c.guest.as_ref()) {
            g.set_resize(rows, cols);
        }
    }

    fn send_signal(&self, ch: ChannelId, signal: i32, session: &mut Session) {
        let ok = {
            let chans = self.chans.lock().unwrap_or_else(|e| e.into_inner());
            let Some(g) = chans.get(&ch).and_then(|c| c.guest.as_ref()) else {
                return;
            };
            g.try_enqueue_signal(signal)
        };
        if !ok {
            self.close_stalled(
                ch,
                b"katamaran: guest stopped reading; could not deliver signal, closing channel\r\n",
                session,
            );
        }
    }

    /// Start `argv` (empty: login shell) for a session channel without blocking
    /// the SSH handler loop on guest connection setup.
    fn run(&mut self, ch: ChannelId, argv: Vec<String>, session: &mut Session) {
        let mut chans_guard = self.chans.lock().unwrap_or_else(|e| e.into_inner());
        if chans_guard.get(&ch).is_some_and(|c| c.guest.is_some()) {
            drop(chans_guard);
            let _ = session.channel_failure(ch);
            return;
        }
        let c = chans_guard.entry(ch).or_default();
        c.is_session = true;
        let spec = ExecSpec {
            machine: self.machine.clone(),
            user: self.user.clone(),
            cwd: String::new(),
            env: c.env.clone(),
            argv,
            tty: c.tty.clone(),
        };
        let home = self.home.clone();
        let handle = session.handle();
        let chans = Arc::downgrade(&self.chans);
        let guest = GuestChan::spawn_task(
            true,
            move |signal_rx, resize, queue, stop_read| async move {
                let started = tokio::time::timeout(GUEST_CONNECT_TIMEOUT, async {
                    let mut s = connect_guest(&home).await?;
                    write_frame(&mut s, &MachineMsg::Exec(spec)).await?;
                    Ok::<_, anyhow::Error>(s)
                })
                .await
                .map_err(|_| {
                    anyhow::anyhow!(
                        "guest exec timed out after {}s",
                        GUEST_CONNECT_TIMEOUT.as_secs()
                    )
                })
                .and_then(|r| r);
                match started {
                    Ok(s) => {
                        let _ = handle.channel_success(ch).await;
                        run_pumps(s, handle, ch, signal_rx, resize, queue, true, stop_read).await;
                        remove_finished_chan(&chans, ch);
                    }
                    Err(e) => {
                        remove_finished_chan(&chans, ch);
                        let _ = handle
                            .extended_data(ch, 1, format!("katamaran: {e:#}\r\n").into_bytes())
                            .await;
                        let _ = handle.channel_failure(ch).await;
                        let _ = handle.close(ch).await;
                    }
                }
            },
        );
        if c.client_eof {
            guest.mark_eof();
        }
        c.guest = Some(guest);
    }
}

/// Write queued host-to-guest frames asynchronously so SSH callbacks never
/// block the runtime or deadlock against guest output. Signals take highest
/// priority, followed by the latest coalesced resize, then queued stream data.
async fn pump_write(
    mut signal_rx: mpsc::Receiver<i32>,
    resize: Arc<PendingResize>,
    queue: Arc<GuestWriteQueue>,
    has_signals: bool,
    mut stop_signals: oneshot::Receiver<()>,
    mut w: OwnedWriteHalf,
) {
    queue.mark_pump_started();
    let mut signals_open = has_signals;
    let mut keep_alive_for_signals = has_signals;
    let mut data_open = true;
    let mut eof_sent = false;
    loop {
        let (msg, is_queued_data) = if signals_open && let Ok(signal) = signal_rx.try_recv() {
            (MachineMsg::Signal { signal }, false)
        } else if let Some((rows, cols)) = resize.take() {
            (MachineMsg::Resize { rows, cols }, false)
        } else {
            let popped = if data_open {
                match queue.try_pop_for_write(eof_sent) {
                    QueuePop::Frame(m) => Some(m),
                    QueuePop::DataEnd => {
                        eof_sent = true;
                        data_open = false;
                        Some(MachineMsg::DataEnd)
                    }
                    QueuePop::ClosedNoEof => {
                        data_open = false;
                        None
                    }
                    QueuePop::Empty => None,
                }
            } else {
                None
            };
            if let Some(m) = popped {
                (m, true)
            } else if !data_open && (!keep_alive_for_signals || !signals_open) {
                break;
            } else {
                tokio::select! {
                    biased;
                    res = signal_rx.recv(), if signals_open => match res {
                        Some(signal) => (MachineMsg::Signal { signal }, false),
                        None => {
                            signals_open = false;
                            continue;
                        }
                    },
                    (rows, cols) = resize.next() => (MachineMsg::Resize { rows, cols }, false),
                    _ = &mut stop_signals, if keep_alive_for_signals => {
                        keep_alive_for_signals = false;
                        continue;
                    }
                    _ = queue.wait_readable(), if data_open => continue,
                }
            }
        };
        if write_frame(&mut w, &msg).await.is_err() {
            break;
        }
        if is_queued_data {
            queue.mark_write_completed();
        }
    }
    queue.close();
    let _ = w.shutdown().await;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadEnd {
    HalfClose,
    Closed,
}

/// Guest frames to the SSH channel, until the process exits or the
/// connection ends.
async fn pump_read(h: russh::server::Handle, ch: ChannelId, mut r: OwnedReadHalf) -> ReadEnd {
    loop {
        match read_frame(&mut r).await {
            Ok(Some(MachineMsg::Stdout(d) | MachineMsg::Data(d))) => {
                if h.data(ch, d).await.is_err() {
                    return ReadEnd::Closed;
                }
            }
            Ok(Some(MachineMsg::Stderr(d))) => {
                if h.extended_data(ch, 1, d).await.is_err() {
                    return ReadEnd::Closed;
                }
            }
            Ok(Some(MachineMsg::Done | MachineMsg::Progress(_))) => {}
            Ok(Some(MachineMsg::DataEnd)) => {
                if h.eof(ch).await.is_err() {
                    return ReadEnd::Closed;
                }
                return ReadEnd::HalfClose;
            }
            Ok(Some(MachineMsg::Exit { code })) => {
                let _ = h.exit_status_request(ch, code as u32).await;
                let _ = h.eof(ch).await;
                let _ = h.close(ch).await;
                return ReadEnd::Closed;
            }
            Ok(Some(MachineMsg::Error(e))) => {
                let _ = h
                    .extended_data(ch, 1, format!("katamaran: {e}\r\n").into_bytes())
                    .await;
                let _ = h.exit_status_request(ch, 255).await;
                let _ = h.close(ch).await;
                return ReadEnd::Closed;
            }
            _ => {
                let _ = h.eof(ch).await;
                let _ = h.close(ch).await;
                return ReadEnd::Closed;
            }
        }
    }
}

impl russh::server::Handler for Handler {
    type Error = russh::Error;

    async fn auth_none(&mut self, user: &str) -> Result<Auth, Self::Error> {
        (self.machine, self.user) = parse_login(user);
        Ok(Auth::Accept)
    }

    async fn channel_open_session(
        &mut self,
        channel: Channel<Msg>,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.chans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(channel.id(), Chan::default());
        reply.accept().await;
        Ok(())
    }

    async fn channel_open_direct_tcpip(
        &mut self,
        channel: Channel<Msg>,
        host_to_connect: &str,
        port_to_connect: u32,
        _originator_address: &str,
        _originator_port: u32,
        reply: ChannelOpenHandle,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        let Some(port) = valid_direct_tcpip_target(host_to_connect, port_to_connect, &self.machine)
        else {
            return Ok(());
        };
        let ch = channel.id();
        let home = self.home.clone();
        let machine = self.machine.clone();
        let h = session.handle();
        let chans = Arc::downgrade(&self.chans);
        // Run the guest Connect handshake off the SSH handler loop so a stalled
        // guest cannot hold up other multiplexed channels on this connection.
        let mut chans_guard = self.chans.lock().unwrap_or_else(|e| e.into_inner());
        let guest = GuestChan::spawn_task(
            false,
            move |signal_rx, resize, queue, stop_read| async move {
                let Ok(s) =
                    connect_direct_tcpip(&home, &machine, port, GUEST_CONNECT_TIMEOUT).await
                else {
                    remove_finished_chan(&chans, ch);
                    // Dropping `reply` sends SSH_MSG_CHANNEL_OPEN_FAILURE.
                    drop(reply);
                    return;
                };
                reply.accept().await;
                run_pumps(s, h, ch, signal_rx, resize, queue, false, stop_read).await;
                remove_finished_chan(&chans, ch);
            },
        );
        chans_guard.insert(
            ch,
            Chan {
                guest: Some(guest),
                ..Chan::default()
            },
        );
        Ok(())
    }

    async fn pty_request(
        &mut self,
        channel: ChannelId,
        term: &str,
        col_width: u32,
        row_height: u32,
        _pix_width: u32,
        _pix_height: u32,
        _modes: &[(russh::Pty, u32)],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.chans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(channel)
            .or_default()
            .tty = Some(Tty {
            term: term.to_string(),
            rows: row_height.min(u16::MAX as u32) as u16,
            cols: col_width.min(u16::MAX as u32) as u16,
        });
        session.channel_success(channel)?;
        Ok(())
    }

    async fn env_request(
        &mut self,
        channel: ChannelId,
        variable_name: &str,
        variable_value: &str,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.chans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(channel)
            .or_default()
            .env
            .push((variable_name.into(), variable_value.into()));
        session.channel_success(channel)?;
        Ok(())
    }

    async fn shell_request(
        &mut self,
        channel: ChannelId,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.run(channel, Vec::new(), session);
        Ok(())
    }

    async fn exec_request(
        &mut self,
        channel: ChannelId,
        data: &[u8],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        let cmd = String::from_utf8_lossy(data).into_owned();
        self.run(channel, vec!["/bin/sh".into(), "-c".into(), cmd], session);
        Ok(())
    }

    async fn subsystem_request(
        &mut self,
        channel: ChannelId,
        name: &str,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        if name == "sftp" {
            self.run(
                channel,
                vec!["/bin/sh".into(), "-c".into(), SFTP.into()],
                session,
            );
        } else {
            session.channel_failure(channel)?;
        }
        Ok(())
    }

    async fn window_change_request(
        &mut self,
        channel: ChannelId,
        col_width: u32,
        row_height: u32,
        _pix_width: u32,
        _pix_height: u32,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.send_resize(
            channel,
            row_height.min(u16::MAX as u32) as u16,
            col_width.min(u16::MAX as u32) as u16,
        );
        Ok(())
    }

    async fn data(
        &mut self,
        channel: ChannelId,
        data: &[u8],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        let queue = {
            let chans = self.chans.lock().unwrap_or_else(|e| e.into_inner());
            let Some(g) = chans.get(&channel).and_then(|c| c.guest.as_ref()) else {
                return Ok(());
            };
            Arc::clone(&g.queue)
        };
        for chunk in data.chunks(kat_proto::machine::CHUNK) {
            match queue
                .enqueue_data_paced(MachineMsg::Data(chunk.to_vec()))
                .await
            {
                EnqueueOutcome::Enqueued | EnqueueOutcome::Closed => {}
                EnqueueOutcome::Stalled => {
                    self.close_stalled(
                        channel,
                        b"katamaran: guest stopped reading; closing channel\r\n",
                        session,
                    );
                    break;
                }
            }
        }
        Ok(())
    }

    async fn channel_eof(
        &mut self,
        channel: ChannelId,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        let mut chans = self.chans.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(c) = chans.get_mut(&channel) {
            c.client_eof = true;
            if let Some(g) = c.guest.as_ref() {
                g.mark_eof();
            }
        }
        Ok(())
    }

    async fn channel_close(
        &mut self,
        channel: ChannelId,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        let removed = self
            .chans
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&channel);
        if let Some(c) = removed
            && let Some(g) = c.guest
        {
            g.close_graceful(CLOSE_FLUSH_GRACE);
        }
        Ok(())
    }

    async fn signal(
        &mut self,
        channel: ChannelId,
        signal: Sig,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        if let Some(signal) = signal_number(&signal) {
            self.send_signal(channel, signal, session);
        }
        Ok(())
    }
}

fn proxy_config(key: PrivateKey) -> Arc<russh::server::Config> {
    Arc::new(russh::server::Config {
        methods: MethodSet::from(&[MethodKind::None][..]),
        auth_rejection_time: std::time::Duration::ZERO,
        auth_rejection_time_initial: Some(std::time::Duration::ZERO),
        inactivity_timeout: None,
        keys: vec![key],
        nodelay: true,
        window_size: 512 * 1024,
        ..Default::default()
    })
}

/// `katamaran ssh-proxy`: serve one SSH connection on stdin/stdout.
pub fn proxy() -> anyhow::Result<()> {
    let home = crate::state_dir()?;
    let key_path = home.join("ssh/host_ed25519");
    let key = PrivateKey::from_openssh(
        fs::read_to_string(&key_path)
            .with_context(|| format!("read {} (run `katamaran setup`)", key_path.display()))?,
    )
    .context("parse the host key")?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let config = proxy_config(key);
    let handler = Handler {
        home,
        machine: String::new(),
        user: String::new(),
        chans: Arc::new(Mutex::new(HashMap::new())),
    };
    rt.block_on(async move {
        let stream = tokio::io::join(tokio::io::stdin(), tokio::io::stdout());
        let session = russh::server::run_stream(config, stream, handler).await?;
        session.await
    })?;
    Ok(())
}

impl SshFiles {
    /// The line `katamaran setup` asks the user to add to ~/.ssh/config.
    pub fn include_line(&self) -> String {
        format!("Include \"{}\"", self.config.display())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kat_proto::machine;

    #[test]
    fn parses_logins() {
        let p = |s| parse_login(s);
        assert_eq!(p("default"), ("".into(), "".into()));
        assert_eq!(p(""), ("".into(), "".into()));
        assert_eq!(p("dev"), ("dev".into(), "".into()));
        assert_eq!(p("root@dev"), ("dev".into(), "root".into()));
        assert_eq!(p("root@default"), ("".into(), "root".into()));
        assert_eq!(p("root@"), ("".into(), "root".into()));
        assert_eq!(p("a@b@dev"), ("dev".into(), "a@b".into()));
    }

    #[test]
    fn writes_ssh_files() {
        let kh = known_hosts_line("katamaran", "ssh-ed25519 AAAAC3Nz katamaran host key\n");
        assert_eq!(kh, "katamaran ssh-ed25519 AAAAC3Nz\n");
        let c = config_text(
            "katamaran-p8",
            Path::new("/Applications/Kat a.app/katamaran"),
            Some(Path::new("/Users/me/.katamaran-p8")),
            Path::new("/Users/me/.katamaran-p8/ssh/known_hosts"),
        )
        .unwrap();
        assert!(c.contains("\nHost katamaran-p8\n"), "{c}");
        assert!(
            c.contains(
                "  ProxyCommand /usr/bin/env KATAMARAN_HOME='/Users/me/.katamaran-p8' '/Applications/Kat a.app/katamaran' ssh-proxy\n"
            ),
            "{c}"
        );
        assert!(c.contains("UserKnownHostsFile \"/Users/me/.katamaran-p8/ssh/known_hosts\""));
        let c = config_text(
            "katamaran",
            Path::new("/x/katamaran"),
            None,
            Path::new("/k"),
        )
        .unwrap();
        assert!(
            c.contains("  ProxyCommand '/x/katamaran' ssh-proxy\n"),
            "{c}"
        );

        // Escapes `%` -> `%%` in ProxyCommand and UserKnownHostsFile.
        let escaped = config_text(
            "katamaran",
            Path::new("/opt/100%bin/katamaran"),
            Some(Path::new("/Users/me/%h/home")),
            Path::new("/Users/me/%r/known_hosts"),
        )
        .unwrap();
        assert!(
            escaped.contains(
                "KATAMARAN_HOME='/Users/me/%%h/home' '/opt/100%%bin/katamaran' ssh-proxy"
            ),
            "{escaped}"
        );
        assert!(
            escaped.contains("UserKnownHostsFile \"/Users/me/%%r/known_hosts\""),
            "{escaped}"
        );

        // Rejects newlines, carriage returns, double quotes, and NUL bytes.
        for bad in ["a\nb", "a\rb", "a\"b", "a\0b"] {
            assert!(config_text(bad, Path::new("/k"), None, Path::new("/kh")).is_err());
            assert!(config_text("katamaran", Path::new(bad), None, Path::new("/kh")).is_err());
            assert!(
                config_text(
                    "katamaran",
                    Path::new("/k"),
                    Some(Path::new(bad)),
                    Path::new("/kh")
                )
                .is_err()
            );
            assert!(config_text("katamaran", Path::new("/k"), None, Path::new(bad)).is_err());
        }
    }

    #[test]
    fn ensure_files_in_writes_private_ssh_files_atomically_under_concurrency() {
        let base = std::env::temp_dir().join(format!("kat-ssh-conc-{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let id = crate::setup::Identity {
            suffix: Some("test".into()),
        };
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let h = base.clone();
                let id = crate::setup::Identity {
                    suffix: id.suffix.clone(),
                };
                std::thread::spawn(move || ensure_files_in(&h, &id).unwrap())
            })
            .collect();
        for h in handles {
            let files = h.join().unwrap();
            assert!(files.config.is_file());
        }
        let dir = base.join("ssh");
        assert_eq!(
            fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        for name in ["host_ed25519", "known_hosts", "config"] {
            assert_eq!(
                fs::metadata(dir.join(name)).unwrap().permissions().mode() & 0o777,
                0o600,
                "{name} must be mode 0600"
            );
        }
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn maps_signals() {
        assert_eq!(signal_number(&Sig::TERM), Some(libc::SIGTERM));
        assert_eq!(signal_number(&Sig::USR1), Some(10));
        assert_eq!(signal_number(&Sig::Custom("X".into())), None);
    }

    #[test]
    fn validates_direct_tcpip_targets() {
        assert_eq!(valid_direct_tcpip_target("localhost", 8080, ""), Some(8080));
        assert_eq!(valid_direct_tcpip_target("127.0.0.1", 80, ""), Some(80));
        assert_eq!(valid_direct_tcpip_target("::1", 443, "dev"), Some(443));
        assert_eq!(valid_direct_tcpip_target("dev", 5432, "dev"), Some(5432));

        // Empty host must never be accepted even when machine name is empty.
        assert_eq!(valid_direct_tcpip_target("", 8080, ""), None);
        assert_eq!(valid_direct_tcpip_target("", 8080, "dev"), None);
        // Port 0 and out-of-range ports must be rejected.
        assert_eq!(valid_direct_tcpip_target("localhost", 0, "dev"), None);
        assert_eq!(valid_direct_tcpip_target("dev", 0, "dev"), None);
        assert_eq!(valid_direct_tcpip_target("localhost", 65536, "dev"), None);
        // Unrelated hosts must be rejected.
        assert_eq!(valid_direct_tcpip_target("example.com", 80, "dev"), None);
        assert_eq!(valid_direct_tcpip_target("other", 80, "dev"), None);
    }

    #[test]
    fn async_frames_round_trip_over_unix_stream() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (mut a, mut b) = UnixStream::pair().unwrap();
            let sent = MachineMsg::Data(b"hello async".to_vec());
            write_frame(&mut a, &sent).await.unwrap();
            a.shutdown().await.unwrap();
            assert_eq!(read_frame(&mut b).await.unwrap(), Some(sent));
            assert_eq!(read_frame(&mut b).await.unwrap(), None);
        });
    }

    fn test_guest_chan(stream: UnixStream) -> GuestChan {
        GuestChan::spawn_task(
            true,
            move |signal_rx, resize, queue, stop_read| async move {
                let (mut reader, writer) = stream.into_split();
                let reader_task = tokio::spawn(async move {
                    tokio::select! {
                        _ = read_frame(&mut reader) => true,
                        _ = stop_read => false,
                    }
                });
                let _abort_reader = AbortOnDrop(reader_task.abort_handle());
                tokio::pin!(reader_task);
                let (_stop_signals_tx, stop_signals_rx) = oneshot::channel::<()>();
                let mut write_fut = std::pin::pin!(pump_write(
                    signal_rx,
                    resize,
                    queue,
                    true,
                    stop_signals_rx,
                    writer,
                ));
                tokio::select! {
                    _ = &mut write_fut => {}
                    res = &mut reader_task => {
                        if matches!(res, Ok(false)) {
                            write_fut.await;
                        }
                    }
                }
            },
        )
    }

    #[test]
    fn slow_reading_guest_succeeds_with_bounded_backpressure() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (host, mut guest) = UnixStream::pair().unwrap();
            let ch = test_guest_chan(host);
            let total = GUEST_QUEUE_SOFT_FRAMES + 48;
            let chunk = vec![0x61u8; 16 << 10];

            // Guest starts reading only after a short delay, then reads slowly
            // so the bounded queue fills before draining.
            let reader = tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                let mut count = 0usize;
                while let Some(msg) = read_frame(&mut guest).await.unwrap() {
                    match msg {
                        MachineMsg::Data(d) => {
                            assert_eq!(d.len(), 16 << 10);
                            count += 1;
                            if count.is_multiple_of(16) {
                                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                            }
                        }
                        MachineMsg::DataEnd => break,
                        other => panic!("unexpected frame: {other:?}"),
                    }
                }
                count
            });

            for _ in 0..total {
                assert_eq!(
                    ch.queue
                        .enqueue_data_paced(MachineMsg::Data(chunk.clone()))
                        .await,
                    EnqueueOutcome::Enqueued,
                    "slow but reading guest must not be closed as stalled"
                );
            }
            ch.mark_eof();
            ch.close_graceful(GUEST_STALL_TIMEOUT);

            assert_eq!(reader.await.unwrap(), total);
        });
    }

    #[test]
    fn resizes_coalesce_and_signals_are_never_silently_dropped() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (host, mut guest) = UnixStream::pair().unwrap();
            let ch = test_guest_chan(host);

            // Fill the socket buffer + data queue up to HARD so `pump_write`
            // is stalled mid-write on a large frame.
            let chunk = vec![0x33u8; 32 << 10];
            let step = std::time::Duration::from_millis(2);
            let stall = std::time::Duration::from_millis(20);
            for _ in 0..(GUEST_QUEUE_HARD_FRAMES + 64) {
                if ch
                    .queue
                    .enqueue_data_with_timeout(MachineMsg::Data(chunk.clone()), step, stall)
                    .await
                    != EnqueueOutcome::Enqueued
                {
                    break;
                }
            }

            // A storm of 64 resizes must coalesce into the latest dimensions
            // and never block or fill the dedicated signal queue.
            let short = std::time::Duration::from_millis(20);
            for i in 1u16..=64 {
                ch.set_resize(24 + i, 80 + i);
            }
            assert!(
                ch.enqueue_signal(libc::SIGINT, short).await,
                "resizes must not fill or block signal delivery"
            );

            // Filling all remaining signal slots then sending one more while
            // still stalled must return `false` instead of silently dropping.
            for _ in 1..GUEST_SIGNAL_QUEUE {
                assert!(ch.enqueue_signal(libc::SIGTERM, short).await);
            }
            assert!(
                !ch.enqueue_signal(libc::SIGHUP, short).await,
                "full signal queue must report failure rather than silently discard"
            );

            // Once the guest resumes reading, drain the in-flight data frames
            // and verify all queued signals arrive before the single coalesced
            // latest resize (88x144).
            let mut got_sigint = false;
            let mut got_resizes = Vec::new();
            let mut sig_count = 0usize;
            ch.close_graceful(std::time::Duration::from_secs(2));
            while let Some(msg) = read_frame(&mut guest).await.unwrap() {
                match msg {
                    MachineMsg::Signal { signal } => {
                        assert!(
                            got_resizes.is_empty(),
                            "signals must be prioritized ahead of coalesced resize"
                        );
                        if signal == libc::SIGINT {
                            got_sigint = true;
                        }
                        sig_count += 1;
                    }
                    MachineMsg::Resize { rows, cols } => {
                        got_resizes.push((rows, cols));
                    }
                    MachineMsg::Data(_) => {}
                    other => panic!("unexpected frame: {other:?}"),
                }
            }
            assert!(got_sigint, "SIGINT must be delivered");
            assert_eq!(sig_count, GUEST_SIGNAL_QUEUE);
            assert_eq!(got_resizes, vec![(24 + 64, 80 + 64)]);
        });
    }

    #[test]
    fn stalled_guest_channel_does_not_block_multiplexed_channels_or_close() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // Channel 1: guest never reads.
            let (host1, mut guest1) = UnixStream::pair().unwrap();
            let stalled = test_guest_chan(host1);

            // Channel 2: healthy multiplexed guest reading concurrently.
            let (host2, mut guest2) = UnixStream::pair().unwrap();
            let healthy = test_guest_chan(host2);

            // Pump frames into channel 1 until its bounded queue times out.
            let chunk = vec![0x42u8; 32 << 10];
            let step = std::time::Duration::from_millis(5);
            let stall = std::time::Duration::from_millis(40);
            let mut overflowed = false;
            for _ in 0..(GUEST_QUEUE_HARD_FRAMES + 64) {
                if stalled
                    .queue
                    .enqueue_data_with_timeout(MachineMsg::Data(chunk.clone()), step, stall)
                    .await
                    == EnqueueOutcome::Stalled
                {
                    overflowed = true;
                    break;
                }
            }
            assert!(overflowed, "bounded queue must detect stalled guest");

            // Channel 2 must still accept and deliver data immediately while
            // channel 1 is completely stalled.
            let payload = b"healthy multiplexed channel".to_vec();
            assert_eq!(
                healthy
                    .queue
                    .enqueue_data_paced(MachineMsg::Data(payload.clone()))
                    .await,
                EnqueueOutcome::Enqueued
            );
            assert_eq!(
                read_frame(&mut guest2).await.unwrap(),
                Some(MachineMsg::Data(payload))
            );

            // Aborting the stalled channel releases both reader & writer so
            // draining `guest1` sees EOF instead of hanging forever.
            stalled.abort_now();
            tokio::task::yield_now().await;
            let mut buf = vec![0u8; 64 << 10];
            loop {
                let n = guest1.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
            }

            healthy.abort_now();
        });
    }

    #[test]
    fn close_graceful_flushes_queued_data_and_eof_and_aborts_stalled() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // Case 1: client sends Data + mark_eof then immediately closes.
            // Guest must still receive all queued frames and DataEnd before EOF.
            let (host, mut guest) = UnixStream::pair().unwrap();
            let ch = test_guest_chan(host);
            assert_eq!(
                ch.queue
                    .enqueue_data_paced(MachineMsg::Data(b"first".to_vec()))
                    .await,
                EnqueueOutcome::Enqueued
            );
            assert_eq!(
                ch.queue
                    .enqueue_data_paced(MachineMsg::Data(b"second".to_vec()))
                    .await,
                EnqueueOutcome::Enqueued
            );
            ch.mark_eof();
            ch.close_graceful(CLOSE_FLUSH_GRACE);

            assert_eq!(
                read_frame(&mut guest).await.unwrap(),
                Some(MachineMsg::Data(b"first".to_vec()))
            );
            assert_eq!(
                read_frame(&mut guest).await.unwrap(),
                Some(MachineMsg::Data(b"second".to_vec()))
            );
            assert_eq!(
                read_frame(&mut guest).await.unwrap(),
                Some(MachineMsg::DataEnd)
            );
            assert_eq!(read_frame(&mut guest).await.unwrap(), None);

            // Case 2: stalled guest stops reading; close_graceful aborts the
            // writer once the grace period expires so draining sees EOF.
            let (host, mut guest) = UnixStream::pair().unwrap();
            let ch = test_guest_chan(host);
            let chunk = vec![0x55u8; 32 << 10];
            let step = std::time::Duration::from_millis(5);
            let stall = std::time::Duration::from_millis(40);
            for _ in 0..(GUEST_QUEUE_HARD_FRAMES + 64) {
                if ch
                    .queue
                    .enqueue_data_with_timeout(MachineMsg::Data(chunk.clone()), step, stall)
                    .await
                    != EnqueueOutcome::Enqueued
                {
                    break;
                }
            }
            ch.close_graceful(std::time::Duration::from_millis(30));
            tokio::time::sleep(std::time::Duration::from_millis(60)).await;
            let mut buf = vec![0u8; 64 << 10];
            loop {
                let n = guest.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
            }
        });
    }

    #[test]
    fn connect_direct_tcpip_times_out_when_guest_stalls() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let home = std::env::temp_dir().join(format!("kat-ssh-conn-to-{}", std::process::id()));
        let _ = fs::remove_dir_all(&home);
        fs::create_dir_all(home.join("run")).unwrap();
        let sock = crate::machines::socket_path(&home);

        rt.block_on(async {
            let listener = tokio::net::UnixListener::bind(&sock).unwrap();
            let _server = tokio::spawn(async move {
                // Accept and never answer `Connect`.
                if let Ok((_conn, _)) = listener.accept().await {
                    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                }
            });

            let t = std::time::Instant::now();
            let err =
                connect_direct_tcpip(&home, "dev", 8080, std::time::Duration::from_millis(80))
                    .await
                    .unwrap_err();
            assert!(
                t.elapsed() < std::time::Duration::from_secs(1),
                "timed out too slowly: {:?}",
                t.elapsed()
            );
            assert!(format!("{err:#}").contains("timed out"), "{err:#}");
        });

        let _ = fs::remove_dir_all(&home);
    }

    #[test]
    fn guest_write_queue_enforces_soft_hard_and_stall_bounds() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let q = GuestWriteQueue::default();
            q.mark_pump_started();
            // Fill soft frame limit immediately with tiny frames (0 ms wait).
            let t = std::time::Instant::now();
            for i in 0..GUEST_QUEUE_SOFT_FRAMES {
                assert_eq!(
                    q.enqueue_data_with_timeout(
                        MachineMsg::Data(vec![i as u8; 4]),
                        std::time::Duration::from_millis(5),
                        std::time::Duration::from_millis(80),
                    )
                    .await,
                    EnqueueOutcome::Enqueued
                );
            }
            assert!(t.elapsed() < std::time::Duration::from_millis(500));

            // Subsequent frame waits step_wait and spills into headroom while
            // under stall_timeout, and mark_eof never fails even when queued.
            assert_eq!(
                q.enqueue_data_with_timeout(
                    MachineMsg::Data(vec![0xaa; 4]),
                    std::time::Duration::from_millis(5),
                    std::time::Duration::from_millis(250),
                )
                .await,
                EnqueueOutcome::Enqueued
            );
            tokio::time::sleep(std::time::Duration::from_millis(270)).await;
            assert_eq!(
                q.enqueue_data_with_timeout(
                    MachineMsg::Data(vec![0xbb; 4]),
                    std::time::Duration::from_millis(5),
                    std::time::Duration::from_millis(250),
                )
                .await,
                EnqueueOutcome::Stalled
            );

            // mark_eof succeeds and drains all frames before QueuePop::DataEnd.
            q.mark_eof();
            let mut drained = 0usize;
            loop {
                match q.try_pop_for_write(false) {
                    QueuePop::Frame(_) => drained += 1,
                    QueuePop::DataEnd => break,
                    other => panic!("unexpected pop: {}", matches!(other, QueuePop::Empty)),
                }
            }
            assert_eq!(drained, GUEST_QUEUE_SOFT_FRAMES + 1);
            assert!(matches!(q.try_pop_for_write(true), QueuePop::ClosedNoEof));
        });
    }

    struct TestClientHandler;

    impl russh::client::Handler for TestClientHandler {
        type Error = russh::Error;

        async fn check_server_key(
            &mut self,
            _server_public_key: &russh::keys::PublicKeyOrCertificate,
        ) -> Result<bool, Self::Error> {
            Ok(true)
        }
    }

    fn test_host_key() -> PrivateKey {
        static KEY: std::sync::OnceLock<PrivateKey> = std::sync::OnceLock::new();
        KEY.get_or_init(|| {
            let dir = std::env::temp_dir().join(format!("kat-ssh-testkey-{}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            let key_path = dir.join("host_ed25519");
            let out = Command::new("/usr/bin/ssh-keygen")
                .args(["-q", "-t", "ed25519", "-N", "", "-C", "test", "-f"])
                .arg(&key_path)
                .stdin(Stdio::null())
                .output()
                .unwrap();
            assert!(out.status.success(), "ssh-keygen failed");
            let pem = fs::read_to_string(&key_path).unwrap();
            let _ = fs::remove_dir_all(&dir);
            PrivateKey::from_openssh(&pem).unwrap()
        })
        .clone()
    }

    fn default_test_server_config() -> Arc<russh::server::Config> {
        Arc::new(russh::server::Config {
            methods: MethodSet::from(&[MethodKind::None][..]),
            auth_rejection_time: std::time::Duration::ZERO,
            auth_rejection_time_initial: Some(std::time::Duration::ZERO),
            inactivity_timeout: None,
            keys: vec![test_host_key()],
            nodelay: true,
            ..Default::default()
        })
    }

    struct TestSshEnv {
        home: PathBuf,
        listener: tokio::net::UnixListener,
    }

    impl TestSshEnv {
        fn new() -> Self {
            let n = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
            let home = std::env::temp_dir().join(format!("kat-ssh-e2e-{}-{n}", std::process::id()));
            let _ = fs::remove_dir_all(&home);
            fs::create_dir_all(home.join("run")).unwrap();
            let sock = crate::machines::socket_path(&home);
            let listener = tokio::net::UnixListener::bind(&sock).unwrap();
            Self { home, listener }
        }
    }

    impl Drop for TestSshEnv {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.home);
        }
    }

    async fn accept_machine_hello(conn: &mut UnixStream) {
        assert_eq!(
            read_frame(conn).await.unwrap(),
            Some(MachineMsg::Hello {
                version: machine::PROTOCOL_VERSION,
                capabilities: 0,
            })
        );
        write_frame(
            conn,
            &MachineMsg::HelloAck {
                version: machine::PROTOCOL_VERSION,
                capabilities: 0,
            },
        )
        .await
        .unwrap();
    }

    async fn connect_test_ssh(
        home: &Path,
        srv_cfg: Arc<russh::server::Config>,
    ) -> (
        russh::client::Handle<TestClientHandler>,
        Weak<Mutex<HashMap<ChannelId, Chan>>>,
        JoinHandle<Result<(), russh::Error>>,
    ) {
        let (srv_stream, cli_stream) = tokio::io::duplex(256 * 1024);
        let chans = Arc::new(Mutex::new(HashMap::new()));
        let chans_weak = Arc::downgrade(&chans);
        let handler = Handler {
            home: home.to_path_buf(),
            machine: String::new(),
            user: String::new(),
            chans,
        };
        let cli_cfg = Arc::new(russh::client::Config {
            inactivity_timeout: None,
            nodelay: true,
            ..Default::default()
        });
        let (srv_res, cli_res) = tokio::join!(
            russh::server::run_stream(srv_cfg, srv_stream, handler),
            russh::client::connect_stream(cli_cfg, cli_stream, TestClientHandler),
        );
        let running = srv_res.unwrap();
        let mut client = cli_res.unwrap();
        let auth = client.authenticate_none("default").await.unwrap();
        assert!(auth.success());
        let srv_join = tokio::spawn(running);
        (client, chans_weak, srv_join)
    }

    async fn wait_chans_empty(chans: &Weak<Mutex<HashMap<ChannelId, Chan>>>) {
        for _ in 0..300 {
            match chans.upgrade() {
                Some(m) if m.lock().unwrap().is_empty() => return,
                None => return,
                Some(_) => tokio::time::sleep(std::time::Duration::from_millis(10)).await,
            }
        }
        if let Some(m) = chans.upgrade() {
            assert!(
                m.lock().unwrap().is_empty(),
                "channels leaked in Handler.chans: {}",
                m.lock().unwrap().len()
            );
        }
    }

    #[test]
    fn e2e_probe_4b_fast_stream_does_not_drop_or_stall() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            for srv_cfg in [default_test_server_config(), proxy_config(test_host_key())] {
                let env = TestSshEnv::new();
                let (client, chans, _srv) = connect_test_ssh(&env.home, srv_cfg).await;

                let guest = tokio::spawn(async move {
                    let (mut conn, _) = env.listener.accept().await.unwrap();
                    accept_machine_hello(&mut conn).await;
                    let req = read_frame(&mut conn).await.unwrap().unwrap();
                    assert!(matches!(req, MachineMsg::Exec(_)));
                    let mut total = 0usize;
                    while let Some(msg) = read_frame(&mut conn).await.unwrap() {
                        match msg {
                            MachineMsg::Data(d) => {
                                total += d.len();
                                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                            }
                            MachineMsg::DataEnd => break,
                            other => panic!("unexpected guest msg: {other:?}"),
                        }
                    }
                    write_frame(&mut conn, &MachineMsg::Exit { code: 0 })
                        .await
                        .unwrap();
                    total
                });

                let mut ch = client.channel_open_session().await.unwrap();
                ch.exec(true, "sink").await.unwrap();
                let mut writer = ch.make_writer();
                let block = vec![0xab; 4096];
                for _ in 0..600 {
                    writer.write_all(&block).await.unwrap();
                }
                writer.shutdown().await.unwrap();
                drop(writer);

                let mut got_exit = None;
                let mut got_close = false;
                while let Some(msg) =
                    tokio::time::timeout(std::time::Duration::from_secs(10), ch.wait())
                        .await
                        .unwrap()
                {
                    match msg {
                        russh::ChannelMsg::ExitStatus { exit_status } => {
                            got_exit = Some(exit_status)
                        }
                        russh::ChannelMsg::Close => {
                            got_close = true;
                            break;
                        }
                        _ => {}
                    }
                }
                assert_eq!(got_exit, Some(0));
                assert!(got_close);
                assert_eq!(guest.await.unwrap(), 600 * 4096);
                wait_chans_empty(&chans).await;
                let _ = client
                    .disconnect(russh::Disconnect::ByApplication, "", "en")
                    .await;
            }
        });
    }

    #[test]
    fn e2e_sustained_slow_guest_above_hard_bytes_delivers_all() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let env = TestSshEnv::new();
            let (client, chans, _srv) =
                connect_test_ssh(&env.home, proxy_config(test_host_key())).await;

            let guest = tokio::spawn(async move {
                let (mut conn, _) = env.listener.accept().await.unwrap();
                accept_machine_hello(&mut conn).await;
                assert!(matches!(
                    read_frame(&mut conn).await.unwrap(),
                    Some(MachineMsg::Exec(_))
                ));
                let mut total = 0usize;
                while let Some(msg) = read_frame(&mut conn).await.unwrap() {
                    match msg {
                        MachineMsg::Data(d) => {
                            total += d.len();
                            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        }
                        MachineMsg::DataEnd => break,
                        other => panic!("unexpected guest msg: {other:?}"),
                    }
                }
                write_frame(&mut conn, &MachineMsg::Exit { code: 0 })
                    .await
                    .unwrap();
                total
            });

            let mut ch = client.channel_open_session().await.unwrap();
            ch.exec(true, "slow-sink").await.unwrap();
            let mut writer = ch.make_writer();
            let block = vec![0x5c; 32 << 10];
            for _ in 0..200 {
                writer.write_all(&block).await.unwrap();
            }
            writer.shutdown().await.unwrap();
            drop(writer);

            let mut got_exit = None;
            while let Some(msg) =
                tokio::time::timeout(std::time::Duration::from_secs(45), ch.wait())
                    .await
                    .unwrap()
            {
                match msg {
                    russh::ChannelMsg::ExitStatus { exit_status } => got_exit = Some(exit_status),
                    russh::ChannelMsg::Close => break,
                    _ => {}
                }
            }
            assert_eq!(got_exit, Some(0));
            assert_eq!(guest.await.unwrap(), 200 * (32 << 10));
            wait_chans_empty(&chans).await;
            let _ = client
                .disconnect(russh::Disconnect::ByApplication, "", "en")
                .await;
        });
    }

    #[test]
    fn e2e_idle_then_burst_does_not_false_stall() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let env = TestSshEnv::new();
            let (client, chans, _srv) =
                connect_test_ssh(&env.home, proxy_config(test_host_key())).await;

            let guest = tokio::spawn(async move {
                let (mut conn, _) = env.listener.accept().await.unwrap();
                accept_machine_hello(&mut conn).await;
                assert!(matches!(
                    read_frame(&mut conn).await.unwrap(),
                    Some(MachineMsg::Exec(_))
                ));
                let mut total = 0usize;
                while let Some(msg) = read_frame(&mut conn).await.unwrap() {
                    match msg {
                        MachineMsg::Data(d) => {
                            total += d.len();
                            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                        }
                        MachineMsg::DataEnd => break,
                        other => panic!("unexpected guest msg: {other:?}"),
                    }
                }
                write_frame(&mut conn, &MachineMsg::Exit { code: 0 })
                    .await
                    .unwrap();
                total
            });

            let mut ch = client.channel_open_session().await.unwrap();
            ch.exec(true, "idle-burst").await.unwrap();
            let mut writer = ch.make_writer();
            writer.write_all(b"warmup").await.unwrap();
            writer.flush().await.unwrap();

            // Stay idle past GUEST_STALL_TIMEOUT before bursting > SOFT.
            tokio::time::sleep(GUEST_STALL_TIMEOUT + std::time::Duration::from_millis(150)).await;

            let block = vec![0x7e; 8192];
            for _ in 0..300 {
                writer.write_all(&block).await.unwrap();
            }
            writer.shutdown().await.unwrap();
            drop(writer);

            let mut got_exit = None;
            while let Some(msg) =
                tokio::time::timeout(std::time::Duration::from_secs(10), ch.wait())
                    .await
                    .unwrap()
            {
                match msg {
                    russh::ChannelMsg::ExitStatus { exit_status } => got_exit = Some(exit_status),
                    russh::ChannelMsg::Close => break,
                    _ => {}
                }
            }
            assert_eq!(got_exit, Some(0));
            assert_eq!(guest.await.unwrap(), 6 + 300 * 8192);
            wait_chans_empty(&chans).await;
            let _ = client
                .disconnect(russh::Disconnect::ByApplication, "", "en")
                .await;
        });
    }

    #[test]
    fn e2e_multiplexed_stalled_channel_does_not_block_healthy_channel() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let env = TestSshEnv::new();
            let (client, chans, _srv) =
                connect_test_ssh(&env.home, proxy_config(test_host_key())).await;

            let guest_srv = tokio::spawn(async move {
                // First connection: stalled channel (reads Exec, then never reads again).
                let (mut stalled_conn, _) = env.listener.accept().await.unwrap();
                accept_machine_hello(&mut stalled_conn).await;
                let req1 = read_frame(&mut stalled_conn).await.unwrap().unwrap();
                assert!(matches!(req1, MachineMsg::Exec(_)));

                // Second connection: responsive echo channel.
                let (mut healthy_conn, _) = env.listener.accept().await.unwrap();
                accept_machine_hello(&mut healthy_conn).await;
                let req2 = read_frame(&mut healthy_conn).await.unwrap().unwrap();
                assert!(matches!(req2, MachineMsg::Exec(_)));

                let echo_task = tokio::spawn(async move {
                    while let Some(msg) = read_frame(&mut healthy_conn).await.unwrap() {
                        match msg {
                            MachineMsg::Data(d) => {
                                write_frame(&mut healthy_conn, &MachineMsg::Stdout(d))
                                    .await
                                    .unwrap();
                            }
                            MachineMsg::DataEnd => break,
                            other => panic!("unexpected healthy msg: {other:?}"),
                        }
                    }
                    write_frame(&mut healthy_conn, &MachineMsg::Exit { code: 0 })
                        .await
                        .unwrap();
                });

                // Keep stalled_conn alive without reading until test finishes.
                echo_task.await.unwrap();
                stalled_conn
            });

            let mut stalled_ch = client.channel_open_session().await.unwrap();
            stalled_ch.exec(true, "stalled").await.unwrap();

            let mut healthy_ch = client.channel_open_session().await.unwrap();
            healthy_ch.exec(true, "echo").await.unwrap();

            // Blast stalled_ch past SOFT_BYTES, then continue feeding it every
            // 25 ms so the server keeps hitting the 20 ms pacing path until
            // GUEST_STALL_TIMEOUT triggers close_stalled, without saturating
            // the client-side russh event_buffer ahead of healthy_ch.
            let stalled_writer = stalled_ch.make_writer();
            let blaster = tokio::spawn(async move {
                let mut w = stalled_writer;
                let block = vec![0x99; 32 << 10];
                for i in 0..512 {
                    if w.write_all(&block).await.is_err() {
                        break;
                    }
                    if i >= 33 {
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    }
                }
            });

            // Meanwhile run 10 RPC round-trips across the 2s stall window;
            // each must complete well under GUEST_STALL_TIMEOUT (2s) even
            // under heavy CI scheduler contention.
            let mut max_rtt = std::time::Duration::ZERO;
            let mut healthy_writer = healthy_ch.make_writer();
            for i in 0..10u8 {
                tokio::time::sleep(std::time::Duration::from_millis(220)).await;
                let t = std::time::Instant::now();
                let ping = [b'p', b'0' + i];
                healthy_writer.write_all(&ping).await.unwrap();
                healthy_writer.flush().await.unwrap();
                loop {
                    match tokio::time::timeout(std::time::Duration::from_secs(1), healthy_ch.wait())
                        .await
                        .unwrap()
                    {
                        Some(russh::ChannelMsg::Data { data }) => {
                            assert_eq!(&data[..], &ping);
                            break;
                        }
                        Some(
                            russh::ChannelMsg::Success | russh::ChannelMsg::WindowAdjusted { .. },
                        ) => {}
                        Some(other) => panic!("unexpected healthy msg: {other:?}"),
                        None => panic!("healthy channel closed early"),
                    }
                }
                let rtt = t.elapsed();
                if rtt > max_rtt {
                    max_rtt = rtt;
                }
                assert!(
                    rtt < std::time::Duration::from_millis(500),
                    "healthy channel blocked by stalled channel: rtt={rtt:?} (max={max_rtt:?})"
                );
            }

            // Stalled channel must close via close_stalled with notice.
            let mut stalled_notice = Vec::new();
            let mut stalled_closed = false;
            while let Some(msg) =
                tokio::time::timeout(std::time::Duration::from_secs(5), stalled_ch.wait())
                    .await
                    .unwrap()
            {
                match msg {
                    russh::ChannelMsg::ExtendedData { data, ext: 1 } => {
                        stalled_notice.extend_from_slice(&data);
                    }
                    russh::ChannelMsg::Close => {
                        stalled_closed = true;
                        break;
                    }
                    _ => {}
                }
            }
            assert!(stalled_closed);
            assert!(
                String::from_utf8_lossy(&stalled_notice).contains("guest stopped reading"),
                "notice={}",
                String::from_utf8_lossy(&stalled_notice)
            );
            blaster.abort();
            let _ = blaster.await;

            // Healthy channel finishes normally.
            healthy_writer.shutdown().await.unwrap();
            drop(healthy_writer);
            let mut healthy_exit = None;
            while let Some(msg) =
                tokio::time::timeout(std::time::Duration::from_secs(5), healthy_ch.wait())
                    .await
                    .unwrap()
            {
                match msg {
                    russh::ChannelMsg::ExitStatus { exit_status } => {
                        healthy_exit = Some(exit_status)
                    }
                    russh::ChannelMsg::Close => break,
                    _ => {}
                }
            }
            assert_eq!(healthy_exit, Some(0));
            let _stalled_conn = guest_srv.await.unwrap();
            wait_chans_empty(&chans).await;
            let _ = client
                .disconnect(russh::Disconnect::ByApplication, "", "en")
                .await;
        });
    }

    #[test]
    fn e2e_full_queue_channel_eof_delivers_all_frames_and_data_end() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let env = TestSshEnv::new();
            let (client, chans, _srv) =
                connect_test_ssh(&env.home, proxy_config(test_host_key())).await;

            let guest = tokio::spawn(async move {
                let (mut conn, _) = env.listener.accept().await.unwrap();
                accept_machine_hello(&mut conn).await;
                assert!(matches!(
                    read_frame(&mut conn).await.unwrap(),
                    Some(MachineMsg::Exec(_))
                ));
                // Pause briefly so small frames fill >= SOFT_FRAMES before draining.
                tokio::time::sleep(std::time::Duration::from_millis(60)).await;
                let mut total_bytes = 0usize;
                let mut got_end = false;
                while let Some(msg) = read_frame(&mut conn).await.unwrap() {
                    match msg {
                        MachineMsg::Data(d) => total_bytes += d.len(),
                        MachineMsg::DataEnd => {
                            got_end = true;
                            break;
                        }
                        other => panic!("unexpected guest msg: {other:?}"),
                    }
                }
                write_frame(&mut conn, &MachineMsg::Exit { code: 0 })
                    .await
                    .unwrap();
                (total_bytes, got_end)
            });

            let mut ch = client.channel_open_session().await.unwrap();
            ch.exec(true, "small-frames").await.unwrap();
            for i in 0..300u16 {
                ch.data(&i.to_le_bytes()[..]).await.unwrap();
            }
            ch.eof().await.unwrap();

            let mut got_exit = None;
            while let Some(msg) = tokio::time::timeout(std::time::Duration::from_secs(5), ch.wait())
                .await
                .unwrap()
            {
                match msg {
                    russh::ChannelMsg::ExitStatus { exit_status } => got_exit = Some(exit_status),
                    russh::ChannelMsg::Close => break,
                    _ => {}
                }
            }
            assert_eq!(got_exit, Some(0));
            assert_eq!(guest.await.unwrap(), (300 * 2, true));
            wait_chans_empty(&chans).await;
            let _ = client
                .disconnect(russh::Disconnect::ByApplication, "", "en")
                .await;
        });
    }

    #[test]
    fn e2e_half_close_case_a_client_eof_then_guest_data_end() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // Test both direct-tcpip and session channels when client sends EOF
            // first and guest subsequently responds + sends MachineMsg::DataEnd.
            for is_session in [false, true] {
                let env = TestSshEnv::new();
                let (client, chans, _srv) =
                    connect_test_ssh(&env.home, proxy_config(test_host_key())).await;

                let guest = tokio::spawn(async move {
                    let (mut conn, _) = env.listener.accept().await.unwrap();
                    accept_machine_hello(&mut conn).await;
                    let req = read_frame(&mut conn).await.unwrap().unwrap();
                    if is_session {
                        assert!(matches!(req, MachineMsg::Exec(_)));
                    } else {
                        assert!(matches!(req, MachineMsg::Connect { port: 8080, .. }));
                        write_frame(&mut conn, &MachineMsg::Done).await.unwrap();
                    }
                    let mut received = Vec::new();
                    while let Some(msg) = read_frame(&mut conn).await.unwrap() {
                        match msg {
                            MachineMsg::Data(d) => received.extend_from_slice(&d),
                            MachineMsg::DataEnd => break,
                            other => panic!("unexpected guest msg: {other:?}"),
                        }
                    }
                    write_frame(&mut conn, &MachineMsg::Data(b"world".to_vec()))
                        .await
                        .unwrap();
                    write_frame(&mut conn, &MachineMsg::DataEnd).await.unwrap();
                    assert_eq!(read_frame(&mut conn).await.unwrap(), None);
                    received
                });

                let mut ch = if is_session {
                    let ch = client.channel_open_session().await.unwrap();
                    ch.exec(true, "half-close").await.unwrap();
                    ch
                } else {
                    client
                        .channel_open_direct_tcpip("localhost", 8080, "127.0.0.1", 12345)
                        .await
                        .unwrap()
                };
                ch.data(&b"hello"[..]).await.unwrap();
                ch.eof().await.unwrap();

                let mut got = Vec::new();
                let mut got_eof = false;
                let mut got_close = false;
                while let Some(msg) =
                    tokio::time::timeout(std::time::Duration::from_secs(5), ch.wait())
                        .await
                        .unwrap()
                {
                    match msg {
                        russh::ChannelMsg::Data { data } => got.extend_from_slice(&data),
                        russh::ChannelMsg::Eof => got_eof = true,
                        russh::ChannelMsg::Close => {
                            got_close = true;
                            break;
                        }
                        _ => {}
                    }
                }
                assert_eq!(got, b"world");
                assert!(got_eof);
                assert!(got_close);
                assert_eq!(guest.await.unwrap(), b"hello");
                wait_chans_empty(&chans).await;
                let _ = client
                    .disconnect(russh::Disconnect::ByApplication, "", "en")
                    .await;
            }
        });
    }

    #[test]
    fn e2e_half_close_case_b_guest_data_end_then_client_upload_and_eof() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let env = TestSshEnv::new();
            let (client, chans, _srv) =
                connect_test_ssh(&env.home, proxy_config(test_host_key())).await;

            let guest = tokio::spawn(async move {
                let (mut conn, _) = env.listener.accept().await.unwrap();
                accept_machine_hello(&mut conn).await;
                assert!(matches!(
                    read_frame(&mut conn).await.unwrap(),
                    Some(MachineMsg::Connect { port: 9000, .. })
                ));
                write_frame(&mut conn, &MachineMsg::Done).await.unwrap();
                write_frame(&mut conn, &MachineMsg::Data(b"banner".to_vec()))
                    .await
                    .unwrap();
                write_frame(&mut conn, &MachineMsg::DataEnd).await.unwrap();

                let mut uploaded = Vec::new();
                let mut got_end = false;
                while let Some(msg) = read_frame(&mut conn).await.unwrap() {
                    match msg {
                        MachineMsg::Data(d) => uploaded.extend_from_slice(&d),
                        MachineMsg::DataEnd => {
                            got_end = true;
                            break;
                        }
                        other => panic!("unexpected guest msg: {other:?}"),
                    }
                }
                assert!(got_end);
                assert_eq!(read_frame(&mut conn).await.unwrap(), None);
                uploaded
            });

            let mut ch = client
                .channel_open_direct_tcpip("localhost", 9000, "127.0.0.1", 22222)
                .await
                .unwrap();

            let mut banner = Vec::new();
            let mut got_eof = false;
            while let Some(msg) = tokio::time::timeout(std::time::Duration::from_secs(5), ch.wait())
                .await
                .unwrap()
            {
                match msg {
                    russh::ChannelMsg::Data { data } => banner.extend_from_slice(&data),
                    russh::ChannelMsg::Eof => {
                        got_eof = true;
                        break;
                    }
                    other => panic!("unexpected msg before upload: {other:?}"),
                }
            }
            assert_eq!(banner, b"banner");
            assert!(got_eof);

            ch.data(&b"upload-1"[..]).await.unwrap();
            ch.data(&b"upload-2"[..]).await.unwrap();
            ch.eof().await.unwrap();

            let mut got_close = false;
            while let Some(msg) = tokio::time::timeout(std::time::Duration::from_secs(5), ch.wait())
                .await
                .unwrap()
            {
                if matches!(msg, russh::ChannelMsg::Close) {
                    got_close = true;
                    break;
                }
            }
            assert!(got_close);
            assert_eq!(guest.await.unwrap(), b"upload-1upload-2");
            wait_chans_empty(&chans).await;
            let _ = client
                .disconnect(russh::Disconnect::ByApplication, "", "en")
                .await;
        });
    }

    #[test]
    fn e2e_half_close_case_c_client_eof_keeps_signals_and_resizes_alive_without_sighup() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let env = TestSshEnv::new();
            let (client, chans, _srv) =
                connect_test_ssh(&env.home, proxy_config(test_host_key())).await;

            let (open_checked_tx, open_checked_rx) = oneshot::channel::<()>();
            let guest = tokio::spawn(async move {
                let (mut conn, _) = env.listener.accept().await.unwrap();
                accept_machine_hello(&mut conn).await;
                assert!(matches!(
                    read_frame(&mut conn).await.unwrap(),
                    Some(MachineMsg::Exec(_))
                ));
                assert_eq!(
                    read_frame(&mut conn).await.unwrap(),
                    Some(MachineMsg::Data(b"in".to_vec()))
                );
                assert_eq!(
                    read_frame(&mut conn).await.unwrap(),
                    Some(MachineMsg::DataEnd)
                );

                // Confirm host does NOT shut down the Unix stream (which would
                // trigger SIGHUP in kat-init/exec.rs:207) after DataEnd.
                assert!(
                    tokio::time::timeout(
                        std::time::Duration::from_millis(120),
                        read_frame(&mut conn)
                    )
                    .await
                    .is_err(),
                    "guest Unix stream must remain open across channel_eof"
                );
                let _ = open_checked_tx.send(());

                let mut got_sigint = false;
                let mut got_resize = false;
                while !(got_sigint && got_resize) {
                    match tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        read_frame(&mut conn),
                    )
                    .await
                    .unwrap()
                    .unwrap()
                    {
                        Some(MachineMsg::Signal { signal }) => {
                            assert_eq!(signal, libc::SIGINT);
                            got_sigint = true;
                        }
                        Some(MachineMsg::Resize { rows, cols }) => {
                            assert_eq!((rows, cols), (40, 120));
                            got_resize = true;
                        }
                        other => panic!("unexpected post-eof frame: {other:?}"),
                    }
                }
                write_frame(&mut conn, &MachineMsg::Exit { code: 130 })
                    .await
                    .unwrap();
            });

            let mut ch = client.channel_open_session().await.unwrap();
            ch.exec(true, "long-cmd").await.unwrap();
            ch.data(&b"in"[..]).await.unwrap();
            ch.eof().await.unwrap();

            open_checked_rx.await.unwrap();
            ch.signal(Sig::INT).await.unwrap();
            ch.window_change(120, 40, 0, 0).await.unwrap();

            let mut got_exit = None;
            let mut got_eof = false;
            let mut got_close = false;
            while let Some(msg) = tokio::time::timeout(std::time::Duration::from_secs(5), ch.wait())
                .await
                .unwrap()
            {
                match msg {
                    russh::ChannelMsg::ExitStatus { exit_status } => got_exit = Some(exit_status),
                    russh::ChannelMsg::Eof => got_eof = true,
                    russh::ChannelMsg::Close => {
                        got_close = true;
                        break;
                    }
                    _ => {}
                }
            }
            assert_eq!(got_exit, Some(130));
            assert!(got_eof);
            assert!(got_close);
            guest.await.unwrap();
            wait_chans_empty(&chans).await;
            let _ = client
                .disconnect(russh::Disconnect::ByApplication, "", "en")
                .await;
        });
    }

    #[test]
    fn e2e_half_close_case_d_channel_close_and_abrupt_disconnect_cleanup() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // D1: channel_close with and without channel_eof while guest is silent.
            for send_eof in [true, false] {
                let env = TestSshEnv::new();
                let (client, chans, _srv) =
                    connect_test_ssh(&env.home, proxy_config(test_host_key())).await;

                let guest = tokio::spawn(async move {
                    let (mut conn, _) = env.listener.accept().await.unwrap();
                    accept_machine_hello(&mut conn).await;
                    assert!(matches!(
                        read_frame(&mut conn).await.unwrap(),
                        Some(MachineMsg::Exec(_))
                    ));
                    let mut frames = Vec::new();
                    while let Some(msg) = tokio::time::timeout(
                        std::time::Duration::from_secs(2),
                        read_frame(&mut conn),
                    )
                    .await
                    .unwrap()
                    .unwrap()
                    {
                        frames.push(msg);
                    }
                    frames
                });

                let ch = client.channel_open_session().await.unwrap();
                ch.exec(true, "silent").await.unwrap();
                ch.data(&b"x"[..]).await.unwrap();
                if send_eof {
                    ch.eof().await.unwrap();
                }
                ch.close().await.unwrap();

                let frames = guest.await.unwrap();
                if send_eof {
                    assert_eq!(
                        frames,
                        vec![MachineMsg::Data(b"x".to_vec()), MachineMsg::DataEnd]
                    );
                } else {
                    assert_eq!(frames, vec![MachineMsg::Data(b"x".to_vec())]);
                }
                wait_chans_empty(&chans).await;
                let _ = client
                    .disconnect(russh::Disconnect::ByApplication, "", "en")
                    .await;
            }

            // D2: abrupt client transport drop without channel_close breaks Arc
            // cycle and terminates silent guest pump_read promptly.
            let env = TestSshEnv::new();
            let (srv_stream, cli_stream) = tokio::io::duplex(64 * 1024);
            let chans = Arc::new(Mutex::new(HashMap::new()));
            let chans_weak = Arc::downgrade(&chans);
            let handler = Handler {
                home: env.home.clone(),
                machine: String::new(),
                user: String::new(),
                chans,
            };
            let cli_cfg = Arc::new(russh::client::Config {
                inactivity_timeout: None,
                nodelay: true,
                ..Default::default()
            });
            let (srv_res, cli_res) = tokio::join!(
                russh::server::run_stream(proxy_config(test_host_key()), srv_stream, handler),
                russh::client::connect_stream(cli_cfg, cli_stream, TestClientHandler),
            );
            let srv_join = tokio::spawn(srv_res.unwrap());
            let mut client = cli_res.unwrap();
            assert!(client.authenticate_none("default").await.unwrap().success());

            let guest = tokio::spawn(async move {
                let (mut conn, _) = env.listener.accept().await.unwrap();
                accept_machine_hello(&mut conn).await;
                assert!(matches!(
                    read_frame(&mut conn).await.unwrap(),
                    Some(MachineMsg::Exec(_))
                ));
                // Guest stays silent; abrupt client drop must close conn cleanly.
                tokio::time::timeout(std::time::Duration::from_secs(2), read_frame(&mut conn))
                    .await
                    .unwrap()
                    .unwrap()
            });

            let ch = client.channel_open_session().await.unwrap();
            ch.exec(true, "silent-drop").await.unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;

            // Drop client handle & transport abruptly without channel_close.
            drop(ch);
            drop(client);

            assert_eq!(guest.await.unwrap(), None);
            let _ = tokio::time::timeout(std::time::Duration::from_secs(2), srv_join)
                .await
                .unwrap();
            wait_chans_empty(&chans_weak).await;
        });
    }

    #[test]
    fn write_frame_rejects_oversized_frame_before_writing() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut out = Vec::new();
            let err = write_frame(&mut out, &MachineMsg::Data(vec![0u8; kat_proto::MAX_FRAME]))
                .await
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert!(out.is_empty());
        });
    }

    #[test]
    fn connect_guest_rejects_bad_version_error_and_eof_with_outdated_hint() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let env = TestSshEnv::new();
            let home = env.home.clone();
            let srv = tokio::spawn(async move {
                // 1. Version mismatch in HelloAck.
                let (mut c1, _) = env.listener.accept().await.unwrap();
                assert!(matches!(
                    read_frame(&mut c1).await.unwrap(),
                    Some(MachineMsg::Hello { .. })
                ));
                write_frame(
                    &mut c1,
                    &MachineMsg::HelloAck {
                        version: machine::PROTOCOL_VERSION + 1,
                        capabilities: 0,
                    },
                )
                .await
                .unwrap();

                // 2. MachineMsg::Error reply.
                let (mut c2, _) = env.listener.accept().await.unwrap();
                assert!(matches!(
                    read_frame(&mut c2).await.unwrap(),
                    Some(MachineMsg::Hello { .. })
                ));
                write_frame(&mut c2, &MachineMsg::Error("boom".into()))
                    .await
                    .unwrap();

                // 3. Immediate drop upon accept.
                let (c3, _) = env.listener.accept().await.unwrap();
                drop(c3);

                // 4. EOF after reading Hello.
                let (mut c4, _) = env.listener.accept().await.unwrap();
                assert!(matches!(
                    read_frame(&mut c4).await.unwrap(),
                    Some(MachineMsg::Hello { .. })
                ));
                drop(c4);

                env
            });

            let err1 = connect_guest(&home).await.unwrap_err();
            assert!(
                format!("{err1:#}").contains("unsupported guest machine protocol"),
                "{err1:#}"
            );

            let err2 = connect_guest(&home).await.unwrap_err();
            assert!(format!("{err2:#}").contains("boom"), "{err2:#}");

            let err3 = connect_guest(&home).await.unwrap_err();
            assert!(format!("{err3:#}").contains("outdated"), "{err3:#}");

            let err4 = connect_guest(&home).await.unwrap_err();
            assert!(format!("{err4:#}").contains("outdated"), "{err4:#}");

            let env = srv.await.unwrap();
            drop(env);
        });
    }
}
