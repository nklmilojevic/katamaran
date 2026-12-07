use std::collections::HashMap;
use std::ffi::{CString, OsStr, OsString};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStringExt;
#[cfg(test)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, LazyLock, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};

const MOUNT_TIMEOUT: Duration = Duration::from_secs(20);

pub const SERVER: &str = "Katamaran";
const ADDRESS: &str = "127.0.0.1";

pub fn source() -> String {
    format!("{SERVER}:/")
}

pub fn options(port: u16) -> String {
    format!(
        "vers=3,proto=tcp,port={port},mountport={port},soft,intr,timeo=10,retrans=3,\
         deadtimeout=30,locallocks,nfc,actimeo=1,rsize=1048576,wsize=1048576,readahead=16,\
         dsize=65536,noatime"
    )
}

// EXTERNAL: The XDR mount arguments of the Mac's NFS client: `<nfs/nfs.h>`, and
// `assemble_mount_args` in Apple's `mount_nfs.c`.
const NFS_ARGSVERSION_XDR: u32 = 88;
const NFS_XDRARGS_VERSION_0: u32 = 0;
const NFS_MATTR_FLAGS: u32 = 0;
const NFS_MATTR_NFS_VERSION: u32 = 1;
const NFS_MATTR_READ_SIZE: u32 = 3;
const NFS_MATTR_WRITE_SIZE: u32 = 4;
const NFS_MATTR_READDIR_SIZE: u32 = 5;
const NFS_MATTR_READAHEAD: u32 = 6;
const NFS_MATTR_ATTRCACHE_REG_MIN: u32 = 7;
const NFS_MATTR_ATTRCACHE_REG_MAX: u32 = 8;
const NFS_MATTR_ATTRCACHE_DIR_MIN: u32 = 9;
const NFS_MATTR_ATTRCACHE_DIR_MAX: u32 = 10;
const NFS_MATTR_LOCK_MODE: u32 = 11;
const NFS_MATTR_SOCKET_TYPE: u32 = 14;
const NFS_MATTR_NFS_PORT: u32 = 15;
const NFS_MATTR_MOUNT_PORT: u32 = 16;
const NFS_MATTR_REQUEST_TIMEOUT: u32 = 17;
const NFS_MATTR_SOFT_RETRY_COUNT: u32 = 18;
const NFS_MATTR_DEAD_TIMEOUT: u32 = 19;
const NFS_MATTR_FS_LOCATIONS: u32 = 21;
const NFS_MATTR_MNTFLAGS: u32 = 22;
const NFS_MATTR_MNTFROM: u32 = 23;
const NFS_MATTR_ATTRCACHE_ROOTDIR_MIN: u32 = 33;
const NFS_MATTR_ATTRCACHE_ROOTDIR_MAX: u32 = 34;
const NFS_MFLAG_SOFT: u32 = 0;
const NFS_MFLAG_INTR: u32 = 1;
const NFS_MFLAG_NFC: u32 = 14;
const NFS_LOCK_MODE_LOCAL: u32 = 2;

const MNT_FLAGS: libc::c_int = libc::MNT_NOATIME | libc::MNT_NODEV | libc::MNT_NOSUID;

#[derive(Default)]
struct Xdr(Vec<u8>);

impl Xdr {
    fn u32(&mut self, v: u32) {
        self.0.extend_from_slice(&v.to_be_bytes());
    }
    fn time(&mut self, secs: u32) {
        self.u32(secs);
        self.u32(0);
    }
    fn string(&mut self, s: &str) {
        self.u32(s.len() as u32);
        self.0.extend_from_slice(s.as_bytes());
        self.0.resize(self.0.len().next_multiple_of(4), 0);
    }
    fn bitmap(&mut self, words: &[u32]) {
        self.u32(words.len() as u32);
        for &w in words {
            self.u32(w);
        }
    }
    fn patch(&mut self, at: usize, v: u32) {
        self.0[at..at + 4].copy_from_slice(&v.to_be_bytes());
    }
}

fn bits<const N: usize>(set: &[u32]) -> [u32; N] {
    let mut b = [0; N];
    for &i in set {
        b[(i / 32) as usize] |= 1 << (i % 32);
    }
    b
}

// EXTERNAL: The XDR arguments `mount(2)` takes for our NFS mount: what `mount_nfs`
// builds from [`options`], but with the server named [`SERVER`] at
// 127.0.0.1 and [`source`] as the mount's source. Attributes follow the
// order of their bits, as the kernel reads them.
pub fn mount_args(port: u16) -> Vec<u8> {
    let attrs = [
        NFS_MATTR_FLAGS,
        NFS_MATTR_NFS_VERSION,
        NFS_MATTR_READ_SIZE,
        NFS_MATTR_WRITE_SIZE,
        NFS_MATTR_READDIR_SIZE,
        NFS_MATTR_READAHEAD,
        NFS_MATTR_ATTRCACHE_REG_MIN,
        NFS_MATTR_ATTRCACHE_REG_MAX,
        NFS_MATTR_ATTRCACHE_DIR_MIN,
        NFS_MATTR_ATTRCACHE_DIR_MAX,
        NFS_MATTR_LOCK_MODE,
        NFS_MATTR_SOCKET_TYPE,
        NFS_MATTR_NFS_PORT,
        NFS_MATTR_MOUNT_PORT,
        NFS_MATTR_REQUEST_TIMEOUT,
        NFS_MATTR_SOFT_RETRY_COUNT,
        NFS_MATTR_DEAD_TIMEOUT,
        NFS_MATTR_FS_LOCATIONS,
        NFS_MATTR_MNTFLAGS,
        NFS_MATTR_MNTFROM,
        NFS_MATTR_ATTRCACHE_ROOTDIR_MIN,
        NFS_MATTR_ATTRCACHE_ROOTDIR_MAX,
    ];
    const NFS_VERS: u32 = 3;
    const RSIZE: u32 = 1 << 20;
    const WSIZE: u32 = 1 << 20;
    const READDIR_SIZE: u32 = 64 << 10;
    const READAHEAD: u32 = 16;
    const ATTRCACHE_SECS: u32 = 1;
    const ATTRCACHE_COUNT: usize = 4;
    const REQUEST_TIMEOUT_SECS: u32 = 1;
    const SOFT_RETRY_COUNT: u32 = 3;
    const DEAD_TIMEOUT_SECS: u32 = 30;
    const FS_LOCATIONS_COUNT: u32 = 1;
    const FS_SERVERS_COUNT: u32 = 1;
    const FS_ADDRESSES_COUNT: u32 = 1;
    const FS_ROOT_PATH_COMPONENTS: u32 = 0;
    const FS_MOUNT_PATH_COMPONENTS: u32 = 0;
    const FS_LOCATIONS_MAIN_PATH_COMPONENTS: u32 = 0;
    const ROOTDIR_ATTRCACHE_SECS: u32 = 1;

    let flags = bits::<1>(&[NFS_MFLAG_SOFT, NFS_MFLAG_INTR, NFS_MFLAG_NFC]);
    let mut x = Xdr::default();
    x.u32(NFS_ARGSVERSION_XDR);
    let args_len = x.0.len();
    x.u32(0);
    x.u32(NFS_XDRARGS_VERSION_0);
    x.bitmap(&bits::<2>(&attrs));
    let attrs_len = x.0.len();
    x.u32(0);
    x.bitmap(&flags);
    x.bitmap(&flags);
    x.u32(NFS_VERS);
    x.u32(RSIZE);
    x.u32(WSIZE);
    x.u32(READDIR_SIZE);
    x.u32(READAHEAD);
    for _ in 0..ATTRCACHE_COUNT {
        x.time(ATTRCACHE_SECS);
    }
    x.u32(NFS_LOCK_MODE_LOCAL);
    x.string("tcp");
    x.u32(port.into());
    x.u32(port.into());
    x.time(REQUEST_TIMEOUT_SECS);
    x.u32(SOFT_RETRY_COUNT);
    x.time(DEAD_TIMEOUT_SECS);
    x.u32(FS_LOCATIONS_COUNT);
    x.u32(FS_SERVERS_COUNT);
    x.string(SERVER);
    x.u32(FS_ADDRESSES_COUNT);
    x.string(ADDRESS);
    x.u32(FS_ROOT_PATH_COMPONENTS);
    x.u32(FS_MOUNT_PATH_COMPONENTS);
    x.u32(FS_LOCATIONS_MAIN_PATH_COMPONENTS);
    x.u32(MNT_FLAGS as u32);
    x.string(&source());
    x.time(ROOTDIR_ATTRCACHE_SECS);
    x.time(ROOTDIR_ATTRCACHE_SECS);
    let end = x.0.len();
    x.patch(args_len, (end - args_len + 4) as u32);
    x.patch(attrs_len, (end - attrs_len - 4) as u32);
    x.0
}

pub fn port_file(run_dir: &Path) -> anyhow::Result<PathBuf> {
    let dir = run_dir.join("nfs");
    crate::ensure_private_dir(&dir)?;
    Ok(dir.join("nfs.port"))
}

fn read_port(port_file: &Path) -> anyhow::Result<u16> {
    let s = std::fs::read_to_string(port_file)
        .with_context(|| format!("read {}", port_file.display()))?;
    s.trim()
        .parse()
        .with_context(|| format!("bad port in {}", port_file.display()))
}

fn valid_abs_path(p: &Path) -> bool {
    crate::config::validate_mount_path(p).is_ok()
}

fn mount_point_from(
    explicit: Option<&Path>,
    env_mount: Option<&OsStr>,
    env_home_set: bool,
    home: Option<&OsStr>,
) -> Option<PathBuf> {
    if let Some(p) = explicit {
        return valid_abs_path(p).then(|| p.to_path_buf());
    }
    if let Some(p) = env_mount {
        let p = Path::new(p);
        return valid_abs_path(p).then(|| p.to_path_buf());
    }
    if env_home_set {
        return None;
    }
    home.map(Path::new)
        .filter(|h| valid_abs_path(h))
        .map(|h| h.join("Katamaran"))
}

pub fn mount_point(explicit: Option<&Path>) -> Option<PathBuf> {
    let env_mount = std::env::var_os("KATAMARAN_MOUNT");
    let env_home_set = std::env::var_os("KATAMARAN_HOME").is_some();
    let home = std::env::var_os("HOME");
    mount_point_from(
        explicit,
        env_mount.as_deref(),
        env_home_set,
        home.as_deref(),
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mounted {
    pub fstype: String,
    pub from: String,
}

impl Mounted {
    pub fn is_ours(&self, port_file: &Path) -> bool {
        let old = port_file.with_file_name("nfs.sock");
        self.fstype == "nfs"
            && (self.from == source()
                || self.from == format!("{ADDRESS}:/")
                || self.from == format!("<{}>:/", old.display()))
    }
}

pub fn mounts() -> Vec<(String, Mounted)> {
    fn text(c: &[libc::c_char]) -> String {
        let b: Vec<u8> = c
            .iter()
            .take_while(|&&x| x != 0)
            .map(|&x| x as u8)
            .collect();
        String::from_utf8_lossy(&b).into_owned()
    }
    for _ in 0..4 {
        let n = unsafe { libc::getfsstat(std::ptr::null_mut(), 0, libc::MNT_NOWAIT) };
        if n < 0 {
            return Vec::new();
        }
        let cap = n as usize + 8;
        let mut buf: Vec<libc::statfs> = vec![unsafe { std::mem::zeroed() }; cap];
        let size = (cap * std::mem::size_of::<libc::statfs>()) as libc::c_int;
        let got = unsafe { libc::getfsstat(buf.as_mut_ptr(), size, libc::MNT_NOWAIT) };
        if got < 0 {
            return Vec::new();
        }
        if (got as usize) < cap {
            buf.truncate(got as usize);
            return buf
                .iter()
                .map(|s| {
                    let m = Mounted {
                        fstype: text(&s.f_fstypename),
                        from: text(&s.f_mntfromname),
                    };
                    (text(&s.f_mntonname), m)
                })
                .collect();
        }
    }
    Vec::new()
}

// EXTERNAL: The kernel lists a mount point by its real path; resolve the parent
// only, never the mount point itself.
fn table_path(dir: &Path) -> PathBuf {
    match (
        dir.parent().and_then(|p| p.canonicalize().ok()),
        dir.file_name(),
    ) {
        (Some(p), Some(n)) => p.join(n),
        _ => dir.to_path_buf(),
    }
}

pub fn mounted_at(dir: &Path) -> Option<Mounted> {
    let want = table_path(dir);
    let want = want.to_string_lossy();
    let want = want.trim_end_matches('/');
    mounts()
        .into_iter()
        .find(|(on, _)| on.trim_end_matches('/').eq_ignore_ascii_case(want))
        .map(|(_, m)| m)
}

fn ensure_abs_dir(dir: &Path) -> anyhow::Result<()> {
    crate::config::validate_mount_path(dir)
}

pub fn recover(dir: &Path, port_file: &Path) -> anyhow::Result<bool> {
    ensure_abs_dir(dir)?;
    match mounted_at(dir) {
        None => Ok(false),
        Some(m) if m.is_ours(port_file) => {
            unmount_now(dir, true)?;
            Ok(true)
        }
        Some(m) => bail!(
            "{} already has {} mounted on it ({}), leaving it alone",
            dir.display(),
            m.from,
            m.fstype
        ),
    }
}

static IN_FLIGHT: LazyLock<Mutex<HashMap<String, Arc<InFlightMount>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

static FAILED_CLEANUPS: LazyLock<Mutex<HashMap<String, String>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

const LATE_UNMOUNT_ATTEMPTS: usize = 5;
const LATE_UNMOUNT_DELAY: Duration = Duration::from_millis(200);

fn record_failed_cleanup(key: &str, err: String) {
    FAILED_CLEANUPS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(key.to_string(), err);
}

fn clear_failed_cleanup(key: &str) {
    FAILED_CLEANUPS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(key);
}

fn failed_cleanup_error(key: &str) -> Option<String> {
    FAILED_CLEANUPS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(key)
        .cloned()
}

fn cleanup_late_mount<U>(unmount: &U, attempts: usize, delay: Duration) -> anyhow::Result<()>
where
    U: Fn() -> anyhow::Result<()>,
{
    let mut last_err = None;
    for attempt in 0..attempts.max(1) {
        match unmount() {
            Ok(()) => return Ok(()),
            Err(e) => {
                last_err = Some(e);
                if attempt + 1 < attempts && !delay.is_zero() {
                    std::thread::sleep(delay);
                }
            }
        }
    }
    Err(last_err.expect("at least one unmount attempt"))
}

type ShutdownCleanupFn = Box<dyn FnOnce() -> anyhow::Result<bool> + Send>;

struct InFlightState {
    done: bool,
    late_cleanup_failed: bool,
    shutdown_cleanup: Option<ShutdownCleanupFn>,
}

struct InFlightMount {
    state: Mutex<InFlightState>,
    cv: Condvar,
}

impl InFlightMount {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(InFlightState {
                done: false,
                late_cleanup_failed: false,
                shutdown_cleanup: None,
            }),
            cv: Condvar::new(),
        })
    }

    fn set_late_cleanup_failed(&self, failed: bool) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.late_cleanup_failed = failed;
    }

    fn register_shutdown_cleanup<U>(&self, cb: U) -> Result<(), U>
    where
        U: FnOnce() -> anyhow::Result<bool> + Send + 'static,
    {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.done {
            return Err(cb);
        }
        st.shutdown_cleanup = Some(Box::new(cb));
        Ok(())
    }

    fn wait(
        &self,
        cancel: &AtomicBool,
        deadline: Instant,
        timeout: Duration,
    ) -> Result<(), MountSyscallErr> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        while !st.done {
            if cancel.load(Ordering::Acquire) {
                return Err(MountSyscallErr::Cancelled);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(MountSyscallErr::TimedOut(anyhow::anyhow!(
                    "previous mount(2) still in flight after {}s",
                    timeout.as_secs()
                )));
            }
            let (guard, _) = self
                .cv
                .wait_timeout(st, left.min(Duration::from_millis(50)))
                .unwrap_or_else(|e| e.into_inner());
            st = guard;
        }
        Ok(())
    }
}

struct MountSlotGuard {
    key: String,
    slot: Arc<InFlightMount>,
}

impl Drop for MountSlotGuard {
    fn drop(&mut self) {
        loop {
            let pending = {
                let mut st = self.slot.state.lock().unwrap_or_else(|e| e.into_inner());
                st.shutdown_cleanup
                    .take()
                    .map(|cb| (cb, st.late_cleanup_failed))
            };
            if let Some((cb, late_failed)) = pending {
                if late_failed {
                    match cb() {
                        Ok(_) => {
                            clear_failed_cleanup(&self.key);
                            self.slot.set_late_cleanup_failed(false);
                        }
                        Err(e) => {
                            let msg = format!("{e:#}");
                            eprintln!(
                                "katamaran: deferred shutdown NFS cleanup failed for {}: {msg}",
                                self.key
                            );
                            record_failed_cleanup(&self.key, msg);
                        }
                    }
                }
                continue;
            }
            let mut map = IN_FLIGHT.lock().unwrap_or_else(|e| e.into_inner());
            let mut st = self.slot.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.shutdown_cleanup.is_some() {
                continue;
            }
            if map
                .get(&self.key)
                .is_some_and(|cur| Arc::ptr_eq(cur, &self.slot))
            {
                map.remove(&self.key);
            }
            st.done = true;
            self.slot.cv.notify_all();
            break;
        }
    }
}

fn stable_mount_path(dir: &Path) -> PathBuf {
    let abs = std::path::absolute(dir).unwrap_or_else(|_| dir.to_path_buf());
    let Some(name) = abs.file_name().map(std::ffi::OsStr::to_os_string) else {
        return abs;
    };
    let mut tail = vec![name];
    let mut cur = match abs.parent() {
        Some(p) => p.to_path_buf(),
        None => return abs,
    };
    loop {
        if let Ok(canon) = cur.canonicalize() {
            let mut out = canon;
            for part in tail.into_iter().rev() {
                out.push(part);
            }
            return out;
        }
        match cur.file_name() {
            Some(n) => {
                tail.push(n.to_os_string());
                if !cur.pop() {
                    return abs;
                }
            }
            None => return abs,
        }
    }
}

fn mount_slot_key(dir: &Path) -> String {
    stable_mount_path(dir)
        .to_string_lossy()
        .trim_end_matches('/')
        .to_ascii_lowercase()
}

fn acquire_mount_slot(
    dir: &Path,
    cancel: &AtomicBool,
    deadline: Instant,
    timeout: Duration,
) -> Result<Arc<MountSlotGuard>, MountSyscallErr> {
    let key = mount_slot_key(dir);
    loop {
        if cancel.load(Ordering::Acquire) {
            return Err(MountSyscallErr::Cancelled);
        }
        let existing = {
            let mut map = IN_FLIGHT.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(prev) = map.get(&key) {
                Some(prev.clone())
            } else {
                let slot = InFlightMount::new();
                map.insert(key.clone(), slot.clone());
                return Ok(Arc::new(MountSlotGuard { key, slot }));
            }
        };
        if let Some(prev) = existing {
            prev.wait(cancel, deadline, timeout)?;
        }
    }
}

fn our_mount_paths(port_file: &Path) -> Vec<String> {
    mounts()
        .into_iter()
        .filter(|(_, m)| m.is_ours(port_file))
        .map(|(on, _)| on)
        .collect()
}

fn unmount_exact(path: &Path, force: bool) -> anyhow::Result<()> {
    let p = CString::new(path.as_os_str().as_encoded_bytes())
        .with_context(|| format!("invalid unmount path {}", path.display()))?;
    let flags = if force { libc::MNT_FORCE } else { 0 };
    if unsafe { libc::unmount(p.as_ptr(), flags) } != 0 {
        let e = std::io::Error::last_os_error();
        bail!("unmount {}: {e}", path.display());
    }
    Ok(())
}

pub fn mount_cancellable(
    dir: &Path,
    port_file: &Path,
    cancel: &AtomicBool,
) -> anyhow::Result<Duration> {
    ensure_abs_dir(dir)?;
    let t = Instant::now();
    let deadline = t + MOUNT_TIMEOUT;
    if cancel.load(Ordering::Acquire) {
        bail!("mount cancelled");
    }
    let slot = match acquire_mount_slot(dir, cancel, deadline, MOUNT_TIMEOUT) {
        Ok(s) => s,
        Err(MountSyscallErr::TimedOut(e) | MountSyscallErr::CleanupFailed(e)) => return Err(e),
        Err(MountSyscallErr::Cancelled) => bail!("mount cancelled"),
        Err(MountSyscallErr::Os(e)) => return Err(e),
    };
    recover(dir, port_file)?;
    check_folder(dir)?;
    std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
    let mut on_path = verify_mount_target(dir)?;
    let port = read_port(port_file)?;
    if cancel.load(Ordering::Acquire) {
        bail!("mount cancelled");
    }
    let before_ours = our_mount_paths(port_file);
    match mount_syscall(&on_path, port_file, port, cancel, slot.clone(), deadline) {
        Ok(()) => {}
        Err(MountSyscallErr::Os(e)) => {
            eprintln!(
                "katamaran: mount(2) of {} failed, trying mount_nfs: {e:#}",
                dir.display()
            );
            on_path = mount_nfs(dir, port_file, port, cancel, slot.clone())?;
        }
        Err(MountSyscallErr::CleanupFailed(e) | MountSyscallErr::TimedOut(e)) => return Err(e),
        Err(MountSyscallErr::Cancelled) => bail!("mount cancelled"),
    }
    verify_mounted_or_cleanup(dir, &on_path, port_file, &before_ours)?;
    Ok(t.elapsed())
}

fn verify_mounted_or_cleanup(
    dir: &Path,
    on_path: &Path,
    port_file: &Path,
    before_ours: &[String],
) -> anyhow::Result<()> {
    verify_mounted_or_cleanup_with(
        dir,
        on_path,
        port_file,
        before_ours,
        mounted_at,
        mounts,
        unmount_exact,
    )
}

fn verify_mounted_or_cleanup_with<FA, FM, FU>(
    dir: &Path,
    on_path: &Path,
    port_file: &Path,
    before_ours: &[String],
    mounted_at_fn: FA,
    mounts_fn: FM,
    unmount_fn: FU,
) -> anyhow::Result<()>
where
    FA: Fn(&Path) -> Option<Mounted>,
    FM: Fn() -> Vec<(String, Mounted)>,
    FU: Fn(&Path, bool) -> anyhow::Result<()>,
{
    let on_path_ok = mounted_at_fn(on_path).is_some_and(|m| m.is_ours(port_file));
    let dir_ok = mounted_at_fn(dir).is_some_and(|m| m.is_ours(port_file));
    if !on_path_ok || !dir_ok {
        let mut cleanup_errs = Vec::new();
        let mut attempted_on_path = false;
        if mounted_at_fn(on_path).is_some_and(|m| m.is_ours(port_file)) {
            attempted_on_path = true;
            if let Err(e) = unmount_fn(on_path, true) {
                cleanup_errs.push(format!("{e:#}"));
            }
        }
        let on_path_s = on_path.to_string_lossy();
        let on_path_trimmed = on_path_s.trim_end_matches('/');
        for (on, m) in mounts_fn() {
            if m.is_ours(port_file)
                && !(attempted_on_path
                    && on
                        .trim_end_matches('/')
                        .eq_ignore_ascii_case(on_path_trimmed))
                && !before_ours.iter().any(|b| {
                    b.trim_end_matches('/')
                        .eq_ignore_ascii_case(on.trim_end_matches('/'))
                })
                && let Err(e) = unmount_fn(Path::new(&on), true)
            {
                cleanup_errs.push(format!("{e:#}"));
            }
        }
        if cleanup_errs.is_empty() {
            bail!(
                "mounted but {} (resolved {}) is not ours",
                dir.display(),
                on_path.display()
            );
        } else {
            bail!(
                "mounted but {} (resolved {}) is not ours (cleanup errors: {})",
                dir.display(),
                on_path.display(),
                cleanup_errs.join("; ")
            );
        }
    }
    Ok(())
}

#[derive(Debug)]
enum MountSyscallErr {
    Os(anyhow::Error),
    TimedOut(anyhow::Error),
    Cancelled,
    CleanupFailed(anyhow::Error),
}

enum MountOutcome {
    Pending,
    Abandoned,
    Finished(std::io::Result<()>),
}

fn mount_syscall(
    on_path: &Path,
    port_file: &Path,
    port: u16,
    cancel: &AtomicBool,
    slot: Arc<MountSlotGuard>,
    deadline: Instant,
) -> Result<(), MountSyscallErr> {
    let on = CString::new(on_path.as_os_str().as_encoded_bytes())
        .map_err(|e| MountSyscallErr::Os(e.into()))?;
    let args = mount_args(port);
    let port_file_owned = port_file.to_path_buf();
    let on_path_cleanup = on_path.to_path_buf();
    mount_syscall_with(
        slot,
        cancel,
        deadline,
        MOUNT_TIMEOUT,
        LATE_UNMOUNT_ATTEMPTS,
        LATE_UNMOUNT_DELAY,
        move || {
            let r = unsafe {
                libc::mount(
                    c"nfs".as_ptr(),
                    on.as_ptr(),
                    MNT_FLAGS,
                    args.as_ptr() as *mut libc::c_void,
                )
            };
            if r == 0 {
                Ok(())
            } else {
                Err(std::io::Error::last_os_error())
            }
        },
        move || unmount_force(&on_path_cleanup, &port_file_owned).map(|_| ()),
    )
}

#[allow(clippy::too_many_arguments)]
fn mount_syscall_with<M, U>(
    slot: Arc<MountSlotGuard>,
    cancel: &AtomicBool,
    deadline: Instant,
    timeout: Duration,
    cleanup_attempts: usize,
    cleanup_delay: Duration,
    mount_fn: M,
    unmount_fn: U,
) -> Result<(), MountSyscallErr>
where
    M: FnOnce() -> std::io::Result<()> + Send + 'static,
    U: Fn() -> anyhow::Result<()> + Send + Sync + 'static,
{
    mount_syscall_with_opts(
        slot,
        cancel,
        deadline,
        timeout,
        cleanup_attempts,
        cleanup_delay,
        false,
        move |_stop| mount_fn(),
        unmount_fn,
    )
}

#[allow(clippy::too_many_arguments)]
fn mount_syscall_with_opts<M, U>(
    slot: Arc<MountSlotGuard>,
    cancel: &AtomicBool,
    deadline: Instant,
    timeout: Duration,
    cleanup_attempts: usize,
    cleanup_delay: Duration,
    cleanup_on_abandoned_err: bool,
    mount_fn: M,
    unmount_fn: U,
) -> Result<(), MountSyscallErr>
where
    M: FnOnce(Arc<AtomicBool>) -> std::io::Result<()> + Send + 'static,
    U: Fn() -> anyhow::Result<()> + Send + Sync + 'static,
{
    let state = Arc::new((Mutex::new(MountOutcome::Pending), Condvar::new()));
    let state_bg = state.clone();
    let slot_bg = slot.clone();
    let unmount = Arc::new(unmount_fn);
    let unmount_bg = unmount.clone();
    let stop_bg = Arc::new(AtomicBool::new(false));
    let stop_worker = stop_bg.clone();
    std::thread::Builder::new()
        .name("nfs-mount".into())
        .spawn(move || {
            let _slot = slot_bg;
            let res = mount_fn(stop_worker);
            let succeeded = res.is_ok();
            let (lock, cv) = &*state_bg;
            let was_abandoned = {
                let mut outcome = lock.lock().unwrap_or_else(|e| e.into_inner());
                match &*outcome {
                    MountOutcome::Abandoned => true,
                    _ => {
                        *outcome = MountOutcome::Finished(res);
                        cv.notify_all();
                        false
                    }
                }
            };
            if was_abandoned {
                if succeeded || cleanup_on_abandoned_err {
                    match cleanup_late_mount(&*unmount_bg, cleanup_attempts, cleanup_delay) {
                        Ok(()) => {
                            _slot.slot.set_late_cleanup_failed(false);
                            clear_failed_cleanup(&_slot.key);
                        }
                        Err(e) => {
                            let msg = format!("{e:#}");
                            eprintln!(
                                "katamaran: failed to unmount abandoned NFS mount {}: {msg}",
                                _slot.key
                            );
                            record_failed_cleanup(&_slot.key, msg);
                            _slot.slot.set_late_cleanup_failed(true);
                        }
                    }
                } else {
                    _slot.slot.set_late_cleanup_failed(false);
                    clear_failed_cleanup(&_slot.key);
                }
            }
        })
        .map_err(|e| MountSyscallErr::Os(e.into()))?;

    let (lock, cv) = &*state;
    let mut outcome = lock.lock().unwrap_or_else(|e| e.into_inner());
    loop {
        match std::mem::replace(&mut *outcome, MountOutcome::Pending) {
            MountOutcome::Finished(Ok(())) => {
                if cancel.load(Ordering::Acquire) {
                    drop(outcome);
                    if let Err(e) = cleanup_late_mount(&*unmount, cleanup_attempts, cleanup_delay) {
                        let msg = format!("{e:#}");
                        eprintln!(
                            "katamaran: failed to unmount cancelled NFS mount {}: {msg}",
                            slot.key
                        );
                        record_failed_cleanup(&slot.key, msg);
                        slot.slot.set_late_cleanup_failed(true);
                        return Err(MountSyscallErr::CleanupFailed(
                            e.context("unmount cancelled NFS mount"),
                        ));
                    }
                    slot.slot.set_late_cleanup_failed(false);
                    clear_failed_cleanup(&slot.key);
                    return Err(MountSyscallErr::Cancelled);
                }
                return Ok(());
            }
            MountOutcome::Finished(Err(e)) => return Err(MountSyscallErr::Os(e.into())),
            MountOutcome::Abandoned => return Err(MountSyscallErr::Cancelled),
            MountOutcome::Pending => {}
        }
        if cancel.load(Ordering::Acquire) {
            stop_bg.store(true, Ordering::Release);
            *outcome = MountOutcome::Abandoned;
            return Err(MountSyscallErr::Cancelled);
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            stop_bg.store(true, Ordering::Release);
            *outcome = MountOutcome::Abandoned;
            return Err(MountSyscallErr::TimedOut(anyhow::anyhow!(
                "mount(2) did not finish in {}s",
                timeout.as_secs()
            )));
        }
        let (guard, _) = cv
            .wait_timeout(outcome, left.min(Duration::from_millis(50)))
            .unwrap_or_else(|e| e.into_inner());
        outcome = guard;
    }
}

fn mount_nfs_args(port: u16, on_path: &Path) -> Vec<OsString> {
    vec![
        OsString::from("-o"),
        OsString::from(options(port)),
        OsString::from("--"),
        OsString::from(format!("{ADDRESS}:/")),
        on_path.as_os_str().to_os_string(),
    ]
}

fn run_mount_command(
    mut cmd: Command,
    stop_bg: &AtomicBool,
    deadline: Instant,
    timeout: Duration,
) -> std::io::Result<()> {
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    let status = loop {
        if let Some(s) = child.try_wait()? {
            break s;
        }
        if stop_bg.load(Ordering::Acquire) {
            let _ = child.kill();
            let _ = child.wait();
            return Err(std::io::Error::other("mount_nfs cancelled"));
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("mount_nfs did not finish in {}s", timeout.as_secs()),
            ));
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    if !status.success() {
        let mut err = String::new();
        if let Some(mut e) = child.stderr.take() {
            std::io::Read::read_to_string(&mut e, &mut err).ok();
        }
        return Err(std::io::Error::other(format!(
            "mount_nfs failed ({status}): {}",
            err.trim()
        )));
    }
    Ok(())
}

fn mount_nfs(
    dir: &Path,
    port_file: &Path,
    port: u16,
    cancel: &AtomicBool,
    slot: Arc<MountSlotGuard>,
) -> anyhow::Result<PathBuf> {
    let on_path = verify_mount_target(dir)?;
    let args = mount_nfs_args(port, &on_path);
    let on_path_cleanup = on_path.clone();
    let port_file_owned = port_file.to_path_buf();
    let timeout = MOUNT_TIMEOUT;
    let deadline = Instant::now() + timeout;
    let res = mount_syscall_with_opts(
        slot,
        cancel,
        deadline,
        timeout,
        LATE_UNMOUNT_ATTEMPTS,
        LATE_UNMOUNT_DELAY,
        true,
        move |stop_bg| {
            let mut cmd = Command::new("/sbin/mount_nfs");
            cmd.args(&args);
            run_mount_command(cmd, &stop_bg, deadline + Duration::from_secs(1), timeout)
        },
        move || {
            if mounted_at(&on_path_cleanup).is_some_and(|m| m.is_ours(&port_file_owned)) {
                unmount_exact(&on_path_cleanup, true)
            } else {
                Ok(())
            }
        },
    );
    match res {
        Ok(()) => Ok(on_path),
        Err(
            MountSyscallErr::Os(e)
            | MountSyscallErr::TimedOut(e)
            | MountSyscallErr::CleanupFailed(e),
        ) => Err(e),
        Err(MountSyscallErr::Cancelled) => bail!("mount_nfs cancelled"),
    }
}

struct DirGuard(*mut libc::DIR);

impl Drop for DirGuard {
    fn drop(&mut self) {
        unsafe {
            libc::closedir(self.0);
        }
    }
}

fn open_dir_nofollow(dir: &Path) -> anyhow::Result<OwnedFd> {
    let c_dir = CString::new(dir.as_os_str().as_encoded_bytes())
        .with_context(|| format!("invalid directory path {}", dir.display()))?;
    let raw = unsafe {
        libc::open(
            c_dir.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if raw < 0 {
        let e = std::io::Error::last_os_error();
        bail!("open directory {}: {e}", dir.display());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

fn check_dir_empty_fd(fd: &OwnedFd, dir: &Path) -> anyhow::Result<()> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(fd.as_raw_fd(), &mut st) } != 0 {
        let e = std::io::Error::last_os_error();
        bail!("fstat {}: {e}", dir.display());
    }
    if ((st.st_mode as u32) & (libc::S_IFMT as u32)) != (libc::S_IFDIR as u32) {
        bail!("{} is not a directory", dir.display());
    }
    let uid = unsafe { libc::getuid() };
    if st.st_uid != uid {
        bail!(
            "{} belongs to uid {}, expected {uid}",
            dir.display(),
            st.st_uid
        );
    }
    let dup_fd = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
    if dup_fd < 0 {
        let e = std::io::Error::last_os_error();
        bail!("dup directory fd {}: {e}", dir.display());
    }
    let dirp = unsafe { libc::fdopendir(dup_fd) };
    if dirp.is_null() {
        let e = std::io::Error::last_os_error();
        unsafe {
            libc::close(dup_fd);
        }
        bail!("fdopendir {}: {e}", dir.display());
    }
    let guard = DirGuard(dirp);
    loop {
        unsafe { *libc::__error() = 0 };
        let ent = unsafe { libc::readdir(guard.0) };
        if ent.is_null() {
            let errno = unsafe { *libc::__error() };
            if errno != 0 {
                bail!(
                    "read directory {}: {}",
                    dir.display(),
                    std::io::Error::from_raw_os_error(errno)
                );
            }
            break;
        }
        let name_cstr = unsafe { std::ffi::CStr::from_ptr((*ent).d_name.as_ptr()) };
        let name_bytes = name_cstr.to_bytes();
        if name_bytes != b"."
            && name_bytes != b".."
            && name_bytes != b".DS_Store"
            && name_bytes != b".localized"
        {
            bail!(
                "{} is not empty ({} is in it); not mounting over it",
                dir.display(),
                name_cstr.to_string_lossy()
            );
        }
    }
    Ok(())
}

fn verify_mount_target(dir: &Path) -> anyhow::Result<PathBuf> {
    if !dir.is_absolute() || dir.file_name().is_none() {
        bail!(
            "mount target {} must be a non-root absolute path",
            dir.display()
        );
    }
    if dir
        .as_os_str()
        .as_encoded_bytes()
        .split(|&b| b == b'/')
        .any(|seg| seg == b"." || seg == b"..")
        || dir
            .components()
            .any(|c| matches!(c, Component::CurDir | Component::ParentDir))
    {
        bail!(
            "mount target {} must not contain '.' or '..'",
            dir.display()
        );
    }
    let fd = open_dir_nofollow(dir)?;
    check_dir_empty_fd(&fd, dir)?;
    let mut path_buf = vec![0u8; libc::PATH_MAX as usize];
    if unsafe {
        libc::fcntl(
            fd.as_raw_fd(),
            libc::F_GETPATH,
            path_buf.as_mut_ptr() as *mut libc::c_void,
        )
    } != 0
    {
        let e = std::io::Error::last_os_error();
        bail!("F_GETPATH {}: {e}", dir.display());
    }
    let nul = path_buf
        .iter()
        .position(|&b| b == 0)
        .unwrap_or(path_buf.len());
    let on_path = PathBuf::from(OsString::from_vec(path_buf[..nul].to_vec()));
    let expected = table_path(dir);
    let got_s = on_path.to_string_lossy();
    let exp_s = expected.to_string_lossy();
    if !got_s
        .trim_end_matches('/')
        .eq_ignore_ascii_case(exp_s.trim_end_matches('/'))
    {
        bail!(
            "mount target {} resolved to {}, expected {}",
            dir.display(),
            on_path.display(),
            expected.display()
        );
    }
    Ok(on_path)
}

fn check_folder(dir: &Path) -> anyhow::Result<()> {
    let meta = match std::fs::symlink_metadata(dir) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e).with_context(|| format!("inspect {}", dir.display())),
    };
    if meta.file_type().is_symlink() {
        bail!("{} is a symlink, refusing to mount over it", dir.display());
    }
    if !meta.is_dir() {
        bail!("{} is not a directory", dir.display());
    }
    let fd = open_dir_nofollow(dir)?;
    check_dir_empty_fd(&fd, dir)
}

pub fn unmount(dir: &Path, port_file: &Path) -> anyhow::Result<bool> {
    unmount_impl(dir, port_file, false)
}

pub fn unmount_force(dir: &Path, port_file: &Path) -> anyhow::Result<bool> {
    unmount_impl(dir, port_file, true)
}

pub fn finish_shutdown_cleanup(
    dir: &Path,
    port_file: &Path,
    wait_timeout: Duration,
) -> anyhow::Result<bool> {
    ensure_abs_dir(dir)?;
    let dir_owned = dir.to_path_buf();
    let port_file_owned = port_file.to_path_buf();
    finish_shutdown_cleanup_with(dir, wait_timeout, move || {
        unmount_force(&dir_owned, &port_file_owned)
    })
}

fn finish_shutdown_cleanup_with<U>(
    dir: &Path,
    wait_timeout: Duration,
    mut final_unmount: U,
) -> anyhow::Result<bool>
where
    U: FnOnce() -> anyhow::Result<bool> + Send + 'static,
{
    let key = mount_slot_key(dir);
    let existing = IN_FLIGHT
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&key)
        .cloned();
    let had_in_flight = existing.is_some();
    if let Some(prev) = existing {
        let no_cancel = AtomicBool::new(false);
        let deadline = Instant::now() + wait_timeout;
        if let Err(wait_err) = prev.wait(&no_cancel, deadline, wait_timeout) {
            match prev.register_shutdown_cleanup(final_unmount) {
                Ok(()) => {
                    let msg = format!(
                        "abandoned NFS mount still in flight after {}ms ({wait_err:?}); deferred cleanup armed",
                        wait_timeout.as_millis()
                    );
                    record_failed_cleanup(&key, msg.clone());
                    bail!(
                        "shutdown NFS cleanup incomplete for {}: {msg}",
                        dir.display()
                    );
                }
                Err(returned) => {
                    final_unmount = returned;
                }
            }
        }
    }
    let prior_err = failed_cleanup_error(&key);
    if !had_in_flight && prior_err.is_none() {
        return Ok(false);
    }
    match final_unmount() {
        Ok(removed) => {
            clear_failed_cleanup(&key);
            Ok(removed)
        }
        Err(e) => {
            let msg = match prior_err {
                Some(prev) => format!("{e:#} (after late-mount cleanup failure: {prev})"),
                None => format!("{e:#}"),
            };
            record_failed_cleanup(&key, msg.clone());
            bail!("final NFS cleanup failed for {}: {msg}", dir.display());
        }
    }
}

fn unmount_impl(dir: &Path, port_file: &Path, force: bool) -> anyhow::Result<bool> {
    ensure_abs_dir(dir)?;
    let key = mount_slot_key(dir);
    if !mounted_at(dir).is_some_and(|m| m.is_ours(port_file)) {
        clear_failed_cleanup(&key);
        return Ok(false);
    }
    if force || unmount_now(dir, false).is_err() {
        unmount_now(dir, true)?;
    }
    clear_failed_cleanup(&key);
    Ok(true)
}

fn unmount_now(dir: &Path, force: bool) -> anyhow::Result<()> {
    unmount_exact(&table_path(dir), force)?;
    if mounted_at(dir).is_some() {
        bail!("{} is still mounted", dir.display());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_name_the_port_for_both_programs() {
        let o = options(51234);
        assert!(o.contains("proto=tcp,port=51234,mountport=51234"));
        for want in [
            "vers=3",
            "soft",
            "intr",
            "deadtimeout=30",
            "locallocks",
            "actimeo=1",
            "noatime",
        ] {
            assert!(o.split(',').any(|x| x == want), "{want} missing from {o}");
        }
    }

    struct Reader<'a>(&'a [u8]);

    impl Reader<'_> {
        fn u32(&mut self) -> u32 {
            let (w, rest) = self.0.split_at(4);
            self.0 = rest;
            u32::from_be_bytes(w.try_into().unwrap())
        }
        fn time(&mut self) -> (u32, u32) {
            (self.u32(), self.u32())
        }
        fn string(&mut self) -> String {
            let n = self.u32() as usize;
            let (s, rest) = self.0.split_at(n.next_multiple_of(4));
            assert!(s[n..].iter().all(|&b| b == 0), "padding is zeros");
            self.0 = rest;
            String::from_utf8(s[..n].to_vec()).unwrap()
        }
        fn bitmap(&mut self) -> Vec<u32> {
            let n = self.u32();
            (0..n).map(|_| self.u32()).collect()
        }
    }

    #[test]
    fn xdr_strings_are_padded_to_words() {
        let mut x = Xdr::default();
        x.string("tcp");
        x.string("");
        x.string("abcd");
        assert_eq!(
            x.0,
            [
                0, 0, 0, 3, b't', b'c', b'p', 0, 0, 0, 0, 0, 0, 0, 0, 4, b'a', b'b', b'c', b'd'
            ]
        );
        assert_eq!(bits::<2>(&[0, 1, 31, 33]), [0x8000_0003, 0b10]);
    }

    #[test]
    fn mount_args_carry_every_option_in_bit_order() {
        let a = mount_args(51234);
        assert_eq!(a.len() % 4, 0);
        let mut r = Reader(&a);
        assert_eq!(r.u32(), NFS_ARGSVERSION_XDR);
        assert_eq!(
            r.u32() as usize,
            a.len(),
            "args length covers the whole buffer"
        );
        assert_eq!(r.u32(), NFS_XDRARGS_VERSION_0);
        let attrs = r.bitmap();
        assert_eq!(attrs.len(), 2);
        let set = |i: u32| attrs[(i / 32) as usize] & (1 << (i % 32)) != 0;
        let want = [
            0, 1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 14, 15, 16, 17, 18, 19, 21, 22, 23, 33, 34,
        ];
        for i in 0..64 {
            assert_eq!(set(i), want.contains(&i), "attribute {i}");
        }
        assert_eq!(r.u32() as usize, r.0.len(), "attrs length covers the rest");
        let flags = 1 | 1 << 1 | 1 << 14;
        assert_eq!(r.bitmap(), [flags]);
        assert_eq!(r.bitmap(), [flags]);
        assert_eq!(r.u32(), 3);
        assert_eq!(r.u32(), 1048576);
        assert_eq!(r.u32(), 1048576);
        assert_eq!(r.u32(), 65536);
        assert_eq!(r.u32(), 16);
        for _ in 0..4 {
            assert_eq!(r.time(), (1, 0));
        }
        assert_eq!(r.u32(), NFS_LOCK_MODE_LOCAL);
        assert_eq!(r.string(), "tcp");
        assert_eq!(r.u32(), 51234);
        assert_eq!(r.u32(), 51234);
        assert_eq!(r.time(), (1, 0), "timeo=10 is one second");
        assert_eq!(r.u32(), 3);
        assert_eq!(r.time(), (30, 0));
        assert_eq!(r.u32(), 1, "locations");
        assert_eq!(r.u32(), 1, "servers");
        assert_eq!(r.string(), "Katamaran");
        assert_eq!(r.u32(), 1, "addresses");
        assert_eq!(r.string(), "127.0.0.1");
        assert_eq!(r.u32(), 0, "server info");
        assert_eq!(r.u32(), 0, "path components");
        assert_eq!(r.u32(), 0, "location info");
        assert_eq!(
            r.u32() as i32,
            libc::MNT_NOATIME | libc::MNT_NODEV | libc::MNT_NOSUID
        );
        assert_eq!(r.string(), "Katamaran:/");
        assert_eq!(r.time(), (1, 0));
        assert_eq!(r.time(), (1, 0));
        assert!(r.0.is_empty());
    }

    #[test]
    fn knows_its_own_mount() {
        let port_file = Path::new("/Users/a/.katamaran/run/nfs/nfs.port");
        let m = |t: &str, f: &str| Mounted {
            fstype: t.into(),
            from: f.into(),
        };
        assert!(m("nfs", "Katamaran:/").is_ours(port_file));
        assert!(m("nfs", "127.0.0.1:/").is_ours(port_file));
        assert!(m("nfs", "</Users/a/.katamaran/run/nfs/nfs.sock>:/").is_ours(port_file));
        assert!(!m("nfs", "</Users/a/.other/run/nfs/nfs.sock>:/").is_ours(port_file));
        assert!(!m("nfs", "Other:/Other").is_ours(port_file));
        assert!(!m("nfs", "Katamaran:/x").is_ours(port_file));
        assert!(!m("apfs", "Katamaran:/").is_ours(port_file));
    }

    #[test]
    fn reads_the_mount_table() {
        assert!(mounts().iter().any(|(on, _)| on == "/"));
        assert!(mounted_at(Path::new("/")).is_some());
        let d = std::env::temp_dir().join(format!("kat-nfs-mt-{}", std::process::id()));
        assert_eq!(mounted_at(&d), None);
        assert!(!recover(&d, Path::new("/x/nfs.port")).unwrap());
        assert!(!unmount(&d, Path::new("/x/nfs.port")).unwrap());
        assert!(recover(Path::new("/"), Path::new("/x/nfs.port")).is_err());
    }

    #[test]
    fn refuses_folders_with_files_in_them() {
        let d = std::env::temp_dir().join(format!("kat-nfs-folder-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        check_folder(&d).unwrap();
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join(".DS_Store"), b"").unwrap();
        check_folder(&d).unwrap();
        std::fs::write(d.join("notes.txt"), b"").unwrap();
        assert!(check_folder(&d).is_err());
        std::fs::remove_dir_all(&d).unwrap();
        std::fs::write(&d, b"").unwrap();
        assert!(check_folder(&d).is_err());
        std::fs::remove_file(&d).unwrap();
    }

    #[test]
    fn port_file_lives_in_a_private_directory() {
        let d = std::env::temp_dir().join(format!("kat-nfs-port-{}", std::process::id()));
        let p = port_file(&d).unwrap();
        assert_eq!(p, d.join("nfs/nfs.port"));
        let mode = std::fs::metadata(d.join("nfs"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o700);
        assert!(read_port(&p).is_err());
        std::fs::write(&p, "51234\n").unwrap();
        assert_eq!(read_port(&p).unwrap(), 51234);
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn port_file_rejects_symlink_directory() {
        let d = std::env::temp_dir().join(format!("kat-nfs-sym-{}", std::process::id()));
        let target = std::env::temp_dir().join(format!("kat-nfs-sym-t-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let _ = std::fs::remove_dir_all(&target);
        std::fs::create_dir_all(&d).unwrap();
        std::fs::create_dir_all(&target).unwrap();
        std::os::unix::fs::symlink(&target, d.join("nfs")).unwrap();
        assert!(port_file(&d).is_err());
        std::fs::remove_dir_all(&d).unwrap();
        std::fs::remove_dir_all(&target).unwrap();
    }

    #[test]
    fn abandoned_mount_cleans_up_before_newer_attempt_proceeds() {
        let dir = std::env::temp_dir().join(format!("kat-nfs-inflight-{}", std::process::id()));
        let cancel = AtomicBool::new(false);
        let events = Arc::new(Mutex::new(Vec::<&'static str>::new()));

        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();

        let t1 = Duration::from_millis(50);
        let d1 = Instant::now() + t1;
        let slot1 = acquire_mount_slot(&dir, &cancel, d1, t1).unwrap();
        let ev1_m = events.clone();
        let ev1_u = events.clone();
        let res1 = mount_syscall_with(
            slot1,
            &cancel,
            d1,
            t1,
            3,
            Duration::ZERO,
            move || {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
                ev1_m.lock().unwrap().push("mount1_done");
                Ok(())
            },
            move || {
                ev1_u.lock().unwrap().push("unmount1_done");
                Ok(())
            },
        );
        assert!(matches!(res1, Err(MountSyscallErr::TimedOut(_))));
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        let dir2 = dir.clone();
        let ev2_m = events.clone();
        let ev2_u = events.clone();
        let attempt2 = std::thread::spawn(move || {
            let cancel2 = AtomicBool::new(false);
            let t2 = Duration::from_secs(5);
            let d2 = Instant::now() + t2;
            let slot2 = acquire_mount_slot(&dir2, &cancel2, d2, t2).unwrap();
            mount_syscall_with(
                slot2,
                &cancel2,
                d2,
                t2,
                3,
                Duration::ZERO,
                move || {
                    ev2_m.lock().unwrap().push("mount2_done");
                    Ok(())
                },
                move || {
                    ev2_u.lock().unwrap().push("unmount2_done");
                    Ok(())
                },
            )
            .is_ok()
        });

        std::thread::sleep(Duration::from_millis(50));
        assert!(events.lock().unwrap().is_empty());

        release_tx.send(()).unwrap();
        assert!(attempt2.join().unwrap());
        assert_eq!(
            *events.lock().unwrap(),
            vec!["mount1_done", "unmount1_done", "mount2_done"]
        );
    }

    #[test]
    fn late_mount_cleanup_retries_and_surfaces_persistent_failure() {
        use std::sync::atomic::AtomicUsize;

        let dir1 = std::env::temp_dir().join(format!("kat-nfs-retry-{}", std::process::id()));
        let cancel = AtomicBool::new(false);
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_bg = attempts.clone();

        let t = Duration::from_millis(40);
        let d = Instant::now() + t;
        let slot = acquire_mount_slot(&dir1, &cancel, d, t).unwrap();
        let res = mount_syscall_with(
            slot,
            &cancel,
            d,
            t,
            3,
            Duration::from_millis(5),
            move || {
                let _ = release_rx.recv();
                Ok(())
            },
            move || {
                let n = attempts_bg.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    bail!("busy");
                }
                Ok(())
            },
        );
        assert!(matches!(res, Err(MountSyscallErr::TimedOut(_))));
        release_tx.send(()).unwrap();

        let d2 = Instant::now() + Duration::from_secs(2);
        let slot2 = acquire_mount_slot(&dir1, &cancel, d2, Duration::from_secs(2)).unwrap();
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(failed_cleanup_error(&mount_slot_key(&dir1)), None);
        drop(slot2);

        let dir2 = std::env::temp_dir().join(format!("kat-nfs-fail-{}", std::process::id()));
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let d = Instant::now() + t;
        let slot = acquire_mount_slot(&dir2, &cancel, d, t).unwrap();
        let res = mount_syscall_with(
            slot,
            &cancel,
            d,
            t,
            2,
            Duration::from_millis(5),
            move || {
                let _ = release_rx.recv();
                Ok(())
            },
            move || bail!("device busy"),
        );
        assert!(matches!(res, Err(MountSyscallErr::TimedOut(_))));
        release_tx.send(()).unwrap();

        let err =
            finish_shutdown_cleanup_with(&dir2, Duration::from_secs(2), || bail!("still busy"))
                .unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("still busy"), "{msg}");
        assert!(msg.contains("device busy"), "{msg}");

        assert!(finish_shutdown_cleanup_with(&dir2, Duration::from_secs(2), || Ok(true)).unwrap());
        assert_eq!(failed_cleanup_error(&mount_slot_key(&dir2)), None);
    }

    #[test]
    fn shutdown_cleanup_defers_when_mount_finishes_after_wait_timeout() {
        let dir = std::env::temp_dir().join(format!("kat-nfs-defer-{}", std::process::id()));
        let cancel = AtomicBool::new(false);
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let events = Arc::new(Mutex::new(Vec::<&'static str>::new()));

        let t = Duration::from_millis(40);
        let d = Instant::now() + t;
        let slot = acquire_mount_slot(&dir, &cancel, d, t).unwrap();
        let ev_m = events.clone();
        let ev_u = events.clone();
        let res = mount_syscall_with(
            slot,
            &cancel,
            d,
            t,
            1,
            Duration::ZERO,
            move || {
                let _ = release_rx.recv();
                ev_m.lock().unwrap().push("mount_done");
                Ok(())
            },
            move || {
                ev_u.lock().unwrap().push("first_cleanup_failed");
                bail!("transient busy")
            },
        );
        assert!(matches!(res, Err(MountSyscallErr::TimedOut(_))));

        let ev_final = events.clone();
        let err = finish_shutdown_cleanup_with(&dir, Duration::from_millis(40), move || {
            ev_final.lock().unwrap().push("deferred_final_unmount");
            Ok(true)
        })
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("still in flight"), "{msg}");
        assert!(
            events.lock().unwrap().is_empty(),
            "final_unmount must not run before mount_fn finishes"
        );

        release_tx.send(()).unwrap();
        let d2 = Instant::now() + Duration::from_secs(2);
        let slot2 = acquire_mount_slot(&dir, &cancel, d2, Duration::from_secs(2)).unwrap();
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "mount_done",
                "first_cleanup_failed",
                "deferred_final_unmount"
            ]
        );
        assert_eq!(failed_cleanup_error(&mount_slot_key(&dir)), None);
        drop(slot2);
    }

    #[test]
    fn mount_slot_key_is_stable_before_and_after_parent_creation() {
        let base = std::env::temp_dir().join(format!("kat-nfs-key-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let real = base.join("real");
        let link = base.join("link");
        std::fs::create_dir_all(&real).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();

        let mount_via_link = link.join("missing/nested/Katamaran");
        let mount_via_real = real.join("missing/nested/Katamaran");
        let key_before = mount_slot_key(&mount_via_link);
        assert_eq!(key_before, mount_slot_key(&mount_via_real));

        std::fs::create_dir_all(&mount_via_link).unwrap();
        let key_after = mount_slot_key(&mount_via_link);
        assert_eq!(key_before, key_after);
        assert_eq!(key_after, mount_slot_key(&mount_via_real));

        std::fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn mount_point_rejects_relative_and_empty_paths() {
        assert_eq!(
            mount_point_from(
                Some(Path::new("rel/mount")),
                Some(OsStr::new("/abs/env")),
                false,
                Some(OsStr::new("/Users/me")),
            ),
            None
        );
        assert_eq!(
            mount_point_from(
                Some(Path::new("")),
                Some(OsStr::new("/abs/env")),
                false,
                Some(OsStr::new("/Users/me")),
            ),
            None
        );
        assert_eq!(
            mount_point_from(
                Some(Path::new("/abs/explicit")),
                None,
                true,
                Some(OsStr::new("/Users/me")),
            ),
            Some(PathBuf::from("/abs/explicit"))
        );
        assert_eq!(
            mount_point_from(
                None,
                Some(OsStr::new("relative")),
                false,
                Some(OsStr::new("/Users/me")),
            ),
            None
        );
        assert_eq!(
            mount_point_from(
                None,
                Some(OsStr::new("")),
                false,
                Some(OsStr::new("/Users/me")),
            ),
            None
        );
        assert_eq!(
            mount_point_from(
                None,
                Some(OsStr::new("/Volumes/Kat")),
                true,
                Some(OsStr::new("/Users/me")),
            ),
            Some(PathBuf::from("/Volumes/Kat"))
        );
        assert_eq!(
            mount_point_from(None, None, true, Some(OsStr::new("/Users/me"))),
            None
        );
        assert_eq!(
            mount_point_from(None, None, false, Some(OsStr::new("relhome"))),
            None
        );
        assert_eq!(
            mount_point_from(None, None, false, Some(OsStr::new(""))),
            None
        );
        assert_eq!(
            mount_point_from(None, None, false, Some(OsStr::new("/Users/me"))),
            Some(PathBuf::from("/Users/me/Katamaran"))
        );
    }

    #[test]
    fn verify_mount_target_rejects_symlink_file_relative_and_nonempty() {
        let base = std::env::temp_dir().join(format!("kat-nfs-verify-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let real_empty = base.join("Katamaran");
        let target_dir = base.join("target");
        let link_dir = base.join("link");
        let regular_file = base.join("file");
        std::fs::create_dir_all(&real_empty).unwrap();
        std::fs::create_dir_all(&target_dir).unwrap();
        std::os::unix::fs::symlink(&target_dir, &link_dir).unwrap();
        std::fs::write(&regular_file, b"x").unwrap();

        assert!(verify_mount_target(Path::new("relative/dir")).is_err());
        assert!(verify_mount_target(Path::new("/")).is_err());
        assert!(verify_mount_target(&base.join("Katamaran/.")).is_err());
        assert!(verify_mount_target(&base.join("target/../Katamaran")).is_err());
        assert!(verify_mount_target(&link_dir).is_err());
        assert!(check_folder(&link_dir).is_err());
        assert!(verify_mount_target(&regular_file).is_err());

        std::fs::write(real_empty.join(".DS_Store"), b"").unwrap();
        let on_path = verify_mount_target(&real_empty).unwrap();
        assert_eq!(on_path, table_path(&real_empty));

        let lower = base.join("katamaran");
        if lower.exists() {
            let on_lower = verify_mount_target(&lower).unwrap();
            assert!(
                on_lower
                    .to_string_lossy()
                    .eq_ignore_ascii_case(&table_path(&lower).to_string_lossy())
            );
        }

        std::fs::write(real_empty.join("data.txt"), b"x").unwrap();
        assert!(verify_mount_target(&real_empty).is_err());

        std::fs::remove_dir_all(&base).unwrap();
    }

    #[test]
    fn cancelled_mount_cleanup_failure_returns_cleanup_failed_without_os_fallback() {
        static CANCEL: AtomicBool = AtomicBool::new(false);
        CANCEL.store(false, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!("kat-nfs-cleanup-fail-{}", std::process::id()));
        let t = Duration::from_secs(2);
        let d = Instant::now() + t;
        let slot = acquire_mount_slot(&dir, &CANCEL, d, t).unwrap();
        let res = mount_syscall_with(
            slot,
            &CANCEL,
            d,
            t,
            1,
            Duration::ZERO,
            move || {
                CANCEL.store(true, Ordering::Release);
                Ok(())
            },
            move || bail!("EIO busy"),
        );
        assert!(matches!(res, Err(MountSyscallErr::CleanupFailed(_))));
        let key = mount_slot_key(&dir);
        assert!(
            failed_cleanup_error(&key).is_some_and(|m| m.contains("EIO busy")),
            "expected recorded failed cleanup"
        );
        clear_failed_cleanup(&key);
    }

    #[test]
    fn mount_nfs_args_include_end_of_options_and_slow_child_cancels_promptly() {
        let args = mount_nfs_args(20490, Path::new("/Users/me/Katamaran"));
        let strs: Vec<String> = args
            .iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert_eq!(strs[0], "-o");
        assert!(strs[1].contains("port=20490"));
        assert_eq!(strs[2], "--");
        assert_eq!(strs[3], "127.0.0.1:/");
        assert_eq!(strs[4], "/Users/me/Katamaran");

        let dir = std::env::temp_dir().join(format!("kat-nfs-slow-child-{}", std::process::id()));
        let cancel = AtomicBool::new(false);
        let cleaned = Arc::new(AtomicBool::new(false));
        let cleaned_bg = cleaned.clone();
        let timeout = Duration::from_millis(80);
        let deadline = Instant::now() + timeout;
        let slot = acquire_mount_slot(&dir, &cancel, deadline, timeout).unwrap();
        let t0 = Instant::now();
        let res = mount_syscall_with_opts(
            slot,
            &cancel,
            deadline,
            timeout,
            1,
            Duration::ZERO,
            true,
            move |stop_bg| {
                let mut cmd = Command::new("/bin/sleep");
                cmd.arg("30");
                run_mount_command(cmd, &stop_bg, deadline + Duration::from_secs(1), timeout)
            },
            move || {
                cleaned_bg.store(true, Ordering::Release);
                Ok(())
            },
        );
        assert!(matches!(res, Err(MountSyscallErr::TimedOut(_))), "{res:?}");
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "foreground returned slowly: {:?}",
            t0.elapsed()
        );
        let d2 = Instant::now() + Duration::from_secs(2);
        let slot2 = acquire_mount_slot(&dir, &cancel, d2, Duration::from_secs(2)).unwrap();
        assert!(cleaned.load(Ordering::Acquire));
        drop(slot2);

        static CANCEL_SLOW: AtomicBool = AtomicBool::new(false);
        CANCEL_SLOW.store(false, Ordering::SeqCst);
        let dir_c =
            std::env::temp_dir().join(format!("kat-nfs-slow-cancel-{}", std::process::id()));
        let cleaned_c = Arc::new(AtomicBool::new(false));
        let cleaned_c_bg = cleaned_c.clone();
        let timeout_c = Duration::from_secs(10);
        let deadline_c = Instant::now() + timeout_c;
        let slot_c = acquire_mount_slot(&dir_c, &CANCEL_SLOW, deadline_c, timeout_c).unwrap();
        let stopper = std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(50));
            CANCEL_SLOW.store(true, Ordering::Release);
        });
        let t1 = Instant::now();
        let res_c = mount_syscall_with_opts(
            slot_c,
            &CANCEL_SLOW,
            deadline_c,
            timeout_c,
            1,
            Duration::ZERO,
            true,
            move |stop_bg| {
                let mut cmd = Command::new("/bin/sleep");
                cmd.arg("30");
                run_mount_command(
                    cmd,
                    &stop_bg,
                    deadline_c + Duration::from_secs(1),
                    timeout_c,
                )
            },
            move || {
                cleaned_c_bg.store(true, Ordering::Release);
                Ok(())
            },
        );
        stopper.join().unwrap();
        assert!(
            matches!(res_c, Err(MountSyscallErr::Cancelled)),
            "{res_c:?}"
        );
        assert!(t1.elapsed() < Duration::from_secs(2));
        let d3 = Instant::now() + Duration::from_secs(2);
        let slot3 = acquire_mount_slot(&dir_c, &AtomicBool::new(false), d3, Duration::from_secs(2))
            .unwrap();
        assert!(cleaned_c.load(Ordering::Acquire));
        drop(slot3);
    }

    #[test]
    fn mount_and_unmount_reject_relative_paths() {
        let cancel = AtomicBool::new(false);
        let port_file = Path::new("/tmp/nfs.port");
        assert!(mount_cancellable(Path::new("rel/kat"), port_file, &cancel).is_err());
        assert!(recover(Path::new("rel/kat"), port_file).is_err());
        assert!(unmount(Path::new("rel/kat"), port_file).is_err());
        assert!(unmount_force(Path::new("rel/kat"), port_file).is_err());
        assert!(
            finish_shutdown_cleanup(Path::new("rel/kat"), port_file, Duration::from_millis(10))
                .is_err()
        );
    }

    #[test]
    fn post_mount_cleanup_never_unmounts_foreign_mount_on_path() {
        use std::cell::RefCell;

        let dir = Path::new("/Users/me/Katamaran");
        let on_path = Path::new("/Users/me/Katamaran");
        let port_file = Path::new("/Users/me/.katamaran/run/nfs/nfs.port");
        let foreign = Mounted {
            fstype: "smbfs".into(),
            from: "//fileserver/share".into(),
        };
        let ours = Mounted {
            fstype: "nfs".into(),
            from: source(),
        };

        let table = RefCell::new(vec![
            (on_path.display().to_string(), foreign.clone()),
            ("/Users/me/Existing".to_string(), ours.clone()),
            ("/Users/me/Redirected".to_string(), ours.clone()),
        ]);
        let unmounted = RefCell::new(Vec::<(PathBuf, bool)>::new());
        let before_ours = vec!["/Users/me/Existing".to_string()];

        let lookup = |p: &Path| -> Option<Mounted> {
            let want = p.to_string_lossy();
            let want = want.trim_end_matches('/');
            table
                .borrow()
                .iter()
                .find(|(on, _)| on.trim_end_matches('/').eq_ignore_ascii_case(want))
                .map(|(_, m)| m.clone())
        };
        let list = || table.borrow().clone();
        let do_unmount = |p: &Path, force: bool| -> anyhow::Result<()> {
            unmounted.borrow_mut().push((p.to_path_buf(), force));
            let want = p.to_string_lossy();
            let want = want.trim_end_matches('/');
            table
                .borrow_mut()
                .retain(|(on, _)| !on.trim_end_matches('/').eq_ignore_ascii_case(want));
            Ok(())
        };

        let err = verify_mounted_or_cleanup_with(
            dir,
            on_path,
            port_file,
            &before_ours,
            lookup,
            list,
            do_unmount,
        )
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("is not ours"), "{msg}");
        assert!(
            !msg.contains("cleanup errors"),
            "unexpected cleanup error when foreign mount skipped: {msg}"
        );
        assert_eq!(
            *unmounted.borrow(),
            vec![(PathBuf::from("/Users/me/Redirected"), true)]
        );
        assert_eq!(
            *table.borrow(),
            vec![
                ("/Users/me/Katamaran".to_string(), foreign),
                ("/Users/me/Existing".to_string(), ours.clone()),
            ]
        );

        let unmounted_none = RefCell::new(Vec::<(PathBuf, bool)>::new());
        let err_none = verify_mounted_or_cleanup_with(
            dir,
            on_path,
            port_file,
            &[],
            |_| None,
            Vec::new,
            |p, force| {
                unmounted_none.borrow_mut().push((p.to_path_buf(), force));
                Ok(())
            },
        )
        .unwrap_err();
        let msg_none = format!("{err_none:#}");
        assert!(msg_none.contains("is not ours"), "{msg_none}");
        assert!(
            !msg_none.contains("cleanup errors"),
            "unexpected cleanup error when nothing mounted: {msg_none}"
        );
        assert!(unmounted_none.borrow().is_empty());

        let redirected_dir = Path::new("/Users/me/SwappedLink");
        let table2 = RefCell::new(vec![(on_path.display().to_string(), ours.clone())]);
        let unmounted2 = RefCell::new(Vec::<(PathBuf, bool)>::new());
        let err2 = verify_mounted_or_cleanup_with(
            redirected_dir,
            on_path,
            port_file,
            &[],
            |p| {
                let want = p.to_string_lossy();
                let want = want.trim_end_matches('/');
                table2
                    .borrow()
                    .iter()
                    .find(|(on, _)| on.trim_end_matches('/').eq_ignore_ascii_case(want))
                    .map(|(_, m)| m.clone())
            },
            || table2.borrow().clone(),
            |p, force| {
                unmounted2.borrow_mut().push((p.to_path_buf(), force));
                let want = p.to_string_lossy();
                let want = want.trim_end_matches('/');
                table2
                    .borrow_mut()
                    .retain(|(on, _)| !on.trim_end_matches('/').eq_ignore_ascii_case(want));
                Ok(())
            },
        )
        .unwrap_err();
        assert!(format!("{err2:#}").contains("is not ours"));
        assert_eq!(*unmounted2.borrow(), vec![(on_path.to_path_buf(), true)]);
        assert!(table2.borrow().is_empty());

        let table3 = vec![(on_path.display().to_string(), ours.clone())];
        let unmounted3_attempts = RefCell::new(Vec::<PathBuf>::new());
        let err3 = verify_mounted_or_cleanup_with(
            redirected_dir,
            on_path,
            port_file,
            &[],
            |p| {
                let want = p.to_string_lossy();
                let want = want.trim_end_matches('/');
                table3
                    .iter()
                    .find(|(on, _)| on.trim_end_matches('/').eq_ignore_ascii_case(want))
                    .map(|(_, m)| m.clone())
            },
            || table3.clone(),
            |p, _force| {
                unmounted3_attempts.borrow_mut().push(p.to_path_buf());
                bail!("device busy");
            },
        )
        .unwrap_err();
        assert_eq!(*unmounted3_attempts.borrow(), vec![on_path.to_path_buf()]);
        let msg3 = format!("{err3:#}");
        assert_eq!(msg3.matches("device busy").count(), 1, "{msg3}");

        let unmounted4 = RefCell::new(Vec::<(PathBuf, bool)>::new());
        verify_mounted_or_cleanup_with(
            dir,
            on_path,
            port_file,
            &[],
            |_| Some(ours.clone()),
            Vec::new,
            |p, force| {
                unmounted4.borrow_mut().push((p.to_path_buf(), force));
                Ok(())
            },
        )
        .unwrap();
        assert!(unmounted4.borrow().is_empty());
    }
}
