mod amd64;
mod autofwd;
mod clock;
mod disk;
mod fscache;
mod fsnotify;
mod k8s;
mod machines;
mod memory;
mod net;
pub mod nfs;
mod ports;
mod reaper;
mod reclaim;
mod relay;
mod service;
mod shutdown;
mod stats;
mod sys;
mod trim;
pub mod vm_exec;

use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use kat_proto::{CONTROL_PORT, DOCKER_PORT, Hello, K8S_API_PORT, Msg, PROTOCOL_VERSION, read_msg};

use nfs::Nfsd;
use reaper::Reaper;
use service::{DockerStack, Notifier};

const HOST_CID: u32 = 2;
const DIAL_ATTEMPTS: u32 = 2000;

/// The system image (read-only EROFS) and the data disk (btrfs).
const SYSTEM_DISK: &str = "/dev/vda";
pub(crate) const DATA_DISK: &str = "/dev/vdb";
const NEW_ROOT: &str = "/mnt/root";
const DATA_ROOT_MNT: &str = "/mnt/data-root";
/// Data-disk subvolumes and where they are mounted in the system image.
/// `"katamaran"` MUST precede `"k3s"` because `/var/lib/katamaran/k3s/data`
/// is nested inside `/var/lib/katamaran`.
pub(crate) const DATA_MOUNTS: [(&str, &str); 4] = [
    ("katamaran", "/var/lib/katamaran"),
    ("docker", "/var/lib/docker"),
    ("containerd", "/var/lib/containerd"),
    ("k3s", "/var/lib/katamaran/k3s/data"),
];
static DATA_MOUNTED: AtomicBool = AtomicBool::new(false);

pub(crate) fn is_data_mounted() -> bool {
    DATA_MOUNTED.load(Ordering::Acquire)
}

struct SetupOutcome {
    system: bool,
    disk_error: Option<String>,
}

pub fn run() -> ! {
    let init_start_ns = sys::boottime_ns();
    let (system, setup_error, disk_error) = match setup() {
        Ok(outcome) => (outcome.system, None, outcome.disk_error),
        Err(e) => {
            log(&format!("setup failed: {e}"));
            (false, Some(e.to_string()), None)
        }
    };
    match serve(init_start_ns, system, setup_error, disk_error) {
        Ok(()) => log("powering off"),
        Err(e) => log(&format!("control channel failed: {e}; powering off")),
    }
    sys::power_off()
}

/// Mount the basics. With a system disk attached, also mount the system
/// image and data disk and switch into the system image. Returns whether the
/// system image is running and any nonfatal data-disk resize error.
fn setup() -> io::Result<SetupOutcome> {
    let nosuid_nodev_noexec = libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC;
    sys::mount("proc", "/proc", "proc", nosuid_nodev_noexec, None)?;
    sys::mount("sysfs", "/sys", "sysfs", nosuid_nodev_noexec, None)?;
    sys::mount(
        "devtmpfs",
        "/dev",
        "devtmpfs",
        libc::MS_NOSUID,
        Some("mode=0755"),
    )?;

    let cmdline = std::fs::read_to_string("/proc/cmdline")?;
    let system = sys::exists(SYSTEM_DISK);
    let disk_error = if system {
        mount_system(&cmdline)?
    } else {
        None
    };

    sys::mount(
        "devpts",
        "/dev/pts",
        "devpts",
        libc::MS_NOSUID | libc::MS_NOEXEC,
        Some("ptmxmode=0666,mode=0620,gid=5"),
    )?;
    sys::mount(
        "tmpfs",
        "/dev/shm",
        "tmpfs",
        libc::MS_NOSUID | libc::MS_NODEV,
        Some("mode=1777"),
    )?;
    sys::mount(
        "tmpfs",
        "/run",
        "tmpfs",
        libc::MS_NOSUID | libc::MS_NODEV,
        Some("mode=0755"),
    )?;
    sys::mount(
        "tmpfs",
        "/tmp",
        "tmpfs",
        libc::MS_NOSUID | libc::MS_NODEV,
        Some("mode=1777"),
    )?;
    sys::mount(
        "cgroup2",
        "/sys/fs/cgroup",
        "cgroup2",
        nosuid_nodev_noexec,
        Some("nsdelegate,memory_recursiveprot"),
    )?;
    sys::sethostname("katamaran")?;
    if system {
        std::fs::write("/etc/hostname", "katamaran\n")?;
        sys::link_up("lo")?;
    }
    mount_shares(&cmdline)?;
    if let Err(e) = amd64::setup(&cmdline) {
        log(&format!("amd64 programs will not run: {e}"));
    }
    Ok(SetupOutcome { system, disk_error })
}

/// Mount the virtio-fs shares the host lists as `kat.share=tag:path[:options]`.
fn mount_shares(cmdline: &str) -> io::Result<()> {
    for (tag, path, opts) in parse_shares(cmdline) {
        sys::mount(tag, path, "virtiofs", libc::MS_NODEV, opts)?;
    }
    Ok(())
}

fn parse_shares(cmdline: &str) -> Vec<(&str, &str, Option<&str>)> {
    cmdline
        .split_whitespace()
        .filter_map(|arg| arg.strip_prefix("kat.share="))
        .filter_map(|v| {
            let mut parts = v.splitn(3, ':');
            let (tag, path) = (parts.next()?, parts.next()?);
            Some((tag, path, parts.next().filter(|o| !o.is_empty())))
        })
        .filter(|(tag, path, _)| !tag.is_empty() && path.starts_with('/'))
        .collect()
}

struct DataRootGuard<'a> {
    path: &'a str,
    mounted: bool,
}

impl<'a> DataRootGuard<'a> {
    fn mount(path: &'a str) -> io::Result<Self> {
        sys::mount(
            DATA_DISK,
            path,
            "btrfs",
            libc::MS_NOATIME,
            Some("subvolid=5"),
        )?;
        Ok(Self {
            path,
            mounted: true,
        })
    }

    fn unmount(mut self) -> io::Result<()> {
        sys::umount(self.path)?;
        self.mounted = false;
        Ok(())
    }
}

impl Drop for DataRootGuard<'_> {
    fn drop(&mut self) {
        if self.mounted {
            let _ = sys::umount_detach(self.path);
        }
    }
}

fn mount_data_subvol(subvol: &str, target: &str) -> io::Result<()> {
    let opts = format!("subvol={subvol},discard=async");
    let mount_path = format!("{NEW_ROOT}{target}");
    match sys::mount(
        DATA_DISK,
        &mount_path,
        "btrfs",
        libc::MS_NOATIME,
        Some(&opts),
    ) {
        Ok(()) => Ok(()),
        Err(e) if subvol == "k3s" && e.kind() == io::ErrorKind::NotFound => {
            log("creating/migrating dedicated k3s btrfs subvolume");
            migrate_k3s_subvolume()?;
            sys::mount(
                DATA_DISK,
                &mount_path,
                "btrfs",
                libc::MS_NOATIME,
                Some(&opts),
            )
        }
        Err(e) => Err(e),
    }
}

fn migrate_k3s_subvolume() -> io::Result<()> {
    let guard = DataRootGuard::mount(DATA_ROOT_MNT)?;
    let root = Path::new(DATA_ROOT_MNT);
    migrate_k3s_subvolume_in(
        root,
        disk::is_btrfs_subvol_dir,
        disk::btrfs_subvol_create,
        disk::btrfs_snap_create_v2,
        disk::btrfs_snap_destroy,
    )?;
    guard.unmount()
}

fn unique_cleanup_path(parent: &Path, base: &str) -> io::Result<std::path::PathBuf> {
    for idx in 1..=1024u32 {
        let candidate = parent.join(format!("{base}.{idx}"));
        match std::fs::symlink_metadata(&candidate) {
            Ok(_) => continue,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(candidate),
            Err(e) => return Err(e),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!("too many stale {base} directories in {}", parent.display()),
    ))
}

fn migrate_k3s_subvolume_in(
    root: &Path,
    is_btrfs_subvol: impl Fn(&Path) -> io::Result<bool>,
    subvol_create: impl Fn(&Path, &str) -> io::Result<()>,
    snap_create_v2: impl Fn(&Path, &Path, &str) -> io::Result<()>,
    snap_destroy: impl Fn(&Path, &str) -> io::Result<()>,
) -> io::Result<()> {
    let k3s_subvol = root.join("k3s");
    if k3s_subvol.exists() {
        return Ok(());
    }
    let legacy_parent = root.join("katamaran/k3s");
    let legacy = legacy_parent.join("data");
    if !legacy.exists() {
        subvol_create(root, "k3s")?;
    } else if is_btrfs_subvol(&legacy)? {
        let migrating = root.join("k3s.migrating");
        if migrating.exists() {
            let _ = snap_destroy(root, "k3s.migrating");
        }
        snap_create_v2(&legacy, root, "k3s.migrating")?;
        std::fs::rename(&migrating, &k3s_subvol)?;
        if let Err(e) = snap_destroy(&legacy_parent, "data") {
            log(&format!(
                "deferring nested k3s data subvolume cleanup after switch_root: {e}"
            ));
            let cleanup = legacy_parent.join(k8s::DATA_MIGRATED_CLEANUP_NAME);
            match std::fs::symlink_metadata(&cleanup) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() || !meta.is_dir() {
                        let _ = std::fs::remove_file(&cleanup);
                    } else if is_btrfs_subvol(&cleanup).unwrap_or(false) {
                        let _ = snap_destroy(&legacy_parent, k8s::DATA_MIGRATED_CLEANUP_NAME);
                    } else {
                        let _ = std::fs::remove_dir_all(&cleanup);
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            let dst = match std::fs::symlink_metadata(&cleanup) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => cleanup,
                Ok(_) => unique_cleanup_path(&legacy_parent, k8s::DATA_MIGRATED_CLEANUP_NAME)?,
                Err(e) => return Err(e),
            };
            std::fs::rename(&legacy, &dst)?;
        }
    } else {
        // Stage plain legacy `data` into `DATA_MIGRATING_NAME` before creating
        // the `k3s` subvolume so a crash between the two steps cannot leave an
        // empty `k3s` subvolume shadowing unmigrated `katamaran/k3s/data`.
        let migrate_src = legacy_parent.join(k8s::DATA_MIGRATING_NAME);
        if matches!(
            std::fs::symlink_metadata(&migrate_src),
            Err(ref e) if e.kind() == io::ErrorKind::NotFound
        ) {
            std::fs::rename(&legacy, &migrate_src)?;
        }
        subvol_create(root, "k3s")?;
    }
    Ok(())
}

/// System image as an overlay (read-only EROFS lower, tmpfs upper), data disk
/// subvolumes inside it, then switch root. Returns a nonfatal data-disk resize
/// error (if any) so `serve` can surface it to the host after `Hello`.
fn mount_system(cmdline: &str) -> io::Result<Option<String>> {
    let ro = libc::MS_RDONLY | libc::MS_NODEV;
    sys::mount(SYSTEM_DISK, "/mnt/system", "erofs", ro, None)?;
    sys::mount(
        "tmpfs",
        "/mnt/overlay",
        "tmpfs",
        libc::MS_NODEV,
        Some("mode=0755"),
    )?;
    sys::mkdir("/mnt/overlay/upper")?;
    sys::mkdir("/mnt/overlay/work")?;
    sys::mount(
        "overlay",
        NEW_ROOT,
        "overlay",
        0,
        Some("lowerdir=/mnt/system,upperdir=/mnt/overlay/upper,workdir=/mnt/overlay/work"),
    )?;

    let mut disk_error = None;
    let has_data = sys::exists(DATA_DISK);
    if has_data {
        for (subvol, target) in DATA_MOUNTS {
            mount_data_subvol(subvol, target)?;
        }
        if let Some(target_bytes) = crate::disk::target_bytes_from_cmdline(cmdline) {
            let mount = format!("{NEW_ROOT}{}", DATA_MOUNTS[0].1);
            match disk::grow_if_needed(DATA_DISK, &mount, Some(target_bytes)) {
                Ok(Some((before, after))) => {
                    log(&format!(
                        "resized data disk filesystem ({} GiB -> {} GiB)",
                        before >> 30,
                        after >> 30
                    ));
                }
                Ok(None) => {}
                Err(e) => {
                    let msg = e.to_string();
                    log(&format!("data disk resize failed: {msg}"));
                    disk_error = Some(msg);
                }
            }
        }
    } else {
        log("no data disk; Docker data lives in memory");
    }

    for m in ["/dev", "/proc", "/sys"] {
        sys::move_mount(m, &format!("{NEW_ROOT}{m}"))?;
    }
    sys::switch_root(NEW_ROOT)?;
    if has_data {
        DATA_MOUNTED.store(true, Ordering::Release);
    }
    Ok(disk_error)
}

/// Set PID 1's RLIMIT_NOFILE, soft and hard, to `kat.nofile` (see
/// `crate::nofile`). The kernel starts PID 1 at 1024/4096, too low for
/// Elasticsearch and other databases. Both limits are set because Go
/// programs (containerd, dockerd, runc) raise their own soft limit but hand
/// the original one to the processes they start. `fs.nr_open` is raised
/// first when the limit is above it, since no rlimit can exceed it.
fn raise_nofile(cmdline: &str) {
    const NR_OPEN: &str = "/proc/sys/fs/nr_open";
    let want = crate::nofile::from_cmdline(cmdline);
    let nr_open = std::fs::read_to_string(NR_OPEN)
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok());
    if nr_open.is_some_and(|n| n < want)
        && let Err(e) = std::fs::write(NR_OPEN, want.to_string())
    {
        log(&format!("raise {NR_OPEN} to {want}: {e}"));
    }
    let rl = libc::rlimit {
        rlim_cur: want as libc::rlim_t,
        rlim_max: want as libc::rlim_t,
    };
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &rl) } != 0 {
        log(&format!(
            "setrlimit(RLIMIT_NOFILE, {want}): {}",
            io::Error::last_os_error()
        ));
    }
}

/// Apply built-in guest sysctl defaults (inotify limits, `vm.max_map_count`)
/// and any host-configured `kat.sysctl=` entries before services start.
fn apply_sysctls(cmdline: &str, notifier: &Notifier) {
    let outcome = crate::sysctl::apply_in(cmdline, Path::new("/proc/sys"));
    for warning in &outcome.default_warnings {
        log(&format!("sysctl default: {warning}"));
    }
    if !outcome.user_errors.is_empty() {
        for err in &outcome.user_errors {
            log(&format!("sysctl: {err}"));
        }
        notifier.send(&Msg::ServiceFailed {
            name: "sysctl".into(),
            error: outcome.user_errors.join("; "),
        });
    }
}

fn report_boot_errors(
    notifier: &Notifier,
    setup_error: Option<String>,
    disk_error: Option<String>,
) {
    if let Some(error) = setup_error {
        notifier.send(&Msg::ServiceFailed {
            name: "system".into(),
            error,
        });
    }
    if let Some(error) = disk_error {
        notifier.send(&Msg::ServiceFailed {
            name: "data-disk".into(),
            error,
        });
    }
}

fn serve(
    init_start_ns: u64,
    system: bool,
    setup_error: Option<String>,
    disk_error: Option<String>,
) -> io::Result<()> {
    let mut stack = None;
    let mut nfs = None;
    let result = serve_inner(
        init_start_ns,
        system,
        setup_error,
        disk_error,
        &mut stack,
        &mut nfs,
    );
    shutdown::run(
        stack.as_ref(),
        nfs.as_ref(),
        system || DATA_MOUNTED.load(Ordering::Acquire),
    );
    result
}

fn serve_inner(
    init_start_ns: u64,
    system: bool,
    setup_error: Option<String>,
    disk_error: Option<String>,
    stack_slot: &mut Option<DockerStack>,
    nfs_slot: &mut Option<Nfsd>,
) -> io::Result<()> {
    let conn = dial_host(CONTROL_PORT)?;
    let notifier = Notifier(Arc::new(Mutex::new(conn.try_clone()?)));
    notifier.send(&Msg::Hello(Hello {
        protocol: PROTOCOL_VERSION,
        init_start_ns,
        ready_ns: sys::boottime_ns(),
        mem_total_kib: mem_total_kib().unwrap_or(0),
        kernel_release: sys::kernel_release(),
    }));
    report_boot_errors(&notifier, setup_error, disk_error);

    // Before any service starts, so containerd, dockerd, their shims and
    // every container inherit it.
    let cmdline = std::fs::read_to_string("/proc/cmdline").unwrap_or_default();
    raise_nofile(&cmdline);
    start_network(&notifier);
    memory::tune();
    apply_sysctls(&cmdline, &notifier);
    memory::start();

    if system {
        let reaper = Reaper::start()?;
        if let Err(e) = vm_exec::start(reaper.clone()) {
            notifier.failed("vm-exec", e.to_string());
        }
        if let Err(e) = k8s::finalize_boot_migration(&reaper) {
            log(&format!("k3s subvolume migration failed: {e}"));
            notifier.failed("k8s", format!("k3s data migration failed: {e}"));
        }
        let cmdline = std::fs::read_to_string("/proc/cmdline").unwrap_or_default();
        let containerd_config = if k8s::enabled_in_cmdline(&cmdline) {
            match k8s::ensure_containerd_cri(&reaper) {
                Ok(cfg) => cfg.map(|c| c.path),
                Err(e) => {
                    notifier.failed("k8s", e);
                    None
                }
            }
        } else {
            None
        };
        relay::serve_unix_on_vsock(DOCKER_PORT, service::DOCKER_SOCKET)?;
        relay::serve_tcp_on_vsock(K8S_API_PORT, k8s::API_ADDR)?;
        *nfs_slot = Some(Nfsd::start(reaper.clone(), notifier.clone())?);
        let dns = net::parse(&cmdline).map(|n| n.gateway);
        if let Err(e) = machines::start(reaper.clone(), dns) {
            notifier.failed("machines", e.to_string());
        }
        trim::start_periodic();
        let stack = DockerStack::start(reaper.clone(), notifier.clone(), containerd_config)?;
        *stack_slot = Some(stack.clone());
        if let Err(e) = k8s::start_service(reaper, notifier.clone(), stack) {
            notifier.failed("k8s", e.to_string());
        }
    }

    let shares = std::fs::read_to_string("/proc/cmdline").unwrap_or_default();
    let mounts = fsnotify::share_mounts(parse_shares(&shares).into_iter().map(|(_, p, _)| p));
    let fsnotify = fsnotify::FsNotify::start(mounts, notifier.clone())
        .inspect_err(|e| log(&format!("no host file-change events: {e}")))
        .ok()
        .flatten();
    if let Some(f) = &fsnotify {
        let paths = parse_shares(&shares)
            .into_iter()
            .map(|(_, p, _)| p.to_owned());
        fscache::start(f.device(), paths.collect());
    }

    control_loop(conn, &notifier, fsnotify.as_ref())
}

/// eth0 takes a few ioctls, so it is configured inline: dockerd must find
/// resolv.conf in place when it starts.
fn start_network(notifier: &Notifier) {
    let cmdline = std::fs::read_to_string("/proc/cmdline").unwrap_or_default();
    match net::setup(&cmdline) {
        Ok(Some(_)) => {
            // Started even with auto-forwarding off: it also carries the
            // ports Docker publishes on the VM's loopback (`-p 127.0.0.1:...`).
            let auto = autofwd::AutoForward::start(autofwd::enabled(&cmdline))
                .inspect_err(|e| {
                    log(&format!(
                        "no vsock port forwarding (auto-forward and loopback -p ports): {e}"
                    ))
                })
                .ok();
            ports::watch(notifier.clone(), auto)
        }
        Ok(None) => {}
        Err(e) => {
            log(&format!("network setup failed: {e}"));
            notifier.send(&Msg::ServiceFailed {
                name: "network".into(),
                error: e.to_string(),
            });
        }
    }
}

fn control_loop(
    mut conn: File,
    notifier: &Notifier,
    fsnotify: Option<&fsnotify::FsNotify>,
) -> io::Result<()> {
    while let Some(msg) = read_msg(&mut conn)? {
        match msg {
            Msg::SetTime { unix_ns } => {
                if let Err(e) = clock::sync(unix_ns) {
                    log(&format!("clock not set: {e}"));
                }
            }
            Msg::Trim => trim::start_once(notifier.clone()),
            Msg::Reclaim => reclaim::start_once(notifier.clone()),
            Msg::Ping { seq } => notifier.send(&Msg::Pong { seq }),
            Msg::StatsRequest => notifier.send(&Msg::Stats(stats::read())),
            Msg::FsEvents(events) => {
                if let Some(f) = fsnotify {
                    f.apply(&events);
                }
            }
            Msg::Shutdown => {
                log("shutdown requested");
                return Ok(());
            }
            other => log(&format!("ignoring unexpected message {other:?}")),
        }
    }
    log("host closed the control channel");
    Ok(())
}

/// Connect to the host over vsock. The host registers its listener before
/// starting the VM, so this normally succeeds on the first attempt; the retry
/// covers the vsock device finishing its own setup.
fn dial_host(port: u32) -> io::Result<File> {
    let mut last = io::Error::other("no attempt made");
    for _ in 0..DIAL_ATTEMPTS {
        match sys::vsock_connect(HOST_CID, port) {
            Ok(fd) => return Ok(File::from(fd)),
            Err(e) => last = e,
        }
        thread::sleep(Duration::from_millis(1));
    }
    Err(last)
}

fn mem_total_kib() -> Option<u64> {
    parse_mem_total(&std::fs::read_to_string("/proc/meminfo").ok()?)
}

fn parse_mem_total(meminfo: &str) -> Option<u64> {
    meminfo
        .lines()
        .find_map(|l| l.strip_prefix("MemTotal:"))
        .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
}

fn log(msg: &str) {
    eprintln!("kat-init: {msg}");
}

#[cfg(test)]
mod tests {
    use super::{
        Notifier, k8s, migrate_k3s_subvolume_in, parse_mem_total, parse_shares, report_boot_errors,
    };
    use kat_proto::{Msg, read_msg};
    use std::fs::{self, File};
    use std::io;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};

    struct TempDirGuard(PathBuf);

    impl TempDirGuard {
        fn create(prefix: &str) -> Self {
            use std::os::unix::ffi::OsStringExt;
            let template = std::env::temp_dir().join(format!("{prefix}-XXXXXX"));
            let mut bytes = template.into_os_string().into_vec();
            bytes.push(0);
            let ptr = unsafe { libc::mkdtemp(bytes.as_mut_ptr().cast()) };
            assert!(
                !ptr.is_null(),
                "mkdtemp failed: {}",
                io::Error::last_os_error()
            );
            bytes.pop();
            Self(PathBuf::from(std::ffi::OsString::from_vec(bytes)))
        }
    }

    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn copy_tree(src: &Path, dst: &Path) -> Result<(), String> {
        for entry in fs::read_dir(src).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            let target = dst.join(entry.file_name());
            if entry.path().is_dir() {
                fs::create_dir_all(&target).map_err(|e| e.to_string())?;
                copy_tree(&entry.path(), &target)?;
            } else {
                fs::copy(entry.path(), &target).map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    }

    fn remove_tree(p: &Path) -> Result<(), String> {
        if p.is_dir() {
            fs::remove_dir_all(p).map_err(|e| e.to_string())
        } else {
            fs::remove_file(p).map_err(|e| e.to_string())
        }
    }

    #[test]
    fn parses_shares_from_cmdline() {
        let c = "console=hvc0 kat.share=users:/Users:owner_caller quiet kat.share=bad kat.share=x:rel kat.share=tmp:/tmp/x\n";
        assert_eq!(
            parse_shares(c),
            vec![
                ("users", "/Users", Some("owner_caller")),
                ("tmp", "/tmp/x", None)
            ]
        );
    }

    #[test]
    fn parses_mem_total() {
        let s = "MemTotal:        4028396 kB\nMemFree:  100 kB\n";
        assert_eq!(parse_mem_total(s), Some(4028396));
        assert_eq!(parse_mem_total("MemFree: 1 kB\n"), None);
    }

    #[test]
    fn reports_nonfatal_disk_resize_error_as_distinct_service_failed() {
        let (tx, rx) = UnixStream::pair().unwrap();
        let tx_file = File::from(OwnedFd::from(tx));
        let mut rx_file = File::from(OwnedFd::from(rx));
        let notifier = Notifier(Arc::new(Mutex::new(tx_file)));
        report_boot_errors(&notifier, None, Some("read-only filesystem".into()));
        drop(notifier);

        assert_eq!(
            read_msg(&mut rx_file).unwrap(),
            Some(Msg::ServiceFailed {
                name: "data-disk".into(),
                error: "read-only filesystem".into(),
            })
        );
        assert_eq!(read_msg(&mut rx_file).unwrap(), None);
    }

    #[test]
    fn plain_dir_k3s_migration_stages_shared_name_before_subvol_create_and_finalizes() {
        let guard = TempDirGuard::create("kat-plain-mig");
        let btrfs_root = guard.0.as_path();
        let legacy_parent = btrfs_root.join("katamaran/k3s");
        let legacy_data = legacy_parent.join("data");
        fs::create_dir_all(legacy_data.join("server/db")).unwrap();
        fs::write(legacy_data.join("server/db/state.db"), b"cluster-state").unwrap();

        // Simulate crash right inside `subvol_create`: legacy data must ALREADY
        // be moved to `DATA_MIGRATING_NAME` and `k3s` subvolume must NOT exist.
        let err = migrate_k3s_subvolume_in(
            btrfs_root,
            |_| Ok(false),
            |parent, name| {
                assert!(
                    parent
                        .join("katamaran/k3s")
                        .join(k8s::DATA_MIGRATING_NAME)
                        .is_dir(),
                    "legacy data must be staged to DATA_MIGRATING_NAME before creating k3s subvol"
                );
                assert!(!parent.join("katamaran/k3s/data").exists());
                assert!(!parent.join(name).exists());
                Err(io::Error::other(
                    "simulated power loss before subvol create",
                ))
            },
            |_, _, _| unreachable!(),
            |_, _| unreachable!(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("simulated power loss"));
        assert!(!btrfs_root.join("k3s").exists());

        // Retry on next boot: `legacy` is gone, so `subvol_create` creates `k3s`.
        migrate_k3s_subvolume_in(
            btrfs_root,
            |_| Ok(false),
            |parent, name| fs::create_dir(parent.join(name)),
            |_, _, _| unreachable!(),
            |_, _| unreachable!(),
        )
        .unwrap();
        let k3s_subvol = btrfs_root.join("k3s");
        assert!(k3s_subvol.is_dir());
        assert!(legacy_parent.join(k8s::DATA_MIGRATING_NAME).is_dir());

        // Post-switch_root: `finalize_boot_migration_at` finds the exact same
        // `DATA_MIGRATING_NAME` staged by `migrate_k3s_subvolume_in` and copies
        // the cluster data onto the mounted `k3s` subvolume.
        k8s::finalize_boot_migration_at(&legacy_parent, &k3s_subvol, &copy_tree, &remove_tree)
            .unwrap();
        assert_eq!(
            fs::read(k3s_subvol.join("server/db/state.db")).unwrap(),
            b"cluster-state"
        );
        assert!(!legacy_parent.join(k8s::DATA_MIGRATING_NAME).exists());
        assert!(!legacy_parent.join(k8s::DATA_MIGRATED_CLEANUP_NAME).exists());
    }

    #[test]
    fn legacy_subvol_k3s_migration_uses_unique_fallback_when_cleanup_dir_persists() {
        let guard = TempDirGuard::create("kat-subvol-mig");
        let btrfs_root = guard.0.as_path();
        let legacy_parent = btrfs_root.join("katamaran/k3s");
        let legacy_data = legacy_parent.join("data");
        fs::create_dir_all(legacy_data.join("server")).unwrap();
        fs::write(legacy_data.join("server/token"), b"old-subvol").unwrap();

        // Pre-existing `.data-migrated-cleanup` that fails to be removed (e.g.,
        // an undeletable nested subvol from an interrupted boot): `legacy` must
        // still be moved to a unique fallback so it is never shadowed under `k3s`.
        let stale_cleanup = legacy_parent.join(k8s::DATA_MIGRATED_CLEANUP_NAME);
        fs::create_dir_all(stale_cleanup.join("nested")).unwrap();

        migrate_k3s_subvolume_in(
            btrfs_root,
            |p| Ok(p == legacy_data || p == stale_cleanup),
            |_, _| unreachable!(),
            |src, dst_parent, dst_name| {
                let dst = dst_parent.join(dst_name);
                fs::create_dir_all(&dst)?;
                copy_tree(src, &dst).map_err(io::Error::other)
            },
            |_parent, _name| Err(io::Error::other("EBUSY")),
        )
        .unwrap();

        assert!(!legacy_data.exists(), "legacy data must not stay shadowed");
        let fallback = legacy_parent.join(format!("{}.1", k8s::DATA_MIGRATED_CLEANUP_NAME));
        assert!(fallback.is_dir(), "expected unique fallback {fallback:?}");
        assert_eq!(
            fs::read(btrfs_root.join("k3s/server/token")).unwrap(),
            b"old-subvol"
        );

        // Post-switch_root cleanup sweeps both `.data-migrated-cleanup` and `.1`.
        k8s::finalize_boot_migration_at(
            &legacy_parent,
            &btrfs_root.join("k3s"),
            &copy_tree,
            &remove_tree,
        )
        .unwrap();
        assert!(!stale_cleanup.exists());
        assert!(!fallback.exists());
    }
}
