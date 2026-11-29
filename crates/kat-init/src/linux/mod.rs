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
mod relay;
mod service;
mod shutdown;
mod stats;
mod sys;
mod trim;
pub mod vm_exec;

use std::fs::File;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use kat_proto::{CONTROL_PORT, DOCKER_PORT, Hello, K8S_API_PORT, Msg, PROTOCOL_VERSION, read_msg};

use nfs::Nfsd;
use service::{DockerStack, Notifier, Reaper};

/// `/init rmtree <path>` helper used by Kubernetes reset to remove detached
/// cluster data in a killable child process.
pub fn rmtree_main() -> ! {
    k8s::rmtree_main()
}

/// argv[1] selecting [`rmtree_main`].
pub const RMTREE_HELPER_ARG: &str = k8s::RMTREE_HELPER_ARG;

const HOST_CID: u32 = 2;
const DIAL_ATTEMPTS: u32 = 2000;

/// The system image (read-only EROFS) and the data disk (btrfs).
const SYSTEM_DISK: &str = "/dev/vda";
const DATA_DISK: &str = "/dev/vdb";
const NEW_ROOT: &str = "/mnt/root";
/// Data-disk subvolumes and where they are mounted in the system image.
const DATA_MOUNTS: [(&str, &str); 3] = [
    ("katamaran", "/var/lib/katamaran"),
    ("docker", "/var/lib/docker"),
    ("containerd", "/var/lib/containerd"),
];
static DATA_MOUNTED: AtomicBool = AtomicBool::new(false);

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
            let opts = format!("subvol={subvol},discard=async");
            sys::mount(
                DATA_DISK,
                &format!("{NEW_ROOT}{target}"),
                "btrfs",
                libc::MS_NOATIME,
                Some(&opts),
            )?;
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
    raise_nofile(&std::fs::read_to_string("/proc/cmdline").unwrap_or_default());
    start_network(&notifier);
    memory::tune();
    memory::start();

    if system {
        let reaper = Reaper::start()?;
        if let Err(e) = vm_exec::start(reaper.clone()) {
            notifier.failed("vm-exec", e.to_string());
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
    use super::{Notifier, parse_mem_total, parse_shares, report_boot_errors};
    use kat_proto::{Msg, read_msg};
    use std::fs::File;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::sync::{Arc, Mutex};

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
}
