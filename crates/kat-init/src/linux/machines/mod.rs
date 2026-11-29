//! Linux machines: full distributions (systemd, OpenRC, …) in LXC system
//! containers, each on its own btrfs subvolume of the data disk, served to
//! the host on [`kat_proto::MACHINE_PORT`] (see [`kat_proto::machine`]).
//!
//! Nothing here runs until a machine is used: the vsock listener is the only
//! cost of a VM without machines. Machines that were running when the VM
//! went down start again once Docker is up, so they never delay it.

mod bridge;
pub(crate) mod cmd;
mod exec;
mod lxc;
mod provision;
mod store;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, Write};
use std::net::Ipv4Addr;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use kat_proto::MACHINE_PORT;
use kat_proto::machine::{self, CreateSpec, MachineInfo, MachineMsg};

use super::service::{Reaper, describe_status};
use super::sys;

const PORT_INTERVAL: Duration = Duration::from_millis(500);
const FIRST_BOOT_TIMEOUT: Duration = Duration::from_secs(300);
const FIRST_FRAME_TIMEOUT: Duration = Duration::from_secs(10);
const UNPACK_WRITE_TIMEOUT: Duration = Duration::from_secs(120);
const UNPACK_FINISH_TIMEOUT: Duration = Duration::from_secs(120);
const POST_EXIT_DRAIN: Duration = Duration::from_millis(500);
const MAX_CONNS: usize = 64;
const ACCEPT_ERR_BACKOFF: Duration = Duration::from_millis(50);
const MAX_TAR_OUTPUT: usize = 64 << 10;
const MAX_ERROR_BYTES: usize = 64 << 10;

/// Drain `r` to EOF, retaining at most `max_bytes` and discarding the rest so a
/// verbose child never blocks on a full pipe. Once `wake_r` signals `wake_w`
/// closed, wait at most `post_exit` more for remaining output so a leaked fd in
/// a grandchild can never hang the caller forever.
fn drain_capped_after_exit(
    r: OwnedFd,
    wake_r: OwnedFd,
    max_bytes: usize,
    post_exit: Duration,
) -> String {
    let _ = cmd::set_nonblocking(&r);
    let mut out = Vec::new();
    let mut buf = [0u8; 8192];
    let mut deadline: Option<Instant> = None;
    let mut wake_open = true;

    loop {
        let timeout_ms = match deadline {
            None => -1,
            Some(dl) => {
                let rem = dl.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    break;
                }
                rem.as_millis().clamp(1, i32::MAX as u128) as i32
            }
        };
        let mut pfds = [
            libc::pollfd {
                fd: r.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: wake_r.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let nfds = if wake_open { 2 } else { 1 };
        let rc = unsafe { libc::poll(pfds.as_mut_ptr(), nfds, timeout_ms) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if rc == 0 {
            break;
        }
        if wake_open && pfds[1].revents != 0 {
            wake_open = false;
            deadline = Some(Instant::now() + post_exit);
        }
        if pfds[0].revents != 0 {
            loop {
                let n = unsafe { libc::read(r.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
                if n > 0 {
                    let n = n as usize;
                    let keep = max_bytes.saturating_sub(out.len()).min(n);
                    if keep > 0 {
                        out.extend_from_slice(&buf[..keep]);
                    }
                } else if n == 0 {
                    return String::from_utf8_lossy(&out).into_owned();
                } else {
                    let e = io::Error::last_os_error();
                    match e.kind() {
                        io::ErrorKind::Interrupted => continue,
                        io::ErrorKind::WouldBlock => break,
                        _ => return String::from_utf8_lossy(&out).into_owned(),
                    }
                }
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Truncate an error message safely on a UTF-8 boundary so an encoded
/// `MachineMsg::Error` frame can never exceed `kat_proto::MAX_FRAME`.
pub(super) fn truncate_error(s: &str) -> String {
    if s.len() <= MAX_ERROR_BYTES {
        return s.to_string();
    }
    let suffix = "...";
    let mut end = MAX_ERROR_BYTES.saturating_sub(suffix.len());
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = String::with_capacity(end + suffix.len());
    out.push_str(&s[..end]);
    out.push_str(suffix);
    out
}

#[derive(Clone)]
struct RunningMachine {
    pid: i32,
    ip: Ipv4Addr,
    pidfd: Option<Arc<OwnedFd>>,
    netns: Arc<OwnedFd>,
    netns_ino: u64,
}

impl RunningMachine {
    fn is_alive(&self) -> bool {
        if let Some(pidfd) = &self.pidfd {
            return sys::pidfd_alive(pidfd);
        }
        let alive = unsafe { libc::kill(self.pid, 0) } == 0;
        alive
            && fs::metadata(format!("/proc/{}/ns/net", self.pid))
                .ok()
                .map(|m| m.ino())
                == Some(self.netns_ino)
    }
}

struct IpReservation<'a> {
    alloc: &'a Mutex<HashSet<Ipv4Addr>>,
    ip: Ipv4Addr,
}

impl Drop for IpReservation<'_> {
    fn drop(&mut self) {
        self.alloc
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.ip);
    }
}

pub struct Machines {
    reaper: Reaper,
    dns: Option<Ipv4Addr>,
    bridge: Mutex<Option<bridge::Bridge>>,
    /// One lifecycle operation per machine at a time.
    locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    /// Creates hold this while picking an address; tracks in-flight reserved IPs
    /// before their metadata is saved on disk.
    alloc: Mutex<HashSet<Ipv4Addr>>,
    /// Running machines: name → pinned process & netns identity.
    running: Mutex<BTreeMap<String, RunningMachine>>,
}

/// Ports the machines listen on that the host forwards (see
/// [`forwarded_ports`]).
static FORWARDED: Mutex<BTreeSet<u16>> = Mutex::new(BTreeSet::new());
static SERVICE: OnceLock<Arc<Machines>> = OnceLock::new();
static SHUTTING_DOWN: AtomicBool = AtomicBool::new(false);

pub fn begin_shutdown() {
    SHUTTING_DOWN.store(true, Ordering::SeqCst);
}

fn is_shutting_down() -> bool {
    SHUTTING_DOWN.load(Ordering::SeqCst)
}

/// Machine ports currently DNATed from eth0; the port watcher reports them
/// to the host along with the root namespace's.
pub fn forwarded_ports() -> BTreeSet<u16> {
    FORWARDED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

/// Serve the machine port and start the machines marked for autostart.
pub fn start(reaper: Reaper, dns: Option<Ipv4Addr>) -> io::Result<Arc<Machines>> {
    fs::create_dir_all(store::DIR)?;
    let m = Arc::new(Machines {
        reaper,
        dns,
        bridge: Mutex::new(None),
        locks: Mutex::new(HashMap::new()),
        alloc: Mutex::new(HashSet::new()),
        running: Mutex::new(BTreeMap::new()),
    });
    let _ = SERVICE.set(m.clone());
    let listener = sys::vsock_listen(MACHINE_PORT)?;
    let active = Arc::new(AtomicUsize::new(0));
    {
        let m = m.clone();
        thread::Builder::new()
            .name("machines".into())
            .spawn(move || {
                loop {
                    match sys::vsock_accept_host(&listener) {
                        Ok(fd) => {
                            let Some(guard) = sys::ConnGuard::try_acquire(&active, MAX_CONNS)
                            else {
                                log(&format!(
                                    "connection limit ({MAX_CONNS}) reached on vsock {MACHINE_PORT}"
                                ));
                                continue;
                            };
                            let m = m.clone();
                            let spawned = thread::Builder::new().name("machine-conn".into()).spawn(
                                move || {
                                    let _guard = guard;
                                    m.serve(UnixStream::from(fd));
                                },
                            );
                            if let Err(e) = spawned {
                                log(&format!("spawn connection handler: {e}"));
                            }
                        }
                        Err(e) => {
                            log(&format!("accept on vsock {MACHINE_PORT}: {e}"));
                            thread::sleep(ACCEPT_ERR_BACKOFF);
                        }
                    }
                }
            })?;
    }
    {
        let m = m.clone();
        thread::Builder::new()
            .name("machines-autostart".into())
            .spawn(move || m.autostart())?;
    }
    {
        let m = m.clone();
        thread::Builder::new()
            .name("machines-ports".into())
            .spawn(move || m.watch_ports())?;
    }
    Ok(m)
}

/// Stop every running machine in parallel (VM shutdown). Their autostart
/// marks stay, so they come back with the VM.
pub fn stop_all() -> usize {
    begin_shutdown();
    let Some(m) = SERVICE.get() else { return 0 };
    let names: Vec<String> = m
        .running
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .keys()
        .cloned()
        .collect();
    let mut workers = Vec::with_capacity(names.len());
    for n in &names {
        let (m2, n2) = (m.clone(), n.clone());
        match thread::Builder::new()
            .name(format!("stop-{n}"))
            .spawn(move || {
                if let Err(e) = lxc::stop(&m2.reaper, &n2, false) {
                    log(&format!("stop {n2}: {e}"));
                }
            }) {
            Ok(w) => workers.push(w),
            Err(e) => {
                log(&format!("spawn stop thread for {n}: {e}"));
                if let Err(e) = lxc::stop(&m.reaper, n, false) {
                    log(&format!("stop {n}: {e}"));
                }
            }
        }
    }
    for w in workers {
        let _ = w.join();
    }
    names.len()
}

fn create_user_ok(user: &str, uid: u32) -> bool {
    machine::user_ok(user) && user != "root" && uid != 0
}

fn log(msg: &str) {
    eprintln!("kat-init: machines: {msg}");
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

impl Machines {
    fn lock_for(&self, name: &str) -> Arc<Mutex<()>> {
        self.locks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(name.to_string())
            .or_default()
            .clone()
    }

    fn prune_lock_for(&self, name: &str, held_lock: &Arc<Mutex<()>>) {
        prune_lock_in(&self.locks, name, held_lock, |k| store::dir(k).exists());
    }

    /// An empty name is the default machine.
    fn resolve(&self, name: &str) -> Result<String, String> {
        if name.is_empty() {
            return store::default_machine().ok_or_else(|| {
                "no default machine; create one with `katamaran machine create <name>`".into()
            });
        }
        if !machine::name_ok(name) || !store::exists(name) {
            return Err(format!("no machine named {name:?}"));
        }
        Ok(name.to_string())
    }

    fn serve(self: Arc<Self>, conn: UnixStream) {
        self.serve_with_timeout(conn, FIRST_FRAME_TIMEOUT);
    }

    fn serve_with_timeout(self: Arc<Self>, mut conn: UnixStream, first_frame_timeout: Duration) {
        if is_shutting_down() {
            let _ = machine::write(&mut conn, &MachineMsg::Error("VM is shutting down".into()));
            return;
        }
        let req = {
            let mut ds = sys::DeadlineStream::new(
                &mut conn,
                Instant::now() + first_frame_timeout,
                "machine handshake",
            );
            match machine::read(&mut ds) {
                Ok(Some(m)) => m,
                Ok(None) => return,
                Err(e) if e.kind() == io::ErrorKind::TimedOut => return,
                Err(e) => {
                    let _ =
                        machine::write(&mut ds, &MachineMsg::Error(truncate_error(&e.to_string())));
                    return;
                }
            }
        };
        let result: Result<Option<MachineMsg>, String> = match req {
            MachineMsg::List => Ok(Some(MachineMsg::Machines(
                store::names().iter().map(|n| self.info(n)).collect(),
            ))),
            MachineMsg::Info { name } => self
                .resolve(&name)
                .map(|n| Some(MachineMsg::Machines(vec![self.info(&n)]))),
            MachineMsg::Create(spec) => {
                let mut progress = conn.try_clone().ok();
                let mut say = |s: &str| {
                    if let Some(c) = progress.as_mut() {
                        let _ = machine::write(c, &MachineMsg::Progress(truncate_error(s)));
                    }
                };
                let r = self.create(&spec, &mut conn, &mut say);
                r.map(|()| Some(MachineMsg::Done))
            }
            MachineMsg::Start { name } => self
                .resolve(&name)
                .and_then(|n| self.start_machine(&n, true))
                .map(|()| Some(MachineMsg::Done)),
            MachineMsg::Stop { name } => self
                .resolve(&name)
                .and_then(|n| self.stop_machine(&n))
                .map(|()| Some(MachineMsg::Done)),
            MachineMsg::Delete { name } => self
                .resolve(&name)
                .and_then(|n| self.delete(&n))
                .map(|()| Some(MachineMsg::Done)),
            MachineMsg::SetDefault { name } => self
                .resolve(&name)
                .and_then(|n| store::set_default(Some(&n)).map_err(|e| e.to_string()))
                .map(|()| Some(MachineMsg::Done)),
            MachineMsg::Exec(mut spec) => match self.prepare(&spec.machine) {
                Err(e) => Err(e),
                Ok(name) => {
                    let meta = store::load(&name).unwrap_or_default();
                    let user = match spec.user.as_str() {
                        "" => meta.user.clone(),
                        u => u.to_string(),
                    };
                    if !machine::user_ok(&user) {
                        Err(format!("invalid user {user:?}"))
                    } else {
                        spec.machine = name;
                        match conn.try_clone() {
                            Ok(c) => match exec::exec(&self.reaper, c, &spec, &user) {
                                Ok(()) => Ok(None),
                                Err(e) => Err(format!("exec: {e}")),
                            },
                            Err(e) => Err(format!("exec: {e}")),
                        }
                    }
                }
            },
            MachineMsg::Connect { name, port } => match self.prepare(&name) {
                Err(e) => Err(e),
                Ok(name) => {
                    let target = {
                        let mut running =
                            self.running.lock().unwrap_or_else(PoisonError::into_inner);
                        match running.get(&name) {
                            Some(entry) if entry.is_alive() => {
                                Some((entry.netns.clone(), entry.ip))
                            }
                            Some(_) => {
                                running.remove(&name);
                                None
                            }
                            None => None,
                        }
                    };
                    match target {
                        Some((netns, ip)) => match conn.try_clone() {
                            Ok(c) => {
                                let _ = exec::connect(c, netns, ip, port);
                                Ok(None)
                            }
                            Err(e) => Err(format!("connect: {e}")),
                        },
                        None => Err(format!("{name} has no address")),
                    }
                }
            },
            other => Err(format!("unexpected request {other:?}")),
        };
        let reply = match result {
            Ok(Some(m)) => m,
            Ok(None) => return,
            Err(e) => MachineMsg::Error(truncate_error(&e)),
        };
        let _ = machine::write(&mut conn, &reply);
    }

    /// Resolve a machine for exec/connect and start it if it is stopped.
    fn prepare(&self, name: &str) -> Result<String, String> {
        let name = self.resolve(name)?;
        if !self.is_running(&name) {
            self.start_machine(&name, true)?;
        }
        Ok(name)
    }

    fn is_running(&self, name: &str) -> bool {
        let mut running = self.running.lock().unwrap_or_else(PoisonError::into_inner);
        match running.get(name) {
            Some(entry) if entry.is_alive() => true,
            Some(_) => {
                running.remove(name);
                false
            }
            None => false,
        }
    }

    fn info(&self, name: &str) -> MachineInfo {
        let meta = store::load(name).unwrap_or_default();
        let (state, _) = lxc::info(&self.reaper, name);
        let running = state == "RUNNING";
        if !running {
            self.running
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(name);
        }
        MachineInfo {
            name: name.into(),
            distro: meta.distro,
            release: meta.release,
            image: meta.image,
            state: state.to_lowercase(),
            ip: match (running, meta.ip) {
                (true, Some(ip)) => ip.to_string(),
                _ => String::new(),
            },
            user: meta.user,
            uid: meta.uid,
            default: store::default_machine().as_deref() == Some(name),
            autostart: meta.autostart,
            created_unix: meta.created_unix,
        }
    }

    /// The bridge and dnsmasq, set up on first use, with the DHCP table
    /// refreshed.
    fn network(&self) -> io::Result<u32> {
        let mut b = self.bridge.lock().unwrap_or_else(PoisonError::into_inner);
        let hosts: Vec<(String, Ipv4Addr)> = store::names()
            .into_iter()
            .filter_map(|n| Some((n.clone(), store::load(&n).ok()?.ip?)))
            .collect();
        if let Some(bridge) = b.as_mut() {
            bridge.set_hosts(&hosts)?;
            bridge.ensure_dnsmasq(&self.reaper)?;
            Ok(bridge.mtu)
        } else {
            let bridge = bridge::Bridge::up(&self.reaper, self.dns, &hosts)?;
            let mtu = bridge.mtu;
            *b = Some(bridge);
            Ok(mtu)
        }
    }

    fn start_machine(&self, name: &str, mark: bool) -> Result<(), String> {
        let lock = self.lock_for(name);
        let _g = lock.lock().unwrap_or_else(PoisonError::into_inner);
        self.start_machine_locked(name, mark)
    }

    fn start_machine_locked(&self, name: &str, mark: bool) -> Result<(), String> {
        if is_shutting_down() {
            return Err("VM is shutting down".into());
        }
        let mut meta = store::load(name).map_err(|e| format!("{name}: {e}"))?;
        let ip = meta.ip.ok_or(format!("{name} has no address"))?;
        let t = Instant::now();
        if !self.is_running(name) {
            let mtu = self
                .network()
                .map_err(|e| format!("machine network: {e}"))?;
            let rootfs = store::rootfs(name);
            let config = lxc::config(name, ip, mtu, lxc::halt_signal(&rootfs));
            fs::write(store::dir(name).join("config"), config).map_err(|e| e.to_string())?;
            lxc::start(&self.reaper, name).map_err(|e| format!("start {name}: {e}"))?;
            let (_, pid) = lxc::info(&self.reaper, name);
            let pid = pid.ok_or(format!("{name} did not stay up"))?;
            let pidfd = match sys::pidfd_open(pid) {
                Ok(fd) => Some(Arc::new(fd)),
                Err(e) if e.raw_os_error() == Some(libc::ESRCH) => {
                    return Err(format!("{name} did not stay up"));
                }
                Err(_) => None,
            };
            let netns_file = File::open(format!("/proc/{pid}/ns/net"))
                .map_err(|_| format!("{name} did not stay up"))?;
            let netns_ino = netns_file
                .metadata()
                .map_err(|e| format!("{name}: {e}"))?
                .ino();
            let entry = RunningMachine {
                pid,
                ip,
                pidfd,
                netns: Arc::new(OwnedFd::from(netns_file)),
                netns_ino,
            };
            if !entry.is_alive() || lxc::info(&self.reaper, name).1 != Some(pid) {
                return Err(format!("{name} did not stay up"));
            }
            self.running
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(name.into(), entry);
            log(&format!("{name} started in {} ms", t.elapsed().as_millis()));
        }
        if mark && !meta.autostart {
            meta.autostart = true;
            store::save(name, &meta).map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    fn stop_machine(&self, name: &str) -> Result<(), String> {
        let lock = self.lock_for(name);
        let _g = lock.lock().unwrap_or_else(PoisonError::into_inner);
        let t = Instant::now();
        lxc::stop(&self.reaper, name, false).map_err(|e| format!("stop {name}: {e}"))?;
        self.running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(name);
        log(&format!("{name} stopped in {} ms", t.elapsed().as_millis()));
        let mut meta = store::load(name).map_err(|e| e.to_string())?;
        if meta.autostart {
            meta.autostart = false;
            store::save(name, &meta).map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    fn delete(&self, name: &str) -> Result<(), String> {
        let lock = self.lock_for(name);
        let _g = lock.lock().unwrap_or_else(PoisonError::into_inner);
        lxc::stop(&self.reaper, name, true).map_err(|e| format!("stop {name}: {e}"))?;
        self.running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(name);
        remove(&self.reaper, name).map_err(|e| format!("delete {name}: {e}"))?;
        if store::default_machine().is_none() {
            let next = store::names().into_iter().next();
            let _ = store::set_default(next.as_deref());
        }
        self.prune_lock_for(name, &lock);
        Ok(())
    }

    /// Unpack the image the host streams, set the machine up, boot it and
    /// run its first-boot setup.
    fn create(
        &self,
        spec: &CreateSpec,
        conn: &mut UnixStream,
        say: &mut dyn FnMut(&str),
    ) -> Result<(), String> {
        if is_shutting_down() {
            return Err("VM is shutting down".into());
        }
        let name = spec.name.as_str();
        if !machine::name_ok(name) {
            return Err(format!(
                "invalid machine name {name:?}: use lowercase letters, digits and dashes"
            ));
        }
        if !create_user_ok(&spec.user, spec.uid) {
            return Err(format!("invalid user {:?} (uid {})", spec.user, spec.uid));
        }
        let t = Instant::now();
        let lock = self.lock_for(name);
        let _g = lock.lock().unwrap_or_else(PoisonError::into_inner);
        if is_shutting_down() {
            return Err("VM is shutting down".into());
        }
        let ip_reservation = {
            let mut reserved = self.alloc.lock().unwrap_or_else(PoisonError::into_inner);
            if store::dir(name).exists() {
                return Err(format!("a machine named {name} already exists"));
            }
            let mut used: Vec<Ipv4Addr> = store::names()
                .iter()
                .filter_map(|n| store::load(n).ok()?.ip)
                .collect();
            used.extend(reserved.iter().copied());
            let ip = store::free_ip(&used).ok_or("no free machine address")?;
            fs::create_dir_all(store::dir(name)).map_err(|e| e.to_string())?;
            reserved.insert(ip);
            IpReservation {
                alloc: &self.alloc,
                ip,
            }
        };
        let ip = ip_reservation.ip;
        let result = self.populate(spec, ip, conn, say);
        if let Err(e) = result {
            let _ = remove(&self.reaper, name);
            return Err(e);
        }
        log(&format!(
            "{name} unpacked and set up in {} ms",
            t.elapsed().as_millis()
        ));
        if store::default_machine().is_none() {
            let _ = store::set_default(Some(name));
        }
        say("starting");
        self.start_machine_locked(name, true)?;
        say(&format!("setting up {}", spec.user));
        let (code, out) = cmd::run_status(
            &self.reaper,
            Command::new("lxc-attach").args([
                "-n",
                name,
                "-P",
                store::DIR,
                "--clear-env",
                "--",
                "/bin/sh",
                "-c",
                provision::FIRST_BOOT,
            ]),
            FIRST_BOOT_TIMEOUT,
        )
        .map_err(|e| format!("first boot setup: {e}"))?;
        if code != 0 {
            say(&format!(
                "warning: sudo could not be installed ({}): {}",
                code,
                out.trim()
            ));
        }
        log(&format!("{name} created in {} ms", t.elapsed().as_millis()));
        Ok(())
    }

    fn populate(
        &self,
        spec: &CreateSpec,
        ip: Ipv4Addr,
        conn: &mut UnixStream,
        say: &mut dyn FnMut(&str),
    ) -> Result<(), String> {
        let name = spec.name.as_str();
        let rootfs = store::rootfs(name);
        cmd::run(
            &self.reaper,
            Command::new("btrfs")
                .args(["subvolume", "create"])
                .arg(&rootfs),
            Duration::from_secs(10),
        )
        .map_err(|e| e.to_string())?;
        say("unpacking");
        unpack(&self.reaper, &rootfs, conn)?;
        lxc::write_identity(&rootfs, name).map_err(|e| format!("hostname: {e}"))?;
        provision::add_user(&rootfs, &spec.user, spec.uid)
            .map_err(|e| format!("user {}: {e}", spec.user))?;
        store::save(
            name,
            &store::Meta {
                distro: spec.distro.clone(),
                release: spec.release.clone(),
                image: spec.image.clone(),
                user: spec.user.clone(),
                uid: spec.uid,
                ip: Some(ip),
                created_unix: now_unix(),
                autostart: false,
            },
        )
        .map_err(|e| e.to_string())
    }

    /// Start the machines that were running when the VM last stopped, once
    /// Docker is up (or after a while without it).
    fn autostart(&self) {
        if is_shutting_down() {
            return;
        }
        let names: Vec<String> = store::names()
            .into_iter()
            .filter(|n| store::load(n).is_ok_and(|m| m.autostart))
            .collect();
        if names.is_empty() {
            return;
        }
        let deadline = Instant::now() + Duration::from_secs(30);
        while !is_shutting_down() && !docker_answers() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(50));
        }
        if is_shutting_down() {
            return;
        }
        thread::scope(|s| {
            for n in &names {
                if is_shutting_down() {
                    break;
                }
                let spawned = thread::Builder::new()
                    .name(format!("autostart-{n}"))
                    .spawn_scoped(s, move || {
                        if let Err(e) = self.start_machine(n, false) {
                            log(&format!("autostart: {e}"));
                        }
                    });
                if let Err(e) = spawned {
                    log(&format!("spawn autostart thread for {n}: {e}"));
                    if let Err(e) = self.start_machine(n, false) {
                        log(&format!("autostart: {e}"));
                    }
                }
            }
        });
    }

    /// Forward the TCP ports machines listen on (on every address) from
    /// eth0, so the Mac reaches them on localhost. The root namespace wins a
    /// port both use; between machines, the first by name.
    fn watch_ports(&self) {
        let mut active: BTreeMap<u16, Ipv4Addr> = BTreeMap::new();
        loop {
            if is_shutting_down() {
                return;
            }
            let running: Vec<(String, RunningMachine)> = self
                .running
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .map(|(n, r)| (n.clone(), r.clone()))
                .collect();
            if running.is_empty() && active.is_empty() {
                thread::sleep(Duration::from_secs(5));
                continue;
            }
            thread::sleep(PORT_INTERVAL);
            if is_shutting_down() {
                return;
            }
            let root = super::ports::listening();
            let k8s_forwarded = super::k8s::forwarded_ports();
            let mut want: BTreeMap<u16, Ipv4Addr> = BTreeMap::new();
            for (name, entry) in &running {
                if !entry.is_alive() {
                    let mut map = self.running.lock().unwrap_or_else(PoisonError::into_inner);
                    if map
                        .get(name)
                        .is_some_and(|e| e.pid == entry.pid && e.netns_ino == entry.netns_ino)
                    {
                        map.remove(name);
                    }
                    continue;
                }
                let mut ports = Vec::new();
                for t in ["tcp", "tcp6"] {
                    let Ok(table) = fs::read_to_string(format!("/proc/{}/net/{t}", entry.pid))
                    else {
                        continue;
                    };
                    ports.extend(super::ports::wildcard_listeners(&table));
                }
                // Re-verify liveness after reading /proc/{pid}/net so a recycled
                // PID's listeners can never be forwarded for a dead machine.
                if !entry.is_alive() {
                    continue;
                }
                for port in ports {
                    if !root.contains(&port)
                        && !k8s_forwarded.contains(&port)
                        && !super::k8s::is_internal_port(port)
                    {
                        want.entry(port).or_insert(entry.ip);
                    }
                }
            }
            let stale: Vec<(u16, Ipv4Addr)> = active
                .iter()
                .filter(|(p, ip)| want.get(p) != Some(ip))
                .map(|(p, ip)| (*p, *ip))
                .collect();
            for (port, ip) in stale {
                if let Err(e) = bridge::dnat(&self.reaper, port, ip, false) {
                    log(&format!("unforward {port}: {e}"));
                }
                active.remove(&port);
            }
            for (port, ip) in &want {
                if active.contains_key(port) {
                    continue;
                }
                match bridge::dnat(&self.reaper, *port, *ip, true) {
                    Ok(()) => {
                        active.insert(*port, *ip);
                    }
                    Err(e) => log(&format!("forward {port} to {ip}: {e}")),
                }
            }
            *FORWARDED.lock().unwrap_or_else(PoisonError::into_inner) =
                active.keys().copied().collect();
        }
    }
}

fn prune_lock_in(
    locks: &Mutex<HashMap<String, Arc<Mutex<()>>>>,
    name: &str,
    held_lock: &Arc<Mutex<()>>,
    mut still_exists: impl FnMut(&str) -> bool,
) {
    let mut map = locks.lock().unwrap_or_else(PoisonError::into_inner);
    if map
        .get(name)
        .is_some_and(|entry| Arc::ptr_eq(entry, held_lock))
        && Arc::strong_count(held_lock) == 2
    {
        map.remove(name);
    }
    map.retain(|k, v| Arc::strong_count(v) > 1 || still_exists(k));
}

fn write_pipe_with_timeout(
    fd: std::os::fd::RawFd,
    data: &[u8],
    timeout: Duration,
) -> io::Result<()> {
    let deadline = Instant::now() + timeout;
    let mut off = 0usize;
    while off < data.len() {
        if is_shutting_down() {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "VM is shutting down",
            ));
        }
        let rc = unsafe { libc::write(fd, data[off..].as_ptr().cast(), data.len() - off) };
        if rc > 0 {
            off += rc as usize;
            continue;
        }
        if rc == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "short write to tar stdin",
            ));
        }
        let e = io::Error::last_os_error();
        match e.kind() {
            io::ErrorKind::Interrupted => continue,
            io::ErrorKind::WouldBlock => {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "tar stdin write timed out",
                    ));
                }
                let timeout_ms = left.as_millis().clamp(1, i32::MAX as u128) as i32;
                let mut pfd = libc::pollfd {
                    fd,
                    events: libc::POLLOUT,
                    revents: 0,
                };
                let prc = unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
                if prc < 0 {
                    let pe = io::Error::last_os_error();
                    if pe.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    return Err(pe);
                }
                if prc == 0 {
                    if Instant::now() >= deadline {
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "tar stdin write timed out",
                        ));
                    }
                    continue;
                }
                if (pfd.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0
                    && (pfd.revents & libc::POLLOUT) == 0
                {
                    return Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "tar closed stdin",
                    ));
                }
            }
            _ => return Err(e),
        }
    }
    Ok(())
}

/// Whether dockerd answers `/_ping` (the socket exists well before that).
fn docker_answers() -> bool {
    let Ok(mut s) = UnixStream::connect(super::service::DOCKER_SOCKET) else {
        return false;
    };
    let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
    let mut resp = [0u8; 12];
    s.write_all(b"GET /_ping HTTP/1.0\r\nHost: docker\r\n\r\n")
        .is_ok()
        && io::Read::read_exact(&mut s, &mut resp).is_ok()
        && resp.ends_with(b" 200")
}

/// Pipe the `Data` frames on `conn` into `tar -xJ` in `rootfs`.
fn unpack(reaper: &Reaper, rootfs: &std::path::Path, conn: &mut UnixStream) -> Result<(), String> {
    let mut c = Command::new("tar");
    c.args([
        "-xJ",
        "--numeric-owner",
        "--xattrs",
        "--xattrs-include=*",
        "-f",
        "-",
        "-C",
    ])
    .arg(rootfs)
    .env("PATH", cmd::PATH);
    unpack_with_timeouts(
        reaper,
        &mut c,
        conn,
        UNPACK_WRITE_TIMEOUT,
        UNPACK_FINISH_TIMEOUT,
    )
}

fn unpack_with_timeouts(
    reaper: &Reaper,
    c: &mut Command,
    conn: &mut UnixStream,
    write_timeout: Duration,
    finish_timeout: Duration,
) -> Result<(), String> {
    if is_shutting_down() {
        return Err("VM is shutting down".into());
    }
    let (in_r, in_w) = cmd::pipe().map_err(|e| e.to_string())?;
    let (out_r, out_w) = cmd::pipe().map_err(|e| e.to_string())?;
    let (wake_r, wake_w) = cmd::pipe().map_err(|e| e.to_string())?;
    cmd::set_nonblocking(&in_w).map_err(|e| e.to_string())?;
    c.stdin(Stdio::from(in_r))
        .stdout(Stdio::from(out_w.try_clone().map_err(|e| e.to_string())?))
        .stderr(Stdio::from(out_w));
    // Put `tar` (and any decompressor grandchild such as `xz`) in its own
    // process group so timeouts and aborts kill descendants too.
    // SAFETY: setpgid is async-signal-safe.
    unsafe {
        c.pre_exec(|| {
            if libc::setpgid(0, 0) < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let (target, pgrp, exited) = reaper
        .spawn_pidfd_pgrp(c)
        .map_err(|e| format!("tar: {e}"))?;
    c.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let errors = match thread::Builder::new()
        .name("tar-stderr".into())
        .spawn(move || drain_capped_after_exit(out_r, wake_r, MAX_TAR_OUTPUT, POST_EXIT_DRAIN))
    {
        Ok(h) => h,
        Err(e) => {
            drop(in_w);
            drop(wake_w);
            reaper.signal_pgrp_target(pgrp, libc::SIGKILL);
            reaper.signal_target(&target, libc::SIGKILL);
            let _ = exited.recv_timeout(Duration::from_secs(2));
            return Err(format!("tar output thread: {e}"));
        }
    };
    let mut tar_in = Some(File::from(in_w));
    let mut bytes = 0u64;
    let stream = loop {
        if is_shutting_down() {
            break Err("VM is shutting down".to_string());
        }
        match machine::read(conn) {
            Ok(Some(MachineMsg::Data(d))) => {
                bytes += d.len() as u64;
                if let Some(t) = tar_in.as_ref()
                    && let Err(e) = write_pipe_with_timeout(t.as_raw_fd(), &d, write_timeout)
                {
                    if e.kind() == io::ErrorKind::TimedOut {
                        break Err(format!("unpacking the image ({bytes} bytes): {e}"));
                    }
                    tar_in = None;
                }
            }
            Ok(Some(MachineMsg::DataEnd)) => break Ok(()),
            Ok(Some(other)) => break Err(format!("unexpected {other:?} in the image stream")),
            Ok(None) => break Err("the host hung up while sending the image".to_string()),
            Err(e) => break Err(format!("image stream: {e}")),
        }
    };
    drop(tar_in);
    if let Err(err) = stream {
        reaper.signal_pgrp_target(pgrp, libc::SIGKILL);
        reaper.signal_target(&target, libc::SIGKILL);
        let _ = exited.recv_timeout(Duration::from_secs(2));
        drop(wake_w);
        let _ = errors.join();
        return Err(err);
    }
    let status = match exited.recv_timeout(finish_timeout) {
        Ok(s) => s,
        Err(_) => {
            reaper.signal_pgrp_target(pgrp, libc::SIGKILL);
            reaper.signal_target(&target, libc::SIGKILL);
            let _ = exited.recv_timeout(Duration::from_secs(2));
            drop(wake_w);
            let out = errors.join().unwrap_or_default();
            return Err(format!(
                "unpacking the image ({bytes} bytes): tar timed out: {}",
                out.trim()
            ));
        }
    };
    drop(wake_w);
    let out = errors.join().unwrap_or_default();
    if status != 0 {
        return Err(format!(
            "unpacking the image ({bytes} bytes): tar {}: {}",
            describe_status(status),
            out.trim()
        ));
    }
    Ok(())
}

/// Delete a machine's subvolume (and any nested ones) and its directory.
fn remove(reaper: &Reaper, name: &str) -> io::Result<()> {
    let rootfs = store::rootfs(name);
    if rootfs.exists() {
        let t = Duration::from_secs(120);
        let recursive = cmd::run_status(
            reaper,
            Command::new("btrfs")
                .args(["subvolume", "delete", "-R"])
                .arg(&rootfs),
            t,
        )?;
        if recursive.0 != 0 {
            cmd::run(
                reaper,
                Command::new("btrfs")
                    .args(["subvolume", "delete"])
                    .arg(&rootfs),
                t,
            )?;
        }
    }
    match fs::remove_dir_all(store::dir(name)) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncates_long_error_utf8_safely() {
        assert_eq!(truncate_error("short"), "short");
        let long = "é".repeat(MAX_ERROR_BYTES);
        let t = truncate_error(&long);
        assert!(t.len() <= MAX_ERROR_BYTES);
        assert!(t.ends_with("..."));
        assert!(MachineMsg::Error(t).encode().len() - 4 <= kat_proto::MAX_FRAME);
    }

    #[test]
    fn ip_reservation_releases_on_drop() {
        let alloc = Mutex::new(HashSet::new());
        let ip = Ipv4Addr::new(198, 19, 249, 2);
        {
            alloc.lock().unwrap().insert(ip);
            let _guard = IpReservation { alloc: &alloc, ip };
            assert!(alloc.lock().unwrap().contains(&ip));
        }
        assert!(!alloc.lock().unwrap().contains(&ip));
    }

    #[test]
    fn drain_capped_consumes_pipe_past_limit() {
        let (r, w) = cmd::pipe().unwrap();
        let (wake_r, wake_w) = cmd::pipe().unwrap();
        let total = MAX_TAR_OUTPUT * 4;
        let writer = thread::spawn(move || {
            let mut wf = File::from(w);
            let chunk = vec![b'x'; 8192];
            let mut left = total;
            while left > 0 {
                let n = left.min(chunk.len());
                wf.write_all(&chunk[..n]).unwrap();
                left -= n;
            }
        });
        let captured = drain_capped_after_exit(r, wake_r, MAX_TAR_OUTPUT, POST_EXIT_DRAIN);
        drop(wake_w);
        writer.join().unwrap();
        assert_eq!(captured.len(), MAX_TAR_OUTPUT);
        assert!(captured.bytes().all(|b| b == b'x'));
    }

    #[test]
    fn drain_capped_after_exit_bounds_leaked_grandchild_fd() {
        let (r, w) = cmd::pipe().unwrap();
        let (wake_r, wake_w) = cmd::pipe().unwrap();
        let mut wf = File::from(w);
        wf.write_all(b"partial stderr").unwrap();
        // Keep `wf` open (simulating an escaped grandchild) and close `wake_w`.
        drop(wake_w);
        let t = Instant::now();
        let captured =
            drain_capped_after_exit(r, wake_r, MAX_TAR_OUTPUT, Duration::from_millis(80));
        assert_eq!(captured, "partial stderr");
        assert!(t.elapsed() < Duration::from_secs(1));
        drop(wf);
    }

    #[test]
    fn create_user_ok_rejects_root_and_uid_zero_while_exec_allows_root() {
        assert!(!create_user_ok("root", 501));
        assert!(!create_user_ok("root", 0));
        assert!(!create_user_ok("me", 0));
        assert!(!create_user_ok("", 501));
        assert!(create_user_ok("me", 501));
        assert!(machine::user_ok("root"));
    }

    #[test]
    fn silent_peer_times_out_during_initial_machine_handshake() {
        let m = Arc::new(Machines {
            reaper: Reaper::shared_for_tests(),
            dns: None,
            bridge: Mutex::new(None),
            locks: Mutex::new(HashMap::new()),
            alloc: Mutex::new(HashSet::new()),
            running: Mutex::new(BTreeMap::new()),
        });
        let (_client, server) = UnixStream::pair().unwrap();
        let t = Instant::now();
        m.serve_with_timeout(server, Duration::from_millis(25));
        assert!(t.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn prune_lock_in_removes_idle_entries_and_preserves_contenders() {
        let locks: Mutex<HashMap<String, Arc<Mutex<()>>>> = Mutex::new(HashMap::new());
        let l_idle = locks
            .lock()
            .unwrap()
            .entry("idle".into())
            .or_default()
            .clone();
        let l_contended = locks
            .lock()
            .unwrap()
            .entry("contended".into())
            .or_default()
            .clone();
        let contender_arc = l_contended.clone();
        let _l_stale_existing = locks
            .lock()
            .unwrap()
            .entry("still-exists".into())
            .or_default()
            .clone();
        drop(_l_stale_existing);
        let _l_stale_gone = locks
            .lock()
            .unwrap()
            .entry("already-gone".into())
            .or_default()
            .clone();
        drop(_l_stale_gone);

        prune_lock_in(&locks, "idle", &l_idle, |k| k == "still-exists");
        prune_lock_in(&locks, "contended", &l_contended, |k| k == "still-exists");
        drop(contender_arc);

        let map = locks.lock().unwrap();
        assert!(!map.contains_key("idle"));
        assert!(!map.contains_key("already-gone"));
        assert!(map.contains_key("still-exists"));
        assert!(map.contains_key("contended"));
    }

    #[test]
    fn unpack_with_timeouts_kills_hanging_child_on_exit_wait_and_stalled_stdin() {
        let reaper = Reaper::shared_for_tests();

        // 1. Child ignores stdin and sleeps past `finish_timeout` after EOF.
        let (mut host, mut guest) = UnixStream::pair().unwrap();
        let writer = thread::spawn(move || {
            machine::write(&mut host, &MachineMsg::Data(b"hello".to_vec())).unwrap();
            machine::write(&mut host, &MachineMsg::DataEnd).unwrap();
        });
        let mut c = Command::new("/bin/sh");
        c.args(["-c", "sleep 30"]);
        let t = Instant::now();
        let err = unpack_with_timeouts(
            &reaper,
            &mut c,
            &mut guest,
            Duration::from_secs(2),
            Duration::from_millis(80),
        )
        .unwrap_err();
        writer.join().unwrap();
        assert!(err.contains("timed out"), "{err}");
        assert!(t.elapsed() < Duration::from_secs(2));

        // 2. Child stops reading stdin while large frames are written: write timeout triggers and kills child.
        let (mut host2, mut guest2) = UnixStream::pair().unwrap();
        let writer2 = thread::spawn(move || {
            let big = vec![b'a'; 256 * 1024];
            for _ in 0..8 {
                if machine::write(&mut host2, &MachineMsg::Data(big.clone())).is_err() {
                    break;
                }
            }
            let _ = machine::write(&mut host2, &MachineMsg::DataEnd);
        });
        let mut c2 = Command::new("/bin/sh");
        c2.args(["-c", "sleep 30"]);
        let t2 = Instant::now();
        let err2 = unpack_with_timeouts(
            &reaper,
            &mut c2,
            &mut guest2,
            Duration::from_millis(60),
            Duration::from_secs(2),
        )
        .unwrap_err();
        drop(guest2);
        let _ = writer2.join();
        assert!(err2.contains("timed out"), "{err2}");
        assert!(t2.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn unpack_with_timeouts_kills_grandchild_holding_output_open() {
        let reaper = Reaper::shared_for_tests();
        let (mut host, mut guest) = UnixStream::pair().unwrap();
        let writer = thread::spawn(move || {
            machine::write(&mut host, &MachineMsg::Data(b"hello".to_vec())).unwrap();
            machine::write(&mut host, &MachineMsg::DataEnd).unwrap();
        });
        let mut c = Command::new("/bin/sh");
        c.args(["-c", "sleep 30 & wait"]);
        let t = Instant::now();
        let err = unpack_with_timeouts(
            &reaper,
            &mut c,
            &mut guest,
            Duration::from_secs(2),
            Duration::from_millis(80),
        )
        .unwrap_err();
        writer.join().unwrap();
        assert!(err.contains("timed out"), "{err}");
        assert!(t.elapsed() < Duration::from_secs(2));
    }
}
