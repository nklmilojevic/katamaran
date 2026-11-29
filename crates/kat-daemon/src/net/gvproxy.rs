use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use kat_vmm::{InProcess, Network};

use super::{GATEWAY, GUEST, GUEST_MAC, HOST, SUBNET, SUN_PATH_MAX};

/// A running gvproxy and a thread that reports if it dies, or gvproxy's
/// command line for the VM process to run it in-process.
pub struct Gvproxy {
    child: Option<Arc<Mutex<Child>>>,
    in_process: Option<InProcess>,
    stopping: Arc<AtomicBool>,
    watcher: Option<JoinHandle<()>>,
    pub api_socket: PathBuf,
    vfkit_socket: PathBuf,
    pub(super) token: PathBuf,
    mtu: u16,
}

impl Gvproxy {
    /// Start gvproxy with its sockets in `run_dir`. Returns at once; the VM
    /// process waits for the vfkit socket, so startup overlaps the VM's.
    pub fn start(bin: &Path, run_dir: &Path, log: &Path, mtu: u16) -> anyhow::Result<Gvproxy> {
        if !bin.is_file() {
            bail!(
                "gvproxy not found at {}; build it with `cargo xtask gvproxy`",
                bin.display()
            );
        }
        // Unix socket paths are limited to 104 bytes on macOS.
        let run_dir =
            &fs::canonicalize(run_dir).with_context(|| format!("resolve {}", run_dir.display()))?;
        let pid_file = run_dir.join("gvproxy.pid");
        let vfkit_socket = run_dir.join("gvproxy-net.sock");
        let api_socket = run_dir.join("gvproxy-api.sock");
        kill_stale(&pid_file, &api_socket, Some(bin));
        for p in [&vfkit_socket, &api_socket] {
            if p.as_os_str().len() >= SUN_PATH_MAX {
                bail!("socket path {} is too long for macOS", p.display());
            }
            let _ = fs::remove_file(p);
        }
        // The forwarder API is also served to the guest on the gateway's port
        // 80. A token only we know keeps containers from opening ports on the
        // Mac; the host-side `-services` socket needs none.
        let token = run_dir.join("gvproxy.token");
        write_token(&token)?;

        let log_file = File::create(log).with_context(|| format!("create {}", log.display()))?;
        let child = Command::new(bin)
            .arg("-listen-vfkit")
            .arg(format!("unixgram://{}", vfkit_socket.display()))
            .args(stack_args(&api_socket, &token, mtu))
            .arg("-pid-file")
            .arg(&pid_file)
            .stdin(Stdio::null())
            .stdout(log_file.try_clone()?)
            .stderr(log_file)
            .spawn()
            .with_context(|| format!("spawn {}", bin.display()))?;

        let child = Arc::new(Mutex::new(child));
        let stopping = Arc::new(AtomicBool::new(false));
        let watcher = {
            let (watch_child, watch_stopping, watch_log) =
                (child.clone(), stopping.clone(), log.to_path_buf());
            match thread::Builder::new()
                .name("gvproxy-watch".into())
                .spawn(move || watch(&watch_child, &watch_stopping, &watch_log))
            {
                Ok(w) => w,
                Err(e) => {
                    let mut c = child.lock().unwrap();
                    let _ = c.kill();
                    let _ = c.wait();
                    return Err(e.into());
                }
            }
        };
        Ok(Gvproxy {
            child: Some(child),
            in_process: None,
            stopping,
            watcher: Some(watcher),
            api_socket,
            vfkit_socket,
            token,
            mtu,
        })
    }

    /// gvproxy for the VM process to load from `library` (built with
    /// `cargo xtask gvproxy`) and run in-process: frames then pass by
    /// function call instead of over a socket. Nothing runs until the VM
    /// starts; the services API appears in `run_dir` as with [`Self::start`].
    pub fn in_process(
        library: &Path,
        run_dir: &Path,
        log: &Path,
        mtu: u16,
    ) -> anyhow::Result<Gvproxy> {
        let run_dir =
            &fs::canonicalize(run_dir).with_context(|| format!("resolve {}", run_dir.display()))?;
        let api_socket = run_dir.join("gvproxy-api.sock");
        kill_stale(&run_dir.join("gvproxy.pid"), &api_socket, None);
        if api_socket.as_os_str().len() >= SUN_PATH_MAX {
            bail!("socket path {} is too long for macOS", api_socket.display());
        }
        let _ = fs::remove_file(&api_socket);
        let token = run_dir.join("gvproxy.token");
        write_token(&token)?;
        let mut args = stack_args(&api_socket, &token, mtu);
        args.extend(["-log-file".into(), log.display().to_string()]);
        Ok(Gvproxy {
            child: None,
            in_process: Some(InProcess {
                library: library.to_path_buf(),
                args,
            }),
            stopping: Arc::new(AtomicBool::new(false)),
            watcher: None,
            api_socket,
            vfkit_socket: PathBuf::new(),
            token,
            mtu,
        })
    }

    pub fn network(&self) -> Network {
        Network {
            in_process: self.in_process.clone(),
            socket: self.vfkit_socket.clone(),
            mac: GUEST_MAC,
            mtu: self.mtu,
            guest_ip: GUEST,
            prefix_len: 24,
            gateway: GATEWAY,
            host_ip: HOST,
        }
    }

    /// SIGTERM (gvproxy removes its sockets and pid file), then SIGKILL.
    pub fn stop(&mut self) {
        self.stopping.store(true, Ordering::SeqCst);
        if let Some(child) = &self.child {
            let mut child = child.lock().unwrap();
            if let Ok(None) = child.try_wait() {
                unsafe { libc::kill(child.id() as i32, libc::SIGTERM) };
                let deadline = Instant::now() + Duration::from_secs(5);
                while matches!(child.try_wait(), Ok(None)) && Instant::now() < deadline {
                    thread::sleep(Duration::from_millis(5));
                }
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        if let Some(w) = self.watcher.take() {
            let _ = w.join();
        }
        if self.in_process.is_some() {
            // It went with the VM process, which could not remove it.
            let _ = fs::remove_file(&self.api_socket);
        }
        let _ = fs::remove_file(&self.token);
    }
}

impl Drop for Gvproxy {
    fn drop(&mut self) {
        self.stop();
    }
}

/// gvproxy's network and services options, shared by both modes.
pub(super) fn stack_args(api_socket: &Path, token: &Path, mtu: u16) -> Vec<String> {
    [
        "-services".into(),
        format!("unix://{}", api_socket.display()),
        "-ssh-port".into(),
        "-1".into(),
        "-mtu".into(),
        mtu.to_string(),
        "-subnet".into(),
        SUBNET.into(),
        "-gatewayIP".into(),
        GATEWAY.to_string(),
        "-deviceIP".into(),
        GUEST.to_string(),
        "-hostIP".into(),
        HOST.to_string(),
        "-api-token-file".into(),
        token.display().to_string(),
    ]
    .into()
}

/// gvproxy cannot be restarted under a running VM: libkrun's datagram socket
/// stays connected to the old one. So a crash is reported, not retried.
fn watch(child: &Mutex<Child>, stopping: &AtomicBool, log: &Path) {
    loop {
        if stopping.load(Ordering::SeqCst) {
            return;
        }
        let status = child.lock().unwrap().try_wait();
        match status {
            Ok(None) => thread::sleep(Duration::from_millis(100)),
            Ok(Some(status)) => {
                if !stopping.load(Ordering::SeqCst) {
                    eprintln!("katamaran: gvproxy exited ({status}); guest networking is down");
                    crate::vm::print_tail("gvproxy", log);
                }
                return;
            }
            Err(e) => {
                eprintln!("katamaran: cannot wait for gvproxy: {e}");
                return;
            }
        }
    }
}

/// A gvproxy left behind by a daemon that was killed still holds its
/// sockets and forwarded ports. Kill it, but only if the pid belongs to
/// our UID, runs gvproxy (matching `bin` if given), and serves this `api_socket`.
pub(super) fn kill_stale(pid_file: &Path, api_socket: &Path, bin: Option<&Path>) {
    let Some(pid) = fs::read_to_string(pid_file)
        .ok()
        .and_then(|s| s.trim().parse::<i32>().ok())
    else {
        return;
    };
    if pid > 1 && is_matching_gvproxy(pid, api_socket, bin) {
        eprintln!("katamaran: stopping stale gvproxy (pid {pid})");
        unsafe { libc::kill(pid, libc::SIGKILL) };
        for _ in 0..200 {
            if unsafe { libc::kill(pid, 0) } != 0 {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
    }
    let _ = fs::remove_file(pid_file);
}

fn is_matching_gvproxy(pid: i32, api_socket: &Path, bin: Option<&Path>) -> bool {
    if pid_uid(pid) != Some(unsafe { libc::geteuid() }) {
        return false;
    }
    let Some((exec_path, args)) = process_exec_and_args(pid) else {
        return false;
    };
    matches_gvproxy_cmd(&exec_path, &args, api_socket, bin)
}

pub(super) fn matches_gvproxy_cmd(
    exec_path: &Path,
    args: &[String],
    api_socket: &Path,
    bin: Option<&Path>,
) -> bool {
    if exec_path.file_name().and_then(|n| n.to_str()) != Some("gvproxy") {
        return false;
    }
    if let Some(expected) = bin {
        let same_bin = exec_path == expected
            || (fs::canonicalize(exec_path).ok().is_some()
                && fs::canonicalize(exec_path).ok() == fs::canonicalize(expected).ok());
        if !same_bin {
            return false;
        }
    }
    let want_svc = format!("unix://{}", api_socket.display());
    args.windows(2)
        .any(|w| w[0] == "-services" && w[1] == want_svc)
}

fn pid_uid(pid: i32) -> Option<u32> {
    let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::uninit();
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
    let n = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        )
    };
    if n == size {
        Some(unsafe { info.assume_init() }.pbi_uid)
    } else {
        None
    }
}

pub(super) fn process_exec_and_args(pid: i32) -> Option<(PathBuf, Vec<String>)> {
    let mut max_arg: libc::c_int = 0;
    let mut max_len = std::mem::size_of::<libc::c_int>();
    let mut argmax_mib = [libc::CTL_KERN, libc::KERN_ARGMAX];
    if unsafe {
        libc::sysctl(
            argmax_mib.as_mut_ptr(),
            2,
            (&raw mut max_arg).cast(),
            &raw mut max_len,
            std::ptr::null_mut(),
            0,
        )
    } != 0
        || max_arg <= 0
    {
        max_arg = 256 * 1024;
    }
    let cap = (max_arg as usize).min(1 << 20);
    let mut buf = vec![0u8; cap];
    let mut len = buf.len();
    let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, pid];
    if unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            3,
            buf.as_mut_ptr().cast(),
            &raw mut len,
            std::ptr::null_mut(),
            0,
        )
    } != 0
        || len < 4
    {
        return None;
    }
    buf.truncate(len);
    parse_procargrs2(&buf)
}

pub(super) fn parse_procargrs2(buf: &[u8]) -> Option<(PathBuf, Vec<String>)> {
    if buf.len() < 4 {
        return None;
    }
    let argc = i32::from_ne_bytes(buf[..4].try_into().ok()?).max(0) as usize;
    let rest = &buf[4..];
    let exec_end = rest.iter().position(|&b| b == 0)?;
    let exec_path = PathBuf::from(String::from_utf8(rest[..exec_end].to_vec()).ok()?);
    let mut pos = exec_end + 1;
    while pos < rest.len() && rest[pos] == 0 {
        pos += 1;
    }
    let mut args = Vec::with_capacity(argc.min(128));
    for _ in 0..argc {
        if pos >= rest.len() {
            break;
        }
        let end = rest[pos..].iter().position(|&b| b == 0)?;
        args.push(String::from_utf8_lossy(&rest[pos..pos + end]).into_owned());
        pos += end + 1;
    }
    Some((exec_path, args))
}

static TOKEN_TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// 32 random bytes as hex, in a 0600 file (gvproxy refuses other modes).
pub(super) fn write_token(path: &Path) -> anyhow::Result<()> {
    let mut raw = [0u8; 32];
    File::open("/dev/urandom")?.read_exact(&mut raw)?;
    let hex: String = raw.iter().map(|b| format!("{b:02x}")).collect();
    let seq = TOKEN_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("gvproxy.token");
    let tmp = path.with_file_name(format!(".{name}.tmp.{}.{seq}", std::process::id()));
    let write_res = (|| -> io::Result<()> {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)?;
        f.write_all(hex.as_bytes())?;
        f.sync_all()?;
        drop(f);
        fs::rename(&tmp, path)
    })();
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(e).with_context(|| format!("write {}", path.display()));
    }
    Ok(())
}
