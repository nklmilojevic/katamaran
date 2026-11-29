//! `katamaran setup` and `katamaran uninstall`: the LaunchAgent that runs
//! the daemon, the Docker context and the `kat` symlink.
//!
//! A home other than `~/.katamaran` (`KATAMARAN_HOME`, used by development
//! copies and tests) always gets a suffix on everything it installs: the
//! label `dev.katamaran.daemon.<suffix>`, the context `katamaran-<suffix>`
//! and the link `kat-<suffix>`, so it never touches the real ones.
//!
//! launchctl is used in its modern forms only (see `man launchctl`):
//! `bootstrap gui/<uid> <plist>`, `bootout gui/<uid>/<label>`,
//! `kickstart gui/<uid>/<label>` and `print gui/<uid>/<label>` (exit status
//! only; its output is not an API).

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};

use crate::client::Client;
use crate::config::Config;

pub const LABEL_PREFIX: &str = "dev.katamaran.daemon";

#[derive(clap::Args)]
pub struct SetupArgs {
    /// Also make the Docker context the default one (`docker context use`).
    #[arg(long)]
    pub default: bool,
    /// Suffix for the LaunchAgent label, Docker context and `kat` link.
    /// Defaults to $KATAMARAN_LABEL_SUFFIX, or one derived from
    /// $KATAMARAN_HOME when that is set.
    #[arg(long)]
    pub suffix: Option<String>,
}

#[derive(clap::Args)]
pub struct UninstallArgs {
    #[arg(long)]
    pub suffix: Option<String>,
}

/// The names one installation uses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    pub suffix: Option<String>,
}

impl Identity {
    pub fn resolve(explicit: Option<&str>) -> anyhow::Result<Identity> {
        let home = std::env::var_os("KATAMARAN_HOME").map(PathBuf::from);
        let default_home = std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".katamaran"));
        let env = std::env::var("KATAMARAN_LABEL_SUFFIX").ok();
        let suffix = match (explicit, env.as_deref().filter(|s| !s.is_empty())) {
            (Some(s), _) | (None, Some(s)) => Some(s.to_string()),
            (None, None) => match home {
                Some(h) if Some(&h) != default_home.as_ref() => Some(derive_suffix(&h)),
                _ => None,
            },
        };
        if let Some(s) = &suffix
            && (s.is_empty()
                || !s
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'))
        {
            bail!("suffix {s:?} may only contain letters, digits, - and _");
        }
        Ok(Identity { suffix })
    }

    pub fn label(&self) -> String {
        match &self.suffix {
            Some(s) => format!("{LABEL_PREFIX}.{s}"),
            None => LABEL_PREFIX.into(),
        }
    }

    pub fn context(&self) -> String {
        match &self.suffix {
            Some(s) => format!("katamaran-{s}"),
            None => "katamaran".into(),
        }
    }

    pub fn link_name(&self) -> String {
        match &self.suffix {
            Some(s) => format!("kat-{s}"),
            None => "kat".into(),
        }
    }
}

/// `~/.katamaran-app` → `app`; `/tmp/test-home-12` → `test-home-12`.
pub fn derive_suffix(home: &Path) -> String {
    let base = home
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let base = base.trim_start_matches('.');
    let base = base.strip_prefix("katamaran").unwrap_or(base);
    let s: String = base
        .trim_start_matches(['-', '_', '.'])
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    if s.is_empty() { "dev".into() } else { s }
}

fn user_home() -> anyhow::Result<PathBuf> {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .context("HOME is not set")
}

pub fn plist_path(label: &str) -> anyhow::Result<PathBuf> {
    Ok(user_home()?
        .join("Library/LaunchAgents")
        .join(format!("{label}.plist")))
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn xml_unescape(s: &str) -> String {
    s.replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&gt;", ">")
        .replace("&lt;", "<")
        .replace("&amp;", "&")
}

/// Extract the first `ProgramArguments` entry from a LaunchAgent XML plist.
fn plist_executable(text: &str) -> Option<String> {
    let after_key = text.split_once("<key>ProgramArguments</key>")?.1;
    let after_array = after_key.split_once("<array>")?.1;
    let after_start = after_array.split_once("<string>")?.1;
    let raw = after_start.split_once("</string>")?.0;
    Some(xml_unescape(raw))
}

/// The LaunchAgent: `katamaran daemon --start`, restarted after a crash
/// (not after a clean exit, so `uninstall` and `daemon.shutdown` stick),
/// with time to stop the VM on SIGTERM.
pub fn plist(
    label: &str,
    exe: &Path,
    home: Option<&Path>,
    logs: &Path,
    run_at_load: bool,
) -> String {
    let esc = |p: &Path| xml_escape(&p.to_string_lossy());
    let env = match home {
        Some(h) => format!(
            "\t<key>EnvironmentVariables</key>\n\t<dict>\n\t\t<key>KATAMARAN_HOME</key>\n\t\t<string>{}</string>\n\t</dict>\n",
            esc(h)
        ),
        None => String::new(),
    };
    let log = esc(&logs.join("launchd.log"));
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>{label}</string>
	<key>ProgramArguments</key>
	<array>
		<string>{exe}</string>
		<string>daemon</string>
		<string>--start</string>
	</array>
{env}	<key>RunAtLoad</key>
	<{run_at_load}/>
	<key>KeepAlive</key>
	<dict>
		<key>Crashed</key>
		<true/>
	</dict>
	<key>ProcessType</key>
	<string>Interactive</string>
	<key>ExitTimeOut</key>
	<integer>60</integer>
	<key>StandardOutPath</key>
	<string>{log}</string>
	<key>StandardErrorPath</key>
	<string>{log}</string>
</dict>
</plist>
"#,
        label = xml_escape(label),
        exe = esc(exe),
    )
}

static PLIST_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn atomic_write_plist(path: &Path, content: &str) -> anyhow::Result<()> {
    let parent = path
        .parent()
        .with_context(|| format!("missing parent for {}", path.display()))?;
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .context("non-utf8 plist filename")?;
    let tmp = loop {
        let n = PLIST_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!("{name}.tmp.{}.{n}", std::process::id()));
        match OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&candidate)
        {
            Ok(mut f) => {
                let res = f
                    .write_all(content.as_bytes())
                    .and_then(|()| f.sync_all())
                    .with_context(|| format!("write {}", candidate.display()));
                drop(f);
                if let Err(e) = res {
                    let _ = fs::remove_file(&candidate);
                    return Err(e);
                }
                break candidate;
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e).with_context(|| format!("create {}", candidate.display())),
        }
    };
    if let Err(e) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(e).with_context(|| format!("rename {} -> {}", tmp.display(), path.display()));
    }
    Ok(())
}

/// Point an installed LaunchAgent's RunAtLoad at `value`. launchd reads it
/// at the next login, which is exactly when it matters.
pub fn set_run_at_load(value: bool, label: Option<&str>) -> anyhow::Result<()> {
    let resolved;
    let label = match label {
        Some(l) => l,
        None => {
            resolved = Identity::resolve(None)?.label();
            &resolved
        }
    };
    let path = plist_path(label)?;
    let Ok(text) = fs::read_to_string(&path) else {
        return Ok(());
    };
    let (from, to) = if value {
        (
            "<key>RunAtLoad</key>\n\t<false/>",
            "<key>RunAtLoad</key>\n\t<true/>",
        )
    } else {
        (
            "<key>RunAtLoad</key>\n\t<true/>",
            "<key>RunAtLoad</key>\n\t<false/>",
        )
    };
    if text.contains(from) {
        atomic_write_plist(&path, &text.replace(from, to))?;
    }
    Ok(())
}

fn uid() -> u32 {
    unsafe { libc::getuid() }
}

pub fn service_target(label: &str) -> String {
    format!("gui/{}/{label}", uid())
}

/// Whether launchd has the service loaded (`launchctl print` succeeds).
pub fn is_loaded(label: &str) -> bool {
    Command::new("launchctl")
        .args(["print", &service_target(label)])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn launchctl(args: &[&str]) -> anyhow::Result<()> {
    let out = Command::new("launchctl")
        .args(args)
        .output()
        .context("run launchctl")?;
    if !out.status.success() {
        bail!(
            "launchctl {} failed ({}): {}",
            args.join(" "),
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(())
}

/// Start the installed LaunchAgent now, if there is one. Returns whether it was.
pub fn kickstart_if_installed() -> anyhow::Result<bool> {
    let label = Identity::resolve(None)?.label();
    if !is_loaded(&label) {
        return Ok(false);
    }
    launchctl(&["kickstart", &service_target(&label)])?;
    Ok(true)
}

/// Restart the installed LaunchAgent for the currently running binary, if one
/// is loaded. If the existing plist points at a different executable, rewrite
/// and reload it first (subject to `guard_unsuffixed`) so launchd starts this
/// binary rather than the old one.
pub fn restart_launchd_for_current_exe() -> anyhow::Result<bool> {
    let id = Identity::resolve(None)?;
    let label = id.label();
    if !is_loaded(&label) {
        return Ok(false);
    }
    let exe = std::env::current_exe()?.canonicalize()?;
    let plist_file = plist_path(&label)?;
    let target = service_target(&label);
    let points_here = fs::read_to_string(&plist_file)
        .ok()
        .and_then(|text| plist_executable(&text))
        .map(|p| {
            let p = PathBuf::from(p);
            p.canonicalize().unwrap_or(p) == exe
        })
        .unwrap_or(false);
    if points_here {
        launchctl(&["kickstart", "-k", &target])?;
        return Ok(true);
    }

    guard_unsuffixed(&id, &exe)?;
    let home = crate::state_dir()?;
    crate::ensure_private_state_dir(&home)?;
    let logs = home.join("logs");
    crate::ensure_private_dir(&logs)?;
    let cfg = Config::load(&home)?;
    fs::create_dir_all(plist_file.parent().unwrap())?;
    let home_env = std::env::var_os("KATAMARAN_HOME").map(|_| home.as_path());
    atomic_write_plist(
        &plist_file,
        &plist(&label, &exe, home_env, &logs, cfg.launch_at_login),
    )?;
    launchctl(&["bootout", &target])?;
    wait_unloaded(&label, Duration::from_secs(10))?;
    launchctl(&[
        "bootstrap",
        &format!("gui/{}", uid()),
        &plist_file.to_string_lossy(),
    ])?;
    if !cfg.launch_at_login {
        launchctl(&["kickstart", &target])?;
    }
    Ok(true)
}

/// Refuse to install the real label from a development build, unless asked
/// to: a build under `target/` is a development copy.
fn guard_unsuffixed(id: &Identity, exe: &Path) -> anyhow::Result<()> {
    if id.suffix.is_some() {
        return Ok(());
    }
    let dev_build = exe.components().any(|c| c.as_os_str() == "target");
    if dev_build && std::env::var_os("KATAMARAN_ALLOW_DEV_INSTALL").is_none() {
        bail!(
            "{} is a development build; refusing to install the {LABEL_PREFIX} LaunchAgent. \
             Use --suffix NAME (or set KATAMARAN_HOME), or set KATAMARAN_ALLOW_DEV_INSTALL=1",
            exe.display()
        );
    }
    Ok(())
}

pub fn setup(args: SetupArgs) -> anyhow::Result<()> {
    let id = Identity::resolve(args.suffix.as_deref())?;
    let exe = std::env::current_exe()?.canonicalize()?;
    guard_unsuffixed(&id, &exe)?;
    let home = crate::state_dir()?;
    crate::ensure_private_state_dir(&home)?;
    let logs = home.join("logs");
    crate::ensure_private_dir(&logs)?;
    let label = id.label();
    let cfg = Config::load(&home)?;

    // Remember whether the VM was active so an upgrade brings it back even when
    // `launch_at_login` is off (RunAtLoad = false). A daemon that is not
    // launchd's must also make way, or the agent's daemon would find the home
    // locked.
    let sock = crate::client::socket_path()?;
    let mut was_up = false;
    let mut running_pid = None;
    if let Ok(mut c) = Client::connect(&sock)
        && let Ok(status) = c.status()
    {
        was_up = status.state.is_active();
        running_pid = Some(status.daemon.pid);
        if status.daemon.launchd_label.as_deref() != Some(label.as_str()) {
            println!(
                "Handing the running daemon (pid {}) over to launchd",
                status.daemon.pid
            );
            c.call(&crate::api::Call::Shutdown)?;
            wait_gone(&sock, running_pid, Duration::from_secs(70))?;
            running_pid = None;
        }
    }

    let plist_file = plist_path(&label)?;
    fs::create_dir_all(plist_file.parent().unwrap())?;
    let home_env = std::env::var_os("KATAMARAN_HOME").map(|_| home.as_path());
    atomic_write_plist(
        &plist_file,
        &plist(&label, &exe, home_env, &logs, cfg.launch_at_login),
    )?;
    if is_loaded(&label) {
        launchctl(&["bootout", &service_target(&label)])?;
        wait_gone(&sock, running_pid, Duration::from_secs(70))?;
        wait_unloaded(&label, Duration::from_secs(10))?;
    }
    launchctl(&[
        "bootstrap",
        &format!("gui/{}", uid()),
        &plist_file.to_string_lossy(),
    ])?;
    if was_up && !cfg.launch_at_login {
        launchctl(&["kickstart", &service_target(&label)])?;
    }
    println!("LaunchAgent  {label} ({})", plist_file.display());

    match docker_context(&id.context(), &home.join("run/docker.sock"), args.default) {
        Ok(msg) => println!("Docker       {msg}"),
        Err(e) => println!("Docker       context not created: {e:#}"),
    }
    match link(&id.link_name(), &exe) {
        Ok(msg) => println!("CLI          {msg}"),
        Err(e) => println!("CLI          {e:#}"),
    }
    match crate::ssh::ensure_files_for(&id) {
        Ok(f) => {
            println!(
                "SSH          `ssh <machine>@{}` after adding this line at the top of ~/.ssh/config:",
                f.host
            );
            println!("               {}", f.include_line());
        }
        Err(e) => println!("SSH          not set up: {e:#}"),
    }
    Ok(())
}

pub fn uninstall(args: UninstallArgs) -> anyhow::Result<()> {
    let id = Identity::resolve(args.suffix.as_deref())?;
    let label = id.label();
    let plist_file = plist_path(&label)?;
    let sock = crate::client::socket_path()?;
    let running_pid = Client::connect(&sock)
        .ok()
        .and_then(|mut c| c.status().ok())
        .map(|s| s.daemon.pid);
    if is_loaded(&label) {
        // launchd sends SIGTERM; the daemon stops the VM before it exits.
        launchctl(&["bootout", &service_target(&label)])?;
        wait_gone(&sock, running_pid, Duration::from_secs(70))?;
        println!("Stopped and unloaded {label}");
    }
    // A daemon started by the CLI rather than launchd.
    if let Ok(mut c) = Client::connect(&sock) {
        let pid = c.status().ok().map(|s| s.daemon.pid);
        c.call(&crate::api::Call::Shutdown)?;
        wait_gone(&sock, pid, Duration::from_secs(70))?;
        println!("Stopped the daemon");
    }
    if plist_file.exists() {
        fs::remove_file(&plist_file)?;
        println!("Removed {}", plist_file.display());
    }
    match remove_docker_context(&id.context()) {
        Ok(true) => println!("Removed the Docker context {}", id.context()),
        Ok(false) => {}
        Err(e) => println!("Docker context {} not removed: {e:#}", id.context()),
    }
    if let Ok(home) = crate::state_dir()
        && let Err(e) = crate::k8s::remove_kubeconfig(&home, &id.context())
    {
        println!("Kubernetes context {} not removed: {e:#}", id.context());
    }
    let exe = std::env::current_exe()?.canonicalize()?;
    if let Some(p) = unlink(&id.link_name(), &exe)? {
        println!("Removed {}", p.display());
    }
    println!(
        "Your data stays in {}; delete that folder to remove it too.",
        crate::state_dir()?.display()
    );
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PidWait {
    Exited,
    StillAlive,
}

/// Wait until nothing answers on the daemon socket and (if known) its lock/PID has exited.
pub fn wait_gone(sock: &Path, pid: Option<u32>, timeout: Duration) -> anyhow::Result<()> {
    let deadline = Instant::now() + timeout;
    let lock_path = sock.parent().map(|p| p.join("katamaran.lock"));
    loop {
        let sock_up = Client::connect(sock).is_ok();
        let (has_lock, lock_held) = lock_path
            .as_deref()
            .map(check_lock_held)
            .unwrap_or((false, false));
        // If `katamaran.lock` exists, it is an authoritative liveness anchor
        // that avoids waiting on a recycled PID after the daemon already exited.
        if !sock_up && has_lock && !lock_held {
            return Ok(());
        }
        if !sock_up && !has_lock {
            let Some(p) = pid else {
                return Ok(());
            };
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                bail!("the daemon did not exit within {}s", timeout.as_secs());
            }
            if wait_pid_exit_slice(p, left) == PidWait::Exited {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!("the daemon did not exit within {}s", timeout.as_secs());
            }
            continue;
        }
        let now = Instant::now();
        if now >= deadline {
            bail!("the daemon did not exit within {}s", timeout.as_secs());
        }
        let step = deadline
            .saturating_duration_since(now)
            .min(Duration::from_millis(100));
        if let Some(p) = pid.filter(|_| !has_lock || lock_held) {
            let _ = wait_pid_exit_slice(p, step);
        } else {
            std::thread::sleep(step);
        }
    }
}

/// Returns `(lock_file_exists, currently_locked_by_another_process)`.
fn check_lock_held(lock_path: &Path) -> (bool, bool) {
    let f = match OpenOptions::new().read(true).open(lock_path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return (false, false),
        Err(_) => return (true, true),
    };
    let rc = unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc == 0 {
        unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_UN) };
        (true, false)
    } else {
        (true, true)
    }
}

/// Wait up to `timeout` for `pid` to exit using kqueue `EVFILT_PROC` (`NOTE_EXIT`).
fn wait_pid_exit_slice(pid: u32, timeout: Duration) -> PidWait {
    let Ok(pid_i) = i32::try_from(pid) else {
        return PidWait::Exited;
    };
    if pid_i <= 0 {
        return PidWait::Exited;
    }
    #[cfg(target_os = "macos")]
    {
        let kq_raw = unsafe { libc::kqueue() };
        if kq_raw >= 0 {
            let kq = unsafe { OwnedFd::from_raw_fd(kq_raw) };
            let kev = libc::kevent {
                ident: pid_i as libc::uintptr_t,
                filter: libc::EVFILT_PROC,
                flags: libc::EV_ADD | libc::EV_ONESHOT,
                fflags: libc::NOTE_EXIT,
                data: 0,
                udata: std::ptr::null_mut(),
            };
            let mut out: libc::kevent = unsafe { std::mem::zeroed() };
            let ts = libc::timespec {
                tv_sec: timeout.as_secs() as libc::time_t,
                tv_nsec: timeout.subsec_nanos() as libc::c_long,
            };
            let rc = unsafe { libc::kevent(kq.as_raw_fd(), &kev, 1, &mut out, 1, &ts) };
            if rc < 0 {
                if std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
                    return PidWait::Exited;
                }
            } else if rc > 0 {
                if (out.flags & libc::EV_ERROR) != 0 {
                    if out.data == libc::ESRCH as isize {
                        return PidWait::Exited;
                    }
                } else if (out.fflags & libc::NOTE_EXIT) != 0 {
                    return PidWait::Exited;
                }
            } else {
                return PidWait::StillAlive;
            }
        }
    }
    std::thread::sleep(timeout);
    if pid_alive(pid) {
        PidWait::StillAlive
    } else {
        PidWait::Exited
    }
}

fn pid_alive(pid: u32) -> bool {
    let Ok(pid) = i32::try_from(pid) else {
        return false;
    };
    if pid <= 0 {
        return false;
    }
    // Signal 0 only checks process existence without delivering a signal.
    unsafe { libc::kill(pid, 0) == 0 }
}

/// Wait until launchd finishes tearing down `label` after `bootout`.
fn wait_unloaded(label: &str, timeout: Duration) -> anyhow::Result<()> {
    let deadline = Instant::now() + timeout;
    while is_loaded(label) {
        if Instant::now() >= deadline {
            bail!(
                "{label} was still loaded in launchd after {}s",
                timeout.as_secs()
            );
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Ok(())
}

fn is_executable_file(path: &Path) -> bool {
    path.is_file()
        && fs::metadata(path)
            .map(|m| m.permissions().mode() & 0o111 != 0)
            .unwrap_or(false)
}

fn find_docker() -> PathBuf {
    let candidates = [
        Some(PathBuf::from("/opt/homebrew/bin/docker")),
        Some(PathBuf::from("/usr/local/bin/docker")),
        std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".nix-profile/bin/docker")),
        Some(PathBuf::from("/run/current-system/sw/bin/docker")),
        std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/bin/docker")),
        Some(PathBuf::from(
            "/Applications/Docker.app/Contents/Resources/bin/docker",
        )),
    ];
    for path in candidates.into_iter().flatten() {
        if is_executable_file(&path) {
            return path;
        }
    }
    PathBuf::from("docker")
}

fn docker(args: &[&str]) -> anyhow::Result<std::process::Output> {
    match Command::new("docker")
        .args(args)
        .stdin(Stdio::null())
        .output()
    {
        Ok(out) => Ok(out),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Command::new(find_docker())
            .args(args)
            .stdin(Stdio::null())
            .output()
            .context("the docker CLI is not on PATH"),
        Err(e) => Err(e).context("the docker CLI is not on PATH"),
    }
}

/// Ensure the `katamaran` Docker context exists and is set as the default.
/// No-op for suffixed/isolated homes (`KATAMARAN_HOME` / `KATAMARAN_LABEL_SUFFIX`)
/// so development copies and tests never hijack the user's Docker context.
pub fn ensure_default_docker_context() -> anyhow::Result<()> {
    let id = Identity::resolve(None)?;
    if id.suffix.is_some() {
        return Ok(());
    }
    let home = crate::state_dir()?;
    docker_context(&id.context(), &home.join("run/docker.sock"), true)?;
    Ok(())
}

fn docker_ok(args: &[&str]) -> anyhow::Result<String> {
    let out = docker(args)?;
    if !out.status.success() {
        bail!(
            "docker {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn docker_context_endpoint(sock: &Path) -> anyhow::Result<String> {
    let s = sock.to_str().context("docker socket path is not utf-8")?;
    anyhow::ensure!(
        !s.chars().any(|c| matches!(c, ',' | '\n' | '\r' | '\0')),
        "docker socket path {s:?} contains characters not allowed in a Docker context endpoint"
    );
    Ok(format!("host=unix://{s}"))
}

fn docker_context(name: &str, sock: &Path, make_default: bool) -> anyhow::Result<String> {
    let endpoint = docker_context_endpoint(sock)?;
    let exists = docker(&["context", "inspect", name])?.status.success();
    let verb = if exists { "update" } else { "create" };
    docker_ok(&[
        "context",
        verb,
        name,
        "--description",
        "katamaran",
        "--docker",
        &endpoint,
    ])?;
    if make_default {
        docker_ok(&["context", "use", name])?;
        Ok(format!("context {name} (now the default)"))
    } else {
        Ok(format!(
            "context {name}; `docker context use {name}` makes it the default, or run setup with --default"
        ))
    }
}

fn remove_docker_context(name: &str) -> anyhow::Result<bool> {
    if !docker(&["context", "inspect", name])?.status.success() {
        return Ok(false);
    }
    if docker_ok(&["context", "show"])? == name {
        docker_ok(&["context", "use", "default"])?;
        println!("The default Docker context is `default` again");
    }
    docker_ok(&["context", "rm", name])?;
    Ok(true)
}

fn bin_dir() -> anyhow::Result<PathBuf> {
    Ok(user_home()?.join(".local/bin"))
}

/// Put `name` → `exe` in ~/.local/bin, replacing only an earlier link to a
/// katamaran binary.
fn link(name: &str, exe: &Path) -> anyhow::Result<String> {
    let dir = bin_dir()?;
    if !dir.is_dir() {
        return Ok(format!(
            "{} does not exist; to use `{name}`, run: ln -s {} /usr/local/bin/{name}",
            dir.display(),
            exe.display()
        ));
    }
    let path = dir.join(name);
    match fs::read_link(&path) {
        Ok(target) if is_katamaran_link(&target, exe) => fs::remove_file(&path)?,
        Ok(target) => bail!(
            "{} already points to {}; leaving it alone",
            path.display(),
            target.display()
        ),
        Err(_) if path.exists() => bail!("{} exists; leaving it alone", path.display()),
        Err(_) => {}
    }
    std::os::unix::fs::symlink(exe, &path).with_context(|| format!("link {}", path.display()))?;
    Ok(format!("{} -> {}", path.display(), exe.display()))
}

fn unlink(name: &str, exe: &Path) -> anyhow::Result<Option<PathBuf>> {
    let path = bin_dir()?.join(name);
    match fs::read_link(&path) {
        Ok(target) if is_katamaran_link(&target, exe) => {
            fs::remove_file(&path)?;
            Ok(Some(path))
        }
        _ => Ok(None),
    }
}

fn is_katamaran_link(target: &Path, exe: &Path) -> bool {
    target == exe
        || fs::canonicalize(target).ok().as_deref() == Some(exe)
        || (fs::metadata(target).is_err() && target.file_name().is_some_and(|n| n == "katamaran"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_suffixes() {
        assert_eq!(derive_suffix(Path::new("/Users/me/.katamaran-app")), "app");
        assert_eq!(
            derive_suffix(Path::new("/x/target/test-home-42")),
            "test-home-42"
        );
        assert_eq!(derive_suffix(Path::new("/x/.katamaran")), "dev");
        assert_eq!(derive_suffix(Path::new("/x/My Home")), "my-home");
    }

    #[test]
    fn names_follow_the_suffix() {
        let real = Identity { suffix: None };
        assert_eq!(real.label(), "dev.katamaran.daemon");
        assert_eq!(real.context(), "katamaran");
        assert_eq!(real.link_name(), "kat");
        let dev = Identity {
            suffix: Some("app".into()),
        };
        assert_eq!(dev.label(), "dev.katamaran.daemon.app");
        assert_eq!(dev.context(), "katamaran-app");
        assert_eq!(dev.link_name(), "kat-app");
    }

    #[test]
    fn refuses_unsuffixed_dev_installs() {
        let real = Identity { suffix: None };
        let dev_exe = Path::new("/Users/me/src/katamaran/target/release/katamaran");
        if std::env::var_os("KATAMARAN_ALLOW_DEV_INSTALL").is_none() {
            assert!(guard_unsuffixed(&real, dev_exe).is_err());
        }
        assert!(
            guard_unsuffixed(
                &real,
                Path::new("/Applications/Katamaran.app/Contents/MacOS/katamaran")
            )
            .is_ok()
        );
        let dev = Identity {
            suffix: Some("x".into()),
        };
        assert!(guard_unsuffixed(&dev, dev_exe).is_ok());
    }

    #[test]
    fn generates_a_valid_plist() {
        let p = plist(
            "dev.katamaran.daemon.t",
            Path::new("/opt/k&k/katamaran"),
            Some(Path::new("/tmp/home")),
            Path::new("/tmp/home/logs"),
            true,
        );
        assert!(p.contains("<string>dev.katamaran.daemon.t</string>"));
        assert!(p.contains("<string>/opt/k&amp;k/katamaran</string>"));
        assert!(p.contains("<key>KATAMARAN_HOME</key>\n\t\t<string>/tmp/home</string>"));
        assert!(p.contains("<key>RunAtLoad</key>\n\t<true/>"));
        assert!(p.contains("<key>Crashed</key>\n\t\t<true/>"));
        assert!(p.contains("<string>/tmp/home/logs/launchd.log</string>"));
        // plutil is the reference parser for launchd plists.
        let dir = std::env::temp_dir().join(format!("kat-plist-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let f = dir.join("t.plist");
        fs::write(&f, &p).unwrap();
        let out = Command::new("plutil")
            .arg("-lint")
            .arg(&f)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stdout)
        );
        let json = Command::new("plutil")
            .args(["-convert", "json", "-o", "-"])
            .arg(&f)
            .output()
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&json.stdout).unwrap();
        assert_eq!(v["ProgramArguments"][1], "daemon");
        assert_eq!(v["KeepAlive"]["Crashed"], true);
        assert_eq!(v["ExitTimeOut"], 60);
        fs::remove_dir_all(&dir).unwrap();

        let no_home = plist("l", Path::new("/k"), None, Path::new("/l"), false);
        assert!(!no_home.contains("EnvironmentVariables"));
        assert!(no_home.contains("<key>RunAtLoad</key>\n\t<false/>"));
        assert_eq!(plist_executable(&p).as_deref(), Some("/opt/k&k/katamaran"));
        assert_eq!(plist_executable(&no_home).as_deref(), Some("/k"));
        assert_eq!(plist_executable("<plist></plist>"), None);
    }

    #[test]
    fn pid_alive_handles_edge_cases() {
        assert!(!pid_alive(0));
        assert!(!pid_alive(u32::MAX));
        assert!(pid_alive(std::process::id()));
        // Non-existent socket with no PID returns immediately.
        let sock = std::env::temp_dir().join(format!("kat-missing-{}.sock", std::process::id()));
        wait_gone(&sock, None, Duration::from_secs(1)).unwrap();

        // Released `katamaran.lock` lets wait_gone return even if the recorded PID
        // was recycled to an unrelated live process (simulated by our own PID).
        let dir = std::env::temp_dir().join(format!("kat-wait-gone-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let lock_file = dir.join("katamaran.lock");
        let lock_sock = dir.join("daemon.sock");
        let guard = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_file)
            .unwrap();
        assert_eq!(unsafe { libc::flock(guard.as_raw_fd(), libc::LOCK_EX) }, 0);
        assert!(
            wait_gone(
                &lock_sock,
                Some(std::process::id()),
                Duration::from_millis(80)
            )
            .is_err()
        );
        drop(guard);
        wait_gone(&lock_sock, Some(std::process::id()), Duration::from_secs(1)).unwrap();

        // Without katamaran.lock, wait_gone tracks a child PID exit promptly via EVFILT_PROC.
        let _ = fs::remove_file(&lock_file);
        let mut child = Command::new("sleep")
            .arg("0.05")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let cpid = child.id();
        wait_gone(&lock_sock, Some(cpid), Duration::from_secs(2)).unwrap();
        let _ = child.wait();

        // is_executable_file requires at least one execute bit.
        let non_exec = dir.join("docker-noexec");
        fs::write(&non_exec, b"#!/bin/sh\n").unwrap();
        fs::set_permissions(&non_exec, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(!is_executable_file(&non_exec));
        fs::set_permissions(&non_exec, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(is_executable_file(&non_exec));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn hardens_docker_context_plist_writes_and_symlink_identity() {
        use std::os::unix::fs::PermissionsExt;

        assert_eq!(
            docker_context_endpoint(Path::new("/tmp/kat/run/docker.sock")).unwrap(),
            "host=unix:///tmp/kat/run/docker.sock"
        );
        for bad in [
            "/tmp/a,b/docker.sock",
            "/tmp/a\nb/docker.sock",
            "/tmp/a\rb/docker.sock",
            "/tmp/a\0b/docker.sock",
        ] {
            assert!(docker_context_endpoint(Path::new(bad)).is_err(), "{bad:?}");
        }

        let dir = std::env::temp_dir().join(format!("kat-setup-hardening-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let our_exe = dir.join("katamaran");
        let other_dir = dir.join("other");
        fs::create_dir_all(&other_dir).unwrap();
        let other_exe = other_dir.join("katamaran");
        fs::write(&our_exe, b"").unwrap();
        fs::write(&other_exe, b"").unwrap();
        let our_canon = our_exe.canonicalize().unwrap();
        assert!(is_katamaran_link(&our_canon, &our_canon));
        assert!(!is_katamaran_link(&other_exe, &our_canon));

        let dangling_link = dir.join("kat-dangling");
        std::os::unix::fs::symlink(Path::new("/nonexistent/katamaran"), &dangling_link).unwrap();
        let dangling_target = fs::read_link(&dangling_link).unwrap();
        assert!(is_katamaran_link(&dangling_target, &our_canon));
        assert!(!is_katamaran_link(
            Path::new("/nonexistent/other-binary"),
            &our_canon
        ));

        let other_link = dir.join("kat-other");
        std::os::unix::fs::symlink(&other_exe, &other_link).unwrap();
        let other_target = fs::read_link(&other_link).unwrap();
        assert!(!is_katamaran_link(&other_target, &our_canon));

        let plist_path = dir.join("test.plist");
        atomic_write_plist(&plist_path, "<plist/>").unwrap();
        assert_eq!(
            fs::metadata(&plist_path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(fs::read_to_string(&plist_path).unwrap(), "<plist/>");
        let _ = fs::remove_dir_all(&dir);
    }
}
