mod amd64;
mod api;
mod autofwd;
mod boot;
mod cli;
mod client;
mod config;
mod daemon;
mod fsevents;
mod fswatch;
mod k8s;
mod k8s_cli;
mod lifecycle;
mod machine_cli;
mod machines;
mod net;
mod nfs;
mod power;
mod run;
mod runtime;
mod setup;
mod skill;
mod sparse;
mod ssh;
mod state;
mod vm;
mod vm_cli;

use std::path::PathBuf;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "katamaran",
    about = "Docker in a lightweight Linux VM",
    version
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start the VM (and the daemon if needed); wait until Docker is ready.
    Start(cli::StartArgs),
    /// Stop the VM; the daemon keeps running.
    Stop,
    /// Stop, then start the VM, applying changed settings.
    Restart(cli::StartArgs),
    /// Show the VM's state, resources, Docker, files and ports.
    Status(cli::StatusArgs),
    /// Print the daemon's or the guest's log.
    Logs(cli::LogsArgs),
    /// Read or change settings (applied at the next start).
    #[command(subcommand)]
    Config(cli::ConfigCmd),
    /// Install the LaunchAgent, the Docker context and the `kat` link.
    Setup(setup::SetupArgs),
    /// Manage the coding-agent skill (`show`, `setup`, `status`, `remove`).
    #[command(subcommand)]
    Skill(skill::SkillCmd),
    /// Ensure the `katamaran` Docker context exists and is the default.
    #[command(hide = true)]
    UseContext,
    /// Remove what `setup` installed (your data stays).
    Uninstall(setup::UninstallArgs),
    /// Create, list, start, stop and delete Linux machines.
    #[command(subcommand)]
    Machine(machine_cli::MachineCmd),
    /// Manage the optional single-node Kubernetes (k3s) cluster.
    #[command(subcommand, visible_alias = "kubernetes")]
    K8s(k8s_cli::K8sCmd),
    /// Open a root shell or run commands inside the Linux VM itself.
    #[command(subcommand)]
    Vm(vm_cli::VmCmd),
    /// Internal ordered blocking-output relay helper for `kat vm shell`/`exec`.
    #[command(hide = true)]
    VmIoRelay,
    /// Internal stdin relay helper for `kat vm exec`.
    #[command(hide = true)]
    VmStdinRelay,
    /// Open a shell (or run a command) in a Linux machine.
    Shell(machine_cli::ShellArgs),
    /// SSH into a Linux machine through the katamaran SSH config.
    Ssh(machine_cli::SshArgs),
    /// The SSH server for `ssh <machine>@katamaran` (the ProxyCommand).
    #[command(hide = true)]
    SshProxy,
    /// Print the CLI's and the daemon's versions.
    Version,
    /// Run the background daemon that owns the VM (launchd runs this).
    Daemon(daemon::DaemonArgs),
    /// Run the VM in the foreground with Docker, until Ctrl-C.
    Run(run::RunArgs),
    /// Pack a sparse disk image for the app bundle.
    #[command(hide = true)]
    PackImage(sparse::PackArgs),
    /// Boot a throwaway VM, report per-stage boot timings and shut it down.
    DebugBoot(boot::BootArgs),
}

fn main() -> std::process::ExitCode {
    // Fast-path the internal ordered I/O relay helper before clap parsing so
    // it adds minimal startup overhead and never touches stdout/stderr (0/1/2).
    match std::env::args_os()
        .nth(1)
        .as_deref()
        .and_then(|a| a.to_str())
    {
        Some("vm-io-relay") => vm_cli::run_io_relay_helper(),
        Some("vm-stdin-relay") => vm_cli::run_stdin_relay_helper(),
        _ => {}
    }
    let res = match Cli::parse().command {
        Command::Start(args) => cli::start(args),
        Command::Stop => cli::stop(),
        Command::Restart(args) => cli::restart(args),
        Command::Status(args) => cli::status(args),
        Command::Logs(args) => cli::logs(args),
        Command::Config(cmd) => cli::config(cmd),
        Command::Setup(args) => setup::setup(args),
        Command::Skill(cmd) => skill::run(cmd),
        Command::UseContext => setup::ensure_default_docker_context(),
        Command::Uninstall(args) => setup::uninstall(args),
        Command::Machine(cmd) => machine_cli::machine(cmd),
        Command::K8s(cmd) => k8s_cli::run(cmd),
        Command::Vm(cmd) => vm_cli::run(cmd),
        Command::VmIoRelay => vm_cli::run_io_relay_helper(),
        Command::VmStdinRelay => vm_cli::run_stdin_relay_helper(),
        Command::Shell(args) => machine_cli::shell(args),
        Command::Ssh(args) => machine_cli::ssh(args),
        Command::SshProxy => ssh::proxy(),
        Command::Version => cli::version(),
        Command::Daemon(args) => daemon::daemon(args),
        Command::Run(args) => run::run(args),
        Command::PackImage(args) => sparse::pack_cmd(args),
        Command::DebugBoot(args) => boot::debug_boot(args),
    };
    match res {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) if e.downcast_ref::<k8s_cli::ReportedError>().is_some() => {
            std::process::ExitCode::FAILURE
        }
        Err(e) => {
            let _ =
                std::io::Write::write_fmt(&mut std::io::stderr(), format_args!("Error: {e:?}\n"));
            std::process::ExitCode::FAILURE
        }
    }
}

/// The root of all host-side state: `$KATAMARAN_HOME`, or `~/.katamaran`.
pub fn state_dir() -> anyhow::Result<PathBuf> {
    if let Some(dir) = std::env::var_os("KATAMARAN_HOME") {
        return Ok(PathBuf::from(dir));
    }
    let home = std::env::var_os("HOME").ok_or_else(|| anyhow::anyhow!("HOME is not set"))?;
    Ok(PathBuf::from(home).join(".katamaran"))
}

/// Ensure the Katamaran state root directory exists, is owned by the current
/// effective user, and has no group/other permissions (`0o700`). Allows an
/// intentional user-owned symlink (e.g., `~/.katamaran` relocated to another
/// volume) while rejecting symlinks owned by other users.
pub fn ensure_private_state_dir(path: &std::path::Path) -> anyhow::Result<()> {
    use anyhow::Context;
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};

    let euid = unsafe { libc::geteuid() };
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            anyhow::ensure!(
                meta.uid() == euid,
                "{} belongs to another user",
                path.display()
            );
            if meta.file_type().is_symlink() {
                let target_meta = std::fs::metadata(path)
                    .with_context(|| format!("inspect {}", path.display()))?;
                anyhow::ensure!(
                    target_meta.is_dir(),
                    "{} is not a directory",
                    path.display()
                );
                anyhow::ensure!(
                    target_meta.uid() == euid,
                    "{} target belongs to another user",
                    path.display()
                );
                if (target_meta.mode() & 0o077) != 0 {
                    let tightened = target_meta.mode() & 0o700;
                    std::fs::set_permissions(path, std::fs::Permissions::from_mode(tightened))
                        .with_context(|| format!("chmod {tightened:04o} {}", path.display()))?;
                }
                return Ok(());
            }
            anyhow::ensure!(
                meta.file_type().is_dir(),
                "{} is not a directory",
                path.display()
            );
            if (meta.mode() & 0o077) != 0 {
                let tightened = meta.mode() & 0o700;
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(tightened))
                    .with_context(|| format!("chmod {tightened:04o} {}", path.display()))?;
            }
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let mut builder = std::fs::DirBuilder::new();
            builder.recursive(true).mode(0o700);
            if let Err(err) = builder.create(path)
                && err.kind() != std::io::ErrorKind::AlreadyExists
            {
                return Err(err).with_context(|| format!("create {}", path.display()));
            }
            let meta = std::fs::symlink_metadata(path)
                .with_context(|| format!("inspect {}", path.display()))?;
            anyhow::ensure!(
                meta.file_type().is_dir(),
                "{} is not a directory",
                path.display()
            );
            anyhow::ensure!(
                meta.uid() == euid,
                "{} belongs to another user",
                path.display()
            );
            if (meta.mode() & 0o077) != 0 {
                let tightened = meta.mode() & 0o700;
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(tightened))
                    .with_context(|| format!("chmod {tightened:04o} {}", path.display()))?;
            }
            Ok(())
        }
        Err(e) => Err(e).with_context(|| format!("inspect {}", path.display())),
    }
}

/// Atomically create a private (`0o700`) directory (rejecting symlinks and
/// non-directories, verifying ownership by `geteuid()`, and tightening mode).
pub fn ensure_private_dir(path: &std::path::Path) -> anyhow::Result<()> {
    use anyhow::Context;
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};

    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true).mode(0o700);
    if let Err(e) = builder.create(path)
        && e.kind() != std::io::ErrorKind::AlreadyExists
    {
        return Err(e).with_context(|| format!("create {}", path.display()));
    }
    let meta =
        std::fs::symlink_metadata(path).with_context(|| format!("inspect {}", path.display()))?;
    anyhow::ensure!(
        meta.file_type().is_dir(),
        "{} is not a directory",
        path.display()
    );
    let euid = unsafe { libc::geteuid() };
    anyhow::ensure!(
        meta.uid() == euid,
        "{} belongs to another user",
        path.display()
    );
    if (meta.mode() & 0o077) != 0 {
        let tightened = meta.mode() & 0o700;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(tightened))
            .with_context(|| format!("chmod {tightened:04o} {}", path.display()))?;
    }
    Ok(())
}

/// Verify via `getpeereid` that a host Unix domain socket peer runs as the
/// current effective UID.
pub fn peer_is_current_user(conn: &std::os::unix::net::UnixStream) -> bool {
    use std::os::fd::AsRawFd;
    peer_is_uid(conn.as_raw_fd(), unsafe { libc::geteuid() })
}

fn peer_is_uid(fd: std::os::fd::RawFd, expected_uid: libc::uid_t) -> bool {
    let mut uid: libc::uid_t = 0;
    let mut gid: libc::gid_t = 0;
    let rc = unsafe { libc::getpeereid(fd, &mut uid, &mut gid) };
    rc == 0 && uid == expected_uid
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::os::unix::net::UnixStream;

    #[test]
    fn ensure_private_dir_creates_0700_tightens_existing_and_rejects_symlinks() {
        let base = std::env::temp_dir().join(format!("kat-priv-dir-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let nested = base.join("run/debug-boot-1");
        ensure_private_dir(&nested).unwrap();
        assert_eq!(
            std::fs::symlink_metadata(&base)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::symlink_metadata(&nested)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );

        // Tightens overly permissive existing directory.
        std::fs::set_permissions(&nested, std::fs::Permissions::from_mode(0o755)).unwrap();
        ensure_private_dir(&nested).unwrap();
        assert_eq!(
            std::fs::symlink_metadata(&nested)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );

        // Rejects symlink for strict private dir, while state dir allows user-owned symlink.
        let link = base.join("link");
        symlink(&nested, &link).unwrap();
        assert!(ensure_private_dir(&link).is_err());
        ensure_private_state_dir(&link).unwrap();

        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn peer_is_current_user_accepts_same_uid_and_rejects_mismatch() {
        use std::os::fd::AsRawFd;
        let (a, _b) = UnixStream::pair().unwrap();
        assert!(peer_is_current_user(&a));
        let euid = unsafe { libc::geteuid() };
        assert!(!peer_is_uid(a.as_raw_fd(), euid.wrapping_add(1)));
        assert!(!peer_is_uid(-1, euid));
    }
}
