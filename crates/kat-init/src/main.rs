//! Guest PID 1. Mounts the basic filesystems, dials the host over vsock,
//! announces itself with `Hello` and serves the control channel. If the host
//! connection goes away the VM powers off, so a crashed host never leaves an
//! orphan VM.

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
mod autofwd;
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
mod containerd_grpc;
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
mod disk;
#[cfg(target_os = "linux")]
mod linux;
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
mod nofile;
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
mod oci_rewrite;
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
mod unix_connect;

#[cfg(target_os = "linux")]
use linux::RMTREE_HELPER_ARG;
#[cfg(not(target_os = "linux"))]
const RMTREE_HELPER_ARG: &str = "rmtree";

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Subcommand {
    Nfsd,
    VmExecProbe,
    Rmtree,
    Unknown,
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn classify_subcommand(arg: Option<&str>) -> Subcommand {
    match arg {
        Some("nfsd") => Subcommand::Nfsd,
        Some("vm-exec-probe") => Subcommand::VmExecProbe,
        Some(RMTREE_HELPER_ARG) => Subcommand::Rmtree,
        _ => Subcommand::Unknown,
    }
}

#[cfg(target_os = "linux")]
fn main() {
    if std::process::id() != 1 {
        let arg = std::env::args().nth(1);
        match classify_subcommand(arg.as_deref()) {
            Subcommand::Nfsd => linux::nfs::main(),
            Subcommand::VmExecProbe => linux::vm_exec::probe_main(),
            Subcommand::Rmtree => linux::rmtree_main(),
            Subcommand::Unknown => {
                eprintln!(
                    "kat-init: must run as PID 1 (unexpected subcommand: {})",
                    arg.as_deref().unwrap_or("<none>")
                );
                std::process::exit(2);
            }
        }
    }
    linux::run()
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("kat-init only runs inside the Linux guest");
    std::process::exit(1);
}

#[cfg(test)]
mod tests {
    use super::{RMTREE_HELPER_ARG, Subcommand, classify_subcommand};

    #[test]
    fn non_pid1_subcommand_classification_rejects_missing_and_unknown() {
        assert_eq!(classify_subcommand(Some("nfsd")), Subcommand::Nfsd);
        assert_eq!(
            classify_subcommand(Some("vm-exec-probe")),
            Subcommand::VmExecProbe
        );
        assert_eq!(
            classify_subcommand(Some(RMTREE_HELPER_ARG)),
            Subcommand::Rmtree
        );
        assert_eq!(classify_subcommand(None), Subcommand::Unknown);
        assert_eq!(classify_subcommand(Some("")), Subcommand::Unknown);
        assert_eq!(classify_subcommand(Some("bogus")), Subcommand::Unknown);
    }
}
