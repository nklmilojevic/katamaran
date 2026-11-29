use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

use crate::linux::reaper::{BoundedOutput, Reaper, RunBoundedOpts};
use crate::linux::service::CONTAINERD_SOCKET;
use crate::linux::{shutdown, sys};

use super::images::ctr::{ctr_error_detail, parse_ctr_image_refs, run_ctr_k8s};
use super::images::purge::format_remaining_ids;
use super::{
    CONTAINERD_PROBE_TIMEOUT, CONTAINERD_RPC_WAIT_TIMEOUT, DATA_DIR, IMAGE_LS_TIMEOUT,
    K8S_TASK_STATE_DIR, LEGACY_KUBELET_DIR, PROGRESS_HEARTBEAT_INTERVAL, SHUTTING_DOWN,
    guard_cleanup_command, log, workload_cleanup_cut_off,
};

pub(super) fn detach_strict_submounts(
    strict_prefixes: &[&str],
    inclusive_prefixes: &[&str],
) -> Result<(), String> {
    let text = fs::read_to_string("/proc/self/mountinfo")
        .map_err(|e| format!("read /proc/self/mountinfo: {e}"))?;
    let mut failures = Vec::new();
    for mp in sys::submounts_for_shutdown(&text, strict_prefixes, inclusive_prefixes) {
        if let Err(e) = sys::umount_detach(&mp) {
            failures.push(e.to_string());
        }
    }
    let after = fs::read_to_string("/proc/self/mountinfo")
        .map_err(|e| format!("re-read /proc/self/mountinfo: {e}"))?;
    let remaining = sys::submounts_for_shutdown(&after, strict_prefixes, inclusive_prefixes);
    if remaining.is_empty() {
        return Ok(());
    }
    Err(format!(
        "mounts still active ({}): {}",
        remaining.join(", "),
        failures.join("; ")
    ))
}

/// Lazily detach any mounts left under the k3s data (strictly nested submounts,
/// preserving `DATA_DIR` itself for `unmount_data`) and legacy kubelet
/// directories and `k8s.io` task rootfs mounts (for example when cleanup was
/// cut off by [`abandon_shutdown_stop`]) so the data disk can unmount cleanly.
/// Called by the shutdown sequence after the process sweep; `MNT_DETACH`
/// never blocks on busy mounts and no lock is taken.
pub fn detach_mounts_for_shutdown() -> String {
    let text = match fs::read_to_string("/proc/self/mountinfo") {
        Ok(t) => t,
        Err(e) => return format!("read /proc/self/mountinfo: {e}"),
    };
    let mounts = sys::submounts_for_shutdown(
        &text,
        &[DATA_DIR],
        &[LEGACY_KUBELET_DIR, K8S_TASK_STATE_DIR],
    );
    let mut failed = 0usize;
    for mp in &mounts {
        if let Err(e) = sys::umount_detach(mp) {
            log(&format!("shutdown: {e}"));
            failed += 1;
        }
    }
    format!("{} detached, {failed} failed", mounts.len() - failed)
}

/// Stop and remove `k8s.io` tasks and containers one `ctr` call at a time.
/// `abort` is checked before every call so a caller holding `op_lock` (reset
/// preflight) stops issuing commands as soon as the VM starts shutting down.
fn stop_k8s_containers_with_progress(
    reaper: &Reaper,
    abort: &dyn Fn() -> bool,
    progress: &mut dyn FnMut(&str),
) {
    let mut last_beat = Instant::now();
    let mut maybe_beat = |msg: &str| {
        if last_beat.elapsed() >= PROGRESS_HEARTBEAT_INTERVAL {
            progress(msg);
            last_beat = Instant::now();
        }
    };
    // Every `ctr` call goes through here, so `abort` is checked immediately
    // before each command is spawned and none starts once it is set.
    let ctr = |args: &[&str], timeout: Duration| -> Option<String> {
        if abort() {
            return None;
        }
        let mut cmd = Command::new("/usr/bin/ctr");
        guard_cleanup_command(&mut cmd)
            .args(["-a", CONTAINERD_SOCKET, "-n", "k8s.io"])
            .args(args);
        match reaper.run_bounded(&mut cmd, RunBoundedOpts::new(timeout)) {
            Ok(out) if out.code == 0 => Some(out.stdout_lossy()),
            _ => Some(String::new()),
        }
    };
    let ids = |out: &str| -> Vec<String> {
        out.lines()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect()
    };

    let Some(tasks) = ctr(&["tasks", "ls", "-q"], Duration::from_secs(10)) else {
        return;
    };
    let tasks = ids(&tasks);
    for id in &tasks {
        maybe_beat("stopping k8s.io tasks");
        let _ = ctr(
            &["tasks", "kill", "-a", "-s", "SIGTERM", id],
            Duration::from_secs(5),
        );
    }
    if !tasks.is_empty() {
        if abort() {
            return;
        }
        thread::sleep(Duration::from_millis(500));
    }
    for id in &tasks {
        maybe_beat("removing k8s.io tasks");
        let _ = ctr(
            &["tasks", "kill", "-a", "-s", "SIGKILL", id],
            Duration::from_secs(5),
        );
        let _ = ctr(&["tasks", "rm", "-f", id], Duration::from_secs(5));
    }
    let Some(containers) = ctr(&["containers", "ls", "-q"], Duration::from_secs(10)) else {
        return;
    };
    for id in ids(&containers) {
        maybe_beat("removing k8s.io containers");
        let _ = ctr(&["containers", "rm", &id], Duration::from_secs(5));
    }
}

/// Stop and remove Kubernetes tasks/containers in the shared containerd
/// `k8s.io` namespace and tear down CNI interfaces, kube-proxy nftables rules,
/// and kubelet/data-dir mounts without touching Docker's `moby` namespace.
pub(super) fn stop_k8s_workloads(reaper: &Reaper) {
    stop_k8s_workloads_with_progress(reaper, &mut |_| {});
}

pub(super) fn stop_k8s_workloads_with_progress(reaper: &Reaper, progress: &mut dyn FnMut(&str)) {
    let cut_off = workload_cleanup_cut_off;
    stop_k8s_containers_with_progress(reaper, &cut_off, progress);
    for iface in ["cni0", "flannel.1"] {
        if cut_off() {
            return;
        }
        let mut del = Command::new("/sbin/ip");
        guard_cleanup_command(&mut del).args(["link", "delete", iface]);
        let _ = reaper.run_bounded(&mut del, RunBoundedOpts::new(Duration::from_secs(5)));
    }
    let nft_bin = [
        "/usr/sbin/nft",
        "/sbin/nft",
        "/usr/bin/nft",
        "/var/lib/katamaran/k3s/data/current/bin/nft",
    ]
    .into_iter()
    .find(|p| Path::new(p).is_file())
    .unwrap_or("nft");
    for family in ["ip", "ip6"] {
        if cut_off() {
            return;
        }
        let mut del = Command::new(nft_bin);
        guard_cleanup_command(&mut del).args(["delete", "table", family, "kube-proxy"]);
        let _ = reaper.run_bounded(&mut del, RunBoundedOpts::new(Duration::from_secs(5)));
    }
    if cut_off() {
        return;
    }
    // Lazy detach: a plain umount can block forever on an unreachable pod
    // volume (e.g. NFS) while the caller holds `op_lock`.
    if let Err(e) = detach_strict_submounts(&[DATA_DIR], &[LEGACY_KUBELET_DIR]) {
        log(&format!("cleanup mounts: {e}"));
    }
}

pub(super) fn wait_containerd() -> Result<(), String> {
    wait_containerd_with_progress(&mut |_| {})
}

fn wait_containerd_with_progress(progress: &mut dyn FnMut(&str)) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut last_beat = Instant::now();
    while Instant::now() < deadline {
        if SHUTTING_DOWN.load(Ordering::SeqCst) {
            return Err("aborted: VM is shutting down".into());
        }
        let attempt_deadline = (Instant::now() + Duration::from_millis(250)).min(deadline);
        if shutdown::connect_unix_until(CONTAINERD_SOCKET, attempt_deadline).is_some() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            break;
        }
        if last_beat.elapsed() >= PROGRESS_HEARTBEAT_INTERVAL {
            progress("waiting for containerd");
            last_beat = Instant::now();
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            break;
        }
        thread::sleep(rem.min(Duration::from_millis(50)));
    }
    Err(format!("containerd socket {CONTAINERD_SOCKET} not ready"))
}

/// Wait until containerd answers gRPC RPCs (`ctr version`) within
/// `total_timeout`. Retries fast non-zero exits (e.g. startup races right
/// after the socket is bound), while returning immediately on VM shutdown or
/// probe timeouts/spawn errors (e.g. a listening-but-hung daemon).
pub(super) fn wait_containerd_rpc_with<S, R>(
    shutting_down: S,
    total_timeout: Duration,
    probe_timeout: Duration,
    mut run: R,
    progress: &mut dyn FnMut(&str),
) -> Result<(), String>
where
    S: Fn() -> bool,
    R: FnMut(&[&str], Duration, Option<&mut dyn FnMut()>) -> Result<BoundedOutput, String>,
{
    let deadline = Instant::now() + total_timeout;
    let mut last_beat = Instant::now();
    let mut last_err: Option<String> = None;
    let msg = "waiting for containerd";
    loop {
        if shutting_down() {
            return Err("aborted: VM is shutting down".into());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        let attempt_timeout = remaining.min(probe_timeout);
        let mut beat = || {
            progress(msg);
            last_beat = Instant::now();
        };
        let out = run(&["version"], attempt_timeout, Some(&mut beat))?;
        if out.code == 0 {
            return Ok(());
        }
        let stdout = out.stdout_lossy();
        let stderr = out.stderr_lossy();
        last_err = Some(format!(
            "containerd RPC not ready (ctr version): {}",
            ctr_error_detail(&stdout, &stderr)
        ));
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        if last_beat.elapsed() >= PROGRESS_HEARTBEAT_INTERVAL {
            progress(msg);
            last_beat = Instant::now();
        }
        thread::sleep(remaining.min(Duration::from_millis(100)));
    }
    Err(last_err.unwrap_or_else(|| "containerd RPC not ready (ctr version): timed out".into()))
}

pub(super) fn verify_no_k8s_workloads_with<S, R>(
    shutting_down: S,
    mut run: R,
    progress: &mut dyn FnMut(&str),
) -> Result<(), String>
where
    S: Fn() -> bool,
    R: FnMut(&[&str], Duration, Option<&mut dyn FnMut()>) -> Result<BoundedOutput, String>,
{
    if shutting_down() {
        return Err("aborted: VM is shutting down".into());
    }
    let msg = "verifying k8s.io tasks and containers are stopped";
    progress(msg);
    let mut beat = || progress(msg);
    let tasks_out = run(&["tasks", "ls", "-q"], IMAGE_LS_TIMEOUT, Some(&mut beat))?;
    let tasks_stdout = tasks_out.stdout_lossy();
    let tasks_stderr = tasks_out.stderr_lossy();
    if tasks_out.code != 0 {
        return Err(format!(
            "ctr tasks ls (k8s.io) failed: {}",
            ctr_error_detail(&tasks_stdout, &tasks_stderr)
        ));
    }
    if tasks_out.stdout_truncated {
        return Err(
            "ctr tasks ls (k8s.io) output exceeded capture limit; refusing to reset".into(),
        );
    }
    let remaining_tasks = parse_ctr_image_refs(&tasks_stdout);
    if !remaining_tasks.is_empty() {
        return Err(format!(
            "Kubernetes workloads survived the stop: {} task(s) still remain in k8s.io ({}); refusing to reset",
            remaining_tasks.len(),
            format_remaining_ids(&remaining_tasks)
        ));
    }

    if shutting_down() {
        return Err("aborted: VM is shutting down".into());
    }
    let mut beat = || progress(msg);
    let containers_out = run(
        &["containers", "ls", "-q"],
        IMAGE_LS_TIMEOUT,
        Some(&mut beat),
    )?;
    let containers_stdout = containers_out.stdout_lossy();
    let containers_stderr = containers_out.stderr_lossy();
    if containers_out.code != 0 {
        return Err(format!(
            "ctr containers ls (k8s.io) failed: {}",
            ctr_error_detail(&containers_stdout, &containers_stderr)
        ));
    }
    if containers_out.stdout_truncated {
        return Err(
            "ctr containers ls (k8s.io) output exceeded capture limit; refusing to reset".into(),
        );
    }
    let remaining_containers = parse_ctr_image_refs(&containers_stdout);
    if !remaining_containers.is_empty() {
        return Err(format!(
            "Kubernetes workloads survived the stop: {} container(s) still remain in k8s.io ({}); refusing to reset",
            remaining_containers.len(),
            format_remaining_ids(&remaining_containers)
        ));
    }
    Ok(())
}

/// Verify containerd is not just listening on its socket but answering gRPC
/// RPCs, stop any lingering `k8s.io` containers from an unclean shutdown, and
/// confirm no tasks/containers remain — all before detaching active cluster data.
/// Refuses (keeping cluster data) unless containerd answers and confirms no
/// `k8s.io` workload survived the stop: with containerd down, pod shims may
/// still be running and using the data that reset would delete.
pub(super) fn preflight_containerd_for_reset(
    reaper: &Reaper,
    progress: &mut dyn FnMut(&str),
) -> Result<(), String> {
    preflight_containerd_checks(reaper, progress).map_err(|e| {
        if e.starts_with("aborted:") {
            e
        } else {
            format!(
                "{e}; cluster data was left intact (restart the VM with `kat restart` and retry the reset)"
            )
        }
    })
}

fn preflight_containerd_checks(
    reaper: &Reaper,
    progress: &mut dyn FnMut(&str),
) -> Result<(), String> {
    wait_containerd_with_progress(progress)?;
    wait_containerd_rpc_with(
        || SHUTTING_DOWN.load(Ordering::SeqCst),
        CONTAINERD_RPC_WAIT_TIMEOUT,
        CONTAINERD_PROBE_TIMEOUT,
        |args, timeout, on_wait| run_ctr_k8s(reaper, args, timeout, on_wait),
        progress,
    )?;
    if SHUTTING_DOWN.load(Ordering::SeqCst) {
        return Err("aborted: VM is shutting down".into());
    }
    progress("stopping lingering k8s.io containers");
    let shutting_down = || SHUTTING_DOWN.load(Ordering::SeqCst);
    stop_k8s_containers_with_progress(reaper, &shutting_down, progress);
    if shutting_down() {
        return Err("aborted: VM is shutting down".into());
    }
    verify_no_k8s_workloads_with(
        || SHUTTING_DOWN.load(Ordering::SeqCst),
        |args, timeout, on_wait| run_ctr_k8s(reaper, args, timeout, on_wait),
        progress,
    )
}
