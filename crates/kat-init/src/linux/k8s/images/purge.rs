use std::fs;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::linux::reaper::{BoundedOutput, Reaper};

use super::super::workloads::verify_no_k8s_workloads_with;
use super::super::{
    IMAGE_GC_LEASE_EXPIRES, IMAGE_GC_LEASE_PREFIX, IMAGE_LS_TIMEOUT, IMAGE_RM_BATCH_SIZE,
    IMAGE_RM_BATCH_TIMEOUT, IMAGE_RM_SYNC_TIMEOUT, TMP_SEQ,
};
use super::ctr::{ctr_error_detail, parse_ctr_image_refs, run_ctr_k8s};

pub(in super::super) fn clear_k8s_images<T>(
    reaper: &Reaper,
    _sync_guard: &std::sync::MutexGuard<'_, T>,
    abort: &dyn Fn() -> bool,
    progress: &mut dyn FnMut(&str),
) -> Result<(), String> {
    if abort() {
        return Err("aborted: VM is shutting down or the client disconnected".into());
    }
    // `preflight_containerd_for_image_reset` already stopped lingering `k8s.io`
    // containers before cluster data was detached; `clear_k8s_images_with`
    // still re-verifies no workloads remain before deleting image refs.
    let lease_id = next_gc_lease_id();
    clear_k8s_images_with(
        abort,
        &lease_id,
        // Checked immediately before every `ctr` launch (after any progress
        // write that may just have failed), not only between steps.
        |args, timeout, on_wait| {
            if abort() {
                return Err("aborted: VM is shutting down or the client disconnected".into());
            }
            run_ctr_k8s(reaper, args, timeout, on_wait)
        },
        progress,
    )
}

pub(in super::super) fn next_gc_lease_id() -> String {
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    if let Ok(uuid) = fs::read_to_string("/proc/sys/kernel/random/uuid") {
        let u = uuid.trim();
        if !u.is_empty() {
            return format!("{IMAGE_GC_LEASE_PREFIX}-{u}");
        }
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!(
        "{IMAGE_GC_LEASE_PREFIX}-{}-{nanos}-{seq}",
        std::process::id()
    )
}

pub(in super::super) fn format_remaining_ids(ids: &[String]) -> String {
    const MAX_PREVIEW: usize = 5;
    if ids.len() <= MAX_PREVIEW {
        ids.join(", ")
    } else {
        format!(
            "{}, ... (+{} more)",
            ids[..MAX_PREVIEW].join(", "),
            ids.len() - MAX_PREVIEW
        )
    }
}

pub(in super::super) fn plan_image_rm_batches(
    refs: &[String],
    batch_size: usize,
) -> Vec<&[String]> {
    let batch_size = batch_size.max(1);
    refs.chunks(batch_size).collect()
}

/// Remove all images in containerd's `k8s.io` namespace without touching
/// Docker's `moby` namespace. Verifies no `k8s.io` tasks or containers remain
/// to pin snapshots, deletes image refs in batches, and unconditionally waits
/// on a synchronous containerd GC barrier (deleting a short-lived reset-owned
/// lease with `--sync`) so unreferenced `k8s.io` content blobs and snapshots
/// are reclaimed before returning — even on a retry that finds no image refs.
/// `shutting_down` is checked before every destructive `ctr` call.
pub(in super::super) fn clear_k8s_images_with<S, R, P>(
    shutting_down: S,
    lease_id: &str,
    mut run: R,
    mut progress: P,
) -> Result<(), String>
where
    S: Fn() -> bool,
    R: FnMut(&[&str], Duration, Option<&mut dyn FnMut()>) -> Result<BoundedOutput, String>,
    P: FnMut(&str),
{
    verify_no_k8s_workloads_with(&shutting_down, &mut run, &mut progress)?;

    if shutting_down() {
        return Err("aborted: VM is shutting down".into());
    }
    progress("listing k8s.io images");
    let images_out = run(&["images", "ls", "-q"], IMAGE_LS_TIMEOUT, None)?;
    let images_stdout = images_out.stdout_lossy();
    let images_stderr = images_out.stderr_lossy();
    if images_out.code != 0 {
        return Err(format!(
            "ctr images ls (k8s.io) failed: {}",
            ctr_error_detail(&images_stdout, &images_stderr)
        ));
    }
    if images_out.stdout_truncated {
        return Err(
            "ctr images ls (k8s.io) output exceeded capture limit; refusing to delete from a truncated inventory"
                .into(),
        );
    }
    let refs = parse_ctr_image_refs(&images_stdout);
    let batches = plan_image_rm_batches(&refs, IMAGE_RM_BATCH_SIZE);
    let total_batches = batches.len();
    for (idx, batch) in batches.into_iter().enumerate() {
        if shutting_down() {
            return Err("aborted: VM is shutting down".into());
        }
        let msg = format!(
            "removing k8s.io images (batch {}/{})",
            idx + 1,
            total_batches
        );
        progress(&msg);
        let mut args: Vec<&str> = Vec::with_capacity(batch.len() + 3);
        args.extend(["images", "rm", "--"]);
        args.extend(batch.iter().map(String::as_str));
        let mut beat = || progress(&msg);
        let out = run(&args, IMAGE_RM_BATCH_TIMEOUT, Some(&mut beat))?;
        if out.code != 0 {
            let stdout = out.stdout_lossy();
            let stderr = out.stderr_lossy();
            return Err(format!(
                "ctr images rm (k8s.io) failed: {}",
                ctr_error_detail(&stdout, &stderr)
            ));
        }
    }

    // Always run a synchronous GC barrier — even when `refs` is empty (such as
    // a retry after an earlier purge deleted the last ref and timed out waiting
    // for GC) — using a short-lived reset-owned lease so existing leases are
    // never touched.
    if shutting_down() {
        return Err("aborted: VM is shutting down".into());
    }
    let gc_msg = "waiting for containerd garbage collection";
    progress(gc_msg);
    let create_out = run(
        &[
            "leases",
            "create",
            "--id",
            lease_id,
            "--expires",
            IMAGE_GC_LEASE_EXPIRES,
        ],
        IMAGE_LS_TIMEOUT,
        None,
    )?;
    if create_out.code != 0 {
        let stdout = create_out.stdout_lossy();
        let stderr = create_out.stderr_lossy();
        return Err(format!(
            "ctr leases create (k8s.io) failed: {}",
            ctr_error_detail(&stdout, &stderr)
        ));
    }
    if shutting_down() {
        return Err("aborted: VM is shutting down".into());
    }
    let mut gc_beat = || progress(gc_msg);
    let delete_out = run(
        &["leases", "delete", "--sync", "--", lease_id],
        IMAGE_RM_SYNC_TIMEOUT,
        Some(&mut gc_beat),
    )?;
    if delete_out.code != 0 {
        let stdout = delete_out.stdout_lossy();
        let stderr = delete_out.stderr_lossy();
        return Err(format!(
            "ctr leases delete --sync (k8s.io) failed: {}",
            ctr_error_detail(&stdout, &stderr)
        ));
    }
    Ok(())
}
