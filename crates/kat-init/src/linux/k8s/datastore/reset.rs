use std::fs::{self, DirBuilder};
use std::io;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::path::Path;
use std::process::Command;
use std::sync::Mutex;
use std::sync::atomic::Ordering;
use std::time::Duration;

use kat_proto::k8s::K8sMsg;

use crate::linux::reaper::{Reaper, RunBoundedOpts};
use crate::linux::{DATA_DISK, disk, is_data_mounted, sys};

use super::super::images::clear_k8s_images;
use super::super::server::sync_k3s_config;
use super::super::workloads::{detach_strict_submounts, preflight_containerd_for_reset};
use super::super::{
    DATA_DIR, DATA_REMOVE_TIMEOUT, IMAGE_SYNC_LOCK, IMAGE_SYNC_WAIT_TIMEOUT, K3S_CONFIG_PATH, K8s,
    KUBECONFIG, LEGACY_KUBELET_DIR, OP_LOCK_WAIT_TIMEOUT, PROGRESS_HEARTBEAT_INTERVAL, ROOT,
    ResetConnWriter, SHUTTING_DOWN, ensure_no_unreaped_k3s, log, path_exists_checked, sync_dir,
    try_lock_with_deadline,
};

const BTRFS_BIN: &str = "/sbin/btrfs";
const BTRFS_ROOT_MNT: &str = "/run/katamaran/btrfs-root";
const K3S_SUBVOL_NAME: &str = "k3s";
pub(crate) const DATA_MIGRATING_NAME: &str = ".data-migrating";
pub(crate) const DATA_MIGRATED_CLEANUP_NAME: &str = ".data-migrated-cleanup";
const LEGACY_RESET_TRASH_NAME: &str = ".katamaran-reset-trash";

pub(in super::super) enum ResetError {
    NotStarted(String),
    Failed(String),
}

struct BtrfsRootGuard<U, D>
where
    U: FnMut() -> Result<(), String>,
    D: FnMut(),
{
    unmount_fn: U,
    detach_fn: D,
    mounted: bool,
}

impl<U, D> BtrfsRootGuard<U, D>
where
    U: FnMut() -> Result<(), String>,
    D: FnMut(),
{
    fn new(unmount_fn: U, detach_fn: D) -> Self {
        Self {
            unmount_fn,
            detach_fn,
            mounted: true,
        }
    }

    fn unmount(&mut self) -> Result<(), String> {
        if !self.mounted {
            return Ok(());
        }
        (self.unmount_fn)()?;
        self.mounted = false;
        Ok(())
    }
}

impl<U, D> Drop for BtrfsRootGuard<U, D>
where
    U: FnMut() -> Result<(), String>,
    D: FnMut(),
{
    fn drop(&mut self) {
        if self.mounted {
            (self.detach_fn)();
            self.mounted = false;
        }
    }
}

impl K8s {
    pub(in super::super) fn reset_inner(
        &self,
        writer: &ResetConnWriter<'_>,
        remove_images: bool,
    ) -> Result<(), ResetError> {
        let not_started = |e: String| ResetError::NotStarted(e);
        if SHUTTING_DOWN.load(Ordering::SeqCst) {
            return Err(not_started("aborted: VM is shutting down".into()));
        }
        if !remove_images {
            writer
                .write_required(&K8sMsg::ResetQueued)
                .map_err(|e| not_started(format!("send reset queued notice: {e}")))?;
        }
        // Stream bounded heartbeats while queued behind an in-flight guest
        // Kubernetes operation so callers with idle timeouts stay alive, and
        // bound the wait without sending `ResetAccepted` (or mutating state)
        // until this reset actually acquires `op_lock`.
        let _guard = try_lock_with_deadline(
            &self.op_lock,
            OP_LOCK_WAIT_TIMEOUT,
            PROGRESS_HEARTBEAT_INTERVAL,
            "waiting for active guest Kubernetes operation",
            || SHUTTING_DOWN.load(Ordering::SeqCst) || writer.failed(),
            &mut |msg| writer.write_progress(msg),
        )
        .map_err(|e| not_started(describe_reset_abort(e, writer.failed())))?;
        if SHUTTING_DOWN.load(Ordering::SeqCst) {
            return Err(not_started("aborted: VM is shutting down".into()));
        }
        if writer.failed() {
            return Err(not_started(
                "client stream write failed while queued".into(),
            ));
        }
        ensure_no_unreaped_k3s().map_err(not_started)?;
        writer
            .write_required(&K8sMsg::ResetAccepted)
            .map_err(|e| not_started(format!("send reset ack: {e}")))?;
        let res = execute_reset_sequence(
            remove_images,
            &IMAGE_SYNC_LOCK,
            IMAGE_SYNC_WAIT_TIMEOUT,
            PROGRESS_HEARTBEAT_INTERVAL,
            || SHUTTING_DOWN.load(Ordering::SeqCst) || writer.failed(),
            &mut |msg| writer.write_progress(msg),
            |progress| {
                self.stop_locked_with_progress(progress)?;
                // stop_locked reports success even if k3s survived SIGKILL; never destroy
                // the datastore underneath a live k3s.
                ensure_no_unreaped_k3s()
            },
            |progress| preflight_containerd_for_reset(&self.reaper, progress),
            |progress| {
                let may_destroy = || {
                    if SHUTTING_DOWN.load(Ordering::SeqCst) {
                        Err("aborted: VM is shutting down".to_string())
                    } else if writer.failed() {
                        Err("client stream write failed; leaving cluster data intact".to_string())
                    } else {
                        Ok(())
                    }
                };
                may_destroy()?;
                progress("removing cluster data");
                detach_strict_submounts(&[DATA_DIR], &[LEGACY_KUBELET_DIR])?;
                reset_cluster_data(&self.reaper, &may_destroy, &|| {
                    writer
                        .write_required(&K8sMsg::ResetDataCleared)
                        .map_err(|e| format!("send reset data-cleared ack: {e}"))
                })
                .map(|warning| {
                    if let Some(w) = warning {
                        log(&format!("k8s reset: {w}"));
                        progress(&w);
                    }
                })
            },
            |sync_guard, progress| {
                progress("removing k8s.io images");
                clear_k8s_images(
                    &self.reaper,
                    sync_guard,
                    &|| SHUTTING_DOWN.load(Ordering::SeqCst) || writer.failed(),
                    progress,
                )
            },
        );
        res.map_err(|e| ResetError::Failed(describe_reset_abort(e, writer.failed())))?;
        log(if remove_images {
            "k3s cluster data and k8s.io images reset"
        } else {
            "k3s cluster data reset"
        });
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
pub(in super::super) fn execute_reset_sequence<T>(
    remove_images: bool,
    image_sync_lock: &Mutex<T>,
    sync_wait_timeout: Duration,
    heartbeat: Duration,
    shutting_down: impl Fn() -> bool,
    progress: &mut dyn FnMut(&str),
    mut stop: impl FnMut(&mut dyn FnMut(&str)) -> Result<(), String>,
    mut wait_containerd: impl FnMut(&mut dyn FnMut(&str)) -> Result<(), String>,
    mut remove_data: impl FnMut(&mut dyn FnMut(&str)) -> Result<(), String>,
    mut clear_images: impl FnMut(
        &std::sync::MutexGuard<'_, T>,
        &mut dyn FnMut(&str),
    ) -> Result<(), String>,
) -> Result<(), String> {
    stop(progress)?;
    let sync_guard = if remove_images {
        Some(try_lock_with_deadline(
            image_sync_lock,
            sync_wait_timeout,
            heartbeat,
            "waiting for background image sync to stop",
            &shutting_down,
            progress,
        )?)
    } else {
        None
    };
    wait_containerd(progress)?;
    if shutting_down() {
        return Err("aborted: VM is shutting down".into());
    }
    remove_data(progress)?;
    if let Some(ref g) = sync_guard {
        if shutting_down() {
            return Err("aborted: VM is shutting down".into());
        }
        clear_images(g, progress)?;
    }
    Ok(())
}

/// Reset steps share one abort check (`SHUTTING_DOWN || reply stream failed`)
/// whose message names the shutdown; report a failed reply stream as such.
fn describe_reset_abort(e: String, stream_failed: bool) -> String {
    if stream_failed && !SHUTTING_DOWN.load(Ordering::SeqCst) {
        e.replace(
            "aborted: VM is shutting down",
            "aborted: the reply stream to the host failed",
        )
    } else {
        e
    }
}

fn unescape_mountinfo(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 3 < bytes.len()
            && bytes[i + 1..i + 4].iter().all(|b| matches!(b, b'0'..=b'7'))
        {
            let v =
                ((bytes[i + 1] - b'0') << 6) | ((bytes[i + 2] - b'0') << 3) | (bytes[i + 3] - b'0');
            out.push(v);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(in super::super) fn mountinfo_fstype_at(mountinfo: &str, target: &str) -> Option<String> {
    let mut found = None;
    for line in mountinfo.lines() {
        let Some((before, after)) = line.split_once(" - ") else {
            continue;
        };
        let mut fields = before.split(' ');
        let Some(mp) = fields.nth(4) else {
            continue;
        };
        if unescape_mountinfo(mp) != target {
            continue;
        }
        if let Some(fstype) = after.split(' ').next() {
            found = Some(fstype.to_string());
        }
    }
    found
}

fn ensure_private_mount_dir(dir: &Path) -> Result<(), String> {
    if let Some(parent) = dir.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("create {}: {e}", parent.display()))?;
    }
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(format!("{} is not a real directory", dir.display()));
            }
            // SAFETY: libc::geteuid() has no preconditions.
            if meta.uid() != unsafe { libc::geteuid() } {
                return Err(format!("{} is not owned by uid 0", dir.display()));
            }
            if (meta.mode() & 0o777) != 0o700 {
                fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
                    .map_err(|e| format!("chmod {}: {e}", dir.display()))?;
            }
            Ok(())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => DirBuilder::new()
            .mode(0o700)
            .create(dir)
            .map_err(|e| format!("create {}: {e}", dir.display())),
        Err(e) => Err(format!("stat {}: {e}", dir.display())),
    }
}

fn reset_cluster_data(
    reaper: &Reaper,
    may_destroy: &dyn Fn() -> Result<(), String>,
    on_active_data_cleared: &dyn Fn() -> Result<(), String>,
) -> Result<Option<String>, String> {
    may_destroy()?;
    sync_k3s_config(Path::new(K3S_CONFIG_PATH), None)?;

    let mountinfo = fs::read_to_string("/proc/self/mountinfo")
        .map_err(|e| format!("read /proc/self/mountinfo: {e}"))?;
    let data_fstype = mountinfo_fstype_at(&mountinfo, DATA_DIR);
    let use_btrfs = data_fstype.as_deref() == Some("btrfs")
        || (data_fstype.is_none() && is_data_mounted() && Path::new(DATA_DISK).exists());

    if use_btrfs {
        let data_mounted = data_fstype.is_some();
        let btrfs_root_mounted = mountinfo_fstype_at(&mountinfo, BTRFS_ROOT_MNT).is_some();
        reset_btrfs_subvolume_with(
            data_mounted,
            btrfs_root_mounted,
            may_destroy,
            || sys::umount(DATA_DIR).map_err(|e| format!("umount {DATA_DIR}: {e}")),
            || ensure_private_mount_dir(Path::new(BTRFS_ROOT_MNT)),
            || sys::umount(BTRFS_ROOT_MNT).map_err(|e| format!("umount {BTRFS_ROOT_MNT}: {e}")),
            || {
                let _ = sys::umount_detach(BTRFS_ROOT_MNT);
            },
            || {
                sys::mount(DATA_DISK, BTRFS_ROOT_MNT, "btrfs", 0, Some("subvolid=5"))
                    .map_err(|e| format!("mount {DATA_DISK} subvolid=5 on {BTRFS_ROOT_MNT}: {e}"))
            },
            || destroy_k3s_subvolume(reaper, Path::new(BTRFS_ROOT_MNT)),
            || {
                disk::btrfs_subvol_create(Path::new(BTRFS_ROOT_MNT), K3S_SUBVOL_NAME)
                    .map_err(|e| format!("create btrfs subvolume {K3S_SUBVOL_NAME}: {e}"))
            },
            || {
                sys::mount(
                    DATA_DISK,
                    DATA_DIR,
                    "btrfs",
                    libc::MS_NOATIME,
                    Some("subvol=k3s,discard=async"),
                )
                .map_err(|e| format!("remount {DATA_DIR} (subvol=k3s): {e}"))
            },
        )?;
    } else {
        reset_tmpfs_data_dir(reaper, Path::new(DATA_DIR))?;
    }

    clear_pending_migration_and_kubeconfig_at(
        Path::new(ROOT),
        Path::new(KUBECONFIG),
        &|p| remove_path_reaped(reaper, p, DATA_REMOVE_TIMEOUT),
        on_active_data_cleared,
    )?;

    if let Err(e) = may_destroy() {
        return Ok(Some(format!("legacy kubelet directory not removed ({e})")));
    }
    let legacy = Path::new(LEGACY_KUBELET_DIR);
    if path_exists_checked(legacy)?
        && let Err(e) = remove_path_reaped(reaper, legacy, DATA_REMOVE_TIMEOUT)
    {
        return Ok(Some(format!("legacy kubelet cleanup warning: {e}")));
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
pub(in super::super) fn reset_btrfs_subvolume_with(
    data_mounted: bool,
    btrfs_root_mounted: bool,
    may_destroy: impl Fn() -> Result<(), String>,
    mut umount_data_dir: impl FnMut() -> Result<(), String>,
    mut ensure_btrfs_root_dir: impl FnMut() -> Result<(), String>,
    mut umount_btrfs_root: impl FnMut() -> Result<(), String>,
    umount_detach_btrfs_root: impl FnMut(),
    mut mount_btrfs_root: impl FnMut() -> Result<(), String>,
    mut destroy_k3s_subvol: impl FnMut() -> Result<(), String>,
    mut create_k3s_subvol: impl FnMut() -> Result<(), String>,
    mut remount_data_dir: impl FnMut() -> Result<(), String>,
) -> Result<(), String> {
    if data_mounted {
        umount_data_dir()?;
    }
    let res = (|| -> Result<(), String> {
        may_destroy()?;
        ensure_btrfs_root_dir()?;
        if btrfs_root_mounted {
            umount_btrfs_root()?;
        }
        mount_btrfs_root()?;
        let mut guard = BtrfsRootGuard::new(umount_btrfs_root, umount_detach_btrfs_root);
        destroy_k3s_subvol()?;
        create_k3s_subvol()?;
        guard.unmount()?;
        Ok(())
    })();
    if let Err(e) = res {
        if data_mounted {
            let _ = remount_data_dir();
        }
        return Err(e);
    }
    remount_data_dir()?;
    Ok(())
}

fn destroy_k3s_subvolume(reaper: &Reaper, btrfs_root: &Path) -> Result<(), String> {
    let subvol = btrfs_root.join(K3S_SUBVOL_NAME);
    if !path_exists_checked(&subvol)? {
        return Ok(());
    }
    let mut cmd = Command::new(BTRFS_BIN);
    cmd.args(["subvolume", "delete", "-R"]).arg(&subvol);
    let out = reaper
        .run_bounded(&mut cmd, RunBoundedOpts::combined(DATA_REMOVE_TIMEOUT))
        .map_err(|e| format!("btrfs subvolume delete -R {}: {e}", subvol.display()))?;
    if out.code == 0 {
        return Ok(());
    }

    // Fallback for btrfs-progs builds without `-R` or single-level subvolumes.
    let mut fallback = Command::new(BTRFS_BIN);
    fallback.args(["subvolume", "delete"]).arg(&subvol);
    let fb_out = reaper
        .run_bounded(&mut fallback, RunBoundedOpts::combined(DATA_REMOVE_TIMEOUT))
        .map_err(|e| format!("btrfs subvolume delete {}: {e}", subvol.display()))?;
    if fb_out.code == 0 {
        return Ok(());
    }

    // Also try in-process ioctl in case `btrfs` CLI could not run.
    if disk::btrfs_snap_destroy(btrfs_root, K3S_SUBVOL_NAME).is_ok() {
        return Ok(());
    }

    Err(format!(
        "btrfs subvolume delete {} failed: {}",
        subvol.display(),
        fb_out.detail()
    ))
}

fn reset_tmpfs_data_dir(reaper: &Reaper, data_dir: &Path) -> Result<(), String> {
    if !path_exists_checked(data_dir)? {
        return Ok(());
    }
    let rd = fs::read_dir(data_dir).map_err(|e| format!("read {}: {e}", data_dir.display()))?;
    for entry in rd {
        let entry = entry.map_err(|e| format!("readdir {}: {e}", data_dir.display()))?;
        remove_path_reaped(reaper, &entry.path(), DATA_REMOVE_TIMEOUT)?;
    }
    Ok(())
}

fn remove_file_if_exists(path: &Path) -> Result<(), String> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("remove {}: {e}", path.display())),
    }
}

pub(in super::super) fn clear_pending_migration_and_kubeconfig_at(
    root: &Path,
    kubeconfig: &Path,
    remove_path: &dyn Fn(&Path) -> Result<(), String>,
    on_active_data_cleared: &dyn Fn() -> Result<(), String>,
) -> Result<(), String> {
    remove_file_if_exists(kubeconfig)?;
    remove_path(&root.join(DATA_MIGRATING_NAME))?;
    on_active_data_cleared()
}

pub(in super::super) fn ensure_no_pending_boot_migration() -> Result<(), String> {
    ensure_no_pending_boot_migration_at(Path::new(ROOT))
}

pub(in super::super) fn ensure_no_pending_boot_migration_at(root: &Path) -> Result<(), String> {
    if path_exists_checked(&root.join(DATA_MIGRATING_NAME))? {
        return Err(
            "k3s data migration is incomplete; restart the VM (`kat restart`) to retry, or run `kat k8s reset` to clear cluster data"
                .into(),
        );
    }
    Ok(())
}

fn remove_path_reaped(reaper: &Reaper, path: &Path, timeout: Duration) -> Result<(), String> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return fs::remove_file(path)
                    .map_err(|e| format!("remove {}: {e}", path.display()));
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(format!("stat {}: {e}", path.display())),
    }
    if disk::is_btrfs_subvol_dir(path).unwrap_or(false) {
        let mut bcmd = Command::new(BTRFS_BIN);
        bcmd.args(["subvolume", "delete", "-R"]).arg(path);
        if reaper
            .run_bounded(&mut bcmd, RunBoundedOpts::combined(timeout))
            .is_ok_and(|o| o.code == 0)
        {
            return Ok(());
        }
    }
    let mut cmd = Command::new("/bin/rm");
    cmd.args(["-rf", "--"]).arg(path);
    let out = reaper
        .run_bounded(&mut cmd, RunBoundedOpts::combined(timeout))
        .map_err(|e| format!("rm -rf {}: {e}", path.display()))?;
    if out.code != 0 {
        return Err(format!(
            "rm -rf {} failed: {}",
            path.display(),
            out.detail()
        ));
    }
    Ok(())
}

fn copy_dir_preserve(reaper: &Reaper, src: &Path, dst: &Path) -> Result<(), String> {
    let Some(first) = fs::read_dir(src)
        .map_err(|e| format!("read {}: {e}", src.display()))?
        .next()
    else {
        return Ok(());
    };
    first.map_err(|e| format!("readdir {}: {e}", src.display()))?;

    let src_dot = src.join(".");
    let mut reflink_cmd = Command::new("/bin/cp");
    reflink_cmd
        .args(["-a", "--reflink=auto", "--"])
        .arg(&src_dot)
        .arg(dst);
    let out = reaper
        .run_bounded(
            &mut reflink_cmd,
            RunBoundedOpts::combined(DATA_REMOVE_TIMEOUT),
        )
        .map_err(|e| format!("cp -a {}: {e}", src.display()))?;
    if out.code == 0 {
        return Ok(());
    }

    // BusyBox `cp` does not accept `--reflink=auto`; fall back to plain `cp -a`.
    let mut plain_cmd = Command::new("/bin/cp");
    plain_cmd.args(["-a", "--"]).arg(&src_dot).arg(dst);
    let fb = reaper
        .run_bounded(
            &mut plain_cmd,
            RunBoundedOpts::combined(DATA_REMOVE_TIMEOUT),
        )
        .map_err(|e| format!("cp -a {}: {e}", src.display()))?;
    if fb.code != 0 {
        return Err(format!("cp -a {} failed: {}", src.display(), fb.detail()));
    }
    Ok(())
}

/// Complete any boot-time plain-directory -> `k3s` btrfs subvolume migration
/// staged by `linux::mount_system()` and clean up legacy reset trash dirs.
pub fn finalize_boot_migration(reaper: &Reaper) -> Result<(), String> {
    finalize_boot_migration_at(
        Path::new(ROOT),
        Path::new(DATA_DIR),
        &|src, dst| copy_dir_preserve(reaper, src, dst),
        &|path| remove_path_reaped(reaper, path, DATA_REMOVE_TIMEOUT),
    )
}

pub(crate) fn finalize_boot_migration_at(
    root: &Path,
    data_dir: &Path,
    copy_dir: &dyn Fn(&Path, &Path) -> Result<(), String>,
    remove_path: &dyn Fn(&Path) -> Result<(), String>,
) -> Result<(), String> {
    for stale_name in [DATA_MIGRATED_CLEANUP_NAME, LEGACY_RESET_TRASH_NAME] {
        let stale = root.join(stale_name);
        if path_exists_checked(&stale)?
            && let Err(e) = remove_path(&stale)
        {
            log(&format!("cleanup legacy {}: {e}", stale.display()));
        }
    }
    sweep_cleanup_fallbacks(root, remove_path);

    let migrating = root.join(DATA_MIGRATING_NAME);
    match fs::symlink_metadata(&migrating) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(format!(
                    "{} is not a real directory; refusing boot migration",
                    migrating.display()
                ));
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(format!("stat {}: {e}", migrating.display())),
    }

    log("finalizing k3s data migration onto k3s subvolume");
    // Clear any partial contents in `data_dir` from an interrupted earlier copy.
    if path_exists_checked(data_dir)? {
        for entry in
            fs::read_dir(data_dir).map_err(|e| format!("read {}: {e}", data_dir.display()))?
        {
            let entry = entry.map_err(|e| format!("readdir {}: {e}", data_dir.display()))?;
            remove_path(&entry.path())?;
        }
    } else {
        fs::create_dir_all(data_dir).map_err(|e| format!("create {}: {e}", data_dir.display()))?;
    }

    copy_dir(&migrating, data_dir)?;
    let _ = sync_dir(data_dir);
    // SAFETY: libc::sync() has no safety preconditions.
    unsafe { libc::sync() };

    let cleanup = root.join(DATA_MIGRATED_CLEANUP_NAME);
    if path_exists_checked(&cleanup)? {
        let _ = remove_path(&cleanup);
    }
    fs::rename(&migrating, &cleanup).map_err(|e| {
        format!(
            "rename {} -> {}: {e}",
            migrating.display(),
            cleanup.display()
        )
    })?;
    let _ = sync_dir(root);

    if let Err(e) = remove_path(&cleanup) {
        log(&format!(
            "cleanup migrated dir {} warning (retried on next boot): {e}",
            cleanup.display()
        ));
    }
    Ok(())
}

fn sweep_cleanup_fallbacks(root: &Path, remove_path: &dyn Fn(&Path) -> Result<(), String>) {
    let Ok(rd) = fs::read_dir(root) else {
        return;
    };
    let prefix = format!("{DATA_MIGRATED_CLEANUP_NAME}.");
    for entry in rd.flatten() {
        if entry
            .file_name()
            .to_str()
            .is_some_and(|n| n.starts_with(&prefix))
            && let Err(e) = remove_path(&entry.path())
        {
            log(&format!("cleanup legacy {}: {e}", entry.path().display()));
        }
    }
}
