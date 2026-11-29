use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::PoisonError;
use std::sync::atomic::Ordering;

use super::super::{
    DATA_DIR, DATA_VERSION_FILE, K8s, SERVER_VERSION_STAMP, SHUTTING_DOWN, TMP_SEQ,
    ensure_no_unreaped_k3s, log, sync_dir, write_atomic,
};
use super::ensure_no_pending_boot_migration;
use super::state_db::{
    PRE_TRACKING_K3S_VERSIONS, StateDbProbe, detect_datastore_version_from_state_db_with,
    state_db_probe,
};

pub(in super::super) fn parse_k3s_minor(version: &str) -> Option<(u32, u32)> {
    // Strict: the guard must never accept a malformed tag such as
    // `v1.37.2+k3sgarbage`; anything that is not a canonical release tag is
    // treated as unreadable and fails closed.
    parse_strict_k3s_tag(version)
}

/// True once k3s has initialized server state under `data_dir`.
/// `prepare_dirs_and_sysctls` only creates `agent/etc/cni/net.d`, never `server/`.
fn datastore_exists(data_dir: &Path) -> Result<bool, String> {
    let server_dir = data_dir.join("server");
    match fs::symlink_metadata(&server_dir) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(format!("stat {}: {e}", server_dir.display())),
    }
}

pub(in super::super) fn server_version_stamp(data_dir: &Path) -> PathBuf {
    data_dir.join("server/db").join(SERVER_VERSION_STAMP)
}

/// True when the stamp would be written: `server/` and `server/db/` exist.
pub(in super::super) fn server_db_dir_exists(data_dir: &Path) -> Result<bool, String> {
    for dir in [data_dir.join("server"), data_dir.join("server/db")] {
        match fs::symlink_metadata(&dir) {
            Ok(meta) if meta.file_type().is_dir() => {}
            Ok(_) => {
                return Err(format!(
                    "{} is not a directory; refusing to record its k3s version",
                    dir.display()
                ));
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(format!("stat {}: {e}", dir.display())),
        }
    }
    Ok(true)
}

/// Record `version` in `server/db/SERVER_VERSION_STAMP` when that directory
/// exists (a fresh datastore gets its stamp on its next start).
pub(in super::super) fn write_server_version_stamp(
    data_dir: &Path,
    version: &str,
) -> Result<(), String> {
    if !server_db_dir_exists(data_dir)? {
        return Ok(());
    }
    let stamp = server_version_stamp(data_dir);
    if matches!(read_marker_file(&stamp)?, MarkerFile::Present(v) if v == version) {
        // Already visible, but an earlier rename may not have been made durable
        // (its directory sync failed), so sync again rather than trusting it.
        return sync_dir(&data_dir.join("server/db"));
    }
    write_atomic(&stamp, format!("{version}\n").as_bytes())
}

pub(in super::super) fn read_trimmed_file(path: &Path) -> Result<Option<String>, String> {
    match fs::read_to_string(path) {
        Ok(s) => {
            let trimmed = s.trim();
            Ok((!trimmed.is_empty()).then(|| trimmed.to_string()))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("read {}: {e}", path.display())),
    }
}

/// Oldest supported Kubernetes minor. k3s is launched with
/// `--kube-proxy-arg=proxy-mode=nftables`, and kube-proxy's nftables mode
/// (`NFTablesProxyMode`) is beta and enabled by default only from v1.31, so
/// older releases would fail to start kube-proxy. k3s v1.31.0–v1.31.5 bundle
/// k3s-root v0.14.0 without `nft`; kube-proxy then resolves the rootfs
/// `nftables` package's `/usr/sbin/nft` through `PATH` (see `guest/rootfs/build.sh`
/// and `path_resolves_rootfs_nft_for_oldest_supported_k3s`). `scripts/k3s-nft-check.sh`
/// runs a release in the guest's pinned Alpine image with these flags and checks that
/// kube-proxy builds its nftables tables with the rootfs `nft`.
pub(super) const MIN_K8S_MINOR: u32 = 31;
pub(super) fn parse_strict_k3s_tag(v: &str) -> Option<(u32, u32)> {
    // Digits only, without leading zeros: release tags never pad numbers.
    let canonical_number = |n: &str| {
        !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) && (n == "0" || !n.starts_with('0'))
    };
    let rest = v.strip_prefix('v')?;
    let (kube, build) = rest.split_once("+k3s")?;
    if !canonical_number(build) {
        return None;
    }
    let (core, pre) = match kube.split_once('-') {
        Some((c, p)) => (c, Some(p)),
        None => (kube, None),
    };
    if let Some(p) = pre
        && (p.is_empty() || !p.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.'))
    {
        return None;
    }
    let parts: Vec<u32> = core
        .split('.')
        .map(|n| {
            if !canonical_number(n) {
                return None;
            }
            n.parse().ok()
        })
        .collect::<Option<_>>()?;
    let [major, minor, _patch] = parts[..] else {
        return None;
    };
    Some((major, minor))
}

/// Validate a k3s release tag (`v<major>.<minor>.<patch>[-<pre>]+k3s<n>` with
/// `major == 1` and `minor >= MIN_K8S_MINOR`), matching the host daemon's config check.
pub(in super::super) fn validate_k3s_release_tag(v: &str) -> Result<(), String> {
    let Some((major, minor)) = parse_strict_k3s_tag(v) else {
        return Err(format!(
            "k3s version {v:?} is not a valid release tag such as v1.37.2+k3s1"
        ));
    };
    if major != 1 || minor < MIN_K8S_MINOR {
        return Err(format!(
            "k3s version must be v1.{MIN_K8S_MINOR} or newer, got {v}"
        ));
    }
    Ok(())
}

/// Atomically create a new mode-0600 file at `target` without ever overwriting
/// an existing file or following a symlink at `target`.
fn write_atomic_new(target: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = target
        .parent()
        .ok_or_else(|| format!("missing parent for {}", target.display()))?;
    let name = target
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "tmp".into());
    let pid = std::process::id();
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(".{name}.katamaran.{pid}.{seq}.tmp"));
    let _ = fs::remove_file(&tmp);
    let write_res = (|| -> io::Result<()> {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(format!("write {}: {e}", tmp.display()));
    }
    let link_res = fs::hard_link(&tmp, target);
    let _ = fs::remove_file(&tmp);
    match link_res {
        Ok(()) => sync_dir(parent).inspect_err(|_| {
            // Do not leave a marker in place that the caller was told failed.
            let _ = fs::remove_file(target);
        }),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Err(format!(
            "datastore version marker {} already exists; refusing to overwrite an existing marker",
            target.display()
        )),
        Err(e) => Err(format!("create {}: {e}", target.display())),
    }
}

pub(in super::super) enum MarkerFile {
    Missing,
    Empty,
    NonRegular,
    Present(String),
}

pub(in super::super) fn read_marker_file(path: &Path) -> Result<MarkerFile, String> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(MarkerFile::Missing),
        Err(e) => return Err(format!("stat {}: {e}", path.display())),
    };
    if !meta.file_type().is_file() {
        return Ok(MarkerFile::NonRegular);
    }
    let mut f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
        .map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut content = String::new();
    f.read_to_string(&mut content)
        .map_err(|e| format!("read {}: {e}", path.display()))?;
    let trimmed = content.trim();
    if trimmed.is_empty() {
        Ok(MarkerFile::Empty)
    } else {
        Ok(MarkerFile::Present(trimmed.to_string()))
    }
}

fn corrupt_datastore_version_error(data_version_file: &Path, reason: &str) -> String {
    format!(
        "datastore version marker {} {reason}; cannot verify minor-version compatibility. \
         While Kubernetes is stopped, either restore a matching datastore backup together \
         with its {} version marker, or back up any state you need and run `kat k8s reset` \
         to delete cluster data and persistent volumes before starting fresh.",
        data_version_file.display(),
        data_version_file.display(),
    )
}

fn missing_datastore_version_error(data_dir: &Path, data_version_file: &Path) -> String {
    format!(
        "existing cluster data under {} has no version marker ({}) and its k3s version \
         could not be verified from server/db/state.db; cannot verify minor-version \
         compatibility. While the VM is running and Kubernetes is stopped, if you have \
         independently verified the k3s release tag that last opened this datastore \
         (for example from a backup or an older katamaran release), run \
         `kat k8s mark-version <version>` to record it (see the Kubernetes guide's \
         unmarked-cluster migration steps). Otherwise, back up any state you need and \
         run `kat k8s reset` to delete cluster data and persistent volumes before \
         starting fresh.",
        data_dir.display(),
        data_version_file.display(),
    )
}

pub(in super::super) fn mark_datastore_version_at_with(
    data_dir: &Path,
    data_version_file: &Path,
    version: &str,
    probe: &StateDbProbe<'_>,
    run_cmd: impl FnMut(&mut Command) -> Result<(i32, String), String>,
) -> Result<(), String> {
    validate_k3s_release_tag(version)?;
    if !datastore_exists(data_dir)? {
        return Err(format!(
            "no existing cluster datastore found under {}; start Kubernetes normally with `kat k8s start`",
            data_dir.display()
        ));
    }
    match fs::symlink_metadata(data_version_file) {
        Ok(meta) => {
            let detail = if !meta.file_type().is_file() {
                " (not a regular file)".to_string()
            } else {
                match read_marker_file(data_version_file) {
                    Ok(MarkerFile::Present(existing)) => format!(" ({existing})"),
                    Ok(MarkerFile::Empty) => " (empty)".to_string(),
                    Ok(MarkerFile::NonRegular) => " (not a regular file)".to_string(),
                    Ok(MarkerFile::Missing) | Err(_) => String::new(),
                }
            };
            return Err(format!(
                "datastore version marker {} already exists{detail}; \
                 refusing to overwrite an existing marker",
                data_version_file.display()
            ));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => {
            return Err(format!("stat {}: {e}", data_version_file.display()));
        }
    }
    // mark-version is only for datastores whose version is genuinely unknown.
    // A stamp (even a corrupt one) or a trusted pre-tracking node record already
    // determines the version, and marking over it could let a skipped minor or
    // a downgrade through.
    let stamp = server_version_stamp(data_dir);
    match read_marker_file(&stamp)? {
        MarkerFile::Missing => {}
        MarkerFile::Present(stamped) if parse_k3s_minor(&stamped).is_some() => {
            return Err(format!(
                "{} already records this datastore's k3s version ({stamped}); \
                 refusing to mark it. Start Kubernetes with a compatible k8s_version instead.",
                stamp.display()
            ));
        }
        MarkerFile::Present(_) | MarkerFile::Empty | MarkerFile::NonRegular => {
            return Err(corrupt_datastore_version_error(
                &stamp,
                "exists but is not a valid version stamp",
            ));
        }
    }
    if let Some(detected) = detect_datastore_version_from_state_db_with(data_dir, probe, run_cmd) {
        if PRE_TRACKING_K3S_VERSIONS.contains(&detected.as_str()) {
            return Err(format!(
                "server/db/state.db shows this datastore was last run by {detected}, which \
                 katamaran already accepts without a marker; refusing to mark it. Start \
                 Kubernetes with a compatible k8s_version instead."
            ));
        }
        if let (Some(supplied_mm), Some(detected_mm)) = (
            parse_strict_k3s_tag(version),
            parse_strict_k3s_tag(&detected),
        ) && supplied_mm < detected_mm
        {
            return Err(format!(
                "refusing to mark datastore as {version}: server/db/state.db already records newer k3s {detected}"
            ));
        }
    }
    write_atomic_new(data_version_file, format!("{version}\n").as_bytes())
}

/// Return the k3s version associated with an existing datastore under `data_dir`.
///
/// Never falls back to `VERSION_FILE` (the installed binary's version). The
/// recorded version is the newer of `data_version_file` and the
/// `server/db/SERVER_VERSION_STAMP` stamp, or the stamp alone when the marker is
/// absent; an empty, non-regular, or invalid record fails closed. The
/// `server/db/state.db` node record is then always applied as a lower bound.
/// With neither record, the node record is accepted only when it is one of
/// `PRE_TRACKING_K3S_VERSIONS`; anything else is rejected with
/// `kat k8s mark-version` guidance.
pub(in super::super) fn effective_datastore_version_with(
    data_dir: &Path,
    data_version_file: &Path,
    probe: &StateDbProbe<'_>,
    run_cmd: impl FnMut(&mut Command) -> Result<(i32, String), String>,
) -> Result<Option<String>, String> {
    if !datastore_exists(data_dir)? {
        return Ok(None);
    }
    let recorded = match read_marker_file(data_version_file)? {
        MarkerFile::Present(v) => Some(newer_of_marker_and_stamp(data_dir, data_version_file, v)?),
        MarkerFile::Missing => {
            let stamp = server_version_stamp(data_dir);
            match read_marker_file(&stamp)? {
                // Written before every tracking-era launch, so it is at least the
                // newest k3s that a tracking-enabled release ran against `server/`.
                MarkerFile::Present(v) if parse_k3s_minor(&v).is_some() => Some(v),
                MarkerFile::Present(v) => {
                    return Err(corrupt_datastore_version_error(
                        &stamp,
                        &format!("records an invalid k3s version {v:?}"),
                    ));
                }
                MarkerFile::Empty => {
                    return Err(corrupt_datastore_version_error(&stamp, "is empty"));
                }
                MarkerFile::NonRegular => {
                    return Err(corrupt_datastore_version_error(
                        &stamp,
                        "is not a regular file",
                    ));
                }
                // No tracking-enabled release ever launched k3s against this
                // `server/`, so only a pre-tracking pinned build can have opened it.
                MarkerFile::Missing => None,
            }
        }
        MarkerFile::Empty => {
            return Err(corrupt_datastore_version_error(
                data_version_file,
                "is empty",
            ));
        }
        MarkerFile::NonRegular => {
            return Err(corrupt_datastore_version_error(
                data_version_file,
                "is not a regular file",
            ));
        }
    };
    // The node record is always a lower bound: k3s's kubelet reports the server's
    // own release, so whatever it records has opened this datastore. That catches
    // data run by a release that did not update the marker or stamp (for example
    // an older katamaran after a rollback).
    let detected = detect_datastore_version_from_state_db_with(data_dir, probe, run_cmd);
    match (recorded, detected) {
        (Some(recorded), detected) => Ok(Some(newer_minor(recorded, detected))),
        (None, Some(detected)) if PRE_TRACKING_K3S_VERSIONS.contains(&detected.as_str()) => {
            Ok(Some(detected))
        }
        (None, Some(detected)) => Err(format!(
            "{} The node record in server/db/state.db reports k3s {detected}, \
             which no pre-tracking katamaran release ran, so it is only a lower \
             bound (a newer k3s server may have opened this datastore before its \
             kubelet reported status) and cannot be used to verify compatibility.",
            missing_datastore_version_error(data_dir, data_version_file)
        )),
        (None, None) => Err(missing_datastore_version_error(data_dir, data_version_file)),
    }
}

/// `recorded`, unless the state.db node record shows a newer minor.
fn newer_minor(recorded: String, detected: Option<String>) -> String {
    match (detected, parse_k3s_minor(&recorded)) {
        (Some(d), Some(recorded_mm))
            if parse_k3s_minor(&d).is_some_and(|d_mm| d_mm > recorded_mm) =>
        {
            d
        }
        _ => recorded,
    }
}

/// Publish the outer marker and the `server/db/` stamp before spawning k3s. Any
/// failure, including a directory sync failure after a rename already made the
/// new tag visible, runs `restore` (which puts both files back to their prior
/// states) before returning the error, so a failed attempt never leaves a newer
/// recorded version behind for a datastore k3s did not open.
pub(in super::super) fn publish_version_files(
    data_dir: &Path,
    data_version_file: &Path,
    version: &str,
    write_marker_file: bool,
    write_stamp: bool,
    write_marker: impl FnOnce(&Path, &[u8]) -> Result<(), String>,
    restore: impl FnOnce(),
) -> Result<(), String> {
    let res = (|| {
        if write_marker_file {
            write_marker(data_version_file, format!("{version}\n").as_bytes())?;
        } else if let Some(parent) = data_version_file.parent()
            && matches!(read_marker_file(data_version_file)?, MarkerFile::Present(_))
        {
            // The marker already records this version, possibly from an attempt
            // whose directory sync failed: make it durable before k3s starts.
            sync_dir(parent)?;
        }
        if write_stamp {
            write_server_version_stamp(data_dir, version)?;
        } else if server_db_dir_exists(data_dir)? {
            sync_dir(&data_dir.join("server/db"))?;
        }
        Ok(())
    })();
    if res.is_err() {
        restore();
    }
    res
}

/// Stamp a datastore that k3s created during this start once its `server/db/`
/// exists, clearing `*pending` on success (failures are logged and retried).
pub(in super::super) fn stamp_new_datastore(data_dir: &Path, version: &str, pending: &mut bool) {
    if !*pending {
        return;
    }
    match server_db_dir_exists(data_dir) {
        Ok(true) => {}
        Ok(false) => return,
        Err(e) => {
            log(&format!("record version stamp for new datastore: {e}"));
            return;
        }
    }
    match write_server_version_stamp(data_dir, version) {
        Ok(()) => *pending = false,
        Err(e) => log(&format!("record version stamp for new datastore: {e}")),
    }
}

/// Katamaran always writes `.katamaran-version` and the `server/db/` stamp
/// together, so they only disagree when one was restored without the other
/// (for example `server/db/` from a newer backup beside a stale outer marker).
/// Use whichever records the newer minor so the downgrade guard still holds.
fn newer_of_marker_and_stamp(
    data_dir: &Path,
    data_version_file: &Path,
    marker: String,
) -> Result<String, String> {
    let Some(marker_mm) = parse_k3s_minor(&marker) else {
        return Err(corrupt_datastore_version_error(
            data_version_file,
            &format!("records an invalid k3s version {marker:?}"),
        ));
    };
    let stamp_path = server_version_stamp(data_dir);
    match read_marker_file(&stamp_path)? {
        MarkerFile::Missing => Ok(marker),
        MarkerFile::Present(stamp) => {
            let Some(stamp_mm) = parse_k3s_minor(&stamp) else {
                return Err(corrupt_datastore_version_error(
                    &stamp_path,
                    &format!("records an invalid k3s version {stamp:?}"),
                ));
            };
            Ok(if marker_mm >= stamp_mm { marker } else { stamp })
        }
        MarkerFile::Empty => Err(corrupt_datastore_version_error(&stamp_path, "is empty")),
        MarkerFile::NonRegular => Err(corrupt_datastore_version_error(
            &stamp_path,
            "is not a regular file",
        )),
    }
}

/// Refuse to install or start a lower Kubernetes minor or skip one or more
/// intermediate minors against an existing datastore without modifying `data_dir`.
pub(in super::super) fn check_datastore_compatible_with(
    data_dir: &Path,
    data_version_file: &Path,
    target_version: &str,
    probe: &StateDbProbe<'_>,
    run_cmd: impl FnMut(&mut Command) -> Result<(i32, String), String>,
) -> Result<(), String> {
    let Some(existing) =
        effective_datastore_version_with(data_dir, data_version_file, probe, run_cmd)?
    else {
        return Ok(());
    };
    let target_mm = parse_k3s_minor(target_version)
        .ok_or_else(|| format!("invalid k3s version {target_version:?}"))?;
    let existing_mm = parse_k3s_minor(&existing).ok_or_else(|| {
        format!(
            "cannot determine minor version of existing cluster data ({existing:?}); \
             while Kubernetes is stopped, either restore a matching datastore backup \
             together with its {} version marker, or back up any state you need and \
             run `kat k8s reset` before starting {target_version}",
            data_version_file.display()
        )
    })?;
    if target_mm < existing_mm {
        return Err(format!(
            "refusing to use k3s {target_version} with existing {existing} cluster data: \
             Kubernetes does not support minor-version downgrades. To start fresh, back up \
             any state you need, run `kat k8s reset` to delete cluster data and persistent \
             volumes, then run `kat k8s start`. To roll back to a pre-upgrade datastore \
             backup instead, stop Kubernetes and restore both the datastore and its \
             matching {} version marker from that backup before starting {target_version} \
             (see the Kubernetes guide's rollback procedure).",
            data_version_file.display()
        ));
    }
    if target_mm.0 != existing_mm.0 || target_mm.1 > existing_mm.1.saturating_add(1) {
        let next_minor = existing_mm.1.saturating_add(1);
        return Err(format!(
            "refusing to upgrade existing {existing} cluster data directly to k3s \
             {target_version}: Kubernetes does not support skipping minor versions. \
             To preserve cluster state, back up first and upgrade one minor at a time \
             (starting with a v{}.{next_minor}.x+k3s1 release). Or, to start fresh on \
             {target_version}, back up any state you need, run `kat k8s reset` to delete \
             cluster data and persistent volumes, then run `kat k8s start`.",
            existing_mm.0
        ));
    }
    Ok(())
}

impl K8s {
    pub(in super::super) fn mark_datastore_version(&self, version: &str) -> Result<(), String> {
        if SHUTTING_DOWN.load(Ordering::SeqCst) {
            return Err("aborted: VM is shutting down".into());
        }
        let _guard = self.op_lock.lock().unwrap_or_else(PoisonError::into_inner);
        if SHUTTING_DOWN.load(Ordering::SeqCst) {
            return Err("aborted: VM is shutting down".into());
        }
        ensure_no_unreaped_k3s()?;
        ensure_no_pending_boot_migration()?;
        {
            let st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if st.running.is_some()
                || matches!(st.phase.as_str(), "starting" | "running" | "stopping")
            {
                return Err(
                    "stop Kubernetes (`kat k8s stop`) before recording the datastore version"
                        .into(),
                );
            }
        }
        mark_datastore_version_at_with(
            Path::new(DATA_DIR),
            Path::new(DATA_VERSION_FILE),
            version,
            &state_db_probe(),
            |cmd| self.run_sqlite_cmd(cmd),
        )?;
        log(&format!("recorded datastore version {version}"));
        Ok(())
    }
}
