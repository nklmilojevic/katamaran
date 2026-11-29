use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Receiver;
use std::thread;
use std::time::{Duration, Instant};

use crate::containerd_grpc;
use crate::linux::reaper::{DEFAULT_POST_EXIT_DRAIN, Reaper, RunBoundedOpts, drain_pipe_capped};
use crate::linux::service::{CONTAINERD_SOCKET, ChildTarget};
use crate::linux::sys::pipe;
use crate::oci_rewrite;

use super::super::{IMAGE_SYNC_LOCK, PATH, log};
use super::ctr::{CtrImage, get_ctr_content_blob, inspect_ctr_config_platform, list_ctr_images};
use super::plan::{
    SyncAction, classify_dest_native_availability, classify_native_availability,
    classify_prepare_root_missing, needs_dest_native_probe, needs_native_probe, plan_sync_action,
    probe_native_complete, unowned_destination_message,
};
use super::{
    MAX_SYNC_RETRIES, NATIVE_ARCH, SOURCE_DIGEST_LABEL, SyncNotice, SyncNoticeKind,
    current_emulation_mode,
};

pub(in super::super) fn sync_moby_images(reaper: &Reaper) -> Result<(), String> {
    sync_moby_images_inner(reaper, None)
}

pub(super) fn sync_moby_images_inner(
    reaper: &Reaper,
    stop: Option<&AtomicBool>,
) -> Result<(), String> {
    let mut sync_log = IMAGE_SYNC_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    if stop.is_some_and(|s| s.load(Ordering::Acquire)) {
        return Ok(());
    }
    let mut failures: Vec<String> = Vec::new();
    let mut only_refs: Option<HashSet<String>> = None;
    let mut logged_unknown: Vec<String> = Vec::new();
    let mut active_notices: BTreeSet<SyncNotice> = BTreeSet::new();
    let mut completed_full_scan = false;

    for attempt in 0..=MAX_SYNC_RETRIES {
        if stop.is_some_and(|s| s.load(Ordering::Acquire)) {
            return Ok(());
        }
        // Re-read the emulation state on every pass so a retry never acts on
        // a stale reading.
        let emulation = current_emulation_mode(&mut logged_unknown);
        let moby = match list_ctr_images(reaper, "moby") {
            Ok(m) => m,
            Err(e) => {
                failures.push(e);
                break;
            }
        };
        if moby.is_empty() {
            if attempt == 0 {
                completed_full_scan = true;
            }
            break;
        }
        let k8s = match list_ctr_images(reaper, "k8s.io") {
            Ok(k) => k,
            Err(e) => {
                failures.push(e);
                break;
            }
        };
        if attempt == 0 {
            completed_full_scan = true;
        }

        let candidates: Vec<(String, CtrImage)> = match &only_refs {
            Some(filter) => moby
                .iter()
                .filter(|(name, _)| filter.contains(*name))
                .map(|(n, i)| (n.clone(), i.clone()))
                .collect(),
            None => moby.iter().map(|(n, i)| (n.clone(), i.clone())).collect(),
        };

        let mut retry_refs: HashSet<String> = HashSet::new();

        for (name, img) in candidates {
            if stop.is_some_and(|s| s.load(Ordering::Acquire)) {
                return Ok(());
            }
            // `moby-dangling@<digest>` is how Docker's containerd image store
            // keeps untagged images; never mirror or report those.
            if name.starts_with("sha256:")
                || name.starts_with("moby-dangling@")
                || name.contains("<none>")
            {
                continue;
            }
            let k8s_img = k8s.get(&name);
            let source_probe = needs_native_probe(&name, &img, k8s_img, emulation, NATIVE_ARCH)
                .then(|| probe_native_complete(reaper, "moby", &name, &img.digest, NATIVE_ARCH));
            let native = classify_native_availability(
                &name,
                &img,
                k8s_img,
                source_probe.as_ref(),
                emulation,
                NATIVE_ARCH,
            );
            let dest_probe =
                if needs_dest_native_probe(&name, &img, k8s_img, native, emulation, NATIVE_ARCH) {
                    k8s_img.map(|k| {
                        probe_native_complete(reaper, "k8s.io", &name, &k.digest, NATIVE_ARCH)
                    })
                } else {
                    None
                };
            let dest_native =
                classify_dest_native_availability(k8s_img, dest_probe.as_ref(), NATIVE_ARCH);
            match plan_sync_action(
                &name,
                &img,
                k8s_img,
                native,
                dest_native,
                emulation,
                NATIVE_ARCH,
            ) {
                SyncAction::Skip => {}
                SyncAction::SkipDigestAmd64 => {
                    let notice = SyncNotice {
                        kind: SyncNoticeKind::SkipDigestAmd64,
                        name: name.clone(),
                        digest: img.digest.clone(),
                    };
                    active_notices.insert(notice.clone());
                    if sync_log.should_log(notice) {
                        log(&format!(
                            "skipping amd64 rewrite for digest-pinned image {name}; tag it locally to run under emulation"
                        ));
                    }
                }
                SyncAction::ReportProbeError => {
                    let detail = source_probe
                        .as_ref()
                        .and_then(|r| r.as_ref().err())
                        .or_else(|| dest_probe.as_ref().and_then(|r| r.as_ref().err()))
                        .map(String::as_str)
                        .unwrap_or("native platform check unavailable");
                    if k8s_img.is_some() {
                        log(&format!(
                            "preserving existing Kubernetes image for {name}: {detail}"
                        ));
                    } else {
                        log(&format!(
                            "skipping {name} due to native platform check error: {detail}"
                        ));
                    }
                    failures.push(format!("{name}: {detail}"));
                }
                SyncAction::Relist => {
                    retry_refs.insert(name);
                }
                SyncAction::ReportEmulationDisabled => {
                    let msg = if k8s_img.is_some() {
                        format!(
                            "{name}: amd64 image not mirrored because amd64 emulation is off; existing Kubernetes copy is kept"
                        )
                    } else {
                        format!("{name}: amd64 image not mirrored because amd64 emulation is off")
                    };
                    log(&msg);
                    failures.push(msg);
                }
                SyncAction::ReportEmulationUnavailable => {
                    let msg = if k8s_img.is_some() {
                        format!(
                            "{name}: amd64 image not mirrored: amd64 emulation is unavailable (see the guest log); existing Kubernetes copy is kept"
                        )
                    } else {
                        format!(
                            "{name}: amd64 image not mirrored: amd64 emulation is unavailable (see the guest log)"
                        )
                    };
                    log(&msg);
                    failures.push(msg);
                }
                SyncAction::ReportStaleMirror => {
                    let msg = format!(
                        "{name}: Docker now points to {} with no linux/{NATIVE_ARCH} or linux/amd64 variant to mirror; Kubernetes keeps the previous build under this tag",
                        img.digest
                    );
                    log(&msg);
                    failures.push(msg);
                }
                SyncAction::ReportDivergedTag => {
                    let msg = format!(
                        "{name}: Kubernetes keeps a different image under this name ({}) than Docker ({}); katamaran never replaces an image it did not publish. Give the Docker image a different local name (`docker tag {name} <new-name> && docker rmi {name}`) and use that name in the pod spec",
                        k8s_img.map(|k| k.digest.as_str()).unwrap_or("-"),
                        img.digest
                    );
                    log(&msg);
                    failures.push(msg);
                }
                SyncAction::ReportUnownedDestination => {
                    let msg = unowned_destination_message(&name);
                    log(&msg);
                    failures.push(msg);
                }
                SyncAction::KeepMirrorEmulationOff => {
                    // Never deleted automatically: a pod may still use it, and
                    // its Docker source may be gone. Leaking it is acceptable.
                    let notice = SyncNotice {
                        kind: SyncNoticeKind::KeepMirrorEmulationOff,
                        name: name.clone(),
                        digest: format!(
                            "{}:{}",
                            img.digest,
                            k8s_img.map(|k| k.digest.as_str()).unwrap_or("")
                        ),
                    };
                    active_notices.insert(notice.clone());
                    if sync_log.should_log(notice) {
                        log(&format!(
                            "keeping amd64 mirror {name} in Kubernetes although amd64 emulation is off"
                        ));
                    }
                }
                SyncAction::MirrorNative { clear_source_label } => {
                    match mirror_native_image(reaper, &name) {
                        Ok(()) => {
                            if clear_source_label
                                && let Err(e) = clear_source_digest_label(reaper, &name)
                            {
                                log(&format!("clear source-digest label on {name}: {e}"));
                                failures.push(format!("{name}: {e}"));
                            }
                        }
                        Err(e) => {
                            log(&format!("mirror image {name}: {e}"));
                            failures.push(format!("{name}: {e}"));
                        }
                    }
                }
                SyncAction::MirrorRewrite => {
                    // Only a Katamaran publication is ever replaced: the tag
                    // must carry the source-digest label AND its manifest the
                    // publication annotation (a stale label on a native import
                    // is not ownership). Anything else is reported, not touched.
                    if let Some(k) = k8s_img {
                        let owned = k.label(SOURCE_DIGEST_LABEL).is_some()
                            && match is_katamaran_published(reaper, &name, &k.digest) {
                                Ok(owned) => owned,
                                Err(e) => {
                                    log(&format!("mirror image {name}: {e}"));
                                    failures.push(format!("{name}: {e}"));
                                    continue;
                                }
                            };
                        if !owned {
                            let msg = unowned_destination_message(&name);
                            log(&msg);
                            failures.push(msg);
                            continue;
                        }
                    }
                    let mut info_client = match containerd_grpc::ContentInfoClient::connect(
                        Path::new(CONTAINERD_SOCKET),
                        Duration::from_secs(30),
                    ) {
                        Ok(c) => c,
                        Err(e) => {
                            log(&format!("mirror image {name}: {e}"));
                            failures.push(format!("{name}: {e}"));
                            continue;
                        }
                    };
                    let prepare_res = {
                        let mut store = MobyContentStore::new(
                            GrpcNamespaceMeta {
                                client: &mut info_client,
                                namespace: "moby",
                            },
                            |digest: &str, max_bytes: usize| {
                                get_ctr_content_blob(reaper, "moby", digest, max_bytes)
                            },
                            |digest: &str| inspect_ctr_config_platform(reaper, "moby", digest),
                        );
                        oci_rewrite::prepare_rewrite_from_store(
                            &img.digest,
                            NATIVE_ARCH,
                            &mut store,
                        )
                    };
                    let plan = match prepare_res {
                        Ok(oci_rewrite::PrepareRewrite::Ready(plan)) => *plan,
                        Ok(oci_rewrite::PrepareRewrite::RootMissing) => {
                            match classify_prepare_root_missing(
                                &name,
                                &img.digest,
                                info_client.image_digest("moby", &name),
                            ) {
                                Ok(()) => {
                                    retry_refs.insert(name);
                                }
                                Err(msg) => {
                                    log(&msg);
                                    failures.push(msg);
                                }
                            }
                            continue;
                        }
                        Ok(oci_rewrite::PrepareRewrite::NotAvailable) => {
                            // No complete amd64 variant to rewrite. With
                            // emulation on, never delete an existing mirror
                            // for this: keep it and report.
                            let msg = format!(
                                "{name}: no complete local linux/amd64 variant to mirror under emulation"
                            );
                            log(&msg);
                            failures.push(msg);
                            continue;
                        }
                        Err(e) => {
                            log(&format!("prepare amd64 rewrite for {name}: {e}"));
                            failures.push(format!("{name}: {e}"));
                            continue;
                        }
                    };
                    let selected_platform = plan.selected_platform.clone();
                    // `publish_rewritten_image` re-verifies the target digest
                    // and labels against this evidence before deleting.
                    let expected_k8s = k8s_img.map(|k| containerd_grpc::ExpectedK8sTarget {
                        digest: k.digest.as_str(),
                        is_cri_managed: k.label("io.cri-containerd.image") == Some("managed"),
                    });
                    match containerd_grpc::publish_rewritten_image(
                        Path::new(CONTAINERD_SOCKET),
                        &name,
                        SOURCE_DIGEST_LABEL,
                        expected_k8s,
                        &plan,
                        Duration::from_secs(120),
                    ) {
                        Ok(_) => log(&format!(
                            "mirrored amd64 image {name} ({selected_platform}) as linux/{NATIVE_ARCH} (runs under emulation)"
                        )),
                        Err(
                            containerd_grpc::PublishError::SourceChanged { .. }
                            | containerd_grpc::PublishError::DestinationChanged { .. },
                        ) => {
                            retry_refs.insert(name);
                        }
                        Err(containerd_grpc::PublishError::ReplacementUncertain(e)) => {
                            // Nothing was released; report it and re-list (when
                            // retries remain) so a missing tag is recreated
                            // from Docker.
                            log(&format!("mirror image {name}: {e}; re-listing"));
                            failures.push(format!("{name}: {e}"));
                            if attempt < MAX_SYNC_RETRIES {
                                retry_refs.insert(name);
                            }
                        }
                        Err(containerd_grpc::PublishError::Failed(e)) => {
                            log(&format!("mirror image {name}: {e}"));
                            failures.push(format!("{name}: {e}"));
                        }
                    }
                }
            }
        }

        if retry_refs.is_empty() {
            break;
        }
        if attempt == MAX_SYNC_RETRIES {
            let mut stuck: Vec<String> = retry_refs.into_iter().collect();
            stuck.sort();
            for name in stuck {
                let msg = format!("{name}: image target changed concurrently during sync");
                log(&msg);
                failures.push(msg);
            }
            break;
        }
        // Brief backoff so a burst of Docker retags can settle before the
        // next pass re-lists.
        thread::sleep(Duration::from_millis(250 * (attempt as u64 + 1)));
        only_refs = Some(retry_refs);
    }

    if completed_full_scan {
        sync_log.retain_active(&active_notices);
    }

    if !failures.is_empty() {
        return Err(format!("failed to mirror images: {}", failures.join("; ")));
    }
    Ok(())
}

/// Upper bound for a manifest `publish_rewritten_image` can have written: the
/// rewriter's whole metadata budget plus room for the publication annotation.
const PUBLISHED_MANIFEST_MAX_BYTES: usize = oci_rewrite::MAX_TOTAL_METADATA_BYTES + (64 << 10);

/// Whether the `k8s.io` manifest at `digest` was published by Katamaran (it
/// carries the per-publication annotation). The source-digest label alone is
/// not proof (a native import whose label clearing failed still carries it).
/// Content is immutable per digest and every delete is conditional on that
/// digest, so this check cannot race. A manifest larger than any publication
/// could be is not ours.
fn is_katamaran_published(reaper: &Reaper, name: &str, digest: &str) -> Result<bool, String> {
    match get_ctr_content_blob(reaper, "k8s.io", digest, PUBLISHED_MANIFEST_MAX_BYTES) {
        Ok(manifest) => Ok(is_published_mirror_manifest(&manifest)),
        Err(oci_rewrite::BlobReadError::TooLarge(_)) => Ok(false),
        Err(oci_rewrite::BlobReadError::Other(e)) => {
            Err(format!("read k8s.io manifest {digest} of {name}: {e}"))
        }
    }
}

/// True when `manifest` carries [`containerd_grpc::PUBLICATION_ANNOTATION`],
/// which only `publish_rewritten_image` ever writes.
pub(in super::super) fn is_published_mirror_manifest(manifest: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(manifest).is_ok_and(|v| {
        v.get("annotations")
            .and_then(|a| a.get(containerd_grpc::PUBLICATION_ANNOTATION))
            .is_some_and(serde_json::Value::is_string)
    })
}

fn clear_source_digest_label(reaper: &Reaper, name: &str) -> Result<(), String> {
    let mut cmd = Command::new("/usr/bin/ctr");
    cmd.args([
        "-a",
        CONTAINERD_SOCKET,
        "-n",
        "k8s.io",
        "images",
        "label",
        name,
        &format!("{SOURCE_DIGEST_LABEL}="),
    ]);
    let out = reaper
        .run_bounded(&mut cmd, RunBoundedOpts::new(Duration::from_secs(15)))
        .map_err(|e| format!("ctr images label {name}: {e}"))?;
    if out.code == 0 {
        return Ok(());
    }
    let stdout = out.stdout_lossy();
    let stderr = out.stderr_lossy();
    let detail = if stderr.trim().is_empty() {
        stdout.trim()
    } else {
        stderr.trim()
    };
    Err(format!(
        "ctr images label {name} exited {}: {detail}",
        out.code
    ))
}

pub(in super::super) trait MobyContentMeta {
    fn blob_size(&mut self, digest: &str) -> Result<Option<u64>, String>;
    fn batch_blob_sizes(&mut self, digests: &[&str]) -> Result<HashMap<String, u64>, String>;
}

pub(super) struct GrpcNamespaceMeta<'a> {
    pub(super) client: &'a mut containerd_grpc::ContentInfoClient,
    pub(super) namespace: &'a str,
}

impl MobyContentMeta for GrpcNamespaceMeta<'_> {
    fn blob_size(&mut self, digest: &str) -> Result<Option<u64>, String> {
        self.client.blob_size(self.namespace, digest)
    }

    fn batch_blob_sizes(&mut self, digests: &[&str]) -> Result<HashMap<String, u64>, String> {
        self.client.batch_blob_sizes(self.namespace, digests)
    }
}

/// Upper bound on cached `Content.Info` lookups per `MobyContentStore`.
const MAX_MOBY_CACHE_ENTRIES: usize = oci_rewrite::MAX_STAT_LOOKUPS;

/// Lazy, caching `moby` content-store adapter that resolves authoritative blob
/// sizes via direct digest-keyed `Content.Info` lookups (single and bounded
/// batches; never `Content.List`) so unrelated blobs in `moby` never slow or
/// block a rewrite. Rejects over-budget metadata blobs before running
/// `ctr content get`, keeping the bounded stdout read as a backstop.
pub(in super::super) struct MobyContentStore<M, F, C> {
    cache: HashMap<String, Option<u64>>,
    pub(in super::super) meta: M,
    fetch: F,
    inspect_config: C,
}

impl<M, F, C> MobyContentStore<M, F, C>
where
    M: MobyContentMeta,
    F: FnMut(&str, usize) -> Result<Vec<u8>, oci_rewrite::BlobReadError>,
    C: FnMut(&str) -> Result<Option<oci_rewrite::ConfigPlatform>, String>,
{
    pub(in super::super) fn new(meta: M, fetch: F, inspect_config: C) -> Self {
        Self {
            cache: HashMap::new(),
            meta,
            fetch,
            inspect_config,
        }
    }

    fn cache_insert(&mut self, digest: &str, size: Option<u64>) {
        if self.cache.len() < MAX_MOBY_CACHE_ENTRIES || self.cache.contains_key(digest) {
            self.cache.insert(digest.to_string(), size);
        }
    }
}

impl<M, F, C> oci_rewrite::BlobStore for MobyContentStore<M, F, C>
where
    M: MobyContentMeta,
    F: FnMut(&str, usize) -> Result<Vec<u8>, oci_rewrite::BlobReadError>,
    C: FnMut(&str) -> Result<Option<oci_rewrite::ConfigPlatform>, String>,
{
    fn blob_size(&mut self, digest: &str) -> Result<Option<u64>, String> {
        if let Some(&cached) = self.cache.get(digest) {
            return Ok(cached);
        }
        let size = self.meta.blob_size(digest)?;
        self.cache_insert(digest, size);
        Ok(size)
    }

    fn batch_blob_sizes(&mut self, digests: &[&str]) -> Result<HashMap<String, u64>, String> {
        let mut out = HashMap::new();
        let mut uncached = Vec::new();
        let mut seen = HashSet::new();
        for &digest in digests {
            if let Some(&cached) = self.cache.get(digest) {
                if let Some(size) = cached {
                    out.insert(digest.to_string(), size);
                }
                continue;
            }
            if seen.insert(digest) {
                uncached.push(digest);
            }
        }
        if !uncached.is_empty() {
            let found = self.meta.batch_blob_sizes(&uncached)?;
            for digest in uncached {
                let size = found.get(digest).copied();
                self.cache_insert(digest, size);
                if let Some(sz) = size {
                    out.insert(digest.to_string(), sz);
                }
            }
        }
        Ok(out)
    }

    fn read_json_blob(
        &mut self,
        digest: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>, oci_rewrite::BlobReadError> {
        let Some(size) = self
            .blob_size(digest)
            .map_err(oci_rewrite::BlobReadError::Other)?
        else {
            return Err(oci_rewrite::BlobReadError::Other(format!(
                "blob {digest} missing from moby content store"
            )));
        };
        if size > max_bytes as u64 {
            return Err(oci_rewrite::BlobReadError::TooLarge(format!(
                "blob {digest} ({size} bytes) exceeds {max_bytes}-byte remaining budget"
            )));
        }
        (self.fetch)(digest, max_bytes)
    }

    fn inspect_config_platform(
        &mut self,
        digest: &str,
    ) -> Result<Option<oci_rewrite::ConfigPlatform>, String> {
        if self.blob_size(digest)?.is_none() {
            return Ok(None);
        }
        (self.inspect_config)(digest)
    }
}

/// Grace periods for `ctr images import` to commit or abort after
/// `ctr images export` exits.
const IMPORT_COMMIT_GRACE: Duration = Duration::from_secs(5);
const IMPORT_ABORT_GRACE: Duration = Duration::from_secs(2);

pub(in super::super) fn import_wait_grace(exp_res: &Result<i32, String>) -> Duration {
    if matches!(exp_res, Ok(0)) {
        IMPORT_COMMIT_GRACE
    } else {
        IMPORT_ABORT_GRACE
    }
}

/// Stream a native image from `moby` to `k8s.io` via two Reaper-managed `ctr`
/// processes connected by an OS pipe, verifying both exit statuses.
fn mirror_native_image(reaper: &Reaper, name: &str) -> Result<(), String> {
    let timeout = Duration::from_secs(120);
    let (pipe_r, pipe_w) = pipe().map_err(|e| format!("pipe: {e}"))?;
    let (exp_err_r, exp_err_w) = pipe().map_err(|e| format!("pipe: {e}"))?;
    let (imp_err_r, imp_err_w) = pipe().map_err(|e| format!("pipe: {e}"))?;
    let (exp_wake_r, exp_wake_w) = pipe().map_err(|e| format!("pipe: {e}"))?;
    let (imp_wake_r, imp_wake_w) = pipe().map_err(|e| format!("pipe: {e}"))?;

    // `--local` avoids containerd's transfer-API progress handler writing
    // status lines onto stdout (the archive stream itself) when exporting to `-`.
    let exp_args = [
        "-a",
        CONTAINERD_SOCKET,
        "-n",
        "moby",
        "images",
        "export",
        "--local",
        "-",
        name,
    ];
    let imp_args = [
        "-a",
        CONTAINERD_SOCKET,
        "-n",
        "k8s.io",
        "images",
        "import",
        "--digests",
        "-",
    ];

    let mut exp = Command::new("/usr/bin/ctr");
    exp.args(exp_args)
        .env("PATH", PATH)
        .stdin(Stdio::null())
        .stdout(Stdio::from(pipe_w))
        .stderr(Stdio::from(exp_err_w));
    let (exp_target, exp_rx) = reaper
        .spawn_pidfd(&mut exp)
        .map_err(|e| format!("spawn ctr export: {e}"))?;
    exp.stdout(Stdio::null()).stderr(Stdio::null());

    let mut imp = Command::new("/usr/bin/ctr");
    imp.args(imp_args)
        .env("PATH", PATH)
        .stdin(Stdio::from(pipe_r))
        .stdout(Stdio::null())
        .stderr(Stdio::from(imp_err_w));
    let (imp_target, imp_rx) = match reaper.spawn_pidfd(&mut imp) {
        Ok(v) => v,
        Err(e) => {
            reaper.signal_target(&exp_target, libc::SIGKILL);
            let _ = exp_rx.recv_timeout(Duration::from_secs(2));
            return Err(format!("spawn ctr import: {e}"));
        }
    };
    imp.stdin(Stdio::null()).stderr(Stdio::null());

    let kill_both = || {
        reaper.signal_target(&exp_target, libc::SIGKILL);
        reaper.signal_target(&imp_target, libc::SIGKILL);
        let _ = exp_rx.recv_timeout(Duration::from_secs(2));
        let _ = imp_rx.recv_timeout(Duration::from_secs(2));
    };

    let exp_err_t = match thread::Builder::new()
        .name("k8s-ctr-exp-err".into())
        .spawn(move || {
            let bytes = drain_pipe_capped(
                exp_err_r,
                Some(exp_wake_r),
                64 << 10,
                DEFAULT_POST_EXIT_DRAIN,
            );
            String::from_utf8_lossy(&bytes).trim().to_string()
        }) {
        Ok(h) => h,
        Err(e) => {
            kill_both();
            drop(exp_wake_w);
            drop(imp_wake_w);
            return Err(format!("spawn ctr export stderr reader: {e}"));
        }
    };
    let imp_err_t = match thread::Builder::new()
        .name("k8s-ctr-imp-err".into())
        .spawn(move || {
            let bytes = drain_pipe_capped(
                imp_err_r,
                Some(imp_wake_r),
                64 << 10,
                DEFAULT_POST_EXIT_DRAIN,
            );
            String::from_utf8_lossy(&bytes).trim().to_string()
        }) {
        Ok(h) => h,
        Err(e) => {
            kill_both();
            drop(exp_wake_w);
            drop(imp_wake_w);
            let _ = exp_err_t.join();
            return Err(format!("spawn ctr import stderr reader: {e}"));
        }
    };

    let deadline = Instant::now() + timeout;
    let wait_one = |target: &ChildTarget,
                    rx: &Receiver<i32>,
                    label: &str,
                    min_grace: Duration|
     -> Result<i32, String> {
        let left = deadline
            .saturating_duration_since(Instant::now())
            .max(min_grace);
        match rx.recv_timeout(left) {
            Ok(s) => Ok(if libc::WIFEXITED(s) {
                libc::WEXITSTATUS(s)
            } else {
                128 + libc::WTERMSIG(s)
            }),
            Err(_) => {
                reaper.signal_target(target, libc::SIGKILL);
                let _ = rx.recv_timeout(Duration::from_secs(2));
                Err(format!("{label} timed out"))
            }
        }
    };

    let exp_res = wait_one(&exp_target, &exp_rx, "ctr export", Duration::ZERO);
    drop(exp_wake_w);
    let imp_grace = import_wait_grace(&exp_res);
    let imp_res = wait_one(&imp_target, &imp_rx, "ctr import", imp_grace);
    drop(imp_wake_w);
    let exp_err = exp_err_t.join().unwrap_or_default();
    let imp_err = imp_err_t.join().unwrap_or_default();

    combine_mirror_results(exp_res, &exp_err, imp_res, &imp_err)
}

fn format_child_failure(label: &str, res: Result<i32, String>, stderr: &str) -> Option<String> {
    match res {
        Ok(0) => None,
        Ok(code) => {
            if stderr.is_empty() {
                Some(format!("{label} exited {code}"))
            } else {
                Some(format!("{label} exited {code}: {stderr}"))
            }
        }
        Err(timeout) => {
            if stderr.is_empty() {
                Some(timeout)
            } else {
                Some(format!("{timeout}: {stderr}"))
            }
        }
    }
}

pub(in super::super) fn combine_mirror_results(
    exp_res: Result<i32, String>,
    exp_err: &str,
    imp_res: Result<i32, String>,
    imp_err: &str,
) -> Result<(), String> {
    let mut parts = Vec::new();
    if let Some(exp_msg) = format_child_failure("ctr export", exp_res, exp_err) {
        parts.push(exp_msg);
    }
    if let Some(imp_msg) = format_child_failure("ctr import", imp_res, imp_err) {
        parts.push(imp_msg);
    }
    if !parts.is_empty() {
        return Err(parts.join("; "));
    }
    Ok(())
}
