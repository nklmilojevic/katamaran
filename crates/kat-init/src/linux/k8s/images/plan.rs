use std::path::Path;
use std::time::Duration;

use crate::containerd_grpc;
use crate::linux::reaper::Reaper;
use crate::linux::service::CONTAINERD_SOCKET;
use crate::oci_rewrite;

use super::ctr::{CtrImage, get_ctr_content_blob, inspect_ctr_config_platform};
use super::sync::{GrpcNamespaceMeta, MobyContentStore};
use super::{EmulationMode, NATIVE_ARCH, SOURCE_DIGEST_LABEL};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in super::super) enum NativeAvailability {
    Present,
    Absent,
    ProbeFailed,
    Stale,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in super::super) enum SyncAction {
    Skip,
    SkipDigestAmd64,
    MirrorNative {
        clear_source_label: bool,
    },
    MirrorRewrite,
    /// A Katamaran amd64 mirror whose source would no longer be mirrored
    /// because emulation is off: kept (never deleted automatically) and logged.
    KeepMirrorEmulationOff,
    /// Kubernetes has an unlabelled image under this name whose digest differs
    /// from Docker's, and sync would otherwise leave it silently.
    ReportDivergedTag,
    Relist,
    ReportProbeError,
    /// `k8s.io` already has an unlabelled tag under this name that is neither
    /// a Katamaran mirror nor an exact copy of the `moby` source, and has no
    /// complete local native content. It is never replaced (a Delete→Create
    /// swap cannot be made atomic, and an interrupted swap could lose a tag
    /// Katamaran cannot rebuild); the user is told how to resolve the conflict.
    ReportUnownedDestination,
    /// An amd64 tag that cannot be mirrored because `amd64 = "off"`; any
    /// existing Kubernetes copy is kept.
    ReportEmulationDisabled,
    /// An amd64 tag that would be mirrored under emulation, but the emulation
    /// state is unknown (e.g. the emulator failed to register at boot).
    ReportEmulationUnavailable,
    /// Docker's tag now points to an image Katamaran cannot mirror (no
    /// linux/arm64 or rewritable linux/amd64 variant); the previous build is
    /// kept under the tag.
    ReportStaleMirror,
}

pub(in super::super) fn unowned_destination_message(name: &str) -> String {
    format!(
        "{name}: not mirroring amd64 image under emulation because Kubernetes already has \
         an image with this name that katamaran cannot safely replace (it was not \
         published by this version of katamaran, or it is a multi-platform image that \
         could still gain local linux/{NATIVE_ARCH} content); katamaran never deletes such \
         an image. Give the Docker image \
         a different local name (`docker tag {name} <new-name> && docker rmi {name}`) and \
         use that name in the pod spec"
    )
}

/// True when a strict native-content probe is needed to tell whether `moby`
/// actually has complete `linux/<native_arch>` content locally (rather than
/// merely advertising a native descriptor in a multi-platform index, or only
/// having 32-bit `linux/arm/*` blobs).
pub(in super::super) fn needs_native_probe(
    name: &str,
    moby: &CtrImage,
    k8s: Option<&CtrImage>,
    emulation: EmulationMode,
    native_arch: &str,
) -> bool {
    let Some(platforms) = moby.platforms.as_deref() else {
        return false;
    };
    if !oci_rewrite::has_native_platform(platforms, native_arch) {
        return false;
    }
    let k8s_is_rewritten = k8s.is_some_and(|k| k.label(SOURCE_DIGEST_LABEL).is_some());
    if k8s_is_rewritten {
        return true;
    }
    if !oci_rewrite::has_amd64_platform(platforms) {
        return false;
    }
    // When `k8s.io` already holds the exact same unlabelled digest, skip the
    // probe whenever the outcome cannot change the sync action (emulation is
    // not enabled, or the reference is digest-pinned and never rewritten).
    // With emulation enabled on a tagged image, keep probing so an unusable
    // same-digest legacy copy is still reported instead of claimed synced.
    let same_unlabelled =
        k8s.is_some_and(|k| k.label(SOURCE_DIGEST_LABEL).is_none() && k.digest == moby.digest);
    !(same_unlabelled
        && (emulation != EmulationMode::Enabled || oci_rewrite::is_digest_reference(name)))
}

/// True when a strict native-content probe on `k8s.io` is needed before
/// deciding whether to preserve an unlabelled destination tag (an unlabelled
/// multi-platform index can advertise `linux/arm64` in `ctr images ls` even
/// when only its `amd64` blobs are cached locally).
pub(in super::super) fn needs_dest_native_probe(
    name: &str,
    moby: &CtrImage,
    k8s: Option<&CtrImage>,
    source_native: NativeAvailability,
    emulation: EmulationMode,
    native_arch: &str,
) -> bool {
    if emulation != EmulationMode::Enabled
        || source_native != NativeAvailability::Absent
        || oci_rewrite::is_digest_reference(name)
    {
        return false;
    }
    let Some(moby_platforms) = moby.platforms.as_deref() else {
        return false;
    };
    if !oci_rewrite::has_amd64_platform(moby_platforms) {
        return false;
    }
    let Some(k) = k8s else {
        return false;
    };
    if k.label(SOURCE_DIGEST_LABEL).is_some() {
        return false;
    }
    k.platforms
        .as_deref()
        .is_some_and(|p| oci_rewrite::has_native_platform(p, native_arch))
}

pub(in super::super) fn classify_native_availability(
    name: &str,
    moby: &CtrImage,
    k8s: Option<&CtrImage>,
    probe: Option<&Result<NativeAvailability, String>>,
    emulation: EmulationMode,
    native_arch: &str,
) -> NativeAvailability {
    let Some(platforms) = moby.platforms.as_deref() else {
        return NativeAvailability::Stale;
    };
    if !oci_rewrite::has_native_platform(platforms, native_arch) {
        return NativeAvailability::Absent;
    }
    if !needs_native_probe(name, moby, k8s, emulation, native_arch) {
        return NativeAvailability::Present;
    }
    match probe {
        Some(Ok(avail)) => *avail,
        Some(Err(_)) | None => NativeAvailability::ProbeFailed,
    }
}

pub(in super::super) fn classify_dest_native_availability(
    k8s: Option<&CtrImage>,
    probe: Option<&Result<NativeAvailability, String>>,
    native_arch: &str,
) -> NativeAvailability {
    let Some(k) = k8s else {
        return NativeAvailability::Absent;
    };
    if k.label(SOURCE_DIGEST_LABEL).is_some() {
        return NativeAvailability::Absent;
    }
    let Some(platforms) = k.platforms.as_deref() else {
        return NativeAvailability::Stale;
    };
    if !oci_rewrite::has_native_platform(platforms, native_arch) {
        return NativeAvailability::Absent;
    }
    match probe {
        Some(Ok(avail)) => *avail,
        Some(Err(_)) | None => NativeAvailability::ProbeFailed,
    }
}

/// Decide how to synchronize a single `moby` image into `k8s.io`. Never
/// claims an image synced when Kubernetes keeps a different image or an
/// unmirrored amd64 tag under the same name.
pub(in super::super) fn plan_sync_action(
    name: &str,
    moby: &CtrImage,
    k8s: Option<&CtrImage>,
    native: NativeAvailability,
    dest_native: NativeAvailability,
    emulation: EmulationMode,
    native_arch: &str,
) -> SyncAction {
    let k8s_is_rewritten = k8s.is_some_and(|k| k.label(SOURCE_DIGEST_LABEL).is_some());
    match native {
        NativeAvailability::ProbeFailed => SyncAction::ReportProbeError,
        NativeAvailability::Stale => SyncAction::Relist,
        NativeAvailability::Present => {
            if let Some(k) = k8s
                && k.digest == moby.digest
                && !k8s_is_rewritten
            {
                SyncAction::Skip
            } else {
                SyncAction::MirrorNative {
                    clear_source_label: k8s_is_rewritten,
                }
            }
        }
        NativeAvailability::Absent => {
            let Some(platforms) = moby.platforms.as_deref() else {
                return SyncAction::Relist;
            };
            let has_amd64 = oci_rewrite::has_amd64_platform(platforms);
            let is_digest_ref = oci_rewrite::is_digest_reference(name);
            let resolved = !platforms.trim().is_empty() && platforms.trim() != "-";
            let k8s_matches_source =
                k8s.is_some_and(|k| k.label(SOURCE_DIGEST_LABEL) == Some(moby.digest.as_str()));

            // Digest-pinned references can never be rewritten because rewriting
            // changes the manifest digest; existing mirrors are kept.
            if is_digest_ref {
                if emulation == EmulationMode::Disabled && k8s_is_rewritten {
                    return SyncAction::KeepMirrorEmulationOff;
                }
                if emulation == EmulationMode::Enabled && has_amd64 {
                    return SyncAction::SkipDigestAmd64;
                }
                if k8s_is_rewritten {
                    return SyncAction::Skip;
                }
                if !resolved {
                    return if k8s.is_some_and(|k| k.digest == moby.digest) {
                        SyncAction::Skip
                    } else {
                        SyncAction::MirrorNative {
                            clear_source_label: false,
                        }
                    };
                }
                return SyncAction::Skip;
            }

            if has_amd64 {
                return match emulation {
                    EmulationMode::Enabled => {
                        if let Some(k) = k8s {
                            if k8s_matches_source {
                                match k.platforms.as_deref() {
                                    None => SyncAction::Relist,
                                    Some(p) if oci_rewrite::has_native_platform(p, native_arch) => {
                                        SyncAction::Skip
                                    }
                                    Some(_) => SyncAction::MirrorRewrite,
                                }
                            } else if k8s_is_rewritten {
                                // Stale Katamaran emulation mirror: update via CAS on `k.digest`.
                                SyncAction::MirrorRewrite
                            } else {
                                // Unlabelled `k8s.io` image (a kubelet/`ctr` pull, a
                                // native mirror, or a copy left by an earlier release):
                                // never replaced. Stay quiet only when its local native
                                // arm64 content is verified complete and it matches
                                // Docker's digest; otherwise report the conflict.
                                match dest_native {
                                    NativeAvailability::Present if k.digest == moby.digest => {
                                        SyncAction::Skip
                                    }
                                    NativeAvailability::Present => SyncAction::ReportDivergedTag,
                                    NativeAvailability::Absent => {
                                        SyncAction::ReportUnownedDestination
                                    }
                                    NativeAvailability::Stale => SyncAction::Relist,
                                    NativeAvailability::ProbeFailed => SyncAction::ReportProbeError,
                                }
                            }
                        } else {
                            SyncAction::MirrorRewrite
                        }
                    }
                    EmulationMode::Disabled => {
                        if k8s_matches_source {
                            SyncAction::KeepMirrorEmulationOff
                        } else {
                            SyncAction::ReportEmulationDisabled
                        }
                    }
                    EmulationMode::Unknown => {
                        if k8s_matches_source {
                            SyncAction::Skip
                        } else {
                            SyncAction::ReportEmulationUnavailable
                        }
                    }
                };
            }

            if !resolved {
                return if k8s_is_rewritten {
                    if emulation == EmulationMode::Disabled {
                        SyncAction::KeepMirrorEmulationOff
                    } else {
                        SyncAction::Skip
                    }
                } else if k8s.is_some_and(|k| k.digest == moby.digest) {
                    SyncAction::Skip
                } else {
                    SyncAction::MirrorNative {
                        clear_source_label: false,
                    }
                };
            }

            // Resolved non-native, non-amd64 image (e.g. linux/s390x): keep any
            // existing Kubernetes copy, and report when Docker's tag moved to a
            // different digest that Katamaran cannot mirror.
            if k8s_is_rewritten {
                if !k8s_matches_source {
                    SyncAction::ReportStaleMirror
                } else if emulation == EmulationMode::Disabled {
                    SyncAction::KeepMirrorEmulationOff
                } else {
                    SyncAction::Skip
                }
            } else if k8s.is_some_and(|k| k.digest != moby.digest) {
                SyncAction::ReportStaleMirror
            } else {
                SyncAction::Skip
            }
        }
    }
}

/// Strictly verify whether `name` in `namespace` (expected to still point to
/// `expected_digest`) has a locally complete `linux/<native_arch>` manifest
/// matching containerd v2.4.2's `images.Manifest` + `platforms.DefaultStrict()`
/// selection (manifest, config, and all layers present locally; never accepting
/// 32-bit `linux/arm/*` or non-baseline variants such as `linux/arm64/v8.2`).
pub(super) fn probe_native_complete(
    reaper: &Reaper,
    namespace: &str,
    name: &str,
    expected_digest: &str,
    native_arch: &str,
) -> Result<NativeAvailability, String> {
    let mut client = containerd_grpc::ContentInfoClient::connect(
        Path::new(CONTAINERD_SOCKET),
        Duration::from_secs(30),
    )?;
    match client.image_digest(namespace, name)? {
        Some(cur) if cur == expected_digest => {}
        _ => return Ok(NativeAvailability::Stale),
    }
    let check = {
        let mut store = MobyContentStore::new(
            GrpcNamespaceMeta {
                client: &mut client,
                namespace,
            },
            |digest: &str, max_bytes: usize| {
                get_ctr_content_blob(reaper, namespace, digest, max_bytes)
            },
            |digest: &str| inspect_ctr_config_platform(reaper, namespace, digest),
        );
        oci_rewrite::has_complete_native_manifest(
            expected_digest,
            oci_rewrite::NativePlatform::linux(native_arch, None),
            &mut store,
        )?
    };
    classify_native_check_outcome(namespace, expected_digest, check, || {
        client.image_digest(namespace, name)
    })
}

/// Distinguish a genuine concurrent retag (`Stale` -> re-list) from a dangling
/// image record whose root manifest blob is missing from `namespace`'s content
/// store (`Err` -> fail immediately instead of relisting into a misleading
/// "changed concurrently" error).
pub(in super::super) fn classify_native_check_outcome(
    namespace: &str,
    expected_digest: &str,
    check: oci_rewrite::NativeManifestCheck,
    mut recheck_digest: impl FnMut() -> Result<Option<String>, String>,
) -> Result<NativeAvailability, String> {
    match check {
        oci_rewrite::NativeManifestCheck::Complete => Ok(NativeAvailability::Present),
        oci_rewrite::NativeManifestCheck::Incomplete => Ok(NativeAvailability::Absent),
        oci_rewrite::NativeManifestCheck::RootMissing => match recheck_digest()? {
            Some(cur) if cur == expected_digest => Err(format!(
                "root manifest blob {expected_digest} is missing from {namespace} content store"
            )),
            _ => Ok(NativeAvailability::Stale),
        },
    }
}

pub(in super::super) fn classify_prepare_root_missing(
    name: &str,
    expected_digest: &str,
    current_digest: Result<Option<String>, String>,
) -> Result<(), String> {
    match current_digest {
        Ok(Some(cur)) if cur == expected_digest => Err(format!(
            "{name}: root manifest blob {expected_digest} is missing from moby content store"
        )),
        Ok(_) => Ok(()),
        Err(e) => Err(format!(
            "{name}: root manifest blob {expected_digest} is missing from moby content store (re-check failed: {e})"
        )),
    }
}
