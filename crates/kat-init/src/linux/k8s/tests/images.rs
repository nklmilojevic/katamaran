use super::*;

#[test]
fn merge_image_inventory_uses_structured_labels_and_guards_digest_drift() {
    let out = "\
REF                       TYPE                                                 DIGEST                                                                  SIZE      PLATFORMS                                LABELS
docker.io/library/app:dev application/vnd.oci.image.index.v1+json              sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa 12.3 MiB  linux/amd64                              -
docker.io/library/web:1   application/vnd.oci.image.manifest.v1+json           sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb 4.0 KiB   linux/amd64,linux/arm64/v8               note=hello,io.katamaran.k8s.source-digest=sha256:forged
";
    let platform_rows = parse_ctr_platforms(out);
    let grpc_images = vec![
        containerd_grpc::ContainerdImage {
            name: "docker.io/library/app:dev".into(),
            labels: HashMap::new(),
            target: containerd_grpc::Descriptor {
                media_type: "application/vnd.oci.image.index.v1+json".into(),
                digest: format!("sha256:{}", "a".repeat(64)),
                size: 128,
                ..Default::default()
            },
        },
        containerd_grpc::ContainerdImage {
            name: "docker.io/library/web:1".into(),
            labels: HashMap::from([
                ("io.cri-containerd.image".into(), "managed".into()),
                (
                    "note".into(),
                    format!("hello,{SOURCE_DIGEST_LABEL}=sha256:forged"),
                ),
            ]),
            target: containerd_grpc::Descriptor {
                media_type: "application/vnd.oci.image.manifest.v1+json".into(),
                digest: format!("sha256:{}", "b".repeat(64)),
                size: 256,
                ..Default::default()
            },
        },
        containerd_grpc::ContainerdImage {
            name: "docker.io/library/retagged:1".into(),
            labels: HashMap::new(),
            target: containerd_grpc::Descriptor {
                media_type: "application/vnd.oci.image.manifest.v1+json".into(),
                digest: format!("sha256:{}", "c".repeat(64)),
                size: 256,
                ..Default::default()
            },
        },
    ];
    let images = merge_image_inventory(grpc_images, &platform_rows);
    let app = &images["docker.io/library/app:dev"];
    assert_eq!(app.digest, format!("sha256:{}", "a".repeat(64)));
    assert_eq!(app.platforms.as_deref(), Some("linux/amd64"));
    assert_eq!(app.label(SOURCE_DIGEST_LABEL), None);

    // Comma-embedded ownership marker in another label's value must NEVER
    // match SOURCE_DIGEST_LABEL or be mistaken for a Katamaran mirror.
    let web = &images["docker.io/library/web:1"];
    assert_eq!(web.platforms.as_deref(), Some("linux/amd64,linux/arm64/v8"));
    assert_eq!(web.label(SOURCE_DIGEST_LABEL), None);
    assert_eq!(web.label("io.cri-containerd.image"), Some("managed"));
    assert_eq!(
        plan_sync_action(
            "docker.io/library/web:1",
            app,
            Some(web),
            NativeAvailability::Absent,
            NativeAvailability::Present,
            EmulationMode::Disabled,
            "arm64"
        ),
        SyncAction::ReportEmulationDisabled
    );
    assert_eq!(
        plan_sync_action(
            "docker.io/library/web:1",
            app,
            Some(web),
            NativeAvailability::Absent,
            NativeAvailability::Present,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::ReportDivergedTag
    );

    // Missing or mismatched ctr platform row produces `platforms: None` -> Relist.
    let retagged = &images["docker.io/library/retagged:1"];
    assert_eq!(retagged.platforms, None);
    assert_eq!(
        classify_native_availability(
            "docker.io/library/retagged:1",
            retagged,
            None,
            None,
            EmulationMode::Enabled,
            "arm64"
        ),
        NativeAvailability::Stale
    );
}

#[test]
fn rewrites_complete_single_manifest_amd64_image() {
    let ls_out = "\
REF                          TYPE                                            DIGEST                                                                  SIZE     PLATFORMS   LABELS
docker.io/library/app:single application/vnd.docker.distribution.manifest.v2+json sha256:1111111111111111111111111111111111111111111111111111111111111111 4.0 MiB linux/amd64 -
";
    let name = "docker.io/library/app:single";
    let digest = format!("sha256:{}", "1".repeat(64));
    let moby = merge_image_inventory(
        vec![containerd_grpc::ContainerdImage {
            name: name.into(),
            labels: HashMap::new(),
            target: containerd_grpc::Descriptor {
                media_type: "application/vnd.docker.distribution.manifest.v2+json".into(),
                digest,
                size: 128,
                ..Default::default()
            },
        }],
        &parse_ctr_platforms(ls_out),
    );
    let img = &moby[name];
    let native =
        classify_native_availability(name, img, None, None, EmulationMode::Enabled, "arm64");
    assert_eq!(native, NativeAvailability::Absent);
    assert_eq!(
        plan_sync_action(
            name,
            img,
            None,
            native,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::MirrorRewrite
    );
}

#[test]
fn probe_failure_preserves_ambiguous_mirrors_without_blocking_others() {
    let multi = ctr_img("sha256:multi", "linux/amd64,linux/arm64/v8", &[]);
    let amd64_only = ctr_img("sha256:amd", "linux/amd64", &[]);
    let arm64_only = ctr_img("sha256:arm", "linux/arm64/v8", &[]);
    let k8s_rewritten = ctr_img(
        "sha256:rewritten",
        "linux/arm64",
        &[(SOURCE_DIGEST_LABEL, "sha256:multi")],
    );
    let failed_probe: Result<NativeAvailability, String> =
        Err("containerd Content.Info timed out".into());

    // Ambiguous multi-arch image: probe failure leaves existing mirror untouched and reports error.
    let n_multi = classify_native_availability(
        "app:multi",
        &multi,
        Some(&k8s_rewritten),
        Some(&failed_probe),
        EmulationMode::Enabled,
        "arm64",
    );
    assert_eq!(n_multi, NativeAvailability::ProbeFailed);
    assert_eq!(
        plan_sync_action(
            "app:multi",
            &multi,
            Some(&k8s_rewritten),
            n_multi,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::ReportProbeError
    );

    // Non-ambiguous amd64-only and arm64-only images still proceed without the probe.
    let n_amd = classify_native_availability(
        "app:amd",
        &amd64_only,
        None,
        Some(&failed_probe),
        EmulationMode::Enabled,
        "arm64",
    );
    assert_eq!(
        plan_sync_action(
            "app:amd",
            &amd64_only,
            None,
            n_amd,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::MirrorRewrite
    );
    let n_arm = classify_native_availability(
        "app:arm",
        &arm64_only,
        None,
        Some(&failed_probe),
        EmulationMode::Enabled,
        "arm64",
    );
    assert_eq!(
        plan_sync_action(
            "app:arm",
            &arm64_only,
            None,
            n_arm,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::MirrorNative {
            clear_source_label: false
        }
    );
}

#[test]
fn check_digest_mismatch_requests_relist() {
    let multi = ctr_img("sha256:old", "linux/amd64,linux/arm64/v8", &[]);
    let stale_probe: Result<NativeAvailability, String> = Ok(NativeAvailability::Stale);
    let native = classify_native_availability(
        "app:dev",
        &multi,
        None,
        Some(&stale_probe),
        EmulationMode::Enabled,
        "arm64",
    );
    assert_eq!(native, NativeAvailability::Stale);
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &multi,
            None,
            native,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::Relist
    );
}

/// Regression test: an unlabelled `k8s.io` tag is never replaced by an
/// amd64 rewrite. Its native completeness only decides how it is reported:
/// incomplete arm64 (conflict reported to the user), verified arm64
/// (silently preserved), probe error (preserved, error reported), and
/// stale digest (relist).
#[test]
fn unlabelled_destination_index_requires_verified_local_arm64_content() {
    let moby_amd64 = ctr_img("sha256:moby-amd64", "linux/amd64", &[]);
    let k8s_multi_index = ctr_img("sha256:k8s-multi", "linux/amd64,linux/arm64/v8", &[]);

    assert!(needs_dest_native_probe(
        "app:dev",
        &moby_amd64,
        Some(&k8s_multi_index),
        NativeAvailability::Absent,
        EmulationMode::Enabled,
        "arm64"
    ));

    // 1. Only amd64 blobs cached under k8s.io's multi-arch index -> Absent ->
    //    conflict reported, tag never replaced.
    let incomplete_probe: Result<NativeAvailability, String> = Ok(NativeAvailability::Absent);
    let dest_incomplete =
        classify_dest_native_availability(Some(&k8s_multi_index), Some(&incomplete_probe), "arm64");
    assert_eq!(dest_incomplete, NativeAvailability::Absent);
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &moby_amd64,
            Some(&k8s_multi_index),
            NativeAvailability::Absent,
            dest_incomplete,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::ReportUnownedDestination
    );

    // 2. Verified complete local arm64 content in k8s.io -> Present: preserved, but reported because it differs from Docker.
    let complete_probe: Result<NativeAvailability, String> = Ok(NativeAvailability::Present);
    let dest_complete =
        classify_dest_native_availability(Some(&k8s_multi_index), Some(&complete_probe), "arm64");
    assert_eq!(dest_complete, NativeAvailability::Present);
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &moby_amd64,
            Some(&k8s_multi_index),
            NativeAvailability::Absent,
            dest_complete,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::ReportDivergedTag
    );

    // 3. Probe error on k8s.io -> ProbeFailed -> ReportProbeError (preserve!).
    let err_probe: Result<NativeAvailability, String> = Err("k8s.io probe failed".into());
    let dest_err =
        classify_dest_native_availability(Some(&k8s_multi_index), Some(&err_probe), "arm64");
    assert_eq!(dest_err, NativeAvailability::ProbeFailed);
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &moby_amd64,
            Some(&k8s_multi_index),
            NativeAvailability::Absent,
            dest_err,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::ReportProbeError
    );

    // 4. Stale / concurrently retagged k8s.io digest -> Stale -> Relist!
    let stale_probe: Result<NativeAvailability, String> = Ok(NativeAvailability::Stale);
    let dest_stale =
        classify_dest_native_availability(Some(&k8s_multi_index), Some(&stale_probe), "arm64");
    assert_eq!(dest_stale, NativeAvailability::Stale);
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &moby_amd64,
            Some(&k8s_multi_index),
            NativeAvailability::Absent,
            dest_stale,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::Relist
    );
}

#[test]
fn plan_sync_action_handles_emulation_off_unknown_and_digest_refs() {
    let amd64_idx = ctr_img("sha256:src", "linux/amd64", &[]);
    let k8s_rewritten = ctr_img(
        "sha256:new",
        "linux/arm64",
        &[
            ("io.cri-containerd.image", "managed"),
            (SOURCE_DIGEST_LABEL, "sha256:src"),
        ],
    );
    let k8s_stale_rewritten = ctr_img(
        "sha256:old",
        "linux/arm64",
        &[(SOURCE_DIGEST_LABEL, "sha256:older")],
    );
    let k8s_unrelated = ctr_img(
        "sha256:other",
        "linux/arm64",
        &[
            ("io.cri-containerd.image", "managed"),
            ("note", "x,io.katamaran.k8s.source-digest=sha256:src"),
        ],
    );

    // Emulation on: missing / stale -> rewrite; matching rewritten -> skip.
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            None,
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::MirrorRewrite
    );
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            Some(&k8s_rewritten),
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::Skip
    );
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            Some(&k8s_stale_rewritten),
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::MirrorRewrite
    );

    // Emulation on: preserve an existing unlabelled native Kubernetes image
    // when its local arm64 content is verified complete, re-list if drifted,
    // and report (never replace) an unlabelled amd64-only tag in k8s.io.
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            Some(&k8s_unrelated),
            NativeAvailability::Absent,
            NativeAvailability::Present,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::ReportDivergedTag
    );
    let k8s_unlabelled_drifted = CtrImage {
        digest: "sha256:drifted".into(),
        platforms: None,
        labels: HashMap::new(),
    };
    assert_eq!(
        classify_dest_native_availability(Some(&k8s_unlabelled_drifted), None, "arm64"),
        NativeAvailability::Stale
    );
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            Some(&k8s_unlabelled_drifted),
            NativeAvailability::Absent,
            NativeAvailability::Stale,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::Relist
    );
    let k8s_unlabelled_amd64 = ctr_img("sha256:legacy-amd64", "linux/amd64", &[]);
    assert_eq!(
        classify_dest_native_availability(Some(&k8s_unlabelled_amd64), None, "arm64"),
        NativeAvailability::Absent
    );
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            Some(&k8s_unlabelled_amd64),
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::ReportUnownedDestination
    );
    assert!(
        unowned_destination_message("app:dev").contains("docker tag app:dev"),
        "conflict message must tell the user how to resolve it"
    );
    assert!(is_published_mirror_manifest(
        br#"{"annotations":{"io.katamaran.k8s.publication":"lease-1"}}"#
    ));
    assert!(!is_published_mirror_manifest(br#"{"schemaVersion":2}"#));
    assert!(!is_published_mirror_manifest(b"not json"));
    // A legacy unlabelled copy (e.g. an amd64 image mirrored unchanged by
    // 0.10.0, #41) is never adopted or deleted: it is reported with the
    // retag workaround instead.
    let k8s_unchanged_copy = ctr_img(&amd64_idx.digest, "linux/amd64", &[]);
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            Some(&k8s_unchanged_copy),
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::ReportUnownedDestination
    );
    let k8s_unchanged_multi = ctr_img(&amd64_idx.digest, "linux/amd64,linux/arm64/v8", &[]);
    // When emulation is off or unknown and Kubernetes has a different
    // unlabelled image under the same tag, report the emulation cause
    // directly (not ReportDivergedTag with a retag workaround that still
    // cannot mirror).
    let k8s_native_old = ctr_img("sha256:old-native", "linux/arm64", &[]);
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            Some(&k8s_native_old),
            NativeAvailability::Absent,
            NativeAvailability::Present,
            EmulationMode::Disabled,
            "arm64"
        ),
        SyncAction::ReportEmulationDisabled
    );
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            Some(&k8s_native_old),
            NativeAvailability::Absent,
            NativeAvailability::Present,
            EmulationMode::Unknown,
            "arm64"
        ),
        SyncAction::ReportEmulationUnavailable
    );
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            Some(&k8s_unchanged_multi),
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::ReportUnownedDestination
    );

    // Emulation disabled for an amd64-only image: keep (never delete)
    // an up-to-date Katamaran mirror, and report unmirrored amd64 tags
    // (whether k8s.io has no copy, a stale mirror, or a different image).
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            Some(&k8s_rewritten),
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Disabled,
            "arm64"
        ),
        SyncAction::KeepMirrorEmulationOff
    );
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            Some(&k8s_stale_rewritten),
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Disabled,
            "arm64"
        ),
        SyncAction::ReportEmulationDisabled
    );
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            Some(&k8s_unrelated),
            NativeAvailability::Absent,
            NativeAvailability::Present,
            EmulationMode::Disabled,
            "arm64"
        ),
        SyncAction::ReportEmulationDisabled
    );
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            None,
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Disabled,
            "arm64"
        ),
        SyncAction::ReportEmulationDisabled
    );
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            Some(&k8s_unchanged_copy),
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Disabled,
            "arm64"
        ),
        SyncAction::ReportEmulationDisabled
    );

    // Emulation status Unknown (e.g. transient binfmt_misc read error): NEVER
    // retire existing working Katamaran mirrors and NEVER publish new amd64
    // rewrites (report them instead), while still allowing native arm64
    // images to sync.
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            Some(&k8s_rewritten),
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Unknown,
            "arm64"
        ),
        SyncAction::Skip
    );
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            None,
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Unknown,
            "arm64"
        ),
        SyncAction::ReportEmulationUnavailable
    );
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            None,
            NativeAvailability::Present,
            NativeAvailability::Absent,
            EmulationMode::Unknown,
            "arm64"
        ),
        SyncAction::MirrorNative {
            clear_source_label: false
        }
    );

    // Native content present over a previously rewritten copy: replace natively
    // and clear the stale source-digest label.
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            Some(&k8s_rewritten),
            NativeAvailability::Present,
            NativeAvailability::Absent,
            EmulationMode::Disabled,
            "arm64"
        ),
        SyncAction::MirrorNative {
            clear_source_label: true
        }
    );

    // Digest-pinned amd64-only reference: never rewrite; keep an existing
    // rewritten copy while emulation is on (retire only when explicitly
    // off); mirror natively when native content is present.
    let digest_ref = "docker.io/library/app@sha256:1111111111111111111111111111111111111111111111111111111111111111";
    assert_eq!(
        plan_sync_action(
            digest_ref,
            &amd64_idx,
            None,
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::SkipDigestAmd64
    );
    assert_eq!(
        plan_sync_action(
            digest_ref,
            &amd64_idx,
            Some(&k8s_rewritten),
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::SkipDigestAmd64
    );
    assert_eq!(
        plan_sync_action(
            digest_ref,
            &amd64_idx,
            Some(&k8s_rewritten),
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Disabled,
            "arm64"
        ),
        SyncAction::KeepMirrorEmulationOff
    );
    // amd64 = off: a digest ref is not reported as an emulation skip.
    assert_eq!(
        plan_sync_action(
            digest_ref,
            &amd64_idx,
            None,
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Disabled,
            "arm64"
        ),
        SyncAction::Skip
    );
    // Emulation on, but the source's platforms are unresolved (`-`) or
    // have no amd64 variant: never delete the existing working mirror.
    // (A resolved non-amd64 source is reported as leaving the previous
    // build in place; an unresolved list just keeps it.)
    for (platforms, want) in [
        ("-", SyncAction::Skip),
        ("linux/s390x", SyncAction::ReportStaleMirror),
    ] {
        let unresolved = ctr_img("sha256:src2", platforms, &[]);
        assert_eq!(
            plan_sync_action(
                "app:dev",
                &unresolved,
                Some(&k8s_rewritten),
                NativeAvailability::Absent,
                NativeAvailability::Absent,
                EmulationMode::Enabled,
                "arm64"
            ),
            want,
            "platforms {platforms}"
        );
    }
    // Emulation unknown (e.g. registration failed): an amd64 tag with no
    // up-to-date mirror is reported, never silently skipped; an existing
    // mirror is kept.
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &amd64_idx,
            None,
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Unknown,
            "arm64"
        ),
        SyncAction::ReportEmulationUnavailable
    );
    assert_eq!(
        plan_sync_action(
            digest_ref,
            &amd64_idx,
            None,
            NativeAvailability::Present,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::MirrorNative {
            clear_source_label: false
        }
    );

    // Mixed 32-bit ARM + amd64 tag with NO arm64 variant: Katamaran's arm64
    // guest kernel disables CONFIG_COMPAT, so sync must rewrite amd64.
    let arm32_and_amd64 = ctr_img("sha256:mixed", "linux/arm/v7,linux/amd64", &[]);
    let native_mixed = classify_native_availability(
        "app:mixed",
        &arm32_and_amd64,
        None,
        None,
        EmulationMode::Enabled,
        "arm64",
    );
    assert_eq!(native_mixed, NativeAvailability::Absent);
    assert_eq!(
        plan_sync_action(
            "app:mixed",
            &arm32_and_amd64,
            None,
            native_mixed,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::MirrorRewrite
    );

    // Non-baseline `linux/arm64/v8.2` + `linux/amd64` on baseline arm64 guest:
    // `ctr images export --local` (`DefaultStrict()`) rejects `v8.2`, so sync
    // must rewrite `linux/amd64`.
    let v82_and_amd64 = ctr_img("sha256:v82", "linux/arm64/v8.2,linux/amd64", &[]);
    let native_v82 = classify_native_availability(
        "app:v82",
        &v82_and_amd64,
        None,
        None,
        EmulationMode::Enabled,
        "arm64",
    );
    assert_eq!(native_v82, NativeAvailability::Absent);
    assert_eq!(
        plan_sync_action(
            "app:v82",
            &v82_and_amd64,
            None,
            native_v82,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::MirrorRewrite
    );

    // Baseline alias `linux/arm64/v8.0` + `linux/amd64`: containerd's
    // `DefaultStrict()` normalizes `v8.0` to baseline `arm64`, so a
    // complete native probe must select `MirrorNative` instead of rewriting.
    let v80_and_amd64 = ctr_img("sha256:v80", "linux/arm64/v8.0,linux/amd64", &[]);
    assert!(needs_native_probe(
        "app:v80",
        &v80_and_amd64,
        None,
        EmulationMode::Enabled,
        "arm64"
    ));
    let ok_present: Result<NativeAvailability, String> = Ok(NativeAvailability::Present);
    let native_v80 = classify_native_availability(
        "app:v80",
        &v80_and_amd64,
        None,
        Some(&ok_present),
        EmulationMode::Enabled,
        "arm64",
    );
    assert_eq!(native_v80, NativeAvailability::Present);
    assert_eq!(
        plan_sync_action(
            "app:v80",
            &v80_and_amd64,
            None,
            native_v80,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::MirrorNative {
            clear_source_label: false
        }
    );

    // Non-arm64/non-amd64 source over a different unlabelled k8s tag
    // reports ReportStaleMirror rather than ReportDivergedTag.
    let s390x = ctr_img("sha256:s390x", "linux/s390x", &[]);
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &s390x,
            Some(&k8s_native_old),
            NativeAvailability::Absent,
            NativeAvailability::Present,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::ReportStaleMirror
    );
    assert_eq!(
        plan_sync_action(
            "app:dev",
            &s390x,
            None,
            NativeAvailability::Absent,
            NativeAvailability::Absent,
            EmulationMode::Enabled,
            "arm64"
        ),
        SyncAction::Skip
    );
}

#[test]
fn needs_native_probe_skips_same_unlabelled_digest_when_action_cannot_change() {
    let multi = ctr_img("sha256:same", "linux/amd64,linux/arm64/v8", &[]);
    let k8s_same = ctr_img("sha256:same", "linux/amd64,linux/arm64/v8", &[]);
    let k8s_diff = ctr_img("sha256:other", "linux/amd64,linux/arm64/v8", &[]);
    let k8s_rewritten = ctr_img(
        "sha256:rewritten",
        "linux/arm64",
        &[(SOURCE_DIGEST_LABEL, "sha256:same")],
    );
    let digest_ref = "docker.io/library/app@sha256:1111111111111111111111111111111111111111111111111111111111111111";
    let failed_probe: Result<NativeAvailability, String> = Err("transient rpc timeout".into());

    // Emulation Disabled or Unknown with same unlabelled digest: no action
    // can differ, so skip probing and ignore transient probe failures.
    for mode in [EmulationMode::Disabled, EmulationMode::Unknown] {
        assert!(!needs_native_probe(
            "app:dev",
            &multi,
            Some(&k8s_same),
            mode,
            "arm64"
        ));
        let native = classify_native_availability(
            "app:dev",
            &multi,
            Some(&k8s_same),
            Some(&failed_probe),
            mode,
            "arm64",
        );
        assert_eq!(native, NativeAvailability::Present);
        assert_eq!(
            plan_sync_action(
                "app:dev",
                &multi,
                Some(&k8s_same),
                native,
                NativeAvailability::Absent,
                mode,
                "arm64"
            ),
            SyncAction::Skip
        );
    }

    // Digest-pinned reference with same unlabelled digest: never rewritten,
    // so skip probing even when emulation is enabled.
    assert!(!needs_native_probe(
        digest_ref,
        &multi,
        Some(&k8s_same),
        EmulationMode::Enabled,
        "arm64"
    ));

    // Tagged image with emulation Enabled and same unlabelled digest: MUST
    // still probe so an unusable amd64-only legacy copy is reported.
    assert!(needs_native_probe(
        "app:dev",
        &multi,
        Some(&k8s_same),
        EmulationMode::Enabled,
        "arm64"
    ));

    // Missing, diverged, or Katamaran-rewritten destination: probe still
    // matters even when emulation is off (decides MirrorNative vs report).
    for dst in [None, Some(&k8s_diff), Some(&k8s_rewritten)] {
        assert!(needs_native_probe(
            "app:dev",
            &multi,
            dst,
            EmulationMode::Disabled,
            "arm64"
        ));
    }
}

#[test]
fn root_missing_relists_only_when_tag_changed_and_errors_when_dangling() {
    // Native probe: RootMissing with unchanged digest -> Err (no relist).
    let err = classify_native_check_outcome(
        "moby",
        "sha256:dangling",
        oci_rewrite::NativeManifestCheck::RootMissing,
        || Ok(Some("sha256:dangling".into())),
    )
    .unwrap_err();
    assert!(err.contains("root manifest blob sha256:dangling"), "{err}");
    assert!(err.contains("moby"), "{err}");

    // Native probe: RootMissing after concurrent retag or delete -> Stale (relist).
    assert_eq!(
        classify_native_check_outcome(
            "moby",
            "sha256:old",
            oci_rewrite::NativeManifestCheck::RootMissing,
            || Ok(Some("sha256:new".into())),
        )
        .unwrap(),
        NativeAvailability::Stale
    );
    assert_eq!(
        classify_native_check_outcome(
            "moby",
            "sha256:old",
            oci_rewrite::NativeManifestCheck::RootMissing,
            || Ok(None),
        )
        .unwrap(),
        NativeAvailability::Stale
    );

    // Prepare rewrite: RootMissing with unchanged digest -> Err (no relist).
    let err = classify_prepare_root_missing(
        "app:dev",
        "sha256:dangling",
        Ok(Some("sha256:dangling".into())),
    )
    .unwrap_err();
    assert!(err.contains("root manifest blob sha256:dangling"), "{err}");

    // Prepare rewrite: RootMissing after retag or deletion -> Ok (relist).
    classify_prepare_root_missing("app:dev", "sha256:old", Ok(Some("sha256:new".into()))).unwrap();
    classify_prepare_root_missing("app:dev", "sha256:old", Ok(None)).unwrap();

    // Prepare rewrite: re-check RPC failure -> Err.
    let err = classify_prepare_root_missing("app:dev", "sha256:old", Err("grpc timeout".into()))
        .unwrap_err();
    assert!(err.contains("grpc timeout"), "{err}");
}

#[test]
fn sync_log_state_deduplicates_per_image_and_digest_and_prunes_removed() {
    let mut state = SyncLogState::new();
    let n1 = SyncNotice {
        kind: SyncNoticeKind::SkipDigestAmd64,
        name: "app@sha256:1111".into(),
        digest: "sha256:1111".into(),
    };
    let n2 = SyncNotice {
        kind: SyncNoticeKind::KeepMirrorEmulationOff,
        name: "app:dev".into(),
        digest: "sha256:src:sha256:k8s".into(),
    };
    let n2_updated = SyncNotice {
        kind: SyncNoticeKind::KeepMirrorEmulationOff,
        name: "app:dev".into(),
        digest: "sha256:src2:sha256:k8s".into(),
    };

    assert!(state.should_log(n1.clone()));
    assert!(!state.should_log(n1.clone()));
    assert!(state.should_log(n2.clone()));
    assert!(!state.should_log(n2.clone()));
    // A different digest logs once again.
    assert!(state.should_log(n2_updated.clone()));
    assert!(!state.should_log(n2_updated.clone()));

    // Retaining only n2_updated prunes n1 and n2 so re-adding n1 logs again.
    let active = BTreeSet::from([n2_updated.clone()]);
    state.retain_active(&active);
    assert!(!state.should_log(n2_updated));
    assert!(state.should_log(n1));
}

#[test]
fn docker_event_watcher_syncs_once_on_subscribe_checks_status_and_backs_off_on_eof() {
    use std::os::unix::net::UnixListener;

    let dir = temp_dir("events-watch");
    let sock = dir.join("docker.sock");
    let listener = UnixListener::bind(&sock).unwrap();

    let server = thread::spawn(move || {
        // Connection 1: 200 OK -> 1 initial sync + 1 tag event -> clean EOF.
        let (mut s1, _) = listener.accept().unwrap();
        let mut req = [0u8; 256];
        let _ = s1.read(&mut req);
        s1.write_all(
            b"HTTP/1.0 200 OK\r\nContent-Type: application/json\r\n\r\n\
                  {\"Action\":\"delete\"}\n\
                  not-json\n\
                  {\"Action\":\"tag\"}\n",
        )
        .unwrap();
        drop(s1);

        // Connection 2: non-200 status -> must error without syncing.
        let (mut s2, _) = listener.accept().unwrap();
        let _ = s2.read(&mut req);
        s2.write_all(b"HTTP/1.0 500 Internal Server Error\r\n\r\nboom\n")
            .unwrap();
        drop(s2);

        // Connection 3: immediate EOF before headers -> Ok without syncing.
        let (mut s3, _) = listener.accept().unwrap();
        let _ = s3.read(&mut req);
        drop(s3);
    });

    let stop = AtomicBool::new(false);
    let mut sync_calls = 0usize;
    watch_docker_image_events_with(&sock, &stop, || sync_calls += 1).unwrap();
    // Exactly 2 syncs: 1 right after subscribing + 1 for the "tag" event.
    assert_eq!(sync_calls, 2);

    let mut err_syncs = 0usize;
    let err = watch_docker_image_events_with(&sock, &stop, || err_syncs += 1).unwrap_err();
    assert!(err.to_string().contains("500"), "{err}");
    assert_eq!(err_syncs, 0);

    let mut eof_syncs = 0usize;
    watch_docker_image_events_with(&sock, &stop, || eof_syncs += 1).unwrap();
    assert_eq!(eof_syncs, 0);

    server.join().unwrap();
    let _ = fs::remove_dir_all(&dir);

    // Clean EOF (`Ok(())`) must wait for the backoff before reconnecting
    // instead of tight-spinning.
    let loop_stop = AtomicBool::new(false);
    let mut attempts = 0usize;
    let started = Instant::now();
    run_image_sync_loop(&loop_stop, Duration::from_millis(60), || {
        attempts += 1;
        if attempts == 2 {
            loop_stop.store(true, Ordering::Relaxed);
        }
        Ok(())
    });
    assert_eq!(attempts, 2);
    assert!(
        started.elapsed() >= Duration::from_millis(50),
        "expected backoff after clean EOF, elapsed {:?}",
        started.elapsed()
    );
}

#[test]
fn docker_event_watcher_coalesces_bursts_preserves_partial_lines_and_caps_oversized() {
    use std::os::unix::net::UnixListener;

    let dir = temp_dir("events-harden");
    let sock = dir.join("docker.sock");
    let listener = UnixListener::bind(&sock).unwrap();

    let server = thread::spawn(move || {
        // 1. Burst of 20 tag events in one write -> coalesced into 1 sync after initial.
        let (mut s1, _) = listener.accept().unwrap();
        let mut req = [0u8; 256];
        let _ = s1.read(&mut req);
        let mut burst = b"HTTP/1.0 200 OK\r\nContent-Type: application/json\r\n\r\n".to_vec();
        for _ in 0..20 {
            burst.extend_from_slice(b"{\"Action\":\"tag\"}\n");
        }
        s1.write_all(&burst).unwrap();
        drop(s1);

        // 2. Partial line split across a delay -> preserved and processed intact.
        let (mut s2, _) = listener.accept().unwrap();
        let _ = s2.read(&mut req);
        s2.write_all(b"HTTP/1.0 200 OK\r\n\r\n{\"Action\":")
            .unwrap();
        thread::sleep(Duration::from_millis(30));
        s2.write_all(b"\"pull\"}\n").unwrap();
        drop(s2);

        // 3. Oversized event line exceeding MAX_EVENT_LINE_BYTES without newline -> InvalidData.
        let (mut s3, _) = listener.accept().unwrap();
        let _ = s3.read(&mut req);
        s3.write_all(b"HTTP/1.0 200 OK\r\n\r\n").unwrap();
        let big = vec![b'a'; MAX_EVENT_LINE_BYTES + 1024];
        let _ = s3.write_all(&big);
        drop(s3);
    });

    let stop = AtomicBool::new(false);
    let mut burst_syncs = 0usize;
    watch_docker_image_events_with(&sock, &stop, || burst_syncs += 1).unwrap();
    assert_eq!(burst_syncs, 2);

    let mut split_syncs = 0usize;
    watch_docker_image_events_with(&sock, &stop, || split_syncs += 1).unwrap();
    assert_eq!(split_syncs, 2);

    let mut oversized_syncs = 0usize;
    let err = watch_docker_image_events_with(&sock, &stop, || oversized_syncs += 1).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
    assert_eq!(oversized_syncs, 1);

    server.join().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

/// Regression test: `MobyContentStore` queries authoritative sizes lazily
/// (single-digest and bounded-batch `Content.Info` lookups), never
/// enumerates unrelated `moby` blobs, caches lookups across batch and
/// single checks, handles 256 absent siblings before the only complete
/// amd64 manifest, distinguishes `NOT_FOUND` from RPC failures, and
/// rejects oversized blobs before invoking the payload fetcher.
#[test]
fn moby_content_store_uses_lazy_cached_info_and_rejects_oversized_before_fetch() {
    use sha2::{Digest, Sha256};

    struct MockMeta<'a> {
        sizes: &'a HashMap<String, u64>,
        queried: HashMap<String, usize>,
        batch_sizes: Vec<usize>,
        fail_single: bool,
        fail_batch: bool,
    }

    impl MobyContentMeta for MockMeta<'_> {
        fn blob_size(&mut self, digest: &str) -> Result<Option<u64>, String> {
            if self.fail_single {
                return Err("containerd Content.Info failed (grpc-status 13)".into());
            }
            assert!(
                !digest.starts_with("sha256:unrelated"),
                "unrelated moby blob must never be queried: {digest}"
            );
            *self.queried.entry(digest.to_string()).or_default() += 1;
            Ok(self.sizes.get(digest).copied())
        }

        fn batch_blob_sizes(&mut self, digests: &[&str]) -> Result<HashMap<String, u64>, String> {
            if self.fail_batch {
                return Err("containerd Content.List failed (grpc-status 13)".into());
            }
            self.batch_sizes.push(digests.len());
            let mut out = HashMap::new();
            for &d in digests {
                assert!(
                    !d.starts_with("sha256:unrelated"),
                    "unrelated moby blob must never be queried: {d}"
                );
                *self.queried.entry(d.to_string()).or_default() += 1;
                if let Some(&sz) = self.sizes.get(d) {
                    out.insert(d.to_string(), sz);
                }
            }
            Ok(out)
        }
    }

    let sha = |b: &[u8]| -> String {
        let hex: String = Sha256::digest(b)
            .iter()
            .map(|x| format!("{x:02x}"))
            .collect();
        format!("sha256:{hex}")
    };

    let layer_d = format!("sha256:{}", "2".repeat(64));
    let huge_a = format!("sha256:{}", "a".repeat(64));
    let huge_b = format!("sha256:{}", "b".repeat(64));

    let cfg =
        serde_json::to_vec(&serde_json::json!({"architecture": "amd64", "os": "linux"})).unwrap();
    let cfg_d = sha(&cfg);
    let manifest = serde_json::to_vec(&serde_json::json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {"mediaType": "application/vnd.oci.image.config.v1+json",
                   "digest": cfg_d, "size": cfg.len()},
        "layers": [{"mediaType": "application/vnd.oci.image.layer.v1.tar",
                    "digest": layer_d, "size": 512}],
    }))
    .unwrap();
    let manifest_d = sha(&manifest);

    let mut manifests = vec![
        serde_json::json!({"mediaType": "application/vnd.oci.image.index.v1+json", "digest": huge_a, "size": 10}),
        serde_json::json!({"mediaType": "application/vnd.oci.image.index.v1+json", "digest": huge_b, "size": 10}),
    ];
    // Prepend 256 distinct absent amd64 siblings before the only locally complete manifest.
    for i in 0..256u64 {
        manifests.push(serde_json::json!({
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "digest": format!("sha256:aaaa{i:060x}"),
            "size": 128,
            "platform": {"os": "linux", "architecture": "amd64"},
        }));
    }
    manifests.push(serde_json::json!({
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "digest": manifest_d,
        "size": manifest.len(),
        "platform": {"os": "linux", "architecture": "amd64"},
    }));

    let root = serde_json::to_vec(&serde_json::json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.index.v1+json",
        "manifests": manifests,
    }))
    .unwrap();
    let root_d = sha(&root);

    let mut sizes = HashMap::from([
        (root_d.clone(), root.len() as u64),
        (
            huge_a.clone(),
            (oci_rewrite::MAX_TOTAL_METADATA_BYTES as u64) + 1,
        ),
        (
            huge_b.clone(),
            (oci_rewrite::MAX_TOTAL_METADATA_BYTES as u64) + 8192,
        ),
        (manifest_d.clone(), manifest.len() as u64),
        (cfg_d.clone(), cfg.len() as u64),
        (layer_d.clone(), 512),
    ]);
    // Simulate thousands of unrelated blobs in `moby`: filtered queries
    // must never touch them.
    for i in 0..5_000u64 {
        sizes.insert(format!("sha256:unrelated{i:055}"), 16 << 10);
    }
    let payloads = HashMap::from([
        (root_d.clone(), root),
        (manifest_d.clone(), manifest),
        (cfg_d, cfg),
    ]);

    let mut fetched = Vec::new();
    let mut store = MobyContentStore::new(
        MockMeta {
            sizes: &sizes,
            queried: HashMap::new(),
            batch_sizes: Vec::new(),
            fail_single: false,
            fail_batch: false,
        },
        |digest: &str, _max: usize| {
            assert_ne!(digest, huge_a, "oversized sibling A must not be fetched");
            assert_ne!(digest, huge_b, "oversized sibling B must not be fetched");
            fetched.push(digest.to_string());
            payloads
                .get(digest)
                .cloned()
                .ok_or_else(|| oci_rewrite::BlobReadError::Other(format!("missing {digest}")))
        },
        |digest: &str| {
            payloads
                .get(digest)
                .map(|b| oci_rewrite::parse_config_platform_reader(b.as_slice()))
                .transpose()
                .map(Option::flatten)
        },
    );

    let oci_rewrite::PrepareRewrite::Ready(plan) =
        oci_rewrite::prepare_rewrite_from_store(&root_d, "arm64", &mut store).unwrap()
    else {
        panic!("expected Ready plan for complete sibling after 256 absent + oversized siblings");
    };
    assert_eq!(plan.layer_digests, vec![layer_d.clone()]);
    assert!(
        store.meta.queried.values().all(|&n| n == 1),
        "each inspected digest must be queried at most once"
    );
    assert!(
        store
            .meta
            .batch_sizes
            .iter()
            .all(|&n| n > 0 && n <= containerd_grpc::CONTENT_INFO_BATCH_SIZE),
        "batch sizes must stay bounded: {:?}",
        store.meta.batch_sizes
    );
    drop(store);
    assert!(!fetched.contains(&huge_a) && !fetched.contains(&huge_b));

    // Small single-manifest 1-layer case (config + layer = 2 digests) also
    // resolves via direct cached lookups without scanning unrelated blobs.
    let mut small_store = MobyContentStore::new(
        MockMeta {
            sizes: &sizes,
            queried: HashMap::new(),
            batch_sizes: Vec::new(),
            fail_single: false,
            fail_batch: false,
        },
        |digest: &str, _max: usize| {
            payloads
                .get(digest)
                .cloned()
                .ok_or_else(|| oci_rewrite::BlobReadError::Other(format!("missing {digest}")))
        },
        |digest: &str| {
            payloads
                .get(digest)
                .map(|b| oci_rewrite::parse_config_platform_reader(b.as_slice()))
                .transpose()
                .map(Option::flatten)
        },
    );
    let oci_rewrite::PrepareRewrite::Ready(small_plan) =
        oci_rewrite::prepare_rewrite_from_store(&manifest_d, "arm64", &mut small_store).unwrap()
    else {
        panic!("expected Ready plan for small single-manifest 1-layer image");
    };
    assert_eq!(small_plan.layer_digests, vec![layer_d]);
    assert_eq!(small_store.meta.queried.len(), 3); // manifest, config, layer
    assert!(small_store.meta.queried.values().all(|&n| n == 1));
    assert_eq!(small_store.meta.batch_sizes, vec![2]); // [config, layer]

    // RPC errors on Content.Info must propagate instead of looking like RootMissing.
    let mut err_single_store = MobyContentStore::new(
        MockMeta {
            sizes: &sizes,
            queried: HashMap::new(),
            batch_sizes: Vec::new(),
            fail_single: true,
            fail_batch: false,
        },
        |_digest: &str, _max: usize| unreachable!(),
        |_digest: &str| unreachable!(),
    );
    let err = oci_rewrite::prepare_rewrite_from_store(&root_d, "arm64", &mut err_single_store)
        .unwrap_err();
    assert!(err.contains("grpc-status 13"), "{err}");

    // RPC errors on batched Content.List must also propagate instead of looking like NotAvailable.
    let mut err_batch_store = MobyContentStore::new(
        MockMeta {
            sizes: &sizes,
            queried: HashMap::new(),
            batch_sizes: Vec::new(),
            fail_single: false,
            fail_batch: true,
        },
        |digest: &str, _max: usize| {
            payloads
                .get(digest)
                .cloned()
                .ok_or_else(|| oci_rewrite::BlobReadError::Other(format!("missing {digest}")))
        },
        |_digest: &str| unreachable!(),
    );
    let err = oci_rewrite::prepare_rewrite_from_store(&root_d, "arm64", &mut err_batch_store)
        .unwrap_err();
    assert!(err.contains("grpc-status 13"), "{err}");
}

#[test]
fn combine_mirror_results_preserves_exporter_and_importer_errors_and_timeouts() {
    let err = combine_mirror_results(Ok(0), "", Ok(1), "ctr: no space left on device").unwrap_err();
    assert!(
        err.contains("ctr import exited 1: ctr: no space left on device"),
        "{err}"
    );

    let err = combine_mirror_results(
        Err("ctr export timed out".into()),
        "",
        Err("ctr import timed out".into()),
        "stalled",
    )
    .unwrap_err();
    assert!(err.contains("ctr export timed out"), "{err}");
    assert!(err.contains("ctr import timed out: stalled"), "{err}");
}

#[test]
fn oversized_moby_listing_errors_instead_of_orphaning_labelled_mirror() {
    // Construct a `moby` listing whose tail contains a native replacement
    // for a labelled `k8s.io` tag past the byte limit: checked parsing must
    // fail explicitly rather than returning a partial map that omits the
    // tail entry and triggers orphan retirement.
    let mut listing = String::from("REF TYPE DIGEST SIZE PLATFORMS LABELS\n");
    for i in 0..20 {
        listing.push_str(&format!(
                "docker.io/library/filler-{i:02}:latest application/vnd.oci.image.manifest.v1+json sha256:{:0>64} 4.0 MiB linux/arm64 -\n",
                i
            ));
    }
    let cutoff = listing.len() - 16;
    listing.push_str(&format!(
            "docker.io/library/app:dev application/vnd.oci.image.manifest.v1+json sha256:{} 4.0 MiB linux/arm64 -\n",
            "f".repeat(64)
        ));

    let check_listing_output =
        |out: &BoundedOutput| -> Result<HashMap<String, CtrPlatformRow>, String> {
            if out.stdout_truncated {
                return Err("ctr images ls: stdout exceeded capture limit".into());
            }
            Ok(parse_ctr_platforms(&out.stdout_lossy()))
        };
    let truncated_out = BoundedOutput {
        code: 0,
        wait_status: 0,
        stdout: listing.as_bytes()[..cutoff].to_vec(),
        stderr: Vec::new(),
        stdout_truncated: true,
        stderr_truncated: false,
    };
    let err = check_listing_output(&truncated_out).unwrap_err();
    assert!(err.contains("exceeded"), "{err}");

    // Within the limit, the full listing (including the final native entry)
    // parses cleanly so `app:dev` is NOT treated as an orphan.
    let full_out = BoundedOutput {
        code: 0,
        wait_status: 0,
        stdout: listing.into_bytes(),
        stderr: Vec::new(),
        stdout_truncated: false,
        stderr_truncated: false,
    };
    let parsed = check_listing_output(&full_out).unwrap();
    assert!(parsed.contains_key("docker.io/library/app:dev"));
}

#[test]
fn parse_ctr_image_refs_trims_and_skips_blank_lines() {
    let out = "\n  docker.io/library/alpine:3.24  \n\nimport-2026-11-26@sha256:abcd\n  \n";
    assert_eq!(
        parse_ctr_image_refs(out),
        vec![
            "docker.io/library/alpine:3.24".to_string(),
            "import-2026-11-26@sha256:abcd".to_string(),
        ]
    );
    assert!(parse_ctr_image_refs(" \n\t\n").is_empty());
}

#[test]
fn plan_image_rm_batches_chunks_refs() {
    let empty: Vec<String> = Vec::new();
    assert!(plan_image_rm_batches(&empty, 64).is_empty());

    let one = vec!["img:0".to_string()];
    assert_eq!(plan_image_rm_batches(&one, 64), vec![&one[..]]);

    let three: Vec<String> = (0..3).map(|i| format!("img:{i}")).collect();
    assert_eq!(plan_image_rm_batches(&three, 64), vec![&three[..]]);

    let many: Vec<String> = (0..137).map(|i| format!("img:{i}")).collect();
    let plan = plan_image_rm_batches(&many, 64);
    assert_eq!(plan.len(), 3);
    assert_eq!(plan[0].len(), 64);
    assert_eq!(plan[1].len(), 64);
    assert_eq!(plan[2].len(), 9);
}

#[test]
fn clear_k8s_images_with_handles_empty_batches_errors_and_shutdown() {
    let ok_out = |stdout: &str| BoundedOutput {
        code: 0,
        wait_status: 0,
        stdout: stdout.as_bytes().to_vec(),
        stderr: Vec::new(),
        stdout_truncated: false,
        stderr_truncated: false,
    };
    let lease_id = "katamaran-k8s-reset-gc-test";

    // Empty namespace (e.g. retry after an earlier GC timeout): still verifies tasks/containers
    // and runs the synchronous lease GC barrier without deleting any existing leases.
    let mut calls: Vec<Vec<String>> = Vec::new();
    let mut timeouts = Vec::new();
    let mut progress = Vec::new();
    clear_k8s_images_with(
        || false,
        lease_id,
        |args, timeout, on_wait| {
            calls.push(args.iter().map(|s| (*s).to_string()).collect());
            timeouts.push(timeout);
            if let Some(cb) = on_wait {
                cb();
            }
            Ok(ok_out(""))
        },
        |m| progress.push(m.to_string()),
    )
    .unwrap();
    assert_eq!(
        calls,
        vec![
            vec!["tasks", "ls", "-q"],
            vec!["containers", "ls", "-q"],
            vec!["images", "ls", "-q"],
            vec![
                "leases",
                "create",
                "--id",
                lease_id,
                "--expires",
                IMAGE_GC_LEASE_EXPIRES,
            ],
            vec!["leases", "delete", "--sync", "--", lease_id],
        ]
    );
    assert_eq!(
        timeouts,
        vec![
            IMAGE_LS_TIMEOUT,
            IMAGE_LS_TIMEOUT,
            IMAGE_LS_TIMEOUT,
            IMAGE_LS_TIMEOUT,
            IMAGE_RM_SYNC_TIMEOUT,
        ]
    );
    assert!(
        progress
            .iter()
            .filter(|m| m.as_str() == "waiting for containerd garbage collection")
            .count()
            >= 2,
        "expected GC progress + heartbeat, got: {progress:?}"
    );

    // Multiple images: deletes after `--` in batches, then runs synchronous lease GC barrier.
    calls.clear();
    timeouts.clear();
    clear_k8s_images_with(
        || false,
        lease_id,
        |args, timeout, _| {
            calls.push(args.iter().map(|s| (*s).to_string()).collect());
            timeouts.push(timeout);
            if args == ["images", "ls", "-q"] {
                Ok(ok_out(
                    "docker.io/library/busybox:latest\n-weird:tag\nrancher/mirrored-pause:3.6\n",
                ))
            } else {
                Ok(ok_out(""))
            }
        },
        |_| {},
    )
    .unwrap();
    assert_eq!(
        calls,
        vec![
            vec!["tasks", "ls", "-q"],
            vec!["containers", "ls", "-q"],
            vec!["images", "ls", "-q"],
            vec![
                "images",
                "rm",
                "--",
                "docker.io/library/busybox:latest",
                "-weird:tag",
                "rancher/mirrored-pause:3.6",
            ],
            vec![
                "leases",
                "create",
                "--id",
                lease_id,
                "--expires",
                IMAGE_GC_LEASE_EXPIRES,
            ],
            vec!["leases", "delete", "--sync", "--", lease_id],
        ]
    );
    assert_eq!(
        timeouts,
        vec![
            IMAGE_LS_TIMEOUT,
            IMAGE_LS_TIMEOUT,
            IMAGE_LS_TIMEOUT,
            IMAGE_RM_BATCH_TIMEOUT,
            IMAGE_LS_TIMEOUT,
            IMAGE_RM_SYNC_TIMEOUT,
        ]
    );

    // Non-zero exit from `images ls` surfaces stderr detail and never runs `images rm`.
    let err = clear_k8s_images_with(
        || false,
        lease_id,
        |args, _, _| {
            if args == ["tasks", "ls", "-q"] || args == ["containers", "ls", "-q"] {
                Ok(ok_out(""))
            } else if args == ["images", "ls", "-q"] {
                Ok(BoundedOutput {
                    code: 1,
                    wait_status: 256,
                    stdout: Vec::new(),
                    stderr: b"dial unix failed\n".to_vec(),
                    stdout_truncated: false,
                    stderr_truncated: false,
                })
            } else {
                panic!("unexpected command after images ls error: {args:?}");
            }
        },
        |_| {},
    )
    .unwrap_err();
    assert!(err.contains("ctr images ls (k8s.io) failed: dial unix failed"));

    // Non-zero exit from the first `images rm` batch stops immediately and never runs
    // subsequent batches or the synchronous GC barrier.
    let many_refs: String = (0..(IMAGE_RM_BATCH_SIZE + 2))
        .map(|i| format!("img:{i}\n"))
        .collect();
    let mut rm_calls = Vec::new();
    let err = clear_k8s_images_with(
        || false,
        lease_id,
        |args, _, _| {
            rm_calls.push(args.iter().map(|s| (*s).to_string()).collect::<Vec<_>>());
            if args == ["tasks", "ls", "-q"] || args == ["containers", "ls", "-q"] {
                Ok(ok_out(""))
            } else if args == ["images", "ls", "-q"] {
                Ok(ok_out(&many_refs))
            } else if args.starts_with(&["images", "rm"]) && rm_calls.len() == 4 {
                Ok(BoundedOutput {
                    code: 1,
                    wait_status: 256,
                    stdout: Vec::new(),
                    stderr: b"permission denied\n".to_vec(),
                    stdout_truncated: false,
                    stderr_truncated: false,
                })
            } else {
                panic!("deletion must stop after first failed batch; saw {args:?}");
            }
        },
        |_| {},
    )
    .unwrap_err();
    assert!(err.contains("ctr images rm (k8s.io) failed: permission denied"));
    assert_eq!(rm_calls.len(), 4);

    // Shutdown flag aborts before running `ctr`.
    let err = clear_k8s_images_with(
        || true,
        lease_id,
        |_, _, _| panic!("should not run"),
        |_| {},
    )
    .unwrap_err();
    assert!(err.contains("VM is shutting down"));
}

#[test]
fn clear_k8s_images_with_rejects_lingering_workloads_and_truncated_inventory() {
    let ok_out = |stdout: &str| BoundedOutput {
        code: 0,
        wait_status: 0,
        stdout: stdout.as_bytes().to_vec(),
        stderr: Vec::new(),
        stdout_truncated: false,
        stderr_truncated: false,
    };
    let lease_id = "katamaran-k8s-reset-gc-test";

    // Lingering task stops cleanup before listing or deleting images.
    let err = clear_k8s_images_with(
        || false,
        lease_id,
        |args, _, _| {
            if args == ["tasks", "ls", "-q"] {
                Ok(ok_out("task-stuck-1\n"))
            } else {
                panic!("should not continue when tasks remain: {args:?}");
            }
        },
        |_| {},
    )
    .unwrap_err();
    assert!(err.contains("task(s) still remain"), "{err}");
    assert!(err.contains("task-stuck-1"), "{err}");

    // Lingering container stops cleanup before listing or deleting images.
    let err = clear_k8s_images_with(
        || false,
        lease_id,
        |args, _, _| {
            if args == ["tasks", "ls", "-q"] {
                Ok(ok_out(""))
            } else if args == ["containers", "ls", "-q"] {
                Ok(ok_out("ctr-stuck-1\nctr-stuck-2\n"))
            } else {
                panic!("should not continue when containers remain: {args:?}");
            }
        },
        |_| {},
    )
    .unwrap_err();
    assert!(err.contains("2 container(s) still remain"), "{err}");
    assert!(err.contains("ctr-stuck-1"), "{err}");

    // Failed container listing stops cleanup before listing or deleting images.
    let err = clear_k8s_images_with(
        || false,
        lease_id,
        |args, _, _| {
            if args == ["tasks", "ls", "-q"] {
                Ok(ok_out(""))
            } else if args == ["containers", "ls", "-q"] {
                Ok(BoundedOutput {
                    code: 1,
                    wait_status: 256,
                    stdout: Vec::new(),
                    stderr: b"containerd unavailable\n".to_vec(),
                    stdout_truncated: false,
                    stderr_truncated: false,
                })
            } else {
                panic!("should not continue when containers ls fails: {args:?}");
            }
        },
        |_| {},
    )
    .unwrap_err();
    assert!(
        err.contains("ctr containers ls (k8s.io) failed: containerd unavailable"),
        "{err}"
    );

    // Truncated image inventory fails cleanly and never invokes `images rm` or GC lease.
    let err = clear_k8s_images_with(
        || false,
        lease_id,
        |args, _, _| {
            if args == ["tasks", "ls", "-q"] || args == ["containers", "ls", "-q"] {
                Ok(ok_out(""))
            } else if args == ["images", "ls", "-q"] {
                Ok(BoundedOutput {
                    code: 0,
                    wait_status: 0,
                    stdout: b"docker.io/library/alpine:3.24\ndocker.io/library/trunc".to_vec(),
                    stderr: Vec::new(),
                    stdout_truncated: true,
                    stderr_truncated: false,
                })
            } else {
                panic!("truncated inventory must never reach deletion: {args:?}");
            }
        },
        |_| {},
    )
    .unwrap_err();
    assert!(err.contains("truncated inventory"), "{err}");

    // Synchronous GC barrier failure surfaces error.
    let err = clear_k8s_images_with(
        || false,
        lease_id,
        |args, _, _| {
            if args == ["leases", "delete", "--sync", "--", lease_id] {
                Ok(BoundedOutput {
                    code: 1,
                    wait_status: 256,
                    stdout: Vec::new(),
                    stderr: b"gc timed out\n".to_vec(),
                    stdout_truncated: false,
                    stderr_truncated: false,
                })
            } else {
                Ok(ok_out(""))
            }
        },
        |_| {},
    )
    .unwrap_err();
    assert!(
        err.contains("ctr leases delete --sync (k8s.io) failed: gc timed out"),
        "{err}"
    );
}

#[test]
#[ignore = "requires bundled containerd + ctr binaries via KAT_TEST_CONTAINERD_BIN and KAT_TEST_CTR_BIN"]
fn clear_k8s_images_against_live_containerd() {
    use sha2::{Digest, Sha256};

    let containerd_bin = std::env::var("KAT_TEST_CONTAINERD_BIN")
        .expect("set KAT_TEST_CONTAINERD_BIN to the bundled containerd binary");
    let ctr_bin =
        std::env::var("KAT_TEST_CTR_BIN").expect("set KAT_TEST_CTR_BIN to the bundled ctr binary");

    let tmp_guard = TempDirGuard::create("kat-init-live-ctr");
    let base = tmp_guard.0.clone();
    let root_dir = base.join("root");
    let state_dir = base.join("state");
    let socket_path = state_dir.join("containerd.sock");
    let config_path = base.join("config.toml");
    let log_path = base.join("containerd.log");
    let image_tar = base.join("fixture.tar");
    fs::create_dir(&root_dir).unwrap();
    fs::create_dir(&state_dir).unwrap();

    let toml_str = |p: &Path| serde_json::to_string(&p.display().to_string()).unwrap();
    let config_toml = format!(
        "version = 3\n\
             root = {}\n\
             state = {}\n\
             disabled_plugins = [\"io.containerd.grpc.v1.cri\", \"io.containerd.cri.v1.images\", \"io.containerd.cri.v1.runtime\"]\n\
             [grpc]\n\
               address = {}\n",
        toml_str(&root_dir),
        toml_str(&state_dir),
        toml_str(&socket_path),
    );
    fs::write(&config_path, config_toml).unwrap();

    // Build a minimal self-contained OCI image archive so this test needs no
    // external fixture files or network access.
    let sha256_hex = |data: &[u8]| -> String {
        Sha256::digest(data)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    };
    let add_entry = |out: &mut dyn Write, path: &str, data: &[u8]| {
        let name = path.as_bytes();
        assert!(name.len() <= 100, "tar entry path too long: {path}");
        let mut header = [0u8; 512];
        header[..name.len()].copy_from_slice(name);
        header[100..108].copy_from_slice(b"0000644\0");
        header[108..116].copy_from_slice(b"0000000\0");
        header[116..124].copy_from_slice(b"0000000\0");
        let size = format!("{:011o}\0", data.len());
        header[124..136].copy_from_slice(size.as_bytes());
        header[136..148].copy_from_slice(b"00000000000\0");
        header[148..156].fill(b' ');
        header[156] = b'0';
        header[257..263].copy_from_slice(b"ustar\0");
        header[263..265].copy_from_slice(b"00");
        let cksum: u32 = header.iter().map(|&b| u32::from(b)).sum();
        let cksum_field = format!("{cksum:06o}\0 ");
        header[148..156].copy_from_slice(cksum_field.as_bytes());
        out.write_all(&header).unwrap();
        out.write_all(data).unwrap();
        let rem = data.len() % 512;
        if rem != 0 {
            out.write_all(&vec![0u8; 512 - rem]).unwrap();
        }
    };
    let finish_tar = |out: &mut dyn Write| {
        out.write_all(&[0u8; 1024]).unwrap();
    };
    {
        let mut layer = Vec::new();
        let payload = b"katamaran-live-snapshot-fixture\n";
        add_entry(&mut layer, "fixture.txt", payload);
        finish_tar(&mut layer);

        let mut archive = File::create(&image_tar).unwrap();
        let layer_hex = sha256_hex(&layer);
        let layer_digest = format!("sha256:{layer_hex}");
        add_entry(&mut archive, &format!("blobs/sha256/{layer_hex}"), &layer);

        let config_json = serde_json::to_vec(&serde_json::json!({
            "architecture": NATIVE_ARCH,
            "os": "linux",
            "rootfs": {
                "type": "layers",
                "diff_ids": [layer_digest],
            },
        }))
        .unwrap();
        let config_hex = sha256_hex(&config_json);
        let config_digest = format!("sha256:{config_hex}");
        add_entry(
            &mut archive,
            &format!("blobs/sha256/{config_hex}"),
            &config_json,
        );

        let manifest_json = serde_json::to_vec(&serde_json::json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.manifest.v1+json",
            "config": {
                "mediaType": "application/vnd.oci.image.config.v1+json",
                "digest": config_digest,
                "size": config_json.len(),
            },
            "layers": [{
                "mediaType": "application/vnd.oci.image.layer.v1.tar",
                "digest": layer_digest,
                "size": layer.len(),
            }],
        }))
        .unwrap();
        let manifest_hex = sha256_hex(&manifest_json);
        let manifest_digest = format!("sha256:{manifest_hex}");
        add_entry(
            &mut archive,
            &format!("blobs/sha256/{manifest_hex}"),
            &manifest_json,
        );

        let index_json = serde_json::to_vec(&serde_json::json!({
            "schemaVersion": 2,
            "mediaType": "application/vnd.oci.image.index.v1+json",
            "manifests": [{
                "mediaType": "application/vnd.oci.image.manifest.v1+json",
                "digest": manifest_digest,
                "size": manifest_json.len(),
                "platform": {
                    "architecture": NATIVE_ARCH,
                    "os": "linux",
                },
                "annotations": {
                    "io.containerd.image.name": "docker.io/library/fixture:base",
                },
            }],
        }))
        .unwrap();
        add_entry(
            &mut archive,
            "oci-layout",
            br#"{"imageLayoutVersion":"1.0.0"}"#,
        );
        add_entry(&mut archive, "index.json", &index_json);
        finish_tar(&mut archive);
    }

    struct DisposableContainerd {
        reaper: Reaper,
        target: crate::linux::service::ChildTarget,
        exited: Receiver<i32>,
        already_exited: bool,
    }
    impl Drop for DisposableContainerd {
        fn drop(&mut self) {
            if !self.already_exited {
                self.reaper.signal_target(&self.target, libc::SIGTERM);
                if self.exited.recv_timeout(Duration::from_secs(5)).is_err() {
                    self.reaper.signal_target(&self.target, libc::SIGKILL);
                    let _ = self.exited.recv_timeout(Duration::from_secs(2));
                }
            }
        }
    }

    let reaper = Reaper::start().unwrap();
    let log_file = File::create(&log_path).unwrap();
    let log_err = log_file.try_clone().unwrap();
    let mut containerd_cmd = Command::new(&containerd_bin);
    containerd_cmd
        .args(["--config"])
        .arg(&config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_err));
    let (target, exited) = reaper.spawn_pidfd(&mut containerd_cmd).unwrap();
    let mut daemon = DisposableContainerd {
        reaper: reaper.clone(),
        target,
        exited,
        already_exited: false,
    };

    let ready_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if UnixStream::connect(&socket_path).is_ok() {
            break;
        }
        if let Ok(status) = daemon.exited.try_recv() {
            daemon.already_exited = true;
            let logs = fs::read_to_string(&log_path).unwrap_or_default();
            panic!(
                "disposable containerd exited early ({}):\n{logs}",
                describe_status(status)
            );
        }
        assert!(
            Instant::now() < ready_deadline,
            "disposable containerd socket {} not ready:\n{}",
            socket_path.display(),
            fs::read_to_string(&log_path).unwrap_or_default()
        );
        thread::sleep(Duration::from_millis(50));
    }

    let socket = socket_path.to_string_lossy().into_owned();
    let run_ctr = |ns: &str, args: &[&str]| -> String {
        let mut cmd = Command::new(&ctr_bin);
        cmd.args(["-a", &socket, "-n", ns]);
        cmd.args(args);
        let out = reaper
            .run_bounded(
                &mut cmd,
                RunBoundedOpts {
                    stdout_limit: IMAGE_LS_STDOUT_LIMIT,
                    ..RunBoundedOpts::new(IMAGE_LS_TIMEOUT)
                },
            )
            .unwrap();
        let stdout = out.stdout_lossy();
        assert_eq!(
            out.code,
            0,
            "ctr {ns} {args:?} failed: stdout={} stderr={}",
            stdout,
            out.stderr_lossy()
        );
        stdout
    };
    let count_lines =
        |ns: &str, args: &[&str]| -> usize { parse_ctr_image_refs(&run_ctr(ns, args)).len() };
    let count_snapshots = |ns: &str| -> usize {
        let out = run_ctr(ns, &["snapshots", "ls"]);
        let mut lines = out.lines().map(str::trim).filter(|l| !l.is_empty());
        let header = lines.next().expect("expected snapshots ls header");
        assert!(
            header.starts_with("KEY"),
            "unexpected snapshots ls header: {header:?}"
        );
        lines.count()
    };

    // Populate both `moby` and `k8s.io` on our private containerd instance
    // with real unpacked snapshots, adding enough tags in `k8s.io` to
    // exercise multiple `images rm --` batches.
    let tar_str = image_tar.to_string_lossy().into_owned();
    let platform = format!("linux/{NATIVE_ARCH}");
    run_ctr(
        "moby",
        &[
            "images",
            "import",
            "--local",
            "--platform",
            &platform,
            &tar_str,
        ],
    );
    run_ctr(
        "k8s.io",
        &[
            "images",
            "import",
            "--local",
            "--platform",
            &platform,
            &tar_str,
        ],
    );
    let base_ref = parse_ctr_image_refs(&run_ctr("k8s.io", &["images", "ls", "-q"]))
        .into_iter()
        .next()
        .expect("imported fixture ref");
    for i in 1..=(IMAGE_RM_BATCH_SIZE + 1) {
        let extra = format!("docker.io/library/fixture:extra-{i}");
        run_ctr("k8s.io", &["images", "tag", &base_ref, &extra]);
    }

    let k8s_images_before = count_lines("k8s.io", &["images", "ls", "-q"]);
    let k8s_content_before = count_lines("k8s.io", &["content", "ls", "-q"]);
    let k8s_snapshots_before = count_snapshots("k8s.io");
    let moby_images_before = count_lines("moby", &["images", "ls", "-q"]);
    let moby_content_before = count_lines("moby", &["content", "ls", "-q"]);
    let moby_snapshots_before = count_snapshots("moby");
    assert_eq!(k8s_images_before, IMAGE_RM_BATCH_SIZE + 2);
    assert!(k8s_content_before > 0, "expected k8s.io content blobs");
    assert!(
        k8s_snapshots_before > 0,
        "expected unpacked k8s.io snapshots"
    );
    assert_eq!(moby_images_before, 1);
    assert!(moby_content_before > 0, "expected moby content to preserve");
    assert!(
        moby_snapshots_before > 0,
        "expected unpacked moby snapshots"
    );

    // Verify containerd RPC readiness check succeeds against live containerd
    // and fails cleanly against a listening-but-unresponsive socket.
    wait_containerd_rpc_with(
        || false,
        CONTAINERD_RPC_WAIT_TIMEOUT,
        CONTAINERD_PROBE_TIMEOUT,
        |args, timeout, on_wait| run_ctr_k8s_at(&reaper, &ctr_bin, &socket, args, timeout, on_wait),
        &mut |_| {},
    )
    .unwrap();
    let hung_sock_path = base.join("hung.sock");
    let _hung_listener = std::os::unix::net::UnixListener::bind(&hung_sock_path).unwrap();
    let hung_sock = hung_sock_path.to_string_lossy().into_owned();
    let hung_err = wait_containerd_rpc_with(
        || false,
        Duration::from_millis(500),
        Duration::from_millis(250),
        |args, timeout, on_wait| {
            run_ctr_k8s_at(&reaper, &ctr_bin, &hung_sock, args, timeout, on_wait)
        },
        &mut |_| {},
    )
    .unwrap_err();
    assert!(
        hung_err.contains("timed out") || hung_err.contains("not ready"),
        "expected unresponsive socket preflight failure, got: {hung_err}"
    );

    let mut progress = Vec::new();
    let lease1 = next_gc_lease_id();
    clear_k8s_images_with(
        || false,
        &lease1,
        |args, timeout, on_wait| run_ctr_k8s_at(&reaper, &ctr_bin, &socket, args, timeout, on_wait),
        |m| progress.push(m.to_string()),
    )
    .unwrap();

    assert!(
        progress
            .iter()
            .any(|m| m == "removing k8s.io images (batch 1/2)"),
        "expected batch 1/2 progress, got {progress:?}"
    );
    assert!(
        progress
            .iter()
            .any(|m| m == "removing k8s.io images (batch 2/2)"),
        "expected batch 2/2 progress, got {progress:?}"
    );
    assert!(
        progress
            .iter()
            .any(|m| m == "waiting for containerd garbage collection"),
        "expected GC barrier progress, got {progress:?}"
    );

    assert_eq!(count_lines("k8s.io", &["images", "ls", "-q"]), 0);
    assert_eq!(count_lines("k8s.io", &["content", "ls", "-q"]), 0);
    assert_eq!(count_snapshots("k8s.io"), 0);
    assert_eq!(count_lines("k8s.io", &["leases", "ls", "-q"]), 0);
    assert_eq!(
        count_lines("moby", &["images", "ls", "-q"]),
        moby_images_before
    );
    assert_eq!(
        count_lines("moby", &["content", "ls", "-q"]),
        moby_content_before
    );
    assert_eq!(count_snapshots("moby"), moby_snapshots_before);

    // Retry on an already-empty `k8s.io` namespace also runs the lease GC barrier cleanly.
    let lease2 = next_gc_lease_id();
    clear_k8s_images_with(
        || false,
        &lease2,
        |args, timeout, on_wait| run_ctr_k8s_at(&reaper, &ctr_bin, &socket, args, timeout, on_wait),
        |_| {},
    )
    .unwrap();
    assert_eq!(count_lines("k8s.io", &["leases", "ls", "-q"]), 0);
    assert_eq!(count_snapshots("k8s.io"), 0);
    assert_eq!(
        count_lines("moby", &["images", "ls", "-q"]),
        moby_images_before
    );
    assert_eq!(count_snapshots("moby"), moby_snapshots_before);

    drop(daemon);
    drop(tmp_guard);
    assert!(
        !base.exists(),
        "disposable containerd temp dir was not cleaned up"
    );
}
