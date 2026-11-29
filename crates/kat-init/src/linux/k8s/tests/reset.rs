use super::*;

#[test]
fn reset_conn_writer_bounds_unread_client_and_latches_failure() {
    let (client, server) = UnixStream::pair().unwrap();
    let writer = ResetConnWriter::new(&server, Duration::from_millis(50));
    let big = "x".repeat(32 << 10);
    let started = Instant::now();
    for _ in 0..128 {
        writer.write_progress(&big);
    }
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "ResetConnWriter stalled on unread peer: {:?}",
        started.elapsed()
    );
    assert!(
        writer.failed(),
        "expected write_failed latch on unread peer"
    );
    assert!(
        writer.write_required(&K8sMsg::ResetAccepted).is_err(),
        "latched writer must not write further frames"
    );
    drop(client);
}

#[test]
fn plain_reset_requires_workload_preflight_before_removing_data() {
    let sync_lock = Mutex::new(());
    for preflight_ok in [false, true] {
        let mut order = Vec::new();
        let order_cell = std::cell::RefCell::new(&mut order);
        let res = execute_reset_sequence(
            false,
            &sync_lock,
            Duration::from_millis(50),
            Duration::from_millis(10),
            || false,
            &mut |_| {},
            |_| {
                order_cell.borrow_mut().push("stop");
                Ok(())
            },
            |_| {
                order_cell.borrow_mut().push("preflight");
                if preflight_ok {
                    Ok(())
                } else {
                    Err("k8s.io tasks still present: abc".into())
                }
            },
            |_| {
                order_cell.borrow_mut().push("remove");
                Ok(())
            },
            |_, _| panic!("plain reset never clears images"),
        );
        assert_eq!(res.is_ok(), preflight_ok, "{res:?}");
        let expected: &[&str] = if preflight_ok {
            &["stop", "preflight", "remove"]
        } else {
            &["stop", "preflight"]
        };
        assert_eq!(order, expected);
    }
}

#[test]
fn image_reset_sync_lock_timeout_leaves_cluster_data_untouched() {
    let sync_lock = Mutex::new(());
    let _held = sync_lock.lock().unwrap();
    let mut stop_called = false;
    let mut wait_containerd_called = false;
    let mut remove_data_called = false;
    let mut clear_images_called = false;
    let mut progress = Vec::new();

    let err = execute_reset_sequence(
        true,
        &sync_lock,
        Duration::from_millis(90),
        Duration::from_millis(30),
        || false,
        &mut |m| progress.push(m.to_string()),
        |_| {
            stop_called = true;
            Ok(())
        },
        |_| {
            wait_containerd_called = true;
            Ok(())
        },
        |_| {
            remove_data_called = true;
            Ok(())
        },
        |_, _| {
            clear_images_called = true;
            Ok(())
        },
    )
    .unwrap_err();

    assert!(
        err.contains("timed out waiting for background image sync to stop"),
        "{err}"
    );
    assert!(
        stop_called,
        "k3s must be stopped before waiting on sync lock"
    );
    assert!(!wait_containerd_called);
    assert!(
        !remove_data_called,
        "sync-lock contention timeout must not delete cluster data"
    );
    assert!(!clear_images_called);
    assert!(
        progress
            .iter()
            .any(|m| m == "waiting for background image sync to stop"),
        "expected sync-lock heartbeat, got: {progress:?}"
    );

    // Also verify that an unresponsive containerd RPC preflight failure leaves
    // cluster data untouched once the sync lock is acquired, while a transient
    // non-zero startup error retries and succeeds.
    drop(_held);
    let mut attempts = 0;
    wait_containerd_rpc_with(
        || false,
        Duration::from_secs(1),
        Duration::from_millis(200),
        |args, _, _| {
            assert_eq!(args, ["version"]);
            attempts += 1;
            Ok(BoundedOutput {
                code: if attempts == 1 { 1 } else { 0 },
                wait_status: if attempts == 1 { 256 } else { 0 },
                stdout: Vec::new(),
                stderr: if attempts == 1 {
                    b"unavailable".to_vec()
                } else {
                    Vec::new()
                },
                stdout_truncated: false,
                stderr_truncated: false,
            })
        },
        &mut |_| {},
    )
    .unwrap();
    assert_eq!(attempts, 2);

    let mut remove_data_called2 = false;
    let mut clear_images_called2 = false;
    let err2 = execute_reset_sequence(
        true,
        &sync_lock,
        Duration::from_millis(90),
        Duration::from_millis(30),
        || false,
        &mut |_| {},
        |_| Ok(()),
        |progress| {
            wait_containerd_rpc_with(
                || false,
                Duration::from_millis(500),
                Duration::from_millis(50),
                |args, _, _| {
                    assert_eq!(args, ["version"]);
                    Err("ctr version: \"/usr/bin/ctr\" timed out".into())
                },
                progress,
            )
        },
        |_| {
            remove_data_called2 = true;
            Ok(())
        },
        |_, _| {
            clear_images_called2 = true;
            Ok(())
        },
    )
    .unwrap_err();
    assert!(err2.contains("timed out"), "{err2}");
    assert!(
        !remove_data_called2,
        "unresponsive containerd preflight must not delete cluster data"
    );
    assert!(!clear_images_called2);
}

#[test]
fn strict_submount_selection_never_unmounts_k3s_data_subvol_itself() {
    let mountinfo = "\
101 100 0:42 /katamaran /var/lib/katamaran rw,relatime - btrfs /dev/vdb rw,subvol=/katamaran\n\
102 101 0:42 /k3s /var/lib/katamaran/k3s/data rw,noatime - btrfs /dev/vdb rw,subvol=/k3s\n\
103 102 0:43 / /var/lib/katamaran/k3s/data/agent/kubelet/pods/p1/volumes/kubernetes.io~empty-dir/d rw - tmpfs tmpfs rw\n\
104 100 0:44 / /var/lib/kubelet/pods/p2 rw - tmpfs tmpfs rw\n\
105 100 0:45 / /run/containerd/io.containerd.runtime.v2.task/k8s.io/c1/rootfs rw - overlay overlay rw\n";

    // Strict on DATA_DIR: detaches nested kubelet pod submount, preserves DATA_DIR itself.
    let stop_mounts = sys::submounts_for_shutdown(mountinfo, &[DATA_DIR], &[LEGACY_KUBELET_DIR]);
    assert_eq!(
        stop_mounts,
        vec![
            "/var/lib/katamaran/k3s/data/agent/kubelet/pods/p1/volumes/kubernetes.io~empty-dir/d",
            "/var/lib/kubelet/pods/p2",
        ]
    );
    assert!(
        !stop_mounts.contains(&DATA_DIR.to_string()),
        "DATA_DIR subvolume mount must stay mounted across k8s stop"
    );

    // Shutdown detach: same strict rule on DATA_DIR plus inclusive K8S_TASK_STATE_DIR.
    let shutdown_mounts = sys::submounts_for_shutdown(
        mountinfo,
        &[DATA_DIR],
        &[LEGACY_KUBELET_DIR, K8S_TASK_STATE_DIR],
    );
    assert_eq!(
        shutdown_mounts,
        vec![
            "/var/lib/katamaran/k3s/data/agent/kubelet/pods/p1/volumes/kubernetes.io~empty-dir/d",
            "/run/containerd/io.containerd.runtime.v2.task/k8s.io/c1/rootfs",
            "/var/lib/kubelet/pods/p2",
        ]
    );

    assert_eq!(
        mountinfo_fstype_at(mountinfo, DATA_DIR).as_deref(),
        Some("btrfs")
    );
    assert_eq!(
        mountinfo_fstype_at(mountinfo, "/run/katamaran/btrfs-root"),
        None
    );
}

#[test]
fn btrfs_reset_sequence_orders_unmount_destroy_create_remount_and_recovers_on_error() {
    let ops = std::cell::RefCell::new(Vec::new());
    reset_btrfs_subvolume_with(
        true,
        false,
        || Ok(()),
        || {
            ops.borrow_mut().push("umount_data_dir");
            Ok(())
        },
        || {
            ops.borrow_mut().push("ensure_btrfs_root_dir");
            Ok(())
        },
        || {
            ops.borrow_mut().push("umount_btrfs_root");
            Ok(())
        },
        || {
            ops.borrow_mut().push("umount_detach_btrfs_root");
        },
        || {
            ops.borrow_mut().push("mount_btrfs_root");
            Ok(())
        },
        || {
            ops.borrow_mut().push("destroy_k3s_subvol");
            Ok(())
        },
        || {
            ops.borrow_mut().push("create_k3s_subvol");
            Ok(())
        },
        || {
            ops.borrow_mut().push("remount_data_dir");
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        *ops.borrow(),
        vec![
            "umount_data_dir",
            "ensure_btrfs_root_dir",
            "mount_btrfs_root",
            "destroy_k3s_subvol",
            "create_k3s_subvol",
            "umount_btrfs_root",
            "remount_data_dir",
        ]
    );

    // Error during destroy_k3s_subvol detaches the temporary btrfs root mount,
    // attempts best-effort remount of DATA_DIR, and never calls create_k3s_subvol.
    let ops_err = std::cell::RefCell::new(Vec::new());
    let err = reset_btrfs_subvolume_with(
        true,
        true,
        || Ok(()),
        || {
            ops_err.borrow_mut().push("umount_data_dir");
            Ok(())
        },
        || {
            ops_err.borrow_mut().push("ensure_btrfs_root_dir");
            Ok(())
        },
        || {
            ops_err.borrow_mut().push("umount_btrfs_root");
            Ok(())
        },
        || {
            ops_err.borrow_mut().push("umount_detach_btrfs_root");
        },
        || {
            ops_err.borrow_mut().push("mount_btrfs_root");
            Ok(())
        },
        || {
            ops_err.borrow_mut().push("destroy_k3s_subvol");
            Err("subvolume delete failed".into())
        },
        || panic!("must not create new subvolume when delete fails"),
        || {
            ops_err.borrow_mut().push("remount_data_dir");
            Ok(())
        },
    )
    .unwrap_err();
    assert!(err.contains("subvolume delete failed"), "{err}");
    assert_eq!(
        *ops_err.borrow(),
        vec![
            "umount_data_dir",
            "ensure_btrfs_root_dir",
            "umount_btrfs_root",
            "mount_btrfs_root",
            "destroy_k3s_subvol",
            "umount_detach_btrfs_root",
            "remount_data_dir",
        ]
    );

    // Error during create_k3s_subvol also detaches the temporary btrfs root mount via Drop
    // and attempts best-effort remount of DATA_DIR.
    let ops_create_err = std::cell::RefCell::new(Vec::new());
    let err_create = reset_btrfs_subvolume_with(
        true,
        false,
        || Ok(()),
        || {
            ops_create_err.borrow_mut().push("umount_data_dir");
            Ok(())
        },
        || {
            ops_create_err.borrow_mut().push("ensure_btrfs_root_dir");
            Ok(())
        },
        || {
            ops_create_err.borrow_mut().push("umount_btrfs_root");
            Ok(())
        },
        || {
            ops_create_err.borrow_mut().push("umount_detach_btrfs_root");
        },
        || {
            ops_create_err.borrow_mut().push("mount_btrfs_root");
            Ok(())
        },
        || {
            ops_create_err.borrow_mut().push("destroy_k3s_subvol");
            Ok(())
        },
        || {
            ops_create_err.borrow_mut().push("create_k3s_subvol");
            Err("subvolume create failed".into())
        },
        || {
            ops_create_err.borrow_mut().push("remount_data_dir");
            Ok(())
        },
    )
    .unwrap_err();
    assert!(
        err_create.contains("subvolume create failed"),
        "{err_create}"
    );
    assert_eq!(
        *ops_create_err.borrow(),
        vec![
            "umount_data_dir",
            "ensure_btrfs_root_dir",
            "mount_btrfs_root",
            "destroy_k3s_subvol",
            "create_k3s_subvol",
            "umount_detach_btrfs_root",
            "remount_data_dir",
        ]
    );
}

#[test]
fn btrfs_reset_remounts_data_dir_on_guard_unmount_dir_and_stale_umount_errors() {
    // Error during guard.unmount() detaches btrfs root and remounts DATA_DIR.
    let ops_unmount_err = std::cell::RefCell::new(Vec::new());
    let err = reset_btrfs_subvolume_with(
        true,
        false,
        || Ok(()),
        || {
            ops_unmount_err.borrow_mut().push("umount_data_dir");
            Ok(())
        },
        || {
            ops_unmount_err.borrow_mut().push("ensure_btrfs_root_dir");
            Ok(())
        },
        || {
            ops_unmount_err.borrow_mut().push("umount_btrfs_root");
            Err("ebusy".into())
        },
        || {
            ops_unmount_err
                .borrow_mut()
                .push("umount_detach_btrfs_root");
        },
        || {
            ops_unmount_err.borrow_mut().push("mount_btrfs_root");
            Ok(())
        },
        || {
            ops_unmount_err.borrow_mut().push("destroy_k3s_subvol");
            Ok(())
        },
        || {
            ops_unmount_err.borrow_mut().push("create_k3s_subvol");
            Ok(())
        },
        || {
            ops_unmount_err.borrow_mut().push("remount_data_dir");
            Ok(())
        },
    )
    .unwrap_err();
    assert!(err.contains("ebusy"), "{err}");
    assert_eq!(
        *ops_unmount_err.borrow(),
        vec![
            "umount_data_dir",
            "ensure_btrfs_root_dir",
            "mount_btrfs_root",
            "destroy_k3s_subvol",
            "create_k3s_subvol",
            "umount_btrfs_root",
            "umount_detach_btrfs_root",
            "remount_data_dir",
        ]
    );

    // Error during ensure_btrfs_root_dir() remounts DATA_DIR when data_mounted is true.
    let ops_dir_err = std::cell::RefCell::new(Vec::new());
    let err = reset_btrfs_subvolume_with(
        true,
        false,
        || Ok(()),
        || {
            ops_dir_err.borrow_mut().push("umount_data_dir");
            Ok(())
        },
        || {
            ops_dir_err.borrow_mut().push("ensure_btrfs_root_dir");
            Err("mkdir failed".into())
        },
        || panic!("must not unmount btrfs root"),
        || panic!("must not detach btrfs root"),
        || panic!("must not mount btrfs root"),
        || panic!("must not destroy subvol"),
        || panic!("must not create subvol"),
        || {
            ops_dir_err.borrow_mut().push("remount_data_dir");
            Ok(())
        },
    )
    .unwrap_err();
    assert!(err.contains("mkdir failed"), "{err}");
    assert_eq!(
        *ops_dir_err.borrow(),
        vec![
            "umount_data_dir",
            "ensure_btrfs_root_dir",
            "remount_data_dir",
        ]
    );

    // Error during stale umount_btrfs_root() remounts DATA_DIR when data_mounted is true.
    let ops_stale_umount_err = std::cell::RefCell::new(Vec::new());
    let err = reset_btrfs_subvolume_with(
        true,
        true,
        || Ok(()),
        || {
            ops_stale_umount_err.borrow_mut().push("umount_data_dir");
            Ok(())
        },
        || {
            ops_stale_umount_err
                .borrow_mut()
                .push("ensure_btrfs_root_dir");
            Ok(())
        },
        || {
            ops_stale_umount_err.borrow_mut().push("umount_btrfs_root");
            Err("stale mount busy".into())
        },
        || panic!("must not detach btrfs root before guard creation"),
        || panic!("must not mount btrfs root"),
        || panic!("must not destroy subvol"),
        || panic!("must not create subvol"),
        || {
            ops_stale_umount_err.borrow_mut().push("remount_data_dir");
            Ok(())
        },
    )
    .unwrap_err();
    assert!(err.contains("stale mount busy"), "{err}");
    assert_eq!(
        *ops_stale_umount_err.borrow(),
        vec![
            "umount_data_dir",
            "ensure_btrfs_root_dir",
            "umount_btrfs_root",
            "remount_data_dir",
        ]
    );
}

#[test]
fn btrfs_reset_skips_error_remount_when_data_not_mounted_and_mounts_on_success() {
    // Success with data_mounted=false skips umount_data_dir and mounts DATA_DIR at the end.
    let ops_ok = std::cell::RefCell::new(Vec::new());
    reset_btrfs_subvolume_with(
        false,
        false,
        || Ok(()),
        || panic!("must not umount DATA_DIR when data_mounted is false"),
        || {
            ops_ok.borrow_mut().push("ensure_btrfs_root_dir");
            Ok(())
        },
        || {
            ops_ok.borrow_mut().push("umount_btrfs_root");
            Ok(())
        },
        || panic!("must not detach btrfs root on clean unmount"),
        || {
            ops_ok.borrow_mut().push("mount_btrfs_root");
            Ok(())
        },
        || {
            ops_ok.borrow_mut().push("destroy_k3s_subvol");
            Ok(())
        },
        || {
            ops_ok.borrow_mut().push("create_k3s_subvol");
            Ok(())
        },
        || {
            ops_ok.borrow_mut().push("remount_data_dir");
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        *ops_ok.borrow(),
        vec![
            "ensure_btrfs_root_dir",
            "mount_btrfs_root",
            "destroy_k3s_subvol",
            "create_k3s_subvol",
            "umount_btrfs_root",
            "remount_data_dir",
        ]
    );

    // Failure at every post-umount_data_dir step with data_mounted=false never calls
    // remount_data_dir, and detaches btrfs root whenever BtrfsRootGuard was created.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum FailAt {
        MayDestroy,
        EnsureDir,
        StaleUmount,
        MountRoot,
        DestroySubvol,
        CreateSubvol,
        GuardUnmount,
    }
    for (stage, btrfs_root_mounted, expected_ops) in [
        (FailAt::MayDestroy, false, vec![]),
        (FailAt::EnsureDir, false, vec!["ensure_btrfs_root_dir"]),
        (
            FailAt::StaleUmount,
            true,
            vec!["ensure_btrfs_root_dir", "umount_btrfs_root"],
        ),
        (
            FailAt::MountRoot,
            false,
            vec!["ensure_btrfs_root_dir", "mount_btrfs_root"],
        ),
        (
            FailAt::DestroySubvol,
            false,
            vec![
                "ensure_btrfs_root_dir",
                "mount_btrfs_root",
                "destroy_k3s_subvol",
                "umount_detach_btrfs_root",
            ],
        ),
        (
            FailAt::CreateSubvol,
            false,
            vec![
                "ensure_btrfs_root_dir",
                "mount_btrfs_root",
                "destroy_k3s_subvol",
                "create_k3s_subvol",
                "umount_detach_btrfs_root",
            ],
        ),
        (
            FailAt::GuardUnmount,
            false,
            vec![
                "ensure_btrfs_root_dir",
                "mount_btrfs_root",
                "destroy_k3s_subvol",
                "create_k3s_subvol",
                "umount_btrfs_root",
                "umount_detach_btrfs_root",
            ],
        ),
    ] {
        let ops = std::cell::RefCell::new(Vec::new());
        let err = reset_btrfs_subvolume_with(
            false,
            btrfs_root_mounted,
            || {
                if stage == FailAt::MayDestroy {
                    Err("shutting down".into())
                } else {
                    Ok(())
                }
            },
            || panic!("must not umount DATA_DIR when data_mounted is false"),
            || {
                ops.borrow_mut().push("ensure_btrfs_root_dir");
                if stage == FailAt::EnsureDir {
                    Err("mkdir failed".into())
                } else {
                    Ok(())
                }
            },
            || {
                ops.borrow_mut().push("umount_btrfs_root");
                if matches!(stage, FailAt::StaleUmount | FailAt::GuardUnmount) {
                    Err("umount failed".into())
                } else {
                    Ok(())
                }
            },
            || {
                ops.borrow_mut().push("umount_detach_btrfs_root");
            },
            || {
                ops.borrow_mut().push("mount_btrfs_root");
                if stage == FailAt::MountRoot {
                    Err("mount failed".into())
                } else {
                    Ok(())
                }
            },
            || {
                ops.borrow_mut().push("destroy_k3s_subvol");
                if stage == FailAt::DestroySubvol {
                    Err("destroy failed".into())
                } else {
                    Ok(())
                }
            },
            || {
                ops.borrow_mut().push("create_k3s_subvol");
                if stage == FailAt::CreateSubvol {
                    Err("create failed".into())
                } else {
                    Ok(())
                }
            },
            || panic!("must not remount DATA_DIR on error when data_mounted is false"),
        )
        .unwrap_err();
        assert!(!err.is_empty());
        assert_eq!(*ops.borrow(), expected_ops);
    }
}

#[test]
fn finalize_boot_migration_copies_renames_and_cleans_stale_artifacts() {
    let guard = TempDirGuard::create("kat-boot-mig");
    let root = guard.0.join("k3s");
    let data = root.join("data");
    fs::create_dir_all(&data).unwrap();

    // Legacy trash + stale cleanup dirs (including numbered fallbacks) are
    // always swept even when no migration is pending.
    let cleanup_fallback = root.join(format!("{DATA_MIGRATED_CLEANUP_NAME}.1"));
    fs::create_dir_all(root.join(".katamaran-reset-trash/old")).unwrap();
    fs::create_dir_all(root.join(DATA_MIGRATED_CLEANUP_NAME).join("old")).unwrap();
    fs::create_dir_all(cleanup_fallback.join("old")).unwrap();
    let rm_fn = |p: &Path| -> Result<(), String> {
        if p.is_dir() {
            fs::remove_dir_all(p).map_err(|e| e.to_string())
        } else {
            fs::remove_file(p).map_err(|e| e.to_string())
        }
    };
    let cp_fn = |src: &Path, dst: &Path| -> Result<(), String> {
        for entry in fs::read_dir(src).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            let target = dst.join(entry.file_name());
            if entry.path().is_dir() {
                fs::create_dir_all(&target).map_err(|e| e.to_string())?;
            } else {
                fs::copy(entry.path(), &target).map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    };
    finalize_boot_migration_at(&root, &data, &cp_fn, &rm_fn).unwrap();
    assert!(!root.join(".katamaran-reset-trash").exists());
    assert!(!root.join(DATA_MIGRATED_CLEANUP_NAME).exists());
    assert!(!cleanup_fallback.exists());

    // Pending `DATA_MIGRATING_NAME` clears partial `data` files, copies into
    // `data`, renames `DATA_MIGRATING_NAME` -> `DATA_MIGRATED_CLEANUP_NAME`,
    // and removes cleanup dir.
    fs::write(data.join("partial-leftover"), b"stale").unwrap();
    let migrating = root.join(DATA_MIGRATING_NAME);
    fs::create_dir_all(migrating.join("server")).unwrap();
    fs::write(migrating.join(".katamaran-version"), b"v1.37.2+k3s1\n").unwrap();

    finalize_boot_migration_at(&root, &data, &cp_fn, &rm_fn).unwrap();
    assert!(!data.join("partial-leftover").exists());
    assert!(data.join("server").is_dir());
    assert_eq!(
        fs::read_to_string(data.join(".katamaran-version")).unwrap(),
        "v1.37.2+k3s1\n"
    );
    assert!(!migrating.exists());
    assert!(!root.join(DATA_MIGRATED_CLEANUP_NAME).exists());
}

#[test]
fn clear_pending_migration_removes_dir_before_ack_and_prevents_boot_restore() {
    let guard = TempDirGuard::create("kat-clear-mig");
    let root = guard.0.join("k3s");
    let data = root.join("data");
    let kubeconfig = guard.0.join("k3s.yaml");
    let migrating = root.join(DATA_MIGRATING_NAME);
    fs::create_dir_all(migrating.join("server")).unwrap();
    fs::write(migrating.join("pre-reset-marker"), b"old-data").unwrap();
    fs::create_dir_all(&data).unwrap();
    fs::write(&kubeconfig, b"kubeconfig-data").unwrap();

    let rm_fn = |p: &Path| -> Result<(), String> {
        match fs::symlink_metadata(p) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    fs::remove_file(p).map_err(|e| e.to_string())
                } else {
                    fs::remove_dir_all(p).map_err(|e| e.to_string())
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.to_string()),
        }
    };
    let cp_fn = |src: &Path, dst: &Path| -> Result<(), String> {
        for entry in fs::read_dir(src).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            let target = dst.join(entry.file_name());
            if entry.path().is_dir() {
                fs::create_dir_all(&target).map_err(|e| e.to_string())?;
            } else {
                fs::copy(entry.path(), &target).map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    };

    // Failure to remove `.data-migrating` aborts without calling `on_active_data_cleared`.
    let err = clear_pending_migration_and_kubeconfig_at(
        &root,
        &kubeconfig,
        &|p| {
            assert_eq!(p, migrating);
            Err("simulated rm failure".into())
        },
        &|| panic!("must not invoke on_active_data_cleared when .data-migrating removal fails"),
    )
    .unwrap_err();
    assert!(err.contains("simulated rm failure"), "{err}");
    assert!(!kubeconfig.exists());
    assert!(migrating.exists());

    // Recreate kubeconfig and run real removal: `.data-migrating` must already be gone
    // when `on_active_data_cleared` runs, and subsequent boot migration must not restore it.
    fs::write(&kubeconfig, b"kubeconfig-data").unwrap();
    let ack_called = std::sync::atomic::AtomicBool::new(false);
    clear_pending_migration_and_kubeconfig_at(&root, &kubeconfig, &rm_fn, &|| {
        assert!(
            !kubeconfig.exists(),
            "kubeconfig must be removed before ack"
        );
        assert!(
            !migrating.exists(),
            ".data-migrating must be removed before on_active_data_cleared"
        );
        ack_called.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    })
    .unwrap();
    assert!(ack_called.load(std::sync::atomic::Ordering::SeqCst));

    finalize_boot_migration_at(&root, &data, &cp_fn, &rm_fn).unwrap();
    assert!(!data.join("pre-reset-marker").exists());
    assert!(!data.join("server").exists());
}

#[test]
fn pending_boot_migration_blocks_k8s_ops_until_cleared_or_retried() {
    let guard = TempDirGuard::create("kat-pending-mig");
    let root = guard.0.join("k3s");
    let data = root.join("data");
    let kubeconfig = guard.0.join("k3s.yaml");
    let migrating = root.join(DATA_MIGRATING_NAME);
    fs::create_dir_all(&migrating).unwrap();
    fs::write(migrating.join("cluster-state"), b"keep-me").unwrap();
    fs::create_dir_all(&data).unwrap();

    let rm_fn = |p: &Path| -> Result<(), String> {
        match fs::symlink_metadata(p) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    fs::remove_file(p).map_err(|e| e.to_string())
                } else {
                    fs::remove_dir_all(p).map_err(|e| e.to_string())
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.to_string()),
        }
    };

    // Simulate a partial copy failure during boot migration.
    let err = finalize_boot_migration_at(
        &root,
        &data,
        &|_src, dst| {
            fs::write(dst.join("partial-copy"), b"half").map_err(|e| e.to_string())?;
            Err("simulated cp failure".into())
        },
        &rm_fn,
    )
    .unwrap_err();
    assert!(err.contains("simulated cp failure"), "{err}");
    assert!(migrating.exists());

    // While `.data-migrating` exists, k8s start/install/version-mark guard must reject.
    let guard_err = ensure_no_pending_boot_migration_at(&root).unwrap_err();
    assert!(guard_err.contains("migration is incomplete"), "{guard_err}");

    // Clearing `.data-migrating` (via reset) unblocks operations immediately.
    clear_pending_migration_and_kubeconfig_at(&root, &kubeconfig, &rm_fn, &|| Ok(())).unwrap();
    ensure_no_pending_boot_migration_at(&root).unwrap();
}
