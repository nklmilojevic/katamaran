use super::*;

#[test]
fn wait_for_docker_ready_respects_allow_start_vm_and_fails_on_docker_error() {
    let home = temp("k8s-wait");
    let d = Daemon::new(home.clone());

    // Stopped VM with allow_start_vm = false fails immediately without starting VM.
    let err = d.wait_for_docker_ready(false).unwrap_err();
    assert!(err.message.contains("not running"), "got: {}", err.message);
    assert_eq!(d.status().state, VmState::Stopped);

    // Running VM with DockerState::Failed fails immediately instead of hanging 180s.
    {
        let mut g = d.lock();
        g.state = VmState::Running;
        let mut run = Run::new(
            Config::default(),
            None,
            u64::from(crate::config::DEFAULT_DISK_GIB) << 30,
        );
        run.docker = DockerState::Failed;
        run.problem = Some("dockerd crashed".into());
        g.run = Some(run);
    }
    let err = d.wait_for_docker_ready(false).unwrap_err();
    assert!(
        err.message.contains("dockerd crashed"),
        "got: {}",
        err.message
    );

    // Stopping VM also fails immediately even if docker was Ready.
    {
        let mut g = d.lock();
        g.state = VmState::Stopping;
        if let Some(r) = g.run.as_mut() {
            r.docker = DockerState::Ready;
        }
    }
    let err = d.wait_for_docker_ready(false).unwrap_err();
    assert!(err.message.contains("stopped"), "got: {}", err.message);

    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn k8s_lifecycle_events_bump_epoch_and_clear_kubeconfig() {
    let home = temp("k8s-events");
    let d = Daemon::new(home.clone());
    let kc = crate::k8s::kubeconfig_path(&home);
    fs::create_dir_all(kc.parent().unwrap()).unwrap();
    fs::write(&kc, "dummy").unwrap();

    {
        let mut g = d.lock();
        g.generation = 1;
        g.state = VmState::Running;
        g.run = Some(Run::new(
            Config::default(),
            None,
            u64::from(crate::config::DEFAULT_DISK_GIB) << 30,
        ));
        let mut k = d.k8s.lock().unwrap();
        k.state = "running".into();
        k.kubeconfig = Some(kc.clone());
    }

    // Event::Restarting bumps epoch, clears kubeconfig, and deletes run/kubeconfig.yaml.
    d.on_event(
        1,
        Event::Restarting {
            why: "crash".into(),
            delay: Duration::from_secs(1),
        },
    );
    {
        let k = d.k8s.lock().unwrap();
        assert_eq!(k.epoch, 1);
        assert_eq!(k.state, "stopped");
        assert!(k.kubeconfig.is_none());
    }
    assert!(!kc.exists());

    // Event::ServiceReady("docker") while Stopping must NOT trigger autostart.
    let cfg = Config {
        kubernetes: true,
        ..Config::default()
    };
    cfg.save(&home).unwrap();
    {
        let mut g = d.lock();
        g.state = VmState::Stopping;
        g.run = Some(Run::new(
            cfg,
            None,
            u64::from(crate::config::DEFAULT_DISK_GIB) << 30,
        ));
    }
    d.on_event(1, Event::ServiceReady("docker".into()));
    assert_eq!(d.lock().state, VmState::Stopping);
    assert_eq!(d.k8s.lock().unwrap().state, "stopped");

    // on_exit bumps epoch and removes run/kubeconfig.yaml.
    fs::write(&kc, "dummy2").unwrap();
    d.k8s.lock().unwrap().kubeconfig = Some(kc.clone());
    d.on_exit(1, Ok(()));
    {
        let k = d.k8s.lock().unwrap();
        assert_eq!(k.epoch, 2);
        assert_eq!(k.state, "stopped");
        assert!(k.kubeconfig.is_none());
    }
    assert!(!kc.exists());

    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn k8s_stop_tolerates_missing_guest_when_starting_or_stopped() {
    let root = temp("k8s-stop");
    let home = root.join("h");
    let user_home = root.join("u");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&user_home).unwrap();
    let d = Daemon::new_for_test(home.clone(), user_home, "katamaran-test-stop");
    // Create a dummy (unconnectable) k8s.sock path to simulate Starting VM before guest listens.
    let sock = crate::k8s::socket_path(&home);
    fs::create_dir_all(sock.parent().unwrap()).unwrap();
    fs::write(&sock, b"").unwrap();
    {
        let mut g = d.lock();
        g.state = VmState::Starting;
    }
    // Should tolerate connect error while Starting and reset k8s state cleanly.
    d.k8s_stop_inner(true, false).unwrap();
    assert_eq!(d.k8s.lock().unwrap().state, "stopped");
    assert!(d.k8s.lock().unwrap().epoch >= 1);

    // Must NOT ignore an explicit guest Stop RPC error even when prev_state == "stopped".
    let _ = fs::remove_file(&sock);
    let listener = UnixListener::bind(&sock).unwrap();
    let guest = thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, kat_proto::k8s::K8sMsg::Stop);
        kat_proto::k8s::write(
            &mut conn,
            &kat_proto::k8s::K8sMsg::Error("still busy".into()),
        )
        .unwrap();
    });
    {
        let mut g = d.lock();
        g.state = VmState::Running;
    }
    let err = d.k8s_stop_inner(true, false).unwrap_err();
    assert!(err.message.contains("still busy"), "got: {}", err.message);
    guest.join().unwrap();

    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn k8s_reset_only_tears_down_host_state_after_reset_request_is_sent() {
    let root = temp("k8s-rst");
    let home = root.join("h");
    let user_home = root.join("u");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&user_home).unwrap();
    let d = Daemon::new_for_test(home.clone(), user_home, "katamaran-test-reset");
    let kc = crate::k8s::kubeconfig_path(&home);
    fs::create_dir_all(kc.parent().unwrap()).unwrap();
    fs::write(&kc, "dummy-kc").unwrap();

    // 1. Connection failure before Reset is sent must NOT tear down running host state.
    {
        let mut g = d.lock();
        g.state = VmState::Running;
        let mut k = d.k8s.lock().unwrap();
        k.state = "running".into();
        k.kubeconfig = Some(kc.clone());
    }
    let err = d.k8s_reset(false, &mut |_| {}).unwrap_err();
    assert!(
        err.message.contains("not running"),
        "unexpected err: {}",
        err.message
    );
    {
        let k = d.k8s.lock().unwrap();
        assert_eq!(k.state, "running");
        assert_eq!(k.kubeconfig.as_deref(), Some(kc.as_path()));
        assert_eq!(k.epoch, 0);
    }
    assert!(kc.exists());

    // 2. Once guest receives Reset and fails mid-cleanup, host state and kubeconfig ARE torn down.
    let sock = crate::k8s::socket_path(&home);
    let listener = UnixListener::bind(&sock).unwrap();
    let guest = thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: false });
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetAccepted).unwrap();
        kat_proto::k8s::write(
            &mut conn,
            &kat_proto::k8s::K8sMsg::Error("remove data failed".into()),
        )
        .unwrap();
    });
    let err = d.k8s_reset(false, &mut |_| {}).unwrap_err();
    assert!(
        err.message.contains("remove data failed"),
        "unexpected err: {}",
        err.message
    );
    {
        let k = d.k8s.lock().unwrap();
        assert_eq!(k.state, "stopped");
        assert!(k.kubeconfig.is_none());
        assert_eq!(k.epoch, 1);
        assert!(
            k.error
                .as_deref()
                .is_some_and(|m| m.contains("remove data failed"))
        );
    }
    assert!(!kc.exists());
    guest.join().unwrap();

    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn k8s_mark_version_validates_state_and_forwards_tag() {
    let home = temp("k8s-mark-version");
    let d = Daemon::new(home.clone());
    let sock = crate::k8s::socket_path(&home);
    fs::create_dir_all(sock.parent().unwrap()).unwrap();

    // 1. Invalid version tag is rejected with INVALID_PARAMS before touching the guest.
    let err = d.k8s_mark_version("latest").unwrap_err();
    assert_eq!(err.code, api::INVALID_PARAMS);
    let err = d.k8s_mark_version("v1.30.9+k3s1").unwrap_err();
    assert_eq!(err.code, api::INVALID_PARAMS);

    // 2. Non-running VM states are rejected without booting or toggling auto-start suppression.
    for (state, expected_hint) in [
        (VmState::Stopped, "kat config set kubernetes=off"),
        (VmState::Error, "kat start"),
        (VmState::Starting, "still starting"),
        (VmState::Stopping, "stopping"),
    ] {
        d.lock().state = state;
        let err = d.k8s_mark_version("v1.37.2+k3s1").unwrap_err();
        assert_eq!(err.code, api::FAILED, "state={state:?}");
        assert!(
            err.message.contains(expected_hint),
            "state={state:?}: {}",
            err.message
        );
        let g = d.lock();
        assert_eq!(g.state, state, "mark-version must not mutate VM state");
        assert!(g.run.is_none(), "mark-version must not boot the VM");
        assert!(!d.k8s.lock().unwrap().suppress_autostart);
    }

    // 3. Running Kubernetes cluster is rejected before contacting the guest.
    {
        let mut g = d.lock();
        g.state = VmState::Running;
        let mut k = d.k8s.lock().unwrap();
        k.state = "running".into();
    }
    let err = d.k8s_mark_version("v1.37.2+k3s1").unwrap_err();
    assert_eq!(err.code, api::FAILED);
    assert!(err.message.contains("kat k8s stop"), "{}", err.message);

    // 4. Stopped/failed cluster on a running VM forwards MarkDatastoreVersion and clears stale error.
    {
        let mut k = d.k8s.lock().unwrap();
        k.state = "failed".into();
        k.error = Some("existing cluster data has no version marker".into());
    }
    let listener = UnixListener::bind(&sock).unwrap();
    let guest = thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(
            req,
            kat_proto::k8s::K8sMsg::MarkDatastoreVersion {
                version: "v1.37.2+k3s1".into(),
            }
        );
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::Done).unwrap();
    });
    d.k8s_mark_version("v1.37.2+k3s1").unwrap();
    guest.join().unwrap();
    assert_eq!(d.lock().state, VmState::Running);
    {
        let k = d.k8s.lock().unwrap();
        assert_eq!(k.state, "stopped");
        assert!(k.error.is_none());
    }

    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn k8s_reset_forwards_images_flag_to_guest() {
    let root = temp("k8s-img");
    let home = root.join("h");
    let user_home = root.join("u");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(user_home.join(".kube")).unwrap();
    let user_kc = user_home.join(".kube/config");
    fs::write(&user_kc, "apiVersion: v1\nkind: Config\n").unwrap();
    let d = Daemon::new_for_test(home.clone(), user_home, "katamaran-test-reset-images");
    let sock = crate::k8s::socket_path(&home);
    fs::create_dir_all(sock.parent().unwrap()).unwrap();
    let listener = UnixListener::bind(&sock).unwrap();
    {
        let mut g = d.lock();
        g.state = VmState::Running;
    }
    let guest = thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: true });
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetAccepted).unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetDataCleared).unwrap();
        kat_proto::k8s::write(
            &mut conn,
            &kat_proto::k8s::K8sMsg::Progress("removing k8s.io images".into()),
        )
        .unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::Done).unwrap();
    });
    let mut seen_progress = Vec::new();
    d.k8s_reset(true, &mut |m| seen_progress.push(m.to_string()))
        .unwrap();
    guest.join().unwrap();
    assert_eq!(d.k8s.lock().unwrap().state, "stopped");
    assert!(
        seen_progress.iter().any(|m| m == "removing k8s.io images"),
        "missing guest progress: {seen_progress:?}"
    );

    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn k8s_reset_preserves_host_state_when_guest_closes_without_accepting() {
    let root = temp("k8s-old");
    let home = root.join("h");
    let user_home = root.join("u");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&user_home).unwrap();
    let cfg = Config {
        kubernetes: true,
        ..Config::default()
    };
    cfg.save(&home).unwrap();

    let d = Daemon::new_for_test(home.clone(), user_home, "katamaran-test-old-guest");
    let kc = crate::k8s::kubeconfig_path(&home);
    fs::create_dir_all(kc.parent().unwrap()).unwrap();
    fs::write(&kc, "live-kubeconfig").unwrap();
    let sock = crate::k8s::socket_path(&home);
    let listener = UnixListener::bind(&sock).unwrap();

    {
        let mut g = d.lock();
        g.state = VmState::Running;
        let mut k = d.k8s.lock().unwrap();
        k.state = "running".into();
        k.kubeconfig = Some(kc.clone());
    }

    // Simulate a guest that completes handshake, reads Reset, and closes
    // immediately without emitting ResetAccepted.
    let guest = thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: true });
        drop(conn);
    });

    let err = d.k8s_reset(true, &mut |_| {}).unwrap_err();
    guest.join().unwrap();
    assert!(
        err.message.contains("before starting the reset"),
        "unexpected err: {}",
        err.message
    );
    {
        let k = d.k8s.lock().unwrap();
        assert_eq!(k.state, "running");
        assert_eq!(k.kubeconfig.as_deref(), Some(kc.as_path()));
        assert_eq!(k.epoch, 0);
        assert!(k.error.is_none());
    }
    assert!(kc.exists(), "host kubeconfig must stay intact");
    assert!(
        Config::load(&home).unwrap().kubernetes,
        "kubernetes config must stay enabled"
    );

    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn k8s_reset_disables_autostart_when_started_reset_outcome_is_unknown() {
    let root = temp("k8s-unknown");
    let home = root.join("h");
    let user_home = root.join("u");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&user_home).unwrap();
    let d = Daemon::new_for_test(home.clone(), user_home, "katamaran-test-unknown");
    let kc = crate::k8s::kubeconfig_path(&home);
    fs::create_dir_all(kc.parent().unwrap()).unwrap();
    let sock = crate::k8s::socket_path(&home);
    let listener = UnixListener::bind(&sock).unwrap();

    // (do_handshake, guest frames, expect auto-start disabled)
    let cases: [(bool, Vec<kat_proto::k8s::K8sMsg>, bool); 4] = [
        // Started plain reset, then the connection drops: outcome unknown.
        (
            true,
            vec![
                kat_proto::k8s::K8sMsg::ResetQueued,
                kat_proto::k8s::K8sMsg::ResetAccepted,
                kat_proto::k8s::K8sMsg::Progress("removing cluster data".into()),
            ],
            true,
        ),
        // The guest drops the connection without reading or replying (for
        // example at its connection limit): nothing started.
        (false, vec![], false),
        // Queued only, then the connection drops: nothing started.
        (true, vec![kat_proto::k8s::K8sMsg::ResetQueued], false),
        // Started, then a clean guest error: data known to be intact.
        (
            true,
            vec![
                kat_proto::k8s::K8sMsg::ResetQueued,
                kat_proto::k8s::K8sMsg::ResetAccepted,
                kat_proto::k8s::K8sMsg::Error("unmount busy".into()),
            ],
            false,
        ),
    ];
    for (do_handshake, frames, expect_disabled) in cases {
        let no_reply = frames.is_empty();
        Config {
            kubernetes: true,
            ..Config::default()
        }
        .save(&home)
        .unwrap();
        {
            let mut g = d.lock();
            g.state = VmState::Running;
            d.k8s.lock().unwrap().state = "running".into();
        }
        let l = listener.try_clone().unwrap();
        let guest = thread::spawn(move || {
            let (mut conn, _) = l.accept().unwrap();
            if !do_handshake {
                drop(conn);
                return;
            }
            accept_k8s_hello(&mut conn);
            let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
            assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: false });
            for f in &frames {
                kat_proto::k8s::write(&mut conn, f).unwrap();
            }
        });
        let err = d.k8s_reset(false, &mut |_| {}).unwrap_err();
        guest.join().unwrap();
        assert_eq!(
            !Config::load(&home).unwrap().kubernetes,
            expect_disabled,
            "{}",
            err.message
        );
        assert_eq!(
            err.message
                .contains("may have deleted Kubernetes cluster data"),
            expect_disabled,
            "{}",
            err.message
        );
        if no_reply {
            assert_eq!(
                d.k8s.lock().unwrap().state,
                "running",
                "host state must be kept when the guest never answered"
            );
        }
    }
}

#[test]
fn k8s_reset_images_handles_post_ack_and_partial_image_cleanup_failures() {
    let root = temp("k8s-part");
    let home = root.join("h");
    let user_home = root.join("u");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&user_home).unwrap();
    let d = Daemon::new_for_test(home.clone(), user_home, "katamaran-test-partial");
    let kc = crate::k8s::kubeconfig_path(&home);
    fs::create_dir_all(kc.parent().unwrap()).unwrap();
    let sock = crate::k8s::socket_path(&home);
    let listener = UnixListener::bind(&sock).unwrap();

    // 1. Failure after ResetAccepted but before ResetDataCleared: host state is torn down,
    //    but kubernetes auto-start is NOT disabled because data deletion wasn't confirmed.
    Config {
        kubernetes: true,
        ..Config::default()
    }
    .save(&home)
    .unwrap();
    fs::write(&kc, "kc-1").unwrap();
    {
        let mut g = d.lock();
        g.state = VmState::Running;
        let mut k = d.k8s.lock().unwrap();
        k.state = "running".into();
        k.kubeconfig = Some(kc.clone());
    }
    let listener_clone = listener.try_clone().unwrap();
    let guest1 = thread::spawn(move || {
        let (mut conn, _) = listener_clone.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: true });
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetAccepted).unwrap();
        kat_proto::k8s::write(
            &mut conn,
            &kat_proto::k8s::K8sMsg::Error("unmount busy".into()),
        )
        .unwrap();
    });
    let err = d.k8s_reset(true, &mut |_| {}).unwrap_err();
    guest1.join().unwrap();
    assert!(err.message.contains("unmount busy"), "got: {}", err.message);
    assert_eq!(d.k8s.lock().unwrap().state, "stopped");
    assert!(!kc.exists());
    assert!(
        Config::load(&home).unwrap().kubernetes,
        "data deletion was not confirmed, so kubernetes config should remain enabled"
    );

    // 2. Partial success: ResetAccepted + ResetDataCleared, then image purge fails.
    //    Host state is torn down, kubernetes=false IS persisted, and the error reports both.
    fs::write(&kc, "kc-2").unwrap();
    {
        let mut k = d.k8s.lock().unwrap();
        k.state = "running".into();
        k.kubeconfig = Some(kc.clone());
    }
    let guest2 = thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: true });
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetAccepted).unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetDataCleared).unwrap();
        kat_proto::k8s::write(
            &mut conn,
            &kat_proto::k8s::K8sMsg::Error("ctr images rm (k8s.io) failed: busy".into()),
        )
        .unwrap();
    });
    let err = d.k8s_reset(true, &mut |_| {}).unwrap_err();
    guest2.join().unwrap();
    assert!(
        err.message.contains("cluster data was deleted"),
        "expected partial-outcome message, got: {}",
        err.message
    );
    assert!(
        err.message.contains("ctr images rm (k8s.io) failed: busy"),
        "expected image error detail, got: {}",
        err.message
    );
    assert_eq!(d.k8s.lock().unwrap().state, "stopped");
    assert!(!kc.exists());
    assert!(
        !Config::load(&home).unwrap().kubernetes,
        "kubernetes auto-start must be disabled after confirmed cluster data deletion"
    );

    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn k8s_start_refuses_silent_noop_when_settings_changed_while_running() {
    let home = temp("k8s-run");
    fs::create_dir_all(home.join("run")).unwrap();
    let d = Daemon::new(home.clone());

    let host = Host {
        cpus: 255,
        memory_mib: 32768,
    };
    let mut cfg = Config::default();
    cfg.set("k8s_disable", "traefik", &host).unwrap();
    cfg.set("k8s_args", "--debug", &host).unwrap();
    cfg.save(&home).unwrap();
    let yaml_path = crate::k8s::k3s_config_path(&home);
    fs::write(&yaml_path, "# initial\ndisable:\n  - metrics-server\n").unwrap();

    let initial = crate::k8s::prepare_start(&home).unwrap();
    let proxy = crate::k8s::ApiProxy::start(&home).unwrap();
    {
        let mut g = d.lock();
        g.generation = 1;
        g.state = VmState::Running;
        let mut run = Run::new(cfg.clone(), None, u64::from(cfg.disk_gib()) << 30);
        run.docker = DockerState::Ready;
        g.run = Some(run);
        let mut k = d.k8s.lock().unwrap();
        k.state = "running".into();
        k.api_proxy = Some(proxy);
        k.started_settings = Some(initial.settings);
    }

    let mut noop = |_: &str| {};
    // 1. Identical settings succeed as a no-op.
    let st = d.k8s_start_inner(false, false, false, &mut noop).unwrap();
    assert_eq!(st.state, "running");

    // 2. Comment/formatting-only YAML edit still matches normalized JSON.
    fs::write(&yaml_path, "# edited comment\ndisable: [metrics-server]\n").unwrap();
    let st = d.k8s_start_inner(false, false, false, &mut noop).unwrap();
    assert_eq!(st.state, "running");

    // 3. Changing k8s_disable is refused instead of silently returning Ok,
    //    and leaves the running cluster intact.
    let mut changed_disable = cfg.clone();
    changed_disable
        .set("k8s_disable", "traefik,servicelb", &host)
        .unwrap();
    changed_disable.save(&home).unwrap();
    let err = d
        .k8s_start_inner(false, false, false, &mut noop)
        .unwrap_err();
    assert!(err.message.contains("kat k8s stop"), "got: {}", err.message);
    assert_eq!(d.k8s.lock().unwrap().state, "running");
    cfg.save(&home).unwrap();

    // 4. Changing k8s_args is refused.
    let mut changed_args = cfg.clone();
    changed_args
        .set("k8s_args", "--debug --kubelet-arg=max-pods=200", &host)
        .unwrap();
    changed_args.save(&home).unwrap();
    let err = d
        .k8s_start_inner(false, false, false, &mut noop)
        .unwrap_err();
    assert!(err.message.contains("kat k8s stop"), "got: {}", err.message);
    cfg.save(&home).unwrap();

    // 5. Changing k8s_version is refused.
    let mut changed_ver = cfg.clone();
    changed_ver
        .set("k8s_version", "v1.32.5+k3s1", &host)
        .unwrap();
    changed_ver.save(&home).unwrap();
    let err = d
        .k8s_start_inner(false, false, false, &mut noop)
        .unwrap_err();
    assert!(err.message.contains("kat k8s stop"), "got: {}", err.message);
    cfg.save(&home).unwrap();

    // 6. Changing k3s-config.yaml content is refused.
    fs::write(&yaml_path, "disable: [servicelb]\n").unwrap();
    let err = d
        .k8s_start_inner(false, false, false, &mut noop)
        .unwrap_err();
    assert!(err.message.contains("kat k8s stop"), "got: {}", err.message);

    // 7. Removing k3s-config.yaml is refused.
    fs::remove_file(&yaml_path).unwrap();
    let err = d
        .k8s_start_inner(false, false, false, &mut noop)
        .unwrap_err();
    assert!(err.message.contains("kat k8s stop"), "got: {}", err.message);

    // 8. Invalid k3s-config.yaml returns the validation error and keeps state running.
    fs::write(&yaml_path, "bind-address: 0.0.0.0\n").unwrap();
    let err = d
        .k8s_start_inner(false, false, false, &mut noop)
        .unwrap_err();
    assert!(err.message.contains("bind-address"), "got: {}", err.message);
    assert_eq!(d.k8s.lock().unwrap().state, "running");

    // Clean up ApiProxy before removing temp dir.
    d.k8s.lock().unwrap().api_proxy = None;
    fs::remove_dir_all(&home).unwrap();
}
