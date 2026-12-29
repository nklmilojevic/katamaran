use super::*;

#[test]
fn stopped_daemon_answers_without_a_vm() {
    let home = temp("api");
    let d = Daemon::new(home.clone());
    let s = d.status();
    assert_eq!(s.state, VmState::Stopped);
    assert_eq!(s.docker.state, DockerState::Stopped);
    assert!(s.vm.is_none());
    d.handle(&Call::Stop { wait: true }).unwrap();
    let mut values = std::collections::BTreeMap::new();
    values.insert("cpus".to_string(), "1".to_string());
    let v = d.handle(&Call::ConfigSet(values)).unwrap();
    assert_eq!(v["config"]["cpus"], 1);
    assert_eq!(v["restart_required"], false);
    assert_eq!(Config::load(&home).unwrap().cpus, 1);
    let mut bad = std::collections::BTreeMap::new();
    bad.insert("cpus".to_string(), "0".to_string());
    assert_eq!(
        d.handle(&Call::ConfigSet(bad)).unwrap_err().code,
        api::INVALID_PARAMS
    );
    let mut disk = std::collections::BTreeMap::new();
    disk.insert("disk".to_string(), "500G".to_string());
    let v = d.handle(&Call::ConfigSet(disk)).unwrap();
    assert_eq!(v["disk_gib"], 500);
    assert_eq!(v["disk_target_gib"], 500);
    assert!(v["config"].get("disk_gib").is_none());
    assert_eq!(Config::load(&home).unwrap().disk_gib, Some(500));
    fs::create_dir_all(home.join("data")).unwrap();
    fs::File::create(home.join("data/data.img"))
        .unwrap()
        .set_len(200u64 << 30)
        .unwrap();
    let mut shrink = std::collections::BTreeMap::new();
    shrink.insert("disk".to_string(), "100G".to_string());
    let err = d.handle(&Call::ConfigSet(shrink)).unwrap_err();
    assert_eq!(err.code, api::INVALID_PARAMS);
    assert!(err.message.contains("cannot shrink"), "{}", err.message);
    assert_eq!(
        d.handle(&Call::Version).unwrap()["protocol"],
        json!(PROTOCOL_VERSION)
    );
    assert!(
        d.handle(&Call::Stats).unwrap()["samples"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn tracks_and_clears_port_forward_errors() {
    let home = temp("port-errors");
    let d = Daemon::new(home.clone());
    {
        let mut g = d.lock();
        g.generation = 1;
        g.state = VmState::Running;
        g.run = Some(Run::new(
            Config::default(),
            None,
            u64::from(crate::config::DEFAULT_DISK_GIB) << 30,
        ));
    }
    d.on_event(
        1,
        Event::PortFailed(
            run::PortOrigin::Published,
            PortProto::Tcp,
            80,
            "address already in use".into(),
        ),
    );
    let st = d.status();
    assert!(st.ports.is_empty());
    assert_eq!(
        st.port_errors,
        vec![PortError {
            proto: "tcp".into(),
            port: 80,
            error: "address already in use".into(),
        }]
    );

    let alias = std::net::Ipv4Addr::new(172, 16, 1, 200);
    d.on_event(
        1,
        Event::PortAdd(run::PortOrigin::Published, PortProto::Tcp, 80, vec![alias]),
    );
    let st = d.status();
    assert_eq!(
        st.ports,
        vec![Port {
            proto: "tcp".into(),
            port: 80,
            addresses: vec![alias],
        }]
    );
    assert!(st.port_errors.is_empty());

    d.on_event(
        1,
        Event::PortFailed(
            run::PortOrigin::Published,
            PortProto::Tcp,
            443,
            "address already in use".into(),
        ),
    );
    assert_eq!(d.status().port_errors.len(), 1);
    d.on_event(
        1,
        Event::PortErrorClear(run::PortOrigin::Published, PortProto::Tcp, 443),
    );
    assert!(d.status().port_errors.is_empty());

    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn set_config_reports_k8s_toggled_only_when_enable_state_changes() {
    let home = temp("k8s-toggled");
    let d = Daemon::new(home.clone());
    let kc = crate::k8s::kubeconfig_path(&home);
    fs::create_dir_all(kc.parent().unwrap()).unwrap();
    fs::write(&kc, "fixture-kubeconfig\n").unwrap();
    d.k8s.lock().unwrap().kubeconfig = Some(kc.clone());

    let mut enable = std::collections::BTreeMap::new();
    enable.insert("kubernetes".into(), "on".into());
    let mut cleaned = false;
    let v = d.set_config_with(&enable, |_| cleaned = true).unwrap();
    assert!(v.k8s_toggled);
    assert!(v.config.kubernetes);
    assert!(!cleaned);

    let mut unchanged = std::collections::BTreeMap::new();
    unchanged.insert("kubernetes".into(), "on".into());
    unchanged.insert("k8s_disable".into(), "traefik".into());
    let v = d.set_config_with(&unchanged, |_| cleaned = true).unwrap();
    assert!(!v.k8s_toggled);
    assert_eq!(v.config.k8s_disable, vec!["traefik"]);
    assert!(!cleaned);

    let mut disable = std::collections::BTreeMap::new();
    disable.insert("kubernetes".into(), "off".into());
    let v = d
        .set_config_with(&disable, |h| {
            cleaned = true;
            let _ = fs::remove_file(crate::k8s::kubeconfig_path(h));
        })
        .unwrap();
    assert!(v.k8s_toggled);
    assert!(!v.config.kubernetes);
    assert!(cleaned);
    assert!(!kc.exists());
    assert!(d.k8s.lock().unwrap().kubeconfig.is_none());

    let get = d.handle(&Call::ConfigGet).unwrap();
    assert!(get.get("k8s_toggled").is_none());

    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn set_config_times_out_when_k8s_op_is_held() {
    let home = temp("k8s-op-timeout");
    let d = Daemon::new(home.clone());

    let mut enable = std::collections::BTreeMap::new();
    enable.insert("kubernetes".into(), "on".into());
    d.set_config_with(&enable, |_| {}).unwrap();

    let _held = d.k8s_op.lock().unwrap();
    let mut disable = std::collections::BTreeMap::new();
    disable.insert("kubernetes".into(), "off".into());
    let mut cleaned = false;
    let t0 = Instant::now();
    let err = d
        .set_config_with_k8s_op_timeout(&disable, Duration::from_millis(20), |_| {
            cleaned = true;
        })
        .unwrap_err();
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "set_config blocked for {:?}",
        t0.elapsed()
    );
    assert_eq!(err.code, api::FAILED);
    assert!(
        err.message.contains("timed out"),
        "unexpected error: {}",
        err.message
    );
    assert!(!cleaned);
    drop(_held);

    fs::remove_dir_all(&home).unwrap();
}

fn test_run_args(cfg: &Config, template: &Path) -> RunArgs {
    RunArgs {
        kernel: PathBuf::from("Image"),
        initramfs: PathBuf::from("initramfs.cpio"),
        rootfs: PathBuf::from("rootfs.erofs"),
        data_template: template.to_path_buf(),
        disk_gib: cfg.disk_gib,
        cpus: cfg.cpus,
        memory_mib: cfg.memory_mib,
        cmdline: guest_cmdline(cfg),
        vm_bin: None,
        no_share: true,
        permissions: "caller".into(),
        mount: None,
        no_mount: true,
        no_network: true,
        gvproxy: None,
        mtu: crate::net::DEFAULT_MTU,
        pause_on_sleep: cfg.pause_on_sleep,
        no_auto_forward: true,
        forward_addresses: cfg.forward_addresses.clone(),
        amd64: cfg.amd64,
    }
}

#[test]
fn foreground_grown_disk_reports_attached_size_without_perpetual_pending() {
    let home = temp("attached-disk");
    let data_dir = home.join("data");
    fs::create_dir_all(&data_dir).unwrap();
    let img = data_dir.join("data.img");
    fs::File::create(&img)
        .unwrap()
        .set_len(64u64 << 30)
        .unwrap();
    assert_eq!(
        run::prepare_data_disk(&img, &img, Some(500)).unwrap(),
        500u64 << 30
    );

    let d = Daemon::new(home.clone());
    let (done_tx, done_rx) = mpsc::channel();
    let img_for_vm = img.clone();
    d.start_with(
        |cfg| Ok(test_run_args(cfg, &img)),
        move |daemon, generation, args, rx, disk_lock| {
            thread::spawn(move || {
                let bytes = run::prepare_data_disk(&img_for_vm, &args.data_template, args.disk_gib)
                    .unwrap();
                drop(disk_lock);
                daemon.on_event(generation, Event::DiskPrepared { bytes });
                daemon.on_event(
                    generation,
                    Event::Booted {
                        kernel_release: "6.18".into(),
                        vm_pid: 42,
                        took: Duration::from_millis(50),
                    },
                );
                daemon.on_event(generation, Event::ServiceReady("docker".into()));
                let _ = done_tx.send(());
                let _ = rx.recv();
                daemon.on_exit(generation, Ok(()));
            });
            Ok(())
        },
    )
    .unwrap();
    done_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    let status = d.status();
    let vm = status.vm.as_ref().expect("running VM info");
    assert_eq!(vm.disk_gib, 500);
    assert_eq!(vm.requested_disk_gib, None);
    assert_eq!(status.saved_disk_gib(), crate::config::DEFAULT_DISK_GIB);

    let view = d.config_view().unwrap();
    assert!(!view.restart_required);
    let text = crate::cli::summary(&status);
    assert!(text.contains("500 GiB disk"), "{text}");
    assert!(!text.contains("pending"), "{text}");

    d.stop(true).unwrap();
    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn startup_disk_preparation_blocks_concurrent_shrink_edits() {
    let home = temp("disk-race");
    let data_dir = home.join("data");
    fs::create_dir_all(&data_dir).unwrap();
    let img = data_dir.join("data.img");
    fs::File::create(&img)
        .unwrap()
        .set_len(64u64 << 30)
        .unwrap();

    let cfg = Config {
        disk_gib: Some(500),
        ..Config::default()
    };
    cfg.save(&home).unwrap();

    let d = Daemon::new(home.clone());
    let (paused_tx, paused_rx) = mpsc::channel();
    let (proceed_tx, proceed_rx) = mpsc::channel();
    let (grown_tx, grown_rx) = mpsc::channel();
    let img_for_vm = img.clone();

    d.start_with(
        |cfg| Ok(test_run_args(cfg, &img)),
        move |daemon, generation, args, rx, disk_lock| {
            thread::spawn(move || {
                let _ = paused_tx.send(());
                proceed_rx.recv().unwrap();
                let bytes = run::prepare_data_disk(&img_for_vm, &args.data_template, args.disk_gib)
                    .unwrap();
                drop(disk_lock);
                daemon.on_event(generation, Event::DiskPrepared { bytes });
                let _ = grown_tx.send(());
                let _ = rx.recv();
                daemon.on_exit(generation, Ok(()));
            });
            Ok(())
        },
    )
    .unwrap();
    paused_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    let mut shrink = BTreeMap::new();
    shrink.insert("disk".into(), "200G".into());
    let err = d.handle(&Call::ConfigSet(shrink.clone())).unwrap_err();
    assert_eq!(err.code, api::FAILED);
    assert!(
        err.message.contains("preparing its data disk"),
        "{}",
        err.message
    );
    assert_eq!(Config::load(&home).unwrap().disk_gib, Some(500));

    let mut unrelated = BTreeMap::new();
    unrelated.insert("cpus".into(), "1".into());
    d.handle(&Call::ConfigSet(unrelated)).unwrap();

    proceed_tx.send(()).unwrap();
    grown_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(fs::metadata(&img).unwrap().len(), 500u64 << 30);

    let err = d.handle(&Call::ConfigSet(shrink)).unwrap_err();
    assert_eq!(err.code, api::INVALID_PARAMS);
    assert!(err.message.contains("cannot shrink"), "{}", err.message);

    let mut grow = BTreeMap::new();
    grow.insert("disk".into(), "600G".into());
    let v = d.handle(&Call::ConfigSet(grow)).unwrap();
    assert_eq!(v["disk_gib"], 600);

    d.stop(true).unwrap();
    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn published_removal_preserves_live_automatic_forward_on_same_port() {
    let home = temp("port-handoff");
    let d = Daemon::new(home.clone());
    {
        let mut g = d.lock();
        g.generation = 1;
        g.state = VmState::Running;
        g.run = Some(Run::new(
            Config::default(),
            None,
            u64::from(crate::config::DEFAULT_DISK_GIB) << 30,
        ));
    }

    let alias = std::net::Ipv4Addr::new(172, 16, 1, 200);
    d.on_event(
        1,
        Event::PortAdd(
            run::PortOrigin::Published,
            PortProto::Tcp,
            8080,
            vec![std::net::Ipv4Addr::LOCALHOST, alias],
        ),
    );
    d.on_event(
        1,
        Event::PortFailed(
            run::PortOrigin::Automatic,
            PortProto::Tcp,
            8080,
            "forward descriptor limit reached".into(),
        ),
    );
    let st = d.status();
    assert_eq!(
        st.ports,
        vec![Port {
            proto: "tcp".into(),
            port: 8080,
            addresses: vec![std::net::Ipv4Addr::LOCALHOST, alias],
        }]
    );
    assert!(
        st.port_errors.is_empty(),
        "live published port must suppress transient automatic error"
    );

    d.on_event(
        1,
        Event::PortAdd(
            run::PortOrigin::Automatic,
            PortProto::Tcp,
            8080,
            vec![alias],
        ),
    );
    assert_eq!(
        d.status().ports,
        vec![Port {
            proto: "tcp".into(),
            port: 8080,
            addresses: vec![std::net::Ipv4Addr::LOCALHOST, alias],
        }]
    );

    d.on_event(
        1,
        Event::PortRemove(run::PortOrigin::Published, PortProto::Tcp, 8080),
    );
    let st = d.status();
    assert_eq!(
        st.ports,
        vec![Port {
            proto: "tcp".into(),
            port: 8080,
            addresses: vec![alias],
        }]
    );
    assert!(st.port_errors.is_empty());

    d.on_event(
        1,
        Event::PortRemove(run::PortOrigin::Automatic, PortProto::Tcp, 8080),
    );
    assert!(d.status().ports.is_empty());

    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn guest_data_disk_resize_failure_exposes_status_error_without_failing_docker() {
    let home = temp("disk-resize-err");
    let cfg = Config {
        disk_gib: Some(500),
        ..Config::default()
    };
    cfg.save(&home).unwrap();
    let d = Daemon::new(home.clone());
    {
        let mut g = d.lock();
        g.generation = 1;
        g.state = VmState::Starting;
        g.run = Some(Run::new(cfg, None, 500u64 << 30));
    }

    assert!(!d.config_view().unwrap().restart_required);

    d.on_event(
        1,
        Event::ServiceFailed("data-disk".into(), "read-only filesystem".into()),
    );
    d.on_event(1, Event::ServiceReady("docker".into()));

    let st = d.status();
    assert_eq!(st.state, VmState::Running);
    assert_eq!(st.docker.state, DockerState::Ready);
    assert_eq!(st.error.as_deref(), Some("data-disk: read-only filesystem"));
    assert!(st.vm.as_ref().unwrap().disk_resize_failed);
    assert!(d.config_view().unwrap().restart_required);
    let text = crate::cli::summary(&st);
    assert!(text.contains("data-disk: read-only filesystem"), "{text}");
    assert!(text.contains("docker     ready"), "{text}");
    assert!(
        text.contains("500 GiB disk (filesystem resize failed)"),
        "{text}"
    );
    assert!(
        text.contains("pending") && text.contains("500 GiB disk after a restart"),
        "{text}"
    );

    d.on_event(
        1,
        Event::Restarting {
            why: "retry".into(),
            delay: Duration::from_millis(10),
        },
    );
    d.on_event(1, Event::ServiceReady("docker".into()));
    let after = d.status();
    assert!(!after.vm.as_ref().unwrap().disk_resize_failed);
    assert!(!d.config_view().unwrap().restart_required);
    let after_text = crate::cli::summary(&after);
    assert!(
        !after_text.contains("filesystem resize failed"),
        "{after_text}"
    );
    assert!(!after_text.contains("pending"), "{after_text}");

    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn daemon_preserves_untouched_small_image_and_honors_explicit_64g_growth() {
    let home = temp("small-foreground-disk");
    let data_dir = home.join("data");
    fs::create_dir_all(&data_dir).unwrap();
    let img = data_dir.join("data.img");
    let small_bytes = 8u64 << 30;
    fs::File::create(&img)
        .unwrap()
        .set_len(small_bytes)
        .unwrap();

    let d = Daemon::new(home.clone());
    let start_sim = |expected_target: Option<u32>| {
        let (done_tx, done_rx) = mpsc::channel();
        let img_for_vm = img.clone();
        d.start_with(
            |cfg| Ok(test_run_args(cfg, &img)),
            move |daemon, generation, args, rx, disk_lock| {
                assert_eq!(args.disk_gib, expected_target);
                thread::spawn(move || {
                    let bytes =
                        run::prepare_data_disk(&img_for_vm, &args.data_template, args.disk_gib)
                            .unwrap();
                    drop(disk_lock);
                    daemon.on_event(generation, Event::DiskPrepared { bytes });
                    daemon.on_event(generation, Event::ServiceReady("docker".into()));
                    let _ = done_tx.send(());
                    let _ = rx.recv();
                    daemon.on_exit(generation, Ok(()));
                });
                Ok(())
            },
        )
        .unwrap();
        done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    };

    start_sim(None);
    assert_eq!(fs::metadata(&img).unwrap().len(), small_bytes);
    let status = d.status();
    let vm = status.vm.as_ref().expect("running VM info");
    assert_eq!(vm.disk_gib, 8);
    assert_eq!(status.disk_target_gib, None);
    assert!(!d.config_view().unwrap().restart_required);
    let text = crate::cli::summary(&status);
    assert!(text.contains("8 GiB disk"), "{text}");
    assert!(!text.contains("pending"), "{text}");

    let mut grow_64 = BTreeMap::new();
    grow_64.insert("disk".into(), "64G".into());
    let v = d.handle(&Call::ConfigSet(grow_64)).unwrap();
    assert_eq!(v["disk_gib"], 64);
    assert_eq!(v["disk_target_gib"], 64);
    assert_eq!(v["restart_required"], true);
    assert_eq!(Config::load(&home).unwrap().disk_gib, Some(64));

    let pending_status = d.status();
    let pending_text = crate::cli::summary(&pending_status);
    assert!(
        pending_text.contains("pending") && pending_text.contains("64 GiB disk after a restart"),
        "{pending_text}"
    );

    d.stop(true).unwrap();
    start_sim(Some(64));
    assert_eq!(fs::metadata(&img).unwrap().len(), 64u64 << 30);
    let after_status = d.status();
    assert_eq!(after_status.vm.as_ref().unwrap().disk_gib, 64);
    assert!(!d.config_view().unwrap().restart_required);
    let after_text = crate::cli::summary(&after_status);
    assert!(after_text.contains("64 GiB disk"), "{after_text}");
    assert!(!after_text.contains("pending"), "{after_text}");

    d.stop(true).unwrap();
    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn fractional_63_5_gib_image_flags_restart_when_raised_to_64_gib() {
    let home = temp("fractional-disk");
    let data_dir = home.join("data");
    fs::create_dir_all(&data_dir).unwrap();
    let img = data_dir.join("data.img");
    let bytes_63_5 = (63u64 << 30) + (512u64 << 20);
    fs::File::create(&img).unwrap().set_len(bytes_63_5).unwrap();

    let d = Daemon::new(home.clone());
    let start_sim = |expected_target: Option<u32>| {
        let (done_tx, done_rx) = mpsc::channel();
        let img_for_vm = img.clone();
        d.start_with(
            |cfg| Ok(test_run_args(cfg, &img)),
            move |daemon, generation, args, rx, disk_lock| {
                assert_eq!(args.disk_gib, expected_target);
                thread::spawn(move || {
                    let bytes =
                        run::prepare_data_disk(&img_for_vm, &args.data_template, args.disk_gib)
                            .unwrap();
                    drop(disk_lock);
                    daemon.on_event(generation, Event::DiskPrepared { bytes });
                    daemon.on_event(generation, Event::ServiceReady("docker".into()));
                    let _ = done_tx.send(());
                    let _ = rx.recv();
                    daemon.on_exit(generation, Ok(()));
                });
                Ok(())
            },
        )
        .unwrap();
        done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    };

    start_sim(None);
    assert_eq!(d.status().vm.as_ref().unwrap().disk_bytes, Some(bytes_63_5));
    assert!(!d.config_view().unwrap().restart_required);
    let initial_text = crate::cli::summary(&d.status());
    assert!(initial_text.contains("63.5 GiB disk"), "{initial_text}");
    assert!(!initial_text.contains("pending"), "{initial_text}");

    let mut grow_64 = BTreeMap::new();
    grow_64.insert("disk".into(), "64G".into());
    let v = d.handle(&Call::ConfigSet(grow_64)).unwrap();
    assert_eq!(v["restart_required"], true);
    let pending_text = crate::cli::summary(&d.status());
    assert!(
        pending_text.contains("pending") && pending_text.contains("64 GiB disk after a restart"),
        "{pending_text}"
    );

    d.stop(true).unwrap();
    start_sim(Some(64));
    assert_eq!(fs::metadata(&img).unwrap().len(), 64u64 << 30);
    assert!(!d.config_view().unwrap().restart_required);
    assert!(!crate::cli::summary(&d.status()).contains("pending"));

    d.stop(true).unwrap();
    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn padded_image_equal_target_flags_filesystem_only_restart_and_clears_after_restart() {
    let home = temp("padded-equal-target");
    let data_dir = home.join("data");
    fs::create_dir_all(&data_dir).unwrap();
    let img = data_dir.join("data.img");
    let bytes_100 = 100u64 << 30;
    fs::File::create(&img).unwrap().set_len(bytes_100).unwrap();

    let d = Daemon::new(home.clone());
    let start_sim = |expected_target: Option<u32>| {
        let (done_tx, done_rx) = mpsc::channel();
        let img_for_vm = img.clone();
        d.start_with(
            |cfg| Ok(test_run_args(cfg, &img)),
            move |daemon, generation, args, rx, disk_lock| {
                assert_eq!(args.disk_gib, expected_target);
                thread::spawn(move || {
                    let bytes =
                        run::prepare_data_disk(&img_for_vm, &args.data_template, args.disk_gib)
                            .unwrap();
                    drop(disk_lock);
                    daemon.on_event(generation, Event::DiskPrepared { bytes });
                    daemon.on_event(generation, Event::ServiceReady("docker".into()));
                    let _ = done_tx.send(());
                    let _ = rx.recv();
                    daemon.on_exit(generation, Ok(()));
                });
                Ok(())
            },
        )
        .unwrap();
        done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    };

    start_sim(None);
    let initial = d.status();
    assert_eq!(initial.vm.as_ref().unwrap().disk_gib, 100);
    assert_eq!(initial.vm.as_ref().unwrap().requested_disk_gib, None);
    assert!(!d.config_view().unwrap().restart_required);
    assert!(!crate::cli::summary(&initial).contains("pending"));

    let mut set_100 = BTreeMap::new();
    set_100.insert("disk".into(), "100G".into());
    let v = d.handle(&Call::ConfigSet(set_100)).unwrap();
    assert_eq!(v["restart_required"], true);
    let pending_text = crate::cli::summary(&d.status());
    assert!(
        pending_text.contains("pending") && pending_text.contains("100 GiB disk after a restart"),
        "{pending_text}"
    );

    d.stop(true).unwrap();
    start_sim(Some(100));
    let after = d.status();
    assert_eq!(after.vm.as_ref().unwrap().requested_disk_gib, Some(100));
    assert!(!d.config_view().unwrap().restart_required);
    assert!(!crate::cli::summary(&after).contains("pending"));

    Config {
        disk_gib: Some(64),
        ..Config::default()
    }
    .save(&home)
    .unwrap();
    assert!(!d.config_view().unwrap().restart_required);
    assert!(!crate::cli::summary(&d.status()).contains("pending"));

    Config::default().save(&home).unwrap();
    assert!(!d.config_view().unwrap().restart_required);
    assert!(!crate::cli::summary(&d.status()).contains("pending"));

    d.stop(true).unwrap();
    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn boot_time_will_sleep_does_not_freeze_freshly_started_vm() {
    let home = temp("boot-will-sleep");
    let data_dir = home.join("data");
    fs::create_dir_all(&data_dir).unwrap();
    let img = data_dir.join("data.img");
    fs::File::create(&img)
        .unwrap()
        .set_len(64u64 << 30)
        .unwrap();

    let d = Daemon::new(home.clone());
    let (tx_chan, rx_chan) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();

    d.start_with(
        |cfg| Ok(test_run_args(cfg, &img)),
        move |daemon, generation, _args, rx, disk_lock| {
            tx_chan.send((daemon, generation, rx, disk_lock)).unwrap();
            Ok(())
        },
    )
    .unwrap();

    let (daemon, generation, rx, disk_lock) = rx_chan.recv().unwrap();

    let t = Instant::now();
    d.power(PowerEvent::WillSleep);
    assert!(
        t.elapsed() < Duration::from_secs(1),
        "pre-boot WillSleep blocked for {:?}",
        t.elapsed()
    );
    assert!(
        rx.try_recv().is_err(),
        "pre-boot WillSleep must not be queued"
    );

    drop(disk_lock);
    daemon.on_event(
        generation,
        Event::Booted {
            kernel_release: "6.18".into(),
            vm_pid: 4242,
            took: Duration::from_millis(10),
        },
    );
    daemon.on_event(generation, Event::ServiceReady("docker".into()));
    assert!(rx.try_recv().is_err());

    let d_live = d.clone();
    let live_power = thread::spawn(move || d_live.power(PowerEvent::WillSleep));
    match rx.recv_timeout(Duration::from_secs(5)).unwrap() {
        Control::Power(notice) => {
            assert_eq!(notice.event, PowerEvent::WillSleep);
            notice.acknowledge();
        }
        other => panic!("expected Control::Power, got {other:?}"),
    }
    live_power.join().unwrap();

    d.stop(false).unwrap();
    assert!(matches!(
        rx.recv_timeout(Duration::from_secs(5)).unwrap(),
        Control::Shutdown
    ));
    let t_stop = Instant::now();
    d.power(PowerEvent::WillSleep);
    assert!(
        t_stop.elapsed() < Duration::from_secs(1),
        "stopping WillSleep blocked for {:?}",
        t_stop.elapsed()
    );
    assert!(rx.try_recv().is_err());

    daemon.on_exit(generation, Ok(()));
    let _ = done_tx.send(());
    done_rx.recv().unwrap();
    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn pause_and_resume_are_serialized_while_stop_unblocks_in_flight_reclaim() {
    let home = temp("pause-serialize");
    let img = home.join("guest-img");
    fs::create_dir_all(&img).unwrap();
    let d = Daemon::new(home.clone());
    let (tx_chan, rx_chan) = mpsc::channel();

    d.start_with(
        |cfg| Ok(test_run_args(cfg, &img)),
        move |daemon, generation, _args, rx, disk_lock| {
            tx_chan.send((daemon, generation, rx, disk_lock)).unwrap();
            Ok(())
        },
    )
    .unwrap();
    let (daemon, generation, rx, disk_lock) = rx_chan.recv().unwrap();
    drop(disk_lock);
    daemon.on_event(generation, Event::ServiceReady("docker".into()));

    let d_a = d.clone();
    let a = thread::spawn(move || d_a.pause());
    let reclaim_tx = match rx.recv_timeout(Duration::from_secs(2)).unwrap() {
        Control::Reclaim(tx) => tx,
        other => panic!("expected Control::Reclaim from A, got {other:?}"),
    };

    let d_b = d.clone();
    let b = thread::spawn(move || d_b.pause());
    let d_c = d.clone();
    let c = thread::spawn(move || d_c.resume());

    assert!(
        rx.recv_timeout(Duration::from_millis(80)).is_err(),
        "concurrent pause/resume bypassed pause_op serialization"
    );

    reclaim_tx.send(Ok(128 << 20)).unwrap();
    match rx.recv_timeout(Duration::from_secs(2)).unwrap() {
        Control::Pause(tx) => tx.send(Ok(())).unwrap(),
        other => panic!("expected Control::Pause from A, got {other:?}"),
    }
    let a_res = a.join().unwrap().unwrap();
    assert_eq!(a_res.reclaimed_bytes, Some(128 << 20));

    let responder = thread::spawn(move || {
        while let Ok(ctrl) = rx.recv_timeout(Duration::from_millis(200)) {
            match ctrl {
                Control::Reclaim(tx) => {
                    let _ = tx.send(Ok(0));
                }
                Control::Pause(tx) => {
                    let _ = tx.send(Ok(()));
                }
                Control::Resume(tx) => {
                    let _ = tx.send(Ok(()));
                }
                Control::Shutdown => break,
                _ => {}
            }
        }
    });
    assert!(b.join().unwrap().is_ok());
    assert!(c.join().unwrap().is_ok());
    responder.join().unwrap();

    daemon.on_exit(generation, Ok(()));
    let (tx_chan2, rx_chan2) = mpsc::channel();
    d.start_with(
        |cfg| Ok(test_run_args(cfg, &img)),
        move |daemon, generation, _args, rx, disk_lock| {
            tx_chan2.send((daemon, generation, rx, disk_lock)).unwrap();
            Ok(())
        },
    )
    .unwrap();
    let (daemon2, gen2, rx2, disk_lock2) = rx_chan2.recv().unwrap();
    drop(disk_lock2);
    daemon2.on_event(gen2, Event::ServiceReady("docker".into()));

    let d_in_flight = d.clone();
    let in_flight = thread::spawn(move || {
        d_in_flight.pause_with_timeouts(Duration::from_secs(5), Duration::from_secs(1))
    });
    let _held_reclaim = match rx2.recv_timeout(Duration::from_secs(2)).unwrap() {
        Control::Reclaim(tx) => tx,
        other => panic!("expected Control::Reclaim, got {other:?}"),
    };

    let stop_t = Instant::now();
    d.stop(false).unwrap();
    assert!(
        stop_t.elapsed() < Duration::from_secs(1),
        "stop blocked on pause_op: {:?}",
        stop_t.elapsed()
    );
    assert!(matches!(
        rx2.recv_timeout(Duration::from_secs(2)).unwrap(),
        Control::Shutdown
    ));
    drop(_held_reclaim);
    drop(rx2);
    let _ = in_flight.join().unwrap();
    daemon2.on_exit(gen2, Ok(()));
    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn sysctls_config_rpc_triggers_restart_flows_to_cmdline_and_surfaces_guest_errors() {
    let home = temp("sysctls-rpc");
    let img = home.join("data/data.img");
    fs::create_dir_all(img.parent().unwrap()).unwrap();
    fs::write(&img, b"").unwrap();
    let d = Daemon::new(home.clone());

    let start_capturing_cmdline = || {
        let (tx, rx) = mpsc::channel();
        let img = img.clone();
        d.start_with(
            |cfg| Ok(test_run_args(cfg, &img)),
            move |daemon, generation, args, ctrl_rx, disk_lock| {
                let cmdline = args.cmdline.clone();
                thread::spawn(move || {
                    drop(disk_lock);
                    daemon.on_event(generation, Event::ServiceReady("docker".into()));
                    let _ = tx.send((generation, cmdline));
                    let _ = ctrl_rx.recv();
                    daemon.on_exit(generation, Ok(()));
                });
                Ok(())
            },
        )
        .unwrap();
        rx.recv_timeout(Duration::from_secs(5)).unwrap()
    };

    let (_gen1, cmdline1) = start_capturing_cmdline();
    assert!(!cmdline1.contains("kat.sysctl="), "{cmdline1}");
    assert!(!d.config_view().unwrap().restart_required);

    let mut vals = BTreeMap::new();
    vals.insert(
        "sysctls".into(),
        "fs.inotify.max_user_instances=16384,net.ipv4.ip_local_port_range=1024 65535".into(),
    );
    let view_val = d.handle(&Call::ConfigSet(vals)).unwrap();
    assert_eq!(view_val["restart_required"], true);
    assert_eq!(
        view_val["sysctls"]["fs.inotify.max_user_instances"],
        "16384"
    );
    assert_eq!(
        view_val["sysctls"]["net.ipv4.ip_local_port_range"],
        "1024 65535"
    );
    assert!(view_val["config"].get("sysctls").is_none());

    let status_val = serde_json::to_value(d.status()).unwrap();
    assert_eq!(
        status_val["sysctls"]["fs.inotify.max_user_instances"],
        "16384"
    );
    assert!(status_val["config"].get("sysctls").is_none());

    d.stop(true).unwrap();
    let (gen2, cmdline2) = start_capturing_cmdline();
    assert!(
        cmdline2.contains("kat.sysctl=fs.inotify.max_user_instances=16384"),
        "{cmdline2}"
    );
    assert!(
        cmdline2.contains("kat.sysctl=net.ipv4.ip_local_port_range=1024%2065535"),
        "{cmdline2}"
    );
    assert!(!d.config_view().unwrap().restart_required);

    d.on_event(
        gen2,
        Event::ServiceFailed(
            "sysctl".into(),
            "vm.bogus: No such file or directory".into(),
        ),
    );
    let st = d.status();
    assert_eq!(st.state, VmState::Running);
    assert_eq!(st.docker.state, DockerState::Ready);
    assert_eq!(
        st.error.as_deref(),
        Some("sysctl: vm.bogus: No such file or directory")
    );

    d.stop(true).unwrap();
    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn ksm_config_rpc_triggers_restart_flows_to_cmdline_and_surfaces_guest_errors() {
    let home = temp("ksm-rpc");
    let img = home.join("data/data.img");
    fs::create_dir_all(img.parent().unwrap()).unwrap();
    fs::write(&img, b"").unwrap();
    let d = Daemon::new(home.clone());

    let start_capturing_cmdline = || {
        let (tx, rx) = mpsc::channel();
        let img = img.clone();
        d.start_with(
            |cfg| Ok(test_run_args(cfg, &img)),
            move |daemon, generation, args, ctrl_rx, disk_lock| {
                let cmdline = args.cmdline.clone();
                thread::spawn(move || {
                    drop(disk_lock);
                    daemon.on_event(generation, Event::ServiceReady("docker".into()));
                    let _ = tx.send((generation, cmdline));
                    let _ = ctrl_rx.recv();
                    daemon.on_exit(generation, Ok(()));
                });
                Ok(())
            },
        )
        .unwrap();
        rx.recv_timeout(Duration::from_secs(5)).unwrap()
    };

    let (_gen1, cmdline1) = start_capturing_cmdline();
    assert!(!cmdline1.contains("kat.ksm="), "{cmdline1}");
    assert!(!d.config_view().unwrap().restart_required);

    let mut vals = BTreeMap::new();
    vals.insert("ksm".into(), "true".into());
    let view_val = d.handle(&Call::ConfigSet(vals)).unwrap();
    assert_eq!(view_val["restart_required"], true);
    assert_eq!(view_val["ksm"], true);
    assert!(view_val["config"].get("ksm").is_none());

    let status_val = serde_json::to_value(d.status()).unwrap();
    assert_eq!(status_val["ksm"], true);
    assert!(status_val["config"].get("ksm").is_none());

    d.stop(true).unwrap();
    let (gen2, cmdline2) = start_capturing_cmdline();
    assert!(
        cmdline2.split_whitespace().any(|t| t == "kat.ksm=1"),
        "{cmdline2}"
    );
    assert!(!d.config_view().unwrap().restart_required);

    d.on_event(
        gen2,
        Event::ServiceFailed(
            "ksm".into(),
            "/sys/kernel/mm/ksm/run missing (CONFIG_KSM not enabled in guest kernel)".into(),
        ),
    );
    let st = d.status();
    assert_eq!(st.state, VmState::Running);
    assert_eq!(st.docker.state, DockerState::Ready);
    assert_eq!(
        st.error.as_deref(),
        Some("ksm: /sys/kernel/mm/ksm/run missing (CONFIG_KSM not enabled in guest kernel)")
    );

    d.stop(true).unwrap();
    fs::remove_dir_all(&home).unwrap();
}

#[test]
fn start_with_hands_off_held_disk_lock() {
    let home = temp("disk-lock-handoff");
    let img = home.join("data/data.img");
    fs::create_dir_all(img.parent().unwrap()).unwrap();
    fs::write(&img, b"").unwrap();
    let d = Daemon::new(home.clone());
    let (tx, rx) = mpsc::channel();
    d.start_with(
        |cfg| Ok(test_run_args(cfg, &img)),
        move |daemon, generation, _args, ctrl_rx, disk_lock| {
            tx.send((daemon, generation, ctrl_rx, disk_lock)).unwrap();
            Ok(())
        },
    )
    .unwrap();
    let (daemon, generation, _ctrl_rx, disk_lock) = rx.recv().unwrap();
    assert!(
        crate::config::try_lock_disk(&home).unwrap().is_none(),
        "handed-off disk lock should still be held"
    );
    drop(disk_lock);
    assert!(
        crate::config::try_lock_disk(&home).unwrap().is_some(),
        "disk lock should be released once dropped"
    );
    daemon.on_exit(generation, Ok(()));
    fs::remove_dir_all(&home).unwrap();
}
