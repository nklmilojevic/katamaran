use super::*;

#[test]
fn serve_streams_progress_for_k8s_reset_images() {
    let root = temp("k8s-srv");
    let home = root.join("h");
    let user_home = root.join("u");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&user_home).unwrap();
    let d = Daemon::new_for_test(home.clone(), user_home, "katamaran-test-serve");
    let sock = crate::k8s::socket_path(&home);
    fs::create_dir_all(sock.parent().unwrap()).unwrap();
    let guest_listener = UnixListener::bind(&sock).unwrap();
    {
        let mut g = d.lock();
        g.state = VmState::Running;
    }
    let guest = thread::spawn(move || {
        let (mut conn, _) = guest_listener.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: true });
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetAccepted).unwrap();
        kat_proto::k8s::write(
            &mut conn,
            &kat_proto::k8s::K8sMsg::Progress("removing cluster data".into()),
        )
        .unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetDataCleared).unwrap();
        kat_proto::k8s::write(
            &mut conn,
            &kat_proto::k8s::K8sMsg::Progress("waiting for containerd garbage collection".into()),
        )
        .unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::Done).unwrap();
    });

    let (client_sock, server_sock) = UnixStream::pair().unwrap();
    let daemon_srv = d.clone();
    let srv = thread::spawn(move || daemon_srv.serve(server_sock));

    let mut writer = client_sock.try_clone().unwrap();
    let mut line = serde_json::to_vec(&Request::new(
        1,
        &Call::K8sReset {
            images: true,
            progress: true,
        },
    ))
    .unwrap();
    line.push(b'\n');
    writer.write_all(&line).unwrap();
    writer.shutdown(std::net::Shutdown::Write).unwrap();
    drop(writer);

    let mut reader = BufReader::new(client_sock);
    let mut notifications = Vec::new();
    let mut final_resp = None;
    let mut raw = String::new();
    while reader.read_line(&mut raw).unwrap() > 0 {
        let v: Value = serde_json::from_str(&raw).unwrap();
        if v.get("id").is_none() {
            assert_eq!(v["method"], "k8s.progress");
            notifications.push(v["params"]["message"].as_str().unwrap().to_string());
        } else {
            final_resp = Some(v);
        }
        raw.clear();
    }
    srv.join().unwrap();
    guest.join().unwrap();

    assert!(
        notifications
            .iter()
            .any(|m| m == "waiting for containerd garbage collection"),
        "got notifications: {notifications:?}"
    );
    let resp = final_resp.expect("expected terminal response");
    assert_eq!(resp["id"], 1);
    assert!(resp.get("error").is_none());

    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn serve_streams_progress_for_plain_k8s_reset_only_when_requested() {
    let root = temp("k8s-plain-p");
    let home = root.join("h");
    let user_home = root.join("u");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&user_home).unwrap();

    let mut d = Daemon::new_for_test(home.clone(), user_home, "katamaran-test-plain-p");
    Arc::get_mut(&mut d).unwrap().test_heartbeat_interval = Some(Duration::from_millis(30));
    let sock = crate::k8s::socket_path(&home);
    fs::create_dir_all(sock.parent().unwrap()).unwrap();
    let guest_listener = UnixListener::bind(&sock).unwrap();
    {
        let mut g = d.lock();
        g.state = VmState::Running;
        d.k8s.lock().unwrap().state = "running".into();
    }
    let guest = thread::spawn(move || {
        for _ in 0..2 {
            let (mut conn, _) = guest_listener.accept().unwrap();
            accept_k8s_hello(&mut conn);
            let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
            assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: false });
            kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetAccepted).unwrap();
            kat_proto::k8s::write(
                &mut conn,
                &kat_proto::k8s::K8sMsg::Progress("removing cluster data".into()),
            )
            .unwrap();
            kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetDataCleared).unwrap();
            kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::Done).unwrap();
        }
    });

    // 1. Plain reset with `progress: true` streams lock-wait and guest progress.
    let held_op = d.k8s_op.lock().unwrap();
    let (client_sock, server_sock) = UnixStream::pair().unwrap();
    let daemon_srv = d.clone();
    let srv = thread::spawn(move || daemon_srv.serve(server_sock));

    let mut writer = client_sock.try_clone().unwrap();
    let mut line = serde_json::to_vec(&Request::new(
        1,
        &Call::K8sReset {
            images: false,
            progress: true,
        },
    ))
    .unwrap();
    line.push(b'\n');
    writer.write_all(&line).unwrap();
    writer.shutdown(std::net::Shutdown::Write).unwrap();
    drop(writer);

    let mut reader = BufReader::new(client_sock);
    let mut notifications = Vec::new();
    let mut final_resp = None;
    let mut raw = String::new();
    let mut held_op = Some(held_op);
    while reader.read_line(&mut raw).unwrap() > 0 {
        let v: Value = serde_json::from_str(&raw).unwrap();
        if v.get("id").is_none() {
            assert_eq!(v["method"], "k8s.progress");
            let msg = v["params"]["message"].as_str().unwrap().to_string();
            if msg == "waiting for active Kubernetes operation" {
                held_op.take();
            }
            notifications.push(msg);
        } else {
            final_resp = Some(v);
        }
        raw.clear();
    }
    drop(held_op);
    srv.join().unwrap();

    assert!(
        notifications
            .iter()
            .any(|m| m == "waiting for active Kubernetes operation"),
        "expected op-lock heartbeat, got: {notifications:?}"
    );
    assert!(
        notifications.iter().any(|m| m == "removing cluster data"),
        "expected guest progress, got: {notifications:?}"
    );
    let resp = final_resp.expect("expected terminal response");
    assert_eq!(resp["id"], 1);
    assert!(resp.get("error").is_none());

    // 2. Legacy plain reset without `progress` emits zero notifications.
    let (client_sock, server_sock) = UnixStream::pair().unwrap();
    let daemon_srv = d.clone();
    let srv = thread::spawn(move || daemon_srv.serve(server_sock));

    let mut writer = client_sock.try_clone().unwrap();
    let mut line = serde_json::to_vec(&Request::new(
        2,
        &Call::K8sReset {
            images: false,
            progress: false,
        },
    ))
    .unwrap();
    line.push(b'\n');
    writer.write_all(&line).unwrap();
    writer.shutdown(std::net::Shutdown::Write).unwrap();
    drop(writer);

    let mut reader = BufReader::new(client_sock);
    let mut legacy_notes = Vec::new();
    let mut legacy_resp = None;
    raw.clear();
    while reader.read_line(&mut raw).unwrap() > 0 {
        let v: Value = serde_json::from_str(&raw).unwrap();
        if v.get("id").is_none() {
            legacy_notes.push(v);
        } else {
            legacy_resp = Some(v);
        }
        raw.clear();
    }
    srv.join().unwrap();
    guest.join().unwrap();

    assert!(
        legacy_notes.is_empty(),
        "legacy k8s.reset must not emit unsolicited notifications: {legacy_notes:?}"
    );
    let resp = legacy_resp.expect("expected legacy terminal response");
    assert_eq!(resp["id"], 2);
    assert!(resp.get("error").is_none());

    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn serve_k8s_reset_images_completes_cleanup_when_client_stops_reading() {
    let root = temp("k8s-stall");
    let home = root.join("h");
    let user_home = root.join("u");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&user_home).unwrap();
    Config {
        kubernetes: true,
        ..Config::default()
    }
    .save(&home)
    .unwrap();

    let mut d = Daemon::new_for_test(home.clone(), user_home, "katamaran-test-stall");
    Arc::get_mut(&mut d).unwrap().test_progress_write_timeout = Some(Duration::from_millis(100));
    let kc = crate::k8s::kubeconfig_path(&home);
    fs::create_dir_all(kc.parent().unwrap()).unwrap();
    fs::write(&kc, "kc-stall").unwrap();
    let sock = crate::k8s::socket_path(&home);
    let guest_listener = UnixListener::bind(&sock).unwrap();
    {
        let mut g = d.lock();
        g.state = VmState::Running;
        let mut k = d.k8s.lock().unwrap();
        k.state = "running".into();
        k.kubeconfig = Some(kc.clone());
    }

    // Guest sends enough progress frames to overflow the Unix socket buffer
    // while the client keeps the socket open without reading.
    let guest = thread::spawn(move || {
        let (mut conn, _) = guest_listener.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: true });
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetAccepted).unwrap();
        let big = "p".repeat(4096);
        for _ in 0..256 {
            kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::Progress(big.clone()))
                .unwrap();
        }
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetDataCleared).unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::Done).unwrap();
    });

    let (mut client_sock, server_sock) = UnixStream::pair().unwrap();
    let daemon_srv = d.clone();
    let srv = thread::spawn(move || daemon_srv.serve(server_sock));

    let mut line = serde_json::to_vec(&Request::new(
        1,
        &Call::K8sReset {
            images: true,
            progress: true,
        },
    ))
    .unwrap();
    line.push(b'\n');
    client_sock.write_all(&line).unwrap();
    // Keep `client_sock` open without reading until the server finishes.

    let started = Instant::now();
    srv.join().unwrap();
    guest.join().unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "serve stalled on unread client socket: {:?}",
        started.elapsed()
    );
    drop(client_sock);

    assert_eq!(d.k8s.lock().unwrap().state, "stopped");
    assert!(!kc.exists(), "host kubeconfig file must be cleaned up");
    assert!(
        !Config::load(&home).unwrap().kubernetes,
        "kubernetes=false must be persisted even when client stopped reading"
    );
    assert!(
        d.k8s_op.try_lock().is_ok(),
        "k8s_op lock must be released after reset"
    );

    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn serve_k8s_reset_images_heartbeats_and_persists_while_kubeconfig_lock_held() {
    let root = temp("k8s-flock");
    let home = root.join("h");
    let user_home = root.join("u");
    let kube_dir = user_home.join(".kube");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&kube_dir).unwrap();
    fs::write(kube_dir.join("config"), "apiVersion: v1\nkind: Config\n").unwrap();
    Config {
        kubernetes: true,
        ..Config::default()
    }
    .save(&home)
    .unwrap();

    // Hold the shared kubeconfig lock before starting the reset.
    let lock_path = kube_dir.join(".katamaran-kubeconfig.lock");
    let lock_file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .unwrap();
    assert_eq!(
        unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX) },
        0
    );
    let mut held_lock = Some(lock_file);

    let mut d = Daemon::new_for_test(home.clone(), user_home, "katamaran-test-flock");
    Arc::get_mut(&mut d).unwrap().test_heartbeat_interval = Some(Duration::from_millis(50));
    let sock = crate::k8s::socket_path(&home);
    fs::create_dir_all(sock.parent().unwrap()).unwrap();
    let guest_listener = UnixListener::bind(&sock).unwrap();
    {
        let mut g = d.lock();
        g.state = VmState::Running;
        d.k8s.lock().unwrap().state = "running".into();
    }
    let guest = thread::spawn(move || {
        let (mut conn, _) = guest_listener.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: true });
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetAccepted).unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetDataCleared).unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::Done).unwrap();
    });

    let (client_sock, server_sock) = UnixStream::pair().unwrap();
    let daemon_srv = d.clone();
    let srv = thread::spawn(move || daemon_srv.serve(server_sock));

    let mut writer = client_sock.try_clone().unwrap();
    let mut line = serde_json::to_vec(&Request::new(
        1,
        &Call::K8sReset {
            images: true,
            progress: true,
        },
    ))
    .unwrap();
    line.push(b'\n');
    writer.write_all(&line).unwrap();

    let mut reader = BufReader::new(client_sock);
    let mut lock_heartbeats = 0usize;
    let mut raw = String::new();
    let reset_resp = loop {
        raw.clear();
        assert!(reader.read_line(&mut raw).unwrap() > 0);
        let v: Value = serde_json::from_str(&raw).unwrap();
        if v.get("id").is_none() {
            assert_eq!(v["method"], "k8s.progress");
            if v["params"]["message"] == "waiting for kubeconfig lock" {
                lock_heartbeats += 1;
                if lock_heartbeats == 2 {
                    // Confirmed cluster deletion must ALREADY be persisted
                    // before waiting on the shared kubeconfig lock.
                    assert!(
                        !Config::load(&home).unwrap().kubernetes,
                        "kubernetes=false must be persisted before kubeconfig cleanup"
                    );
                    held_lock.take();
                }
            }
        } else {
            break v;
        }
    };
    assert_eq!(reset_resp["id"], 1);
    assert!(reset_resp.get("error").is_none());
    assert!(
        lock_heartbeats >= 2,
        "expected periodic kubeconfig lock heartbeats, got {lock_heartbeats}"
    );

    // Verify the healthy connection can still be reused after restoring write timeout.
    let mut status_req = serde_json::to_vec(&Request::new(2, &Call::Status)).unwrap();
    status_req.push(b'\n');
    writer.write_all(&status_req).unwrap();
    writer.shutdown(std::net::Shutdown::Write).unwrap();
    drop(writer);
    raw.clear();
    assert!(reader.read_line(&mut raw).unwrap() > 0);
    let status_resp: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(status_resp["id"], 2);
    assert!(status_resp.get("error").is_none());

    srv.join().unwrap();
    guest.join().unwrap();
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn k8s_reset_images_bounds_stuck_kubeconfig_lock_with_partial_outcome() {
    // 1. Stuck shared kubeconfig lock: emits heartbeats within the finite deadline,
    //    then returns a partial outcome stating the guest reset succeeded while
    //    ~/.kube/config cleanup timed out.
    let root1 = temp("k8s-kcto1");
    let home1 = root1.join("h");
    let user1 = root1.join("u");
    let kube1 = user1.join(".kube");
    fs::create_dir_all(&home1).unwrap();
    fs::create_dir_all(&kube1).unwrap();
    fs::write(kube1.join("config"), "apiVersion: v1\nkind: Config\n").unwrap();
    Config {
        kubernetes: true,
        ..Config::default()
    }
    .save(&home1)
    .unwrap();

    let lock1 = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(kube1.join(".katamaran-kubeconfig.lock"))
        .unwrap();
    assert_eq!(unsafe { libc::flock(lock1.as_raw_fd(), libc::LOCK_EX) }, 0);

    let mut d1 = Daemon::new_for_test(home1.clone(), user1, "katamaran-test-kcto1");
    {
        let dm = Arc::get_mut(&mut d1).unwrap();
        dm.test_heartbeat_interval = Some(Duration::from_millis(40));
        dm.test_kubeconfig_timeout = Some(Duration::from_millis(250));
    }
    let sock1 = crate::k8s::socket_path(&home1);
    fs::create_dir_all(sock1.parent().unwrap()).unwrap();
    let listener1 = UnixListener::bind(&sock1).unwrap();
    {
        let mut g = d1.lock();
        g.state = VmState::Running;
        d1.k8s.lock().unwrap().state = "running".into();
    }
    let guest1 = thread::spawn(move || {
        let (mut conn, _) = listener1.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: true });
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetAccepted).unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetDataCleared).unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::Done).unwrap();
    });

    let mut beats = Vec::new();
    let started = Instant::now();
    let err = d1
        .k8s_reset(true, &mut |m| beats.push(m.to_string()))
        .unwrap_err();
    guest1.join().unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "bounded cleanup exceeded deadline: {:?}",
        started.elapsed()
    );
    assert!(
        beats
            .iter()
            .filter(|m| m.as_str() == "waiting for kubeconfig lock")
            .count()
            >= 1,
        "expected lock heartbeat before timeout, got: {beats:?}"
    );
    assert!(
        err.message
            .contains("were reset, but cleaning up ~/.kube/config failed"),
        "expected partial outcome error, got: {}",
        err.message
    );
    assert!(err.message.contains("timed out"), "got: {}", err.message);
    assert!(!Config::load(&home1).unwrap().kubernetes);
    assert!(
        d1.k8s_op.try_lock().is_ok(),
        "k8s_op lock must be released after kubeconfig lock timeout"
    );
    drop(lock1);
    fs::remove_dir_all(&root1).unwrap();

    // 2. Plain reset with stuck shared kubeconfig lock: also reports partial outcome
    //    (without claiming cached images were cleared) and persists kubernetes = false.
    let root3 = temp("k8s-kcto3");
    let home3 = root3.join("h");
    let user3 = root3.join("u");
    let kube3 = user3.join(".kube");
    fs::create_dir_all(&home3).unwrap();
    fs::create_dir_all(&kube3).unwrap();
    fs::write(kube3.join("config"), "apiVersion: v1\nkind: Config\n").unwrap();
    Config {
        kubernetes: true,
        ..Config::default()
    }
    .save(&home3)
    .unwrap();

    let lock3 = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(kube3.join(".katamaran-kubeconfig.lock"))
        .unwrap();
    assert_eq!(unsafe { libc::flock(lock3.as_raw_fd(), libc::LOCK_EX) }, 0);

    let mut d3 = Daemon::new_for_test(home3.clone(), user3, "katamaran-test-kcto3");
    {
        let dm = Arc::get_mut(&mut d3).unwrap();
        dm.test_heartbeat_interval = Some(Duration::from_millis(40));
        dm.test_kubeconfig_timeout = Some(Duration::from_millis(250));
    }
    let sock3 = crate::k8s::socket_path(&home3);
    fs::create_dir_all(sock3.parent().unwrap()).unwrap();
    let listener3 = UnixListener::bind(&sock3).unwrap();
    {
        let mut g = d3.lock();
        g.state = VmState::Running;
        d3.k8s.lock().unwrap().state = "running".into();
    }
    let guest3 = thread::spawn(move || {
        let (mut conn, _) = listener3.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: false });
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetAccepted).unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetDataCleared).unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::Done).unwrap();
    });

    let mut beats3 = Vec::new();
    let err3 = d3
        .k8s_reset(false, &mut |m| beats3.push(m.to_string()))
        .unwrap_err();
    guest3.join().unwrap();
    assert!(
        err3.message
            .contains("Kubernetes cluster data was reset, but cleaning up ~/.kube/config failed"),
        "expected plain-reset partial outcome, got: {}",
        err3.message
    );
    assert!(
        !err3.message.contains("cached k8s.io images"),
        "plain reset must not claim cached images were cleared: {}",
        err3.message
    );
    assert!(err3.message.contains("timed out"), "got: {}", err3.message);
    assert!(!Config::load(&home3).unwrap().kubernetes);
    drop(lock3);
    fs::remove_dir_all(&root3).unwrap();
}

#[test]
fn lock_k8s_op_with_timeout_emits_heartbeats_and_times_out() {
    let root = temp("k8s-opto");
    let home = root.join("h");
    let user = root.join("u");
    fs::create_dir_all(&home).unwrap();
    let d = Daemon::new_for_test(home, user, "katamaran-test-opto");
    let _held = d.k8s_op.lock().unwrap();
    let mut beats = Vec::new();
    let started = Instant::now();
    let err = d
        .lock_k8s_op_with_timeout(
            Duration::from_millis(250),
            Duration::from_millis(35),
            &mut |m| beats.push(m.to_string()),
        )
        .unwrap_err();
    assert!(
        err.message
            .contains("timed out waiting for active Kubernetes operation"),
        "got: {}",
        err.message
    );
    assert!(beats.len() >= 2, "expected heartbeats, got: {beats:?}");
    assert!(started.elapsed() < Duration::from_secs(2));
    drop(_held);
    let _ok = d
        .lock_k8s_op_with_timeout(
            Duration::from_millis(100),
            Duration::from_millis(20),
            &mut |_| {},
        )
        .unwrap();
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn k8s_plain_reset_disables_autostart_when_deferred_reclamation_fails_after_detach() {
    let root = temp("k8s-det");
    let home = root.join("h");
    let user_home = root.join("u");
    fs::create_dir_all(&home).unwrap();
    Config {
        kubernetes: true,
        ..Config::default()
    }
    .save(&home)
    .unwrap();
    let d = Daemon::new_for_test(home.clone(), user_home, "katamaran-test-det");
    let sock = crate::k8s::socket_path(&home);
    fs::create_dir_all(sock.parent().unwrap()).unwrap();
    let listener = UnixListener::bind(&sock).unwrap();
    {
        let mut g = d.lock();
        g.state = VmState::Running;
        d.k8s.lock().unwrap().state = "running".into();
    }
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let home_check = home.clone();
    let guest = thread::spawn(move || {
        // 1. Reclamation error after plain-reset ResetDataCleared.
        let (mut conn, _) = listener.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: false });
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetAccepted).unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetDataCleared).unwrap();
        // Wait until the daemon has reacted to the checkpoint before sending the
        // follow-up error — verifying `kubernetes = false` is persisted IMMEDIATELY
        // while the reset is still in flight.
        release_rx.recv().unwrap();
        assert!(
            !Config::load(&home_check).unwrap().kubernetes,
            "kubernetes=false must be persisted immediately upon data-cleared marker, before reset finishes"
        );
        kat_proto::k8s::write(
            &mut conn,
            &kat_proto::k8s::K8sMsg::Error("remove .data.removing-1: timed out".into()),
        )
        .unwrap();

        // 2. Lost connection after plain-reset ResetDataCleared.
        let (mut conn, _) = listener.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: false });
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetAccepted).unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetDataCleared).unwrap();
        drop(conn);
    });
    let err = d
        .k8s_reset(false, &mut |m| {
            if m == "cluster data removed" {
                let _ = release_tx.send(());
            }
        })
        .unwrap_err();
    assert!(
        err.message.contains("cluster data was deleted")
            && err.message.contains("finishing cluster reset failed")
            && err.message.contains("remove .data.removing-1: timed out"),
        "got: {}",
        err.message
    );
    assert!(
        !Config::load(&home).unwrap().kubernetes,
        "kubernetes auto-start must be disabled after detached datastore failure"
    );

    // Re-enable kubernetes and verify a lost guest reply after immediate
    // ResetDataCleared still disables auto-start.
    Config {
        kubernetes: true,
        ..Config::default()
    }
    .save(&home)
    .unwrap();
    let err2 = d.k8s_reset(false, &mut |_| {}).unwrap_err();
    guest.join().unwrap();
    assert!(
        err2.message.contains("cluster data was deleted")
            && err2.message.contains("closed the Kubernetes connection"),
        "got: {}",
        err2.message
    );
    assert!(
        !Config::load(&home).unwrap().kubernetes,
        "kubernetes auto-start must be disabled if guest disconnects after ResetDataCleared"
    );
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn k8s_reset_retries_persisting_autostart_disable_after_transient_checkpoint_write_failure() {
    use std::os::unix::fs::PermissionsExt;

    struct RestoreMode(PathBuf);
    impl Drop for RestoreMode {
        fn drop(&mut self) {
            let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(0o755));
        }
    }

    let root = temp("k8s-retry-p");
    let home = root.join("h");
    let user_home = root.join("u");
    let run_dir = home.join("run");
    fs::create_dir_all(&run_dir).unwrap();
    Config {
        kubernetes: true,
        ..Config::default()
    }
    .save(&home)
    .unwrap();

    let d = Daemon::new_for_test(home.clone(), user_home, "katamaran-test-retry-p");
    let sock = crate::k8s::socket_path(&home);
    let listener = UnixListener::bind(&sock).unwrap();
    {
        let mut g = d.lock();
        g.state = VmState::Running;
        d.k8s.lock().unwrap().state = "running".into();
    }

    // Make `home` read-only so the immediate `config.toml.tmp.*` write at the
    // ResetDataCleared checkpoint fails transiently, then restore writability
    // before the guest sends `Done`.
    let _restore = RestoreMode(home.clone());
    fs::set_permissions(&home, fs::Permissions::from_mode(0o555)).unwrap();

    let (checkpoint_tx, checkpoint_rx) = std::sync::mpsc::channel::<()>();
    let home_guest = home.clone();
    let guest = thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: true });
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetAccepted).unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetDataCleared).unwrap();
        checkpoint_rx.recv().unwrap();
        // Confirm the checkpoint save failed while `home` was read-only.
        assert!(
            Config::load(&home_guest).unwrap().kubernetes,
            "checkpoint save should have failed while home was read-only"
        );
        // Restore writability before sending Done so the completion retry succeeds.
        fs::set_permissions(&home_guest, fs::Permissions::from_mode(0o755)).unwrap();
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::Done).unwrap();
    });

    d.k8s_reset(true, &mut |m| {
        if m == "cluster data removed" {
            let _ = checkpoint_tx.send(());
        }
    })
    .unwrap();
    guest.join().unwrap();

    assert!(
        !Config::load(&home).unwrap().kubernetes,
        "completion retry must persist kubernetes=false once home is writable again"
    );
    drop(_restore);
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn k8s_plain_reset_preserves_host_state_and_kubeconfig_when_guest_queue_times_out() {
    let root = temp("k8s-qto");
    let home = root.join("h");
    let user_home = root.join("u");
    let kube_dir = user_home.join(".kube");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&kube_dir).unwrap();
    let user_cfg = kube_dir.join("config");
    fs::write(
        &user_cfg,
        "apiVersion: v1\ncurrent-context: katamaran-qto\n",
    )
    .unwrap();
    Config {
        kubernetes: true,
        ..Config::default()
    }
    .save(&home)
    .unwrap();

    let d = Daemon::new_for_test(home.clone(), user_home, "katamaran-qto");
    let kc = crate::k8s::kubeconfig_path(&home);
    fs::create_dir_all(kc.parent().unwrap()).unwrap();
    fs::write(&kc, "standalone-kc").unwrap();
    let sock = crate::k8s::socket_path(&home);
    let listener = UnixListener::bind(&sock).unwrap();
    {
        let mut g = d.lock();
        g.state = VmState::Running;
        let mut k = d.k8s.lock().unwrap();
        k.state = "running".into();
        k.kubeconfig = Some(kc.clone());
    }
    let guest = thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap();
        accept_k8s_hello(&mut conn);
        let req = kat_proto::k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, kat_proto::k8s::K8sMsg::Reset { images: false });
        kat_proto::k8s::write(&mut conn, &kat_proto::k8s::K8sMsg::ResetQueued).unwrap();
        kat_proto::k8s::write(
            &mut conn,
            &kat_proto::k8s::K8sMsg::ResetNotStarted(
                "timed out waiting for active guest Kubernetes operation".into(),
            ),
        )
        .unwrap();
    });

    let mut progress = Vec::new();
    let err = d
        .k8s_reset(false, &mut |m| progress.push(m.to_string()))
        .unwrap_err();
    guest.join().unwrap();

    assert!(
        err.message
            .contains("timed out waiting for active guest Kubernetes operation"),
        "got: {}",
        err.message
    );
    assert!(
        progress
            .iter()
            .any(|m| m == "queued Kubernetes cluster reset"),
        "expected queued progress heartbeat, got: {progress:?}"
    );
    assert_eq!(
        d.k8s.lock().unwrap().state,
        "running",
        "runtime state must stay running when guest reset never started"
    );
    assert_eq!(
        d.k8s.lock().unwrap().kubeconfig.as_ref(),
        Some(&kc),
        "kubeconfig runtime handle must remain intact"
    );
    assert!(kc.exists(), "standalone kubeconfig file must remain intact");
    assert!(
        fs::read_to_string(&user_cfg)
            .unwrap()
            .contains("katamaran-qto"),
        "merged ~/.kube/config context must remain intact"
    );
    assert!(
        Config::load(&home).unwrap().kubernetes,
        "kubernetes auto-start must remain enabled"
    );
    fs::remove_dir_all(&root).unwrap();
}
