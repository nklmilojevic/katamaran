use super::*;

#[test]
fn bridge_nf_sysctls_exclude_ip_forward_and_import_grace_is_bounded() {
    assert!(
        !BRIDGE_NF_SYSCTLS.contains(&"/proc/sys/net/ipv4/ip_forward"),
        "restore_bridge_netfilter must never touch ip_forward"
    );
    assert!(import_wait_grace(&Ok(0)) >= Duration::from_secs(5));
    assert!(import_wait_grace(&Err("export failed".into())) > Duration::ZERO);
}

#[test]
fn strip_cri_preserves_other_disabled_plugins_and_tables() {
    let input = concat!(
        "version = 4\n",
        "disabled_plugins = [\"io.containerd.grpc.v1.cri\", \"io.containerd.snapshotter.v1.zfs\"]\n",
        "[plugins.example]\n",
        "  disabled_plugins = [\"io.containerd.grpc.v1.cri\"]\n",
    );
    let out = strip_cri_from_disabled_plugins(input).unwrap();
    assert_eq!(
        out,
        concat!(
            "version = 4\n",
            "disabled_plugins = [\"io.containerd.snapshotter.v1.zfs\"]\n",
            "[plugins.example]\n",
            "  disabled_plugins = [\"io.containerd.grpc.v1.cri\"]\n",
        )
    );
}

#[test]
fn strip_cri_returns_none_when_no_cri_disabled() {
    let input = "version = 4\ndisabled_plugins = [\"io.containerd.snapshotter.v1.zfs\"]\n";
    assert_eq!(strip_cri_from_disabled_plugins(input), None);
}

#[test]
fn strip_cri_handles_multiple_lines_and_preserves_non_cri() {
    let input = "\
version = 2
disabled_plugins = [\"io.containerd.grpc.v1.cri\", \"other.plugin\"]
[plugins.\"example\"]
  disabled_plugins = [\"keep.me\", \"also.keep\"] # untouched
";
    let got = strip_cri_from_disabled_plugins(input).unwrap();
    assert_eq!(
        got,
        "\
version = 2
disabled_plugins = [\"other.plugin\"]
[plugins.\"example\"]
  disabled_plugins = [\"keep.me\", \"also.keep\"] # untouched
"
    );
    assert!(strip_cri_from_disabled_plugins(&got).is_none());
}

#[test]
fn strip_cri_handles_inline_comments() {
    let input_keep = "disabled_plugins = [\"io.containerd.grpc.v1.cri\", \"foo\"] # keep comment\n";
    let got = strip_cri_from_disabled_plugins(input_keep).unwrap();
    assert_eq!(got, "disabled_plugins = [\"foo\"] # keep comment\n");

    let input_all_cri = "disabled_plugins = [\"io.containerd.grpc.v1.cri\"] # disable cri\n";
    let got_all = strip_cri_from_disabled_plugins(input_all_cri).unwrap();
    assert_eq!(got_all, "");
}

#[test]
fn strip_cri_handles_multiline_arrays() {
    let input = "\
version = 2
disabled_plugins = [
  \"io.containerd.grpc.v1.cri\", # cri grpc
  \"io.containerd.cri.v1.images\",
  \"io.containerd.snapshotter.v1.aufs\",
] # end
[other]
disabled_plugins = [
  \"keep.one\",
  \"keep.two\",
]
";
    let got = strip_cri_from_disabled_plugins(input).unwrap();
    assert_eq!(
        got,
        "\
version = 2
disabled_plugins = [\"io.containerd.snapshotter.v1.aufs\"] # end
[other]
disabled_plugins = [
  \"keep.one\",
  \"keep.two\",
]
"
    );
    assert!(strip_cri_from_disabled_plugins(&got).is_none());

    let only_cri_multiline = "\
version = 2
disabled_plugins = [ # opening comment ]
  \"io.containerd.grpc.v1.cri\",
  \"io.containerd.cri.v1.runtime\",
]
";
    assert_eq!(
        strip_cri_from_disabled_plugins(only_cri_multiline).unwrap(),
        "version = 2\n"
    );

    let opening_comment_with_kept = "\
version = 2
disabled_plugins = [ # note
  \"io.containerd.grpc.v1.cri\",
  \"io.containerd.snapshotter.v1.zfs\",
]
";
    assert_eq!(
        strip_cri_from_disabled_plugins(opening_comment_with_kept).unwrap(),
        "version = 2\ndisabled_plugins = [\"io.containerd.snapshotter.v1.zfs\"]\n"
    );
}

#[test]
fn write_atomic_preserves_existing_permissions_and_restricts_new_files() {
    let dir = temp_dir("atomic");
    let existing = dir.join("config.toml");
    fs::write(&existing, "old\n").unwrap();
    fs::set_permissions(&existing, fs::Permissions::from_mode(0o600)).unwrap();
    write_atomic(&existing, b"new\n").unwrap();
    assert_eq!(fs::read_to_string(&existing).unwrap(), "new\n");
    assert_eq!(
        fs::metadata(&existing).unwrap().permissions().mode() & 0o777,
        0o600
    );

    let new_file = dir.join("version");
    write_atomic(&new_file, b"v1.37.2+k3s1\n").unwrap();
    assert_eq!(
        fs::metadata(&new_file).unwrap().permissions().mode() & 0o777,
        0o600
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn prepare_cri_config_never_modifies_base_file_or_symlink() {
    let dir = temp_dir("symlink");
    let real_base = dir.join("managed.toml");
    let base_link = dir.join("config.toml");
    let out_path = dir.join("run/containerd-cri.toml");

    let original = concat!(
        "version = 4\n",
        "disabled_plugins = [\"io.containerd.grpc.v1.cri\", \"io.containerd.cri.v1.images\", \"io.containerd.cri.v1.runtime\"]\n",
        "[grpc]\n",
        "  address = \"/run/containerd/containerd.sock\"\n",
    );
    fs::write(&real_base, original).unwrap();
    fs::set_permissions(&real_base, fs::Permissions::from_mode(0o644)).unwrap();
    symlink(&real_base, &base_link).unwrap();

    let cfg = prepare_containerd_cri_config(&base_link, &out_path, |_| Ok(()))
        .unwrap()
        .unwrap();
    assert!(cfg.updated);
    assert_eq!(cfg.path, out_path.to_string_lossy());

    // Managed config symlink, target, contents, and permissions remain untouched.
    assert!(
        fs::symlink_metadata(&base_link)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(fs::read_link(&base_link).unwrap(), real_base);
    assert_eq!(fs::read_to_string(&real_base).unwrap(), original);
    assert_eq!(
        fs::metadata(&real_base).unwrap().permissions().mode() & 0o777,
        0o644
    );

    // Runtime override is private and stripped of CRI plugins.
    assert_eq!(
        fs::symlink_metadata(&out_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let generated = fs::read_to_string(&out_path).unwrap();
    assert!(!generated.contains("disabled_plugins"));
    assert!(generated.contains("address = \"/run/containerd/containerd.sock\""));

    // Second call with unchanged base is idempotent (updated = false).
    let second = prepare_containerd_cri_config(&base_link, &out_path, |_| {
        panic!("validator should not rerun when generated config is already up to date")
    })
    .unwrap()
    .unwrap();
    assert!(!second.updated);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn prepare_cri_config_rejects_invalid_output_without_committing() {
    let dir = temp_dir("invalid");
    let base = dir.join("config.toml");
    let out_path = dir.join("run/containerd-cri.toml");
    fs::write(
        &base,
        "version = 4\ndisabled_plugins = [\"io.containerd.grpc.v1.cri\"]\n",
    )
    .unwrap();

    let err =
        prepare_containerd_cri_config(
            &base,
            &out_path,
            |_| Err("invalid containerd config".into()),
        )
        .unwrap_err();
    assert!(err.contains("invalid containerd config"));
    assert!(!out_path.exists());

    // No leftover temp files in output directory.
    let leftover: Vec<_> = fs::read_dir(out_path.parent().unwrap()).unwrap().collect();
    assert!(leftover.is_empty());

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn prepare_cri_config_removes_stale_override_when_not_needed() {
    let dir = temp_dir("cleanup");
    let base = dir.join("config.toml");
    let out_path = dir.join("run/containerd-cri.toml");
    fs::create_dir_all(out_path.parent().unwrap()).unwrap();
    fs::write(&out_path, "stale\n").unwrap();
    fs::write(&base, "version = 4\n").unwrap();

    let res = prepare_containerd_cri_config(&base, &out_path, |_| Ok(())).unwrap();
    assert_eq!(res, None);
    assert!(!out_path.exists());

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn mounts_under_prefixes_sorts_deepest_first_retains_stacked_and_unescapes() {
    let mountinfo = "\
10 1 0:1 / / rw - ext4 /dev/vda rw
20 10 0:2 / /var/lib/katamaran/k3s/data rw - btrfs /dev/vdb rw
21 20 0:3 / /var/lib/katamaran/k3s/data/agent/kubelet/pods/a/volumes/k8s.io~secret/tok rw - tmpfs tmpfs rw
22 20 0:4 / /var/lib/katamaran/k3s/data/agent/kubelet/pods/a rw - tmpfs tmpfs rw
25 22 0:7 / /var/lib/katamaran/k3s/data/agent/kubelet/pods/a rw - overlay overlay rw
23 10 0:5 / /var/lib/kubelet/pods/my\\040pod/vol rw - tmpfs tmpfs rw
24 10 0:6 / /var/lib/kubelet2/unrelated rw - tmpfs tmpfs rw
";
    let got = sys::mounts_under_prefixes(mountinfo, &[DATA_DIR, LEGACY_KUBELET_DIR]);
    assert_eq!(
        got,
        vec![
            "/var/lib/katamaran/k3s/data/agent/kubelet/pods/a/volumes/k8s.io~secret/tok",
            "/var/lib/katamaran/k3s/data/agent/kubelet/pods/a",
            "/var/lib/katamaran/k3s/data/agent/kubelet/pods/a",
            "/var/lib/kubelet/pods/my pod/vol",
            "/var/lib/katamaran/k3s/data",
        ]
    );
}

#[test]
fn drain_pipe_capped_reads_past_limit_to_eof() {
    let (r, w) = pipe().unwrap();
    let data = vec![b'x'; 128 << 10];
    let writer = thread::spawn(move || {
        let mut f = File::from(w);
        f.write_all(&data).unwrap();
    });
    let out = drain_pipe_capped(r, None, 64 << 10, DEFAULT_POST_EXIT_DRAIN);
    writer.join().unwrap();
    assert_eq!(out.len(), 64 << 10);
}

#[test]
fn conn_guard_enforces_limit() {
    let active = Arc::new(AtomicUsize::new(0));
    let g1 = ConnGuard::try_acquire(&active, 1).unwrap();
    assert!(ConnGuard::try_acquire(&active, 1).is_none());
    drop(g1);
    assert!(ConnGuard::try_acquire(&active, 1).is_some());
    assert_eq!(active.load(Ordering::SeqCst), 0);
}

#[test]
fn extracts_service_ports_excluding_internal_ports() {
    let body = serde_json::json!({
        "kind": "ServiceList",
        "metadata": {"resourceVersion": "42"},
        "items": [
            {
                "metadata": {"name": "kubernetes", "namespace": "default"},
                "spec": {"type": "ClusterIP", "ports": [{"protocol": "TCP", "port": 80}]}
            },
            {
                "metadata": {"name": "np", "namespace": "default"},
                "spec": {
                    "type": "NodePort",
                    "ports": [
                        {"protocol": "TCP", "port": 80, "nodePort": 30080},
                        {"protocol": "UDP", "port": 53, "nodePort": 30053}
                    ]
                }
            },
            {
                "metadata": {"name": "lb", "namespace": "default"},
                "spec": {
                    "type": "LoadBalancer",
                    "ports": [
                        {"protocol": "TCP", "port": 8080, "nodePort": 31080},
                        {"protocol": "TCP", "port": 6443, "nodePort": 31443}
                    ]
                }
            }
        ]
    })
    .to_string();
    let mut table = crate::k8s_port_watch::ServicePortTable::new();
    let (rv, ports) = table.apply_list(body.as_bytes(), &INTERNAL_PORTS).unwrap();
    assert_eq!(rv.as_deref(), Some("42"));
    assert_eq!(ports, Some(BTreeSet::from([8080, 30080, 31080, 31443])));
}

#[test]
fn prepare_proxy_dir_sets_private_mode_and_rejects_symlinks() {
    let base = temp_dir("proxy-dir");
    let dir = base.join("k8s-proxy");
    prepare_proxy_dir(&dir).unwrap();
    assert_eq!(
        fs::symlink_metadata(&dir).unwrap().permissions().mode() & 0o777,
        0o700
    );

    // Loosened permissions are tightened back to 0700.
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    prepare_proxy_dir(&dir).unwrap();
    assert_eq!(
        fs::symlink_metadata(&dir).unwrap().permissions().mode() & 0o777,
        0o700
    );

    // Symlinked proxy directory is rejected.
    let link = base.join("proxy-link");
    symlink(&dir, &link).unwrap();
    assert!(prepare_proxy_dir(&link).is_err());

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn relay_unix_proxy_forwards_bytes_over_private_socket() {
    use std::os::unix::net::UnixListener;

    let base = temp_dir("proxy-relay");
    let dir = base.join("k8s-proxy");
    prepare_proxy_dir(&dir).unwrap();
    let sock = dir.join("proxy.sock");
    let listener = UnixListener::bind(&sock).unwrap();

    let upstream = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        let mut buf = [0u8; 64];
        let n = s.read(&mut buf).unwrap();
        s.write_all(&buf[..n]).unwrap();
    });

    let (mut client, server) = UnixStream::pair().unwrap();
    let sock_for_relay = sock.clone();
    let relay = thread::spawn(move || relay_unix_proxy(server, &sock_for_relay));

    assert_eq!(k8s::read(&mut client).unwrap(), Some(K8sMsg::Done));
    k8s::write(&mut client, &K8sMsg::Data(b"GET /api/v1/pods".to_vec())).unwrap();
    k8s::write(&mut client, &K8sMsg::DataEnd).unwrap();

    let mut received = Vec::new();
    loop {
        match k8s::read(&mut client).unwrap() {
            Some(K8sMsg::Data(d)) => received.extend_from_slice(&d),
            Some(K8sMsg::DataEnd) | None => break,
            other => panic!("unexpected frame {other:?}"),
        }
    }
    assert_eq!(received, b"GET /api/v1/pods");
    relay.join().unwrap();
    upstream.join().unwrap();
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn commit_installed_binary_invalidates_stale_version_on_write_failure() {
    let dir = temp_dir("install-version-marker");
    let bin = dir.join("k3s");
    let tmp = dir.join("k3s.tmp");
    let version_file = dir.join("version");

    fs::write(&bin, b"k3s-v1.37").unwrap();
    fs::write(&version_file, "v1.37.2+k3s1\n").unwrap();
    fs::write(&tmp, b"k3s-v1.32").unwrap();

    let err = commit_installed_binary_with(&tmp, &bin, &version_file, "v1.32.5+k3s1", |_, _| {
        Err("simulated write failure".into())
    })
    .unwrap_err();
    assert!(err.contains("simulated write failure"), "{err}");
    assert_eq!(fs::read(&bin).unwrap(), b"k3s-v1.32");
    assert!(
        !version_file.exists(),
        "stale version marker must not survive after swapping binary"
    );

    // Retry with a working marker write succeeds cleanly even without an existing marker.
    fs::write(&tmp, b"k3s-v1.32-retry").unwrap();
    commit_installed_binary(&tmp, &bin, &version_file, "v1.32.5+k3s1").unwrap();
    assert_eq!(fs::read(&bin).unwrap(), b"k3s-v1.32-retry");
    assert_eq!(fs::read_to_string(&version_file).unwrap(), "v1.32.5+k3s1\n");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn build_k3s_server_args_appends_extra_args_and_rejects_invalid() {
    let base = build_k3s_server_args(&[]).unwrap();
    assert_eq!(base[0], "server");
    assert!(base.iter().any(|a| a == "--https-listen-port=6443"));
    assert!(base.iter().any(|a| a == &format!("--data-dir={DATA_DIR}")));

    let extra = vec!["--disable=traefik".to_string(), "--debug".to_string()];
    let with_extra = build_k3s_server_args(&extra).unwrap();
    assert_eq!(with_extra.len(), base.len() + 2);
    assert_eq!(&with_extra[base.len()..], extra.as_slice());

    // Every flag the guest sets itself is rejected in k8s_args (full
    // coverage lives in kat-proto's validate_k3s_extra_args tests).
    for flag in &base[1..] {
        let name = flag.split_once('=').map_or(flag.as_str(), |(n, _)| n);
        if matches!(name, "--kubelet-arg" | "--tls-san" | "--kube-proxy-arg") {
            continue;
        }
        let arg = format!("{name}=x");
        assert!(build_k3s_server_args(&[arg]).is_err(), "{name}");
    }
    assert!(build_k3s_server_args(&[format!("--kubelet-arg=root-dir={KUBELET_DIR}")]).is_err());
    assert!(build_k3s_server_args(&["--token=x".to_string()]).is_err());
}

#[test]
fn sync_k3s_config_enforces_0600_and_preserves_unmanaged_default_config() {
    use std::ffi::OsStr;

    // Managed config lives at a Katamaran-owned path separate from k3s's default.
    assert_ne!(K3S_CONFIG_PATH, "/etc/rancher/k3s/config.yaml");

    let base = temp_dir("k3s-config");
    let managed = base.join("var/lib/katamaran/k3s/config.yaml");
    let default_cfg = base.join("etc/rancher/k3s/config.yaml");
    fs::create_dir_all(default_cfg.parent().unwrap()).unwrap();
    fs::write(&default_cfg, "disable:\n  - servicelb\n").unwrap();

    // Removing when managed file is absent is a no-op and never touches default_cfg.
    sync_k3s_config(&managed, None).unwrap();
    assert!(!managed.exists());
    assert_eq!(
        fs::read_to_string(&default_cfg).unwrap(),
        "disable:\n  - servicelb\n"
    );

    // Replacing an existing 0644 destination forces mode 0600 (unlike write_atomic,
    // which preserves existing permissions for other callers).
    let preserved = base.join("preserved.txt");
    fs::write(&preserved, "v1\n").unwrap();
    fs::set_permissions(&preserved, fs::Permissions::from_mode(0o644)).unwrap();
    write_atomic(&preserved, b"v2\n").unwrap();
    assert_eq!(
        fs::symlink_metadata(&preserved)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o644
    );

    fs::create_dir_all(managed.parent().unwrap()).unwrap();
    fs::write(&managed, "old: true\n").unwrap();
    fs::set_permissions(&managed, fs::Permissions::from_mode(0o644)).unwrap();
    sync_k3s_config(&managed, Some("token: secret\n")).unwrap();
    assert_eq!(fs::read_to_string(&managed).unwrap(), "token: secret\n");
    assert_eq!(
        fs::symlink_metadata(&managed).unwrap().permissions().mode() & 0o777,
        0o600
    );

    // Passing None (absence or reset) removes only the managed copy.
    sync_k3s_config(&managed, None).unwrap();
    assert!(!managed.exists());
    assert_eq!(
        fs::read_to_string(&default_cfg).unwrap(),
        "disable:\n  - servicelb\n"
    );

    // Non-NotFound removal failures (e.g. a directory/mountpoint at the managed path) are reported.
    fs::create_dir(&managed).unwrap();
    assert!(sync_k3s_config(&managed, None).is_err());
    fs::remove_dir(&managed).unwrap();

    // K3S_CONFIG_FILE is set only when host YAML is supplied.
    let mut with_cfg = Command::new(BIN);
    configure_k3s_config_env(&mut with_cfg, Some(&managed));
    assert!(
        with_cfg
            .get_envs()
            .any(|(k, v)| { k == OsStr::new("K3S_CONFIG_FILE") && v == Some(managed.as_os_str()) })
    );

    let mut without_cfg = Command::new(BIN);
    configure_k3s_config_env(&mut without_cfg, None);
    assert!(
        without_cfg
            .get_envs()
            .any(|(k, v)| k == OsStr::new("K3S_CONFIG_FILE") && v.is_none())
    );

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn running_settings_compare_normalized_json_and_json_round_trips() {
    let yaml_a = "# original comment\ndisable:\n  - traefik\nkubelet-arg: [max-pods=200]\n";
    let yaml_b = "# edited comment\ndisable: [traefik]\nkubelet-arg:\n  - max-pods=200\n";
    let yaml_c = "disable: [servicelb]\n";

    let json_a = normalize_k3s_config_yaml(yaml_a).unwrap();
    let json_b = normalize_k3s_config_yaml(yaml_b).unwrap();
    let json_c = normalize_k3s_config_yaml(yaml_c).unwrap();
    assert_eq!(json_a, json_b);
    assert_ne!(json_a, json_c);

    // Verify pure-std JSON emitter produces valid JSON matching serde_json.
    let parsed: serde_json::Value = serde_json::from_str(&json_a).unwrap();
    assert_eq!(parsed["disable"], serde_json::json!(["traefik"]));
    assert_eq!(parsed["kubelet-arg"], serde_json::json!(["max-pods=200"]));
    let special = normalize_k3s_config_yaml("node-label: ['a\"b\\c=caf\u{e9}']\n").unwrap();
    let parsed_special: serde_json::Value = serde_json::from_str(&special).unwrap();
    assert_eq!(
        parsed_special["node-label"],
        serde_json::json!(["a\"b\\c=caf\u{e9}"])
    );

    let running = (vec!["--debug".to_string()], Some(json_a));
    // Comment/formatting-only YAML edit matches.
    check_running_settings_match(&running, &["--debug".to_string()], Some(&json_b)).unwrap();
    // Changed YAML, removed YAML, or changed extra_args are refused.
    assert!(
        check_running_settings_match(&running, &["--debug".to_string()], Some(&json_c)).is_err()
    );
    assert!(check_running_settings_match(&running, &["--debug".to_string()], None).is_err());
    assert!(check_running_settings_match(&running, &[], Some(&json_b)).is_err());
}

#[test]
fn try_lock_with_deadline_emits_heartbeats_and_enforces_deadline_and_shutdown() {
    let m = Mutex::new(());
    let _held = m.lock().unwrap();

    // 1. Times out with heartbeats when lock stays held.
    let mut beats = Vec::new();
    let started = Instant::now();
    let err = try_lock_with_deadline(
        &m,
        Duration::from_millis(120),
        Duration::from_millis(35),
        "waiting for background image sync to stop",
        || false,
        &mut |msg| beats.push(msg.to_string()),
    )
    .unwrap_err();
    assert!(
        err.contains("timed out waiting for background image sync to stop"),
        "{err}"
    );
    assert!(
        beats.len() >= 2,
        "expected periodic heartbeats, got: {beats:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(2));

    // 2. Aborts immediately when shutting down.
    let err = try_lock_with_deadline(
        &m,
        Duration::from_secs(5),
        Duration::from_secs(1),
        "waiting for background image sync to stop",
        || true,
        &mut |_| {},
    )
    .unwrap_err();
    assert!(err.contains("VM is shutting down"), "{err}");

    // 3. Succeeds immediately once released.
    drop(_held);
    let _g = try_lock_with_deadline(
        &m,
        Duration::from_millis(100),
        Duration::from_millis(20),
        "waiting for background image sync to stop",
        || false,
        &mut |_| {},
    )
    .unwrap();
}

#[test]
fn silent_peer_times_out_during_initial_k8s_handshake() {
    let svc = Arc::new(K8s {
        reaper: Reaper::shared_for_tests(),
        notifier: Notifier(Arc::new(Mutex::new(File::open("/dev/null").unwrap()))),
        docker: DockerStack::default(),
        op_lock: Mutex::new(()),
        state: Mutex::new(State {
            generation: 0,
            phase: "stopped".into(),
            api_ready: false,
            error: String::new(),
            running: None,
        }),
    });
    let (_client, server) = UnixStream::pair().unwrap();
    let t = Instant::now();
    svc.serve_with_timeout(server, Duration::from_millis(25));
    assert!(t.elapsed() < Duration::from_secs(2));
}

#[test]
fn k8s_handshake_negotiates_version_and_rejects_mismatch() {
    let svc = Arc::new(K8s {
        reaper: Reaper::shared_for_tests(),
        notifier: Notifier(Arc::new(Mutex::new(File::open("/dev/null").unwrap()))),
        docker: DockerStack::default(),
        op_lock: Mutex::new(()),
        state: Mutex::new(State {
            generation: 0,
            phase: "stopped".into(),
            api_ready: false,
            error: String::new(),
            running: None,
        }),
    });

    // 1. Valid Hello -> HelloAck -> Status -> StatusInfo
    let (mut client, server) = UnixStream::pair().unwrap();
    let s1 = Arc::clone(&svc);
    let t1 = thread::spawn(move || s1.serve_with_timeout(server, Duration::from_secs(2)));
    k8s::write(
        &mut client,
        &K8sMsg::Hello {
            version: k8s::PROTOCOL_VERSION,
            capabilities: k8s::CAP_START_CONFIG,
        },
    )
    .unwrap();
    assert_eq!(
        k8s::read(&mut client).unwrap().unwrap(),
        K8sMsg::HelloAck {
            version: k8s::PROTOCOL_VERSION,
            capabilities: k8s::CAP_START_CONFIG,
        }
    );
    k8s::write(&mut client, &K8sMsg::Status).unwrap();
    assert!(matches!(
        k8s::read(&mut client).unwrap().unwrap(),
        K8sMsg::StatusInfo(_)
    ));
    t1.join().unwrap();

    // 2. Version mismatch -> Error and close
    let (mut client, server) = UnixStream::pair().unwrap();
    let s2 = Arc::clone(&svc);
    let t2 = thread::spawn(move || s2.serve_with_timeout(server, Duration::from_secs(2)));
    k8s::write(
        &mut client,
        &K8sMsg::Hello {
            version: k8s::PROTOCOL_VERSION + 1,
            capabilities: 0,
        },
    )
    .unwrap();
    match k8s::read(&mut client).unwrap().unwrap() {
        K8sMsg::Error(e) => assert!(e.contains("unsupported k8s protocol version"), "{e}"),
        other => panic!("expected Error, got {other:?}"),
    }
    t2.join().unwrap();

    // 3. Non-Hello first frame -> Error and close
    let (mut client, server) = UnixStream::pair().unwrap();
    let s3 = Arc::clone(&svc);
    let t3 = thread::spawn(move || s3.serve_with_timeout(server, Duration::from_secs(2)));
    k8s::write(&mut client, &K8sMsg::Status).unwrap();
    match k8s::read(&mut client).unwrap().unwrap() {
        K8sMsg::Error(e) => assert!(e.contains("expected K8sMsg::Hello"), "{e}"),
        other => panic!("expected Error, got {other:?}"),
    }
    t3.join().unwrap();
}
