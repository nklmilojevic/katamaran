use super::*;

#[test]
fn datastore_downgrade_is_blocked_without_modifying_datastore() {
    let dir = temp_dir("datastore-downgrade");
    let data_dir = dir.join("data");
    let data_version_file = data_dir.join(".katamaran-version");
    let bin_version_file = dir.join("bin/version");
    fs::create_dir_all(data_dir.join("server/db")).unwrap();
    fs::create_dir_all(bin_version_file.parent().unwrap()).unwrap();
    let db_file = data_dir.join("server/db/state.db");
    fs::write(&db_file, b"v1.37-datastore-bytes").unwrap();

    // Unmarked restored (or legacy) server/ on disk with an older bin/version
    // must be rejected without creating .katamaran-version or modifying data_dir.
    fs::write(&bin_version_file, "v1.32.5+k3s1\n").unwrap();
    let err =
        check_datastore_compatible(&data_dir, &data_version_file, "v1.32.5+k3s1").unwrap_err();
    assert!(err.contains("no version marker"), "{err}");
    assert!(err.contains(".katamaran-version"), "{err}");
    assert!(err.contains("kat k8s mark-version"), "{err}");
    assert!(err.contains("unmarked-cluster migration"), "{err}");
    assert!(err.contains("kat k8s reset"), "{err}");
    assert!(!data_version_file.exists());
    assert_eq!(fs::read(&db_file).unwrap(), b"v1.37-datastore-bytes");

    // Empty or whitespace-only .katamaran-version is reported as corrupt/empty
    // rather than missing, and does NOT recommend `kat k8s mark-version` (which
    // refuses to overwrite any existing marker).
    fs::write(&data_version_file, "   \n").unwrap();
    let err =
        check_datastore_compatible(&data_dir, &data_version_file, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("is empty"), "{err}");
    assert!(!err.contains("kat k8s mark-version"), "{err}");
    assert!(err.contains("kat k8s reset"), "{err}");

    // Symlinked (including dangling) .katamaran-version is also rejected as
    // non-regular rather than missing.
    fs::remove_file(&data_version_file).unwrap();
    symlink(dir.join("missing-target"), &data_version_file).unwrap();
    let err =
        check_datastore_compatible(&data_dir, &data_version_file, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("not a regular file"), "{err}");
    assert!(!err.contains("kat k8s mark-version"), "{err}");
    fs::remove_file(&data_version_file).unwrap();

    // Marked v1.37 datastore blocks minor downgrades without modifying data_dir.
    write_atomic(&data_version_file, b"v1.37.2+k3s1\n").unwrap();
    let err =
        check_datastore_compatible(&data_dir, &data_version_file, "v1.32.5+k3s1").unwrap_err();
    assert!(err.contains("v1.32.5+k3s1"), "{err}");
    assert!(err.contains("v1.37.2+k3s1"), "{err}");
    assert!(err.contains("kat k8s reset"), "{err}");
    assert!(err.contains(".katamaran-version"), "{err}");
    assert_eq!(fs::read(&db_file).unwrap(), b"v1.37-datastore-bytes");

    // Same minor (patch change) and next-minor upgrades are permitted.
    check_datastore_compatible(&data_dir, &data_version_file, "v1.37.1+k3s1").unwrap();
    check_datastore_compatible(&data_dir, &data_version_file, "v1.38.0+k3s1").unwrap();

    // Multi-minor upgrades (skipping intermediate minors) are blocked without
    // modifying data_dir, including jumping from a custom older minor to a much
    // newer pinned release.
    let err =
        check_datastore_compatible(&data_dir, &data_version_file, "v1.39.0+k3s1").unwrap_err();
    assert!(err.contains("skipping minor versions"), "{err}");
    assert!(err.contains("v1.38.x+k3s1"), "{err}");
    assert!(err.contains("kat k8s reset"), "{err}");
    assert_eq!(fs::read(&db_file).unwrap(), b"v1.37-datastore-bytes");

    // Clearing k8s_version from v1.32 to pinned v1.37 is rejected as a skipped-minor jump.
    write_atomic(&data_version_file, b"v1.32.5+k3s1\n").unwrap();
    let err =
        check_datastore_compatible(&data_dir, &data_version_file, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("skipping minor versions"), "{err}");
    assert!(err.contains("v1.33.x+k3s1"), "{err}");
    check_datastore_compatible(&data_dir, &data_version_file, "v1.33.0+k3s1").unwrap();

    // After reset removes data_dir, starting a lower minor is allowed even while
    // bin/version still records a newer installed binary.
    fs::write(&bin_version_file, "v1.37.2+k3s1\n").unwrap();
    fs::remove_dir_all(&data_dir).unwrap();
    check_datastore_compatible(&data_dir, &data_version_file, "v1.32.5+k3s1").unwrap();

    // Empty data_dir without server/ (e.g. failed pre-start) does not block switching,
    // whether or not a stale data marker exists.
    fs::create_dir_all(data_dir.join("agent/etc/cni/net.d")).unwrap();
    check_datastore_compatible(&data_dir, &data_version_file, "v1.32.5+k3s1").unwrap();
    fs::write(&data_version_file, "v1.37.2+k3s1\n").unwrap();
    check_datastore_compatible(&data_dir, &data_version_file, "v1.32.5+k3s1").unwrap();

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn startup_failure_rolls_back_data_version_only_when_datastore_untouched() {
    let dir = temp_dir("datastore-rollback");
    let data_dir = dir.join("data");
    let data_version_file = data_dir.join(".katamaran-version");
    fs::create_dir_all(data_dir.join("server/db")).unwrap();
    let db_file = data_dir.join("server/db/state.db");
    let token_file = data_dir.join("server/token");
    fs::write(&db_file, b"v1.32-state-0001").unwrap();
    fs::write(&token_file, b"cluster-token-v1").unwrap();
    // Normal k3s creates relative internal symlinks inside server/ (e.g. agent-token -> token).
    symlink("token", data_dir.join("server/agent-token")).unwrap();
    symlink("token", data_dir.join("server/node-token")).unwrap();
    fs::write(&data_version_file, "v1.32.5+k3s1\n").unwrap();

    // 1. Process exits during startup without touching server/ (even with k3s's
    // normal internal agent-token/node-token symlinks present): version marker
    // rolls back so the operator can return to v1.32.5+k3s1.
    let before = snapshot_datastore(&data_dir).unwrap();
    write_atomic(&data_version_file, b"v1.33.0+k3s1\n").unwrap();
    rollback_data_version_if_untouched(
        &data_dir,
        &data_version_file,
        Some("v1.32.5+k3s1"),
        Some(&before),
    );
    assert_eq!(
        fs::read_to_string(&data_version_file).unwrap(),
        "v1.32.5+k3s1\n"
    );
    check_datastore_compatible(&data_dir, &data_version_file, "v1.32.5+k3s1").unwrap();

    // Modifying the internal symlink's target file (server/token) IS detected.
    let before = snapshot_datastore(&data_dir).unwrap();
    write_atomic(&data_version_file, b"v1.33.0+k3s1\n").unwrap();
    fs::write(&token_file, b"cluster-token-v2").unwrap();
    rollback_data_version_if_untouched(
        &data_dir,
        &data_version_file,
        Some("v1.32.5+k3s1"),
        Some(&before),
    );
    assert_eq!(
        fs::read_to_string(&data_version_file).unwrap(),
        "v1.33.0+k3s1\n"
    );
    write_atomic(&data_version_file, b"v1.32.5+k3s1\n").unwrap();

    // 2. Process modifies state.db in place (even with identical length) before
    // exiting: version marker stays bumped and blocks returning to v1.32.5+k3s1.
    let before = snapshot_datastore(&data_dir).unwrap();
    write_atomic(&data_version_file, b"v1.33.0+k3s1\n").unwrap();
    fs::write(&db_file, b"v1.33-state-0001").unwrap();
    rollback_data_version_if_untouched(
        &data_dir,
        &data_version_file,
        Some("v1.32.5+k3s1"),
        Some(&before),
    );
    assert_eq!(
        fs::read_to_string(&data_version_file).unwrap(),
        "v1.33.0+k3s1\n"
    );
    assert!(check_datastore_compatible(&data_dir, &data_version_file, "v1.32.5+k3s1").is_err());

    // 3. Process creates a WAL file under server/db/ before exiting: marker stays bumped.
    write_atomic(&data_version_file, b"v1.32.5+k3s1\n").unwrap();
    let before = snapshot_datastore(&data_dir).unwrap();
    write_atomic(&data_version_file, b"v1.33.0+k3s1\n").unwrap();
    fs::write(data_dir.join("server/db/state.db-wal"), b"wal-frame").unwrap();
    rollback_data_version_if_untouched(
        &data_dir,
        &data_version_file,
        Some("v1.32.5+k3s1"),
        Some(&before),
    );
    assert_eq!(
        fs::read_to_string(&data_version_file).unwrap(),
        "v1.33.0+k3s1\n"
    );

    // 4. Missing pre-spawn snapshot fails safe and keeps the updated marker.
    write_atomic(&data_version_file, b"v1.34.0+k3s1\n").unwrap();
    rollback_data_version_if_untouched(&data_dir, &data_version_file, Some("v1.33.0+k3s1"), None);
    assert_eq!(
        fs::read_to_string(&data_version_file).unwrap(),
        "v1.34.0+k3s1\n"
    );

    // 5. Symlinked server/db (or server itself, or state.db) fails closed so writes
    // through the symlink cannot bypass the downgrade guard.
    let external_db = dir.join("external-db");
    fs::create_dir_all(&external_db).unwrap();
    let external_state = external_db.join("state.db");
    fs::write(&external_state, b"v1.32-external").unwrap();
    fs::remove_dir_all(data_dir.join("server/db")).unwrap();
    symlink(&external_db, data_dir.join("server/db")).unwrap();
    write_atomic(&data_version_file, b"v1.32.5+k3s1\n").unwrap();
    let symlink_before = snapshot_datastore(&data_dir);
    assert!(
        symlink_before.is_err(),
        "symlinked server/db must fail closed"
    );
    write_atomic(&data_version_file, b"v1.33.0+k3s1\n").unwrap();
    fs::write(&external_state, b"v1.33-external").unwrap();
    rollback_data_version_if_untouched(
        &data_dir,
        &data_version_file,
        Some("v1.32.5+k3s1"),
        symlink_before.ok().as_ref(),
    );
    assert_eq!(
        fs::read_to_string(&data_version_file).unwrap(),
        "v1.33.0+k3s1\n"
    );
    assert!(check_datastore_compatible(&data_dir, &data_version_file, "v1.32.5+k3s1").is_err());

    // Symlinked state.db file inside a real server/db directory also fails closed.
    fs::remove_file(data_dir.join("server/db")).unwrap();
    fs::create_dir_all(data_dir.join("server/db")).unwrap();
    symlink(&external_state, data_dir.join("server/db/state.db")).unwrap();
    assert!(
        snapshot_datastore(&data_dir).is_err(),
        "symlinked state.db must fail closed"
    );

    // Dangling symlink inside server/ also fails closed.
    fs::remove_file(data_dir.join("server/db/state.db")).unwrap();
    symlink(
        dir.join("does-not-exist"),
        data_dir.join("server/db/state.db"),
    )
    .unwrap();
    assert!(
        snapshot_datastore(&data_dir).is_err(),
        "dangling symlink inside server/ must fail closed"
    );

    // Symlinked server/ itself also fails closed.
    let external_server = dir.join("external-server");
    fs::create_dir_all(external_server.join("db")).unwrap();
    fs::write(external_server.join("db/state.db"), b"v1.32-server").unwrap();
    fs::remove_dir_all(data_dir.join("server")).unwrap();
    symlink(&external_server, data_dir.join("server")).unwrap();
    assert!(
        snapshot_datastore(&data_dir).is_err(),
        "symlinked server/ must fail closed"
    );

    // 6. Fresh data_dir without server/: removes marker if server/ stays absent,
    // keeps marker if k3s created server/ before exiting.
    fs::remove_dir_all(&data_dir).unwrap();
    fs::create_dir_all(&data_dir).unwrap();
    let before = snapshot_datastore(&data_dir).unwrap();
    assert_eq!(before, DatastoreSnapshot::Absent);
    write_atomic(&data_version_file, b"v1.37.2+k3s1\n").unwrap();
    rollback_data_version_if_untouched(&data_dir, &data_version_file, None, Some(&before));
    assert!(!data_version_file.exists());

    write_atomic(&data_version_file, b"v1.37.2+k3s1\n").unwrap();
    fs::create_dir_all(data_dir.join("server")).unwrap();
    rollback_data_version_if_untouched(&data_dir, &data_version_file, None, Some(&before));
    assert_eq!(
        fs::read_to_string(&data_version_file).unwrap(),
        "v1.37.2+k3s1\n"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn mark_datastore_version_migrates_pre_tracking_datastore_for_pinned_upgrade() {
    let dir = temp_dir("mark-datastore-version");
    let data_dir = dir.join("data");
    let data_version_file = data_dir.join(".katamaran-version");
    let bin_version_file = dir.join("bin/version");
    fs::create_dir_all(bin_version_file.parent().unwrap()).unwrap();
    fs::write(&bin_version_file, "v1.37.2+k3s1\n").unwrap();

    // 1. Fails when no datastore exists yet.
    let err = mark_datastore_version_at(&data_dir, &data_version_file, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("no existing cluster datastore"), "{err}");

    // 2. Pre-tracking datastore (server/ exists, no .katamaran-version, same pinned
    // v1.37.2+k3s1 in bin/version) is initially rejected without inference.
    fs::create_dir_all(data_dir.join("server/db")).unwrap();
    fs::write(data_dir.join("server/db/state.db"), b"pre-tracking-v1.37").unwrap();
    assert!(check_datastore_compatible(&data_dir, &data_version_file, "v1.37.2+k3s1").is_err());
    assert!(!data_version_file.exists());

    // 3. Invalid or unsupported release tags are rejected without writing a marker.
    for bad in [
        "",
        "latest",
        "v1.30.9+k3s1",
        "v1.37.2+k3s1\n",
        " v1.37.2+k3s1",
        "v2.0.0+k3s1",
    ] {
        assert!(
            mark_datastore_version_at(&data_dir, &data_version_file, bad).is_err(),
            "{bad:?}"
        );
    }
    assert!(!data_version_file.exists());

    // 4. Explicit migration writes the verified pinned tag with mode 0600 and
    // unblocks starting the same pinned release while still blocking downgrades.
    mark_datastore_version_at(&data_dir, &data_version_file, "v1.37.2+k3s1").unwrap();
    assert_eq!(
        fs::read_to_string(&data_version_file).unwrap(),
        "v1.37.2+k3s1\n"
    );
    assert_eq!(
        fs::symlink_metadata(&data_version_file)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    check_datastore_compatible(&data_dir, &data_version_file, "v1.37.2+k3s1").unwrap();
    assert!(check_datastore_compatible(&data_dir, &data_version_file, "v1.32.5+k3s1").is_err());

    // 5. Refuses to overwrite an existing marker (populated, empty, or symlinked).
    let err = mark_datastore_version_at(&data_dir, &data_version_file, "v1.32.5+k3s1").unwrap_err();
    assert!(err.contains("already exists"), "{err}");
    assert_eq!(
        fs::read_to_string(&data_version_file).unwrap(),
        "v1.37.2+k3s1\n"
    );

    fs::write(&data_version_file, "  \n").unwrap();
    let err = mark_datastore_version_at(&data_dir, &data_version_file, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("already exists (empty)"), "{err}");

    fs::remove_file(&data_version_file).unwrap();
    let target = dir.join("other-file");
    symlink(&target, &data_version_file).unwrap();
    let err = mark_datastore_version_at(&data_dir, &data_version_file, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("already exists (not a regular file)"), "{err}");
    assert!(!target.exists());

    let _ = fs::remove_dir_all(&dir);
}

fn run_test_cmd(cmd: &mut Command) -> Result<(i32, String), String> {
    let out = cmd.output().map_err(|e| e.to_string())?;
    let code = out.status.code().unwrap_or(-1);
    Ok((code, String::from_utf8_lossy(&out.stdout).into_owned()))
}

fn test_scratch_root() -> PathBuf {
    std::env::temp_dir().join(format!("kat-init-state-db-scratch-{}", std::process::id()))
}

fn with_test_probe<T>(f: impl FnOnce(&StateDbProbe<'_>) -> T) -> T {
    let scratch_root = test_scratch_root();
    f(&StateDbProbe {
        sqlite3_bin: Path::new(SQLITE3_BIN),
        scratch_root: &scratch_root,
        max_copy_bytes: STATE_DB_MAX_SCRATCH_BYTES,
    })
}

fn check_datastore_compatible(
    data_dir: &Path,
    data_version_file: &Path,
    target_version: &str,
) -> Result<(), String> {
    with_test_probe(|probe| {
        check_datastore_compatible_with(
            data_dir,
            data_version_file,
            target_version,
            probe,
            run_test_cmd,
        )
    })
}

fn mark_datastore_version_at(
    data_dir: &Path,
    data_version_file: &Path,
    version: &str,
) -> Result<(), String> {
    with_test_probe(|probe| {
        mark_datastore_version_at_with(data_dir, data_version_file, version, probe, run_test_cmd)
    })
}

fn push_proto_varint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let mut b = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            b |= 0x80;
        }
        out.push(b);
        if v == 0 {
            break;
        }
    }
}

fn push_proto_bytes(out: &mut Vec<u8>, field: u32, bytes: &[u8]) {
    push_proto_varint(out, (u64::from(field) << 3) | 2);
    push_proto_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn encode_k8s_node_proto(kubelet_version: &str) -> Vec<u8> {
    let mut node_info = Vec::new();
    push_proto_bytes(&mut node_info, 1, b"machine-id-123");
    push_proto_bytes(&mut node_info, 4, b"6.18.64");
    push_proto_bytes(&mut node_info, 6, b"containerd://2.0.0");
    push_proto_bytes(&mut node_info, 7, kubelet_version.as_bytes());
    push_proto_bytes(&mut node_info, 9, b"linux");
    push_proto_bytes(&mut node_info, 10, b"arm64");

    let mut node_status = Vec::new();
    push_proto_bytes(&mut node_status, 3, b"Running");
    push_proto_bytes(&mut node_status, 7, &node_info);

    let mut node = Vec::new();
    push_proto_bytes(&mut node, 1, b"\x0a\x09katamaran");
    push_proto_bytes(&mut node, 3, &node_status);

    let mut type_meta = Vec::new();
    push_proto_bytes(&mut type_meta, 1, b"v1");
    push_proto_bytes(&mut type_meta, 2, b"Node");

    let mut unknown = Vec::new();
    push_proto_bytes(&mut unknown, 1, &type_meta);
    push_proto_bytes(&mut unknown, 2, &node);

    let mut out = Vec::with_capacity(4 + unknown.len());
    out.extend_from_slice(b"k8s\0");
    out.extend_from_slice(&unknown);
    out
}

fn hex_upper(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push_str(&format!("{b:02X}"));
    }
    s
}

fn sqlite_exec(db: &Path, sql: &str) {
    let out = Command::new(SQLITE3_BIN)
        .args(["-bail", "-batch"])
        .arg(db)
        .arg(sql)
        .output()
        .expect("run sqlite3");
    assert!(
        out.status.success(),
        "sqlite3 failed ({}): {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn extracts_kubelet_version_only_from_k8s_protobuf_nodes() {
    let proto = encode_k8s_node_proto("v1.37.2+k3s1");
    assert_eq!(
        extract_kubelet_version_from_node_blob(&proto).as_deref(),
        Some("v1.37.2+k3s1")
    );

    // Explicit protobuf contentType inside runtime.Unknown.
    let mut with_ct = proto.clone();
    push_proto_bytes(&mut with_ct, 4, b"application/vnd.kubernetes.protobuf");
    assert_eq!(
        extract_kubelet_version_from_node_blob(&with_ct).as_deref(),
        Some("v1.37.2+k3s1")
    );

    // JSON (plain or inside the envelope) is not an encoding kube-apiserver uses
    // for core types in kine, so it is rejected rather than parsed.
    let json = br#"{"apiVersion":"v1","kind":"Node","status":{"nodeInfo":{"kubeletVersion":"v1.32.5+k3s1"}}}"#;
    assert_eq!(extract_kubelet_version_from_node_blob(json), None);
    let mut unknown_json = b"k8s\0".to_vec();
    let mut type_meta = Vec::new();
    push_proto_bytes(&mut type_meta, 1, b"v1");
    push_proto_bytes(&mut type_meta, 2, b"Node");
    push_proto_bytes(&mut unknown_json, 1, &type_meta);
    push_proto_bytes(&mut unknown_json, 2, json);
    push_proto_bytes(&mut unknown_json, 4, b"application/json");
    assert_eq!(extract_kubelet_version_from_node_blob(&unknown_json), None);

    // Non-empty contentEncoding, wrong kind, truncated protobuf, or missing field fail closed.
    let mut compressed = proto.clone();
    push_proto_bytes(&mut compressed, 3, b"gzip");
    assert_eq!(extract_kubelet_version_from_node_blob(&compressed), None);

    let wrong_kind = encode_k8s_node_proto("v1.37.2+k3s1")
        .windows(4)
        .position(|w| w == b"Node")
        .map(|i| {
            let mut b = encode_k8s_node_proto("v1.37.2+k3s1");
            b[i..i + 4].copy_from_slice(b"Pods");
            b
        })
        .unwrap();
    assert_eq!(extract_kubelet_version_from_node_blob(&wrong_kind), None);

    assert_eq!(
        extract_kubelet_version_from_node_blob(&proto[..proto.len() - 3]),
        None
    );
    assert_eq!(extract_kubelet_version_from_node_blob(b"not-k8s"), None);
}

#[test]
fn unmarked_state_db_enables_seamless_upgrade_and_blocks_downgrade_without_mutation() {
    assert!(
        Path::new(SQLITE3_BIN).is_file(),
        "{SQLITE3_BIN} must be installed in the Linux test environment"
    );

    let dir = temp_dir("state-db-detection");
    let data_dir = dir.join("data");
    let data_version_file = data_dir.join(".katamaran-version");
    let db_dir = data_dir.join("server/db");
    fs::create_dir_all(&db_dir).unwrap();
    let db_path = db_dir.join("state.db");

    let v32 = hex_upper(&encode_k8s_node_proto("v1.32.5+k3s1"));
    let v37 = hex_upper(&encode_k8s_node_proto("v1.37.2+k3s1"));
    let v38 = hex_upper(&encode_k8s_node_proto("v1.38.0+k3s1"));

    // 1. Pre-tracking v1.37.2+k3s1 datastore (no .katamaran-version), plus an older
    // deleted node row that must be ignored because its head revision has deleted=1.
    sqlite_exec(
            &db_path,
            &format!(
                "CREATE TABLE kine (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT,
                    created INTEGER,
                    deleted INTEGER,
                    create_revision INTEGER,
                    prev_revision INTEGER,
                    lease INTEGER,
                    value BLOB,
                    old_value BLOB
                );
                CREATE INDEX kine_name_id_index ON kine (name, id);
                INSERT INTO kine (name, deleted, value) VALUES ('/registry/minions/old-node', 0, X'{v32}');
                INSERT INTO kine (name, deleted, value) VALUES ('/registry/minions/old-node', 1, X'');
                INSERT INTO kine (name, deleted, value) VALUES ('/registry/minions/katamaran', 0, X'{v37}');"
            ),
        );

    let before = snapshot_datastore(&data_dir).unwrap();
    // Seamless start on the unchanged pinned build and 1-minor upgrade both pass.
    check_datastore_compatible(&data_dir, &data_version_file, "v1.37.2+k3s1").unwrap();
    check_datastore_compatible(&data_dir, &data_version_file, "v1.38.0+k3s1").unwrap();
    // Downgrade and skipped-minor jump are both blocked without modifying server/.
    let err =
        check_datastore_compatible(&data_dir, &data_version_file, "v1.32.5+k3s1").unwrap_err();
    assert!(err.contains("v1.32.5+k3s1"), "{err}");
    assert!(err.contains("v1.37.2+k3s1"), "{err}");
    let err =
        check_datastore_compatible(&data_dir, &data_version_file, "v1.39.0+k3s1").unwrap_err();
    assert!(err.contains("skipping minor versions"), "{err}");
    // A trusted pre-tracking node record cannot be re-marked (e.g. as v1.39 to
    // skip a minor).
    let err = mark_datastore_version_at(&data_dir, &data_version_file, "v1.39.0+k3s1").unwrap_err();
    assert!(err.contains("already accepts without a marker"), "{err}");
    assert_eq!(snapshot_datastore(&data_dir).unwrap(), before);
    assert!(!data_version_file.exists());

    // 2. A node version that no pre-tracking release ran (v1.38.0+k3s1) is only a
    // lower bound: it authorizes neither the pinned build nor its own release, and
    // blocks `mark-version` with a lower minor.
    sqlite_exec(
        &db_path,
        &format!(
            "INSERT INTO kine (name, deleted, value) VALUES ('/registry/minions/katamaran', 0, X'{v38}');"
        ),
    );
    for target in ["v1.37.2+k3s1", "v1.38.0+k3s1"] {
        let err = check_datastore_compatible(&data_dir, &data_version_file, target).unwrap_err();
        assert!(err.contains("reports k3s v1.38.0+k3s1"), "{err}");
        assert!(err.contains("lower bound"), "{err}");
        assert!(err.contains("kat k8s mark-version"), "{err}");
    }
    let err = mark_datastore_version_at(&data_dir, &data_version_file, "v1.37.2+k3s1").unwrap_err();
    assert!(
        err.contains("state.db already records newer k3s v1.38.0+k3s1"),
        "{err}"
    );

    // 3. WAL-mode state.db with the pre-tracking v1.37.2+k3s1 node ONLY in an
    // uncheckpointed state.db-wal (main file still says v1.32.5+k3s1): detection reads
    // the WAL from a tmpfs-style scratch copy without modifying server/db/ and cleans up.
    let wal_src = dir.join("wal-src");
    fs::create_dir_all(&wal_src).unwrap();
    let wal_src_db = wal_src.join("state.db");
    sqlite_exec(
            &wal_src_db,
            &format!(
                "PRAGMA journal_mode=WAL;
                CREATE TABLE kine (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, deleted INTEGER, value BLOB);
                CREATE INDEX kine_name_id_index ON kine (name, id);
                INSERT INTO kine (name, deleted, value) VALUES ('/registry/minions/katamaran', 0, X'{v32}');"
            ),
        );
    // Hold an open read transaction while appending v1.37 so it remains uncheckpointed in -wal.
    let mut reader = Command::new(SQLITE3_BIN)
        .arg(&wal_src_db)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    {
        let stdin = reader.stdin.as_mut().unwrap();
        writeln!(stdin, "BEGIN;").unwrap();
        writeln!(stdin, "SELECT count(*) FROM kine;").unwrap();
        stdin.flush().unwrap();
        let mut line = String::new();
        let mut stdout = BufReader::new(reader.stdout.take().unwrap());
        stdout.read_line(&mut line).unwrap();
        assert_eq!(line.trim(), "1");
    }
    sqlite_exec(
            &wal_src_db,
            &format!(
                "PRAGMA wal_autocheckpoint=0;
                INSERT INTO kine (name, deleted, value) VALUES ('/registry/minions/katamaran', 0, X'{v37}');"
            ),
        );

    let wal_root = dir.join("wal-case");
    let wal_data = wal_root.join("data");
    let wal_marker = wal_data.join(".katamaran-version");
    let wal_db_dir = wal_data.join("server/db");
    fs::create_dir_all(&wal_db_dir).unwrap();
    fs::copy(&wal_src_db, wal_db_dir.join("state.db")).unwrap();
    fs::copy(
        wal_src.join("state.db-wal"),
        wal_db_dir.join("state.db-wal"),
    )
    .unwrap();
    drop(reader.stdin.take());
    let _ = reader.wait();
    assert!(
        fs::metadata(wal_db_dir.join("state.db-wal")).unwrap().len() > 0,
        "state.db-wal must be non-empty"
    );

    // Confirm main state.db alone (immutable=1) still has only v1.32, proving v1.37
    // lives strictly in state.db-wal.
    let imm_out = Command::new(SQLITE3_BIN)
        .args([
            "-bail",
            "-batch",
            "-noheader",
            "-list",
            "-safe",
            &format!(
                "file:{}?immutable=1",
                encode_sqlite_uri_path(&wal_db_dir.join("state.db"))
            ),
            "SELECT hex(value) FROM kine ORDER BY id DESC LIMIT 1;",
        ])
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&imm_out.stdout).trim(),
        v32,
        "v1.37 row must reside solely in uncheckpointed state.db-wal"
    );

    let wal_before = snapshot_datastore(&wal_data).unwrap();
    check_datastore_compatible(&wal_data, &wal_marker, "v1.37.2+k3s1").unwrap();
    check_datastore_compatible(&wal_data, &wal_marker, "v1.38.0+k3s1").unwrap();
    assert_eq!(snapshot_datastore(&wal_data).unwrap(), wal_before);
    assert!(!wal_db_dir.join("state.db-shm").exists());
    // No inspection copy is ever placed beside the datastore, and the scratch
    // copy under the scratch root is removed after inspection.
    let leftover_scratch: Vec<_> = fs::read_dir(&wal_root)
        .unwrap()
        .chain(fs::read_dir(test_scratch_root()).unwrap())
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with(".state-db-inspect.")
        })
        .collect();
    assert!(leftover_scratch.is_empty(), "{leftover_scratch:?}");

    // 4. A non-pre-tracking version (v1.36.4+k3s1) is a lower bound only, even for
    // its own release.
    let json_data = dir.join("lower-bound-case/data");
    let json_marker = json_data.join(".katamaran-version");
    fs::create_dir_all(json_data.join("server/db")).unwrap();
    let json_blob = hex_upper(&encode_k8s_node_proto("v1.36.4+k3s1"));
    sqlite_exec(
            &json_data.join("server/db/state.db"),
            &format!(
                "CREATE TABLE kine (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, deleted INTEGER, value BLOB);
                INSERT INTO kine (name, deleted, value) VALUES ('/registry/minions/katamaran', 0, X'{json_blob}');"
            ),
        );
    for target in ["v1.36.4+k3s1", "v1.37.2+k3s1"] {
        let err = check_datastore_compatible(&json_data, &json_marker, target).unwrap_err();
        assert!(err.contains("reports k3s v1.36.4+k3s1"), "{err}");
    }
    let err = mark_datastore_version_at(&json_data, &json_marker, "v1.35.0+k3s1").unwrap_err();
    assert!(err.contains("newer k3s v1.36.4+k3s1"), "{err}");
    assert!(!json_marker.exists());

    // 5. Fail-closed cases (conflicting live node minors, malicious VIEW kine,
    // symlinked state.db, missing sqlite3) fall back to missing_datastore_version_error.
    sqlite_exec(
        &json_data.join("server/db/state.db"),
        &format!(
            "INSERT INTO kine (name, deleted, value) VALUES ('/registry/minions/node2', 0, X'{v37}');"
        ),
    );
    let err = check_datastore_compatible(&json_data, &json_marker, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("no version marker"), "{err}");
    assert!(err.contains("kat k8s mark-version"), "{err}");

    let view_data = dir.join("view-case/data");
    let view_marker = view_data.join(".katamaran-version");
    fs::create_dir_all(view_data.join("server/db")).unwrap();
    sqlite_exec(
        &view_data.join("server/db/state.db"),
        &format!(
            "CREATE TABLE backing (id INTEGER PRIMARY KEY, name TEXT, deleted INTEGER, value BLOB);
                INSERT INTO backing VALUES (1, '/registry/minions/katamaran', 0, X'{v37}');
                CREATE VIEW kine AS SELECT * FROM backing;"
        ),
    );
    let err = check_datastore_compatible(&view_data, &view_marker, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("no version marker"), "{err}");

    let sym_data = dir.join("sym-case/data");
    let sym_marker = sym_data.join(".katamaran-version");
    fs::create_dir_all(sym_data.join("server/db")).unwrap();
    symlink(&db_path, sym_data.join("server/db/state.db")).unwrap();
    let err = check_datastore_compatible(&sym_data, &sym_marker, "v1.38.0+k3s1").unwrap_err();
    assert!(err.contains("no version marker"), "{err}");

    let scratch_root = test_scratch_root();
    let err = check_datastore_compatible_with(
        &data_dir,
        &data_version_file,
        "v1.38.0+k3s1",
        &StateDbProbe {
            sqlite3_bin: Path::new("/nonexistent/sqlite3"),
            scratch_root: &scratch_root,
            max_copy_bytes: STATE_DB_MAX_SCRATCH_BYTES,
        },
        run_test_cmd,
    )
    .unwrap_err();
    assert!(err.contains("no version marker"), "{err}");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn failed_version_publish_restores_prior_marker_and_stamp() {
    let dir = temp_dir("publish-restore");
    let data_dir = dir.join("data");
    let marker = data_dir.join(".katamaran-version");
    fs::create_dir_all(data_dir.join("server/db")).unwrap();
    write_atomic(&marker, b"v1.37.2+k3s1\n").unwrap();
    write_server_version_stamp(&data_dir, "v1.37.2+k3s1").unwrap();
    let restore = || {
        restore_data_version(&marker, Some("v1.37.2+k3s1"));
        restore_server_version_stamp(&data_dir, Some("v1.37.2+k3s1"));
    };
    // The marker rename succeeds but its directory sync "fails": the new tag was
    // already visible, so it must be rolled back.
    let err = publish_version_files(
        &data_dir,
        &marker,
        "v1.38.0+k3s1",
        true,
        true,
        |p, b| {
            write_atomic(p, b)?;
            Err("sync failed".into())
        },
        restore,
    )
    .unwrap_err();
    assert_eq!(err, "sync failed");
    assert_eq!(fs::read_to_string(&marker).unwrap(), "v1.37.2+k3s1\n");
    assert_eq!(
        fs::read_to_string(server_version_stamp(&data_dir)).unwrap(),
        "v1.37.2+k3s1\n"
    );
    // A stamp failure after the marker was published also restores both.
    fs::remove_dir_all(data_dir.join("server/db")).unwrap();
    fs::write(data_dir.join("server/db"), "not a dir").unwrap();
    assert!(
        publish_version_files(
            &data_dir,
            &marker,
            "v1.38.0+k3s1",
            true,
            true,
            write_atomic,
            || restore_data_version(&marker, Some("v1.37.2+k3s1")),
        )
        .is_err()
    );
    assert_eq!(fs::read_to_string(&marker).unwrap(), "v1.37.2+k3s1\n");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn strict_parsing_rejects_malformed_recorded_versions() {
    for v in [
        "v1.37.2+k3sgarbage",
        "v1.37.2+k3s",
        "v1.037.2+k3s1",
        " v1.37.2+k3s1",
        "1.37.2+k3s1",
    ] {
        assert_eq!(parse_k3s_minor(v), None, "{v}");
    }
    assert_eq!(parse_k3s_minor("v1.37.2+k3s1"), Some((1, 37)));
    let dir = temp_dir("strict-marker");
    let data_dir = dir.join("data");
    let marker = data_dir.join(".katamaran-version");
    fs::create_dir_all(data_dir.join("server/db")).unwrap();
    fs::write(&marker, "v1.37.2+k3sgarbage\n").unwrap();
    let err = check_datastore_compatible(&data_dir, &marker, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("invalid k3s version"), "{err}");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn checkpointed_state_db_is_read_in_place_regardless_of_copy_limit() {
    assert!(Path::new(SQLITE3_BIN).is_file());
    let dir = temp_dir("immutable-probe");
    let data_dir = dir.join("data");
    let db_dir = data_dir.join("server/db");
    fs::create_dir_all(&db_dir).unwrap();
    let v37 = hex_upper(&encode_k8s_node_proto("v1.37.2+k3s1"));
    sqlite_exec(
            &db_dir.join("state.db"),
            &format!(
                "CREATE TABLE kine (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, deleted INTEGER, value BLOB);
                INSERT INTO kine (name, deleted, value) VALUES ('/registry/minions/katamaran', 0, X'{v37}');"
            ),
        );
    let scratch_root = test_scratch_root();
    // A 1-byte copy limit would reject any copy; the checkpointed database is read
    // in place, so a datastore larger than the copy limit still migrates.
    let probe = StateDbProbe {
        sqlite3_bin: Path::new(SQLITE3_BIN),
        scratch_root: &scratch_root,
        max_copy_bytes: 1,
    };
    let before = snapshot_datastore(&data_dir).unwrap();
    assert_eq!(
        detect_datastore_version_from_state_db_with(&data_dir, &probe, run_test_cmd).as_deref(),
        Some("v1.37.2+k3s1")
    );
    assert_eq!(snapshot_datastore(&data_dir).unwrap(), before);
    assert!(!db_dir.join("state.db-shm").exists());
    assert!(!db_dir.join("state.db-wal").exists());
    // With uncheckpointed WAL content, the copy limit applies and detection fails closed.
    fs::write(db_dir.join("state.db-wal"), b"x").unwrap();
    assert_eq!(
        detect_datastore_version_from_state_db_with(&data_dir, &probe, run_test_cmd),
        None
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn unreaped_k3s_blocks_datastore_operations_until_it_exits() {
    // Tracked by the child's own exit signal, not a pid lookup that a reused
    // pid could satisfy.
    let (tx, rx) = mpsc::channel::<i32>();
    note_unreaped_k3s(4242, move || rx.try_recv().is_ok());
    let err = ensure_no_unreaped_k3s().unwrap_err();
    assert!(err.contains("pid 4242"), "{err}");
    assert!(ensure_no_unreaped_k3s().is_err());
    tx.send(0).unwrap();
    ensure_no_unreaped_k3s().unwrap();
    assert!(UNREAPED_K3S.lock().unwrap().is_none());
    ensure_no_unreaped_k3s().unwrap();
}

#[test]
fn bounded_copy_refuses_files_over_budget() {
    let dir = temp_dir("bounded-copy");
    let src = dir.join("src");
    fs::write(&src, vec![0u8; 100]).unwrap();
    let mut budget = 99;
    assert!(copy_regular_file_bounded(&src, &dir.join("small"), &mut budget).is_err());
    let mut budget = 150;
    copy_regular_file_bounded(&src, &dir.join("ok"), &mut budget).unwrap();
    assert_eq!(budget, 50);
    assert_eq!(fs::read(dir.join("ok")).unwrap().len(), 100);
    let link = dir.join("link");
    symlink(&src, &link).unwrap();
    assert!(copy_regular_file_bounded(&link, &dir.join("via-link"), &mut 1000).is_err());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn path_resolves_rootfs_nft_for_oldest_supported_k3s() {
    // k3s prepends its own bin dir; when that lacks `nft` (k3s v1.31.0-v1.31.5),
    // kube-proxy's nftables mode must find the rootfs nftables package's binary.
    assert!(PATH.split(':').any(|d| d == "/usr/sbin"), "{PATH}");
    let rootfs = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../guest/rootfs/build.sh"
    ));
    let packages = rootfs
        .split("PACKAGES=\"")
        .nth(1)
        .and_then(|r| r.split('"').next())
        .expect("PACKAGES list in guest/rootfs/build.sh");
    for pkg in ["nftables", "sqlite"] {
        assert!(
            packages.split_whitespace().any(|p| p == pkg),
            "guest rootfs must ship {pkg}: {packages}"
        );
    }
    assert_eq!(validate_k3s_release_tag("v1.31.0+k3s1"), Ok(()));
    assert!(validate_k3s_release_tag("v1.30.9+k3s1").is_err());
    assert!(validate_k3s_release_tag("v1.037.2+k3s1").is_err());
    assert!(validate_k3s_release_tag("v1.37.0+k3s1").is_ok());
}

#[test]
fn server_stamp_outranks_stale_node_record_and_is_ignored_by_snapshots() {
    assert!(Path::new(SQLITE3_BIN).is_file());
    let dir = temp_dir("server-stamp");
    let data_dir = dir.join("data");
    let marker = data_dir.join(".katamaran-version");
    let db_dir = data_dir.join("server/db");
    fs::create_dir_all(&db_dir).unwrap();
    let v37 = hex_upper(&encode_k8s_node_proto("v1.37.2+k3s1"));
    sqlite_exec(
            &db_dir.join("state.db"),
            &format!(
                "CREATE TABLE kine (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, deleted INTEGER, value BLOB);
                INSERT INTO kine (name, deleted, value) VALUES ('/registry/minions/katamaran', 0, X'{v37}');"
            ),
        );

    // Writing the stamp does not count as a datastore change for rollback.
    let before = snapshot_datastore(&data_dir).unwrap();
    write_server_version_stamp(&data_dir, "v1.38.0+k3s1").unwrap();
    assert_eq!(snapshot_datastore(&data_dir).unwrap(), before);

    // A server/ backup without its marker, taken after a v1.38 server opened it but
    // before its kubelet reported status: the node record still says the pre-tracking
    // pin, but the stamp that travels with server/ blocks the older build.
    let err = check_datastore_compatible(&data_dir, &marker, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("v1.38.0+k3s1"), "{err}");
    check_datastore_compatible(&data_dir, &marker, "v1.38.0+k3s1").unwrap();
    // mark-version cannot override a stamp in either direction.
    for v in ["v1.37.2+k3s1", "v1.39.0+k3s1"] {
        let err = mark_datastore_version_at(&data_dir, &marker, v).unwrap_err();
        assert!(err.contains("already records"), "{err}");
        assert!(err.contains("v1.38.0+k3s1"), "{err}");
    }
    assert!(!marker.exists());

    // An untouched failed upgrade restores each file to its prior state: with no
    // outer marker and an existing v1.37 stamp, a failed v1.38 start leaves v1.37
    // admissible, and a stamp that did not exist before is removed again.
    restore_server_version_stamp(&data_dir, Some("v1.37.2+k3s1"));
    let before = snapshot_datastore(&data_dir).unwrap();
    write_server_version_stamp(&data_dir, "v1.38.0+k3s1").unwrap();
    rollback_versions_if_untouched(&data_dir, Some(&before), || {
        restore_server_version_stamp(&data_dir, Some("v1.37.2+k3s1"));
    });
    check_datastore_compatible(&data_dir, &marker, "v1.37.2+k3s1").unwrap();
    restore_server_version_stamp(&data_dir, None);
    assert!(!server_version_stamp(&data_dir).exists());
    // Without a stamp, the pre-tracking node record is accepted again.
    check_datastore_compatible(&data_dir, &marker, "v1.37.2+k3s1").unwrap();

    // A touched datastore keeps the updated stamp.
    let before = snapshot_datastore(&data_dir).unwrap();
    write_server_version_stamp(&data_dir, "v1.38.0+k3s1").unwrap();
    fs::write(db_dir.join("state.db-touched"), "x").unwrap();
    rollback_versions_if_untouched(&data_dir, Some(&before), || {
        restore_server_version_stamp(&data_dir, None);
    });
    assert!(check_datastore_compatible(&data_dir, &marker, "v1.37.2+k3s1").is_err());
    fs::remove_file(db_dir.join("state.db-touched")).unwrap();

    // With both files present, the newer minor wins either way round.
    restore_server_version_stamp(&data_dir, Some("v1.38.0+k3s1"));
    fs::write(&marker, "v1.37.2+k3s1\n").unwrap();
    let err = check_datastore_compatible(&data_dir, &marker, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("v1.38.0+k3s1"), "{err}");
    check_datastore_compatible(&data_dir, &marker, "v1.38.0+k3s1").unwrap();
    fs::write(&marker, "v1.38.0+k3s1\n").unwrap();
    restore_server_version_stamp(&data_dir, Some("v1.37.2+k3s1"));
    assert!(check_datastore_compatible(&data_dir, &marker, "v1.37.2+k3s1").is_err());
    check_datastore_compatible(&data_dir, &marker, "v1.38.0+k3s1").unwrap();
    fs::remove_file(&marker).unwrap();

    // The node record is a lower bound even with a marker and stamp: data last
    // run by v1.37.2 (e.g. an older katamaran after a rollback) refuses v1.36.
    fs::write(&marker, "v1.36.4+k3s1\n").unwrap();
    restore_server_version_stamp(&data_dir, Some("v1.36.4+k3s1"));
    let err = check_datastore_compatible(&data_dir, &marker, "v1.36.4+k3s1").unwrap_err();
    assert!(err.contains("v1.37.2+k3s1"), "{err}");
    check_datastore_compatible(&data_dir, &marker, "v1.37.2+k3s1").unwrap();
    check_datastore_compatible(&data_dir, &marker, "v1.38.0+k3s1").unwrap();
    fs::remove_file(&marker).unwrap();

    // An invalid stamp fails closed the same way in start and mark-version.
    fs::write(server_version_stamp(&data_dir), "garbage\n").unwrap();
    let err = check_datastore_compatible(&data_dir, &marker, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("invalid k3s version"), "{err}");
    let err = mark_datastore_version_at(&data_dir, &marker, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("not a valid version stamp"), "{err}");
    assert!(err.contains("kat k8s reset"), "{err}");

    // An invalid marker beside a valid stamp fails closed too.
    restore_server_version_stamp(&data_dir, Some("v1.37.2+k3s1"));
    fs::write(&marker, "v1.39\n").unwrap();
    let err = check_datastore_compatible(&data_dir, &marker, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("invalid k3s version \"v1.39\""), "{err}");
    fs::remove_file(&marker).unwrap();

    // An empty stamp fails closed instead of falling back to the node record.
    fs::write(server_version_stamp(&data_dir), "").unwrap();
    let err = check_datastore_compatible(&data_dir, &marker, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("is empty"), "{err}");

    // A datastore created during this start is stamped as soon as k3s creates
    // server/db/, so a backup after the first shutdown carries the version even if
    // the node record is stale.
    let new_data = dir.join("new/data");
    let new_marker = new_data.join(".katamaran-version");
    let mut pending = true;
    stamp_new_datastore(&new_data, "v1.38.0+k3s1", &mut pending);
    assert!(pending);
    fs::create_dir_all(new_data.join("server/db")).unwrap();
    fs::copy(db_dir.join("state.db"), new_data.join("server/db/state.db")).unwrap();
    stamp_new_datastore(&new_data, "v1.38.0+k3s1", &mut pending);
    assert!(!pending);
    let err = check_datastore_compatible(&new_data, &new_marker, "v1.37.2+k3s1").unwrap_err();
    assert!(err.contains("v1.38.0+k3s1"), "{err}");

    // Without server/db/, nothing is stamped.
    let fresh = dir.join("fresh");
    write_server_version_stamp(&fresh, "v1.37.2+k3s1").unwrap();
    assert!(!fresh.join("server").exists());
    let _ = fs::remove_dir_all(&dir);
}

/// Run against a real k3s data directory (for example one copied from
/// `rancher/k3s:v1.37.2-k3s1` or a pre-tracking katamaran guest):
/// `KAT_REAL_K3S_DATA=<data dir> KAT_REAL_K3S_VERSION=v1.37.2+k3s1 cargo test -- --ignored real_k3s`
/// Verified against a `rancher/k3s:v1.37.2-k3s1` datastore whose node record
/// lived only in an uncheckpointed `state.db-wal` (`k8s\0` protobuf envelope).
#[test]
#[ignore = "needs KAT_REAL_K3S_DATA and KAT_REAL_K3S_VERSION"]
fn detects_version_from_real_k3s_datastore() {
    let data_dir = PathBuf::from(std::env::var("KAT_REAL_K3S_DATA").unwrap());
    let expected = std::env::var("KAT_REAL_K3S_VERSION").unwrap();
    let before = snapshot_datastore(&data_dir).unwrap();
    let detected = with_test_probe(|probe| {
        detect_datastore_version_from_state_db_with(&data_dir, probe, run_test_cmd)
    });
    assert_eq!(detected.as_deref(), Some(expected.as_str()));
    assert_eq!(snapshot_datastore(&data_dir).unwrap(), before);
}
