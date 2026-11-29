use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream, UdpSocket};
use std::os::fd::AsRawFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use kat_proto::k8s::{self, K8sMsg};

use super::install::{ensure_cached_binary_with, parse_arm64_sha256, release_url};
use super::kubeconfig::{
    merge_kubeconfig_yaml, remove_context_from_kubeconfig_yaml, remove_kubeconfig_in,
    resolve_symlink_target, write_and_merge_kubeconfig_in,
    write_and_merge_kubeconfig_in_with_timeout,
};
use super::proxy::RestProxy;
use super::*;

fn accept_hello(conn: &mut UnixStream) {
    assert!(matches!(
        k8s::read(&mut *conn).unwrap(),
        Some(K8sMsg::Hello {
            version: k8s::PROTOCOL_VERSION,
            ..
        })
    ));
    k8s::write(
        conn,
        &K8sMsg::HelloAck {
            version: k8s::PROTOCOL_VERSION,
            capabilities: k8s::CAP_START_CONFIG,
        },
    )
    .unwrap();
}

#[test]
fn release_urls_escape_the_build_suffix() {
    assert_eq!(
        release_url(K3S_VERSION, K3S_ARM64),
        "https://github.com/k3s-io/k3s/releases/download/v1.37.2%2Bk3s1/k3s-arm64"
    );
    assert_eq!(
        release_url("v1.32.5+k3s1", K3S_ARM64_SUMS),
        "https://github.com/k3s-io/k3s/releases/download/v1.32.5%2Bk3s1/sha256sum-arm64.txt"
    );
}

#[test]
fn finds_the_arm64_binary_checksum() {
    let sums = "\
97c5264b988cac6f26294ded8235e116b52faa0169bdd0c4ea1a5412973d2a8d  k3s-airgap-images-arm64.tar
EB62D8BA346F7C6A0BB5C874EA92335ECAD7CB3FA167508F94888AAEB43E7F22 *k3s-arm64
";
    assert_eq!(
        parse_arm64_sha256(sums).unwrap(),
        "eb62d8ba346f7c6a0bb5c874ea92335ecad7cb3fa167508f94888aaeb43e7f22"
    );
    assert!(parse_arm64_sha256("abc  k3s-arm64\n").is_err());
    assert!(parse_arm64_sha256("").is_err());
    let airgap_only = sums.lines().next().unwrap();
    assert!(parse_arm64_sha256(airgap_only).is_err());
}

fn temp_k8s_home(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "kat-k8s-{name}-{}-{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn non_pinned_cache_verifies_and_reuses_without_network() {
    let home = temp_k8s_home("cache-reuse");
    let version = "v1.32.5+k3s1";
    let payload = b"fake k3s-arm64 binary payload";
    let probe = home.join("probe.bin");
    fs::write(&probe, payload).unwrap();
    let expected_hash = crate::machines::sha256_file(&probe).unwrap();
    fs::remove_file(&probe).unwrap();

    let mut text_fetches = 0usize;
    let mut bin_fetches = 0usize;
    let mut noop = |_: &str| {};
    let got = ensure_cached_binary_with(
        &home,
        version,
        &mut noop,
        |url| {
            assert_eq!(url, release_url(version, K3S_ARM64_SUMS));
            text_fetches += 1;
            Ok(format!("{expected_hash}  {K3S_ARM64}\n"))
        },
        |url, out| {
            assert_eq!(url, release_url(version, K3S_ARM64));
            bin_fetches += 1;
            fs::write(out, payload)?;
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(got, cache_binary_path(&home, version));
    assert_eq!(text_fetches, 1);
    assert_eq!(bin_fetches, 1);
    assert_eq!(fs::read(&got).unwrap(), payload);

    // Second start with matching cached binary + checksum makes zero network calls.
    let cached = ensure_cached_binary_with(
        &home,
        version,
        &mut noop,
        |url| panic!("unexpected checksum fetch: {url}"),
        |url, _| panic!("unexpected binary fetch: {url}"),
    )
    .unwrap();
    assert_eq!(cached, got);

    // A lost checksum sidecar refetches only the checksums: the cached binary
    // matches them, so it is reused (and the sidecar rewritten) without a download.
    let sidecar = got.with_file_name(format!("{K3S_ARM64}.sha256"));
    fs::remove_file(&sidecar).unwrap();
    let mut text_fetches = 0usize;
    let reused = ensure_cached_binary_with(
        &home,
        version,
        &mut noop,
        |_| {
            text_fetches += 1;
            Ok(format!("{expected_hash}  {K3S_ARM64}\n"))
        },
        |url, _| panic!("unexpected binary fetch: {url}"),
    )
    .unwrap();
    assert_eq!(reused, got);
    assert_eq!(text_fetches, 1);
    assert!(sidecar.is_file());

    let _ = fs::remove_dir_all(&home);
}

#[test]
fn mismatched_download_is_rejected_without_publishing_or_replacing_cache() {
    let home = temp_k8s_home("cache-mismatch");
    let version = "v1.32.5+k3s1";
    let good_payload = b"expected k3s-arm64 payload";
    let bad_payload = b"tampered k3s-arm64 payload";
    let probe = home.join("probe.bin");
    fs::write(&probe, good_payload).unwrap();
    let expected_hash = crate::machines::sha256_file(&probe).unwrap();
    fs::remove_file(&probe).unwrap();

    let mut noop = |_: &str| {};
    let err = ensure_cached_binary_with(
        &home,
        version,
        &mut noop,
        |_| Ok(format!("{expected_hash}  {K3S_ARM64}\n")),
        |_, out| {
            fs::write(out, bad_payload)?;
            Ok(())
        },
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("checksum mismatch"), "{err:#}");

    let bin_path = cache_binary_path(&home, version);
    let cache_dir = bin_path.parent().unwrap();
    assert!(!bin_path.exists());
    assert!(!cache_dir.join(format!("{K3S_ARM64}.sha256")).exists());
    let leftovers: Vec<_> = fs::read_dir(cache_dir).unwrap().collect();
    assert!(leftovers.is_empty(), "leftover files: {leftovers:?}");

    // Existing corrupted cache entry is not overwritten by another bad download.
    fs::write(&bin_path, b"corrupted-prior-cache").unwrap();
    fs::write(
        cache_dir.join(format!("{K3S_ARM64}.sha256")),
        format!("{expected_hash}  {K3S_ARM64}\n"),
    )
    .unwrap();
    let err = ensure_cached_binary_with(
        &home,
        version,
        &mut noop,
        |_| Ok(format!("{expected_hash}  {K3S_ARM64}\n")),
        |_, out| {
            fs::write(out, bad_payload)?;
            Ok(())
        },
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("checksum mismatch"), "{err:#}");
    assert_eq!(fs::read(&bin_path).unwrap(), b"corrupted-prior-cache");
    for entry in fs::read_dir(cache_dir).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        assert!(!name.ends_with(".part"), "leftover part file: {name}");
    }

    let _ = fs::remove_dir_all(&home);
}

#[test]
fn checksum_fetch_error_keeps_underlying_cause() {
    let home = temp_k8s_home("checksum-fetch-err");
    let version = "v1.32.5+k3s1";
    let mut noop = |_: &str| {};
    let err = ensure_cached_binary_with(
        &home,
        version,
        &mut noop,
        |_| bail!("curl: (6) Could not resolve host"),
        |_, _| panic!("should not download binary when checksum fetch fails"),
    )
    .unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("fetch k3s v1.32.5+k3s1 arm64 checksums"),
        "{msg}"
    );
    assert!(msg.contains("Could not resolve host"), "{msg}");
    assert!(!msg.contains("not found"), "{msg}");

    let _ = fs::remove_dir_all(&home);
}

#[test]
fn rewrites_kubeconfig_server_and_context() {
    let raw = "\
apiVersion: v1
clusters:
- cluster:
    certificate-authority-data: AAA=
    server: https://127.0.0.1:6443
  name: default
contexts:
- context:
    cluster: default
    user: default
  name: default
current-context: default
kind: Config
users:
- name: default
  user:
    client-certificate-data: BBB=
";
    let got = rewrite_kubeconfig(raw, "katamaran", 16443);
    assert!(got.contains("server: https://127.0.0.1:16443"));
    assert!(got.contains("name: katamaran"));
    assert!(got.contains("cluster: katamaran"));
    assert!(got.contains("user: katamaran"));
    assert!(got.contains("current-context: katamaran"));
    assert!(!got.contains("default"));
}

fn make_query(domain: &str, qtype: u16) -> Vec<u8> {
    let mut q = vec![0x12, 0x34, 0x01, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0];
    for label in domain.split('.') {
        q.push(label.len() as u8);
        q.extend_from_slice(label.as_bytes());
    }
    q.push(0);
    q.extend_from_slice(&qtype.to_be_bytes());
    q.extend_from_slice(&1u16.to_be_bytes()); // IN
    q
}

#[test]
fn dns_answers_wildcard_k8s_kat_local() {
    let q = make_query("app.k8s.kat.local", 1);
    let resp = build_dns_response(&q, Ipv4Addr::LOCALHOST).unwrap();
    assert_eq!(&resp[0..2], &[0x12, 0x34]);
    assert_eq!(resp[3] & 0x0F, 0); // NOERROR
    assert_eq!(u16::from_be_bytes([resp[6], resp[7]]), 1); // 1 answer
    assert_eq!(&resp[resp.len() - 4..], &[127, 0, 0, 1]);

    let q_aaaa = make_query("app.k8s.kat.local", 28);
    let resp_aaaa = build_dns_response(&q_aaaa, Ipv4Addr::LOCALHOST).unwrap();
    assert_eq!(resp_aaaa[3] & 0x0F, 0); // NOERROR NODATA
    assert_eq!(u16::from_be_bytes([resp_aaaa[6], resp_aaaa[7]]), 0);

    let q_other = make_query("example.com", 1);
    let resp_other = build_dns_response(&q_other, Ipv4Addr::LOCALHOST).unwrap();
    assert_eq!(resp_other[3] & 0x0F, 3); // NXDOMAIN
}

#[test]
fn dns_rejects_responses_and_non_standard_opcodes() {
    let mut q_resp = make_query("app.k8s.kat.local", 1);
    q_resp[2] |= 0x80; // QR=1 (response)
    assert!(build_dns_response(&q_resp, Ipv4Addr::LOCALHOST).is_none());

    let mut q_iquery = make_query("app.k8s.kat.local", 1);
    q_iquery[2] |= 0x08; // OPCODE=1 (IQUERY)
    assert!(build_dns_response(&q_iquery, Ipv4Addr::LOCALHOST).is_none());

    let mut q_status = make_query("app.k8s.kat.local", 1);
    q_status[2] |= 0x10; // OPCODE=2 (STATUS)
    assert!(build_dns_response(&q_status, Ipv4Addr::LOCALHOST).is_none());
}

#[test]
fn conn_guard_caps_and_releases() {
    let active = Arc::new(AtomicUsize::new(0));
    let g1 = ConnGuard::try_acquire(&active, 2).unwrap();
    let g2 = ConnGuard::try_acquire(&active, 2).unwrap();
    assert!(ConnGuard::try_acquire(&active, 2).is_none());
    assert_eq!(active.load(Ordering::SeqCst), 2);
    drop(g1);
    let g3 = ConnGuard::try_acquire(&active, 2).unwrap();
    assert_eq!(active.load(Ordering::SeqCst), 2);
    drop(g2);
    drop(g3);
    assert_eq!(active.load(Ordering::SeqCst), 0);
}

#[test]
fn dns_server_ephemeral_ignores_installed_port() {
    use std::ffi::OsStr;

    let holder = UdpSocket::bind(("127.0.0.1", 0)).unwrap();
    let held = holder.local_addr().unwrap().port();

    // Exact "1" skips the installed-port lookup and binds an ephemeral port in isolated mode.
    let mut looked_up = false;
    let mut srv = DnsServer::start_with_mode(Some(OsStr::new("1")), || {
        looked_up = true;
        Some(held)
    })
    .unwrap();
    assert!(!looked_up, "isolated mode must skip installed-port lookup");
    assert!(srv.isolated);
    assert_ne!(srv.port, 0);
    assert_ne!(srv.port, held);
    srv.stop();

    // Unset env still consults the installed port and fails when it is held.
    let mut looked_up = false;
    assert!(
        DnsServer::start_with_mode(None, || {
            looked_up = true;
            Some(held)
        })
        .is_err()
    );
    assert!(looked_up);

    // Non-"1" values (e.g. "0") still consult the installed port and fail when it is held.
    let mut looked_up = false;
    assert!(
        DnsServer::start_with_mode(Some(OsStr::new("0")), || {
            looked_up = true;
            Some(held)
        })
        .is_err()
    );
    assert!(looked_up);
}

#[test]
fn dns_server_falls_back_when_default_port_busy() {
    // Hold DEFAULT_DNS_PORT if available, or verify fallback when another server binds first.
    let holder = UdpSocket::bind(("127.0.0.1", DEFAULT_DNS_PORT)).ok();
    let mut srv = DnsServer::start_with_mode(None, || None).unwrap();
    assert!(!srv.isolated);
    assert_ne!(srv.port, 0);
    if holder.is_some() {
        assert_ne!(srv.port, DEFAULT_DNS_PORT);
    }
    srv.stop();
    drop(holder);
}

#[test]
fn rest_proxy_relays_to_guest_kubectl_proxy() {
    use std::os::unix::net::UnixListener;

    let dir = std::env::temp_dir().join(format!(
        "kat-k8s-rest-{}-{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(dir.join("run")).unwrap();
    let ulistener = UnixListener::bind(socket_path(&dir)).unwrap();

    // Guest mock: accept Hello/HelloAck, then Proxy request, echo one chunk back, end.
    let guest = thread::spawn(move || {
        let (mut conn, _) = ulistener.accept().unwrap();
        accept_hello(&mut conn);
        let req = k8s::read(&mut conn).unwrap().unwrap();
        assert_eq!(req, K8sMsg::Proxy);
        k8s::write(&mut conn, &K8sMsg::Done).unwrap();
        let Some(K8sMsg::Data(d)) = k8s::read(&mut conn).unwrap() else {
            panic!("expected data");
        };
        k8s::write(&mut conn, &K8sMsg::Data(d)).unwrap();
        k8s::write(&mut conn, &K8sMsg::DataEnd).unwrap();
    });

    let rest = RestProxy::start(&dir).unwrap();
    let mode = fs::metadata(&rest.path).unwrap().permissions();
    assert_eq!(
        std::os::unix::fs::PermissionsExt::mode(&mode) & 0o777,
        0o600
    );
    let mut c = UnixStream::connect(&rest.path).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    c.write_all(b"GET /api HTTP/1.1\r\n\r\n").unwrap();
    let mut got = Vec::new();
    c.read_to_end(&mut got).unwrap();
    assert_eq!(got, b"GET /api HTTP/1.1\r\n\r\n");
    guest.join().unwrap();

    let path = rest.path.clone();
    drop(rest);
    assert!(!path.exists(), "socket removed on drop");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn relay_k8s_connect_unblocks_on_abrupt_eof() {
    use std::os::unix::net::UnixListener;
    use std::sync::mpsc;

    let dir = std::env::temp_dir().join(format!(
        "kat-k8s-relay-{}-{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let run_dir = dir.join("run");
    fs::create_dir_all(&run_dir).unwrap();
    let sock_path = socket_path(&dir);
    let ulistener = UnixListener::bind(&sock_path).unwrap();

    // Guest mock: accept Hello/HelloAck, Connect, send Done, then abruptly close without DataEnd.
    let guest = thread::spawn(move || {
        let (mut conn, _) = ulistener.accept().unwrap();
        accept_hello(&mut conn);
        let req = k8s::read(&mut conn).unwrap().unwrap();
        assert!(matches!(req, K8sMsg::Connect { port: 8080, .. }));
        k8s::write(&mut conn, &K8sMsg::Done).unwrap();
        thread::sleep(Duration::from_millis(30));
        drop(conn);
    });

    // TCP peer that stays open and never writes (simulating an idle client).
    let tlistener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let taddr = tlistener.local_addr().unwrap();
    let _idle_peer = TcpStream::connect(taddr).unwrap();
    let (client, _) = tlistener.accept().unwrap();

    let (done_tx, done_rx) = mpsc::channel();
    let home = dir.clone();
    let relay = thread::spawn(move || {
        let res = relay_k8s_connect(&home, client, "10.42.0.5", 8080);
        let _ = done_tx.send(res);
    });

    let res = done_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("relay_k8s_connect hung instead of unblocking on abrupt EOF");
    assert!(res.is_ok());
    relay.join().unwrap();
    guest.join().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn kubeconfig_preserves_symlink_and_merges_removes_in_process() {
    use std::os::unix::fs::symlink;

    let base = std::env::temp_dir().join(format!(
        "kat-k8s-kc-{}-{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let home = base.join("kat");
    let user_home = base.join("user");
    let dotfiles = base.join("dotfiles");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(user_home.join(".kube")).unwrap();
    fs::create_dir_all(&dotfiles).unwrap();

    let real_cfg = dotfiles.join("kubeconfig");
    let link_cfg = user_home.join(".kube/config");
    symlink(&real_cfg, &link_cfg).unwrap();

    let raw = "apiVersion: v1\nclusters:\n- cluster:\n    server: https://127.0.0.1:6443\n  name: default\ncontexts:\n- context:\n    cluster: default\n    user: default\n  name: default\ncurrent-context: default\nkind: Config\nusers:\n- name: default\n  user: {}\n";

    // 1. Dangling symlink target does not exist yet: writes through symlink.
    let local =
        write_and_merge_kubeconfig_in(&home, Some(&user_home), raw, 16443, "katamaran").unwrap();
    assert!(local.is_file());
    assert!(
        fs::symlink_metadata(&link_cfg)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    let written = fs::read_to_string(&real_cfg).unwrap();
    assert!(written.contains("https://127.0.0.1:16443"));
    assert!(written.contains("current-context: katamaran"));

    // 2. Existing config with another context merges in-process cleanly and preserves
    //    existing clusters, users, contexts, and unrelated current-context.
    let existing_other = "\
apiVersion: v1
kind: Config
current-context: prod
preferences:
  colors: true
clusters:
- name: prod
  cluster:
    server: https://prod.example:6443
- name: katamaran
  cluster:
    server: https://127.0.0.1:9999
contexts:
- name: prod
  context:
    cluster: prod
    user: prod
users:
- name: prod
  user:
    token: secret-prod-token
";
    fs::write(&real_cfg, existing_other).unwrap();
    write_and_merge_kubeconfig_in(&home, Some(&user_home), raw, 26443, "katamaran").unwrap();
    assert!(
        fs::read_to_string(&local)
            .unwrap()
            .contains("https://127.0.0.1:26443")
    );
    let merged = fs::read_to_string(&real_cfg).unwrap();
    assert!(merged.contains("https://127.0.0.1:26443"), "{merged}");
    assert!(
        !merged.contains("127.0.0.1:9999"),
        "stale katamaran entry must be replaced: {merged}"
    );
    assert!(merged.contains("https://prod.example:6443"), "{merged}");
    assert!(merged.contains("secret-prod-token"), "{merged}");
    assert!(merged.contains("current-context: prod"), "{merged}");
    assert!(merged.contains("colors: true"), "{merged}");

    // 3. remove_kubeconfig_in removes only the katamaran context/cluster/user,
    //    preserving prod and the symlink.
    remove_kubeconfig_in(&home, Some(&user_home), "katamaran").unwrap();
    assert!(!local.exists());
    assert!(
        fs::symlink_metadata(&link_cfg)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    let after_rm = fs::read_to_string(&real_cfg).unwrap();
    assert!(!after_rm.contains("127.0.0.1:26443"), "{after_rm}");
    assert!(after_rm.contains("https://prod.example:6443"), "{after_rm}");
    assert!(after_rm.contains("current-context: prod"), "{after_rm}");

    // 4. Removing a context when it IS current-context unsets current-context.
    write_and_merge_kubeconfig_in(&home, Some(&user_home), raw, 36443, "katamaran").unwrap();
    fs::write(
        &real_cfg,
        after_rm.replace("current-context: prod", "current-context: katamaran"),
    )
    .unwrap();
    write_and_merge_kubeconfig_in(&home, Some(&user_home), raw, 36443, "katamaran").unwrap();
    remove_kubeconfig_in(&home, Some(&user_home), "katamaran").unwrap();
    let after_rm2 = fs::read_to_string(&real_cfg).unwrap();
    assert!(!after_rm2.contains("current-context"), "{after_rm2}");
    assert!(
        after_rm2.contains("https://prod.example:6443"),
        "{after_rm2}"
    );

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn yaml_kubeconfig_handles_empty_null_duplicates_and_rejects_malformed_or_oversized() {
    let incoming = rewrite_kubeconfig(
        "apiVersion: v1\nclusters:\n- cluster:\n    server: https://127.0.0.1:6443\n  name: default\ncontexts:\n- context:\n    cluster: default\n    user: default\n  name: default\ncurrent-context: default\nkind: Config\nusers:\n- name: default\n  user: {}\n",
        "katamaran",
        17443,
    );

    // Empty, comment-only, and explicit null existing files normalize cleanly.
    for empty in ["", "   \n# just a comment\n", "---\nnull\n"] {
        let merged = merge_kubeconfig_yaml(empty, &incoming, "katamaran").unwrap();
        assert!(merged.contains("https://127.0.0.1:17443"), "{merged}");
        assert!(merged.contains("current-context: katamaran"), "{merged}");
        assert_eq!(
            remove_context_from_kubeconfig_yaml(empty, "katamaran").unwrap(),
            None
        );
    }

    // Duplicate mapping keys follow LastWins rather than failing user configs.
    let dup_yaml = "\
apiVersion: v1
kind: Config
current-context: old
current-context: other
clusters: []
contexts: []
users: []
";
    let merged_dup = merge_kubeconfig_yaml(dup_yaml, &incoming, "katamaran").unwrap();
    assert!(
        merged_dup.contains("current-context: other"),
        "{merged_dup}"
    );
    assert!(
        merged_dup.contains("https://127.0.0.1:17443"),
        "{merged_dup}"
    );

    // Malformed YAML and non-mapping root fail cleanly.
    assert!(merge_kubeconfig_yaml(":::\n\t[unclosed", &incoming, "katamaran").is_err());
    assert!(merge_kubeconfig_yaml("- just-a-list\n", &incoming, "katamaran").is_err());
    assert!(remove_context_from_kubeconfig_yaml("- just-a-list\n", "katamaran").is_err());

    // Oversized input (> 8 MiB) is rejected before parsing.
    let huge = format!(
        "apiVersion: v1\nkind: Config\npad: \"{}\"\n",
        "a".repeat(9 << 20)
    );
    let err = merge_kubeconfig_yaml(&huge, &incoming, "katamaran").unwrap_err();
    assert!(err.to_string().contains("maximum size"), "{err:#}");
    let err_rm = remove_context_from_kubeconfig_yaml(&huge, "katamaran").unwrap_err();
    assert!(err_rm.to_string().contains("maximum size"), "{err_rm:#}");
}

#[test]
fn resolve_symlink_target_follows_dangling_chains_and_detects_cycles() {
    use std::os::unix::fs::symlink;

    let base = std::env::temp_dir().join(format!(
        "kat-k8s-symchain-{}-{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let home = base.join("kat");
    let user_home = base.join("user");
    let dotfiles = base.join("dotfiles");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(user_home.join(".kube")).unwrap();
    fs::create_dir_all(&dotfiles).unwrap();

    // Chained dangling symlinks: ~/.kube/config -> intermediate -> final_target (absent)
    let final_target = dotfiles.join("final-kubeconfig");
    let intermediate = dotfiles.join("intermediate-link");
    let link_cfg = user_home.join(".kube/config");
    symlink(&final_target, &intermediate).unwrap();
    symlink(&intermediate, &link_cfg).unwrap();

    let resolved = resolve_symlink_target(&link_cfg).unwrap();
    assert_eq!(resolved, final_target);

    let raw = "apiVersion: v1\nclusters:\n- cluster:\n    server: https://127.0.0.1:6443\n  name: default\ncontexts:\n- context:\n    cluster: default\n    user: default\n  name: default\ncurrent-context: default\nkind: Config\nusers:\n- name: default\n  user: {}\n";
    write_and_merge_kubeconfig_in(&home, Some(&user_home), raw, 16443, "katamaran").unwrap();
    assert!(
        fs::symlink_metadata(&link_cfg)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert!(
        fs::symlink_metadata(&intermediate)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert!(fs::read_to_string(&final_target).unwrap().contains("16443"));

    // Cycle detection: loop_a -> loop_b -> loop_a
    let loop_a = base.join("loop_a");
    let loop_b = base.join("loop_b");
    symlink(&loop_b, &loop_a).unwrap();
    symlink(&loop_a, &loop_b).unwrap();
    assert!(resolve_symlink_target(&loop_a).is_err());

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn prepare_start_includes_config_flags_and_validates_k3s_config_yaml() {
    let home = std::env::temp_dir().join(format!(
        "kat-k8s-start-msg-{}-{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&home).unwrap();

    // Empty defaults when neither config.toml nor k3s-config.yaml exist.
    assert_eq!(
        prepare_start(&home).unwrap().msg,
        K8sMsg::Start {
            extra_args: vec![],
            config_yaml: None,
        }
    );

    // Combines k8s_disable, k8s_args, and k3s-config.yaml.
    let mut cfg = crate::config::Config::default();
    let host = crate::config::Host {
        cpus: 255,
        memory_mib: 32768,
    };
    cfg.set("k8s_disable", "traefik,servicelb", &host).unwrap();
    cfg.set("k8s_args", "--debug --node-label=env=dev", &host)
        .unwrap();
    cfg.save(&home).unwrap();
    let yaml = "disable:\n  - metrics-server\n";
    fs::write(k3s_config_path(&home), yaml).unwrap();

    let prepared = prepare_start(&home).unwrap();
    assert_eq!(
        prepared.msg,
        K8sMsg::Start {
            extra_args: vec![
                "--disable=traefik".into(),
                "--disable=servicelb".into(),
                "--debug".into(),
                "--node-label=env=dev".into(),
            ],
            config_yaml: Some(yaml.into()),
        }
    );
    assert_eq!(prepared.settings.version, K3S_VERSION);
    assert_eq!(
        prepared.settings.config_json.as_deref(),
        Some("{\n  \"disable\": [\"metrics-server\"]\n}\n")
    );

    // Comment-only YAML edits keep the same normalized settings.
    fs::write(
        k3s_config_path(&home),
        "# harmless comment\ndisable: [metrics-server]\n",
    )
    .unwrap();
    assert_eq!(prepare_start(&home).unwrap().settings, prepared.settings);

    // Host pre-flight validation rejects reserved settings, unsupported YAML,
    // excluded datastore endpoints and leaky credentials before contacting the guest.
    for bad in [
        "write-kubeconfig-mode: '0600'\n",
        "disable: &a [traefik]\n",
        "datastore-endpoint: postgres://ops:placeholder-pw@db:badport/k3s\n",
        "kubelet-arg: ['manifest-url-header=Authorization:Bearer placeholder-pw']\n",
        "etcd-s3-proxy: http://ops:placeholder-pw@proxy.invalid:badport\n",
    ] {
        fs::write(k3s_config_path(&home), bad).unwrap();
        let err = prepare_start(&home).unwrap_err();
        assert!(
            !err.to_string().contains("placeholder-pw"),
            "{bad}: {err:#}"
        );
    }

    // Rejects invalid UTF-8 and oversized k3s-config.yaml.
    fs::write(k3s_config_path(&home), [0xff, 0xfe]).unwrap();
    assert!(prepare_start(&home).is_err());

    fs::write(k3s_config_path(&home), vec![b'a'; MAX_K3S_CONFIG_BYTES + 1]).unwrap();
    assert!(prepare_start(&home).is_err());

    let _ = fs::remove_dir_all(&home);
}

#[test]
fn read_k3s_config_rejects_fifo_and_dir_and_follows_regular_symlinks() {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::symlink;

    let home = std::env::temp_dir().join(format!(
        "kat-k8s-config-nonreg-{}-{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&home).unwrap();
    let cfg_path = k3s_config_path(&home);

    // Symlink to a regular file is allowed.
    let target = home.join("real-k3s.yaml");
    fs::write(&target, "disable:\n  - traefik\n").unwrap();
    symlink(&target, &cfg_path).unwrap();
    assert_eq!(
        read_k3s_config(&home).unwrap().as_deref(),
        Some("disable:\n  - traefik\n")
    );
    fs::remove_file(&cfg_path).unwrap();

    // Directory is rejected.
    fs::create_dir(&cfg_path).unwrap();
    let err = read_k3s_config(&home).unwrap_err();
    assert!(err.to_string().contains("regular file"), "{err:#}");
    fs::remove_dir(&cfg_path).unwrap();

    // FIFO with no writer is rejected immediately without blocking.
    let c_path = CString::new(cfg_path.as_os_str().as_bytes()).unwrap();
    let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
    assert_eq!(rc, 0, "mkfifo failed: {}", io::Error::last_os_error());
    let err = read_k3s_config(&home).unwrap_err();
    assert!(err.to_string().contains("regular file"), "{err:#}");

    let _ = fs::remove_dir_all(&home);
}

#[test]
fn ensure_start_supported_uses_hello_handshake_capabilities() {
    let home = std::env::temp_dir().join(format!(
        "kat-k8s-caps-{}-{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let sock = socket_path(&home);
    fs::create_dir_all(sock.parent().unwrap()).unwrap();

    let empty = K8sMsg::Start {
        extra_args: vec![],
        config_yaml: None,
    };
    let extended = K8sMsg::Start {
        extra_args: vec!["--disable=traefik".into()],
        config_yaml: None,
    };

    // Empty Start does not probe or connect at all.
    ensure_start_supported(&home, &empty).unwrap();

    // 1. Guest advertising CAP_START_CONFIG in HelloAck succeeds.
    let listener = UnixListener::bind(&sock).unwrap();
    let new_guest = thread::spawn(move || {
        let (mut c, _) = listener.accept().unwrap();
        accept_hello(&mut c);
    });
    ensure_start_supported(&home, &extended).unwrap();
    new_guest.join().unwrap();
    let _ = fs::remove_file(&sock);

    // 2. Guest returning HelloAck with capabilities == 0 is rejected clearly.
    let listener = UnixListener::bind(&sock).unwrap();
    let zero_caps_guest = thread::spawn(move || {
        let (mut c, _) = listener.accept().unwrap();
        assert!(matches!(
            k8s::read(&mut c).unwrap(),
            Some(K8sMsg::Hello {
                version: k8s::PROTOCOL_VERSION,
                ..
            })
        ));
        k8s::write(
            &mut c,
            &K8sMsg::HelloAck {
                version: k8s::PROTOCOL_VERSION,
                capabilities: 0,
            },
        )
        .unwrap();
    });
    let err = ensure_start_supported(&home, &extended).unwrap_err();
    assert!(
        err.to_string().contains("initramfs"),
        "expected initramfs update guidance, got: {err:#}"
    );
    zero_caps_guest.join().unwrap();
    let _ = fs::remove_file(&sock);

    // 3. Protocol version mismatch in HelloAck fails cleanly.
    let listener = UnixListener::bind(&sock).unwrap();
    let bad_ver_guest = thread::spawn(move || {
        let (mut c, _) = listener.accept().unwrap();
        let _ = k8s::read(&mut c);
        k8s::write(
            &mut c,
            &K8sMsg::HelloAck {
                version: k8s::PROTOCOL_VERSION + 1,
                capabilities: k8s::CAP_START_CONFIG,
            },
        )
        .unwrap();
    });
    let err = ensure_start_supported(&home, &extended).unwrap_err();
    assert!(err.to_string().contains("protocol version"), "{err:#}");
    bad_ver_guest.join().unwrap();
    let _ = fs::remove_file(&sock);

    // 4. Unreachable guest reports connection failure.
    let err = ensure_start_supported(&home, &extended).unwrap_err();
    assert!(
        err.to_string().contains("not running"),
        "expected VM not running error, got: {err:#}"
    );

    let _ = fs::remove_dir_all(&home);
}

#[test]
fn remove_kubeconfig_bounded_enforces_lock_deadline_and_cleans_context() {
    use std::os::unix::ffi::OsStringExt;

    struct TempDirGuard(PathBuf);
    impl TempDirGuard {
        fn create(prefix: &str) -> Self {
            let template = std::env::temp_dir().join(format!("{prefix}-XXXXXX"));
            let mut bytes = template.into_os_string().into_vec();
            bytes.push(0);
            let ptr = unsafe { libc::mkdtemp(bytes.as_mut_ptr().cast()) };
            assert!(
                !ptr.is_null(),
                "mkdtemp failed: {}",
                io::Error::last_os_error()
            );
            bytes.pop();
            Self(PathBuf::from(std::ffi::OsString::from_vec(bytes)))
        }
    }
    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    let tmp = TempDirGuard::create("kat-k8s-lock");
    let base = &tmp.0;
    let home = base.join("h");
    let user = base.join("u");
    let kube = user.join(".kube");
    fs::create_dir(&home).unwrap();
    fs::create_dir(&user).unwrap();
    fs::create_dir(&kube).unwrap();
    let cfg = kube.join("config");
    fs::write(
            &cfg,
            "apiVersion: v1\nkind: Config\ncurrent-context: katamaran\ncontexts:\n- name: katamaran\n  context:\n    cluster: katamaran\n    user: katamaran\n",
        )
        .unwrap();

    // Held flock blocks remove_kubeconfig_bounded up to deadline while emitting lock heartbeats.
    let lock_file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(kube.join(".katamaran-kubeconfig.lock"))
        .unwrap();
    assert_eq!(
        unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0
    );
    let mut beats = Vec::new();
    let started = Instant::now();
    let err = remove_kubeconfig_bounded(
        &home,
        Some(&user),
        "katamaran",
        Duration::from_millis(250),
        Duration::from_millis(20),
        &mut |m| beats.push(m.to_string()),
    )
    .unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(format!("{err:#}").contains("timed out"), "{err:#}");
    assert!(
        !beats.is_empty() && beats.iter().any(|m| m == "waiting for kubeconfig lock"),
        "{beats:?}"
    );
    drop(lock_file);

    // Once unlocked, removal completes cleanly in-process.
    remove_kubeconfig_bounded(
        &home,
        Some(&user),
        "katamaran",
        Duration::from_secs(2),
        Duration::from_millis(50),
        &mut |_| {},
    )
    .unwrap();
    let updated = fs::read_to_string(&cfg).unwrap();
    assert!(!updated.contains("katamaran"), "{updated}");
}

#[test]
fn remove_kubeconfig_bounded_emits_heartbeat_even_when_deadline_expires_at_heartbeat() {
    use std::os::unix::ffi::OsStringExt;

    struct TempDirGuard(PathBuf);
    impl TempDirGuard {
        fn create(prefix: &str) -> Self {
            let template = std::env::temp_dir().join(format!("{prefix}-XXXXXX"));
            let mut bytes = template.into_os_string().into_vec();
            bytes.push(0);
            let ptr = unsafe { libc::mkdtemp(bytes.as_mut_ptr().cast()) };
            assert!(
                !ptr.is_null(),
                "mkdtemp failed: {}",
                io::Error::last_os_error()
            );
            bytes.pop();
            Self(PathBuf::from(std::ffi::OsString::from_vec(bytes)))
        }
    }
    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    let tmp = TempDirGuard::create("kat-k8s-beat-edge");
    let base = &tmp.0;
    let home = base.join("h");
    let user = base.join("u");
    let kube = user.join(".kube");
    fs::create_dir(&home).unwrap();
    fs::create_dir(&user).unwrap();
    fs::create_dir(&kube).unwrap();
    let cfg = kube.join("config");
    fs::write(
        &cfg,
        "apiVersion: v1\nkind: Config\ncurrent-context: katamaran\ncontexts:\n- name: katamaran\n  context:\n    cluster: katamaran\n    user: katamaran\n",
    )
    .unwrap();

    // 1. Dir flock path: zero-deadline + zero-heartbeat proves heartbeat runs before timeout bail,
    //    and a tight deadline just above heartbeat emits at least one heartbeat on expiry.
    let lock_file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(kube.join(".katamaran-kubeconfig.lock"))
        .unwrap();
    assert_eq!(
        unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0
    );

    let mut zero_beats = Vec::new();
    let err = remove_kubeconfig_bounded(
        &home,
        Some(&user),
        "katamaran",
        Duration::ZERO,
        Duration::ZERO,
        &mut |m| zero_beats.push(m.to_string()),
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("timed out"), "{err:#}");
    assert_eq!(zero_beats, vec!["waiting for kubeconfig lock"]);

    let mut tight_beats = Vec::new();
    let err = remove_kubeconfig_bounded(
        &home,
        Some(&user),
        "katamaran",
        Duration::from_millis(25),
        Duration::from_millis(15),
        &mut |m| tight_beats.push(m.to_string()),
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("timed out"), "{err:#}");
    assert!(
        !tight_beats.is_empty()
            && tight_beats
                .iter()
                .any(|m| m == "waiting for kubeconfig lock"),
        "{tight_beats:?}"
    );
    drop(lock_file);

    // 2. Client-go .lock file path: same check in acquire_client_go_lock.
    let cg_lock = kube.join("config.lock");
    fs::write(&cg_lock, b"").unwrap();

    let mut cg_zero_beats = Vec::new();
    let err = remove_kubeconfig_bounded(
        &home,
        Some(&user),
        "katamaran",
        Duration::ZERO,
        Duration::ZERO,
        &mut |m| cg_zero_beats.push(m.to_string()),
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("timed out"), "{err:#}");
    assert_eq!(cg_zero_beats, vec!["waiting for kubeconfig lock"]);

    let mut cg_tight_beats = Vec::new();
    let err = remove_kubeconfig_bounded(
        &home,
        Some(&user),
        "katamaran",
        Duration::from_millis(25),
        Duration::from_millis(15),
        &mut |m| cg_tight_beats.push(m.to_string()),
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("timed out"), "{err:#}");
    assert!(
        !cg_tight_beats.is_empty()
            && cg_tight_beats
                .iter()
                .any(|m| m == "waiting for kubeconfig lock"),
        "{cg_tight_beats:?}"
    );
}

#[test]
fn kubeconfig_respects_client_go_lock_file_and_symlink_target_lock() {
    use std::os::unix::ffi::OsStringExt;
    use std::os::unix::fs::symlink;

    struct TempDirGuard(PathBuf);
    impl TempDirGuard {
        fn create(prefix: &str) -> Self {
            let template = std::env::temp_dir().join(format!("{prefix}-XXXXXX"));
            let mut bytes = template.into_os_string().into_vec();
            bytes.push(0);
            let ptr = unsafe { libc::mkdtemp(bytes.as_mut_ptr().cast()) };
            assert!(
                !ptr.is_null(),
                "mkdtemp failed: {}",
                io::Error::last_os_error()
            );
            bytes.pop();
            Self(PathBuf::from(std::ffi::OsString::from_vec(bytes)))
        }
    }
    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    let tmp = TempDirGuard::create("kat-cg-lock");
    let base = &tmp.0;
    let home = base.join("h");
    let user = base.join("u");
    let kube = user.join(".kube");
    fs::create_dir(&home).unwrap();
    fs::create_dir(&user).unwrap();
    fs::create_dir(&kube).unwrap();

    // Symlink ~/.kube/config -> real/real.yaml: lock path must be real.yaml.lock.
    let real_dir = base.join("real");
    fs::create_dir(&real_dir).unwrap();
    let real_cfg = real_dir.join("real.yaml");
    let real_lock = real_dir.join("real.yaml.lock");
    fs::write(
        &real_cfg,
        "apiVersion: v1\nkind: Config\ncurrent-context: other\ncontexts:\n- name: other\n  context:\n    cluster: other\n    user: other\n",
    )
    .unwrap();
    symlink(&real_cfg, kube.join("config")).unwrap();

    let incoming = "\
apiVersion: v1
kind: Config
clusters:
- cluster:
    server: https://127.0.0.1:6443
  name: default
contexts:
- context:
    cluster: default
    user: default
  name: default
current-context: default
users:
- name: default
  user:
    token: tok
";

    // (1) Pre-existing real.yaml.lock blocks write_and_merge_kubeconfig_in_with_timeout.
    fs::write(&real_lock, b"").unwrap();
    let err = write_and_merge_kubeconfig_in_with_timeout(
        &home,
        Some(&user),
        incoming,
        16443,
        "katamaran",
        Duration::from_millis(80),
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("timed out"), "{err:#}");
    assert!(real_lock.exists(), "existing client-go lock left intact");

    // Once cleared, write succeeds and cleans up real.yaml.lock on drop.
    fs::remove_file(&real_lock).unwrap();
    write_and_merge_kubeconfig_in_with_timeout(
        &home,
        Some(&user),
        incoming,
        16443,
        "katamaran",
        Duration::from_secs(2),
    )
    .unwrap();
    assert!(!real_lock.exists(), "ClientGoLock must be removed on drop");
    let merged = fs::read_to_string(&real_cfg).unwrap();
    assert!(merged.contains("katamaran"), "{merged}");
    assert!(merged.contains("other"), "{merged}");

    // (2) Pre-existing real.yaml.lock blocks remove_kubeconfig_bounded with heartbeat.
    fs::write(&real_lock, b"").unwrap();
    let mut beats = Vec::new();
    let err = remove_kubeconfig_bounded(
        &home,
        Some(&user),
        "katamaran",
        Duration::from_millis(250),
        Duration::from_millis(20),
        &mut |m| beats.push(m.to_string()),
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("timed out"), "{err:#}");
    assert!(
        !beats.is_empty() && beats.iter().any(|m| m == "waiting for kubeconfig lock"),
        "{beats:?}"
    );
    assert!(real_lock.exists());

    // Once cleared, remove succeeds and cleans up real.yaml.lock.
    fs::remove_file(&real_lock).unwrap();
    remove_kubeconfig_bounded(
        &home,
        Some(&user),
        "katamaran",
        Duration::from_secs(2),
        Duration::from_millis(50),
        &mut |_| {},
    )
    .unwrap();
    assert!(!real_lock.exists());
    let cleaned = fs::read_to_string(&real_cfg).unwrap();
    assert!(!cleaned.contains("katamaran"), "{cleaned}");
    assert!(cleaned.contains("other"), "{cleaned}");
}

#[test]
fn write_and_merge_kubeconfig_enforces_dir_flock_deadline() {
    use std::os::unix::ffi::OsStringExt;

    struct TempDirGuard(PathBuf);
    impl TempDirGuard {
        fn create(prefix: &str) -> Self {
            let template = std::env::temp_dir().join(format!("{prefix}-XXXXXX"));
            let mut bytes = template.into_os_string().into_vec();
            bytes.push(0);
            let ptr = unsafe { libc::mkdtemp(bytes.as_mut_ptr().cast()) };
            assert!(
                !ptr.is_null(),
                "mkdtemp failed: {}",
                io::Error::last_os_error()
            );
            bytes.pop();
            Self(PathBuf::from(std::ffi::OsString::from_vec(bytes)))
        }
    }
    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    let tmp = TempDirGuard::create("kat-k8s-wlock");
    let base = &tmp.0;
    let home = base.join("h");
    let user = base.join("u");
    let kube = user.join(".kube");
    fs::create_dir(&home).unwrap();
    fs::create_dir(&user).unwrap();
    fs::create_dir(&kube).unwrap();

    let lock_file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(kube.join(".katamaran-kubeconfig.lock"))
        .unwrap();
    assert_eq!(
        unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0
    );

    let incoming = "\
apiVersion: v1
kind: Config
clusters:
- cluster:
    server: https://127.0.0.1:6443
  name: default
contexts:
- context:
    cluster: default
    user: default
  name: default
current-context: default
users:
- name: default
  user:
    token: tok
";
    let started = Instant::now();
    let err = write_and_merge_kubeconfig_in_with_timeout(
        &home,
        Some(&user),
        incoming,
        16443,
        "katamaran",
        Duration::from_millis(80),
    )
    .unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(format!("{err:#}").contains("timed out"), "{err:#}");
    drop(lock_file);

    write_and_merge_kubeconfig_in_with_timeout(
        &home,
        Some(&user),
        incoming,
        16443,
        "katamaran",
        Duration::from_secs(2),
    )
    .unwrap();
    assert!(kube.join("config").is_file());
}

#[test]
fn handshake_stream_eof_gives_outdated_guest_hint() {
    // 1. Write-side disconnect (synchronous immediate drop before Hello write).
    let (mut host, guest) = UnixStream::pair().unwrap();
    drop(guest);
    let err = handshake_stream(&mut host).unwrap_err();
    assert!(
        format!("{err:#}").contains("outdated"),
        "expected outdated-guest hint on write disconnect, got: {err:#}"
    );

    // 2. Read-side EOF after Hello is read by the peer.
    let (mut host, mut guest) = UnixStream::pair().unwrap();
    let t = thread::spawn(move || {
        assert!(matches!(
            k8s::read(&mut guest).unwrap(),
            Some(K8sMsg::Hello { .. })
        ));
        drop(guest);
    });
    let err = handshake_stream(&mut host).unwrap_err();
    t.join().unwrap();
    assert!(
        format!("{err:#}").contains("outdated"),
        "expected outdated-guest hint on read EOF, got: {err:#}"
    );

    // 3. Non-disconnect protocol/IO error is preserved rather than masked as outdated.
    let (mut host, mut guest) = UnixStream::pair().unwrap();
    guest.write_all(&[1u8, 0, 0, 0, 0]).unwrap();
    let err = handshake_stream(&mut host).unwrap_err();
    let io_err = err
        .downcast_ref::<io::Error>()
        .expect("expected preserved io::Error");
    assert_eq!(io_err.kind(), io::ErrorKind::InvalidData);
    assert!(!format!("{err:#}").contains("outdated"), "{err:#}");
}

#[test]
fn read_reset_answer_queued_closed_or_not_started_is_not_attempted() {
    let (mut host, mut guest) = UnixStream::pair().unwrap();
    let t = thread::spawn(move || {
        k8s::write(&mut guest, &K8sMsg::ResetQueued).unwrap();
        k8s::write(
            &mut guest,
            &K8sMsg::Progress("waiting for active guest Kubernetes operation".into()),
        )
        .unwrap();
        drop(guest);
    });
    let mut accepted = false;
    let mut deleted = false;
    let err = read_reset_answer(
        &mut host,
        &mut accepted,
        &mut deleted,
        &mut || {},
        &mut |_| {},
    )
    .unwrap_err();
    t.join().unwrap();
    assert!(err.to_string().contains("closed"), "{err:#}");
    assert!(!accepted, "queued reset must not count as attempted");
    assert!(!deleted);

    // Once ResetAccepted arrives, a later close leaves accepted=true.
    let (mut host, mut guest) = UnixStream::pair().unwrap();
    let t = thread::spawn(move || {
        k8s::write(&mut guest, &K8sMsg::ResetQueued).unwrap();
        k8s::write(&mut guest, &K8sMsg::ResetAccepted).unwrap();
        k8s::write(&mut guest, &K8sMsg::Progress("stopping k3s".into())).unwrap();
        drop(guest);
    });
    let mut accepted = false;
    let mut deleted = false;
    read_reset_answer(
        &mut host,
        &mut accepted,
        &mut deleted,
        &mut || {},
        &mut |_| {},
    )
    .unwrap_err();
    t.join().unwrap();
    assert!(accepted, "accepted reset must stay accepted");
    assert!(!deleted);
}

#[test]
fn read_reset_answer_enforces_typed_ack_sequence_and_not_started() {
    // 1. Typed ResetAccepted -> ResetDataCleared -> Done sequence fires on_data_deleted once.
    let (mut host, mut guest) = UnixStream::pair().unwrap();
    let t = thread::spawn(move || {
        k8s::write(&mut guest, &K8sMsg::ResetAccepted).unwrap();
        k8s::write(&mut guest, &K8sMsg::Progress("stopping k3s".into())).unwrap();
        k8s::write(&mut guest, &K8sMsg::ResetDataCleared).unwrap();
        k8s::write(&mut guest, &K8sMsg::ResetDataCleared).unwrap();
        k8s::write(&mut guest, &K8sMsg::Done).unwrap();
    });
    let mut accepted = false;
    let mut deleted = false;
    let mut deleted_calls = 0usize;
    let mut progress = Vec::new();
    read_reset_answer(
        &mut host,
        &mut accepted,
        &mut deleted,
        &mut || deleted_calls += 1,
        &mut |m| progress.push(m.to_string()),
    )
    .unwrap();
    t.join().unwrap();
    assert!(accepted);
    assert!(deleted);
    assert_eq!(deleted_calls, 1);
    assert!(
        progress.iter().any(|m| m == "cluster data removed"),
        "{progress:?}"
    );

    // 2. Done without ResetDataCleared fails cleanly.
    let (mut host, mut guest) = UnixStream::pair().unwrap();
    let t = thread::spawn(move || {
        k8s::write(&mut guest, &K8sMsg::ResetAccepted).unwrap();
        k8s::write(&mut guest, &K8sMsg::Done).unwrap();
    });
    let mut accepted = false;
    let mut deleted = false;
    let mut deleted_calls = 0usize;
    let err = read_reset_answer(
        &mut host,
        &mut accepted,
        &mut deleted,
        &mut || deleted_calls += 1,
        &mut |_| {},
    )
    .unwrap_err();
    t.join().unwrap();
    assert!(accepted);
    assert!(!deleted);
    assert_eq!(deleted_calls, 0);
    assert!(
        err.to_string()
            .contains("without confirming cluster data deletion"),
        "{err:#}"
    );

    // 3. Queued Progress followed by ResetNotStarted keeps accepted=false.
    let (mut host, mut guest) = UnixStream::pair().unwrap();
    let t = thread::spawn(move || {
        k8s::write(&mut guest, &K8sMsg::ResetQueued).unwrap();
        k8s::write(
            &mut guest,
            &K8sMsg::Progress("waiting for active guest Kubernetes operation".into()),
        )
        .unwrap();
        k8s::write(
            &mut guest,
            &K8sMsg::ResetNotStarted(
                "timed out waiting for active guest Kubernetes operation".into(),
            ),
        )
        .unwrap();
    });
    let mut accepted = false;
    let mut deleted = false;
    let mut deleted_calls = 0usize;
    let mut progress = Vec::new();
    let err = read_reset_answer(
        &mut host,
        &mut accepted,
        &mut deleted,
        &mut || deleted_calls += 1,
        &mut |m| progress.push(m.to_string()),
    )
    .unwrap_err();
    t.join().unwrap();
    assert_eq!(
        err.to_string(),
        "timed out waiting for active guest Kubernetes operation"
    );
    assert!(!accepted, "ResetNotStarted must keep accepted=false");
    assert!(!deleted);
    assert_eq!(deleted_calls, 0);
    assert!(
        progress
            .iter()
            .any(|m| m == "waiting for active guest Kubernetes operation"),
        "{progress:?}"
    );
}

#[test]
fn api_proxy_and_dns_server_stop_via_wakeup_pipe_without_self_connect() {
    let dir = std::env::temp_dir().join(format!("kat-k8s-wake-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(dir.join("run")).unwrap();

    let mut proxy = ApiProxy::start(&dir).unwrap();
    assert!(proxy.rest_socket().unwrap().exists());
    proxy.stop();
    assert!(!dir.join("run").join(PROXY_SOCKET_NAME).exists());

    let mut dns = DnsServer::start_ephemeral().unwrap();
    assert_ne!(dns.port, 0);
    dns.stop();

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn forward_guest_tcp_filters_disallowed_endpoints_and_relays_allowed() {
    use std::net::Shutdown;

    let dir = temp_k8s_home("fwd-filter");
    fs::create_dir_all(dir.join("run")).unwrap();
    let ulistener = UnixListener::bind(socket_path(&dir)).unwrap();
    let guest_accepts = Arc::new(AtomicUsize::new(0));
    let guest_accepts_t = Arc::clone(&guest_accepts);

    let guest = thread::spawn(move || {
        for _ in 0..2 {
            let (mut conn, _) = ulistener.accept().unwrap();
            guest_accepts_t.fetch_add(1, Ordering::SeqCst);
            accept_hello(&mut conn);
            let req = k8s::read(&mut conn).unwrap().unwrap();
            assert!(matches!(
                req,
                K8sMsg::Connect {
                    ref addr,
                    port: 8080
                } if addr == "10.42.0.5"
            ));
            k8s::write(&mut conn, &K8sMsg::Done).unwrap();
            let Some(K8sMsg::Data(d)) = k8s::read(&mut conn).unwrap() else {
                panic!("expected Data frame");
            };
            assert!(matches!(
                k8s::read(&mut conn).unwrap(),
                Some(K8sMsg::DataEnd)
            ));
            k8s::write(&mut conn, &K8sMsg::Data(d)).unwrap();
            k8s::write(&mut conn, &K8sMsg::DataEnd).unwrap();
        }
    });

    // Part 1: socket 0 has filter_endpoints=true with allowed=[172.16.1.200] (rejects 127.0.0.1);
    // socket 1 has filter_endpoints=false (accepts unfiltered).
    let l0 = TcpListener::bind("127.0.0.1:0").unwrap();
    let l1 = TcpListener::bind("127.0.0.1:0").unwrap();
    let p0 = l0.local_addr().unwrap().port();
    let p1 = l1.local_addr().unwrap().port();
    let filtered = crate::net::LoopbackTcpListener::from_listeners_filtered_for_test(
        vec![l0, l1],
        vec![Ipv4Addr::new(172, 16, 1, 200)],
        vec![true, false],
    );
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let rt = crate::runtime::handle();
    let task = rt.spawn(super::proxy::serve_guest_tcp_listener(
        dir.clone(),
        filtered,
        "10.42.0.5".into(),
        8080,
        shutdown_rx,
    ));

    // Disallowed endpoint is dropped immediately without contacting the guest socket.
    let mut rejected = TcpStream::connect(("127.0.0.1", p0)).unwrap();
    rejected
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut one = [0u8; 1];
    match rejected.read(&mut one) {
        Ok(0) => {}
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::UnexpectedEof
            ) => {}
        other => panic!("expected endpoint filter rejection (EOF/reset), got {other:?}"),
    }
    assert_eq!(guest_accepts.load(Ordering::SeqCst), 0);

    // Unfiltered socket relays normally.
    let mut allowed_unfiltered = TcpStream::connect(("127.0.0.1", p1)).unwrap();
    allowed_unfiltered
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    allowed_unfiltered.write_all(b"ping").unwrap();
    allowed_unfiltered.shutdown(Shutdown::Write).unwrap();
    let mut reply = Vec::new();
    allowed_unfiltered.read_to_end(&mut reply).unwrap();
    assert_eq!(reply, b"ping");
    assert_eq!(guest_accepts.load(Ordering::SeqCst), 1);

    let _ = shutdown_tx.send(true);
    crate::runtime::block_on(async move {
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    });

    // Part 2: filter_endpoints=true with allowed=[127.0.0.1] accepts and relays 127.0.0.1.
    let l2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let p2 = l2.local_addr().unwrap().port();
    let allowed_filtered = crate::net::LoopbackTcpListener::from_listeners_filtered_for_test(
        vec![l2],
        vec![Ipv4Addr::LOCALHOST],
        vec![true],
    );
    let (shutdown_tx2, shutdown_rx2) = tokio::sync::watch::channel(false);
    let task2 = rt.spawn(super::proxy::serve_guest_tcp_listener(
        dir.clone(),
        allowed_filtered,
        "10.42.0.5".into(),
        8080,
        shutdown_rx2,
    ));

    let mut allowed_client = TcpStream::connect(("127.0.0.1", p2)).unwrap();
    allowed_client
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    allowed_client.write_all(b"pong").unwrap();
    allowed_client.shutdown(Shutdown::Write).unwrap();
    let mut reply2 = Vec::new();
    allowed_client.read_to_end(&mut reply2).unwrap();
    assert_eq!(reply2, b"pong");
    assert_eq!(guest_accepts.load(Ordering::SeqCst), 2);

    let _ = shutdown_tx2.send(true);
    crate::runtime::block_on(async move {
        tokio::time::timeout(Duration::from_secs(3), task2)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    });

    guest.join().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn connect_handshake_times_out_when_guest_stalls() {
    use std::sync::mpsc;

    let dir = temp_k8s_home("hs-timeout");
    fs::create_dir_all(dir.join("run")).unwrap();
    let ulistener = UnixListener::bind(socket_path(&dir)).unwrap();
    let (release_tx, release_rx) = mpsc::channel();
    let guest = thread::spawn(move || {
        let (_conn, _) = ulistener.accept().unwrap();
        let _ = release_rx.recv();
    });

    let started = Instant::now();
    let err = crate::runtime::block_on(super::proxy::connect_handshake_with_timeout(
        &dir,
        Duration::from_millis(80),
    ))
    .unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(
        err.to_string().contains("timed out"),
        "expected handshake timeout error, got: {err:#}"
    );

    let _ = release_tx.send(());
    guest.join().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn connect_handshake_eof_gives_outdated_guest_hint() {
    let dir = temp_k8s_home("hs-eof");
    fs::create_dir_all(dir.join("run")).unwrap();
    let ulistener = UnixListener::bind(socket_path(&dir)).unwrap();
    let guest = thread::spawn(move || {
        // 1. Immediate drop upon accept (write-side disconnect or early EOF).
        let (conn1, _) = ulistener.accept().unwrap();
        drop(conn1);

        // 2. Read Hello first, then close (read-side EOF).
        let (mut conn2, _) = ulistener.accept().unwrap();
        assert!(matches!(
            k8s::read(&mut conn2).unwrap(),
            Some(K8sMsg::Hello { .. })
        ));
        drop(conn2);
    });

    let err1 = crate::runtime::block_on(super::proxy::connect_handshake_with_timeout(
        &dir,
        Duration::from_secs(2),
    ))
    .unwrap_err();
    assert!(
        format!("{err1:#}").contains("outdated"),
        "expected outdated-guest hint on immediate drop, got: {err1:#}"
    );

    let err2 = crate::runtime::block_on(super::proxy::connect_handshake_with_timeout(
        &dir,
        Duration::from_secs(2),
    ))
    .unwrap_err();
    assert!(
        format!("{err2:#}").contains("outdated"),
        "expected outdated-guest hint on post-Hello EOF, got: {err2:#}"
    );

    guest.join().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn subscribe_if_running_rejects_post_shutdown_and_notifies_active_subscriber() {
    let (tx, _rx) = tokio::sync::watch::channel(false);
    let mut sub = super::proxy::subscribe_if_running(&tx).expect("should subscribe while running");
    assert!(!*sub.borrow());

    let _ = tx.send(true);
    assert!(
        super::proxy::subscribe_if_running(&tx).is_none(),
        "must return None once shutdown has been signalled"
    );
    crate::runtime::block_on(async move {
        sub.changed().await.unwrap();
        assert!(*sub.borrow());
    });
}

#[test]
fn api_proxy_stop_cancels_active_relay_promptly() {
    let dir = temp_k8s_home("proxy-cancel");
    fs::create_dir_all(dir.join("run")).unwrap();

    let ulistener = UnixListener::bind(api_socket_path(&dir)).unwrap();
    let (accepted_tx, accepted_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let upstream = thread::spawn(move || {
        let (_conn, _) = ulistener.accept().unwrap();
        let _ = accepted_tx.send(());
        let _ = release_rx.recv();
    });

    let mut proxy = ApiProxy::start(&dir).unwrap();
    let mut client = std::net::TcpStream::connect(("127.0.0.1", proxy.port)).unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    accepted_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("relay did not connect to upstream api socket");

    let t = Instant::now();
    proxy.stop();
    assert!(
        t.elapsed() < Duration::from_secs(1),
        "ApiProxy::stop stalled with active relay: {:?}",
        t.elapsed()
    );

    let mut buf = [0u8; 16];
    let n = client.read(&mut buf).unwrap();
    assert_eq!(n, 0, "expected client TCP EOF after proxy stop");

    let _ = release_tx.send(());
    upstream.join().unwrap();
    let _ = fs::remove_dir_all(&dir);
}
