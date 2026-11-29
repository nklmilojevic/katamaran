use super::http::{BodyFraming, BodyReader, ResponseHead, find_header_end, parse_response_head};
use super::*;
use std::fs;
use std::io::Read;
use std::os::unix::net::UnixListener;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};

const TEST_INTERNAL_PORTS: [u16; 6] = [6443, 6444, 10250, 10256, 10257, 10259];

fn fast_config() -> WatchConfig {
    WatchConfig {
        connect_timeout: Duration::from_secs(2),
        list_timeout: Duration::from_secs(2),
        poll_interval: Duration::from_millis(25),
        watch_timeout_secs: 30,
        watch_read_timeout: Duration::from_secs(2),
        min_clean_watch_duration: Duration::from_millis(50),
        base_backoff: Duration::from_millis(20),
        max_backoff: Duration::from_millis(100),
        fallback_relist_interval: Duration::from_millis(100),
    }
}

fn temp_sock(name: &str) -> PathBufGuard {
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "kat-k8s-port-watch-{name}-{}-{seq}.sock",
        std::process::id()
    ));
    let _ = fs::remove_file(&path);
    PathBufGuard(path)
}

struct PathBufGuard(std::path::PathBuf);
impl Drop for PathBufGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn read_http_req_target(stream: &mut UnixStream) -> String {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let mut raw = Vec::new();
    let mut tmp = [0u8; 2048];
    loop {
        if find_header_end(&raw).is_some() {
            break;
        }
        match stream.read(&mut tmp) {
            Ok(0) | Err(_) => break,
            Ok(n) => raw.extend_from_slice(&tmp[..n]),
        }
    }
    let text = String::from_utf8_lossy(&raw);
    text.lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .unwrap_or("")
        .to_string()
}

fn http_json(status: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

fn http_chunk(s: &str) -> String {
    format!("{:x}\r\n{s}\r\n", s.len())
}

const CHUNKED_HEAD: &str =
    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n";

#[test]
fn extract_service_ports_filters_types_protocols_and_internal_ports() {
    let cluster_ip = serde_json::json!({
        "metadata": {"name": "kubernetes", "namespace": "default"},
        "spec": {"type": "ClusterIP", "ports": [{"protocol": "TCP", "port": 443}]}
    });
    assert!(extract_service_ports(&cluster_ip, &TEST_INTERNAL_PORTS).is_empty());

    let node_port = serde_json::json!({
        "metadata": {"name": "np", "namespace": "default"},
        "spec": {
            "type": "NodePort",
            "ports": [
                {"protocol": "TCP", "port": 80, "nodePort": 30080},
                {"protocol": "UDP", "port": 53, "nodePort": 30053},
                {"port": 8080, "nodePort": 30081},
                {"protocol": "tcp", "port": 9000, "nodePort": 0}
            ]
        }
    });
    assert_eq!(
        extract_service_ports(&node_port, &TEST_INTERNAL_PORTS),
        BTreeSet::from([30080, 30081])
    );

    let lb = serde_json::json!({
        "metadata": {"name": "lb", "namespace": "app"},
        "spec": {
            "type": "LoadBalancer",
            "ports": [
                {"protocol": "TCP", "port": 8080, "nodePort": 31080},
                {"protocol": "TCP", "port": 6443, "nodePort": 31443},
                {"protocol": "UDP", "port": 9000, "nodePort": 31900}
            ]
        }
    });
    assert_eq!(
        extract_service_ports(&lb, &TEST_INTERNAL_PORTS),
        BTreeSet::from([8080, 31080, 31443])
    );
}

#[test]
fn table_applies_list_watch_events_uid_guard_and_errors() {
    let mut table = ServicePortTable::new();
    let list_body = serde_json::json!({
        "kind": "ServiceList",
        "metadata": {"resourceVersion": "10"},
        "items": [
            {
                "metadata": {"name": "kubernetes", "namespace": "default", "uid": "u0"},
                "spec": {"type": "ClusterIP", "ports": [{"port": 443}]}
            },
            {
                "metadata": {"name": "web", "namespace": "default", "uid": "u1"},
                "spec": {"type": "LoadBalancer", "ports": [{"protocol": "TCP", "port": 8080, "nodePort": 31080}]}
            }
        ]
    })
    .to_string();

    let (rv, ports) = table
        .apply_list(list_body.as_bytes(), &TEST_INTERNAL_PORTS)
        .unwrap();
    assert_eq!(rv.as_deref(), Some("10"));
    assert_eq!(ports, Some(BTreeSet::from([8080, 31080])));

    // ADDED NodePort service adds its nodePort.
    let added = serde_json::json!({
        "type": "ADDED",
        "object": {
            "metadata": {"name": "api", "namespace": "shop", "uid": "u2", "resourceVersion": "11"},
            "spec": {"type": "NodePort", "ports": [{"protocol": "TCP", "port": 80, "nodePort": 30080}]}
        }
    })
    .to_string();
    assert_eq!(
        table.apply_watch_line(added.as_bytes(), &TEST_INTERNAL_PORTS),
        WatchLineOutcome::Updated {
            rv: Some("11".into()),
            ports: Some(BTreeSet::from([8080, 30080, 31080])),
        }
    );

    // BOOKMARK advances RV without publishing duplicate ports.
    let bm =
        r#"{"type":"BOOKMARK","object":{"kind":"Service","metadata":{"resourceVersion":"12"}}}"#;
    assert_eq!(
        table.apply_watch_line(bm.as_bytes(), &TEST_INTERNAL_PORTS),
        WatchLineOutcome::Updated {
            rv: Some("12".into()),
            ports: None,
        }
    );

    // MODIFIED switching LoadBalancer -> ClusterIP drops its forwarded ports.
    let downgrade = serde_json::json!({
        "type": "MODIFIED",
        "object": {
            "metadata": {"name": "web", "namespace": "default", "uid": "u1", "resourceVersion": "13"},
            "spec": {"type": "ClusterIP", "ports": [{"protocol": "TCP", "port": 8080}]}
        }
    })
    .to_string();
    assert_eq!(
        table.apply_watch_line(downgrade.as_bytes(), &TEST_INTERNAL_PORTS),
        WatchLineOutcome::Updated {
            rv: Some("13".into()),
            ports: Some(BTreeSet::from([30080])),
        }
    );

    // DELETED with stale UID does not remove current service.
    let stale_del = serde_json::json!({
        "type": "DELETED",
        "object": {
            "metadata": {"name": "api", "namespace": "shop", "uid": "u-old", "resourceVersion": "14"},
            "spec": {"type": "NodePort", "ports": [{"protocol": "TCP", "port": 80, "nodePort": 30080}]}
        }
    })
    .to_string();
    assert_eq!(
        table.apply_watch_line(stale_del.as_bytes(), &TEST_INTERNAL_PORTS),
        WatchLineOutcome::Updated {
            rv: Some("14".into()),
            ports: None,
        }
    );

    // DELETED with matching UID removes its port.
    let del = serde_json::json!({
        "type": "DELETED",
        "object": {
            "metadata": {"name": "api", "namespace": "shop", "uid": "u2", "resourceVersion": "15"}
        }
    })
    .to_string();
    assert_eq!(
        table.apply_watch_line(del.as_bytes(), &TEST_INTERNAL_PORTS),
        WatchLineOutcome::Updated {
            rv: Some("15".into()),
            ports: Some(BTreeSet::new()),
        }
    );

    // ERROR 410 -> Expired; non-410 -> Error.
    let expired = r#"{"type":"ERROR","object":{"kind":"Status","code":410,"reason":"Expired","message":"too old"}}"#;
    assert_eq!(
        table.apply_watch_line(expired.as_bytes(), &TEST_INTERNAL_PORTS),
        WatchLineOutcome::Expired
    );
    let err500 =
        r#"{"type":"ERROR","object":{"kind":"Status","code":500,"message":"internal error"}}"#;
    assert_eq!(
        table.apply_watch_line(err500.as_bytes(), &TEST_INTERNAL_PORTS),
        WatchLineOutcome::Error("internal error".into())
    );
}

#[test]
fn encode_watch_path_percent_encodes_and_rejects_control_bytes() {
    assert_eq!(
        encode_watch_path("912", 300).unwrap(),
        "/api/v1/services?watch=1&allowWatchBookmarks=true&resourceVersion=912&timeoutSeconds=300"
    );
    assert_eq!(
        encode_watch_path("a/b c", 0).unwrap(),
        "/api/v1/services?watch=1&allowWatchBookmarks=true&resourceVersion=a%2Fb%20c"
    );
    for bad in ["", "1\r\nX: y", "1\0", "1\n2"] {
        assert!(encode_watch_path(bad, 300).is_err(), "{bad:?}");
    }
}

#[test]
fn http_head_and_chunked_decoder_validate_framing_and_bounds() {
    let head = parse_response_head(
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/json",
    )
    .unwrap();
    assert_eq!(
        head,
        ResponseHead {
            status: 200,
            framing: BodyFraming::Chunked,
        }
    );
    assert!(
        parse_response_head(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Length: 6").is_err()
    );
    assert!(parse_response_head(b"BADSTATUS").is_err());

    let mut reader = BodyReader::new(BodyFraming::Chunked, Some(16));
    let mut out = Vec::new();
    reader
        .feed(
            b"5;ext=1\r\nhello\r\n6\r\n world\r\n0\r\nX-Trailer: 1\r\n\r\n",
            &mut |c| {
                out.extend_from_slice(c);
                Ok(())
            },
        )
        .unwrap();
    assert!(reader.is_finished());
    reader.finish_eof().unwrap();
    assert_eq!(out, b"hello world");

    // Truncated chunked response fails finish_eof().
    let mut trunc = BodyReader::new(BodyFraming::Chunked, None);
    trunc.feed(b"3\r\nabc\r\n", &mut |_| Ok(())).unwrap();
    assert!(!trunc.is_finished());
    assert!(trunc.finish_eof().is_err());

    // Bounded chunked body rejects overflow.
    let mut capped = BodyReader::new(BodyFraming::Chunked, Some(4));
    assert!(capped.feed(b"5\r\n12345\r\n", &mut |_| Ok(())).is_err());
}

#[test]
fn watch_loop_lists_once_streams_updates_and_resumes_from_bookmark() {
    let sock = temp_sock("bookmark");
    let listener = UnixListener::bind(&sock.0).unwrap();
    let requests = Arc::new(Mutex::new(Vec::<String>::new()));
    let reqs_srv = Arc::clone(&requests);
    let stop = Arc::new(AtomicBool::new(false));
    let stop_srv = Arc::clone(&stop);

    let server = thread::spawn(move || {
        // 1. Initial LIST (rv=10)
        let (mut c1, _) = listener.accept().unwrap();
        reqs_srv.lock().unwrap().push(read_http_req_target(&mut c1));
        let list = serde_json::json!({
            "kind": "ServiceList",
            "metadata": {"resourceVersion": "10"},
            "items": [{
                "metadata": {"name": "web", "namespace": "default", "uid": "u1"},
                "spec": {"type": "LoadBalancer", "ports": [{"protocol": "TCP", "port": 8080, "nodePort": 31080}]}
            }]
        })
        .to_string();
        c1.write_all(http_json("200 OK", &list).as_bytes()).unwrap();
        drop(c1);

        // 2. Watch #1 (rv=10): ADDED api (30080) + BOOKMARK (rv=15) + clean chunked EOF
        let (mut c2, _) = listener.accept().unwrap();
        reqs_srv.lock().unwrap().push(read_http_req_target(&mut c2));
        let ev1 = format!(
            "{}\n",
            serde_json::json!({
                "type": "ADDED",
                "object": {
                    "metadata": {"name": "api", "namespace": "default", "uid": "u2", "resourceVersion": "11"},
                    "spec": {"type": "NodePort", "ports": [{"protocol": "TCP", "port": 80, "nodePort": 30080}]}
                }
            })
        );
        let bm = "{\"type\":\"BOOKMARK\",\"object\":{\"kind\":\"Service\",\"metadata\":{\"resourceVersion\":\"15\"}}}\n";
        let resp2 = format!(
            "{CHUNKED_HEAD}{}{}0\r\n\r\n",
            http_chunk(&ev1),
            http_chunk(bm)
        );
        c2.write_all(resp2.as_bytes()).unwrap();
        drop(c2);

        // 3. Watch #2 must resume directly at rv=15 with NO extra LIST: DELETED web
        let (mut c3, _) = listener.accept().unwrap();
        reqs_srv.lock().unwrap().push(read_http_req_target(&mut c3));
        let ev_del = format!(
            "{}\n",
            serde_json::json!({
                "type": "DELETED",
                "object": {
                    "metadata": {"name": "web", "namespace": "default", "uid": "u1", "resourceVersion": "16"}
                }
            })
        );
        c3.write_all(format!("{CHUNKED_HEAD}{}", http_chunk(&ev_del)).as_bytes())
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        while !stop_srv.load(Ordering::Acquire) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
    });

    let updates = Arc::new(Mutex::new(Vec::<BTreeSet<u16>>::new()));
    let updates_cb = Arc::clone(&updates);
    let stop_cb = Arc::clone(&stop);
    let sock_path = sock.0.clone();
    let cfg = fast_config();
    let client = thread::spawn(move || {
        run_service_port_watch_loop(
            &sock_path,
            &TEST_INTERNAL_PORTS,
            &stop_cb,
            &cfg,
            |ports| {
                let mut guard = updates_cb.lock().unwrap();
                let done = ports == BTreeSet::from([30080]);
                guard.push(ports);
                if done {
                    stop_cb.store(true, Ordering::Release);
                }
            },
            |_| {},
        );
    });

    client.join().unwrap();
    server.join().unwrap();

    assert_eq!(
        *updates.lock().unwrap(),
        vec![
            BTreeSet::from([8080, 31080]),
            BTreeSet::from([8080, 30080, 31080]),
            BTreeSet::from([30080]),
        ]
    );
    assert_eq!(
        *requests.lock().unwrap(),
        vec![
            "/api/v1/services",
            "/api/v1/services?watch=1&allowWatchBookmarks=true&resourceVersion=10&timeoutSeconds=30",
            "/api/v1/services?watch=1&allowWatchBookmarks=true&resourceVersion=15&timeoutSeconds=30",
        ]
    );
}

#[test]
fn watch_loop_relists_on_410_dropped_connection_and_read_timeout() {
    let sock = temp_sock("recovery");
    let listener = UnixListener::bind(&sock.0).unwrap();
    let requests = Arc::new(Mutex::new(Vec::<String>::new()));
    let reqs_srv = Arc::clone(&requests);
    let stop = Arc::new(AtomicBool::new(false));
    let stop_srv = Arc::clone(&stop);

    let server = thread::spawn(move || {
        let send_list = |stream: &mut UnixStream, rv: &str, node_port: u16| {
            let body = serde_json::json!({
                "kind": "ServiceList",
                "metadata": {"resourceVersion": rv},
                "items": [{
                    "metadata": {"name": "svc", "namespace": "default", "uid": "u1"},
                    "spec": {"type": "NodePort", "ports": [{"protocol": "TCP", "port": 80, "nodePort": node_port}]}
                }]
            })
            .to_string();
            stream
                .write_all(http_json("200 OK", &body).as_bytes())
                .unwrap();
        };

        // 1. LIST #1 -> rv=1, port 30001
        let (mut c, _) = listener.accept().unwrap();
        reqs_srv.lock().unwrap().push(read_http_req_target(&mut c));
        send_list(&mut c, "1", 30001);
        drop(c);

        // 2. Watch #1 -> HTTP 410 Gone
        let (mut c, _) = listener.accept().unwrap();
        reqs_srv.lock().unwrap().push(read_http_req_target(&mut c));
        c.write_all(http_json("410 Gone", r#"{"code":410,"reason":"Expired"}"#).as_bytes())
            .unwrap();
        drop(c);

        // 3. LIST #2 -> rv=2, port 30002
        let (mut c, _) = listener.accept().unwrap();
        reqs_srv.lock().unwrap().push(read_http_req_target(&mut c));
        send_list(&mut c, "2", 30002);
        drop(c);

        // 4. Watch #2 -> in-stream ERROR 410 Expired
        let (mut c, _) = listener.accept().unwrap();
        reqs_srv.lock().unwrap().push(read_http_req_target(&mut c));
        let err_ev = "{\"type\":\"ERROR\",\"object\":{\"code\":410,\"reason\":\"Expired\"}}\n";
        c.write_all(format!("{CHUNKED_HEAD}{}", http_chunk(err_ev)).as_bytes())
            .unwrap();
        drop(c);

        // 5. LIST #3 -> rv=3, port 30003
        let (mut c, _) = listener.accept().unwrap();
        reqs_srv.lock().unwrap().push(read_http_req_target(&mut c));
        send_list(&mut c, "3", 30003);
        drop(c);

        // 6. Watch #3 -> abrupt EOF without `0\r\n\r\n` (dropped connection)
        let (mut c, _) = listener.accept().unwrap();
        reqs_srv.lock().unwrap().push(read_http_req_target(&mut c));
        c.write_all(CHUNKED_HEAD.as_bytes()).unwrap();
        drop(c);

        // 7. LIST #4 -> rv=4, port 30004
        let (mut c, _) = listener.accept().unwrap();
        reqs_srv.lock().unwrap().push(read_http_req_target(&mut c));
        send_list(&mut c, "4", 30004);
        drop(c);

        // 8. Watch #4 -> stays silent past watch_read_timeout (150ms)
        let (mut c_silent, _) = listener.accept().unwrap();
        reqs_srv
            .lock()
            .unwrap()
            .push(read_http_req_target(&mut c_silent));
        c_silent.write_all(CHUNKED_HEAD.as_bytes()).unwrap();
        // Hold c_silent open in background while accepting LIST #5.
        let stop_hold = Arc::clone(&stop_srv);
        let holder = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(3);
            while !stop_hold.load(Ordering::Acquire) && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(10));
            }
            drop(c_silent);
        });

        // 9. LIST #5 -> rv=5, port 30005 (final target state!)
        let (mut c, _) = listener.accept().unwrap();
        reqs_srv.lock().unwrap().push(read_http_req_target(&mut c));
        send_list(&mut c, "5", 30005);
        drop(c);

        holder.join().unwrap();
    });

    let mut cfg = fast_config();
    cfg.watch_read_timeout = Duration::from_millis(150);
    let updates = Arc::new(Mutex::new(Vec::<BTreeSet<u16>>::new()));
    let updates_cb = Arc::clone(&updates);
    let stop_cb = Arc::clone(&stop);
    let sock_path = sock.0.clone();
    let client = thread::spawn(move || {
        run_service_port_watch_loop(
            &sock_path,
            &TEST_INTERNAL_PORTS,
            &stop_cb,
            &cfg,
            |ports| {
                let done = ports == BTreeSet::from([30005]);
                updates_cb.lock().unwrap().push(ports);
                if done {
                    stop_cb.store(true, Ordering::Release);
                }
            },
            |_| {},
        );
    });

    client.join().unwrap();
    server.join().unwrap();

    assert_eq!(
        *updates.lock().unwrap(),
        vec![
            BTreeSet::from([30001]),
            BTreeSet::from([30002]),
            BTreeSet::from([30003]),
            BTreeSet::from([30004]),
            BTreeSet::from([30005]),
        ]
    );
    assert_eq!(
        *requests.lock().unwrap(),
        vec![
            "/api/v1/services",
            "/api/v1/services?watch=1&allowWatchBookmarks=true&resourceVersion=1&timeoutSeconds=30",
            "/api/v1/services",
            "/api/v1/services?watch=1&allowWatchBookmarks=true&resourceVersion=2&timeoutSeconds=30",
            "/api/v1/services",
            "/api/v1/services?watch=1&allowWatchBookmarks=true&resourceVersion=3&timeoutSeconds=30",
            "/api/v1/services",
            "/api/v1/services?watch=1&allowWatchBookmarks=true&resourceVersion=4&timeoutSeconds=30",
            "/api/v1/services",
        ]
    );
}

#[test]
fn watch_loop_exits_promptly_when_stop_is_set_during_idle_watch() {
    let sock = temp_sock("stop");
    let listener = UnixListener::bind(&sock.0).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let watch_entered = Arc::new(AtomicBool::new(false));
    let watch_entered_srv = Arc::clone(&watch_entered);
    let stop_srv = Arc::clone(&stop);

    let server = thread::spawn(move || {
        let (mut c1, _) = listener.accept().unwrap();
        let _ = read_http_req_target(&mut c1);
        c1.write_all(
            http_json(
                "200 OK",
                r#"{"metadata":{"resourceVersion":"1"},"items":[]}"#,
            )
            .as_bytes(),
        )
        .unwrap();
        drop(c1);

        let (mut c2, _) = listener.accept().unwrap();
        let _ = read_http_req_target(&mut c2);
        c2.write_all(CHUNKED_HEAD.as_bytes()).unwrap();
        watch_entered_srv.store(true, Ordering::Release);

        let deadline = Instant::now() + Duration::from_secs(3);
        while !stop_srv.load(Ordering::Acquire) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
    });

    let mut cfg = fast_config();
    cfg.watch_read_timeout = Duration::from_secs(60);
    let stop_client = Arc::clone(&stop);
    let sock_path = sock.0.clone();
    let client = thread::spawn(move || {
        run_service_port_watch_loop(
            &sock_path,
            &TEST_INTERNAL_PORTS,
            &stop_client,
            &cfg,
            |_| {},
            |_| {},
        );
    });

    let wait_deadline = Instant::now() + Duration::from_secs(2);
    while !watch_entered.load(Ordering::Acquire) && Instant::now() < wait_deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(watch_entered.load(Ordering::Acquire));

    let t0 = Instant::now();
    stop.store(true, Ordering::Release);
    client.join().unwrap();
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "watcher took too long to stop: {:?}",
        t0.elapsed()
    );
    server.join().unwrap();
}
