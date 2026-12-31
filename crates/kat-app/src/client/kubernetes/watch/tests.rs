use super::*;
use serde_json::json;
use std::{
    io::{BufRead, BufReader, Read, Write},
    os::unix::net::{UnixListener, UnixStream},
    thread,
};

#[test]
fn watch_encodes_opaque_resource_versions() -> Result<()> {
    assert_eq!(
        watch_path("pods", "a/b c?&=")?,
        "/api/v1/pods?watch=1&allowWatchBookmarks=true&resourceVersion=a%2Fb%20c%3F%26%3D&timeoutSeconds=300"
    );
    for version in ["", "1\r\nbad", "2\t", "x\0"] {
        assert!(watch_path("pods", version).is_err());
    }
    Ok(())
}

#[test]
fn only_the_current_uid_can_be_deleted_and_bookmarks_advance_silently() -> Result<()> {
    let data = Mutex::new(Cache::default());
    let dirty = AtomicBool::new(false);
    let mut version = "0".to_owned();
    for (action, uid, rv, phase, changed, count) in [
        ("ADDED", "old", "1", "Pending", true, 1),
        ("MODIFIED", "old", "2", "Pending", false, 1),
        ("MODIFIED", "old", "3", "Running", true, 1),
        ("BOOKMARK", "", "4", "", false, 1),
        ("ADDED", "new", "5", "Running", true, 1),
        ("DELETED", "old", "6", "Running", false, 1),
        ("DELETED", "new", "7", "Running", true, 0),
    ] {
        let message = json!({"type":action, "object":{
            "metadata":{"name":"web", "uid":uid, "resourceVersion":rv},
            "status":{"phase":phase}
        }});
        assert!(apply(
            "pods",
            &serde_json::to_vec(&message)?,
            &data,
            &dirty,
            &mut version
        )?);
        assert_eq!(dirty.swap(false, Ordering::Relaxed), changed);
        assert_eq!(lock(&data).entries.len(), count);
        assert_eq!(version, rv);
    }
    assert_eq!(lock(&data).bytes, 0);
    assert!(!apply(
        "pods",
        br#"{"type":"FUTURE"}"#,
        &data,
        &dirty,
        &mut version
    )?);
    assert_eq!(version, "7");
    assert!(
        apply(
            "pods",
            br#"{"type":"ERROR","object":{"code":410}}"#,
            &data,
            &dirty,
            &mut version
        )
        .is_err()
    );
    Ok(())
}

fn wait_for(mut predicate: impl FnMut() -> bool) {
    let start = Instant::now();
    while !predicate() {
        assert!(start.elapsed() < Duration::from_secs(4));
        thread::sleep(Duration::from_millis(10));
    }
}

fn accept(listener: &UnixListener, path: &str) -> Result<UnixStream> {
    let (stream, _) = listener.accept()?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut lines = BufReader::new(&stream).lines();
    assert_eq!(lines.next().unwrap()?, format!("GET {path} HTTP/1.1"));
    for line in lines {
        if line?.is_empty() {
            break;
        }
    }
    Ok(stream)
}

fn reply(mut stream: UnixStream, code: &str, body: &str) -> Result<()> {
    write!(
        stream,
        "HTTP/1.1 {code}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )?;
    Ok(())
}

#[test]
fn watch_resumes_after_bookmark_and_cancels_on_hide() -> Result<()> {
    let dir = tempfile::tempdir_in("/tmp")?;
    let path = dir.path().join("watch.sock");
    let listener = UnixListener::bind(&path)?;
    let slot = Mutex::new(Slot::default());
    lock(&slot).interest(true);
    let server = thread::spawn(move || -> Result<UnixStream> {
        reply(
            accept(&listener, "/api/v1/pods")?,
            "200 OK",
            r#"{"metadata":{"resourceVersion":"1"},"items":[]}"#,
        )?;
        let mut stream = accept(&listener, &watch_path("pods", "1")?)?;
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
        )?;
        for chunk in [
            "\r\n{\"type\":\"ADDED\",",
            "\"object\":{\"metadata\":{\"name\":\"web\",\"uid\":\"p\",\"resourceVersion\":\"2\"}}}\r\n",
            r#"{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"3"}}}"#,
        ] {
            write!(stream, "{:x}\r\n{chunk}\r\n", chunk.len())?;
        }
        write!(stream, "0\r\n\r\n")?;
        drop(stream);
        let mut resumed = accept(&listener, &watch_path("pods", "3")?)?;
        write!(
            resumed,
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
        )?;
        Ok(resumed)
    });
    let data = cache_at(&slot, "pods", &path)?;
    wait_for(|| server.is_finished());
    let mut resumed = server.join().unwrap()?;
    assert!(lock(&slot).interest(true));
    assert!(Arc::ptr_eq(&data, &cache_at(&slot, "pods", &path)?));
    assert_eq!(lock(&data).rows()[0].id, "default/web");
    lock(&slot).interest(false);
    assert_eq!(resumed.read(&mut [0])?, 0);
    Ok(())
}

#[test]
fn expired_or_broken_watch_relists_on_next_refresh() -> Result<()> {
    let dir = tempfile::tempdir_in("/tmp")?;
    let path = dir.path().join("watch.sock");
    let listener = UnixListener::bind(&path)?;
    let slot = Mutex::new(Slot::default());
    lock(&slot).interest(true);
    let server = thread::spawn(move || -> Result<()> {
        for (rv, status, body) in [
            ("1", "410 Gone", ""),
            ("2", "200 OK", r#"{"type":"ERROR","object":{"code":410}}"#),
            ("3", "200 OK", "invalid json"),
            ("4", "200 OK", ""),
        ] {
            let list =
                json!({"metadata":{"resourceVersion":rv},"items":[{"metadata":{"name":rv}}]});
            reply(
                accept(&listener, "/api/v1/services")?,
                "200 OK",
                &list.to_string(),
            )?;
            reply(
                accept(&listener, &watch_path("services", rv)?)?,
                status,
                body,
            )?;
        }
        Ok(())
    });
    for rv in ["1", "2", "3", "4"] {
        let data = cache_at(&slot, "services", &path)?;
        assert_eq!(lock(&data).rows()[0].title, rv);
        wait_for(|| {
            lock(&slot)
                .stream
                .as_ref()
                .is_some_and(|s| s.cancel.is_closed())
        });
    }
    server.join().unwrap()?;
    Ok(())
}

#[tokio::test]
async fn watch_limits_lines_and_times_out_unresponsive_streams() -> Result<()> {
    let dir = tempfile::tempdir_in("/tmp")?;
    let path = dir.path().join("watch.sock");
    let listener = UnixListener::bind(&path)?;
    let data = Mutex::new(Cache::default());
    let dirty = AtomicBool::new(false);
    let server = thread::spawn(move || -> Result<()> {
        let mut stream = accept(&listener, &watch_path("pods", "1")?)?;
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
            MAX_LINE + 1
        )?;
        stream.write_all(&vec![b' '; MAX_LINE + 1])?;
        drop(stream);
        let mut stalled = accept(&listener, &watch_path("pods", "2")?)?;
        write!(
            stalled,
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
        )?;
        assert_eq!(stalled.read(&mut [0])?, 0);
        Ok(())
    });
    let oversized = follow(
        &path,
        "pods",
        "1".into(),
        &data,
        &dirty,
        Duration::from_secs(10),
    )
    .await
    .unwrap_err();
    assert_eq!(oversized.to_string(), "Watch line too large");
    let stalled = follow(
        &path,
        "pods",
        "2".into(),
        &data,
        &dirty,
        Duration::from_millis(300),
    )
    .await
    .unwrap_err();
    assert!(
        stalled
            .downcast_ref::<reqwest::Error>()
            .is_some_and(reqwest::Error::is_timeout)
    );
    tokio::task::spawn_blocking(move || server.join().unwrap()).await??;
    Ok(())
}

#[test]
fn service_details_follow_pod_labels_in_the_same_namespace() -> Result<()> {
    let mut services = Cache::default();
    for name in ["api", "other"] {
        services.update(
            "services",
            &json!({
                "metadata":{"name":name},
                "spec":{"selector":{"app":"web","tier":"api"}}
            }),
            false,
        )?;
    }
    services.update(
        "services",
        &json!({"metadata":{"name":"manual"},"spec":{"selector":{}}}),
        false,
    )?;
    let mut pods = Cache::default();
    for (ns, name, tier) in [
        ("other", "foreign", "api"),
        ("default", "worker", "job"),
        ("default", "web-2", "api"),
        ("default", "web-1", "api"),
    ] {
        pods.update("pods",&json!({"metadata":{"name":name,"namespace":ns,"labels":{"app":"web","tier":tier,"extra":"ok"}}}),false)?;
    }
    let rows = services.service_rows(Some("default/api"), Some(&pods));
    assert!(
        rows[0]
            .detail
            .ends_with("Pods              web-1\n                  web-2\n"),
        "{}",
        rows[0].detail
    );
    assert!(!rows[2].detail.contains("Pods"));
    assert!(
        !services.service_rows(Some("default/manual"), Some(&pods))[1]
            .detail
            .contains("Pods")
    );
    for name in ["web-1", "web-2"] {
        pods.update(
            "pods",
            &json!({"metadata":{"name":name,"labels":{"app":"web"}}}),
            false,
        )?;
    }
    assert!(
        services.service_rows(Some("default/api"), Some(&pods))[0]
            .detail
            .ends_with("Pods              None\n")
    );
    assert!(
        services.service_rows(Some("default/api"), None)[0]
            .detail
            .ends_with("Pods              Unavailable\n")
    );
    Ok(())
}
