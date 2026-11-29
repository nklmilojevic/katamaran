//! Running containers from the guest's Docker API, and pinned root
//! filesystems opened safely via `pidfd_open` + namespace/cgroup verification.

use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::time::{Duration, Instant};

use crate::fsops;
use crate::layout::Containers;
use crate::nodes::AnchorTarget;

/// How long a listing is reused: Finder and `ls` ask several times per
/// directory view.
const CACHE: Duration = Duration::from_millis(250);
const MAX_HTTP_RESPONSE: usize = 16 << 20;

#[derive(Clone, Debug, PartialEq, Eq)]
struct ContainerEntry {
    name: String,
    id: String,
    pid: i32,
}

type Cached = Option<(Instant, Vec<ContainerEntry>)>;

pub struct DockerContainers {
    pub socket: PathBuf,
    /// containerd's runc v2 task directory: `<id>/init.pid` per container.
    pub tasks: PathBuf,
    cache: Mutex<Cached>,
    refreshing: Mutex<()>,
}

impl Default for DockerContainers {
    fn default() -> Self {
        DockerContainers {
            socket: "/run/docker.sock".into(),
            tasks: "/run/containerd/io.containerd.runtime.v2.task/moby".into(),
            cache: Mutex::new(None),
            refreshing: Mutex::new(()),
        }
    }
}

impl Containers for DockerContainers {
    fn list_names(&self) -> Vec<String> {
        self.snapshot().into_iter().map(|e| e.name).collect()
    }

    fn open(&self, name: &str) -> Option<AnchorTarget> {
        let entry = self.snapshot().into_iter().find(|e| e.name == name)?;
        match fsops::open_container_root(entry.pid, &entry.id) {
            Ok((root_fd, pidfd)) => Some(AnchorTarget {
                fd: Arc::new(root_fd),
                pidfd: Some(Arc::new(pidfd)),
                instance_tag: Some(entry.id),
            }),
            Err(_) => {
                let mut cache = self.lock_cache();
                if let Some((_, list)) = &mut *cache {
                    list.retain(|e| !(e.name == name && e.id == entry.id && e.pid == entry.pid));
                }
                None
            }
        }
    }
}

impl DockerContainers {
    fn lock_cache(&self) -> MutexGuard<'_, Cached> {
        self.cache.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn snapshot(&self) -> Vec<ContainerEntry> {
        let stale = {
            let cache = self.lock_cache();
            if let Some((at, list)) = &*cache {
                if at.elapsed() < CACHE {
                    return list.clone();
                }
                Some(list.clone())
            } else {
                None
            }
        };

        let _refresh = match self.refreshing.try_lock() {
            Ok(g) => g,
            Err(TryLockError::WouldBlock) => {
                if let Some(s) = stale {
                    return s;
                }
                match self.refreshing.lock() {
                    Ok(g) => g,
                    Err(e) => e.into_inner(),
                }
            }
            Err(TryLockError::Poisoned(e)) => e.into_inner(),
        };

        // Re-check cache in case another thread finished refreshing while we waited.
        {
            let cache = self.lock_cache();
            if let Some((at, list)) = &*cache
                && at.elapsed() < CACHE
            {
                return list.clone();
            }
        }

        match self.fetch() {
            Ok(fresh) => {
                let mut cache = self.lock_cache();
                *cache = Some((Instant::now(), fresh.clone()));
                fresh
            }
            Err(_) => {
                let mut cache = self.lock_cache();
                if let Some((at, prev)) = &mut *cache {
                    *at = Instant::now();
                    prev.clone()
                } else {
                    *cache = Some((Instant::now(), Vec::new()));
                    Vec::new()
                }
            }
        }
    }

    fn fetch(&self) -> io::Result<Vec<ContainerEntry>> {
        let body = http_get(&self.socket, "/containers/json")?;
        let parsed = try_parse_containers(&body)?;
        let Ok(tasks_fd) = fsops::open_root_dir(&self.tasks) else {
            return Ok(Vec::new());
        };
        Ok(parsed
            .into_iter()
            .filter_map(|(id, name)| {
                let pid = read_init_pid(&tasks_fd, &id)?;
                Some(ContainerEntry { name, id, pid })
            })
            .collect())
    }
}

fn read_init_pid(tasks_fd: &std::os::fd::OwnedFd, id: &str) -> Option<i32> {
    let id_fd = fsops::walk(tasks_fd, id.as_bytes()).ok()?;
    let pid_fd = fsops::openat(&id_fd, b"init.pid", libc::O_RDONLY | libc::O_NONBLOCK, 0).ok()?;
    let st = fsops::fstat(&pid_fd).ok()?;
    if !st.is_reg() {
        return None;
    }
    let mut s = String::new();
    std::fs::File::from(pid_fd)
        .take(64)
        .read_to_string(&mut s)
        .ok()?;
    let pid: i32 = s.trim().parse().ok()?;
    (pid > 1).then_some(pid)
}

fn try_parse_containers(body: &[u8]) -> io::Result<Vec<(String, String)>> {
    let serde_json::Value::Array(list) =
        serde_json::from_slice(body).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?
    else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected JSON array from /containers/json",
        ));
    };
    Ok(list
        .iter()
        .filter_map(|c| {
            let id = c.get("Id")?.as_str()?;
            let name = c.get("Names")?.as_array()?.first()?.as_str()?;
            let name = name.strip_prefix('/').unwrap_or(name);
            let id_ok = !id.is_empty() && id.bytes().all(|b| b.is_ascii_hexdigit());
            id_ok.then(|| (id.to_string(), name.to_string()))
        })
        .collect())
}

/// (id, name) of each container in a `/containers/json` answer.
pub fn parse_containers(body: &[u8]) -> Vec<(String, String)> {
    try_parse_containers(body).unwrap_or_default()
}

/// A minimal HTTP/1.0 GET over a Unix socket (no keep-alive, no chunking).
pub fn http_get(socket: &std::path::Path, path: &str) -> io::Result<Vec<u8>> {
    let mut s = UnixStream::connect(socket)?;
    s.set_read_timeout(Some(Duration::from_secs(5)))?;
    s.set_write_timeout(Some(Duration::from_secs(2)))?;
    s.write_all(format!("GET {path} HTTP/1.0\r\nHost: docker\r\n\r\n").as_bytes())?;
    let mut resp = Vec::new();
    s.take((MAX_HTTP_RESPONSE + 1) as u64)
        .read_to_end(&mut resp)?;
    if resp.len() > MAX_HTTP_RESPONSE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "HTTP response exceeds 16 MiB limit",
        ));
    }
    split_response(&resp)
}

fn split_response(resp: &[u8]) -> io::Result<Vec<u8>> {
    let end = resp
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| io::Error::other("no HTTP header end"))?;
    let status = &resp[..end];
    if !(status.starts_with(b"HTTP/1.0 200") || status.starts_with(b"HTTP/1.1 200")) {
        let line = status.split(|&b| b == b'\r').next().unwrap_or_default();
        return Err(io::Error::other(String::from_utf8_lossy(line).into_owned()));
    }
    Ok(resp[end + 4..].to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_container_list() {
        let body = br#"[{"Id":"abc123","Names":["/web"],"State":"running"},
            {"Id":"def","Names":["/db","/web/db"]},{"Id":"../x","Names":["/evil"]},{"Names":["/noid"]}]"#;
        assert_eq!(
            parse_containers(body),
            vec![
                ("abc123".to_string(), "web".to_string()),
                ("def".to_string(), "db".to_string())
            ]
        );
        assert!(parse_containers(b"{}").is_empty());
        assert!(parse_containers(b"not json").is_empty());
        assert!(try_parse_containers(b"[{\"Id\":\"abc\"").is_err());
        assert!(try_parse_containers(b"{}").is_err());
    }

    #[test]
    fn splits_http_responses() {
        assert_eq!(
            split_response(b"HTTP/1.0 200 OK\r\nA: b\r\n\r\n[1]").unwrap(),
            b"[1]"
        );
        let e = split_response(b"HTTP/1.0 500 Internal\r\n\r\nx").unwrap_err();
        assert!(e.to_string().contains("500"));
        assert!(split_response(b"garbage").is_err());
    }

    #[test]
    fn lists_containers_from_a_fake_daemon() {
        let d = std::env::temp_dir().join(format!("kat-nfs-docker-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join("tasks/abc")).unwrap();
        std::fs::write(d.join("tasks/abc/init.pid"), "4242\n").unwrap();
        let sock = d.join("d.sock");
        let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
        let t = std::thread::spawn(move || {
            let (mut c, _) = listener.accept().unwrap();
            let mut req = [0u8; 256];
            let n = c.read(&mut req).unwrap();
            assert!(req[..n].starts_with(b"GET /containers/json HTTP/1.0"));
            c.write_all(b"HTTP/1.0 200 OK\r\n\r\n[{\"Id\":\"abc\",\"Names\":[\"/web\"]},{\"Id\":\"fed\",\"Names\":[\"/gone\"]}]")
                .unwrap();
        });
        let dc = DockerContainers {
            socket: sock,
            tasks: d.join("tasks"),
            cache: Mutex::new(None),
            refreshing: Mutex::new(()),
        };
        let want = vec!["web".to_string()];
        assert_eq!(dc.list_names(), want);
        t.join().unwrap();
        // Cached: the fake daemon is gone, the answer is the same.
        assert_eq!(dc.list_names(), want);
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn stale_cache_returned_on_error_and_concurrent_refresh_nonblocking() {
        let d = std::env::temp_dir().join(format!("kat-nfs-docker-stale-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join("tasks/abc")).unwrap();
        std::fs::write(d.join("tasks/abc/init.pid"), "4242\n").unwrap();
        let sock = d.join("d.sock");
        let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();

        let dc = Arc::new(DockerContainers {
            socket: sock.clone(),
            tasks: d.join("tasks"),
            cache: Mutex::new(None),
            refreshing: Mutex::new(()),
        });

        // 1. Populate valid cache.
        let t1 = std::thread::spawn({
            let dc = dc.clone();
            move || dc.list_names()
        });
        {
            let (mut c, _) = listener.accept().unwrap();
            let mut req = [0u8; 256];
            let _ = c.read(&mut req).unwrap();
            c.write_all(b"HTTP/1.0 200 OK\r\n\r\n[{\"Id\":\"abc\",\"Names\":[\"/web\"]}]")
                .unwrap();
        }
        assert_eq!(t1.join().unwrap(), vec!["web".to_string()]);

        // 2. Expire cache artificially and have next refresh block on the socket.
        {
            let mut c = dc.lock_cache();
            if let Some((at, _)) = &mut *c {
                *at = Instant::now() - Duration::from_secs(5);
            }
        }
        let (accepted_tx, accepted_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let server_thread = std::thread::spawn(move || {
            // Connection 2: hang until released, then send truncated JSON (error).
            let (mut c, _) = listener.accept().unwrap();
            let mut req = [0u8; 256];
            let _ = c.read(&mut req).unwrap();
            let _ = accepted_tx.send(());
            let _ = release_rx.recv();
            let _ = c.write_all(b"HTTP/1.0 200 OK\r\n\r\n[{\"Id\":\"abc\"");
        });

        let refresher = std::thread::spawn({
            let dc = dc.clone();
            move || dc.list_names()
        });
        // Wait deterministically until refresher is holding `refreshing` and blocked on socket.
        accepted_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        // Concurrent caller must return stale ["web"] immediately without waiting for refresher!
        let start = Instant::now();
        assert_eq!(dc.list_names(), vec!["web".to_string()]);
        assert!(start.elapsed() < Duration::from_secs(1));

        // Unblock refresher -> it receives truncated JSON error, must still preserve ["web"]!
        let _ = release_tx.send(());
        assert_eq!(refresher.join().unwrap(), vec!["web".to_string()]);
        assert_eq!(dc.list_names(), vec!["web".to_string()]);
        server_thread.join().unwrap();
        std::fs::remove_dir_all(&d).unwrap();
    }
}
