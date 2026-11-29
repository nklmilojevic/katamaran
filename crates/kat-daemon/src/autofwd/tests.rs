use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use super::budget::{
    MIN_LISTENER_FDS, PROCESS_MAX_RELAY_CONNS, RelayBudget, TARGET_PROCESS_NOFILE, UnitsGuard,
    auto_conn_limit_for_budget, auto_listener_fd_limit_for_budget, current_nofile_limit,
    effective_nofile_limit, kernel_maxfiles_per_proc, process_fd_budget,
    published_conn_limit_for_budget, target_nofile_for_limits,
};
use super::relay::LiveRelays;
use super::*;

struct MockUnixServer {
    path: PathBuf,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    accept_task: Option<tokio::task::JoinHandle<()>>,
}

impl std::ops::Deref for MockUnixServer {
    type Target = Path;

    fn deref(&self) -> &Self::Target {
        &self.path
    }
}

impl Drop for MockUnixServer {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.accept_task.take() {
            crate::runtime::block_on(async move {
                let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
            });
        }
    }
}

fn bind_mock_unix_server<F, Fut>(sock: PathBuf, handler: F) -> MockUnixServer
where
    F: Fn(tokio::net::UnixStream) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let rt = crate::runtime::handle();
    let listener = {
        let _g = rt.enter();
        tokio::net::UnixListener::bind(&sock).unwrap()
    };
    let (shutdown_tx, mut shutdown) = tokio::sync::watch::channel(false);
    let handler = Arc::new(handler);
    let accept_task = rt.spawn(async move {
        let mut conns = tokio::task::JoinSet::new();
        loop {
            while conns.try_join_next().is_some() {}
            let accepted = tokio::select! {
                biased;
                _ = shutdown.wait_for(|v| *v) => None,
                res = listener.accept() => Some(res),
            };
            match accepted {
                Some(Ok((conn, _))) => {
                    let mut conn_shutdown = shutdown.clone();
                    let handler = Arc::clone(&handler);
                    conns.spawn(async move {
                        tokio::select! {
                            biased;
                            _ = conn_shutdown.wait_for(|v| *v) => {}
                            _ = handler(conn) => {}
                        }
                    });
                }
                Some(Err(_)) | None => break,
            }
        }
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    });
    MockUnixServer {
        path: sock,
        shutdown_tx,
        accept_task: Some(accept_task),
    }
}

/// A fake guest: reads the port header, answers "<port>:" and echoes.
fn fake_guest(dir: &Path) -> MockUnixServer {
    bind_mock_unix_server(dir.join("autofwd.sock"), |mut conn| async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut port = [0u8; 2];
        if conn.read_exact(&mut port).await.is_err() {
            return;
        }
        let prefix = format!("{}:", u16::from_le_bytes(port));
        if conn.write_all(prefix.as_bytes()).await.is_err() {
            return;
        }
        let (mut r, mut w) = tokio::io::split(conn);
        let _ = tokio::io::copy(&mut r, &mut w).await;
        let _ = w.shutdown().await;
    })
}

/// A fake gvproxy PerPort upstream: answers "gv:" and echoes.
fn fake_per_port_server(dir: &Path, port: u16) -> MockUnixServer {
    bind_mock_unix_server(Upstream::socket(dir, port), |mut conn| async move {
        use tokio::io::AsyncWriteExt;
        if conn.write_all(b"gv:").await.is_err() {
            return;
        }
        let (mut r, mut w) = tokio::io::split(conn);
        let _ = tokio::io::copy(&mut r, &mut w).await;
        let _ = w.shutdown().await;
    })
}

/// Bind a fresh port outside macOS's ephemeral range (49152..=65535)
/// directly via `fwd.add`, avoiding a throwaway probe listener whose fd
/// could briefly be inherited by a parallel test subprocess on macOS.
fn add_free_port(fwd: &mut AutoForwards) -> u16 {
    use std::sync::atomic::AtomicU16;
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let base = (std::process::id() % 8_000) as u16;
    for _ in 0..256 {
        let off = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = 36_000u16 + (base.wrapping_add(off) % 10_000);
        if matches!(fwd.add(port), Ok(true)) {
            return port;
        }
    }
    panic!("could not find a free test port");
}

fn round_trip(port: u16, msg: &str) -> String {
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
    // Written while the echo is read, or both directions' buffers fill.
    let mut w = s.try_clone().unwrap();
    let msg = msg.to_string();
    let writer = thread::spawn(move || {
        w.write_all(msg.as_bytes()).unwrap();
        w.shutdown(Shutdown::Write).unwrap();
    });
    let mut out = String::new();
    s.read_to_string(&mut out)
        .unwrap_or_else(|e| panic!("round_trip({port}) read failed after {out:?}: {e}"));
    writer.join().unwrap();
    out
}

#[test]
fn forwards_connections_with_their_port_until_removed() {
    let dir = std::env::temp_dir().join(format!("kat-autofwd-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let guest = fake_guest(&dir);
    let mut fwd = AutoForwards::new(&guest);
    let a = add_free_port(&mut fwd);
    assert!(!fwd.add(a).unwrap(), "added twice");
    let b = add_free_port(&mut fwd);
    assert_eq!(round_trip(a, "hello"), format!("{a}:hello"));
    // Large enough to need many reads in both directions.
    let big = "x".repeat(4 << 20);
    assert_eq!(round_trip(b, &big), format!("{b}:{big}"));

    // A relayed connection outlives the forward's removal.
    let mut open = TcpStream::connect(("127.0.0.1", a)).unwrap();
    open.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    open.write_all(b"x").unwrap();
    let mut head = vec![0u8; format!("{a}:x").len()];
    open.read_exact(&mut head).unwrap();
    assert_eq!(head, format!("{a}:x").as_bytes());
    assert!(fwd.remove(a));
    assert!(!fwd.remove(a));
    // Poll briefly in case a parallel test subprocess (gvproxy) inherited
    // the listener during macOS's non-atomic socket()+FIOCLEX window.
    let assert_closed = |port: u16| {
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while TcpStream::connect(("127.0.0.1", port)).is_ok() {
            assert!(
                std::time::Instant::now() < deadline,
                "still listening on {port}"
            );
            thread::sleep(Duration::from_millis(10));
        }
    };
    assert_closed(a);
    open.write_all(b"y").unwrap();
    let mut tail = [0u8; 1];
    open.read_exact(&mut tail).unwrap();
    assert_eq!(&tail, b"y");

    // The Mac's port is busy: refused, nothing kept.
    let busy = TcpListener::bind("127.0.0.1:0").unwrap();
    let busy_port = busy.local_addr().unwrap().port();
    assert!(fwd.add(busy_port).is_err());
    assert!(!fwd.remove(busy_port));

    fwd.clear();
    assert_closed(b);
    drop(fwd);
    drop(guest);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn remove_shuts_down_promptly_and_enforces_concurrency_cap() {
    let dir = std::env::temp_dir().join(format!("kat-autofwd-cap-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let guest = fake_guest(&dir);
    let mut fwd = AutoForwards::with_limit(
        Upstream::AutoForward(guest.to_path_buf()),
        &[Ipv4Addr::LOCALHOST],
        ConnLimit::Shared(2),
    );
    let port = add_free_port(&mut fwd);

    // Hold two open relayed connections (fills the cap of 2).
    let mut c1 = TcpStream::connect(("127.0.0.1", port)).unwrap();
    c1.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    c1.write_all(b"a").unwrap();
    let mut buf = vec![0u8; format!("{port}:a").len()];
    c1.read_exact(&mut buf).unwrap();

    let mut c2 = TcpStream::connect(("127.0.0.1", port)).unwrap();
    c2.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    c2.write_all(b"b").unwrap();
    c2.read_exact(&mut buf).unwrap();

    // A third concurrent connection is rejected immediately (EOF / reset),
    // never silently queued until the read timeout expires.
    let mut c3 = TcpStream::connect(("127.0.0.1", port)).unwrap();
    c3.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let mut one = [0u8; 1];
    match c3.read(&mut one) {
        Ok(0) => {}
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::UnexpectedEof
            ) => {}
        other => panic!("expected cap rejection (EOF or reset), got {other:?}"),
    }
    drop(c3);

    // Removing the forward signals the accept task via the shutdown watch
    // channel and awaits it, so it returns promptly even while existing
    // connections remain open.
    let t = std::time::Instant::now();
    assert!(fwd.remove(port));
    assert!(
        t.elapsed() < Duration::from_secs(3),
        "remove took {:?}",
        t.elapsed()
    );
    // The listening socket is closed once remove() returns. Poll briefly on
    // AddrInUse in case a parallel test subprocess briefly inherited the fd
    // during macOS's non-atomic socket()+FIOCLEX window.
    let bind_deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        match TcpListener::bind(("127.0.0.1", port)) {
            Ok(rebound) => {
                drop(rebound);
                break;
            }
            Err(e)
                if e.kind() == io::ErrorKind::AddrInUse
                    && std::time::Instant::now() < bind_deadline =>
            {
                thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("still listening on {port}: {e:?}"),
        }
    }

    // Releasing slots restores capacity when re-added.
    let _ = c1.shutdown(Shutdown::Both);
    let _ = c2.shutdown(Shutdown::Both);
    drop(c1);
    drop(c2);
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while fwd.active_conns.load(Ordering::Acquire) != 0 && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(fwd.active_conns.load(Ordering::Acquire), 0);
    assert!(fwd.add(port).unwrap());
    assert_eq!(round_trip(port, "ok"), format!("{port}:ok"));
    fwd.clear();
    drop(fwd);
    drop(guest);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn per_port_upstream_relays_to_the_ports_socket() {
    let dir = std::env::temp_dir().join(format!("kat-autofwd-pp-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut fwd = AutoForwards::with(Upstream::PerPort(dir.clone()), &[Ipv4Addr::LOCALHOST]);
    let port = add_free_port(&mut fwd);
    // What gvproxy serves for the port: here, an echo with a marker.
    let server = fake_per_port_server(&dir, port);
    assert_eq!(round_trip(port, "hello"), "gv:hello");
    drop(server);
    assert_eq!(fwd.label(), "127.0.0.1");
    fwd.clear();
    drop(fwd);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn published_conn_limit_scales_with_nofile_headroom() {
    // Every nofile tier strictly partitions forwarding descriptors into
    // non-overlapping listener + relay pools inside usable headroom.
    assert_eq!(process_fd_budget(Some(256)), (42, 43));
    let b256 = RelayBudget::with_limits(42, 43);
    assert!(b256.max_fds() <= 128);
    assert_eq!(
        published_conn_limit_for_budget(&b256),
        ConnLimit::PerPort {
            per_port: 21,
            total: 43
        }
    );

    assert_eq!(process_fd_budget(Some(1024)), (170, 171));
    let b1024 = RelayBudget::with_limits(170, 171);
    assert!(b1024.max_fds() <= 512);
    assert_eq!(
        published_conn_limit_for_budget(&b1024),
        ConnLimit::PerPort {
            per_port: 85,
            total: 171
        }
    );

    assert_eq!(process_fd_budget(Some(2560)), (426, 427));
    let b2560 = RelayBudget::with_limits(426, 427);
    assert!(b2560.max_fds() <= 1280);
    assert_eq!(
        published_conn_limit_for_budget(&b2560),
        ConnLimit::PerPort {
            per_port: PUBLISHED_MAX_CONNS_PER_PORT,
            total: 427
        }
    );

    assert_eq!(
        process_fd_budget(Some(10240)),
        (682, PROCESS_MAX_RELAY_CONNS)
    );
    let bmax = RelayBudget::with_limits(682, PROCESS_MAX_RELAY_CONNS);
    assert_eq!(
        published_conn_limit_for_budget(&bmax),
        ConnLimit::PerPort {
            per_port: PUBLISHED_MAX_CONNS_PER_PORT,
            total: PUBLISHED_MAX_CONNS_TOTAL
        }
    );
    assert_eq!(process_fd_budget(None), (682, PROCESS_MAX_RELAY_CONNS));

    // Automatic forwards reserve half of both the shared relay ceiling and
    // the listener descriptor ceiling when published TCP also uses daemon
    // relays, and can use the full budget when published ports go straight
    // through gvproxy.
    assert_eq!(
        auto_conn_limit_for_budget(&b256, true),
        ConnLimit::Shared(21)
    );
    assert_eq!(
        auto_conn_limit_for_budget(&b256, false),
        ConnLimit::Shared(43)
    );
    assert_eq!(auto_listener_fd_limit_for_budget(&b256, true), Some(21));
    assert_eq!(auto_listener_fd_limit_for_budget(&b256, false), None);

    assert_eq!(
        auto_conn_limit_for_budget(&b1024, true),
        ConnLimit::Shared(85)
    );
    assert_eq!(
        auto_conn_limit_for_budget(&bmax, true),
        ConnLimit::Shared(MAX_CONNS)
    );
    assert_eq!(auto_listener_fd_limit_for_budget(&bmax, true), Some(341));

    // Soft-limit raise calculation: lifts launchd's 256 soft limit to
    // TARGET_PROCESS_NOFILE, respects lower hard/kernel caps, never lowers.
    assert_eq!(
        target_nofile_for_limits(256, libc::RLIM_INFINITY, None),
        Some(TARGET_PROCESS_NOFILE)
    );
    assert_eq!(
        target_nofile_for_limits(256, libc::RLIM_INFINITY, Some(1024)),
        Some(1024)
    );
    assert_eq!(
        target_nofile_for_limits(256, 2048, Some(138_240)),
        Some(2048)
    );
    assert_eq!(target_nofile_for_limits(256, 256, Some(138_240)), None);
    assert_eq!(
        target_nofile_for_limits(TARGET_PROCESS_NOFILE, libc::RLIM_INFINITY, Some(138_240)),
        None
    );
    assert_eq!(
        target_nofile_for_limits(TARGET_PROCESS_NOFILE * 4, libc::RLIM_INFINITY, None),
        None
    );
    assert_eq!(
        target_nofile_for_limits(libc::RLIM_INFINITY, libc::RLIM_INFINITY, Some(1024)),
        None
    );

    // macOS enforces min(RLIMIT_NOFILE, kern.maxfilesperproc), including
    // when RLIMIT_NOFILE is RLIM_INFINITY.
    assert_eq!(
        process_fd_budget(effective_nofile_limit(Some(10_240), Some(1024))),
        (170, 171)
    );
    assert_eq!(
        process_fd_budget(effective_nofile_limit(None, Some(1024))),
        (170, 171)
    );
    assert_eq!(
        process_fd_budget(effective_nofile_limit(Some(256), Some(1024))),
        (42, 43)
    );
    assert_eq!(
        process_fd_budget(effective_nofile_limit(Some(10_240), Some(138_240))),
        (682, PROCESS_MAX_RELAY_CONNS)
    );
    #[cfg(target_os = "macos")]
    assert!(kernel_maxfiles_per_proc().is_some_and(|n| n > 0));
}

#[test]
fn raise_nofile_limit_lifts_256_soft_limit_to_full_budget() {
    const CHILD_ENV: &str = "KATAMARAN_TEST_NOFILE_CHILD";
    if std::env::var_os(CHILD_ENV).is_some() {
        // Isolated single-test child process: simulate macOS launchd's
        // 256 soft limit and verify `RelayBudget::from_process_limits()`
        // raises it to the full default forwarding budget (clamped by
        // `kern.maxfilesperproc` when lower).
        let mut lim = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) }, 0);
        let hard_allows_target =
            lim.rlim_max == libc::RLIM_INFINITY || lim.rlim_max >= TARGET_PROCESS_NOFILE;
        let kernel_allows_target =
            kernel_maxfiles_per_proc().is_none_or(|k| k >= TARGET_PROCESS_NOFILE);
        if !hard_allows_target || !kernel_allows_target {
            return;
        }
        let low = libc::rlimit {
            rlim_cur: 256,
            rlim_max: lim.rlim_max,
        };
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &low) }, 0);
        assert_eq!(current_nofile_limit(), Some(256));

        let budget = RelayBudget::from_process_limits();
        assert!(
            current_nofile_limit().is_none_or(|n| n >= TARGET_PROCESS_NOFILE),
            "expected soft RLIMIT_NOFILE >= {TARGET_PROCESS_NOFILE}, got {:?}",
            current_nofile_limit()
        );
        assert_eq!(budget.max_listener_fds(), 682);
        assert_eq!(budget.max(), PROCESS_MAX_RELAY_CONNS);
        assert_eq!(
            auto_conn_limit_for_budget(&budget, false),
            ConnLimit::Shared(MAX_CONNS)
        );
        assert_eq!(
            published_conn_limit_for_budget(&budget),
            ConnLimit::PerPort {
                per_port: PUBLISHED_MAX_CONNS_PER_PORT,
                total: PUBLISHED_MAX_CONNS_TOTAL,
            }
        );
        return;
    }

    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "autofwd::tests::raise_nofile_limit_lifts_256_soft_limit_to_full_budget",
        ])
        .env(CHILD_ENV, "1")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "nofile child check failed ({}): {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn listener_descriptors_are_capped_and_reclaimed_without_active_clients() {
    let dir = std::env::temp_dir().join(format!("kat-autofwd-lcap-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // 2 listener fds = 2 single-address ports (1 listener socket fd each),
    // plus a disjoint pool of 4 relays.
    let shared = RelayBudget::with_limits(2, 4);
    let guest = fake_guest(&dir);
    let mut fwd = AutoForwards::with_limits_and_budget(
        Upstream::AutoForward(guest.to_path_buf()),
        &[Ipv4Addr::LOCALHOST],
        ConnLimit::Shared(4),
        None,
        shared.clone(),
    );

    let p1 = add_free_port(&mut fwd);
    assert_eq!(shared.listener_fds(), 1);
    assert_eq!(shared.active_fds(), 1);

    let p2 = add_free_port(&mut fwd);
    assert_eq!(shared.listener_fds(), 2);
    assert_eq!(shared.active_fds(), 2);

    // Even with zero active clients, a 3rd idle port is rejected before
    // opening any sockets.
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let p3 = probe.local_addr().unwrap().port();
    drop(probe);
    let err = fwd.add(p3).unwrap_err();
    assert!(
        matches!(err, AddError::CapacityExhausted(ref msg) if msg.contains("forward descriptor limit reached")),
        "unexpected error: {err:?}"
    );
    assert_eq!(shared.listener_fds(), 2);
    assert!(!fwd.contains(p3));

    // Live relays still work at 100% listener saturation thanks to the
    // disjoint relay descriptor pool.
    assert_eq!(round_trip(p1, "still-works"), format!("{p1}:still-works"));

    // Removing a port reclaims its 1 descriptor once its listener task exits,
    // allowing a new port to bind.
    assert!(fwd.remove(p1));
    assert_eq!(shared.listener_fds(), 1);
    assert!(fwd.add(p3).unwrap());
    assert_eq!(shared.listener_fds(), 2);
    assert_eq!(round_trip(p3, "reclaimed"), format!("{p3}:reclaimed"));

    drop(fwd);
    drop(guest);
    assert_eq!(shared.listener_fds(), 0);
    assert_eq!(shared.active(), 0);
    assert_eq!(shared.active_fds(), 0);
    let _ = p2;
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn listener_budget_charges_only_bound_sockets_with_missing_alias_and_low_port() {
    let missing = Ipv4Addr::new(198, 51, 100, 200);
    assert!(
        !crate::net::is_loopback_interface_addr(missing),
        "test expects {missing} not to be assigned to lo0"
    );
    let dir =
        std::env::temp_dir().join(format!("kat-autofwd-missing-alias-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // Only 1 listener fd available (1 socket), yet two addresses are configured
    // (localhost + an unassigned alias). Filtering unassigned addresses first
    // lets localhost bind within 1 fd.
    let shared = RelayBudget::with_limits(1, 4);
    let guest = fake_guest(&dir);
    let mut fwd = AutoForwards::with_limits_and_budget(
        Upstream::AutoForward(guest.to_path_buf()),
        &[Ipv4Addr::LOCALHOST, missing],
        ConnLimit::Shared(4),
        None,
        shared.clone(),
    );

    let high = add_free_port(&mut fwd);
    assert_eq!(shared.listener_fds(), 1);
    assert_eq!(fwd.bound_addrs(high), Some(&[Ipv4Addr::LOCALHOST][..]));
    assert_eq!(round_trip(high, "hi"), format!("{high}:hi"));
    assert!(fwd.remove(high));
    assert_eq!(shared.listener_fds(), 0);

    // Privileged low port also succeeds in 1 fd.
    let (low, added) = crate::net::try_test_low_port(|p| fwd.add(p));
    assert!(added);
    assert_eq!(shared.listener_fds(), 1);
    assert_eq!(round_trip(low, "low"), format!("{low}:low"));
    assert!(fwd.remove(low));
    assert_eq!(shared.listener_fds(), 0);

    // Direct bind_on_reserved check: when a bind runs out of slots, zero
    // reservations remain leaked.
    let slots = Arc::new(AtomicUsize::new(0));
    let (_low2, (listener, permits)) = crate::net::try_test_low_port(|p| {
        LoopbackTcpListener::bind_on_reserved(&[Ipv4Addr::LOCALHOST, missing], p, || {
            UnitsGuard::try_acquire(&slots, 1, 1)
        })
    });
    assert_eq!(permits.len(), 1);
    assert_eq!(slots.load(Ordering::Acquire), 1);
    drop(listener);
    drop(permits);
    assert_eq!(slots.load(Ordering::Acquire), 0);

    drop(fwd);
    drop(guest);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn capacity_preflight_serializes_with_failed_concurrent_bind_reservation() {
    let dir = std::env::temp_dir().join(format!("kat-autofwd-preflight-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // Only 1 shared listener fd available. Simulate an in-flight bind
    // holding the bind lock and reserving 1 slot before failing without
    // calling `notify_listener_released`.
    let shared = RelayBudget::with_limits(1, 4);
    let mut published = AutoForwards::with_limits_and_budget(
        Upstream::PerPort(dir.clone()),
        &[Ipv4Addr::LOCALHOST],
        published_conn_limit_for_budget(&shared),
        None,
        shared.clone(),
    );

    let bind_guard = shared.lock_listener_bind();
    let temp_slot = shared
        .try_acquire_listener(1, &Arc::new(AtomicUsize::new(0)), None)
        .unwrap();
    assert_eq!(shared.listener_fds(), 1);

    let started = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let s2 = started.clone();
    let d2 = done.clone();
    let checker = thread::spawn(move || {
        s2.store(true, Ordering::SeqCst);
        let res = published.check_listener_capacity();
        d2.store(true, Ordering::SeqCst);
        res
    });

    while !started.load(Ordering::SeqCst) {
        thread::sleep(Duration::from_millis(1));
    }
    thread::sleep(Duration::from_millis(20));
    assert!(
        !done.load(Ordering::SeqCst),
        "preflight must wait for the in-flight bind lock"
    );

    drop(temp_slot);
    drop(bind_guard);

    checker
        .join()
        .unwrap()
        .expect("preflight must observe released descriptors after failed bind");
    assert_eq!(shared.listener_fds(), 0);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn automatic_listeners_reserve_descriptor_budget_for_published_ports() {
    let dir = std::env::temp_dir().join(format!("kat-autofwd-lreserve-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // 4 shared listener fds (4 single-address ports total): automatic
    // forwards are capped at 2 fds (2 ports), reserving 2 fds (2 ports) for
    // published Docker/Kubernetes services.
    let shared = RelayBudget::with_limits(4, 4);
    let guest_sock = fake_guest(&dir);
    let mut auto = AutoForwards::with_limits_and_budget(
        Upstream::AutoForward(guest_sock.to_path_buf()),
        &[Ipv4Addr::LOCALHOST],
        auto_conn_limit_for_budget(&shared, true),
        auto_listener_fd_limit_for_budget(&shared, true),
        shared.clone(),
    );
    let mut published = AutoForwards::with_limits_and_budget(
        Upstream::PerPort(dir.clone()),
        &[Ipv4Addr::LOCALHOST],
        published_conn_limit_for_budget(&shared),
        None,
        shared.clone(),
    );

    let _a1 = add_free_port(&mut auto);
    let _a2 = add_free_port(&mut auto);
    assert_eq!(shared.listener_fds(), 2);

    // 3rd automatic port hits its class ceiling (2/2), leaving half free.
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let a3 = probe.local_addr().unwrap().port();
    drop(probe);
    assert!(auto.add(a3).is_err());
    assert_eq!(shared.listener_fds(), 2);

    // Published services still bind 2 ports using their reserved half.
    let p1 = add_free_port(&mut published);
    let _p2 = add_free_port(&mut published);
    assert_eq!(shared.listener_fds(), 4);

    // Published port relays normally while listener budget is 4/4 full.
    let pub_server = fake_per_port_server(&dir, p1);
    assert_eq!(round_trip(p1, "ok"), "gv:ok");
    drop(pub_server);

    // 3rd published port hits the shared listener ceiling (4/4).
    let probe2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let p3 = probe2.local_addr().unwrap().port();
    drop(probe2);
    assert!(published.add(p3).is_err());

    drop(auto);
    drop(published);
    drop(guest_sock);
    assert_eq!(shared.listener_fds(), 0);
    assert_eq!(shared.active_fds(), 0);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn automatic_cap_reserves_shared_capacity_for_published_ports() {
    let dir = std::env::temp_dir().join(format!("kat-autofwd-reserve-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // Shared budget of 4 with published relays enabled: automatic forwards
    // are capped at 2, leaving 2 slots reserved for published services.
    let shared = RelayBudget::new(4);
    let guest_sock = fake_guest(&dir);
    let mut auto = AutoForwards::with_limits_and_budget(
        Upstream::AutoForward(guest_sock.to_path_buf()),
        &[Ipv4Addr::LOCALHOST],
        auto_conn_limit_for_budget(&shared, true),
        auto_listener_fd_limit_for_budget(&shared, true),
        shared.clone(),
    );
    let mut published = AutoForwards::with_limits_and_budget(
        Upstream::PerPort(dir.clone()),
        &[Ipv4Addr::LOCALHOST],
        published_conn_limit_for_budget(&shared),
        None,
        shared.clone(),
    );
    let auto_port = add_free_port(&mut auto);
    let pub_port = add_free_port(&mut published);

    let pub_server = fake_per_port_server(&dir, pub_port);

    let open_auto = |tag: &[u8]| -> TcpStream {
        let mut s = TcpStream::connect(("127.0.0.1", auto_port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(tag).unwrap();
        let mut buf = vec![0u8; format!("{auto_port}:").len() + tag.len()];
        s.read_exact(&mut buf).unwrap();
        s
    };

    // Saturate the automatic forwarder's entire subordinate ceiling (2/2).
    let a1 = open_auto(b"1");
    let a2 = open_auto(b"2");
    assert_conn_rejected(auto_port);
    assert_eq!(shared.active(), 2);

    // Published port still succeeds using the reserved shared capacity.
    assert_eq!(round_trip(pub_port, "reserved"), "gv:reserved");

    drop(pub_server);
    drop(a1);
    drop(a2);
    drop(auto);
    drop(published);
    drop(guest_sock);
    assert_eq!(shared.active(), 0);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn session_teardown_drains_lingering_client_and_returns_shared_budget() {
    let dir = std::env::temp_dir().join(format!("kat-autofwd-drain-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let shared = RelayBudget::new(2);
    let guest_sock = fake_guest(&dir);

    // Session 1: a Mac client connects and keeps its write half open.
    let mut session1 = AutoForwards::with_limit_and_budget(
        Upstream::AutoForward(guest_sock.to_path_buf()),
        &[Ipv4Addr::LOCALHOST],
        ConnLimit::Shared(2),
        shared.clone(),
    );
    let port1 = add_free_port(&mut session1);
    let mut lingering = TcpStream::connect(("127.0.0.1", port1)).unwrap();
    lingering
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    lingering.write_all(b"hi").unwrap();
    let mut head = vec![0u8; format!("{port1}:hi").len()];
    lingering.read_exact(&mut head).unwrap();
    assert_eq!(shared.active(), 1);

    // Simulate VM restart: drop session 1 while `lingering` stays open on
    // the client side (write half NOT closed). Teardown must shut down the
    // relay sockets and reclaim the shared budget slot immediately.
    drop(session1);
    assert_eq!(
        shared.active(),
        0,
        "session teardown must drain lingering relays and return budget permits"
    );
    // The lingering client observes EOF / reset rather than hanging forever.
    let mut one = [0u8; 1];
    match lingering.read(&mut one) {
        Ok(0) => {}
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::UnexpectedEof
            ) => {}
        other => {
            panic!("expected EOF/reset for lingering client after teardown, got {other:?}")
        }
    }

    // Session 2 reuses the same daemon-lifetime budget with full capacity.
    let mut session2 = AutoForwards::with_limit_and_budget(
        Upstream::AutoForward(guest_sock.to_path_buf()),
        &[Ipv4Addr::LOCALHOST],
        ConnLimit::Shared(2),
        shared.clone(),
    );
    let port2 = add_free_port(&mut session2);
    assert_eq!(round_trip(port2, "restarted"), format!("{port2}:restarted"));
    drop(session2);
    assert_eq!(shared.active(), 0);
    drop(lingering);
    drop(guest_sock);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn shared_budget_caps_combined_published_and_automatic_forwards() {
    let dir = std::env::temp_dir().join(format!("kat-autofwd-shared-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let shared = RelayBudget::new(3);
    let guest_sock = fake_guest(&dir);
    let mut auto = AutoForwards::with_limit_and_budget(
        Upstream::AutoForward(guest_sock.to_path_buf()),
        &[Ipv4Addr::LOCALHOST],
        ConnLimit::Shared(10),
        shared.clone(),
    );
    let mut published = AutoForwards::with_limit_and_budget(
        Upstream::PerPort(dir.clone()),
        &[Ipv4Addr::LOCALHOST],
        ConnLimit::PerPort {
            per_port: 10,
            total: 10,
        },
        shared.clone(),
    );

    let auto_port = add_free_port(&mut auto);
    let pub_port = add_free_port(&mut published);

    // Echo server behind the PerPort Unix socket for `pub_port`.
    let pub_server = fake_per_port_server(&dir, pub_port);

    let open_echo = |port: u16, prefix: &str, tag: &[u8]| -> TcpStream {
        let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(tag).unwrap();
        let mut buf = vec![0u8; prefix.len() + tag.len()];
        s.read_exact(&mut buf).unwrap();
        assert_eq!(&buf[..prefix.len()], prefix.as_bytes());
        s
    };

    // 2 automatic relays + 1 published relay fills the shared budget of 3.
    let a1 = open_echo(auto_port, &format!("{auto_port}:"), b"1");
    let a2 = open_echo(auto_port, &format!("{auto_port}:"), b"2");
    let p1 = open_echo(pub_port, "gv:", b"3");
    assert_eq!(shared.active(), 3);

    // Both forwarders are now capped by the shared budget even though
    // neither subordinate limit (10) has been reached.
    assert_conn_rejected(auto_port);
    assert_conn_rejected(pub_port);

    // Dropping an automatic connection frees shared capacity for a
    // published connection to succeed.
    let _ = a1.shutdown(Shutdown::Both);
    drop(a1);
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while shared.active() >= 3 && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(shared.active() < 3, "shared relay slot did not release");
    assert_eq!(round_trip(pub_port, "shared-ok"), "gv:shared-ok");

    let _ = a2.shutdown(Shutdown::Both);
    let _ = p1.shutdown(Shutdown::Both);
    drop(a2);
    drop(p1);
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while shared.active() != 0 && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(shared.active(), 0);

    auto.clear();
    published.clear();
    drop(auto);
    drop(published);
    drop(pub_server);
    drop(guest_sock);
    std::fs::remove_dir_all(&dir).unwrap();
}

fn assert_conn_rejected(port: u16) {
    let mut rejected = TcpStream::connect(("127.0.0.1", port)).unwrap();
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
        other => panic!("expected cap rejection on port {port}, got {other:?}"),
    }
}

#[test]
fn per_port_limit_isolates_busy_port_and_enforces_aggregate_cap() {
    let dir = std::env::temp_dir().join(format!("kat-autofwd-iso-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let guest = fake_guest(&dir);
    let mut fwd = AutoForwards::with_limit(
        Upstream::AutoForward(guest.to_path_buf()),
        &[Ipv4Addr::LOCALHOST],
        ConnLimit::PerPort {
            per_port: 2,
            total: 3,
        },
    );
    let a = add_free_port(&mut fwd);
    let b = add_free_port(&mut fwd);
    let c = add_free_port(&mut fwd);

    let open_active = |port: u16, tag: &[u8]| -> TcpStream {
        let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(tag).unwrap();
        let mut buf = vec![0u8; format!("{port}:").len() + tag.len()];
        s.read_exact(&mut buf).unwrap();
        s
    };

    // Fill port `a`'s per-port quota of 2 (total = 2/3).
    let a1 = open_active(a, b"1");
    let a2 = open_active(a, b"2");
    assert_conn_rejected(a);

    // Unrelated port `b` still gets a slot (per-port isolation; total = 3/3).
    let b1 = open_active(b, b"3");

    // Now the shared aggregate cap (3) is full across `a` + `b`, so both
    // `b` (under its own per-port cap of 2) and `c` (0 open) are rejected.
    assert_conn_rejected(b);
    assert_conn_rejected(c);

    // Releasing one connection on `a` frees aggregate capacity so `c` works.
    let _ = a1.shutdown(Shutdown::Both);
    drop(a1);
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while fwd.active_conns.load(Ordering::Acquire) >= 3 && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        fwd.active_conns.load(Ordering::Acquire) < 3,
        "aggregate relay slot did not release"
    );
    assert_eq!(round_trip(c, "freed"), format!("{c}:freed"));

    let _ = a2.shutdown(Shutdown::Both);
    let _ = b1.shutdown(Shutdown::Both);
    drop(a2);
    drop(b1);
    fwd.clear();
    drop(fwd);
    drop(guest);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn per_port_limit_counts_draining_relays_after_port_is_re_added() {
    let dir = std::env::temp_dir().join(format!("kat-autofwd-readd-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let guest = fake_guest(&dir);
    let mut fwd = AutoForwards::with_limit(
        Upstream::AutoForward(guest.to_path_buf()),
        &[Ipv4Addr::LOCALHOST],
        ConnLimit::PerPort {
            per_port: 2,
            total: 8,
        },
    );
    let open_active = |port: u16, tag: &[u8]| -> TcpStream {
        let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(tag).unwrap();
        let mut buf = vec![0u8; format!("{port}:").len() + tag.len()];
        s.read_exact(&mut buf).unwrap();
        s
    };

    // Fill the port's quota, then remove it: established relays drain.
    let a = add_free_port(&mut fwd);
    let mut a1 = open_active(a, b"1");
    let a2 = open_active(a, b"2");
    assert!(fwd.remove(a));
    a1.write_all(b"still").unwrap();
    let mut echo = [0u8; 5];
    a1.read_exact(&mut echo).unwrap();
    assert_eq!(&echo, b"still");

    // Re-adding the port must still count those draining relays.
    assert!(fwd.add(a).unwrap());
    assert_conn_rejected(a);

    // Once they close, the port gets its quota back.
    let _ = a1.shutdown(Shutdown::Both);
    let _ = a2.shutdown(Shutdown::Both);
    drop(a1);
    drop(a2);
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while (fwd.active_conns.load(Ordering::Acquire) > 0
        || fwd
            .port_conns
            .get(&a)
            .is_some_and(|c| c.load(Ordering::Acquire) > 0))
        && std::time::Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        fwd.active_conns.load(Ordering::Acquire),
        0,
        "draining relays did not release"
    );
    assert_eq!(
        fwd.port_conns.get(&a).map(|c| c.load(Ordering::Acquire)),
        Some(0),
        "draining per-port relay counter did not release"
    );
    assert_eq!(round_trip(a, "back"), format!("{a}:back"));
    let deadline = Instant::now() + Duration::from_secs(2);
    while (fwd.active_conns.load(Ordering::Acquire) > 0
        || fwd
            .port_conns
            .get(&a)
            .is_some_and(|c| c.load(Ordering::Acquire) > 0))
        && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(
        fwd.active_conns.load(Ordering::Acquire),
        0,
        "round_trip relay did not release"
    );
    assert_eq!(
        fwd.port_conns.get(&a).map(|c| c.load(Ordering::Acquire)),
        Some(0),
        "per-port relay counter did not release"
    );

    // Inactive, drained counters are pruned on the next add.
    fwd.remove(a);
    add_free_port(&mut fwd);
    assert!(!fwd.port_conns.contains_key(&a));

    fwd.clear();
    drop(fwd);
    drop(guest);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn tokio_accept_filters_disallowed_peers_and_second_socket_is_not_starved() {
    let dir = std::env::temp_dir().join(format!("kat-autofwd-fair-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let l0 = TcpListener::bind("127.0.0.1:0").unwrap();
    let l1 = TcpListener::bind("127.0.0.1:0").unwrap();
    let p0 = l0.local_addr().unwrap().port();
    let p1 = l1.local_addr().unwrap().port();

    // Socket 0 rejects 127.0.0.1 peers; socket 1 accepts unfiltered.
    let multi = LoopbackTcpListener::from_listeners_filtered_for_test(
        vec![l0, l1],
        vec![Ipv4Addr::new(172, 16, 1, 200)],
        vec![true, false],
    );
    let (parts, allowed_addrs) = multi.into_parts().unwrap();
    let allowed = Arc::new(allowed_addrs);
    let (shutdown_tx, _) = tokio::sync::watch::channel(false);
    let exited = Arc::new(AtomicBool::new(false));
    let budget = RelayBudget::new(16);
    let class_conns = Arc::new(AtomicUsize::new(0));
    let relays = LiveRelays::default();
    let guest = fake_guest(&dir);
    let upstream = Upstream::AutoForward(guest.to_path_buf());

    let rt = crate::runtime::handle();
    let mut handles = Vec::new();
    for (std_l, filter_endpoints) in parts {
        let tokio_l = {
            let _g = rt.enter();
            tokio::net::TcpListener::from_std(std_l).unwrap()
        };
        handles.push(rt.spawn(run_accept_loop(AcceptTaskCtx {
            listener: tokio_l,
            filter_endpoints,
            allowed: Arc::clone(&allowed),
            upstream: upstream.clone(),
            label: "127.0.0.1".into(),
            port: p1,
            shutdown: shutdown_tx.subscribe(),
            exited: Arc::clone(&exited),
            process_budget: budget.clone(),
            class_conns: Arc::clone(&class_conns),
            max_class_conns: 16,
            port_conns: None,
            max_port_conns: None,
            relays: relays.clone(),
        })));
    }

    let flood_stop = Arc::new(AtomicBool::new(false));
    let flooder = {
        let flood_stop = flood_stop.clone();
        thread::spawn(move || {
            while !flood_stop.load(Ordering::Relaxed) {
                if let Ok(s) = TcpStream::connect(("127.0.0.1", p0)) {
                    let _ = s.shutdown(Shutdown::Both);
                }
            }
        })
    };

    for _ in 0..3 {
        assert_eq!(round_trip(p1, "fair"), format!("{p1}:fair"));
    }
    let drain_deadline = Instant::now() + Duration::from_secs(2);
    while (budget.active() != 0 || class_conns.load(Ordering::Acquire) != 0)
        && Instant::now() < drain_deadline
    {
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(budget.active(), 0);
    assert_eq!(class_conns.load(Ordering::Acquire), 0);

    let _ = shutdown_tx.send(true);
    crate::runtime::block_on(async move {
        for h in handles {
            let _ = tokio::time::timeout(Duration::from_secs(5), h)
                .await
                .unwrap();
        }
    });
    assert!(exited.load(Ordering::Acquire));
    flood_stop.store(true, Ordering::SeqCst);
    flooder.join().unwrap();
    relays.shutdown_and_drain();
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn forwards_privileged_low_port() {
    let dir = std::env::temp_dir().join(format!("kat-autofwd-low-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let guest = fake_guest(&dir);
    let mut fwd = AutoForwards::new(&guest);
    let (port, added) = crate::net::try_test_low_port(|p| fwd.add(p));
    assert!(added);
    assert_eq!(round_trip(port, "hi"), format!("{port}:hi"));
    assert!(fwd.remove(port));
    fwd.clear();
    drop(fwd);
    drop(guest);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn reap_exited_reclaims_permits_and_allows_readd() {
    let dir = std::env::temp_dir().join(format!("kat-autofwd-reap-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let budget = RelayBudget::with_limits(8, 16);
    let mut fwd = AutoForwards::with_limits_and_budget(
        Upstream::AutoForward(dir.join("missing.sock")),
        &[Ipv4Addr::LOCALHOST],
        ConnLimit::Shared(4),
        None,
        budget.clone(),
    );
    let port = add_free_port(&mut fwd);
    assert!(fwd.contains(port));
    assert_eq!(budget.listener_fds(), MIN_LISTENER_FDS);
    // Simulate listener accept task exit.
    fwd.active
        .get(&port)
        .unwrap()
        .exited
        .store(true, Ordering::Release);
    assert!(!fwd.contains(port));
    assert!(fwd.ports().is_empty());

    // Reaping frees permits and allows re-adding the same port.
    fwd.remove(port);
    assert_eq!(budget.listener_fds(), 0);
    // Poll briefly on AddrInUse in case a parallel test subprocess briefly
    // inherited the listener fd during macOS's non-atomic socket()+FIOCLEX window.
    let readd_deadline = Instant::now() + Duration::from_secs(2);
    let readded = loop {
        match fwd.add(port) {
            Ok(added) => break added,
            Err(AddError::Io(ref e))
                if e.kind() == io::ErrorKind::AddrInUse && Instant::now() < readd_deadline =>
            {
                thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("re-add after remove failed on {port}: {e:?}"),
        }
    };
    assert!(readded);
    fwd.clear();
    assert_eq!(budget.listener_fds(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn upstream_connect_tracks_socket_and_wakes_on_shutdown() {
    let dir = std::env::temp_dir().join(format!("kat-autofwd-conn-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let sock = dir.join("up.sock");
    let _listener = {
        let _g = crate::runtime::handle().enter();
        tokio::net::UnixListener::bind(&sock).unwrap()
    };

    let relays = LiveRelays::default();
    let upstream = Upstream::AutoForward(sock);
    let tracked = crate::runtime::block_on(upstream.connect_tracked(8080, &relays))
        .unwrap()
        .unwrap();
    drop(tracked);

    // Once shutdown_and_drain closes relays, connect_tracked returns Ok(None).
    relays.shutdown_and_drain();
    assert!(
        crate::runtime::block_on(upstream.connect_tracked(8080, &relays))
            .unwrap()
            .is_none()
    );
    let _ = std::fs::remove_dir_all(&dir);
}
