use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use kat_proto::PortProto;

use super::api::{MAX_API_RESP_BYTES, http_post, parse_response, post};
use super::forwarder::{MAX_TRANSIENT_RETRIES, spawn_forwarder_with};
use super::gvproxy::{kill_stale, matches_gvproxy_cmd, parse_procargrs2, process_exec_and_args};
use super::loopback::{
    BindError, IP_BOUND_IF, bind_darwin_lo0, is_allowed_v4_pair, is_allowed_v4_pair_with,
};
use super::*;

#[derive(Default)]
struct FakeApi {
    busy: BTreeSet<u16>,
    transient: bool,
    calls: Vec<String>,
}

impl ForwardApi for &mut FakeApi {
    fn expose(&mut self, proto: PortProto, port: u16) -> Result<(), ForwardError> {
        self.calls.push(format!("expose {port}/{}", proto.as_str()));
        if self.transient {
            return Err(ForwardError::Transient(
                "gvproxy API: connection refused".into(),
            ));
        }
        if self.busy.contains(&port) {
            return Err(ForwardError::Refused(
                "listen tcp 127.0.0.1: address already in use".into(),
            ));
        }
        Ok(())
    }

    fn unexpose(&mut self, proto: PortProto, port: u16) -> Result<(), ForwardError> {
        self.calls
            .push(format!("unexpose {port}/{}", proto.as_str()));
        Ok(())
    }
}

const TCP: PortProto = PortProto::Tcp;

#[test]
fn adds_and_removes_forwards_once() {
    let mut api = FakeApi::default();
    let mut f = Forwards::new(&mut api);
    let lo = vec![Ipv4Addr::LOCALHOST];
    assert_eq!(
        f.add(TCP, 8080),
        Some(Event::Forwarded(TCP, 8080, lo.clone()))
    );
    assert_eq!(f.add(TCP, 8080), None);
    assert_eq!(
        f.add(PortProto::Udp, 8080),
        Some(Event::Forwarded(PortProto::Udp, 8080, lo))
    );
    assert_eq!(f.remove(TCP, 8080), Some(Event::Removed(TCP, 8080)));
    assert_eq!(f.remove(TCP, 8080), None);
    assert_eq!(f.remove(TCP, 9999), None);
    assert_eq!(
        f.active().collect::<Vec<_>>(),
        vec![&(PortProto::Udp, 8080)]
    );
    drop(f);
    assert_eq!(
        api.calls,
        ["expose 8080/tcp", "expose 8080/udp", "unexpose 8080/tcp"]
    );
}

#[test]
fn refused_port_is_reported_once_and_retried_after_relisten() {
    let mut api = FakeApi::default();
    api.busy.insert(5000);
    let mut f = Forwards::new(&mut api);
    assert!(matches!(
        f.add(TCP, 5000),
        Some(Event::Refused(TCP, 5000, _))
    ));
    assert_eq!(f.add(TCP, 5000), None);
    // Never exposed, so removing it clears the refusal without calling unexpose.
    assert_eq!(f.remove(TCP, 5000), Some(Event::RefusedCleared(TCP, 5000)));
    assert_eq!(f.remove(TCP, 5000), None);
    assert!(matches!(f.add(TCP, 5000), Some(Event::Refused(..))));
    drop(f);
    assert_eq!(api.calls, ["expose 5000/tcp", "expose 5000/tcp"]);
}

#[test]
fn transient_gvproxy_error_is_not_permanently_refused() {
    let mut api = FakeApi {
        transient: true,
        ..Default::default()
    };
    let mut f = Forwards::new(&mut api);
    assert!(matches!(
        f.add(TCP, 8080),
        Some(Event::Transient(TCP, 8080, _))
    ));
    f.api.transient = false;
    assert_eq!(
        f.add(TCP, 8080),
        Some(Event::Forwarded(TCP, 8080, vec![Ipv4Addr::LOCALHOST]))
    );
}

#[test]
fn failed_unexpose_keeps_port_active() {
    struct FailUnexpose {
        fail: bool,
    }
    impl ForwardApi for FailUnexpose {
        fn expose(&mut self, _: PortProto, _: u16) -> Result<(), ForwardError> {
            Ok(())
        }
        fn unexpose(&mut self, _: PortProto, _: u16) -> Result<(), ForwardError> {
            if self.fail {
                Err(ForwardError::Transient("gvproxy API: busy".into()))
            } else {
                Ok(())
            }
        }
    }
    let mut f = Forwards::new(FailUnexpose { fail: true });
    assert_eq!(
        f.add(TCP, 9000),
        Some(Event::Forwarded(TCP, 9000, vec![Ipv4Addr::LOCALHOST]))
    );
    assert!(matches!(
        f.remove(TCP, 9000),
        Some(Event::RemoveFailed(TCP, 9000, _))
    ));
    assert_eq!(f.active().collect::<Vec<_>>(), vec![&(TCP, 9000)]);
    f.api.fail = false;
    assert_eq!(f.remove(TCP, 9000), Some(Event::Removed(TCP, 9000)));
    assert!(f.active().next().is_none());
}

#[test]
fn forwarder_retries_transient_errors_and_cancels_on_remove() {
    use std::sync::atomic::AtomicUsize;

    struct FlakyApi {
        fail_times: Arc<AtomicUsize>,
        calls: Arc<AtomicUsize>,
    }
    impl ForwardApi for FlakyApi {
        fn expose(&mut self, _: PortProto, _: u16) -> Result<(), ForwardError> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            if n < self.fail_times.load(Ordering::SeqCst) {
                Err(ForwardError::Transient("socket not ready".into()))
            } else {
                Ok(())
            }
        }
        fn unexpose(&mut self, _: PortProto, _: u16) -> Result<(), ForwardError> {
            Ok(())
        }
    }

    // Single Add fails transiently twice, then automatically succeeds without another Add.
    let calls = Arc::new(AtomicUsize::new(0));
    let (ev_tx, ev_rx) = mpsc::channel();
    let tx = spawn_forwarder_with(
        FlakyApi {
            fail_times: Arc::new(AtomicUsize::new(2)),
            calls: calls.clone(),
        },
        Duration::from_millis(10),
        move |e| {
            let _ = ev_tx.send(e);
        },
    )
    .unwrap();
    tx.send(PortChange::Add(TCP, 8080)).unwrap();
    assert!(matches!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Transient(TCP, 8080, _)
    ));
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Forwarded(TCP, 8080, vec![Ipv4Addr::LOCALHOST])
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    drop(tx);

    // Remove cancels a pending transient retry so it never forwards later.
    let calls = Arc::new(AtomicUsize::new(0));
    let (ev_tx, ev_rx) = mpsc::channel();
    let tx = spawn_forwarder_with(
        FlakyApi {
            fail_times: Arc::new(AtomicUsize::new(1)),
            calls: calls.clone(),
        },
        Duration::from_millis(500),
        move |e| {
            let _ = ev_tx.send(e);
        },
    )
    .unwrap();
    tx.send(PortChange::Add(TCP, 8081)).unwrap();
    assert!(matches!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Transient(TCP, 8081, _)
    ));
    tx.send(PortChange::Remove(TCP, 8081, 1)).unwrap();
    // The remove cancels the retry and clears the add's reported error.
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RefusedCleared(TCP, 8081)
    );
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RemoveDone(TCP, 8081, 1)
    );
    assert!(ev_rx.recv_timeout(Duration::from_millis(150)).is_err());
    drop(tx);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn forwarder_retries_failed_unexpose_and_cancels_on_re_add() {
    use std::sync::atomic::AtomicUsize;

    struct FlakyUnexposeApi {
        fail_unexpose_times: Arc<AtomicUsize>,
        unexpose_calls: Arc<AtomicUsize>,
    }
    impl ForwardApi for FlakyUnexposeApi {
        fn expose(&mut self, _: PortProto, _: u16) -> Result<(), ForwardError> {
            Ok(())
        }
        fn unexpose(&mut self, _: PortProto, _: u16) -> Result<(), ForwardError> {
            let n = self.unexpose_calls.fetch_add(1, Ordering::SeqCst);
            if n < self.fail_unexpose_times.load(Ordering::SeqCst) {
                Err(ForwardError::Transient(
                    "gvproxy API: connection reset".into(),
                ))
            } else {
                Ok(())
            }
        }
    }

    // Unexpose fails once then automatically retries and succeeds without a second Remove.
    let unexpose_calls = Arc::new(AtomicUsize::new(0));
    let (ev_tx, ev_rx) = mpsc::channel();
    let tx = spawn_forwarder_with(
        FlakyUnexposeApi {
            fail_unexpose_times: Arc::new(AtomicUsize::new(1)),
            unexpose_calls: unexpose_calls.clone(),
        },
        Duration::from_millis(10),
        move |e| {
            let _ = ev_tx.send(e);
        },
    )
    .unwrap();
    tx.send(PortChange::Add(TCP, 9100)).unwrap();
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Forwarded(TCP, 9100, vec![Ipv4Addr::LOCALHOST])
    );
    tx.send(PortChange::Remove(TCP, 9100, 1)).unwrap();
    assert!(matches!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RemoveFailed(TCP, 9100, _)
    ));
    // The first attempt is reported done right away, exactly once; the
    // background retry then reports the removal.
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RemoveDone(TCP, 9100, 1)
    );
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Removed(TCP, 9100)
    );
    assert!(ev_rx.recv_timeout(Duration::from_millis(150)).is_err());
    assert_eq!(unexpose_calls.load(Ordering::SeqCst), 2);
    drop(tx);

    // A new Add cancels a pending unexpose retry while the port is still active.
    let unexpose_calls = Arc::new(AtomicUsize::new(0));
    let (ev_tx, ev_rx) = mpsc::channel();
    let tx = spawn_forwarder_with(
        FlakyUnexposeApi {
            fail_unexpose_times: Arc::new(AtomicUsize::new(1)),
            unexpose_calls: unexpose_calls.clone(),
        },
        Duration::from_millis(500),
        move |e| {
            let _ = ev_tx.send(e);
        },
    )
    .unwrap();
    tx.send(PortChange::Add(TCP, 9101)).unwrap();
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Forwarded(TCP, 9101, vec![Ipv4Addr::LOCALHOST])
    );
    tx.send(PortChange::Remove(TCP, 9101, 1)).unwrap();
    assert!(matches!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RemoveFailed(TCP, 9101, _)
    ));
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RemoveDone(TCP, 9101, 1)
    );
    tx.send(PortChange::Add(TCP, 9101)).unwrap();
    // The re-add re-reports the forward, replacing the failed removal in
    // status, and cancels the pending unexpose retry.
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Forwarded(TCP, 9101, vec![Ipv4Addr::LOCALHOST])
    );
    assert!(ev_rx.recv_timeout(Duration::from_millis(150)).is_err());
    drop(tx);
    assert_eq!(unexpose_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn direct_unexpose_treats_proxy_not_found_as_removed() {
    let dir = std::env::temp_dir().join(format!("kat-gv-notfound-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let fake = FakeGvproxy::start(&dir);
    let mut api = GvproxyApi::new(fake.api_sock.clone(), GUEST);
    // gvproxy already closed the listener (e.g. the first reply was lost).
    assert_eq!(api.unexpose(TCP, 18_080), Ok(()));
    drop(fake);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn builds_post_request() {
    let r = http_post("/services/forwarder/expose", "{}");
    assert!(r.starts_with("POST /services/forwarder/expose HTTP/1.1\r\n"));
    assert!(r.contains("\r\nContent-Length: 2\r\n"));
    assert!(r.ends_with("\r\n\r\n{}"));
}

#[test]
fn parses_gvproxy_responses() {
    assert_eq!(
        parse_response("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"),
        Ok(())
    );
    assert_eq!(
        parse_response(
            "HTTP/1.1 500 Internal Server Error\r\nContent-Type: text/plain\r\n\r\nlisten tcp 127.0.0.1:22: bind: permission denied\n"
        ),
        Err(ForwardError::Refused(
            "listen tcp 127.0.0.1:22: bind: permission denied".into()
        ))
    );
    assert_eq!(
        parse_response("HTTP/1.1 404 Not Found\r\n\r\n"),
        Err(ForwardError::Refused("HTTP 404".into()))
    );
    assert!(matches!(
        parse_response(""),
        Err(ForwardError::Transient(_))
    ));
    assert!(matches!(
        parse_response("HTTP/1.1 500"),
        Err(ForwardError::Transient(_))
    ));
    assert!(matches!(
        parse_response("garbage 500\r\n\r\n"),
        Err(ForwardError::Transient(_))
    ));
}

#[test]
fn malformed_gvproxy_response_is_retried_and_succeeds() {
    use std::os::unix::net::UnixListener;

    let dir = std::env::temp_dir().join(format!("kat-gvp-malformed-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let sock = dir.join("gvproxy-api.sock");
    let listener = UnixListener::bind(&sock).unwrap();

    let server = thread::spawn(move || {
        for i in 0..2 {
            let (mut conn, _) = listener.accept().unwrap();
            let mut req = [0u8; 512];
            let _ = conn.read(&mut req);
            let reply = if i == 0 {
                b"malformed truncated reply".as_slice()
            } else {
                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".as_slice()
            };
            let _ = conn.write_all(reply);
        }
    });

    let (ev_tx, ev_rx) = mpsc::channel();
    let tx = spawn_forwarder_with(
        GvproxyApi::new(sock, GUEST),
        Duration::from_millis(10),
        move |e| {
            let _ = ev_tx.send(e);
        },
    )
    .unwrap();
    tx.send(PortChange::Add(TCP, 9200)).unwrap();
    assert!(matches!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Transient(TCP, 9200, _)
    ));
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Forwarded(TCP, 9200, vec![Ipv4Addr::LOCALHOST])
    );
    drop(tx);
    server.join().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn in_process_gvproxy_hands_the_vm_its_command_line() {
    let dir = std::env::temp_dir().join(format!("kat-gvp-inproc-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let dir = fs::canonicalize(&dir).unwrap();
    let library = Path::new("/nonexistent/libgvproxy.dylib");
    let log = dir.join("gvproxy.log");
    let mut gv = Gvproxy::in_process(library, &dir, &log, 1500).unwrap();

    let net = gv.network();
    let p = net.in_process.as_ref().expect("in-process network");
    assert_eq!(p.library, library);
    let args = p.args.join(" ");
    for want in [
        format!(
            "-services unix://{}",
            dir.join("gvproxy-api.sock").display()
        ),
        "-mtu 1500".into(),
        format!("-gatewayIP {GATEWAY} -deviceIP {GUEST} -hostIP {HOST}"),
        format!("-api-token-file {}", dir.join("gvproxy.token").display()),
        format!("-log-file {}", log.display()),
    ] {
        assert!(args.contains(&want), "{want:?} missing from {args}");
    }
    for unwanted in ["-listen-vfkit", "-pid-file"] {
        assert!(!args.contains(unwanted), "{unwanted} in {args}");
    }
    assert!(gv.token.is_file());

    // The VM process served the API socket and could not remove it.
    fs::write(&gv.api_socket, "").unwrap();
    gv.stop();
    assert!(!gv.api_socket.exists() && !gv.token.exists());
    fs::remove_dir_all(&dir).unwrap();
}

struct ConnState {
    seq: u32,
    rcv_nxt: u32,
    prefixed: bool,
    fin_sent: bool,
}

/// Minimal Ethernet/ARP/TCP state machine for [`GUEST`]: answers ARP and
/// echoes `"guest:<data>"` on TCP connections to [`GUEST`], shared by both
/// vfkit (`gvproxy` binary) and in-process (`libgvproxy.dylib`) round-trip
/// tests.
struct SyntheticGuestState {
    conns: BTreeMap<(u16, u16), ConnState>,
    next_isn: u32,
}

impl SyntheticGuestState {
    fn new() -> Self {
        Self {
            conns: BTreeMap::new(),
            next_isn: 10_000,
        }
    }

    fn handle_frame(&mut self, frame: &[u8], mut send: impl FnMut(&[u8])) {
        let n = frame.len();
        if n < 14 {
            return;
        }
        let guest_ip = GUEST.octets();
        let src_mac = &frame[6..12];
        let ethertype = u16::from_be_bytes([frame[12], frame[13]]);
        if ethertype == 0x0806 && n >= 42 {
            let op = u16::from_be_bytes([frame[20], frame[21]]);
            if op == 1 && frame[38..42] == guest_ip {
                let mut reply = Vec::with_capacity(42);
                reply.extend_from_slice(&frame[22..28]);
                reply.extend_from_slice(&GUEST_MAC);
                reply.extend_from_slice(&[0x08, 0x06, 0x00, 0x01, 0x08, 0x00, 6, 4, 0x00, 0x02]);
                reply.extend_from_slice(&GUEST_MAC);
                reply.extend_from_slice(&guest_ip);
                reply.extend_from_slice(&frame[22..28]);
                reply.extend_from_slice(&frame[28..32]);
                send(&reply);
            }
        } else if ethertype == 0x0800 && n >= 34 {
            let ihl = usize::from(frame[14] & 0x0f) * 4;
            if frame[23] != 6 || frame[30..34] != guest_ip {
                return;
            }
            let tot = usize::from(u16::from_be_bytes([frame[16], frame[17]]));
            if tot < ihl + 20 || n < 14 + tot {
                return;
            }
            let sip: [u8; 4] = frame[26..30].try_into().unwrap();
            let tcp = &frame[14 + ihl..14 + tot];
            let sport = u16::from_be_bytes([tcp[0], tcp[1]]);
            let dport = u16::from_be_bytes([tcp[2], tcp[3]]);
            let rseq = u32::from_be_bytes([tcp[4], tcp[5], tcp[6], tcp[7]]);
            let thl = usize::from(tcp[12] >> 4) * 4;
            let flags = tcp[13];
            if thl < 20 || thl > tcp.len() {
                return;
            }
            let payload = &tcp[thl..];
            let key = (sport, dport);

            if flags & 0x04 != 0 {
                self.conns.remove(&key);
            } else if flags & 0x02 != 0 {
                let isn = self.next_isn;
                self.next_isn = self.next_isn.wrapping_add(100_000);
                let rcv_nxt = rseq.wrapping_add(1);
                self.conns.insert(
                    key,
                    ConnState {
                        seq: isn.wrapping_add(1),
                        rcv_nxt,
                        prefixed: false,
                        fin_sent: false,
                    },
                );
                let out = SyntheticGuest::tcp_frame(
                    src_mac,
                    guest_ip,
                    sip,
                    dport,
                    sport,
                    isn,
                    rcv_nxt,
                    0x12,
                    &[],
                );
                send(&out);
            } else if let Some(st) = self.conns.get_mut(&key) {
                if !payload.is_empty() && rseq == st.rcv_nxt {
                    st.rcv_nxt = st.rcv_nxt.wrapping_add(payload.len() as u32);
                    let mut echo = Vec::with_capacity(6 + payload.len());
                    if !st.prefixed {
                        echo.extend_from_slice(b"guest:");
                        st.prefixed = true;
                    }
                    echo.extend_from_slice(payload);
                    let out = SyntheticGuest::tcp_frame(
                        src_mac, guest_ip, sip, dport, sport, st.seq, st.rcv_nxt, 0x18, &echo,
                    );
                    st.seq = st.seq.wrapping_add(echo.len() as u32);
                    send(&out);
                }
                if flags & 0x01 != 0
                    && !st.fin_sent
                    && rseq.wrapping_add(payload.len() as u32) == st.rcv_nxt
                {
                    st.rcv_nxt = st.rcv_nxt.wrapping_add(1);
                    let out = SyntheticGuest::tcp_frame(
                        src_mac,
                        guest_ip,
                        sip,
                        dport,
                        sport,
                        st.seq,
                        st.rcv_nxt,
                        0x11,
                        &[],
                    );
                    st.seq = st.seq.wrapping_add(1);
                    st.fin_sent = true;
                    send(&out);
                }
            }
        }
    }
}

/// Minimal guest network responder connected to gvproxy's `-listen-vfkit`
/// unixgram socket: answers ARP for [`GUEST`] and echoes `"guest:<data>"`
/// on TCP connections to [`GUEST`], exercising real payload delivery
/// through gvproxy's gVisor stack and forwarders.
struct SyntheticGuest {
    stop: Arc<AtomicBool>,
    peer_sock: PathBuf,
    thread: Option<JoinHandle<()>>,
}

impl SyntheticGuest {
    fn start(dir: &Path, vfkit_socket: &Path) -> Self {
        use std::os::unix::net::UnixDatagram;

        let peer_sock = dir.join("g.sock");
        let _ = fs::remove_file(&peer_sock);
        let dg = UnixDatagram::bind(&peer_sock).unwrap();
        let buf_sz: libc::c_int = 1 << 20;
        unsafe {
            libc::setsockopt(
                dg.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                (&buf_sz as *const libc::c_int).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
        dg.connect(vfkit_socket).unwrap();
        dg.send(b"VFKT").unwrap();
        dg.set_read_timeout(Some(Duration::from_millis(20)))
            .unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let s_stop = stop.clone();
        let thread = thread::spawn(move || {
            let mut state = SyntheticGuestState::new();
            let mut frame = vec![0u8; 65536];

            while !s_stop.load(Ordering::SeqCst) {
                let n = match dg.recv(&mut frame) {
                    Ok(n) => n,
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::WouldBlock
                                | io::ErrorKind::TimedOut
                                | io::ErrorKind::Interrupted
                        ) =>
                    {
                        continue;
                    }
                    Err(_) => break,
                };
                state.handle_frame(&frame[..n], |out| {
                    let _ = dg.send(out);
                });
            }
        });

        Self {
            stop,
            peer_sock,
            thread: Some(thread),
        }
    }

    fn inet_checksum(data: &[u8]) -> u16 {
        let mut sum: u32 = 0;
        let (chunks, rem) = data.as_chunks::<2>();
        for &c in chunks {
            sum += u32::from(u16::from_be_bytes(c));
        }
        if let Some(&b) = rem.first() {
            sum += u32::from(u16::from_be_bytes([b, 0]));
        }
        while (sum >> 16) != 0 {
            sum = (sum & 0xffff) + (sum >> 16);
        }
        !(sum as u16)
    }

    #[allow(clippy::too_many_arguments)]
    fn tcp_frame(
        dst_mac: &[u8],
        src_ip: [u8; 4],
        dst_ip: [u8; 4],
        sport: u16,
        dport: u16,
        seq: u32,
        ack: u32,
        flags: u8,
        payload: &[u8],
    ) -> Vec<u8> {
        let tcp_len = 20 + payload.len();
        let mut tcp = Vec::with_capacity(tcp_len);
        tcp.extend_from_slice(&sport.to_be_bytes());
        tcp.extend_from_slice(&dport.to_be_bytes());
        tcp.extend_from_slice(&seq.to_be_bytes());
        tcp.extend_from_slice(&ack.to_be_bytes());
        tcp.push(5 << 4);
        tcp.push(flags);
        tcp.extend_from_slice(&65535u16.to_be_bytes());
        tcp.extend_from_slice(&0u16.to_be_bytes());
        tcp.extend_from_slice(&0u16.to_be_bytes());
        tcp.extend_from_slice(payload);

        let mut pseudo = Vec::with_capacity(12 + tcp_len);
        pseudo.extend_from_slice(&src_ip);
        pseudo.extend_from_slice(&dst_ip);
        pseudo.push(0);
        pseudo.push(6);
        pseudo.extend_from_slice(&(tcp_len as u16).to_be_bytes());
        pseudo.extend_from_slice(&tcp);
        let tcp_csum = Self::inet_checksum(&pseudo);
        tcp[16..18].copy_from_slice(&tcp_csum.to_be_bytes());

        let total_len = (20 + tcp_len) as u16;
        let mut ip = vec![
            0x45,
            0,
            (total_len >> 8) as u8,
            total_len as u8,
            0,
            1,
            0,
            0,
            64,
            6,
            0,
            0,
            src_ip[0],
            src_ip[1],
            src_ip[2],
            src_ip[3],
            dst_ip[0],
            dst_ip[1],
            dst_ip[2],
            dst_ip[3],
        ];
        let ip_csum = Self::inet_checksum(&ip);
        ip[10..12].copy_from_slice(&ip_csum.to_be_bytes());

        let mut out = Vec::with_capacity(14 + ip.len() + tcp.len());
        out.extend_from_slice(dst_mac);
        out.extend_from_slice(&GUEST_MAC);
        out.extend_from_slice(&[0x08, 0x00]);
        out.extend_from_slice(&ip);
        out.extend_from_slice(&tcp);
        out
    }
}

impl Drop for SyntheticGuest {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
        let _ = fs::remove_file(&self.peer_sock);
    }
}

/// Talks to a real gvproxy if one is built: expose a port, deliver TCP
/// payloads end-to-end through gvproxy's stack (both directly and via
/// [`AddressesApi`]'s per-port Unix sockets), unexpose it, and see it gone.
#[test]
fn gvproxy_forwarder_api_round_trip() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let bin = root.join("target/release/gvproxy");
    if !bin.is_file() {
        assert!(
            !env_flag("KATAMARAN_REQUIRE_GVPROXY"),
            "KATAMARAN_REQUIRE_GVPROXY is set but {} is missing: run `cargo xtask gvproxy`",
            bin.display()
        );
        eprintln!("skipped: no gvproxy at {}", bin.display());
        return;
    }
    let dir = std::env::temp_dir().join(format!("kat-gvp-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let mut gv = Gvproxy::start(&bin, &dir, &dir.join("gvproxy.log"), 1500).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !gv.network().socket.exists() || !gv.api_socket.exists() {
        assert!(Instant::now() < deadline, "gvproxy did not start");
        thread::sleep(Duration::from_millis(5));
    }
    let gv_dir = gv.api_socket.parent().unwrap().to_path_buf();
    let _guest = SyntheticGuest::start(&gv_dir, &gv.network().socket);

    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);

    let mut api = GvproxyApi::new(gv.api_socket.clone(), GUEST);
    api.expose(TCP, port).unwrap();
    assert!(std::net::TcpListener::bind(("127.0.0.1", port)).is_err());
    assert_eq!(
        tcp_echo(Ipv4Addr::LOCALHOST, port, "direct"),
        "guest:direct"
    );
    let again = api.expose(TCP, port).unwrap_err();
    assert!(again.to_string().contains("already running"), "{again}");
    api.unexpose(TCP, port).unwrap();
    assert_port_rebindable(port);
    // A retried unexpose after a lost reply finds no proxy; that is a
    // completed removal, not an error.
    api.unexpose(TCP, port).unwrap();

    // Privileged port (< 1024): exposes unprivileged on macOS via lo0-scoped wildcard.
    let (low, ()) = try_test_low_port(|candidate| api.expose(TCP, candidate));
    assert!(
        LoopbackTcpListener::bind(low).is_err(),
        "duplicate bind on exposed low port {low} should fail"
    );
    assert_eq!(tcp_echo(Ipv4Addr::LOCALHOST, low, "low"), "guest:low");
    api.unexpose(TCP, low).unwrap();
    assert_port_rebindable(low);

    // Forward addresses beyond 127.0.0.1: gvproxy serves the guest port
    // on a Unix socket and the daemon listens on the Mac's addresses and
    // relays real payloads end-to-end, privileged ports included.
    // Without an alias this only covers 127.0.0.1; CI sets
    // KATAMARAN_REQUIRE_LO0_ALIAS so a missing alias fails instead.
    let alias = TestLo0Alias::acquire();
    if alias.is_none() {
        eprintln!("note: no lo0 alias configured; alias payloads through gvproxy not tested");
    }
    let mut configured = vec![Ipv4Addr::LOCALHOST];
    if let Some(a) = &alias {
        configured.push(a.addr);
    }
    let mut addrs = AddressesApi::new(
        GvproxyApi::new(gv.api_socket.clone(), GUEST),
        &gv_dir,
        &configured,
    );
    for p in [port, low] {
        let sock = crate::autofwd::Upstream::socket(&gv_dir, p);
        addrs.expose(TCP, p).unwrap();
        assert!(sock.exists(), "gvproxy did not serve {}", sock.display());
        assert!(
            LoopbackTcpListener::bind(p).is_err(),
            "not listening on {p}"
        );
        for &a in &configured {
            let msg = format!("real-{a}-{p}");
            assert_eq!(tcp_echo(a, p, &msg), format!("guest:{msg}"));
        }
        addrs.unexpose(TCP, p).unwrap();
        assert!(!sock.exists());
        assert_port_rebindable(p);
    }
    // When only localhost is busy and a real lo0 alias is configured, the
    // alias still binds and delivers payloads while localhost is skipped.
    if let Some(a) = &alias {
        let busy_lo = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let partial_port = busy_lo.local_addr().unwrap().port();
        addrs.expose(TCP, partial_port).unwrap();
        assert_eq!(addrs.port_addrs(TCP, partial_port), vec![a.addr]);
        assert_eq!(tcp_echo(a.addr, partial_port, "partial"), "guest:partial");
        addrs.unexpose(TCP, partial_port).unwrap();
        assert!(!crate::autofwd::Upstream::socket(&gv_dir, partial_port).exists());
        drop(busy_lo);
    }
    // When every configured address is already in use, the forward is
    // refused and nothing is left behind in gvproxy.
    let busy = LoopbackTcpListener::bind_on(&configured, 0).unwrap();
    assert_eq!(busy.addrs(), configured.as_slice());
    let busy_port = busy.local_addr().unwrap().port();
    assert!(matches!(
        addrs.expose(TCP, busy_port),
        Err(ForwardError::Refused(_))
    ));
    assert!(!crate::autofwd::Upstream::socket(&gv_dir, busy_port).exists());
    drop(busy);
    assert_eq!(addrs.port_label(TCP, port), addrs_label(&configured));

    // Dropping AddressesApi stops active listeners and removes their sockets.
    addrs.expose(TCP, port).unwrap();
    let sock = crate::autofwd::Upstream::socket(&gv_dir, port);
    assert!(sock.exists());
    drop(addrs);
    assert!(!sock.exists());
    assert_port_rebindable(port);

    drop(_guest);
    gv.stop();
    assert!(!gv.api_socket.exists(), "gvproxy left its socket behind");
    fs::remove_dir_all(&dir).unwrap();
}

/// Loads the default in-process `libgvproxy.dylib` with the exact arguments
/// produced by [`Gvproxy::in_process`], wires [`SyntheticGuestState`] to
/// its C frame callbacks (`kat_gvproxy_start` / `kat_gvproxy_tx`), and
/// verifies [`AddressesApi`] (`protocol: "unix"`) delivers real TCP
/// payloads end-to-end on regular and privileged ports (and `lo0` aliases)
/// and cleans up cleanly on unexpose and drop.
#[cfg(target_os = "macos")]
#[test]
fn in_process_gvproxy_addresses_api_round_trip() {
    use std::ffi::{CString, c_char, c_int, c_void};
    use std::os::unix::ffi::OsStrExt;

    const VIRTIO_NET_HDR_LEN: usize = 12;

    type RxFn = unsafe extern "C" fn(*mut c_void, *const libc::iovec, c_int) -> c_int;
    type StartFn = unsafe extern "C" fn(c_int, *const *const c_char, RxFn, *mut c_void) -> c_int;
    type TxFn = unsafe extern "C" fn(*const libc::iovec, c_int) -> c_int;

    struct InprocGuestCtx {
        stop: AtomicBool,
        frames: Sender<Vec<u8>>,
    }

    unsafe extern "C" fn inproc_guest_rx(
        ctx: *mut c_void,
        iov: *const libc::iovec,
        iovcnt: c_int,
    ) -> c_int {
        if ctx.is_null() || iov.is_null() || iovcnt <= 0 {
            return 0;
        }
        // SAFETY: `ctx` is leaked for the lifetime of the test process,
        // matching the loaded Go runtime's lifetime.
        let ctx = unsafe { &*(ctx as *const InprocGuestCtx) };
        if ctx.stop.load(Ordering::Acquire) {
            return 0;
        }
        let slices = unsafe { std::slice::from_raw_parts(iov, iovcnt as usize) };
        let total: usize = slices.iter().map(|v| v.iov_len).sum();
        if total <= VIRTIO_NET_HDR_LEN {
            return 0;
        }
        let mut buf = Vec::with_capacity(total);
        for v in slices {
            if !v.iov_base.is_null() && v.iov_len > 0 {
                let part =
                    unsafe { std::slice::from_raw_parts(v.iov_base.cast::<u8>(), v.iov_len) };
                buf.extend_from_slice(part);
            }
        }
        let _ = ctx.frames.send(buf.split_off(VIRTIO_NET_HDR_LEN));
        0
    }

    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let library = root.join("target/release/libgvproxy.dylib");
    if !library.is_file() {
        assert!(
            !env_flag("KATAMARAN_REQUIRE_GVPROXY"),
            "KATAMARAN_REQUIRE_GVPROXY is set but {} is missing: run `cargo xtask gvproxy`",
            library.display()
        );
        eprintln!("skipped: no {}", library.display());
        return;
    }

    let dir = std::env::temp_dir().join(format!("kat-gvp-inproc-rt-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let mut gv = Gvproxy::in_process(&library, &dir, &dir.join("gvproxy.log"), 1500).unwrap();
    let inproc = gv.network().in_process.expect("in-process network");

    let lib_path = CString::new(inproc.library.as_os_str().as_bytes()).unwrap();
    let handle = unsafe { libc::dlopen(lib_path.as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL) };
    assert!(
        !handle.is_null(),
        "dlopen {} failed",
        inproc.library.display()
    );
    let start_sym = unsafe { libc::dlsym(handle, c"kat_gvproxy_start".as_ptr()) };
    let tx_sym = unsafe { libc::dlsym(handle, c"kat_gvproxy_tx".as_ptr()) };
    assert!(
        !start_sym.is_null() && !tx_sym.is_null(),
        "missing inproc gvproxy symbols"
    );
    // SAFETY: exported by cmd/gvproxy/inproc.go with these exact C signatures.
    let start_fn: StartFn = unsafe { std::mem::transmute(start_sym) };
    let tx_fn: TxFn = unsafe { std::mem::transmute(tx_sym) };

    let (frame_tx, frame_rx) = mpsc::channel::<Vec<u8>>();
    let ctx: &'static InprocGuestCtx = Box::leak(Box::new(InprocGuestCtx {
        stop: AtomicBool::new(false),
        frames: frame_tx,
    }));
    let guest_thread = thread::spawn(move || {
        let mut state = SyntheticGuestState::new();
        while !ctx.stop.load(Ordering::Acquire) {
            let frame = match frame_rx.recv_timeout(Duration::from_millis(20)) {
                Ok(f) => f,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => break,
            };
            state.handle_frame(&frame, |out| {
                let iov = libc::iovec {
                    iov_base: out.as_ptr() as *mut c_void,
                    iov_len: out.len(),
                };
                let _ = unsafe { tx_fn(&iov, 1) };
            });
        }
    });

    let c_args: Vec<CString> = inproc
        .args
        .iter()
        .map(|a| CString::new(a.as_str()).unwrap())
        .collect();
    let argv: Vec<*const c_char> = c_args.iter().map(|a| a.as_ptr()).collect();
    let rc = unsafe {
        start_fn(
            argv.len() as c_int,
            argv.as_ptr(),
            inproc_guest_rx,
            (ctx as *const InprocGuestCtx) as *mut c_void,
        )
    };
    assert_eq!(rc, 0, "kat_gvproxy_start failed with errno {rc}");
    assert!(
        gv.api_socket.exists(),
        "in-process gvproxy did not create {}",
        gv.api_socket.display()
    );

    let gv_dir = gv.api_socket.parent().unwrap().to_path_buf();
    let alias = TestLo0Alias::acquire();
    let mut configured = vec![Ipv4Addr::LOCALHOST];
    if let Some(a) = &alias {
        configured.push(a.addr);
    }
    let mut addrs = AddressesApi::new(
        GvproxyApi::new(gv.api_socket.clone(), GUEST),
        &gv_dir,
        &configured,
    );

    let high = free_high_port();
    addrs.expose(TCP, high).unwrap();
    let (low, ()) = try_test_low_port(|candidate| addrs.expose(TCP, candidate));
    for p in [high, low] {
        let sock = crate::autofwd::Upstream::socket(&gv_dir, p);
        assert!(
            sock.exists(),
            "in-process libgvproxy did not serve {}",
            sock.display()
        );
        assert!(
            LoopbackTcpListener::bind(p).is_err(),
            "not listening on {p}"
        );
        for &a in &configured {
            let msg = format!("inproc-{a}-{p}");
            assert_eq!(tcp_echo(a, p, &msg), format!("guest:{msg}"));
        }
        addrs.unexpose(TCP, p).unwrap();
        assert!(
            !sock.exists(),
            "in-process libgvproxy left {} behind after unexpose",
            sock.display()
        );
        assert_port_rebindable(p);
        // Repeated unexpose after removal finds "proxy not found" and succeeds.
        addrs.unexpose(TCP, p).unwrap();
    }

    // Dropping AddressesApi stops active listeners and cleans up sockets.
    addrs.expose(TCP, high).unwrap();
    let sock = crate::autofwd::Upstream::socket(&gv_dir, high);
    assert!(sock.exists());
    drop(addrs);
    assert!(!sock.exists());
    assert_port_rebindable(high);

    ctx.stop.store(true, Ordering::SeqCst);
    guest_thread.join().unwrap();
    gv.stop();
    assert!(!gv.api_socket.exists() && !gv.token.exists());
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn loopback_tcp_listener_binds_low_port_and_filters_endpoints() {
    let (port, listener) = try_test_low_port(LoopbackTcpListener::bind);
    assert_eq!(listener.local_addr().unwrap().port(), port);
    assert!(
        LoopbackTcpListener::bind(port).is_err(),
        "second bind on port {port} should fail"
    );

    let server = thread::spawn(move || {
        let (mut conn, peer) = listener.accept().unwrap();
        assert!(peer.ip().is_loopback());
        let mut buf = [0u8; 4];
        conn.read_exact(&mut buf).unwrap();
        conn.write_all(&buf).unwrap();
    });
    let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
    client.write_all(b"ping").unwrap();
    let mut reply = [0u8; 4];
    client.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"ping");
    server.join().unwrap();

    let lo: SocketAddr = "127.0.0.1:80".parse().unwrap();
    let lo_peer: SocketAddr = "127.0.0.1:50000".parse().unwrap();
    let lan: SocketAddr = "192.168.1.5:80".parse().unwrap();
    let v6: SocketAddr = "[::1]:80".parse().unwrap();
    let only_lo = [Ipv4Addr::LOCALHOST];
    assert!(is_allowed_v4_pair(&only_lo, lo, lo_peer));
    assert!(!is_allowed_v4_pair(&only_lo, lan, lo_peer));
    assert!(!is_allowed_v4_pair(&only_lo, lo, lan));
    assert!(!is_allowed_v4_pair(&only_lo, v6, v6));

    // An lo0 alias: reachable when listed, from itself, loopback, or
    // another lo0 alias, never from a LAN peer.
    let alias: SocketAddr = "172.16.1.200:443".parse().unwrap();
    let alias_peer: SocketAddr = "172.16.1.200:50000".parse().unwrap();
    let other_alias_peer: SocketAddr = "172.16.1.201:50000".parse().unwrap();
    let with_alias = [Ipv4Addr::LOCALHOST, Ipv4Addr::new(172, 16, 1, 200)];
    assert!(!is_allowed_v4_pair(&only_lo, alias, alias_peer));
    assert!(is_allowed_v4_pair(&with_alias, alias, alias_peer));
    assert!(is_allowed_v4_pair(&with_alias, alias, lo_peer));
    assert!(is_allowed_v4_pair(&with_alias, lo, alias_peer));
    assert!(!is_allowed_v4_pair(&with_alias, alias, lan));
    assert!(is_allowed_v4_pair_with(
        &with_alias,
        alias,
        other_alias_peer,
        |ip| ip == Ipv4Addr::new(172, 16, 1, 201),
    ));
    assert!(!is_allowed_v4_pair_with(
        &with_alias,
        alias,
        other_alias_peer,
        |_| false,
    ));
}

#[test]
fn forward_addresses_must_be_on_loopback() {
    assert!(is_loopback_interface_addr(Ipv4Addr::LOCALHOST));
    // TEST-NET-1: assigned to no interface.
    let nowhere = Ipv4Addr::new(192, 0, 2, 1);
    assert!(!is_loopback_interface_addr(nowhere));
    assert_eq!(
        LoopbackTcpListener::bind_on(&[nowhere], 0)
            .err()
            .map(|e| e.kind()),
        Some(io::ErrorKind::AddrNotAvailable)
    );
    // Skipped and deduplicated, while the loopback address still binds.
    let l = LoopbackTcpListener::bind_on(&[nowhere, Ipv4Addr::LOCALHOST, Ipv4Addr::LOCALHOST], 0)
        .unwrap();
    assert_eq!(l.raw_fds().len(), 1);
    assert_eq!(l.addrs(), &[Ipv4Addr::LOCALHOST]);
    assert_eq!(l.local_addr().unwrap().ip(), Ipv4Addr::LOCALHOST);
    assert_eq!(addrs_label(&[Ipv4Addr::LOCALHOST]), "127.0.0.1");
    assert_eq!(
        addrs_label(&[Ipv4Addr::LOCALHOST, nowhere]),
        "{127.0.0.1,192.0.2.1}"
    );
}

#[test]
fn dropping_forwarder_cancels_queued_changes_and_retries() {
    struct BlockingApi {
        entered: Sender<u16>,
        release: Arc<Mutex<mpsc::Receiver<()>>>,
        calls: Arc<Mutex<Vec<String>>>,
    }
    impl ForwardApi for BlockingApi {
        fn expose(&mut self, proto: PortProto, port: u16) -> Result<(), ForwardError> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("expose {port}/{}", proto.as_str()));
            if port == 8001 {
                let _ = self.entered.send(port);
                let _ = self.release.lock().unwrap().recv();
            }
            Ok(())
        }
        fn unexpose(&mut self, proto: PortProto, port: u16) -> Result<(), ForwardError> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("unexpose {port}/{}", proto.as_str()));
            Ok(())
        }
    }

    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let fwd = spawn_forwarder_with(
        BlockingApi {
            entered: entered_tx,
            release: Arc::new(Mutex::new(release_rx)),
            calls: calls.clone(),
        },
        Duration::from_millis(10),
        |_| {},
    )
    .unwrap();

    fwd.send(PortChange::Add(TCP, 8001)).unwrap();
    assert_eq!(
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        8001
    );
    // Queue additional operations behind the in-flight call.
    fwd.send(PortChange::Add(TCP, 8002)).unwrap();
    fwd.send(PortChange::Add(TCP, 8003)).unwrap();
    fwd.send(PortChange::Remove(TCP, 8001, 1)).unwrap();

    let shutdown_flag = fwd.shutdown.clone();
    let dropper = thread::spawn(move || drop(fwd));
    let deadline = Instant::now() + Duration::from_secs(2);
    while !shutdown_flag.load(Ordering::SeqCst) {
        assert!(Instant::now() < deadline, "drop did not set shutdown flag");
        thread::sleep(Duration::from_millis(1));
    }
    release_tx.send(()).unwrap();
    dropper.join().unwrap();

    assert_eq!(*calls.lock().unwrap(), vec!["expose 8001/tcp"]);
}

struct FakeUnixProxy {
    stop: Arc<AtomicBool>,
    path: PathBuf,
    thread: Option<JoinHandle<()>>,
}

impl Drop for FakeUnixProxy {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = UnixStream::connect(&self.path);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
        let _ = fs::remove_file(&self.path);
    }
}

fn accept_unix_until_stop(
    listener: &std::os::unix::net::UnixListener,
    stop: &AtomicBool,
) -> Option<UnixStream> {
    loop {
        if stop.load(Ordering::SeqCst) {
            return None;
        }
        let mut pfd = libc::pollfd {
            fd: listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let rc = unsafe { libc::poll(&mut pfd, 1, 20) };
        if rc <= 0 {
            continue;
        }
        match listener.accept() {
            Ok((conn, _)) => {
                let _ = conn.set_nonblocking(false);
                return Some(conn);
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(_) => return None,
        }
    }
}

/// Read a complete HTTP/1.1 request (headers up to `\r\n\r\n` plus the full
/// `Content-Length` body), handling arbitrary chunking across `read` calls.
fn read_http_request(conn: &mut UnixStream) -> Option<(String, String)> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 1024];
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        match conn.read(&mut tmp) {
            Ok(0) => return None,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return None,
        }
    };
    let head = std::str::from_utf8(&buf[..header_end]).ok()?;
    let path = head.lines().next()?.split_whitespace().nth(1)?.to_string();
    let content_len = head
        .lines()
        .skip(1)
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    let body_start = header_end + 4;
    while buf.len() < body_start + content_len {
        match conn.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return None,
        }
    }
    let body_end = (body_start + content_len).min(buf.len());
    let body = String::from_utf8_lossy(&buf[body_start..body_end]).into_owned();
    Some((path, body))
}

/// Minimal fake gvproxy `-services` server implementing `/forwarder/expose`
/// and `/forwarder/unexpose` for `protocol: "unix"` with echo sockets and
/// configurable lost-response fault injection.
struct FakeGvproxy {
    api_sock: PathBuf,
    drop_next_expose_reply: Arc<AtomicBool>,
    drop_next_unexpose_reply: Arc<AtomicBool>,
    fail_next_unexpose_before_remove: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl FakeGvproxy {
    fn start(dir: &Path) -> Self {
        use std::os::unix::net::UnixListener;

        let api_sock = dir.join("gvproxy-api.sock");
        let _ = fs::remove_file(&api_sock);
        let listener = UnixListener::bind(&api_sock).unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let drop_next_expose_reply = Arc::new(AtomicBool::new(false));
        let drop_next_unexpose_reply = Arc::new(AtomicBool::new(false));
        let fail_next_unexpose_before_remove = Arc::new(AtomicBool::new(false));

        let (s_stop, s_drop_exp, s_drop_unexp, s_fail_unexp) = (
            stop.clone(),
            drop_next_expose_reply.clone(),
            drop_next_unexpose_reply.clone(),
            fail_next_unexpose_before_remove.clone(),
        );
        let thread = thread::spawn(move || {
            let mut proxies: BTreeMap<PathBuf, FakeUnixProxy> = BTreeMap::new();
            while let Some(mut conn) = accept_unix_until_stop(&listener, &s_stop) {
                let Some((path, body)) = read_http_request(&mut conn) else {
                    continue;
                };
                let json: serde_json::Value =
                    serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
                let local = PathBuf::from(json["local"].as_str().unwrap_or(""));

                let write_resp = |conn: &mut UnixStream, status: &str, msg: &str| {
                    let r = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{msg}",
                        msg.len()
                    );
                    let _ = conn.write_all(r.as_bytes());
                };

                match path.as_str() {
                    "/services/forwarder/expose" => {
                        if proxies.contains_key(&local) {
                            write_resp(
                                &mut conn,
                                "500 Internal Server Error",
                                "proxy already running",
                            );
                            continue;
                        }
                        match UnixListener::bind(&local) {
                            Ok(ul) => {
                                ul.set_nonblocking(true).unwrap();
                                let p_stop = Arc::new(AtomicBool::new(false));
                                let p_stop2 = p_stop.clone();
                                let t = thread::spawn(move || {
                                    while let Some(mut c) = accept_unix_until_stop(&ul, &p_stop2) {
                                        let mut data = Vec::new();
                                        let _ = c.read_to_end(&mut data);
                                        let _ = c.write_all(b"gv:");
                                        let _ = c.write_all(&data);
                                        let _ = c.shutdown(std::net::Shutdown::Write);
                                    }
                                });
                                proxies.insert(
                                    local.clone(),
                                    FakeUnixProxy {
                                        stop: p_stop,
                                        path: local,
                                        thread: Some(t),
                                    },
                                );
                                if s_drop_exp.swap(false, Ordering::SeqCst) {
                                    // Simulate lost HTTP response after socket bound.
                                    continue;
                                }
                                write_resp(&mut conn, "200 OK", "");
                            }
                            Err(e) => {
                                write_resp(
                                    &mut conn,
                                    "500 Internal Server Error",
                                    &format!("listen unix: {e}"),
                                );
                            }
                        }
                    }
                    "/services/forwarder/unexpose" => {
                        if s_fail_unexp.swap(false, Ordering::SeqCst) {
                            // Drop connection before removing the proxy.
                            continue;
                        }
                        if proxies.remove(&local).is_none() {
                            write_resp(&mut conn, "500 Internal Server Error", "proxy not found");
                            continue;
                        }
                        if s_drop_unexp.swap(false, Ordering::SeqCst) {
                            // Simulate lost HTTP response after proxy closed.
                            continue;
                        }
                        write_resp(&mut conn, "200 OK", "");
                    }
                    _ => write_resp(&mut conn, "404 Not Found", "not found"),
                }
            }
            drop(proxies);
        });

        Self {
            api_sock,
            drop_next_expose_reply,
            drop_next_unexpose_reply,
            fail_next_unexpose_before_remove,
            stop,
            thread: Some(thread),
        }
    }
}

impl Drop for FakeGvproxy {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = UnixStream::connect(&self.api_sock);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
        let _ = fs::remove_file(&self.api_sock);
    }
}

fn tcp_echo(addr: Ipv4Addr, port: u16, msg: &str) -> String {
    let mut s = TcpStream::connect((addr, port))
        .unwrap_or_else(|e| panic!("tcp_echo connect {addr}:{port} ({msg}): {e:?}"));
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s.write_all(msg.as_bytes()).unwrap();
    s.shutdown(std::net::Shutdown::Write).unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out)
        .unwrap_or_else(|e| panic!("tcp_echo read {addr}:{port} ({msg}): {e:?}"));
    out
}

/// Hand out distinct high ports across parallel tests outside macOS's
/// ephemeral port range (`49152..=65535`).
fn free_high_port() -> u16 {
    static NEXT: Mutex<u16> = Mutex::new(0);
    let mut next = NEXT.lock().unwrap_or_else(|e| e.into_inner());
    if *next == 0 {
        *next = 30_000 + ((std::process::id() % 250) as u16) * 20;
    }
    loop {
        let candidate = *next;
        *next = if candidate >= 35_999 {
            30_000
        } else {
            candidate + 1
        };
        if std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, candidate)).is_ok() {
            return candidate;
        }
    }
}

/// Confirm `port` can be rebound once closed, polling briefly on
/// `AddrInUse` in case a parallel test subprocess briefly inherited the fd
/// during macOS's non-atomic `socket()` + `FIOCLEX` window.
fn assert_port_rebindable(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        match LoopbackTcpListener::bind(port) {
            Ok(rebound) => {
                drop(rebound);
                return;
            }
            Err(e) if e.kind() == io::ErrorKind::AddrInUse && Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("still listening on {port}: {e:?}"),
        }
    }
}

#[test]
fn addresses_api_reconciles_lost_expose_response_and_failed_rollback() {
    let dir = std::env::temp_dir().join(format!("kat-addr-retry-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let fake = FakeGvproxy::start(&dir);
    let api = AddressesApi::new(
        GvproxyApi::new(fake.api_sock.clone(), GUEST),
        &dir,
        &[Ipv4Addr::LOCALHOST],
    );
    // UDP reports 127.0.0.1 even when configured with extra addresses.
    let alias = Ipv4Addr::new(172, 16, 1, 200);
    let udp_check = AddressesApi::new(
        GvproxyApi::new(fake.api_sock.clone(), GUEST),
        &dir,
        &[Ipv4Addr::LOCALHOST, alias],
    );
    assert_eq!(
        udp_check.port_addrs(PortProto::Udp, 5353),
        vec![Ipv4Addr::LOCALHOST]
    );
    drop(udp_check);

    let mut fwd = Forwards::new(api);
    let port = free_high_port();
    let sock = crate::autofwd::Upstream::socket(&dir, port);

    // 1. First expose binds the socket in gvproxy, then loses the response.
    fake.drop_next_expose_reply.store(true, Ordering::SeqCst);
    assert!(matches!(
        fwd.add(TCP, port),
        Some(Event::Transient(TCP, p, _)) if p == port
    ));
    assert!(sock.exists(), "live gvproxy socket must exist after bound");

    // Retry must preserve the live socket, reconcile "already running",
    // bind the Mac TCP listener, and relay payloads.
    assert_eq!(
        fwd.add(TCP, port),
        Some(Event::Forwarded(TCP, port, vec![Ipv4Addr::LOCALHOST]))
    );
    assert_eq!(
        tcp_echo(Ipv4Addr::LOCALHOST, port, "retry-ok"),
        "gv:retry-ok"
    );
    assert_eq!(fwd.remove(TCP, port), Some(Event::Removed(TCP, port)));

    // 2. Rollback failure when Mac port is busy and unexpose fails before
    // gvproxy removes the proxy: live socket is preserved and reconciled
    // when the guest removes the refused port and later re-adds it, OR
    // cleaned up promptly via unexpose retries when left removed.
    let busy_port = free_high_port();
    let busy = TcpListener::bind((Ipv4Addr::LOCALHOST, busy_port)).unwrap();
    let busy_sock = crate::autofwd::Upstream::socket(&dir, busy_port);
    fake.fail_next_unexpose_before_remove
        .store(true, Ordering::SeqCst);
    assert!(matches!(
        fwd.add(TCP, busy_port),
        Some(Event::Refused(TCP, p, _)) if p == busy_port
    ));
    assert!(
        busy_sock.exists(),
        "failed rollback must not unlink a live gvproxy socket"
    );
    // Removing the refused port without re-adding cleans up the leaked
    // gvproxy Unix socket (even if cleanup itself hits a transient failure
    // and must be retried).
    fake.fail_next_unexpose_before_remove
        .store(true, Ordering::SeqCst);
    assert!(matches!(
        fwd.remove(TCP, busy_port),
        Some(Event::RemoveFailed(TCP, p, _)) if p == busy_port
    ));
    assert!(busy_sock.exists(), "socket still live until retry succeeds");
    assert_eq!(
        fwd.remove(TCP, busy_port),
        Some(Event::RefusedCleared(TCP, busy_port))
    );
    assert!(
        !busy_sock.exists(),
        "removing a refused port after rollback failure must clean up its Unix socket"
    );
    // After freeing the Mac port and re-adding, forwarding works cleanly.
    // Retry briefly in case a parallel test subprocess transiently inherited
    // `busy`'s fd during macOS's non-atomic `socket()` + `FIOCLEX` window.
    drop(busy);
    let deadline = Instant::now() + Duration::from_secs(3);
    let readded = loop {
        let ev = fwd.add(TCP, busy_port);
        if matches!(ev, Some(Event::Forwarded(..))) || Instant::now() >= deadline {
            break ev;
        }
        let _ = fwd.remove(TCP, busy_port);
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(
        readded,
        Some(Event::Forwarded(TCP, busy_port, vec![Ipv4Addr::LOCALHOST]))
    );
    assert_eq!(
        tcp_echo(Ipv4Addr::LOCALHOST, busy_port, "rollback-ok"),
        "gv:rollback-ok"
    );

    // 3. Verify the worker thread automatically retries upstream cleanup
    // for a refused port left removed without ever re-adding it.
    drop(fwd);
    let busy2_port = free_high_port();
    let busy2 = TcpListener::bind((Ipv4Addr::LOCALHOST, busy2_port)).unwrap();
    let busy2_sock = crate::autofwd::Upstream::socket(&dir, busy2_port);
    let (ev_tx, ev_rx) = mpsc::channel();
    let worker = spawn_forwarder_with(
        AddressesApi::new(
            GvproxyApi::new(fake.api_sock.clone(), GUEST),
            &dir,
            &[Ipv4Addr::LOCALHOST],
        ),
        Duration::from_millis(10),
        move |e| {
            let _ = ev_tx.send(e);
        },
    )
    .unwrap();
    fake.fail_next_unexpose_before_remove
        .store(true, Ordering::SeqCst);
    worker.send(PortChange::Add(TCP, busy2_port)).unwrap();
    assert!(matches!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Refused(TCP, p, _) if p == busy2_port
    ));
    assert!(busy2_sock.exists());

    fake.fail_next_unexpose_before_remove
        .store(true, Ordering::SeqCst);
    worker.send(PortChange::Remove(TCP, busy2_port, 1)).unwrap();
    // The port never listened on the Mac, so a failed gvproxy cleanup
    // only clears its refusal in status; the cleanup retries quietly.
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RefusedCleared(TCP, busy2_port)
    );
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RemoveDone(TCP, busy2_port, 1)
    );
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RefusedCleared(TCP, busy2_port)
    );
    assert!(
        !busy2_sock.exists(),
        "worker retry must remove gvproxy Unix socket left by refused forward"
    );

    drop(busy2);
    drop(worker);
    drop(fake);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn addresses_api_makes_unexpose_idempotent_and_reconciles_readd() {
    let dir = std::env::temp_dir().join(format!("kat-addr-unexp-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let fake = FakeGvproxy::start(&dir);
    let mut fwd = Forwards::new(AddressesApi::new(
        GvproxyApi::new(fake.api_sock.clone(), GUEST),
        &dir,
        &[Ipv4Addr::LOCALHOST],
    ));

    // Removing a published port closes its Mac listeners even when gvproxy
    // cannot confirm dropping its private Unix socket: the removal is
    // complete on the Mac, and a re-add reconciles the uncertain socket.
    for fail_before_remove in [false, true] {
        let p = free_high_port();
        assert_eq!(
            fwd.add(TCP, p),
            Some(Event::Forwarded(TCP, p, vec![Ipv4Addr::LOCALHOST]))
        );
        assert_eq!(tcp_echo(Ipv4Addr::LOCALHOST, p, "before"), "gv:before");
        if fail_before_remove {
            // gvproxy errors before dropping its socket.
            fake.fail_next_unexpose_before_remove
                .store(true, Ordering::SeqCst);
        } else {
            // gvproxy drops its socket but the reply is lost.
            fake.drop_next_unexpose_reply.store(true, Ordering::SeqCst);
        }
        assert_eq!(fwd.remove(TCP, p), Some(Event::Removed(TCP, p)));
        assert_port_rebindable(p);

        // The guest re-adds the port: the gvproxy socket is verified or
        // recreated and the new listener relays again.
        assert_eq!(
            fwd.add(TCP, p),
            Some(Event::Forwarded(TCP, p, vec![Ipv4Addr::LOCALHOST]))
        );
        assert_eq!(tcp_echo(Ipv4Addr::LOCALHOST, p, "readded"), "gv:readded");
        assert_eq!(fwd.remove(TCP, p), Some(Event::Removed(TCP, p)));
        assert_port_rebindable(p);
        assert!(!crate::autofwd::Upstream::socket(&dir, p).exists());
    }

    drop(fwd);
    drop(fake);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn addresses_api_active_remove_retries_gvproxy_cleanup_and_cancels_on_readd() {
    use std::sync::atomic::AtomicUsize;

    let dir = std::env::temp_dir().join(format!("kat-addr-cleanup-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let fake = FakeGvproxy::start(&dir);

    // 1. Active port whose gvproxy unexpose fails before removing the
    // proxy: Mac listeners close and Event::Removed arrives immediately,
    // while the worker quietly retries gvproxy cleanup in the background
    // until the Unix socket disappears without any re-add.
    let (ev_tx, ev_rx) = mpsc::channel();
    let worker = spawn_forwarder_with(
        AddressesApi::new(
            GvproxyApi::new(fake.api_sock.clone(), GUEST),
            &dir,
            &[Ipv4Addr::LOCALHOST],
        ),
        Duration::from_millis(10),
        move |e| {
            let _ = ev_tx.send(e);
        },
    )
    .unwrap();

    let p1 = free_high_port();
    let sock1 = crate::autofwd::Upstream::socket(&dir, p1);
    worker.send(PortChange::Add(TCP, p1)).unwrap();
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Forwarded(TCP, p1, vec![Ipv4Addr::LOCALHOST])
    );
    assert_eq!(tcp_echo(Ipv4Addr::LOCALHOST, p1, "live"), "gv:live");
    assert!(sock1.exists());

    fake.fail_next_unexpose_before_remove
        .store(true, Ordering::SeqCst);
    worker.send(PortChange::Remove(TCP, p1, 1)).unwrap();
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Removed(TCP, p1)
    );
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RemoveDone(TCP, p1, 1)
    );
    assert_port_rebindable(p1);
    // Background retry finishes the upstream unexpose quietly (never
    // emitting RemoveFailed) and removes the Unix socket.
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RefusedCleared(TCP, p1)
    );
    assert!(
        !sock1.exists(),
        "background retry must remove gvproxy Unix socket without a re-add"
    );
    assert!(ev_rx.recv_timeout(Duration::from_millis(100)).is_err());
    drop(worker);

    // 2. Re-adding the port before the background cleanup retry runs
    // cancels the cleanup retry and reconciles the existing Unix socket.
    let (ev_tx, ev_rx) = mpsc::channel();
    let worker = spawn_forwarder_with(
        AddressesApi::new(
            GvproxyApi::new(fake.api_sock.clone(), GUEST),
            &dir,
            &[Ipv4Addr::LOCALHOST],
        ),
        Duration::from_millis(500),
        move |e| {
            let _ = ev_tx.send(e);
        },
    )
    .unwrap();

    let p2 = free_high_port();
    let sock2 = crate::autofwd::Upstream::socket(&dir, p2);
    worker.send(PortChange::Add(TCP, p2)).unwrap();
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Forwarded(TCP, p2, vec![Ipv4Addr::LOCALHOST])
    );
    fake.fail_next_unexpose_before_remove
        .store(true, Ordering::SeqCst);
    worker.send(PortChange::Remove(TCP, p2, 1)).unwrap();
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Removed(TCP, p2)
    );
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RemoveDone(TCP, p2, 1)
    );
    assert!(sock2.exists());

    worker.send(PortChange::Add(TCP, p2)).unwrap();
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Forwarded(TCP, p2, vec![Ipv4Addr::LOCALHOST])
    );
    // Past the retry window: no cleanup retry fired to tear down p2.
    assert!(ev_rx.recv_timeout(Duration::from_millis(150)).is_err());
    assert!(sock2.exists());
    assert_eq!(tcp_echo(Ipv4Addr::LOCALHOST, p2, "kept"), "gv:kept");

    worker.send(PortChange::Remove(TCP, p2, 2)).unwrap();
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Removed(TCP, p2)
    );
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RemoveDone(TCP, p2, 2)
    );
    assert!(!sock2.exists());
    drop(worker);

    // 3. Persistent upstream cleanup failure stops after
    // MAX_TRANSIENT_RETRIES without emitting RemoveFailed.
    struct AlwaysFailCleanup {
        unexpose_calls: Arc<AtomicUsize>,
        cleaned: bool,
    }
    impl ForwardApi for AlwaysFailCleanup {
        fn expose(&mut self, _: PortProto, _: u16) -> Result<(), ForwardError> {
            self.cleaned = false;
            Ok(())
        }
        fn unexpose(&mut self, _: PortProto, _: u16) -> Result<(), ForwardError> {
            let n = self.unexpose_calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                // Simulate Mac listeners closed while upstream stays stuck.
                Ok(())
            } else {
                Err(ForwardError::Transient("gvproxy gone".into()))
            }
        }
        fn has_pending_cleanup(&self, _: PortProto, _: u16) -> bool {
            !self.cleaned
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let (ev_tx, ev_rx) = mpsc::channel();
    let worker = spawn_forwarder_with(
        AlwaysFailCleanup {
            unexpose_calls: calls.clone(),
            cleaned: true,
        },
        Duration::from_millis(1),
        move |e| {
            let _ = ev_tx.send(e);
        },
    )
    .unwrap();
    worker.send(PortChange::Add(TCP, 9300)).unwrap();
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Forwarded(TCP, 9300, vec![Ipv4Addr::LOCALHOST])
    );
    worker.send(PortChange::Remove(TCP, 9300, 1)).unwrap();
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Removed(TCP, 9300)
    );
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RemoveDone(TCP, 9300, 1)
    );
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
        Event::RefusedCleared(TCP, 9300)
    );
    let total = calls.load(Ordering::SeqCst);
    assert_eq!(
        total,
        1 + MAX_TRANSIENT_RETRIES as usize,
        "expected initial unexpose + MAX_TRANSIENT_RETRIES cleanup attempts"
    );
    assert!(ev_rx.recv_timeout(Duration::from_millis(100)).is_err());
    assert_eq!(calls.load(Ordering::SeqCst), total);

    drop(worker);
    drop(fake);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn addresses_api_round_trips_regular_and_low_ports_via_fake_gvproxy() {
    let dir = std::env::temp_dir().join(format!("kat-addr-rt-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let fake = FakeGvproxy::start(&dir);
    let mut api = AddressesApi::new(
        GvproxyApi::new(fake.api_sock.clone(), GUEST),
        &dir,
        &[Ipv4Addr::LOCALHOST],
    );

    let high = free_high_port();
    api.expose(TCP, high).unwrap();
    let (low, ()) = try_test_low_port(|p| api.expose(TCP, p));
    for port in [high, low] {
        assert_eq!(api.port_addrs(TCP, port), vec![Ipv4Addr::LOCALHOST]);
        assert_eq!(
            tcp_echo(Ipv4Addr::LOCALHOST, port, &format!("p{port}")),
            format!("gv:p{port}")
        );
        api.unexpose(TCP, port).unwrap();
        assert_port_rebindable(port);
    }

    drop(api);
    drop(fake);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn addresses_api_enforces_listener_descriptor_cap_without_leaking_gvproxy_socket() {
    let dir = std::env::temp_dir().join(format!("kat-addr-lcap-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let fake = FakeGvproxy::start(&dir);
    // 2 listener fds fits 2 single-address ports (1 fd each on Tokio).
    let budget = crate::autofwd::RelayBudget::with_limits(2, 4);
    let mut api = AddressesApi::with_budget(
        GvproxyApi::new(fake.api_sock.clone(), GUEST),
        &dir,
        &[Ipv4Addr::LOCALHOST],
        budget.clone(),
    );

    let p1 = free_high_port();
    let p2 = free_high_port();
    let p3 = free_high_port();
    api.expose(TCP, p1).unwrap();
    api.expose(TCP, p2).unwrap();
    assert_eq!(budget.listener_fds(), 2);

    let err = api.expose(TCP, p3).unwrap_err();
    assert!(
        matches!(err, ForwardError::CapacityExhausted(ref msg) if msg.contains("forward descriptor limit reached")),
        "expected descriptor limit capacity error, got {err:?}"
    );
    assert!(
        !crate::autofwd::Upstream::socket(&dir, p3).exists(),
        "refused port must not leave a gvproxy Unix socket behind"
    );
    assert!(!api.has_pending_cleanup(TCP, p3));

    // Unexposing p1 returns its descriptor so p3 can bind and relay.
    api.unexpose(TCP, p1).unwrap();
    assert_eq!(budget.listener_fds(), 1);
    api.expose(TCP, p3).unwrap();
    assert_eq!(budget.listener_fds(), 2);
    assert_eq!(
        tcp_echo(Ipv4Addr::LOCALHOST, p3, "after-free"),
        "gv:after-free"
    );

    drop(api);
    assert_eq!(budget.listener_fds(), 0);
    assert_eq!(budget.active_fds(), 0);
    drop(fake);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn addresses_api_preflight_allows_smaller_bind_with_missing_alias_and_low_port() {
    let missing = Ipv4Addr::new(198, 51, 100, 200);
    assert!(
        !is_loopback_interface_addr(missing),
        "test expects {missing} not to be assigned to lo0"
    );
    let dir = std::env::temp_dir().join(format!("kat-addr-small-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let fake = FakeGvproxy::start(&dir);

    // Exactly 1 listener descriptor: fits one socket, even
    // though `forward_addresses` lists two entries (localhost + missing).
    let budget = crate::autofwd::RelayBudget::with_limits(1, 4);
    let configured = [Ipv4Addr::LOCALHOST, missing];
    let mut api = AddressesApi::with_budget(
        GvproxyApi::new(fake.api_sock.clone(), GUEST),
        &dir,
        &configured,
        budget.clone(),
    );

    let check_small = |api: &mut AddressesApi, port: u16| {
        assert_eq!(budget.listener_fds(), 1);
        assert_eq!(api.port_addrs(TCP, port), vec![Ipv4Addr::LOCALHOST]);
        assert_eq!(
            tcp_echo(Ipv4Addr::LOCALHOST, port, &format!("s{port}")),
            format!("gv:s{port}")
        );
        api.unexpose(TCP, port).unwrap();
        assert_eq!(budget.listener_fds(), 0);
        assert_port_rebindable(port);
    };
    let high = free_high_port();
    api.expose(TCP, high).unwrap();
    check_small(&mut api, high);
    let (low, ()) = try_test_low_port(|p| api.expose(TCP, p));
    check_small(&mut api, low);
    drop(api);

    // If a real lo0 alias is configured, verify privileged-port (<1024)
    // accounting for both unprivileged (single lo0-scoped wildcard socket ->
    // 1 fd) and root (two specific sockets -> 2 fds; 1 fd refuses with
    // CapacityExhausted without leaking a gvproxy Unix socket).
    if let Some(alias) = TestLo0Alias::acquire() {
        let both = [Ipv4Addr::LOCALHOST, alias.addr];
        if unsafe { libc::geteuid() } != 0 {
            let mut api2 = AddressesApi::with_budget(
                GvproxyApi::new(fake.api_sock.clone(), GUEST),
                &dir,
                &both,
                budget.clone(),
            );
            let (low, ()) = try_test_low_port(|p| api2.expose(TCP, p));
            assert_eq!(budget.listener_fds(), 1);
            assert_eq!(api2.port_addrs(TCP, low), both.to_vec());
            assert_eq!(tcp_echo(Ipv4Addr::LOCALHOST, low, "lo"), "gv:lo");
            assert_eq!(tcp_echo(alias.addr, low, "al"), "gv:al");
            api2.unexpose(TCP, low).unwrap();
            assert_eq!(budget.listener_fds(), 0);
            assert_port_rebindable(low);
            drop(api2);
        } else {
            let budget2 = crate::autofwd::RelayBudget::with_limits(2, 4);
            let mut api2 = AddressesApi::with_budget(
                GvproxyApi::new(fake.api_sock.clone(), GUEST),
                &dir,
                &both,
                budget2.clone(),
            );
            let (low, ()) = try_test_low_port(|p| api2.expose(TCP, p));
            assert_eq!(budget2.listener_fds(), 2);
            assert_eq!(api2.port_addrs(TCP, low), both.to_vec());
            assert_eq!(tcp_echo(Ipv4Addr::LOCALHOST, low, "lo"), "gv:lo");
            assert_eq!(tcp_echo(alias.addr, low, "al"), "gv:al");
            api2.unexpose(TCP, low).unwrap();
            assert_eq!(budget2.listener_fds(), 0);
            assert_port_rebindable(low);
            drop(api2);

            let mut api_tight = AddressesApi::with_budget(
                GvproxyApi::new(fake.api_sock.clone(), GUEST),
                &dir,
                &both,
                budget.clone(),
            );
            assert!(matches!(
                api_tight.expose(TCP, low),
                Err(ForwardError::CapacityExhausted(_))
            ));
            assert!(!crate::autofwd::Upstream::socket(&dir, low).exists());
            assert_eq!(budget.listener_fds(), 0);
            drop(api_tight);
        }

        // High port with 1 fd and real alias busy: partial bind on
        // localhost succeeds within 1 fd.
        let busy_alias = TcpListener::bind((alias.addr, 0)).unwrap();
        let partial_port = busy_alias.local_addr().unwrap().port();
        let mut api_partial = AddressesApi::with_budget(
            GvproxyApi::new(fake.api_sock.clone(), GUEST),
            &dir,
            &both,
            budget.clone(),
        );
        api_partial.expose(TCP, partial_port).unwrap();
        assert_eq!(budget.listener_fds(), 1);
        assert_eq!(
            api_partial.port_addrs(TCP, partial_port),
            vec![Ipv4Addr::LOCALHOST]
        );
        assert_eq!(
            tcp_echo(Ipv4Addr::LOCALHOST, partial_port, "p1fd"),
            "gv:p1fd"
        );
        api_partial.unexpose(TCP, partial_port).unwrap();
        assert_eq!(budget.listener_fds(), 0);
        drop(busy_alias);
        drop(api_partial);
    }

    drop(fake);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn bind_reserved_preserves_partial_bind_when_second_addr_is_busy_at_single_slot() {
    use std::sync::atomic::AtomicUsize;

    struct Slot {
        active: Arc<AtomicUsize>,
    }
    impl Drop for Slot {
        fn drop(&mut self) {
            self.active.fetch_sub(1, Ordering::SeqCst);
        }
    }

    let make_tracker = || {
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        (active, peak)
    };
    let try_slot = |active: &Arc<AtomicUsize>, peak: &Arc<AtomicUsize>| -> Option<Slot> {
        let cur = active.load(Ordering::SeqCst);
        if cur >= 1 {
            return None;
        }
        active.fetch_add(1, Ordering::SeqCst);
        peak.fetch_max(cur + 1, Ordering::SeqCst);
        Some(Slot {
            active: active.clone(),
        })
    };

    let alias = Ipv4Addr::new(172, 16, 1, 200);
    let two_addrs = vec![Ipv4Addr::LOCALHOST, alias];

    // Case 1: Only 1 socket slot remains, addr 1
    // is bindable, and addr 2 is busy (AddrInUse). Partial bind on addr 1
    // must succeed without ever exceeding 1 held slot.
    let (active, peak) = make_tracker();
    let (listener, permits) = LoopbackTcpListener::bind_eligible_addrs_reserved(
        two_addrs.clone(),
        0,
        false,
        &mut || try_slot(&active, &peak),
        &mut |addr, port, _| {
            if addr == alias {
                Err(io::Error::new(io::ErrorKind::AddrInUse, "alias busy"))
            } else {
                TcpListener::bind((addr, port))
            }
        },
    )
    .unwrap();
    assert_eq!(peak.load(Ordering::SeqCst), 1);
    assert_eq!(active.load(Ordering::SeqCst), 1);
    assert_eq!(permits.len(), 1);
    assert_eq!(listener.addrs(), &[Ipv4Addr::LOCALHOST]);
    let bound_port = listener.local_addr().unwrap().port();
    let srv = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        let mut buf = [0u8; 4];
        s.read_exact(&mut buf).unwrap();
        s.write_all(&buf).unwrap();
    });
    let mut cli = TcpStream::connect((Ipv4Addr::LOCALHOST, bound_port)).unwrap();
    cli.write_all(b"part").unwrap();
    let mut out = [0u8; 4];
    cli.read_exact(&mut out).unwrap();
    assert_eq!(&out, b"part");
    srv.join().unwrap();
    drop(permits);
    assert_eq!(active.load(Ordering::SeqCst), 0);

    // Case 2: Only 1 socket slot remains, and BOTH addresses are actually
    // free/bindable. Must report CapacityExhausted and release all slots
    // without ever exceeding 1 held slot.
    let (active2, peak2) = make_tracker();
    let res = LoopbackTcpListener::bind_eligible_addrs_reserved(
        two_addrs,
        0,
        false,
        &mut || try_slot(&active2, &peak2),
        &mut |addr, port, _| {
            if addr == alias {
                // Simulate a distinct free alias address at the same port.
                TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            } else {
                TcpListener::bind((addr, port))
            }
        },
    );
    assert!(matches!(res, Err(BindError::CapacityExhausted)));
    assert_eq!(peak2.load(Ordering::SeqCst), 1);
    assert_eq!(active2.load(Ordering::SeqCst), 0);
}

#[test]
fn forwarder_retries_published_port_when_listener_capacity_returns() {
    let dir = std::env::temp_dir().join(format!("kat-fwd-capwait-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let fake = FakeGvproxy::start(&dir);

    // 2 listener fds = 2 single-address ports.
    let budget = crate::autofwd::RelayBudget::with_limits(2, 4);
    let api = AddressesApi::with_budget(
        GvproxyApi::new(fake.api_sock.clone(), GUEST),
        &dir,
        &[Ipv4Addr::LOCALHOST],
        budget.clone(),
    );
    let (ev_tx, ev_rx) = mpsc::channel();
    let worker = spawn_forwarder_with(api, Duration::from_millis(10), move |e| {
        let _ = ev_tx.send(e);
    })
    .unwrap();

    let p1 = free_high_port();
    let p2 = free_high_port();
    let p3 = free_high_port();
    let p4 = free_high_port();

    worker.send(PortChange::Add(TCP, p1)).unwrap();
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Forwarded(TCP, p1, vec![Ipv4Addr::LOCALHOST])
    );
    worker.send(PortChange::Add(TCP, p2)).unwrap();
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Forwarded(TCP, p2, vec![Ipv4Addr::LOCALHOST])
    );
    assert_eq!(budget.listener_fds(), 2);

    // Pool is full: send ONE Add for p3 and ONE Add for p4 -> both enter
    // CapacityWait rather than Refused and leave no gvproxy sockets.
    worker.send(PortChange::Add(TCP, p3)).unwrap();
    assert!(matches!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::CapacityWait(TCP, p, _) if p == p3
    ));
    assert!(!crate::autofwd::Upstream::socket(&dir, p3).exists());

    worker.send(PortChange::Add(TCP, p4)).unwrap();
    assert!(matches!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::CapacityWait(TCP, p, _) if p == p4
    ));
    // Guest cancels p4 before capacity returns.
    worker.send(PortChange::Remove(TCP, p4, 1)).unwrap();
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RefusedCleared(TCP, p4)
    );
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RemoveDone(TCP, p4, 1)
    );

    // Removing p1 releases 3 descriptors and automatically forwards p3
    // without any second PortChange::Add from the guest.
    worker.send(PortChange::Remove(TCP, p1, 2)).unwrap();
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Removed(TCP, p1)
    );
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RemoveDone(TCP, p1, 2)
    );
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Forwarded(TCP, p3, vec![Ipv4Addr::LOCALHOST])
    );
    assert_eq!(tcp_echo(Ipv4Addr::LOCALHOST, p3, "resumed"), "gv:resumed");
    assert!(!crate::autofwd::Upstream::socket(&dir, p4).exists());

    // Cross-forwarder release: an automatic listener sharing the same
    // RelayBudget frees a slot and wakes the published worker for p5.
    worker.send(PortChange::Remove(TCP, p2, 3)).unwrap();
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Removed(TCP, p2)
    );
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::RemoveDone(TCP, p2, 3)
    );
    let mut auto = crate::autofwd::AutoForwards::with_limits_and_budget(
        crate::autofwd::Upstream::PerPort(dir.clone()),
        &[Ipv4Addr::LOCALHOST],
        crate::autofwd::ConnLimit::Shared(2),
        None,
        budget.clone(),
    );
    let a1 = free_high_port();
    assert!(auto.add(a1).unwrap());
    assert_eq!(budget.listener_fds(), 2);

    let p5 = free_high_port();
    worker.send(PortChange::Add(TCP, p5)).unwrap();
    assert!(matches!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::CapacityWait(TCP, p, _) if p == p5
    ));
    assert!(auto.remove(a1));
    assert_eq!(
        ev_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        Event::Forwarded(TCP, p5, vec![Ipv4Addr::LOCALHOST])
    );
    assert_eq!(
        tcp_echo(Ipv4Addr::LOCALHOST, p5, "cross-wake"),
        "gv:cross-wake"
    );

    drop(auto);
    drop(worker);
    assert_eq!(budget.listener_fds(), 0);
    drop(fake);
    let _ = fs::remove_dir_all(&dir);
}

#[cfg(target_os = "macos")]
fn bound_if_index(fd: RawFd) -> libc::c_uint {
    let mut idx: libc::c_uint = 0;
    let mut len = std::mem::size_of::<libc::c_uint>() as libc::socklen_t;
    let rc = unsafe {
        libc::getsockopt(
            fd,
            libc::IPPROTO_IP,
            IP_BOUND_IF,
            (&mut idx as *mut libc::c_uint).cast(),
            &mut len,
        )
    };
    assert_eq!(
        rc,
        0,
        "getsockopt(IP_BOUND_IF): {}",
        io::Error::last_os_error()
    );
    idx
}

/// Find an active non-loopback IPv4 address on this Mac (e.g. `en0`) to test
/// non-loopback peer rejection against filtered loopback listeners.
fn first_non_loopback_v4() -> Option<Ipv4Addr> {
    let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
    if unsafe { libc::getifaddrs(&mut head) } != 0 {
        return None;
    }
    let mut found = None;
    let mut cur = head;
    while !cur.is_null() {
        let ifa = unsafe { &*cur };
        cur = ifa.ifa_next;
        if ifa.ifa_addr.is_null()
            || ifa.ifa_flags & libc::IFF_LOOPBACK as libc::c_uint != 0
            || ifa.ifa_flags & libc::IFF_UP as libc::c_uint == 0
            || i32::from(unsafe { (*ifa.ifa_addr).sa_family }) != libc::AF_INET
        {
            continue;
        }
        let sin = unsafe { &*ifa.ifa_addr.cast::<libc::sockaddr_in>() };
        let ip = Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr));
        if !ip.is_unspecified() && !ip.is_loopback() && !ip.is_link_local() {
            found = Some(ip);
            break;
        }
    }
    unsafe { libc::freeifaddrs(head) };
    found
}

/// A non-loopback source address for the peer-rejection probe. In strict
/// mode (`KATAMARAN_REQUIRE_LO0_ALIAS`) a missing one fails the test rather
/// than silently skipping the probe.
fn probe_source_v4() -> Option<Ipv4Addr> {
    let found = first_non_loopback_v4();
    assert!(
        found.is_some() || !env_flag("KATAMARAN_REQUIRE_LO0_ALIAS"),
        "KATAMARAN_REQUIRE_LO0_ALIAS is set but no non-loopback IPv4 address is \
             available to probe peer rejection"
    );
    found
}

/// A TCP socket bound to local source `src`; panics instead of skipping if
/// the bind fails, so the probe can never pass without running.
fn socket_from(src: Ipv4Addr) -> OwnedFd {
    let raw = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0) };
    assert!(raw >= 0, "socket: {}", io::Error::last_os_error());
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    let local = libc::sockaddr_in {
        #[cfg(target_os = "macos")]
        sin_len: std::mem::size_of::<libc::sockaddr_in>() as u8,
        sin_family: libc::AF_INET as libc::sa_family_t,
        sin_port: 0,
        sin_addr: libc::in_addr {
            s_addr: u32::from(src).to_be(),
        },
        sin_zero: [0; 8],
    };
    if unsafe {
        libc::bind(
            fd.as_raw_fd(),
            (&local as *const libc::sockaddr_in).cast(),
            std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
        )
    } < 0
    {
        panic!(
            "cannot bind probe source {src}: {}",
            io::Error::last_os_error()
        );
    }
    fd
}

/// Connect from a specific local source IPv4 to `(dst, port)` and confirm
/// the listener does not echo data (either connect fails or peer is dropped).
/// A control connection first proves that `src` reaches an unfiltered
/// listener on `dst`, so the rejection comes from the forward's peer filter.
fn assert_non_loopback_source_rejected(src: Ipv4Addr, dst: Ipv4Addr, port: u16) {
    let control = TcpListener::bind((dst, 0)).unwrap();
    let control_port = control.local_addr().unwrap().port();
    let fd = socket_from(src);
    let to = |p: u16| libc::sockaddr_in {
        #[cfg(target_os = "macos")]
        sin_len: std::mem::size_of::<libc::sockaddr_in>() as u8,
        sin_family: libc::AF_INET as libc::sa_family_t,
        sin_port: p.to_be(),
        sin_addr: libc::in_addr {
            s_addr: u32::from(dst).to_be(),
        },
        sin_zero: [0; 8],
    };
    let control_addr = to(control_port);
    assert_eq!(
        unsafe {
            libc::connect(
                fd.as_raw_fd(),
                (&control_addr as *const libc::sockaddr_in).cast(),
                std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
            )
        },
        0,
        "control connect from {src} to {dst}:{control_port}: {}",
        io::Error::last_os_error()
    );
    let (_conn, peer) = control.accept().unwrap();
    assert_eq!(
        peer.ip(),
        src,
        "control connection did not use source {src}"
    );
    drop(fd);

    let fd = socket_from(src);
    let remote = to(port);
    if unsafe {
        libc::connect(
            fd.as_raw_fd(),
            (&remote as *const libc::sockaddr_in).cast(),
            std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
        )
    } < 0
    {
        // Blocked at connect time.
        return;
    }
    let mut s = TcpStream::from(fd);
    s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let _ = s.write_all(b"lan-probe");
    let _ = s.shutdown(std::net::Shutdown::Write);
    // The filter closes the accepted connection: EOF or a reset. A timeout
    // means the connection stayed open, which is not a rejection.
    let mut resp = Vec::new();
    match s.read_to_end(&mut resp) {
        Ok(_) => {}
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::BrokenPipe
            ) => {}
        Err(e) => panic!(
            "non-loopback source {src} to {dst}:{port} was not dropped: {e} ({:?})",
            e.kind()
        ),
    }
    assert!(
        resp.is_empty(),
        "non-loopback source {src} unexpectedly received {resp:?} from {dst}:{port}"
    );
}

#[cfg(target_os = "macos")]
#[test]
fn specific_alias_socket_scopes_to_lo0_and_rejects_non_loopback_peer() {
    let lo0 = unsafe { libc::if_nametoindex(c"lo0".as_ptr()) };
    assert_ne!(lo0, 0);

    // Default localhost path keeps the plain TcpListener without filtering.
    let plain = LoopbackTcpListener::bind_on(&[Ipv4Addr::LOCALHOST], 0).unwrap();
    assert_eq!(plain.filter_endpoints, vec![false]);
    assert_eq!(bound_if_index(plain.raw_fds()[0]), 0);

    // Specific-address alias scope: IP_BOUND_IF == lo0 + local peer filter.
    let (scoped, _) =
        LoopbackTcpListener::bind_on_inner(&[Ipv4Addr::LOCALHOST], 0, true, &mut || Some(()))
            .unwrap();
    assert_eq!(scoped.filter_endpoints, vec![true]);
    assert_eq!(bound_if_index(scoped.raw_fds()[0]), lo0);
    let port = scoped.local_addr().unwrap().port();

    let server = thread::spawn(move || {
        let (mut conn, peer) = scoped.accept().unwrap();
        assert!(
            peer.ip().is_loopback(),
            "unexpected non-loopback peer {peer}"
        );
        let mut buf = [0u8; 5];
        conn.read_exact(&mut buf).unwrap();
        conn.write_all(&buf).unwrap();
    });

    if let Some(non_lo) = probe_source_v4() {
        assert_non_loopback_source_rejected(non_lo, Ipv4Addr::LOCALHOST, port);
    }

    let mut client = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    client.write_all(b"lo-ok").unwrap();
    let mut reply = [0u8; 5];
    client.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"lo-ok");
    server.join().unwrap();
}

/// A real `lo0` alias for integration testing: uses `KATAMARAN_TEST_LO0_ALIAS`,
/// an already-assigned non-`127.0.0.1` IPv4 on `lo0`, or (when running as root)
/// provisions and removes a temporary alias via `ifconfig lo0`.
struct TestLo0Alias {
    addr: Ipv4Addr,
    provisioned: bool,
}

impl TestLo0Alias {
    fn acquire() -> Option<Self> {
        if let Ok(val) = std::env::var("KATAMARAN_TEST_LO0_ALIAS") {
            let addr: Ipv4Addr = val
                .trim()
                .parse()
                .expect("KATAMARAN_TEST_LO0_ALIAS must be an IPv4 address");
            assert!(
                addr != Ipv4Addr::LOCALHOST && is_loopback_interface_addr(addr),
                "KATAMARAN_TEST_LO0_ALIAS={addr} must be an alias assigned to lo0"
            );
            return Some(Self {
                addr,
                provisioned: false,
            });
        }
        // Discover any existing non-127.0.0.1 IPv4 alias on lo0.
        let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
        if unsafe { libc::getifaddrs(&mut head) } == 0 {
            let mut found = None;
            let mut cur = head;
            while !cur.is_null() {
                let ifa = unsafe { &*cur };
                cur = ifa.ifa_next;
                if ifa.ifa_addr.is_null()
                    || ifa.ifa_flags & libc::IFF_LOOPBACK as libc::c_uint == 0
                    || i32::from(unsafe { (*ifa.ifa_addr).sa_family }) != libc::AF_INET
                {
                    continue;
                }
                let sin = unsafe { &*ifa.ifa_addr.cast::<libc::sockaddr_in>() };
                let ip = Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr));
                if ip != Ipv4Addr::LOCALHOST {
                    found = Some(ip);
                    break;
                }
            }
            unsafe { libc::freeifaddrs(head) };
            if let Some(addr) = found {
                return Some(Self {
                    addr,
                    provisioned: false,
                });
            }
        }
        // When running as root, provision a temporary alias and remove it on Drop.
        if unsafe { libc::geteuid() } == 0 {
            let candidate = Ipv4Addr::new(172, 16, 254, 200);
            let ok = Command::new("/sbin/ifconfig")
                .args(["lo0", "alias", &candidate.to_string()])
                .status()
                .is_ok_and(|s| s.success());
            if ok && is_loopback_interface_addr(candidate) {
                return Some(Self {
                    addr: candidate,
                    provisioned: true,
                });
            }
        }
        assert!(
            !env_flag("KATAMARAN_REQUIRE_LO0_ALIAS"),
            "KATAMARAN_REQUIRE_LO0_ALIAS is set but no lo0 alias is available: set \
                 KATAMARAN_TEST_LO0_ALIAS or run `sudo ifconfig lo0 alias 172.16.1.200`"
        );
        None
    }
}

/// Whether an opt-in test requirement such as `KATAMARAN_REQUIRE_LO0_ALIAS`
/// is set. CI sets these so alias and real-gvproxy coverage fails loudly
/// instead of being skipped when its prerequisites are missing.
fn env_flag(name: &str) -> bool {
    std::env::var_os(name).is_some_and(|v| !v.is_empty() && v != "0")
}

impl Drop for TestLo0Alias {
    fn drop(&mut self) {
        if self.provisioned {
            let _ = Command::new("/sbin/ifconfig")
                .args(["lo0", "-alias", &self.addr.to_string()])
                .status();
        }
    }
}

#[cfg(target_os = "macos")]
#[test]
fn alias_forwarding_round_trip_on_regular_and_low_ports() {
    let Some(alias) = TestLo0Alias::acquire() else {
        eprintln!(
            "skipped: no lo0 alias configured (set KATAMARAN_TEST_LO0_ALIAS or run \
                 `sudo ifconfig lo0 alias 172.16.1.200`)"
        );
        return;
    };
    let lo0 = unsafe { libc::if_nametoindex(c"lo0".as_ptr()) };
    let configured = [Ipv4Addr::LOCALHOST, alias.addr];

    // Verify socket scoping directly on a real specific-address alias bind.
    let direct = LoopbackTcpListener::bind_on(&configured, 0).unwrap();
    assert_eq!(direct.addrs(), &configured);
    assert_eq!(direct.raw_fds().len(), 2);
    assert_eq!(direct.filter_endpoints, vec![false, true]);
    assert_eq!(bound_if_index(direct.raw_fds()[1]), lo0);
    drop(direct);

    // End-to-end AddressesApi payload round trips on both configured
    // addresses for regular (>=1024) and privileged (<1024) ports.
    let dir = std::env::temp_dir().join(format!("kat-alias-rt-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let fake = FakeGvproxy::start(&dir);
    let mut api = AddressesApi::new(
        GvproxyApi::new(fake.api_sock.clone(), GUEST),
        &dir,
        &configured,
    );

    let non_lo = probe_source_v4();
    let high = free_high_port();
    api.expose(TCP, high).unwrap();
    let (low, ()) = try_test_low_port(|p| api.expose(TCP, p));
    for port in [high, low] {
        assert_eq!(api.port_addrs(TCP, port), configured.to_vec());
        assert_eq!(
            tcp_echo(Ipv4Addr::LOCALHOST, port, &format!("lo-{port}")),
            format!("gv:lo-{port}")
        );
        assert_eq!(
            tcp_echo(alias.addr, port, &format!("alias-{port}")),
            format!("gv:alias-{port}")
        );
        if let Some(src) = non_lo {
            assert_non_loopback_source_rejected(src, alias.addr, port);
        }
        api.unexpose(TCP, port).unwrap();
    }

    drop(api);
    drop(fake);
    let _ = fs::remove_dir_all(&dir);
}

#[cfg(target_os = "macos")]
#[test]
fn bind_darwin_lo0_wildcard_fallback_disables_so_reuseaddr() {
    let (port, first) = try_test_low_port(|p| bind_darwin_lo0(Ipv4Addr::UNSPECIFIED, p));
    let mut reuse: libc::c_int = -1;
    let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
    let rc = unsafe {
        libc::getsockopt(
            first.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_REUSEADDR,
            (&mut reuse as *mut libc::c_int).cast(),
            &mut len,
        )
    };
    assert_eq!(rc, 0);
    assert_eq!(reuse, 0, "SO_REUSEADDR must be 0 on wildcard fallback");

    // Second wildcard bind on the same port must fail with AddrInUse.
    let err = bind_darwin_lo0(Ipv4Addr::UNSPECIFIED, port).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
    drop(first);
}

#[test]
fn gvproxy_api_tracks_uncertain_state_and_addresses_api_delegates_udp_cleanup() {
    use std::os::unix::net::UnixListener;

    let dir = std::env::temp_dir().join(format!("kat-gvapi-unc-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let sock = dir.join("api.sock");
    let listener = UnixListener::bind(&sock).unwrap();

    let srv = thread::spawn(move || {
        // 1. Expose UDP 5353: accept and close without replying -> Transient.
        let (conn1, _) = listener.accept().unwrap();
        drop(conn1);

        // 2. Retry expose UDP 5353: reply 500 "proxy already running" -> GvproxyApi reconciles to Ok(()).
        let (mut conn2, _) = listener.accept().unwrap();
        let mut buf = [0u8; 1024];
        let _ = conn2.read(&mut buf);
        let _ = conn2.write_all(
                b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 21\r\n\r\nproxy already running",
            );
        drop(conn2);

        // 3. Expose UDP 5354: Transient again -> left uncertain for Forwards cleanup.
        let (conn3, _) = listener.accept().unwrap();
        drop(conn3);
    });

    let mut api = AddressesApi::new(GvproxyApi::new(sock, GUEST), &dir, &[Ipv4Addr::LOCALHOST]);

    let err = api.expose(PortProto::Udp, 5353).unwrap_err();
    assert!(matches!(err, ForwardError::Transient(_)));
    assert!(api.has_pending_cleanup(PortProto::Udp, 5353));

    // Retry gets "proxy already running", reconciles cleanly, and clears pending cleanup.
    api.expose(PortProto::Udp, 5353).unwrap();
    assert!(!api.has_pending_cleanup(PortProto::Udp, 5353));

    // Uncertain UDP port propagates has_pending_cleanup through AddressesApi.
    assert!(matches!(
        api.expose(PortProto::Udp, 5354),
        Err(ForwardError::Transient(_))
    ));
    assert!(api.has_pending_cleanup(PortProto::Udp, 5354));

    srv.join().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn post_rejects_oversized_response_body() {
    use std::os::unix::net::UnixListener;

    let dir = std::env::temp_dir().join(format!("kat-post-cap-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let sock = dir.join("api.sock");
    let listener = UnixListener::bind(&sock).unwrap();

    let srv = thread::spawn(move || {
        let (mut conn, _) = listener.accept().unwrap();
        let mut buf = [0u8; 1024];
        let _ = conn.read(&mut buf);
        let body = "x".repeat(MAX_API_RESP_BYTES + 128);
        let hdr = format!(
            "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        let _ = conn.write_all(hdr.as_bytes());
        let _ = conn.write_all(body.as_bytes());
    });

    let err = post(&sock, "/services/forwarder/expose", "{}").unwrap_err();
    assert!(
        matches!(err, ForwardError::Transient(ref m) if m.contains("too large")),
        "unexpected error: {err:?}"
    );

    srv.join().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn kill_stale_ignores_unrelated_process() {
    let dir = std::env::temp_dir().join(format!("kat-kill-stale-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let pid_file = dir.join("gvproxy.pid");
    let api_sock = dir.join("gvproxy-api.sock");

    let mut child = Command::new("/bin/sleep").arg("10").spawn().unwrap();
    fs::write(&pid_file, format!("{}\n", child.id())).unwrap();

    kill_stale(&pid_file, &api_sock, None);
    assert!(
        child.try_wait().unwrap().is_none(),
        "unrelated process must not be killed"
    );
    assert!(!pid_file.exists());

    let _ = child.kill();
    let _ = child.wait();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn parse_procargrs2_parses_exec_padding_args_and_ignores_env() {
    let mut buf = Vec::new();
    buf.extend_from_slice(&3i32.to_ne_bytes());
    buf.extend_from_slice(b"/opt/bin/gvproxy\0\0\0");
    buf.extend_from_slice(b"gvproxy\0-services\0unix:///tmp/api.sock\0HOME=/tmp\0PATH=/bin\0");
    let (exec_path, args) = parse_procargrs2(&buf).unwrap();
    assert_eq!(exec_path, PathBuf::from("/opt/bin/gvproxy"));
    assert_eq!(args, vec!["gvproxy", "-services", "unix:///tmp/api.sock"]);

    assert!(parse_procargrs2(&[]).is_none());
    assert!(parse_procargrs2(&[1, 2, 3]).is_none());

    let mut neg_argc = Vec::new();
    neg_argc.extend_from_slice(&(-1i32).to_ne_bytes());
    neg_argc.extend_from_slice(b"/bin/sleep\0");
    let (exec_path, args) = parse_procargrs2(&neg_argc).unwrap();
    assert_eq!(exec_path, PathBuf::from("/bin/sleep"));
    assert!(args.is_empty());
}

#[test]
fn process_exec_and_args_reads_current_process() {
    let pid = std::process::id() as i32;
    let (exec_path, args) = process_exec_and_args(pid).expect("current process KERN_PROCARGS2");
    assert!(!exec_path.as_os_str().is_empty());
    assert!(!args.is_empty());
}

#[test]
fn matches_gvproxy_cmd_validates_binary_and_services_socket() {
    let sock = PathBuf::from("/tmp/kat-run/gvproxy-api.sock");
    let args = vec![
        "gvproxy".into(),
        "-services".into(),
        "unix:///tmp/kat-run/gvproxy-api.sock".into(),
    ];
    assert!(matches_gvproxy_cmd(
        Path::new("/opt/bin/gvproxy"),
        &args,
        &sock,
        None
    ));
    assert!(matches_gvproxy_cmd(
        Path::new("/opt/bin/gvproxy"),
        &args,
        &sock,
        Some(Path::new("/opt/bin/gvproxy"))
    ));
    assert!(!matches_gvproxy_cmd(
        Path::new("/opt/bin/other"),
        &args,
        &sock,
        None
    ));
    assert!(!matches_gvproxy_cmd(
        Path::new("/opt/bin/gvproxy"),
        &args,
        &sock,
        Some(Path::new("/usr/local/bin/gvproxy"))
    ));
    assert!(!matches_gvproxy_cmd(
        Path::new("/opt/bin/gvproxy"),
        &args,
        Path::new("/tmp/other.sock"),
        None
    ));
}

#[test]
fn is_allowed_v4_pair_rejects_ipv6_and_v4_mapped_endpoints() {
    let allowed = [Ipv4Addr::LOCALHOST];
    let v4 = "127.0.0.1:8080".parse().unwrap();
    let v6_lo = "[::1]:8080".parse().unwrap();
    let v4_mapped = "[::ffff:127.0.0.1]:8080".parse().unwrap();

    assert!(is_allowed_v4_pair(&allowed, v4, v4));
    assert!(!is_allowed_v4_pair(&allowed, v6_lo, v4));
    assert!(!is_allowed_v4_pair(&allowed, v4, v6_lo));
    assert!(!is_allowed_v4_pair(&allowed, v6_lo, v6_lo));
    assert!(!is_allowed_v4_pair(&allowed, v4_mapped, v4));
    assert!(!is_allowed_v4_pair(&allowed, v4, v4_mapped));
}
