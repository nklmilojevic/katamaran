use std::fs;
use std::io;
use std::net::{Ipv4Addr, UdpSocket};
use std::os::fd::{AsRawFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};

use super::proxy::{poll_readable_or_wake, set_nonblock_cloexec, wake_and_close, wakeup_pipe};
use super::{DEFAULT_DNS_PORT, DNS_DOMAIN, ISOLATED_DNS_ENV, RESOLVER_PATH};

/// Minimal UDP DNS responder for `k8s.kat.local` and `*.k8s.kat.local` -> `127.0.0.1`.
pub struct DnsServer {
    pub port: u16,
    pub isolated: bool,
    stop: Arc<AtomicBool>,
    wake_w: Option<OwnedFd>,
    thread: Option<JoinHandle<()>>,
}

impl DnsServer {
    pub fn start() -> io::Result<DnsServer> {
        let env = std::env::var_os(ISOLATED_DNS_ENV);
        Self::start_with_mode(env.as_deref(), installed_dns_port)
    }

    pub(super) fn start_with_mode(
        isolated_env: Option<&std::ffi::OsStr>,
        installed: impl FnOnce() -> Option<u16>,
    ) -> io::Result<DnsServer> {
        if isolated_env.is_some_and(|v| v == "1") {
            eprintln!(
                "warning: {ISOLATED_DNS_ENV}=1: serving *.{DNS_DOMAIN} on an ephemeral port; {RESOLVER_PATH} is not used"
            );
            return Self::start_ephemeral();
        }
        Self::start_with_installed_port(installed())
    }

    /// Bind an ephemeral loopback port, ignoring `/etc/resolver/k8s.kat.local`
    /// and `DEFAULT_DNS_PORT`, so a throwaway daemon never contends with the
    /// developer's real daemon for the installed resolver port.
    pub(super) fn start_ephemeral() -> io::Result<DnsServer> {
        let sock = UdpSocket::bind(("127.0.0.1", 0)).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("bind 127.0.0.1:0 for isolated *.{DNS_DOMAIN} DNS: {e}"),
            )
        })?;
        Self::serve(sock, true)
    }

    fn start_with_installed_port(installed: Option<u16>) -> io::Result<DnsServer> {
        let sock = match installed {
            Some(p) => UdpSocket::bind(("127.0.0.1", p)).map_err(|e| {
                io::Error::new(
                    e.kind(),
                    format!("bind 127.0.0.1:{p} for *.{DNS_DOMAIN} DNS: {e}"),
                )
            })?,
            None => UdpSocket::bind(("127.0.0.1", DEFAULT_DNS_PORT))
                .or_else(|_| UdpSocket::bind(("127.0.0.1", 0)))
                .map_err(|e| {
                    io::Error::new(
                        e.kind(),
                        format!("bind 127.0.0.1:{DEFAULT_DNS_PORT} for *.{DNS_DOMAIN} DNS: {e}"),
                    )
                })?,
        };
        Self::serve(sock, false)
    }

    fn serve(sock: UdpSocket, isolated: bool) -> io::Result<DnsServer> {
        let port = sock.local_addr()?.port();
        set_nonblock_cloexec(sock.as_raw_fd())?;
        let (wake_r, wake_w) = wakeup_pipe()?;
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let thread = thread::Builder::new()
            .name(format!("k8s-dns-{port}"))
            .spawn(move || {
                let mut buf = [0u8; 512];
                loop {
                    if flag.load(Ordering::Acquire) {
                        return;
                    }
                    match poll_readable_or_wake(sock.as_raw_fd(), wake_r.as_raw_fd()) {
                        Ok(true) => {}
                        Ok(false) | Err(_) => return,
                    }
                    loop {
                        if flag.load(Ordering::Acquire) {
                            return;
                        }
                        match sock.recv_from(&mut buf) {
                            Ok((n, peer)) => {
                                if let Some(resp) =
                                    build_dns_response(&buf[..n], Ipv4Addr::LOCALHOST)
                                {
                                    let _ = sock.send_to(&resp, peer);
                                }
                            }
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                            Err(_) => return,
                        }
                    }
                }
            })?;
        Ok(DnsServer {
            port,
            isolated,
            stop,
            wake_w: Some(wake_w),
            thread: Some(thread),
        })
    }

    pub fn stop(&mut self) {
        self.stop.store(true, Ordering::Release);
        wake_and_close(&mut self.wake_w);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for DnsServer {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Parse the configured port from an installed Katamaran resolver file, if present.
pub fn installed_dns_port() -> Option<u16> {
    let text = fs::read_to_string(RESOLVER_PATH).ok()?;
    parse_resolver_port(&text)
}

fn parse_resolver_port(text: &str) -> Option<u16> {
    if !text.lines().any(|l| l.trim() == "nameserver 127.0.0.1") {
        return None;
    }
    text.lines().find_map(|l| {
        l.trim()
            .strip_prefix("port ")
            .and_then(|p| p.trim().parse::<u16>().ok())
            .filter(|p| *p != 0)
    })
}

/// Whether `/etc/resolver/k8s.kat.local` is installed and matches `active_port`
/// (when a DNS listener is running).
pub fn dns_resolver_installed(active_port: Option<u16>) -> bool {
    let Some(installed) = installed_dns_port() else {
        return false;
    };
    match active_port {
        Some(p) => installed == p,
        None => true,
    }
}

pub fn dns_resolver_content(port: u16) -> String {
    format!("# Managed by katamaran for *.{DNS_DOMAIN}\nnameserver 127.0.0.1\nport {port}\n")
}

/// Build a standard DNS response for a single-question UDP query.
/// Resolves `k8s.kat.local` and `*.k8s.kat.local` `A` queries to `ip`,
/// returns `NODATA` for `AAAA` on the same domain, and `NXDOMAIN` otherwise.
pub fn build_dns_response(query: &[u8], ip: Ipv4Addr) -> Option<Vec<u8>> {
    if query.len() < 12 {
        return None;
    }
    // Reject DNS responses (QR != 0) and non-standard opcodes (OPCODE != 0).
    if query[2] & 0xF8 != 0 {
        return None;
    }
    let qdcount = u16::from_be_bytes([query[4], query[5]]);
    if qdcount < 1 {
        return None;
    }
    let (name, qend) = parse_dns_name(query, 12)?;
    if qend + 4 > query.len() {
        return None;
    }
    let qtype = u16::from_be_bytes([query[qend], query[qend + 1]]);
    let qclass = u16::from_be_bytes([query[qend + 2], query[qend + 3]]);
    let lower = name.to_ascii_lowercase();
    let matches_domain = lower == DNS_DOMAIN || lower.ends_with(&format!(".{DNS_DOMAIN}"));

    let mut resp = Vec::with_capacity(qend + 20);
    // Header: copy ID, set QR=1, AA=1, copy RD, set RA=0.
    resp.extend_from_slice(&query[0..2]);
    let rd = query[2] & 0x01;
    resp.push(0x84 | rd); // QR=1, AA=1, RD
    let (rcode, ancount): (u8, u16) = if !matches_domain {
        (3, 0) // NXDOMAIN
    } else if qclass == 1 && qtype == 1 {
        (0, 1) // NOERROR + 1 A record
    } else {
        (0, 0) // NOERROR NODATA (e.g. AAAA)
    };
    resp.push(rcode);
    resp.extend_from_slice(&1u16.to_be_bytes()); // QDCOUNT = 1
    resp.extend_from_slice(&ancount.to_be_bytes()); // ANCOUNT
    resp.extend_from_slice(&0u16.to_be_bytes()); // NSCOUNT
    resp.extend_from_slice(&0u16.to_be_bytes()); // ARCOUNT
    // Echo the question section verbatim.
    resp.extend_from_slice(&query[12..qend + 4]);

    if ancount == 1 {
        // Pointer to name at offset 12 (0xC00C).
        resp.extend_from_slice(&[0xC0, 0x0C]);
        resp.extend_from_slice(&1u16.to_be_bytes()); // TYPE A
        resp.extend_from_slice(&1u16.to_be_bytes()); // CLASS IN
        resp.extend_from_slice(&30u32.to_be_bytes()); // TTL 30s
        resp.extend_from_slice(&4u16.to_be_bytes()); // RDLENGTH 4
        resp.extend_from_slice(&ip.octets());
    }
    Some(resp)
}

pub(super) fn parse_dns_name(packet: &[u8], mut offset: usize) -> Option<(String, usize)> {
    let mut labels = Vec::new();
    loop {
        let len = *packet.get(offset)? as usize;
        offset += 1;
        if len == 0 {
            break;
        }
        if len & 0xC0 != 0 || offset + len > packet.len() {
            return None;
        }
        let label = std::str::from_utf8(&packet[offset..offset + len]).ok()?;
        labels.push(label);
        offset += len;
    }
    Some((labels.join("."), offset))
}
