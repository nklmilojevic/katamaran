use std::fs;
use std::io;
use std::net::{Ipv4Addr, UdpSocket};
use std::time::Duration;

use tokio::net::UdpSocket as TokioUdpSocket;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::{DEFAULT_DNS_PORT, DNS_DOMAIN, ISOLATED_DNS_ENV, RESOLVER_PATH};

const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

pub struct DnsServer {
    pub port: u16,
    pub isolated: bool,
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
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
        sock.set_nonblocking(true)?;
        let rt = crate::runtime::handle();
        let tokio_sock = {
            let _g = rt.enter();
            TokioUdpSocket::from_std(sock)?
        };
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let task = rt.spawn(async move {
            let mut buf = [0u8; 512];
            loop {
                let recv = tokio::select! {
                    biased;
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                        continue;
                    }
                    res = tokio_sock.recv_from(&mut buf) => res,
                };
                match recv {
                    Ok((n, peer)) => {
                        if let Some(resp) = build_dns_response(&buf[..n], Ipv4Addr::LOCALHOST) {
                            let _ = tokio_sock.send_to(&resp, peer).await;
                        }
                    }
                    Err(_) => break,
                }
            }
        });
        Ok(DnsServer {
            port,
            isolated,
            shutdown_tx,
            task: Some(task),
        })
    }

    pub fn stop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(t) = self.task.take() {
            crate::runtime::block_on(async move {
                let _ = tokio::time::timeout(DRAIN_TIMEOUT, t).await;
            });
        }
    }
}

impl Drop for DnsServer {
    fn drop(&mut self) {
        self.stop();
    }
}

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

pub fn build_dns_response(query: &[u8], ip: Ipv4Addr) -> Option<Vec<u8>> {
    const DNS_HEADER_LEN: usize = 12;
    const FLAG_QR_AND_OPCODE_MASK: u8 = 0xF8;
    const FLAG_QR_AND_AA: u8 = 0x84;
    const FLAG_RD: u8 = 0x01;
    const RCODE_NOERROR: u8 = 0;
    const RCODE_NXDOMAIN: u8 = 3;
    const TYPE_A: u16 = 1;
    const CLASS_IN: u16 = 1;
    const NAME_PTR_TO_HEADER_END: [u8; 2] = (0xC000u16 | DNS_HEADER_LEN as u16).to_be_bytes();
    const ANSWER_TTL_SECS: u32 = 30;
    const IPV4_RDATA_LEN: u16 = 4;

    if query.len() < DNS_HEADER_LEN {
        return None;
    }
    if query[2] & FLAG_QR_AND_OPCODE_MASK != 0 {
        return None;
    }
    let qdcount = u16::from_be_bytes([query[4], query[5]]);
    if qdcount < 1 {
        return None;
    }
    let (name, qend) = parse_dns_name(query, DNS_HEADER_LEN)?;
    if qend + 4 > query.len() {
        return None;
    }
    let qtype = u16::from_be_bytes([query[qend], query[qend + 1]]);
    let qclass = u16::from_be_bytes([query[qend + 2], query[qend + 3]]);
    let lower = name.to_ascii_lowercase();
    let matches_domain = lower == DNS_DOMAIN || lower.ends_with(&format!(".{DNS_DOMAIN}"));

    let mut resp = Vec::with_capacity(qend + 20);
    resp.extend_from_slice(&query[0..2]);
    let rd = query[2] & FLAG_RD;
    resp.push(FLAG_QR_AND_AA | rd);
    let (rcode, ancount): (u8, u16) = if !matches_domain {
        (RCODE_NXDOMAIN, 0)
    } else if qclass == CLASS_IN && qtype == TYPE_A {
        (RCODE_NOERROR, 1)
    } else {
        (RCODE_NOERROR, 0)
    };
    resp.push(rcode);
    resp.extend_from_slice(&1u16.to_be_bytes());
    resp.extend_from_slice(&ancount.to_be_bytes());
    resp.extend_from_slice(&0u16.to_be_bytes());
    resp.extend_from_slice(&0u16.to_be_bytes());
    resp.extend_from_slice(&query[DNS_HEADER_LEN..qend + 4]);

    if ancount == 1 {
        resp.extend_from_slice(&NAME_PTR_TO_HEADER_END);
        resp.extend_from_slice(&TYPE_A.to_be_bytes());
        resp.extend_from_slice(&CLASS_IN.to_be_bytes());
        resp.extend_from_slice(&ANSWER_TTL_SECS.to_be_bytes());
        resp.extend_from_slice(&IPV4_RDATA_LEN.to_be_bytes());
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
