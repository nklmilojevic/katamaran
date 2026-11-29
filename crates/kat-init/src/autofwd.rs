//! Auto-forwarding of container ports that were not published: which ports
//! to forward and to where, from the TCP listeners in each container's
//! network namespace. Platform independent, so it is tested on the Mac; the
//! Linux side (linux/autofwd.rs) gathers the inputs and relays connections.
//!
//! Rules:
//! - A port the VM's root namespace listens on (docker-proxy for `-p`, or a
//!   `--network host` container) is the published forward's, never auto.
//! - A container port that is the target of a `-p` mapping is not
//!   auto-forwarded: the user chose another Mac port for it, and taking the
//!   container port on the Mac too could steal it from a Mac service.
//! - Listeners bound only to loopback stay private, as `-p` would keep them.
//! - Two containers on one port: the one that listened first keeps it; the
//!   other takes over when it goes away.
//!
//! The same relay also carries ports Docker published on a loopback address
//! of the VM (`-p 127.0.0.1:8080:80`, see [`published_loopback`]): gvproxy
//! reaches only the VM's own interface, never its loopback.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

/// A listening socket: its bound address, port and socket inode. The inode
/// tells a socket that closed and was bound again apart from the same one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Listener {
    pub addr: IpAddr,
    pub port: u16,
    pub inode: u32,
    pub v6only: bool,
}

impl Listener {
    /// Identity tuple `(addr, port, inode)` used to match a kernel socket with
    /// `/proc/<pid>/fd` entries (which do not report `IPV6_V6ONLY`).
    pub fn key(&self) -> (IpAddr, u16, u32) {
        (self.addr, self.port, self.inode)
    }
}

/// Convert IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) into plain IPv4 so
/// dual-stack sockets, `::ffff:0.0.0.0` wildcards, and `::ffff:127.0.0.0/8`
/// loopback binds follow the same rules as native IPv4 sockets.
pub fn normalize_ip(addr: IpAddr) -> IpAddr {
    match addr {
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
        v4 => v4,
    }
}

/// The [`Route::ns`] of the VM's root network namespace, where the relay
/// already runs. Namespace keys are nsfs inodes, which are never 0.
pub const ROOT_NS: u64 = 0;

/// A container network namespace as the planner sees it.
#[derive(Debug, Clone, Default)]
pub struct Namespace {
    /// Stable identity (the namespace's inode).
    pub key: u64,
    /// The namespace's own addresses, to match `-p` targets.
    pub addrs: Vec<IpAddr>,
    pub listeners: Vec<Listener>,
}

/// Where connections to an auto-forwarded port go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Route {
    pub ns: u64,
    pub target: SocketAddr,
}

/// The address to dial inside the namespace for `port`, or `None` if only
/// loopback listens on it. Dialing loopback reaches wildcard listeners
/// without depending on the container's interfaces.
pub fn target(listeners: &[Listener], port: u16) -> Option<SocketAddr> {
    let on_port = || {
        listeners
            .iter()
            .filter(move |l| l.port == port)
            .map(|l| normalize_ip(l.addr))
    };
    let pick = if on_port().any(|a| a == IpAddr::V4(Ipv4Addr::UNSPECIFIED)) {
        IpAddr::V4(Ipv4Addr::LOCALHOST)
    } else if on_port().any(|a| a == IpAddr::V6(Ipv6Addr::UNSPECIFIED)) {
        IpAddr::V6(Ipv6Addr::LOCALHOST)
    } else {
        on_port()
            .filter(|a| !a.is_loopback() && !is_v4_mapped_loopback(a))
            .min_by_key(|a| a.is_ipv6())?
    };
    Some(SocketAddr::new(pick, port))
}

fn is_v4_mapped_loopback(a: &IpAddr) -> bool {
    matches!(a, IpAddr::V6(v6) if v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback()))
}

pub(crate) fn is_local_or_unspecified(a: &IpAddr) -> bool {
    a.is_loopback()
        || a.is_unspecified()
        || matches!(
            a,
            IpAddr::V6(v6)
                if v6
                    .to_ipv4_mapped()
                    .is_some_and(|v4| v4.is_loopback() || v4.is_unspecified())
        )
}

/// Routes for the ports Docker published on a loopback address of the VM
/// (`-p 127.0.0.1:8080:80`, `-p '[::1]:8080:80'`). docker-proxy listens on
/// that address in the root namespace, which the gvproxy forward cannot
/// reach, so the relay dials from inside the VM instead.
///
/// `listeners` are the root namespace's loopback listeners and `held` the
/// sockets running root-namespace TCP `/usr/bin/docker-proxy` processes hold,
/// each as a listener on the proxy's `-host-ip`/`-host-port`, with the proxy's
/// `-container-ip`/`-container-port`. A listener counts only if a genuine
/// root-namespace `docker-proxy` holds that very socket (same non-zero inode)
/// for that very address, and its container target is neither loopback nor
/// unspecified: a process merely named `docker-proxy` (in a container, a
/// `--network host` container, or Docker-in-Docker) cannot spoof a root
/// `docker-proxy` or redirect forwards to VM-internal loopback services
/// (containerd, k3s, kubelet), which stay private to the VM. `docker-proxy` is
/// what Docker runs for a published port with the userland proxy on (the
/// default, which the guest image keeps).
///
/// The route dials the container target, as docker-proxy itself does, not
/// the loopback address: if the container stops and a VM service binds the
/// loopback port before the next poll, a connection still never reaches it.
///
/// A port the root namespace also listens on for every address is the
/// published forward's (`root`). The Mac has one 127.0.0.1:<port>, so if
/// several loopback addresses publish one port, IPv4 and the lowest address
/// win, as in [`target`].
pub fn published_loopback(
    root: &BTreeSet<u16>,
    listeners: &[Listener],
    held: &BTreeMap<(IpAddr, u16, u32), SocketAddr>,
) -> BTreeMap<u16, Route> {
    let mut sorted: Vec<(&Listener, SocketAddr)> = listeners
        .iter()
        .filter(|l| {
            l.inode != 0
                && l.port != 0
                && normalize_ip(l.addr).is_loopback()
                && !root.contains(&l.port)
        })
        .filter_map(|l| {
            let key = (normalize_ip(l.addr), l.port, l.inode);
            let target = *held.get(&key)?;
            if target.port() == 0 || is_local_or_unspecified(&target.ip()) {
                return None;
            }
            Some((l, target))
        })
        .collect();
    sorted.sort();
    let mut out = BTreeMap::new();
    for (l, target) in sorted {
        out.entry(l.port).or_insert(Route {
            ns: ROOT_NS,
            target,
        });
    }
    out
}

/// Automatic forwards skip privileged ports; only explicit `-p` published
/// loopback ports may bind below this threshold.
const FIRST_UNPRIVILEGED_PORT: u16 = 1024;

/// The routes for every auto-forwardable port. `namespaces` is in the order
/// they were first seen; `current` keeps a port with its owner while that
/// owner still listens. `loopback` ([`published_loopback`]) are `-p` ports
/// too and win over container ports.
pub fn plan(
    root: &BTreeSet<u16>,
    published: &BTreeSet<(IpAddr, u16)>,
    loopback: &BTreeMap<u16, Route>,
    internal_ports: &[u16],
    namespaces: &[Namespace],
    current: &BTreeMap<u16, Route>,
) -> BTreeMap<u16, Route> {
    let route = |ns: &Namespace, port: u16| -> Option<Route> {
        if port < FIRST_UNPRIVILEGED_PORT
            || root.contains(&port)
            || internal_ports.contains(&port)
            || loopback.contains_key(&port)
        {
            return None;
        }
        let mapped = ns.addrs.iter().any(|a| published.contains(&(*a, port)))
            || ns
                .listeners
                .iter()
                .any(|l| l.port == port && published.contains(&(l.addr, port)));
        if mapped {
            return None;
        }
        Some(Route {
            ns: ns.key,
            target: target(&ns.listeners, port)?,
        })
    };
    let mut out = loopback.clone();
    out.retain(|port, _| !internal_ports.contains(port));
    for (port, old) in current {
        if old.ns == ROOT_NS {
            continue;
        }
        if let Some(r) = namespaces
            .iter()
            .find(|ns| ns.key == old.ns)
            .and_then(|ns| route(ns, *port))
        {
            out.insert(*port, r);
        }
    }
    for ns in namespaces {
        for l in &ns.listeners {
            if !out.contains_key(&l.port)
                && let Some(r) = route(ns, l.port)
            {
                out.insert(l.port, r);
            }
        }
    }
    out
}

/// Ports that stopped being forwarded and ports that started. A port that
/// changed owner is in neither: the relay looks the owner up per connection.
pub fn diff(before: &BTreeMap<u16, Route>, now: &BTreeMap<u16, Route>) -> (Vec<u16>, Vec<u16>) {
    (
        before
            .keys()
            .filter(|p| !now.contains_key(p))
            .copied()
            .collect(),
        now.keys()
            .filter(|p| !before.contains_key(p))
            .copied()
            .collect(),
    )
}

/// The `-p` target in a docker-proxy command line (NUL-separated, as in
/// /proc/<pid>/cmdline): `(proto, container ip, container port)`.
pub fn docker_proxy_target(cmdline: &[u8]) -> Option<(String, IpAddr, u16)> {
    docker_proxy_addr(cmdline, "-container-ip", "-container-port")
}

/// The address a docker-proxy listens on in the VM, from the same command
/// line: `(proto, host ip, host port)`.
pub fn docker_proxy_host(cmdline: &[u8]) -> Option<(String, IpAddr, u16)> {
    docker_proxy_addr(cmdline, "-host-ip", "-host-port")
}

/// The non-zero inode of a `/proc/<pid>/fd/<n>` link to a socket (`socket:[1234]`).
pub fn socket_inode(link: &[u8]) -> Option<u32> {
    let digits = link.strip_prefix(b"socket:[")?.strip_suffix(b"]")?;
    std::str::from_utf8(digits)
        .ok()?
        .parse()
        .ok()
        .filter(|n| *n != 0)
}

fn docker_proxy_addr(cmdline: &[u8], ip: &str, port: &str) -> Option<(String, IpAddr, u16)> {
    let args: Vec<&str> = cmdline
        .split(|b| *b == 0)
        .filter_map(|a| std::str::from_utf8(a).ok())
        .collect();
    let flags = args.get(1..)?;
    let flag = |name: &str| {
        flags
            .iter()
            .position(|a| *a == name)
            .and_then(|i| flags.get(i + 1).copied())
    };
    Some((
        flag("-proto").unwrap_or("tcp").to_string(),
        flag(ip)?.parse().ok()?,
        flag(port)?.parse().ok().filter(|p| *p != 0)?,
    ))
}

// Netlink sock_diag (linux/inet_diag.h), in native byte order except the
// ports in the socket id, which are big endian.

pub const NLMSG_HDR: usize = 16;
pub const NLMSG_ERROR: u16 = 2;
pub const NLMSG_DONE: u16 = 3;
pub const SOCK_DIAG_BY_FAMILY: u16 = 20;
const NLM_F_REQUEST: u16 = 1;
const NLM_F_DUMP: u16 = 0x300;
pub const NLM_F_DUMP_INTR: u16 = 0x10;
pub const AF_INET: u8 = 2;
pub const AF_INET6: u8 = 10;
pub const IPPROTO_TCP: u8 = 6;
pub const TCP_LISTEN: u32 = 10;
/// `struct inet_diag_req_v2`.
const REQ_LEN: usize = 56;
/// `struct inet_diag_msg` (Linux UAPI `include/uapi/linux/inet_diag.h`, 72 bytes):
/// family(0), state(1), timer(2), retrans(3), inet_diag_sockid(4..52: sport 4..6,
/// dport 6..8, src 8..24, dst 24..40, if 40..44, cookie 44..52), expires(52..56),
/// rqueue(56..60), wqueue(60..64), uid(64..68), idiag_inode(68..72).
const MSG_LEN: usize = 72;
pub const REQUEST_LEN: usize = NLMSG_HDR + REQ_LEN;

/// A dump request for `protocol` sockets of `family` in the given states
/// (a bit mask of `1 << TCP_*`).
pub fn diag_request(family: u8, protocol: u8, states: u32, seq: u32) -> [u8; REQUEST_LEN] {
    let mut b = [0u8; REQUEST_LEN];
    b[0..4].copy_from_slice(&(REQUEST_LEN as u32).to_ne_bytes());
    b[4..6].copy_from_slice(&SOCK_DIAG_BY_FAMILY.to_ne_bytes());
    b[6..8].copy_from_slice(&(NLM_F_REQUEST | NLM_F_DUMP).to_ne_bytes());
    b[8..12].copy_from_slice(&seq.to_ne_bytes());
    b[16] = family;
    b[17] = protocol;
    b[20..24].copy_from_slice(&states.to_ne_bytes());
    b
}

#[derive(Debug, PartialEq, Eq)]
pub enum DiagEnd {
    /// More datagrams follow.
    More,
    Done,
    /// The kernel answered with this errno.
    Error(i32),
}

const INET_DIAG_SKV6ONLY: u16 = 11;
const NLA_TYPE_MASK: u16 = 0x3fff;

fn parse_v6only_attr(mut attrs: &[u8]) -> bool {
    while attrs.len() >= 4 {
        let nla_len = usize::from(u16::from_ne_bytes([attrs[0], attrs[1]]));
        let nla_type = u16::from_ne_bytes([attrs[2], attrs[3]]) & NLA_TYPE_MASK;
        if nla_len < 4 || nla_len > attrs.len() {
            break;
        }
        if nla_type == INET_DIAG_SKV6ONLY && nla_len >= 5 {
            return attrs[4] != 0;
        }
        let step = (nla_len + 3) & !3;
        attrs = match attrs.get(step..) {
            Some(rest) => rest,
            None => break,
        };
    }
    false
}

/// Append the sockets in one netlink datagram of a dump to `out`, ignoring
/// messages whose sequence number does not match `expected_seq`. Sets
/// `*interrupted = true` if any matching message carries [`NLM_F_DUMP_INTR`].
pub fn parse_diag_checked(
    buf: &[u8],
    expected_seq: u32,
    out: &mut Vec<Listener>,
    interrupted: &mut bool,
) -> DiagEnd {
    let mut rest = buf;
    while rest.len() >= NLMSG_HDR {
        let len = u32::from_ne_bytes([rest[0], rest[1], rest[2], rest[3]]) as usize;
        let kind = u16::from_ne_bytes([rest[4], rest[5]]);
        let flags = u16::from_ne_bytes([rest[6], rest[7]]);
        let seq = u32::from_ne_bytes([rest[8], rest[9], rest[10], rest[11]]);
        if len < NLMSG_HDR || len > rest.len() {
            return DiagEnd::Error(EPROTO);
        }
        if seq != expected_seq {
            rest = rest.get((len + 3) & !3..).unwrap_or(&[]);
            continue;
        }
        if flags & NLM_F_DUMP_INTR != 0 {
            *interrupted = true;
        }
        let body = &rest[NLMSG_HDR..len];
        match kind {
            NLMSG_DONE => return DiagEnd::Done,
            NLMSG_ERROR => {
                let err = body
                    .get(0..4)
                    .map_or(0, |b| i32::from_ne_bytes([b[0], b[1], b[2], b[3]]));
                return if err == 0 {
                    DiagEnd::Done
                } else if err < 0 {
                    match err.checked_neg() {
                        Some(code) => DiagEnd::Error(code),
                        None => DiagEnd::Error(EPROTO),
                    }
                } else {
                    DiagEnd::Error(EPROTO)
                };
            }
            SOCK_DIAG_BY_FAMILY if body.len() >= MSG_LEN => {
                let port = u16::from_be_bytes([body[4], body[5]]);
                let inode = u32::from_ne_bytes([body[68], body[69], body[70], body[71]]);
                let addr = match body[0] {
                    AF_INET => Some(IpAddr::from([body[8], body[9], body[10], body[11]])),
                    AF_INET6 => {
                        let mut ip6 = [0u8; 16];
                        ip6.copy_from_slice(&body[8..24]);
                        Some(IpAddr::from(ip6))
                    }
                    _ => None,
                };
                if let Some(addr) = addr.map(normalize_ip)
                    && port != 0
                {
                    let v6only = body[0] == AF_INET6
                        && addr.is_ipv6()
                        && parse_v6only_attr(&body[MSG_LEN..]);
                    out.push(Listener {
                        addr,
                        port,
                        inode,
                        v6only,
                    });
                }
            }
            _ => {}
        }
        rest = rest.get((len + 3) & !3..).unwrap_or(&[]);
    }
    DiagEnd::More
}

#[cfg(test)]
pub fn parse_diag(buf: &[u8], expected_seq: u32, out: &mut Vec<Listener>) -> DiagEnd {
    let mut interrupted = false;
    parse_diag_checked(buf, expected_seq, out, &mut interrupted)
}

const EPROTO: i32 = 71;

#[cfg(test)]
mod tests {
    use super::*;

    fn l(addr: &str, port: u16) -> Listener {
        Listener {
            addr: addr.parse().unwrap(),
            port,
            inode: 0,
            v6only: false,
        }
    }

    fn ns(key: u64, addr: &str, listeners: &[Listener]) -> Namespace {
        Namespace {
            key,
            addrs: vec!["127.0.0.1".parse().unwrap(), addr.parse().unwrap()],
            listeners: listeners.to_vec(),
        }
    }

    fn sa(s: &str) -> SocketAddr {
        s.parse().unwrap()
    }

    #[test]
    fn targets_follow_the_bound_address() {
        assert_eq!(target(&[l("0.0.0.0", 80)], 80), Some(sa("127.0.0.1:80")));
        assert_eq!(target(&[l("::", 80)], 80), Some(sa("[::1]:80")));
        assert_eq!(
            target(&[l("::", 80), l("0.0.0.0", 80)], 80),
            Some(sa("127.0.0.1:80"))
        );
        assert_eq!(
            target(&[l("172.17.0.2", 80)], 80),
            Some(sa("172.17.0.2:80"))
        );
        assert_eq!(
            target(&[l("fd00::2", 80), l("172.17.0.2", 80)], 80),
            Some(sa("172.17.0.2:80"))
        );
        assert_eq!(target(&[l("127.0.0.1", 80)], 80), None);
        assert_eq!(target(&[l("::1", 80)], 80), None);
        assert_eq!(target(&[l("::ffff:127.0.0.1", 80)], 80), None);
        assert_eq!(target(&[l("0.0.0.0", 81)], 80), None);
    }

    #[test]
    fn plans_unpublished_container_ports() {
        let a = ns(1, "172.17.0.2", &[l("0.0.0.0", 8000), l("127.0.0.1", 5432)]);
        let b = ns(2, "172.17.0.3", &[l("::", 9000)]);
        let p = plan(
            &BTreeSet::new(),
            &BTreeSet::new(),
            &BTreeMap::new(),
            &[],
            &[a, b],
            &BTreeMap::new(),
        );
        assert_eq!(
            p,
            BTreeMap::from([
                (
                    8000,
                    Route {
                        ns: 1,
                        target: sa("127.0.0.1:8000")
                    }
                ),
                (
                    9000,
                    Route {
                        ns: 2,
                        target: sa("[::1]:9000")
                    }
                ),
            ])
        );
    }

    #[test]
    fn skips_privileged_container_ports_while_keeping_published_loopback() {
        let a = ns(
            1,
            "172.17.0.2",
            &[
                l("0.0.0.0", 80),
                l("0.0.0.0", 443),
                l("0.0.0.0", 1023),
                l("0.0.0.0", 1024),
            ],
        );
        let lo = BTreeMap::from([(80, root_route("172.17.0.9:80"))]);
        let p = plan(
            &BTreeSet::new(),
            &BTreeSet::new(),
            &lo,
            &[],
            &[a],
            &BTreeMap::new(),
        );
        assert_eq!(
            p,
            BTreeMap::from([
                (80, root_route("172.17.0.9:80")),
                (
                    1024,
                    Route {
                        ns: 1,
                        target: sa("127.0.0.1:1024")
                    }
                ),
            ])
        );
    }

    #[test]
    fn root_namespace_and_published_targets_win() {
        // 8080 is published as 8080:80 (docker-proxy listens in the root
        // namespace); 80 is its target and must not be taken on the Mac too.
        let a = ns(1, "172.17.0.2", &[l("0.0.0.0", 80), l("0.0.0.0", 8080)]);
        let b = ns(2, "172.17.0.3", &[l("0.0.0.0", 3000)]);
        let root = BTreeSet::from([8080]);
        let published = BTreeSet::from([("172.17.0.2".parse().unwrap(), 80)]);
        let p = plan(
            &root,
            &published,
            &BTreeMap::new(),
            &[],
            &[a, b],
            &BTreeMap::new(),
        );
        assert_eq!(p.keys().copied().collect::<Vec<_>>(), [3000]);
    }

    #[test]
    fn published_target_matches_a_specific_bind_too() {
        let mut a = ns(1, "172.18.0.5", &[l("172.18.0.5", 5000)]);
        a.addrs.clear();
        let published = BTreeSet::from([("172.18.0.5".parse().unwrap(), 5000)]);
        assert!(
            plan(
                &BTreeSet::new(),
                &published,
                &BTreeMap::new(),
                &[],
                &[a],
                &BTreeMap::new()
            )
            .is_empty()
        );
    }

    #[test]
    fn first_listener_keeps_a_shared_port_until_it_goes() {
        let a = ns(1, "172.17.0.2", &[l("0.0.0.0", 8000)]);
        let b = ns(2, "172.17.0.3", &[l("0.0.0.0", 8000)]);
        let none = BTreeSet::new();
        let first = plan(
            &none,
            &BTreeSet::new(),
            &BTreeMap::new(),
            &[],
            &[a.clone(), b.clone()],
            &BTreeMap::new(),
        );
        assert_eq!(first[&8000].ns, 1);
        // Order changes (b was seen first after a restart of the scan), but
        // the current owner keeps it.
        let again = plan(
            &none,
            &BTreeSet::new(),
            &BTreeMap::new(),
            &[],
            &[b.clone(), a],
            &first,
        );
        assert_eq!(again[&8000].ns, 1);
        // a stops: b takes over, and the port never leaves the Mac.
        let after = plan(&none, &BTreeSet::new(), &BTreeMap::new(), &[], &[b], &again);
        assert_eq!(
            after[&8000],
            Route {
                ns: 2,
                target: sa("127.0.0.1:8000")
            }
        );
        assert_eq!(diff(&again, &after), (vec![], vec![]));
    }

    #[test]
    fn diffs_routes() {
        let r = |ns| Route {
            ns,
            target: sa("127.0.0.1:1"),
        };
        let before = BTreeMap::from([(1, r(1)), (2, r(1))]);
        let now = BTreeMap::from([(2, r(2)), (3, r(1))]);
        assert_eq!(diff(&before, &now), (vec![1], vec![3]));
    }

    /// A loopback socket docker-proxy holds, at the `-host` address.
    fn held(addr: &str, port: u16, inode: u32) -> Listener {
        Listener {
            inode,
            ..l(addr, port)
        }
    }

    /// docker-proxy sockets with the container target each forwards to.
    fn proxies(list: &[(Listener, &str)]) -> BTreeMap<(IpAddr, u16, u32), SocketAddr> {
        list.iter().map(|(l, t)| (l.key(), sa(t))).collect()
    }

    fn root_route(target: &str) -> Route {
        Route {
            ns: ROOT_NS,
            target: sa(target),
        }
    }

    #[test]
    fn forwards_only_docker_published_loopback_listeners() {
        // 18098 is `-p 127.0.0.1:18098:80` and 18097 `-p [::1]:18097:80`;
        // 6444 and 10248 are k3s/kubelet on 127.0.0.1 with no docker-proxy;
        // 5000 is a docker-proxy on a non-loopback address.
        let listeners = [
            held("127.0.0.1", 18098, 1),
            held("::1", 18097, 2),
            held("127.0.0.1", 6444, 3),
            held("127.0.0.1", 10248, 4),
            held("192.168.127.2", 5000, 5),
        ];
        let proxies = proxies(&[
            (held("127.0.0.1", 18098, 1), "172.17.0.2:80"),
            (held("::1", 18097, 2), "172.17.0.3:80"),
            (held("192.168.127.2", 5000, 5), "172.17.0.4:5000"),
            // A proxy whose listener is gone (or not bound yet): nothing.
            (held("127.0.0.1", 18096, 6), "172.17.0.5:80"),
        ]);
        // The relay dials the container, as docker-proxy does.
        assert_eq!(
            published_loopback(&BTreeSet::new(), &listeners, &proxies),
            BTreeMap::from([
                (18097, root_route("172.17.0.3:80")),
                (18098, root_route("172.17.0.2:80")),
            ])
        );
    }

    #[test]
    fn published_loopback_needs_the_proxys_own_socket() {
        // Something named docker-proxy claims kubelet's 127.0.0.1:10248
        // (Docker-in-Docker's proxy, or any process in a container) but
        // does not hold its socket: kubelet stays private.
        let kubelet = [held("127.0.0.1", 10248, 7)];
        let impostor = proxies(&[(held("127.0.0.1", 10248, 99), "172.17.0.9:80")]);
        assert!(published_loopback(&BTreeSet::new(), &kubelet, &impostor).is_empty());
        // A proxy for 127.0.0.1:8080 says nothing about [::1]:8080 or
        // 127.0.0.2:8080, which another VM process may hold.
        let proxies = proxies(&[(held("127.0.0.1", 8080, 1), "172.17.0.2:80")]);
        let listeners = [held("::1", 8080, 1), held("127.0.0.2", 8080, 1)];
        assert!(published_loopback(&BTreeSet::new(), &listeners, &proxies).is_empty());
    }

    #[test]
    fn published_loopback_prefers_ipv4_and_yields_to_wildcard_ports() {
        let listeners = [
            held("::1", 80, 1),
            held("127.0.0.2", 80, 2),
            held("127.0.0.1", 80, 3),
        ];
        let proxies = proxies(&[
            (listeners[0], "172.17.0.2:80"),
            (listeners[1], "172.17.0.3:80"),
            (listeners[2], "172.17.0.4:80"),
        ]);
        assert_eq!(
            published_loopback(&BTreeSet::new(), &listeners, &proxies),
            BTreeMap::from([(80, root_route("172.17.0.4:80"))])
        );
        // The port is also published on every address: gvproxy has it.
        assert!(published_loopback(&BTreeSet::from([80]), &listeners, &proxies).is_empty());
    }

    #[test]
    fn published_loopback_ports_win_over_container_ports() {
        // A container that listens on 8080 itself had the auto-forward;
        // `-p 127.0.0.1:8080:80` for another container takes the port, and
        // gives it back when it stops.
        let a = ns(1, "172.17.0.2", &[l("0.0.0.0", 8080)]);
        let none = BTreeSet::new();
        let before = plan(
            &none,
            &BTreeSet::new(),
            &BTreeMap::new(),
            &[],
            std::slice::from_ref(&a),
            &BTreeMap::new(),
        );
        assert_eq!(before[&8080].ns, 1);
        let lo = BTreeMap::from([(8080, root_route("172.17.0.3:80"))]);
        let during = plan(
            &none,
            &BTreeSet::new(),
            &lo,
            &[],
            std::slice::from_ref(&a),
            &before,
        );
        assert_eq!(during, lo);
        assert_eq!(diff(&before, &during), (vec![], vec![]));
        let after = plan(
            &none,
            &BTreeSet::new(),
            &BTreeMap::new(),
            &[],
            &[a],
            &during,
        );
        assert_eq!(after[&8080].ns, 1);
        assert_eq!(after[&8080].target, sa("127.0.0.1:8080"));
    }

    #[test]
    fn published_loopback_routes_go_with_their_proxy() {
        // The container stops: docker-proxy exits and the route goes, even
        // if the planner's previous routes still hold it.
        let lo = BTreeMap::from([(18098, root_route("172.17.0.2:80"))]);
        let none = BTreeSet::new();
        let during = plan(&none, &BTreeSet::new(), &lo, &[], &[], &BTreeMap::new());
        assert_eq!(during, lo);
        let after = plan(&none, &BTreeSet::new(), &BTreeMap::new(), &[], &[], &during);
        assert!(after.is_empty());
        assert_eq!(diff(&during, &after), (vec![18098], vec![]));
    }

    #[test]
    fn published_loopback_rejects_zero_inode_zero_port_and_local_targets() {
        let valid = held("127.0.0.1", 18098, 1);
        let zero_inode = held("127.0.0.1", 18099, 0);
        let zero_port = held("127.0.0.1", 0, 2);
        let bad_targets = [
            (held("127.0.0.1", 18100, 3), "127.0.0.1:6444"),
            (held("127.0.0.1", 18101, 4), "[::1]:10248"),
            (held("127.0.0.1", 18102, 5), "[::ffff:127.0.0.1]:6444"),
            (held("127.0.0.1", 18103, 6), "0.0.0.0:80"),
            (held("127.0.0.1", 18104, 7), "[::]:80"),
            (held("127.0.0.1", 18105, 8), "[::ffff:0.0.0.0]:80"),
            (held("127.0.0.1", 18106, 9), "172.17.0.2:0"),
        ];
        let mut listeners = vec![valid, zero_inode, zero_port];
        listeners.extend(bad_targets.iter().map(|(l, _)| *l));
        let mut proxy_list: Vec<(Listener, &str)> = vec![
            (valid, "172.17.0.2:80"),
            (zero_inode, "172.17.0.2:80"),
            (zero_port, "172.17.0.2:80"),
        ];
        proxy_list.extend_from_slice(&bad_targets);
        let held_map = proxies(&proxy_list);
        assert_eq!(
            published_loopback(&BTreeSet::new(), &listeners, &held_map),
            BTreeMap::from([(18098, root_route("172.17.0.2:80"))])
        );
    }

    #[test]
    fn parses_socket_links() {
        assert_eq!(socket_inode(b"socket:[252635]"), Some(252635));
        assert_eq!(socket_inode(b"socket:[0]"), None);
        assert_eq!(socket_inode(b"socket:[]"), None);
        assert_eq!(socket_inode(b"socket:[99999999999]"), None);
        assert_eq!(socket_inode(b"pipe:[252635]"), None);
        assert_eq!(socket_inode(b"/dev/null"), None);
    }

    #[test]
    fn parses_docker_proxy_host_addresses() {
        let cmd = cmdline(&[
            "/usr/bin/docker-proxy",
            "-proto",
            "tcp",
            "-host-ip",
            "127.0.0.1",
            "-host-port",
            "18098",
            "-container-ip",
            "172.17.0.2",
            "-container-port",
            "80",
            "-use-listen-fd",
        ]);
        assert_eq!(
            docker_proxy_host(&cmd),
            Some(("tcp".into(), "127.0.0.1".parse().unwrap(), 18098))
        );
        let v6 = cmdline(&["docker-proxy", "-host-ip", "::1", "-host-port", "443"]);
        assert_eq!(
            docker_proxy_host(&v6),
            Some(("tcp".into(), "::1".parse().unwrap(), 443))
        );
        assert_eq!(
            docker_proxy_host(&cmdline(&["docker-proxy", "-host-port", "1"])),
            None
        );
        assert_eq!(
            docker_proxy_host(&cmdline(&[
                "docker-proxy",
                "-host-ip",
                "127.0.0.1",
                "-host-port",
                "0"
            ])),
            None
        );
    }

    fn cmdline(args: &[&str]) -> Vec<u8> {
        args.iter().flat_map(|a| a.bytes().chain([0])).collect()
    }

    #[test]
    fn parses_docker_proxy_command_lines() {
        let cmd = cmdline(&[
            "/usr/bin/docker-proxy",
            "-proto",
            "tcp",
            "-host-ip",
            "0.0.0.0",
            "-host-port",
            "8080",
            "-container-ip",
            "172.17.0.2",
            "-container-port",
            "80",
            "-use-listen-fd",
        ]);
        assert_eq!(
            docker_proxy_target(&cmd),
            Some(("tcp".into(), "172.17.0.2".parse().unwrap(), 80))
        );
        let v6 = cmdline(&[
            "docker-proxy",
            "-proto",
            "udp",
            "-container-ip",
            "fd00::2",
            "-container-port",
            "53",
        ]);
        assert_eq!(
            docker_proxy_target(&v6),
            Some(("udp".into(), "fd00::2".parse().unwrap(), 53))
        );
        assert_eq!(
            docker_proxy_target(&cmdline(&["docker-proxy", "-proto", "tcp"])),
            None
        );
        let bad_ip = cmdline(&["docker-proxy", "-container-ip", "x", "-container-port", "1"]);
        assert_eq!(docker_proxy_target(&bad_ip), None);
    }

    fn nlmsg(kind: u16, seq: u32, body: &[u8]) -> Vec<u8> {
        let mut m = Vec::new();
        m.extend_from_slice(&((NLMSG_HDR + body.len()) as u32).to_ne_bytes());
        m.extend_from_slice(&kind.to_ne_bytes());
        m.extend_from_slice(&[0; 2]);
        m.extend_from_slice(&seq.to_ne_bytes());
        m.extend_from_slice(&[0; 4]);
        m.extend_from_slice(body);
        while m.len() % 4 != 0 {
            m.push(0);
        }
        m
    }

    fn diag_msg(family: u8, addr: &[u8], port: u16) -> Vec<u8> {
        let mut b = vec![0u8; MSG_LEN];
        b[0] = family;
        b[1] = TCP_LISTEN as u8;
        b[4..6].copy_from_slice(&port.to_be_bytes());
        b[8..8 + addr.len()].copy_from_slice(addr);
        b[68..72].copy_from_slice(&u32::from(port).to_ne_bytes());
        b
    }

    #[test]
    fn builds_dump_request() {
        let r = diag_request(AF_INET6, IPPROTO_TCP, 1 << TCP_LISTEN, 7);
        assert_eq!(u32::from_ne_bytes(r[0..4].try_into().unwrap()), 72);
        assert_eq!(u16::from_ne_bytes(r[4..6].try_into().unwrap()), 20);
        assert_eq!(u16::from_ne_bytes(r[6..8].try_into().unwrap()), 0x301);
        assert_eq!(u32::from_ne_bytes(r[8..12].try_into().unwrap()), 7);
        assert_eq!((r[16], r[17]), (AF_INET6, IPPROTO_TCP));
        assert_eq!(u32::from_ne_bytes(r[20..24].try_into().unwrap()), 1 << 10);
        assert!(r[24..].iter().all(|b| *b == 0));
    }

    #[test]
    fn parses_diag_dumps() {
        let mut buf = nlmsg(
            SOCK_DIAG_BY_FAMILY,
            7,
            &diag_msg(AF_INET, &[0, 0, 0, 0], 8000),
        );
        buf.extend(nlmsg(
            SOCK_DIAG_BY_FAMILY,
            7,
            &diag_msg(AF_INET, &[172, 17, 0, 2], 443),
        ));
        let mut out = Vec::new();
        assert_eq!(parse_diag(&buf, 7, &mut out), DiagEnd::More);
        let mut v6 = [0u8; 16];
        v6[15] = 1;
        let mut buf = nlmsg(SOCK_DIAG_BY_FAMILY, 7, &diag_msg(AF_INET6, &v6, 9000));
        buf.extend(nlmsg(NLMSG_DONE, 7, &[0; 4]));
        assert_eq!(parse_diag(&buf, 7, &mut out), DiagEnd::Done);
        let with_inode = |addr, port| Listener {
            inode: u32::from(port),
            ..l(addr, port)
        };
        assert_eq!(
            out,
            [
                with_inode("0.0.0.0", 8000),
                with_inode("172.17.0.2", 443),
                with_inode("::1", 9000)
            ]
        );
    }

    #[test]
    fn diag_errors_and_garbage() {
        let mut out = Vec::new();
        let err = nlmsg(NLMSG_ERROR, 1, &(-2i32).to_ne_bytes());
        assert_eq!(parse_diag(&err, 1, &mut out), DiagEnd::Error(2));
        assert_eq!(parse_diag(&[0; 7], 1, &mut out), DiagEnd::More);
        let mut bad = nlmsg(SOCK_DIAG_BY_FAMILY, 1, &diag_msg(AF_INET, &[0; 4], 1));
        bad[0..4].copy_from_slice(&1000u32.to_ne_bytes());
        assert!(matches!(parse_diag(&bad, 1, &mut out), DiagEnd::Error(_)));
        // Too short to be an inet_diag_msg, and port 0: skipped.
        let mut buf = nlmsg(SOCK_DIAG_BY_FAMILY, 1, &[0; 8]);
        buf.extend(nlmsg(
            SOCK_DIAG_BY_FAMILY,
            1,
            &diag_msg(AF_INET, &[0; 4], 0),
        ));
        assert_eq!(parse_diag(&buf, 1, &mut out), DiagEnd::More);
        assert!(out.is_empty());
    }

    #[test]
    fn parse_diag_ignores_stale_sequence_numbers() {
        let mut buf = nlmsg(
            SOCK_DIAG_BY_FAMILY,
            41,
            &diag_msg(AF_INET, &[0, 0, 0, 0], 1111),
        );
        buf.extend(nlmsg(NLMSG_DONE, 41, &[0; 4]));
        buf.extend(nlmsg(NLMSG_ERROR, 41, &(-5i32).to_ne_bytes()));
        buf.extend(nlmsg(
            SOCK_DIAG_BY_FAMILY,
            42,
            &diag_msg(AF_INET, &[0, 0, 0, 0], 2222),
        ));
        buf.extend(nlmsg(NLMSG_DONE, 42, &[0; 4]));
        let mut out = Vec::new();
        assert_eq!(parse_diag(&buf, 42, &mut out), DiagEnd::Done);
        assert_eq!(
            out,
            [Listener {
                inode: 2222,
                ..l("0.0.0.0", 2222)
            }]
        );
    }

    #[test]
    fn plan_filters_internal_k8s_ports_from_containers_and_loopback() {
        let a = ns(
            1,
            "172.17.0.2",
            &[l("0.0.0.0", 6443), l("0.0.0.0", 10250), l("0.0.0.0", 8080)],
        );
        let lo = BTreeMap::from([
            (6444, root_route("172.17.0.3:6444")),
            (18098, root_route("172.17.0.3:80")),
        ]);
        let internal = [6443, 6444, 10250, 10256, 10257, 10259];
        let planned = plan(
            &BTreeSet::new(),
            &BTreeSet::new(),
            &lo,
            &internal,
            &[a],
            &BTreeMap::new(),
        );
        assert_eq!(planned.keys().copied().collect::<Vec<_>>(), [8080, 18098]);
    }

    #[test]
    fn parse_diag_checked_detects_nlm_f_dump_intr() {
        let mut msg = nlmsg(
            SOCK_DIAG_BY_FAMILY,
            9,
            &diag_msg(AF_INET, &[127, 0, 0, 1], 8080),
        );
        msg[6..8].copy_from_slice(&NLM_F_DUMP_INTR.to_ne_bytes());
        msg.extend(nlmsg(NLMSG_DONE, 9, &[0; 4]));
        let mut out = Vec::new();
        let mut interrupted = false;
        assert_eq!(
            parse_diag_checked(&msg, 9, &mut out, &mut interrupted),
            DiagEnd::Done
        );
        assert!(interrupted);

        let mut done_intr = nlmsg(NLMSG_DONE, 10, &[0; 4]);
        done_intr[6..8].copy_from_slice(&NLM_F_DUMP_INTR.to_ne_bytes());
        let mut out2 = Vec::new();
        let mut interrupted2 = false;
        assert_eq!(
            parse_diag_checked(&done_intr, 10, &mut out2, &mut interrupted2),
            DiagEnd::Done
        );
        assert!(interrupted2);
    }

    #[test]
    fn parse_diag_checked_handles_nlmsg_error_i32_min_and_positive_without_panic() {
        let mut out = Vec::new();
        let mut interrupted = false;
        let min_err = nlmsg(NLMSG_ERROR, 1, &i32::MIN.to_ne_bytes());
        assert_eq!(
            parse_diag_checked(&min_err, 1, &mut out, &mut interrupted),
            DiagEnd::Error(EPROTO)
        );
        let pos_err = nlmsg(NLMSG_ERROR, 1, &42i32.to_ne_bytes());
        assert_eq!(
            parse_diag_checked(&pos_err, 1, &mut out, &mut interrupted),
            DiagEnd::Error(EPROTO)
        );
    }

    fn nlattr(kind: u16, payload: &[u8]) -> Vec<u8> {
        let mut a = Vec::with_capacity(((4 + payload.len()) + 3) & !3);
        a.extend_from_slice(&((4 + payload.len()) as u16).to_ne_bytes());
        a.extend_from_slice(&kind.to_ne_bytes());
        a.extend_from_slice(payload);
        while a.len() % 4 != 0 {
            a.push(0);
        }
        a
    }

    #[test]
    fn normalizes_v4_mapped_ipv6_addresses() {
        assert_eq!(
            normalize_ip("::ffff:0.0.0.0".parse().unwrap()),
            "0.0.0.0".parse::<IpAddr>().unwrap()
        );
        assert_eq!(
            normalize_ip("::ffff:127.0.0.1".parse().unwrap()),
            "127.0.0.1".parse::<IpAddr>().unwrap()
        );
        assert_eq!(
            normalize_ip("::ffff:172.17.0.2".parse().unwrap()),
            "172.17.0.2".parse::<IpAddr>().unwrap()
        );
        assert_eq!(
            normalize_ip("::1".parse().unwrap()),
            "::1".parse::<IpAddr>().unwrap()
        );
    }

    #[test]
    fn parse_diag_extracts_inet_diag_skv6only_and_normalizes_v4_mapped() {
        let mut v6_only_body = diag_msg(AF_INET6, &[0u8; 16], 8080);
        v6_only_body.extend(nlattr(1, &[0; 16])); // unrelated padding attr
        v6_only_body.extend(nlattr(INET_DIAG_SKV6ONLY, &[1]));

        let mut dual_body = diag_msg(AF_INET6, &[0u8; 16], 8081);
        dual_body.extend(nlattr(INET_DIAG_SKV6ONLY, &[0]));

        let mapped_bytes: [u8; 16] = "::ffff:127.0.0.1".parse::<Ipv6Addr>().unwrap().octets();
        let mut mapped_body = diag_msg(AF_INET6, &mapped_bytes, 8082);
        mapped_body.extend(nlattr(INET_DIAG_SKV6ONLY, &[0]));

        // Truncated/corrupt nlattr must never panic and must default to false.
        let mut bad_attr_body = diag_msg(AF_INET6, &[0u8; 16], 8083);
        bad_attr_body.extend_from_slice(&[2, 0, 11, 0, 1, 0, 0, 0]); // len < 4

        let mut buf = nlmsg(SOCK_DIAG_BY_FAMILY, 11, &v6_only_body);
        buf.extend(nlmsg(SOCK_DIAG_BY_FAMILY, 11, &dual_body));
        buf.extend(nlmsg(SOCK_DIAG_BY_FAMILY, 11, &mapped_body));
        buf.extend(nlmsg(SOCK_DIAG_BY_FAMILY, 11, &bad_attr_body));
        buf.extend(nlmsg(NLMSG_DONE, 11, &[0; 4]));

        let mut out = Vec::new();
        assert_eq!(parse_diag(&buf, 11, &mut out), DiagEnd::Done);
        assert_eq!(
            out,
            [
                Listener {
                    addr: "::".parse().unwrap(),
                    port: 8080,
                    inode: 8080,
                    v6only: true,
                },
                Listener {
                    addr: "::".parse().unwrap(),
                    port: 8081,
                    inode: 8081,
                    v6only: false,
                },
                Listener {
                    addr: "127.0.0.1".parse().unwrap(),
                    port: 8082,
                    inode: 8082,
                    v6only: false,
                },
                Listener {
                    addr: "::".parse().unwrap(),
                    port: 8083,
                    inode: 8083,
                    v6only: false,
                },
            ]
        );
    }
}
