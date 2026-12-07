use std::net::Ipv4Addr;

const SUBNET: &str = "192.168.127.0/24";
const GATEWAY: Ipv4Addr = Ipv4Addr::new(192, 168, 127, 1);
const GUEST: Ipv4Addr = Ipv4Addr::new(192, 168, 127, 2);
// EXTERNAL: gvproxy NATs this address to the Mac's 127.0.0.1 (its default NAT table).
const HOST: Ipv4Addr = Ipv4Addr::new(192, 168, 127, 254);
// EXTERNAL: The MAC gvproxy's default DHCP lease is bound to.
const GUEST_MAC: [u8; 6] = [0x5a, 0x94, 0xef, 0xe4, 0x0c, 0xee];
// EXTERNAL: Largest MTU whose frame fits a macOS unixgram datagram as libkrun sizes
// it (65562 bytes minus the virtio-net header); gvproxy reads 128 KiB.
pub const DEFAULT_MTU: u16 = 65520;
const SUN_PATH_MAX: usize = 104;

mod api;
mod forwarder;
mod gvproxy;
mod loopback;
#[cfg(test)]
mod tests;

pub use api::{AddressesApi, GvproxyApi};
#[cfg(test)]
pub use api::{ForwardApi, ForwardError};
#[cfg(test)]
pub use forwarder::Forwards;
pub use forwarder::{Event, Forwarder, PortChange, addrs_label, spawn_forwarder};
pub use gvproxy::Gvproxy;
pub(crate) use loopback::BindError;
#[cfg(test)]
pub(crate) use loopback::try_test_low_port;
pub use loopback::{LoopbackTcpListener, is_loopback_interface_addr};
