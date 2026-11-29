//! Pure-Rust fuzzing entry points for ONC RPC record marking, XDR decoding,
//! and virtual MOUNT/NFSv3 request handling.

use std::io::Cursor;
use std::path::PathBuf;

use crate::layout::{Layout, NoContainers};
use crate::rpc;
use crate::server::Server;
use crate::xdr::Reader;

/// Fuzz ONC RPC record framing, XDR primitives, RPC call parsing, and
/// stateless MOUNT/NFSv3 decoding against an empty virtual export layout.
pub fn fuzz_rpc_xdr(data: &[u8]) {
    // 1. Multi-fragment record reader with fragment/size bounds.
    let mut cur = Cursor::new(data);
    let mut rec = Vec::new();
    while let Ok(Some(())) = rpc::read_record(&mut cur, &mut rec) {}

    // 2. XDR low-level decoding primitives.
    let mut r = Reader::new(data);
    let _ = r.u32();
    let _ = r.u64();
    let _ = r.bool();
    let _ = r.opaque(4096);
    let _ = r.fixed(16);

    // 3. Direct RPC + NFS/MOUNT dispatch against a read-only nonexistent export root.
    let _ = rpc::parse_call(data);
    let server = Server::new(Layout {
        volumes: PathBuf::from("/nonexistent"),
        containers: Box::new(NoContainers),
        machines: PathBuf::from("/nonexistent"),
    });
    let _ = server.handle(data);
    if !rec.is_empty() {
        let _ = server.handle(&rec);
    }
}
