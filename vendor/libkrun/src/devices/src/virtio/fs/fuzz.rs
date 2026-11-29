use std::sync::Arc;
use std::sync::atomic::AtomicI32;

use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};

use super::descriptor_utils::{Reader, Writer};
use super::direct;
use super::null_fs::NullFs;
use super::server::Server;
use super::sync_policy::SyncPolicy;

const FS_MEM_SIZE: usize = 0x2_0000;
const OUT_OFFSET: u64 = 0x1_0000;
const MAX_INPUT: usize = 0x1_0000;

/// Fuzz target entry point for virtio-fs `Server::handle_message` decoding.
/// Exercises arbitrary FUSE headers, opcode bodies, and split descriptor chains
/// against an in-memory `NullFs` with zero host filesystem side effects.
pub fn fuzz_virtio_fs_server(data: &[u8]) {
    let Ok(mem) = GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0), FS_MEM_SIZE)]) else {
        return;
    };
    let in_len = data.len().min(MAX_INPUT);
    if mem.write_slice(&data[..in_len], GuestAddress(0)).is_err() {
        return;
    }

    let server = Server::with_policy(NullFs, Arc::new(SyncPolicy::default()));
    let exit_code = AtomicI32::new(0);
    let exit_code = Arc::new(exit_code);
    #[cfg(target_os = "macos")]
    let map_sender = None;

    // 1. Single contiguous readable buffer + single writable reply buffer.
    if in_len > 0 {
        if let (Ok(r), Ok(w)) = (
            Reader::from_guest_buffers(&mem, [(GuestAddress(0), in_len as u32)]),
            Writer::from_guest_buffers(&mem, [(GuestAddress(OUT_OFFSET), MAX_INPUT as u32)]),
        ) {
            let _ = server.handle_message(
                r,
                w,
                true,
                &None,
                &exit_code,
                #[cfg(target_os = "macos")]
                &map_sender,
            );
        }
    }

    // 2. Split header/body readable buffers to exercise cross-descriptor reads.
    if in_len >= 48 {
        let split = 40u32;
        let rest = (in_len as u32).saturating_sub(split);
        if rest > 0 {
            if let (Ok(r), Ok(w)) = (
                Reader::from_guest_buffers(
                    &mem,
                    [
                        (GuestAddress(0), split),
                        (GuestAddress(u64::from(split)), rest),
                    ],
                ),
                Writer::from_guest_buffers(&mem, [(GuestAddress(OUT_OFFSET), MAX_INPUT as u32)]),
            ) {
                let _ = server.handle_message(
                    r,
                    w,
                    false,
                    &None,
                    &exit_code,
                    #[cfg(target_os = "macos")]
                    &map_sender,
                );
            }
        }
    }
}

/// Fuzz target entry point for `KAT_FS_DIRECT` table validation (`direct::parse`,
/// `direct::buffers`) and downstream `Server::handle_message` execution.
pub fn fuzz_kat_fs_direct(data: &[u8]) {
    const LOW_SIZE: usize = 0x1_0000;
    const HIGH_GPA: u64 = 0x20_0000;
    const HIGH_SIZE: usize = 0x2000;
    let Ok(mem) = GuestMemoryMmap::<()>::from_ranges(&[
        (GuestAddress(0), LOW_SIZE),
        (GuestAddress(HIGH_GPA), HIGH_SIZE),
    ]) else {
        return;
    };

    let len = data.len().min(LOW_SIZE / 2);
    if mem.write_slice(&data[..len], GuestAddress(0)).is_err() {
        return;
    }

    // Exercise table parser directly with exact slice length as `x2`, plus off-by-one/huge bounds.
    let segs = match direct::parse(&mem, 0, len as u64) {
        Ok(s) => s,
        Err(_) => {
            // Also probe OOB and overflow table lengths directly.
            let _ = direct::parse(&mem, 0, u64::MAX);
            let _ = direct::parse(&mem, HIGH_GPA, len as u64);
            return;
        }
    };

    if let Ok((r, w)) = direct::buffers(&mem, &segs) {
        let server = Server::with_policy(NullFs, Arc::new(SyncPolicy::default()));
        let exit_code = Arc::new(AtomicI32::new(0));
        #[cfg(target_os = "macos")]
        let map_sender = None;
        let _ = server.handle_message(
            r,
            w,
            true,
            &None,
            &exit_code,
            #[cfg(target_os = "macos")]
            &map_sender,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::virtio::fs::fuse::{GetattrIn, InHeader, Opcode};
    use std::mem::size_of;
    use vm_memory::ByteValued;

    #[test]
    fn fuzz_smoke_virtio_fs_server_handles_edge_inputs() {
        let mut getattr_pkt = Vec::new();
        let hdr = InHeader {
            len: (size_of::<InHeader>() + size_of::<GetattrIn>()) as u32,
            opcode: Opcode::Getattr as u32,
            unique: 1,
            nodeid: 1,
            uid: 0,
            gid: 0,
            pid: 1,
            padding: 0,
        };
        getattr_pkt.extend_from_slice(hdr.as_slice());
        getattr_pkt.extend_from_slice(
            GetattrIn {
                flags: 0,
                dummy: 0,
                fh: 0,
            }
            .as_slice(),
        );

        let mut oversized = getattr_pkt.clone();
        oversized[..4].copy_from_slice(&u32::MAX.to_le_bytes());

        let mut bad_opcode = getattr_pkt.clone();
        bad_opcode[4..8].copy_from_slice(&999_999u32.to_le_bytes());

        let mut lookup_bad_name = Vec::new();
        let lhdr = InHeader {
            len: (size_of::<InHeader>() + 12) as u32,
            opcode: Opcode::Lookup as u32,
            unique: 2,
            nodeid: 1,
            uid: 0,
            gid: 0,
            pid: 1,
            padding: 0,
        };
        lookup_bad_name.extend_from_slice(lhdr.as_slice());
        lookup_bad_name.extend_from_slice(b"../escape\0ab");

        for case in [
            &[][..],
            &[0xff; 4],
            &[0x00; 40],
            &getattr_pkt,
            &oversized,
            &bad_opcode,
            &lookup_bad_name,
        ] {
            fuzz_virtio_fs_server(case);
        }
    }

    #[test]
    fn fuzz_smoke_kat_fs_direct_handles_malformed_and_valid_tables() {
        let mut valid_table = Vec::new();
        // version=1, nsegs=2, nin=1, reserved=0
        valid_table.extend_from_slice(&1u16.to_le_bytes());
        valid_table.extend_from_slice(&2u16.to_le_bytes());
        valid_table.extend_from_slice(&1u16.to_le_bytes());
        valid_table.extend_from_slice(&0u16.to_le_bytes());
        // seg 0: addr=0x400, len=40 (Getattr header)
        valid_table.extend_from_slice(&0x400u64.to_le_bytes());
        valid_table.extend_from_slice(&40u32.to_le_bytes());
        valid_table.extend_from_slice(&0u32.to_le_bytes());
        // seg 1 (out): addr=0x800, len=256
        valid_table.extend_from_slice(&0x800u64.to_le_bytes());
        valid_table.extend_from_slice(&256u32.to_le_bytes());
        valid_table.extend_from_slice(&0u32.to_le_bytes());
        valid_table.resize(0x400, 0);
        // Write valid Getattr InHeader at 0x400
        let ghdr = InHeader {
            len: 40,
            opcode: Opcode::Getattr as u32,
            unique: 3,
            nodeid: 1,
            uid: 0,
            gid: 0,
            pid: 1,
            padding: 0,
        };
        valid_table.extend_from_slice(ghdr.as_slice());

        // Cross-hole segment crossing LOW_SIZE..HIGH_GPA
        let mut hole_table = Vec::new();
        hole_table.extend_from_slice(&1u16.to_le_bytes());
        hole_table.extend_from_slice(&2u16.to_le_bytes());
        hole_table.extend_from_slice(&1u16.to_le_bytes());
        hole_table.extend_from_slice(&0u16.to_le_bytes());
        hole_table.extend_from_slice(&0xfff0u64.to_le_bytes());
        hole_table.extend_from_slice(&32u32.to_le_bytes());
        hole_table.extend_from_slice(&0u32.to_le_bytes());
        hole_table.extend_from_slice(&0x20_0000u64.to_le_bytes());
        hole_table.extend_from_slice(&64u32.to_le_bytes());
        hole_table.extend_from_slice(&0u32.to_le_bytes());

        for case in [
            &[][..],
            &[0xff; 8],
            &[0x01, 0x00, 0x02, 0x00, 0x01, 0x00, 0x00, 0x00],
            &valid_table,
            &hole_table,
        ] {
            fuzz_kat_fs_direct(case);
        }
    }

    fn replay_corpus(subdir: &str, f: fn(&[u8])) {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../..")
            .join("fuzz/corpus")
            .join(subdir);
        if dir.is_dir() {
            let mut n = 0usize;
            for entry in std::fs::read_dir(&dir).unwrap() {
                let p = entry.unwrap().path();
                if p.is_file() {
                    let bytes = std::fs::read(p).unwrap();
                    f(&bytes);
                    n += 1;
                }
            }
            assert!(n > 0, "empty fuzz corpus in {dir:?}");
        }
    }

    #[test]
    fn fuzz_smoke_virtio_fs_server_corpus() {
        replay_corpus("fuzz_virtio_fs_server", fuzz_virtio_fs_server);
    }

    #[test]
    fn fuzz_smoke_kat_fs_direct_corpus() {
        replay_corpus("fuzz_kat_fs_direct", fuzz_kat_fs_direct);
    }
}
