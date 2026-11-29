use std::path::PathBuf;

use kat_nfs::fuzz::fuzz_rpc_xdr;

#[test]
fn nfs_fuzz_smoke_edge_cases_never_panic() {
    // 1. Oversized RPC record fragment length (> MAX_RECORD)
    let oversized = ((kat_nfs::rpc::MAX_RECORD as u32 + 16) | (1 << 31)).to_be_bytes();

    // 2. Empty non-final fragment loop (> MAX_EMPTY_FRAGMENTS)
    let empty_frags = vec![0u8; 4 * 32];

    // 3. Valid RPC header calling MOUNT NULL and MOUNT EXPORT
    let mut mount_export = Vec::new();
    for word in [
        0x1234_5678u32, // xid
        0,              // CALL
        2,              // RPC v2
        100_005,        // PROG_MOUNT
        3,              // MOUNT v3
        5,              // EXPORT
        0,              // AUTH_NONE flavor
        0,              // auth body len 0
        0,              // verf flavor
        0,              // verf body len 0
    ] {
        mount_export.extend_from_slice(&word.to_be_bytes());
    }

    // Framed variant (LAST_FRAGMENT | len)
    let mut framed = ((mount_export.len() as u32) | (1 << 31))
        .to_be_bytes()
        .to_vec();
    framed.extend_from_slice(&mount_export);

    // 4. NFSv3 LOOKUP with bad AUTH_SYS uid list count > 16
    let mut bad_auth_sys = Vec::new();
    for word in [
        1u32, 0, 2, 100_003, 3, 3, // header up to flavor
        1, 20, // AUTH_SYS len=20
        0, 0, 0, 0,  // stamp, machlen=0, uid, gid
        99, // gids count > 16
    ] {
        bad_auth_sys.extend_from_slice(&word.to_be_bytes());
    }
    assert_eq!(
        kat_nfs::rpc::parse_call(&bad_auth_sys).err(),
        Some(kat_nfs::rpc::Reject::BadCred(1))
    );

    for case in [
        &[][..],
        &[0xff; 8],
        &oversized,
        &empty_frags,
        &mount_export,
        &framed,
        &bad_auth_sys,
    ] {
        fuzz_rpc_xdr(case);
    }
}

#[test]
fn nfs_fuzz_corpus_smoke() {
    let corpus_dir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fuzz/corpus/fuzz_kat_nfs_rpc_xdr");
    assert!(corpus_dir.is_dir(), "missing corpus dir: {corpus_dir:?}");
    let mut count = 0usize;
    for entry in std::fs::read_dir(&corpus_dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let bytes = std::fs::read(&path).unwrap();
            fuzz_rpc_xdr(&bytes);
            count += 1;
        }
    }
    assert!(count > 0, "empty nfs fuzz corpus");
}
