use std::path::PathBuf;

use kat_nfs::fuzz::fuzz_rpc_xdr;

#[test]
fn nfs_fuzz_smoke_edge_cases_never_panic() {
    let oversized = ((kat_nfs::rpc::MAX_RECORD as u32 + 16) | (1 << 31)).to_be_bytes();

    let empty_frags = vec![0u8; 4 * 32];

    let mut mount_export = Vec::new();
    for word in [0x1234_5678u32, 0, 2, 100_005, 3, 5, 0, 0, 0, 0] {
        mount_export.extend_from_slice(&word.to_be_bytes());
    }

    let mut framed = ((mount_export.len() as u32) | (1 << 31))
        .to_be_bytes()
        .to_vec();
    framed.extend_from_slice(&mount_export);

    let mut ok_auth_sys = Vec::new();
    for word in [1u32, 0, 2, 100_003, 3, 3, 1, 20 + 16 * 4, 0, 0, 0, 0, 16] {
        ok_auth_sys.extend_from_slice(&word.to_be_bytes());
    }
    ok_auth_sys.extend_from_slice(&[0u8; 16 * 4]);
    for word in [0u32, 0] {
        ok_auth_sys.extend_from_slice(&word.to_be_bytes());
    }
    assert!(kat_nfs::rpc::parse_call(&ok_auth_sys).is_ok());

    let mut bad_auth_sys = Vec::new();
    for word in [1u32, 0, 2, 100_003, 3, 3, 1, 20 + 17 * 4, 0, 0, 0, 0, 17] {
        bad_auth_sys.extend_from_slice(&word.to_be_bytes());
    }
    bad_auth_sys.extend_from_slice(&[0u8; 17 * 4]);
    for word in [0u32, 0] {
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
