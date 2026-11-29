use std::path::PathBuf;

use kat_proto::fuzz::fuzz_proto_framing;
use kat_proto::{GuestStats, Hello, Msg, PROTOCOL_VERSION, PortProto};

#[test]
fn proto_fuzz_smoke_edge_cases_never_panic() {
    let valid_frames = [
        Msg::Hello(Hello {
            protocol: PROTOCOL_VERSION,
            init_start_ns: 100,
            ready_ns: 200,
            mem_total_kib: 1024,
            kernel_release: "6.18.0".into(),
        }),
        Msg::PortAdd {
            proto: PortProto::Tcp,
            port: 8080,
        },
        Msg::Stats(GuestStats {
            mem_total_kib: 1024,
            mem_available_kib: 512,
            cpu_busy_ticks: 10,
            cpu_total_ticks: 100,
            cpus: 4,
        }),
        Msg::ServiceFailed {
            name: "test".into(),
            error: "boom".into(),
        },
    ];
    for msg in &valid_frames {
        let encoded = msg.encode().expect("encode valid frame");
        fuzz_proto_framing(&encoded);
        // Truncate at every offset to test partial-frame resilience.
        for cut in 0..encoded.len() {
            fuzz_proto_framing(&encoded[..cut]);
        }
    }

    // Oversized frame header (> MAX_FRAME), zero-len frame, max string length, bad UTF-8.
    let mut oversized = Vec::new();
    oversized.extend_from_slice(&((kat_proto::MAX_FRAME as u32) + 1).to_le_bytes());
    oversized.extend_from_slice(&[0u8; 32]);

    let mut bad_utf8 = Vec::new();
    bad_utf8.extend_from_slice(&10u32.to_le_bytes());
    bad_utf8.extend_from_slice(&6u16.to_le_bytes()); // ServiceReady/Failed kind
    bad_utf8.extend_from_slice(&4u32.to_le_bytes());
    bad_utf8.extend_from_slice(&[0xff, 0xfe, 0x80, 0x81]);
    let utf8_err = kat_proto::read_msg(&mut std::io::Cursor::new(&bad_utf8)).unwrap_err();
    assert_eq!(utf8_err.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(
        utf8_err
            .get_ref()
            .and_then(|r| r.downcast_ref::<kat_proto::ProtoError>()),
        Some(&kat_proto::ProtoError::InvalidUtf8)
    );

    for raw in [
        &[][..],
        &[0xff; 4],
        &0u32.to_le_bytes(),
        &1u32.to_le_bytes(),
        &oversized,
        &bad_utf8,
    ] {
        fuzz_proto_framing(raw);
    }
}

#[test]
fn proto_fuzz_corpus_smoke() {
    let corpus_dir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fuzz/corpus/fuzz_kat_proto_framing");
    assert!(corpus_dir.is_dir(), "missing corpus dir: {corpus_dir:?}");
    let mut count = 0usize;
    for entry in std::fs::read_dir(&corpus_dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let bytes = std::fs::read(&path).unwrap();
            fuzz_proto_framing(&bytes);
            count += 1;
        }
    }
    assert!(count > 0, "empty proto fuzz corpus");
}
