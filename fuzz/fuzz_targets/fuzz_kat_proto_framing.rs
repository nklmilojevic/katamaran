#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    kat_proto::fuzz::fuzz_proto_framing(data);
});
