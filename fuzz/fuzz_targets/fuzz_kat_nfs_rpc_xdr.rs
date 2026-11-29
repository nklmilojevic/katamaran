#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    kat_nfs::fuzz::fuzz_rpc_xdr(data);
});
