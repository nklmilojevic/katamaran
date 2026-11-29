#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    krun_devices::virtio::fs::fuzz::fuzz_virtio_fs_server(data);
});
