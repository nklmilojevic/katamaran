use std::sync::OnceLock;

use tokio::runtime::{Handle, Runtime};

/// Shared multi-threaded Tokio runtime for `kat-daemon` async network relays,
/// Kubernetes proxies/DNS, and control-socket loops.
pub(crate) fn handle() -> &'static Handle {
    static RT: OnceLock<Runtime> = OnceLock::new();
    static HANDLE: OnceLock<Handle> = OnceLock::new();
    HANDLE.get_or_init(|| {
        let rt = RT.get_or_init(|| {
            let workers = std::thread::available_parallelism().map_or(4, |n| n.get().clamp(2, 4));
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(workers)
                .thread_name("kat-tokio")
                .enable_all()
                .build()
                .expect("failed to build shared tokio runtime")
        });
        rt.handle().clone()
    })
}

/// Drive a future to completion from synchronous code, safely handling callers
/// already inside a multi-thread Tokio worker via `block_in_place`.
pub(crate) fn block_on<F: std::future::Future>(fut: F) -> F::Output {
    if let Ok(cur) = Handle::try_current() {
        tokio::task::block_in_place(|| cur.block_on(fut))
    } else {
        handle().block_on(fut)
    }
}
