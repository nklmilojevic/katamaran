//! A minimal FSEvents (CoreServices) stream with file-level events, delivered
//! on a serial dispatch queue. The FFI follows kiri's `daemon/watch.rs`
//! (Apache-2.0).

use std::ffi::{CStr, OsString, c_char, c_void};
use std::os::unix::ffi::OsStringExt;
use std::path::PathBuf;

/// Event flags, as `FSEventStreamEventFlags`.
pub mod flag {
    pub const MUST_SCAN_SUB_DIRS: u32 = 0x1;
    pub const USER_DROPPED: u32 = 0x2;
    pub const KERNEL_DROPPED: u32 = 0x4;
    pub const EVENT_IDS_WRAPPED: u32 = 0x8;
    pub const HISTORY_DONE: u32 = 0x10;
    pub const ROOT_CHANGED: u32 = 0x20;
    pub const MOUNT: u32 = 0x40;
    pub const UNMOUNT: u32 = 0x80;
    pub const ITEM_CREATED: u32 = 0x100;
    pub const ITEM_REMOVED: u32 = 0x200;
    pub const ITEM_INODE_META_MOD: u32 = 0x400;
    pub const ITEM_RENAMED: u32 = 0x800;
    pub const ITEM_MODIFIED: u32 = 0x1000;
    pub const ITEM_IS_DIR: u32 = 0x2_0000;
    /// Changes under the path were coalesced or lost: look again.
    pub const RESCAN: u32 =
        MUST_SCAN_SUB_DIRS | USER_DROPPED | KERNEL_DROPPED | ROOT_CHANGED | MOUNT | UNMOUNT;
}

/// `kFSEventStreamEventIdSinceNow`.
const SINCE_NOW: u64 = u64::MAX;

/// One delivered event: path, flags.
pub type Event = (PathBuf, u32);

type FSEventStreamRef = *mut c_void;
type CFRef = *const c_void;

#[repr(C)]
struct FSEventStreamContext {
    version: isize,
    info: *mut c_void,
    retain: *const c_void,
    release: *const c_void,
    copy_description: *const c_void,
}

type Callback =
    extern "C" fn(FSEventStreamRef, *mut c_void, usize, *mut c_void, *const u32, *const u64);

#[link(name = "CoreServices", kind = "framework")]
unsafe extern "C" {
    fn FSEventStreamCreate(
        alloc: CFRef,
        cb: Callback,
        ctx: *const FSEventStreamContext,
        paths: CFRef,
        since: u64,
        latency: f64,
        flags: u32,
    ) -> FSEventStreamRef;
    fn FSEventStreamSetDispatchQueue(stream: FSEventStreamRef, queue: *mut c_void);
    fn FSEventStreamSetExclusionPaths(stream: FSEventStreamRef, paths: CFRef) -> u8;
    fn FSEventStreamStart(stream: FSEventStreamRef) -> u8;
    fn FSEventStreamFlushSync(stream: FSEventStreamRef);
    fn FSEventStreamStop(stream: FSEventStreamRef);
    fn FSEventStreamInvalidate(stream: FSEventStreamRef);
    fn FSEventStreamRelease(stream: FSEventStreamRef);
}

#[link(name = "CoreFoundation", kind = "framework")]
unsafe extern "C" {
    static kCFTypeArrayCallBacks: u8;
    fn CFStringCreateWithBytes(
        alloc: CFRef,
        bytes: *const u8,
        len: isize,
        encoding: u32,
        external: u8,
    ) -> CFRef;
    fn CFArrayCreate(
        alloc: CFRef,
        values: *const CFRef,
        count: isize,
        callbacks: *const u8,
    ) -> CFRef;
    fn CFRelease(cf: CFRef);
}

unsafe extern "C" {
    fn dispatch_queue_create(label: *const c_char, attr: *const c_void) -> *mut c_void;
    fn dispatch_sync_f(queue: *mut c_void, ctx: *mut c_void, work: extern "C" fn(*mut c_void));
}

const UTF8: u32 = 0x0800_0100;
const CREATE_NO_DEFER: u32 = 0x2;
const CREATE_FILE_EVENTS: u32 = 0x10;
/// FSEvents takes at most this many exclusion paths.
pub const MAX_EXCLUSIONS: usize = 8;

struct Info {
    sink: Box<dyn Fn(Vec<Event>) + Send + Sync>,
}

/// A running stream; dropping it delivers what it has seen and stops it,
/// after which no callback runs.
pub struct Stream {
    stream: FSEventStreamRef,
}

// SAFETY: started and torn down by its owner only; FSEvents' calls are
// thread-safe.
unsafe impl Send for Stream {}

extern "C" fn on_events(
    _: FSEventStreamRef,
    info: *mut c_void,
    n: usize,
    paths: *mut c_void,
    flags: *const u32,
    _ids: *const u64,
) {
    if n == 0 || info.is_null() || paths.is_null() || flags.is_null() {
        return;
    }
    // SAFETY: FSEvents passes `n` C strings and flags, and `info` is the
    // Info this stream was made with, freed only by `release_info`.
    let (info, paths, flags) = unsafe {
        (
            &*(info as *const Info),
            std::slice::from_raw_parts(paths as *const *const c_char, n),
            std::slice::from_raw_parts(flags, n),
        )
    };
    let mut events = Vec::with_capacity(n);
    for (&p, &f) in paths.iter().zip(flags) {
        if f & flag::HISTORY_DONE != 0 || p.is_null() {
            continue;
        }
        // SAFETY: a non-null NUL-terminated path from FSEvents.
        let bytes = unsafe { CStr::from_ptr(p) }.to_bytes().to_vec();
        events.push((PathBuf::from(OsString::from_vec(bytes)), f));
    }
    if !events.is_empty() {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            (info.sink)(events);
        }));
    }
}

extern "C" fn release_info(info: *const c_void) {
    if !info.is_null() {
        // SAFETY: the Box made in Stream::start, released once by FSEvents.
        drop(unsafe { Box::from_raw(info as *mut Info) });
    }
}

fn queue() -> *mut c_void {
    static QUEUE: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    // SAFETY: a serial queue made once and kept for the process's life.
    *QUEUE.get_or_init(|| unsafe {
        dispatch_queue_create(c"dev.katamaran.fsevents".as_ptr(), std::ptr::null())
    } as usize) as *mut c_void
}

fn cf_array(items: &[String]) -> CFRef {
    // SAFETY: CoreFoundation objects made here; the array retains the strings.
    unsafe {
        let strings: Vec<CFRef> = items
            .iter()
            .map(|d| {
                CFStringCreateWithBytes(std::ptr::null(), d.as_ptr(), d.len() as isize, UTF8, 0)
            })
            .filter(|s| !s.is_null())
            .collect();
        let array = CFArrayCreate(
            std::ptr::null(),
            strings.as_ptr(),
            strings.len() as isize,
            &raw const kCFTypeArrayCallBacks,
        );
        for s in &strings {
            CFRelease(*s);
        }
        array
    }
}

impl Stream {
    /// Watch `roots` (recursively) from now on, ignoring `exclusions`, and
    /// hand each batch to `sink` on FSEvents' queue.
    pub fn start(
        roots: &[String],
        exclusions: &[String],
        latency: f64,
        sink: impl Fn(Vec<Event>) + Send + Sync + 'static,
    ) -> std::io::Result<Stream> {
        if roots.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "FSEvents roots must not be empty",
            ));
        }
        let paths = cf_array(roots);
        if paths.is_null() {
            return Err(std::io::Error::other("CFArrayCreate failed"));
        }
        let info = Box::into_raw(Box::new(Info {
            sink: Box::new(sink),
        }));
        // SAFETY: FSEvents owns `info` from FSEventStreamCreate on and frees it
        // through `release_info`; before that it is still ours.
        unsafe {
            let ctx = FSEventStreamContext {
                version: 0,
                info: info.cast(),
                retain: std::ptr::null(),
                release: release_info as *const c_void,
                copy_description: std::ptr::null(),
            };
            let stream = FSEventStreamCreate(
                std::ptr::null(),
                on_events,
                &ctx,
                paths,
                SINCE_NOW,
                latency,
                CREATE_FILE_EVENTS | CREATE_NO_DEFER,
            );
            CFRelease(paths);
            if stream.is_null() {
                drop(Box::from_raw(info));
                return Err(std::io::Error::other("FSEventStreamCreate failed"));
            }
            if !exclusions.is_empty() {
                let ex = cf_array(&exclusions[..exclusions.len().min(MAX_EXCLUSIONS)]);
                if !ex.is_null() {
                    if FSEventStreamSetExclusionPaths(stream, ex) == 0 {
                        log::warn!("fsevents: FSEventStreamSetExclusionPaths failed");
                    }
                    CFRelease(ex);
                }
            }
            FSEventStreamSetDispatchQueue(stream, queue());
            if FSEventStreamStart(stream) == 0 {
                FSEventStreamInvalidate(stream);
                FSEventStreamRelease(stream);
                return Err(std::io::Error::other("FSEventStreamStart failed"));
            }
            Ok(Stream { stream })
        }
    }
}

extern "C" fn tear_down(stream: *mut c_void) {
    // SAFETY: a started stream, torn down once.
    unsafe {
        FSEventStreamStop(stream);
        FSEventStreamInvalidate(stream);
        FSEventStreamRelease(stream);
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        // Deliver what the stream has seen (its callbacks run on the queue
        // meanwhile), then stop it on its own serial queue, so no callback
        // runs while it stops. Never dropped from that queue.
        // SAFETY: the queue lives for the process; the stream is ours.
        unsafe {
            FSEventStreamFlushSync(self.stream);
            dispatch_sync_f(queue(), self.stream, tear_down);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use super::*;

    #[test]
    fn delivers_file_events_quickly() {
        let dir = std::env::temp_dir().join(format!("kat-fsevents-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let dir = std::fs::canonicalize(&dir).unwrap();
        let (tx, rx) = mpsc::channel();
        let tx = std::sync::Mutex::new(tx);
        let stream = Stream::start(&[dir.display().to_string()], &[], 0.01, move |events| {
            let _ = tx.lock().unwrap().send(events);
        })
        .unwrap();
        std::thread::sleep(Duration::from_millis(100));
        let file = dir.join("hello");
        let t = Instant::now();
        std::fs::write(&file, "x").unwrap();
        let want = file;
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut seen = None;
        while seen.is_none() && Instant::now() < deadline {
            if let Ok(batch) = rx.recv_timeout(Duration::from_millis(100)) {
                seen = batch.into_iter().find(|(p, _)| *p == want);
            }
        }
        let (_, flags) = seen.expect("no event for the new file");
        assert!(flags & flag::ITEM_CREATED != 0, "flags {flags:#x}");
        assert!(
            t.elapsed() < Duration::from_secs(1),
            "took {:?}",
            t.elapsed()
        );
        drop(stream);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn start_rejects_empty_roots_and_on_events_handles_nulls_and_panics() {
        assert!(Stream::start(&[], &[], 0.01, |_| {}).is_err());

        // Null pointers / zero count are ignored without crashing.
        on_events(
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
            std::ptr::null(),
            std::ptr::null(),
        );
        on_events(
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            1,
            std::ptr::null_mut(),
            std::ptr::null(),
            std::ptr::null(),
        );

        // Null path entries are skipped and panics in sink are caught.
        let info = Box::new(Info {
            sink: Box::new(|_| panic!("boom")),
        });
        let paths: [*const c_char; 2] = [std::ptr::null(), c"/tmp/ok".as_ptr()];
        let flags: [u32; 2] = [flag::ITEM_CREATED, flag::ITEM_CREATED];
        on_events(
            std::ptr::null_mut(),
            (&*info as *const Info).cast_mut().cast(),
            paths.len(),
            paths.as_ptr().cast_mut().cast(),
            flags.as_ptr(),
            std::ptr::null(),
        );
    }

    #[test]
    fn on_events_preserves_non_utf8_paths_and_flags_include_wrapped_mount_unmount() {
        use std::os::unix::ffi::OsStrExt;
        use std::sync::{Arc, Mutex};

        assert_eq!(flag::EVENT_IDS_WRAPPED, 0x8);
        assert_eq!(flag::MOUNT, 0x40);
        assert_eq!(flag::UNMOUNT, 0x80);
        assert_ne!(flag::RESCAN & flag::MOUNT, 0);
        assert_ne!(flag::RESCAN & flag::UNMOUNT, 0);

        let delivered: Arc<Mutex<Vec<Event>>> = Arc::new(Mutex::new(Vec::new()));
        let delivered_cb = Arc::clone(&delivered);
        let info = Box::new(Info {
            sink: Box::new(move |ev| {
                delivered_cb.lock().unwrap().extend(ev);
            }),
        });
        let raw_non_utf8 = b"/tmp/\xff\xfe/file\0";
        let paths: [*const c_char; 2] = [raw_non_utf8.as_ptr().cast(), c"/tmp/mnt".as_ptr()];
        let flags: [u32; 2] = [flag::ITEM_CREATED, flag::MOUNT];
        on_events(
            std::ptr::null_mut(),
            (&*info as *const Info).cast_mut().cast(),
            paths.len(),
            paths.as_ptr().cast_mut().cast(),
            flags.as_ptr(),
            std::ptr::null(),
        );

        let got = delivered.lock().unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].0.as_os_str().as_bytes(), b"/tmp/\xff\xfe/file");
        assert_eq!(got[0].1, flag::ITEM_CREATED);
        assert_eq!(got[1].0, PathBuf::from("/tmp/mnt"));
        assert_eq!(got[1].1, flag::MOUNT);
    }
}
