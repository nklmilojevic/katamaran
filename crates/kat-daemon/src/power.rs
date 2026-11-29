//! macOS sleep and wake notifications (IOKit `IORegisterForSystemPower`),
//! which work from a process without a GUI or an NSApplication.
//!
//! The notifications arrive on a CFRunLoop on a thread of their own. Sleep
//! waits for the handler: the system goes to sleep only after
//! `IOAllowPowerChange`, which is called once the handler returns, so the
//! handler can pause the VM first. Constants and signatures are from the SDK
//! headers `IOKit/IOMessage.h` and `IOKit/pwr_mgt/IOPMLib.h`.

use std::ffi::c_void;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;

use anyhow::bail;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PowerEvent {
    /// The Mac is about to sleep.
    WillSleep,
    /// The Mac woke and is running again.
    Woke,
}

// iokit_common_msg(x) = sys_iokit (0x38 << 26) | sub_iokit_common (0) | x
const IOKIT_COMMON: u32 = 0x38 << 26;
const CAN_SYSTEM_SLEEP: u32 = IOKIT_COMMON | 0x270;
const SYSTEM_WILL_SLEEP: u32 = IOKIT_COMMON | 0x280;
const SYSTEM_HAS_POWERED_ON: u32 = IOKIT_COMMON | 0x300;

/// What a power message means for the VM, and whether IOKit waits for an
/// acknowledgement.
fn classify(message: u32) -> (Option<PowerEvent>, bool) {
    match message {
        // Idle sleep may still be vetoed; nothing to do yet.
        CAN_SYSTEM_SLEEP => (None, true),
        SYSTEM_WILL_SLEEP => (Some(PowerEvent::WillSleep), true),
        SYSTEM_HAS_POWERED_ON => (Some(PowerEvent::Woke), false),
        _ => (None, false),
    }
}

type IoConnect = u32;
type IoObject = u32;
type Callback = extern "C" fn(*mut c_void, IoObject, u32, *mut c_void);

#[repr(C)]
struct CFRunLoopSourceContext {
    version: isize,
    info: *mut c_void,
    retain: *const c_void,
    release: *const c_void,
    copy_description: *const c_void,
    equal: *const c_void,
    hash: *const c_void,
    schedule: *const c_void,
    cancel: *const c_void,
    perform: Option<extern "C" fn(*mut c_void)>,
}

#[link(name = "IOKit", kind = "framework")]
unsafe extern "C" {
    fn IORegisterForSystemPower(
        refcon: *mut c_void,
        port: *mut *mut c_void,
        callback: Callback,
        notifier: *mut IoObject,
    ) -> IoConnect;
    fn IODeregisterForSystemPower(notifier: *mut IoObject) -> i32;
    fn IOServiceClose(connect: IoConnect) -> i32;
    fn IOAllowPowerChange(kernel_port: IoConnect, notification_id: isize) -> i32;
    fn IONotificationPortGetRunLoopSource(port: *mut c_void) -> *mut c_void;
    fn IONotificationPortDestroy(port: *mut c_void);
}

#[link(name = "CoreFoundation", kind = "framework")]
unsafe extern "C" {
    fn CFRunLoopGetCurrent() -> *mut c_void;
    fn CFRunLoopAddSource(rl: *mut c_void, source: *mut c_void, mode: *const c_void);
    fn CFRunLoopRemoveSource(rl: *mut c_void, source: *mut c_void, mode: *const c_void);
    fn CFRunLoopRun();
    fn CFRunLoopStop(rl: *mut c_void);
    fn CFRunLoopWakeUp(rl: *mut c_void);
    fn CFRunLoopSourceCreate(
        allocator: *const c_void,
        order: isize,
        context: *mut CFRunLoopSourceContext,
    ) -> *mut c_void;
    fn CFRunLoopSourceSignal(source: *mut c_void);
    fn CFRetain(cf: *const c_void) -> *const c_void;
    fn CFRelease(cf: *const c_void);
    static kCFRunLoopDefaultMode: *const c_void;
}

struct Context {
    root_port: IoConnect,
    handler: Box<dyn Fn(PowerEvent) + Send>,
}

fn handle_message<F: FnOnce(IoConnect, isize)>(
    ctx: &Context,
    message: u32,
    arg: *mut c_void,
    allow_power_change: F,
) {
    let (event, ack) = classify(message);
    if let Some(event) = event {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            (ctx.handler)(event);
        }));
    }
    if ack && ctx.root_port != 0 {
        allow_power_change(ctx.root_port, arg as isize);
    }
}

extern "C" fn on_message(refcon: *mut c_void, _service: IoObject, message: u32, arg: *mut c_void) {
    if refcon.is_null() {
        return;
    }
    // SAFETY: `refcon` is the `Context` boxed on the power thread and freed
    // only after `IODeregisterForSystemPower` completes and the run loop stops.
    let ctx = unsafe { &*(refcon as *const Context) };
    handle_message(ctx, message, arg, |port, id| {
        // SAFETY: the notification id is the message argument, as documented.
        unsafe { IOAllowPowerChange(port, id) };
    });
}

extern "C" fn wakeup_perform(_info: *mut c_void) {
    let _ = std::panic::catch_unwind(|| {
        // SAFETY: called on the power thread's CFRunLoop while it is running.
        let rl = unsafe { CFRunLoopGetCurrent() };
        if !rl.is_null() {
            unsafe { CFRunLoopStop(rl) };
        }
    });
}

struct WatchHooks {
    wake: Box<dyn Fn() + Send>,
    release: Box<dyn FnOnce() + Send>,
}

/// RAII handle for an active IOKit power notification listener. Dropping it
/// stops the run loop, joins the `"power"` thread, and releases all IOKit and
/// CoreFoundation registrations.
pub struct Watcher {
    stop: Arc<AtomicBool>,
    hooks: Option<WatchHooks>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Drop for Watcher {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(hooks) = self.hooks.take() {
            (hooks.wake)();
            if let Some(thread) = self.thread.take() {
                let _ = thread.join();
            }
            (hooks.release)();
        } else if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[derive(Clone, Copy)]
struct CfPtr(*mut c_void);

// SAFETY: `CFRunLoopRef` and `CFRunLoopSourceRef` support thread-safe signaling
// (`CFRunLoopSourceSignal`, `CFRunLoopWakeUp`, `CFRunLoopStop`) and refcounting
// (`CFRetain`, `CFRelease`).
unsafe impl Send for CfPtr {}

trait PowerBackend: Send {
    fn register_power(
        &self,
        ctx: *mut Context,
        port: &mut *mut c_void,
        notifier: &mut IoObject,
    ) -> IoConnect;
    fn deregister_power(&self, notifier: &mut IoObject);
    fn close_service(&self, root: IoConnect);
    fn notification_run_loop_source(&self, port: *mut c_void) -> *mut c_void;
    fn destroy_notification_port(&self, port: *mut c_void);
    fn current_run_loop(&self) -> *mut c_void;
    fn create_wakeup_source(&self) -> *mut c_void;
    fn add_source(&self, rl: *mut c_void, source: *mut c_void);
    fn remove_source(&self, rl: *mut c_void, source: *mut c_void);
    fn release(&self, cf: *const c_void);
    fn run_loop(&self);
    fn make_hooks(&self, rl: *mut c_void, wakeup: *mut c_void) -> WatchHooks;
}

struct RealPowerBackend;

impl PowerBackend for RealPowerBackend {
    fn register_power(
        &self,
        ctx: *mut Context,
        port: &mut *mut c_void,
        notifier: &mut IoObject,
    ) -> IoConnect {
        // SAFETY: `ctx` outlives `IODeregisterForSystemPower` and out-pointers are valid.
        unsafe { IORegisterForSystemPower(ctx.cast(), port, on_message, notifier) }
    }

    fn deregister_power(&self, notifier: &mut IoObject) {
        if *notifier != 0 {
            unsafe { IODeregisterForSystemPower(notifier) };
            *notifier = 0;
        }
    }

    fn close_service(&self, root: IoConnect) {
        if root != 0 {
            unsafe { IOServiceClose(root) };
        }
    }

    fn notification_run_loop_source(&self, port: *mut c_void) -> *mut c_void {
        unsafe { IONotificationPortGetRunLoopSource(port) }
    }

    fn destroy_notification_port(&self, port: *mut c_void) {
        if !port.is_null() {
            unsafe { IONotificationPortDestroy(port) };
        }
    }

    fn current_run_loop(&self) -> *mut c_void {
        unsafe { CFRunLoopGetCurrent() }
    }

    fn create_wakeup_source(&self) -> *mut c_void {
        let mut ctx = CFRunLoopSourceContext {
            version: 0,
            info: std::ptr::null_mut(),
            retain: std::ptr::null(),
            release: std::ptr::null(),
            copy_description: std::ptr::null(),
            equal: std::ptr::null(),
            hash: std::ptr::null(),
            schedule: std::ptr::null(),
            cancel: std::ptr::null(),
            perform: Some(wakeup_perform),
        };
        unsafe { CFRunLoopSourceCreate(std::ptr::null(), 0, &mut ctx) }
    }

    fn add_source(&self, rl: *mut c_void, source: *mut c_void) {
        unsafe { CFRunLoopAddSource(rl, source, kCFRunLoopDefaultMode) };
    }

    fn remove_source(&self, rl: *mut c_void, source: *mut c_void) {
        unsafe { CFRunLoopRemoveSource(rl, source, kCFRunLoopDefaultMode) };
    }

    fn release(&self, cf: *const c_void) {
        if !cf.is_null() {
            unsafe { CFRelease(cf) };
        }
    }

    fn run_loop(&self) {
        unsafe { CFRunLoopRun() };
    }

    fn make_hooks(&self, rl: *mut c_void, wakeup: *mut c_void) -> WatchHooks {
        unsafe {
            CFRetain(rl.cast());
            CFRetain(wakeup.cast());
        }
        let rl_wake = CfPtr(rl);
        let wakeup_wake = CfPtr(wakeup);
        let rl_rel = CfPtr(rl);
        let wakeup_rel = CfPtr(wakeup);
        WatchHooks {
            wake: Box::new(move || {
                let rl = rl_wake;
                let wakeup = wakeup_wake;
                unsafe {
                    CFRunLoopSourceSignal(wakeup.0);
                    CFRunLoopWakeUp(rl.0);
                    CFRunLoopStop(rl.0);
                }
            }),
            release: Box::new(move || {
                let rl = rl_rel;
                let wakeup = wakeup_rel;
                unsafe {
                    CFRelease(wakeup.0.cast());
                    CFRelease(rl.0.cast());
                }
            }),
        }
    }
}

/// Call `handler` on every sleep and wake, from a dedicated thread, until the
/// returned [`Watcher`] is dropped. Sleep proceeds when the handler returns.
pub fn watch(handler: impl Fn(PowerEvent) + Send + 'static) -> anyhow::Result<Watcher> {
    watch_with(RealPowerBackend, handler)
}

fn watch_with<B: PowerBackend + 'static>(
    backend: B,
    handler: impl Fn(PowerEvent) + Send + 'static,
) -> anyhow::Result<Watcher> {
    let (tx, rx) = mpsc::channel::<Result<WatchHooks, &'static str>>();
    let stop = Arc::new(AtomicBool::new(false));
    let thread_stop = stop.clone();
    let handler: Box<dyn Fn(PowerEvent) + Send> = Box::new(handler);
    let thread = thread::Builder::new().name("power".into()).spawn(move || {
        let ctx = Box::into_raw(Box::new(Context {
            root_port: 0,
            handler,
        }));
        let mut port = std::ptr::null_mut();
        let mut notifier = 0;
        let root = backend.register_power(ctx, &mut port, &mut notifier);
        if root == 0 {
            if !port.is_null() {
                backend.destroy_notification_port(port);
            }
            // SAFETY: registration failed, so IOKit holds no reference to `ctx`.
            unsafe { drop(Box::from_raw(ctx)) };
            let _ = tx.send(Err("IORegisterForSystemPower failed"));
            return;
        }
        // SAFETY: `ctx` is uniquely owned by this thread until deregistration.
        unsafe { (*ctx).root_port = root };

        let mut fail = |msg: &'static str, wakeup: *mut c_void| {
            if !wakeup.is_null() {
                backend.release(wakeup.cast());
            }
            backend.deregister_power(&mut notifier);
            backend.close_service(root);
            if !port.is_null() {
                backend.destroy_notification_port(port);
            }
            // SAFETY: `deregister_power` has completed and the run loop never started.
            unsafe { drop(Box::from_raw(ctx)) };
            let _ = tx.send(Err(msg));
        };

        if port.is_null() {
            fail(
                "IORegisterForSystemPower returned a null notification port",
                std::ptr::null_mut(),
            );
            return;
        }
        let io_source = backend.notification_run_loop_source(port);
        if io_source.is_null() {
            fail(
                "IONotificationPortGetRunLoopSource returned null",
                std::ptr::null_mut(),
            );
            return;
        }
        let rl = backend.current_run_loop();
        if rl.is_null() {
            fail("CFRunLoopGetCurrent returned null", std::ptr::null_mut());
            return;
        }
        let wakeup = backend.create_wakeup_source();
        if wakeup.is_null() {
            fail("CFRunLoopSourceCreate returned null", std::ptr::null_mut());
            return;
        }

        backend.add_source(rl, io_source);
        backend.add_source(rl, wakeup);
        let hooks = backend.make_hooks(rl, wakeup);
        if tx.send(Ok(hooks)).is_ok() {
            while !thread_stop.load(Ordering::Acquire) {
                backend.run_loop();
            }
        }

        backend.remove_source(rl, wakeup);
        backend.remove_source(rl, io_source);
        backend.release(wakeup.cast());
        backend.deregister_power(&mut notifier);
        backend.close_service(root);
        backend.destroy_notification_port(port);
        // SAFETY: run loop exited and `IODeregisterForSystemPower` completed, so
        // no callback can access `ctx`.
        unsafe { drop(Box::from_raw(ctx)) };
    })?;

    match rx.recv() {
        Ok(Ok(hooks)) => Ok(Watcher {
            stop,
            hooks: Some(hooks),
            thread: Some(thread),
        }),
        Ok(Err(msg)) => {
            let _ = thread.join();
            bail!("{msg}");
        }
        Err(_) => {
            let _ = thread.join();
            bail!("power notification thread exited unexpectedly");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    #[test]
    fn message_values_match_iokit() {
        assert_eq!(CAN_SYSTEM_SLEEP, 0xE000_0270);
        assert_eq!(SYSTEM_WILL_SLEEP, 0xE000_0280);
        assert_eq!(SYSTEM_HAS_POWERED_ON, 0xE000_0300);
    }

    #[test]
    fn sleep_needs_an_ack_and_wake_does_not() {
        assert_eq!(classify(CAN_SYSTEM_SLEEP), (None, true));
        assert_eq!(
            classify(SYSTEM_WILL_SLEEP),
            (Some(PowerEvent::WillSleep), true)
        );
        assert_eq!(
            classify(SYSTEM_HAS_POWERED_ON),
            (Some(PowerEvent::Woke), false)
        );
        // kIOMessageSystemWillPowerOn: too early, devices are still off.
        assert_eq!(classify(IOKIT_COMMON | 0x320), (None, false));
    }

    #[test]
    fn registers_for_notifications() {
        let _watcher = watch(|_| {}).unwrap();
    }

    struct DropCounter(Arc<AtomicBool>);
    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    #[derive(Default)]
    struct FakeState {
        root: IoConnect,
        port_null: bool,
        io_source_null: bool,
        run_loop_null: bool,
        wakeup_null: bool,
        ops: Vec<&'static str>,
        stopped: Arc<(Mutex<bool>, std::sync::Condvar)>,
    }

    struct FakeBackend {
        state: Arc<Mutex<FakeState>>,
    }

    impl PowerBackend for FakeBackend {
        fn register_power(
            &self,
            _ctx: *mut Context,
            port: &mut *mut c_void,
            notifier: &mut IoObject,
        ) -> IoConnect {
            let mut st = self.state.lock().unwrap();
            st.ops.push("register");
            if !st.port_null {
                *port = 0x1000usize as *mut c_void;
            }
            if st.root != 0 {
                *notifier = 77;
            }
            st.root
        }

        fn deregister_power(&self, notifier: &mut IoObject) {
            let mut st = self.state.lock().unwrap();
            if *notifier != 0 {
                st.ops.push("deregister");
                *notifier = 0;
            }
        }

        fn close_service(&self, root: IoConnect) {
            if root != 0 {
                self.state.lock().unwrap().ops.push("close_service");
            }
        }

        fn notification_run_loop_source(&self, _port: *mut c_void) -> *mut c_void {
            let mut st = self.state.lock().unwrap();
            st.ops.push("get_io_source");
            if st.io_source_null {
                std::ptr::null_mut()
            } else {
                0x2000usize as *mut c_void
            }
        }

        fn destroy_notification_port(&self, port: *mut c_void) {
            if !port.is_null() {
                self.state.lock().unwrap().ops.push("destroy_port");
            }
        }

        fn current_run_loop(&self) -> *mut c_void {
            let mut st = self.state.lock().unwrap();
            st.ops.push("get_run_loop");
            if st.run_loop_null {
                std::ptr::null_mut()
            } else {
                0x3000usize as *mut c_void
            }
        }

        fn create_wakeup_source(&self) -> *mut c_void {
            let mut st = self.state.lock().unwrap();
            st.ops.push("create_wakeup");
            if st.wakeup_null {
                std::ptr::null_mut()
            } else {
                0x4000usize as *mut c_void
            }
        }

        fn add_source(&self, _rl: *mut c_void, _source: *mut c_void) {
            self.state.lock().unwrap().ops.push("add_source");
        }

        fn remove_source(&self, _rl: *mut c_void, _source: *mut c_void) {
            self.state.lock().unwrap().ops.push("remove_source");
        }

        fn release(&self, _cf: *const c_void) {
            self.state.lock().unwrap().ops.push("release");
        }

        fn run_loop(&self) {
            let stopped = self.state.lock().unwrap().stopped.clone();
            let (lock, cvar) = &*stopped;
            let mut g = lock.lock().unwrap();
            while !*g {
                g = cvar.wait(g).unwrap();
            }
        }

        fn make_hooks(&self, _rl: *mut c_void, _wakeup: *mut c_void) -> WatchHooks {
            let state_wake = self.state.clone();
            let state_rel = self.state.clone();
            WatchHooks {
                wake: Box::new(move || {
                    let stopped = {
                        let mut st = state_wake.lock().unwrap();
                        st.ops.push("wake");
                        st.stopped.clone()
                    };
                    let (lock, cvar) = &*stopped;
                    *lock.lock().unwrap() = true;
                    cvar.notify_all();
                }),
                release: Box::new(move || {
                    state_rel.lock().unwrap().ops.push("release_hooks");
                }),
            }
        }
    }

    #[test]
    fn register_failure_frees_context() {
        for port_null in [true, false] {
            let dropped = Arc::new(AtomicBool::new(false));
            let guard = DropCounter(dropped.clone());
            let state = Arc::new(Mutex::new(FakeState {
                root: 0,
                port_null,
                ..Default::default()
            }));
            let err = watch_with(
                FakeBackend {
                    state: state.clone(),
                },
                move |_| {
                    let _keep = &guard;
                },
            )
            .err()
            .expect("watch_with must fail when root == 0");
            assert!(err.to_string().contains("IORegisterForSystemPower"));
            assert!(
                dropped.load(Ordering::Acquire),
                "Context leaked on root == 0"
            );
            let ops = &state.lock().unwrap().ops;
            if port_null {
                assert_eq!(ops, &["register"]);
            } else {
                assert_eq!(ops, &["register", "destroy_port"]);
            }
        }
    }

    #[test]
    fn null_port_source_runloop_and_wakeup_clean_up_and_free_context() {
        let cases = [
            ("null port", true, false, false, false),
            ("null source", false, true, false, false),
            ("null run loop", false, false, true, false),
            ("null wakeup", false, false, false, true),
        ];
        for (name, port_null, io_source_null, run_loop_null, wakeup_null) in cases {
            let dropped = Arc::new(AtomicBool::new(false));
            let guard = DropCounter(dropped.clone());
            let state = Arc::new(Mutex::new(FakeState {
                root: 11,
                port_null,
                io_source_null,
                run_loop_null,
                wakeup_null,
                ..Default::default()
            }));
            let res = watch_with(
                FakeBackend {
                    state: state.clone(),
                },
                move |_| {
                    let _keep = &guard;
                },
            );
            assert!(res.is_err(), "{name} should fail");
            assert!(dropped.load(Ordering::Acquire), "{name} leaked Context");
            let ops = &state.lock().unwrap().ops;
            assert!(ops.contains(&"deregister"), "{name}: {ops:?}");
            assert!(ops.contains(&"close_service"), "{name}: {ops:?}");
            if !port_null {
                assert!(ops.contains(&"destroy_port"), "{name}: {ops:?}");
            }
        }
    }

    #[test]
    fn on_message_catches_panic_and_still_allows_power_change() {
        // Null refcon is a safe no-op.
        on_message(
            std::ptr::null_mut(),
            0,
            SYSTEM_WILL_SLEEP,
            std::ptr::null_mut(),
        );

        let ctx = Context {
            root_port: 42,
            handler: Box::new(|event| {
                if event == PowerEvent::WillSleep {
                    panic!("simulated handler panic");
                }
            }),
        };

        let mut acks = Vec::new();
        handle_message(
            &ctx,
            SYSTEM_WILL_SLEEP,
            1001usize as *mut c_void,
            |p, id| {
                acks.push((p, id));
            },
        );
        handle_message(&ctx, CAN_SYSTEM_SLEEP, 1002usize as *mut c_void, |p, id| {
            acks.push((p, id));
        });
        handle_message(
            &ctx,
            SYSTEM_HAS_POWERED_ON,
            1003usize as *mut c_void,
            |p, id| {
                acks.push((p, id));
            },
        );
        assert_eq!(acks, vec![(42, 1001), (42, 1002)]);
    }

    #[test]
    fn drop_stops_run_loop_deregisters_and_frees_context() {
        let dropped = Arc::new(AtomicBool::new(false));
        let guard = DropCounter(dropped.clone());
        let state = Arc::new(Mutex::new(FakeState {
            root: 9,
            ..Default::default()
        }));
        let watcher = watch_with(
            FakeBackend {
                state: state.clone(),
            },
            move |_| {
                let _keep = &guard;
            },
        )
        .unwrap();
        assert!(!dropped.load(Ordering::Acquire));
        drop(watcher);
        assert!(
            dropped.load(Ordering::Acquire),
            "Watcher::drop leaked Context"
        );
        let ops = &state.lock().unwrap().ops;
        assert_eq!(
            ops,
            &[
                "register",
                "get_io_source",
                "get_run_loop",
                "create_wakeup",
                "add_source",
                "add_source",
                "wake",
                "remove_source",
                "remove_source",
                "release",
                "deregister",
                "close_service",
                "destroy_port",
                "release_hooks",
            ]
        );
    }
}
