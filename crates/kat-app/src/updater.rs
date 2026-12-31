use std::cell::{OnceCell, RefCell};

use objc2::rc::Retained;
use objc2::runtime::{AnyClass, AnyObject};
use objc2::{MainThreadMarker, MainThreadOnly, define_class, msg_send};
use objc2_app_kit::NSApplication;
use objc2_foundation::{NSBundle, NSObject, NSObjectProtocol, NSString, ns_string};

struct Controller {
    controller: Retained<AnyObject>,
    updater: Retained<AnyObject>,
    _delegate: Retained<UpdateDelegate>,
}

thread_local! {
    static CONTROLLER: OnceCell<Controller> = const { OnceCell::new() };
    static PENDING: RefCell<Option<String>> = const { RefCell::new(None) };
}

fn activate(mtm: MainThreadMarker) {
    #[allow(deprecated)]
    NSApplication::sharedApplication(mtm).activateIgnoringOtherApps(true);
}

define_class!(
    #[unsafe(super = NSObject)]
    #[thread_kind = MainThreadOnly]
    #[name = "KatamaranUpdateDelegate"]
    struct UpdateDelegate;

    unsafe impl NSObjectProtocol for UpdateDelegate {}

    impl UpdateDelegate {
        #[unsafe(method(supportsGentleScheduledUpdateReminders))]
        fn supports_reminders(&self) -> bool {
            true
        }

        #[unsafe(method(standardUserDriverShouldHandleShowingScheduledUpdate:andInImmediateFocus:))]
        fn show_scheduled(&self, _item: &AnyObject, _focused: bool) -> bool {
            true
        }

        #[unsafe(method(standardUserDriverWillHandleShowingUpdate:forUpdate:state:))]
        fn show(&self, showing: bool, item: &AnyObject, state: &AnyObject) {
            let user_initiated: bool = unsafe { msg_send![state, userInitiated] };
            if !user_initiated {
                let version: Retained<NSString> = unsafe { msg_send![item, displayVersionString] };
                PENDING.set(Some(version.to_string()));
            }
            if showing {
                activate(self.mtm());
            }
        }

        #[unsafe(method(standardUserDriverWillShowModalAlert))]
        fn show_alert(&self) {
            activate(self.mtm());
        }

        #[unsafe(method(standardUserDriverDidReceiveUserAttentionForUpdate:))]
        fn attended(&self, _item: &AnyObject) {
            PENDING.set(None);
        }

        #[unsafe(method(standardUserDriverWillFinishUpdateSession))]
        fn finished(&self) {
            PENDING.set(None);
        }
    }
);

pub fn start(mtm: MainThreadMarker) {
    let bundle = NSBundle::mainBundle();
    if configured()
        || ![ns_string!("SUFeedURL"), ns_string!("SUPublicEDKey")]
            .iter()
            .all(|key| {
                bundle
                    .objectForInfoDictionaryKey(key)
                    .and_then(|v| v.downcast::<NSString>().ok())
                    .is_some_and(|s| !s.to_string().trim().is_empty())
            })
    {
        return;
    }
    let Some(dir) = bundle.privateFrameworksPath() else {
        return;
    };
    let path = dir.stringByAppendingPathComponent(ns_string!("Sparkle.framework"));
    let Some(framework) = NSBundle::bundleWithPath(&path) else {
        return;
    };
    // SAFETY: Only load Sparkle from the signed application's private frameworks directory.
    if let Err(error) = unsafe { framework.loadAndReturnError() } {
        eprintln!("Could not load Sparkle: {error}");
        return;
    }
    let Some(class) = AnyClass::get(c"SPUStandardUpdaterController") else {
        return;
    };
    // SAFETY: Sparkle's controller and delegate are retained together on the main thread.
    let instance = unsafe {
        let delegate: Retained<UpdateDelegate> = msg_send![UpdateDelegate::alloc(mtm), init];
        let controller: Retained<AnyObject> = msg_send![msg_send![class, alloc],
            initWithStartingUpdater: true,
            updaterDelegate: None::<&AnyObject>,
            userDriverDelegate: &*delegate
        ];
        let updater = msg_send![&controller, updater];
        Controller {
            controller,
            updater,
            _delegate: delegate,
        }
    };
    CONTROLLER.with(|c| {
        let _ = c.set(instance);
    });
}

pub fn configured() -> bool {
    CONTROLLER.with(|c| c.get().is_some())
}

pub fn can_check() -> bool {
    CONTROLLER.with(|c| {
        c.get()
            .is_some_and(|v| unsafe { msg_send![&v.updater, canCheckForUpdates] })
    })
}

pub fn automatic() -> bool {
    CONTROLLER.with(|c| {
        c.get()
            .is_some_and(|v| unsafe { msg_send![&v.updater, automaticallyChecksForUpdates] })
    })
}

pub fn set_automatic(enabled: bool) {
    CONTROLLER.with(|c| {
        if let Some(v) = c.get() {
            unsafe {
                let _: () = msg_send![&v.updater, setAutomaticallyChecksForUpdates: enabled];
            }
        }
    });
}

pub fn check() {
    if let Some(mtm) = MainThreadMarker::new().filter(|_| can_check()) {
        CONTROLLER.with(|c| {
            if let Some(v) = c.get() {
                activate(mtm);
                unsafe {
                    let _: () = msg_send![&v.controller, checkForUpdates: None::<&AnyObject>];
                }
            }
        });
    }
}

pub fn menu_title() -> String {
    PENDING.with_borrow(|pending| {
        match pending.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(version) => format!("Update Available ({version})…"),
            None => "Check for Updates…".to_owned(),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reminder_changes_the_menu_until_dismissed() {
        assert_eq!(menu_title(), "Check for Updates…");
        PENDING.set(Some(" 1.2.3 ".to_owned()));
        assert_eq!(menu_title(), "Update Available (1.2.3)…");
        PENDING.set(None);
        assert_eq!(menu_title(), "Check for Updates…");
    }
}
