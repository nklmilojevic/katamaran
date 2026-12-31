use super::*;
use objc2_core_graphics::{CGWindowListCopyWindowInfo, CGWindowListOption};
use objc2_foundation::{NSDictionary, NSNumber, NSRunLoop, NSRunLoopCommonModes};
use std::{process::exit, ptr::NonNull, sync::Mutex};

static FAKE: Mutex<Option<Value>> = Mutex::new(None);

pub fn option(key: &str) -> Option<String> {
    let mut args = std::env::args_os();
    args.find(|a| a == key)?;
    args.next()?.into_string().ok()
}

pub(crate) fn fake_rpc(method: &str) -> Option<anyhow::Result<Value>> {
    let fake = FAKE.lock().unwrap_or_else(|e| e.into_inner());
    let value = fake.as_ref()?;
    Some(match method {
        "status" => Ok(value.clone()),
        "machine.list" => Ok(json!([])),
        _ => Err(anyhow::anyhow!("Unavailable in snapshot mode")),
    })
}

fn status(phase: &str, socket: &str) -> Value {
    let state = match phase {
        "none" => return Value::Null,
        "up" | "waiting" => "running",
        "starting" | "stopping" => phase,
        _ => "stopped",
    };
    let config = json!({"cpus":4,"memory_mib":8192,"mount":false,"launch_at_login":false});
    json!({"state":state,"since_ms":0,"uptime_s":(state=="running").then_some(3600),
        "daemon":{"pid":1,"home":"/fake"},"versions":{"katamaran":"0.0.0","protocol":1},
        "config":config,"vm":(state!="stopped").then_some(&config),
        "docker":{"state":if phase=="up"{"ready"}else{"starting"},"socket":socket},
        "mount":{"enabled":false,"mounted":false},"ports":[]})
}

fn fake(d: &Delegate, phase: &str) {
    let value = status(
        phase,
        &option("--fake-docker").unwrap_or_else(|| "/nonexistent".into()),
    );
    *FAKE.lock().unwrap_or_else(|e| e.into_inner()) = Some(value.clone());
    let s = d.ivars();
    s.status_request.take();
    s.status.replace(value);
    d.invalidate();
    d.update_menu();
    d.refresh_status(None);
}

fn timer(d: &Delegate, mut tick: impl FnMut(&Delegate) -> bool + 'static) {
    let weak = objc2::rc::Weak::new(d);
    let task = RefCell::new(move |timer: NonNull<NSTimer>| {
        if !weak.load().is_some_and(|d| tick(&d)) {
            unsafe { timer.as_ref().invalidate() }
        }
    });
    let block = block2::RcBlock::new(move |timer: NonNull<NSTimer>| {
        if let Ok(mut task) = task.try_borrow_mut() {
            task(timer)
        }
    });
    let t = unsafe { NSTimer::timerWithTimeInterval_repeats_block(0.05, true, &block) };
    t.setTolerance(0.01);
    unsafe { NSRunLoop::mainRunLoop().addTimer_forMode(&t, NSRunLoopCommonModes) }
}

pub(super) fn smoke(d: &Delegate) {
    let start = Instant::now();
    timer(d, move |d| {
        let s = d.ivars();
        if start.elapsed() > Duration::from_secs(25) {
            exit(1)
        }
        if !s.status.borrow()["daemon"]["pid"].is_number() {
            return true;
        }
        let ui = &s.ui;
        let ready = s.status.borrow()["docker"]["state"] == "ready";
        let mut ok = ui.status.button(d.mtm()).and_then(|b| b.image()).is_some()
            && ui.status.menu(d.mtm()).is_some_and(|m| {
                !m.itemArray()
                    .iter()
                    .any(|i| i.title().to_string().to_lowercase().contains("container"))
            })
            && ["sailboat", "sailboat.fill"].iter().all(|name| {
                NSImage::imageWithSystemSymbolName_accessibilityDescription(&ns(name), None)
                    .is_some()
            });
        for (name, symbol) in SIDEBAR {
            if symbol.is_empty() {
                continue;
            }
            section(d, name);
            ui.split.splitView().layoutSubtreeIfNeeded();
            if ready || name == "Logs" {
                ok &= d.section() == name.to_ascii_lowercase()
                    && unsafe { ui.list.superview() }.is_some()
                    && unsafe { ui.middle.superview() }.is_some();
            }
        }
        println!(
            "katamaran-app: connected to daemon pid {}, UI smoke {}",
            s.status.borrow()["daemon"]["pid"],
            ok
        );
        exit(if ok { 0 } else { 2 })
    })
}

fn section(d: &Delegate, name: &str) {
    if let Some(i) = SIDEBAR
        .iter()
        .position(|(n, symbol)| !symbol.is_empty() && n.eq_ignore_ascii_case(name))
    {
        d.ivars()
            .ui
            .sidebar
            .selectRowIndexes_byExtendingSelection(&NSIndexSet::indexSetWithIndex(i), false);
        d.selection_changed();
    }
}

fn menu_id() -> Option<isize> {
    let list = CGWindowListCopyWindowInfo(CGWindowListOption::OptionOnScreenOnly, 0)?;
    type Dict = NSDictionary<NSString, objc2::runtime::AnyObject>;
    let windows = unsafe { &*std::ptr::from_ref(&*list).cast::<NSArray<Dict>>() };
    windows.iter().find_map(|w| {
        let number = |key: &str| {
            Some(
                w.objectForKey(&ns(key))?
                    .downcast_ref::<NSNumber>()?
                    .integerValue(),
            )
        };
        (number("kCGWindowOwnerPID") == Some(std::process::id() as isize)
            && number("kCGWindowLayer")? > 0)
            .then(|| number("kCGWindowNumber"))
            .flatten()
    })
}

fn capture(id: isize, path: String) -> Receiver<bool> {
    background(move || {
        std::path::absolute(path).is_ok_and(|out| {
            std::process::Command::new("/usr/sbin/screencapture")
                .args(["-x", "-o", &format!("-l{id}")])
                .arg(&out)
                .status()
                .is_ok_and(|s| s.success())
                && out.is_file()
        })
    })
}

fn step(d: &Delegate, step: &str) {
    let (verb, arg) = step.split_once(':').unwrap_or((step, ""));
    let s = d.ivars();
    let ui = &s.ui;
    match verb {
        "section" => section(d, arg),
        "docker" => fake(d, arg),
        "sidebar" => unsafe { ui.split.toggleSidebar(None) },
        "select" => {
            let i = s
                .filtered
                .borrow()
                .iter()
                .position(|i| i.row(&s.rows.borrow()).is_some_and(|r| r.title == arg));
            if let Some(i) = i {
                ui.list
                    .selectRowIndexes_byExtendingSelection(&NSIndexSet::indexSetWithIndex(i), false)
            }
        }
        "size" => {
            if let Some((w, h)) = arg.split_once('x')
                && let (Ok(w), Ok(h)) = (w.parse::<u16>(), h.parse::<u16>())
            {
                ui.window.setContentSize(NSSize::new(
                    w.clamp(1, 8192).into(),
                    h.clamp(1, 8192).into(),
                ))
            }
        }
        "list" => {
            if let Ok(width) = arg.parse::<u16>() {
                let split = ui.split.splitView();
                let left = split.arrangedSubviews().objectAtIndex(1).frame().origin.x;
                split.setPosition_ofDividerAtIndex(left + f64::from(width), 1);
            }
        }
        _ => exit(2),
    }
}

pub(super) fn run(d: &Delegate) {
    let Some(kind) = option("--snapshot") else {
        return;
    };
    let Some(path) = std::env::args_os()
        .skip_while(|a| a != "--snapshot")
        .nth(2)
        .and_then(|s| s.into_string().ok())
    else {
        exit(2)
    };
    let ui = &d.ivars().ui;
    if let Some(name) = match option("--appearance").as_deref() {
        Some("light") => Some(unsafe { NSAppearanceNameAqua }),
        Some("dark") => Some(unsafe { NSAppearanceNameDarkAqua }),
        _ => None,
    } {
        NSApplication::sharedApplication(d.mtm())
            .setAppearance(NSAppearance::appearanceNamed(name).as_deref())
    }
    ui.window.setContentSize(NSSize::new(1180., 740.));
    ui.window.center();
    let steps = option("--steps").unwrap_or_default();
    let mut steps = steps
        .split(',')
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect::<std::collections::VecDeque<_>>();
    let scripted = !steps.is_empty();
    if scripted {
        fake(d, "stopped")
    } else if option("--fake-docker").is_some() {
        fake(d, "up")
    }
    let requested = option("--section");
    section(
        d,
        if kind == "logs" {
            "logs"
        } else {
            requested.as_deref().unwrap_or("containers")
        },
    );
    let id = match kind.as_str() {
        "settings" => {
            d.settings();
            d.ivars()
                .settings
                .borrow()
                .as_ref()
                .map(|s| s.window.windowNumber())
        }
        "menu" => None,
        "main" | "logs" => Some(ui.window.windowNumber()),
        _ => exit(2),
    };
    let delay = option("--delay")
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|n| n.is_finite())
        .unwrap_or(2.5)
        .clamp(0.1, 30.);
    let start = Instant::now();
    let deadline = start + Duration::from_secs_f64(25. + 1.2 * steps.len() as f64 + delay);
    let mut next = start + Duration::from_secs_f64(if scripted { 0.5 } else { delay });
    let mut pending: Option<Receiver<bool>> = None;
    let mut done = false;
    timer(d, move |d| {
        if Instant::now() > deadline {
            exit(1)
        }
        if let Some(rx) = &pending {
            match rx.try_recv() {
                Ok(true) if done => exit(0),
                Ok(true) => pending = None,
                Err(mpsc::TryRecvError::Empty) => return true,
                _ => exit(3),
            }
        }
        if Instant::now() < next {
            return true;
        }
        if let Some(action) = steps.pop_front() {
            let wait = if let Some(file) = action.strip_prefix("shot:") {
                pending = Some(capture(d.ivars().ui.window.windowNumber(), file.into()));
                0.1
            } else {
                step(d, &action);
                1.2
            };
            next = Instant::now()
                + Duration::from_secs_f64(wait + if steps.is_empty() { 1. } else { 0. });
        } else if let Some(id) = id.or_else(menu_id) {
            pending = Some(capture(id, path.clone()));
            done = true;
        } else if start.elapsed() > Duration::from_secs(6) {
            exit(3)
        }
        true
    });
    if kind == "menu"
        && let Some(b) = ui.status.button(d.mtm())
    {
        unsafe { b.performClick(None) }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn scripted_docker_transitions() {
        assert!(super::status("none", "").is_null());
        let waiting = super::status("waiting", "/fake");
        assert_eq!(waiting["state"], "running");
        assert_eq!(waiting["docker"]["state"], "starting");
        let up = super::status("up", "/fake");
        assert_eq!(up["docker"]["socket"], "/fake");
        assert_eq!(up["docker"]["state"], "ready");
    }
}
