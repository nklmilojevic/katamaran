use super::*;
use objc2_foundation::{NSAppleEventManager, NSRunLoop, NSRunLoopCommonModes};

pub fn login_launch() -> bool {
    let Some(event) = NSAppleEventManager::sharedAppleEventManager().currentAppleEvent() else {
        return false;
    };
    let event_id: u32 = unsafe { msg_send![&*event, eventID] };
    if event_id != u32::from_be_bytes(*b"oapp") {
        return false;
    }
    let payload: Option<Retained<objc2_foundation::NSAppleEventDescriptor>> =
        unsafe { msg_send![&*event,paramDescriptorForKeyword:u32::from_be_bytes(*b"prdt")] };
    payload.is_some_and(|p| {
        let code: u32 = unsafe { msg_send![&*p, enumCodeValue] };
        code == u32::from_be_bytes(*b"lgit")
    })
}

fn take_upgrade(pending: &mut Option<String>, status: &Value) -> bool {
    let Some(version) = status["versions"]["katamaran"]
        .as_str()
        .filter(|v| !v.is_empty())
    else {
        return false;
    };
    pending.take().is_some_and(|app| version != app)
}

impl Delegate {
    pub(super) fn schedule(&self) {
        let timer = unsafe {
            NSTimer::timerWithTimeInterval_target_selector_userInfo_repeats(
                0.15,
                self,
                sel!(tick:),
                None,
                true,
            )
        };
        timer.setTolerance(0.03);
        unsafe { NSRunLoop::mainRunLoop().addTimer_forMode(&timer, NSRunLoopCommonModes) }
    }
    pub(super) fn poll_status(&self, visible: bool) {
        let s = self.ivars();
        let result = s.status_request.borrow().as_ref().map(Receiver::try_recv);
        if let Some(result) = result {
            if matches!(result, Err(mpsc::TryRecvError::Empty)) {
                return;
            }
            s.status_request.take();
            let value = result.unwrap_or_default();
            let changed = s.status.borrow()["docker"] != value["docker"]
                || s.status.borrow()["state"] != value["state"];
            let links_changed = self.section() == "services"
                && self.current().is_some_and(|row| {
                    info::service_links(&s.status.borrow(), &row.service_ports)
                        != info::service_links(&value, &row.service_ports)
                });
            s.status.replace(value);
            if links_changed {
                self.display()
            } else if changed {
                self.invalidate()
            }
            if s.action.borrow().is_none()
                && let Some(settings) = s.settings.borrow().as_ref()
            {
                settings.sync(&s.status.borrow());
            }
            self.update_menu();
            if visible && changed {
                self.refresh_status(None)
            }
        }
        if s.action.borrow().is_none()
            && take_upgrade(&mut s.pending_upgrade.borrow_mut(), &s.status.borrow())
        {
            self.perform(|| {
                daemon::cli(&["setup", "--default"])?;
                Ok(String::new())
            });
        }
        let settings = s
            .settings
            .borrow()
            .as_ref()
            .is_some_and(|v| v.window.isVisible() && !v.window.isMiniaturized());
        if (visible || settings || s.menu_open.get()) && Instant::now() >= s.status_refresh.get() {
            s.status_refresh
                .set(Instant::now() + Duration::from_secs(3));
            s.status_request.replace(Some(background(move || {
                let mut status = rpc("status", Value::Null, 3).unwrap_or_default();
                if settings
                    && status.is_object()
                    && let Ok(config) = rpc("config.get", Value::Null, 3)
                {
                    for key in ["config", "disk_gib", "disk_target_gib", "restart_required"] {
                        if let Some(value) = config.get(key) {
                            status[key] = value.clone()
                        }
                    }
                }
                status
            })));
        }
    }
    pub(super) fn update_menu(&self) {
        let s = self.ivars();
        let Some(menu) = s.ui.status.menu(self.mtm()) else {
            return;
        };
        let status = s.status.borrow();
        let state = status["state"].as_str().unwrap_or("stopped");
        let phase = match state {
            "running" => "Running",
            "starting" => "Starting",
            "stopping" => "Stopping",
            "error" => "Error",
            _ => "Stopped",
        };
        let up = status["vm"].is_object() || phase == "Running";
        let idle = s.action.borrow().is_none() && !matches!(phase, "Starting" | "Stopping");
        if let Some(b) = s.ui.status.button(self.mtm()) {
            let symbol = if up { "sailboat.fill" } else { "sailboat" };
            b.setImage(
                NSImage::imageWithSystemSymbolName_accessibilityDescription(
                    &ns(symbol),
                    Some(&ns(&format!("Katamaran {phase}"))),
                )
                .as_deref(),
            );
            b.setToolTip(Some(&ns(&format!("Katamaran – {phase}"))));
        }
        if let Some(item) = menu.itemWithTag(11) {
            item.setTitle(&ns(&format!("Katamaran – {phase}")));
            let cfg = &status["config"];
            let subtitle = match (cfg["cpus"].as_u64(), cfg["memory_mib"].as_u64()) {
                (Some(cpu), Some(mem)) => format!("{cpu} CPUs · {} GiB", mem / 1024),
                _ => "The daemon isn’t running".into(),
            };
            item.setSubtitle(Some(&ns(&subtitle)));
        }
        if let Some(item) = menu.itemWithTag(12) {
            let count = status["port_errors"].as_array().map_or(0, Vec::len);
            let issue = status["error"]
                .as_str()
                .map(str::to_owned)
                .or_else(|| (count > 0).then(|| format!("Port forwarding failures: {count}")));
            item.setHidden(issue.is_none());
            if let Some(text) = issue {
                item.setTitle(&ns(&text.chars().take(90).collect::<String>()));
                item.setToolTip(Some(&ns(&text)));
            }
        }
        for tag in 3..=5 {
            if let Some(item) = menu.itemWithTag(tag) {
                item.setHidden((tag == 3) == up);
                item.setEnabled(idle);
            }
        }
        if let Some(item) = menu.itemWithTag(9) {
            item.setTitle(&ns(&updater::menu_title()));
            item.setEnabled(updater::can_check());
        }
    }
}

#[cfg(test)]
mod upgrade_tests {
    use super::*;

    #[test]
    fn upgrade_waits_for_a_version_and_runs_once() {
        let mut pending = Some("1.2".to_owned());
        for status in [Value::Null, json!({}), json!({"versions":{"katamaran":""}})] {
            assert!(!take_upgrade(&mut pending, &status));
        }
        let old = json!({"versions":{"katamaran":"1.1"}});
        assert!(take_upgrade(&mut pending, &old));
        assert!(!take_upgrade(&mut pending, &old));
        let mut matched = Some("1.1".to_owned());
        assert!(!take_upgrade(&mut matched, &old));
        assert!(matched.is_none());
    }
}
