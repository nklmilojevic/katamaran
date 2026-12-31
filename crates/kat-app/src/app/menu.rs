use super::*;
use objc2_foundation::NSBundle;
use objc2_foundation::NSCopying;

fn item(
    m: MainThreadMarker,
    title: &str,
    key: &str,
    sel: objc2::runtime::Sel,
) -> Retained<NSMenuItem> {
    unsafe {
        NSMenuItem::initWithTitle_action_keyEquivalent(
            NSMenuItem::alloc(m),
            &ns(title),
            Some(sel),
            &ns(key),
        )
    }
}
impl Delegate {
    pub(super) fn menus(&self) {
        let m = self.mtm();
        let menu = NSMenu::new(m);
        for (tag, title, key) in [
            (1, "Open Katamaran", "o"),
            (2, "Settings…", ","),
            (3, "Start", ""),
            (4, "Stop", ""),
            (5, "Restart", ""),
            (6, "Start Kubernetes", ""),
            (7, "Sync Images", ""),
            (8, "Reset Cluster…", ""),
            (9, "Check for Updates…", ""),
            (10, "Quit Katamaran", "q"),
        ] {
            if tag == 9 && !updater::configured() {
                continue;
            }
            if [3, 6, 9, 10].contains(&tag) {
                menu.addItem(&NSMenuItem::separatorItem(m))
            }
            let i = item(m, title, key, sel!(command:));
            if tag == 9 {
                i.setTitle(&ns(&updater::menu_title()));
                i.setEnabled(updater::can_check())
            }
            i.setTag(tag);
            unsafe { i.setTarget(Some(self)) }
            menu.addItem(&i);
        }
        let main = NSMenu::new(m);
        let app = NSMenuItem::new(m);
        main.addItem(&app);
        app.setSubmenu(Some(&menu));
        let edit = NSMenu::initWithTitle(NSMenu::alloc(m), &ns("Edit"));
        for (name, key, sel) in [
            ("Cut", "x", sel!(cut:)),
            ("Copy", "c", sel!(copy:)),
            ("Paste", "v", sel!(paste:)),
            ("Select All", "a", sel!(selectAll:)),
        ] {
            edit.addItem(&item(m, name, key, sel));
        }
        let edit_item = NSMenuItem::new(m);
        main.addItem(&edit_item);
        edit_item.setSubmenu(Some(&edit));
        NSApplication::sharedApplication(m).setMainMenu(Some(&main));
        let status = menu.copy();
        status.setAutoenablesItems(false);
        for tag in 6..=8 {
            if let Some(i) = status.itemWithTag(tag) {
                status.removeItem(&i)
            }
        }
        for tag in [12, 11] {
            let item = NSMenuItem::new(m);
            item.setTag(tag);
            item.setEnabled(false);
            status.insertItem_atIndex(&item, 0);
        }
        status.setDelegate(Some(ProtocolObject::from_ref(self)));
        self.ivars().ui.status.setMenu(Some(&status));
        self.update_menu();
    }
    pub(super) fn setup(&self) {
        let bundle = NSBundle::mainBundle();
        let path = bundle.bundlePath().to_string();
        if !path.ends_with(".app")
            || path.contains("/target/")
            || path.contains("/.build/")
            || std::env::var_os("KATAMARAN_HOME").is_some_and(|s| !s.is_empty())
        {
            return;
        }
        let defaults = NSUserDefaults::standardUserDefaults();
        let stamp = defaults
            .stringForKey(&ns("setupBundleVersion"))
            .map(|s| s.to_string());
        let info = |key: &str| {
            bundle
                .objectForInfoDictionaryKey(&ns(key))
                .and_then(|v| v.downcast::<NSString>().ok())
                .map(|s| s.to_string())
                .filter(|s| !s.is_empty())
        };
        let version =
            info("CFBundleShortVersionString").unwrap_or_else(|| env!("CARGO_PKG_VERSION").into());
        let current =
            info("CFBundleVersion").map_or_else(|| version.clone(), |n| format!("{version} ({n})"));
        let done =
            defaults.boolForKey(&ns("firstRunSetupDone")) && stamp.as_deref() == Some(&current);
        self.perform(move || {
            if done {
                let _ = daemon::cli(&["use-context"]);
                if !rpc("status", Value::Null, 3).is_ok_and(|v| {
                    v["versions"]["katamaran"]
                        .as_str()
                        .is_some_and(|s| s != version)
                }) {
                    return Ok(String::new());
                }
            }
            daemon::cli(&["setup", "--default"])?;
            let defaults = NSUserDefaults::standardUserDefaults();
            defaults.setBool_forKey(true, &ns("firstRunSetupDone"));
            unsafe { defaults.setObject_forKey(Some(&ns(&current)), &ns("setupBundleVersion")) }
            Ok(String::new())
        });
    }
    pub(super) fn alert(&self, title: &str, text: &str) -> Retained<NSAlert> {
        let a = NSAlert::new(self.mtm());
        a.setMessageText(&ns(title));
        a.setInformativeText(&ns(text));
        a
    }
    fn confirm(&self, title: &str, action: &str) -> bool {
        let a = self.alert(title, "This action cannot be undone.");
        a.addButtonWithTitle(&ns("Cancel"));
        a.addButtonWithTitle(&ns(action));
        a.runModal() == 1001
    }
    pub(super) fn perform(&self, f: impl FnOnce() -> anyhow::Result<String> + Send + 'static) {
        let s = self.ivars();
        if s.action.borrow().is_some() {
            self.alert("An operation is in progress", "Try again when it finishes.")
                .runModal();
            return;
        }
        s.action.replace(Some(background(f)));
        s.ui.window.setSubtitle(&ns("Working…"));
    }
    pub(super) fn finish_action(&self) {
        let s = self.ivars();
        let result = s.action.borrow().as_ref().map(Receiver::try_recv);
        let Some(result) = result else { return };
        let result = match result {
            Ok(r) => r,
            Err(mpsc::TryRecvError::Empty) => return,
            Err(_) => Err(anyhow::anyhow!("Background operation interrupted")),
        };
        s.action.take();
        s.status_refresh.set(Instant::now());
        s.ui.window.setSubtitle(&ns(""));
        self.invalidate();
        match result {
            Err(e) => {
                self.alert("Katamaran", &format!("{e:#}")).runModal();
            }
            Ok(msg) if !msg.is_empty() => {
                self.alert("Katamaran", &msg).runModal();
            }
            _ => {}
        }
    }
    pub(super) fn menu_command(&self, tag: isize) {
        match tag {
            1 => self.ivars().ui.show(),
            2 => {
                self.ivars().ui.show();
                self.settings()
            }
            9 => updater::check(),
            10 => NSApplication::sharedApplication(self.mtm()).terminate(None),
            13 => {
                let s = self.ivars();
                s.namespace_filter.set(!s.namespace_filter.get());
                NSUserDefaults::standardUserDefaults()
                    .setBool_forKey(s.namespace_filter.get(), &ns("k8sShowSystemNamespaces"));
                self.filter();
                self.refresh_status(None);
            }
            8 => {
                let a=self.alert("Reset the Kubernetes cluster?","This stops Kubernetes and permanently deletes all workloads, cluster state and persistent volumes.");
                a.setShowsSuppressionButton(true);
                let Some(images) = a.suppressionButton() else {
                    return;
                };
                images.setTitle(&ns("Also remove cached Kubernetes images"));
                a.addButtonWithTitle(&ns("Cancel"));
                a.addButtonWithTitle(&ns("Reset Cluster"));
                if a.runModal() != 1001 {
                    return;
                }
                let reset_images = images.state() == 1;
                self.perform(move || {
                    if reset_images {
                        rpc("k8s.reset_images", Value::Null, 300)?;
                    } else {
                        rpc("k8s.reset", json!({"progress":true}), 300)?;
                    }
                    Ok(String::new())
                });
            }
            _ => self.perform(move || {
                match tag {
                    3 if rpc("status", Value::Null, 3).is_err() => daemon::cli(&["start"])?,
                    3 => {
                        rpc("start", Value::Null, 60)?;
                    }
                    4 => {
                        rpc("stop", json!({"wait":true}), 90)?;
                    }
                    5 => {
                        rpc("restart", Value::Null, 120)?;
                    }
                    6 => {
                        rpc("k8s.start", Value::Null, 300)?;
                    }
                    7 => {
                        rpc("k8s.sync_images", Value::Null, 120)?;
                    }

                    _ => (),
                }
                Ok(String::new())
            }),
        }
    }
    pub(super) fn resource_action(&self, action: String) {
        let Some(row) = self.current() else { return };
        let section = self.section();
        if self.browser_action(&action) {
            return;
        }
        if action == "Show in Finder" {
            let subdirs = self.subdirs();
            if self.ivars().finder.borrow().is_none() {
                self.ivars().finder.replace(Some(background(move || {
                    client::files_path(&section, &row.title, &subdirs)
                })));
            }
            return;
        }
        let question = if row.is_project() {
            format!(
                "Delete all containers in {}? Volumes will be kept.",
                row.title
            )
        } else if matches!(section.as_str(), "pods" | "services") {
            format!("{action} {}?", row.id)
        } else {
            format!("{action} {}?", row.title)
        };
        if matches!(action.as_str(), "Delete" | "Remove") && !self.confirm(&question, &action) {
            return;
        }
        self.perform(move || {
            client::act_row(&section, &row, &action)?;
            Ok(String::new())
        })
    }
    pub(super) fn section_action(&self) {
        let section = self.section();
        match section.as_str() {
            "machines" => {
                let (form, fields) =
                    self.fields(&[("Name", ""), ("Distribution", "ubuntu"), ("Release", "")]);
                let a = self.alert(
                    "New Machine",
                    "Enter a machine name and Linux distribution.",
                );
                a.setAccessoryView(Some(&form));
                a.addButtonWithTitle(&ns("Create"));
                a.addButtonWithTitle(&ns("Cancel"));
                if a.runModal() != 1000 {
                    return;
                }
                let values = fields.map(|v| v.stringValue().to_string());
                self.perform(move || {
                    client::create_machine(&values[0], &values[1], Some(&values[2]))?;
                    Ok(String::new())
                });
            }
            "pods" | "services" => {
                let menu = NSMenu::new(self.mtm());
                let show = item(self.mtm(), "Show System Namespaces", "", sel!(command:));
                show.setTag(13);
                show.setState(self.ivars().namespace_filter.get() as isize);
                unsafe { show.setTarget(Some(self)) }
                menu.addItem(&show);
                menu.popUpMenuPositioningItem_atLocation_inView(
                    None,
                    NSEvent::mouseLocation(),
                    None,
                );
            }
            "activity" | "logs" => self.invalidate(),
            _ => {
                let title = if section == "builds" {
                    "Clear build history?".into()
                } else {
                    format!("Prune unused {section}?")
                };
                if self.confirm(&title, "Continue") {
                    self.perform(move || {
                        let n = client::prune(&section)?;
                        Ok(format!("Reclaimed {n} bytes."))
                    })
                }
            }
        }
    }
    fn fields<const N: usize>(
        &self,
        items: &[(&str, &str); N],
    ) -> (Retained<NSView>, [Retained<NSTextField>; N]) {
        let m = self.mtm();
        let view = NSView::initWithFrame(NSView::alloc(m), rect(0., 0., 310., N as f64 * 34.));
        let fields = std::array::from_fn(|i| {
            let y = (N - i - 1) as f64 * 34.;
            view.addSubview(&label(m, items[i].0, rect(0., y + 3., 140., 20.), 13.));
            let field = NSTextField::initWithFrame(NSTextField::alloc(m), rect(146., y, 160., 24.));
            field.setStringValue(&ns(items[i].1));
            view.addSubview(&field);
            field
        });
        (view, fields)
    }
}
