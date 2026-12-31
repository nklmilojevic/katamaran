use super::*;
use objc2_foundation::NSProcessInfo;

pub struct Settings {
    pub window: Retained<NSWindow>,
    controls: Vec<Retained<NSControl>>,
    memory: Retained<NSTextField>,
    notice: Retained<NSTextField>,
    cluster: Retained<NSTextField>,
    restart: Retained<NSButton>,
}
const KEYS: [&str; 6] = [
    "launch_at_login",
    "mount",
    "cpus",
    "memory_mib",
    "disk_gib",
    "kubernetes",
];

fn limits(cpus: usize, bytes: u64) -> [(usize, usize); 3] {
    [
        (1, cpus.max(1)),
        (1, ((bytes >> 30).saturating_sub(2) as usize).max(1)),
        (64, 16384),
    ]
}
fn choice(index: usize, raw: isize) -> Option<Value> {
    match index {
        0 | 1 | 5 => Some(json!(raw != 0)),
        2 | 4 => Some(json!(raw)),
        3 => Some(json!(raw.checked_mul(1024)?)),
        _ => None,
    }
}
impl Settings {
    fn new(d: &Delegate) -> Self {
        let m = d.mtm();
        let window = window(m, "Settings", 520., 340.);
        window.setStyleMask(
            NSWindowStyleMask::Titled
                | NSWindowStyleMask::Closable
                | NSWindowStyleMask::FullSizeContentView,
        );
        window.setToolbarStyle(NSWindowToolbarStyle::Preference);
        let panes = NSTabViewController::new(m);
        panes.setTabStyle(NSTabViewControllerTabStyle::Toolbar);
        let mut controls = Vec::new();
        let host = NSProcessInfo::processInfo();
        let bounds = limits(host.processorCount(), host.physicalMemory());
        let memory = label(m, "", rect(420., 120., 90., 20.), 12.);
        let notice = label(m, "", rect(26., 24., 360., 20.), 12.);
        let restart = button(d, "Restart", sel!(preference:));
        restart.setTag(5);
        restart.setFrame(rect(382., 19., 112., 30.));
        let cluster = NSTextField::wrappingLabelWithString(&ns(""), m);
        cluster.setFrame(rect(26., 18., 468., 78.));
        cluster.setSelectable(true);
        for (i, (name, symbol)) in [
            ("General", "gearshape"),
            ("Resources", "cpu"),
            ("Kubernetes", "hexagon"),
        ]
        .into_iter()
        .enumerate()
        {
            let vc = NSViewController::new(m);
            vc.setTitle(Some(&ns(name)));
            let view = NSView::initWithFrame(NSView::alloc(m), rect(0., 0., 520., 340.));
            vc.setView(&view);
            let fields: &[(usize, &str)] = match i {
                0 => &[
                    (0, "Start Katamaran at login"),
                    (1, "Show VM files in Finder"),
                ],
                1 => &[(2, "CPUs"), (3, "Memory"), (4, "Disk (GiB)")],
                _ => &[(5, "Enable Kubernetes")],
            };
            for (j, &(index, title)) in fields.iter().enumerate() {
                let y = 176. - j as f64 * 54.;
                view.addSubview(&label(m, title, rect(26., y, 250., 22.), 13.));
                let control: Retained<NSControl> = match index {
                    2..=4 => {
                        let (low, high) = bounds[index - 2];
                        if index == 3 {
                            let slider = NSSlider::initWithFrame(
                                NSSlider::alloc(m),
                                rect(192., y, 216., 24.),
                            );
                            slider.setMinValue(low as f64);
                            slider.setMaxValue(high as f64);
                            slider.setContinuous(false);
                            if high <= 16 {
                                slider.setNumberOfTickMarks(high as isize);
                                slider.setAllowsTickMarkValuesOnly(true)
                            }
                            view.addSubview(&memory);
                            Retained::into_super(slider)
                        } else {
                            let step = NSStepper::initWithFrame(
                                NSStepper::alloc(m),
                                rect(460., y, 24., 26.),
                            );
                            step.setMinValue(low as f64);
                            step.setMaxValue(high as f64);
                            step.setValueWraps(false);
                            let val = label(m, "", rect(340., y, 112., 22.), 13.);
                            val.setAlignment(NSTextAlignment::Right);
                            val.setIdentifier(Some(&ns(&index.to_string())));
                            view.addSubview(&val);
                            Retained::into_super(step)
                        }
                    }
                    _ => Retained::into_super(NSSwitch::initWithFrame(
                        NSSwitch::alloc(m),
                        rect(432., y, 50., 26.),
                    )),
                };
                control.setTag(index as isize);
                unsafe {
                    control.setTarget(Some(d));
                    control.setAction(Some(sel!(setting:)))
                }
                view.addSubview(&control);
                controls.push(control);
            }
            if i == 1 {
                view.addSubview(&restart);
                view.addSubview(&notice)
            }
            if i == 2 {
                view.addSubview(&cluster)
            }
            if i == 0 && updater::configured() {
                let automatic = unsafe {
                    NSButton::checkboxWithTitle_target_action(
                        &ns("Automatically check for updates"),
                        Some(d),
                        Some(sel!(setting:)),
                        m,
                    )
                };
                automatic.setTag(6);
                automatic.setState(updater::automatic() as isize);
                automatic.setFrame(rect(24., 58., 290., 26.));
                view.addSubview(&automatic);
            }
            for (tag, title, x, y) in [
                (9, "Check Now", 350., 56.),
                (7, "Sync Images", 24., 110.),
                (8, "Reset Cluster…", 184., 110.),
            ] {
                if (tag == 9 && i == 0 && updater::configured()) || (tag != 9 && i == 2) {
                    let b = button(d, title, sel!(preference:));
                    b.setFrame(rect(x, y, 150., 30.));
                    b.setTag(tag);
                    view.addSubview(&b)
                }
            }
            let item = NSTabViewItem::tabViewItemWithViewController(&vc);
            item.setLabel(&ns(name));
            item.setImage(
                NSImage::imageWithSystemSymbolName_accessibilityDescription(
                    &ns(symbol),
                    Some(&ns(name)),
                )
                .as_deref(),
            );
            panes.addTabViewItem(&item);
        }
        window.setContentViewController(Some(&panes));
        panes.setSelectedTabViewItemIndex(match snapshot::option("--pane").as_deref() {
            Some("resources") => 1,
            Some("kubernetes") => 2,
            _ => 0,
        });
        window.setContentSize(NSSize::new(520., 340.));
        window.center();
        Self {
            window,
            controls,
            memory,
            notice,
            cluster,
            restart,
        }
    }
    pub fn sync(&self, status: &Value) {
        let cfg = &status["config"];
        let k = &status["k8s"];
        let state = k["state"].as_str().unwrap_or("Off");
        let version = k["version"].as_str().unwrap_or("");
        let context = k["context"].as_str().unwrap_or("—");
        let api = k["api_port"]
            .as_u64()
            .map(|p| format!("127.0.0.1:{p}"))
            .unwrap_or_else(|| "—".into());
        self.cluster.setStringValue(&ns(&format!("Cluster status    {state}  {version}\nAPI address       {api}\nContext              {context}")));
        let pending = status["restart_required"] == true;
        self.restart.setHidden(!pending);
        self.notice.setStringValue(&ns(if pending {
            "Restart the VM to apply your changes."
        } else if cfg.is_object() {
            "Changes to resources take effect after a restart."
        } else {
            "Start Katamaran to change settings."
        }));
        for (i, c) in self.controls.iter().enumerate() {
            c.setEnabled(cfg.is_object());
            let value = &cfg[KEYS[i]];
            if let Some(toggle) = c.downcast_ref::<NSSwitch>() {
                toggle.setState((value == true) as isize);
                continue;
            }
            let n = if i == 4 {
                status["disk_target_gib"]
                    .as_u64()
                    .or_else(|| status["disk_gib"].as_u64())
                    .or_else(|| value.as_u64())
                    .unwrap_or(64)
            } else {
                value.as_u64().unwrap_or(1)
            };
            if i == 3 {
                let gib = (n.saturating_add(512) / 1024).max(1);
                c.setIntegerValue(gib as isize);
                self.memory.setStringValue(&ns(&format!("{gib} GiB")));
            } else {
                c.setIntegerValue(n as isize);
                if let Some(parent) = unsafe { c.superview() } {
                    for child in parent.subviews().iter() {
                        if let Some(field) = child.downcast_ref::<NSTextField>()
                            && field
                                .identifier()
                                .is_some_and(|v| v.to_string() == i.to_string())
                        {
                            field.setStringValue(&ns(&n.to_string()))
                        }
                    }
                }
            }
        }
    }
}

impl Delegate {
    pub(super) fn settings(&self) {
        let s = self.ivars();
        let mut slot = s.settings.borrow_mut();
        let settings = slot.get_or_insert_with(|| Settings::new(self));
        settings.sync(&s.status.borrow());
        settings.window.makeKeyAndOrderFront(None);
    }
    pub(super) fn change_setting(&self, c: &NSControl) {
        let index = c.tag() as usize;
        if index == 6 {
            if let Some(b) = c.downcast_ref::<NSButton>() {
                updater::set_automatic(b.state() == 1)
            }
            return;
        }
        let raw = c
            .downcast_ref::<NSSwitch>()
            .map_or_else(|| c.doubleValue().round() as isize, NSSwitch::state);
        if let Some(value) = choice(index, raw) {
            let key = KEYS[index];
            self.perform(move || {
                rpc("config.set", json!({"values":{(key):value}}), 10)?;
                Ok(String::new())
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reserves_memory_for_macos() {
        assert_eq!(limits(8, 16 << 30), [(1, 8), (1, 14), (64, 16384)]);
        assert_eq!(limits(0, 1 << 30)[1], (1, 1));
    }
    #[test]
    fn changes_use_daemon_units() {
        assert_eq!(choice(3, 8), Some(json!(8192)));
        assert_eq!(choice(5, 1), Some(json!(true)));
        assert_eq!(choice(3, isize::MAX), None);
    }
}
