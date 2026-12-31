use super::*;
use objc2_app_kit::NSAutoresizingMaskOptions as Mask;

pub const SIDEBAR: [(&str, &str); 14] = [
    ("Docker", ""),
    ("Containers", "shippingbox"),
    ("Volumes", "externaldrive"),
    ("Images", "square.stack.3d.up"),
    ("Builds", "hammer"),
    ("Networks", "point.3.connected.trianglepath.dotted"),
    ("Kubernetes", ""),
    ("Pods", "cube"),
    ("Services", "network"),
    ("Linux", ""),
    ("Machines", "server.rack"),
    ("General", ""),
    ("Activity", "chart.xyaxis.line"),
    ("Logs", "text.alignleft"),
];

pub fn rect(x: f64, y: f64, w: f64, h: f64) -> NSRect {
    NSRect::new(NSPoint::new(x, y), NSSize::new(w, h))
}
pub fn ns(s: &str) -> Retained<NSString> {
    NSString::from_str(s)
}
pub fn fill(v: &NSView) {
    v.setAutoresizingMask(Mask::ViewWidthSizable | Mask::ViewHeightSizable)
}
pub fn label(m: MainThreadMarker, s: &str, frame: NSRect, size: f64) -> Retained<NSTextField> {
    let v = NSTextField::labelWithString(&ns(s), m);
    v.setFrame(frame);
    v.setFont(Some(&NSFont::systemFontOfSize(size)));
    v.setLineBreakMode(NSLineBreakMode::ByTruncatingTail);
    v.setAutoresizingMask(Mask::ViewWidthSizable);
    v
}
pub fn button(d: &Delegate, title: &str, action: objc2::runtime::Sel) -> Retained<NSButton> {
    unsafe { NSButton::buttonWithTitle_target_action(&ns(title), Some(d), Some(action), d.mtm()) }
}
pub fn window(m: MainThreadMarker, title: &str, w: f64, h: f64) -> Retained<NSWindow> {
    let style = NSWindowStyleMask::Titled
        | NSWindowStyleMask::Closable
        | NSWindowStyleMask::Miniaturizable
        | NSWindowStyleMask::Resizable
        | NSWindowStyleMask::FullSizeContentView;
    let window = unsafe {
        NSWindow::initWithContentRect_styleMask_backing_defer(
            NSWindow::alloc(m),
            rect(0., 0., w, h),
            style,
            NSBackingStoreType::Buffered,
            false,
        )
    };
    unsafe { window.setReleasedWhenClosed(false) };
    window.setTitle(&ns(title));
    window.center();
    window
}
fn table(m: MainThreadMarker, sidebar: bool) -> Retained<NSTableView> {
    let t = NSTableView::new(m);
    t.setHeaderView(None);
    t.setFloatsGroupRows(false);
    t.setStyle(if sidebar {
        NSTableViewStyle::SourceList
    } else {
        NSTableViewStyle::Inset
    });
    t.setRowHeight(if sidebar { 31. } else { 48. });
    if sidebar {
        t.setAllowsEmptySelection(false)
    }
    let col = NSTableColumn::initWithIdentifier(NSTableColumn::alloc(m), &ns("name"));
    col.setWidth(if sidebar { 190. } else { 380. });
    t.addTableColumn(&col);
    t.setColumnAutoresizingStyle(
        NSTableViewColumnAutoresizingStyle::LastColumnOnlyAutoresizingStyle,
    );
    t
}
pub fn scroll(m: MainThreadMarker, v: &NSView, frame: NSRect) -> Retained<NSScrollView> {
    let s = NSScrollView::initWithFrame(NSScrollView::alloc(m), frame);
    s.setHasVerticalScroller(true);
    s.setAutohidesScrollers(true);
    s.setDocumentView(Some(v));
    fill(&s);
    s
}
fn safe_content(parent: &NSView, m: MainThreadMarker) -> Retained<NSView> {
    let content = NSView::initWithFrame(NSView::alloc(m), parent.bounds());
    content.setTranslatesAutoresizingMaskIntoConstraints(false);
    parent.addSubview(&content);
    let safe = parent.safeAreaLayoutGuide();
    content
        .topAnchor()
        .constraintEqualToAnchor(&safe.topAnchor())
        .setActive(true);
    content
        .leadingAnchor()
        .constraintEqualToAnchor(&parent.leadingAnchor())
        .setActive(true);
    content
        .trailingAnchor()
        .constraintEqualToAnchor(&parent.trailingAnchor())
        .setActive(true);
    content
        .bottomAnchor()
        .constraintEqualToAnchor(&parent.bottomAnchor())
        .setActive(true);
    content
}
pub struct Ui {
    pub split: Retained<NSSplitViewController>,
    pub empty: Empty,
    pub placeholder: Retained<NSTextField>,
    pub middle: Retained<NSScrollView>,
    pub vm: Retained<NSTextField>,
    pub limits: Retained<NSTextField>,
    pub boat: Retained<NSImageView>,
    pub power: Retained<NSButton>,
    pub window: Retained<NSWindow>,
    pub sidebar: Retained<NSTableView>,
    pub list: Retained<NSTableView>,
    pub search: Retained<NSSearchField>,
    pub detail: Retained<NSView>,
    pub text: Retained<NSTextView>,
    pub body: Retained<NSScrollView>,
    pub tabs: Retained<NSSegmentedControl>,
    pub actions: Retained<NSStackView>,
    pub status: Retained<NSStatusItem>,
}
impl Ui {
    pub fn new(m: MainThreadMarker) -> Self {
        let window = window(m, "Katamaran", 1180., 740.);
        window.setTabbingMode(NSWindowTabbingMode::Disallowed);
        window.setMinSize(NSSize::new(860., 480.));
        window.setToolbarStyle(NSWindowToolbarStyle::Unified);
        let sidebar = table(m, true);
        let list = table(m, false);
        let detail = NSView::initWithFrame(NSView::alloc(m), rect(0., 0., 600., 740.));
        let split = NSSplitViewController::new(m);
        let left = scroll(m, &sidebar, rect(0., 0., 200., 740.));
        left.setDrawsBackground(false);
        let sidebar_root = NSView::initWithFrame(NSView::alloc(m), rect(0., 0., 190., 740.));
        let sidebar_host = safe_content(&sidebar_root, m);
        left.setFrame(rect(0., 0., 190., 688.));
        sidebar_host.addSubview(&left);
        let vm = label(m, "Katamaran", rect(48., 708., 100., 19.), 13.);
        vm.setFont(Some(&NSFont::boldSystemFontOfSize(13.)));
        let limits = label(m, "", rect(48., 692., 125., 17.), 11.);
        limits.setTextColor(Some(&NSColor::secondaryLabelColor()));
        let power = NSButton::initWithFrame(NSButton::alloc(m), rect(147., 697., 30., 30.));
        power.setBordered(false);
        power.setTitle(&ns(""));
        power.setImage(
            NSImage::imageWithSystemSymbolName_accessibilityDescription(
                &ns("play.circle"),
                Some(&ns("Start")),
            )
            .as_deref(),
        );
        let boat = NSImageView::initWithFrame(NSImageView::alloc(m), rect(18., 697., 23., 25.));
        boat.setImageScaling(NSImageScaling::ScaleProportionallyUpOrDown);
        boat.setImage(
            NSImage::imageWithSystemSymbolName_accessibilityDescription(&ns("sailboat"), None)
                .as_deref(),
        );
        boat.setContentTintColor(Some(&NSColor::secondaryLabelColor()));
        for v in [&*vm as &NSView, &*limits, &*power, &*boat] {
            v.setAutoresizingMask(Mask::ViewMinYMargin);
            sidebar_host.addSubview(v);
        }
        power.setAutoresizingMask(Mask::ViewMinYMargin | Mask::ViewMinXMargin);
        let middle = scroll(m, &list, rect(0., 0., 380., 740.));
        let list_host = NSView::initWithFrame(NSView::alloc(m), rect(0., 0., 380., 740.));
        list_host.addSubview(&middle);
        let empty = Empty::new(m, &list_host);
        for (index, view) in [&*sidebar_root as &NSView, &*list_host, &*detail]
            .iter()
            .enumerate()
        {
            let vc = NSViewController::new(m);
            vc.setView(view);
            let item = match index {
                0 => NSSplitViewItem::sidebarWithViewController(&vc),
                1 => NSSplitViewItem::contentListWithViewController(&vc),
                _ => NSSplitViewItem::splitViewItemWithViewController(&vc),
            };
            item.setMinimumThickness([190., 300., 400.][index]);
            if index < 2 {
                item.setMaximumThickness([280., 560.][index])
            }
            split.addSplitViewItem(&item);
        }
        window.setContentViewController(Some(&split));
        window.setContentSize(NSSize::new(1180., 740.));
        window.setFrameAutosaveName(&ns("KatamaranMain"));
        let placeholder = centered_title(m, &detail, "No Selection");
        let detail = safe_content(&detail, m);
        let bounds = detail.bounds().size;
        let actions = NSStackView::initWithFrame(
            NSStackView::alloc(m),
            rect(16., bounds.height - 50., bounds.width - 32., 38.),
        );
        actions.setSpacing(8.);
        actions.setDistribution(NSStackViewDistribution::Fill);
        actions.setAutoresizingMask(Mask::ViewWidthSizable | Mask::ViewMinYMargin);
        detail.addSubview(&actions);
        let text = NSTextView::initWithFrame(
            NSTextView::alloc(m),
            rect(0., 0., bounds.width - 32., bounds.height - 66.),
        );
        text.setEditable(false);
        text.setFont(Some(&NSFont::monospacedSystemFontOfSize_weight(12., 0.)));
        text.setAutoresizingMask(Mask::ViewWidthSizable);
        let body = scroll(
            m,
            &text,
            rect(16., 12., bounds.width - 32., bounds.height - 66.),
        );
        detail.addSubview(&body);
        let search = NSSearchField::initWithFrame(NSSearchField::alloc(m), rect(0., 0., 210., 28.));
        search.setPlaceholderString(Some(&ns("Search")));
        let tabs = NSSegmentedControl::initWithFrame(
            NSSegmentedControl::alloc(m),
            rect(0., 0., 200., 28.),
        );
        let status = NSStatusBar::systemStatusBar().statusItemWithLength(-1.);
        if let Some(b) = status.button(m) {
            b.setImage(
                NSImage::imageWithSystemSymbolName_accessibilityDescription(
                    &ns("shippingbox"),
                    Some(&ns("Katamaran")),
                )
                .as_deref(),
            );
        }
        Self {
            split,
            placeholder,
            empty,
            middle,
            vm,
            boat,
            power,
            limits,
            window,
            sidebar,
            list,
            search,
            detail,
            text,
            body,
            tabs,
            actions,
            status,
        }
    }
    pub fn install(&self, d: &Delegate) {
        for t in [&self.sidebar, &self.list] {
            unsafe {
                t.setDelegate(Some(ProtocolObject::from_ref(d)));
                t.setDataSource(Some(ProtocolObject::from_ref(d)));
            }
        }
        unsafe {
            for b in [&self.empty.start, &self.power] {
                b.setTarget(Some(d));
                b.setAction(Some(sel!(power:)));
            }
            self.tabs.setTarget(Some(d));
            self.tabs.setAction(Some(sel!(tab:)));
        }
        let toolbar =
            NSToolbar::initWithIdentifier(NSToolbar::alloc(d.mtm()), &ns("KatamaranMain"));
        toolbar.setDisplayMode(NSToolbarDisplayMode::IconOnly);
        toolbar.setDelegate(Some(ProtocolObject::from_ref(d)));
        self.window.setToolbar(Some(&toolbar));
        self.window.setDelegate(Some(ProtocolObject::from_ref(d)));
    }
    pub fn show(&self) {
        NSApplication::sharedApplication(self.window.mtm())
            .setActivationPolicy(NSApplicationActivationPolicy::Regular);
        self.window.makeKeyAndOrderFront(None);
        #[allow(deprecated)]
        NSApplication::sharedApplication(self.window.mtm()).activateIgnoringOtherApps(true);
    }
}

pub fn side_cell(m: MainThreadMarker, i: usize) -> Option<Retained<NSView>> {
    let &(name, symbol) = SIDEBAR.get(i)?;
    let cell = NSTableCellView::initWithFrame(NSTableCellView::alloc(m), rect(0., 0., 170., 28.));
    if symbol.is_empty() {
        let field = label(m, name, rect(4., 3., 155., 17.), 11.);
        field.setFont(Some(&NSFont::boldSystemFontOfSize(11.)));
        field.setTextColor(Some(&NSColor::secondaryLabelColor()));
        cell.addSubview(&field);
        unsafe { cell.setTextField(Some(&field)) };
    } else {
        let icon = NSImageView::initWithFrame(NSImageView::alloc(m), rect(4., 5., 20., 20.));
        icon.setSymbolConfiguration(Some(
            &NSImageSymbolConfiguration::configurationWithPointSize_weight(14., 0.),
        ));
        icon.setImage(
            NSImage::imageWithSystemSymbolName_accessibilityDescription(
                &ns(symbol),
                Some(&ns(name)),
            )
            .as_deref(),
        );
        let field = label(m, name, rect(30., 5., 138., 20.), 13.);
        cell.addSubview(&icon);
        cell.addSubview(&field);
        unsafe {
            cell.setImageView(Some(&icon));
            cell.setTextField(Some(&field));
        }
    }
    Some(cell.into_super())
}

fn centered(v: &NSView) {
    v.setAutoresizingMask(
        Mask::ViewMinXMargin | Mask::ViewMaxXMargin | Mask::ViewMinYMargin | Mask::ViewMaxYMargin,
    );
}

pub fn centered_title(m: MainThreadMarker, parent: &NSView, title: &str) -> Retained<NSTextField> {
    let size = parent.bounds().size;
    let field = label(
        m,
        title,
        rect((size.width - 300.) / 2., size.height / 2. - 10., 300., 24.),
        17.,
    );
    field.setAlignment(NSTextAlignment::Center);
    field.setFont(Some(&NSFont::systemFontOfSize_weight(17., 0.3)));
    field.setTextColor(Some(&NSColor::secondaryLabelColor()));
    centered(&field);
    parent.addSubview(&field);
    field
}
pub struct Empty {
    pub view: Retained<NSView>,
    pub title: Retained<NSTextField>,
    pub message: Retained<NSTextField>,
    pub start: Retained<NSButton>,
}
impl Empty {
    fn new(m: MainThreadMarker, parent: &NSView) -> Self {
        let size = parent.bounds().size;
        let view = NSView::initWithFrame(
            NSView::alloc(m),
            rect((size.width - 300.) / 2., size.height / 2. - 90., 300., 180.),
        );
        centered(&view);
        parent.addSubview(&view);
        let icon = NSImageView::initWithFrame(NSImageView::alloc(m), rect(118., 116., 64., 56.));
        icon.setImageScaling(NSImageScaling::ScaleProportionallyUpOrDown);
        icon.setImage(
            NSImage::imageWithSystemSymbolName_accessibilityDescription(&ns("sailboat"), None)
                .as_deref(),
        );
        icon.setContentTintColor(Some(&NSColor::tertiaryLabelColor()));
        view.addSubview(&icon);
        let title = centered_title(m, &view, "Loading…");
        let message = label(m, "", rect(0., 52., 300., 22.), 13.);
        message.setAlignment(NSTextAlignment::Center);
        message.setTextColor(Some(&NSColor::secondaryLabelColor()));
        view.addSubview(&message);
        let start = NSButton::initWithFrame(NSButton::alloc(m), rect(120., 0., 60., 36.));
        start.setTitle(&ns("Start"));
        start.setControlSize(NSControlSize::Large);
        start.setBezelStyle(NSBezelStyle::Push);
        start.setBezelColor(Some(&NSColor::controlAccentColor()));
        start.setHidden(true);
        view.addSubview(&start);
        Self {
            view,
            title,
            message,
            start,
        }
    }
}
impl Delegate {
    pub(super) fn refresh_status(&self, error: Option<&str>) {
        let s = self.ivars();
        let ui = &s.ui;
        let v = s.status.borrow();
        let state = v["state"].as_str().unwrap_or("stopped");
        let phase = match state {
            "running" => "Running",
            "starting" => "Starting",
            "stopping" => "Stopping",
            "error" => "Error",
            _ => "Stopped",
        };
        ui.vm.setStringValue(&ns(phase));
        let cfg = &v["config"];
        let limits = match (cfg["cpus"].as_u64(), cfg["memory_mib"].as_u64()) {
            (Some(cpu), Some(mem)) => format!("{cpu} CPUs · {} GiB", mem / 1024),
            _ => String::new(),
        };
        ui.limits.setStringValue(&ns(&limits));
        let running = phase == "Running";
        let (symbol, color) = match state {
            "running" => ("sailboat.fill", NSColor::systemGreenColor()),
            "starting" | "stopping" => ("sailboat.circle", NSColor::systemOrangeColor()),
            "error" => ("exclamationmark.triangle", NSColor::systemRedColor()),
            _ => ("sailboat", NSColor::secondaryLabelColor()),
        };
        ui.boat.setImage(
            NSImage::imageWithSystemSymbolName_accessibilityDescription(
                &ns(symbol),
                Some(&ns(phase)),
            )
            .as_deref(),
        );
        ui.boat.setContentTintColor(Some(&color));
        ui.power.setImage(
            NSImage::imageWithSystemSymbolName_accessibilityDescription(
                &ns(if running {
                    "stop.circle"
                } else {
                    "play.circle"
                }),
                Some(&ns(if running { "Stop" } else { "Start" })),
            )
            .as_deref(),
        );
        ui.power.setEnabled(
            matches!(phase, "Running" | "Stopped" | "Error") && s.action.borrow().is_none(),
        );
        let section = self.section();
        let blocked = matches!(
            section.as_str(),
            "containers" | "images" | "volumes" | "networks" | "builds"
        ) && v["docker"]["state"] != "ready";
        let empty = s.rows.borrow().is_empty()
            || s.filtered.borrow().is_empty() && s.filter.borrow().is_empty();
        let k8s_off =
            matches!(section.as_str(), "pods" | "services") && v["k8s"]["state"] != "running";
        ui.middle.setHidden(empty);
        ui.empty.view.setHidden(!empty);
        if let Some(bar) = ui.window.toolbar() {
            for item in bar.items().iter() {
                match item.itemIdentifier().to_string().as_str() {
                    "tabs" => item.setHidden(blocked || ui.tabs.segmentCount() < 2),
                    "more" | "search" => item.setHidden(blocked),
                    _ => (),
                }
            }
        }
        ui.tabs.setHidden(blocked || ui.tabs.segmentCount() < 2);
        if s.action.borrow().is_none() {
            ui.window.setSubtitle(&ns(if blocked {
                phase.into()
            } else if section == "containers" {
                resources::summary(&s.rows.borrow())
            } else {
                match s.filtered.borrow().len() {
                    1 => "1 item".into(),
                    n => format!("{n} items"),
                }
            }
            .as_str()));
        }
        let (title, msg) = if k8s_off {
            ("Kubernetes is off", "Turn on Kubernetes to use this view.")
        } else if blocked {
            match phase {
                "Stopped" => ("Katamaran is stopped", "Start the VM to use Docker."),
                "Starting" => ("Starting…", "Docker will be ready in a moment."),
                "Stopping" => ("Stopping…", ""),
                "Error" => (
                    "Katamaran ran into a problem",
                    v["error"].as_str().unwrap_or("Docker isn’t answering."),
                ),
                _ => ("Waiting for Docker…", ""),
            }
        } else if let Some(error) = error {
            ("Couldn’t load resources", error)
        } else {
            ("No items", "")
        };
        ui.empty.title.setStringValue(&ns(title));
        ui.empty.message.setStringValue(&ns(msg));
        ui.empty.message.setToolTip(Some(&ns(msg)));
        ui.empty
            .start
            .setHidden(!k8s_off && (!blocked || !matches!(phase, "Stopped" | "Error")));
        ui.empty.start.setEnabled(s.action.borrow().is_none());
        ui.empty.start.setTitle(&ns(if k8s_off {
            "Turn On"
        } else if phase == "Error" {
            "Restart"
        } else {
            "Start"
        }));
    }
}
