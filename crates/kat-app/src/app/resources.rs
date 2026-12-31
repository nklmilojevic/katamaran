use super::*;
use client::{Health, Row};
use objc2_app_kit::NSAutoresizingMaskOptions as Mask;

pub(super) fn health_color(health: Health) -> Retained<NSColor> {
    match health {
        Health::Running => NSColor::systemGreenColor(),
        Health::Transitional => NSColor::systemYellowColor(),
        Health::Failed => NSColor::systemRedColor(),
        Health::Stopped => NSColor::tertiaryLabelColor(),
    }
}

fn artwork(
    m: MainThreadMarker,
    frame: NSRect,
    section: &str,
    row: &Row,
    header: bool,
) -> Retained<NSView> {
    if let Some(c) = &row.container {
        let dot = header.then(|| health_color(c.health));
        return tiles::image(m, frame, &c.image, c.state != "running", dot.as_deref());
    }
    let (symbol, tint) = match section {
        "containers" => ("square.stack.3d.up.fill", NSColor::systemIndigoColor()),
        "images" => return tiles::image(m, frame, &row.title, false, None),
        "volumes" => ("externaldrive.fill", NSColor::systemTealColor()),
        "builds" => ("hammer.fill", NSColor::systemBlueColor()),
        "networks" => (
            "point.3.connected.trianglepath.dotted",
            if row.actions.is_empty() {
                NSColor::systemGrayColor()
            } else {
                NSColor::systemBlueColor()
            },
        ),
        "pods" => ("cube.fill", NSColor::systemBlueColor()),
        "services" => ("network", NSColor::systemPurpleColor()),
        "machines" => ("server.rack", NSColor::systemIndigoColor()),
        "activity" => ("chart.xyaxis.line", NSColor::systemGreenColor()),
        _ => ("text.alignleft", NSColor::systemGrayColor()),
    };
    tiles::tile(
        m,
        frame,
        symbol,
        &tint,
        row.is_project() && row.running_count() == 0,
        None,
    )
}

fn badge(row: &Row) -> Option<(String, Retained<NSColor>)> {
    if row.is_project() {
        let n = row.running_count();
        return Some(if n == 0 {
            ("Stopped".into(), NSColor::secondaryLabelColor())
        } else if n == row.member_count() {
            ("Running".into(), NSColor::systemGreenColor())
        } else {
            (
                format!("{n} of {}", row.member_count()),
                NSColor::systemOrangeColor(),
            )
        });
    }
    let c = row.container.as_ref()?;
    let title = match c.health {
        Health::Running if row.project.is_some() => return None,
        Health::Running => "Running",
        Health::Transitional => match c.state.as_str() {
            "paused" => "Paused",
            "created" => "Created",
            "removing" => "Removing",
            _ => "Restarting",
        },
        Health::Failed if c.state == "running" => "Unhealthy",
        Health::Failed => "Failed",
        Health::Stopped => return Some(("Exited".into(), NSColor::secondaryLabelColor())),
    };
    Some((title.into(), health_color(c.health)))
}

fn pill(m: MainThreadMarker, cell: &NSView, title: &str, tint: &NSColor) -> f64 {
    let text = label(m, title, NSRect::default(), 10.);
    text.setFont(Some(&NSFont::systemFontOfSize_weight(10., unsafe {
        NSFontWeightSemibold
    })));
    text.setTextColor(Some(tint));
    text.sizeToFit();
    let w = text.frame().size.width.ceil() + 14.;
    let pill = NSBox::initWithFrame(NSBox::alloc(m), rect(276. - w, 15., w, 18.));
    pill.setBoxType(NSBoxType::Custom);
    pill.setTitlePosition(NSTitlePosition::NoTitle);
    pill.setContentViewMargins(NSSize::new(0., 0.));
    pill.setBorderWidth(0.);
    pill.setCornerRadius(9.);
    pill.setFillColor(&tint.colorWithAlphaComponent(0.16));
    pill.setAutoresizingMask(Mask::ViewMinXMargin);
    text.setAlignment(NSTextAlignment::Center);
    text.setFrame(rect(0., 2., w, 14.));
    if let Some(content) = pill.contentView() {
        content.addSubview(&text)
    }
    cell.addSubview(&pill);
    w + 8.
}

pub(super) fn cell(m: MainThreadMarker, section: &str, row: &Row) -> Retained<NSView> {
    let cell = NSView::initWithFrame(NSView::alloc(m), rect(0., 0., 300., 48.));
    let x = if row.project.is_some() { 34. } else { 22. };
    cell.addSubview(&artwork(m, rect(x, 10., 28., 28.), section, row, false));
    let trailing = badge(row).map_or(0., |(title, tint)| pill(m, &cell, &title, &tint));
    let left = x + 38.;
    let w = 276. - left - trailing;
    let title = row
        .container
        .as_ref()
        .filter(|_| row.project.is_some())
        .map_or(&row.title, |c| &c.service);
    let name = label(m, title, rect(left, 23., w, 18.), 13.);
    name.setFont(Some(&NSFont::systemFontOfSize_weight(13., unsafe {
        NSFontWeightMedium
    })));
    if row.container.as_ref().is_some_and(|c| c.state != "running")
        || row.is_project() && row.running_count() == 0
    {
        name.setTextColor(Some(&NSColor::secondaryLabelColor()));
    }
    cell.addSubview(&name);
    let sub = label(m, &row.subtitle, rect(left, 8., w, 15.), 11.);
    sub.setTextColor(Some(&NSColor::secondaryLabelColor()));
    cell.addSubview(&sub);
    cell.setToolTip(Some(&ns(&format!("{}\n{}", row.title, row.subtitle))));
    cell
}

fn heading(d: &Delegate, row: &Row) {
    let m = d.mtm();
    let actions = &d.ivars().ui.actions;
    let tile = artwork(m, rect(0., 0., 36., 36.), &d.section(), row, true);
    tile.widthAnchor()
        .constraintEqualToConstant(36.)
        .setActive(true);
    tile.heightAnchor()
        .constraintEqualToConstant(36.)
        .setActive(true);
    actions.addArrangedSubview(&tile);
    let title = label(m, &row.title, NSRect::default(), 15.);
    title.setFont(Some(&NSFont::systemFontOfSize_weight(15., unsafe {
        NSFontWeightSemibold
    })));
    title.setSelectable(true);
    let subtitle = if row.is_project() {
        format!(
            "Compose project · {} of {} running",
            row.running_count(),
            row.member_count()
        )
    } else if let Some(c) = &row.container {
        format!(
            "{} · {}",
            c.status,
            row.id.chars().take(12).collect::<String>()
        )
    } else {
        row.subtitle.clone()
    };
    let sub = label(m, &subtitle, NSRect::default(), 11.);
    sub.setTextColor(Some(&NSColor::secondaryLabelColor()));
    let text = NSStackView::new(m);
    text.setOrientation(NSUserInterfaceLayoutOrientation::Vertical);
    text.setAlignment(NSLayoutAttribute::Leading);
    text.setSpacing(1.);
    for field in [&title, &sub] {
        field.setToolTip(Some(&field.stringValue()));
        field.setContentCompressionResistancePriority_forOrientation(
            200.,
            NSLayoutConstraintOrientation::Horizontal,
        );
        text.addArrangedSubview(field)
    }
    text.setContentHuggingPriority_forOrientation(100., NSLayoutConstraintOrientation::Horizontal);
    actions.addArrangedSubview(&text);
}

pub(super) fn action(d: &Delegate, title: &str) -> Retained<NSButton> {
    let b = button(d, title, sel!(resource:));
    let symbol = match title {
        "Start" => "play.fill",
        "Stop" => "stop.fill",
        "Restart" => "arrow.clockwise",
        "Delete" => "trash",
        _ => return b,
    };
    if let Some(image) =
        NSImage::imageWithSystemSymbolName_accessibilityDescription(&ns(symbol), Some(&ns(title)))
    {
        b.setImage(Some(&image));
        b.setImagePosition(NSCellImagePosition::ImageOnly);
        b.setToolTip(Some(&ns(title)));
    }
    b
}

pub(super) fn summary(rows: &[Row]) -> String {
    let mut total = 0;
    let mut running = 0;
    for c in rows.iter().filter_map(|row| row.container.as_ref()) {
        total += 1;
        running += usize::from(c.state == "running");
    }
    match (running, total) {
        (_, 0) => "No containers".into(),
        (0, _) => "None running".into(),
        (r, n) if r == n => format!("{r} running"),
        (r, n) => format!("{r} of {n} running"),
    }
}

#[derive(Clone, Copy)]
pub(super) enum Item {
    Group(&'static str),
    Row(usize),
}

impl Item {
    pub fn row(self, rows: &[Row]) -> Option<&Row> {
        match self {
            Self::Group(_) => None,
            Self::Row(i) => rows.get(i),
        }
    }
}

pub(super) fn items(
    rows: &[Row],
    q: &str,
    hide_system: bool,
    collapsed: &std::collections::HashSet<String>,
) -> Vec<Item> {
    let mut result = Vec::new();
    let mut group = None;
    let mut project_running = false;
    for (i, row) in rows.iter().enumerate() {
        if row.is_project() {
            project_running = row.running_count() > 0;
        }
        if hide_system && system_namespace(&row.id) {
            continue;
        }
        if q.is_empty() && row.project.as_ref().is_some_and(|p| collapsed.contains(p)) {
            continue;
        }
        if !q.is_empty()
            && !(row.title.to_lowercase().contains(q)
                || row.subtitle.to_lowercase().contains(q)
                || row.id.to_lowercase().contains(q)
                || row
                    .project
                    .as_ref()
                    .is_some_and(|p| p.to_lowercase().contains(q))
                || row.container.as_ref().is_some_and(|c| {
                    c.service.to_lowercase().contains(q)
                        || c.image.to_lowercase().contains(q)
                        || c.status.to_lowercase().contains(q)
                }))
        {
            continue;
        }
        if row.container.is_some() || row.is_project() {
            let running = if row.project.is_some() || row.is_project() {
                project_running
            } else {
                row.container.as_ref().is_some_and(|c| c.state == "running")
            };
            if group != Some(running) {
                result.push(Item::Group(if running { "Running" } else { "Stopped" }));
                group = Some(running);
            }
        }
        result.push(Item::Row(i))
    }
    result
}

impl Delegate {
    pub(super) fn update_actions(&self, row: Option<&Row>) {
        let s = self.ivars();
        for v in s.ui.actions.arrangedSubviews().iter() {
            v.removeFromSuperview()
        }
        let Some(row) = row else { return };
        heading(self, row);
        self.browser_controls();
        if self.section() == "pods" && self.tab_name() == "Logs" && !row.pod_containers.is_empty() {
            let picker = NSPopUpButton::initWithFrame_pullsDown(
                NSPopUpButton::alloc(self.mtm()),
                rect(0., 0., 160., 26.),
                false,
            );
            for name in &row.pod_containers {
                picker.addItemWithTitle(&ns(name))
            }
            if row.pod_containers.contains(&s.pod_container.borrow()) {
                picker.selectItemWithTitle(&ns(&s.pod_container.borrow()));
            } else {
                s.pod_container.replace(row.pod_containers[0].clone());
            }
            unsafe {
                picker.setTarget(Some(self));
                picker.setAction(Some(sel!(podContainer:)))
            }
            s.ui.actions.addArrangedSubview(&picker)
        }
        if self.section() == "services" {
            for port in info::service_links(&s.status.borrow(), &row.service_ports) {
                let link = button(self, &format!("Open {port}"), sel!(openPort:));
                link.setTag(port as isize);
                s.ui.actions.addArrangedSubview(&link);
            }
        }
        for title in &row.actions {
            s.ui.actions
                .addArrangedSubview(&resources::action(self, title));
        }
    }
    pub(super) fn list_cell(&self, index: usize) -> Option<Retained<NSView>> {
        let s = self.ivars();
        let m = self.mtm();
        match *s.filtered.borrow().get(index)? {
            Item::Group(title) => {
                let field = label(m, title, rect(0., 0., 200., 30.), 11.);
                field.setFont(Some(&NSFont::systemFontOfSize_weight(11., unsafe {
                    NSFontWeightSemibold
                })));
                field.setTextColor(Some(&NSColor::secondaryLabelColor()));
                let view = NSView::initWithFrame(NSView::alloc(m), rect(0., 0., 200., 30.));
                field.setFrame(rect(8., 3., 184., 16.));
                view.addSubview(&field);
                Some(view)
            }
            Item::Row(i) => {
                let rows = s.rows.borrow();
                let row = rows.get(i)?;
                let view = cell(m, &self.section(), row);
                if row.is_project() && s.filter.borrow().is_empty() {
                    let closed = s.collapsed.borrow().contains(&row.title);
                    let toggle = button(self, "", sel!(toggleProject:));
                    let title = if closed {
                        "Expand project"
                    } else {
                        "Collapse project"
                    };
                    toggle.setImage(
                        NSImage::imageWithSystemSymbolName_accessibilityDescription(
                            &ns(if closed {
                                "chevron.right"
                            } else {
                                "chevron.down"
                            }),
                            Some(&ns(title)),
                        )
                        .as_deref(),
                    );
                    toggle.setIdentifier(Some(&ns(&row.title)));
                    toggle.setToolTip(Some(&ns(title)));
                    toggle.setImagePosition(NSCellImagePosition::ImageOnly);
                    toggle.setSymbolConfiguration(Some(
                        &NSImageSymbolConfiguration::configurationWithPointSize_weight(
                            10.,
                            unsafe { NSFontWeightSemibold },
                        ),
                    ));
                    toggle.setContentTintColor(Some(&NSColor::secondaryLabelColor()));
                    toggle.setBordered(false);
                    toggle.setFrame(rect(1., 13., 18., 22.));
                    view.addSubview(&toggle);
                }
                Some(view)
            }
        }
    }
    pub(super) fn toggle_project(&self, b: &NSButton) {
        let Some(name) = b.identifier().map(|id| id.to_string()) else {
            return;
        };
        let s = self.ivars();
        let mut collapsed = s.collapsed.borrow_mut();
        if !collapsed.remove(&name) {
            collapsed.insert(name);
        }
        drop(collapsed);
        self.filter()
    }

    pub(super) fn is_group(&self, t: &NSTableView, row: isize) -> bool {
        if t == &*self.ivars().ui.sidebar {
            SIDEBAR.get(row as usize).is_some_and(|r| r.1.is_empty())
        } else {
            matches!(
                self.ivars().filtered.borrow().get(row as usize),
                Some(resources::Item::Group(_))
            )
        }
    }
}
