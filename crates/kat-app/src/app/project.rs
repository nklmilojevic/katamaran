use super::*;
use objc2_app_kit::NSAutoresizingMaskOptions as Mask;

impl Delegate {
    pub(super) fn open_service(&self, sender: &NSButton) {
        let Some(id) = sender.identifier().map(|id| id.to_string()) else {
            return;
        };
        let s = self.ivars();
        let Some(project) = self.current().filter(client::Row::is_project) else {
            return;
        };
        if !s
            .rows
            .borrow()
            .iter()
            .any(|r| r.id == id && r.project.as_ref() == Some(&project.title))
        {
            return;
        }
        let collapsed = s.collapsed.borrow_mut().remove(&project.title);
        if collapsed || !s.filter.borrow().is_empty() {
            s.ui.search.setStringValue(&ns(""));
            self.filter();
        }
        let index = s
            .filtered
            .borrow()
            .iter()
            .position(|i| i.row(&s.rows.borrow()).is_some_and(|r| r.id == id));
        if let Some(i) = index {
            s.ui.list
                .selectRowIndexes_byExtendingSelection(&NSIndexSet::indexSetWithIndex(i), false);
            s.ui.list.scrollRowToVisible(i as isize);
        }
    }
    pub(super) fn show_project(&self, project: &client::Row, keep_position: bool) {
        let m = self.mtm();
        let s = self.ivars();
        let body = &s.ui.body;
        let w = body.contentSize().width.max(300.);
        let doc: Retained<info::Document> =
            unsafe { msg_send![info::Document::alloc(m),initWithFrame:rect(0.,0.,w,10.)] };
        doc.setAutoresizingMask(Mask::ViewWidthSizable);
        let mut y = 6.;
        let count = project.member_count().min(256);
        let services = group(m, &doc, "Services", &mut y, w, count);
        if let Some(content) = services.contentView() {
            for (i, row) in s
                .rows
                .borrow()
                .iter()
                .filter(|r| r.project.as_ref() == Some(&project.title))
                .take(count)
                .enumerate()
            {
                let Some(c) = &row.container else { continue };
                let top = 8. + 42. * (count - i - 1) as f64;
                key(m, &content, &c.service, top + 8.);
                content.addSubview(&tiles::image(
                    m,
                    rect(114., top + 7., 22., 22.),
                    &c.image,
                    c.state != "running",
                    Some(&resources::health_color(c.health)),
                ));
                let link = button(self, &row.title, sel!(selectService:));
                link.setIdentifier(Some(&ns(&row.id)));
                link.setBordered(false);
                link.setContentTintColor(Some(&NSColor::linkColor()));
                link.setAlignment(NSTextAlignment::Left);
                link.setFrame(rect(144., top + 16., w - 158., 20.));
                link.setAutoresizingMask(Mask::ViewWidthSizable);
                link.setToolTip(Some(&ns(&row.title)));
                content.addSubview(&link);
                let status = label(m, &c.status, rect(144., top, w - 158., 16.), 11.);
                status.setTextColor(Some(&NSColor::secondaryLabelColor()));
                status.setToolTip(Some(&ns(&c.status)));
                content.addSubview(&status);
            }
        }
        if count < project.member_count() {
            doc.addSubview(&label(
                m,
                "Additional services are available in the list.",
                rect(4., y, w - 8., 20.),
                12.,
            ));
            y += 26.;
        }
        let n = project.project_paths.len();
        if n > 0 {
            let paths = group(m, &doc, "Project", &mut y, w, n);
            if let Some(content) = paths.contentView() {
                for (i, (title, path)) in project.project_paths.iter().enumerate() {
                    let top = 16. + 42. * (n - i - 1) as f64;
                    key(m, &content, title, top);
                    let value = label(
                        m,
                        &path.replace('\n', ", "),
                        rect(114., top, w - 126., 20.),
                        12.,
                    );
                    value.setFont(Some(&NSFont::monospacedSystemFontOfSize_weight(12., 0.)));
                    value.setToolTip(Some(&ns(path)));
                    value.setSelectable(true);
                    content.addSubview(&value);
                }
            }
        }
        doc.setFrameSize(NSSize::new(w, y));
        let origin = body.contentView().bounds().origin;
        body.setDocumentView(Some(&doc));
        if keep_position {
            doc.scrollPoint(origin);
        }
    }
}

fn group(
    m: MainThreadMarker,
    doc: &NSView,
    title: &str,
    y: &mut f64,
    w: f64,
    count: usize,
) -> Retained<NSBox> {
    let label = label(m, title, rect(4., *y, w - 8., 22.), 13.);
    label.setFont(Some(&NSFont::systemFontOfSize_weight(13., unsafe {
        NSFontWeightSemibold
    })));
    doc.addSubview(&label);
    *y += 26.;
    let h = 42. * count as f64 + 8.;
    let panel = info::panel(m, *y, w, h);
    doc.addSubview(&panel);
    *y += h + 18.;
    panel
}
fn key(m: MainThreadMarker, content: &NSView, title: &str, y: f64) {
    let name = label(m, title, rect(12., y, 94., 20.), 13.);
    name.setToolTip(Some(&ns(title)));
    name.setTextColor(Some(&NSColor::secondaryLabelColor()));
    name.setAutoresizingMask(Mask::ViewMaxXMargin);
    content.addSubview(&name);
}
