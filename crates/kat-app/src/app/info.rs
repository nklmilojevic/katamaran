use super::*;
use objc2_app_kit::NSAutoresizingMaskOptions as Mask;
use objc2_foundation::NSURL;
use std::net::Ipv4Addr;

define_class!(
    #[unsafe(super=NSView)]
    #[thread_kind=MainThreadOnly]
    pub(super) struct Document;
    impl Document{
        #[unsafe(method(isFlipped))]
        fn flipped(&self)->bool{true}
    }
);

pub(super) fn service_links(status: &Value, ports: &[u16]) -> Vec<u16> {
    ports
        .iter()
        .copied()
        .filter(|port| {
            status["ports"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|entry| entry["port"] == *port && entry["proto"] == "tcp")
                && host(status, *port).is_some()
        })
        .take(3)
        .collect()
}
fn host(status: &Value, port: u16) -> Option<String> {
    let record = |v: &&Value| {
        v["port"] == port
            && v["proto"]
                .as_str()
                .is_some_and(|p| p.eq_ignore_ascii_case("tcp"))
    };
    if port == 0
        || status["port_errors"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|v| record(&v))
    {
        return None;
    }
    let addresses = status["ports"]
        .as_array()
        .into_iter()
        .flatten()
        .find(record)
        .and_then(|v| v["addresses"].as_array());
    let Some(addresses) = addresses.filter(|v| !v.is_empty()) else {
        return Some("localhost".into());
    };
    if addresses.iter().any(|v| v == "127.0.0.1") {
        return Some("localhost".into());
    }
    addresses
        .iter()
        .filter_map(Value::as_str)
        .filter_map(|s| s.parse::<Ipv4Addr>().ok())
        .find(|ip| !ip.is_unspecified() && !ip.is_multicast() && !ip.is_broadcast())
        .map(|ip| ip.to_string())
}

pub(super) fn panel(m: MainThreadMarker, y: f64, w: f64, h: f64) -> Retained<NSBox> {
    let panel = NSBox::initWithFrame(NSBox::alloc(m), rect(0., y, w, h));
    panel.setBoxType(NSBoxType::Custom);
    panel.setTitlePosition(NSTitlePosition::NoTitle);
    panel.setContentViewMargins(NSSize::new(0., 0.));
    panel.setBorderWidth(1.);
    panel.setBorderColor(&NSColor::separatorColor());
    panel.setCornerRadius(10.);
    panel.setFillColor(&NSColor::controlBackgroundColor());
    panel.setAutoresizingMask(Mask::ViewWidthSizable);
    panel
}

impl Delegate {
    pub(super) fn open_port(&self, button: &NSButton) {
        let Ok(port) = u16::try_from(button.tag()) else {
            return;
        };
        let status = self.ivars().status.borrow();
        let valid = match self.section().as_str() {
            "services" => self
                .current()
                .is_some_and(|row| service_links(&status, &row.service_ports).contains(&port)),
            "containers" => self
                .ivars()
                .info
                .borrow()
                .as_ref()
                .is_some_and(|(groups, _, _)| {
                    groups
                        .iter()
                        .flat_map(|group| &group.rows)
                        .any(|row| row.port == Some(port))
                }),
            _ => false,
        };
        if valid
            && let Some(host) = host(&status, port)
            && let Some(url) = NSURL::URLWithString(&ns(&format!("http://{host}:{port}/")))
        {
            NSWorkspace::sharedWorkspace().openURL(&url);
        }
    }

    pub(super) fn show_info(&self, groups: Vec<client::InfoGroup>) {
        let s = self.ivars();
        let m = self.mtm();
        let status = s.status.borrow();
        let snapshot = (
            groups,
            status["ports"].clone(),
            status["port_errors"].clone(),
        );
        if s.info.borrow().as_ref() == Some(&snapshot) {
            return;
        }
        let body = &s.ui.body;
        let w = body.contentSize().width.max(300.);
        let doc: Retained<Document> =
            unsafe { msg_send![Document::alloc(m),initWithFrame:rect(0.,0.,w,10.)] };
        doc.setAutoresizingMask(Mask::ViewWidthSizable);
        let mut y = 6.;
        for group in &snapshot.0 {
            if group.rows.is_empty() {
                continue;
            }
            let heading = label(m, &group.title, rect(4., y, w - 8., 22.), 13.);
            heading.setFont(Some(&NSFont::boldSystemFontOfSize(13.)));
            doc.addSubview(&heading);
            y += 26.;
            let count = group.rows.len().min(128);
            let h = 34. * count as f64 + 8.;
            let panel = panel(m, y, w, h);
            doc.addSubview(&panel);
            let Some(content) = panel.contentView() else {
                continue;
            };
            for (i, row) in group.rows.iter().take(count).enumerate() {
                let top = h - 33. - 34. * i as f64;
                let key = label(m, &row.label, rect(12., top, 120., 20.), 13.);
                key.setToolTip(Some(&ns(&row.label)));
                key.setAutoresizingMask(Mask::ViewMaxXMargin);
                key.setTextColor(Some(&NSColor::secondaryLabelColor()));
                content.addSubview(&key);
                let bounds = rect(142., top, w - 156., 20.);
                if let Some(port) = row.port
                    && let Some(host) = host(&status, port)
                {
                    let link = button(self, &format!("{host}:{}", row.value), sel!(openPort:));
                    link.setBordered(false);
                    link.setTag(port as isize);
                    link.setContentTintColor(Some(&NSColor::linkColor()));
                    link.setAlignment(NSTextAlignment::Left);
                    link.setFrame(bounds);
                    link.setAutoresizingMask(Mask::ViewWidthSizable);
                    content.addSubview(&link);
                } else {
                    let text = if row.port.is_some() {
                        format!("{}  ·  Not forwarded", row.value)
                    } else {
                        row.value.clone()
                    };
                    let value = label(m, &text, bounds, 13.);
                    value.setSelectable(true);
                    value.setToolTip(Some(&ns(&text)));
                    content.addSubview(&value);
                }
            }
            y += h + 18.;
            if count < group.rows.len() {
                doc.addSubview(&label(
                    m,
                    "See Inspect for additional entries.",
                    rect(4., y, w - 8., 20.),
                    12.,
                ));
                y += 26.;
            }
        }
        doc.setFrameSize(NSSize::new(w, y));
        body.setDocumentView(Some(&doc));
        s.info.replace(Some(snapshot));
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn service_links_require_a_current_forward_without_errors() {
        let mut status = json!({"ports":[{"proto":"tcp","port":30001}]});
        assert_eq!(service_links(&status, &[30001]), [30001]);
        assert!(service_links(&status, &[30002]).is_empty());
        status["port_errors"] = status["ports"].clone();
        assert!(service_links(&status, &[30001]).is_empty());
        assert!(service_links(&json!({}), &[30001]).is_empty());
    }

    #[test]
    fn links_prefer_localhost_and_accept_daemon_aliases() {
        let mut v =
            json!({"ports":[{"proto":"TCP","port":8080,"addresses":["127.0.0.8","127.0.0.1"]}]});
        assert_eq!(host(&v, 8080).as_deref(), Some("localhost"));
        v["ports"][0]["addresses"] = json!(["127.0.0.8"]);
        assert_eq!(host(&v, 8080).as_deref(), Some("127.0.0.8"));
        v["ports"][0]["addresses"] = json!(["172.16.1.200"]);
        assert_eq!(host(&v, 8080).as_deref(), Some("172.16.1.200"));
        v["ports"][0]["addresses"] = json!(["evil.example", "0.0.0.0"]);
        assert_eq!(host(&v, 8080), None);
        v["port_errors"] = json!([{"proto":"tcp","port":123}]);
        assert_eq!(host(&v, 123), None);
    }
}
