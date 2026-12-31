use super::*;
use objc2_foundation::NSURL;
use std::path::PathBuf;

enum ResultView {
    Folders(Vec<String>),
    Copy(String),
    Reveal(PathBuf),
}
type Pending = (u64, Receiver<anyhow::Result<ResultView>>);

#[derive(Default)]
pub(super) struct Browser {
    resource: RefCell<Option<(String, String)>>,
    path: RefCell<Vec<String>>,
    pending: RefCell<Option<Pending>>,
}

impl Delegate {
    pub(super) fn subdirs(&self) -> Vec<String> {
        self.ivars().browser.path.borrow().clone()
    }

    pub(super) fn browser_controls(&self) {
        let s = self.ivars();
        let Some(row) = self.current() else { return };
        let key = (self.section(), row.id);
        if s.browser.resource.borrow().as_ref() != Some(&key) {
            s.browser.resource.replace(Some(key));
            s.browser.path.borrow_mut().clear();
        }
        let add = |title: &str| {
            s.ui.actions
                .addArrangedSubview(&button(self, title, sel!(resource:)))
        };
        if self.tab_name() == "Files" {
            if !s.browser.path.borrow().is_empty() {
                add("Up");
            }
            add("Open Folder…");
            add("Show in Finder");
        } else if self.section() == "builds" {
            add("Copy Command…");
            add("Show Dockerfile");
        }
    }

    fn choose(&self, title: &str, options: &[String]) -> Option<usize> {
        if options.is_empty() {
            self.alert(title, "No subfolders in this directory.")
                .runModal();
            return None;
        }
        let picker = NSPopUpButton::initWithFrame_pullsDown(
            NSPopUpButton::alloc(self.mtm()),
            rect(0., 0., 320., 30.),
            false,
        );
        picker.addItemsWithTitles(&NSArray::from_retained_slice(
            &options.iter().map(|s| ns(s)).collect::<Vec<_>>(),
        ));
        let alert = self.alert(title, "");
        alert.setAccessoryView(Some(&picker));
        alert.addButtonWithTitle(&ns("OK"));
        alert.addButtonWithTitle(&ns("Cancel"));
        if alert.runModal() == 1000 {
            usize::try_from(picker.indexOfSelectedItem()).ok()
        } else {
            None
        }
    }

    pub(super) fn browser_action(&self, action: &str) -> bool {
        let s = self.ivars();
        if !matches!(
            action,
            "Up" | "Open Folder…" | "Copy Command…" | "Show Dockerfile"
        ) {
            return false;
        }
        if action == "Up" {
            s.browser.path.borrow_mut().pop();
            self.display();
            return true;
        }
        let Some(row) = self.current() else {
            return true;
        };
        if s.browser.pending.borrow().is_some() {
            NSBeep();
            return true;
        }
        let generation = s.generation.get();
        let rx = match action {
            "Open Folder…" => {
                let section = self.section();
                let path = self.subdirs();
                background(move || {
                    client::folders(&section, &row.title, &path).map(ResultView::Folders)
                })
            }
            "Copy Command…" => {
                let Some(index) = self.choose(
                    "Copy Command",
                    &["Rebuild".into(), "Inspect".into(), "Logs".into()],
                ) else {
                    return true;
                };
                let Some(&kind) = ["build", "inspect", "logs"].get(index) else {
                    return true;
                };
                background(move || client::build_command(&row.id, kind).map(ResultView::Copy))
            }
            _ => background(move || client::dockerfile(&row.id).map(ResultView::Reveal)),
        };
        s.browser.pending.replace(Some((generation, rx)));
        true
    }

    pub(super) fn poll_browser(&self) {
        let s = self.ivars();
        let result = s
            .browser
            .pending
            .borrow()
            .as_ref()
            .map(|(g, rx)| (*g, rx.try_recv()));
        let Some((generation, result)) = result else {
            return;
        };
        if matches!(result, Err(mpsc::TryRecvError::Empty)) {
            return;
        }
        s.browser.pending.take();
        if generation != s.generation.get() {
            return;
        }
        let Ok(result) = result else { return };
        match result {
            Err(e) => {
                self.alert("Katamaran", &format!("{e:#}")).runModal();
            }
            Ok(ResultView::Folders(names)) => {
                if let Some(i) = self.choose("Open Folder", &names)
                    && generation == s.generation.get()
                    && let Some(name) = names.get(i)
                {
                    s.browser.path.borrow_mut().push(name.clone());
                    self.display();
                }
            }
            Ok(ResultView::Copy(command)) => {
                let board = NSPasteboard::generalPasteboard();
                board.clearContents();
                board.setString_forType(&ns(&command), unsafe { NSPasteboardTypeString });
            }
            Ok(ResultView::Reveal(path)) => {
                let url = NSURL::fileURLWithPath(&ns(&path.to_string_lossy()));
                NSWorkspace::sharedWorkspace()
                    .activateFileViewerSelectingURLs(&NSArray::from_retained_slice(&[url]));
            }
        }
    }
}
