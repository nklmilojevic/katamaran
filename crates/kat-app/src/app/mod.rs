use crate::{client, daemon, rpc, terminal, updater};
use objc2::{
    DefinedClass, MainThreadOnly, define_class, msg_send, rc::Retained, runtime::ProtocolObject,
    sel,
};
use objc2_app_kit::*;
use objc2_foundation::{
    MainThreadMarker, NSArray, NSIndexSet, NSNotification, NSObject, NSObjectProtocol, NSPoint,
    NSRect, NSSize, NSString, NSTimer, NSUserDefaults,
};
use serde_json::{Value, json};
use std::{
    cell::{Cell, RefCell},
    sync::mpsc::{self, Receiver},
    time::{Duration, Instant},
};
mod files;
mod info;
mod logs;
mod menu;
mod settings;
pub(crate) mod snapshot;
mod status;
mod ui;
use ui::*;

struct State {
    ui: Ui,
    browser: files::Browser,
    logs: RefCell<logs::Logs>,
    pod_container: RefCell<String>,
    info: RefCell<Option<(Vec<client::InfoGroup>, Value, Value)>>,
    auto_selected: Cell<bool>,
    namespace_filter: Cell<bool>,
    settings: RefCell<Option<settings::Settings>>,
    section: Cell<usize>,
    rows: RefCell<Vec<client::Row>>,
    filtered: RefCell<Vec<usize>>,
    selected: RefCell<Option<String>>,
    filter: RefCell<String>,
    changing: Cell<bool>,
    refresh: Cell<Instant>,
    generation: Cell<u64>,
    requests: RefCell<Vec<(u64, Receiver<Snapshot>)>>,
    menu_open: Cell<bool>,
    status_refresh: Cell<Instant>,
    status_request: RefCell<Option<Receiver<Value>>>,
    pending_upgrade: RefCell<Option<String>>,
    action: RefCell<Option<Receiver<anyhow::Result<String>>>>,
    terminal: RefCell<Option<Retained<NSView>>>,
    status: RefCell<Value>,
    finder: RefCell<Option<Receiver<anyhow::Result<std::path::PathBuf>>>>,
}
struct Snapshot {
    generation: u64,
    rows: anyhow::Result<Vec<client::Row>>,
    detail: Option<anyhow::Result<String>>,
    info: Option<Vec<client::InfoGroup>>,
    socket: Option<anyhow::Result<std::path::PathBuf>>,
}

define_class!(
    #[unsafe(super=NSObject)]
    #[thread_kind=MainThreadOnly]
    #[ivars=State]
    struct Delegate;
    unsafe impl NSObjectProtocol for Delegate {}
    unsafe impl NSApplicationDelegate for Delegate {
        #[unsafe(method(applicationShouldTerminate:))]
        fn should_terminate(&self,_:&NSApplication)->NSApplicationTerminateReply{terminal::terminate()}
        #[unsafe(method(applicationDidFinishLaunching:))]
        fn launch(&self,_:&NSNotification){self.start()}
        #[unsafe(method(applicationShouldHandleReopen:hasVisibleWindows:))]
        fn reopen(&self,_:&NSApplication,_:bool)->bool{self.ivars().ui.show();true}
    }
    unsafe impl NSMenuDelegate for Delegate{
        #[unsafe(method(menuWillOpen:))]
        fn on_menu(&self,_:&NSMenu){
            self.ivars().menu_open.set(true);
            self.ivars().status_refresh.set(Instant::now());
            self.update_menu()
        }
        #[unsafe(method(menuDidClose:))]
        fn off_menu(&self,_:&NSMenu){self.ivars().menu_open.set(false)}
    }
    unsafe impl NSWindowDelegate for Delegate{
        #[unsafe(method(windowWillClose:))]
        fn closing(&self,_:&NSNotification){
            NSApplication::sharedApplication(self.mtm()).setActivationPolicy(NSApplicationActivationPolicy::Accessory);
            if let Some(view) = self.ivars().terminal.take() {
                view.removeFromSuperview()
            }
            self.invalidate();
            terminal::close_all()
        }
    }
    unsafe impl NSControlTextEditingDelegate for Delegate {}
    unsafe impl NSTableViewDataSource for Delegate{
        #[unsafe(method(numberOfRowsInTableView:))]
        fn count(&self,t:&NSTableView)->isize{
            let s=self.ivars();
            if t==&*s.ui.sidebar{SIDEBAR.len() as isize}else{s.filtered.borrow().len() as isize}
        }
    }
    unsafe impl NSTableViewDelegate for Delegate {
        #[unsafe(method_id(tableView:viewForTableColumn:row:))]
        fn cell(&self,t:&NSTableView,_:Option<&NSTableColumn>,row:isize)->Option<Retained<NSView>>{
            let s=self.ivars();
            if t==&*s.ui.sidebar{side_cell(self.mtm(),row as usize)}else{
            s.filtered.borrow().get(row as usize).and_then(|i|s.rows.borrow().get(*i).map(|r|resource_cell(self.mtm(),r)))}
        }
        #[unsafe(method(tableView:isGroupRow:))]
        fn group(&self,t:&NSTableView,row:isize)->bool{
            t==&*self.ivars().ui.sidebar && SIDEBAR.get(row as usize).is_some_and(|r|r.1.is_empty())
        }
        #[unsafe(method(tableView:shouldSelectRow:))]
        fn selectable(&self,t:&NSTableView,row:isize)->bool{t!=&*self.ivars().ui.sidebar || SIDEBAR.get(row as usize).is_some_and(|r|!r.1.is_empty())}
        #[unsafe(method(tableViewSelectionDidChange:))]
        fn changed(&self,_:&NSNotification){self.selection_changed()}
    }
    unsafe impl NSToolbarDelegate for Delegate{
        #[unsafe(method_id(toolbarDefaultItemIdentifiers:))]
        fn defaults(&self,_:&NSToolbar)->Retained<NSArray<NSString>>{
            self.toolbar_ids()
        }
        #[unsafe(method_id(toolbarAllowedItemIdentifiers:))]
        fn allowed(&self,_:&NSToolbar)->Retained<NSArray<NSString>>{self.toolbar_ids()}
        #[unsafe(method_id(toolbar:itemForItemIdentifier:willBeInsertedIntoToolbar:))]
        fn item(&self,_:&NSToolbar,id:&NSString,_:bool)->Option<Retained<NSToolbarItem>>{
            let item=if id.to_string()=="separator"{
                Retained::into_super(NSTrackingSeparatorToolbarItem::trackingSeparatorToolbarItemWithIdentifier_splitView_dividerIndex(id,&self.ivars().ui.split.splitView(),1))
            }else if id.to_string()=="search"{
                let search=NSSearchToolbarItem::initWithItemIdentifier(NSSearchToolbarItem::alloc(self.mtm()),id);
                search.setSearchField(&self.ivars().ui.search);
                search.setPreferredWidthForSearchField(180.);
                Retained::into_super(search)
            }else{NSToolbarItem::initWithItemIdentifier(NSToolbarItem::alloc(self.mtm()),id)};
            let ui=&self.ivars().ui;
            match id.to_string().as_str(){
                "search"=>(),
                "tabs"=>item.setView(Some(&ui.tabs)),
                "more"=>{
                    item.setImage(NSImage::imageWithSystemSymbolName_accessibilityDescription(&ns("ellipsis.circle"),Some(&ns("More"))).as_deref());
                    unsafe{item.setTarget(Some(self));item.setAction(Some(sel!(more:)))}
                },
                _=>(),
            };

            matches!(id.to_string().as_str(),"separator"|"search"|"tabs"|"more").then_some(item)
        }
    }
    impl Delegate{
        #[unsafe(method(podContainer:))]
        fn pod(&self,picker:&NSPopUpButton){
            if let Some(name)=picker.titleOfSelectedItem(){
                self.ivars().pod_container.replace(name.to_string());self.invalidate();
            }
        }
        #[unsafe(method(openPort:))]
        fn port(&self,b:&NSButton){self.open_port(b)}
        #[unsafe(method(setting:))]
        fn setting(&self,control:&NSControl){self.change_setting(control)}
        #[unsafe(method(preference:))]
        fn preference(&self,b:&NSButton){self.menu_command(b.tag())}
        #[unsafe(method(power:))]
        fn power(&self,sender:&NSButton){
            if sender.title().to_string()=="Turn On"{self.menu_command(6);return}
            let tag=match self.ivars().status.borrow()["state"].as_str(){Some("running")=>4,Some("error")=>5,_=>3};
            self.menu_command(tag)
        }
        #[unsafe(method(tick:))]
        fn tick(&self,_:&NSTimer){self.poll()}
        #[unsafe(method(tab:))]
        fn tab(&self,_:&NSSegmentedControl){self.display()}
        #[unsafe(method(resource:))]
        fn resource(&self,b:&NSButton){self.resource_action(b.title().to_string())}
        #[unsafe(method(command:))]
        fn command(&self,item:&NSMenuItem){self.menu_command(item.tag())}
        #[unsafe(method(more:))]
        fn more(&self,_:&NSToolbarItem){self.section_action()}
    }
);

fn system_namespace(id: &str) -> bool {
    matches!(
        id.split_once('/'),
        Some(("kube-system" | "kube-public" | "kube-node-lease", _))
    )
}

fn background<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Receiver<T> {
    let (tx, rx) = mpsc::sync_channel(1);
    let _ = std::thread::Builder::new()
        .name("kat-app".into())
        .spawn(move || {
            let _ = tx.send(work());
        });
    rx
}

impl Delegate {
    fn toolbar_ids(&self) -> Retained<NSArray<NSString>> {
        unsafe {
            NSArray::from_slice(&[
                NSToolbarToggleSidebarItemIdentifier,
                NSToolbarSidebarTrackingSeparatorItemIdentifier,
                NSToolbarFlexibleSpaceItemIdentifier,
                &ns("more"),
                &ns("search"),
                &ns("separator"),
                NSToolbarFlexibleSpaceItemIdentifier,
                &ns("tabs"),
            ])
        }
    }
    fn start(&self) {
        let s = self.ivars();
        let m = self.mtm();
        s.ui.install(self);
        let smoke = std::env::args().any(|a| a == "--smoke-test");
        let snapshot = snapshot::option("--snapshot").is_some();
        if !smoke && !snapshot {
            updater::start(m)
        }
        self.menus();
        let saved = NSUserDefaults::standardUserDefaults()
            .stringForKey(&ns("mainSection"))
            .map(|s| s.to_string())
            .unwrap_or_default();
        let index = SIDEBAR
            .iter()
            .position(|(name, symbol)| !symbol.is_empty() && name.eq_ignore_ascii_case(&saved))
            .unwrap_or(1);
        s.ui.sidebar
            .selectRowIndexes_byExtendingSelection(&NSIndexSet::indexSetWithIndex(index), false);
        self.selection_changed();
        self.refresh_status(None);
        if !status::login_launch() && !std::env::args().any(|a| a == "--background") {
            s.ui.show()
        }
        if smoke {
            snapshot::smoke(self)
        } else if snapshot {
            snapshot::run(self)
        } else {
            self.setup()
        }
        self.schedule();
    }
    fn section(&self) -> String {
        SIDEBAR[self.ivars().section.get()].0.to_ascii_lowercase()
    }
    fn selection_changed(&self) {
        let s = self.ivars();
        if s.changing.get() {
            return;
        }
        let i = s.ui.sidebar.selectedRow() as usize;
        if let Some(&(name, symbol)) = SIDEBAR.get(i)
            && !symbol.is_empty()
            && i != s.section.get()
        {
            s.section.set(i);
            s.ui.window.setTitle(&ns(name));
            if !std::env::args().any(|a| matches!(a.as_str(), "--smoke-test" | "--snapshot")) {
                unsafe {
                    NSUserDefaults::standardUserDefaults()
                        .setObject_forKey(Some(&ns(&self.section())), &ns("mainSection"))
                }
            }
            s.ui.search.setStringValue(&ns(""));
            s.rows.borrow_mut().clear();
            s.selected.replace(None);
            self.filter();
            let tabs: &[&str] = match name {
                "Containers" => &["Info", "Stats", "Logs", "Terminal", "Files", "Inspect"],
                "Volumes" => &["Info", "Files"],
                "Pods" => &["Info", "Logs"],
                "Builds" => &["Info", "Inspect", "Logs"],
                _ => &["Info"],
            };
            s.ui.tabs.setSegmentCount(tabs.len() as isize);
            for (i, title) in tabs.iter().enumerate() {
                let i = i as isize;
                let symbol = match *title {
                    "Stats" => "chart.xyaxis.line",
                    "Logs" => "text.alignleft",
                    "Terminal" => "apple.terminal",
                    "Files" => "folder",
                    "Inspect" => "curlybraces",
                    _ => "info.circle",
                };
                s.ui.tabs.setToolTip_forSegment(Some(&ns(title)), i);
                s.ui.tabs.setImage_forSegment(
                    NSImage::imageWithSystemSymbolName_accessibilityDescription(
                        &ns(symbol),
                        Some(&ns(title)),
                    )
                    .as_deref(),
                    i,
                );
                s.ui.tabs.setWidth_forSegment(34., i);
            }
            s.ui.tabs.setSelectedSegment(0);
            s.ui.tabs.setHidden(tabs.len() == 1);
            s.ui.tabs.sizeToFit();
            self.display();
            return;
        }
        let next = s
            .filtered
            .borrow()
            .get(s.ui.list.selectedRow() as usize)
            .and_then(|i| s.rows.borrow().get(*i).map(|r| r.id.clone()));
        if next != *s.selected.borrow() {
            s.selected.replace(next);
            s.ui.tabs.setSelectedSegment(0);
            self.display()
        }
    }
    fn filter(&self) {
        let s = self.ivars();
        let q = s.ui.search.stringValue().to_string().to_lowercase();
        let hide_system =
            !s.namespace_filter.get() && matches!(self.section().as_str(), "pods" | "services");
        let matches: Vec<_> = s
            .rows
            .borrow()
            .iter()
            .enumerate()
            .filter(|(_, r)| !hide_system || !system_namespace(&r.id))
            .filter(|(_, r)| {
                q.is_empty()
                    || r.title.to_lowercase().contains(&q)
                    || r.subtitle.to_lowercase().contains(&q)
                    || r.id.to_lowercase().contains(&q)
                    || r.project
                        .as_ref()
                        .is_some_and(|v| v.to_lowercase().contains(&q))
            })
            .map(|(i, _)| i)
            .collect();
        s.filter.replace(q);
        let selected = matches
            .iter()
            .position(|i| Some(&s.rows.borrow()[*i].id) == s.selected.borrow().as_ref());
        s.filtered.replace(matches);
        s.changing.set(true);
        s.ui.list.reloadData();
        if let Some(i) = selected {
            s.ui.list
                .selectRowIndexes_byExtendingSelection(&NSIndexSet::indexSetWithIndex(i), false)
        } else {
            unsafe { s.ui.list.deselectAll(None) }
        }
        s.changing.set(false);
        self.selection_changed()
    }
    fn current(&self) -> Option<client::Row> {
        let s = self.ivars();
        let selected = s.selected.borrow();
        s.rows
            .borrow()
            .iter()
            .find(|r| Some(&r.id) == selected.as_ref())
            .cloned()
    }
    fn tab_name(&self) -> String {
        let t = &self.ivars().ui.tabs;
        let i = t.selectedSegment();
        if i < 0 {
            return String::new();
        }
        t.toolTipForSegment(i)
            .map(|s| s.to_string())
            .unwrap_or_default()
    }
    fn display(&self) {
        let s = self.ivars();
        s.logs.borrow_mut().stop();
        if let Some(v) = s.terminal.take() {
            v.removeFromSuperview()
        }
        if s.info.take().is_some() {
            s.ui.body.setDocumentView(Some(&s.ui.text))
        }
        s.ui.body.setHidden(s.selected.borrow().is_none());
        s.ui.placeholder.setHidden(s.selected.borrow().is_some());
        for v in s.ui.actions.arrangedSubviews().iter() {
            v.removeFromSuperview()
        }
        for i in 1..s.ui.tabs.segmentCount() {
            let enabled = self.current().is_some_and(|r| {
                !r.is_project()
                    && (self.section() != "containers"
                        || !matches!(i, 1 | 3 | 4)
                        || r.actions.iter().any(|a| a == "Stop"))
            });
            s.ui.tabs.setEnabled_forSegment(enabled, i);
            if !enabled && s.ui.tabs.selectedSegment() == i {
                s.ui.tabs.setSelectedSegment(0)
            }
        }
        if let Some(row) = self.current() {
            let heading = label(self.mtm(), &row.title, rect(0., 0., 130., 24.), 16.);
            heading.setFont(Some(&NSFont::boldSystemFontOfSize(16.)));
            heading.setToolTip(Some(&ns(&row.title)));
            s.ui.actions.addArrangedSubview(&heading);
            self.browser_controls();
            if self.section() == "pods"
                && self.tab_name() == "Logs"
                && !row.pod_containers.is_empty()
            {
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
                    .addArrangedSubview(&button(self, title, sel!(resource:)));
            }
            s.ui.text.setString(&ns(if self.tab_name() == "Info" {
                &row.detail
            } else {
                "Loading…"
            }))
        } else {
            s.ui.text.setString(&ns("No Selection"))
        }
        self.invalidate()
    }
    fn log_source(&self, section: &str) -> Option<client::logs::Source> {
        let id = self.ivars().selected.borrow();
        match section {
            "logs" => Some(client::logs::Source::System(id.clone()?)),
            "containers" if self.tab_name() == "Logs" => {
                Some(client::logs::Source::Container(id.clone()?))
            }
            _ => None,
        }
    }
    fn invalidate(&self) {
        let s = self.ivars();
        s.generation.set(s.generation.get() + 1);
        s.refresh.set(Instant::now());
    }
    fn poll(&self) {
        let s = self.ivars();
        self.finish_action();
        self.poll_browser();
        let result = s.finder.borrow().as_ref().map(Receiver::try_recv);
        if let Some(Ok(r)) = result {
            s.finder.take();
            match r {
                Ok(path) => {
                    NSWorkspace::sharedWorkspace()
                        .selectFile_inFileViewerRootedAtPath(None, &ns(&path.to_string_lossy()));
                }
                Err(e) => s.ui.text.setString(&ns(&e.to_string())),
            }
        }
        let visible = s.ui.window.isVisible()
            && !s.ui.window.isMiniaturized()
            && !NSApplication::sharedApplication(self.mtm()).isHidden();
        self.poll_status(visible);
        let interest = if visible {
            self.section()
        } else {
            String::new()
        };
        if let Some(source) = self.log_source(&interest) {
            s.logs.borrow_mut().poll(source, &s.ui.text)
        } else {
            s.logs.borrow_mut().stop()
        }
        if client::kubernetes_interest(&interest) {
            s.refresh.set(Instant::now())
        }
        terminal::set_visible(visible);
        if !visible {
            return;
        }
        if s.ui.search.stringValue().to_string().to_lowercase() != *s.filter.borrow() {
            self.filter();
            self.refresh_status(None)
        }
        let mut ready = None;
        s.requests
            .borrow_mut()
            .retain(|(_, rx)| match rx.try_recv() {
                Ok(snapshot) => {
                    if snapshot.generation == s.generation.get() {
                        ready = Some(snapshot)
                    }
                    false
                }
                Err(mpsc::TryRecvError::Empty) => true,
                Err(mpsc::TryRecvError::Disconnected) => false,
            });
        if let Some(snapshot) = ready {
            self.apply(snapshot)
        }
        if s.requests.borrow().len() >= 4
            || s.requests
                .borrow()
                .iter()
                .any(|(g, _)| *g == s.generation.get())
        {
            return;
        }
        if Instant::now() < s.refresh.get() {
            return;
        }
        let interval = if self.tab_name() == "Logs" && self.section() != "containers" {
            1
        } else {
            3
        };
        s.refresh
            .set(Instant::now() + Duration::from_secs(interval));
        let generation = s.generation.get();
        let section = self.section();
        let selected = s.selected.borrow().clone();
        let title = self.current().map(|r| r.title).unwrap_or_default();
        let tab = self.tab_name();
        let subdirs = self.subdirs();
        let pod = s.pod_container.borrow().clone();
        let open = tab == "Terminal" && s.terminal.borrow().is_none() && selected.is_some();
        s.requests.borrow_mut().push((
            generation,
            background(move || {
                let rows = client::list(&section, selected.as_deref());
                let detail = selected.as_ref().and_then(|id| match tab.as_str() {
                    "Stats" => Some(client::stats(id)),
                    "Files" => Some(client::files(&section, &title, &subdirs)),
                    "Logs" if section == "pods" && !pod.is_empty() => {
                        Some(client::pod_logs(id, &pod))
                    }
                    "Logs" if section != "containers" => Some(client::logs(&section, id)),
                    "Inspect" => Some(client::inspect(&section, id)),
                    _ => None,
                });
                let info = selected
                    .as_deref()
                    .filter(|id| tab == "Info" && section == "containers" && !id.contains('/'))
                    .and_then(|id| client::container_info(id).ok())
                    .filter(|g| !g.is_empty());
                Snapshot {
                    generation,
                    rows,
                    detail,
                    info,
                    socket: open.then(client::docker_socket),
                }
            }),
        ));
    }
    fn apply(&self, snap: Snapshot) {
        let s = self.ivars();

        let rows = match snap.rows {
            Ok(r) => r,
            Err(e) => {
                s.rows.borrow_mut().clear();
                self.filter();
                self.refresh_status(Some(&format!("{e:#}")));
                return;
            }
        };
        if self.section() == "containers" {
            let running = rows
                .iter()
                .filter(|r| !r.is_project() && r.actions.iter().any(|a| a == "Stop"))
                .map(|r| r.id.as_str());
            s.logs.borrow_mut().refresh_containers(running.clone());
            terminal::retain_containers(running);
        }
        if *s.rows.borrow() != rows {
            let old = self.current();
            s.rows.replace(rows);
            self.filter();
            if old.as_ref().map(|r| (&r.actions, &r.service_ports))
                != self
                    .current()
                    .as_ref()
                    .map(|r| (&r.actions, &r.service_ports))
            {
                self.display()
            }
        }
        if matches!(self.section().as_str(), "logs" | "activity")
            && s.selected.borrow().is_none()
            && !s.filtered.borrow().is_empty()
        {
            s.ui.list
                .selectRowIndexes_byExtendingSelection(&NSIndexSet::indexSetWithIndex(0), false);
        }
        self.refresh_status(None);
        if !s.auto_selected.get()
            && let Some(name) = snapshot::option("--select")
        {
            let idx = s
                .filtered
                .borrow()
                .iter()
                .position(|i| s.rows.borrow()[*i].title == name);
            if let Some(i) = idx {
                s.auto_selected.set(true);
                s.ui.list.selectRowIndexes_byExtendingSelection(
                    &NSIndexSet::indexSetWithIndex(i),
                    false,
                );
                if let Some(tab) = snapshot::option("--tab") {
                    for i in 0..s.ui.tabs.segmentCount() {
                        if s.ui
                            .tabs
                            .toolTipForSegment(i)
                            .is_some_and(|t| t.to_string().eq_ignore_ascii_case(&tab))
                            && s.ui.tabs.isEnabledForSegment(i)
                        {
                            s.ui.tabs.setSelectedSegment(i);
                            self.display();
                            break;
                        }
                    }
                }
                return;
            }
        }
        if snap.generation != s.generation.get() {
            return;
        }
        if let Some(row) = self.current() {
            if let Some(groups) = snap.info {
                self.show_info(groups)
            } else if let Some(socket) = snap.socket {
                match socket {
                    Ok(path) => {
                        let v = terminal::view(self.mtm(), &path, &row.id);
                        v.setFrame(s.ui.body.frame());
                        fill(&v);
                        s.ui.body.setHidden(true);
                        s.ui.detail.addSubview(&v);
                        s.ui.window.makeFirstResponder(Some(&v));
                        s.terminal.replace(Some(v));
                    }
                    Err(e) => s.ui.text.setString(&ns(&e.to_string())),
                }
            } else if self.tab_name() != "Terminal"
                && s.info.borrow().is_none()
                && self.log_source(&self.section()).is_none()
            {
                let text = snap
                    .detail
                    .unwrap_or(Ok(row.detail))
                    .unwrap_or_else(|e| format!("{e:#}"));
                if s.ui.text.string().to_string() != text {
                    s.ui.text.setString(&ns(&text))
                }
            }
        }
    }
}
pub fn run() {
    let m = MainThreadMarker::new().expect("AppKit requires the main thread");
    let app = NSApplication::sharedApplication(m);
    app.setActivationPolicy(NSApplicationActivationPolicy::Accessory);
    let state = State {
        ui: Ui::new(m),
        browser: Default::default(),
        logs: Default::default(),
        pod_container: RefCell::default(),
        info: RefCell::default(),
        namespace_filter: Cell::new(
            NSUserDefaults::standardUserDefaults().boolForKey(&ns("k8sShowSystemNamespaces")),
        ),
        auto_selected: Cell::new(snapshot::option("--snapshot").is_none()),
        settings: RefCell::default(),
        section: Cell::new(0),
        rows: RefCell::default(),
        filtered: RefCell::default(),
        selected: RefCell::default(),
        filter: RefCell::default(),
        changing: Cell::default(),
        refresh: Cell::new(Instant::now()),
        generation: Cell::default(),
        requests: RefCell::default(),
        menu_open: Cell::default(),
        status_refresh: Cell::new(Instant::now()),
        status_request: RefCell::default(),
        pending_upgrade: RefCell::default(),
        action: RefCell::default(),
        terminal: RefCell::default(),
        status: RefCell::default(),
        finder: RefCell::default(),
    };
    let d = Delegate::alloc(m).set_ivars(state);
    let delegate: Retained<Delegate> = unsafe { msg_send![super(d), init] };
    app.setDelegate(Some(ProtocolObject::from_ref(&*delegate)));
    app.run()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn system_filter_only_matches_namespace() {
        for id in ["kube-system/dns", "kube-public/foo", "kube-node-lease/bar"] {
            assert!(system_namespace(id))
        }
        for id in [
            "other/kube-system",
            "kube-system-test/foo",
            "default/ordinary",
        ] {
            assert!(!system_namespace(id))
        }
    }
}
