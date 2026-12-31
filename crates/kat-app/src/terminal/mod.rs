mod automation;
mod input;
mod keys;
mod metal;
mod render;
mod session;

use kat_term::{
    Term,
    keys::{MouseButton, MouseKind},
};
use objc2::{
    DefinedClass, MainThreadOnly, define_class, msg_send,
    rc::{Retained, Weak},
    runtime::{AnyObject, Sel},
};
use objc2_app_kit::*;
use objc2_foundation::*;
use render::Renderer;
use session::{Event, Session};
use std::{
    cell::{Cell, RefCell},
    collections::HashSet,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

struct State {
    socket: PathBuf,
    container: String,
    term: RefCell<Term>,
    renderer: RefCell<Renderer>,
    session: RefCell<Option<Session>>,
    running: Cell<bool>,
    timer: RefCell<Option<Retained<NSTimer>>>,
    focused: Cell<bool>,
    blink: Cell<bool>,
    last_blink: Cell<Instant>,
    marked: RefCell<String>,
    committed: RefCell<Option<String>>,
    command: Cell<bool>,
    scroll: Cell<f64>,
    banner: Retained<NSButton>,
    automation: RefCell<Option<automation::Automation>>,
}

impl Drop for State {
    fn drop(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.invalidate();
        }
    }
}

define_class!(
    #[unsafe(super = NSView)]
    #[thread_kind = MainThreadOnly]
    #[ivars = State]
    struct TerminalView;

    unsafe impl NSObjectProtocol for TerminalView {}

    impl TerminalView {
        #[unsafe(method(isFlipped))]
        fn flipped(&self) -> bool {
            true
        }
        #[unsafe(method(isOpaque))]
        fn opaque(&self) -> bool {
            true
        }
        #[unsafe(method(acceptsFirstResponder))]
        fn accepts(&self) -> bool {
            true
        }
        #[unsafe(method(becomeFirstResponder))]
        fn focus(&self) -> bool {
            self.change_focus(true);
            true
        }
        #[unsafe(method(resignFirstResponder))]
        fn blur(&self) -> bool {
            self.change_focus(false);
            true
        }

        #[unsafe(method(viewDidMoveToWindow))]
        fn moved(&self) {
            unsafe {
                let _: () = msg_send![super(self), viewDidMoveToWindow];
            }
            if let Some(window) = self.window() {
                window.setAcceptsMouseMovedEvents(true);
                self.configure();
                if self.ivars().session.borrow().is_none() {
                    self.start();
                }
                window.makeFirstResponder(Some(self));
            } else {
                self.ivars().renderer.borrow_mut().detach();
            }
            self.sync_timer();
        }

        #[unsafe(method(viewDidChangeEffectiveAppearance))]
        fn appearance_changed(&self) {
            unsafe {
                let _: () = msg_send![super(self), viewDidChangeEffectiveAppearance];
            }
            if let Ok(mut term) = self.ivars().term.try_borrow_mut() {
                term.set_theme(render::theme(self));
                self.setNeedsDisplay(true);
            }
        }

        #[unsafe(method(viewDidChangeBackingProperties))]
        fn scale_changed(&self) {
            unsafe {
                let _: () = msg_send![super(self), viewDidChangeBackingProperties];
            }
            self.configure();
        }

        #[unsafe(method(layout))]
        fn layout_terminal(&self) {
            unsafe {
                let _: () = msg_send![super(self), layout];
            }
            self.resize();
            let button = &self.ivars().banner;
            let width = (self.bounds().size.width - 16.)
                .max(0.)
                .min(button.fittingSize().width);
            button.setFrame(NSRect::new(
                NSPoint::new(
                    (self.bounds().size.width - width) / 2.,
                    self.bounds().size.height - 42.,
                ),
                NSSize::new(width, 30.),
            ));
        }

        #[unsafe(method(drawRect:))]
        fn draw(&self, dirty: NSRect) {
            let state = self.ivars();
            let mut term = state.term.borrow_mut();
            if term.snapshot()
                && let Some(automation) = state.automation.borrow_mut().as_mut()
            {
                state.renderer.borrow_mut().sample = automation.pending.take();
            }
            state.renderer.borrow_mut().draw(
                self,
                &term,
                dirty,
                state.focused.get() && self.window().is_some_and(|w| w.isKeyWindow()),
                state.blink.get(),
                &state.marked.borrow(),
            );
        }

        #[unsafe(method(reconnect:))]
        fn reconnect(&self, _sender: Option<&AnyObject>) {
            self.ivars()
                .term
                .borrow_mut()
                .feed(b"\x1b[?1049l\x1b[!p\r\n");
            self.start();
            if let Some(window) = self.window() {
                window.makeFirstResponder(Some(self));
            }
        }

        #[unsafe(method(keyDown:))]
        fn key_down(&self, event: &NSEvent) {
            self.press(event);
        }
        #[unsafe(method(keyUp:))]
        fn key_up(&self, event: &NSEvent) {
            self.release(event);
        }
        #[unsafe(method(flagsChanged:))]
        fn flags_changed(&self, event: &NSEvent) {
            self.modifier(event);
        }
        #[unsafe(method(clearScrollback:))]
        fn clear(&self, _sender: Option<&AnyObject>) {
            self.send(vec![12]);
        }
        #[unsafe(method(isAccessibilityElement))]
        fn accessible(&self) -> bool {
            true
        }
        #[unsafe(method_id(accessibilityRole))]
        fn role(&self) -> Retained<NSString> {
            NSString::from_str("AXTextArea")
        }
        #[unsafe(method_id(accessibilityLabel))]
        fn label(&self) -> Retained<NSString> {
            NSString::from_str("Terminal")
        }
        #[unsafe(method_id(accessibilityValue))]
        fn value(&self) -> Retained<NSString> {
            NSString::from_str(&self.ivars().term.borrow().screen_text())
        }
        #[unsafe(method(copy:))]
        fn copy(&self, _sender: Option<&AnyObject>) {
            self.copy_selection();
        }
        #[unsafe(method(paste:))]
        fn paste(&self, _sender: Option<&AnyObject>) {
            self.paste_text();
        }
        #[unsafe(method(selectAll:))]
        fn select_all(&self, _sender: Option<&AnyObject>) {
            self.ivars().term.borrow_mut().select_all();
            self.setNeedsDisplay(true);
        }
        #[unsafe(method(mouseDown:))]
        fn down(&self, event: &NSEvent) {
            if let Some(w) = self.window() {
                w.makeFirstResponder(Some(self));
            }
            self.mouse(event, MouseKind::Press, MouseButton::Left);
        }
        #[unsafe(method(mouseUp:))]
        fn up(&self, event: &NSEvent) {
            self.mouse(event, MouseKind::Release, MouseButton::Left);
        }
        #[unsafe(method(mouseDragged:))]
        fn drag(&self, event: &NSEvent) {
            self.mouse(event, MouseKind::Move, MouseButton::Left);
        }
        #[unsafe(method(mouseMoved:))]
        fn moved_mouse(&self, event: &NSEvent) {
            self.mouse(event, MouseKind::Move, MouseButton::None);
        }
        #[unsafe(method(rightMouseDown:))]
        fn right_down(&self, event: &NSEvent) {
            self.right_click(event);
        }
        #[unsafe(method(rightMouseUp:))]
        fn right_up(&self, event: &NSEvent) {
            self.mouse(event, MouseKind::Release, MouseButton::Right);
        }
        #[unsafe(method(otherMouseDown:))]
        fn other_down(&self, event: &NSEvent) {
            self.mouse(event, MouseKind::Press, MouseButton::Middle);
        }
        #[unsafe(method(otherMouseUp:))]
        fn other_up(&self, event: &NSEvent) {
            self.mouse(event, MouseKind::Release, MouseButton::Middle);
        }
        #[unsafe(method(scrollWheel:))]
        fn scroll_wheel(&self, event: &NSEvent) {
            self.wheel(event);
        }
    }

    unsafe impl NSTextInputClient for TerminalView {
        #[unsafe(method(insertText:replacementRange:))]
        fn insert_text(&self, text: &AnyObject, _range: NSRange) {
            self.unmarkText();
            let text = input::string(text);
            if let Some(value) = self.ivars().committed.borrow_mut().as_mut() {
                value.push_str(&text);
            } else {
                self.send(text.into_bytes());
            }
        }
        #[unsafe(method(doCommandBySelector:))]
        fn command(&self, _selector: Sel) {
            self.ivars().command.set(true);
        }
        #[unsafe(method(setMarkedText:selectedRange:replacementRange:))]
        fn set_marked(&self, text: &AnyObject, _selected: NSRange, _replacement: NSRange) {
            self.ivars().marked.replace(input::string(text));
            self.setNeedsDisplay(true);
        }
        #[unsafe(method(unmarkText))]
        fn unmark(&self) {
            self.ivars().marked.borrow_mut().clear();
            self.setNeedsDisplay(true);
        }
        #[unsafe(method(selectedRange))]
        fn selected_range(&self) -> NSRange {
            NSRange::new(NSNotFound as usize, 0)
        }
        #[unsafe(method(markedRange))]
        fn marked_range(&self) -> NSRange {
            if !self.hasMarkedText() {
                return self.selectedRange();
            }
            NSRange::new(0, self.ivars().marked.borrow().encode_utf16().count())
        }
        #[unsafe(method(hasMarkedText))]
        fn has_marked(&self) -> bool {
            !self.ivars().marked.borrow().is_empty()
        }
        #[unsafe(method_id(attributedSubstringForProposedRange:actualRange:))]
        fn substring(
            &self,
            _range: NSRange,
            _actual: NSRangePointer,
        ) -> Option<Retained<NSAttributedString>> {
            None
        }
        #[unsafe(method_id(validAttributesForMarkedText))]
        fn valid_attributes(&self) -> Retained<NSArray<NSAttributedStringKey>> {
            NSArray::new()
        }
        #[unsafe(method(firstRectForCharacterRange:actualRange:))]
        fn first_rect(&self, _range: NSRange, _actual: NSRangePointer) -> NSRect {
            let r = self
                .ivars()
                .renderer
                .borrow()
                .cursor_rect(self.ivars().term.borrow().info());
            self.window().map_or(r, |w| {
                w.convertRectToScreen(self.convertRect_toView(r, None))
            })
        }
        #[unsafe(method(characterIndexForPoint:))]
        fn character_index(&self, _point: NSPoint) -> usize {
            NSNotFound as usize
        }
    }
);

thread_local! {
    static VISIBLE: Cell<bool> = const { Cell::new(true) };
    static SESSIONS: RefCell<Vec<Retained<TerminalView>>> = const {RefCell::new(Vec::new())};
}

pub fn terminate() -> NSApplicationTerminateReply {
    close_all();
    if session::idle() {
        return NSApplicationTerminateReply::TerminateNow;
    }
    let deadline = Instant::now() + Duration::from_millis(6500);
    let block = block2::RcBlock::new(move |timer: std::ptr::NonNull<NSTimer>| {
        if (session::idle() || Instant::now() >= deadline)
            && let Some(mtm) = MainThreadMarker::new()
        {
            unsafe {
                timer.as_ref().invalidate();
            }
            NSApplication::sharedApplication(mtm).replyToApplicationShouldTerminate(true);
        }
    });
    let timer = unsafe { NSTimer::timerWithTimeInterval_repeats_block(0.05, true, &block) };
    timer.setTolerance(0.01);
    let run_loop = NSRunLoop::mainRunLoop();
    unsafe {
        run_loop.addTimer_forMode(&timer, NSRunLoopCommonModes);
        run_loop.addTimer_forMode(&timer, NSModalPanelRunLoopMode);
    }
    NSApplicationTerminateReply::TerminateLater
}

pub fn set_visible(visible: bool) {
    if VISIBLE.replace(visible) != visible {
        SESSIONS.with_borrow(|views| {
            for view in views {
                view.sync_timer();
            }
        });
    }
}

pub fn close_all() {
    let views = SESSIONS.take();
    for view in views {
        view.close_session();
    }
}

pub fn retain_containers<'a>(ids: impl Iterator<Item = &'a str>) {
    let keep: HashSet<_> = ids.collect();
    let removed = SESSIONS.with_borrow_mut(|sessions| {
        sessions
            .extract_if(.., |view| !keep.contains(view.ivars().container.as_str()))
            .collect::<Vec<_>>()
    });
    for view in removed {
        view.close_session();
    }
}

pub fn view(mtm: MainThreadMarker, socket: &Path, container: &str) -> Retained<NSView> {
    if let Some(view) = SESSIONS.with_borrow(|sessions| {
        sessions
            .iter()
            .find(|v| v.ivars().container == container && v.ivars().socket == socket)
            .cloned()
    }) {
        return view.into_super();
    }
    SESSIONS.with_borrow_mut(|sessions| {
        sessions.retain(|v| {
            v.ivars().socket == socket && (v.ivars().banner.isHidden() || v.window().is_some())
        })
    });
    if SESSIONS.with_borrow(|sessions| sessions.len() >= 16) {
        return NSTextField::labelWithString(
            ns_string!("16 shells are open. Exit a shell before opening another."),
            mtm,
        )
        .into_super()
        .into_super();
    }
    let Some(term) = Term::new(80, 24, 10000) else {
        return NSTextField::labelWithString(
            ns_string!("Could not initialize the terminal engine."),
            mtm,
        )
        .into_super()
        .into_super();
    };
    let banner = unsafe {
        NSButton::buttonWithTitle_target_action(
            ns_string!("Reconnect"),
            None,
            Some(objc2::sel!(reconnect:)),
            mtm,
        )
    };
    banner.setHidden(true);
    let this = TerminalView::alloc(mtm).set_ivars(State {
        socket: socket.to_owned(),
        container: container.to_owned(),
        term: RefCell::new(term),
        renderer: RefCell::new(Renderer::new(mtm, 2.)),
        session: RefCell::new(None),
        timer: RefCell::new(None),
        running: Cell::new(false),
        focused: Cell::new(false),
        blink: Cell::new(true),
        last_blink: Cell::new(Instant::now()),
        marked: RefCell::new(String::new()),
        committed: RefCell::new(None),
        command: Cell::new(false),
        scroll: Cell::new(0.),
        banner,
        automation: RefCell::new(None),
    });
    let view: Retained<TerminalView> = unsafe { msg_send![super(this),initWithFrame:NSRect::ZERO] };
    unsafe {
        view.ivars().banner.setTarget(Some(&view));
    }
    view.setWantsLayer(true);
    view.ivars().banner.setWantsLayer(true);
    view.addSubview(&view.ivars().banner);
    SESSIONS.with_borrow_mut(|sessions| sessions.push(view.clone()));
    view.into_super()
}

impl TerminalView {
    fn close_session(&self) {
        let state = self.ivars();
        state.running.set(false);
        state.session.take();
        if let Some(timer) = state.timer.take() {
            timer.invalidate();
        }
    }

    fn sync_timer(&self) {
        if let Some(timer) = self.ivars().timer.take() {
            timer.invalidate();
        }
        if !VISIBLE.get() {
            return;
        }
        let interval = if self.window().is_some() {
            1. / 60.
        } else if self.ivars().session.borrow().is_some() {
            0.2
        } else {
            return;
        };
        let weak = Weak::new(self);
        let block = block2::RcBlock::new(move |_: std::ptr::NonNull<NSTimer>| {
            if let Some(view) = weak.load() {
                view.tick();
            }
        });
        let timer = unsafe {
            NSTimer::scheduledTimerWithTimeInterval_repeats_block(interval, true, &block)
        };
        timer.setTolerance(interval * 0.2);
        self.ivars().timer.replace(Some(timer));
    }

    fn configure(&self) {
        let state = self.ivars();
        let mut renderer = Renderer::new(self.mtm(), self.scale());
        if self.window().is_some() {
            renderer.attach(self, self.scale());
        }
        state.renderer.replace(renderer);
        state.term.borrow_mut().set_theme(render::theme(self));
        self.resize();
        self.setNeedsDisplay(true);
    }

    fn scale(&self) -> f64 {
        self.window().map_or(2., |w| w.backingScaleFactor()).max(1.)
    }

    fn resize(&self) {
        let state = self.ivars();
        let size = self.bounds().size;
        if size.width < 20. || size.height < 20. {
            return;
        }
        let cell = state.renderer.borrow().cell;
        let cols = (((size.width - render::LEFT * 2.) / cell.width) as u16).clamp(1, 1024);
        let rows = (((size.height - render::TOP * 2.) / cell.height) as u16).clamp(1, 512);
        let scale = self.scale();
        state.term.borrow_mut().resize(
            cols,
            rows,
            (scale * cell.width) as u32,
            (scale * cell.height) as u32,
        );
        if let Some(s) = state.session.borrow().as_ref() {
            s.resize((cols, rows));
        }
        self.setNeedsDisplay(true);
    }

    fn start(&self) {
        let state = self.ivars();
        state.running.set(false);
        state.banner.setHidden(true);
        let token = format!("KATAMARAN_SESSION={}", NSUUID::UUID().UUIDString());
        match Session::start(
            state.socket.clone(),
            state.container.clone(),
            token,
            state.term.borrow().size(),
        ) {
            Ok(s) => {
                state.session.replace(Some(s));
            }
            Err(e) => self.closed(&e.to_string()),
        }
    }

    fn closed(&self, message: &str) {
        self.ivars().running.set(false);
        let button = &self.ivars().banner;
        button.setTitle(&NSString::from_str(&format!("{message}  Reconnect")));
        button.setHidden(false);
        self.setNeedsLayout(true);
    }

    fn tick(&self) {
        let state = self.ivars();
        let mut changed = false;
        for _ in 0..16 {
            let event = state
                .session
                .borrow_mut()
                .as_mut()
                .and_then(|s| s.events.try_recv().ok());
            match event {
                Some(Event::Ready) => {
                    state.running.set(true);
                    state.automation.replace(automation::Automation::new());
                    self.change_focus(state.focused.get());
                }
                Some(Event::Output(bytes)) => {
                    let mut term = state.term.borrow_mut();
                    term.feed(&bytes);
                    let replies = term.take_replies();
                    let bell = term.take_bell();
                    drop(term);
                    self.send(replies);
                    if bell {
                        NSBeep();
                    }
                    changed = true;
                }
                Some(Event::Closed(message)) => {
                    self.closed(&message);
                    break;
                }
                None => break,
            }
        }
        if state.last_blink.get().elapsed() >= Duration::from_millis(500) {
            state.last_blink.set(Instant::now());
            state.blink.set(!state.blink.get());
            if self.window().is_some() && state.term.borrow().info().cursor_blinking {
                self.setNeedsDisplayInRect(
                    state
                        .renderer
                        .borrow()
                        .cursor_rect(state.term.borrow().info()),
                );
            }
        }
        self.automate();
        if changed && self.window().is_some() {
            self.setNeedsDisplay(true);
        }
    }

    fn send(&self, data: Vec<u8>) {
        let state = self.ivars();
        if state.running.get()
            && state
                .session
                .borrow()
                .as_ref()
                .is_some_and(|s| !s.send(data))
        {
            NSBeep();
        }
    }

    fn change_focus(&self, focused: bool) {
        let state = self.ivars();
        state.focused.set(focused);
        let bytes = state.term.borrow_mut().focus(focused);
        self.send(bytes);
        self.setNeedsDisplay(true);
    }
}
