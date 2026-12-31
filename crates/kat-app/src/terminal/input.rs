use super::{TerminalView, keys, render};
use kat_term::{
    keys::{KeyAction, KeyEvent, MouseButton, MouseEvent, MouseKind},
    term::tm,
};
use objc2::{DefinedClass, MainThreadOnly, runtime::AnyObject, sel};
use objc2_app_kit::{NSEventModifierFlags as Flags, *};
use objc2_foundation::*;

pub fn string(text: &AnyObject) -> String {
    if let Some(text) = text.downcast_ref::<NSAttributedString>() {
        text.string().to_string()
    } else {
        text.downcast_ref::<NSString>()
            .map(ToString::to_string)
            .unwrap_or_default()
    }
}

fn option_as_alt() -> bool {
    NSUserDefaults::standardUserDefaults().boolForKey(ns_string!("terminalOptionAsAlt"))
}

impl TerminalView {
    fn key(&self, key: KeyEvent) {
        let state = self.ivars();
        if !state.running.get() {
            return;
        }
        let bytes = state.term.borrow_mut().key(&key);
        self.send(bytes);
        self.setNeedsDisplay(true);
    }

    pub(super) fn press(&self, event: &NSEvent) {
        let state = self.ivars();
        if !state.running.get() {
            return;
        }
        NSCursor::setHiddenUntilMouseMoves(true);
        let flags = event.modifierFlags();
        let action = if event.isARepeat() {
            KeyAction::Repeat
        } else {
            KeyAction::Press
        };
        let alt = option_as_alt() && flags.contains(Flags::Option);
        let marked = self.hasMarkedText();
        let text = if flags.contains(Flags::Command) {
            if !flags.intersects(Flags::Control | Flags::Shift | Flags::Option) {
                match event.keyCode() {
                    0x08 => return self.copy_selection(),
                    0x09 => return self.paste_text(),
                    0x00 => {
                        state.term.borrow_mut().select_all();
                        self.setNeedsDisplay(true);
                        return;
                    }
                    0x33 => return self.send(vec![21]),
                    0x7b => return self.send(vec![1]),
                    0x7c => return self.send(vec![5]),
                    0x28 => return self.send(vec![12]),
                    _ => {}
                }
            }
            String::new()
        } else if alt && !marked {
            if flags.contains(Flags::Control) {
                String::new()
            } else {
                event
                    .charactersByApplyingModifiers(flags & (Flags::Shift | Flags::CapsLock))
                    .map(|s| s.to_string())
                    .unwrap_or_default()
            }
        } else {
            state.committed.replace(Some(String::new()));
            state.command.set(false);
            self.interpretKeyEvents(&NSArray::from_slice(&[event]));
            let mut text = state.committed.take().unwrap_or_default();
            if marked {
                self.send(std::mem::take(&mut text).into_bytes());
                if !state.command.get() {
                    return;
                }
            }
            if self.hasMarkedText() && text.is_empty() {
                return;
            }
            text
        };
        if let Some(key) = keys::encode(event, action, text.clone(), alt) {
            self.key(key)
        } else {
            self.send(text.into_bytes());
        }
    }

    pub(super) fn release(&self, event: &NSEvent) {
        if !self.hasMarkedText()
            && !event.modifierFlags().contains(Flags::Command)
            && let Some(key) =
                keys::encode(event, KeyAction::Release, String::new(), option_as_alt())
        {
            self.key(key);
        }
    }

    pub(super) fn modifier(&self, event: &NSEvent) {
        if let Some(key) = keys::modifier(event, option_as_alt()) {
            self.key(key);
        }
    }

    pub(super) fn copy_selection(&self) {
        let text = self.ivars().term.borrow().selection_text();
        if !text.is_empty() {
            let board = NSPasteboard::generalPasteboard();
            board.clearContents();
            board.setString_forType(&NSString::from_str(&text), unsafe {
                NSPasteboardTypeString
            });
        }
    }

    pub(super) fn paste_text(&self) {
        let board = NSPasteboard::generalPasteboard();
        if let Some(text) = board.stringForType(unsafe { NSPasteboardTypeString }) {
            if text.length() > 1024 * 1024 {
                NSBeep();
                return;
            }
            let bytes = self.ivars().term.borrow_mut().paste(&text.to_string());
            self.send(bytes);
            self.setNeedsDisplay(true);
        }
    }

    pub(super) fn right_click(&self, event: &NSEvent) {
        if self.ivars().term.borrow().modes() & tm::MOUSE_ANY != 0
            && !event.modifierFlags().contains(Flags::Shift)
        {
            self.mouse(event, MouseKind::Press, MouseButton::Right);
            return;
        }
        let menu = NSMenu::new(self.mtm());
        for (label, selector) in [
            ("Copy", sel!(copy:)),
            ("Paste", sel!(paste:)),
            ("Select All", sel!(selectAll:)),
            ("Clear Screen", sel!(clearScrollback:)),
        ] {
            unsafe {
                let item = menu.addItemWithTitle_action_keyEquivalent(
                    &NSString::from_str(label),
                    Some(selector),
                    ns_string!(""),
                );
                item.setTarget(Some(self));
            }
        }
        NSMenu::popUpContextMenu_withEvent_forView(&menu, event, self);
    }

    fn pointer(&self, event: &NSEvent, kind: MouseKind, button: MouseButton) -> MouseEvent {
        let p = self.convertPoint_fromView(event.locationInWindow(), None);
        let state = self.ivars();
        let cell = state.renderer.borrow().cell;
        let (cols, rows) = state.term.borrow().size();
        let x = (p.x - render::LEFT).max(0.);
        let y = (p.y - render::TOP).max(0.);
        let scale = self.scale();
        MouseEvent {
            kind,
            button,
            col: ((x / cell.width) as u16).min(cols.saturating_sub(1)),
            row: ((y / cell.height) as u16).min(rows.saturating_sub(1)),
            right_half: (x / cell.width).fract() >= 0.5,
            mods: keys::modifiers(event.modifierFlags(), true),
            clicks: if button == MouseButton::None {
                1
            } else {
                event.clickCount().clamp(1, 3) as u8
            },
            x: (x * scale) as u32,
            y: (y * scale) as u32,
        }
    }

    pub(super) fn mouse(&self, event: &NSEvent, kind: MouseKind, button: MouseButton) {
        if button == MouseButton::None && self.ivars().term.borrow().modes() & tm::MOUSE_MOTION == 0
        {
            return;
        }
        let pointer = self.pointer(event, kind, button);
        let (_, bytes) = self.ivars().term.borrow_mut().mouse(&pointer);
        self.send(bytes);
        self.setNeedsDisplay(true);
    }

    pub(super) fn wheel(&self, event: &NSEvent) {
        let state = self.ivars();
        let delta = event.scrollingDeltaY();
        let lines = if event.hasPreciseScrollingDeltas() {
            delta / state.renderer.borrow().cell.height
        } else if delta != 0. {
            delta.signum() * delta.abs().round().max(1.) * 3.
        } else {
            0.
        };
        let total = state.scroll.get() + lines;
        state.scroll.set(total.fract());
        let lines = total.clamp(-1024., 1024.) as i32;
        if lines == 0 {
            return;
        }
        let p = self.pointer(event, MouseKind::Move, MouseButton::None);
        let bytes = state.term.borrow_mut().wheel(lines, p.col, p.row, p.mods);
        self.send(bytes);
        self.setNeedsDisplay(true);
    }
}
