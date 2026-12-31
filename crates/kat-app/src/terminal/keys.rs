// Adapted from Thurm (https://github.com/nklmilojevic/thurm), Apache-2.0.
use kat_term::keys::{Key, KeyAction, KeyEvent, mods, named};
use objc2_app_kit::{NSEvent, NSEventModifierFlags as Flags};

fn named(code: u16) -> Option<u32> {
    Some(match code {
        0x24 => named::ENTER,
        0x30 => named::TAB,
        0x33 => named::BACKSPACE,
        0x35 => named::ESCAPE,
        0x39 => named::CAPS_LOCK,
        0x72 => named::INSERT,
        0x75 => named::DELETE,
        0x7B => named::LEFT,
        0x7C => named::RIGHT,
        0x7D => named::DOWN,
        0x7E => named::UP,
        0x74 => named::PAGE_UP,
        0x79 => named::PAGE_DOWN,
        0x73 => named::HOME,
        0x77 => named::END,
        0x6E => named::MENU,
        0x7A => named::F1,
        0x78 => named::F1 + 1,
        0x63 => named::F1 + 2,
        0x76 => named::F1 + 3,
        0x60 => named::F1 + 4,
        0x61 => named::F1 + 5,
        0x62 => named::F1 + 6,
        0x64 => named::F1 + 7,
        0x65 => named::F1 + 8,
        0x6D => named::F1 + 9,
        0x67 => named::F1 + 10,
        0x6F => named::F1 + 11,
        0x69 => named::F1 + 12,
        0x6B => named::F1 + 13,
        0x71 => named::F1 + 14,
        0x6A => named::F1 + 15,
        0x40 => named::F1 + 16,
        0x4F => named::F1 + 17,
        0x50 => named::F1 + 18,
        0x5A => named::F1 + 19,
        0x52 => named::KP_0,
        0x53 => named::KP_0 + 1,
        0x54 => named::KP_0 + 2,
        0x55 => named::KP_0 + 3,
        0x56 => named::KP_0 + 4,
        0x57 => named::KP_0 + 5,
        0x58 => named::KP_0 + 6,
        0x59 => named::KP_0 + 7,
        0x5B => named::KP_0 + 8,
        0x5C => named::KP_0 + 9,
        0x41 => named::KP_DECIMAL,
        0x4B => named::KP_DIVIDE,
        0x43 => named::KP_MULTIPLY,
        0x4E => named::KP_SUBTRACT,
        0x45 => named::KP_ADD,
        0x4C => named::KP_ENTER,
        0x51 => named::KP_EQUAL,
        0x47 => named::NUM_LOCK,
        _ => return None,
    })
}
fn base(code: u16) -> Option<char> {
    Some(match code {
        0x00 => 'a',
        0x01 => 's',
        0x02 => 'd',
        0x03 => 'f',
        0x04 => 'h',
        0x05 => 'g',
        0x06 => 'z',
        0x07 => 'x',
        0x08 => 'c',
        0x09 => 'v',
        0x0B => 'b',
        0x0C => 'q',
        0x0D => 'w',
        0x0E => 'e',
        0x0F => 'r',
        0x10 => 'y',
        0x11 => 't',
        0x12 => '1',
        0x13 => '2',
        0x14 => '3',
        0x15 => '4',
        0x16 => '6',
        0x17 => '5',
        0x18 => '=',
        0x19 => '9',
        0x1A => '7',
        0x1B => '-',
        0x1C => '8',
        0x1D => '0',
        0x1E => ']',
        0x1F => 'o',
        0x20 => 'u',
        0x21 => '[',
        0x22 => 'i',
        0x23 => 'p',
        0x25 => 'l',
        0x26 => 'j',
        0x27 => '\'',
        0x28 => 'k',
        0x29 => ';',
        0x2A => '\\',
        0x2B => ',',
        0x2C => '/',
        0x2D => 'n',
        0x2E => 'm',
        0x2F => '.',
        0x32 => '`',
        0x31 => ' ',
        _ => return None,
    })
}
pub fn modifier(event: &NSEvent, alt: bool) -> Option<KeyEvent> {
    let (key, mask) = match event.keyCode() {
        0x38 => (named::LEFT_SHIFT, 0x02),
        0x3C => (named::RIGHT_SHIFT, 0x04),
        0x3B => (named::LEFT_CONTROL, 0x01),
        0x3E => (named::RIGHT_CONTROL, 0x2000),
        0x3A => (named::LEFT_ALT, 0x20),
        0x3D => (named::RIGHT_ALT, 0x40),
        0x37 => (named::LEFT_SUPER, 0x08),
        0x36 => (named::RIGHT_SUPER, 0x10),
        _ => return None,
    };
    let flags = event.modifierFlags();
    let action = if flags.bits() & mask != 0 {
        KeyAction::Press
    } else {
        KeyAction::Release
    };
    Some(KeyEvent {
        key: Key::Named(key),
        mods: modifiers(flags, alt),
        action,
        text: String::new(),
        base_layout: None,
    })
}
pub fn modifiers(flags: Flags, alt: bool) -> u8 {
    let mut result = 0;
    if flags.contains(Flags::Shift) {
        result |= mods::SHIFT;
    }
    if flags.contains(Flags::Control) {
        result |= mods::CTRL;
    }
    if flags.contains(Flags::Command) {
        result |= mods::SUPER;
    }
    if flags.contains(Flags::CapsLock) {
        result |= mods::CAPS_LOCK;
    }
    if alt && flags.contains(Flags::Option) {
        result |= mods::ALT;
    }
    result
}

fn printable(c: char) -> bool {
    !c.is_control() && !('\u{f700}'..='\u{f8ff}').contains(&c)
}

pub fn encode(event: &NSEvent, action: KeyAction, mut text: String, alt: bool) -> Option<KeyEvent> {
    let code = event.keyCode();
    let flags = event.modifierFlags();
    let (key, base_layout, alt) = if let Some(k) = named(code) {
        if !(named::KP_0..=named::KP_EQUAL).contains(&k) {
            text.clear();
        }
        (Key::Named(k), None, true)
    } else {
        let base = base(code);
        let scalar = event
            .charactersByApplyingModifiers(Flags::empty())
            .or_else(|| event.charactersIgnoringModifiers())
            .and_then(|s| s.to_string().to_lowercase().chars().next())
            .filter(|&c| printable(c))
            .or(base)?;
        (Key::Char(scalar), base.filter(|&c| c != scalar), alt)
    };
    if action == KeyAction::Release || !text.chars().all(printable) {
        text.clear();
    }
    Some(KeyEvent {
        key,
        mods: modifiers(flags, alt),
        action,
        text,
        base_layout,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn apple_keycodes_and_modifiers() {
        assert_eq!(named(0x24), Some(named::ENTER));
        assert_eq!(named(0x7b), Some(named::LEFT));
        assert_eq!(named(0x5a), Some(named::F1 + 19));
        assert_eq!(base(0x00), Some('a'));
        assert_eq!(base(0x2a), Some('\\'));
        assert_eq!(modifiers(Flags::Control | Flags::Option, false), mods::CTRL);
        assert_eq!(
            modifiers(Flags::Control | Flags::Option, true),
            mods::CTRL | mods::ALT
        );
    }
}
