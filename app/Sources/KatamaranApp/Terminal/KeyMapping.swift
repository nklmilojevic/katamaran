// Adapted from Thurm (https://github.com/nklmilojevic/thurm), Apache-2.0.
import AppKit
import CKatTerm

enum KeyMapping {
    static let escape = UInt32(KAT_KEY_ESCAPE)
    static let enter = UInt32(KAT_KEY_ENTER)
    static let tab = UInt32(KAT_KEY_TAB)
    static let backspace = UInt32(KAT_KEY_BACKSPACE)
    static let insert = UInt32(KAT_KEY_INSERT)
    static let delete = UInt32(KAT_KEY_DELETE)
    static let left = UInt32(KAT_KEY_LEFT)
    static let right = UInt32(KAT_KEY_RIGHT)
    static let up = UInt32(KAT_KEY_UP)
    static let down = UInt32(KAT_KEY_DOWN)
    static let pageUp = UInt32(KAT_KEY_PAGE_UP)
    static let pageDown = UInt32(KAT_KEY_PAGE_DOWN)
    static let home = UInt32(KAT_KEY_HOME)
    static let end = UInt32(KAT_KEY_END)
    static let capsLock = UInt32(KAT_KEY_CAPS_LOCK)
    static let scrollLock = UInt32(KAT_KEY_SCROLL_LOCK)
    static let numLock = UInt32(KAT_KEY_NUM_LOCK)
    static let printScreen = UInt32(KAT_KEY_PRINT_SCREEN)
    static let pause = UInt32(KAT_KEY_PAUSE)
    static let menu = UInt32(KAT_KEY_MENU)
    static let kp0 = UInt32(KAT_KEY_KP_0)
    static let kpDecimal = UInt32(KAT_KEY_KP_DECIMAL)
    static let kpDivide = UInt32(KAT_KEY_KP_DIVIDE)
    static let kpMultiply = UInt32(KAT_KEY_KP_MULTIPLY)
    static let kpSubtract = UInt32(KAT_KEY_KP_SUBTRACT)
    static let kpAdd = UInt32(KAT_KEY_KP_ADD)
    static let kpEnter = UInt32(KAT_KEY_KP_ENTER)
    static let kpEqual = UInt32(KAT_KEY_KP_EQUAL)
    static let leftShift = UInt32(KAT_KEY_LEFT_SHIFT)
    static let leftControl = UInt32(KAT_KEY_LEFT_CONTROL)
    static let leftAlt = UInt32(KAT_KEY_LEFT_ALT)
    static let leftSuper = UInt32(KAT_KEY_LEFT_SUPER)
    static let rightShift = UInt32(KAT_KEY_RIGHT_SHIFT)
    static let rightControl = UInt32(KAT_KEY_RIGHT_CONTROL)
    static let rightAlt = UInt32(KAT_KEY_RIGHT_ALT)
    static let rightSuper = UInt32(KAT_KEY_RIGHT_SUPER)
    static let f1 = UInt32(KAT_KEY_F1)

    static let named: [UInt16: UInt32] = [
        0x24: enter,
        0x30: tab,
        0x33: backspace,
        0x35: escape,
        0x39: capsLock,
        // EXTERNAL: Carbon kVK_Help (0x72) sits where Insert is on Apple keyboards.
        0x72: insert,
        0x75: delete,
        0x7B: left,
        0x7C: right,
        0x7D: down,
        0x7E: up,
        0x74: pageUp,
        0x79: pageDown,
        0x73: home,
        0x77: end,
        0x6E: menu,
        0x7A: f1 + 0,
        0x78: f1 + 1,
        0x63: f1 + 2,
        0x76: f1 + 3,
        0x60: f1 + 4,
        0x61: f1 + 5,
        0x62: f1 + 6,
        0x64: f1 + 7,
        0x65: f1 + 8,
        0x6D: f1 + 9,
        0x67: f1 + 10,
        0x6F: f1 + 11,
        0x69: f1 + 12,
        0x6B: f1 + 13,
        0x71: f1 + 14,
        0x6A: f1 + 15,
        0x40: f1 + 16,
        0x4F: f1 + 17,
        0x50: f1 + 18,
        0x5A: f1 + 19,
        0x52: kp0 + 0,
        0x53: kp0 + 1,
        0x54: kp0 + 2,
        0x55: kp0 + 3,
        0x56: kp0 + 4,
        0x57: kp0 + 5,
        0x58: kp0 + 6,
        0x59: kp0 + 7,
        0x5B: kp0 + 8,
        0x5C: kp0 + 9,
        0x41: kpDecimal,
        0x4B: kpDivide,
        0x43: kpMultiply,
        0x4E: kpSubtract,
        0x45: kpAdd,
        0x4C: kpEnter,
        0x51: kpEqual,
        // EXTERNAL: Carbon kVK_ANSI_KeypadClear (0x47) sits where NumLock is on Apple keyboards.
        0x47: numLock,
    ]

    static func isKeypad(_ keyCode: UInt16) -> Bool {
        switch keyCode {
        case 0x41, 0x43, 0x45, 0x47, 0x4B, 0x4C, 0x4E, 0x51, 0x52...0x59, 0x5B, 0x5C: return true
        default: return false
        }
    }

    static let usLayout: [UInt16: Character] = [
        0x00: "a", 0x01: "s", 0x02: "d", 0x03: "f", 0x04: "h", 0x05: "g", 0x06: "z", 0x07: "x",
        0x08: "c", 0x09: "v", 0x0B: "b", 0x0C: "q", 0x0D: "w", 0x0E: "e", 0x0F: "r", 0x10: "y",
        0x11: "t", 0x12: "1", 0x13: "2", 0x14: "3", 0x15: "4", 0x16: "6", 0x17: "5", 0x18: "=",
        0x19: "9", 0x1A: "7", 0x1B: "-", 0x1C: "8", 0x1D: "0", 0x1E: "]", 0x1F: "o", 0x20: "u",
        0x21: "[", 0x22: "i", 0x23: "p", 0x25: "l", 0x26: "j", 0x27: "'", 0x28: "k", 0x29: ";",
        0x2A: "\\", 0x2B: ",", 0x2C: "/", 0x2D: "n", 0x2E: "m", 0x2F: ".", 0x32: "`", 0x31: " ",
    ]

    static func baseLayoutScalar(_ keyCode: UInt16) -> UInt32 {
        guard let ch = usLayout[keyCode], let scalar = ch.unicodeScalars.first else { return 0 }
        return scalar.value
    }

    // EXTERNAL: IOKit `IOLLEvent.h` device-dependent modifier bits (`NX_DEVICEL*`/`NX_DEVICER*`) are not exposed on `NSEvent.ModifierFlags`.
    static let modifierKeys: [UInt16: (key: UInt32, mask: UInt)] = [
        0x38: (leftShift, 0x02),
        0x3C: (rightShift, 0x04),
        0x3B: (leftControl, 0x01),
        0x3E: (rightControl, 0x2000),
        0x3A: (leftAlt, 0x20),
        0x3D: (rightAlt, 0x40),
        0x37: (leftSuper, 0x08),
        0x36: (rightSuper, 0x10),
    ]

    // EXTERNAL: `NX_DEVICELALTKEYMASK` / `NX_DEVICERALTKEYMASK`.
    static let leftOptionMask: UInt = 0x20
    static let rightOptionMask: UInt = 0x40

    static func isPrintable(_ text: String) -> Bool {
        guard !text.isEmpty else { return false }
        for scalar in text.unicodeScalars {
            let v = scalar.value
            if v < 0x20 || v == 0x7F { return false }
            if v >= 0xF700 && v <= 0xF8FF { return false }
        }
        return true
    }

    static func lowercasedScalar(_ text: String?) -> UInt32? {
        guard let text = text, !text.isEmpty else { return nil }
        let lower = text.lowercased()
        guard let scalar = lower.unicodeScalars.first else { return nil }
        let v = scalar.value
        if v < 0x20 || v == 0x7F || (v >= 0xF700 && v <= 0xF8FF) { return nil }
        return v
    }

    static func mods(_ flags: NSEvent.ModifierFlags, optionIsAlt: Bool) -> UInt8 {
        var m: UInt8 = 0
        if flags.contains(.shift) { m |= KeyMods.shift }
        if flags.contains(.control) { m |= KeyMods.ctrl }
        if flags.contains(.option) && optionIsAlt { m |= KeyMods.alt }
        if flags.contains(.command) { m |= KeyMods.superKey }
        if flags.contains(.capsLock) { m |= KeyMods.capsLock }
        return m
    }

    static func optionActsAsAlt(_ event: NSEvent, enabled: Bool) -> Bool {
        enabled && event.modifierFlags.contains(.option)
    }
}

enum KeyMods {
    static let shift = UInt8(KAT_MOD_SHIFT)
    static let alt = UInt8(KAT_MOD_ALT)
    static let ctrl = UInt8(KAT_MOD_CTRL)
    static let superKey = UInt8(KAT_MOD_SUPER)
    static let capsLock = UInt8(KAT_MOD_CAPS_LOCK)
}

enum KeyActionCode {
    static let press: UInt8 = 0
    static let repeating: UInt8 = 1
    static let release: UInt8 = 2
}

enum KeyKind {
    static let text: UInt32 = 0
    static let named: UInt32 = 1
}

enum MouseKindCode {
    static let press: UInt8 = 0
    static let release: UInt8 = 1
    static let move: UInt8 = 2
}

enum MouseButtonCode {
    static let left: UInt8 = 0
    static let middle: UInt8 = 1
    static let right: UInt8 = 2
    static let back: UInt8 = 3
    static let forward: UInt8 = 4
    static let none: UInt8 = 5
}

enum MouseOutcome {
    static let none = UInt8(KAT_MOUSE_NONE)
    static let reported = UInt8(KAT_MOUSE_REPORTED)
    static let selectionChanged = UInt8(KAT_MOUSE_SELECTION_CHANGED)
    static let selectionDone = UInt8(KAT_MOUSE_SELECTION_DONE)
}
