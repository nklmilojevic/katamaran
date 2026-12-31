use super::*;
use crate::term::{cf, cursor, tm};
use keys::{Key, KeyAction, KeyEvent, MouseButton, MouseEvent, MouseKind};

fn new(cols: u16, rows: u16) -> Term {
    let mut t = Term::new(cols, rows, 1000).unwrap();
    t.resize(cols, rows, 10, 20);
    t
}

fn snapshot(t: &mut Term) -> (GridInfo, &[Cell]) {
    t.snapshot();
    (*t.info(), t.cells())
}

fn row(t: &mut Term, row: usize) -> String {
    let (info, cells) = snapshot(t);
    let cols = info.cols as usize;
    cells[row * cols..(row + 1) * cols]
        .iter()
        .filter(|c| c.flags & cf::WIDE_SPACER == 0)
        .map(|c| char::from_u32(c.ch).unwrap_or('?'))
        .collect::<String>()
        .trim_end()
        .to_owned()
}

fn key(t: &mut Term, key: Key, mods: u8, text: &str) -> Vec<u8> {
    t.key(&KeyEvent {
        key,
        mods,
        text: text.to_owned(),
        action: KeyAction::Press,
        base_layout: None,
    })
}

fn mouse(
    t: &mut Term,
    kind: MouseKind,
    col: u16,
    row: u16,
    mods: u8,
    clicks: u8,
) -> (MouseOutcome, Vec<u8>) {
    t.mouse(&MouseEvent {
        kind,
        button: MouseButton::Left,
        col,
        row,
        mods,
        clicks,
        right_half: false,
        x: col as u32 * 10 + 2,
        y: row as u32 * 20 + 10,
    })
}

const DARK: Theme = Theme {
    foreground: 0xEEEEEE,
    background: 0x101010,
    cursor: 0xFF8800,
    cursor_text: 0x000000,
    selection_fg: 0x111111,
    selection_bg: 0x99CCFF,
    palette: [
        0x000000, 0xAA0000, 0x00AA00, 0xAAAA00, 0x0000AA, 0xAA00AA, 0x00AAAA, 0xAAAAAA, 0x555555,
        0xFF5555, 0x55FF55, 0xFFFF55, 0x5555FF, 0xFF55FF, 0x55FFFF, 0xFFFFFF,
    ],
    dark: true,
};

#[test]
fn text_lands_in_cells() {
    let mut t = new(20, 4);
    t.feed(b"hello\r\nworld");
    assert_eq!(row(&mut t, 0), "hello");
    assert_eq!(row(&mut t, 1), "world");
    let (info, _) = snapshot(&mut t);
    assert_eq!((info.cols, info.rows), (20, 4));
    assert_eq!((info.cursor_col, info.cursor_row), (5, 1));
    assert_eq!(info.cursor_shape, cursor::BLOCK);
    assert_ne!(info.modes & tm::SHOW_CURSOR, 0);
}

#[test]
fn snapshot_reports_changes_only() {
    let mut t = new(10, 2);
    t.feed(b"a");
    assert!(t.snapshot());
    assert!(!t.snapshot());
    t.feed(b"b");
    assert!(t.snapshot());
    assert_eq!(t.cells()[1].ch, 'b' as u32);
}

#[test]
fn colors_are_resolved() {
    let mut t = new(20, 2);
    t.set_theme(DARK);
    t.feed(b"\x1b[31mR\x1b[0m\x1b[38;2;1;2;3;44mT\x1b[0m\x1b[7mI\x1b[0m\x1b[1;4mB\x1b[0m\x1b[2mD");
    let (info, cells) = snapshot(&mut t);
    assert_eq!(info.foreground, 0xEEEEEE);
    assert_eq!(info.background, 0x101010);
    assert_eq!(info.cursor_color, 0xFF8800);
    assert_eq!((cells[0].ch, cells[0].fg), ('R' as u32, 0xAA0000));
    assert_ne!(cells[0].flags & cf::DEFAULT_BG, 0);
    assert_eq!((cells[1].fg, cells[1].bg), (0x010203, 0x0000AA));
    assert_eq!(cells[1].flags & cf::DEFAULT_BG, 0);
    assert_eq!((cells[2].fg, cells[2].bg), (0x101010, 0xEEEEEE));
    assert_eq!(cells[2].flags & cf::DEFAULT_BG, 0);
    assert_ne!(cells[3].flags & cf::BOLD, 0);
    assert_ne!(cells[3].flags & cf::UNDERLINE, 0);
    assert_eq!(cells[3].ul, term::NO_COLOR);
    assert_ne!(cells[4].flags & cf::DIM, 0);
    assert!(cells[4].fg < 0xEEEEEE);
    let light = Theme {
        foreground: 0x222222,
        background: 0xFAFAFA,
        dark: false,
        ..DARK
    };
    t.set_theme(light);
    let (info, cells) = snapshot(&mut t);
    assert_eq!((info.foreground, info.background), (0x222222, 0xFAFAFA));
    assert_eq!(cells[5].bg, 0xFAFAFA);
}

#[test]
fn wide_characters_and_clusters() {
    let mut t = new(10, 2);
    t.feed("漢e\u{301}x".as_bytes());
    let (_, cells) = snapshot(&mut t);
    assert_eq!(cells[0].ch, '漢' as u32);
    assert_ne!(cells[0].flags & cf::WIDE, 0);
    assert_ne!(cells[1].flags & cf::WIDE_SPACER, 0);
    assert_eq!(cells[2].ch, 'e' as u32);
    assert_eq!(cells[3].ch, 'x' as u32);
    assert_eq!(t.clusters().collect::<Vec<_>>(), [(0, 2, "e\u{301}")]);
}

#[test]
fn keys_follow_modes() {
    let mut t = new(10, 2);
    assert_eq!(key(&mut t, Key::Char('a'), 0, "a"), b"a");
    assert_eq!(key(&mut t, Key::Char('a'), keys::mods::SHIFT, "A"), b"A");
    assert_eq!(key(&mut t, Key::Char('c'), keys::mods::CTRL, ""), b"\x03");
    assert_eq!(key(&mut t, Key::Named(keys::named::ENTER), 0, ""), b"\r");
    assert_eq!(
        key(&mut t, Key::Named(keys::named::BACKSPACE), 0, ""),
        b"\x7f"
    );
    assert_eq!(key(&mut t, Key::Named(keys::named::UP), 0, ""), b"\x1b[A");
    assert_eq!(key(&mut t, Key::Char('b'), keys::mods::ALT, "b"), b"\x1bb");
    assert_eq!(key(&mut t, Key::Named(keys::named::F1), 0, ""), b"\x1bOP");
    t.feed(b"\x1b[?1h");
    assert_eq!(key(&mut t, Key::Named(keys::named::UP), 0, ""), b"\x1bOA");
    t.feed(b"\x1b[>1u");
    assert_eq!(
        key(&mut t, Key::Named(keys::named::ESCAPE), 0, ""),
        b"\x1b[27u"
    );
}

#[test]
fn replies_go_back_to_the_program() {
    let mut t = new(10, 4);
    t.feed(b"ab\x1b[6n");
    assert_eq!(t.take_replies(), b"\x1b[1;3R");
    assert!(t.take_replies().is_empty());
    t.feed(b"\x07");
    assert!(t.take_bell());
    assert!(!t.take_bell());
    t.feed(b"\x1b]2;my title\x07");
    assert_eq!(t.title(), ("my title".into(), true));
}

#[test]
fn paste_is_bracketed_when_asked() {
    let mut t = new(10, 2);
    let text = "ls\nps";
    assert_eq!(t.paste(text), b"ls\rps");
    t.feed(b"\x1b[?2004h");
    assert_eq!(t.paste(text), b"\x1b[200~ls\nps\x1b[201~");
    assert!(t.focus(true).is_empty());
    t.feed(b"\x1b[?1004h");
    assert_eq!(t.focus(true), b"\x1b[I");
}

#[test]
fn mouse_selects_or_reports() {
    let mut t = new(20, 3);
    t.feed(b"hello world\r\nsecond line");
    let (r, _) = mouse(&mut t, MouseKind::Press, 7, 0, 0, 2);
    assert_eq!(r, MouseOutcome::SelectionChanged);
    let (r, _) = mouse(&mut t, MouseKind::Release, 7, 0, 0, 2);
    assert_eq!(r, MouseOutcome::SelectionDone);
    assert_eq!(t.selection_text().as_bytes(), b"world");
    let (_, cells) = snapshot(&mut t);
    assert_ne!(cells[7].flags & cf::SELECTED, 0);
    assert_eq!(cells[0].flags & cf::SELECTED, 0);
    mouse(&mut t, MouseKind::Press, 6, 0, 0, 1);
    mouse(&mut t, MouseKind::Move, 6, 1, 0, 1);
    mouse(&mut t, MouseKind::Release, 6, 1, 0, 1);
    assert_eq!(t.selection_text().as_bytes(), b"world\nsecond");
    assert!(t.clear_selection());
    assert!(!t.has_selection());
    t.feed(b"\x1b[?1000h\x1b[?1006h");
    let (r, bytes) = mouse(&mut t, MouseKind::Press, 2, 1, 0, 1);
    assert_eq!(r, MouseOutcome::Reported);
    assert_eq!(bytes, b"\x1b[<0;3;2M");
    let (r, _) = mouse(&mut t, MouseKind::Press, 2, 1, keys::mods::SHIFT, 2);
    assert_eq!(r, MouseOutcome::SelectionChanged);
}

#[test]
fn wheel_scrolls_back_or_goes_to_the_program() {
    let mut t = new(10, 3);
    for i in 0..10 {
        t.feed(format!("line{i}\r\n").as_bytes());
    }
    let (info, _) = snapshot(&mut t);
    assert_eq!(info.display_offset, 0);
    assert!(info.history_size >= 7);
    assert!(t.wheel(2, 0, 0, 0).is_empty());
    let (info, _) = snapshot(&mut t);
    assert_eq!(info.display_offset, 2);
    assert_eq!(
        info.cursor_shape,
        cursor::HIDDEN,
        "cursor is below the viewport"
    );
    key(&mut t, Key::Char('x'), 0, "x");
    let (info, _) = snapshot(&mut t);
    assert_eq!(info.display_offset, 0);
    t.scroll(Scroll::Top);
    let (info, _) = snapshot(&mut t);
    assert_eq!(info.display_offset, info.history_size);
    t.scroll(Scroll::Bottom);
    t.feed(b"\x1b[?1049h\x1b[?1007h");
    assert_eq!(t.wheel(1, 0, 0, 0), b"\x1b[A");
    let (info, _) = snapshot(&mut t);
    assert_ne!(info.modes & tm::ALT_SCREEN, 0);
}

#[test]
fn resize_reflows() {
    let mut t = new(10, 3);
    t.feed(b"0123456789abcdef");
    assert_eq!(row(&mut t, 0), "0123456789");
    assert_eq!(row(&mut t, 1), "abcdef");
    t.resize(20, 3, 10, 20);
    assert_eq!(row(&mut t, 0), "0123456789abcdef");
    let (info, _) = snapshot(&mut t);
    assert_eq!(info.cols, 20);
    t.feed(b"\x1b[18t");
    assert_eq!(t.take_replies(), b"\x1b[8;3;20t");
}

#[test]
fn cursor_styles() {
    let mut t = new(10, 2);
    t.feed(b"\x1b[6 q");
    assert_eq!(snapshot(&mut t).0.cursor_shape, cursor::BEAM);
    t.feed(b"\x1b[4 q");
    assert_eq!(snapshot(&mut t).0.cursor_shape, cursor::UNDERLINE);
    t.feed(b"\x1b[?25l");
    assert_eq!(snapshot(&mut t).0.cursor_shape, cursor::HIDDEN);
}

#[test]
fn reset_and_screen_text() {
    let mut t = new(10, 2);
    t.feed(b"abc");
    assert_eq!(t.screen_text().as_bytes(), b"abc");
    t.select_all();
    assert!(t.has_selection());
    t.reset();
    assert_eq!(row(&mut t, 0), "");
}

#[test]
fn snapshot_generation_advances_on_resize() {
    let mut t = new(10, 2);
    t.feed(b"hi");
    assert!(t.snapshot());
    let generation = t.info().generation;
    assert_ne!(generation, 0);
    assert!(!t.snapshot());
    t.resize(20, 4, 10, 20);
    assert!(t.snapshot());
    assert_ne!(t.info().generation, generation);
    assert_eq!(t.cells().len(), 80);
    assert_eq!(t.cells()[0].ch, 'h' as u32);
    assert_eq!(t.cells()[1].ch, 'i' as u32);
    assert!(!t.snapshot());
}

#[test]
fn huge_geometry_and_wheel_lines_do_not_overflow() {
    let mut t = new(10, 4);
    t.feed(b"hello world");
    t.resize(10, 4, u32::MAX, u32::MAX);

    let press = MouseEvent {
        kind: MouseKind::Press,
        button: MouseButton::Left,
        mods: 0,
        clicks: 1,
        col: 5,
        row: 2,
        right_half: true,
        x: u32::MAX,
        y: u32::MAX,
    };
    t.mouse(&press);
    let drag = MouseEvent {
        kind: MouseKind::Move,
        ..press
    };
    t.mouse(&drag);

    t.feed(b"\x1b[?1000h\x1b[?1006h");
    let _ = t.mouse(&press);
    let up = t.wheel(i32::MAX, 5, 2, 0);
    let down = t.wheel(i32::MIN, 5, 2, 0);
    assert!(!up.is_empty() && up.len() <= 1024 * 20);
    assert!(!down.is_empty() && down.len() <= 1024 * 20);

    t.feed(b"\x1b[?1000l\x1b[?1049h\x1b[?1007h");
    let arrows = t.wheel(i32::MAX, 0, 0, 0);
    assert_eq!(arrows.len(), 1024 * 3);
}

#[test]
fn ctrl_shift_char_with_c0_or_pua_text_preserves_shift() {
    let mut t = new(20, 4);
    t.feed(b"\x1b[>1u");

    assert_eq!(
        key(
            &mut t,
            Key::Char('c'),
            keys::mods::CTRL | keys::mods::SHIFT,
            "\x03"
        ),
        b"\x1b[99;6u"
    );
    assert_eq!(
        key(
            &mut t,
            Key::Char('c'),
            keys::mods::CTRL | keys::mods::SHIFT,
            "\u{F700}"
        ),
        b"\x1b[99;6u"
    );
    assert_eq!(
        key(
            &mut t,
            Key::Char('c'),
            keys::mods::CTRL | keys::mods::SHIFT,
            "a\x03"
        ),
        b"\x1b[99;6u"
    );
    assert_eq!(
        key(&mut t, Key::Named(keys::named::UP), 0, "\u{F700}"),
        key(&mut t, Key::Named(keys::named::UP), 0, "")
    );
    assert_eq!(key(&mut t, Key::Char('a'), keys::mods::SHIFT, "A"), b"A");
}

#[test]
fn pty_replies_capped_at_64k_without_splitting_sequences() {
    let mut t = new(20, 4);
    let query = "\x1b[>q".repeat(4000);
    t.feed(query.as_bytes());
    let replies = t.take_replies();
    assert!(!replies.is_empty());
    assert!(replies.len() <= vt::MAX_PTY_REPLY_BYTES);
    assert!(
        replies.ends_with(b"\x1b\\"),
        "reply must not be split mid-DCS sequence"
    );

    t.feed(b"\x1b[6n");
    assert_eq!(t.take_replies(), b"\x1b[1;1R");
}

#[test]
fn dimensions_and_scrollback_clamped() {
    let mut t = Term::new(u16::MAX, u16::MAX, usize::MAX).unwrap();
    assert_eq!(t.size(), (vt::MAX_COLS, vt::MAX_ROWS));
    t.resize(u16::MAX, u16::MAX, 0, 0);
    assert_eq!(t.size(), (vt::MAX_COLS, vt::MAX_ROWS));
    let small = Term::new(0, 0, 0).unwrap();
    assert_eq!(small.size(), (1, 1));
}

#[test]
fn shift_wheel_bypasses_mouse_and_alt_scroll_on_alt_screen() {
    let mut t = new(10, 4);
    t.feed(b"\x1b[?1049h\x1b[?1000h\x1b[?1006h\x1b[?1007h");
    assert!(!t.wheel(1, 0, 0, 0).is_empty());
    assert!(t.wheel(1, 0, 0, keys::mods::SHIFT).is_empty());

    t.feed(b"\x1b[?1000l");
    assert_eq!(t.wheel(1, 0, 0, 0), b"\x1b[A");
    assert!(t.wheel(1, 0, 0, keys::mods::SHIFT).is_empty());
}

#[test]
fn reset_and_esc_c_clear_pty_bell_and_mark_title_changed() {
    let mut t = new(10, 2);
    t.feed(b"\x1b]2;old\x07");
    assert_eq!(t.title(), ("old".into(), true));
    assert_eq!(t.title(), ("old".into(), false));
    t.feed(b"\x1b[6n\x07");
    t.reset();
    assert!(t.take_replies().is_empty());
    assert!(!t.take_bell());
    assert_eq!(t.title(), (String::new(), true));
    t.feed(b"\x1b]2;another\x07");
    assert_eq!(t.title(), ("another".into(), true));
    assert_eq!(t.title(), ("another".into(), false));
    t.feed(b"\x1b[6n\x07\x1bc");
    assert!(t.take_replies().is_empty());
    assert!(!t.take_bell());
    assert_eq!(t.title(), (String::new(), true));
}

#[test]
fn scrollback_retains_requested_lines_across_page_pruning() {
    let limit = 200u32;
    let mut t = Term::new(120, 4, limit as usize).unwrap();
    t.resize(120, 4, 10, 20);
    let mut saw_prune = false;
    let mut prev_history = 0u32;
    for i in 0..1500 {
        t.feed(format!("line-{i:04}\r\n").as_bytes());
        let (info, _) = snapshot(&mut t);
        if info.history_size < prev_history {
            saw_prune = true;
            assert!(
                info.history_size >= limit,
                "pruned below requested scrollback: got {}, expected at least {limit}",
                info.history_size
            );
        }
        prev_history = info.history_size;
    }
    assert!(saw_prune, "expected at least one page eviction");
    let (info, _) = snapshot(&mut t);
    assert!(info.history_size >= limit);

    let mut zero = Term::new(120, 4, 0).unwrap();
    zero.resize(120, 4, 10, 20);
    for i in 0..20 {
        zero.feed(format!("line-{i}\r\n").as_bytes());
    }
    let (zero_info, _) = snapshot(&mut zero);
    assert_eq!(zero_info.history_size, 0);
}
