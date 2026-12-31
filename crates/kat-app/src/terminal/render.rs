use super::metal::Metal;
use kat_term::{
    GridInfo, Term, Theme,
    term::{NO_COLOR, cf, cursor, tm},
};
use objc2::{rc::Retained, runtime::AnyObject};
use objc2_app_kit::*;
use objc2_foundation::*;
use std::collections::HashMap;

pub const LEFT: f64 = 8.;
pub const TOP: f64 = 6.;

pub fn theme(view: &NSView) -> Theme {
    let dark = unsafe {
        let options = NSArray::from_slice(&[NSAppearanceNameDarkAqua, NSAppearanceNameAqua]);
        view.effectiveAppearance()
            .bestMatchFromAppearancesWithNames(&options)
            .as_deref()
            == Some(NSAppearanceNameDarkAqua)
    };
    if dark {
        Theme {
            foreground: 0xDCDFE4,
            background: 0x1F2023,
            cursor: 0xDCDFE4,
            cursor_text: 0x1F2023,
            selection_fg: 0xFFFFFF,
            selection_bg: 0x3E5A85,
            palette: [
                0x2C2E33, 0xE06C75, 0x98C379, 0xE5C07B, 0x61AFEF, 0xC678DD, 0x56B6C2, 0xDCDFE4,
                0x5C6370, 0xF2777A, 0xB5E08F, 0xF4D58D, 0x82C4FF, 0xDA9AEB, 0x7FD3DD, 0xFFFFFF,
            ],
            dark,
        }
    } else {
        Theme {
            foreground: 0x24292F,
            background: 0xFFFFFF,
            cursor: 0x24292F,
            cursor_text: 0xFFFFFF,
            selection_fg: 0x24292F,
            selection_bg: 0xB6D7FF,
            palette: [
                0x24292F, 0xCF222E, 0x116329, 0x7D4E00, 0x0550AE, 0x8250DF, 0x1B7C83, 0x6E7781,
                0x57606A, 0xA40E26, 0x1A7F37, 0x633C01, 0x218BFF, 0xA475F9, 0x3192AA, 0x8C959F,
            ],
            dark,
        }
    }
}

fn color(rgb: u32) -> Retained<NSColor> {
    let channel = |n: u32| ((rgb >> n) & 255) as f64 / 255.;
    NSColor::colorWithSRGBRed_green_blue_alpha(channel(16), channel(8), channel(0), 1.)
}

fn paint(gpu: &mut Option<&mut Metal>, rgb: u32, rect: NSRect) -> Option<()> {
    if let Some(gpu) = gpu {
        return gpu.fill(rgb, rect);
    }
    fill(rgb, rect);
    Some(())
}

fn fill(rgb: u32, rect: NSRect) {
    color(rgb).setFill();
    NSBezierPath::fillRect(rect)
}

type Attributes = NSDictionary<NSAttributedStringKey, AnyObject>;

pub(super) fn attrs(font: &NSFont, fg: u32) -> Retained<Attributes> {
    unsafe {
        Attributes::from_slices(
            &[NSFontAttributeName, NSForegroundColorAttributeName],
            &[font, &*color(fg)],
        )
    }
}

pub struct Renderer {
    fonts: [Retained<NSFont>; 4],
    pub cell: NSSize,
    offset: f64,
    gpu: Option<Metal>,
    pub sample: Option<super::automation::Sample>,
}

impl Renderer {
    pub fn new(mtm: MainThreadMarker, scale: f64) -> Self {
        let prefs = NSUserDefaults::standardUserDefaults();
        let size = prefs.doubleForKey(ns_string!("terminalFontSize"));
        let size = if (4.0..=96.0).contains(&size) {
            size
        } else {
            12.0
        };
        let font = prefs
            .stringForKey(ns_string!("terminalFontFamily"))
            .and_then(|name| NSFont::fontWithName_size(&name, size))
            .unwrap_or_else(|| NSFont::monospacedSystemFontOfSize_weight(size, 0.));
        let manager = NSFontManager::sharedFontManager(mtm);
        let bold = manager.convertFont_toHaveTrait(&font, NSFontTraitMask::BoldFontMask);
        let italic = manager.convertFont_toHaveTrait(&font, NSFontTraitMask::ItalicFontMask);
        let both = manager.convertFont_toHaveTrait(&bold, NSFontTraitMask::ItalicFontMask);
        let size = unsafe { ns_string!("M").sizeWithAttributes(Some(&attrs(&font, 0))) };
        let width = (size.width * scale).round().max(1.) / scale;
        let natural = (font.ascender() - font.descender() + font.leading()) * scale;
        let height = (natural.ceil() * 1.1).ceil().max(1.) / scale;
        Self {
            fonts: [font, bold, italic, both],
            cell: NSSize::new(width, height),
            offset: (height - size.height) * 0.5,
            gpu: None,
            sample: None,
        }
    }

    pub fn rect(&self, col: u16, row: u16) -> NSRect {
        NSRect::new(
            NSPoint::new(
                LEFT + f64::from(col) * self.cell.width,
                TOP + f64::from(row) * self.cell.height,
            ),
            self.cell,
        )
    }

    pub fn cursor_rect(&self, info: &GridInfo) -> NSRect {
        let mut r = self.rect(info.cursor_col, info.cursor_row);
        if info.cursor_wide {
            r.size.width *= 2.;
        }
        r
    }

    pub fn detach(&mut self) {
        self.gpu.take();
    }

    pub fn attach(&mut self, view: &NSView, scale: f64) {
        self.gpu = Metal::new(view, scale);
    }

    pub fn draw(
        &mut self,
        view: &NSView,
        term: &Term,
        dirty: NSRect,
        focused: bool,
        blink: bool,
        marked: &str,
    ) {
        if marked.is_empty()
            && let Some(mut gpu) = self.gpu.take()
        {
            gpu.hidden(false);
            gpu.begin(view.bounds());
            let presented = self
                .draw_grid(term, view.bounds(), focused, blink, Some(&mut gpu))
                .is_some()
                && gpu
                    .present(term.info().background, self.sample.take())
                    .is_some();
            self.gpu = Some(gpu);
            if presented {
                return;
            }
        }
        if let Some(gpu) = &self.gpu {
            gpu.hidden(true);
        }
        fill(term.info().background, dirty);
        self.draw_grid(term, dirty, focused, blink, None);
        let info = term.info();

        if !marked.is_empty() {
            let text = NSString::from_str(marked);
            let attr = attrs(&self.fonts[0], info.foreground);
            let mut r = self.cursor_rect(info);
            r.size.width = unsafe { text.sizeWithAttributes(Some(&attr)) }.width;
            fill(info.selection_bg, r);
            unsafe {
                text.drawAtPoint_withAttributes(r.origin, Some(&attr));
            }
        }
    }

    fn draw_grid(
        &self,
        term: &Term,
        dirty: NSRect,
        focused: bool,
        blink: bool,
        mut gpu: Option<&mut Metal>,
    ) -> Option<()> {
        let info = term.info();
        if info.cols == 0 {
            return Some(());
        }
        let shape = if info.modes & tm::SHOW_CURSOR == 0
            || info.cursor_shape == cursor::HIDDEN
            || (focused && info.cursor_blinking && !blink)
        {
            cursor::HIDDEN
        } else if !focused {
            cursor::HOLLOW_BLOCK
        } else {
            info.cursor_shape
        };
        let mut styles = HashMap::new();
        let mut clusters = term.clusters().peekable();
        for (index, cell) in term.cells().iter().enumerate() {
            let col = (index % info.cols as usize) as u16;
            let row = (index / info.cols as usize) as u16;
            let cluster = clusters.next_if(|&(r, c, _)| (r, c) == (row, col));
            let mut rect = self.rect(col, row);
            if rect.origin.y + self.cell.height < dirty.origin.y
                || rect.origin.y > dirty.origin.y + dirty.size.height
            {
                continue;
            }
            let flags = cell.flags;
            if flags & cf::WIDE_SPACER != 0 {
                continue;
            }
            if flags & cf::WIDE != 0 {
                rect.size.width *= 2.;
            }
            let (fg, bg) =
                if shape == cursor::BLOCK && col == info.cursor_col && row == info.cursor_row {
                    (info.cursor_text_color, info.cursor_color)
                } else if flags & cf::SELECTED != 0 {
                    (info.selection_fg, info.selection_bg)
                } else {
                    (cell.fg, cell.bg)
                };
            if bg != info.background {
                paint(&mut gpu, bg, rect)?;
            }
            if flags & cf::HIDDEN != 0 {
                continue;
            }
            let mut buf = [0; 4];
            let text = cluster
                .map(|(_, _, text)| text)
                .unwrap_or_else(|| char::from_u32(cell.ch).unwrap_or(' ').encode_utf8(&mut buf));
            if text != " " && text != "\0" {
                let style = (flags & (cf::BOLD | cf::ITALIC)) as usize;
                if let Some(gpu) = gpu.as_mut() {
                    gpu.text(rect, style, &self.fonts[style], text, fg)?;
                } else {
                    if styles.len() >= 256 {
                        styles.clear();
                    }
                    let attr = styles
                        .entry((style, fg))
                        .or_insert_with(|| attrs(&self.fonts[style], fg));
                    let point = NSPoint::new(rect.origin.x, rect.origin.y + self.offset);
                    unsafe {
                        NSString::from_str(text).drawAtPoint_withAttributes(point, Some(attr));
                    }
                }
            }
            if flags & cf::STRIKEOUT != 0 {
                paint(
                    &mut gpu,
                    fg,
                    NSRect::new(
                        NSPoint::new(rect.origin.x, rect.origin.y + self.cell.height * 0.5),
                        NSSize::new(rect.size.width, 1.),
                    ),
                )?;
            }
            if flags
                & (cf::UNDERLINE
                    | cf::DOUBLE_UNDERLINE
                    | cf::DOTTED_UNDERLINE
                    | cf::DASHED_UNDERLINE
                    | cf::UNDERCURL)
                != 0
            {
                let line = if cell.ul == NO_COLOR { fg } else { cell.ul };
                let y = rect.origin.y + self.cell.height - 2.;
                for x in 0..rect.size.width.ceil() as i32 {
                    let y = if flags & cf::UNDERCURL != 0 {
                        y + ((rect.origin.x + x as f64) * 1.1).sin()
                    } else {
                        y
                    };
                    if flags & cf::DOTTED_UNDERLINE != 0 && x % 2 == 1
                        || flags & cf::DASHED_UNDERLINE != 0 && x % 6 >= 4
                    {
                        continue;
                    }
                    paint(
                        &mut gpu,
                        line,
                        NSRect::new(
                            NSPoint::new(rect.origin.x + x as f64, y),
                            NSSize::new(1., 1.),
                        ),
                    )?;
                }
                if flags & cf::DOUBLE_UNDERLINE != 0 {
                    paint(
                        &mut gpu,
                        line,
                        NSRect::new(
                            NSPoint::new(rect.origin.x, y - 2.),
                            NSSize::new(rect.size.width, 1.),
                        ),
                    )?;
                }
            }
        }
        let mut r = self.cursor_rect(info);
        match shape {
            cursor::BEAM => {
                r.size.width = 1.5;
                paint(&mut gpu, info.cursor_color, r)?;
            }
            cursor::UNDERLINE => {
                r.origin.y += r.size.height - 1.5;
                r.size.height = 1.5;
                paint(&mut gpu, info.cursor_color, r)?;
            }
            cursor::HOLLOW_BLOCK => {
                let width = r.size.width;
                let height = r.size.height;
                for (x, y, w, h) in [
                    (0., 0., width, 1.),
                    (0., height - 1., width, 1.),
                    (0., 0., 1., height),
                    (width - 1., 0., 1., height),
                ] {
                    paint(
                        &mut gpu,
                        info.cursor_color,
                        NSRect::new(
                            NSPoint::new(r.origin.x + x, r.origin.y + y),
                            NSSize::new(w, h),
                        ),
                    )?;
                }
            }
            _ => {}
        }
        Some(())
    }
}
