//! Render-state extraction for `Vt`: viewport colors, cursor, dirty rows, cells, and
//! grapheme clusters.

use std::ptr;

use ghostty_vt_rs_sys as ffi;

use super::{ColorRgb, Style, Vt, default_style, from_rgb};

const MAX_GRAPHEMES_PER_CELL: usize = 1024;

/// One cell of the viewport as the render state has it, colors resolved.
#[derive(Clone, Copy, Default)]
pub struct RenderCell {
    pub codepoint: u32,
    pub wide: ffi::CellWide::Type,
    pub style: Option<Style>,
    /// Resolved foreground / background (palette applied), `None` for the default.
    pub fg: Option<u32>,
    pub bg: Option<u32>,
    pub selected: bool,
    /// The cell holds a grapheme cluster: base and combining characters (see `graphemes`).
    pub cluster: bool,
}

pub const WIDE: ffi::CellWide::Type = ffi::CellWide::WIDE;
pub const SPACER_TAIL: ffi::CellWide::Type = ffi::CellWide::SPACER_TAIL;
pub const SPACER_HEAD: ffi::CellWide::Type = ffi::CellWide::SPACER_HEAD;

/// libghostty-vt's render state of a terminal's viewport: rows it rebuilds only where they
/// changed, and marks dirty until read.
pub struct Render {
    state: ffi::RenderState,
    rows: ffi::RenderStateRowIterator,
    cells: ffi::RenderStateRowCells,
}

unsafe impl Send for Render {}

/// Render-state colors: default foreground / background, explicit cursor color, palette.
pub struct RenderColors {
    pub fg: u32,
    pub bg: u32,
    pub cursor: Option<u32>,
    pub palette: [u32; 256],
}

/// The cursor as the render state has it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RenderCursor {
    /// Viewport position, `None` when it is not on screen (scrolled back).
    pub at: Option<(u16, u16)>,
    pub wide_tail: bool,
    pub visible: bool,
    pub blinking: bool,
    pub style: ffi::CursorStyle::Type,
}

pub use ffi::CursorStyle;

impl Render {
    pub fn new() -> Option<Self> {
        let mut r = Self {
            state: ptr::null_mut(),
            rows: ptr::null_mut(),
            cells: ptr::null_mut(),
        };
        unsafe {
            if ffi::ghostty_render_state_new(ptr::null(), &mut r.state) != ffi::Result::SUCCESS
                || r.state.is_null()
            {
                return None;
            }
            if ffi::ghostty_render_state_row_iterator_new(ptr::null(), &mut r.rows)
                != ffi::Result::SUCCESS
                || r.rows.is_null()
            {
                return None;
            }
            if ffi::ghostty_render_state_row_cells_new(ptr::null(), &mut r.cells)
                != ffi::Result::SUCCESS
                || r.cells.is_null()
            {
                return None;
            }
        }
        Some(r)
    }

    /// Bring it up to date with `vt`; whether anything changed since rows were last read.
    pub fn update(&mut self, vt: &Vt) -> ffi::RenderStateDirty::Type {
        let mut dirty = ffi::RenderStateDirty::FULL;
        unsafe {
            ffi::ghostty_render_state_update(self.state, vt.raw());
            ffi::ghostty_render_state_get(
                self.state,
                ffi::RenderStateData::DIRTY,
                (&mut dirty as *mut ffi::RenderStateDirty::Type).cast(),
            );
        }
        dirty
    }

    pub fn colors(&self) -> RenderColors {
        let mut c = ffi::RenderStateColors {
            size: std::mem::size_of::<ffi::RenderStateColors>(),
            ..Default::default()
        };
        unsafe {
            ffi::ghostty_render_state_get(
                self.state,
                ffi::RenderStateData::COLORS,
                (&mut c as *mut ffi::RenderStateColors).cast(),
            )
        };
        RenderColors {
            fg: from_rgb(c.foreground),
            bg: from_rgb(c.background),
            cursor: c.cursor_has_value.then(|| from_rgb(c.cursor)),
            palette: c.palette.map(from_rgb),
        }
    }

    pub fn cursor(&self) -> RenderCursor {
        let mut c = ffi::RenderStateCursor {
            size: std::mem::size_of::<ffi::RenderStateCursor>(),
            ..Default::default()
        };
        unsafe {
            ffi::ghostty_render_state_get(
                self.state,
                ffi::RenderStateData::CURSOR,
                (&mut c as *mut ffi::RenderStateCursor).cast(),
            )
        };
        RenderCursor {
            at: c.viewport_has_value.then_some((c.viewport_x, c.viewport_y)),
            wide_tail: c.viewport_has_value && c.wide_tail,
            visible: c.visible,
            blinking: c.blinking,
            style: c.visual_style,
        }
    }

    /// For each viewport row (top to bottom), `f(row, cells)` when `want(row, dirty)`; then
    /// marks everything clean. Cells with a grapheme cluster get it in the second argument.
    pub fn rows(
        &mut self,
        mut want: impl FnMut(usize, bool) -> bool,
        mut f: impl FnMut(usize, Vec<RenderCell>, Vec<(u16, Vec<u32>)>),
    ) {
        use ffi::RenderStateRowCellsData as C;
        use ffi::RenderStateRowData as R;
        unsafe {
            let mut it = self.rows;
            if ffi::ghostty_render_state_get(
                self.state,
                ffi::RenderStateData::ROW_ITERATOR,
                (&mut it as *mut ffi::RenderStateRowIterator).cast(),
            ) != ffi::Result::SUCCESS
            {
                return;
            }
            let mut y = 0;
            while ffi::ghostty_render_state_row_iterator_next(it) {
                let mut dirty = true;
                ffi::ghostty_render_state_row_get(it, R::DIRTY, (&mut dirty as *mut bool).cast());
                if want(y, dirty) {
                    let mut cells = Vec::new();
                    let mut clusters = Vec::new();
                    let mut c = self.cells;
                    ffi::ghostty_render_state_row_get(
                        it,
                        R::CELLS,
                        (&mut c as *mut ffi::RenderStateRowCells).cast(),
                    );
                    let mut x: u16 = 0;
                    while ffi::ghostty_render_state_row_cells_next(c) {
                        let mut raw: ffi::Cell = 0;
                        ffi::ghostty_render_state_row_cells_get(
                            c,
                            C::RAW,
                            (&mut raw as *mut ffi::Cell).cast(),
                        );
                        let mut cell = RenderCell::default();
                        let mut has_styling = false;
                        let mut tag: ffi::CellContentTag::Type = 0;
                        ffi::ghostty_cell_get(
                            raw,
                            ffi::CellData::CODEPOINT,
                            (&mut cell.codepoint as *mut u32).cast(),
                        );
                        ffi::ghostty_cell_get(
                            raw,
                            ffi::CellData::WIDE,
                            (&mut cell.wide as *mut ffi::CellWide::Type).cast(),
                        );
                        ffi::ghostty_cell_get(
                            raw,
                            ffi::CellData::CONTENT_TAG,
                            (&mut tag as *mut ffi::CellContentTag::Type).cast(),
                        );
                        ffi::ghostty_cell_get(
                            raw,
                            ffi::CellData::HAS_STYLING,
                            (&mut has_styling as *mut bool).cast(),
                        );
                        if has_styling {
                            let mut st = default_style();
                            ffi::ghostty_render_state_row_cells_get(
                                c,
                                C::STYLE,
                                (&mut st as *mut Style).cast(),
                            );
                            cell.style = Some(st);
                        }
                        let mut rgb = ColorRgb::default();
                        if ffi::ghostty_render_state_row_cells_get(
                            c,
                            C::FG_COLOR,
                            (&mut rgb as *mut ColorRgb).cast(),
                        ) == ffi::Result::SUCCESS
                        {
                            cell.fg = Some(from_rgb(rgb));
                        }
                        if ffi::ghostty_render_state_row_cells_get(
                            c,
                            C::BG_COLOR,
                            (&mut rgb as *mut ColorRgb).cast(),
                        ) == ffi::Result::SUCCESS
                        {
                            cell.bg = Some(from_rgb(rgb));
                        }
                        ffi::ghostty_render_state_row_cells_get(
                            c,
                            C::SELECTED,
                            (&mut cell.selected as *mut bool).cast(),
                        );
                        if tag == ffi::CellContentTag::CODEPOINT_GRAPHEME {
                            let mut len = 0u32;
                            if ffi::ghostty_render_state_row_cells_get(
                                c,
                                C::GRAPHEMES_LEN,
                                (&mut len as *mut u32).cast(),
                            ) == ffi::Result::SUCCESS
                                && len > 0
                            {
                                let bounded = (len as usize).min(MAX_GRAPHEMES_PER_CELL);
                                let mut buf = vec![0u32; bounded];
                                let mut out = ffi::CodepointBuffer {
                                    ptr: buf.as_mut_ptr(),
                                    cap: buf.len(),
                                    len: 0,
                                };
                                let res = ffi::ghostty_render_state_row_cells_get(
                                    c,
                                    C::GRAPHEMES_BUF,
                                    (&mut out as *mut ffi::CodepointBuffer).cast(),
                                );
                                if res == ffi::Result::SUCCESS || res == ffi::Result::OUT_OF_SPACE {
                                    buf.truncate(out.len.min(buf.len()));
                                    if buf.len() > 1 {
                                        cell.cluster = true;
                                        clusters.push((x, buf));
                                    }
                                }
                            }
                        }
                        cells.push(cell);
                        x = x.saturating_add(1);
                    }
                    f(y, cells, clusters);
                }
                let clean = false;
                ffi::ghostty_render_state_row_set(
                    it,
                    ffi::RenderStateRowOption::DIRTY,
                    (&clean as *const bool).cast(),
                );
                y += 1;
            }
            let clean = ffi::RenderStateDirty::FALSE;
            ffi::ghostty_render_state_set(
                self.state,
                ffi::RenderStateOption::DIRTY,
                (&clean as *const ffi::RenderStateDirty::Type).cast(),
            );
        }
    }
}

impl Drop for Render {
    fn drop(&mut self) {
        unsafe {
            if !self.cells.is_null() {
                ffi::ghostty_render_state_row_cells_free(self.cells);
            }
            if !self.rows.is_null() {
                ffi::ghostty_render_state_row_iterator_free(self.rows);
            }
            if !self.state.is_null() {
                ffi::ghostty_render_state_free(self.state);
            }
        }
    }
}
