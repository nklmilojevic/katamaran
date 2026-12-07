use super::{CommentKind, CommentToken, Lang};

fn c_splice_advance(bytes: &[u8], mut i: usize) -> (usize, usize) {
    let n = bytes.len();
    let mut added_lines = 0usize;
    while i + 1 < n && bytes[i] == b'\\' {
        if bytes[i + 1] == b'\n' {
            i += 2;
            added_lines += 1;
        } else if bytes[i + 1] == b'\r' && i + 2 < n && bytes[i + 2] == b'\n' {
            i += 3;
            added_lines += 1;
        } else {
            break;
        }
    }
    (i, added_lines)
}

pub(super) fn scan_comments(src: &str, lang: Lang) -> Vec<CommentToken> {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut line_has_code = false;
    let mut prev_non_ws: Option<u8> = None;
    let mut prev_word = String::new();
    let mut out = Vec::new();

    while i < n {
        let b = bytes[i];
        if b == b'\n' {
            line += 1;
            line_has_code = false;
            prev_non_ws = None;
            prev_word.clear();
            i += 1;
            continue;
        }
        if b == b' ' || b == b'\t' || b == b'\r' {
            i += 1;
            continue;
        }

        if lang == Lang::Rust {
            if let Some((next_i, added_lines)) = try_skip_rust_raw_string(bytes, i) {
                line_has_code = true;
                line += added_lines;
                prev_non_ws = Some(b'"');
                prev_word.clear();
                i = next_i;
                continue;
            }
            if b == b'\'' {
                if let Some(next_i) = try_skip_rust_char_literal(src, i) {
                    line_has_code = true;
                    prev_non_ws = Some(b'\'');
                    prev_word.clear();
                    i = next_i;
                    continue;
                }
                line_has_code = true;
                prev_non_ws = Some(b'\'');
                prev_word.clear();
                i += 1;
                continue;
            }
        }

        if lang == Lang::Swift {
            if let Some((next_i, new_line)) = try_skip_swift_extended_regex(bytes, i, line) {
                line_has_code = true;
                line = new_line;
                prev_non_ws = Some(b'#');
                prev_word.clear();
                i = next_i;
                continue;
            }
            if let Some((next_i, new_line)) = try_skip_swift_string(src, i, line, &mut out) {
                line_has_code = true;
                line = new_line;
                prev_non_ws = Some(b'"');
                prev_word.clear();
                i = next_i;
                continue;
            }
            if b == b'/'
                && let Some(next_i) = try_skip_swift_bare_regex(bytes, i, prev_non_ws, &prev_word)
            {
                line_has_code = true;
                prev_non_ws = Some(b'/');
                prev_word.clear();
                i = next_i;
                continue;
            }
        }

        if lang != Lang::Swift && b == b'"' {
            line_has_code = true;
            let (next_i, added_lines) = skip_quoted_string(bytes, i);
            line += added_lines;
            prev_non_ws = Some(b'"');
            prev_word.clear();
            i = next_i;
            continue;
        }

        if lang == Lang::C && b == b'\'' {
            line_has_code = true;
            let (next_i, added_lines) = skip_c_char_literal(bytes, i);
            line += added_lines;
            prev_non_ws = Some(b'\'');
            prev_word.clear();
            i = next_i;
            continue;
        }

        if lang == Lang::C && b == b'/' {
            let (after_slash, splice_lines) = c_splice_advance(bytes, i + 1);
            if after_slash < n && bytes[after_slash] == b'/' {
                let start = i;
                let start_line = line;
                line += splice_lines;
                i = after_slash + 1;
                while i < n {
                    let (spliced_i, more_lines) = c_splice_advance(bytes, i);
                    if more_lines > 0 {
                        line += more_lines;
                        i = spliced_i;
                        continue;
                    }
                    if bytes[i] == b'\n' {
                        break;
                    }
                    i += 1;
                }
                let logical = unsplice_c_lines(&src[start..i]);
                push_line_comment(&logical, start_line, line_has_code, &mut out);
                continue;
            }
            if after_slash < n && bytes[after_slash] == b'*' {
                let (next_i, new_line) = consume_c_block_comment(
                    src,
                    i,
                    after_slash + 1,
                    line,
                    line + splice_lines,
                    line_has_code,
                    &mut out,
                );
                line = new_line;
                i = next_i;
                continue;
            }
        }

        if i + 1 < n && b == b'/' && bytes[i + 1] == b'/' {
            let start = i;
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            push_line_comment(&src[start..i], line, line_has_code, &mut out);
            continue;
        }

        if i + 1 < n && b == b'/' && bytes[i + 1] == b'*' {
            let (next_i, new_line) =
                consume_block_comment(src, i, line, lang != Lang::C, line_has_code, &mut out);
            line = new_line;
            i = next_i;
            continue;
        }

        line_has_code = true;
        prev_non_ws = Some(b);
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            prev_word.clear();
            prev_word.push_str(&src[start..i]);
            prev_non_ws = Some(bytes[i - 1]);
            continue;
        }
        prev_word.clear();
        i += 1;
    }

    out
}

fn unsplice_c_lines(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let bytes = raw.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    while i < n {
        let (next_i, lines) = c_splice_advance(bytes, i);
        if lines > 0 {
            i = next_i;
            continue;
        }
        let ch = raw[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn push_line_comment(raw: &str, line: usize, inline: bool, out: &mut Vec<CommentToken>) {
    let kind = if raw.starts_with("///") && !raw.starts_with("////") {
        CommentKind::OuterDoc
    } else if raw.starts_with("//!") {
        CommentKind::InnerDoc
    } else {
        CommentKind::Line
    };
    out.push(CommentToken {
        line,
        kind,
        text: raw.to_string(),
        inline,
    });
}

fn consume_c_block_comment(
    src: &str,
    start: usize,
    mut i: usize,
    start_line: usize,
    mut line: usize,
    inline: bool,
    out: &mut Vec<CommentToken>,
) -> (usize, usize) {
    let bytes = src.as_bytes();
    let n = bytes.len();
    while i < n {
        if bytes[i] == b'*' {
            let (after_star, splice_lines) = c_splice_advance(bytes, i + 1);
            if after_star < n && bytes[after_star] == b'/' {
                line += splice_lines;
                i = after_star + 1;
                break;
            }
        }
        if bytes[i] == b'\n' {
            line += 1;
        }
        i += 1;
    }
    out.push(CommentToken {
        line: start_line,
        kind: CommentKind::Block,
        text: src[start..i].to_string(),
        inline,
    });
    (i, line)
}

fn consume_block_comment(
    src: &str,
    start: usize,
    start_line: usize,
    nested: bool,
    inline: bool,
    out: &mut Vec<CommentToken>,
) -> (usize, usize) {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut i = start + 2;
    let mut line = start_line;
    let mut depth = 1usize;
    while i < n && depth > 0 {
        if nested && i + 1 < n && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            depth += 1;
            i += 2;
        } else if i + 1 < n && bytes[i] == b'*' && bytes[i + 1] == b'/' {
            depth -= 1;
            i += 2;
        } else {
            if bytes[i] == b'\n' {
                line += 1;
            }
            i += 1;
        }
    }
    out.push(CommentToken {
        line: start_line,
        kind: CommentKind::Block,
        text: src[start..i].to_string(),
        inline,
    });
    (i, line)
}

pub(super) fn try_skip_rust_raw_string(bytes: &[u8], i: usize) -> Option<(usize, usize)> {
    let n = bytes.len();
    let mut j = if bytes[i] == b'r' {
        i + 1
    } else if (bytes[i] == b'b' || bytes[i] == b'c') && i + 1 < n && bytes[i + 1] == b'r' {
        i + 2
    } else {
        return None;
    };
    if i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_') {
        return None;
    }
    let mut hashes = 0usize;
    while j < n && bytes[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    if j >= n || bytes[j] != b'"' {
        return None;
    }
    j += 1;
    let mut added_lines = 0usize;
    while j < n {
        if bytes[j] == b'\n' {
            added_lines += 1;
            j += 1;
            continue;
        }
        if bytes[j] == b'"' {
            let mut k = 0usize;
            while k < hashes && j + 1 + k < n && bytes[j + 1 + k] == b'#' {
                k += 1;
            }
            if k == hashes {
                return Some((j + 1 + hashes, added_lines));
            }
        }
        j += 1;
    }
    Some((n, added_lines))
}

pub(super) fn try_skip_rust_char_literal(src: &str, i: usize) -> Option<usize> {
    let bytes = src.as_bytes();
    let n = bytes.len();
    if i + 1 >= n {
        return None;
    }
    if bytes[i + 1] == b'\\' {
        if i + 2 >= n || bytes[i + 2] == b'\n' {
            return None;
        }
        let mut j = i + 3;
        while j < n && bytes[j] != b'\n' {
            if bytes[j] == b'\'' {
                return Some(j + 1);
            }
            j += 1;
        }
        return None;
    }
    let ch = src[i + 1..].chars().next()?;
    let end = i + 1 + ch.len_utf8();
    if end < n && bytes[end] == b'\'' {
        Some(end + 1)
    } else {
        None
    }
}

pub(super) fn skip_quoted_string(bytes: &[u8], mut i: usize) -> (usize, usize) {
    let n = bytes.len();
    let mut added_lines = 0usize;
    i += 1;
    while i < n {
        if bytes[i] == b'\\' && i + 1 < n {
            if bytes[i + 1] == b'\n' {
                added_lines += 1;
            }
            i += 2;
            continue;
        }
        if bytes[i] == b'\n' {
            added_lines += 1;
        }
        if bytes[i] == b'"' {
            return (i + 1, added_lines);
        }
        i += 1;
    }
    (n, added_lines)
}

fn skip_c_char_literal(bytes: &[u8], mut i: usize) -> (usize, usize) {
    let n = bytes.len();
    let mut added_lines = 0usize;
    i += 1;
    while i < n {
        if bytes[i] == b'\\' && i + 1 < n {
            if bytes[i + 1] == b'\n' {
                added_lines += 1;
            }
            i += 2;
            continue;
        }
        if bytes[i] == b'\n' {
            added_lines += 1;
        }
        if bytes[i] == b'\'' {
            return (i + 1, added_lines);
        }
        i += 1;
    }
    (n, added_lines)
}

fn try_skip_swift_bare_regex(
    bytes: &[u8],
    i: usize,
    prev_non_ws: Option<u8>,
    prev_word: &str,
) -> Option<usize> {
    let n = bytes.len();
    if i + 1 >= n || bytes[i] != b'/' {
        return None;
    }
    let next = bytes[i + 1];
    if matches!(
        next,
        b'/' | b'*' | b' ' | b'\t' | b'\r' | b'\n' | b')' | b',' | b';' | b']' | b'}'
    ) {
        return None;
    }
    let after_keyword = matches!(
        prev_word,
        "return" | "throw" | "case" | "in" | "where" | "try" | "await" | "yield" | "do"
    );
    let can_start_regex = after_keyword
        || match prev_non_ws {
            None => true,
            Some(b) => matches!(
                b,
                b'=' | b'(' | b',' | b':' | b'[' | b'{' | b'?' | b'~' | b';' | b'&' | b'|'
            ),
        };
    if !can_start_regex {
        return None;
    }
    let mut j = i + 1;
    while j < n {
        let b = bytes[j];
        if b == b'\n' || b == b'\r' {
            return None;
        }
        if b == b'\\' && j + 1 < n && bytes[j + 1] != b'\n' {
            j += 2;
            continue;
        }
        if b == b'/' {
            return if matches!(bytes[j - 1], b' ' | b'\t') {
                None
            } else {
                Some(j + 1)
            };
        }
        j += 1;
    }
    None
}

fn try_skip_swift_extended_regex(
    bytes: &[u8],
    i: usize,
    mut line: usize,
) -> Option<(usize, usize)> {
    let n = bytes.len();
    let mut j = i;
    let mut hashes = 0usize;
    while j < n && bytes[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    if hashes == 0 || j >= n || bytes[j] != b'/' {
        return None;
    }
    j += 1;
    while j < n {
        if bytes[j] == b'\\' && j + 1 < n {
            if bytes[j + 1] == b'\n' {
                line += 1;
            }
            j += 2;
            continue;
        }
        if bytes[j] == b'\n' {
            line += 1;
            j += 1;
            continue;
        }
        if bytes[j] == b'/' && has_n_hashes(bytes, j + 1, hashes) {
            return Some((j + 1 + hashes, line));
        }
        j += 1;
    }
    Some((n, line))
}

fn try_skip_swift_string(
    src: &str,
    i: usize,
    mut line: usize,
    out: &mut Vec<CommentToken>,
) -> Option<(usize, usize)> {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut j = i;
    let mut hashes = 0usize;
    while j < n && bytes[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    if j >= n || bytes[j] != b'"' {
        return None;
    }
    let multiline = j + 2 < n && bytes[j + 1] == b'"' && bytes[j + 2] == b'"';
    j += if multiline { 3 } else { 1 };

    while j < n {
        if bytes[j] == b'\\' {
            let mut k = 0usize;
            while k < hashes && j + 1 + k < n && bytes[j + 1 + k] == b'#' {
                k += 1;
            }
            if k == hashes && j + 1 + hashes < n {
                let after = j + 1 + hashes;
                if bytes[after] == b'(' {
                    let (next_j, next_line) = scan_swift_interpolation(src, after + 1, line, out);
                    line = next_line;
                    j = next_j;
                    continue;
                }
                if bytes[after] == b'\n' {
                    line += 1;
                }
                j = after + 1;
                continue;
            }
        }
        if bytes[j] == b'\n' {
            line += 1;
            j += 1;
            continue;
        }
        if multiline {
            if j + 2 < n
                && bytes[j] == b'"'
                && bytes[j + 1] == b'"'
                && bytes[j + 2] == b'"'
                && has_n_hashes(bytes, j + 3, hashes)
            {
                return Some((j + 3 + hashes, line));
            }
        } else if bytes[j] == b'"' && has_n_hashes(bytes, j + 1, hashes) {
            return Some((j + 1 + hashes, line));
        }
        j += 1;
    }

    Some((n, line))
}

fn scan_swift_interpolation(
    src: &str,
    mut i: usize,
    mut line: usize,
    out: &mut Vec<CommentToken>,
) -> (usize, usize) {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut depth = 1usize;
    let mut line_has_code = true;
    let mut prev_non_ws: Option<u8> = Some(b'(');
    let mut prev_word = String::new();
    while i < n && depth > 0 {
        if let Some((next_i, next_line)) = try_skip_swift_extended_regex(bytes, i, line) {
            line_has_code = true;
            line = next_line;
            prev_non_ws = Some(b'#');
            prev_word.clear();
            i = next_i;
            continue;
        }
        if let Some((next_i, next_line)) = try_skip_swift_string(src, i, line, out) {
            line_has_code = true;
            line = next_line;
            prev_non_ws = Some(b'"');
            prev_word.clear();
            i = next_i;
            continue;
        }
        if bytes[i] == b'/'
            && let Some(next_i) = try_skip_swift_bare_regex(bytes, i, prev_non_ws, &prev_word)
        {
            line_has_code = true;
            prev_non_ws = Some(b'/');
            prev_word.clear();
            i = next_i;
            continue;
        }
        if i + 1 < n && bytes[i] == b'/' && bytes[i + 1] == b'/' {
            let start = i;
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            push_line_comment(&src[start..i], line, line_has_code, out);
            continue;
        }
        if i + 1 < n && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            let (next_i, next_line) = consume_block_comment(src, i, line, true, line_has_code, out);
            line = next_line;
            i = next_i;
            continue;
        }
        match bytes[i] {
            b'(' => {
                depth += 1;
                line_has_code = true;
                prev_non_ws = Some(b'(');
                prev_word.clear();
            }
            b')' => {
                depth -= 1;
                line_has_code = true;
                prev_non_ws = Some(b')');
                prev_word.clear();
            }
            b'\n' => {
                line += 1;
                line_has_code = false;
                prev_non_ws = None;
                prev_word.clear();
            }
            b' ' | b'\t' | b'\r' => {}
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                line_has_code = true;
                prev_word.clear();
                prev_word.push_str(&src[start..i]);
                prev_non_ws = Some(bytes[i - 1]);
                continue;
            }
            b => {
                line_has_code = true;
                prev_non_ws = Some(b);
                prev_word.clear();
            }
        }
        i += 1;
    }
    (i, line)
}

fn has_n_hashes(bytes: &[u8], start: usize, count: usize) -> bool {
    if start + count > bytes.len() {
        return false;
    }
    bytes[start..start + count].iter().all(|&b| b == b'#')
}
