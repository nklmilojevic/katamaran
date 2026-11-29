//! Bounded, panic-free HTTP/1.1 response framing over a `UnixStream`.

use std::io::{self, Read};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

const MAX_HEADER_BYTES: usize = 64 << 10;
const MAX_HEADERS: usize = 128;
const MAX_CHUNK_BYTES: usize = 16 << 20;
const MAX_CHUNK_LINE_BYTES: usize = 4096;
const MAX_TRAILER_BYTES: usize = 16 << 10;

pub(super) enum ReadStep {
    Bytes(usize),
    Eof,
    Stopped,
}

pub(super) fn read_some(
    stream: &mut UnixStream,
    buf: &mut [u8],
    stop: &AtomicBool,
    deadline: Instant,
) -> io::Result<ReadStep> {
    loop {
        if stop.load(Ordering::Acquire) {
            return Ok(ReadStep::Stopped);
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "k8s proxy read timed out",
            ));
        }
        match stream.read(buf) {
            Ok(0) => return Ok(ReadStep::Eof),
            Ok(n) => return Ok(ReadStep::Bytes(n)),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::Interrupted
                        | io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(e) => return Err(e),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BodyFraming {
    Chunked,
    ContentLength(usize),
    UntilEof,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ResponseHead {
    pub(super) status: u16,
    pub(super) framing: BodyFraming,
}

pub(super) fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

pub(super) fn read_response_head(
    stream: &mut UnixStream,
    stop: &AtomicBool,
    deadline: Instant,
) -> io::Result<Option<(ResponseHead, Vec<u8>)>> {
    let mut raw = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        if let Some(sep) = find_header_end(&raw) {
            let head = parse_response_head(&raw[..sep])?;
            let rest = raw.get(sep + 4..).unwrap_or(&[]).to_vec();
            return Ok(Some((head, rest)));
        }
        if raw.len() >= MAX_HEADER_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "HTTP response headers too large",
            ));
        }
        let max_read = (MAX_HEADER_BYTES - raw.len()).min(tmp.len());
        match read_some(stream, &mut tmp[..max_read], stop, deadline)? {
            ReadStep::Stopped => return Ok(None),
            ReadStep::Eof => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "incomplete HTTP response headers",
                ));
            }
            ReadStep::Bytes(n) => raw.extend_from_slice(&tmp[..n]),
        }
    }
}

pub(super) fn parse_response_head(raw: &[u8]) -> io::Result<ResponseHead> {
    if raw.len() > MAX_HEADER_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "HTTP response headers too large",
        ));
    }
    let text = std::str::from_utf8(raw)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 HTTP headers"))?;
    let mut lines = text.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing HTTP status line"))?;
    if status_line.bytes().any(|b| matches!(b, b'\r' | b'\n' | 0)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "malformed HTTP status line",
        ));
    }
    let mut parts = status_line.splitn(3, ' ');
    let version = parts.next().unwrap_or("");
    let code_str = parts.next().unwrap_or("");
    let valid_ver = version.len() == 8
        && version.starts_with("HTTP/1.")
        && version
            .as_bytes()
            .get(7)
            .is_some_and(|b| b.is_ascii_digit());
    let valid_code = code_str.len() == 3 && code_str.bytes().all(|b| b.is_ascii_digit());
    let status: u16 = if valid_ver && valid_code {
        code_str
            .parse::<u16>()
            .ok()
            .filter(|c| (100..=599).contains(c))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid HTTP status code"))?
    } else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "malformed HTTP status line",
        ));
    };

    let mut chunked = false;
    let mut content_length: Option<usize> = None;
    let mut header_count = 0usize;
    for line in lines {
        header_count += 1;
        if header_count > MAX_HEADERS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "too many HTTP response headers",
            ));
        }
        if line.bytes().any(|b| matches!(b, b'\r' | b'\n' | 0)) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "malformed HTTP header",
            ));
        }
        let Some((name, val)) = line.split_once(':') else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "malformed HTTP header",
            ));
        };
        if name.is_empty() || !name.bytes().all(is_http_token) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid HTTP header name",
            ));
        }
        let val = val.trim();
        if name.eq_ignore_ascii_case("transfer-encoding") {
            if val
                .split(',')
                .any(|tok| tok.trim().eq_ignore_ascii_case("chunked"))
            {
                chunked = true;
            }
        } else if name.eq_ignore_ascii_case("content-length") {
            if val.is_empty() || !val.bytes().all(|b| b.is_ascii_digit()) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid Content-Length",
                ));
            }
            let n = val.parse::<usize>().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "Content-Length overflow")
            })?;
            if let Some(prev) = content_length
                && prev != n
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "conflicting Content-Length",
                ));
            }
            content_length = Some(n);
        }
    }

    let framing = if chunked {
        BodyFraming::Chunked
    } else if let Some(n) = content_length {
        BodyFraming::ContentLength(n)
    } else {
        BodyFraming::UntilEof
    };
    Ok(ResponseHead { status, framing })
}

fn is_http_token(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

pub(super) enum ChunkState {
    Size,
    Data(usize),
    Crlf,
    Trailer { bytes_seen: usize },
    Done,
}

pub(super) enum BodyReader {
    Chunked {
        state: ChunkState,
        buf: Vec<u8>,
        total: usize,
        max_total: Option<usize>,
    },
    ContentLength {
        remaining: usize,
        max_total: Option<usize>,
        checked_limit: bool,
    },
    UntilEof {
        total: usize,
        max_total: Option<usize>,
    },
}

impl BodyReader {
    pub(super) fn new(framing: BodyFraming, max_total: Option<usize>) -> Self {
        match framing {
            BodyFraming::Chunked => Self::Chunked {
                state: ChunkState::Size,
                buf: Vec::new(),
                total: 0,
                max_total,
            },
            BodyFraming::ContentLength(n) => Self::ContentLength {
                remaining: n,
                max_total,
                checked_limit: false,
            },
            BodyFraming::UntilEof => Self::UntilEof {
                total: 0,
                max_total,
            },
        }
    }

    pub(super) fn is_finished(&self) -> bool {
        match self {
            Self::Chunked { state, .. } => matches!(state, ChunkState::Done),
            Self::ContentLength { remaining, .. } => *remaining == 0,
            Self::UntilEof { .. } => false,
        }
    }

    pub(super) fn feed(
        &mut self,
        data: &[u8],
        emit: &mut impl FnMut(&[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        match self {
            Self::ContentLength {
                remaining,
                max_total,
                checked_limit,
            } => {
                if !*checked_limit {
                    *checked_limit = true;
                    if let Some(cap) = *max_total
                        && *remaining > cap
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "HTTP body too large",
                        ));
                    }
                }
                let take = data.len().min(*remaining);
                if take > 0 {
                    emit(&data[..take])?;
                    *remaining -= take;
                }
                Ok(())
            }
            Self::UntilEof { total, max_total } => {
                if let Some(cap) = *max_total
                    && data.len() > cap.saturating_sub(*total)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "HTTP body too large",
                    ));
                }
                *total = total.saturating_add(data.len());
                if !data.is_empty() {
                    emit(data)?;
                }
                Ok(())
            }
            Self::Chunked {
                state,
                buf,
                total,
                max_total,
            } => {
                buf.extend_from_slice(data);
                let mut i = 0usize;
                let res = (|| -> io::Result<()> {
                    loop {
                        match *state {
                            ChunkState::Done => break,
                            ChunkState::Size => {
                                let rem = &buf[i..];
                                let Some(rel) = rem.iter().position(|&b| b == b'\n') else {
                                    if rem.len() > MAX_CHUNK_LINE_BYTES {
                                        return Err(io::Error::new(
                                            io::ErrorKind::InvalidData,
                                            "chunk header too long",
                                        ));
                                    }
                                    break;
                                };
                                if rel > MAX_CHUNK_LINE_BYTES {
                                    return Err(io::Error::new(
                                        io::ErrorKind::InvalidData,
                                        "chunk header too long",
                                    ));
                                }
                                let raw_line =
                                    rem[..rel].strip_suffix(b"\r").unwrap_or(&rem[..rel]);
                                let line_str = std::str::from_utf8(raw_line).map_err(|_| {
                                    io::Error::new(io::ErrorKind::InvalidData, "bad chunk size")
                                })?;
                                let hex = line_str.split(';').next().unwrap_or("").trim();
                                if hex.is_empty() || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                                    return Err(io::Error::new(
                                        io::ErrorKind::InvalidData,
                                        "bad chunk size",
                                    ));
                                }
                                let size = usize::from_str_radix(hex, 16).map_err(|_| {
                                    io::Error::new(io::ErrorKind::InvalidData, "bad chunk size")
                                })?;
                                if size > MAX_CHUNK_BYTES {
                                    return Err(io::Error::new(
                                        io::ErrorKind::InvalidData,
                                        "chunk too large",
                                    ));
                                }
                                if let Some(cap) = *max_total {
                                    if size > cap.saturating_sub(*total) {
                                        return Err(io::Error::new(
                                            io::ErrorKind::InvalidData,
                                            "HTTP body too large",
                                        ));
                                    }
                                    *total += size;
                                }
                                i += rel + 1;
                                *state = if size == 0 {
                                    ChunkState::Trailer { bytes_seen: 0 }
                                } else {
                                    ChunkState::Data(size)
                                };
                            }
                            ChunkState::Data(left) => {
                                let avail = buf.len().saturating_sub(i);
                                let take = left.min(avail);
                                if take == 0 {
                                    break;
                                }
                                emit(&buf[i..i + take])?;
                                i += take;
                                *state = if take == left {
                                    ChunkState::Crlf
                                } else {
                                    ChunkState::Data(left - take)
                                };
                            }
                            ChunkState::Crlf => {
                                if buf.len().saturating_sub(i) < 2 {
                                    break;
                                }
                                if buf.get(i..i + 2) != Some(b"\r\n") {
                                    return Err(io::Error::new(
                                        io::ErrorKind::InvalidData,
                                        "bad chunk terminator",
                                    ));
                                }
                                i += 2;
                                *state = ChunkState::Size;
                            }
                            ChunkState::Trailer { bytes_seen } => {
                                let rem = &buf[i..];
                                let Some(rel) = rem.iter().position(|&b| b == b'\n') else {
                                    if rem.len() > MAX_CHUNK_LINE_BYTES
                                        || bytes_seen.saturating_add(rem.len()) > MAX_TRAILER_BYTES
                                    {
                                        return Err(io::Error::new(
                                            io::ErrorKind::InvalidData,
                                            "chunk trailer too long",
                                        ));
                                    }
                                    break;
                                };
                                let new_seen = bytes_seen.saturating_add(rel + 1);
                                if rel > MAX_CHUNK_LINE_BYTES || new_seen > MAX_TRAILER_BYTES {
                                    return Err(io::Error::new(
                                        io::ErrorKind::InvalidData,
                                        "chunk trailer too long",
                                    ));
                                }
                                let raw_line = &rem[..rel];
                                i += rel + 1;
                                if raw_line.is_empty() || raw_line == b"\r" {
                                    *state = ChunkState::Done;
                                } else {
                                    *state = ChunkState::Trailer {
                                        bytes_seen: new_seen,
                                    };
                                }
                            }
                        }
                    }
                    Ok(())
                })();
                if i > 0 {
                    buf.drain(..i);
                }
                res
            }
        }
    }

    pub(super) fn finish_eof(&self) -> io::Result<()> {
        match self {
            Self::Chunked {
                state: ChunkState::Done,
                ..
            } => Ok(()),
            Self::Chunked { .. } => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated chunked response",
            )),
            Self::ContentLength { remaining: 0, .. } => Ok(()),
            Self::ContentLength { .. } => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated HTTP response",
            )),
            Self::UntilEof { .. } => Ok(()),
        }
    }
}
