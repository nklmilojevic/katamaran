use super::*;
use crate::client::logs::{Source, Update, Worker};
use objc2_foundation::NSRange;
use std::collections::VecDeque;

#[derive(Default)]
pub(super) struct Logs {
    worker: Option<Worker>,
    active: Option<Active>,
}

struct Active {
    source: Source,
    rx: tokio::sync::mpsc::Receiver<Update>,
    tail: Vec<u8>,
    batches: VecDeque<usize>,
    ended: bool,
}

impl Logs {
    pub fn stop(&mut self) {
        if self.active.take().is_some()
            && let Some(worker) = &self.worker
        {
            worker.stop();
        }
    }

    pub fn refresh_containers<'a>(&mut self, mut running: impl Iterator<Item = &'a str>) {
        if let Some(Active {
            source: Source::Container(id),
            ended: true,
            ..
        }) = &self.active
            && running.any(|current| current == id)
        {
            self.stop()
        }
    }

    pub fn poll(&mut self, source: Source, text: &NSTextView) {
        if self.active.as_ref().is_none_or(|a| a.source != source) {
            if self.worker.is_none() {
                match Worker::start() {
                    Ok(worker) => self.worker = Some(worker),
                    Err(err) => {
                        text.setString(&ns(&err.to_string()));
                        return;
                    }
                }
            }
            let Some(worker) = &self.worker else { return };
            self.active = Some(Active {
                rx: worker.select(source.clone()),
                source,
                tail: Vec::new(),
                batches: VecDeque::new(),
                ended: false,
            });
            text.setString(&ns(""));
        }
        if let Some(active) = &mut self.active {
            active.render(text)
        }
    }
}

impl Active {
    fn render(&mut self, text: &NSTextView) {
        let mut bytes = std::mem::take(&mut self.tail);
        while bytes.len() < 256 * 1024
            && let Ok(update) = self.rx.try_recv()
        {
            match update {
                Update::Clear => {
                    bytes.clear();
                    self.batches.clear();
                    text.setString(&ns(""));
                }
                Update::End => self.ended = true,
                Update::Append(data) => bytes.extend_from_slice(&data),
            }
        }
        if bytes.is_empty() {
            return;
        }
        let decoded = decode(&bytes, &mut self.tail, self.ended);
        if decoded.is_empty() {
            return;
        }
        let value = ns(&decoded);
        let mut end = text.string().length();
        if end != self.batches.iter().sum::<usize>() {
            self.batches.clear();
            text.setString(&ns(""));
            end = 0;
        }
        let visible = text.visibleRect();
        let follow =
            end == 0 || visible.origin.y + visible.size.height >= text.bounds().size.height - 1.;
        let mut drop_len = 0;
        while end + value.length() > 2 * 1024 * 1024 || self.batches.len() >= 10_000 {
            let Some(n) = self.batches.pop_front() else {
                break;
            };
            end -= n;
            drop_len += n;
        }
        if drop_len != 0 {
            text.replaceCharactersInRange_withString(NSRange::new(0, drop_len), &ns(""))
        }
        text.replaceCharactersInRange_withString(NSRange::new(end, 0), &value);
        self.batches.push_back(value.length());
        if follow {
            text.scrollRangeToVisible(NSRange::new(end + value.length(), 0))
        }
    }
}

fn decode(bytes: &[u8], tail: &mut Vec<u8>, end_of_stream: bool) -> String {
    let mut decoded = String::new();
    let mut chunks = bytes.utf8_chunks().peekable();
    while let Some(chunk) = chunks.next() {
        decoded.push_str(chunk.valid());
        if !chunk.invalid().is_empty() {
            if !end_of_stream
                && std::str::from_utf8(chunk.invalid()).is_err_and(|e| e.error_len().is_none())
                && chunks.peek().is_none()
            {
                tail.extend_from_slice(chunk.invalid());
            } else {
                decoded.push(char::REPLACEMENT_CHARACTER);
            }
        }
    }
    decoded
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reconnects_only_ended_streams_for_running_containers() {
        let mut logs = Logs {
            worker: None,
            active: Some(Active {
                source: Source::Container("selected".into()),
                rx: tokio::sync::mpsc::channel(1).1,
                tail: Vec::new(),
                batches: VecDeque::new(),
                ended: false,
            }),
        };
        logs.refresh_containers(["selected"].into_iter());
        logs.active.as_mut().unwrap().ended = true;
        logs.refresh_containers(["other"].into_iter());
        assert!(logs.active.is_some());
        logs.refresh_containers(["selected"].into_iter());
        assert!(logs.active.is_none());
    }

    #[test]
    fn preserves_split_characters_and_flushes_an_incomplete_tail() {
        let mut tail = Vec::new();
        assert_eq!(decode(b"x\xe2\x82", &mut tail, false), "x");
        assert_eq!(tail, b"\xe2\x82");
        tail.push(0xac);
        assert_eq!(decode(&tail, &mut Vec::new(), false), "€");
        assert_eq!(decode(b"\xffa\xf0", &mut Vec::new(), true), "�a�");
    }
}
