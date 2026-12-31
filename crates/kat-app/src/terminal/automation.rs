use super::TerminalView;
use objc2::DefinedClass;
use objc2_app_kit::{NSEvent, NSEventModifierFlags, NSEventType};
use objc2_foundation::{NSPoint, NSString};
use objc2_quartz_core::CACurrentMediaTime;
use std::{
    sync::mpsc::{self, Receiver, SyncSender},
    time::{Duration, Instant},
};

pub struct Automation {
    start: Instant,
    input: Option<Vec<u8>>,
    remaining: usize,
    sent: usize,
    next: Instant,
    pub pending: Option<Sample>,
    samples: Receiver<f64>,
    sender: SyncSender<f64>,
}

pub struct Sample {
    pub start: f64,
    pub sender: SyncSender<f64>,
}

fn decode(text: &str) -> Vec<u8> {
    text.replace("\\r", "\r")
        .replace("\\n", "\n")
        .replace("\\t", "\t")
        .replace("\\e", "\x1b")
        .into_bytes()
}

impl Automation {
    pub fn new() -> Option<Self> {
        let option = |flag: &str| {
            std::env::args_os()
                .skip_while(|a| a != flag)
                .nth(1)?
                .into_string()
                .ok()
        };
        let input = option("--terminal-input").map(|text| decode(&text));
        let remaining = option("--terminal-latency")
            .and_then(|n| n.parse::<usize>().ok())
            .unwrap_or_default()
            .min(10000);
        if input.is_none() && remaining == 0 {
            return None;
        }
        let (sender, samples) = mpsc::sync_channel(remaining);
        let start = Instant::now();
        Some(Self {
            start,
            input,
            remaining,
            sent: 0,
            next: start + Duration::from_millis(1500),
            pending: None,
            sender,
            samples,
        })
    }

    pub fn tick(&mut self, view: &TerminalView) -> bool {
        if self.start.elapsed() >= Duration::from_millis(800)
            && let Some(input) = self.input.take()
        {
            view.send(input);
        }
        if Instant::now() < self.next {
            return true;
        }
        if self.remaining == 0 {
            if self.sent > 0 {
                view.send(vec![21]);
                self.report();
            }
            return false;
        }
        let Some(window) = view.window() else {
            return true;
        };
        let letter = char::from(b'a' + (self.sent % 26) as u8);
        let text = NSString::from_str(&letter.to_string());
        if let Some(event)=NSEvent::keyEventWithType_location_modifierFlags_timestamp_windowNumber_context_characters_charactersIgnoringModifiers_isARepeat_keyCode(
            NSEventType::KeyDown,NSPoint::ZERO,NSEventModifierFlags::empty(),CACurrentMediaTime(),window.windowNumber(),None,&text,&text,false,0
        ){
            self.pending=Some(Sample{start:CACurrentMediaTime(),sender:self.sender.clone()});
            view.press(&event);
        }
        self.sent += 1;
        self.remaining -= 1;
        self.next =
            Instant::now() + Duration::from_millis(if self.remaining == 0 { 300 } else { 120 });
        true
    }

    fn report(&self) {
        let mut samples = self.samples.try_iter().collect::<Vec<_>>();
        samples.sort_by(f64::total_cmp);
        let n = samples.len();
        if n == 0 {
            println!("katamaran-app: terminal latency: no samples");
        } else {
            println!(
                "katamaran-app: terminal latency over {n} keys: min {:.1} ms, median {:.1} ms, p95 {:.1} ms, max {:.1} ms",
                samples[0],
                samples[(n - 1) / 2],
                samples[(n - 1) * 95 / 100],
                samples[n - 1]
            );
        }
    }
}

impl TerminalView {
    pub(super) fn automate(&self) {
        let state = self.ivars();
        if state.running.get()
            && self.window().is_some()
            && let Some(mut automation) = state.automation.take()
            && automation.tick(self)
        {
            state.automation.replace(Some(automation));
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn replay_decodes_only_documented_escapes() {
        assert_eq!(super::decode(r"ls\r\n\t\e\x"), b"ls\r\n\t\x1b\\x");
    }
}
