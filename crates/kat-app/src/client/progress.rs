use std::collections::{HashMap, VecDeque};
use std::fmt::Write;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Running,
    Done,
    Cached,
    Failed,
    Canceled,
}

#[derive(Debug)]
struct Step<'a> {
    number: u32,
    name: &'a str,
    state: State,
    seconds: Option<f64>,
    error: Option<&'a str>,
    output: VecDeque<&'a str>,
}

impl<'a> Step<'a> {
    fn update(&mut self, line: &'a str) {
        if line == "CACHED" {
            self.state = State::Cached;
        } else if let Some(duration) = line.strip_prefix("DONE ") {
            self.state = State::Done;
            self.seconds = seconds(duration);
        } else if let Some(error) = line.strip_prefix("ERROR") {
            self.state = State::Failed;
            let mut error = error.trim_start_matches([':', ' ']);
            if let Some((duration, message)) = error.split_once(':')
                && let Some(seconds) = seconds(duration)
            {
                self.seconds = Some(seconds);
                error = message.trim_start();
            }
            self.error = Some(error);
        } else if line.starts_with("CANCELED") {
            self.state = State::Canceled;
        } else if line != self.name {
            let message = match line.split_once(' ') {
                Some((prefix, text)) if prefix.contains('.') && prefix.parse::<f64>().is_ok() => {
                    text
                }
                None if line.parse::<f64>().is_ok() => "",
                _ => line,
            };
            if self.output.len() == 2000 {
                self.output.pop_front();
            }
            self.output.push_back(message);
        }
    }

    fn stage(&self) -> Option<(&str, u32)> {
        let inside = self.name.strip_prefix('[')?.split_once(']')?.0;
        let (stage, position) = inside.rsplit_once(' ').unwrap_or(("", inside));
        let (current, total) = position.split_once('/')?;
        current.parse::<u32>().ok()?;
        Some((stage, total.parse().ok()?))
    }
}

fn seconds(s: &str) -> Option<f64> {
    s.trim()
        .strip_suffix('s')?
        .parse::<f64>()
        .ok()
        .filter(|n| n.is_finite() && *n >= 0.)
}

#[derive(Default)]
struct Progress<'a> {
    steps: Vec<Step<'a>>,
    indices: HashMap<u32, usize>,
    trailer: VecDeque<&'a str>,
    duplicate: bool,
}

impl<'a> Progress<'a> {
    fn feed(&mut self, line: &'a str) {
        let Some((number, message)) = line
            .strip_prefix('#')
            .and_then(|s| s.split_once(' '))
            .and_then(|(n, m)| n.parse::<u32>().ok().map(|n| (n, m)))
        else {
            if line == "------" {
                self.duplicate = !self.duplicate;
            } else if !self.steps.is_empty() && !self.duplicate && !line.trim().is_empty() {
                if self.trailer.len() == 500 {
                    self.trailer.pop_front();
                }
                self.trailer.push_back(line);
            }
            return;
        };
        if number == 0 {
            return;
        }
        if let Some(i) = self.indices.get(&number) {
            self.steps[*i].update(message);
        } else if self.steps.len() < 4096 {
            self.indices.insert(number, self.steps.len());
            self.steps.push(Step {
                number,
                name: message,
                state: State::Running,
                seconds: None,
                error: None,
                output: VecDeque::new(),
            });
        }
    }

    fn parse(input: &'a str) -> Self {
        let mut progress = Self::default();
        for line in input.lines().take(250_000) {
            progress.feed(line);
        }
        progress
    }

    fn count(&self) -> (u64, u64) {
        let mut stages = HashMap::<_, u32>::new();
        let mut done = 0u64;
        for step in &self.steps {
            if let Some((stage, n)) = step.stage() {
                let total = stages.entry(stage).or_default();
                *total = (*total).max(n);
                if matches!(step.state, State::Done | State::Cached) {
                    done += 1;
                }
            }
        }
        let total = stages.values().map(|v| u64::from(*v)).sum();
        (done.min(total), total)
    }

    fn tags(&self) -> impl Iterator<Item = &str> {
        self.steps
            .iter()
            .flat_map(|s| s.output.iter())
            .filter_map(|s| {
                let tag = s
                    .strip_prefix("naming to ")?
                    .split_ascii_whitespace()
                    .next()?;
                Some(
                    tag.strip_prefix("docker.io/library/")
                        .or_else(|| tag.strip_prefix("docker.io/"))
                        .unwrap_or(tag),
                )
            })
    }
}

pub fn render(bytes: &[u8]) -> String {
    let input = String::from_utf8_lossy(&strip_ansi_escapes::strip(bytes)).into_owned();
    let parsed = Progress::parse(&input);
    if parsed.steps.is_empty() {
        return input;
    }
    let mut output = String::new();
    let (done, total) = parsed.count();
    if total > 0 {
        let _ = writeln!(output, "{done} of {total} build steps complete");
    }
    for tag in parsed.tags().take(256) {
        let _ = writeln!(output, "Docker image    {tag}");
    }
    for step in &parsed.steps {
        let _ = write!(
            output,
            "\n#{}  {:?}  {}",
            step.number, step.state, step.name
        );
        if let Some(seconds) = step.seconds {
            let _ = write!(output, "  ({seconds:.1}s)");
        }
        output.push('\n');
        for line in &step.output {
            let _ = writeln!(output, "    {line}");
        }
        if let Some(error) = step.error {
            let _ = writeln!(output, "    Error: {error}");
        }
    }
    for line in parsed.trailer {
        let _ = writeln!(output, "{line}");
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completed_stages_have_durations_logs_and_tags() {
        let raw = include_str!("../../tests/fixtures/buildx/logs-ok.txt");
        let p = Progress::parse(raw);
        assert_eq!(p.steps.len(), 9);
        assert_eq!(p.steps[6].seconds, Some(1.2));
        assert_eq!(p.steps[6].output, ["hey"]);
        assert_eq!(p.steps[6].stage(), Some(("stage-1", 2)));
        assert_eq!(p.count(), (4, 4));
        assert_eq!(p.tags().collect::<Vec<_>>(), ["demo/ok:latest"]);
    }

    #[test]
    fn failed_steps_hide_duplicate_diagnostics() {
        let p = Progress::parse(include_str!("../../tests/fixtures/buildx/logs-fail.txt"));
        assert_eq!(p.steps[3].state, State::Cached);
        assert_eq!(p.steps[5].state, State::Failed);
        assert!(p.steps[5].error.unwrap().ends_with("exit code: 1"));
        assert_eq!(
            p.steps[5].output,
            ["about to fail", "ls: /nope: No such file or directory"]
        );
        assert!(p.trailer.is_empty());
    }

    #[test]
    fn running_build_keeps_latest_output() {
        let p = Progress::parse(include_str!("../../tests/fixtures/buildx/logs-running.txt"));
        assert_eq!(p.count(), (1, 3));
        assert_eq!(p.steps[4].state, State::Running);
        assert_eq!(p.steps[4].output.back(), Some(&"tick 11"));
    }

    #[test]
    fn canceled_and_timed_errors_with_color() {
        let log=render(b"#0 hidden\n#3 [2/2] RUN sleep\n#3 CANCELED\n#4 [build 1/1] RUN make\n#4 ERROR 2.5s: exit code: 2\n\x1b[31m#5 exporting to image\x1b[0m");
        assert!(!log.contains("hidden"));
        assert!(log.contains("#3  Canceled"));
        assert!(log.contains("2.5s"));
        assert!(log.contains("Error: exit code: 2"));
        assert!(log.contains("#5  Running  exporting to image"));
    }

    #[test]
    fn bounds_step_logs_and_trailer() {
        let mut p = Progress::default();
        p.feed("#1 build");
        for _ in 0..3000 {
            p.feed("#1 0.1 line");
            p.feed("trailer");
        }
        assert_eq!(p.steps[0].output.len(), 2000);
        assert_eq!(p.trailer.len(), 500);
    }
}
