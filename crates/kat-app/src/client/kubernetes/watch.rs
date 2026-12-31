use super::{Api, Row, resource, resources, text};
use anyhow::{Result, bail, ensure};
use reqwest::{Client, redirect::Policy};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

const MAX_LINE: usize = 8 * 1024 * 1024;
const WATCH_TIMEOUT: Duration = Duration::from_secs(330);
const MAX_BYTES: usize = 32 * 1024 * 1024;

#[derive(Default)]
struct Cache {
    entries: BTreeMap<String, Entry>,
    bytes: usize,
}

struct Entry {
    uid: String,
    labels: BTreeMap<String, String>,
    row: Row,
    created: Option<jiff::Timestamp>,
}

impl Entry {
    fn size(&self) -> usize {
        self.uid.len()
            + self
                .labels
                .iter()
                .map(|(k, v)| k.len() + v.len() + size_of::<(String, String)>())
                .sum::<usize>()
            + 2 * self.row.id.len()
            + self.row.title.len()
            + self.row.subtitle.len()
            + self.row.detail.len()
            + self
                .row
                .pod_containers
                .iter()
                .map(|s| s.len() + size_of::<String>())
                .sum::<usize>()
            + self.row.service_ports.len() * size_of::<u16>()
    }
}

impl Cache {
    fn update(&mut self, section: &str, item: &Value, delete: bool) -> Result<bool> {
        let uid = text(&item["metadata"]["uid"]);
        ensure!(uid.len() <= 4096, "Invalid Kubernetes UID");
        let row = resource(section, item)?;
        let old = self.entries.get(&row.id);
        if delete {
            if let Some(old) = old
                && old.uid == uid
            {
                self.bytes -= old.size();
                self.entries.remove(&row.id);
                return Ok(true);
            }
            return Ok(false);
        }
        let source = if section == "pods" {
            &item["metadata"]["labels"]
        } else {
            &item["spec"]["selector"]
        };
        let mut labels = BTreeMap::new();
        if let Some(map) = source.as_object() {
            ensure!(map.len() <= 1024, "Too many Kubernetes labels");
            for (key, value) in map {
                let Some(value) = value.as_str() else {
                    bail!("Invalid Kubernetes label")
                };
                ensure!(
                    key.len() <= 4096 && value.len() <= 4096,
                    "Kubernetes label too long"
                );
                labels.insert(key.clone(), value.to_owned());
            }
        }
        if old.is_some_and(|old| old.uid == uid && old.row == row && old.labels == labels) {
            return Ok(false);
        }
        let entry = Entry {
            uid: uid.into(),
            labels,
            created: text(&item["metadata"]["creationTimestamp"]).parse().ok(),
            row,
        };
        let bytes = self.bytes - old.map_or(0, Entry::size) + entry.size();
        ensure!(
            bytes <= MAX_BYTES && (old.is_some() || self.entries.len() < 50_000),
            "Kubernetes resource cache exceeded"
        );
        self.bytes = bytes;
        self.entries.insert(entry.row.id.clone(), entry);
        Ok(true)
    }

    fn service_rows(&self, selected: Option<&str>, pods: Option<&Cache>) -> Vec<Row> {
        let mut rows = self.rows();
        if let Some(id) = selected
            && let Some(service) = self.entries.get(id)
            && !service.labels.is_empty()
            && let Some(row) = rows.iter_mut().find(|row| row.id == id)
            && let Some((namespace, _)) = id.split_once('/')
        {
            row.detail.push_str("\nPods              ");
            if let Some(pods) = pods {
                let prefix = format!("{namespace}/");
                let mut names = pods
                    .entries
                    .range(prefix.clone()..)
                    .take_while(|(key, _)| key.starts_with(&prefix))
                    .filter(|(_, pod)| {
                        service
                            .labels
                            .iter()
                            .all(|(key, value)| pod.labels.get(key) == Some(value))
                    })
                    .map(|(_, pod)| pod.row.title.as_str());
                row.detail.push_str(names.next().unwrap_or("None"));
                let indent = "\n                  ";
                for name in names {
                    if row.detail.len() + name.len() + indent.len() > 128 * 1024 {
                        row.detail.push_str("\n                  …");
                        break;
                    }
                    row.detail.push_str(indent);
                    row.detail.push_str(name);
                }
            } else {
                row.detail.push_str("Unavailable");
            }
            row.detail.push('\n');
        }
        rows
    }

    fn rows(&self) -> Vec<Row> {
        let now = jiff::Timestamp::now().as_second();
        self.entries
            .values()
            .map(|entry| {
                let mut row = entry.row.clone();
                if let Some(created) = entry.created {
                    let seconds = (now - created.as_second()).max(0);
                    let (n, unit) = match seconds {
                        0..60 => (seconds, "s"),
                        60..3600 => (seconds / 60, "m"),
                        3600..86400 => (seconds / 3600, "h"),
                        _ => (seconds / 86400, "d"),
                    };
                    row.subtitle.push_str(&format!(" · {n}{unit}"));
                }
                row
            })
            .collect()
    }
}

struct Stream {
    socket: PathBuf,
    cancel: oneshot::Sender<()>,
    data: Arc<Mutex<Cache>>,
    dirty: Arc<AtomicBool>,
}

#[derive(Default)]
struct Slot {
    wanted: bool,
    generation: u64,
    stream: Option<Stream>,
}

impl Slot {
    fn interest(&mut self, wanted: bool) -> bool {
        if self.wanted != wanted {
            self.wanted = wanted;
            self.reset();
        }
        self.stream
            .as_ref()
            .is_some_and(|s| s.dirty.swap(false, Ordering::Relaxed))
    }

    fn reset(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.stream = None;
    }
}

static PODS: std::sync::LazyLock<Mutex<Slot>> = std::sync::LazyLock::new(Default::default);
static SERVICES: std::sync::LazyLock<Mutex<Slot>> = std::sync::LazyLock::new(Default::default);

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(|e| e.into_inner())
}

pub fn kubernetes_interest(section: &str) -> bool {
    let pods = lock(&PODS).interest(matches!(section, "pods" | "services"));
    let services = lock(&SERVICES).interest(section == "services");
    match section {
        "pods" => pods,
        "services" => services || pods,
        _ => false,
    }
}

pub fn list(section: &str, selected: Option<&str>) -> Result<Vec<Row>> {
    let (slot, section) = match section {
        "pods" => (&*PODS, "pods"),
        "services" => (&*SERVICES, "services"),
        _ => bail!("Unknown Kubernetes section"),
    };
    let socket = Api::kubernetes_socket().inspect_err(|_| {
        lock(&PODS).reset();
        lock(&SERVICES).reset();
    })?;
    let data = cache_at(slot, section, &socket)?;
    if section == "services" {
        let pods = cache_at(&PODS, "pods", &socket).ok();
        let pods = pods.as_ref().map(|cache| lock(cache));
        return Ok(lock(&data).service_rows(selected, pods.as_deref()));
    }
    Ok(lock(&data).rows())
}

fn cache_at(slot: &Mutex<Slot>, section: &'static str, socket: &Path) -> Result<Arc<Mutex<Cache>>> {
    let generation = {
        let mut state = lock(slot);
        if let Some(stream) = &state.stream
            && stream.socket == socket
            && !stream.cancel.is_closed()
        {
            return Ok(stream.data.clone());
        }
        state.reset();
        state.generation
    };
    let response = Api::new(socket, "localhost")?.get(&format!("/api/v1/{section}"))?;
    let mut cache = Cache::default();
    for item in resources(&response["items"])? {
        cache.update(section, item, false)?;
    }
    let data = Arc::new(Mutex::new(cache));
    let version = text(&response["metadata"]["resourceVersion"]);
    if version.is_empty() {
        return Ok(data);
    }
    super::super::segment(version)?;
    let (cancel, stop) = oneshot::channel();
    let dirty = Arc::new(AtomicBool::new(false));
    {
        let mut state = lock(slot);
        if generation != state.generation || !state.wanted {
            return Ok(data);
        }
        state.stream = Some(Stream {
            socket: socket.to_owned(),
            cancel,
            data: data.clone(),
            dirty: dirty.clone(),
        });
    }
    let watch_data = data.clone();
    let socket = socket.to_owned();
    let version = version.to_owned();
    std::thread::Builder::new()
        .name(format!("k8s-{section}"))
        .spawn(move || {
            if let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                runtime.block_on(async move {
                    tokio::select! {
                        biased;
                        _ = stop => {}
                        _ = follow(&socket, section, version, &watch_data, &dirty, WATCH_TIMEOUT) => {}
                    }
                });
            }
        })?;
    Ok(data)
}

fn watch_path(section: &str, version: &str) -> Result<String> {
    let version = super::super::segment(version)?;
    Ok(format!(
        "/api/v1/{section}?watch=1&allowWatchBookmarks=true&resourceVersion={version}&timeoutSeconds=300"
    ))
}

async fn follow(
    socket: &Path,
    section: &str,
    mut version: String,
    data: &Mutex<Cache>,
    dirty: &AtomicBool,
    timeout: Duration,
) -> Result<()> {
    let client = Client::builder()
        .unix_socket(socket.to_owned())
        .no_proxy()
        .redirect(Policy::none())
        .connect_timeout(Duration::from_secs(3))
        .timeout(timeout)
        .build()?;
    loop {
        let path = watch_path(section, &version)?;
        let mut response = client.get(format!("http://localhost{path}")).send().await?;
        ensure!(
            response.status() == reqwest::StatusCode::OK,
            "Watch rejected"
        );
        let mut pending = Vec::new();
        let since = Instant::now();
        let mut progressed = false;
        while let Some(chunk) = response.chunk().await? {
            for part in chunk.split_inclusive(|&b| b == b'\n') {
                let content = part.strip_suffix(b"\n").unwrap_or(part);
                ensure!(
                    pending.len() + content.len() <= MAX_LINE,
                    "Watch line too large"
                );
                pending.extend_from_slice(content);
                if part.ends_with(b"\n") {
                    progressed |= apply(section, &pending, data, dirty, &mut version)?;
                    pending.clear();
                }
            }
            tokio::task::yield_now().await;
        }
        progressed |= apply(section, &pending, data, dirty, &mut version)?;
        ensure!(
            progressed || since.elapsed() >= Duration::from_secs(1),
            "Empty watch"
        );
        if since.elapsed() < Duration::from_millis(100) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

fn apply(
    section: &str,
    line: &[u8],
    data: &Mutex<Cache>,
    dirty: &AtomicBool,
    version: &mut String,
) -> Result<bool> {
    if line.iter().all(u8::is_ascii_whitespace) {
        return Ok(false);
    }
    let event: Value = serde_json::from_slice(line)?;
    let item = &event["object"];
    let next = text(&item["metadata"]["resourceVersion"]);
    if !next.is_empty() {
        super::super::segment(next)?;
    }
    match text(&event["type"]) {
        action @ ("ADDED" | "MODIFIED" | "DELETED") => {
            if lock(data).update(section, item, action == "DELETED")? {
                dirty.store(true, Ordering::Relaxed);
            }
        }
        "ERROR" => bail!("Watch failed"),
        "BOOKMARK" => {}
        _ => return Ok(false),
    }
    if !next.is_empty() {
        *version = next.to_owned();
    }
    Ok(true)
}

#[cfg(test)]
mod tests;
