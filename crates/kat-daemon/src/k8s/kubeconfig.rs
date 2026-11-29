use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use serde_json::{Map, Value};
use serde_saphyr::{Budget, DuplicateKeyPolicy, Options};

use super::{TMP_SEQ, context_name, kubeconfig_path};

const MAX_KUBECONFIG_BYTES: usize = 8 << 20;

/// Rewrite k3s's default kubeconfig YAML to point at `127.0.0.1:<port>` and use
/// `ctx` (`katamaran` or `katamaran-<suffix>`) as the cluster, user, and context name.
pub fn rewrite_kubeconfig(raw: &str, ctx: &str, api_port: u16) -> String {
    let mut out = String::with_capacity(raw.len() + 64);
    for line in raw.lines() {
        let trimmed = line.trim_start();
        let indent = &line[..line.len() - trimmed.len()];
        if trimmed.starts_with("server:") {
            out.push_str(&format!("{indent}server: https://127.0.0.1:{api_port}\n"));
        } else if trimmed == "name: default" {
            out.push_str(&format!("{indent}name: {ctx}\n"));
        } else if trimmed == "- name: default" {
            out.push_str(&format!("{indent}- name: {ctx}\n"));
        } else if trimmed == "cluster: default" {
            out.push_str(&format!("{indent}cluster: {ctx}\n"));
        } else if trimmed == "user: default" {
            out.push_str(&format!("{indent}user: {ctx}\n"));
        } else if trimmed == "current-context: default" {
            out.push_str(&format!("{indent}current-context: {ctx}\n"));
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

/// Create a private (mode 0600) temp file next to `target`, write `bytes` to
/// it, sync, and atomically rename it over `target`. Credentials are never
/// written to a world-readable file.
fn write_private_atomic(target: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    let parent = target
        .parent()
        .with_context(|| format!("missing parent for {}", target.display()))?;
    fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    let name = target
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "kubeconfig".into());
    let pid = std::process::id();
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(".{name}.katamaran.{pid}.{seq}.tmp"));
    let _ = fs::remove_file(&tmp);
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)
        .with_context(|| format!("create {}", tmp.display()))?;
    if let Err(e) = f.write_all(bytes).and_then(|()| f.sync_all()) {
        drop(f);
        let _ = fs::remove_file(&tmp);
        return Err(e).with_context(|| format!("write {}", tmp.display()));
    }
    drop(f);
    if let Err(e) = fs::rename(&tmp, target) {
        let _ = fs::remove_file(&tmp);
        return Err(e).with_context(|| format!("rename {} -> {}", tmp.display(), target.display()));
    }
    Ok(())
}

struct KubeconfigLock(File);

impl Drop for KubeconfigLock {
    fn drop(&mut self) {
        // Explicitly unlock before closing the fd so a concurrent fork() in
        // another thread cannot keep the open-file-description flock alive
        // until the child completes exec().
        unsafe {
            libc::flock(self.0.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

struct ClientGoLock(PathBuf);

impl Drop for ClientGoLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn client_go_lock_path(target_cfg: &Path) -> PathBuf {
    let mut os = target_cfg.as_os_str().to_os_string();
    os.push(".lock");
    PathBuf::from(os)
}

fn acquire_client_go_lock(
    target_cfg: &Path,
    deadline: Option<Instant>,
    heartbeat: Duration,
    progress: &mut dyn FnMut(&str),
) -> anyhow::Result<ClientGoLock> {
    let lock_path = client_go_lock_path(target_cfg);
    let deadline = deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(5));
    let mut last_beat = Instant::now();
    loop {
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&lock_path)
        {
            Ok(_) => return Ok(ClientGoLock(lock_path)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                if last_beat.elapsed() >= heartbeat {
                    progress("waiting for kubeconfig lock");
                    last_beat = Instant::now();
                }
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    bail!(
                        "timed out waiting for kubeconfig lock {}",
                        lock_path.display()
                    );
                }
                thread::sleep(left.min(heartbeat).min(Duration::from_millis(50)));
            }
            Err(e) => return Err(e).with_context(|| format!("create {}", lock_path.display())),
        }
    }
}

fn lock_kubeconfig_dir_with_deadline(
    kube_dir: &Path,
    deadline: Option<Instant>,
    heartbeat: Duration,
    progress: &mut dyn FnMut(&str),
) -> anyhow::Result<KubeconfigLock> {
    fs::create_dir_all(kube_dir).with_context(|| format!("create {}", kube_dir.display()))?;
    let lock_path = kube_dir.join(".katamaran-kubeconfig.lock");
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(&lock_path)
        .with_context(|| format!("open {}", lock_path.display()))?;
    let Some(deadline) = deadline else {
        loop {
            if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX) } == 0 {
                return Ok(KubeconfigLock(f));
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e).with_context(|| format!("flock {}", lock_path.display()));
            }
        }
    };
    let mut last_beat = Instant::now();
    loop {
        if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
            return Ok(KubeconfigLock(f));
        }
        let e = io::Error::last_os_error();
        if e.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        if e.kind() != io::ErrorKind::WouldBlock {
            return Err(e).with_context(|| format!("flock {}", lock_path.display()));
        }
        if last_beat.elapsed() >= heartbeat {
            progress("waiting for kubeconfig lock");
            last_beat = Instant::now();
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            bail!(
                "timed out waiting for kubeconfig lock {}",
                lock_path.display()
            );
        }
        thread::sleep(left.min(heartbeat).min(Duration::from_millis(50)));
    }
}

pub(super) fn resolve_symlink_target(path: &Path) -> anyhow::Result<PathBuf> {
    const MAX_SYMLINK_HOPS: usize = 40;
    let mut cur = path.to_path_buf();
    for _ in 0..MAX_SYMLINK_HOPS {
        match fs::symlink_metadata(&cur) {
            Ok(meta) if meta.file_type().is_symlink() => {
                let link =
                    fs::read_link(&cur).with_context(|| format!("read_link {}", cur.display()))?;
                cur = if link.is_absolute() {
                    link
                } else {
                    cur.parent().unwrap_or_else(|| Path::new(".")).join(link)
                };
            }
            Ok(_) => {
                return Ok(fs::canonicalize(&cur).unwrap_or(cur));
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(cur),
            Err(e) => return Err(e).with_context(|| format!("stat {}", cur.display())),
        }
    }
    bail!(
        "too many levels of symbolic links while resolving {}",
        path.display()
    )
}

fn read_bounded_kubeconfig(path: &Path) -> anyhow::Result<Option<String>> {
    let f = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("open {}", path.display())),
    };
    let mut buf = Vec::new();
    f.take((MAX_KUBECONFIG_BYTES + 1) as u64)
        .read_to_end(&mut buf)
        .with_context(|| format!("read {}", path.display()))?;
    if buf.len() > MAX_KUBECONFIG_BYTES {
        bail!(
            "{} exceeds maximum kubeconfig size ({MAX_KUBECONFIG_BYTES} bytes)",
            path.display()
        );
    }
    let text =
        String::from_utf8(buf).with_context(|| format!("{} is not valid UTF-8", path.display()))?;
    Ok(Some(text))
}

fn parse_yaml_kubeconfig(yaml: &str) -> anyhow::Result<Option<Map<String, Value>>> {
    if yaml.len() > MAX_KUBECONFIG_BYTES {
        bail!("kubeconfig exceeds maximum size ({MAX_KUBECONFIG_BYTES} bytes)");
    }
    let mut opts = Options::default();
    opts.budget = Some(Budget::default());
    opts.duplicate_keys = DuplicateKeyPolicy::LastWins;

    let value: Option<Value> = serde_saphyr::from_str_with_options(yaml, opts)
        .map_err(|e| anyhow::anyhow!("invalid kubeconfig YAML: {e}"))?;
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(map)) => Ok(Some(map)),
        Some(other) => bail!(
            "kubeconfig YAML root must be a mapping, got {}",
            json_kind(&other)
        ),
    }
}

fn json_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "sequence",
        Value::Object(_) => "mapping",
    }
}

fn entry_name(entry: &Value) -> Option<&str> {
    entry.as_object()?.get("name")?.as_str()
}

fn extract_seq(map: &Map<String, Value>, key: &str) -> anyhow::Result<Vec<Value>> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(items)) => Ok(items.clone()),
        Some(other) => bail!(
            "kubeconfig field {key:?} must be a sequence, got {}",
            json_kind(other)
        ),
    }
}

fn serialize_kubeconfig_map(map: &Map<String, Value>) -> anyhow::Result<String> {
    let mut out = serde_saphyr::to_string(&Value::Object(map.clone()))
        .map_err(|e| anyhow::anyhow!("serialize kubeconfig YAML: {e}"))?;
    if !out.ends_with('\n') {
        out.push('\n');
    }
    Ok(out)
}

pub(super) fn merge_kubeconfig_yaml(
    existing: &str,
    incoming: &str,
    ctx: &str,
) -> anyhow::Result<String> {
    let incoming_doc =
        parse_yaml_kubeconfig(incoming)?.context("incoming kubeconfig YAML is empty")?;
    let Some(mut doc) = parse_yaml_kubeconfig(existing)? else {
        return serialize_kubeconfig_map(&incoming_doc);
    };

    for section in ["clusters", "users", "contexts"] {
        let mut entries = extract_seq(&doc, section)?;
        entries.retain(|entry| entry_name(entry) != Some(ctx));
        let new_entries = extract_seq(&incoming_doc, section)?;
        entries.extend(new_entries);
        doc.insert(section.to_string(), Value::Array(entries));
    }

    let has_active_context = doc
        .get("current-context")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty());
    if !has_active_context {
        if let Some(cur) = incoming_doc.get("current-context") {
            doc.insert("current-context".to_string(), cur.clone());
        } else {
            doc.insert(
                "current-context".to_string(),
                Value::String(ctx.to_string()),
            );
        }
    }

    if !doc.contains_key("apiVersion") {
        doc.insert(
            "apiVersion".to_string(),
            incoming_doc
                .get("apiVersion")
                .cloned()
                .unwrap_or_else(|| Value::String("v1".to_string())),
        );
    }
    if !doc.contains_key("kind") {
        doc.insert(
            "kind".to_string(),
            incoming_doc
                .get("kind")
                .cloned()
                .unwrap_or_else(|| Value::String("Config".to_string())),
        );
    }
    if !doc.contains_key("preferences")
        && let Some(prefs) = incoming_doc.get("preferences")
    {
        doc.insert("preferences".to_string(), prefs.clone());
    }

    serialize_kubeconfig_map(&doc)
}

pub(super) fn remove_context_from_kubeconfig_yaml(
    existing: &str,
    ctx: &str,
) -> anyhow::Result<Option<String>> {
    let Some(mut doc) = parse_yaml_kubeconfig(existing)? else {
        return Ok(None);
    };
    let mut changed = false;

    if doc.get("current-context").and_then(Value::as_str) == Some(ctx) {
        doc.remove("current-context");
        changed = true;
    }

    for section in ["contexts", "clusters", "users"] {
        let mut entries = match doc.get(section) {
            None | Some(Value::Null) => continue,
            Some(Value::Array(items)) => items.clone(),
            Some(other) => bail!(
                "kubeconfig field {section:?} must be a sequence, got {}",
                json_kind(other)
            ),
        };
        let before = entries.len();
        entries.retain(|entry| entry_name(entry) != Some(ctx));
        if entries.len() != before {
            changed = true;
            doc.insert(section.to_string(), Value::Array(entries));
        }
    }

    if !changed {
        return Ok(None);
    }
    Ok(Some(serialize_kubeconfig_map(&doc)?))
}

/// Save `<home>/run/kubeconfig.yaml` and merge the context into `~/.kube/config`
/// (without clobbering any existing contexts).
pub fn write_and_merge_kubeconfig(
    home: &Path,
    raw: &str,
    api_port: u16,
) -> anyhow::Result<PathBuf> {
    let ctx = context_name()?;
    let user_home = std::env::var_os("HOME").map(PathBuf::from);
    write_and_merge_kubeconfig_in(home, user_home.as_deref(), raw, api_port, &ctx)
}

pub(super) fn write_and_merge_kubeconfig_in(
    home: &Path,
    user_home: Option<&Path>,
    raw: &str,
    api_port: u16,
    ctx: &str,
) -> anyhow::Result<PathBuf> {
    write_and_merge_kubeconfig_in_with_timeout(
        home,
        user_home,
        raw,
        api_port,
        ctx,
        Duration::from_secs(5),
    )
}

pub(super) fn write_and_merge_kubeconfig_in_with_timeout(
    home: &Path,
    user_home: Option<&Path>,
    raw: &str,
    api_port: u16,
    ctx: &str,
    lock_timeout: Duration,
) -> anyhow::Result<PathBuf> {
    let rewritten = rewrite_kubeconfig(raw, ctx, api_port);
    let local_path = kubeconfig_path(home);
    write_private_atomic(&local_path, rewritten.as_bytes())?;

    if let Some(user_home) = user_home {
        let kube_dir = user_home.join(".kube");
        let deadline = Instant::now() + lock_timeout;
        let _lock = lock_kubeconfig_dir_with_deadline(
            &kube_dir,
            Some(deadline),
            Duration::from_secs(5),
            &mut |_| {},
        )?;
        let user_cfg = kube_dir.join("config");
        let target_cfg = resolve_symlink_target(&user_cfg)?;
        if let Some(parent) = target_cfg.parent() {
            fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
        }
        let _cg_lock = acquire_client_go_lock(
            &target_cfg,
            Some(deadline),
            Duration::from_secs(5),
            &mut |_| {},
        )?;
        match read_bounded_kubeconfig(&target_cfg)? {
            None => {
                write_private_atomic(&target_cfg, rewritten.as_bytes())
                    .with_context(|| format!("write {}", target_cfg.display()))?;
            }
            Some(existing) => {
                let merged =
                    merge_kubeconfig_yaml(&existing, &rewritten, ctx).with_context(|| {
                        format!("merge context {ctx} into {}", target_cfg.display())
                    })?;
                write_private_atomic(&target_cfg, merged.as_bytes())
                    .with_context(|| format!("write {}", target_cfg.display()))?;
            }
        }
    }
    Ok(local_path)
}

/// Remove `ctx` from `~/.kube/config` and delete `<home>/run/kubeconfig.yaml`.
pub fn remove_kubeconfig(home: &Path, ctx: &str) -> anyhow::Result<()> {
    let user_home = std::env::var_os("HOME").map(PathBuf::from);
    remove_kubeconfig_for_user_home(home, user_home.as_deref(), ctx)
}

/// Like [`remove_kubeconfig`], using an explicit `user_home` instead of `$HOME`.
pub fn remove_kubeconfig_for_user_home(
    home: &Path,
    user_home: Option<&Path>,
    ctx: &str,
) -> anyhow::Result<()> {
    remove_kubeconfig_in(home, user_home, ctx)
}

/// Like [`remove_kubeconfig_for_user_home`], enforcing a finite `timeout` on
/// shared-lock acquisition while invoking `progress` every `heartbeat` interval.
pub fn remove_kubeconfig_bounded(
    home: &Path,
    user_home: Option<&Path>,
    ctx: &str,
    timeout: Duration,
    heartbeat: Duration,
    progress: &mut dyn FnMut(&str),
) -> anyhow::Result<()> {
    remove_kubeconfig_in_with_deadline(
        home,
        user_home,
        ctx,
        Some(Instant::now() + timeout),
        heartbeat,
        progress,
    )
}

pub(super) fn remove_kubeconfig_in(
    home: &Path,
    user_home: Option<&Path>,
    ctx: &str,
) -> anyhow::Result<()> {
    remove_kubeconfig_in_with_deadline(
        home,
        user_home,
        ctx,
        None,
        Duration::from_secs(5),
        &mut |_| {},
    )
}

fn remove_kubeconfig_in_with_deadline(
    home: &Path,
    user_home: Option<&Path>,
    ctx: &str,
    deadline: Option<Instant>,
    heartbeat: Duration,
    progress: &mut dyn FnMut(&str),
) -> anyhow::Result<()> {
    if let Err(e) = fs::remove_file(kubeconfig_path(home))
        && e.kind() != io::ErrorKind::NotFound
    {
        return Err(e).with_context(|| format!("remove {}", kubeconfig_path(home).display()));
    }
    let Some(user_home) = user_home else {
        return Ok(());
    };
    let kube_dir = user_home.join(".kube");
    if !kube_dir.is_dir() {
        return Ok(());
    }
    let _lock = lock_kubeconfig_dir_with_deadline(&kube_dir, deadline, heartbeat, progress)?;
    let user_cfg = kube_dir.join("config");
    let target_cfg = resolve_symlink_target(&user_cfg)?;
    let _cg_lock = if target_cfg.parent().is_some_and(|p| p.is_dir()) {
        Some(acquire_client_go_lock(
            &target_cfg,
            deadline,
            heartbeat,
            progress,
        )?)
    } else {
        None
    };
    let Some(existing) = read_bounded_kubeconfig(&target_cfg)? else {
        return Ok(());
    };
    if let Some(updated) = remove_context_from_kubeconfig_yaml(&existing, ctx)
        .with_context(|| format!("remove context {ctx} from {}", target_cfg.display()))?
    {
        write_private_atomic(&target_cfg, updated.as_bytes())
            .with_context(|| format!("write {}", target_cfg.display()))?;
    }
    Ok(())
}
