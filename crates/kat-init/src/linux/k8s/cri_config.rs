use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::Ordering;
use std::time::Duration;

use kat_proto::k8s::{self, K8sMsg};

use super::workloads::wait_containerd;
use super::{K8s, TMP_SEQ};
use crate::linux::reaper::{Reaper, RunBoundedOpts};

const CRI_PLUGINS: [&str; 3] = [
    "io.containerd.grpc.v1.cri",
    "io.containerd.cri.v1.images",
    "io.containerd.cri.v1.runtime",
];

const CONTAINERD_BASE_CONFIG: &str = "/etc/containerd/config.toml";
const CONTAINERD_CRI_CONFIG: &str = "/run/katamaran/containerd-cri.toml";

/// Outcome of preparing an ephemeral CRI-enabled runtime config for containerd.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerdCriConfig {
    /// Path to pass via `containerd --config`.
    pub path: String,
    /// True if the runtime config was created or its contents changed.
    pub updated: bool,
}

/// Prepare an ephemeral CRI-enabled containerd config under `/run/katamaran/`
/// derived from `/etc/containerd/config.toml` without ever modifying the
/// managed base config file.
///
/// The generated file is validated with `containerd --config <tmp> config dump`
/// before it is committed. Returns `Ok(None)` when `/etc/containerd/config.toml`
/// does not exist or does not disable CRI plugins.
pub fn ensure_containerd_cri(reaper: &Reaper) -> Result<Option<ContainerdCriConfig>, String> {
    prepare_containerd_cri_config(
        Path::new(CONTAINERD_BASE_CONFIG),
        Path::new(CONTAINERD_CRI_CONFIG),
        |tmp| validate_containerd_config(reaper, tmp),
    )
}

pub(super) fn prepare_containerd_cri_config(
    base_path: &Path,
    out_path: &Path,
    validate: impl FnOnce(&Path) -> Result<(), String>,
) -> Result<Option<ContainerdCriConfig>, String> {
    let text = match fs::read_to_string(base_path) {
        Ok(t) => t,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let _ = fs::remove_file(out_path);
            return Ok(None);
        }
        Err(e) => return Err(format!("read {}: {e}", base_path.display())),
    };
    let Some(updated) = strip_cri_from_disabled_plugins(&text) else {
        let _ = fs::remove_file(out_path);
        return Ok(None);
    };

    if matches!(fs::symlink_metadata(out_path), Ok(meta) if meta.file_type().is_file() && (meta.permissions().mode() & 0o777) == 0o600)
        && fs::read_to_string(out_path).ok().as_deref() == Some(updated.as_str())
    {
        return Ok(Some(ContainerdCriConfig {
            path: out_path.to_string_lossy().into_owned(),
            updated: false,
        }));
    }

    let parent = out_path.parent().ok_or_else(|| {
        format!(
            "containerd runtime config {} has no parent directory",
            out_path.display()
        )
    })?;
    fs::create_dir_all(parent).map_err(|e| format!("create {}: {e}", parent.display()))?;

    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(".containerd-cri.{}.{seq}.tmp", std::process::id()));
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&tmp)
        .map_err(|e| format!("create {}: {e}", tmp.display()))?;
    if let Err(e) = f.write_all(updated.as_bytes()).and_then(|()| f.sync_all()) {
        drop(f);
        let _ = fs::remove_file(&tmp);
        return Err(format!("write {}: {e}", tmp.display()));
    }
    drop(f);

    if let Err(e) = validate(&tmp) {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }

    if let Err(e) = fs::rename(&tmp, out_path) {
        let _ = fs::remove_file(&tmp);
        return Err(format!("commit {}: {e}", out_path.display()));
    }
    Ok(Some(ContainerdCriConfig {
        path: out_path.to_string_lossy().into_owned(),
        updated: true,
    }))
}

pub(super) fn validate_containerd_config(reaper: &Reaper, path: &Path) -> Result<(), String> {
    let mut cmd = Command::new("/usr/bin/containerd");
    cmd.arg("--config").arg(path).args(["config", "dump"]);
    let out = reaper
        .run_bounded(&mut cmd, RunBoundedOpts::combined(Duration::from_secs(10)))
        .map_err(|e| format!("validate containerd config {}: {e}", path.display()))?;
    if out.code != 0 {
        return Err(format!(
            "containerd rejected generated config {} (exit {}): {}",
            path.display(),
            out.code,
            out.stdout_lossy().trim()
        ));
    }
    Ok(())
}

/// Split a TOML line into `(code, comment)` at the first unquoted `#`.
fn strip_toml_comment(line: &str) -> (&str, &str) {
    let bytes = line.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    for (i, &b) in bytes.iter().enumerate() {
        if in_double {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_double = false;
            }
        } else if in_single {
            if b == b'\'' {
                in_single = false;
            }
        } else if b == b'"' {
            in_double = true;
        } else if b == b'\'' {
            in_single = true;
        } else if b == b'#' {
            return (&line[..i], &line[i..]);
        }
    }
    (line, "")
}

/// Split comma-separated TOML array items, ignoring commas inside quoted strings.
fn split_toml_array_items(s: &str) -> Vec<&str> {
    let mut items = Vec::new();
    let bytes = s.as_bytes();
    let mut start = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    for (i, &b) in bytes.iter().enumerate() {
        if in_double {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_double = false;
            }
        } else if in_single {
            if b == b'\'' {
                in_single = false;
            }
        } else if b == b'"' {
            in_double = true;
        } else if b == b'\'' {
            in_single = true;
        } else if b == b',' {
            items.push(&s[start..i]);
            start = i + 1;
        }
    }
    items.push(&s[start..]);
    items
}

/// Remove only CRI plugin IDs from top-level `disabled_plugins = [...]`,
/// preserving all other disabled plugins, nested `[table]` sections, inline
/// comments, and multiline arrays. Returns `None` if no CRI plugin was disabled.
pub(super) fn strip_cri_from_disabled_plugins(text: &str) -> Option<String> {
    let lines: Vec<&str> = text.lines().collect();
    let mut any_changed = false;
    let mut in_table = false;
    let mut out = String::with_capacity(text.len());
    let mut i = 0;

    while i < lines.len() {
        let line = lines[i];
        let trimmed = line.trim_start();
        if trimmed.starts_with('[') {
            in_table = true;
        }
        if !in_table
            && let Some(rest) = trimmed.strip_prefix("disabled_plugins")
            && let Some(rhs) = rest.trim_start().strip_prefix('=')
        {
            // Strip any trailing `# ...` comment before inspecting `[` / `]`.
            let (code, comment) = strip_toml_comment(rhs);
            let code_trimmed = code.trim();
            if let Some(after_open) = code_trimmed.strip_prefix('[') {
                if let Some(inner) = after_open.strip_suffix(']') {
                    // Single-line array.
                    let mut line_changed = false;
                    let mut kept = Vec::new();
                    for item in split_toml_array_items(inner) {
                        let raw = item.trim();
                        if raw.is_empty() {
                            continue;
                        }
                        let unquoted = raw.trim_matches(|c| c == '"' || c == '\'');
                        if CRI_PLUGINS.contains(&unquoted) {
                            line_changed = true;
                        } else {
                            kept.push(raw);
                        }
                    }
                    if line_changed {
                        any_changed = true;
                        if !kept.is_empty() {
                            let indent = &line[..line.len() - trimmed.len()];
                            let comment_suffix = if comment.is_empty() {
                                String::new()
                            } else {
                                format!(" {comment}")
                            };
                            out.push_str(&format!(
                                "{indent}disabled_plugins = [{}]{comment_suffix}\n",
                                kept.join(", ")
                            ));
                        }
                        i += 1;
                        continue;
                    }
                } else {
                    // Multiline array: `after_open` already has any `# comment`
                    // stripped from the opening line; find the closing `]`.
                    let mut end = None;
                    for (j, l) in lines.iter().enumerate().skip(i + 1) {
                        let (lcode, _) = strip_toml_comment(l);
                        if lcode.trim_end().ends_with(']') {
                            end = Some(j);
                            break;
                        }
                    }
                    if let Some(end_idx) = end {
                        let mut body = String::from(after_open);
                        body.push('\n');
                        for l in &lines[i + 1..end_idx] {
                            let (lcode, _) = strip_toml_comment(l);
                            body.push_str(lcode);
                            body.push('\n');
                        }
                        let (end_code, end_comment) = strip_toml_comment(lines[end_idx]);
                        let end_before_close =
                            end_code.trim_end().strip_suffix(']').unwrap_or(end_code);
                        body.push_str(end_before_close);

                        let mut block_changed = false;
                        let mut kept = Vec::new();
                        for item in split_toml_array_items(&body) {
                            let raw = item.trim();
                            if raw.is_empty() {
                                continue;
                            }
                            let unquoted = raw.trim_matches(|c| c == '"' || c == '\'');
                            if CRI_PLUGINS.contains(&unquoted) {
                                block_changed = true;
                            } else {
                                kept.push(raw.to_string());
                            }
                        }
                        if block_changed {
                            any_changed = true;
                            if !kept.is_empty() {
                                let indent = &line[..line.len() - trimmed.len()];
                                let comment_suffix = if end_comment.is_empty() {
                                    String::new()
                                } else {
                                    format!(" {end_comment}")
                                };
                                out.push_str(&format!(
                                    "{indent}disabled_plugins = [{}]{comment_suffix}\n",
                                    kept.join(", ")
                                ));
                            }
                            i = end_idx + 1;
                            continue;
                        } else {
                            for l in &lines[i..=end_idx] {
                                out.push_str(l);
                                out.push('\n');
                            }
                            i = end_idx + 1;
                            continue;
                        }
                    }
                }
            }
        }
        out.push_str(line);
        out.push('\n');
        i += 1;
    }
    any_changed.then_some(out)
}

impl K8s {
    pub(super) fn activate_containerd_cri(&self, conn: &mut UnixStream) -> Result<(), String> {
        match ensure_containerd_cri(&self.reaper)? {
            Some(cfg) => {
                let needs_reload = cfg.updated
                    || self.docker.containerd_config().as_deref() != Some(cfg.path.as_str());
                if needs_reload {
                    let _ = k8s::write(
                        &mut *conn,
                        &K8sMsg::Progress("enabling CRI in containerd".into()),
                    );
                    self.docker
                        .reload_containerd_config(Some(cfg.path), Duration::from_secs(30))?;
                } else {
                    wait_containerd()?;
                }
            }
            None => {
                if self.docker.containerd_config().is_some() {
                    self.docker
                        .reload_containerd_config(None, Duration::from_secs(30))?;
                } else {
                    wait_containerd()?;
                }
            }
        }
        Ok(())
    }
}
