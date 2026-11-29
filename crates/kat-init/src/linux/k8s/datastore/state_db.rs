use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{self, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::linux::reaper::RunBoundedOpts;

use super::super::{K8s, TMP_SEQ, log};
use super::version::parse_strict_k3s_tag;

pub(in super::super) const SQLITE3_BIN: &str = "/usr/bin/sqlite3";
/// Scratch root for WAL/journal inspection copies of `state.db`. `/run` is a
/// tmpfs, so a copy (which contains cluster secrets) never reaches the
/// persistent data disk and cannot outlive the VM or survive `kat k8s reset`.
const STATE_DB_SCRATCH_ROOT: &str = "/run/katamaran";
/// Upper bound on the bytes copied into `STATE_DB_SCRATCH_ROOT` (database plus
/// sidecars); larger unmarked datastores fall back to `kat k8s mark-version`.
pub(in super::super) const STATE_DB_MAX_SCRATCH_BYTES: u64 = 256 << 20;
/// katamaran runs a single node; allow a few stale rows but no more.
const STATE_DB_MAX_NODE_ROWS: usize = 4;
/// A real Node object is a few KiB. The query's hex output for every row must
/// fit the 1 MiB stdout capture of `run_reaped_split`, or the trailing `END`
/// would be cut off and detection would fail silently.
const STATE_DB_MAX_BLOB_BYTES: usize = 96 << 10;
// The query returns up to one extra row to detect overflow.
const _: () =
    assert!((STATE_DB_MAX_NODE_ROWS + 1) * (2 * STATE_DB_MAX_BLOB_BYTES + 32) + 64 < 1 << 20);
/// Every k3s release a pre-tracking katamaran release (v0.5.0 through v0.10.0)
/// could run: those releases always ran their pinned build and never wrote
/// `.katamaran-version`, while every tracking-enabled release writes the
/// marker before launching k3s. An unmarked datastore that katamaran itself
/// created, and whose `server/` carries no `SERVER_VERSION_STAMP` (written before
/// every tracking-era launch), can therefore only have been opened by one of these builds, so a
/// `state.db` node version matching one of them is corroborated by both the
/// datastore and katamaran's release history. Any other detected version is
/// only a lower bound (a newer server may have opened the datastore before its
/// kubelet reported status) and requires an explicit `kat k8s mark-version`.
pub(super) const PRE_TRACKING_K3S_VERSIONS: &[&str] = &["v1.37.2+k3s1"];

/// Tools and scratch space used to inspect an unmarked `state.db`.
pub(in super::super) struct StateDbProbe<'a> {
    pub(in super::super) sqlite3_bin: &'a Path,
    pub(in super::super) scratch_root: &'a Path,
    /// Bound on the WAL-recovery copy (`STATE_DB_MAX_SCRATCH_BYTES` in production).
    pub(in super::super) max_copy_bytes: u64,
}

pub(in super::super) fn state_db_probe() -> StateDbProbe<'static> {
    StateDbProbe {
        sqlite3_bin: Path::new(SQLITE3_BIN),
        scratch_root: Path::new(STATE_DB_SCRATCH_ROOT),
        max_copy_bytes: STATE_DB_MAX_SCRATCH_BYTES,
    }
}

/// Private scratch directory for a `state.db` inspection copy; removed on drop.
struct ScratchDir(PathBuf);

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub(in super::super) fn encode_sqlite_uri_path(path: &Path) -> String {
    let mut out = String::new();
    for &b in path.as_os_str().as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'/' | b'.' | b'-' | b'_' | b'~' | b'+' | b':')
        {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Copy the regular file `src` to a new `dst`, refusing symlinks, non-regular
/// files, and anything that would push `*budget` below zero.
pub(in super::super) fn copy_regular_file_bounded(
    src: &Path,
    dst: &Path,
    budget: &mut u64,
) -> io::Result<()> {
    let src_file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(src)?;
    if !src_file.metadata()?.file_type().is_file() {
        return Err(io::Error::other(format!(
            "{} is not a regular file",
            src.display()
        )));
    }
    let mut dst_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(dst)?;
    // Read at most one byte past the budget so growth after the size check is caught.
    let copied = io::copy(&mut src_file.take(budget.saturating_add(1)), &mut dst_file)?;
    if copied > *budget {
        return Err(io::Error::other(format!(
            "{} exceeds the inspection copy limit",
            src.display()
        )));
    }
    *budget -= copied;
    Ok(())
}

fn inspect_regular_companion(path: &Path) -> Result<Option<u64>, String> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_file() => Ok(Some(meta.len())),
        Ok(_) => Err(format!("{} is not a regular file", path.display())),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("stat {}: {e}", path.display())),
    }
}

fn decode_hex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let hex_val = |b: u8| -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            b'A'..=b'F' => Some(b - b'A' + 10),
            _ => None,
        }
    };
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let hi = hex_val(pair[0])?;
        let lo = hex_val(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Some(out)
}

fn read_proto_varint(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let mut val = 0u64;
    let mut shift = 0u32;
    for _ in 0..10 {
        let b = *buf.get(*pos)?;
        *pos += 1;
        if shift == 63 && b > 1 {
            return None;
        }
        val |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Some(val);
        }
        shift += 7;
    }
    None
}

enum ProtoValue<'a> {
    Varint,
    Fixed64,
    Bytes(&'a [u8]),
    Fixed32,
}

fn for_each_proto_field<'a>(
    buf: &'a [u8],
    mut f: impl FnMut(u32, ProtoValue<'a>) -> Option<()>,
) -> Option<()> {
    let mut pos = 0;
    while pos < buf.len() {
        let tag = read_proto_varint(buf, &mut pos)?;
        let field_num = u32::try_from(tag >> 3).ok()?;
        if field_num == 0 {
            return None;
        }
        let wire_type = (tag & 0x7) as u8;
        let val = match wire_type {
            0 => {
                let _ = read_proto_varint(buf, &mut pos)?;
                ProtoValue::Varint
            }
            1 => {
                let end = pos.checked_add(8)?;
                if end > buf.len() {
                    return None;
                }
                pos = end;
                ProtoValue::Fixed64
            }
            2 => {
                let len = usize::try_from(read_proto_varint(buf, &mut pos)?).ok()?;
                let end = pos.checked_add(len)?;
                let slice = buf.get(pos..end)?;
                pos = end;
                ProtoValue::Bytes(slice)
            }
            5 => {
                let end = pos.checked_add(4)?;
                if end > buf.len() {
                    return None;
                }
                pos = end;
                ProtoValue::Fixed32
            }
            _ => return None,
        };
        f(field_num, val)?;
    }
    Some(())
}

/// Extract `status.nodeInfo.kubeletVersion` from a serialized Kubernetes
/// `core/v1.Node` protobuf message (`Node.status = 3`, `NodeStatus.nodeInfo = 7`,
/// `NodeSystemInfo.kubeletVersion = 7`).
fn extract_kubelet_version_from_node_proto(buf: &[u8]) -> Option<String> {
    let mut kubelet_version: Option<String> = None;
    for_each_proto_field(buf, |field, val| {
        if field == 3 {
            let ProtoValue::Bytes(status_buf) = val else {
                return None;
            };
            for_each_proto_field(status_buf, |sfield, sval| {
                if sfield == 7 {
                    let ProtoValue::Bytes(info_buf) = sval else {
                        return None;
                    };
                    for_each_proto_field(info_buf, |ifield, ival| {
                        if ifield == 7 {
                            let ProtoValue::Bytes(ver_bytes) = ival else {
                                return None;
                            };
                            let s = std::str::from_utf8(ver_bytes).ok()?;
                            kubelet_version = Some(s.to_string());
                        }
                        Some(())
                    })?;
                }
                Some(())
            })?;
        }
        Some(())
    })?;
    kubelet_version.filter(|s| !s.is_empty())
}

/// Extract `status.nodeInfo.kubeletVersion` from a Kubernetes `Node` object
/// stored in kine's `value` column. Only the encoding kube-apiserver uses for
/// core types is accepted: the `k8s\0` prefix and an uncompressed
/// `runtime.Unknown` protobuf envelope with `apiVersion: v1`, `kind: Node`, and
/// a protobuf body. Anything else (JSON, compression, other kinds) is rejected.
pub(in super::super) fn extract_kubelet_version_from_node_blob(blob: &[u8]) -> Option<String> {
    if let Some(body) = blob.strip_prefix(b"k8s\0") {
        let mut api_version = "";
        let mut kind = "";
        let mut raw: Option<&[u8]> = None;
        let mut content_encoding = "";
        let mut content_type = "";
        for_each_proto_field(body, |field, val| {
            match field {
                1 => {
                    let ProtoValue::Bytes(tm_buf) = val else {
                        return None;
                    };
                    for_each_proto_field(tm_buf, |tfield, tval| {
                        match tfield {
                            1 => {
                                let ProtoValue::Bytes(b) = tval else {
                                    return None;
                                };
                                api_version = std::str::from_utf8(b).ok()?;
                            }
                            2 => {
                                let ProtoValue::Bytes(b) = tval else {
                                    return None;
                                };
                                kind = std::str::from_utf8(b).ok()?;
                            }
                            _ => {}
                        }
                        Some(())
                    })?;
                }
                2 => {
                    let ProtoValue::Bytes(b) = val else {
                        return None;
                    };
                    raw = Some(b);
                }
                3 => {
                    let ProtoValue::Bytes(b) = val else {
                        return None;
                    };
                    content_encoding = std::str::from_utf8(b).ok()?;
                }
                4 => {
                    let ProtoValue::Bytes(b) = val else {
                        return None;
                    };
                    content_type = std::str::from_utf8(b).ok()?;
                }
                _ => {}
            }
            Some(())
        })?;
        if !content_encoding.is_empty()
            || api_version != "v1"
            || kind != "Node"
            || !matches!(content_type, "" | "application/vnd.kubernetes.protobuf")
        {
            return None;
        }
        return extract_kubelet_version_from_node_proto(raw.filter(|r| !r.is_empty())?);
    }
    None
}

/// Inspect `data_dir/server/db/state.db` read-only (never modifying any file in
/// `data_dir/server/`) to detect the k3s version recorded in live Kubernetes
/// `Node` objects (`/registry/minions/*`).
///
/// Fails closed (returns `None`) if `sqlite3` is unavailable, any path component
/// is a symlink or non-regular file, `kine` is not a plain table, output is
/// truncated, or live node versions are missing, unparseable, or disagree on
/// `(major, minor)`.
pub(in super::super) fn detect_datastore_version_from_state_db_with(
    data_dir: &Path,
    probe: &StateDbProbe<'_>,
    mut run_cmd: impl FnMut(&mut Command) -> Result<(i32, String), String>,
) -> Option<String> {
    let sqlite3_bin = probe.sqlite3_bin;
    if !sqlite3_bin.is_file() {
        log(&format!(
            "cannot inspect unmarked state.db: {} is not available",
            sqlite3_bin.display()
        ));
        return None;
    }
    let server_dir = data_dir.join("server");
    if !fs::symlink_metadata(&server_dir).is_ok_and(|m| m.file_type().is_dir()) {
        return None;
    }
    let db_dir = server_dir.join("db");
    if !fs::symlink_metadata(&db_dir).is_ok_and(|m| m.file_type().is_dir()) {
        return None;
    }
    let db_path = db_dir.join("state.db");
    if !fs::symlink_metadata(&db_path).is_ok_and(|m| m.file_type().is_file()) {
        return None;
    }
    let wal_path = db_dir.join("state.db-wal");
    let shm_path = db_dir.join("state.db-shm");
    let journal_path = db_dir.join("state.db-journal");
    let wal_len = match inspect_regular_companion(&wal_path) {
        Ok(v) => v,
        Err(e) => {
            log(&format!("skip state.db detection: {e}"));
            return None;
        }
    };
    if let Err(e) = inspect_regular_companion(&shm_path) {
        log(&format!("skip state.db detection: {e}"));
        return None;
    }
    // kine runs SQLite in WAL mode; a non-empty rollback journal means an
    // interrupted non-WAL write that only a writable open would recover, so fail
    // closed instead of emulating it.
    match inspect_regular_companion(&journal_path) {
        Ok(None | Some(0)) => {}
        Ok(Some(_)) => {
            log("skip state.db detection: state.db-journal is not empty");
            return None;
        }
        Err(e) => {
            log(&format!("skip state.db detection: {e}"));
            return None;
        }
    }

    // A checkpointed database (no WAL content) is read in place with SQLite's
    // `immutable=1`, which opens it read-only, takes no locks, and never creates
    // sidecar files, so any size works. Callers only probe with k3s stopped.
    // WAL content is only visible through a writable open, so that case reads
    // a bounded private copy on the /run tmpfs instead; the copy never reaches
    // the disk and the live files are never opened by sqlite3.
    let mut _scratch = None;
    let sqlite_target = if wal_len.unwrap_or(0) == 0 {
        if !db_path.is_absolute() {
            return None;
        }
        format!("file:{}?immutable=1", encode_sqlite_uri_path(&db_path))
    } else {
        let total = wal_len.unwrap_or(0).saturating_add(
            fs::symlink_metadata(&db_path)
                .map(|m| m.len())
                .unwrap_or(u64::MAX),
        );
        if total > probe.max_copy_bytes {
            log(&format!(
                "skip state.db detection: {total} bytes of database and uncheckpointed WAL \
                 exceed the {}-byte inspection copy limit",
                probe.max_copy_bytes
            ));
            return None;
        }
        if let Err(e) = DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(probe.scratch_root)
        {
            log(&format!(
                "create state.db scratch root {}: {e}",
                probe.scratch_root.display()
            ));
            return None;
        }
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let scratch_path = probe
            .scratch_root
            .join(format!(".state-db-inspect.{}.{seq}", std::process::id()));
        if let Err(e) = DirBuilder::new().mode(0o700).create(&scratch_path) {
            log(&format!(
                "create state.db scratch dir {}: {e}",
                scratch_path.display()
            ));
            return None;
        }
        let scratch = _scratch.insert(ScratchDir(scratch_path));
        let scratch_db = scratch.0.join("state.db");
        let mut budget = probe.max_copy_bytes;
        if let Err(e) = copy_regular_file_bounded(&db_path, &scratch_db, &mut budget) {
            log(&format!("copy state.db for inspection: {e}"));
            return None;
        }
        if let Err(e) =
            copy_regular_file_bounded(&wal_path, &scratch.0.join("state.db-wal"), &mut budget)
        {
            log(&format!("copy state.db-wal for inspection: {e}"));
            return None;
        }
        format!("file:{}", encode_sqlite_uri_path(&scratch_db))
    };

    let mut query = |sql: &str| -> Option<String> {
        let mut cmd = Command::new(sqlite3_bin);
        cmd.args([
            "-bail",
            "-batch",
            "-noheader",
            "-list",
            "-safe",
            "-cmd",
            ".timeout 5000",
            &sqlite_target,
            sql,
        ]);
        match run_cmd(&mut cmd) {
            Ok((0, out)) => Some(out),
            Ok((code, _)) => {
                log(&format!("sqlite3 inspection exited {code}"));
                None
            }
            Err(e) => {
                log(&format!("sqlite3 inspection failed: {e}"));
                None
            }
        }
    };

    const SCHEMA_SQL: &str = "\
PRAGMA trusted_schema = OFF;
SELECT CASE
    WHEN type = 'table' AND upper(ltrim(coalesce(sql, ''))) NOT LIKE 'CREATE VIRTUAL %'
    THEN 'OK'
    ELSE 'BAD'
END
FROM main.sqlite_master
WHERE name = 'kine';";
    if query(SCHEMA_SQL)?.trim() != "OK" {
        return None;
    }

    let nodes_sql = format!(
        "\
PRAGMA trusted_schema = OFF;
SELECT CASE
    WHEN k.value IS NULL OR length(k.value) = 0 THEN 'EMPTY'
    WHEN length(k.value) > {STATE_DB_MAX_BLOB_BYTES} THEN 'OVERSIZED'
    ELSE length(k.value) || ':' || hex(k.value)
END
FROM main.kine k
INNER JOIN (
    SELECT name, MAX(id) AS max_id
    FROM main.kine
    WHERE name >= '/registry/minions/'
      AND name < '/registry/minions0'
    GROUP BY name
) latest ON k.name = latest.name AND k.id = latest.max_id
WHERE k.deleted = 0
ORDER BY k.id DESC
LIMIT {};
SELECT 'END';",
        STATE_DB_MAX_NODE_ROWS + 1
    );
    let raw_out = query(&nodes_sql)?;
    let lines: Vec<&str> = raw_out
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    let (&last, rows) = lines.split_last()?;
    if last != "END" || rows.is_empty() || rows.len() > STATE_DB_MAX_NODE_ROWS {
        return None;
    }

    let mut chosen: Option<(String, (u32, u32))> = None;
    for row in rows {
        let (len_str, hex_str) = row.split_once(':')?;
        let expected_len: usize = len_str.parse().ok()?;
        if expected_len == 0
            || expected_len > STATE_DB_MAX_BLOB_BYTES
            || hex_str.len() != expected_len.checked_mul(2)?
        {
            return None;
        }
        let blob = decode_hex(hex_str)?;
        let version = extract_kubelet_version_from_node_blob(&blob)?;
        let mm = parse_strict_k3s_tag(&version)?;
        match &chosen {
            None => chosen = Some((version, mm)),
            Some((_, prev_mm)) if *prev_mm == mm => {}
            Some(_) => return None,
        }
    }
    chosen.map(|(v, _)| v)
}

impl K8s {
    pub(in super::super) fn run_sqlite_cmd(
        &self,
        cmd: &mut Command,
    ) -> Result<(i32, String), String> {
        let out = self
            .reaper
            .run_bounded(cmd, RunBoundedOpts::new(Duration::from_secs(10)))
            .map_err(|e| format!("sqlite3: {e}"))?;
        let stderr = out.stderr_lossy();
        if out.code != 0 && !stderr.trim().is_empty() {
            log(&format!("sqlite3 stderr: {}", stderr.trim()));
        }
        Ok((out.code, out.stdout_lossy()))
    }
}
