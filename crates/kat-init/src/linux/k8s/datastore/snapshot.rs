use std::collections::hash_map::DefaultHasher;
use std::fs::{self, OpenOptions};
use std::hash::Hasher;
use std::io::{self, Read};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use super::super::{SERVER_VERSION_STAMP, log, sync_dir, write_atomic};
use super::version::{server_version_stamp, write_server_version_stamp};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in super::super) enum DatastoreEntryKind {
    File {
        len: u64,
        hash_sip: u64,
        hash_fnv: u64,
    },
    Dir,
    /// A symlink whose resolved target stays strictly inside `data_dir/server`
    /// (such as k3s's normal `server/agent-token -> token` link), so its target
    /// is fingerprinted by the directory walk itself.
    InternalSymlink(PathBuf),
    Other(u32),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in super::super) struct DatastoreEntry {
    rel_path: PathBuf,
    dev: u64,
    ino: u64,
    mtime: (i64, i64),
    ctime: (i64, i64),
    kind: DatastoreEntryKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in super::super) enum DatastoreSnapshot {
    Absent,
    Present(Vec<DatastoreEntry>),
}

fn hash_file(path: &Path) -> io::Result<(u64, u64, u64)> {
    let mut f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?;
    let mut sip = DefaultHasher::new();
    let mut fnv: u64 = 0xcbf29ce484222325;
    let mut total = 0u64;
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        total += n as u64;
        let chunk = &buf[..n];
        sip.write(chunk);
        for &b in chunk {
            fnv ^= u64::from(b);
            fnv = fnv.wrapping_mul(0x100000001b3);
        }
    }
    Ok((total, sip.finish(), fnv))
}

fn collect_datastore_entries(
    path: &Path,
    canonical_root: &Path,
    rel_path: PathBuf,
    out: &mut Vec<DatastoreEntry>,
) -> io::Result<()> {
    let meta = fs::symlink_metadata(path)?;
    let ft = meta.file_type();
    let kind = if ft.is_symlink() {
        let target = fs::read_link(path)?;
        let resolved = fs::canonicalize(path).map_err(|e| {
            io::Error::other(format!(
                "cannot resolve symlinked datastore path {} (-> {}): {e}",
                path.display(),
                target.display()
            ))
        })?;
        if !resolved.starts_with(canonical_root) {
            return Err(io::Error::other(format!(
                "cannot safely fingerprint symlinked datastore path {} resolving outside {}",
                path.display(),
                canonical_root.display()
            )));
        }
        DatastoreEntryKind::InternalSymlink(target)
    } else if ft.is_file() {
        let (len, hash_sip, hash_fnv) = hash_file(path)?;
        DatastoreEntryKind::File {
            len,
            hash_sip,
            hash_fnv,
        }
    } else if ft.is_dir() {
        DatastoreEntryKind::Dir
    } else {
        DatastoreEntryKind::Other(meta.mode())
    };
    out.push(DatastoreEntry {
        rel_path: rel_path.clone(),
        dev: meta.dev(),
        ino: meta.ino(),
        mtime: (meta.mtime(), meta.mtime_nsec()),
        ctime: (meta.ctime(), meta.ctime_nsec()),
        kind,
    });
    if ft.is_dir() {
        let mut children: Vec<_> = fs::read_dir(path)?.collect::<io::Result<Vec<_>>>()?;
        children.sort_by_key(|e| e.file_name());
        for entry in children {
            let child_rel = rel_path.join(entry.file_name());
            collect_datastore_entries(&entry.path(), canonical_root, child_rel, out)?;
        }
    }
    Ok(())
}

/// Fingerprint `data_dir/server` (structure, metadata, and regular-file contents)
/// so a failed startup that exited before touching the datastore can safely roll
/// back `.katamaran-version`, while any modification keeps the updated marker.
///
/// Permits internal symlinks whose resolved target stays inside `data_dir/server`
/// (such as k3s's normal `agent-token -> token` link), but fails closed if
/// `server` itself is a symlink or if any symlink inside it is dangling or
/// resolves outside `data_dir/server`.
pub(in super::super) fn snapshot_datastore(data_dir: &Path) -> io::Result<DatastoreSnapshot> {
    let server_dir = data_dir.join("server");
    match fs::symlink_metadata(&server_dir) {
        Ok(meta) if meta.file_type().is_symlink() => Err(io::Error::other(format!(
            "cannot safely fingerprint symlinked datastore path {}",
            server_dir.display()
        ))),
        Ok(_) => {
            let canonical_root = fs::canonicalize(&server_dir)?;
            let mut entries = Vec::new();
            collect_datastore_entries(&server_dir, &canonical_root, PathBuf::new(), &mut entries)?;
            // Writing SERVER_VERSION_STAMP is katamaran's own bookkeeping, not a
            // change by k3s: drop the stamp and the times it bumps on `server/db/`.
            let stamp_rel = Path::new("db").join(SERVER_VERSION_STAMP);
            entries.retain(|e| e.rel_path != stamp_rel);
            for e in &mut entries {
                if e.rel_path == Path::new("db") {
                    e.mtime = (0, 0);
                    e.ctime = (0, 0);
                }
            }
            Ok(DatastoreSnapshot::Present(entries))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(DatastoreSnapshot::Absent),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
pub(in super::super) fn rollback_data_version_if_untouched(
    data_dir: &Path,
    data_version_file: &Path,
    prev_data_version: Option<&str>,
    before: Option<&DatastoreSnapshot>,
) {
    rollback_versions_if_untouched(data_dir, before, || {
        restore_data_version(data_version_file, prev_data_version);
    });
}

/// Run `restore` (which puts the version marker and stamp back to their prior
/// states) only when `server/` is unchanged since `before` was taken.
pub(in super::super) fn rollback_versions_if_untouched(
    data_dir: &Path,
    before: Option<&DatastoreSnapshot>,
    restore: impl FnOnce(),
) {
    let Some(before) = before else {
        return;
    };
    match snapshot_datastore(data_dir) {
        Ok(after) if &after == before => restore(),
        Ok(_) => {}
        Err(e) => {
            log(&format!(
                "snapshot {} after startup failure: {e}; keeping updated version marker",
                data_dir.display()
            ));
        }
    }
}

/// Remove a version file that did not exist before and fsync its directory, so
/// a crash cannot bring back a newer recorded version after a rollback.
fn remove_durably(path: &Path) {
    match fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => return,
        Err(e) => {
            log(&format!("remove {}: {e}", path.display()));
            return;
        }
    }
    if let Some(parent) = path.parent()
        && let Err(e) = sync_dir(parent)
    {
        log(&format!("after removing {}: {e}", path.display()));
    }
}

/// Restore the `server/db/` stamp to `prev`, removing it if it did not exist.
pub(in super::super) fn restore_server_version_stamp(data_dir: &Path, prev: Option<&str>) {
    match prev {
        Some(v) => {
            if let Err(e) = write_server_version_stamp(data_dir, v) {
                log(&format!("restore server version stamp: {e}"));
            }
        }
        None => remove_durably(&server_version_stamp(data_dir)),
    }
}

pub(in super::super) fn restore_data_version(path: &Path, prev: Option<&str>) {
    match prev {
        Some(v) => {
            if let Err(e) = write_atomic(path, format!("{v}\n").as_bytes()) {
                log(&format!("restore {}: {e}", path.display()));
            }
        }
        None => remove_durably(path),
    }
}
