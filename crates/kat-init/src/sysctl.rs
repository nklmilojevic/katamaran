//! Apply default and host-configured guest kernel sysctls safely under
//! `/proc/sys` via pinned `openat` directory descriptors.
//!
//! Kept platform-independent (standard POSIX `openat`/`fstat`) so the actual
//! directory-traversal, `O_NOFOLLOW`, default-minimum, and override logic is
//! unit-tested on macOS as well as Linux.

use std::ffi::CString;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::Path;

use kat_proto::sysctl::{DEFAULT_MINS, parse_cmdline, validate_entry, validate_key};

/// Result of applying built-in default sysctls and user-configured `kat.sysctl=`
/// entries from `/proc/cmdline`.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ApplyOutcome {
    /// Non-fatal warnings from built-in default adjustments (logged to the
    /// guest console).
    pub default_warnings: Vec<String>,
    /// Failures from user-configured `kat.sysctl=` entries or malformed tokens
    /// (logged to console and surfaced to the host as `ServiceFailed`).
    pub user_errors: Vec<String>,
}

/// Apply built-in minimum defaults (unless overridden) and all `kat.sysctl=`
/// entries from `cmdline` under `proc_sys` (normally `/proc/sys`).
pub fn apply_in(cmdline: &str, proc_sys: &Path) -> ApplyOutcome {
    let parsed = parse_cmdline(cmdline);
    let mut outcome = ApplyOutcome {
        default_warnings: Vec::new(),
        user_errors: parsed.errors,
    };

    for (key, min_val) in DEFAULT_MINS {
        if parsed.entries.iter().any(|(k, _)| k == key) {
            continue;
        }
        match read_u64_under(proc_sys, key) {
            Ok(Some(cur)) if cur >= min_val => {}
            Ok(_) => {
                let target = min_val.to_string();
                if let Err(e) = write_under(proc_sys, key, &target) {
                    outcome
                        .default_warnings
                        .push(format!("{key} = {target}: {e}"));
                }
            }
            Err(e) => outcome.default_warnings.push(format!("{key}: {e}")),
        }
    }

    for (key, val) in &parsed.entries {
        if let Err(e) = write_under(proc_sys, key, val) {
            outcome.user_errors.push(format!("{key}: {e}"));
        }
    }

    outcome
}

fn open_dir_at(parent: Option<RawFd>, name: &CString) -> io::Result<OwnedFd> {
    let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW;
    let fd = match parent {
        None => unsafe { libc::open(name.as_ptr(), flags) },
        Some(dirfd) => unsafe { libc::openat(dirfd, name.as_ptr(), flags) },
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn open_leaf_under(proc_sys: &Path, key: &str, flags: libc::c_int) -> io::Result<File> {
    validate_key(key).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let root_c = CString::new(proc_sys.as_os_str().as_encoded_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "proc_sys path contains NUL"))?;
    let mut dir = open_dir_at(None, &root_c)?;

    let mut segments = key.split('.').peekable();
    while let Some(seg) = segments.next() {
        let seg_c = CString::new(seg)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "segment contains NUL"))?;
        if segments.peek().is_some() {
            dir = open_dir_at(Some(dir.as_raw_fd()), &seg_c)?;
        } else {
            let fd = unsafe {
                libc::openat(
                    dir.as_raw_fd(),
                    seg_c.as_ptr(),
                    flags | libc::O_CLOEXEC | libc::O_NOFOLLOW,
                )
            };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            let owned = unsafe { OwnedFd::from_raw_fd(fd) };
            let mut st: libc::stat = unsafe { std::mem::zeroed() };
            if unsafe { libc::fstat(owned.as_raw_fd(), &mut st) } < 0 {
                return Err(io::Error::last_os_error());
            }
            if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{key} is not a regular file"),
                ));
            }
            return Ok(File::from(owned));
        }
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        "empty sysctl key",
    ))
}

fn read_u64_under(proc_sys: &Path, key: &str) -> io::Result<Option<u64>> {
    let f = open_leaf_under(proc_sys, key, libc::O_RDONLY)?;
    let mut buf = String::new();
    f.take(64).read_to_string(&mut buf)?;
    Ok(buf.trim().parse::<u64>().ok())
}

fn write_under(proc_sys: &Path, key: &str, value: &str) -> io::Result<()> {
    validate_entry(key, value).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let mut f = open_leaf_under(proc_sys, key, libc::O_WRONLY | libc::O_TRUNC)?;
    let line = format!("{value}\n");
    f.write_all(line.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::symlink;
    use std::path::PathBuf;

    struct TempDir(PathBuf);

    impl TempDir {
        fn create(prefix: &str) -> Self {
            use std::os::unix::ffi::OsStringExt;
            let template = std::env::temp_dir().join(format!("{prefix}-XXXXXX"));
            let mut bytes = template.into_os_string().into_vec();
            bytes.push(0);
            let ptr = unsafe { libc::mkdtemp(bytes.as_mut_ptr().cast()) };
            assert!(
                !ptr.is_null(),
                "mkdtemp failed: {}",
                io::Error::last_os_error()
            );
            bytes.pop();
            Self(PathBuf::from(std::ffi::OsString::from_vec(bytes)))
        }

        fn seed(&self, rel: &str, contents: &str) {
            let p = self.0.join(rel);
            if let Some(parent) = p.parent() {
                fs::create_dir_all(parent).unwrap();
            }
            fs::write(p, contents).unwrap();
        }

        fn read(&self, rel: &str) -> String {
            fs::read_to_string(self.0.join(rel)).unwrap()
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn raises_low_defaults_without_lowering_higher_kernel_defaults() {
        let dir = TempDir::create("kat-sysctl-def");
        dir.seed("fs/inotify/max_user_instances", "128\n");
        dir.seed("fs/inotify/max_user_watches", "2097152\n");
        dir.seed("vm/max_map_count", "65530\n");

        let outcome = apply_in("console=hvc0 kat.nofile=1048576", &dir.0);
        assert!(outcome.default_warnings.is_empty(), "{outcome:?}");
        assert!(outcome.user_errors.is_empty(), "{outcome:?}");
        assert_eq!(dir.read("fs/inotify/max_user_instances"), "8192\n");
        // Already above 1048576: must not be lowered.
        assert_eq!(dir.read("fs/inotify/max_user_watches"), "2097152\n");
        assert_eq!(dir.read("vm/max_map_count"), "262144\n");
    }

    #[test]
    fn user_entries_override_defaults_including_downward_and_spaced_values() {
        let dir = TempDir::create("kat-sysctl-ovr");
        dir.seed("fs/inotify/max_user_instances", "128\n");
        dir.seed("fs/inotify/max_user_watches", "193639\n");
        dir.seed("vm/max_map_count", "65530\n");
        dir.seed("net/ipv4/ip_local_port_range", "32768\t60999\n");

        let cmdline = concat!(
            "console=hvc0 ",
            "kat.sysctl=fs.inotify.max_user_instances=4096 ",
            "kat.sysctl=vm.max_map_count=524288 ",
            "kat.sysctl=net.ipv4.ip_local_port_range=1024%2065535"
        );
        let outcome = apply_in(cmdline, &dir.0);
        assert!(outcome.default_warnings.is_empty(), "{outcome:?}");
        assert!(outcome.user_errors.is_empty(), "{outcome:?}");
        // Explicit user value wins even when lower than DEFAULT_MINS (8192).
        assert_eq!(dir.read("fs/inotify/max_user_instances"), "4096\n");
        // Non-overridden default still raised.
        assert_eq!(dir.read("fs/inotify/max_user_watches"), "1048576\n");
        assert_eq!(dir.read("vm/max_map_count"), "524288\n");
        assert_eq!(dir.read("net/ipv4/ip_local_port_range"), "1024 65535\n");
    }

    #[test]
    fn refuses_symlinks_directories_missing_files_and_continues_applying_valid_ones() {
        let dir = TempDir::create("kat-sysctl-sec");
        dir.seed("fs/inotify/max_user_instances", "128\n");
        dir.seed("fs/inotify/max_user_watches", "193639\n");
        dir.seed("vm/max_map_count", "65530\n");
        let outside = TempDir::create("kat-sysctl-out");
        outside.seed("target", "untouched\n");
        symlink(outside.0.join("target"), dir.0.join("vm/link_leaf")).unwrap();
        symlink(&outside.0, dir.0.join("vm/link_dir")).unwrap();
        fs::create_dir_all(dir.0.join("vm/subdir")).unwrap();

        let cmdline = concat!(
            "kat.sysctl=vm.link_leaf=999 ",
            "kat.sysctl=vm.link_dir.target=999 ",
            "kat.sysctl=vm.subdir=1 ",
            "kat.sysctl=vm.missing=1 ",
            "kat.sysctl=../outside=1 ",
            "kat.sysctl=vm.max_map_count=524288"
        );
        let outcome = apply_in(cmdline, &dir.0);
        assert!(outcome.default_warnings.is_empty(), "{outcome:?}");
        assert_eq!(outcome.user_errors.len(), 5, "{:?}", outcome.user_errors);
        assert_eq!(outside.read("target"), "untouched\n");
        // Missing sysctl must never be created.
        assert!(!dir.0.join("vm/missing").exists());
        // Valid sysctl after failing ones still applied.
        assert_eq!(dir.read("vm/max_map_count"), "524288\n");
    }
}
