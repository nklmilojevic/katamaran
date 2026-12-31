use anyhow::{Context, Result, ensure};
use rustix::fs::{self, AtFlags, Dir, FileType, Mode, OFlags};
use serde_json::Value;
use std::{
    os::fd::OwnedFd,
    path::{Path, PathBuf},
};

use super::{component, rpc};

fn pinned(
    root: &Path,
    section: &str,
    name: &str,
    subdirs: &[String],
) -> Result<(OwnedFd, PathBuf)> {
    ensure!(root.is_absolute(), "Invalid shared root");
    ensure!(
        matches!(section, "containers" | "volumes"),
        "Unsupported shared directory"
    );
    ensure!(subdirs.len() <= 64, "Too many nested directories");
    let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::DIRECTORY | OFlags::NOFOLLOW;
    let mut fd = fs::open(root, flags, Mode::empty())?;
    let mut path = root.to_path_buf();
    for part in ["docker", section, name]
        .into_iter()
        .chain(subdirs.iter().map(String::as_str))
    {
        component(part)?;
        fd = fs::openat(&fd, part, flags, Mode::empty()).context(
            "Directory unavailable. Container files are shared while the container runs.",
        )?;
        path.push(part);
    }
    Ok((fd, path))
}

fn mount() -> Result<PathBuf> {
    let status = rpc("status", Value::Null, 3)?;
    let mount = &status["mount"];
    ensure!(
        mount["mounted"] == true,
        "Turn on “Show VM files in Finder” in Settings to browse files."
    );
    Ok(mount["path"]
        .as_str()
        .context("Missing shared directory")?
        .into())
}

pub fn files_path(section: &str, name: &str, subdirs: &[String]) -> Result<PathBuf> {
    Ok(pinned(&mount()?, section, name, subdirs)?.1)
}

pub fn files(section: &str, name: &str, subdirs: &[String]) -> Result<String> {
    let (fd, path) = pinned(&mount()?, section, name, subdirs)?;
    listing(fd, &path)
}

fn listing(fd: OwnedFd, path: &Path) -> Result<String> {
    let mut entries = Vec::new();
    for result in Dir::read_from(&fd)? {
        let entry = result?;
        let name = entry.file_name();
        if matches!(name.to_bytes(), b"." | b"..") {
            continue;
        }
        ensure!(
            entries.len() < 10_000,
            "Directory exceeds the 10,000 item display limit. Open in Finder to continue."
        );
        if name.to_bytes().contains(&b'/') {
            continue;
        }
        let Ok(stat) = fs::statat(&fd, name, AtFlags::SYMLINK_NOFOLLOW) else {
            continue;
        };
        let kind = FileType::from_raw_mode(stat.st_mode);
        let suffix = match kind {
            FileType::Directory => "/".to_string(),
            FileType::Symlink => "  (symbolic link)".to_string(),
            _ => format!("    {} B", stat.st_size),
        };
        let name = name.to_string_lossy().replace(char::is_control, "�");
        entries.push((kind != FileType::Directory, name, suffix));
    }
    entries.sort_unstable();
    let mut output = format!("{}\n{} items\n\n", path.display(), entries.len());
    for (_, name, suffix) in entries {
        output.push_str(&name);
        output.push_str(&suffix);
        output.push('\n');
    }
    Ok(output)
}

pub fn folders(section: &str, name: &str, subdirs: &[String]) -> Result<Vec<String>> {
    let (fd, _) = pinned(&mount()?, section, name, subdirs)?;
    let mut names = Vec::new();
    for (index, entry) in Dir::read_from(&fd)?.enumerate() {
        ensure!(index < 10002, "Too many entries. Use Show in Finder.");
        let entry = entry?;
        let Ok(name) = entry.file_name().to_str() else {
            continue;
        };
        if component(name).is_err() {
            continue;
        }
        if let Ok(st) = fs::statat(&fd, name, AtFlags::SYMLINK_NOFOLLOW)
            && FileType::from_raw_mode(st.st_mode) == FileType::Directory
        {
            names.push(name.to_owned());
        }
    }
    names.sort();
    Ok(names)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn does_not_follow_guest_symlinks_or_parent_components() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mount = root.path();
        let dir = mount.join("docker/containers/test");
        std::fs::create_dir_all(dir.join("plain"))?;
        symlink(mount, dir.join("link"))?;
        std::fs::write(dir.join("file"), b"abc")?;
        let (fd, path) = pinned(mount, "containers", "test", &[])?;
        assert_eq!(path, dir);
        let (_, nested) = pinned(mount, "containers", "test", &["plain".to_owned()])?;
        assert_eq!(nested, dir.join("plain"));
        let text = listing(fd, &path)?;
        assert!(text.contains("plain/\nfile    3 B\nlink  (symbolic link)"));
        for invalid in ["link", "..", ".", "x/y", ""] {
            assert!(pinned(mount, "containers", "test", &[invalid.to_owned()]).is_err());
        }
        Ok(())
    }
}
