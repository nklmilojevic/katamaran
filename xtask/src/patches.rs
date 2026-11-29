use std::collections::BTreeMap;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, bail};

use crate::Sha256;

/// Deterministic tree SHA-256 of upstream `vendor/libkrun` after reverse-applying
/// `vendor/patches/00*.patch` (excluding `target/` and `.git/`).
const LIBKRUN_BASE_SHA256: &str =
    "983efa2c114ea2098b6d255d1526170a98a7cf92c7a097d40fee214f24f8f4ab";

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, PartialEq, Eq)]
enum TreeEntry {
    File { data: Vec<u8>, exec: bool },
    Symlink(PathBuf),
}

struct ScratchDir {
    path: PathBuf,
}

impl ScratchDir {
    fn new(parent: &Path, prefix: &str) -> anyhow::Result<Self> {
        fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = parent.join(format!("{prefix}-{}-{seq}", std::process::id()));
        if path.exists() {
            fs::remove_dir_all(&path).with_context(|| format!("clean {}", path.display()))?;
        }
        fs::create_dir_all(&path).with_context(|| format!("create {}", path.display()))?;
        Ok(Self { path })
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

pub(crate) fn check(root: &Path) -> anyhow::Result<()> {
    let libkrun = root.join("vendor/libkrun");
    let patch_dir = root.join("vendor/patches");
    let work_parent = root.join("target");
    check_patches_in(&libkrun, &patch_dir, LIBKRUN_BASE_SHA256, &work_parent)?;
    println!("vendor/patches parity verified (base sha256: {LIBKRUN_BASE_SHA256})");
    Ok(())
}

fn check_patches_in(
    libkrun_dir: &Path,
    patch_dir: &Path,
    expected_base_sha256: &str,
    work_parent: &Path,
) -> anyhow::Result<()> {
    if !libkrun_dir.is_dir() {
        bail!("missing libkrun directory: {}", libkrun_dir.display());
    }
    if !patch_dir.is_dir() {
        bail!("missing patch directory: {}", patch_dir.display());
    }

    let patches = collect_numbered_patches(patch_dir)?;
    if patches.is_empty() {
        bail!("no numbered *.patch files found in {}", patch_dir.display());
    }

    let scratch = ScratchDir::new(work_parent, "check-patches")?;
    let tree = scratch.path.join("tree");
    copy_tree(libkrun_dir, &tree)?;

    // Isolate the scratch directory from the superproject's `.git` and `.gitignore`.
    let init = scratch_git_cmd(&tree)
        .arg("init")
        .arg("-q")
        .output()
        .context("run git init in patch verification tree")?;
    if !init.status.success() {
        bail!(
            "git init failed in {}: {}",
            tree.display(),
            String::from_utf8_lossy(&init.stderr)
        );
    }

    for patch in patches.iter().rev() {
        run_git_apply(&tree, patch, true)?;
    }

    let actual_base_sha256 = hash_tree(&tree)?;
    if actual_base_sha256 != expected_base_sha256 {
        bail!(
            "upstream base SHA-256 mismatch after reverse-applying {} patches:\n  expected: {expected_base_sha256}\n  actual:   {actual_base_sha256}\n\
             (vendor/libkrun contains unpatched files/edits relative to vendor/patches)",
            patches.len()
        );
    }

    for patch in &patches {
        run_git_apply(&tree, patch, false)?;
    }

    let expected_entries = collect_tree_entries(libkrun_dir)?;
    let rebuilt_entries = collect_tree_entries(&tree)?;
    compare_trees(&expected_entries, &rebuilt_entries)?;

    Ok(())
}

fn collect_numbered_patches(patch_dir: &Path) -> anyhow::Result<Vec<PathBuf>> {
    let mut patches = Vec::new();
    for entry in fs::read_dir(patch_dir).with_context(|| format!("read {}", patch_dir.display()))? {
        let entry = entry?;
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if path.extension().is_some_and(|ext| ext == "patch")
            && name
                .as_bytes()
                .get(..4)
                .is_some_and(|p| p.iter().all(u8::is_ascii_digit))
        {
            patches.push(fs::canonicalize(&path).unwrap_or(path));
        }
    }
    patches.sort();
    Ok(patches)
}

fn scratch_git_cmd(tree: &Path) -> Command {
    let mut cmd = Command::new("git");
    cmd.env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_OBJECT_DIRECTORY")
        .env_remove("GIT_ALTERNATE_OBJECT_DIRECTORIES")
        .env_remove("GIT_COMMON_DIR")
        .current_dir(tree);
    cmd
}

fn run_git_apply(tree: &Path, patch: &Path, reverse: bool) -> anyhow::Result<()> {
    let mut cmd = scratch_git_cmd(tree);
    cmd.arg("apply");
    if reverse {
        cmd.arg("-R");
    }
    cmd.arg("--").arg(patch);
    let out = cmd
        .output()
        .with_context(|| format!("run git apply for {}", patch.display()))?;
    if !out.status.success() {
        let dir = if reverse { "reverse-apply" } else { "apply" };
        bail!(
            "failed to {dir} {}:\n{}",
            patch.file_name().unwrap_or_default().to_string_lossy(),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(())
}

fn copy_tree(src: &Path, dst: &Path) -> anyhow::Result<()> {
    fs::create_dir_all(dst).with_context(|| format!("create {}", dst.display()))?;
    for entry in fs::read_dir(src).with_context(|| format!("read {}", src.display()))? {
        let entry = entry?;
        let name = entry.file_name();
        if name == ".git" || name == "target" {
            continue;
        }
        let src_path = entry.path();
        let dst_path = dst.join(&name);
        let meta = fs::symlink_metadata(&src_path)
            .with_context(|| format!("stat {}", src_path.display()))?;
        let ft = meta.file_type();
        if ft.is_symlink() {
            let target = fs::read_link(&src_path)
                .with_context(|| format!("readlink {}", src_path.display()))?;
            std::os::unix::fs::symlink(&target, &dst_path)
                .with_context(|| format!("symlink {}", dst_path.display()))?;
        } else if ft.is_dir() {
            copy_tree(&src_path, &dst_path)?;
        } else if ft.is_file() {
            fs::copy(&src_path, &dst_path).with_context(|| {
                format!("copy {} -> {}", src_path.display(), dst_path.display())
            })?;
            let mode = meta.permissions().mode() & 0o777;
            fs::set_permissions(&dst_path, fs::Permissions::from_mode(mode))
                .with_context(|| format!("chmod {}", dst_path.display()))?;
        }
    }
    Ok(())
}

fn collect_tree_entries(root: &Path) -> anyhow::Result<BTreeMap<String, TreeEntry>> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<String, TreeEntry>) -> anyhow::Result<()> {
        for entry in fs::read_dir(dir).with_context(|| format!("read {}", dir.display()))? {
            let entry = entry?;
            let name = entry.file_name();
            if name == ".git" || name == "target" {
                continue;
            }
            let path = entry.path();
            let meta =
                fs::symlink_metadata(&path).with_context(|| format!("stat {}", path.display()))?;
            let ft = meta.file_type();
            if ft.is_dir() {
                walk(base, &path, out)?;
                continue;
            }
            let rel = path
                .strip_prefix(base)
                .with_context(|| format!("strip prefix on {}", path.display()))?
                .to_string_lossy()
                .replace('\\', "/");
            if ft.is_symlink() {
                let target =
                    fs::read_link(&path).with_context(|| format!("readlink {}", path.display()))?;
                out.insert(rel, TreeEntry::Symlink(target));
            } else if ft.is_file() {
                let data = fs::read(&path).with_context(|| format!("read {}", path.display()))?;
                let exec = (meta.permissions().mode() & 0o111) != 0;
                out.insert(rel, TreeEntry::File { data, exec });
            }
        }
        Ok(())
    }

    let mut out = BTreeMap::new();
    walk(root, root, &mut out)?;
    Ok(out)
}

fn hash_tree(root: &Path) -> anyhow::Result<String> {
    let entries = collect_tree_entries(root)?;
    let mut h = Sha256::new();
    for (rel, entry) in entries {
        match entry {
            TreeEntry::Symlink(target) => {
                h.update(b"L");
                h.update(rel.as_bytes());
                h.update(b"\0");
                let target_bytes = target.as_os_str().as_bytes();
                h.update(&(target_bytes.len() as u64).to_le_bytes());
                h.update(target_bytes);
                h.update(b"\0");
            }
            TreeEntry::File {
                data: bytes,
                exec: _,
            } => {
                h.update(b"F");
                h.update(rel.as_bytes());
                h.update(b"\0");
                h.update(&(bytes.len() as u64).to_le_bytes());
                h.update(&bytes);
                h.update(b"\0");
            }
        }
    }
    Ok(h.finish_hex())
}

fn compare_trees(
    expected: &BTreeMap<String, TreeEntry>,
    rebuilt: &BTreeMap<String, TreeEntry>,
) -> anyhow::Result<()> {
    let mut diffs = Vec::new();
    for (path, entry) in expected {
        match rebuilt.get(path) {
            None => diffs.push(format!("missing after forward-apply: {path}")),
            Some(other) if other != entry => match (entry, other) {
                (TreeEntry::File { data: a, exec: ea }, TreeEntry::File { data: b, exec: eb })
                    if a == b && ea != eb =>
                {
                    diffs.push(format!("mode mismatch after forward-apply: {path}"));
                }
                _ => diffs.push(format!("content mismatch after forward-apply: {path}")),
            },
            Some(_) => {}
        }
    }
    for path in rebuilt.keys() {
        if !expected.contains_key(path) {
            diffs.push(format!("unexpected extra file after forward-apply: {path}"));
        }
    }
    if !diffs.is_empty() {
        diffs.truncate(20);
        bail!(
            "vendor/libkrun differs from patched upstream:\n  {}",
            diffs.join("\n  ")
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn git(dir: &Path, args: &[&str]) -> String {
        let out = scratch_git_cmd(dir)
            .args(["-c", "user.name=t", "-c", "user.email=t@t"])
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    fn setup_fixture() -> (ScratchDir, PathBuf, PathBuf, String) {
        let scratch =
            ScratchDir::new(&crate::workspace_root().join("target"), "patches-unit").unwrap();
        let tree = scratch.path.join("src");
        let patches = scratch.path.join("patches");
        fs::create_dir_all(&tree).unwrap();
        fs::create_dir_all(&patches).unwrap();

        git(&tree, &["init", "-q"]);
        fs::write(tree.join("hello.txt"), b"upstream line\n").unwrap();
        git(&tree, &["add", "hello.txt"]);
        git(&tree, &["commit", "-q", "-m", "upstream"]);

        let base_sha = hash_tree(&tree).unwrap();

        fs::write(tree.join("hello.txt"), b"upstream line\npatched line\n").unwrap();
        fs::write(tree.join("extra.txt"), b"added by patch\n").unwrap();
        git(&tree, &["add", "-A"]);
        let diff = git(&tree, &["diff", "--cached"]);
        fs::write(patches.join("0001-add-line.patch"), diff).unwrap();
        git(&tree, &["commit", "-q", "-m", "patched"]);

        (scratch, tree, patches, base_sha)
    }

    #[test]
    fn check_patches_passes_when_tree_and_patches_match() {
        let (scratch, tree, patches, base_sha) = setup_fixture();
        check_patches_in(&tree, &patches, &base_sha, &scratch.path).unwrap();
    }

    #[test]
    fn check_patches_detects_unpatched_source_edit() {
        let (scratch, tree, patches, base_sha) = setup_fixture();
        fs::write(
            tree.join("hello.txt"),
            b"upstream line\npatched line\ndrifted line\n",
        )
        .unwrap();
        let err = check_patches_in(&tree, &patches, &base_sha, &scratch.path).unwrap_err();
        assert!(
            err.to_string().contains("reverse-apply") || err.to_string().contains("mismatch"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn check_patches_detects_untracked_extra_file() {
        let (scratch, tree, patches, base_sha) = setup_fixture();
        fs::write(tree.join("untracked.txt"), b"not in patch\n").unwrap();
        let err = check_patches_in(&tree, &patches, &base_sha, &scratch.path).unwrap_err();
        assert!(
            err.to_string().contains("base SHA-256 mismatch"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn check_patches_detects_stale_or_missing_patch() {
        let (scratch, tree, patches, base_sha) = setup_fixture();
        fs::remove_file(patches.join("0001-add-line.patch")).unwrap();
        let err = check_patches_in(&tree, &patches, &base_sha, &scratch.path).unwrap_err();
        assert!(err.to_string().contains("no numbered *.patch"), "{err}");
    }

    #[test]
    fn check_patches_detects_file_mode_drift() {
        let (scratch, tree, patches, base_sha) = setup_fixture();
        let target = tree.join("extra.txt");
        fs::set_permissions(&target, fs::Permissions::from_mode(0o755)).unwrap();
        let err = check_patches_in(&tree, &patches, &base_sha, &scratch.path).unwrap_err();
        assert!(
            err.to_string().contains("mode mismatch"),
            "unexpected error: {err}"
        );
    }
}
