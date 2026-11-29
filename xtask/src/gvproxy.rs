//! gvproxy from containers/gvisor-tap-vsock (Apache-2.0): the userspace
//! network stack behind the guest's virtio-net device. Built with the local Go
//! toolchain from the pinned release plus our patches in
//! vendor/patches/gvproxy, twice: the `gvproxy` binary, and `libgvproxy.dylib`
//! (`-buildmode=c-shared`) that the VM process loads to run it in-process.
//! Both need cgo: the DNS server asks the system resolver through dns_sd.
//! `go mod download` checks the module against the Go checksum database, so
//! the patches apply to the tagged source. Module and build caches live under
//! target/go, so nothing outside the checkout is written.

use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, bail};

const MODULE: &str = "github.com/containers/gvisor-tap-vsock";
/// Tag v0.9.0 is commit 6dbb5d4fa0033356c72a201346f8350594229868 (2026-10-07).
const VERSION: &str = "v0.9.0";
const ZIP_SHA256: &str = "254f94916a2d035a0b9f68e82bd35675cb6a103f67f1803a84c259634ed85493";
const ZIPHASH: &str = "h1:wu/FkG0i0ThG1FiloQOx45W99EnZBGn0YXwZ1OD/Kw4=";
const GO_SUM_SHA256: &str = "bd5edfd1c1f688f790f4507fd079d223f074b0babfceb81e2bfe7bac65187a03";

pub fn build(root: &Path) -> anyhow::Result<()> {
    let bin_dir = root.join("target/release");
    let bin = bin_dir.join("gvproxy");
    let lib = bin_dir.join("libgvproxy.dylib");
    let stamp = bin_dir.join("gvproxy.version");
    let patches = patches(&root.join("vendor/patches/gvproxy"))?;
    let version = format!("{VERSION}-katamaran.{:016x}", fingerprint(&patches)?);
    if bin.is_file()
        && lib.is_file()
        && std::fs::read_to_string(&stamp).is_ok_and(|s| s.trim() == version)
    {
        return Ok(());
    }
    std::fs::create_dir_all(&bin_dir)?;
    let go = root.join("target/go");
    let pristine = go.join("mod").join(format!("{MODULE}@{VERSION}"));
    let go_env = |cmd: &mut Command| {
        cmd.env("GOMODCACHE", go.join("mod"))
            .env("GOCACHE", go.join("cache"))
            .env("GOFLAGS", "-modcacherw")
            .env("GOTOOLCHAIN", "local")
            .env("CGO_ENABLED", "1")
            .env("GOSUMDB", "sum.golang.org")
            .env("GONOSUMDB", "")
            .env("GONOPROXY", "")
            .env("GOPRIVATE", "");
    };

    prepare_verified_module(&go, &pristine, || {
        let mut download = Command::new("go");
        download
            .args(["mod", "download"])
            .arg(format!("{MODULE}@{VERSION}"));
        go_env(&mut download);
        super::run(&mut download).context("download gvproxy (needs the Go toolchain)")
    })?;

    // A fresh copy of the pristine module, patched.
    let src = root.join("target/gvproxy-src");
    if src.exists() {
        std::fs::remove_dir_all(&src)?;
    }
    super::run(Command::new("cp").arg("-R").arg(&pristine).arg(&src))?;
    super::run(Command::new("chmod").args(["-R", "u+w"]).arg(&src))?;
    // Inside this checkout, `git apply` would find our repository and
    // silently skip every path outside target/gvproxy-src; stop discovery
    // above it so the patches apply to the copy. Reverse-checking each patch
    // right after it applied proves its changes are there.
    let git = |args: &[&str], p: &Path| {
        let mut cmd = Command::new("git");
        cmd.args(args)
            .arg(p)
            .current_dir(&src)
            .env("GIT_CEILING_DIRECTORIES", root.join("target"));
        cmd
    };
    for p in &patches {
        super::run(&mut git(&["apply"], p)).with_context(|| format!("apply {}", p.display()))?;
        super::run(&mut git(&["apply", "--reverse", "--check"], p))
            .with_context(|| format!("{} did not apply", p.display()))?;
    }

    let ldflags = format!("-ldflags=-s -w -X {MODULE}/pkg/types.gitVersion={version}");
    let mut build = Command::new("go");
    build
        .args(["build", "-trimpath", "-o"])
        .arg(&bin)
        .arg(&ldflags)
        .arg("./cmd/gvproxy")
        .current_dir(&src);
    go_env(&mut build);
    super::run(&mut build).context("build gvproxy (needs cgo, so Xcode's command line tools)")?;

    let mut build = Command::new("go");
    build
        .args(["build", "-buildmode=c-shared", "-trimpath", "-o"])
        .arg(&lib)
        .arg(&ldflags)
        .arg("./cmd/gvproxy")
        .current_dir(&src);
    go_env(&mut build);
    super::run(&mut build).context("build libgvproxy.dylib")?;
    // The C header cgo writes next to it; nothing includes it.
    let _ = std::fs::remove_file(lib.with_extension("h"));

    let out = Command::new(&bin).arg("-version").output()?;
    if !out.status.success() {
        bail!(
            "{} -version failed ({}): {}",
            bin.display(),
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let reported = String::from_utf8_lossy(&out.stdout);
    if !reported.contains(&version) {
        bail!(
            "{} reports version {reported:?}, want {version}",
            bin.display()
        );
    }
    let stamp_tmp = bin_dir.join(format!("gvproxy.version.tmp.{}", std::process::id()));
    std::fs::write(&stamp_tmp, format!("{version}\n"))?;
    std::fs::rename(&stamp_tmp, &stamp)?;
    println!(
        "built {} and {} ({})",
        bin.display(),
        lib.display(),
        reported.trim()
    );
    Ok(())
}

fn make_writable_recursive(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let Ok(meta) = std::fs::symlink_metadata(path) else {
            return;
        };
        let ft = meta.file_type();
        if ft.is_symlink() {
            return;
        }
        let mut perms = meta.permissions();
        let mode = perms.mode();
        let needed = if ft.is_dir() { 0o700 } else { 0o200 };
        if mode & needed != needed {
            perms.set_mode(mode | needed);
            let _ = std::fs::set_permissions(path, perms);
        }
        if ft.is_dir()
            && let Ok(entries) = std::fs::read_dir(path)
        {
            for entry in entries.flatten() {
                make_writable_recursive(&entry.path());
            }
        }
    }
}

fn remove_dir_writable(path: &Path) -> anyhow::Result<()> {
    if path.exists() {
        make_writable_recursive(path);
        std::fs::remove_dir_all(path)
            .with_context(|| format!("remove stale {}", path.display()))?;
    }
    Ok(())
}

fn clean_module_cache(go_dir: &Path, pristine: &Path) -> anyhow::Result<()> {
    remove_dir_writable(pristine)?;
    let dl_dir = go_dir.join("mod/cache/download").join(MODULE).join("@v");
    for ext in ["zip", "ziphash", "info", "mod"] {
        let p = dl_dir.join(format!("{VERSION}.{ext}"));
        if p.exists() {
            make_writable_recursive(&p);
            let _ = std::fs::remove_file(&p);
        }
    }
    Ok(())
}

fn prepare_verified_module<F>(go_dir: &Path, pristine: &Path, download: F) -> anyhow::Result<()>
where
    F: FnMut() -> anyhow::Result<()>,
{
    prepare_verified_module_against(
        go_dir,
        pristine,
        ZIP_SHA256,
        ZIPHASH,
        GO_SUM_SHA256,
        download,
    )
}

fn prepare_verified_module_against<F>(
    go_dir: &Path,
    pristine: &Path,
    expected_zip_sha256: &str,
    expected_ziphash: &str,
    expected_go_sum_sha256: &str,
    mut download: F,
) -> anyhow::Result<()>
where
    F: FnMut() -> anyhow::Result<()>,
{
    let zip_cached = go_dir
        .join("mod/cache/download")
        .join(MODULE)
        .join("@v")
        .join(format!("{VERSION}.zip"));
    if (pristine.exists() || zip_cached.exists())
        && verify_module_against(
            go_dir,
            pristine,
            expected_zip_sha256,
            expected_ziphash,
            expected_go_sum_sha256,
        )
        .is_err()
    {
        clean_module_cache(go_dir, pristine)?;
    }
    // Always discard any pre-existing extracted directory so `download`
    // re-extracts the source tree directly from the verified `.zip`.
    remove_dir_writable(pristine)?;
    download()?;
    if let Err(err) = verify_module_against(
        go_dir,
        pristine,
        expected_zip_sha256,
        expected_ziphash,
        expected_go_sum_sha256,
    ) {
        let _ = clean_module_cache(go_dir, pristine);
        return Err(err);
    }
    Ok(())
}

#[cfg(test)]
fn verify_downloaded_module(go_dir: &Path, pristine: &Path) -> anyhow::Result<()> {
    verify_module_against(go_dir, pristine, ZIP_SHA256, ZIPHASH, GO_SUM_SHA256)
}

fn verify_module_against(
    go_dir: &Path,
    pristine: &Path,
    expected_zip_sha256: &str,
    expected_ziphash: &str,
    expected_go_sum_sha256: &str,
) -> anyhow::Result<()> {
    if !pristine.join("go.mod").is_file() {
        bail!("missing extracted go.mod in {}", pristine.display());
    }
    let dl_dir = go_dir.join("mod/cache/download").join(MODULE).join("@v");
    let zip_path = dl_dir.join(format!("{VERSION}.zip"));
    let zip_sha = crate::sha256_file(&zip_path)?;
    if zip_sha != expected_zip_sha256 {
        bail!(
            "{} SHA-256 mismatch: got {zip_sha}, expected {expected_zip_sha256}",
            zip_path.display()
        );
    }
    let ziphash_path = dl_dir.join(format!("{VERSION}.ziphash"));
    let ziphash = std::fs::read_to_string(&ziphash_path)
        .with_context(|| format!("read {}", ziphash_path.display()))?;
    if ziphash.trim() != expected_ziphash {
        bail!(
            "{} mismatch: got {:?}, expected {:?}",
            ziphash_path.display(),
            ziphash.trim(),
            expected_ziphash
        );
    }
    let go_sum_path = pristine.join("go.sum");
    let go_sum_sha = crate::sha256_file(&go_sum_path)?;
    if go_sum_sha != expected_go_sum_sha256 {
        bail!(
            "{} SHA-256 mismatch: got {go_sum_sha}, expected {expected_go_sum_sha256}",
            go_sum_path.display()
        );
    }
    Ok(())
}

/// The patch files in `dir`, in the order they apply.
fn patches(dir: &Path) -> anyhow::Result<Vec<PathBuf>> {
    let mut out: Vec<PathBuf> = std::fs::read_dir(dir)
        .with_context(|| format!("read {}", dir.display()))?
        .map(|e| e.map(|e| e.path()))
        .collect::<Result<_, _>>()?;
    out.retain(|p| p.extension().is_some_and(|e| e == "patch"));
    out.sort();
    Ok(out)
}

/// FNV-1a over the patches' names and contents, so a changed series
/// rebuilds gvproxy.
fn fingerprint(patches: &[PathBuf]) -> anyhow::Result<u64> {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for p in patches {
        let name = p.file_name().unwrap_or_default().as_encoded_bytes();
        for b in name.iter().chain(&std::fs::read(p)?) {
            h = (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3);
        }
    }
    Ok(h)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn patches_are_sorted_and_fingerprinted() {
        let dir = std::env::temp_dir().join(format!("xtask-gvp-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        for (name, body) in [
            ("0002-b.patch", "b"),
            ("0001-a.patch", "a"),
            ("notes.txt", "x"),
        ] {
            std::fs::write(dir.join(name), body).unwrap();
        }
        let found = patches(&dir).unwrap();
        let names: Vec<_> = found.iter().map(|p| p.file_name().unwrap()).collect();
        assert_eq!(names, ["0001-a.patch", "0002-b.patch"]);

        let before = fingerprint(&found).unwrap();
        assert_eq!(before, fingerprint(&found).unwrap());
        std::fs::write(dir.join("0002-b.patch"), "b2").unwrap();
        assert_ne!(before, fingerprint(&found).unwrap());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_repository_patches_exist() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../vendor/patches/gvproxy");
        assert!(!patches(&dir).unwrap().is_empty());
    }

    #[test]
    fn pinned_constants_are_well_formed() {
        assert!(crate::is_sha256_hex(ZIP_SHA256));
        assert!(crate::is_sha256_hex(GO_SUM_SHA256));
        assert!(ZIPHASH.starts_with("h1:"));
    }

    fn setup_fake_module_cache(tag: &str) -> (PathBuf, PathBuf, PathBuf) {
        let go_dir =
            std::env::temp_dir().join(format!("xtask-gvp-mod-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&go_dir);
        let dl_dir = go_dir.join("mod/cache/download").join(MODULE).join("@v");
        let pristine = go_dir.join("mod").join(format!("{MODULE}@{VERSION}"));
        std::fs::create_dir_all(&dl_dir).unwrap();
        std::fs::create_dir_all(&pristine).unwrap();

        std::fs::write(pristine.join("go.mod"), "module example\n").unwrap();
        std::fs::write(pristine.join("go.sum"), b"fake go.sum").unwrap();
        std::fs::write(dl_dir.join(format!("{VERSION}.zip")), b"fake zip").unwrap();
        std::fs::write(dl_dir.join(format!("{VERSION}.ziphash")), ZIPHASH).unwrap();
        (go_dir, dl_dir, pristine)
    }

    #[test]
    fn verify_module_accepts_matching_artifacts_and_rejects_mismatches() {
        let (go_dir, dl_dir, pristine) = setup_fake_module_cache("check");
        let zip_sha = crate::sha256_file(&dl_dir.join(format!("{VERSION}.zip"))).unwrap();
        let go_sum_sha = crate::sha256_file(&pristine.join("go.sum")).unwrap();

        verify_module_against(&go_dir, &pristine, &zip_sha, ZIPHASH, &go_sum_sha).unwrap();

        // Corrupt zip
        std::fs::write(dl_dir.join(format!("{VERSION}.zip")), b"tampered zip").unwrap();
        let err =
            verify_module_against(&go_dir, &pristine, &zip_sha, ZIPHASH, &go_sum_sha).unwrap_err();
        assert!(err.to_string().contains("SHA-256 mismatch"), "{err}");

        // Restore zip, corrupt ziphash
        std::fs::write(dl_dir.join(format!("{VERSION}.zip")), b"fake zip").unwrap();
        std::fs::write(dl_dir.join(format!("{VERSION}.ziphash")), "h1:bad").unwrap();
        let err =
            verify_module_against(&go_dir, &pristine, &zip_sha, ZIPHASH, &go_sum_sha).unwrap_err();
        assert!(err.to_string().contains("ziphash"), "{err}");

        // Restore ziphash, corrupt go.sum
        std::fs::write(dl_dir.join(format!("{VERSION}.ziphash")), ZIPHASH).unwrap();
        std::fs::write(pristine.join("go.sum"), b"tampered go.sum").unwrap();
        let err =
            verify_module_against(&go_dir, &pristine, &zip_sha, ZIPHASH, &go_sum_sha).unwrap_err();
        assert!(err.to_string().contains("go.sum"), "{err}");

        // Verify real verify_downloaded_module rejects mismatched fake artifacts too
        assert!(verify_downloaded_module(&go_dir, &pristine).is_err());

        // Missing go.mod is rejected
        std::fs::remove_file(pristine.join("go.mod")).unwrap();
        let err =
            verify_module_against(&go_dir, &pristine, &zip_sha, ZIPHASH, &go_sum_sha).unwrap_err();
        assert!(err.to_string().contains("go.mod"), "{err}");

        let _ = std::fs::remove_dir_all(&go_dir);
    }

    #[cfg(unix)]
    #[test]
    fn clean_module_cache_removes_read_only_pristine_entries() {
        use std::os::unix::fs::PermissionsExt;

        let (go_dir, dl_dir, pristine) = setup_fake_module_cache("readonly");
        let sub = pristine.join("pkg");
        std::fs::create_dir_all(&sub).unwrap();
        let ro_file = sub.join("file.go");
        std::fs::write(&ro_file, b"package pkg\n").unwrap();

        let zip_path = dl_dir.join(format!("{VERSION}.zip"));
        std::fs::set_permissions(&ro_file, std::fs::Permissions::from_mode(0o444)).unwrap();
        std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o555)).unwrap();
        std::fs::set_permissions(&pristine, std::fs::Permissions::from_mode(0o555)).unwrap();
        std::fs::set_permissions(&zip_path, std::fs::Permissions::from_mode(0o444)).unwrap();

        clean_module_cache(&go_dir, &pristine).unwrap();
        assert!(!pristine.exists());
        assert!(!zip_path.exists());

        let _ = std::fs::remove_dir_all(&go_dir);
    }

    #[test]
    fn prepare_verified_module_discards_tampered_pristine_before_extraction() {
        let (go_dir, dl_dir, pristine) = setup_fake_module_cache("tampered-pristine");
        let zip_sha = crate::sha256_file(&dl_dir.join(format!("{VERSION}.zip"))).unwrap();
        let go_sum_sha = crate::sha256_file(&pristine.join("go.sum")).unwrap();

        let sub = pristine.join("pkg");
        std::fs::create_dir_all(&sub).unwrap();
        let evil = sub.join("evil.go");
        std::fs::write(&evil, b"package pkg\n// tampered\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&evil, std::fs::Permissions::from_mode(0o444)).unwrap();
            std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o555)).unwrap();
            std::fs::set_permissions(&pristine, std::fs::Permissions::from_mode(0o555)).unwrap();
        }

        let mut downloaded = false;
        prepare_verified_module_against(&go_dir, &pristine, &zip_sha, ZIPHASH, &go_sum_sha, || {
            downloaded = true;
            assert!(
                !pristine.exists(),
                "pre-existing pristine tree must be deleted before download/extraction"
            );
            let pkg = pristine.join("pkg");
            std::fs::create_dir_all(&pkg).unwrap();
            std::fs::write(pristine.join("go.mod"), "module example\n").unwrap();
            std::fs::write(pristine.join("go.sum"), b"fake go.sum").unwrap();
            std::fs::write(pkg.join("clean.go"), b"package pkg\n").unwrap();
            Ok(())
        })
        .unwrap();

        assert!(downloaded);
        assert!(!pristine.join("pkg/evil.go").exists());
        assert!(pristine.join("pkg/clean.go").is_file());

        let _ = remove_dir_writable(&go_dir);
    }

    #[test]
    fn prepare_verified_module_cleans_cache_when_post_download_verification_fails() {
        let (go_dir, dl_dir, pristine) = setup_fake_module_cache("post-verify-fail");
        let zip_sha = crate::sha256_file(&dl_dir.join(format!("{VERSION}.zip"))).unwrap();
        let go_sum_sha = crate::sha256_file(&pristine.join("go.sum")).unwrap();
        let zip_path = dl_dir.join(format!("{VERSION}.zip"));

        let err = prepare_verified_module_against(
            &go_dir,
            &pristine,
            &zip_sha,
            ZIPHASH,
            &go_sum_sha,
            || {
                assert!(!pristine.exists());
                std::fs::create_dir_all(&pristine).unwrap();
                std::fs::write(pristine.join("go.mod"), "module example\n").unwrap();
                std::fs::write(pristine.join("go.sum"), b"tampered go.sum").unwrap();
                Ok(())
            },
        )
        .unwrap_err();

        assert!(err.to_string().contains("go.sum"), "{err}");
        assert!(!pristine.exists());
        assert!(!zip_path.exists());

        let _ = remove_dir_writable(&go_dir);
    }
}
