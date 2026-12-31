mod app;
mod comments;
mod cpio;
mod gvproxy;
mod patches;
mod sparkle;

use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, bail};
use clap::{Parser, Subcommand};
use sha2::Digest;

const GUEST_TARGET: &str = "aarch64-unknown-linux-musl";

#[derive(Parser)]
#[command(name = "xtask", about = "katamaran build tasks")]
struct Cli {
    #[command(subcommand)]
    task: Task,
}

#[derive(Subcommand)]
enum Task {
    /// Build kat-init for the guest and pack guest/out/initramfs.cpio.
    Initramfs,
    /// Build the guest kernel (guest/kernel/build.sh) into guest/out/Image.
    Kernel,
    /// Build the system image (guest/rootfs/build.sh) into guest/out/rootfs.erofs.
    Rootfs,
    /// Build the data-disk template (guest/disk/build.sh) into guest/out/data.img.
    Disk,
    /// Build gvproxy (the userspace network stack) from its pinned release into target/release.
    Gvproxy,
    /// Verify vendor/patches apply cleanly against vendor/libkrun with zero drift.
    CheckPatches,
    /// Enforce the no-comments policy across first-party Rust and C files.
    CheckComments,
    /// Build the host binaries and sign katamaran-vm with the hypervisor entitlement.
    Host,
    /// Initramfs + host binaries.
    Build,
    /// rustfmt our crates only; `cargo fmt --all` would also reformat vendor/libkrun.
    Fmt,
    /// Build, then run the tests that boot real VMs.
    TestVm,
    /// Build, then run the VM with Docker in the foreground until Ctrl-C.
    Run {
        /// Arguments passed through to `katamaran run`.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Build target/Katamaran.app: the AppKit menu-bar app with every binary and the guest images, ad-hoc signed.
    App,
    /// Launch the built app headless against a test daemon and check it connects.
    AppSmoke,
    /// Extract verified Sparkle release tools into a new directory.
    SparkleTools { destination: PathBuf },
    /// Verify a signed update archive against the public key in SPARKLE_PUBKEY.
    VerifyUpdate { archive: PathBuf },
    /// Build target/dist/Katamaran-<version>.dmg (ad-hoc signed app + Applications link).
    Dmg,
    /// Build, then boot a throwaway VM and print boot timings.
    Boot {
        /// Arguments passed through to `katamaran debug-boot`.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
}

fn main() -> anyhow::Result<()> {
    let root = workspace_root();
    std::env::set_current_dir(&root)?;
    match Cli::parse().task {
        Task::Initramfs => initramfs(&root),
        Task::Kernel => run(Command::new("bash").arg("guest/kernel/build.sh")),
        Task::Rootfs => run(Command::new("bash").arg("guest/rootfs/build.sh")),
        Task::Disk => run(Command::new("bash").arg("guest/disk/build.sh")),
        Task::Run { args } => {
            initramfs(&root)?;
            host(&root)?;
            require_guest_images(&root)?;
            run(Command::new(root.join("target/release/katamaran"))
                .arg("run")
                .args(args))
        }
        Task::Gvproxy => gvproxy::build(&root),
        Task::CheckPatches => patches::check(&root),
        Task::CheckComments => comments::check(&root),
        Task::App => {
            require_current_kernel(&root)?;
            initramfs(&root)?;
            host(&root)?;
            require_guest_images(&root)?;
            app::build(&root).map(drop)
        }
        Task::SparkleTools { destination } => sparkle::tools(&root.join("target"), &destination),
        Task::VerifyUpdate { archive } => sparkle::verify_update(&archive),
        Task::AppSmoke => app::smoke(&root),
        Task::Dmg => {
            require_current_kernel(&root)?;
            initramfs(&root)?;
            host(&root)?;
            require_guest_images(&root)?;
            app::dmg(&root).map(drop)
        }
        Task::Host => host(&root),
        Task::Fmt => run(Command::new(cargo()).args([
            "fmt",
            "-p",
            "kat-proto",
            "-p",
            "kat-vmm",
            "-p",
            "kat-init",
            "-p",
            "kat-daemon",
            "-p",
            "kat-nfs",
            "-p",
            "kat-term",
            "-p",
            "kat-app",
            "-p",
            "xtask",
        ])),
        Task::Build => {
            initramfs(&root)?;
            host(&root)
        }
        Task::TestVm => {
            require_tool("kubectl", "running `cargo xtask test-vm`")?;
            require_tool("docker", "running `cargo xtask test-vm`")?;
            require_current_kernel(&root)?;
            initramfs(&root)?;
            host(&root)?;
            require_guest_images(&root)?;
            run(Command::new(cargo())
                .env("KATAMARAN_GUEST_DIR", root.join("guest/out"))
                .args([
                    "test",
                    "--locked",
                    "--release",
                    "--package",
                    "kat-daemon",
                    "--test",
                    "vm_boot",
                    "--test",
                    "docker",
                    "--test",
                    "network",
                    "--test",
                    "autofwd",
                    "--test",
                    "quickack",
                    "--test",
                    "nfs",
                    "--test",
                    "fsnotify",
                    "--test",
                    "fscore",
                    "--test",
                    "fscache",
                    "--test",
                    "netperf",
                    "--test",
                    "daemon",
                    "--test",
                    "lifecycle",
                    "--test",
                    "machines",
                    "--test",
                    "vm_exec",
                    "--test",
                    "amd64",
                    "--test",
                    "k8s_config",
                    "--",
                    "--ignored",
                    "--test-threads",
                    "1",
                ]))
        }
        Task::Boot { args } => {
            initramfs(&root)?;
            host(&root)?;
            require_kernel(&root)?;
            run(Command::new(root.join("target/release/katamaran"))
                .arg("debug-boot")
                .args(args))
        }
    }
}

fn initramfs(root: &Path) -> anyhow::Result<()> {
    run(Command::new(cargo()).args([
        "build",
        "--locked",
        "--package",
        "kat-init",
        "--profile",
        "init",
        "--target",
        GUEST_TARGET,
    ]))?;
    let init = root.join("target").join(GUEST_TARGET).join("init/kat-init");
    let init_bytes = std::fs::read(&init).with_context(|| format!("read {}", init.display()))?;

    let mut archive = cpio::Writer::new();
    for dir in ["dev", "proc", "sys", "run", "tmp", "etc", "mnt"] {
        archive.dir(dir, 0o755);
    }
    archive.char_device("dev/console", 0o600, 5, 1);
    archive.file("init", 0o755, &init_bytes);
    let out = root.join("guest/out/initramfs.cpio");
    std::fs::create_dir_all(out.parent().unwrap())?;
    std::fs::write(&out, archive.finish())?;
    println!(
        "wrote {} ({} KiB, kat-init {} KiB)",
        out.display(),
        std::fs::metadata(&out)?.len() / 1024,
        init_bytes.len() / 1024
    );
    Ok(())
}

fn require_kernel(root: &Path) -> anyhow::Result<()> {
    if !root.join("guest/out/Image").is_file() {
        bail!("guest/out/Image is missing; run `cargo xtask kernel` first");
    }
    Ok(())
}

fn require_current_kernel(root: &Path) -> anyhow::Result<()> {
    require_kernel(root)?;
    let out = Command::new("bash")
        .arg(root.join("guest/kernel/build.sh"))
        .arg("stamp")
        .output()
        .context("run guest/kernel/build.sh stamp")?;
    if !out.status.success() {
        bail!(
            "guest/kernel/build.sh stamp failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let want_input = String::from_utf8_lossy(&out.stdout);
    verify_kernel_artifacts(
        &root.join("guest/out/Image"),
        &root.join("guest/out/Image.stamp"),
        &want_input,
    )
}

fn verify_kernel_artifacts(
    image_path: &Path,
    stamp_path: &Path,
    want_input: &str,
) -> anyhow::Result<()> {
    let image_sha = sha256_file(image_path)?;
    let have = std::fs::read_to_string(stamp_path).ok();
    check_kernel_stamp(have.as_deref(), want_input, &image_sha)
}

fn is_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn check_kernel_stamp(
    have: Option<&str>,
    want_input: &str,
    actual_image_sha: &str,
) -> anyhow::Result<()> {
    let want_input = want_input.trim();
    if !is_sha256_hex(want_input) {
        bail!("guest/kernel/build.sh stamp printed an invalid digest: {want_input:?}");
    }
    let actual_image_sha = actual_image_sha.trim();
    if !is_sha256_hex(actual_image_sha) {
        bail!("computed invalid SHA-256 digest for guest/out/Image: {actual_image_sha:?}");
    }
    let Some(have) = have else {
        bail!(
            "guest/out/Image has no build stamp (built before guest/out/Image.stamp existed, or by hand); run `cargo xtask kernel` first"
        );
    };
    let mut recorded_input: Option<&str> = None;
    let mut recorded_image: Option<&str> = None;
    for raw in have.lines() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        let Some((key, val)) = line.split_once('=') else {
            bail!(
                "guest/out/Image.stamp uses an older or invalid format; run `cargo xtask kernel` first"
            );
        };
        let val = val.trim();
        if !is_sha256_hex(val) {
            bail!(
                "guest/out/Image.stamp has an invalid {key} digest; run `cargo xtask kernel` first"
            );
        }
        match key {
            "input" if recorded_input.is_none() => recorded_input = Some(val),
            "image" if recorded_image.is_none() => recorded_image = Some(val),
            _ => bail!(
                "guest/out/Image.stamp uses an older or invalid format; run `cargo xtask kernel` first"
            ),
        }
    }
    let (Some(recorded_input), Some(recorded_image)) = (recorded_input, recorded_image) else {
        bail!(
            "guest/out/Image.stamp uses an older or incomplete format (missing input or image digest); run `cargo xtask kernel` first"
        );
    };
    if recorded_input != want_input {
        bail!(
            "guest/out/Image was built from older kernel patches or config; run `cargo xtask kernel` first"
        );
    }
    if recorded_image != actual_image_sha {
        bail!(
            "guest/out/Image does not match guest/out/Image.stamp (Image was replaced without rebuilding); run `cargo xtask kernel` first"
        );
    }
    Ok(())
}

fn sha256_file(path: &Path) -> anyhow::Result<String> {
    use std::io::Read;

    let mut file = std::fs::File::open(path)
        .with_context(|| format!("open {} for hashing", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file
            .read(&mut buf)
            .with_context(|| format!("read {} for hashing", path.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finish_hex())
}

pub(crate) struct Sha256(sha2::Sha256);

impl Sha256 {
    pub(crate) fn new() -> Self {
        Self(sha2::Sha256::new())
    }

    pub(crate) fn update(&mut self, data: &[u8]) {
        self.0.update(data);
    }

    pub(crate) fn finish_hex(self) -> String {
        use std::fmt::Write;
        let mut out = String::with_capacity(64);
        for byte in self.0.finalize() {
            let _ = write!(out, "{byte:02x}");
        }
        out
    }
}

fn require_guest_images(root: &Path) -> anyhow::Result<()> {
    require_kernel(root)?;
    for (file, task) in [("rootfs.erofs", "rootfs"), ("data.img", "disk")] {
        if !root.join("guest/out").join(file).is_file() {
            bail!("guest/out/{file} is missing; run `cargo xtask {task}` first");
        }
    }
    Ok(())
}

fn require_tool(bin: &str, why: &str) -> anyhow::Result<()> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    require_tool_in(bin, why, &path)
}

fn require_tool_in(bin: &str, why: &str, path: &std::ffi::OsStr) -> anyhow::Result<()> {
    let found = std::env::split_paths(path).any(|dir| is_executable_file(&dir.join(bin)));
    if !found {
        bail!("no {bin} executable by the current user on PATH; install {bin} before {why}");
    }
    Ok(())
}

fn is_executable_file(path: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;

    if !std::fs::metadata(path).is_ok_and(|m| m.is_file()) {
        return false;
    }
    let Ok(c_path) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: c_path is a valid NUL-terminated string that outlives the call.
    unsafe {
        libc::faccessat(
            libc::AT_FDCWD,
            c_path.as_ptr(),
            libc::X_OK,
            libc::AT_EACCESS,
        ) == 0
    }
}

fn host(root: &Path) -> anyhow::Result<()> {
    gvproxy::build(root)?;
    run(Command::new(cargo()).args([
        "build",
        "--locked",
        "--release",
        "--package",
        "kat-vmm",
        "--package",
        "kat-daemon",
    ]))?;
    let vm = root.join("target/release/katamaran-vm");
    run(Command::new("codesign")
        .args(["--force", "--sign", "-", "--entitlements"])
        .arg(root.join("crates/kat-vmm/katamaran-vm.entitlements"))
        .arg(&vm))
}

fn run(cmd: &mut Command) -> anyhow::Result<()> {
    let status = cmd.status().with_context(|| format!("run {cmd:?}"))?;
    if !status.success() {
        bail!("{cmd:?} failed with {status}");
    }
    Ok(())
}

fn cargo() -> String {
    std::env::var("CARGO").unwrap_or_else(|_| "cargo".into())
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_path_buf()
}

#[cfg(test)]
mod tests {
    use super::{
        Sha256, check_kernel_stamp, require_tool_in, sha256_file, verify_kernel_artifacts,
    };
    use std::ffi::OsStr;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn require_tool_reports_missing_binary() {
        let err = require_tool_in(
            "katamaran-nonexistent-tool-xyz",
            "running `cargo xtask test-vm`",
            OsStr::new("/usr/bin:/bin"),
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("katamaran-nonexistent-tool-xyz"), "{msg}");
        assert!(msg.contains("PATH"), "{msg}");
    }

    #[test]
    fn require_tool_finds_existing_executable() {
        require_tool_in("sh", "testing", OsStr::new("/bin:/usr/bin")).unwrap();
    }

    #[test]
    fn require_tool_rejects_file_the_user_cannot_execute() {
        let dir = std::env::temp_dir().join(format!("xtask-tool-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let tool = dir.join("kat-fake-tool");
        std::fs::write(&tool, "#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&tool, std::fs::Permissions::from_mode(0o644)).unwrap();
        let denied = require_tool_in("kat-fake-tool", "testing", dir.as_os_str());
        std::fs::set_permissions(&tool, std::fs::Permissions::from_mode(0o755)).unwrap();
        let allowed = require_tool_in("kat-fake-tool", "testing", dir.as_os_str());
        let _ = std::fs::remove_dir_all(&dir);
        // EXTERNAL: Root on Linux (CAP_DAC_OVERRIDE) can bypass non-executable modes
        // depending on kernel/filesystem checks, so only assert denial as non-root.
        if unsafe { libc::geteuid() } != 0 {
            assert!(denied.is_err());
        }
        allowed.unwrap();
    }

    #[test]
    fn sha256_matches_nist_vectors() {
        let mut h = Sha256::new();
        assert_eq!(
            h.finish_hex(),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        h = Sha256::new();
        h.update(b"abc");
        assert_eq!(
            h.finish_hex(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn kernel_stamp_must_match_input_and_image() {
        let input = "a".repeat(64);
        let other_input = "b".repeat(64);
        let image = "c".repeat(64);
        let other_image = "d".repeat(64);
        let valid = format!("input={input}\nimage={image}\n");

        check_kernel_stamp(Some(&valid), &format!("{input}\n"), &image).unwrap();

        let legacy = check_kernel_stamp(Some(&format!("{input}\n")), &input, &image).unwrap_err();
        assert!(
            legacy.to_string().contains("cargo xtask kernel"),
            "{legacy}"
        );

        let stale_input = check_kernel_stamp(Some(&valid), &other_input, &image).unwrap_err();
        assert!(
            stale_input.to_string().contains("cargo xtask kernel"),
            "{stale_input}"
        );

        let stale_image = check_kernel_stamp(Some(&valid), &input, &other_image).unwrap_err();
        assert!(
            stale_image.to_string().contains("cargo xtask kernel"),
            "{stale_image}"
        );

        let missing = check_kernel_stamp(None, &input, &image).unwrap_err();
        assert!(
            missing.to_string().contains("cargo xtask kernel"),
            "{missing}"
        );

        assert!(check_kernel_stamp(Some(&valid), "", &image).is_err());
    }

    #[test]
    fn kernel_stamp_rejects_replaced_image_with_unchanged_stamp() {
        let dir = std::env::temp_dir().join(format!("xtask-kstamp-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let image = dir.join("Image");
        let stamp = dir.join("Image.stamp");
        let input = "0123456789abcdef".repeat(4);

        std::fs::write(&image, b"original kernel image bytes").unwrap();
        let orig_sha = sha256_file(&image).unwrap();
        std::fs::write(&stamp, format!("input={input}\nimage={orig_sha}\n")).unwrap();
        verify_kernel_artifacts(&image, &stamp, &input).unwrap();

        std::fs::write(&image, b"replaced release kernel bytes").unwrap();
        let err = verify_kernel_artifacts(&image, &stamp, &input).unwrap_err();
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            err.to_string().contains("cargo xtask kernel"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn kernel_build_sh_stamp_outputs_valid_sha256() {
        let root = super::workspace_root();
        let out = std::process::Command::new("bash")
            .arg(root.join("guest/kernel/build.sh"))
            .arg("stamp")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "guest/kernel/build.sh stamp failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let digest = String::from_utf8(out.stdout).unwrap();
        assert!(
            super::is_sha256_hex(digest.trim()),
            "expected 64 lowercase hex chars, got {digest:?}"
        );
    }

    #[test]
    fn require_current_kernel_accepts_matching_stamp_and_rejects_stale_or_missing() {
        let repo_root = super::workspace_root();
        let dir = std::env::temp_dir().join(format!("xtask-req-kernel-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let kdir = dir.join("guest/kernel");
        let pdir = kdir.join("patches");
        let outdir = dir.join("guest/out");
        std::fs::create_dir_all(&pdir).unwrap();
        std::fs::create_dir_all(&outdir).unwrap();
        std::fs::copy(
            repo_root.join("guest/kernel/build.sh"),
            kdir.join("build.sh"),
        )
        .unwrap();
        std::fs::copy(
            repo_root.join("guest/kernel/katamaran.config"),
            kdir.join("katamaran.config"),
        )
        .unwrap();
        for entry in std::fs::read_dir(repo_root.join("guest/kernel/patches")).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.extension().is_some_and(|e| e == "patch") {
                std::fs::copy(&path, pdir.join(path.file_name().unwrap())).unwrap();
            }
        }

        let stamp_out = std::process::Command::new("bash")
            .arg(kdir.join("build.sh"))
            .arg("stamp")
            .output()
            .unwrap();
        assert!(stamp_out.status.success());
        let input_sha = String::from_utf8(stamp_out.stdout)
            .unwrap()
            .trim()
            .to_string();

        let image_path = outdir.join("Image");
        let stamp_path = outdir.join("Image.stamp");
        std::fs::write(&image_path, b"dummy kernel image").unwrap();
        let image_sha = sha256_file(&image_path).unwrap();

        assert!(super::require_current_kernel(&dir).is_err());

        std::fs::write(
            &stamp_path,
            format!("input={input_sha}\nimage={image_sha}\n"),
        )
        .unwrap();
        super::require_current_kernel(&dir).unwrap();

        std::fs::write(kdir.join("katamaran.config"), "# changed\n").unwrap();
        let err = super::require_current_kernel(&dir).unwrap_err();
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            err.to_string().contains("cargo xtask kernel"),
            "unexpected error: {err}"
        );
    }
}
