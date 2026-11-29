use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::Ordering;
use std::sync::mpsc::RecvTimeoutError;
use std::thread;
use std::time::Duration;

use crate::containerd_grpc;
use crate::linux::reaper::{
    BoundedOutput, DEFAULT_POST_EXIT_DRAIN, Reaper, RunBoundedOpts, drain_pipe_capped,
};
use crate::linux::service::CONTAINERD_SOCKET;
use crate::linux::sys::pipe;
use crate::oci_rewrite;

use super::super::{IMAGE_LS_STDOUT_LIMIT, PATH, PROGRESS_HEARTBEAT_INTERVAL, SHUTTING_DOWN};

pub(super) const IMAGE_LIST_LIMIT: usize = 16 << 20;

/// Stream-inspect `(os, architecture, variant, os.features)` of `digest` in
/// `ns` directly from `ctr content get`'s stdout pipe using O(1) memory so
/// platformless native configs larger than `MAX_TOTAL_METADATA_BYTES` never
/// block native sync or spike guest PID 1 memory.
pub(super) fn inspect_ctr_config_platform(
    reaper: &Reaper,
    ns: &str,
    digest: &str,
) -> Result<Option<oci_rewrite::ConfigPlatform>, String> {
    let mut cmd = Command::new("/usr/bin/ctr");
    cmd.args(["-a", CONTAINERD_SOCKET, "-n", ns, "content", "get", digest]);
    let (out_r, out_w) = pipe().map_err(|e| format!("ctr content get {digest} pipe: {e}"))?;
    let (err_r, err_w) = pipe().map_err(|e| format!("ctr content get {digest} pipe: {e}"))?;
    let (err_wake_r, err_wake_w) =
        pipe().map_err(|e| format!("ctr content get {digest} wake pipe: {e}"))?;
    cmd.env("PATH", PATH)
        .stdin(Stdio::null())
        .stdout(Stdio::from(out_w))
        .stderr(Stdio::from(err_w));
    let (target, exited) = reaper
        .spawn_pidfd(&mut cmd)
        .map_err(|e| format!("spawn ctr content get {digest}: {e}"))?;
    cmd.stdout(Stdio::null()).stderr(Stdio::null());

    let out_t = match thread::Builder::new()
        .name("k8s-cfg-scan".into())
        .spawn(move || oci_rewrite::parse_config_platform_reader(File::from(out_r)))
    {
        Ok(h) => h,
        Err(e) => {
            reaper.signal_target(&target, libc::SIGKILL);
            let _ = exited.recv_timeout(Duration::from_secs(2));
            drop(err_wake_w);
            return Err(format!("spawn config stream reader: {e}"));
        }
    };
    let err_t = match thread::Builder::new()
        .name("k8s-cfg-err".into())
        .spawn(move || {
            let bytes =
                drain_pipe_capped(err_r, Some(err_wake_r), 64 << 10, DEFAULT_POST_EXIT_DRAIN);
            String::from_utf8_lossy(&bytes).into_owned()
        }) {
        Ok(h) => h,
        Err(e) => {
            reaper.signal_target(&target, libc::SIGKILL);
            let _ = exited.recv_timeout(Duration::from_secs(2));
            drop(err_wake_w);
            let _ = out_t.join();
            return Err(format!("spawn config stderr reader: {e}"));
        }
    };

    let status = match exited.recv_timeout(Duration::from_secs(15)) {
        Ok(s) => s,
        Err(RecvTimeoutError::Timeout) => {
            reaper.signal_target(&target, libc::SIGKILL);
            let _ = exited.recv_timeout(Duration::from_secs(2));
            drop(err_wake_w);
            let _ = out_t.join();
            let _ = err_t.join();
            return Err(format!("ctr content get {digest} timed out"));
        }
        Err(RecvTimeoutError::Disconnected) => -1,
    };
    drop(err_wake_w);
    let parsed = out_t
        .join()
        .map_err(|_| "config stream reader panicked".to_string())??;
    let stderr = err_t.join().unwrap_or_default();
    let code = if libc::WIFEXITED(status) {
        libc::WEXITSTATUS(status)
    } else {
        128 + libc::WTERMSIG(status)
    };
    if code != 0 {
        return Err(format!(
            "ctr content get {digest} exited {code}: {}",
            stderr.trim()
        ));
    }
    Ok(parsed)
}

pub(super) fn get_ctr_content_blob(
    reaper: &Reaper,
    ns: &str,
    digest: &str,
    max_bytes: usize,
) -> Result<Vec<u8>, oci_rewrite::BlobReadError> {
    let mut cmd = Command::new("/usr/bin/ctr");
    cmd.args(["-a", CONTAINERD_SOCKET, "-n", ns, "content", "get", digest]);
    let out = match reaper.run_bounded(
        &mut cmd,
        RunBoundedOpts {
            stdout_limit: max_bytes,
            ..RunBoundedOpts::new(Duration::from_secs(15))
        },
    ) {
        Ok(o) => o,
        Err(e) => {
            return Err(oci_rewrite::BlobReadError::Other(format!(
                "ctr content get {digest}: {e}"
            )));
        }
    };
    if out.stdout_truncated {
        return Err(oci_rewrite::BlobReadError::TooLarge(format!(
            "ctr content get {digest}: stdout exceeded {max_bytes} bytes"
        )));
    }
    if out.code != 0 {
        return Err(oci_rewrite::BlobReadError::Other(format!(
            "ctr content get {digest} exited {}: {}",
            out.code,
            out.stderr_lossy().trim()
        )));
    }
    Ok(out.stdout)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in super::super) struct CtrImage {
    pub(in super::super) digest: String,
    /// Comma-separated `os/arch[/variant]` list from `ctr images ls` when its
    /// digest matches containerd's `Images.List` target; `None` if the image
    /// changed concurrently between the two queries.
    pub(in super::super) platforms: Option<String>,
    /// Authoritative structured labels from containerd's `Images.List` gRPC API.
    pub(in super::super) labels: HashMap<String, String>,
}

impl CtrImage {
    pub(in super::super) fn label(&self, key: &str) -> Option<&str> {
        self.labels.get(key).map(String::as_str)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in super::super) struct CtrPlatformRow {
    pub(in super::super) digest: String,
    pub(in super::super) platforms: String,
}

/// Run one `ctr` command in containerd's `k8s.io` namespace under `reaper`
/// with bounded stdout, `timeout`, progress heartbeats, and `SHUTTING_DOWN`
/// abort checks.
pub(in super::super) fn run_ctr_k8s(
    reaper: &Reaper,
    args: &[&str],
    timeout: Duration,
    on_wait: Option<&mut dyn FnMut()>,
) -> Result<BoundedOutput, String> {
    run_ctr_k8s_at(
        reaper,
        "/usr/bin/ctr",
        CONTAINERD_SOCKET,
        args,
        timeout,
        on_wait,
    )
}

pub(in super::super) fn run_ctr_k8s_at(
    reaper: &Reaper,
    ctr_bin: &str,
    socket: &str,
    args: &[&str],
    timeout: Duration,
    on_wait: Option<&mut dyn FnMut()>,
) -> Result<BoundedOutput, String> {
    let mut cmd = Command::new(ctr_bin);
    cmd.args(["-a", socket, "-n", "k8s.io"]);
    cmd.args(args);
    reaper
        .run_bounded(
            &mut cmd,
            RunBoundedOpts {
                stdout_limit: IMAGE_LS_STDOUT_LIMIT,
                heartbeat_interval: PROGRESS_HEARTBEAT_INTERVAL,
                abort: Some(&|| SHUTTING_DOWN.load(Ordering::SeqCst)),
                on_wait,
                ..RunBoundedOpts::new(timeout)
            },
        )
        .map_err(|e| format!("ctr {}: {e}", args.first().copied().unwrap_or_default()))
}

pub(in super::super) fn ctr_error_detail<'a>(stdout: &'a str, stderr: &'a str) -> &'a str {
    let err = stderr.trim();
    if err.is_empty() { stdout.trim() } else { err }
}

pub(in super::super) fn parse_ctr_image_refs(stdout: &str) -> Vec<String> {
    stdout
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

pub(super) fn list_ctr_images(
    reaper: &Reaper,
    ns: &str,
) -> Result<HashMap<String, CtrImage>, String> {
    let grpc_images = containerd_grpc::list_images(
        Path::new(CONTAINERD_SOCKET),
        ns,
        IMAGE_LIST_LIMIT,
        Duration::from_secs(15),
    )?;
    if grpc_images.is_empty() {
        return Ok(HashMap::new());
    }
    let platforms = list_ctr_platforms(reaper, ns)?;
    Ok(merge_image_inventory(grpc_images, &platforms))
}

fn list_ctr_platforms(
    reaper: &Reaper,
    ns: &str,
) -> Result<HashMap<String, CtrPlatformRow>, String> {
    let mut cmd = Command::new("/usr/bin/ctr");
    cmd.args(["-a", CONTAINERD_SOCKET, "-n", ns, "images", "ls"]);
    let out = reaper
        .run_bounded(
            &mut cmd,
            RunBoundedOpts {
                stdout_limit: IMAGE_LIST_LIMIT,
                ..RunBoundedOpts::new(Duration::from_secs(15))
            },
        )
        .map_err(|e| format!("ctr images ls ({ns}): {e}"))?;
    if out.stdout_truncated {
        return Err(format!(
            "ctr images ls ({ns}): stdout exceeded {IMAGE_LIST_LIMIT} bytes"
        ));
    }
    let stdout = out.stdout_lossy();
    let stderr = out.stderr_lossy();
    if out.code != 0 {
        let detail = ctr_error_detail(&stdout, &stderr);
        return Err(format!("ctr images ls ({ns}) failed: {detail}"));
    }
    Ok(parse_ctr_platforms(&stdout))
}

/// Join authoritative gRPC image records (`name`, `target.digest`, structured
/// `labels`) with digest-matched platform rows from `ctr images ls`.
pub(in super::super) fn merge_image_inventory(
    grpc_images: Vec<containerd_grpc::ContainerdImage>,
    ctr_platforms: &HashMap<String, CtrPlatformRow>,
) -> HashMap<String, CtrImage> {
    let mut map = HashMap::with_capacity(grpc_images.len());
    for img in grpc_images {
        let platforms = ctr_platforms
            .get(&img.name)
            .filter(|row| row.digest == img.target.digest)
            .map(|row| row.platforms.clone());
        map.insert(
            img.name,
            CtrImage {
                digest: img.target.digest,
                platforms,
                labels: img.labels,
            },
        );
    }
    map
}

/// Parse `ctr images ls` output (`REF TYPE DIGEST SIZE PLATFORMS LABELS`),
/// extracting only `(REF -> DIGEST, PLATFORMS)` and ignoring the unescaped
/// `LABELS` column (authoritative labels come from containerd's `Images.List`).
pub(in super::super) fn parse_ctr_platforms(stdout: &str) -> HashMap<String, CtrPlatformRow> {
    let mut map = HashMap::new();
    for line in stdout.lines().skip(1) {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 3 {
            continue;
        }
        let platforms = fields.get(5).copied().unwrap_or("");
        map.insert(
            fields[0].to_string(),
            CtrPlatformRow {
                digest: fields[2].to_string(),
                platforms: platforms.to_string(),
            },
        );
    }
    map
}
