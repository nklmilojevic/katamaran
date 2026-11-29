use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::{Context, bail};
use kat_proto::k8s::{self, CHUNK, K8sMsg};

use super::{
    K3S_ARM64, K3S_ARM64_SHA256, K3S_ARM64_SUMS, K3S_RELEASES, K3S_VERSION, TMP_SEQ,
    connect_handshake, guest_status, read_answer,
};

pub fn cache_binary_path(home: &Path, version: &str) -> PathBuf {
    home.join("cache").join("k3s").join(version).join(K3S_ARM64)
}

/// The release asset `name` of k3s `version` (`+` is `%2B` in the tag).
pub(super) fn release_url(version: &str, name: &str) -> String {
    format!("{K3S_RELEASES}/{}/{name}", version.replace('+', "%2B"))
}

/// The SHA-256 of `k3s-arm64` from a release's `sha256sum-arm64.txt`.
pub(super) fn parse_arm64_sha256(sums: &str) -> anyhow::Result<String> {
    sums.lines()
        .find_map(|line| {
            let mut it = line.split_whitespace();
            let (hash, name) = (it.next()?, it.next()?);
            (name.trim_start_matches('*') == K3S_ARM64
                && hash.len() == 64
                && hash.bytes().all(|b| b.is_ascii_hexdigit()))
            .then(|| hash.to_ascii_lowercase())
        })
        .with_context(|| format!("{K3S_ARM64_SUMS} has no {K3S_ARM64} checksum"))
}

/// Download `k3s-arm64` into `<home>/cache/k3s/<version>/k3s-arm64` if not
/// already cached and verified, then stream it into the guest if the guest
/// doesn't already have `version` installed.
pub fn ensure_installed(
    home: &Path,
    version: &str,
    progress: &mut dyn FnMut(&str),
) -> anyhow::Result<()> {
    let info = guest_status(home)?;
    if info.installed && info.version == version {
        return Ok(());
    }
    let cached = ensure_cached_binary(home, version, progress)?;
    progress(&format!("transferring k3s {version} to VM"));
    let mut s = connect_handshake(home)?.0;
    k8s::write(
        &mut s,
        &K8sMsg::Install {
            version: version.to_string(),
        },
    )?;
    let mut f = File::open(&cached).with_context(|| format!("open {}", cached.display()))?;
    let mut buf = vec![0u8; CHUNK];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        if let Err(e) = k8s::write(&mut s, &K8sMsg::Data(buf[..n].to_vec())) {
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            return match read_answer(&mut s, progress) {
                Err(guest) => Err(guest),
                Ok(_) => Err(e.into()),
            };
        }
    }
    if let Err(e) = k8s::write(&mut s, &K8sMsg::DataEnd) {
        let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
        return match read_answer(&mut s, progress) {
            Err(guest) => Err(guest),
            Ok(_) => Err(e.into()),
        };
    }
    match read_answer(&mut s, progress)? {
        K8sMsg::Done => Ok(()),
        other => bail!("unexpected install response {other:?}"),
    }
}

/// The pinned build is checked against [`K3S_ARM64_SHA256`]; any other
/// release against its own `sha256sum-arm64.txt`, whose `k3s-arm64` line is
/// kept next to the cached binary so a cache hit needs no network.
fn ensure_cached_binary(
    home: &Path,
    version: &str,
    progress: &mut dyn FnMut(&str),
) -> anyhow::Result<PathBuf> {
    ensure_cached_binary_with(
        home,
        version,
        progress,
        crate::machines::curl_text,
        crate::machines::curl,
    )
}

pub(super) fn ensure_cached_binary_with<FText, FBin>(
    home: &Path,
    version: &str,
    progress: &mut dyn FnMut(&str),
    mut fetch_text: FText,
    mut fetch_bin: FBin,
) -> anyhow::Result<PathBuf>
where
    FText: FnMut(&str) -> anyhow::Result<String>,
    FBin: FnMut(&str, &Path) -> anyhow::Result<()>,
{
    let path = cache_binary_path(home, version);
    let parent = path
        .parent()
        .with_context(|| format!("missing parent for {}", path.display()))?;
    let sum_path = parent.join(format!("{K3S_ARM64}.sha256"));
    let pinned = version == K3S_VERSION;
    let known = if pinned {
        Some(K3S_ARM64_SHA256.to_string())
    } else {
        fs::read_to_string(&sum_path)
            .ok()
            .and_then(|s| parse_arm64_sha256(&s).ok())
    };
    if let Some(sum) = &known
        && path.is_file()
        && verify_sha256(&path, sum).is_ok()
    {
        return Ok(path);
    }
    crate::ensure_private_dir(parent)?;
    let expected = if pinned {
        K3S_ARM64_SHA256.to_string()
    } else {
        progress(&format!("fetching k3s {version} checksums"));
        let url = release_url(version, K3S_ARM64_SUMS);
        let sums =
            fetch_text(&url).with_context(|| format!("fetch k3s {version} arm64 checksums"))?;
        parse_arm64_sha256(&sums).with_context(|| format!("read {url}"))?
    };
    // The checksum sidecar is best effort; a cached binary that matches the
    // freshly fetched checksum is reused instead of downloading it again.
    if !pinned && path.is_file() && verify_sha256(&path, &expected).is_ok() {
        write_sum_sidecar(parent, &sum_path, &expected);
        return Ok(path);
    }
    let pid = std::process::id();
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!("{K3S_ARM64}.{pid}.{seq}.part"));
    let _ = fs::remove_file(&tmp);
    progress(&format!("downloading k3s {version} (~74 MB)"));
    if let Err(e) = fetch_bin(&release_url(version, K3S_ARM64), &tmp) {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    progress("verifying k3s checksum");
    if let Err(e) = verify_sha256(&tmp, &expected) {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    if let Err(e) = File::open(&tmp).and_then(|f| f.sync_all()) {
        let _ = fs::remove_file(&tmp);
        return Err(e).with_context(|| format!("sync {}", tmp.display()));
    }
    if let Err(e) = fs::rename(&tmp, &path) {
        let _ = fs::remove_file(&tmp);
        return Err(e).with_context(|| format!("save {}", path.display()));
    }
    if !pinned {
        write_sum_sidecar(parent, &sum_path, &expected);
    }
    Ok(path)
}

/// Best effort: without the sidecar the next start fetches the checksums again
/// (but still reuses a cached binary that matches them).
fn write_sum_sidecar(parent: &Path, sum_path: &Path, expected: &str) {
    let pid = std::process::id();
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let sum_tmp = parent.join(format!("{K3S_ARM64}.sha256.{pid}.{seq}.part"));
    let line = format!("{expected}  {K3S_ARM64}\n");
    if fs::write(&sum_tmp, line)
        .and_then(|()| fs::rename(&sum_tmp, sum_path))
        .is_err()
    {
        let _ = fs::remove_file(&sum_tmp);
    }
}

pub(super) fn verify_sha256(path: &Path, expected: &str) -> anyhow::Result<()> {
    let actual = crate::machines::sha256_file(path)?;
    if actual != expected {
        bail!(
            "checksum mismatch for {}: got {actual}, want {expected}",
            path.display()
        );
    }
    Ok(())
}
