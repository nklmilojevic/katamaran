use std::fs;
use std::path::Path;
use std::process::Command;

use anyhow::Context;
use base64::prelude::{BASE64_STANDARD, Engine};
use ed25519_dalek::{Signature, VerifyingKey};

const SPARKLE_URL: &str = "https://github.com/sparkle-project/Sparkle/releases/download/2.10.0/Sparkle-for-Swift-Package-Manager.zip";
const SPARKLE_SHA256: &str = "17e28312b8e18ab7cdbbe09a6fb28cc55a5479ec6c371dbc07cdecd2a14fd959";

fn verify_sparkle(path: &Path) -> anyhow::Result<()> {
    anyhow::ensure!(
        crate::sha256_file(path)? == SPARKLE_SHA256,
        "Sparkle checksum mismatch"
    );
    Ok(())
}

fn extract(target: &Path) -> anyhow::Result<tempfile::TempDir> {
    fs::create_dir_all(target)?;
    let staging = tempfile::tempdir_in(target)?;
    let cache = target.join(format!("Sparkle-{SPARKLE_SHA256}.zip"));
    let archive = staging.path().join("Sparkle.zip");
    if cache.is_file() {
        fs::copy(&cache, &archive)?;
        verify_sparkle(&archive)?;
    } else {
        crate::run(
            Command::new("curl")
                .args([
                    "--fail",
                    "--location",
                    "--silent",
                    "--show-error",
                    "--output",
                ])
                .arg(&archive)
                .args([
                    "--proto",
                    "=https",
                    "--proto-redir",
                    "=https",
                    "--tlsv1.2",
                    "--globoff",
                    "--",
                    SPARKLE_URL,
                ]),
        )?;
        verify_sparkle(&archive)?;
        let mut temp = tempfile::NamedTempFile::new_in(target)?;
        std::io::copy(&mut fs::File::open(&archive)?, &mut temp)?;
        temp.as_file().sync_all()?;
        temp.persist(cache)?;
    }
    crate::run(
        Command::new("ditto")
            .args(["-x", "-k"])
            .arg(&archive)
            .arg(staging.path()),
    )?;
    Ok(staging)
}

pub fn tools(target: &Path, destination: &Path) -> anyhow::Result<()> {
    let staging = extract(target)?;
    fs::create_dir(destination)?;
    for name in ["generate_keys", "sign_update"] {
        fs::copy(
            staging.path().join("bin").join(name),
            destination.join(name),
        )?;
    }
    Ok(())
}

pub fn install_framework(target: &Path, destination: &Path) -> anyhow::Result<()> {
    let staging = extract(target)?;
    let framework = staging
        .path()
        .join("Sparkle.xcframework/macos-arm64_x86_64/Sparkle.framework");
    crate::run(Command::new("ditto").arg(framework).arg(destination))
}

pub fn verify_update(path: &Path) -> anyhow::Result<()> {
    let public = std::env::var("SPARKLE_PUBKEY").context("missing SPARKLE_PUBKEY")?;
    let signature = std::env::var("SPARKLE_SIG").context("missing SPARKLE_SIG")?;
    verify(&fs::read(path)?, &public, &signature)
}

fn verify(archive: &[u8], public: &str, signature: &str) -> anyhow::Result<()> {
    let public: [u8; 32] = BASE64_STANDARD
        .decode(public)?
        .try_into()
        .map_err(|_| anyhow::anyhow!("invalid Sparkle public key length"))?;
    let key = VerifyingKey::from_bytes(&public)?;
    let signature = Signature::from_slice(&BASE64_STANDARD.decode(signature)?)?;
    key.verify_strict(archive, &signature)
        .context("Sparkle signature verification failed against Info.plist SUPublicEDKey")
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};

    #[test]
    fn signature_must_match_both_archive_and_public_key() {
        let key = SigningKey::from_bytes(&[1; 32]);
        let public = BASE64_STANDARD.encode(key.verifying_key().as_bytes());
        let signature = BASE64_STANDARD.encode(key.sign(b"archive").to_bytes());
        verify(b"archive", &public, &signature).unwrap();
        assert!(verify(b"changed", &public, &signature).is_err());
        let other = SigningKey::from_bytes(&[2; 32]);
        let wrong = BASE64_STANDARD.encode(other.verifying_key().as_bytes());
        assert!(verify(b"archive", &wrong, &signature).is_err());
        assert!(verify(b"archive", "invalid", &signature).is_err());
        assert!(verify(b"archive", &public, "invalid").is_err());
    }

    #[cfg(target_os = "macos")]
    #[test]
    #[ignore = "downloads Sparkle and runs sign_update"]
    fn bundled_sparkle_validates_release_signatures() {
        let target = crate::workspace_root().join("target");
        let stage = tempfile::tempdir_in(&target).unwrap();
        let destination = stage.path().join("tools");
        tools(&target, &destination).unwrap();
        let key = SigningKey::from_bytes(&[1; 32]);
        let public = BASE64_STANDARD.encode(key.verifying_key().as_bytes());
        let key_file = stage.path().join("key");
        fs::write(&key_file, BASE64_STANDARD.encode(key.to_bytes())).unwrap();
        let archive = stage.path().join("test.zip");
        fs::write(&archive, b"test archive").unwrap();
        let signed = Command::new(destination.join("sign_update"))
            .arg("--ed-key-file")
            .arg(key_file)
            .args(["-p", "--"])
            .arg(archive)
            .output()
            .unwrap();
        assert!(signed.status.success(), "{signed:?}");
        let signature = String::from_utf8(signed.stdout).unwrap();
        verify(b"test archive", &public, signature.trim()).unwrap();
        assert!(verify(b"modified", &public, signature.trim()).is_err());
    }

    #[test]
    fn invalid_cached_sparkle_is_never_extracted() {
        let staging = tempfile::tempdir().unwrap();
        let target = staging.path();
        std::fs::write(
            target.join(format!("Sparkle-{}.zip", super::SPARKLE_SHA256)),
            b"corrupt",
        )
        .unwrap();
        let destination = target.join("Sparkle.framework");
        let error = super::install_framework(target, &destination).unwrap_err();
        assert!(error.to_string().contains("checksum mismatch"));
        assert!(!destination.exists());
    }
}
