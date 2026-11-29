//! Linux machines, host side: images from images.linuxcontainers.org
//! (downloaded on the Mac with the system curl, checked against the image's
//! SHA256SUMS and cached under `<home>/cache/images`), and requests to the
//! guest's machine service over `<home>/run/machine.sock` (see
//! [`kat_proto::machine`]).

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use anyhow::{Context, bail};
use kat_proto::machine::{self, CHUNK, CreateSpec, MachineInfo, MachineMsg};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const SOCKET_NAME: &str = "machine.sock";
const IMAGES: &str = "https://images.linuxcontainers.org";
const ARCH: &str = "arm64";
const VARIANT: &str = "default";
static PART_COUNTER: AtomicU64 = AtomicU64::new(0);

/// A machine as the API reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Machine {
    pub name: String,
    pub distro: String,
    pub release: String,
    /// The image build it was created from.
    pub image: String,
    /// `running`, `stopped`, `starting` or `stopping`.
    pub state: String,
    /// Address on the machine network, while running.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ip: Option<String>,
    pub user: String,
    pub uid: u32,
    pub default: bool,
    pub autostart: bool,
    pub created_ms: u64,
    /// The machine's files on the Mac.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<PathBuf>,
}

impl Machine {
    pub fn from_info(m: MachineInfo, files: Option<&Path>) -> Machine {
        Machine {
            path: files.map(|f| f.join("machines").join(&m.name)),
            name: m.name,
            distro: m.distro,
            release: m.release,
            image: m.image,
            state: m.state,
            ip: Some(m.ip).filter(|i| !i.is_empty()),
            user: m.user,
            uid: m.uid,
            default: m.default,
            autostart: m.autostart,
            created_ms: m.created_unix * 1000,
        }
    }
}

pub fn socket_path(home: &Path) -> PathBuf {
    home.join("run").join(SOCKET_NAME)
}

/// A connection to the guest's machine service, authenticated with a
/// `Hello` / `HelloAck` version and capability handshake.
pub fn connect(home: &Path) -> anyhow::Result<UnixStream> {
    let mut s = connect_raw(home)?;
    handshake(&mut s)?;
    Ok(s)
}

fn connect_raw(home: &Path) -> anyhow::Result<UnixStream> {
    let path = socket_path(home);
    UnixStream::connect(&path).with_context(|| {
        format!(
            "the VM is not running ({}); start it with `katamaran start`",
            path.display()
        )
    })
}

pub(crate) fn machine_hello_msg() -> MachineMsg {
    MachineMsg::Hello {
        version: machine::PROTOCOL_VERSION,
        capabilities: 0,
    }
}

pub(crate) fn finish_machine_handshake_write(res: io::Result<()>) -> anyhow::Result<()> {
    match res {
        Ok(()) => Ok(()),
        Err(e) if kat_proto::is_handshake_disconnect(&e) => {
            finish_machine_handshake(Ok(None)).map(|_| ())
        }
        Err(e) => Err(e.into()),
    }
}

pub(crate) fn finish_machine_handshake(
    reply: io::Result<Option<MachineMsg>>,
) -> anyhow::Result<u32> {
    let msg = match reply {
        Ok(r) => r,
        Err(e) if kat_proto::is_handshake_disconnect(&e) => None,
        Err(e) => return Err(e.into()),
    };
    match msg {
        Some(MachineMsg::HelloAck {
            version,
            capabilities,
        }) => {
            if version != machine::PROTOCOL_VERSION {
                bail!(
                    "unsupported guest machine protocol version {version}; expected {}",
                    machine::PROTOCOL_VERSION
                );
            }
            Ok(capabilities)
        }
        Some(MachineMsg::Error(e)) => bail!("{e}"),
        Some(other) => bail!("unexpected machine handshake reply {other:?}"),
        None => bail!(
            "the guest closed the machine connection during handshake (the guest may be outdated: restart the VM to update it)"
        ),
    }
}

fn handshake(s: &mut UnixStream) -> anyhow::Result<u32> {
    finish_machine_handshake_write(machine::write(&mut *s, &machine_hello_msg()))?;
    finish_machine_handshake(machine::read(&mut *s))
}

/// Send `req` and wait for its answer, passing `Progress` lines on.
pub fn request(
    home: &Path,
    req: &MachineMsg,
    progress: &mut dyn FnMut(&str),
) -> anyhow::Result<MachineMsg> {
    let mut s = connect(home)?;
    machine::write(&mut s, req)?;
    answer(&mut s, progress)
}

fn answer(s: &mut UnixStream, progress: &mut dyn FnMut(&str)) -> anyhow::Result<MachineMsg> {
    loop {
        match machine::read(s)? {
            Some(MachineMsg::Progress(p)) => progress(&p),
            Some(MachineMsg::Error(e)) => bail!("{e}"),
            Some(m) => return Ok(m),
            None => bail!("the guest closed the machine connection"),
        }
    }
}

pub fn list(home: &Path) -> anyhow::Result<Vec<MachineInfo>> {
    match request(home, &MachineMsg::List, &mut |_| {})? {
        MachineMsg::Machines(l) => Ok(l),
        other => bail!("unexpected answer {other:?}"),
    }
}

pub fn info(home: &Path, name: &str) -> anyhow::Result<MachineInfo> {
    match request(home, &MachineMsg::Info { name: name.into() }, &mut |_| {})? {
        MachineMsg::Machines(mut l) if l.len() == 1 => Ok(l.remove(0)),
        other => bail!("unexpected answer {other:?}"),
    }
}

/// Start, stop, delete or make default.
pub fn simple(home: &Path, req: &MachineMsg) -> anyhow::Result<()> {
    match request(home, req, &mut |_| {})? {
        MachineMsg::Done => Ok(()),
        other => bail!("unexpected answer {other:?}"),
    }
}

/// The Mac user machines are created for: login name and uid.
pub fn mac_user() -> anyhow::Result<(String, u32)> {
    let uid = unsafe { libc::getuid() };
    let init_len = match unsafe { libc::sysconf(libc::_SC_GETPW_R_SIZE_MAX) } {
        n if n > 0 => (n as usize).clamp(1024, 1 << 20),
        _ => 4096,
    };
    let mut buf = vec![0u8; init_len];
    let mut pwd = std::mem::MaybeUninit::<libc::passwd>::uninit();
    let mut result: *mut libc::passwd = std::ptr::null_mut();
    let mut name_opt = None;
    loop {
        let rc = unsafe {
            libc::getpwuid_r(
                uid,
                pwd.as_mut_ptr(),
                buf.as_mut_ptr().cast(),
                buf.len(),
                &mut result,
            )
        };
        if rc == 0 {
            if !result.is_null() {
                let pwd_ref = unsafe { pwd.assume_init_ref() };
                if !pwd_ref.pw_name.is_null() {
                    name_opt = Some(
                        unsafe { std::ffi::CStr::from_ptr(pwd_ref.pw_name) }
                            .to_string_lossy()
                            .into_owned(),
                    );
                }
            }
            break;
        }
        if rc == libc::ERANGE && buf.len() < (1 << 20) {
            let next = (buf.len() * 2).min(1 << 20);
            buf.resize(next, 0);
            continue;
        }
        break;
    }
    let name = match name_opt {
        Some(n) if !n.is_empty() => n,
        _ => std::env::var("USER").context("cannot tell the user name")?,
    };
    let name = name.to_lowercase();
    if !machine::user_ok(&name) {
        bail!("the user name {name:?} cannot be used in Linux");
    }
    Ok((name, uid))
}

/// Create a machine: resolve and fetch the image, stream it to the guest,
/// and wait while the guest sets the machine up and boots it.
pub fn create(
    home: &Path,
    name: &str,
    distro: &str,
    release: Option<&str>,
    progress: &mut dyn FnMut(&str),
) -> anyhow::Result<MachineInfo> {
    if !machine::name_ok(name) {
        bail!("invalid machine name {name:?}: use lowercase letters, digits and dashes");
    }
    let distro = canonical_distro(distro);
    let t = Instant::now();
    progress(&format!("finding the {distro} image"));
    let image = resolve(distro, release)?;
    let file = fetch(&home.join("cache/images"), &image, progress)?;
    let (user, uid) = mac_user()?;
    let mut s = connect(home)?;
    machine::write(
        &mut s,
        &MachineMsg::Create(CreateSpec {
            name: name.into(),
            distro: image.distro.clone(),
            release: image.release.clone(),
            image: image.serial.clone(),
            user,
            uid,
        }),
    )?;
    progress(&format!(
        "creating {name} from {} {} ({})",
        image.distro, image.release, image.serial
    ));
    let mut f = File::open(&file)?;
    let mut buf = vec![0u8; CHUNK];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        if let Err(e) = machine::write(&mut s, &MachineMsg::Data(buf[..n].to_vec())) {
            // The guest gave up early; its error says why.
            return match answer(&mut s, progress) {
                Err(guest) => Err(guest),
                Ok(_) => Err(e.into()),
            };
        }
    }
    machine::write(&mut s, &MachineMsg::DataEnd)?;
    match answer(&mut s, progress)? {
        MachineMsg::Done => {}
        other => bail!("unexpected answer {other:?}"),
    }
    progress(&format!(
        "created {name} in {:.1} s",
        t.elapsed().as_secs_f64()
    ));
    info(home, name)
}

/// `arch` is `archlinux` on the image server.
pub fn canonical_distro(d: &str) -> &str {
    match d {
        "arch" => "archlinux",
        other => other,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Image {
    pub distro: String,
    pub release: String,
    pub serial: String,
    /// Directory of the build on the image server, `/images/…/`.
    pub path: String,
}

/// Releases picked when none is asked for. Others get the newest numbered
/// release in the index (alpine, fedora), or the last one listed.
const DEFAULT_RELEASES: [(&str, &str); 3] = [
    ("ubuntu", "noble"),
    ("debian", "trixie"),
    ("archlinux", "current"),
];

/// Allowlist for remote `index-system` fields and path segments.
fn valid_index_field(s: &str) -> bool {
    !s.is_empty()
        && s != "."
        && s != ".."
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

/// Validate an image directory path from the remote index.
pub fn valid_image_path(path: &str) -> bool {
    path.starts_with("/images/")
        && path.ends_with('/')
        && path.trim_matches('/').split('/').all(valid_index_field)
}

/// Pick an image from the server's `index-system`
/// (`distro;release;arch;variant;serial;path` per line).
pub fn pick(index: &str, distro: &str, release: Option<&str>) -> Result<Image, String> {
    let all: Vec<Image> = index
        .lines()
        .filter_map(|l| {
            let f: Vec<&str> = l.trim().split(';').collect();
            (f.len() == 6
                && f[0] == distro
                && f[2] == ARCH
                && f[3] == VARIANT
                && valid_index_field(f[0])
                && valid_index_field(f[1])
                && valid_index_field(f[4])
                && valid_image_path(f[5]))
            .then(|| Image {
                distro: f[0].into(),
                release: f[1].into(),
                serial: f[4].into(),
                path: f[5].into(),
            })
        })
        .collect();
    if all.is_empty() {
        let mut distros: Vec<&str> = index
            .lines()
            .filter_map(|l| l.split(';').next())
            .filter(|d| valid_index_field(d))
            .collect();
        distros.sort();
        distros.dedup();
        return Err(format!(
            "no {ARCH} image for {distro:?}; available: {}",
            distros.join(", ")
        ));
    }
    let release = match release {
        Some(r) => r.to_string(),
        None => DEFAULT_RELEASES
            .iter()
            .find(|(d, r)| *d == distro && all.iter().any(|i| i.release == *r))
            .map(|(_, r)| r.to_string())
            .or_else(|| newest_numbered(&all))
            .unwrap_or_else(|| all.last().unwrap().release.clone()),
    };
    all.iter()
        .filter(|i| i.release == release)
        .max_by(|a, b| a.serial.cmp(&b.serial))
        .cloned()
        .ok_or_else(|| {
            let rs: Vec<&str> = all.iter().map(|i| i.release.as_str()).collect();
            format!(
                "no {distro} release {release:?}; available: {}",
                rs.join(", ")
            )
        })
}

fn newest_numbered(all: &[Image]) -> Option<String> {
    let key = |r: &str| -> Option<Vec<u32>> { r.split('.').map(|p| p.parse().ok()).collect() };
    all.iter()
        .filter_map(|i| Some((key(&i.release)?, i.release.clone())))
        .max()
        .map(|(_, r)| r)
}

/// The sha256 of `name` in a SHA256SUMS file.
pub fn sha256_of(sums: &str, name: &str) -> Option<String> {
    sums.lines().find_map(|l| {
        let (hash, file) = l.split_once(char::is_whitespace)?;
        (file.trim().trim_start_matches('*') == name
            && hash.len() == 64
            && hash.bytes().all(|b| b.is_ascii_hexdigit()))
        .then(|| hash.to_ascii_lowercase())
    })
}

/// The cache file name of an image (no `:` in file names).
pub fn cache_name(i: &Image) -> String {
    format!("{}-{}-{}.tar.xz", i.distro, i.release, i.serial).replace([':', '/'], "-")
}

pub(crate) fn curl(url: &str, out: &Path) -> anyhow::Result<()> {
    let status = Command::new("/usr/bin/curl")
        .args([
            "-fsSL",
            "--proto",
            "=https",
            "--proto-redir",
            "=https",
            "--tlsv1.2",
            "--globoff",
            "--retry",
            "3",
            "--connect-timeout",
            "15",
            "--speed-time",
            "30",
            "--speed-limit",
            "1",
            "-o",
        ])
        .arg(out)
        .arg("--")
        .arg(url)
        .status()
        .context("run curl")?;
    if !status.success() {
        bail!("download of {url} failed ({status})");
    }
    Ok(())
}

pub(crate) fn curl_text(url: &str) -> anyhow::Result<String> {
    let out = Command::new("/usr/bin/curl")
        .args([
            "-fsSL",
            "--proto",
            "=https",
            "--proto-redir",
            "=https",
            "--tlsv1.2",
            "--globoff",
            "--retry",
            "3",
            "--connect-timeout",
            "15",
            "--speed-time",
            "30",
            "--speed-limit",
            "1",
            "--",
            url,
        ])
        .output()
        .context("run curl")?;
    if !out.status.success() {
        bail!(
            "download of {url} failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

pub(crate) fn sha256_file(path: &Path) -> anyhow::Result<String> {
    let mut f = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 << 10];
    loop {
        match f.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => hasher.update(&buf[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
        }
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok(hex)
}

pub fn resolve(distro: &str, release: Option<&str>) -> anyhow::Result<Image> {
    let index = curl_text(&format!("{IMAGES}/meta/1.0/index-system"))?;
    pick(&index, distro, release).map_err(anyhow::Error::msg)
}

fn lock_cache(cache: &Path) -> anyhow::Result<File> {
    let lock_path = cache.join(".lock");
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .open(&lock_path)
        .with_context(|| format!("open {}", lock_path.display()))?;
    loop {
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) } == 0 {
            return Ok(file);
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err).with_context(|| format!("lock {}", lock_path.display()));
    }
}

/// The image's root filesystem tarball, from the cache or the server.
/// Older builds of the same release are dropped from the cache.
pub fn fetch(
    cache: &Path,
    image: &Image,
    progress: &mut dyn FnMut(&str),
) -> anyhow::Result<PathBuf> {
    fetch_with(cache, image, progress, curl_text, curl)
}

fn fetch_with<FText, FBin>(
    cache: &Path,
    image: &Image,
    progress: &mut dyn FnMut(&str),
    mut fetch_text: FText,
    mut fetch_bin: FBin,
) -> anyhow::Result<PathBuf>
where
    FText: FnMut(&str) -> anyhow::Result<String>,
    FBin: FnMut(&str, &Path) -> anyhow::Result<()>,
{
    if !valid_image_path(&image.path)
        || !valid_index_field(&image.distro)
        || !valid_index_field(&image.release)
        || !valid_index_field(&image.serial)
    {
        bail!("invalid image metadata {:?}", image.path);
    }
    crate::ensure_private_dir(cache)?;
    let _lock = lock_cache(cache)?;

    let file = cache.join(cache_name(image));
    let base = format!("{IMAGES}{}", image.path.replace(':', "%3A"));
    let sums = fetch_text(&format!("{base}SHA256SUMS"))?;
    let want = sha256_of(&sums, "rootfs.tar.xz").context("rootfs.tar.xz is not in SHA256SUMS")?;

    if file.is_file() {
        match sha256_file(&file) {
            Ok(got) if got == want => {
                progress("using the cached image");
                return Ok(file);
            }
            _ => {
                let _ = fs::remove_file(&file);
            }
        }
    }

    progress(&format!("downloading {} {}", image.distro, image.release));
    let t = Instant::now();
    let tmp = loop {
        let n = PART_COUNTER.fetch_add(1, Ordering::Relaxed);
        let candidate = cache.join(format!(
            "{}.part.{}.{n}",
            cache_name(image),
            std::process::id()
        ));
        match OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o644)
            .open(&candidate)
        {
            Ok(_) => break candidate,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e).with_context(|| format!("create {}", candidate.display())),
        }
    };
    let download = (|| -> anyhow::Result<()> {
        fetch_bin(&format!("{base}rootfs.tar.xz"), &tmp)?;
        let got = sha256_file(&tmp)?;
        if got != want {
            bail!("rootfs.tar.xz checksum mismatch: {got}, expected {want}");
        }
        let f = File::open(&tmp).with_context(|| format!("open {}", tmp.display()))?;
        let size = f.metadata()?.len();
        f.sync_all()
            .with_context(|| format!("sync {}", tmp.display()))?;
        drop(f);
        progress(&format!(
            "downloaded {:.1} MB in {:.1} s",
            size as f64 / 1e6,
            t.elapsed().as_secs_f64()
        ));
        fs::rename(&tmp, &file)?;
        Ok(())
    })();
    if let Err(e) = download {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    let prefix = format!("{}-{}-", image.distro, image.release).replace([':', '/'], "-");
    for e in fs::read_dir(cache)?.flatten() {
        let n = e.file_name().to_string_lossy().into_owned();
        if n.starts_with(&prefix) && n.ends_with(".tar.xz") && e.path() != file {
            let _ = fs::remove_file(e.path());
        }
    }
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::*;

    const INDEX: &str = "alpine;3.23;arm64;default;20261117_13:02;/images/alpine/3.23/arm64/default/20261117_13:02/
alpine;3.24;arm64;default;20261117_13:01;/images/alpine/3.24/arm64/default/20261117_13:01/
alpine;3.24;amd64;default;20261118_13:01;/images/alpine/3.24/amd64/default/20261118_13:01/
alpine;3.24;arm64;cloud;20261118_13:01;/images/alpine/3.24/arm64/cloud/20261118_13:01/
alpine;edge;arm64;default;20261117_13:00;/images/alpine/edge/arm64/default/20261117_13:00/
ubuntu;jammy;arm64;default;20261118_07:42;/images/ubuntu/jammy/arm64/default/20261118_07:42/
ubuntu;noble;arm64;default;20261118_07:42;/images/ubuntu/noble/arm64/default/20261118_07:42/
fedora;43;arm64;default;20261117_20:33;/images/fedora/43/arm64/default/20261117_20:33/
fedora;44;arm64;default;20261117_21:56;/images/fedora/44/arm64/default/20261117_21:56/
archlinux;current;arm64;default;20261118_04:18;/images/archlinux/current/arm64/default/20261118_04:18/
";

    #[test]
    fn picks_images() {
        let a = pick(INDEX, "alpine", None).unwrap();
        assert_eq!(
            (a.release.as_str(), a.serial.as_str()),
            ("3.24", "20261117_13:01")
        );
        assert_eq!(a.path, "/images/alpine/3.24/arm64/default/20261117_13:01/");
        assert_eq!(pick(INDEX, "alpine", Some("edge")).unwrap().release, "edge");
        assert_eq!(pick(INDEX, "ubuntu", None).unwrap().release, "noble");
        assert_eq!(
            pick(INDEX, "ubuntu", Some("jammy")).unwrap().release,
            "jammy"
        );
        assert_eq!(pick(INDEX, "fedora", None).unwrap().release, "44");
        assert_eq!(
            pick(INDEX, canonical_distro("arch"), None).unwrap().release,
            "current"
        );
        let e = pick(INDEX, "gentoo", None).unwrap_err();
        assert!(e.contains("alpine, archlinux, fedora, ubuntu"), "{e}");
        let e = pick(INDEX, "ubuntu", Some("focal")).unwrap_err();
        assert!(e.contains("jammy, noble"), "{e}");
    }

    #[test]
    fn reads_checksums_and_names_cache_files() {
        let sums = "afae4127  x\nafae412719df420f68f327b01b2656536ce9cd889dfe1bf09864ff6b729fbb0e  rootfs.tar.xz\n";
        assert_eq!(
            sha256_of(sums, "rootfs.tar.xz").unwrap(),
            "afae412719df420f68f327b01b2656536ce9cd889dfe1bf09864ff6b729fbb0e"
        );
        assert_eq!(sha256_of(sums, "meta.tar.xz"), None);
        let i = pick(INDEX, "alpine", None).unwrap();
        assert_eq!(cache_name(&i), "alpine-3.24-20261117_13-01.tar.xz");
    }

    #[test]
    fn converts_guest_info() {
        let m = Machine::from_info(
            MachineInfo {
                name: "dev".into(),
                state: "running".into(),
                ip: "198.19.249.2".into(),
                created_unix: 2,
                ..Default::default()
            },
            Some(Path::new("/Users/me/Katamaran")),
        );
        assert_eq!(m.ip.as_deref(), Some("198.19.249.2"));
        assert_eq!(m.created_ms, 2000);
        assert_eq!(
            m.path.unwrap(),
            Path::new("/Users/me/Katamaran/machines/dev")
        );
        let v = serde_json::to_value(Machine::from_info(MachineInfo::default(), None)).unwrap();
        assert!(v.get("ip").is_none() && v.get("path").is_none());
    }

    #[test]
    fn validates_image_paths_and_shasum_errors() {
        assert!(valid_image_path(
            "/images/alpine/3.24/arm64/default/20261117_13:01/"
        ));
        for bad in [
            "/other/alpine/",
            "images/alpine/",
            "/images/alpine/3.24/arm64/default/20261117_13:01",
            "/images/alpine/../etc/",
            "/images/alpine/./etc/",
            "/images/alpine//etc/",
            "/images/alpine@evil.com/",
            "/images/alpine/3.24?x=1/",
            "/images/alpine/3.24#frag/",
            "/images/alpine/%2e%2e/",
            "/images/alpine/3.24&x/",
            "/images/alpine/3.24;x/",
            "/images/alpine/3.24 /",
            "/images/alpine/\n/",
            "/images/alpine/\0/",
        ] {
            assert!(!valid_image_path(bad), "{bad:?}");
        }
        assert!(sha256_file(Path::new("/nonexistent/katamaran-sha-test")).is_err());
    }

    #[test]
    fn sha256_file_and_sha256_of_validate_hex_and_digest() {
        let dir = std::env::temp_dir().join(format!("kat-sha-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let f = dir.join("abc");
        fs::write(&f, b"abc").unwrap();
        assert_eq!(
            sha256_file(&f).unwrap(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        // Uppercase normalized; non-hex rejected.
        let upper =
            "BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD  rootfs.tar.xz\n";
        assert_eq!(
            sha256_of(upper, "rootfs.tar.xz").unwrap(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        let non_hex =
            "zzzz16bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad  rootfs.tar.xz\n";
        assert_eq!(sha256_of(non_hex, "rootfs.tar.xz"), None);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn pick_rejects_unsafe_index_fields() {
        let bad_index = "\
alpine;3.24/../evil;arm64;default;20261117_13:01;/images/alpine/3.24/arm64/default/20261117_13:01/
alpine;3.24;arm64;default;20261117\n13:01;/images/alpine/3.24/arm64/default/20261117_13:01/
alpine/bad;3.24;arm64;default;20261117_13:01;/images/alpine/3.24/arm64/default/20261117_13:01/
";
        let err = pick(bad_index, "alpine", None).unwrap_err();
        assert!(!err.contains("alpine/bad"), "{err}");
    }

    #[test]
    fn fetch_verifies_cached_tarballs_and_redownloads_on_tamper() {
        let cache = std::env::temp_dir().join(format!("kat-img-cache-{}", std::process::id()));
        let _ = fs::remove_dir_all(&cache);
        let img = Image {
            distro: "alpine".into(),
            release: "3.24".into(),
            serial: "20261117_13:01".into(),
            path: "/images/alpine/3.24/arm64/default/20261117_13:01/".into(),
        };
        let payload = b"genuine rootfs tar xz";
        let probe = cache.join("probe");
        fs::create_dir_all(&cache).unwrap();
        fs::write(&probe, payload).unwrap();
        let want = sha256_file(&probe).unwrap();
        fs::remove_file(&probe).unwrap();

        let sums = format!("{want}  rootfs.tar.xz\n");
        let mut downloads = 0usize;
        let mut msgs = Vec::new();
        let path = fetch_with(
            &cache,
            &img,
            &mut |m| msgs.push(m.to_string()),
            |_| Ok(sums.clone()),
            |_, out| {
                downloads += 1;
                fs::write(out, payload)?;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(downloads, 1);
        assert_eq!(fs::read(&path).unwrap(), payload);

        // Cache hit verifies checksum and skips download.
        let path2 = fetch_with(
            &cache,
            &img,
            &mut |m| msgs.push(m.to_string()),
            |_| Ok(sums.clone()),
            |_, _| panic!("unexpected download on verified cache hit"),
        )
        .unwrap();
        assert_eq!(path2, path);
        assert!(msgs.iter().any(|m| m == "using the cached image"));

        // Corrupt cached tarball -> detected and re-downloaded.
        fs::write(&path, b"tampered cache bytes").unwrap();
        let mut redownloads = 0usize;
        fetch_with(
            &cache,
            &img,
            &mut |_| {},
            |_| Ok(sums.clone()),
            |_, out| {
                redownloads += 1;
                fs::write(out, payload)?;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(redownloads, 1);
        assert_eq!(fs::read(&path).unwrap(), payload);

        let _ = fs::remove_dir_all(&cache);
    }

    #[test]
    fn connect_performs_hello_handshake_and_rejects_version_mismatch() {
        // 0. Synchronous write-side disconnect before Hello write reports outdated-guest hint.
        let (mut host, guest) = UnixStream::pair().unwrap();
        drop(guest);
        let pair_err = handshake(&mut host).unwrap_err();
        assert!(
            format!("{pair_err:#}").contains("outdated"),
            "expected outdated-guest hint on write disconnect, got: {pair_err:#}"
        );

        let dir = std::env::temp_dir().join(format!("kat-mach-hello-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("run")).unwrap();
        let listener = std::os::unix::net::UnixListener::bind(socket_path(&dir)).unwrap();
        let srv = std::thread::spawn(move || {
            // 1. Valid Hello -> HelloAck -> List -> Machines([])
            let (mut c1, _) = listener.accept().unwrap();
            assert_eq!(
                machine::read(&mut c1).unwrap(),
                Some(MachineMsg::Hello {
                    version: machine::PROTOCOL_VERSION,
                    capabilities: 0,
                })
            );
            machine::write(
                &mut c1,
                &MachineMsg::HelloAck {
                    version: machine::PROTOCOL_VERSION,
                    capabilities: 0,
                },
            )
            .unwrap();
            assert_eq!(machine::read(&mut c1).unwrap(), Some(MachineMsg::List));
            machine::write(&mut c1, &MachineMsg::Machines(vec![])).unwrap();

            // 2. Unsupported version in HelloAck is rejected cleanly.
            let (mut c2, _) = listener.accept().unwrap();
            assert!(matches!(
                machine::read(&mut c2).unwrap(),
                Some(MachineMsg::Hello { .. })
            ));
            machine::write(
                &mut c2,
                &MachineMsg::HelloAck {
                    version: machine::PROTOCOL_VERSION + 1,
                    capabilities: 0,
                },
            )
            .unwrap();

            // 3. Immediate drop upon accept reports outdated-guest hint.
            let (c3, _) = listener.accept().unwrap();
            drop(c3);

            // 4. EOF after reading Hello also reports outdated-guest hint.
            let (mut c4, _) = listener.accept().unwrap();
            assert!(matches!(
                machine::read(&mut c4).unwrap(),
                Some(MachineMsg::Hello { .. })
            ));
            drop(c4);
        });

        assert!(list(&dir).unwrap().is_empty());
        let err = connect(&dir).unwrap_err();
        assert!(
            format!("{err:#}").contains("unsupported guest machine protocol"),
            "{err:#}"
        );
        let imm_err = connect(&dir).unwrap_err();
        assert!(
            format!("{imm_err:#}").contains("outdated"),
            "expected outdated-guest hint on immediate drop, got: {imm_err:#}"
        );
        let eof_err = connect(&dir).unwrap_err();
        assert!(
            format!("{eof_err:#}").contains("outdated"),
            "expected outdated-guest hint on post-Hello EOF, got: {eof_err:#}"
        );
        srv.join().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }
}
