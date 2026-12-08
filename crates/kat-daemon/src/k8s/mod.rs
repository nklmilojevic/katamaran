use std::fs::OpenOptions;
use std::io::{self, Read};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use anyhow::{Context, bail};
use kat_proto::k8s::{self, K8sInfo, K8sMsg};

mod dns;
mod install;
mod kubeconfig;
mod proxy;
#[cfg(test)]
mod tests;

#[cfg(test)]
pub use dns::build_dns_response;
pub use dns::{DnsServer, dns_resolver_content, dns_resolver_installed};
#[cfg(test)]
pub use install::cache_binary_path;
pub use install::ensure_installed;
#[cfg(test)]
pub use kubeconfig::remove_kubeconfig_for_user_home;
pub use kubeconfig::{
    remove_kubeconfig, remove_kubeconfig_bounded, rewrite_kubeconfig, write_and_merge_kubeconfig,
};
#[cfg(test)]
pub use proxy::relay_k8s_connect;
pub use proxy::{ApiProxy, forward_guest_tcp};

pub(super) static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

const MAX_CONNS: usize = 256;

pub(super) struct ConnGuard(Arc<AtomicUsize>);

impl ConnGuard {
    pub(super) fn try_acquire(active: &Arc<AtomicUsize>, limit: usize) -> Option<Self> {
        active
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < limit).then_some(n + 1)
            })
            .ok()
            .map(|_| ConnGuard(Arc::clone(active)))
    }
}

impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

pub const K3S_VERSION: &str = "v1.37.2+k3s1";
pub const K3S_ARM64_SHA256: &str =
    "a779ccf1e5e2e33a62f5a29c2f1c0bbf99431e100579d4c10f0aa0742a6aa84b";
const K3S_RELEASES: &str = "https://github.com/k3s-io/k3s/releases/download";
const K3S_ARM64_SUMS: &str = "sha256sum-arm64.txt";
const K3S_ARM64: &str = "k3s-arm64";

pub const SOCKET_NAME: &str = "k8s.sock";
pub const API_SOCKET_NAME: &str = "k8s-api.sock";
pub const KUBECONFIG_NAME: &str = "kubeconfig.yaml";
pub const PROXY_SOCKET_NAME: &str = "k8s-proxy.sock";
pub const K3S_CONFIG_NAME: &str = "k3s-config.yaml";
pub const MAX_K3S_CONFIG_BYTES: usize = 256 << 10;
pub const DEFAULT_API_PORT: u16 = 6443;

pub const DNS_DOMAIN: &str = "k8s.kat.local";
pub const DEFAULT_DNS_PORT: u16 = 15353;
pub const RESOLVER_PATH: &str = "/etc/resolver/k8s.kat.local";
pub const ISOLATED_DNS_ENV: &str = "KATAMARAN_ISOLATED_DNS";

pub fn socket_path(home: &Path) -> PathBuf {
    home.join("run").join(SOCKET_NAME)
}

pub fn api_socket_path(home: &Path) -> PathBuf {
    home.join("run").join(API_SOCKET_NAME)
}

pub fn proxy_socket_path(home: &Path) -> PathBuf {
    home.join("run").join(PROXY_SOCKET_NAME)
}

pub fn kubeconfig_path(home: &Path) -> PathBuf {
    home.join("run").join(KUBECONFIG_NAME)
}

pub fn k3s_config_path(home: &Path) -> PathBuf {
    home.join(K3S_CONFIG_NAME)
}

pub fn read_k3s_config(home: &Path) -> anyhow::Result<Option<String>> {
    let path = k3s_config_path(home);
    let f = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&path)
    {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
    };
    let meta = f
        .metadata()
        .with_context(|| format!("stat {}", path.display()))?;
    if !meta.file_type().is_file() {
        bail!("{} must be a regular file", path.display());
    }
    let mut bytes = Vec::new();
    f.take((MAX_K3S_CONFIG_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .with_context(|| format!("read {}", path.display()))?;
    if bytes.len() > MAX_K3S_CONFIG_BYTES {
        bail!(
            "{} exceeds maximum size of {MAX_K3S_CONFIG_BYTES} bytes",
            path.display()
        );
    }
    let yaml = String::from_utf8(bytes)
        .with_context(|| format!("{} must be valid UTF-8", path.display()))?;
    Ok(Some(yaml))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct K8sStartSettings {
    pub version: String,
    pub extra_args: Vec<String>,
    pub config_json: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedStart {
    pub msg: K8sMsg,
    pub settings: K8sStartSettings,
}

pub fn prepare_start(home: &Path) -> anyhow::Result<PreparedStart> {
    let cfg = crate::config::Config::load(home)?;
    cfg.validate_k8s_settings()?;
    let version = cfg.k3s_version().to_string();
    let extra_args = cfg.k8s_server_extra_args();
    let config_yaml = read_k3s_config(home)?;
    let config_json = match config_yaml.as_deref() {
        Some(yaml) => Some(
            kat_proto::k3s_config::normalize_k3s_config_yaml(yaml).map_err(anyhow::Error::msg)?,
        ),
        None => None,
    };
    Ok(PreparedStart {
        msg: K8sMsg::Start {
            extra_args: extra_args.clone(),
            config_yaml,
        },
        settings: K8sStartSettings {
            version,
            extra_args,
            config_json,
        },
    })
}

pub fn context_name() -> anyhow::Result<String> {
    Ok(crate::setup::Identity::resolve(None)?.context())
}

pub fn connect(home: &Path) -> anyhow::Result<UnixStream> {
    let path = socket_path(home);
    UnixStream::connect(&path).with_context(|| {
        format!(
            "the VM is not running ({}); start it with `katamaran start`",
            path.display()
        )
    })
}

pub fn connect_handshake(home: &Path) -> anyhow::Result<(UnixStream, u32)> {
    let mut s = connect(home)?;
    let caps = handshake_stream(&mut s)?;
    Ok((s, caps))
}

pub(super) fn hello_msg() -> K8sMsg {
    K8sMsg::Hello {
        version: k8s::PROTOCOL_VERSION,
        capabilities: k8s::CAP_START_CONFIG,
    }
}

pub(super) fn finish_handshake_write(res: io::Result<()>) -> anyhow::Result<()> {
    match res {
        Ok(()) => Ok(()),
        Err(e) if kat_proto::is_handshake_disconnect(&e) => finish_handshake(Ok(None)).map(|_| ()),
        Err(e) => Err(e.into()),
    }
}

pub(super) fn finish_handshake(reply: io::Result<Option<K8sMsg>>) -> anyhow::Result<u32> {
    let msg = match reply {
        Ok(r) => r,
        Err(e) if kat_proto::is_handshake_disconnect(&e) => None,
        Err(e) => return Err(e.into()),
    };
    match msg {
        Some(K8sMsg::HelloAck {
            version,
            capabilities,
        }) => {
            if version != k8s::PROTOCOL_VERSION {
                bail!(
                    "unsupported guest k8s protocol version {version}; expected {}",
                    k8s::PROTOCOL_VERSION
                );
            }
            Ok(capabilities)
        }
        Some(K8sMsg::Error(e)) => bail!("{e}"),
        Some(other) => bail!("unexpected k8s handshake reply {other:?}"),
        None => bail!(
            "the guest closed the Kubernetes connection during handshake (the guest may be outdated: restart the VM to update its initramfs)"
        ),
    }
}

pub(super) fn handshake_stream(s: &mut UnixStream) -> anyhow::Result<u32> {
    finish_handshake_write(k8s::write(&mut *s, &hello_msg()))?;
    finish_handshake(k8s::read(&mut *s))
}

pub fn request(
    home: &Path,
    req: &K8sMsg,
    progress: &mut dyn FnMut(&str),
) -> anyhow::Result<K8sMsg> {
    let (mut s, _) = connect_handshake(home)?;
    request_stream(&mut s, req, progress)
}

pub fn request_stream(
    s: &mut UnixStream,
    req: &K8sMsg,
    progress: &mut dyn FnMut(&str),
) -> anyhow::Result<K8sMsg> {
    k8s::write(&mut *s, req)?;
    read_answer(s, progress)
}

pub fn read_answer(s: &mut UnixStream, progress: &mut dyn FnMut(&str)) -> anyhow::Result<K8sMsg> {
    loop {
        match k8s::read(&mut *s)? {
            Some(K8sMsg::Progress(p)) => progress(&p),
            Some(K8sMsg::Error(e)) => bail!("{e}"),
            Some(m) => return Ok(m),
            None => bail!("the guest closed the Kubernetes connection"),
        }
    }
}

#[cfg(test)]
pub fn read_reset_answer(
    s: &mut UnixStream,
    accepted: &mut bool,
    data_deleted: &mut bool,
    on_data_deleted: &mut dyn FnMut(),
    progress: &mut dyn FnMut(&str),
) -> anyhow::Result<()> {
    let mut terminal = false;
    read_reset_answer_terminal(
        s,
        accepted,
        data_deleted,
        &mut terminal,
        on_data_deleted,
        progress,
    )
}

pub fn read_reset_answer_terminal(
    s: &mut UnixStream,
    accepted: &mut bool,
    data_deleted: &mut bool,
    terminal: &mut bool,
    on_data_deleted: &mut dyn FnMut(),
    progress: &mut dyn FnMut(&str),
) -> anyhow::Result<()> {
    let mut mark_deleted = |deleted: &mut bool| {
        if !*deleted {
            *deleted = true;
            on_data_deleted();
        }
    };
    loop {
        match k8s::read(&mut *s)? {
            Some(K8sMsg::ResetQueued) => {
                if !*data_deleted {
                    *accepted = false;
                }
                progress("queued Kubernetes cluster reset");
            }
            Some(K8sMsg::ResetAccepted) => {
                *accepted = true;
                progress("starting Kubernetes cluster reset");
            }
            Some(K8sMsg::ResetDataCleared) => {
                if !*accepted {
                    bail!("unexpected ResetDataCleared before ResetAccepted");
                }
                mark_deleted(data_deleted);
                progress("cluster data removed");
            }
            Some(K8sMsg::Progress(p)) => {
                progress(&p);
            }
            Some(K8sMsg::Done) => {
                *terminal = true;
                if !*accepted {
                    bail!("guest completed reset without accepting it");
                }
                if !*data_deleted {
                    bail!("guest completed reset without confirming cluster data deletion");
                }
                return Ok(());
            }
            Some(K8sMsg::ResetNotStarted(reason)) => {
                *terminal = true;
                if !*data_deleted {
                    *accepted = false;
                }
                bail!("{reason}");
            }
            Some(K8sMsg::Error(e)) => {
                *terminal = true;
                bail!("{e}");
            }
            Some(other) => bail!("unexpected k8s reset reply {other:?}"),
            None => {
                if !*accepted {
                    bail!(
                        "the guest closed the Kubernetes connection before starting the reset; cluster data was not touched"
                    );
                }
                bail!("the guest closed the Kubernetes connection");
            }
        }
    }
}

pub fn guest_status(home: &Path) -> anyhow::Result<K8sInfo> {
    let mut noop = |_: &str| {};
    match request(home, &K8sMsg::Status, &mut noop)? {
        K8sMsg::StatusInfo(info) => Ok(info),
        other => bail!("unexpected status response {other:?}"),
    }
}

pub fn guest_capabilities(home: &Path) -> anyhow::Result<u32> {
    Ok(connect_handshake(home)?.1)
}

pub fn ensure_start_supported(home: &Path, msg: &K8sMsg) -> anyhow::Result<()> {
    if !msg.is_extended_start() {
        return Ok(());
    }
    let caps = guest_capabilities(home)?;
    if caps & k8s::CAP_START_CONFIG == 0 {
        bail!(
            "the running guest did not report support for custom k8s_disable, k8s_args, or \
             k3s-config.yaml, which usually means its initramfs predates them; update or \
             rebuild the guest initramfs (or clear those settings) and restart the VM"
        );
    }
    Ok(())
}
