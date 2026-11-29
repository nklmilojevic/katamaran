pub(super) use super::cri_config::*;
pub(super) use super::datastore::reset::*;
pub(super) use super::datastore::snapshot::*;
pub(super) use super::datastore::state_db::*;
pub(super) use super::datastore::version::*;
pub(super) use super::images::ctr::*;
pub(super) use super::images::plan::*;
pub(super) use super::images::purge::*;
pub(super) use super::images::sync::*;
pub(super) use super::images::*;
pub(super) use super::proxy::*;
pub(super) use super::server::*;
pub(super) use super::workloads::*;
pub(super) use super::*;
pub(super) use crate::containerd_grpc;
pub(super) use crate::linux::reaper::{
    BoundedOutput, DEFAULT_POST_EXIT_DRAIN, RunBoundedOpts, drain_pipe_capped,
};
pub(super) use crate::linux::service::{DockerStack, Notifier, describe_status};
pub(super) use crate::linux::sys::{ConnGuard, pipe};
pub(super) use crate::oci_rewrite;
pub(super) use kat_proto::k3s_config::normalize_k3s_config_yaml;
pub(super) use std::collections::{BTreeSet, HashMap};
pub(super) use std::io::{BufRead, BufReader, Read, Write};
pub(super) use std::os::unix::fs::PermissionsExt;
pub(super) use std::path::PathBuf;
pub(super) use std::process::{Command, Stdio};
pub(super) use std::sync::mpsc::{self, Receiver};

mod cri_proxy;
mod datastore;
mod images;
mod reset;

fn temp_dir(name: &str) -> PathBuf {
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("kat-init-k8s-{name}-{}-{seq}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn ctr_img(digest: &str, platforms: &str, labels: &[(&str, &str)]) -> CtrImage {
    CtrImage {
        digest: digest.into(),
        platforms: Some(platforms.into()),
        labels: labels
            .iter()
            .map(|&(k, v)| (k.to_string(), v.to_string()))
            .collect(),
    }
}

struct TempDirGuard(PathBuf);
impl TempDirGuard {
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
}
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
