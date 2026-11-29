use std::fs::{self, File};
use std::io;
use std::net::TcpStream;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use kat_proto::Msg;
use kat_proto::k3s_config::normalize_k3s_config_yaml;
use kat_proto::k8s::{self, K8sInfo, K8sMsg};

use crate::linux::reaper::{Reaper, RunBoundedOpts};
use crate::linux::service::{CONTAINERD_SOCKET, describe_status};
use crate::linux::sys;

use super::datastore::ensure_no_pending_boot_migration;
use super::datastore::snapshot::{
    restore_data_version, restore_server_version_stamp, rollback_versions_if_untouched,
    snapshot_datastore,
};
use super::datastore::state_db::state_db_probe;
use super::datastore::version::{
    MarkerFile, check_datastore_compatible_with, publish_version_files, read_marker_file,
    read_trimmed_file, server_db_dir_exists, server_version_stamp, stamp_new_datastore,
    validate_k3s_release_tag,
};
use super::images::spawn_image_sync;
use super::proxy::{spawn_api_proxy, spawn_service_port_watcher};
use super::workloads::{stop_k8s_workloads, stop_k8s_workloads_with_progress};
use super::{
    ACTIVE, API_ADDR, API_PORT, BIN, DATA_DIR, DATA_VERSION_FILE, FORWARDED, K3S_CONFIG_PATH, K8s,
    KUBECONFIG, KUBECONFIG_MODE, KUBELET_DIR, LOG_FILE, PATH, READY_TIMEOUT, ROOT, Running,
    SHUTDOWN_K3S_STOP_TIMEOUT, SHUTTING_DOWN, STOP_TIMEOUT, VERSION_FILE,
    check_running_settings_match, ensure_no_unreaped_k3s, ensure_symlink, log, note_unreaped_k3s,
    write_atomic, write_atomic_mode,
};

impl K8s {
    pub(super) fn start_inner(
        self: &Arc<Self>,
        conn: &mut UnixStream,
        extra_args: &[String],
        config_yaml: Option<&str>,
    ) -> Result<K8sInfo, String> {
        if SHUTTING_DOWN.load(Ordering::SeqCst) {
            return Err("aborted: VM is shutting down".into());
        }
        let _guard = self.op_lock.lock().unwrap_or_else(PoisonError::into_inner);
        if SHUTTING_DOWN.load(Ordering::SeqCst) {
            return Err("aborted: VM is shutting down".into());
        }
        ensure_no_unreaped_k3s()?;
        ensure_no_pending_boot_migration()?;
        // Validate extra_args and normalize config_yaml before checking
        // already-running state so invalid inputs always return their
        // validation error and the running-settings comparison uses canonical
        // JSON (comment-only YAML edits match).
        let server_args = build_k3s_server_args(extra_args)?;
        // k3s reads a canonical JSON rewrite of the host YAML, never the raw
        // file; see `kat_proto::k3s_config` for the accepted subset and why.
        let managed_config = match config_yaml {
            Some(yaml) => Some(normalize_k3s_config_yaml(yaml)?),
            None => None,
        };
        {
            let st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if st.phase == "running" && st.api_ready {
                // Never report success while silently ignoring new settings.
                let cmp = match st.running.as_ref() {
                    Some(r) => {
                        check_running_settings_match(&r.settings, extra_args, managed_config.as_deref())
                    }
                    None => Err(
                        "Kubernetes is already running with different k8s_disable, k8s_args or k3s-config.yaml settings; run `kat k8s stop` and start it again to apply them"
                            .into(),
                    ),
                };
                drop(st);
                cmp?;
                return Ok(self.info());
            }
        }
        if !Path::new(BIN).is_file() {
            return Err("k3s binary is not installed".into());
        }
        let installed_version = read_trimmed_file(Path::new(VERSION_FILE))?.ok_or_else(|| {
            "k3s installation is incomplete (missing version marker); restart Kubernetes to reinstall"
                .to_string()
        })?;
        // Never copy a malformed tag into the datastore's version files.
        validate_k3s_release_tag(&installed_version).map_err(|e| {
            format!(
                "installed k3s has an invalid version marker ({e}); restart Kubernetes to reinstall"
            )
        })?;
        check_datastore_compatible_with(
            Path::new(DATA_DIR),
            Path::new(DATA_VERSION_FILE),
            &installed_version,
            &state_db_probe(),
            |cmd| self.run_sqlite_cmd(cmd),
        )?;
        if managed_config.is_some() {
            reject_managed_config_dropins(Path::new(K3S_CONFIG_PATH))?;
        }
        let _ = k8s::write(
            &mut *conn,
            &K8sMsg::Progress("preparing k3s environment".into()),
        );
        prepare_dirs_and_sysctls(&self.reaper)?;
        sync_k3s_config(Path::new(K3S_CONFIG_PATH), managed_config.as_deref())?;
        self.activate_containerd_cri(conn)?;
        if SHUTTING_DOWN.load(Ordering::SeqCst) {
            return Err("aborted: VM is shutting down".into());
        }

        if !extra_args.is_empty() || config_yaml.is_some() {
            log(&format!(
                "starting k3s with {} extra arg(s){}",
                extra_args.len(),
                if config_yaml.is_some() {
                    format!(" and {K3S_CONFIG_PATH}")
                } else {
                    String::new()
                }
            ));
        }

        let _ = k8s::write(&mut *conn, &K8sMsg::Progress("starting k3s server".into()));
        sys::mkdir("/var/log").map_err(|e| format!("mkdir /var/log: {e}"))?;
        let log_file = File::options()
            .create(true)
            .append(true)
            .open(LOG_FILE)
            .map_err(|e| format!("open {LOG_FILE}: {e}"))?;

        let mut cmd = Command::new(BIN);
        cmd.args(&server_args)
            .env("PATH", PATH)
            .stdin(Stdio::null())
            .stdout(log_file.try_clone().map_err(|e| e.to_string())?)
            .stderr(log_file);
        configure_k3s_config_env(
            &mut cmd,
            config_yaml.is_some().then_some(Path::new(K3S_CONFIG_PATH)),
        );

        let prev_data_version = match read_marker_file(Path::new(DATA_VERSION_FILE))? {
            MarkerFile::Present(v) => Some(v),
            MarkerFile::Missing | MarkerFile::Empty | MarkerFile::NonRegular => None,
        };
        let wrote_data_version = prev_data_version.as_deref() != Some(installed_version.as_str());
        let prev_stamp = match read_marker_file(&server_version_stamp(Path::new(DATA_DIR)))? {
            MarkerFile::Present(v) => Some(v),
            MarkerFile::Missing | MarkerFile::Empty | MarkerFile::NonRegular => None,
        };
        let server_db_existed = server_db_dir_exists(Path::new(DATA_DIR))?;
        let wrote_stamp =
            server_db_existed && prev_stamp.as_deref() != Some(installed_version.as_str());
        // A fresh datastore has no `server/db/` to stamp before launch; stamp it as
        // soon as k3s creates the directory so even a backup taken after the very
        // first shutdown carries the version.
        let mut fresh_stamp_pending = !server_db_existed;
        let stamp_fresh_datastore = |pending: &mut bool| {
            stamp_new_datastore(Path::new(DATA_DIR), &installed_version, pending);
        };
        // Put each version file back exactly as it was (removing ones that did not exist).
        let restore_versions = || {
            if wrote_data_version {
                restore_data_version(Path::new(DATA_VERSION_FILE), prev_data_version.as_deref());
            }
            if wrote_stamp {
                restore_server_version_stamp(Path::new(DATA_DIR), prev_stamp.as_deref());
            }
        };
        let before_datastore = if wrote_data_version || wrote_stamp {
            match snapshot_datastore(Path::new(DATA_DIR)) {
                Ok(snap) => Some(snap),
                Err(e) => {
                    log(&format!(
                        "snapshot {DATA_DIR} before starting k3s: {e}; \
                         startup failure will keep updated version marker"
                    ));
                    None
                }
            }
        } else {
            None
        };
        publish_version_files(
            Path::new(DATA_DIR),
            Path::new(DATA_VERSION_FILE),
            &installed_version,
            wrote_data_version,
            wrote_stamp,
            write_atomic,
            restore_versions,
        )?;
        if let Err(e) = enable_bridge_netfilter() {
            restore_versions();
            return Err(e);
        }
        // Mark active before spawning k3s so ports::watch ignores internal
        // control-plane ports (e.g. 6443) from the moment k3s binds them.
        ACTIVE.store(true, Ordering::SeqCst);
        let (target, pgrp, status_rx) = match self.reaper.spawn_pidfd_pgrp(&mut cmd) {
            Ok(v) => v,
            Err(e) => {
                ACTIVE.store(false, Ordering::SeqCst);
                restore_versions();
                restore_bridge_netfilter();
                return Err(format!("spawn k3s: {e}"));
            }
        };
        let pid = pgrp.id();
        let target = Arc::new(target);
        let exited = Arc::new(Mutex::new(None));
        let (exit_tx, exit_rx) = mpsc::channel();
        let sync_stop = Arc::new(AtomicBool::new(false));

        let my_gen = {
            let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            st.generation += 1;
            st.phase = "starting".into();
            st.api_ready = false;
            st.error.clear();
            st.running = Some(Running {
                pid,
                target: Arc::clone(&target),
                settings: (extra_args.to_vec(), managed_config),
                exit_rx,
                exited: exited.clone(),
                sync_stop: sync_stop.clone(),
                proxy_thread: None,
            });
            st.generation
        };

        // Watch process exit asynchronously so crashes are reported to the host.
        {
            let svc_ref = Arc::clone(self);
            let exited2 = exited.clone();
            let sync_stop2 = sync_stop.clone();
            let status_rx_slot = Arc::new(Mutex::new(Some(status_rx)));
            let status_rx_watch = Arc::clone(&status_rx_slot);
            if let Err(e) = thread::Builder::new()
                .name("k3s-watch".into())
                .spawn(move || {
                    let rx = status_rx_watch
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .take();
                    if let Some(rx) = rx
                        && let Ok(status) = rx.recv()
                    {
                        *exited2.lock().unwrap_or_else(PoisonError::into_inner) = Some(status);
                        sync_stop2.store(true, Ordering::SeqCst);
                        let _ = exit_tx.send(());
                        // Serialize crash cleanup with start_inner/stop_inner so a
                        // replacement cluster cannot launch while this watcher is
                        // tearing down workloads or restoring sysctls. Safe against
                        // deadlock because exited2 and exit_tx were signaled above.
                        let _op = svc_ref
                            .op_lock
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        let (crashed, running) = {
                            let mut st =
                                svc_ref.state.lock().unwrap_or_else(PoisonError::into_inner);
                            // Ignore stale watchers or startup exits already handled
                            // by start_inner/stop_inner.
                            if st.generation != my_gen || st.phase != "running" {
                                return;
                            }
                            let msg = format!("k3s {}", describe_status(status));
                            st.phase = "failed".into();
                            st.api_ready = false;
                            st.error = msg.clone();
                            (msg, st.running.take())
                        };
                        if let Some(mut r) = running
                            && let Some(t) = r.proxy_thread.take()
                        {
                            let _ = t.join();
                        }
                        stop_k8s_workloads(&svc_ref.reaper);
                        ACTIVE.store(false, Ordering::SeqCst);
                        FORWARDED
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .clear();
                        restore_bridge_netfilter();
                        svc_ref.notifier.failed("k8s", crashed);
                    }
                })
            {
                let err = format!("spawn k3s-watch: {e}");
                sync_stop.store(true, Ordering::SeqCst);
                self.reaper.signal_target(&target, libc::SIGTERM);
                let rx = status_rx_slot
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take();
                let reaped = match rx {
                    Some(rx) => {
                        if rx.recv_timeout(STOP_TIMEOUT).is_ok() {
                            true
                        } else {
                            log(
                                "k3s did not stop in time after k3s-watch spawn failure, killing it",
                            );
                            self.reaper.signal_target(&target, libc::SIGKILL);
                            let done = rx.recv_timeout(Duration::from_secs(3)).is_ok();
                            if !done {
                                // Keep the reaper's own exit channel for this child.
                                note_unreaped_k3s(pid, move || rx.try_recv().is_ok());
                            }
                            done
                        }
                    }
                    None => {
                        note_unreaped_k3s(pid, || false);
                        false
                    }
                };
                if reaped {
                    stop_k8s_workloads(&self.reaper);
                    {
                        rollback_versions_if_untouched(
                            Path::new(DATA_DIR),
                            before_datastore.as_ref(),
                            restore_versions,
                        );
                    }
                    ACTIVE.store(false, Ordering::SeqCst);
                    FORWARDED
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .clear();
                    restore_bridge_netfilter();
                } else {
                    log(&format!(
                        "k3s pid {pid} did not exit after SIGKILL; skipping workload teardown"
                    ));
                }
                let final_err = if reaped {
                    err
                } else {
                    format!("{err} (k3s pid {pid} did not exit within timeout)")
                };
                let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                if st.generation == my_gen {
                    st.phase = "failed".into();
                    st.api_ready = false;
                    st.error = final_err.clone();
                    if reaped {
                        st.running = None;
                    }
                }
                return Err(final_err);
            }
        }

        let abort_for_shutdown = || -> Result<K8sInfo, String> {
            let err = "aborted: VM is shutting down".to_string();
            let running = {
                let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                st.phase = "stopping".into();
                st.api_ready = false;
                st.running.take()
            };
            let reaped = running.is_none_or(|r| terminate_running(&self.reaper, r));
            stop_k8s_workloads(&self.reaper);
            if reaped {
                rollback_versions_if_untouched(
                    Path::new(DATA_DIR),
                    before_datastore.as_ref(),
                    restore_versions,
                );
            }
            ACTIVE.store(false, Ordering::SeqCst);
            FORWARDED
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clear();
            restore_bridge_netfilter();
            let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if st.generation == my_gen {
                st.phase = "stopped".into();
                st.api_ready = false;
                st.error.clear();
            }
            Err(err)
        };

        let cleanup_startup_exit = |status: i32| -> Result<K8sInfo, String> {
            let err = format!(
                "k3s exited during startup ({}); see {LOG_FILE}",
                describe_status(status)
            );
            stop_k8s_workloads(&self.reaper);
            rollback_versions_if_untouched(
                Path::new(DATA_DIR),
                before_datastore.as_ref(),
                restore_versions,
            );
            let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if st.generation == my_gen {
                st.phase = "failed".into();
                st.api_ready = false;
                st.error = err.clone();
                st.running = None;
            }
            ACTIVE.store(false, Ordering::SeqCst);
            FORWARDED
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clear();
            restore_bridge_netfilter();
            Err(err)
        };

        // Stop a running-but-unready k3s and fail the start. Marks stopping first so
        // the exit watcher does not race us, then reaps k3s and cleans up workloads
        // before restoring sysctls.
        let fail_running_startup = |err: String| -> Result<K8sInfo, String> {
            let running = {
                let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                st.phase = "stopping".into();
                st.api_ready = false;
                st.running.take()
            };
            let reaped = running.is_none_or(|r| terminate_running(&self.reaper, r));
            stop_k8s_workloads(&self.reaper);
            if reaped {
                rollback_versions_if_untouched(
                    Path::new(DATA_DIR),
                    before_datastore.as_ref(),
                    restore_versions,
                );
            }
            ACTIVE.store(false, Ordering::SeqCst);
            FORWARDED
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clear();
            restore_bridge_netfilter();
            let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if st.generation == my_gen {
                st.phase = "failed".into();
                st.error = err.clone();
            }
            Err(err)
        };

        let _ = k8s::write(
            &mut *conn,
            &K8sMsg::Progress("waiting for Kubernetes API server".into()),
        );
        let deadline = Instant::now() + READY_TIMEOUT;
        loop {
            stamp_fresh_datastore(&mut fresh_stamp_pending);
            if SHUTTING_DOWN.load(Ordering::SeqCst) {
                return abort_for_shutdown();
            }
            if let Some(status) = *exited.lock().unwrap_or_else(PoisonError::into_inner) {
                return cleanup_startup_exit(status);
            }
            if api_is_ready(&self.reaper) {
                break;
            }
            if Instant::now() >= deadline {
                return fail_running_startup(format!(
                    "Kubernetes API not ready after {}s; see {LOG_FILE}",
                    READY_TIMEOUT.as_secs()
                ));
            }
            thread::sleep(Duration::from_millis(250));
        }

        if SHUTTING_DOWN.load(Ordering::SeqCst) {
            return abort_for_shutdown();
        }
        // Never report a cluster ready without its datastore version stamp: k3s's
        // SQLite datastore lives in server/db/, so it must exist once the API is up.
        stamp_fresh_datastore(&mut fresh_stamp_pending);
        if fresh_stamp_pending {
            return fail_running_startup(format!(
                "could not record the k3s version in {}; stopped Kubernetes \
                 (see {LOG_FILE} and the kat-init log)",
                server_version_stamp(Path::new(DATA_DIR)).display()
            ));
        }
        {
            let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(status) = *exited.lock().unwrap_or_else(PoisonError::into_inner) {
                drop(st);
                return cleanup_startup_exit(status);
            }
            st.phase = "running".into();
            st.api_ready = true;
            st.error.clear();
        }
        self.notifier.send(&Msg::ServiceReady {
            name: "k8s".into(),
            at_ns: sys::boottime_ns(),
        });

        // Start background Docker -> k8s.io image mirror, kubectl proxy, and Service port watcher.
        spawn_image_sync(self.reaper.clone(), sync_stop.clone());
        let proxy_thread = spawn_api_proxy(self.reaper.clone(), sync_stop.clone());
        if let Some(t) = proxy_thread {
            let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if st.generation == my_gen
                && let Some(r) = st.running.as_mut()
            {
                r.proxy_thread = Some(t);
            }
        }
        spawn_service_port_watcher(Arc::clone(self), my_gen, sync_stop);
        log("k3s is ready");
        Ok(self.info())
    }

    pub(super) fn stop_inner(&self, conn: Option<&mut UnixStream>) -> Result<(), String> {
        let _guard = self.op_lock.lock().unwrap_or_else(PoisonError::into_inner);
        self.stop_locked(conn)
    }

    /// Caller must hold `self.op_lock`.
    fn stop_locked(&self, conn: Option<&mut UnixStream>) -> Result<(), String> {
        match conn {
            Some(c) => self.stop_locked_with_progress(&mut |m| {
                let _ = k8s::write(&mut *c, &K8sMsg::Progress(m.into()));
            }),
            None => self.stop_locked_with_progress(&mut |_| {}),
        }
    }

    pub(super) fn stop_locked_with_progress(
        &self,
        progress: &mut dyn FnMut(&str),
    ) -> Result<(), String> {
        let (running, needs_cleanup) = {
            let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let needs_cleanup = st.running.is_some() || st.phase != "stopped";
            if !needs_cleanup {
                st.api_ready = false;
                ACTIVE.store(false, Ordering::SeqCst);
                return Ok(());
            }
            st.phase = "stopping".into();
            st.api_ready = false;
            (st.running.take(), needs_cleanup)
        };
        progress("stopping k3s");
        if let Some(r) = running {
            let _ = terminate_running(&self.reaper, r);
        }
        if needs_cleanup {
            stop_k8s_workloads_with_progress(&self.reaper, progress);
        }
        ACTIVE.store(false, Ordering::SeqCst);
        FORWARDED
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        restore_bridge_netfilter();
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        st.phase = "stopped".into();
        st.api_ready = false;
        st.error.clear();
        log("k3s stopped");
        Ok(())
    }
}

pub(super) fn reject_managed_config_dropins(config_path: &Path) -> Result<(), String> {
    let dir = PathBuf::from(format!("{}.d", config_path.display()));
    match fs::symlink_metadata(&dir) {
        Ok(_) => Err(format!(
            "{} exists, but katamaran does not support k3s config drop-ins next to its managed config; remove it and put the settings in ~/.katamaran/k3s-config.yaml",
            dir.display()
        )),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("stat {}: {e}", dir.display())),
    }
}

pub(super) fn configure_k3s_config_env(cmd: &mut Command, managed_config: Option<&Path>) {
    if let Some(path) = managed_config {
        cmd.env("K3S_CONFIG_FILE", path);
    } else {
        cmd.env_remove("K3S_CONFIG_FILE");
    }
}

pub(super) fn build_k3s_server_args(extra_args: &[String]) -> Result<Vec<String>, String> {
    k8s::validate_k3s_extra_args(extra_args)?;
    let mut args = vec![
        "server".to_string(),
        format!("--container-runtime-endpoint=unix://{CONTAINERD_SOCKET}"),
        format!("--data-dir={DATA_DIR}"),
        format!("--write-kubeconfig={KUBECONFIG}"),
        format!("--write-kubeconfig-mode={KUBECONFIG_MODE}"),
        "--node-name=katamaran".to_string(),
        "--flannel-backend=host-gw".to_string(),
        "--cluster-cidr=10.42.0.0/16".to_string(),
        "--service-cidr=10.43.0.0/16".to_string(),
        "--cluster-dns=10.43.0.10".to_string(),
        "--tls-san=127.0.0.1".to_string(),
        "--tls-san=localhost".to_string(),
        "--tls-san=katamaran".to_string(),
        "--tls-san=k8s.kat.local".to_string(),
        format!("--https-listen-port={API_PORT}"),
        "--kubelet-arg=fail-swap-on=false".to_string(),
        format!("--kubelet-arg=root-dir={KUBELET_DIR}"),
        "--kube-proxy-arg=proxy-mode=nftables".to_string(),
    ];
    args.extend(extra_args.iter().cloned());
    Ok(args)
}

pub(super) fn sync_k3s_config(path: &Path, config_yaml: Option<&str>) -> Result<(), String> {
    match config_yaml {
        Some(yaml) => {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent)
                    .map_err(|e| format!("create {}: {e}", parent.display()))?;
            }
            write_atomic_mode(path, yaml.as_bytes(), 0o600)?;
        }
        None => match fs::remove_file(path) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("remove {}: {e}", path.display())),
        },
    }
    Ok(())
}

fn prepare_dirs_and_sysctls(_reaper: &Reaper) -> Result<(), String> {
    fs::create_dir_all(ROOT).map_err(|e| format!("create {ROOT}: {e}"))?;
    if !Path::new(DATA_DIR).exists() {
        fs::create_dir_all(DATA_DIR).map_err(|e| format!("create {DATA_DIR}: {e}"))?;
    }
    let cni_conf_target = format!("{DATA_DIR}/agent/etc/cni/net.d");
    fs::create_dir_all(&cni_conf_target).map_err(|e| format!("create {cni_conf_target}: {e}"))?;
    ensure_symlink("/etc/cni/net.d", &cni_conf_target)?;
    ensure_symlink("/opt/cni/bin", &format!("{DATA_DIR}/data/current/bin"))?;

    Ok(())
}

pub(super) const BRIDGE_NF_SYSCTLS: [&str; 2] = [
    "/proc/sys/net/bridge/bridge-nf-call-iptables",
    "/proc/sys/net/bridge/bridge-nf-call-ip6tables",
];
static SAVED_BRIDGE_NF: Mutex<Option<[Option<String>; 2]>> = Mutex::new(None);

fn enable_bridge_netfilter() -> Result<(), String> {
    let mut saved = SAVED_BRIDGE_NF
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let prev = match *saved {
        Some(ref p) => p.clone(),
        None => {
            let p = [
                fs::read_to_string(BRIDGE_NF_SYSCTLS[0]).ok(),
                fs::read_to_string(BRIDGE_NF_SYSCTLS[1]).ok(),
            ];
            *saved = Some(p.clone());
            p
        }
    };
    for (i, path) in BRIDGE_NF_SYSCTLS.iter().enumerate() {
        if let Err(e) = fs::write(path, "1\n") {
            for j in (0..i).rev() {
                if let Some(ref v) = prev[j]
                    && let Err(re) = fs::write(BRIDGE_NF_SYSCTLS[j], v)
                {
                    log(&format!("rollback {}: {re}", BRIDGE_NF_SYSCTLS[j]));
                }
            }
            *saved = None;
            return Err(format!("enable {path}: {e}"));
        }
    }
    Ok(())
}

fn restore_bridge_netfilter() {
    let Some(prev) = SAVED_BRIDGE_NF
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
    else {
        return;
    };
    for (path, val) in BRIDGE_NF_SYSCTLS.iter().zip(prev) {
        if let Some(v) = val
            && let Err(e) = fs::write(path, v)
        {
            log(&format!("restore {path}: {e}"));
        }
    }
}

fn terminate_running(reaper: &Reaper, mut r: Running) -> bool {
    r.sync_stop.store(true, Ordering::SeqCst);
    let reaped = if r
        .exited
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .is_some()
    {
        true
    } else {
        reaper.signal_target(&r.target, libc::SIGTERM);
        let grace = if SHUTTING_DOWN.load(Ordering::SeqCst) {
            SHUTDOWN_K3S_STOP_TIMEOUT
        } else {
            STOP_TIMEOUT
        };
        if r.exit_rx.recv_timeout(grace).is_ok() {
            true
        } else {
            log("k3s did not stop in time, killing it");
            reaper.signal_target(&r.target, libc::SIGKILL);
            r.exit_rx.recv_timeout(Duration::from_secs(3)).is_ok()
        }
    };
    if !reaped {
        // The k3s-watch thread records the reaper's exit status in `exited`.
        let exited = Arc::clone(&r.exited);
        note_unreaped_k3s(r.pid, move || {
            exited
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some()
        });
    }
    if let Some(t) = r.proxy_thread.take() {
        let _ = t.join();
    }
    reaped
}

/// True once the kubeconfig exists, the API port accepts TCP connections, and
/// `kubectl get serviceaccount default` succeeds.
fn api_is_ready(reaper: &Reaper) -> bool {
    if !Path::new(KUBECONFIG).is_file() {
        return false;
    }
    let Ok(addr) = API_ADDR.parse() else {
        return false;
    };
    if TcpStream::connect_timeout(&addr, Duration::from_secs(1)).is_err() {
        return false;
    }
    let mut cmd = Command::new(BIN);
    cmd.args([
        "kubectl",
        "--kubeconfig",
        KUBECONFIG,
        "get",
        "serviceaccount",
        "default",
        "-n",
        "default",
    ]);
    reaper
        .run_bounded(&mut cmd, RunBoundedOpts::combined(Duration::from_secs(5)))
        .is_ok_and(|out| out.code == 0)
}

pub(super) fn read_kubeconfig() -> Result<String, String> {
    fs::read_to_string(KUBECONFIG).map_err(|e| format!("read {KUBECONFIG}: {e}"))
}
