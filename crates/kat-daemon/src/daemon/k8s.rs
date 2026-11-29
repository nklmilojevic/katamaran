use super::*;

impl Daemon {
    pub(super) fn k8s_status(&self, enabled: bool) -> K8sStatus {
        let (
            state,
            installed,
            version,
            api_port,
            proxy_socket,
            kubeconfig,
            dns_port,
            dns_isolated,
            error,
        ) = {
            let k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
            let dns_port = k.dns.as_ref().map(|d| d.port);
            let dns_isolated = k.dns.as_ref().is_some_and(|d| d.isolated);
            let proxy_socket = k
                .api_proxy
                .as_ref()
                .filter(|_| k.state == "running")
                .and_then(|p| p.rest_socket())
                .map(Path::to_path_buf);
            (
                k.state.clone(),
                k.installed,
                k.version.clone(),
                k.api_proxy.as_ref().map(|p| p.port),
                proxy_socket,
                k.kubeconfig.clone(),
                dns_port,
                dns_isolated,
                k.error.clone(),
            )
        };
        let context = self.kube_context_name().unwrap_or_default();
        let dns_installed = !dns_isolated && crate::k8s::dns_resolver_installed(dns_port);
        K8sStatus {
            enabled,
            state,
            installed,
            version,
            api_port,
            proxy_socket,
            context,
            kubeconfig,
            dns_domain: crate::k8s::DNS_DOMAIN.into(),
            dns_port,
            dns_installed,
            dns_isolated,
            error,
        }
    }

    fn persist_k8s_enabled(&self, enabled: bool) -> anyhow::Result<()> {
        let _cfg_guard = self.config_lock.lock().unwrap_or_else(|e| e.into_inner());
        let _cfg_file_lock = crate::config::lock_config(&self.home)?;
        let mut cfg = Config::load(&self.home)?;
        if cfg.kubernetes != enabled {
            cfg.kubernetes = enabled;
            cfg.save(&self.home)?;
        }
        Ok(())
    }

    pub(super) fn wait_for_docker_ready(
        self: &Arc<Self>,
        allow_start_vm: bool,
    ) -> Result<(), RpcError> {
        self.wait_for_docker_ready_with_progress(allow_start_vm, &mut |_| {})
    }

    fn wait_for_docker_ready_with_progress(
        self: &Arc<Self>,
        allow_start_vm: bool,
        progress: &mut dyn FnMut(&str),
    ) -> Result<(), RpcError> {
        let failed = |m: String| RpcError::new(api::FAILED, m);
        {
            let g = self.lock();
            if g.state == VmState::Stopped || g.state == VmState::Error {
                if !allow_start_vm {
                    return Err(failed("the VM is not running".into()));
                }
                drop(g);
                progress("starting VM");
                self.start().map_err(failed)?;
            }
        }
        let deadline = Instant::now() + Duration::from_secs(180);
        let mut last_beat = Instant::now();
        let mut g = self.lock();
        loop {
            if g.state == VmState::Error
                || g.state == VmState::Stopped
                || g.state == VmState::Stopping
            {
                return Err(failed(g.error.clone().unwrap_or_else(|| {
                    "the VM stopped before Kubernetes could start".into()
                })));
            }
            if let Some(r) = g.run.as_ref() {
                if r.docker == DockerState::Ready {
                    return Ok(());
                }
                if r.docker == DockerState::Failed {
                    return Err(failed(
                        r.problem
                            .clone()
                            .unwrap_or_else(|| "Docker failed to start".into()),
                    ));
                }
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(failed("timed out waiting for the VM to start".into()));
            }
            let step = left.min(PROGRESS_HEARTBEAT_INTERVAL);
            g = self
                .changed
                .wait_timeout(g, step)
                .unwrap_or_else(|e| e.into_inner())
                .0;
            if Instant::now() < deadline && last_beat.elapsed() >= PROGRESS_HEARTBEAT_INTERVAL {
                drop(g);
                progress("waiting for VM and Docker");
                last_beat = Instant::now();
                g = self.lock();
            }
        }
    }

    pub(super) fn lock_k8s_op_with_progress(
        &self,
        progress: &mut dyn FnMut(&str),
    ) -> Result<MutexGuard<'_, ()>, RpcError> {
        const K8S_OP_WAIT_TIMEOUT: Duration = Duration::from_secs(300);
        self.lock_k8s_op_with_timeout(K8S_OP_WAIT_TIMEOUT, self.heartbeat_interval(), progress)
    }

    pub(super) fn lock_k8s_op_with_timeout(
        &self,
        timeout: Duration,
        heartbeat: Duration,
        progress: &mut dyn FnMut(&str),
    ) -> Result<MutexGuard<'_, ()>, RpcError> {
        let deadline = Instant::now() + timeout;
        let mut last_beat: Option<Instant> = None;
        loop {
            match self.k8s_op.try_lock() {
                Ok(g) => return Ok(g),
                Err(std::sync::TryLockError::Poisoned(e)) => return Ok(e.into_inner()),
                Err(std::sync::TryLockError::WouldBlock) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return Err(RpcError::new(
                            api::FAILED,
                            "timed out waiting for active Kubernetes operation",
                        ));
                    }
                    if last_beat.is_none_or(|t| t.elapsed() >= heartbeat) {
                        progress("waiting for active Kubernetes operation");
                        last_beat = Some(Instant::now());
                    }
                    thread::sleep(left.min(heartbeat).min(Duration::from_millis(100)));
                }
            }
        }
    }

    pub(super) fn k8s_start(
        self: &Arc<Self>,
        progress: &mut dyn FnMut(&str),
    ) -> Result<K8sStatus, RpcError> {
        self.k8s_start_inner(true, false, true, progress)
    }

    pub(super) fn k8s_start_inner(
        self: &Arc<Self>,
        persist_enabled: bool,
        only_if_config_enabled: bool,
        allow_start_vm: bool,
        progress: &mut dyn FnMut(&str),
    ) -> Result<K8sStatus, RpcError> {
        let _op = self.k8s_op.lock().unwrap_or_else(|e| e.into_inner());
        let failed = |m: String| RpcError::new(api::FAILED, m);
        if only_if_config_enabled && !Config::load(&self.home).is_ok_and(|c| c.kubernetes) {
            return Ok(self.k8s_status(false));
        }
        progress("ensuring VM is running");
        self.wait_for_docker_ready(allow_start_vm)?;
        if only_if_config_enabled && !Config::load(&self.home).is_ok_and(|c| c.kubernetes) {
            return Ok(self.k8s_status(false));
        }

        let (vm_gen, k8s_epoch, already_running_settings) = {
            let g = self.lock();
            if g.state != VmState::Running {
                return Err(failed("the VM is no longer running".into()));
            }
            let mut k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
            if k.state == "running" && k.api_proxy.is_some() {
                (g.generation, k.epoch, Some(k.started_settings.clone()))
            } else {
                k.state = "starting".into();
                k.error = None;
                (g.generation, k.epoch, None)
            }
        };
        if let Some(started) = already_running_settings {
            // Never report success while silently ignoring changed or invalid settings.
            let prepared =
                crate::k8s::prepare_start(&self.home).map_err(|e| failed(format!("{e:#}")))?;
            if started.as_ref() != Some(&prepared.settings) {
                return Err(failed(
                    "Kubernetes is already running with different k8s_version, k8s_disable, k8s_args or k3s-config.yaml settings; run `kat k8s stop` and start it again to apply them"
                        .into(),
                ));
            }
            if persist_enabled {
                self.persist_k8s_enabled(true)
                    .map_err(|e| failed(format!("{e:#}")))?;
            }
            return Ok(self.k8s_status(true));
        }

        let mut guest_started = false;
        let mut kubeconfig_merged = false;
        let res = (|| -> anyhow::Result<(
            kat_proto::k8s::K8sInfo,
            crate::k8s::ApiProxy,
            crate::k8s::DnsServer,
            PathBuf,
            crate::k8s::K8sStartSettings,
        )> {
            // Validate config.toml and k3s-config.yaml and check guest support
            // before downloading and installing k3s (the VM is already up here).
            let prepared = crate::k8s::prepare_start(&self.home)?;
            crate::k8s::ensure_start_supported(&self.home, &prepared.msg)?;
            crate::k8s::ensure_installed(&self.home, &prepared.settings.version, progress)?;
            let info = match crate::k8s::request(&self.home, &prepared.msg, progress)? {
                kat_proto::k8s::K8sMsg::StatusInfo(info) => info,
                other => anyhow::bail!("unexpected k8s start reply {other:?}"),
            };
            guest_started = true;
            let proxy = crate::k8s::ApiProxy::start(&self.home)
                .context("start Kubernetes API proxy")?;
            let dns = crate::k8s::DnsServer::start()
                .context("start Kubernetes DNS responder")?;
            let raw_kc = match crate::k8s::request(
                &self.home,
                &kat_proto::k8s::K8sMsg::Kubeconfig,
                progress,
            )? {
                kat_proto::k8s::K8sMsg::KubeconfigData(yaml) => yaml,
                other => anyhow::bail!("unexpected kubeconfig reply {other:?}"),
            };
            progress("updating ~/.kube/config");
            let kc_path = crate::k8s::write_and_merge_kubeconfig(&self.home, &raw_kc, proxy.port)?;
            kubeconfig_merged = true;
            Ok((info, proxy, dns, kc_path, prepared.settings))
        })();

        let is_fresh = |g: &Inner, k: &K8sRuntime| {
            g.state == VmState::Running && g.generation == vm_gen && k.epoch == k8s_epoch
        };

        let cleanup_kubeconfig = |merged: bool| {
            // Caller holds `self.k8s_op`, so no newer start can run concurrently;
            // double-check state != "running" before removing the merged user context.
            let can_remove_user =
                merged && self.k8s.lock().unwrap_or_else(|e| e.into_inner()).state != "running";
            if can_remove_user {
                if let Ok(ctx) = self.kube_context_name() {
                    if let Err(re) = self.remove_kubeconfig(&ctx) {
                        dlog!("k8s rollback remove kubeconfig failed: {re:#}");
                    }
                } else {
                    let _ = fs::remove_file(crate::k8s::kubeconfig_path(&self.home));
                }
            } else {
                let _ = fs::remove_file(crate::k8s::kubeconfig_path(&self.home));
            }
        };

        let e = match res {
            Ok((info, proxy, dns, kc_path, started_settings)) => {
                let stale = {
                    let g = self.lock();
                    let k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
                    !is_fresh(&g, &k)
                };
                if stale {
                    drop(proxy);
                    drop(dns);
                    cleanup_kubeconfig(kubeconfig_merged);
                    return Err(failed(
                        "Kubernetes start was superseded by a VM state change".into(),
                    ));
                }
                if persist_enabled && let Err(e) = self.persist_k8s_enabled(true) {
                    drop(proxy);
                    drop(dns);
                    e
                } else {
                    let g = self.lock();
                    let mut k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
                    if !is_fresh(&g, &k) {
                        drop(k);
                        drop(g);
                        drop(proxy);
                        drop(dns);
                        cleanup_kubeconfig(kubeconfig_merged);
                        return Err(failed(
                            "Kubernetes start was superseded by a VM state change".into(),
                        ));
                    }
                    k.state = "running".into();
                    k.installed = info.installed;
                    k.version = info.version;
                    k.api_proxy = Some(proxy);
                    k.dns = Some(dns);
                    k.kubeconfig = Some(kc_path);
                    k.started_settings = Some(started_settings);
                    k.error = None;
                    drop(k);
                    drop(g);
                    return Ok(self.k8s_status(true));
                }
            }
            Err(e) => e,
        };
        let still_same_session = {
            let g = self.lock();
            let k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
            is_fresh(&g, &k)
        };
        if guest_started && still_same_session {
            let mut noop = |_: &str| {};
            if let Err(se) =
                crate::k8s::request(&self.home, &kat_proto::k8s::K8sMsg::Stop, &mut noop)
            {
                dlog!("k8s rollback stop failed: {se:#}");
            }
        }
        cleanup_kubeconfig(kubeconfig_merged);
        let msg = format!("{e:#}");
        let relays = {
            let g = self.lock();
            let mut k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
            if is_fresh(&g, &k) {
                Some(k.reset_and_take_relays("failed", Some(msg.clone())))
            } else {
                None
            }
        };
        drop(relays);
        Err(failed(msg))
    }

    pub(super) fn k8s_stop(&self, disable_config: bool) -> Result<(), RpcError> {
        self.k8s_stop_inner(disable_config, false)
    }

    pub(super) fn k8s_stop_inner(
        &self,
        disable_config: bool,
        only_if_config_disabled: bool,
    ) -> Result<(), RpcError> {
        let _op = self.k8s_op.lock().unwrap_or_else(|e| e.into_inner());
        let failed = |m: String| RpcError::new(api::FAILED, m);
        if only_if_config_disabled && Config::load(&self.home).is_ok_and(|c| c.kubernetes) {
            return Ok(());
        }
        let prev_state = {
            let mut k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
            let prev = k.state.clone();
            k.state = "stopping".into();
            prev
        };
        let vm_state = self.lock().state;
        // Keep API/DNS relays and saved config intact until the guest confirms
        // k3s has actually stopped. Only tolerate k8s.sock connect failures when
        // the VM is still starting or k8s was already stopped; never ignore an
        // error returned by the guest Stop RPC itself.
        if vm_state.is_active() && crate::k8s::socket_path(&self.home).exists() {
            match crate::k8s::connect_handshake(&self.home) {
                Ok((mut stream, _caps)) => {
                    let mut noop = |_: &str| {};
                    if let Err(e) = crate::k8s::request_stream(
                        &mut stream,
                        &kat_proto::k8s::K8sMsg::Stop,
                        &mut noop,
                    ) {
                        let mut k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
                        k.state = prev_state;
                        k.error = Some(format!("{e:#}"));
                        return Err(failed(format!("{e:#}")));
                    }
                }
                Err(e) if vm_state == VmState::Starting || prev_state == "stopped" => {
                    dlog!(
                        "k8s stop: ignoring k8s.sock connect error while vm={} k8s={prev_state}: {e:#}",
                        vm_state.as_str()
                    );
                }
                Err(e) => {
                    let mut k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
                    k.state = prev_state;
                    k.error = Some(format!("{e:#}"));
                    return Err(failed(format!("{e:#}")));
                }
            }
        }
        // Always tear down host relays and state once the guest stopped k3s,
        // even if persisting config or removing ~/.kube/config later fails.
        let relays = {
            let mut k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
            k.reset_and_take_relays("stopped", None)
        };
        drop(relays);
        let _ = fs::remove_file(crate::k8s::kubeconfig_path(&self.home));
        let mut first_err: Option<anyhow::Error> = None;
        if disable_config && let Err(e) = self.persist_k8s_enabled(false) {
            first_err = Some(e);
        }
        match self.kube_context_name() {
            Ok(ctx) => {
                if let Err(e) = self.remove_kubeconfig(&ctx) {
                    dlog!("k8s stop: remove kubeconfig failed: {e:#}");
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }
        if let Some(e) = first_err {
            let msg = format!("{e:#}");
            self.k8s.lock().unwrap_or_else(|e| e.into_inner()).error = Some(msg.clone());
            return Err(failed(msg));
        }
        Ok(())
    }

    pub(super) fn k8s_reset(
        self: &Arc<Self>,
        remove_images: bool,
        progress: &mut dyn FnMut(&str),
    ) -> Result<(), RpcError> {
        let _op = self.lock_k8s_op_with_progress(progress)?;
        let failed = |m: String| RpcError::new(api::FAILED, m);
        let ctx = self
            .kube_context_name()
            .map_err(|e| failed(format!("{e:#}")))?;
        let initial_state = self.lock().state;
        let was_stopped = !initial_state.is_active();
        let needs_wait_docker = was_stopped || initial_state == VmState::Starting;
        if needs_wait_docker {
            self.k8s
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .suppress_autostart = true;
        }
        let mut guest_reset_attempted = false;
        let mut guest_data_deleted = false;
        let mut guest_reply_terminal = false;
        let mut guest_replied = false;
        let mut persist_res: Option<anyhow::Result<()>> = None;
        let reset_res = (|| -> Result<(), RpcError> {
            if needs_wait_docker {
                self.wait_for_docker_ready_with_progress(was_stopped, progress)?;
            }
            let (mut stream, _caps) =
                crate::k8s::connect_handshake(&self.home).map_err(|e| failed(format!("{e:#}")))?;
            kat_proto::k8s::write(
                &mut stream,
                &kat_proto::k8s::K8sMsg::Reset {
                    images: remove_images,
                },
            )
            .map_err(|e| failed(format!("{e:#}")))?;
            let mut last_logged = String::new();
            let mut on_progress = |m: &str| {
                guest_replied = true;
                if last_logged != m {
                    dlog!("k8s reset: {m}");
                    last_logged.clear();
                    last_logged.push_str(m);
                }
                progress(m);
            };
            // Persist `kubernetes = false` immediately when the guest confirms
            // active cluster data was detached so even a daemon crash during
            // deferred reclamation or image purge cannot leave auto-start on.
            let mut on_data_deleted = || {
                if persist_res.is_none() {
                    persist_res = Some(self.persist_k8s_enabled(false));
                }
            };
            crate::k8s::read_reset_answer_terminal(
                &mut stream,
                &mut guest_reset_attempted,
                &mut guest_data_deleted,
                &mut guest_reply_terminal,
                &mut on_data_deleted,
                &mut on_progress,
            )
            .map_err(|e| failed(format!("{e:#}")))?;
            Ok(())
        })();

        let stop_res = if was_stopped {
            progress("stopping temporary VM");
            let res = self.stop_with_progress(true, progress).map_err(failed);
            self.k8s
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .suppress_autostart = false;
            res
        } else {
            if needs_wait_docker {
                self.k8s
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .suppress_autostart = false;
            }
            Ok(())
        };

        // A started reset whose reply ended without `Done` / `Error` (the guest
        // connection failed) may already have deleted cluster data without the
        // host seeing the checkpoint; disable auto-start conservatively so the
        // next boot never silently starts a fresh, empty cluster. A guest that
        // never replied or stayed in `ResetQueued` before mutating cluster state
        // did not start the reset, so auto-start is left alone.
        let outcome_unknown = reset_res.is_err()
            && guest_replied
            && guest_reset_attempted
            && !guest_data_deleted
            && !guest_reply_terminal;
        let persist_res = match persist_res {
            Some(Ok(())) => Ok(()),
            _ if guest_data_deleted || outcome_unknown => self.persist_k8s_enabled(false),
            _ => Ok(()),
        };

        let mut kubeconfig_err: Option<anyhow::Error> = None;
        if guest_reset_attempted {
            let relays = {
                let mut k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
                k.reset_and_take_relays("stopped", None)
            };
            drop(relays);
            let _ = fs::remove_file(crate::k8s::kubeconfig_path(&self.home));
            let rm_res = self.remove_kubeconfig_with_progress(&ctx, progress);
            if let Err(e) = rm_res {
                dlog!("k8s reset: remove kubeconfig failed: {e:#}");
                kubeconfig_err = Some(e);
            }
        }

        if let Err(reset_err) = reset_res {
            if guest_data_deleted {
                let mut msg = if remove_images {
                    format!(
                        "Kubernetes cluster data was deleted, but finishing image reset failed: {}",
                        reset_err.message
                    )
                } else {
                    format!(
                        "Kubernetes cluster data was deleted, but finishing cluster reset failed: {}",
                        reset_err.message
                    )
                };
                if let Err(e) = persist_res {
                    msg.push_str(&format!(
                        " (also failed to disable Kubernetes auto-start: {e:#})"
                    ));
                }
                if let Err(e) = stop_res {
                    msg.push_str(&format!(
                        " (also failed to stop temporary VM: {})",
                        e.message
                    ));
                }
                if let Some(e) = kubeconfig_err {
                    msg.push_str(&format!(" (also failed to clean up ~/.kube/config: {e:#})"));
                }
                self.k8s.lock().unwrap_or_else(|e| e.into_inner()).error = Some(msg.clone());
                return Err(failed(msg));
            }
            if guest_reset_attempted {
                let mut msg = reset_err.message;
                if outcome_unknown {
                    match &persist_res {
                        Ok(()) => msg.push_str(
                            " (the guest may have deleted Kubernetes cluster data; Kubernetes auto-start was disabled, run `kat k8s start` to start it again)",
                        ),
                        Err(e) => msg.push_str(&format!(
                            " (the guest may have deleted Kubernetes cluster data; also failed to disable Kubernetes auto-start: {e:#})"
                        )),
                    }
                }
                if let Some(ke) = kubeconfig_err {
                    msg.push_str(&format!(
                        " (also failed to clean up ~/.kube/config: {ke:#})"
                    ));
                }
                self.k8s.lock().unwrap_or_else(|e| e.into_inner()).error = Some(msg.clone());
                return Err(failed(msg));
            }
            return Err(reset_err);
        }

        if let Err(e) = persist_res {
            let mut msg = format!("{e:#}");
            if let Err(se) = stop_res {
                msg.push_str(&format!(
                    " (also failed to stop temporary VM: {})",
                    se.message
                ));
            }
            if let Some(ke) = kubeconfig_err {
                msg.push_str(&format!(
                    " (also failed to clean up ~/.kube/config: {ke:#})"
                ));
            }
            self.k8s.lock().unwrap_or_else(|e| e.into_inner()).error = Some(msg.clone());
            return Err(failed(msg));
        }
        if let Err(se) = stop_res {
            let mut msg = se.message;
            if let Some(ke) = kubeconfig_err {
                msg.push_str(&format!(
                    " (also failed to clean up ~/.kube/config: {ke:#})"
                ));
            }
            self.k8s.lock().unwrap_or_else(|e| e.into_inner()).error = Some(msg.clone());
            return Err(failed(msg));
        }
        if let Some(ke) = kubeconfig_err {
            let msg = if remove_images {
                format!(
                    "Kubernetes cluster data and cached k8s.io images were reset, but cleaning up ~/.kube/config failed: {ke:#}"
                )
            } else {
                format!(
                    "Kubernetes cluster data was reset, but cleaning up ~/.kube/config failed: {ke:#}"
                )
            };
            self.k8s.lock().unwrap_or_else(|e| e.into_inner()).error = Some(msg.clone());
            return Err(failed(msg));
        }
        Ok(())
    }

    pub(super) fn k8s_mark_version(&self, version: &str) -> Result<(), RpcError> {
        crate::config::validate_k8s_version(version)
            .map_err(|e| RpcError::new(api::INVALID_PARAMS, format!("{e:#}")))?;
        let _op = self.k8s_op.lock().unwrap_or_else(|e| e.into_inner());
        let failed = |m: String| RpcError::new(api::FAILED, m);
        match self.lock().state {
            VmState::Running => {}
            VmState::Starting => {
                return Err(failed(
                    "the VM is still starting; wait for it to finish starting with Kubernetes \
                     stopped, then retry `kat k8s mark-version`"
                        .into(),
                ));
            }
            VmState::Stopping => {
                return Err(failed(
                    "the VM is stopping; disable Kubernetes auto-start \
                     (`kat config set kubernetes=off`) if enabled, start the VM (`kat start`), \
                     then retry `kat k8s mark-version`"
                        .into(),
                ));
            }
            state @ (VmState::Stopped | VmState::Error) => {
                return Err(failed(format!(
                    "the VM is {}; `kat k8s mark-version` requires a running VM with Kubernetes \
                     stopped; disable Kubernetes auto-start (`kat config set kubernetes=off`) if \
                     enabled, start the VM (`kat start`), then retry",
                    state.as_str()
                )));
            }
        }
        {
            let k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
            if matches!(k.state.as_str(), "starting" | "running" | "stopping") {
                return Err(failed(
                    "stop Kubernetes (`kat k8s stop`) before recording the datastore version"
                        .into(),
                ));
            }
        }
        let mut noop = |_: &str| {};
        match crate::k8s::request(
            &self.home,
            &kat_proto::k8s::K8sMsg::MarkDatastoreVersion {
                version: version.to_string(),
            },
            &mut noop,
        )
        .map_err(|e| failed(format!("{e:#}")))?
        {
            kat_proto::k8s::K8sMsg::Done => {}
            other => return Err(failed(format!("unexpected mark-version reply {other:?}"))),
        }
        {
            // Clear only the failure this command resolves (an unmarked datastore);
            // any other startup failure stays visible until the next start.
            let mut k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
            if k.state == "failed"
                && k.error
                    .as_deref()
                    .is_some_and(|e| e.contains("has no version marker"))
            {
                k.state = "stopped".into();
                k.error = None;
            }
        }
        Ok(())
    }

    fn remove_kubeconfig_with_progress(
        &self,
        ctx: &str,
        progress: &mut dyn FnMut(&str),
    ) -> anyhow::Result<()> {
        progress("cleaning up kubeconfig");
        let timeout = self.kubeconfig_cleanup_timeout();
        let heartbeat = self.heartbeat_interval();
        #[cfg(test)]
        if let Some(user_home) = &self.test_user_home {
            return crate::k8s::remove_kubeconfig_bounded(
                &self.home,
                Some(user_home.as_path()),
                ctx,
                timeout,
                heartbeat,
                progress,
            );
        }
        let user_home = std::env::var_os("HOME").map(PathBuf::from);
        crate::k8s::remove_kubeconfig_bounded(
            &self.home,
            user_home.as_deref(),
            ctx,
            timeout,
            heartbeat,
            progress,
        )
    }

    pub(super) fn k8s_kubeconfig(&self) -> Result<String, RpcError> {
        let failed = |m: String| RpcError::new(api::FAILED, m);
        let path = crate::k8s::kubeconfig_path(&self.home);
        if let Ok(yaml) = fs::read_to_string(&path) {
            return Ok(yaml);
        }
        let api_port = self
            .k8s
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .api_proxy
            .as_ref()
            .map(|p| p.port)
            .unwrap_or(crate::k8s::DEFAULT_API_PORT);
        let mut noop = |_: &str| {};
        match crate::k8s::request(&self.home, &kat_proto::k8s::K8sMsg::Kubeconfig, &mut noop)
            .map_err(|e| failed(format!("{e:#}")))?
        {
            kat_proto::k8s::K8sMsg::KubeconfigData(raw) => {
                let ctx = self
                    .kube_context_name()
                    .map_err(|e| failed(format!("{e:#}")))?;
                Ok(crate::k8s::rewrite_kubeconfig(&raw, &ctx, api_port))
            }
            other => Err(failed(format!("unexpected kubeconfig reply {other:?}"))),
        }
    }
}
