use super::status::{cpu_percent, ms, proc_usage};
use super::*;

impl Daemon {
    pub fn start(self: &Arc<Self>) -> Result<(), String> {
        self.start_with(run_args, |d, generation, args, rx, disk_lock| {
            thread::Builder::new()
                .name("vm-supervisor".into())
                .spawn(move || {
                    let result = run::run_vm_with_disk_lock(
                        &args,
                        d.relay_budget.clone(),
                        rx,
                        Some(disk_lock),
                        &mut |e| d.on_event(generation, e),
                    );
                    d.on_exit(generation, result);
                })
                .map(|_| ())
        })
    }

    pub(super) fn start_with<B, S>(self: &Arc<Self>, build_args: B, spawn: S) -> Result<(), String>
    where
        B: FnOnce(&Config) -> anyhow::Result<RunArgs>,
        S: FnOnce(Arc<Daemon>, u64, RunArgs, mpsc::Receiver<Control>, File) -> io::Result<()>,
    {
        // Serialize startup's config snapshot, `disk_preparing` flag, and
        // cross-process `disk.lock` with both RPC and offline config edits so
        // no concurrent disk edit can bypass the shrink check before `run.rs`
        // finishes extending `data.img`.
        // Lock order: `config_lock` -> `config.lock` -> `inner` -> `disk.lock`.
        let _cfg_guard = self.config_lock.lock().unwrap_or_else(|e| e.into_inner());
        let _cfg_file_lock =
            crate::config::lock_config(&self.home).map_err(|e| format!("{e:#}"))?;
        let mut g = self.lock();
        if g.exiting {
            return Err("the daemon is shutting down".into());
        }
        match g.state.on(Trigger::Start) {
            Transition::Unchanged => return Ok(()),
            Transition::Invalid(m) => return Err(m),
            Transition::To(_) => {}
        }
        let cfg = Config::load(&self.home).map_err(|e| format!("{e:#}"))?;
        let args = build_args(&cfg).map_err(|e| format!("{e:#}"))?;
        let disk_lock = crate::config::lock_disk(&self.home).map_err(|e| format!("{e:#}"))?;
        let mount_path = if args.no_mount {
            None
        } else {
            crate::nfs::mount_point(args.mount.as_deref())
        };
        let existing_bytes = crate::config::data_disk_bytes(&self.home).ok().flatten();
        let initial_disk_bytes = match (existing_bytes, args.disk_gib) {
            (Some(cur), Some(target)) => cur.max(u64::from(target) << 30),
            (Some(cur), None) => cur,
            (None, Some(target)) => u64::from(target) << 30,
            (None, None) => u64::from(cfg.disk_gib()) << 30,
        };
        let prev_state = g.state;
        let prev_error = g.error.clone();
        g.generation += 1;
        let generation = g.generation;
        g.error = None;
        let mut run = Run::new(cfg.clone(), mount_path, initial_disk_bytes);
        run.disk_preparing = true;
        g.run = Some(run);
        g.samples.clear();
        let (tx, rx) = mpsc::channel();
        g.control = Some(tx);
        self.set_state(&mut g, VmState::Starting);
        dlog!(
            "starting the VM ({} CPUs, {} MiB, {} GiB disk)",
            cfg.cpus,
            cfg.memory_mib,
            crate::config::bytes_to_gib(initial_disk_bytes)
        );
        if let Err(e) = spawn(self.clone(), generation, args, rx, disk_lock) {
            g.control = None;
            g.run = None;
            g.error = prev_error;
            self.set_state(&mut g, prev_state);
            return Err(e.to_string());
        }
        Ok(())
    }

    /// Ask the VM to stop; with `wait`, until it is gone.
    pub fn stop(&self, wait: bool) -> Result<(), String> {
        self.stop_with_progress(wait, &mut |_| {})
    }

    pub(super) fn stop_with_progress(
        &self,
        wait: bool,
        progress: &mut dyn FnMut(&str),
    ) -> Result<(), String> {
        let mut g = self.lock();
        match g.state.on(Trigger::Stop) {
            Transition::Invalid(m) => return Err(m),
            Transition::Unchanged => {}
            Transition::To(to) => {
                dlog!("stopping the VM");
                if let Some(c) = &g.control {
                    let _ = c.send(Control::Shutdown);
                }
                self.set_state(&mut g, to);
            }
        }
        if wait {
            let deadline = Instant::now() + STOP_TIMEOUT;
            let mut last_beat = Instant::now();
            while g.state.is_active() {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err("the VM did not stop in time".into());
                }
                let step = left.min(PROGRESS_HEARTBEAT_INTERVAL);
                g = self
                    .changed
                    .wait_timeout(g, step)
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
                if g.state.is_active()
                    && Instant::now() < deadline
                    && last_beat.elapsed() >= PROGRESS_HEARTBEAT_INTERVAL
                {
                    drop(g);
                    progress("stopping temporary VM");
                    last_beat = Instant::now();
                    g = self.lock();
                }
            }
        }
        Ok(())
    }

    pub fn restart(self: &Arc<Self>) -> Result<(), String> {
        self.stop(true)?;
        self.start()
    }

    /// The running session's control channel, or why there is none.
    fn running_control(&self) -> Result<mpsc::Sender<Control>, String> {
        let g = self.lock();
        if g.state != VmState::Running {
            return Err(format!("the VM is {}", g.state.as_str()));
        }
        g.control
            .clone()
            .ok_or_else(|| "the VM is not running".to_string())
    }

    /// `kat pause`: have the guest give back memory, then freeze the vCPUs.
    /// A reclaim that fails or takes too long only skips the memory step; the
    /// pause still happens.
    pub fn pause(&self) -> Result<PauseResult, String> {
        self.pause_with_timeouts(RECLAIM_TIMEOUT, PAUSE_TIMEOUT)
    }

    pub(super) fn pause_with_timeouts(
        &self,
        reclaim_timeout: Duration,
        pause_timeout: Duration,
    ) -> Result<PauseResult, String> {
        let _op = self.pause_op.lock().unwrap_or_else(|e| e.into_inner());
        let control = self.running_control()?;
        if self.lock().run.as_ref().is_some_and(|r| r.paused) {
            return Ok(PauseResult::default());
        }
        let t = Instant::now();
        let (tx, rx) = mpsc::channel();
        let (reclaimed_bytes, reclaim_error) = if control.send(Control::Reclaim(tx)).is_err() {
            (None, Some("the VM is not running".to_string()))
        } else {
            match rx.recv_timeout(reclaim_timeout) {
                Ok(Ok(bytes)) => (Some(bytes), None),
                Ok(Err(e)) => (None, Some(e)),
                Err(_) => (
                    None,
                    Some(format!("no reply in {}s", reclaim_timeout.as_secs())),
                ),
            }
        };
        if let Some(e) = &reclaim_error {
            dlog!("pause: reclaim skipped: {e}");
        }
        let (tx, rx) = mpsc::channel();
        control
            .send(Control::Pause(tx))
            .map_err(|_| "the VM is not running".to_string())?;
        rx.recv_timeout(pause_timeout)
            .map_err(|_| format!("the VM did not pause in {}s", pause_timeout.as_secs()))??;
        if let Some(r) = self.lock().run.as_mut() {
            r.paused = true;
        }
        dlog!("paused in {} ms", t.elapsed().as_millis());
        Ok(PauseResult {
            reclaimed_bytes,
            reclaim_error,
        })
    }

    /// `kat resume`: thaw a `kat pause` and resync the guest clock.
    pub fn resume(&self) -> Result<(), String> {
        self.resume_with_timeout(PAUSE_TIMEOUT)
    }

    pub(super) fn resume_with_timeout(&self, pause_timeout: Duration) -> Result<(), String> {
        let _op = self.pause_op.lock().unwrap_or_else(|e| e.into_inner());
        let control = self.running_control()?;
        let (tx, rx) = mpsc::channel();
        control
            .send(Control::Resume(tx))
            .map_err(|_| "the VM is not running".to_string())?;
        rx.recv_timeout(pause_timeout)
            .map_err(|_| format!("the VM did not resume in {}s", pause_timeout.as_secs()))??;
        if let Some(r) = self.lock().run.as_mut() {
            r.paused = false;
        }
        dlog!("resumed");
        Ok(())
    }

    /// The Mac is going to sleep or woke up: tell the running VM and wait
    /// until it handled it, so a pause happens before the Mac sleeps.
    pub(super) fn power(&self, event: PowerEvent) {
        let control = {
            let g = self.lock();
            if g.state == VmState::Stopping {
                dlog!("power: {event:?} ignored (VM stopping)");
                return;
            }
            if event == PowerEvent::WillSleep && g.run.as_ref().and_then(|r| r.vm_pid).is_none() {
                dlog!("power: {event:?} ignored (VM not booted yet)");
                return;
            }
            g.control.clone()
        };
        dlog!("power: {event:?}");
        if let Some(c) = control {
            run::forward_power(&c, event);
        }
    }

    /// Stop the VM, remove the socket and exit the process.
    pub(super) fn exit(&self, sock: PathBuf) -> ! {
        self.lock().exiting = true;
        if let Err(e) = self.stop(true) {
            dlog!("stop: {e}");
            let pid = self.lock().run.as_ref().and_then(|r| r.vm_pid);
            if let Some(pid) = pid
                && let Ok(pid) = i32::try_from(pid)
                && pid > 0
            {
                dlog!("force-killing VM process {pid} after stop failure");
                unsafe { libc::kill(pid, libc::SIGKILL) };
            }
        }
        let _ = fs::remove_file(&sock);
        dlog!("daemon exiting");
        std::process::exit(0)
    }

    pub(super) fn on_event(self: &Arc<Self>, generation: u64, e: Event) {
        let mut auto_start_k8s = false;
        let mut k8s_failed: Option<String> = None;
        let mut k8s_reset_runtime = false;
        {
            let mut g = self.lock();
            if g.generation != generation {
                return;
            }
            let Inner { run, samples, .. } = &mut *g;
            let Some(r) = run.as_mut() else { return };
            match e {
                Event::DiskPrepared { bytes } => {
                    r.attached_disk_bytes = bytes;
                    r.disk_preparing = false;
                }
                Event::Booted {
                    kernel_release,
                    vm_pid,
                    took,
                } => {
                    r.kernel = Some(kernel_release);
                    r.vm_pid = Some(vm_pid);
                    r.boot = Some(took);
                    r.booted_at = Some(Instant::now());
                }
                Event::ServiceReady(name) => {
                    if name == "docker" {
                        r.docker = DockerState::Ready;
                        let took = r.requested.elapsed();
                        r.docker_ready = Some(took);
                        dlog!("docker ready {:.0} ms after the start request", ms(took));
                        if let Transition::To(to) = g.state.on(Trigger::Ready) {
                            self.set_state(&mut g, to);
                        }
                        if g.state == VmState::Running
                            && Config::load(&self.home).is_ok_and(|c| c.kubernetes)
                        {
                            auto_start_k8s = true;
                        }
                    }
                }
                Event::ServiceFailed(name, error) => {
                    if name == "k8s" {
                        k8s_failed = Some(error);
                    } else {
                        if name == "data-disk" {
                            r.disk_resize_failed = true;
                        }
                        r.record_problem(format!("{name}: {error}"));
                    }
                    if name == "docker" {
                        r.docker = DockerState::Failed;
                        // The VM stays up; "running" with Docker failed.
                        if let Transition::To(to) = g.state.on(Trigger::Ready) {
                            self.set_state(&mut g, to);
                        }
                    }
                }
                Event::Mounted(path) => {
                    r.mounted = true;
                    r.mount_path = Some(path);
                }
                Event::MountFailed(error) => {
                    r.record_problem(format!("files not mounted: {error}"));
                    r.mount_error = Some(error);
                }
                Event::PortAdd(origin, proto, port, addrs) => {
                    r.port_errors.remove(&(proto, port, origin));
                    r.ports.insert((proto, port, origin), addrs);
                }
                Event::PortRemove(origin, proto, port) => {
                    r.ports.remove(&(proto, port, origin));
                    r.port_errors.remove(&(proto, port, origin));
                }
                Event::PortFailed(origin, proto, port, error) => {
                    r.ports.remove(&(proto, port, origin));
                    r.port_errors.insert((proto, port, origin), error);
                }
                Event::PortErrorClear(origin, proto, port) => {
                    r.port_errors.remove(&(proto, port, origin));
                }
                Event::Restarting { why, delay } => {
                    dlog!("the VM died ({why}); restarting in {:.0} ms", ms(delay));
                    let mut next = Run::new(
                        r.applied.clone(),
                        r.mount_path.clone(),
                        r.attached_disk_bytes,
                    );
                    next.problem = Some(format!("the VM was restarted: {why}"));
                    *r = next;
                    k8s_reset_runtime = true;
                    if let Transition::To(to) = g.state.on(Trigger::Restarting) {
                        self.set_state(&mut g, to);
                    }
                }
                Event::Stats(st) => {
                    let cpu = match r.prev_guest {
                        Some(p) => cpu_percent(&p, &st),
                        None => 0.0,
                    };
                    r.prev_guest = Some(st);
                    samples.push_back(Sample {
                        t_ms: unix_ms(SystemTime::now()),
                        guest_cpu_percent: cpu,
                        guest_mem_used_mib: st.mem_total_kib.saturating_sub(st.mem_available_kib)
                            >> 10,
                        guest_mem_total_mib: st.mem_total_kib >> 10,
                        host_cpu_percent: r.host_cpu_percent,
                        host_footprint_mib: r.host_footprint_mib,
                    });
                    while samples.len() > STATS_HISTORY {
                        samples.pop_front();
                    }
                }
            }
            self.changed.notify_all();
        }
        if k8s_reset_runtime {
            let relays = {
                let mut k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
                let prev_err = k.error.clone();
                k.reset_and_take_relays("stopped", prev_err)
            };
            drop(relays);
            let _ = fs::remove_file(crate::k8s::kubeconfig_path(&self.home));
        }
        if let Some(err) = k8s_failed {
            let relays = {
                let mut k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
                k.reset_and_take_relays("failed", Some(err))
            };
            drop(relays);
            let _ = fs::remove_file(crate::k8s::kubeconfig_path(&self.home));
        }
        let allow_autostart = {
            let k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
            !k.suppress_autostart && k.state != "failed"
        };
        if auto_start_k8s && allow_autostart {
            let d = self.clone();
            thread::Builder::new()
                .name("k8s-autostart".into())
                .spawn(move || {
                    if let Err(e) =
                        d.k8s_start_inner(false, true, false, &mut |m| dlog!("k8s: {m}"))
                    {
                        dlog!("k8s autostart failed: {e}");
                    }
                })
                .ok();
        }
    }

    pub(super) fn on_exit(&self, generation: u64, result: anyhow::Result<()>) {
        {
            let mut g = self.lock();
            if g.generation != generation {
                return;
            }
            let ok = result.is_ok();
            match &result {
                Ok(()) => dlog!("VM stopped"),
                Err(e) => {
                    dlog!("VM failed: {e:#}");
                    g.error = Some(format!("{e:#}"));
                }
            }
            g.control = None;
            g.run = None;
            if let Transition::To(to) = g.state.on(Trigger::Exited { ok }) {
                self.set_state(&mut g, to);
            }
            self.changed.notify_all();
        }
        let relays = {
            let mut k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
            let prev_err = k.error.clone();
            k.reset_and_take_relays("stopped", prev_err)
        };
        drop(relays);
        let _ = fs::remove_file(crate::k8s::kubeconfig_path(&self.home));
    }

    /// Every [`STATS_INTERVAL`]: ask the guest for its usage and read the VM
    /// process's usage on the Mac.
    pub(super) fn sample_loop(&self) {
        loop {
            thread::sleep(STATS_INTERVAL);
            let pid = {
                let g = self.lock();
                if let Some(c) = &g.control {
                    let _ = c.send(Control::Stats);
                }
                g.run.as_ref().and_then(|r| r.vm_pid)
            };
            let Some(pid) = pid else { continue };
            let Some((cpu_ns, footprint)) = proc_usage(pid) else {
                continue;
            };
            let now = Instant::now();
            let mut g = self.lock();
            if let Some(r) = g.run.as_mut().filter(|r| r.vm_pid == Some(pid)) {
                if let Some((t, prev)) = r.prev_host {
                    let wall = now.duration_since(t).as_nanos() as f64;
                    if wall > 0.0 {
                        r.host_cpu_percent = cpu_ns.saturating_sub(prev) as f64 / wall * 100.0;
                    }
                }
                r.prev_host = Some((now, cpu_ns));
                r.host_footprint_mib = footprint >> 20;
            }
        }
    }
}

/// The VM's settings from the saved config, with the guest images found
/// next to this executable.
fn run_args(cfg: &Config) -> anyhow::Result<RunArgs> {
    let guest = guest_dir()?;
    Ok(RunArgs {
        kernel: guest.join("Image"),
        initramfs: guest.join("initramfs.cpio"),
        rootfs: guest.join("rootfs.erofs"),
        data_template: match guest.join("data.img") {
            p if p.is_file() => p,
            _ => guest.join("data.img.sparse"),
        },
        // `None` when omitted in config.toml so a normal daemon boot leaves an
        // intentionally smaller foreground image untouched; `Some(gib)` passes
        // every explicitly configured target (including `64G`) through.
        disk_gib: cfg.disk_gib,
        cpus: cfg.cpus,
        memory_mib: cfg.memory_mib,
        cmdline: guest_cmdline(cfg),
        vm_bin: None,
        no_share: false,
        permissions: "caller".into(),
        mount: cfg.mount_path.clone(),
        no_mount: !cfg.mount,
        no_network: false,
        gvproxy: None,
        mtu: crate::net::DEFAULT_MTU,
        pause_on_sleep: cfg.pause_on_sleep,
        no_auto_forward: !cfg.auto_forward,
        forward_addresses: cfg.forward_addresses.clone(),
        amd64: cfg.amd64,
    })
}

/// Kernel command-line options that carry `cfg` to the guest's init.
pub(super) fn guest_cmdline(cfg: &Config) -> String {
    let mut c = format!("kat.nofile={}", cfg.nofile);
    if cfg.kubernetes {
        c.push_str(" kat.k8s=1");
    }
    if !cfg.sysctls.is_empty() {
        let encoded = kat_proto::sysctl::encode_cmdline(&cfg.sysctls);
        if !encoded.is_empty() {
            c.push(' ');
            c.push_str(&encoded);
        }
    }
    c
}

/// `$KATAMARAN_GUEST_DIR`, the app bundle's `Contents/Resources/guest`, or
/// the `guest/out` of the source tree this binary was built in.
pub fn guest_dir() -> anyhow::Result<PathBuf> {
    if let Some(d) = std::env::var_os("KATAMARAN_GUEST_DIR") {
        return Ok(PathBuf::from(d));
    }
    let exe = std::env::current_exe()?.canonicalize()?;
    let dir = exe.parent().context("executable has no directory")?;
    let bundled = dir.join("../Resources/guest");
    if bundled.join("Image").is_file() {
        return Ok(bundled.canonicalize()?);
    }
    for a in dir.ancestors() {
        let out = a.join("guest/out");
        if out.join("Image").is_file() {
            return Ok(out);
        }
    }
    bail!(
        "guest images not found next to {} (set KATAMARAN_GUEST_DIR)",
        exe.display()
    )
}
