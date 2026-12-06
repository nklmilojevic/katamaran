use super::*;

impl Daemon {
    pub fn status(&self) -> Status {
        struct RunSnapshot {
            problem: Option<String>,
            applied: Config,
            booted_at: Option<Instant>,
            kernel: Option<String>,
            attached_disk_bytes: u64,
            disk_resize_failed: bool,
            vm_pid: Option<u32>,
            paused: bool,
            boot: Option<Duration>,
            docker_ready: Option<Duration>,
            docker: DockerState,
            mount_path: Option<PathBuf>,
            mounted: bool,
            mount_error: Option<String>,
            ports: Vec<Port>,
            port_errors: Vec<PortError>,
        }

        let (state, since, g_error, usage, run_snap) = {
            let g = self.lock();
            let run_snap = g.run.as_ref().map(|r| {
                let live = r.merged_ports();
                let port_errors = r
                    .merged_port_errors(&live)
                    .into_iter()
                    .map(|((p, port), error)| PortError {
                        proto: p.as_str().into(),
                        port,
                        error,
                    })
                    .collect::<Vec<_>>();
                let ports = live
                    .into_iter()
                    .map(|((p, port), addresses)| Port {
                        proto: p.as_str().into(),
                        port,
                        addresses,
                    })
                    .collect::<Vec<_>>();
                RunSnapshot {
                    problem: r.problem.clone(),
                    applied: r.applied.clone(),
                    booted_at: r.booted_at,
                    kernel: r.kernel.clone(),
                    attached_disk_bytes: r.attached_disk_bytes,
                    disk_resize_failed: r.disk_resize_failed,
                    vm_pid: r.vm_pid,
                    paused: r.paused,
                    boot: r.boot,
                    docker_ready: r.docker_ready,
                    docker: r.docker,
                    mount_path: r.mount_path.clone(),
                    mounted: r.mounted,
                    mount_error: r.mount_error.clone(),
                    ports,
                    port_errors,
                }
            });
            (
                g.state,
                g.since,
                g.error.clone(),
                g.samples.back().copied(),
                run_snap,
            )
        };
        let saved = Config::load(&self.home).unwrap_or_default();
        let error = g_error.or_else(|| run_snap.as_ref().and_then(|r| r.problem.clone()));
        let mount_enabled = run_snap.as_ref().map_or(saved.mount, |r| r.applied.mount);
        let k8s = self.k8s_status(saved.kubernetes);
        let mount_path = match &run_snap {
            Some(r) => r.mount_path.clone(),
            None if saved.mount => crate::nfs::mount_point(saved.mount_path.as_deref()),
            None => None,
        };
        let uptime_s = run_snap
            .as_ref()
            .and_then(|r| r.booted_at)
            .map(|t| (t.elapsed().as_secs_f64() * 10.0).round() / 10.0);
        let kernel = run_snap.as_ref().and_then(|r| r.kernel.clone());
        let vm = run_snap.as_ref().map(|r| VmInfo {
            cpus: r.applied.cpus,
            memory_mib: r.applied.memory_mib,
            disk_gib: crate::config::bytes_to_gib(r.attached_disk_bytes),
            disk_bytes: Some(r.attached_disk_bytes),
            requested_disk_gib: r.applied.disk_gib,
            disk_resize_failed: r.disk_resize_failed,
            paused: r.paused,
            pid: r.vm_pid,
            boot_ms: r.boot.map(ms),
            docker_ready_ms: r.docker_ready.map(ms),
        });
        let docker_state = run_snap.as_ref().map_or(DockerState::Stopped, |r| r.docker);
        let mounted = run_snap.as_ref().is_some_and(|r| r.mounted);
        let mount_error = run_snap.as_ref().and_then(|r| r.mount_error.clone());
        let (ports, port_errors) = match run_snap {
            Some(r) => (r.ports, r.port_errors),
            None => (Vec::new(), Vec::new()),
        };
        Status {
            state,
            error,
            since_ms: unix_ms(since),
            uptime_s,
            daemon: DaemonInfo {
                pid: std::process::id(),
                home: self.home.clone(),
                started_ms: unix_ms(self.started),
                launchd_label: self.launchd_label.clone(),
            },
            versions: Versions {
                katamaran: env!("CARGO_PKG_VERSION").into(),
                protocol: PROTOCOL_VERSION,
                kernel,
            },
            vm,
            usage,
            docker: DockerInfo {
                state: docker_state,
                socket: self.home.join("run/docker.sock"),
            },
            k8s,
            mount: MountInfo {
                enabled: mount_enabled,
                path: mount_path,
                mounted,
                error: mount_error,
            },
            ports,
            port_errors,
            disk_gib: Some(saved.disk_gib()),
            disk_target_gib: saved.disk_gib,
            sysctls: saved.sysctls.clone(),
            config: WireConfig::from(saved),
        }
    }

    pub(super) fn config_view(&self) -> anyhow::Result<ConfigView> {
        let config = Config::load(&self.home)?;
        let g = self.lock();
        Ok(ConfigView {
            restart_required: g.run.as_ref().is_some_and(|r| {
                r.disk_resize_failed
                    || r.applied
                        .needs_restart_for_disk_bytes(&config, r.attached_disk_bytes)
            }),
            k8s_toggled: false,
            path: Config::path(&self.home),
            disk_gib: Some(config.disk_gib()),
            disk_target_gib: config.disk_gib,
            sysctls: config.sysctls.clone(),
            config: WireConfig::from(config),
        })
    }

    pub(super) fn set_config(
        self: &Arc<Self>,
        values: &std::collections::BTreeMap<String, String>,
    ) -> Result<ConfigView, RpcError> {
        self.set_config_with(values, |home| match self.kube_context_name() {
            Ok(ctx) => {
                if let Err(e) = self.remove_kubeconfig(&ctx) {
                    dlog!("k8s disable: remove kubeconfig failed: {e:#}");
                }
            }
            Err(e) => {
                let _ = fs::remove_file(crate::k8s::kubeconfig_path(home));
                dlog!("k8s disable: context name failed: {e:#}");
            }
        })
    }

    pub(super) fn set_config_with(
        self: &Arc<Self>,
        values: &std::collections::BTreeMap<String, String>,
        cleanup_disabled_kubeconfig: impl FnOnce(&Path),
    ) -> Result<ConfigView, RpcError> {
        self.set_config_with_k8s_op_timeout(
            values,
            KUBECONFIG_CLEANUP_TIMEOUT,
            cleanup_disabled_kubeconfig,
        )
    }

    pub(super) fn set_config_with_k8s_op_timeout(
        self: &Arc<Self>,
        values: &std::collections::BTreeMap<String, String>,
        k8s_op_timeout: Duration,
        cleanup_disabled_kubeconfig: impl FnOnce(&Path),
    ) -> Result<ConfigView, RpcError> {
        let (cfg_kubernetes, before_k8s) = {
            let _cfg_guard = self.config_lock.lock().unwrap_or_else(|e| e.into_inner());
            let _cfg_file_lock = crate::config::lock_config(&self.home)
                .map_err(|e| RpcError::new(api::FAILED, format!("{e:#}")))?;
            if (values.contains_key("disk") || values.contains_key("disk_gib"))
                && self.lock().run.as_ref().is_some_and(|r| r.disk_preparing)
            {
                return Err(RpcError::new(
                    api::FAILED,
                    "cannot change disk_gib while the VM is preparing its data disk; retry in a moment",
                ));
            }
            let mut cfg = Config::load(&self.home)
                .map_err(|e| RpcError::new(api::FAILED, format!("{e:#}")))?;
            let host = Host::current();
            let before = cfg.launch_at_login;
            let before_k8s = cfg.kubernetes;
            cfg.apply_values(values, &host, &self.home)
                .map_err(|e| RpcError::new(api::INVALID_PARAMS, format!("{e:#}")))?;
            cfg.save(&self.home)
                .map_err(|e| RpcError::new(api::FAILED, format!("{e:#}")))?;
            let keys: Vec<&str> = values.keys().map(String::as_str).collect();
            dlog!("config saved: {keys:?}");
            if cfg.launch_at_login != before {
                crate::setup::set_run_at_load(cfg.launch_at_login, self.launchd_label.as_deref())
                    .map_err(|e| RpcError::new(api::FAILED, format!("{e:#}")))?;
            }
            (cfg.kubernetes, before_k8s)
        };
        let k8s_toggled = cfg_kubernetes != before_k8s;
        if k8s_toggled {
            if self.lock().state == VmState::Running {
                let d = self.clone();
                let enable = cfg_kubernetes;
                thread::Builder::new()
                    .name("k8s-toggle".into())
                    .spawn(move || {
                        if enable {
                            if let Err(e) =
                                d.k8s_start_inner(false, true, false, &mut |m| dlog!("k8s: {m}"))
                            {
                                dlog!("k8s start failed: {e}");
                            }
                        } else if let Err(e) = d.k8s_stop_inner(false, true) {
                            dlog!("k8s stop failed: {e}");
                        }
                    })
                    .ok();
            } else if !cfg_kubernetes {
                let _op =
                    self.lock_k8s_op_with_timeout(k8s_op_timeout, k8s_op_timeout, &mut |_| {})?;
                if !Config::load(&self.home).is_ok_and(|c| c.kubernetes)
                    && self.lock().state != VmState::Running
                {
                    cleanup_disabled_kubeconfig(&self.home);
                    let mut k = self.k8s.lock().unwrap_or_else(|e| e.into_inner());
                    k.kubeconfig = None;
                }
            }
        }
        let mut view = self
            .config_view()
            .map_err(|e| RpcError::new(api::FAILED, format!("{e:#}")))?;
        view.k8s_toggled = k8s_toggled;
        Ok(view)
    }

    pub(super) fn stats(&self) -> StatsResult {
        StatsResult {
            interval_ms: STATS_INTERVAL.as_millis() as u64,
            samples: self.lock().samples.iter().copied().collect(),
        }
    }

    pub fn log_path(&self, source: LogSource) -> PathBuf {
        match source {
            LogSource::Daemon => self.home.join("logs/daemon.log"),
            LogSource::Console => self.home.join("logs/console.log"),
            LogSource::Vm => self.home.join("run/vm.log"),
            LogSource::Gvproxy => self.home.join("logs/gvproxy.log"),
        }
    }
}

pub(super) fn send_bounded<T: serde::Serialize>(
    out: &mut UnixStream,
    msg: &T,
    timeout: Duration,
) -> io::Result<()> {
    let mut line = serde_json::to_vec(msg)?;
    line.push(b'\n');
    let deadline = Instant::now() + timeout;
    let mut written = 0;
    while written < line.len() {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "client write timed out",
            ));
        }
        out.set_write_timeout(Some(left))?;
        match out.write(&line[written..]) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "client closed connection during write",
                ));
            }
            Ok(n) => written += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Wait up to `timeout` for the client to hang up (or send anything, which
/// a following client must not do).
pub(super) fn client_gone(s: &UnixStream, timeout: Duration) -> bool {
    let mut pfd = libc::pollfd {
        fd: s.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    let n = unsafe { libc::poll(&mut pfd, 1, timeout.as_millis() as i32) };
    n > 0 && pfd.revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR) != 0
}

/// Most of a log to return at once; older bytes are skipped.
pub(super) const MAX_CHUNK: u64 = 512 << 10;

/// The tail of a log by lines, or everything after an offset.
pub fn read_log(path: &Path, p: &LogsParams) -> anyhow::Result<LogChunk> {
    let mut f = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Ok(LogChunk {
                data: String::new(),
                offset: 0,
                path: path.to_path_buf(),
            });
        }
        Err(e) => return Err(e).with_context(|| format!("open {}", path.display())),
    };
    let len = f.metadata()?.len();
    let (start, keep_lines) = match p.offset {
        // The file was recreated (the console log is, at every start).
        Some(off) if off > len => (len.saturating_sub(MAX_CHUNK), None),
        Some(off) => (off.max(len.saturating_sub(MAX_CHUNK)), None),
        None => (len.saturating_sub(MAX_CHUNK), Some(p.lines.unwrap_or(200))),
    };
    f.seek(SeekFrom::Start(start))?;
    let mut buf = Vec::with_capacity((len - start) as usize);
    f.take(len - start).read_to_end(&mut buf)?;
    let end = start + buf.len() as u64;
    let data = match keep_lines {
        Some(n) => tail_lines(&buf, n),
        None => &buf[..],
    };
    Ok(LogChunk {
        data: String::from_utf8_lossy(data).into_owned(),
        offset: end,
        path: path.to_path_buf(),
    })
}

/// The last `n` lines of `buf` (a trailing newline does not count as a line).
pub(super) fn tail_lines(buf: &[u8], n: usize) -> &[u8] {
    if n == 0 {
        return &[];
    }
    let body = buf.strip_suffix(b"\n").unwrap_or(buf);
    let mut seen = 0;
    for (i, b) in body.iter().enumerate().rev() {
        if *b == b'\n' {
            seen += 1;
            if seen == n {
                return &buf[i + 1..];
            }
        }
    }
    buf
}
/// Busy share of the guest's CPUs between two samples, 0–100.
pub fn cpu_percent(prev: &GuestStats, now: &GuestStats) -> f64 {
    let total = now.cpu_total_ticks.saturating_sub(prev.cpu_total_ticks);
    let busy = now.cpu_busy_ticks.saturating_sub(prev.cpu_busy_ticks);
    if total == 0 {
        return 0.0;
    }
    (busy as f64 / total as f64 * 1000.0).round() / 10.0
}

#[repr(C)]
struct MachTimebase {
    numer: u32,
    denom: u32,
}

unsafe extern "C" {
    fn mach_timebase_info(info: *mut MachTimebase) -> libc::c_int;
}

/// CPU time (ns) and physical footprint (bytes) of a process.
pub fn proc_usage(pid: u32) -> Option<(u64, u64)> {
    let mut info: libc::rusage_info_v2 = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::proc_pid_rusage(
            pid as i32,
            libc::RUSAGE_INFO_V2,
            (&mut info as *mut libc::rusage_info_v2).cast(),
        )
    };
    if rc != 0 {
        return None;
    }
    // On Apple silicon these are Mach absolute-time ticks, not ns.
    let mut tb = MachTimebase { numer: 0, denom: 0 };
    unsafe { mach_timebase_info(&mut tb) };
    let ticks = u128::from(info.ri_user_time + info.ri_system_time);
    let ns = ticks * u128::from(tb.numer.max(1)) / u128::from(tb.denom.max(1));
    Some((ns as u64, info.ri_phys_footprint))
}

pub(super) fn ms(d: Duration) -> f64 {
    (d.as_secs_f64() * 1e4).round() / 10.0
}

pub fn unix_ms(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Local time as `2026-11-18 17:03:12.345`.
pub fn timestamp() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs() as libc::time_t;
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    unsafe { libc::localtime_r(&secs, &mut tm) };
    format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:03}",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
        now.subsec_millis()
    )
}

/// Send stdout and stderr to `path`, keeping one rotated copy.
pub(super) fn redirect_output(path: &Path) -> anyhow::Result<()> {
    if fs::metadata(path).is_ok_and(|m| m.len() > LOG_ROTATE_BYTES) {
        fs::rename(path, path.with_extension("log.1"))?;
    }
    let f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .with_context(|| format!("open {}", path.display()))?;
    for fd in [1, 2] {
        if unsafe { libc::dup2(f.as_raw_fd(), fd) } < 0 {
            bail!("dup2: {}", io::Error::last_os_error());
        }
    }
    Ok(())
}
