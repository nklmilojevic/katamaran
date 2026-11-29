use super::status::{client_gone, read_log, send_bounded};
use super::*;

impl Daemon {
    /// Serve one client connection until it closes.
    pub(super) fn serve(self: Arc<Self>, conn: UnixStream) {
        let _ = conn.set_read_timeout(Some(CLIENT_READ_TIMEOUT));
        let Ok(mut out) = conn.try_clone() else {
            return;
        };
        let write_timeout = self.progress_write_timeout();
        let mut reader = BufReader::new(conn);
        let mut line = Vec::new();
        loop {
            line.clear();
            match (&mut reader)
                .take(api::MAX_LINE as u64 + 1)
                .read_until(b'\n', &mut line)
            {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
            if line.len() > api::MAX_LINE {
                let _ = send_bounded(
                    &mut out,
                    &Response::err(
                        Value::Null,
                        RpcError::new(api::INVALID_REQUEST, "line too long"),
                    ),
                    write_timeout,
                );
                return;
            }
            if line.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            let (id, call) = match serde_json::from_slice::<Request>(&line) {
                Err(e) => (
                    Value::Null,
                    Err(RpcError::new(api::PARSE_ERROR, e.to_string())),
                ),
                Ok(req) => (req.id.clone().unwrap_or(Value::Null), Call::parse(&req)),
            };
            let call = match call {
                Ok(c) => c,
                Err(e) => {
                    if send_bounded(&mut out, &Response::err(id, e), write_timeout).is_err() {
                        return;
                    }
                    continue;
                }
            };
            if let Call::Logs(p) = &call
                && p.follow
            {
                self.follow_logs(id, p, &mut out);
                return;
            }
            if let Call::K8sStart = &call {
                let prev_write_timeout = out.write_timeout().ok().flatten();
                let mut write_failed = false;
                let res = {
                    let mut progress = |m: &str| {
                        if write_failed {
                            return;
                        }
                        let note = api::Notification {
                            jsonrpc: api::VERSION.into(),
                            method: "k8s.progress".into(),
                            params: serde_json::json!({ "message": m }),
                        };
                        if send_bounded(&mut out, &note, write_timeout).is_err() {
                            write_failed = true;
                        }
                    };
                    self.k8s_start(&mut progress).and_then(|s| {
                        serde_json::to_value(s)
                            .map_err(|e| RpcError::new(api::INTERNAL_ERROR, e.to_string()))
                    })
                };
                if write_failed {
                    return;
                }
                let resp = match res {
                    Ok(v) => Response::ok(id, v),
                    Err(e) => Response::err(id, e),
                };
                if send_bounded(&mut out, &resp, write_timeout).is_err() {
                    return;
                }
                if out.set_write_timeout(prev_write_timeout).is_err() {
                    return;
                }
                continue;
            }
            if let Call::K8sReset {
                images,
                progress: true,
            } = &call
            {
                if self.serve_k8s_reset(id, *images, &mut out).is_err() {
                    return;
                }
                continue;
            }
            if let Call::MachineCreate(c) = &call {
                let prev_write_timeout = out.write_timeout().ok().flatten();
                let mut write_failed = false;
                let res = {
                    let mut progress = |m: &str| {
                        if write_failed {
                            return;
                        }
                        let note = api::Notification {
                            jsonrpc: api::VERSION.into(),
                            method: "machine.progress".into(),
                            params: serde_json::json!({ "message": m }),
                        };
                        if send_bounded(&mut out, &note, write_timeout).is_err() {
                            write_failed = true;
                        }
                    };
                    self.machine_create(c, &mut progress)
                };
                if write_failed {
                    return;
                }
                let resp = match res {
                    Ok(v) => Response::ok(id, v),
                    Err(e) => Response::err(id, e),
                };
                if send_bounded(&mut out, &resp, write_timeout).is_err() {
                    return;
                }
                if out.set_write_timeout(prev_write_timeout).is_err() {
                    return;
                }
                continue;
            }
            let shutdown = call == Call::Shutdown;
            let resp = match self.handle(&call) {
                Ok(v) => Response::ok(id, v),
                Err(e) => Response::err(id, e),
            };
            if send_bounded(&mut out, &resp, write_timeout).is_err() {
                return;
            }
            if shutdown {
                let sock = self.home.join("run").join(api::SOCKET_NAME);
                let d = self.clone();
                thread::spawn(move || d.exit(sock));
                return;
            }
        }
    }

    fn serve_k8s_reset(
        self: &Arc<Self>,
        id: Value,
        remove_images: bool,
        out: &mut UnixStream,
    ) -> Result<(), ()> {
        let prev_write_timeout = out.write_timeout().ok().flatten();
        let write_timeout = self.progress_write_timeout();
        let mut write_failed = false;
        let res = {
            let mut progress = |m: &str| {
                if write_failed {
                    return;
                }
                let note = api::Notification {
                    jsonrpc: api::VERSION.into(),
                    method: "k8s.progress".into(),
                    params: serde_json::json!({ "message": m }),
                };
                if send_bounded(out, &note, write_timeout).is_err() {
                    write_failed = true;
                }
            };
            self.k8s_reset(remove_images, &mut progress)
        };
        if write_failed {
            // A progress write failed or timed out (possibly leaving a partial
            // JSON line on the stream). Do not write the terminal response and
            // close the connection now that k8s_reset has finished.
            return Err(());
        }
        let resp = match res {
            Ok(()) => Response::ok(id, Value::Null),
            Err(e) => Response::err(id, e),
        };
        if send_bounded(out, &resp, write_timeout).is_err() {
            return Err(());
        }
        if out.set_write_timeout(prev_write_timeout).is_err() {
            return Err(());
        }
        Ok(())
    }

    pub fn handle(self: &Arc<Self>, call: &Call) -> Result<Value, RpcError> {
        let failed = |m: String| RpcError::new(api::FAILED, m);
        let value = |v: Result<Value, serde_json::Error>| {
            v.map_err(|e| RpcError::new(api::INTERNAL_ERROR, e.to_string()))
        };
        match call {
            Call::Status => value(serde_json::to_value(self.status())),
            Call::Start => {
                self.start().map_err(failed)?;
                value(serde_json::to_value(self.status()))
            }
            Call::Stop { wait } => {
                self.stop(*wait).map_err(failed)?;
                value(serde_json::to_value(self.status()))
            }
            Call::Restart => {
                self.restart().map_err(failed)?;
                value(serde_json::to_value(self.status()))
            }
            Call::Logs(p) => {
                let chunk =
                    read_log(&self.log_path(p.source), p).map_err(|e| failed(format!("{e:#}")))?;
                value(serde_json::to_value(chunk))
            }
            Call::ConfigGet => {
                let v = self.config_view().map_err(|e| failed(format!("{e:#}")))?;
                value(serde_json::to_value(v))
            }
            Call::ConfigSet(values) => {
                let v = self.set_config(values)?;
                value(serde_json::to_value(v))
            }
            Call::Stats => value(serde_json::to_value(self.stats())),
            Call::Version => value(serde_json::to_value(self.status().versions)),
            Call::Shutdown => Ok(Value::Null),
            Call::MachineList => {
                let files = self.files_path();
                let list =
                    crate::machines::list(&self.home).map_err(|e| failed(format!("{e:#}")))?;
                let list: Vec<_> = list
                    .into_iter()
                    .map(|m| crate::machines::Machine::from_info(m, files.as_deref()))
                    .collect();
                value(serde_json::to_value(list))
            }
            Call::MachineInfo { name } => {
                let m = crate::machines::info(&self.home, name)
                    .map_err(|e| failed(format!("{e:#}")))?;
                let files = self.files_path();
                value(serde_json::to_value(crate::machines::Machine::from_info(
                    m,
                    files.as_deref(),
                )))
            }
            Call::MachineCreate(c) => self.machine_create(c, &mut |_| {}),
            Call::MachineStart { name }
            | Call::MachineStop { name }
            | Call::MachineDelete { name }
            | Call::MachineDefault { name } => {
                use kat_proto::machine::MachineMsg;
                let name = name.clone();
                let req = match call {
                    Call::MachineStart { .. } => MachineMsg::Start { name },
                    Call::MachineStop { .. } => MachineMsg::Stop { name },
                    Call::MachineDelete { .. } => MachineMsg::Delete { name },
                    _ => MachineMsg::SetDefault { name },
                };
                crate::machines::simple(&self.home, &req).map_err(|e| failed(format!("{e:#}")))?;
                Ok(Value::Null)
            }
            Call::K8sStart => {
                let st = self.k8s_start(&mut |m| dlog!("k8s: {m}"))?;
                value(serde_json::to_value(st))
            }
            Call::K8sStop => {
                self.k8s_stop(true)?;
                Ok(Value::Null)
            }
            Call::K8sReset { images, .. } => {
                self.k8s_reset(*images, &mut |_| {})?;
                Ok(Value::Null)
            }
            Call::K8sKubeconfig => {
                let yaml = self.k8s_kubeconfig()?;
                Ok(serde_json::json!({ "kubeconfig": yaml }))
            }
            Call::K8sSyncImages => {
                let mut noop = |_: &str| {};
                crate::k8s::request(&self.home, &kat_proto::k8s::K8sMsg::SyncImages, &mut noop)
                    .map_err(|e| failed(format!("{e:#}")))?;
                Ok(Value::Null)
            }
            Call::K8sMarkVersion { version } => {
                self.k8s_mark_version(version)?;
                Ok(Value::Null)
            }
        }
    }
    /// Where the guest's files are mounted on the Mac, while they are.
    fn files_path(&self) -> Option<PathBuf> {
        let g = self.lock();
        g.run
            .as_ref()
            .filter(|r| r.mounted)
            .and_then(|r| r.mount_path.clone())
    }

    fn machine_create(
        &self,
        c: &api::MachineCreate,
        progress: &mut dyn FnMut(&str),
    ) -> Result<Value, RpcError> {
        dlog!("machine create {} ({} {:?})", c.name, c.distro, c.release);
        let mut log_progress = |m: &str| {
            dlog!("machine {}: {m}", c.name);
            progress(m);
        };
        let m = crate::machines::create(
            &self.home,
            &c.name,
            &c.distro,
            c.release.as_deref(),
            &mut log_progress,
        )
        .map_err(|e| {
            dlog!("machine create {} failed: {e:#}", c.name);
            RpcError::new(api::FAILED, format!("{e:#}"))
        })?;
        let files = self.files_path();
        serde_json::to_value(crate::machines::Machine::from_info(m, files.as_deref()))
            .map_err(|e| RpcError::new(api::INTERNAL_ERROR, e.to_string()))
    }

    /// Answer with the current tail, then stream `logs.data` notifications
    /// as the file grows, until the client goes away.
    fn follow_logs(&self, id: Value, p: &LogsParams, out: &mut UnixStream) {
        let write_timeout = self.progress_write_timeout();
        let path = self.log_path(p.source);
        let first = match read_log(&path, p) {
            Ok(c) => c,
            Err(e) => {
                let _ = send_bounded(
                    out,
                    &Response::err(id, RpcError::new(api::FAILED, format!("{e:#}"))),
                    write_timeout,
                );
                return;
            }
        };
        let mut offset = first.offset;
        if send_bounded(
            out,
            &Response::ok(id, serde_json::to_value(&first).unwrap_or_default()),
            write_timeout,
        )
        .is_err()
        {
            return;
        }
        loop {
            if client_gone(out, Duration::from_millis(250)) {
                return;
            }
            let next = LogsParams {
                source: p.source,
                lines: None,
                offset: Some(offset),
                follow: false,
            };
            let Ok(chunk) = read_log(&path, &next) else {
                continue;
            };
            let reset = chunk.offset < offset;
            offset = chunk.offset;
            if chunk.data.is_empty() && !reset {
                continue;
            }
            let note = api::Notification {
                jsonrpc: api::VERSION.into(),
                method: "logs.data".into(),
                params: serde_json::to_value(&chunk).unwrap_or_default(),
            };
            if send_bounded(out, &note, write_timeout).is_err() {
                return;
            }
        }
    }
}
