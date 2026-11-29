use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::AsyncWriteExt;
use tokio::net::{TcpStream, UnixStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::budget::{RelayBudget, UnitsGuard};

const UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const LIMIT_LOG_INTERVAL: Duration = Duration::from_secs(5);
const COPY_BUF_SIZE: usize = 64 << 10;
const RELAY_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// How the Mac's forwarded listener reaches the container's service inside the guest.
#[derive(Clone, Debug)]
pub enum Upstream {
    /// Dial `kat-init`'s `AUTO_FORWARD_PORT` Unix socket and send the target
    /// port as a `u16` little-endian header first.
    AutoForward(PathBuf),
    /// Dial `<dir>/<port>.sock` directly (backed by gvproxy's host-side Unix
    /// forwarder; no port header).
    PerPort(PathBuf),
}

impl Upstream {
    pub fn socket(dir: &Path, port: u16) -> PathBuf {
        dir.join(format!("{port}.sock"))
    }

    pub(super) async fn connect_tracked(
        &self,
        port: u16,
        relays: &LiveRelays,
    ) -> io::Result<Option<UnixStream>> {
        if relays.is_closed() {
            return Ok(None);
        }
        let path = match self {
            Upstream::AutoForward(p) => p.clone(),
            Upstream::PerPort(dir) => Self::socket(dir, port),
        };
        let mut stream = tokio::time::timeout(UPSTREAM_CONNECT_TIMEOUT, UnixStream::connect(&path))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "upstream connect timed out"))??;
        if matches!(self, Upstream::AutoForward(_)) {
            tokio::time::timeout(
                UPSTREAM_CONNECT_TIMEOUT,
                stream.write_all(&port.to_le_bytes()),
            )
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "upstream port header timed out")
            })??;
        }
        if relays.is_closed() {
            return Ok(None);
        }
        Ok(Some(stream))
    }
}

pub(super) struct LimitLog {
    last: Option<Instant>,
    suppressed: u64,
}

impl LimitLog {
    pub(super) fn new() -> Self {
        Self {
            last: None,
            suppressed: 0,
        }
    }

    pub(super) fn record(&mut self, label: &str, port: u16, kind: &str, max: usize) {
        let now = Instant::now();
        if self
            .last
            .is_some_and(|t| now.duration_since(t) < LIMIT_LOG_INTERVAL)
        {
            self.suppressed += 1;
            return;
        }
        if self.suppressed > 0 {
            eprintln!(
                "{} forward {label}:{port} {kind} connection limit ({max}) reached ({} more dropped)",
                crate::daemon::timestamp(),
                self.suppressed
            );
            self.suppressed = 0;
        } else {
            eprintln!(
                "{} forward {label}:{port} {kind} connection limit ({max}) reached",
                crate::daemon::timestamp()
            );
        }
        self.last = Some(now);
    }
}

struct LiveRelaysInner {
    closed: bool,
    handles: Vec<(u64, JoinHandle<()>)>,
    next_id: u64,
}

/// Registry of active client relay tasks for one forwarder session.
///
/// Removing a single port only stops that port's accept tasks so in-flight
/// connections outlive the removal; tearing down the entire forwarder signals
/// cancellation across all relay tasks and drains them bounded by
/// [`RELAY_DRAIN_TIMEOUT`].
#[derive(Clone)]
pub(super) struct LiveRelays {
    state: Arc<Mutex<LiveRelaysInner>>,
    cancel_tx: watch::Sender<bool>,
}

impl Default for LiveRelays {
    fn default() -> Self {
        let (cancel_tx, _) = watch::channel(false);
        Self {
            state: Arc::new(Mutex::new(LiveRelaysInner {
                closed: false,
                handles: Vec::new(),
                next_id: 0,
            })),
            cancel_tx,
        }
    }
}

impl LiveRelays {
    pub(super) fn is_closed(&self) -> bool {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).closed
    }

    pub(super) fn cancel_rx(&self) -> watch::Receiver<bool> {
        self.cancel_tx.subscribe()
    }

    pub(super) fn spawn_relay<F>(&self, fut: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard.closed {
            return;
        }
        guard.next_id += 1;
        let id = guard.next_id;
        let state = Arc::clone(&self.state);
        let handle = crate::runtime::handle().spawn(async move {
            fut.await;
            let mut g = state.lock().unwrap_or_else(|e| e.into_inner());
            g.handles.retain(|(hid, _)| *hid != id);
        });
        guard.handles.push((id, handle));
    }

    pub(super) fn shutdown_and_drain(&self) {
        let handles = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.closed = true;
            std::mem::take(&mut guard.handles)
        };
        let _ = self.cancel_tx.send(true);
        if handles.is_empty() {
            return;
        }
        crate::runtime::block_on(async move {
            let drain = async {
                for (_, h) in handles {
                    let _ = h.await;
                }
            };
            let _ = tokio::time::timeout(RELAY_DRAIN_TIMEOUT, drain).await;
        });
    }
}

pub(super) struct RelayPermit {
    _process: UnitsGuard,
    _class: UnitsGuard,
    _port: Option<UnitsGuard>,
}

impl RelayPermit {
    pub(super) fn try_acquire(
        process_budget: &RelayBudget,
        class_conns: &Arc<AtomicUsize>,
        max_class_conns: usize,
        port_conns: Option<(&Arc<AtomicUsize>, usize)>,
    ) -> Result<Self, (&'static str, usize)> {
        let port_guard = match port_conns {
            Some((counter, max)) => {
                let g = UnitsGuard::try_acquire(counter, 1, max).ok_or(("per-port", max))?;
                Some(g)
            }
            None => None,
        };
        let class_guard = UnitsGuard::try_acquire(class_conns, 1, max_class_conns)
            .ok_or(("class", max_class_conns))?;
        let process_guard = process_budget
            .try_acquire_relay()
            .ok_or(("process", process_budget.max()))?;
        Ok(Self {
            _process: process_guard,
            _class: class_guard,
            _port: port_guard,
        })
    }
}

pub(super) async fn relay_connection(
    mut client: TcpStream,
    upstream: Upstream,
    port: u16,
    relays: LiveRelays,
    _permit: RelayPermit,
) -> io::Result<()> {
    let _ = client.set_nodelay(true);
    let mut cancel = relays.cancel_rx();
    let conn = tokio::select! {
        biased;
        _ = cancel.changed() => return Ok(()),
        res = upstream.connect_tracked(port, &relays) => res?,
    };
    let Some(mut guest) = conn else {
        return Ok(());
    };
    tokio::select! {
        biased;
        _ = cancel.changed() => Ok(()),
        res = tokio::io::copy_bidirectional_with_sizes(&mut client, &mut guest, COPY_BUF_SIZE, COPY_BUF_SIZE) => {
            res.map(|_| ())
        }
    }
}
