use std::fs;
use std::io;
use std::net::TcpListener;
#[cfg(test)]
use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt;
#[cfg(test)]
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
#[cfg(test)]
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use anyhow::{Context, bail};
use kat_proto::k8s::{self, CHUNK, K8sMsg};
#[cfg(test)]
use tokio::io::ReadBuf;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{
    TcpListener as TokioTcpListener, TcpStream as TokioTcpStream,
    UnixListener as TokioUnixListener, UnixStream as TokioUnixStream,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::{
    ConnGuard, DEFAULT_API_PORT, MAX_CONNS, api_socket_path, proxy_socket_path, socket_path,
};

const ACCEPT_ERR_BACKOFF: Duration = Duration::from_millis(50);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
const RELAY_BUF_SIZE: usize = 64 << 10;

pub(super) fn subscribe_if_running(tx: &watch::Sender<bool>) -> Option<watch::Receiver<bool>> {
    let rx = tx.subscribe();
    if *rx.borrow() { None } else { Some(rx) }
}

/// Relays `127.0.0.1:<port>` on macOS to `<home>/run/k8s-api.sock`, and
/// `<home>/run/k8s-proxy.sock` to the guest's `kubectl proxy`.
pub struct ApiProxy {
    pub port: u16,
    shutdown_tx: watch::Sender<bool>,
    accept_task: Option<JoinHandle<()>>,
    rest: Option<RestProxy>,
}

impl ApiProxy {
    pub fn start(home: &Path) -> io::Result<ApiProxy> {
        let rest = RestProxy::start(home)?;
        let api_socket = api_socket_path(home);
        let listener = TcpListener::bind(("127.0.0.1", DEFAULT_API_PORT))
            .or_else(|_| TcpListener::bind(("127.0.0.1", 0)))?;
        listener.set_nonblocking(true)?;
        let port = listener.local_addr()?.port();
        let rt = crate::runtime::handle();
        let tokio_listener = {
            let _g = rt.enter();
            TokioTcpListener::from_std(listener)?
        };
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let active = Arc::new(AtomicUsize::new(0));
        let task_shutdown_tx = shutdown_tx.clone();
        let accept_task = rt.spawn(async move {
            loop {
                let accepted = tokio::select! {
                    biased;
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                        continue;
                    }
                    res = tokio_listener.accept() => res,
                };
                let (client, _) = match accepted {
                    Ok(pair) => pair,
                    Err(e) => {
                        if !*shutdown_rx.borrow() {
                            eprintln!("katamaran: k8s api accept: {e}");
                            tokio::time::sleep(ACCEPT_ERR_BACKOFF).await;
                        }
                        continue;
                    }
                };
                let Some(guard) = ConnGuard::try_acquire(&active, MAX_CONNS) else {
                    eprintln!("katamaran: k8s api: connection limit ({MAX_CONNS}) reached");
                    continue;
                };
                let sock = api_socket.clone();
                let Some(mut cancel) = subscribe_if_running(&task_shutdown_tx) else {
                    break;
                };
                crate::runtime::handle().spawn(async move {
                    let _guard = guard;
                    tokio::select! {
                        biased;
                        _ = cancel.changed() => {}
                        res = relay_tcp_to_unix_async(client, &sock) => {
                            let _ = res;
                        }
                    }
                });
            }
        });
        Ok(ApiProxy {
            port,
            shutdown_tx,
            accept_task: Some(accept_task),
            rest: Some(rest),
        })
    }

    pub fn rest_socket(&self) -> Option<&Path> {
        self.rest.as_ref().map(|r| r.path.as_path())
    }

    pub fn stop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(t) = self.accept_task.take() {
            crate::runtime::block_on(async move {
                let _ = tokio::time::timeout(DRAIN_TIMEOUT, t).await;
            });
        }
        self.rest = None;
    }
}

impl Drop for ApiProxy {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Serves `<home>/run/k8s-proxy.sock`, each connection relayed to the
/// guest's root-only `kubectl proxy` Unix socket via `K8sMsg::Proxy`.
pub(super) struct RestProxy {
    pub(super) path: PathBuf,
    shutdown_tx: watch::Sender<bool>,
    accept_task: Option<JoinHandle<()>>,
}

impl RestProxy {
    pub(super) fn start(home: &Path) -> io::Result<RestProxy> {
        use std::os::unix::net::UnixListener;

        let path = proxy_socket_path(home);
        let _ = fs::remove_file(&path);
        let listener = UnixListener::bind(&path)?;
        if let Err(e) = fs::set_permissions(&path, fs::Permissions::from_mode(0o600)) {
            let _ = fs::remove_file(&path);
            return Err(e);
        }
        if let Err(e) = listener.set_nonblocking(true) {
            let _ = fs::remove_file(&path);
            return Err(e);
        }
        let rt = crate::runtime::handle();
        let tokio_listener = {
            let _g = rt.enter();
            match TokioUnixListener::from_std(listener) {
                Ok(l) => l,
                Err(e) => {
                    let _ = fs::remove_file(&path);
                    return Err(e);
                }
            }
        };
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let home = home.to_path_buf();
        let active = Arc::new(AtomicUsize::new(0));
        let task_shutdown_tx = shutdown_tx.clone();
        let accept_task = rt.spawn(async move {
            loop {
                let accepted = tokio::select! {
                    biased;
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                        continue;
                    }
                    res = tokio_listener.accept() => res,
                };
                let (client, _) = match accepted {
                    Ok(pair) => pair,
                    Err(e) => {
                        if !*shutdown_rx.borrow() {
                            eprintln!("katamaran: k8s rest accept: {e}");
                            tokio::time::sleep(ACCEPT_ERR_BACKOFF).await;
                        }
                        continue;
                    }
                };
                let std_client = match client.into_std() {
                    Ok(c) => c,
                    Err(e) => {
                        eprintln!("katamaran: k8s rest convert socket: {e}");
                        continue;
                    }
                };
                if !crate::peer_is_current_user(&std_client) {
                    eprintln!("katamaran: k8s rest: rejecting peer with mismatched UID");
                    continue;
                }
                let Some(guard) = ConnGuard::try_acquire(&active, MAX_CONNS) else {
                    eprintln!("katamaran: k8s rest: connection limit ({MAX_CONNS}) reached");
                    continue;
                };
                let home = home.clone();
                let Some(mut cancel) = subscribe_if_running(&task_shutdown_tx) else {
                    break;
                };
                crate::runtime::handle().spawn(async move {
                    let _guard = guard;
                    let Ok(tokio_client) = TokioUnixStream::from_std(std_client) else {
                        return;
                    };
                    tokio::select! {
                        biased;
                        _ = cancel.changed() => {}
                        res = relay_k8s_stream_async(&home, tokio_client, &K8sMsg::Proxy) => {
                            if let Err(e) = res {
                                eprintln!("katamaran: k8s rest: {e:#}");
                            }
                        }
                    }
                });
            }
        });
        Ok(RestProxy {
            path,
            shutdown_tx,
            accept_task: Some(accept_task),
        })
    }
}

impl Drop for RestProxy {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(t) = self.accept_task.take() {
            crate::runtime::block_on(async move {
                let _ = tokio::time::timeout(DRAIN_TIMEOUT, t).await;
            });
        }
        let _ = fs::remove_file(&self.path);
    }
}

/// Async-convertible stream accepted by [`relay_k8s_connect`].
#[cfg(test)]
pub enum TokioDuplex {
    Tcp(TokioTcpStream),
    Unix(TokioUnixStream),
}

#[cfg(test)]
impl AsyncRead for TokioDuplex {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            TokioDuplex::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            TokioDuplex::Unix(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

#[cfg(test)]
impl AsyncWrite for TokioDuplex {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            TokioDuplex::Tcp(s) => Pin::new(s).poll_write(cx, buf),
            TokioDuplex::Unix(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            TokioDuplex::Tcp(s) => Pin::new(s).poll_flush(cx),
            TokioDuplex::Unix(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            TokioDuplex::Tcp(s) => Pin::new(s).poll_shutdown(cx),
            TokioDuplex::Unix(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// A byte stream the k8s relays can bridge asynchronously.
#[cfg(test)]
pub trait Duplex: Send + Sized + 'static {
    fn into_tokio(self) -> io::Result<TokioDuplex>;
}

#[cfg(test)]
impl Duplex for TcpStream {
    fn into_tokio(self) -> io::Result<TokioDuplex> {
        self.set_nonblocking(true)?;
        let _g = crate::runtime::handle().enter();
        Ok(TokioDuplex::Tcp(TokioTcpStream::from_std(self)?))
    }
}

#[cfg(test)]
impl Duplex for UnixStream {
    fn into_tokio(self) -> io::Result<TokioDuplex> {
        self.set_nonblocking(true)?;
        let _g = crate::runtime::handle().enter();
        Ok(TokioDuplex::Unix(TokioUnixStream::from_std(self)?))
    }
}

async fn relay_tcp_to_unix_async(mut client: TokioTcpStream, sock: &Path) -> io::Result<()> {
    let _ = client.set_nodelay(true);
    let mut upstream = tokio::time::timeout(CONNECT_TIMEOUT, TokioUnixStream::connect(sock))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "k8s-api connect timed out"))??;
    tokio::io::copy_bidirectional_with_sizes(
        &mut client,
        &mut upstream,
        RELAY_BUF_SIZE,
        RELAY_BUF_SIZE,
    )
    .await
    .map(|_| ())
}

/// Forward a local TCP port on macOS directly to `guest_addr:guest_port`
/// (e.g. a Pod IP `10.42.x.x` or ClusterIP Service `10.43.x.x`) over vsock.
pub fn forward_guest_tcp(
    home: &Path,
    guest_addr: String,
    guest_port: u16,
    local_port: u16,
) -> anyhow::Result<()> {
    let listener = crate::net::LoopbackTcpListener::bind(local_port)
        .with_context(|| format!("bind 127.0.0.1:{local_port}"))?;
    let bound = listener.local_addr()?.port();
    println!("Forwarding 127.0.0.1:{bound} -> {guest_addr}:{guest_port} (Ctrl-C to stop)");
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    crate::runtime::block_on(serve_guest_tcp_listener(
        home.to_path_buf(),
        listener,
        guest_addr,
        guest_port,
        shutdown_rx,
    ))
}

pub(super) async fn serve_guest_tcp_listener(
    home: PathBuf,
    listener: crate::net::LoopbackTcpListener,
    guest_addr: String,
    guest_port: u16,
    shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let (parts, allowed_addrs) = listener.into_parts()?;
    let allowed = Arc::new(allowed_addrs);
    let active = Arc::new(AtomicUsize::new(0));
    let mut set = tokio::task::JoinSet::new();
    for (std_l, filter_endpoints) in parts {
        let tokio_l = TokioTcpListener::from_std(std_l)?;
        let home = home.clone();
        let addr = guest_addr.clone();
        let active = Arc::clone(&active);
        let allowed = Arc::clone(&allowed);
        let mut shutdown = shutdown.clone();
        set.spawn(async move {
            loop {
                if *shutdown.borrow() {
                    break;
                }
                let accepted = tokio::select! {
                    biased;
                    res = shutdown.changed() => {
                        if res.is_err() || *shutdown.borrow() {
                            break;
                        }
                        continue;
                    }
                    res = tokio_l.accept() => res,
                };
                let (client, peer) = match accepted {
                    Ok(pair) => pair,
                    Err(e) => {
                        if !*shutdown.borrow() {
                            eprintln!("katamaran: k8s forward accept: {e}");
                            tokio::time::sleep(ACCEPT_ERR_BACKOFF).await;
                            continue;
                        }
                        break;
                    }
                };
                if filter_endpoints {
                    let endpoint_allowed = client.local_addr().is_ok_and(|local| {
                        crate::net::LoopbackTcpListener::is_allowed_v4_endpoint(
                            &allowed, local, peer,
                        )
                    });
                    if !endpoint_allowed {
                        tokio::task::yield_now().await;
                        continue;
                    }
                }
                let Some(guard) = ConnGuard::try_acquire(&active, MAX_CONNS) else {
                    eprintln!("katamaran: k8s forward: connection limit ({MAX_CONNS}) reached");
                    continue;
                };
                let home = home.clone();
                let addr = addr.clone();
                let mut cancel = shutdown.clone();
                tokio::spawn(async move {
                    let _guard = guard;
                    if *cancel.borrow() {
                        return;
                    }
                    let _ = client.set_nodelay(true);
                    let req = K8sMsg::Connect {
                        addr: addr.clone(),
                        port: guest_port,
                    };
                    tokio::select! {
                        biased;
                        _ = cancel.changed() => {}
                        res = relay_k8s_stream_async(&home, client, &req) => {
                            if let Err(e) = res {
                                eprintln!("katamaran: k8s forward {addr}:{guest_port}: {e}");
                            }
                        }
                    }
                });
            }
        });
    }
    while set.join_next().await.is_some() {}
    Ok(())
}

#[cfg(test)]
pub fn relay_k8s_connect<S: Duplex>(
    home: &Path,
    client: S,
    addr: &str,
    port: u16,
) -> anyhow::Result<()> {
    let client = client.into_tokio()?;
    let req = K8sMsg::Connect {
        addr: addr.into(),
        port,
    };
    crate::runtime::block_on(relay_k8s_stream_async(home, client, &req))
}

async fn k8s_write_async<W: AsyncWrite + Unpin>(w: &mut W, msg: &K8sMsg) -> io::Result<()> {
    let frame = k8s::encode_frame(msg)?;
    w.write_all(&frame).await?;
    w.flush().await
}

async fn k8s_read_async<R: AsyncRead + Unpin>(r: &mut R) -> io::Result<Option<K8sMsg>> {
    let mut len_buf = [0u8; 4];
    let mut n = 0usize;
    while n < 4 {
        let k = r.read(&mut len_buf[n..]).await?;
        if k == 0 {
            if n == 0 {
                return Ok(None);
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated frame length",
            ));
        }
        n += k;
    }
    let len = k8s::validate_frame_len(u32::from_le_bytes(len_buf) as usize)?;
    let mut body = vec![0u8; len];
    r.read_exact(&mut body).await?;
    Ok(Some(k8s::decode_frame_body(&body)?))
}

async fn connect_handshake_async(home: &Path) -> anyhow::Result<TokioUnixStream> {
    connect_handshake_with_timeout(home, CONNECT_TIMEOUT).await
}

pub(super) async fn connect_handshake_with_timeout(
    home: &Path,
    timeout: Duration,
) -> anyhow::Result<TokioUnixStream> {
    let path = socket_path(home);
    let mut s = tokio::time::timeout(timeout, TokioUnixStream::connect(&path))
        .await
        .map_err(|_| anyhow::anyhow!("connect {} timed out", path.display()))?
        .with_context(|| format!("connect {}", path.display()))?;
    tokio::time::timeout(timeout, async {
        super::finish_handshake_write(k8s_write_async(&mut s, &super::hello_msg()).await)?;
        super::finish_handshake(k8s_read_async(&mut s).await)?;
        Ok::<(), anyhow::Error>(())
    })
    .await
    .map_err(|_| anyhow::anyhow!("k8s handshake on {} timed out", path.display()))??;
    Ok(s)
}

async fn relay_k8s_stream_async<C>(home: &Path, client: C, req: &K8sMsg) -> anyhow::Result<()>
where
    C: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut sock = connect_handshake_async(home).await?;
    k8s_write_async(&mut sock, req).await?;
    match k8s_read_async(&mut sock).await? {
        Some(K8sMsg::Done) => {}
        Some(K8sMsg::Error(e)) => bail!("{e}"),
        other => bail!("unexpected connect reply {other:?}"),
    }

    let (mut sr, mut sw) = sock.into_split();
    let (mut cr, mut cw) = tokio::io::split(client);
    let (done_tx, mut done_rx) = watch::channel(false);

    let up = tokio::spawn(async move {
        let mut buf = vec![0u8; CHUNK];
        loop {
            let n = tokio::select! {
                biased;
                _ = done_rx.changed() => return,
                res = cr.read(&mut buf) => match res {
                    Ok(n) => n,
                    Err(_) => {
                        let _ = k8s_write_async(&mut sw, &K8sMsg::DataEnd).await;
                        return;
                    }
                }
            };
            if n == 0 {
                let _ = k8s_write_async(&mut sw, &K8sMsg::DataEnd).await;
                return;
            }
            if k8s_write_async(&mut sw, &K8sMsg::Data(buf[..n].to_vec()))
                .await
                .is_err()
            {
                return;
            }
        }
    });

    let mut clean_eof = false;
    loop {
        match k8s_read_async(&mut sr).await {
            Ok(Some(K8sMsg::Data(d))) => {
                if cw.write_all(&d).await.is_err() {
                    break;
                }
            }
            Ok(Some(K8sMsg::DataEnd)) => {
                clean_eof = true;
                break;
            }
            Ok(Some(_)) | Ok(None) | Err(_) => break,
        }
    }

    if clean_eof {
        let _ = cw.shutdown().await;
    } else {
        let _ = done_tx.send(true);
    }
    let _ = up.await;
    Ok(())
}
