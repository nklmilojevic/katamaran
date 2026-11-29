//! katamaran's NFSv3 server: the guest's Docker volumes and container
//! filesystems, exported read-write to the Mac's kernel NFS client.
//!
//! It runs inside the guest and answers on a vsock port; libkrun relays a
//! Unix socket on the Mac to it, and the Mac mounts that socket with
//! `mount_nfs -o proto=ticotsord`. MOUNT and NFS share the one connection,
//! so no portmapper is involved.

pub mod docker;
pub mod fsops;
pub mod fuzz;
pub mod layout;
pub mod nodes;
pub mod rpc;
pub mod server;
pub mod stats;
pub mod xdr;

use std::io;
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;

pub use layout::Layout;
pub use server::Server;

/// Requests worked on at once per connection. The Mac's client keeps up to
/// `readahead` READs in flight on one connection.
pub const WORKERS: usize = 8;

/// RAII guard ensuring `Conn::inflight` is always decremented on exit or panic.
struct InflightGuard(Arc<Conn>);

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.inflight.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Serve one client connection until it closes. Requests are read in order
/// and answered by a small pool, so slow requests do not hold up others;
/// replies go out whole, in whatever order they finish. A quick request
/// that arrives alone, with nothing in flight and nothing more read, is
/// answered by the reader itself: the Mac's client walks small files one
/// call at a time, and handing each call to a worker costs a thread
/// wake-up as long as answering it. Requests that come in a stream (READs
/// with read-ahead) find others in flight or buffered and go to the pool.
///
/// READ replies and WRITE requests are up to 1 MiB, and a fresh buffer that
/// size costs a mapping, page faults and zeroing every time: each thread
/// keeps its reply buffer, and request buffers go back to the reader.
pub fn serve(server: Arc<Server>, stream: UnixStream) -> io::Result<()> {
    let (res, inflight, _closed) = serve_inner(server, stream)?;
    debug_assert_eq!(inflight, 0);
    res
}

fn serve_inner(server: Arc<Server>, stream: UnixStream) -> io::Result<(io::Result<()>, u64, bool)> {
    let (tx, rx) = mpsc::sync_channel::<(Vec<u8>, Instant, InflightGuard)>(WORKERS * 2);
    let rx = Arc::new(Mutex::new(rx));
    let (spare_tx, spare_rx) = mpsc::sync_channel::<Vec<u8>>(WORKERS);
    let conn = Arc::new(Conn {
        server,
        writer: Mutex::new(stream.try_clone()?),
        inflight: AtomicU64::new(0),
        closed: AtomicBool::new(false),
        spare: spare_tx,
    });
    let mut workers = Vec::with_capacity(WORKERS);
    for i in 0..WORKERS {
        let (conn, rx) = (conn.clone(), rx.clone());
        workers.push(
            thread::Builder::new()
                .name(format!("nfs-{i}"))
                .spawn(move || {
                    let mut reply_buf = Vec::new();
                    loop {
                        let (record, arrived, guard) =
                            match rx.lock().unwrap_or_else(|e| e.into_inner()).recv() {
                                Ok(r) => r,
                                Err(_) => return,
                            };
                        if conn.answer(record, arrived, &mut reply_buf, guard).is_err() {
                            return;
                        }
                    }
                })?,
        );
    }
    // Drop the reader's Receiver handle so the channel closes as soon as all
    // worker threads exit (otherwise tx.send() blocks forever if >24 requests
    // were buffered before workers hit a write error).
    drop(rx);
    let mut reader = io::BufReader::with_capacity(256 << 10, stream);
    let mut reply_buf = Vec::new();
    let result = loop {
        if conn.closed.load(Ordering::Acquire) {
            break Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "NFS connection closed",
            ));
        }
        let mut record = spare_rx.try_recv().unwrap_or_default();
        match rpc::read_record(&mut reader, &mut record) {
            Ok(Some(())) => {
                if conn.closed.load(Ordering::Acquire) {
                    break Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "NFS connection closed",
                    ));
                }
                let ahead = conn.inflight.fetch_add(1, Ordering::Relaxed);
                let guard = InflightGuard(conn.clone());
                stats::arrived(ahead);
                let arrived = Instant::now();
                if ahead == 0 && reader.buffer().is_empty() && quick(&record) {
                    if let Err(e) = conn.answer(record, arrived, &mut reply_buf, guard) {
                        conn.closed.store(true, Ordering::Release);
                        let _ = reader.get_ref().shutdown(Shutdown::Both);
                        break Err(e);
                    }
                } else if tx.send((record, arrived, guard)).is_err() {
                    conn.closed.store(true, Ordering::Release);
                    let _ = reader.get_ref().shutdown(Shutdown::Both);
                    break Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "NFS worker pool stopped",
                    ));
                }
            }
            Ok(None) => break Ok(()),
            Err(e) => {
                conn.closed.store(true, Ordering::Release);
                let _ = reader.get_ref().shutdown(Shutdown::Both);
                break Err(e);
            }
        }
    };
    drop(tx);
    for w in workers {
        let _ = w.join();
    }
    let inflight = conn.inflight.load(Ordering::Relaxed);
    let closed = conn.closed.load(Ordering::Acquire);
    drop(conn);
    Ok((result, inflight, closed))
}

/// What the threads serving one connection share.
struct Conn {
    server: Arc<Server>,
    writer: Mutex<UnixStream>,
    /// Requests read and not yet answered.
    inflight: AtomicU64,
    /// Set once a read, send, or write error shuts down the connection.
    closed: AtomicBool,
    /// Request buffers on their way back to the reader.
    spare: mpsc::SyncSender<Vec<u8>>,
}

impl Conn {
    /// Answer one request, building the reply in `reply_buf`.
    fn answer(
        &self,
        record: Vec<u8>,
        arrived: Instant,
        reply_buf: &mut Vec<u8>,
        guard: InflightGuard,
    ) -> io::Result<()> {
        let started = Instant::now();
        let reply = self.server.handle_in(&record, std::mem::take(reply_buf));
        let handled = Instant::now();
        let len = reply.as_ref().map_or(0, Vec::len);
        let mut locked = handled;
        if let Some(mut reply) = reply {
            let mut w = self.writer.lock().unwrap_or_else(|e| e.into_inner());
            locked = Instant::now();
            if let Err(e) = rpc::write_record(&mut *w, &mut reply) {
                self.closed.store(true, Ordering::Release);
                let _ = w.shutdown(Shutdown::Both);
                return Err(e);
            }
            *reply_buf = reply;
        }
        drop(guard);
        let times = stats::Times {
            arrived,
            started,
            handled,
            locked,
            sent: Instant::now(),
        };
        stats::answered(stats::slot(&record), &times, len);
        let _ = self.spare.try_send(record);
        Ok(())
    }
}

/// A request the reader may answer itself: lookups, attributes, access
/// checks and READs, which come from the guest's caches. Calls that change
/// or list directories, and WRITEs, which wait for the disk, go to the pool.
fn quick(record: &[u8]) -> bool {
    match rpc::parse_call(record) {
        Ok(call) if call.prog == server::PROG_NFS && call.vers == 3 => {
            // NULL, GETATTR, LOOKUP, ACCESS, READLINK, READ, FSSTAT, FSINFO,
            // PATHCONF.
            matches!(call.proc_, 0 | 1 | 3 | 4 | 5 | 6 | 18 | 19 | 20)
        }
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::time::Duration;

    fn nfs_call(proc_: u32, args: &[u8]) -> Vec<u8> {
        let cred = rpc::Cred { uid: 1, gid: 1 };
        rpc::call(1, server::PROG_NFS, 3, proc_, cred, args)[4..].to_vec()
    }

    #[test]
    fn quick_requests() {
        assert!(quick(&nfs_call(1, &[])), "GETATTR");
        assert!(quick(&nfs_call(6, &[])), "READ");
        assert!(!quick(&nfs_call(7, &[])), "WRITE");
        assert!(!quick(&nfs_call(17, &[])), "READDIRPLUS");
        assert!(quick(&[0, 0]), "garbage, answered at once");
    }

    #[test]
    fn serve_shuts_down_promptly_on_framing_or_write_error() {
        let d = std::env::temp_dir().join(format!("kat-nfs-lib-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join("volumes/v1/_data")).unwrap();
        let server = Arc::new(Server::new(Layout {
            volumes: d.join("volumes"),
            containers: Box::new(layout::NoContainers),
            machines: d.join("machines"),
        }));

        // Framing error (truncated header) closes cleanly without hanging workers,
        // even if the peer never closes its write half.
        let (mut client, srv) = UnixStream::pair().unwrap();
        let h = thread::spawn({
            let server = server.clone();
            move || serve(server, srv)
        });
        client.write_all(&[0x80, 0x00]).unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        let res = h.join().unwrap();
        assert_eq!(res.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
        drop(client);

        // Peer disconnecting mid-pipelined-requests causes worker/read shutdown
        // and returns promptly without hanging.
        let (mut client, srv) = UnixStream::pair().unwrap();
        let h = thread::spawn({
            let server = server.clone();
            move || serve(server, srv)
        });
        for xid in 1..=4u32 {
            let mut rec = rpc::call(xid, server::PROG_NFS, 3, 16, rpc::Cred::NOBODY, &[]);
            let len = (rec.len() - 4) as u32 | (1 << 31);
            rec[..4].copy_from_slice(&len.to_be_bytes());
            let _ = client.write_all(&rec);
        }
        drop(client);
        let start = Instant::now();
        let _ = h.join().unwrap();
        assert!(start.elapsed() < Duration::from_secs(2));

        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn serve_shuts_down_promptly_on_pipelined_abrupt_drop() {
        let d = std::env::temp_dir().join(format!("kat-nfs-lib-pipelined-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join("volumes/v1/_data")).unwrap();
        let server = Arc::new(Server::new(Layout {
            volumes: d.join("volumes"),
            containers: Box::new(layout::NoContainers),
            machines: d.join("machines"),
        }));

        let mut pipeline = Vec::new();
        for xid in 1..=40u32 {
            let mut rec = rpc::call(xid, server::PROG_NFS, 3, 0, rpc::Cred::NOBODY, &[]);
            let len = (rec.len() - 4) as u32 | (1 << 31);
            rec[..4].copy_from_slice(&len.to_be_bytes());
            pipeline.extend_from_slice(&rec);
        }

        // >24 pipelined NULL RPC calls followed by abrupt client drop must not
        // deadlock serve() on tx.send() after workers exit on EPIPE.
        for round in 0..5 {
            let (mut client, srv) = UnixStream::pair().unwrap();
            let (done_tx, done_rx) = mpsc::channel();
            let h = thread::spawn({
                let server = server.clone();
                move || {
                    let out = serve_inner(server, srv);
                    let _ = done_tx.send(());
                    out
                }
            });
            let _ = client.write_all(&pipeline);
            drop(client);
            let start = Instant::now();
            done_rx
                .recv_timeout(Duration::from_secs(2))
                .unwrap_or_else(|_| {
                    panic!("round {round}: serve_inner deadlocked after abrupt drop")
                });
            assert!(start.elapsed() < Duration::from_secs(2));
            let (_res, inflight, _closed) = h.join().unwrap().unwrap();
            assert_eq!(inflight, 0);
        }

        // Also exercise the public serve() entrypoint directly with 40 pipelined NULL calls.
        let (mut client, srv) = UnixStream::pair().unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        let h = thread::spawn({
            let server = server.clone();
            move || {
                let res = serve(server, srv);
                let _ = done_tx.send(());
                res
            }
        });
        let _ = client.write_all(&pipeline);
        drop(client);
        let start = Instant::now();
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("serve() deadlocked after abrupt drop");
        assert!(start.elapsed() < Duration::from_secs(2));
        let _ = h.join().unwrap();

        // Half-close (SHUT_WR) with 40 pipelined NULL calls must still drain and reply to all 40.
        let (mut client, srv) = UnixStream::pair().unwrap();
        let h = thread::spawn({
            let server = server.clone();
            move || serve_inner(server, srv)
        });
        client.write_all(&pipeline).unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        let mut reply_buf = Vec::new();
        for _ in 0..40 {
            assert!(
                rpc::read_record(&mut client, &mut reply_buf)
                    .unwrap()
                    .is_some()
            );
        }
        assert!(
            rpc::read_record(&mut client, &mut reply_buf)
                .unwrap()
                .is_none()
        );
        let (res, inflight, closed) = h.join().unwrap().unwrap();
        res.unwrap();
        assert_eq!(inflight, 0);
        assert!(!closed);

        std::fs::remove_dir_all(&d).unwrap();
    }
}
