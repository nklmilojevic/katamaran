//! Cache invalidations for the shares, from the VM process (which watches
//! the Mac's files and knows what the guest caches) to the guest kernel. The
//! shares are registered with `/dev/kat_fsnotify` by index first, in the
//! order the host lists them; the agent then listens on [`FSCACHE_PORT`],
//! verifies host connections, writes the `KATF` ready handshake, and writes
//! each frame from the host to the device as one write.

use std::fs::File;
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use kat_proto::FSCACHE_PORT;
use kat_proto::fscache::{read_frame, share_record, write_ready};

use super::{log, sys};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const ACCEPT_ERR_BACKOFF: Duration = Duration::from_millis(50);

pub fn start(dev: Arc<File>, shares: Vec<String>) {
    let spawned = thread::Builder::new()
        .name("fscache".into())
        .spawn(move || {
            if let Err(e) = relay(&dev, &shares) {
                log(&format!("no host cache invalidation: {e}"));
            }
        });
    if let Err(e) = spawned {
        log(&format!("no host cache invalidation: {e}"));
    }
}

fn relay(dev: &File, shares: &[String]) -> io::Result<()> {
    for (i, path) in shares.iter().enumerate() {
        let root = File::open(path)?;
        (&*dev).write_all(&share_record(i as u32, root.as_raw_fd() as u64))?;
    }
    let listener = sys::vsock_listen(FSCACHE_PORT)?;
    loop {
        match sys::vsock_accept_host(&listener) {
            Ok(fd) => {
                let mut stream = UnixStream::from(fd);
                if let Err(e) = serve_conn(dev, &mut stream, HANDSHAKE_TIMEOUT) {
                    log(&format!("cache invalidation connection: {e}"));
                }
            }
            Err(e) => {
                log(&format!("accept on vsock {FSCACHE_PORT}: {e}"));
                thread::sleep(ACCEPT_ERR_BACKOFF);
            }
        }
    }
}

fn serve_conn<W: Write>(
    mut dev: W,
    stream: &mut UnixStream,
    handshake_timeout: Duration,
) -> io::Result<()> {
    {
        let mut ds = sys::DeadlineStream::new(
            stream,
            Instant::now() + handshake_timeout,
            "fscache ready handshake",
        );
        write_ready(&mut ds)?;
    }
    let mut buf = Vec::new();
    while read_frame(stream, &mut buf)?.is_some() {
        if let Err(e) = dev.write_all(&buf) {
            log(&format!("cache invalidation: {e}"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use kat_proto::fscache::{read_ready, write_frame};
    use std::sync::Mutex;

    #[derive(Clone, Default)]
    struct Sink(Arc<Mutex<Vec<Vec<u8>>>>);

    impl Write for Sink {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().push(buf.to_vec());
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn serve_conn_sends_ready_handshake_and_relays_frames() {
        let (mut host, mut guest) = UnixStream::pair().unwrap();
        let sink = Sink::default();
        let sink_bg = sink.clone();
        let h = thread::spawn(move || serve_conn(sink_bg, &mut guest, Duration::from_secs(2)));

        host.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        read_ready(&mut host).unwrap();
        write_frame(&mut host, &[1, 2, 3, 4, 5, 6, 7, 8]).unwrap();
        drop(host);

        h.join().unwrap().unwrap();
        assert_eq!(*sink.0.lock().unwrap(), vec![vec![1, 2, 3, 4, 5, 6, 7, 8]]);
    }

    #[test]
    fn serve_conn_rejects_bad_frame_length() {
        let (mut host, mut guest) = UnixStream::pair().unwrap();
        let sink = Sink::default();
        let h = thread::spawn(move || serve_conn(sink, &mut guest, Duration::from_secs(2)));

        host.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        read_ready(&mut host).unwrap();
        // Frame length 3 is not a multiple of 8 -> InvalidData.
        host.write_all(&3u32.to_le_bytes()).unwrap();
        let err = h.join().unwrap().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }
}
