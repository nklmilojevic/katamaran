pub(super) use super::status::{MAX_CHUNK, cpu_percent, proc_usage, read_log, tail_lines};
pub(super) use super::vm::guest_cmdline;
pub(super) use super::*;
pub(super) use serde_json::json;

mod k8s;
mod reset;
mod vm;

fn temp(name: &str) -> PathBuf {
    use std::os::unix::ffi::OsStringExt;
    let template = std::env::temp_dir().join(format!("kat-{name}-XXXXXX"));
    let mut bytes = template.into_os_string().into_vec();
    bytes.push(0);
    let ptr = unsafe { libc::mkdtemp(bytes.as_mut_ptr().cast()) };
    assert!(
        !ptr.is_null(),
        "mkdtemp failed: {}",
        io::Error::last_os_error()
    );
    bytes.pop();
    PathBuf::from(std::ffi::OsString::from_vec(bytes))
}

#[test]
fn guest_cmdline_carries_nofile_kubernetes_and_sysctls() {
    let mut cfg = Config::default();
    assert_eq!(guest_cmdline(&cfg), "kat.nofile=1048576");
    cfg.nofile = 65536;
    cfg.kubernetes = true;
    assert_eq!(guest_cmdline(&cfg), "kat.nofile=65536 kat.k8s=1");
    cfg.sysctls
        .insert("fs.inotify.max_user_instances".into(), "16384".into());
    cfg.sysctls
        .insert("net.ipv4.ip_local_port_range".into(), "1024 65535".into());
    assert_eq!(
        guest_cmdline(&cfg),
        "kat.nofile=65536 kat.k8s=1 kat.sysctl=fs.inotify.max_user_instances=16384 kat.sysctl=net.ipv4.ip_local_port_range=1024%2065535"
    );
}

#[test]
fn tails_lines() {
    assert_eq!(tail_lines(b"a\nb\nc\n", 2), b"b\nc\n");
    assert_eq!(tail_lines(b"a\nb\nc", 2), b"b\nc");
    assert_eq!(tail_lines(b"a\nb\n", 5), b"a\nb\n");
    assert_eq!(tail_lines(b"a\nb\n", 0), b"");
    assert_eq!(tail_lines(b"", 3), b"");
}

#[test]
fn reads_logs_by_lines_and_offset() {
    let dir = temp("logs");
    let path = dir.join("x.log");
    let missing = read_log(&path, &LogsParams::default()).unwrap();
    assert_eq!((missing.data.as_str(), missing.offset), ("", 0));

    fs::write(&path, "one\ntwo\nthree\n").unwrap();
    let tail = read_log(
        &path,
        &LogsParams {
            lines: Some(2),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(tail.data, "two\nthree\n");
    assert_eq!(tail.offset, 14);

    let mut f = OpenOptions::new().append(true).open(&path).unwrap();
    f.write_all(b"four\n").unwrap();
    let more = read_log(
        &path,
        &LogsParams {
            offset: Some(tail.offset),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(more.data, "four\n");
    assert_eq!(more.offset, 19);

    // Recreated and shorter: start over.
    fs::write(&path, "new\n").unwrap();
    let again = read_log(
        &path,
        &LogsParams {
            offset: Some(more.offset),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!((again.data.as_str(), again.offset), ("new\n", 4));

    // Recreated file larger than MAX_CHUNK with offset > len is capped to MAX_CHUNK.
    let big_len = MAX_CHUNK as usize + 1024;
    fs::write(&path, vec![b'a'; big_len]).unwrap();
    let capped = read_log(
        &path,
        &LogsParams {
            offset: Some(big_len as u64 + 100),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(capped.data.len(), MAX_CHUNK as usize);
    assert_eq!(capped.offset, big_len as u64);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn computes_guest_cpu() {
    let a = GuestStats {
        cpu_busy_ticks: 100,
        cpu_total_ticks: 1000,
        ..Default::default()
    };
    let b = GuestStats {
        cpu_busy_ticks: 150,
        cpu_total_ticks: 1200,
        ..Default::default()
    };
    assert_eq!(cpu_percent(&a, &b), 25.0);
    assert_eq!(cpu_percent(&b, &b), 0.0);
    // Counters never go backwards, but a reset must not underflow.
    assert_eq!(cpu_percent(&b, &a), 0.0);
}

fn thread_cpu_ns() -> u64 {
    let mut ts: libc::timespec = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    assert_eq!(
        rc,
        0,
        "clock_gettime(CLOCK_THREAD_CPUTIME_ID) failed: {}",
        io::Error::last_os_error()
    );
    u64::try_from(ts.tv_sec)
        .unwrap()
        .saturating_mul(1_000_000_000)
        .saturating_add(u64::try_from(ts.tv_nsec).unwrap())
}

#[test]
fn reads_own_usage() {
    let (cpu, footprint) = proc_usage(std::process::id()).unwrap();
    assert!(footprint > 0);
    // Spin until this thread actually accumulates 30 ms of CPU time rather
    // than wall-clock time so scheduler/VM preemption on CI cannot leave
    // the process below the threshold.
    let start_thread = thread_cpu_ns();
    let deadline = Instant::now() + Duration::from_secs(5);
    while thread_cpu_ns().saturating_sub(start_thread) < 30_000_000 && Instant::now() < deadline {
        for i in 0..10_000u64 {
            std::hint::black_box(i);
        }
    }
    let spun_ns = thread_cpu_ns().saturating_sub(start_thread);
    assert!(
        spun_ns >= 30_000_000,
        "timed out waiting for thread CPU time ({spun_ns} ns)"
    );
    let (cpu2, _) = proc_usage(std::process::id()).unwrap();
    // ns, not Mach ticks: 30 ms of thread CPU work is at least ~20 ms.
    let delta = cpu2.saturating_sub(cpu);
    assert!(
        delta >= 20_000_000,
        "{delta} ns (cpu={cpu}, cpu2={cpu2}, thread_spun={spun_ns} ns)"
    );
    assert!(proc_usage(u32::MAX >> 1).is_none());
}

pub(super) fn accept_k8s_hello(conn: &mut UnixStream) {
    let hello = kat_proto::k8s::read(&mut *conn).unwrap().unwrap();
    assert_eq!(
        hello,
        kat_proto::k8s::K8sMsg::Hello {
            version: kat_proto::k8s::PROTOCOL_VERSION,
            capabilities: kat_proto::k8s::CAP_START_CONFIG,
        }
    );
    kat_proto::k8s::write(
        &mut *conn,
        &kat_proto::k8s::K8sMsg::HelloAck {
            version: kat_proto::k8s::PROTOCOL_VERSION,
            capabilities: kat_proto::k8s::CAP_START_CONFIG,
        },
    )
    .unwrap();
}
