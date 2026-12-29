use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

fn root() -> PathBuf {
    // EXTERNAL: macOS sockaddr_un.sun_path is 104 bytes including the NUL terminator.
    std::fs::canonicalize(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")).unwrap()
}

fn katamaran() -> PathBuf {
    root().join("target/release/katamaran")
}

fn cli(home: &Path, user_home: Option<&Path>, args: &[&str]) -> Output {
    let mut cmd = Command::new(katamaran());
    cmd.args(args)
        .env("KATAMARAN_HOME", home)
        .stdin(Stdio::null());
    if let Some(h) = user_home {
        cmd.env("HOME", h);
    }
    cmd.output().expect("run katamaran")
}

fn ok(out: &Output, what: &str) -> String {
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(
        out.status.success(),
        "{what} failed ({}):\nstdout:\n{stdout}\nstderr:\n{}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    stdout
}

fn status_json(home: &Path) -> serde_json::Value {
    let out = cli(home, None, &["status", "--json"]);
    serde_json::from_str(&ok(&out, "status --json")).unwrap()
}

fn wait_until(what: &str, timeout: Duration, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(100));
    }
}

struct Daemon {
    child: Child,
    home: PathBuf,
}

impl Daemon {
    fn spawn(home: &Path) -> Daemon {
        std::fs::create_dir_all(home).unwrap();
        let child = Command::new(katamaran())
            .arg("daemon")
            .env("KATAMARAN_HOME", home)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn katamaran daemon");
        let d = Daemon {
            child,
            home: home.to_path_buf(),
        };
        let sock = home.join("run/daemon.sock");
        wait_until("the daemon socket", Duration::from_secs(10), || {
            UnixStream::connect(&sock).is_ok()
        });
        d
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            unsafe { libc::kill(self.child.id() as i32, libc::SIGTERM) };
            for _ in 0..600 {
                if let Ok(Some(_)) = self.child.try_wait() {
                    break;
                }
                thread::sleep(Duration::from_millis(100));
            }
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        let _ = std::fs::remove_dir_all(&self.home);
    }
}

fn docker_ping(socket: &Path) -> String {
    let mut s = UnixStream::connect(socket).expect("connect docker socket");
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s.write_all(b"GET /_ping HTTP/1.1\r\nHost: docker\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut resp = String::new();
    let _ = s.read_to_string(&mut resp);
    resp
}

#[test]
#[ignore = "boots the system VM; run with `cargo xtask test-vm`"]
fn daemon_runs_the_vm_for_the_cli() {
    let home = root().join(format!("target/tdh-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&home);
    std::fs::create_dir_all(&home).unwrap();
    ok(
        &cli(
            &home,
            None,
            &["config", "set", "cpus=2", "memory=2G", "mount=off"],
        ),
        "config set",
    );
    let mut daemon = Daemon::spawn(&home);
    assert_eq!(status_json(&home)["state"], "stopped");

    let t = Instant::now();
    let start = ok(&cli(&home, None, &["start"]), "start");
    let took = t.elapsed();
    assert!(start.contains("Docker ready in"), "start: {start}");
    eprintln!("start: {} (wall {took:?})", start.trim());

    let s = status_json(&home);
    assert_eq!(s["state"], "running", "{s}");
    assert_eq!(s["docker"]["state"], "ready", "{s}");
    assert_eq!(s["vm"]["cpus"], 2, "{s}");
    assert_eq!(s["vm"]["memory_mib"], 2048, "{s}");
    assert_eq!(s["mount"]["enabled"], false, "{s}");
    assert_eq!(s["daemon"]["pid"], daemon.child.id(), "{s}");
    let sock = PathBuf::from(s["docker"]["socket"].as_str().unwrap());
    assert!(docker_ping(&sock).starts_with("HTTP/1.1 200"));

    let human = ok(&cli(&home, None, &["status"]), "status");
    assert!(human.starts_with("katamaran: running"), "{human}");
    assert!(human.contains("2 CPUs · 2048 MiB"), "{human}");

    wait_until("a usage sample", Duration::from_secs(10), || {
        status_json(&home)["usage"]["guest_mem_total_mib"]
            .as_u64()
            .is_some_and(|m| m > 1000)
    });

    let logs = ok(&cli(&home, None, &["logs", "-n", "100"]), "logs");
    assert!(logs.contains("docker ready"), "logs: {logs}");
    assert!(logs.contains("state starting -> running"), "logs: {logs}");

    let mut follower = Command::new(katamaran())
        .args(["logs", "-f", "-n", "1"])
        .env("KATAMARAN_HOME", &home)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let (tx, rx) = mpsc::channel();
    let stdout = follower.stdout.take().unwrap();
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    thread::sleep(Duration::from_millis(500));
    ok(
        &cli(&home, None, &["config", "set", "cpus", "1"]),
        "config set",
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut seen = Vec::new();
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(left) {
            Ok(l) if l.contains("config saved") => break,
            Ok(l) => seen.push(l),
            Err(_) => panic!("follower never saw the config change; got {seen:?}"),
        }
    }
    let _ = follower.kill();
    let _ = follower.wait();
    let pending = ok(&cli(&home, None, &["status"]), "status");
    assert!(pending.contains("pending"), "{pending}");
    ok(
        &cli(&home, None, &["config", "set", "cpus", "2"]),
        "config set",
    );

    let second = cli(&home, None, &["daemon", "--no-log-file"]);
    assert!(!second.status.success());
    assert!(
        String::from_utf8_lossy(&second.stderr).contains("already running"),
        "{second:?}"
    );
    let run = cli(&home, None, &["run"]);
    assert!(!run.status.success());
    assert!(String::from_utf8_lossy(&run.stderr).contains("already running"));
    let again = ok(&cli(&home, None, &["start"]), "start again");
    assert!(again.contains("already running"), "{again}");

    let stop = ok(&cli(&home, None, &["stop"]), "stop");
    assert!(stop.contains("stopped in"), "stop: {stop}");
    eprintln!("stop: {}", stop.trim());
    let s = status_json(&home);
    assert_eq!(s["state"], "stopped", "{s}");
    assert_eq!(s["docker"]["state"], "stopped", "{s}");
    assert!(s.get("vm").is_none(), "{s}");
    assert!(matches!(daemon.child.try_wait(), Ok(None)));

    ok(&cli(&home, None, &["restart"]), "restart");
    assert_eq!(status_json(&home)["state"], "running");
    unsafe { libc::kill(daemon.child.id() as i32, libc::SIGTERM) };
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(s) = daemon.child.try_wait().unwrap() {
            break s;
        }
        assert!(Instant::now() < deadline, "daemon did not exit on SIGTERM");
        thread::sleep(Duration::from_millis(100));
    };
    assert!(status.success(), "daemon exited with {status}");
    assert!(!home.join("run/daemon.sock").exists());
    let log = std::fs::read_to_string(home.join("logs/daemon.log")).unwrap();
    assert!(log.contains("VM stopped"), "{log}");
}

fn container_nofile(socket: &Path) -> (String, String) {
    let out = Command::new("docker")
        .env("DOCKER_HOST", format!("unix://{}", socket.display()))
        .env_remove("DOCKER_CONTEXT")
        .args([
            "run",
            "--rm",
            "alpine:3.24.4",
            "sh",
            "-c",
            "ulimit -Sn; ulimit -Hn",
        ])
        .output()
        .expect("run docker");
    let stdout = ok(&out, "docker run ulimit");
    let mut lines = stdout.lines().map(str::to_owned);
    (
        lines.next().unwrap_or_default(),
        lines.next().unwrap_or_default(),
    )
}

#[test]
#[ignore = "boots the system VM and uses the internet; run with `cargo xtask test-vm`"]
fn containers_inherit_the_configured_nofile_limit() {
    let home = root().join(format!("target/tdn-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&home);
    std::fs::create_dir_all(&home).unwrap();
    // EXTERNAL: Above the kernel's stock fs.nr_open (1048576), so init must raise it.
    ok(
        &cli(
            &home,
            None,
            &[
                "config",
                "set",
                "cpus=2",
                "memory=2G",
                "mount=off",
                "nofile=2097152",
            ],
        ),
        "config set",
    );
    let _daemon = Daemon::spawn(&home);
    ok(&cli(&home, None, &["start"]), "start");
    let s = status_json(&home);
    let sock = PathBuf::from(s["docker"]["socket"].as_str().unwrap());
    assert_eq!(
        container_nofile(&sock),
        ("2097152".into(), "2097152".into())
    );

    ok(
        &cli(&home, None, &["config", "set", "nofile=1048576"]),
        "config set",
    );
    let saved = std::fs::read_to_string(home.join("config.toml")).unwrap();
    assert!(!saved.contains("nofile"), "{saved}");
    ok(&cli(&home, None, &["restart"]), "restart");
    assert_eq!(
        container_nofile(&sock),
        ("1048576".into(), "1048576".into())
    );
}

fn vm_sysctl(home: &Path, key: &str) -> String {
    ok(
        &cli(home, None, &["vm", "exec", "-n", "--", "sysctl", "-n", key]),
        &format!("vm exec sysctl -n {key}"),
    )
    .trim()
    .to_string()
}

#[test]
#[ignore = "boots the system VM; run with `cargo xtask test-vm`"]
fn guest_raises_default_inotify_limits_and_persists_configured_sysctls() {
    let home = root().join(format!("target/tds-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&home);
    std::fs::create_dir_all(&home).unwrap();
    ok(
        &cli(
            &home,
            None,
            &["config", "set", "cpus=2", "memory=2G", "mount=off"],
        ),
        "config set",
    );
    let _daemon = Daemon::spawn(&home);
    ok(&cli(&home, None, &["start"]), "start");

    let instances: u64 = vm_sysctl(&home, "fs.inotify.max_user_instances")
        .parse()
        .expect("max_user_instances int");
    let watches: u64 = vm_sysctl(&home, "fs.inotify.max_user_watches")
        .parse()
        .expect("max_user_watches int");
    let map_count: u64 = vm_sysctl(&home, "vm.max_map_count")
        .parse()
        .expect("vm.max_map_count int");
    assert!(instances >= 8192, "expected >= 8192, got {instances}");
    assert!(watches >= 1_048_576, "expected >= 1048576, got {watches}");
    assert!(map_count >= 262_144, "expected >= 262144, got {map_count}");

    ok(
        &cli(
            &home,
            None,
            &[
                "config",
                "set",
                "sysctls=fs.inotify.max_user_instances=4096,vm.max_map_count=524288,net.ipv4.ip_local_port_range=10000 60000",
            ],
        ),
        "config set sysctls",
    );
    let got = ok(
        &cli(&home, None, &["config", "get", "sysctls"]),
        "config get sysctls",
    );
    assert_eq!(
        got.trim(),
        "fs.inotify.max_user_instances=4096,net.ipv4.ip_local_port_range=10000 60000,vm.max_map_count=524288"
    );
    ok(&cli(&home, None, &["restart"]), "restart with sysctls");
    assert_eq!(vm_sysctl(&home, "fs.inotify.max_user_instances"), "4096");
    let watches_after: u64 = vm_sysctl(&home, "fs.inotify.max_user_watches")
        .parse()
        .expect("max_user_watches int");
    assert!(watches_after >= 1_048_576, "got {watches_after}");
    assert_eq!(vm_sysctl(&home, "vm.max_map_count"), "524288");
    let port_range = vm_sysctl(&home, "net.ipv4.ip_local_port_range");
    assert_eq!(
        port_range.split_whitespace().collect::<Vec<_>>(),
        vec!["10000", "60000"]
    );
    assert!(status_json(&home).get("error").is_none());

    ok(
        &cli(
            &home,
            None,
            &[
                "config",
                "set",
                "sysctls=vm.katamaran_nonexistent_test_knob=1,vm.max_map_count=300000",
            ],
        ),
        "config set bad sysctl",
    );
    ok(&cli(&home, None, &["restart"]), "restart with bad sysctl");
    assert_eq!(vm_sysctl(&home, "vm.max_map_count"), "300000");
    let st = status_json(&home);
    assert_eq!(st["docker"]["state"], "ready", "{st}");
    let err = st["error"].as_str().unwrap_or_default();
    assert!(
        err.contains("sysctl:") && err.contains("vm.katamaran_nonexistent_test_knob"),
        "expected sysctl error in status, got: {st}"
    );

    ok(
        &cli(&home, None, &["config", "set", "sysctls="]),
        "clear sysctls",
    );
    let saved = std::fs::read_to_string(home.join("config.toml")).unwrap();
    assert!(!saved.contains("sysctls"), "{saved}");
    ok(&cli(&home, None, &["restart"]), "restart after clear");
    let restored: u64 = vm_sysctl(&home, "fs.inotify.max_user_instances")
        .parse()
        .expect("max_user_instances int");
    assert!(restored >= 8192, "expected >= 8192, got {restored}");
    assert!(status_json(&home).get("error").is_none());
}

fn vm_sh(home: &Path, script: &str) -> String {
    ok(
        &cli(home, None, &["vm", "exec", "-n", "--", "sh", "-c", script]),
        &format!("vm exec sh -c {script}"),
    )
    .trim()
    .to_string()
}

struct ContainerGuard {
    socket: PathBuf,
    names: Vec<String>,
}

impl Drop for ContainerGuard {
    fn drop(&mut self) {
        if self.names.is_empty() {
            return;
        }
        let mut cmd = Command::new("docker");
        cmd.env("DOCKER_HOST", format!("unix://{}", self.socket.display()))
            .env_remove("DOCKER_CONTEXT")
            .args(["rm", "-f"]);
        for name in &self.names {
            cmd.arg(name);
        }
        let _ = cmd.output();
    }
}

#[test]
#[ignore = "boots the system VM; run with `cargo xtask test-vm`"]
fn ksm_is_off_by_default_and_merges_container_pages_when_enabled() {
    let pid = std::process::id();
    let home = root().join(format!("target/tdk-{pid}"));
    let _ = std::fs::remove_dir_all(&home);
    std::fs::create_dir_all(&home).unwrap();
    ok(
        &cli(
            &home,
            None,
            &["config", "set", "cpus=2", "memory=2G", "mount=off"],
        ),
        "config set",
    );
    let _daemon = Daemon::spawn(&home);
    ok(&cli(&home, None, &["start"]), "start");

    assert_eq!(
        vm_sh(&home, "zcat /proc/config.gz | grep -x CONFIG_KSM=y"),
        "CONFIG_KSM=y"
    );
    assert_eq!(vm_sh(&home, "cat /sys/kernel/mm/ksm/run"), "0");
    assert_eq!(
        vm_sh(
            &home,
            "grep '^ksm_merge_any:' /proc/$(pidof containerd | awk '{print $1}')/ksm_stat"
        ),
        "ksm_merge_any: no"
    );

    ok(
        &cli(&home, None, &["config", "set", "ksm=true"]),
        "config set ksm=true",
    );
    ok(&cli(&home, None, &["restart"]), "restart with ksm");

    let st = status_json(&home);
    assert!(st.get("error").is_none(), "{st}");
    assert_eq!(st["ksm"], true, "{st}");
    assert!(st["config"].get("ksm").is_none(), "{st}");
    assert_eq!(vm_sh(&home, "cat /sys/kernel/mm/ksm/run"), "1");
    assert_eq!(
        vm_sh(&home, "cat /sys/kernel/mm/ksm/sleep_millisecs"),
        "200"
    );
    assert_eq!(
        vm_sh(
            &home,
            "grep '^ksm_merge_any:' /proc/$(pidof containerd | awk '{print $1}')/ksm_stat"
        ),
        "ksm_merge_any: yes"
    );

    let sock = PathBuf::from(st["docker"]["socket"].as_str().unwrap());
    let merge_flag = ok(
        &Command::new("docker")
            .env("DOCKER_HOST", format!("unix://{}", sock.display()))
            .env_remove("DOCKER_CONTEXT")
            .args([
                "run",
                "--rm",
                "alpine:3.24.4",
                "grep",
                "^ksm_merge_any:",
                "/proc/self/ksm_stat",
            ])
            .output()
            .expect("run docker ksm_stat"),
        "docker run ksm_stat",
    );
    assert_eq!(merge_flag.trim(), "ksm_merge_any: yes");

    let mut guard = ContainerGuard {
        socket: sock.clone(),
        names: Vec::new(),
    };
    let awk_script = "BEGIN { s=\"katamaran-ksm-page-pattern-0123456789abcdef\"; for (i=0; i<17; i++) s=s s; t=s \"1\"; print \"ready\"; fflush(); system(\"sleep 180\") }";
    for idx in [1, 2] {
        let name = format!("kat-ksm-test-{pid}-{idx}");
        ok(
            &Command::new("docker")
                .env("DOCKER_HOST", format!("unix://{}", sock.display()))
                .env_remove("DOCKER_CONTEXT")
                .args([
                    "run",
                    "-d",
                    "--name",
                    &name,
                    "alpine:3.24.4",
                    "awk",
                    awk_script,
                ])
                .output()
                .expect("run docker ksm filler"),
            &format!("docker run {name}"),
        );
        guard.names.push(name);
    }

    wait_until("KSM pages_sharing > 0", Duration::from_secs(120), || {
        vm_sh(&home, "cat /sys/kernel/mm/ksm/pages_sharing")
            .parse::<u64>()
            .is_ok_and(|n| n > 0)
    });
    drop(guard);

    ok(
        &cli(&home, None, &["config", "set", "ksm=false"]),
        "config set ksm=false",
    );
    let saved = std::fs::read_to_string(home.join("config.toml")).unwrap();
    assert!(!saved.contains("ksm"), "{saved}");
    ok(&cli(&home, None, &["restart"]), "restart with ksm=false");
    assert_eq!(vm_sh(&home, "cat /sys/kernel/mm/ksm/run"), "0");
    assert_eq!(
        vm_sh(
            &home,
            "grep '^ksm_merge_any:' /proc/$(pidof containerd | awk '{print $1}')/ksm_stat"
        ),
        "ksm_merge_any: no"
    );
}

struct Installed {
    home: PathBuf,
    user_home: PathBuf,
    label: String,
}

impl Drop for Installed {
    fn drop(&mut self) {
        let target = format!("gui/{}/{}", unsafe { libc::getuid() }, self.label);
        let _ = Command::new("launchctl")
            .args(["bootout", &target])
            .stderr(Stdio::null())
            .status();
        let _ = std::fs::remove_dir_all(&self.user_home);
        let _ = std::fs::remove_dir_all(&self.home);
    }
}

fn loaded(label: &str) -> bool {
    Command::new("launchctl")
        .args([
            "print",
            &format!("gui/{}/{label}", unsafe { libc::getuid() }),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap()
        .success()
}

#[test]
#[ignore = "installs a suffixed LaunchAgent and boots the VM; run with `cargo xtask test-vm`"]
fn setup_installs_a_launch_agent_and_uninstall_removes_it() {
    let pid = std::process::id();
    let home = root().join(format!("target/tsh-{pid}"));
    let user_home = root().join(format!("target/tsu-{pid}"));
    let _ = std::fs::remove_dir_all(&home);
    let _ = std::fs::remove_dir_all(&user_home);
    std::fs::create_dir_all(user_home.join(".local/bin")).unwrap();
    let suffix = format!("tsh-{pid}");
    let label = format!("dev.katamaran.daemon.{suffix}");
    let guard = Installed {
        home: home.clone(),
        user_home: user_home.clone(),
        label: label.clone(),
    };
    ok(
        &cli(
            &home,
            Some(&user_home),
            &["config", "set", "cpus=2", "memory=2G", "mount=off"],
        ),
        "config set",
    );

    let out = ok(&cli(&home, Some(&user_home), &["setup"]), "setup");
    eprintln!("{out}");
    let plist = user_home.join(format!("Library/LaunchAgents/{label}.plist"));
    assert!(plist.is_file(), "{out}");
    assert!(loaded(&label));
    let link = user_home.join(format!(".local/bin/kat-{suffix}"));
    assert_eq!(std::fs::read_link(&link).unwrap(), katamaran());
    let context = format!("katamaran-{suffix}");
    let docker = |args: &[&str]| {
        Command::new("docker")
            .args(args)
            .env("HOME", &user_home)
            .env_remove("DOCKER_HOST")
            .env_remove("DOCKER_CONTEXT")
            .output()
    };
    if let Ok(inspect) = docker(&["context", "inspect", &context]) {
        assert!(inspect.status.success(), "{out}");
        let text = String::from_utf8_lossy(&inspect.stdout);
        assert!(text.contains(&home.join("run/docker.sock").display().to_string()));
        let current = docker(&["context", "show"]).unwrap();
        assert_ne!(String::from_utf8_lossy(&current.stdout).trim(), context);
    }

    let start = ok(&cli(&home, Some(&user_home), &["start"]), "start");
    assert!(
        start.contains("Docker ready") || start.contains("already running"),
        "{start}"
    );
    let s = status_json(&home);
    assert_eq!(s["daemon"]["launchd_label"], label.as_str(), "{s}");
    let first_pid = s["daemon"]["pid"].as_u64().unwrap();

    // EXTERNAL: KeepAlive: a crashed daemon comes back (launchd throttles respawns to 10 s).
    unsafe { libc::kill(first_pid as i32, libc::SIGABRT) };
    wait_until(
        "launchd to restart the daemon",
        Duration::from_secs(40),
        || {
            let out = cli(&home, None, &["status", "--json"]);
            serde_json::from_slice::<serde_json::Value>(&out.stdout)
                .ok()
                .and_then(|v| v["daemon"]["pid"].as_u64())
                .is_some_and(|p| p != first_pid)
        },
    );
    let restarted = ok(
        &cli(&home, Some(&user_home), &["start"]),
        "start after crash",
    );
    assert!(restarted.contains("Docker ready") || restarted.contains("already running"));

    let out = ok(&cli(&home, Some(&user_home), &["uninstall"]), "uninstall");
    eprintln!("{out}");
    assert!(!plist.exists());
    assert!(!loaded(&label));
    assert!(std::fs::symlink_metadata(&link).is_err());
    assert!(UnixStream::connect(home.join("run/daemon.sock")).is_err());
    if let Ok(inspect) = docker(&["context", "inspect", &context]) {
        assert!(!inspect.status.success());
    }
    drop(guard);
}
