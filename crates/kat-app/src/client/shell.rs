use anyhow::{Context, Result, bail, ensure};
use std::{
    env,
    fs::OpenOptions,
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

const SHELL: &str = r#"#!/bin/sh
set -eu
dir=${0%/*}
{
    IFS= read -r cli
    IFS= read -r name
    IFS= read -r home
} < "$dir/args"
if [ -n "$home" ]; then export KATAMARAN_HOME="$home"; fi
/bin/rm -- "$dir/args"
exec "$cli" shell "$name" --
"#;

fn write(path: &Path, mode: u32, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(mode)
        .open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

fn prepare(dir: &Path, name: &str, cli: &str, home: &str) -> Result<PathBuf> {
    ensure!(kat_proto::machine::name_ok(name), "Invalid machine name");
    ensure!(
        Path::new(cli).is_absolute()
            && !cli.contains(['\n', '\r', '\0'])
            && !home.contains(['\n', '\r', '\0']),
        "Invalid machine shell path"
    );
    let script = dir.join("Katamaran.command");
    write(
        &dir.join("args"),
        0o600,
        format!("{cli}\n{name}\n{home}\n").as_bytes(),
    )?;
    write(&script, 0o700, SHELL.as_bytes())?;
    Ok(script)
}

pub fn open(name: &str) -> Result<()> {
    let cli = env::var_os("KATAMARAN_BIN")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or(env::current_exe()?.with_file_name("katamaran"));
    let home = env::var("KATAMARAN_HOME").unwrap_or_default();
    let dir = tempfile::Builder::new()
        .prefix("katamaran-shell-")
        .permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700))
        .tempdir()?;
    let script = prepare(
        dir.path(),
        name,
        cli.to_str().context("Invalid binary path")?,
        &home,
    )?;
    let args = dir.path().join("args");
    let status = Command::new("/usr/bin/open")
        .args(["-a", "/System/Applications/Utilities/Terminal.app", "--"])
        .arg(script)
        .status()?;
    ensure!(
        status.success(),
        "Terminal could not open the machine shell"
    );
    let start = Instant::now();
    while args.try_exists()? {
        if start.elapsed() >= Duration::from_secs(20) {
            bail!("Terminal did not start the shell within 20 seconds");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn launch_arguments_are_data_only() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cli = dir.path().join("fake ' $cli");
        write(
            &cli,
            0o700,
            b"#!/bin/sh\nprintf '%s\\n' \"$@\" \"$KATAMARAN_HOME\"\n",
        )?;
        let script = prepare(dir.path(), "dev", cli.to_str().unwrap(), "/user/$(false)")?;
        let result = Command::new("/bin/sh").arg(script).output()?;
        assert!(result.status.success());
        assert_eq!(result.stdout, b"shell\ndev\n--\n/user/$(false)\n");
        assert!(!dir.path().join("args").exists());
        assert!(prepare(dir.path(), "dev;exit", "/kat", "").is_err());
        assert!(prepare(dir.path(), "dev", "/kat\nexit", "").is_err());
        Ok(())
    }
}
