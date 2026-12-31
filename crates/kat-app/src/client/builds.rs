use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;
use std::{env, path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
};

use super::{Row, component, detail, docker_socket, text};

const LIMIT: usize = 32 * 1024 * 1024;

fn command(operation: &str) -> Result<Command> {
    let mut paths: Vec<_> = env::split_paths(&env::var_os("PATH").unwrap_or_default())
        .filter(|p| p.is_absolute())
        .collect();
    paths.extend(
        [
            "/opt/homebrew/bin",
            "/usr/local/bin",
            "/run/current-system/sw/bin",
            "/nix/var/nix/profiles/default/bin",
            "/Applications/Docker.app/Contents/Resources/bin",
        ]
        .map(PathBuf::from),
    );
    if let Some(home) = env::home_dir() {
        paths.extend([home.join(".nix-profile/bin"), home.join(".docker/bin")]);
    }
    let mut cmd = Command::new("docker");
    cmd.args(["buildx", "history", operation, "--builder", "default"])
        .env("PATH", env::join_paths(paths)?)
        .env(
            "DOCKER_HOST",
            format!("unix://{}", docker_socket()?.display()),
        )
        .env_remove("DOCKER_CONTEXT")
        .env_remove("BUILDX_BUILDER")
        .env("NO_COLOR", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    Ok(cmd)
}

async fn capture(
    mut stream: impl AsyncRead + Unpin,
    deadline: tokio::time::Instant,
    limit: usize,
    tail: bool,
) -> Result<(Vec<u8>, bool)> {
    let mut bytes = std::collections::VecDeque::new();
    let mut buffer = [0; 16 * 1024];
    let mut truncated = false;
    loop {
        let Ok(read) = tokio::time::timeout_at(deadline, stream.read(&mut buffer)).await else {
            break;
        };
        let count = read?;
        if count == 0 {
            break;
        }
        let overflow = (bytes.len() + count).saturating_sub(limit);
        if overflow > 0 {
            truncated = true;
            if tail {
                bytes.drain(..overflow.min(bytes.len()));
            } else {
                bytes.extend(&buffer[..count - overflow]);
                continue;
            }
        }
        bytes.extend(&buffer[count.saturating_sub(limit)..count]);
    }
    Ok((bytes.into(), truncated))
}

fn run(operation: &str, args: &[&str]) -> Result<Vec<u8>> {
    let mut cmd = command(operation)?;
    cmd.args(args);
    let logs = operation == "logs";
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let mut child = cmd
            .spawn()
            .context("Could not run Docker. Install the Docker CLI and buildx plugin.")?;
        let stdout = child.stdout.take().context("Missing stdout")?;
        let stderr = child.stderr.take().context("Missing stderr")?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(if logs { 3 } else { 30 });
        let (status, (mut output, truncated), (errors, err_truncated)) = tokio::try_join!(
            async {
                match tokio::time::timeout_at(deadline, child.wait()).await {
                    Ok(status) => Ok::<_, anyhow::Error>(Some(status?)),
                    Err(_) => {
                        let _ = child.kill().await;
                        Ok(None)
                    }
                }
            },
            capture(stdout, deadline, LIMIT, logs),
            capture(stderr, deadline, if logs { LIMIT } else { 8192 }, true)
        )?;
        if let Some(status) = status {
            if !status.success() {
                let msg = String::from_utf8_lossy(&errors[errors.len().saturating_sub(8192)..]);
                bail!("Docker buildx history {operation} failed ({status})\n{msg}");
            }
        } else if !logs || output.is_empty() && errors.is_empty() {
            bail!("Docker buildx history {operation} timed out");
        }
        if logs {
            output.extend(errors);
            if truncated || err_truncated {
                output.splice(
                    0..0,
                    b"Earlier build output was truncated.\n".iter().copied(),
                );
            }
        } else {
            ensure!(!truncated, "Build history exceeds the 32 MiB limit");
        }
        Ok(output)
    })
}

fn parse_list(bytes: &[u8]) -> Result<Vec<Row>> {
    let mut rows = Vec::new();
    for line in bytes
        .split(|b| *b == b'\n')
        .filter(|v| !v.iter().all(u8::is_ascii_whitespace))
    {
        ensure!(rows.len() < 50_000, "Too many build records");
        let Ok(value) = serde_json::from_slice::<Value>(line) else {
            continue;
        };
        let id = text(&value["ref"])
            .rsplit('/')
            .next()
            .context("Missing build reference")?;
        if component(id).is_err() {
            continue;
        }
        let name = text(&value["name"]);
        let title = if name.is_empty() {
            "Untitled build"
        } else {
            name.rsplit_once(" (")
                .filter(|(_, tail)| tail.ends_with(')'))
                .map_or(name, |(title, _)| title)
        };
        let status = match text(&value["status"]).to_ascii_lowercase().as_str() {
            "running" => "Running",
            "complete" | "completed" => "Completed",
            "cancelled" | "canceled" => "Canceled",
            _ => "Failed",
        };
        let mut subtitle = format!(
            "{status} · {}/{} steps",
            value["completed_steps"].as_u64().unwrap_or_default(),
            value["total_steps"].as_u64().unwrap_or_default()
        );
        if let (Ok(start), Ok(end)) = (
            text(&value["created_at"]).parse::<jiff::Timestamp>(),
            text(&value["completed_at"]).parse::<jiff::Timestamp>(),
        ) && end >= start
        {
            let duration = end.duration_since(start).as_secs_f64();
            subtitle.push_str(&format!(" · {duration:.1}s"));
        }
        rows.push((
            status != "Running",
            std::cmp::Reverse(text(&value["created_at"]).parse::<jiff::Timestamp>().ok()),
            Row::new(
                id,
                title,
                &subtitle,
                super::info::build(&value),
                &["Delete"],
            ),
        ));
    }
    rows.sort_by_key(|(finished, created, _)| (*finished, *created));
    Ok(rows.into_iter().map(|(_, _, row)| row).collect())
}

pub fn list() -> Result<Vec<Row>> {
    parse_list(&run("ls", &["--format", "json"])?)
}

pub fn inspect(id: &str) -> Result<String> {
    component(id)?;
    inspection(&run("inspect", &["--format", "json", "--", id])?)
}

pub fn logs(id: &str) -> Result<String> {
    component(id)?;
    Ok(super::progress::render(&run(
        "logs",
        &["--progress", "plain", "--", id],
    )?))
}

pub fn delete(id: &str) -> Result<()> {
    component(id)?;
    run("rm", &["--", id])?;
    Ok(())
}

pub fn clear() -> Result<()> {
    run("rm", &["--all"])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_target_and_builder_prefix_are_stripped() -> Result<()> {
        let rows = parse_list(br#"{"ref":"default/default/id","name":"kat (release)","status":"complete","completed_steps":4,"total_steps":4}
{"ref":"default/default/other","status":"cancelled"}"#)?;
        assert_eq!(rows[0].id, "id");
        assert_eq!(rows[0].title, "kat");
        assert_eq!(rows[0].subtitle, "Completed · 4/4 steps");
        assert_eq!(rows[1].title, "Untitled build");
        assert!(rows[1].subtitle.starts_with("Canceled"));
        Ok(())
    }

    #[tokio::test]
    async fn active_build_returns_progress_before_eof() -> Result<()> {
        use tokio::io::AsyncWriteExt;
        let (mut writer, reader) = tokio::io::duplex(64);
        writer.write_all(b"#1 build\n").await?;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(20);
        let (bytes, truncated) = capture(reader, deadline, 64, true).await?;
        assert_eq!(bytes, b"#1 build\n");
        assert!(!truncated);
        Ok(())
    }

    #[tokio::test]
    async fn capture_drains_and_keeps_requested_end() -> Result<()> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        assert_eq!(
            capture(&b"hello"[..], deadline, 3, false).await?,
            (b"hel".to_vec(), true)
        );
        assert_eq!(
            capture(&b"hello"[..], deadline, 3, true).await?,
            (b"llo".to_vec(), true)
        );
        let bytes = vec![42; 50_000];
        assert_eq!(
            capture(bytes.as_slice(), deadline, 70, false).await?,
            (vec![42; 70], true)
        );
        Ok(())
    }
}
fn sensitive(name: &str) -> bool {
    let name = name.to_ascii_uppercase();
    name == "KEY"
        || [
            "TOKEN",
            "SECRET",
            "PASSWORD",
            "PASSWD",
            "PASS",
            "PWD",
            "CREDENTIAL",
            "AUTH",
            "PRIVATE",
            "APIKEY",
            "API_KEY",
            "ACCESS_KEY",
            "_KEY",
            "KEY_",
            "CERT",
            "SIGNATURE",
        ]
        .iter()
        .any(|s| name.contains(s))
}

fn inspection(bytes: &[u8]) -> Result<String> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use percent_encoding::percent_decode_str;
    let mut data: Value = serde_json::from_slice(bytes)?;
    ensure!(data.is_object(), "Expected build metadata");
    if let Some(args) = data.get_mut("BuildArgs").and_then(Value::as_array_mut) {
        for arg in args {
            if sensitive(text(&arg["Name"])) && !text(&arg["Value"]).is_empty() {
                arg["Value"] = Value::String("••••••••".into());
            }
        }
    }
    if let Some(error) = data.get_mut("Error")
        && let Some(encoded) = error["Sources"].as_str()
        && let Ok(decoded) = STANDARD.decode(encoded)
    {
        error["Sources"] = Value::String(String::from_utf8_lossy(&decoded).trim().to_string());
    }
    let mut platforms = std::collections::BTreeSet::new();
    if let Some(single) = data["Platform"].as_str() {
        platforms.insert(single.to_owned());
    }
    if let Some(list) = data["Platform"].as_array() {
        platforms.extend(list.iter().filter_map(Value::as_str).map(str::to_owned));
    }
    if platforms.is_empty()
        && let Some(items) = data["Attachments"].as_array()
    {
        platforms.extend(
            items
                .iter()
                .filter_map(|v| v["Platform"].as_str())
                .map(str::to_owned),
        );
    }
    let mut images = Vec::new();
    let fallback = platforms.is_empty();
    if let Some(items) = data["Materials"].as_array() {
        for item in items {
            let Some(uri) = text(&item["URI"]).strip_prefix("pkg:docker/") else {
                continue;
            };
            let (image, query) = uri.split_once('?').unwrap_or((uri, ""));
            images.push(percent_decode_str(image).decode_utf8_lossy().into_owned());
            if fallback
                && let Some(platform) = query
                    .split('&')
                    .find_map(|field| field.strip_prefix("platform="))
            {
                platforms.insert(
                    percent_decode_str(platform)
                        .decode_utf8_lossy()
                        .into_owned(),
                );
            }
        }
    }
    let mut header = String::new();
    if let Some(nanos) = data["Duration"].as_u64() {
        header.push_str(&format!("Duration    {:.3}s\n", nanos as f64 / 1e9));
    }
    if !platforms.is_empty() {
        header.push_str(&format!(
            "Platforms   {}\n",
            platforms.into_iter().collect::<Vec<_>>().join(", ")
        ));
    }
    if !images.is_empty() {
        header.push_str(&format!("Base images {}\n", images.join(", ")));
    }
    if let Some(source) = data["Error"]["Sources"].as_str() {
        header.push_str(source);
        header.push('\n');
    }
    if !header.is_empty() {
        header.push('\n');
    }
    header.push_str(&detail(&data)?);
    Ok(header)
}

#[cfg(test)]
mod history_tests {
    use super::*;

    #[test]
    fn history_lists_include_running_completed_and_failed_records() -> Result<()> {
        let rows = parse_list(include_bytes!("../../tests/fixtures/buildx/ls.json"))?;
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[3].id, "m5hfid023iprqxkinunv1w5z8");
        assert_eq!(rows[3].subtitle, "Completed · 9/9 steps · 7.8s");
        assert!(rows[0].subtitle.starts_with("Failed"));
        let rows = parse_list(include_bytes!(
            "../../tests/fixtures/buildx/ls-running.json"
        ))?;
        assert_eq!(rows[0].title, "b-slow");
        assert!(rows[0].subtitle.starts_with("Running"));
        let rows = parse_list(b"invalid\n{\"ref\":\"a/b/c\"}\n\n")?;
        assert_eq!(rows[0].id, "c");
        Ok(())
    }

    #[test]
    fn successful_inspection_masks_secrets_and_resolves_platform() -> Result<()> {
        let output = inspection(include_bytes!(
            "../../tests/fixtures/buildx/inspect-ok.json"
        ))?;
        assert!(output.contains("7.828s"));
        assert!(output.contains("alpine@3.20"));
        assert!(output.contains("linux/arm64"));
        assert!(output.contains("••••••••"));
        assert!(output.contains("hey"));
        assert!(!output.contains("supersecret"));
        for key in [
            "API_TOKEN",
            "SATIS_PASSWORD",
            "aws_secret_access_key",
            "NPM_AUTH",
            "SSH_PRIVATE_KEY",
        ] {
            assert!(sensitive(key));
        }
        for key in [
            "GREETING",
            "NODE_VERSION",
            "SOURCE_DATE_EPOCH",
            "KEYBOARD_LAYOUT",
        ] {
            assert!(!sensitive(key));
        }
        Ok(())
    }

    #[test]
    fn inspection_handles_failures_cancellation_and_running_builds() -> Result<()> {
        let fail = inspection(include_bytes!(
            "../../tests/fixtures/buildx/inspect-fail.json"
        ))?;
        assert!(fail.contains("Dockerfile:3"));
        assert!(fail.contains(">>> RUN echo \"about to fail\""));
        assert!(fail.contains("exit code: 1"));
        assert!(
            inspection(include_bytes!(
                "../../tests/fixtures/buildx/inspect-canceled.json"
            ))?
            .contains("canceled")
        );
        assert!(
            inspection(include_bytes!(
                "../../tests/fixtures/buildx/inspect-running.json"
            ))?
            .contains("running")
        );
        assert!(
            inspection(br#"{"Platform":"linux/amd64"}"#)?.starts_with("Platforms   linux/amd64")
        );
        assert!(
            inspection(br#"{"Platform":["linux/amd64","linux/arm64"]}"#)?
                .starts_with("Platforms   linux/amd64, linux/arm64")
        );
        Ok(())
    }
}

fn metadata(id: &str) -> Result<Value> {
    component(id)?;
    Ok(serde_json::from_slice(&run(
        "inspect",
        &["--format", "json", "--", id],
    )?)?)
}

fn local_file(info: &Value) -> Result<PathBuf> {
    let file = info["Dockerfile"].as_str().unwrap_or("Dockerfile");
    ensure!(
        !file.contains("://") && file != "-" && !file.is_empty(),
        "No local Dockerfile"
    );
    let path = PathBuf::from(text(&info["Context"])).join(file);
    ensure!(
        path.is_absolute()
            && !path
                .components()
                .any(|p| matches!(p, std::path::Component::ParentDir)),
        "No local Dockerfile"
    );
    Ok(path)
}

pub fn dockerfile(id: &str) -> Result<PathBuf> {
    use rustix::fs::{self, AtFlags, FileType, Mode, OFlags};
    let path = local_file(&metadata(id)?)?;
    let flags = OFlags::DIRECTORY | OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mut fd = fs::open("/", flags, Mode::empty())?;
    for part in path.parent().context("Missing parent")?.components() {
        if let std::path::Component::Normal(name) = part {
            fd = fs::openat(&fd, name, flags, Mode::empty())?;
        }
    }
    let st = fs::statat(
        &fd,
        path.file_name().context("Missing file")?,
        AtFlags::SYMLINK_NOFOLLOW,
    )?;
    ensure!(
        FileType::from_raw_mode(st.st_mode) == FileType::RegularFile,
        "Dockerfile is not a regular file"
    );
    Ok(path)
}

fn quote(s: &str) -> Result<String> {
    ensure!(
        !s.contains(char::is_control),
        "Control character in command"
    );
    if !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_./:=@%+,".contains(&b))
    {
        return Ok(s.into());
    }
    Ok(format!("'{}'", s.replace('\'', "'\\''")))
}

fn rebuild(info: &Value) -> Result<String> {
    let context = text(&info["Context"]);
    ensure!(!context.is_empty(), "No build context");
    let mut result = String::from("build");
    if let Some(file) = info["Dockerfile"].as_str().filter(|f| *f != "Dockerfile") {
        let path = if context.starts_with('/') {
            PathBuf::from(context).join(file)
        } else {
            file.into()
        };
        result.push_str(&format!(" -f {}", quote(&path.to_string_lossy())?));
    }
    let target = text(&info["Target"]);
    if !target.is_empty()
        && !info["Labels"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|v| v["Name"] == "com.docker.compose.project")
    {
        result.push_str(&format!(" --target {}", quote(target)?));
    }
    let platform = match &info["Platform"] {
        Value::Array(a) => a
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(","),
        other => text(other).to_owned(),
    };
    if !platform.is_empty() {
        result.push_str(&format!(" --platform {}", quote(&platform)?));
    }
    for arg in info["BuildArgs"].as_array().into_iter().flatten() {
        let key = text(&arg["Name"]);
        if key == "SOURCE_DATE_EPOCH" || key.starts_with("BUILDKIT_") {
            continue;
        }
        ensure!(
            !key.is_empty() && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
            "Unsupported build argument"
        );
        let value = match arg["Value"].as_str() {
            Some(v) if !sensitive(key) => format!("{key}={v}"),
            _ => key.to_owned(),
        };
        result.push_str(&format!(" --build-arg {}", quote(&value)?));
    }
    result.push_str(&format!(" -- {}", quote(context)?));
    Ok(result)
}

pub fn build_command(id: &str, kind: &str) -> Result<String> {
    component(id)?;
    let socket = quote(&format!("unix://{}", docker_socket()?.display()))?;
    let args = match kind {
        "logs" | "inspect" => format!("buildx history {kind} --builder default -- {}", quote(id)?),
        "build" => rebuild(&metadata(id)?)?,
        _ => bail!("Unknown build command"),
    };
    Ok(format!("docker -H {socket} {args}"))
}

#[cfg(test)]
mod command_tests {
    use super::*;
    #[test]
    fn rebuild_omits_credentials_and_protects_arguments() -> Result<()> {
        let info: Value = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/buildx/inspect-ok.json"
        ))?;
        assert_eq!(
            rebuild(&info)?,
            "build --build-arg API_TOKEN --build-arg GREETING=hey -- /Users/dev/src/b-ok"
        );
        assert_eq!(
            local_file(&info)?,
            PathBuf::from("/Users/dev/src/b-ok/Dockerfile")
        );
        assert_eq!(quote("a b'c")?, "'a b'\\''c'");
        assert!(quote("x\nexit").is_err());
        assert!(local_file(&serde_json::json!({"Context":"/src","Dockerfile":"../x"})).is_err());
        Ok(())
    }
}
