use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
};

pub fn home() -> Result<PathBuf> {
    std::env::var_os("KATAMARAN_HOME")
        .filter(|p| !p.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::home_dir().map(|p| p.join(".katamaran")))
        .context("No Katamaran home")
}

pub fn rpc(method: &str, params: Value, timeout_s: u64) -> Result<Value> {
    runtime()?.block_on(rpc_async(method, params, timeout_s))
}

pub async fn rpc_async(method: &str, params: Value, timeout_s: u64) -> Result<Value> {
    if let Some(result) = crate::app::snapshot::fake_rpc(method) {
        return result;
    }
    let path = home()?.join("run/daemon.sock");
    let mut request = json!({"jsonrpc":"2.0","id":1,"method":method});
    if !params.is_null() {
        request["params"] = params;
    }
    tokio::time::timeout(Duration::from_secs(timeout_s), async {
        let mut connection = UnixStream::connect(path)
            .await
            .context("Katamaran daemon is unavailable")?;
        let mut bytes = serde_json::to_vec(&request)?;
        bytes.push(b'\n');
        connection.write_all(&bytes).await?;
        response(connection).await
    })
    .await?
}

fn runtime() -> Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?)
}

async fn response(reader: impl AsyncRead + Unpin) -> Result<Value> {
    const LIMIT: u64 = 1 << 20;
    let mut input = BufReader::new(reader);
    let mut line = Vec::new();
    loop {
        line.clear();
        (&mut input)
            .take(LIMIT + 1)
            .read_until(b'\n', &mut line)
            .await?;
        ensure!(
            line.last() == Some(&b'\n'),
            "Incomplete or oversized daemon response"
        );
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let reply: Value = serde_json::from_slice(&line)?;
        if reply.get("id").is_none() && reply["method"].is_string() {
            continue;
        }
        ensure!(
            reply["id"].as_u64() == Some(1),
            "Mismatched daemon response"
        );
        if let Some(error) = reply.get("error").filter(|v| !v.is_null()) {
            anyhow::bail!("{}", error["message"].as_str().unwrap_or("Daemon error"))
        }
        return reply
            .get("result")
            .cloned()
            .context("Missing daemon result");
    }
}

pub fn cli_path() -> Result<PathBuf> {
    match std::env::var_os("KATAMARAN_BIN").filter(|s| !s.is_empty()) {
        Some(path) => Ok(PathBuf::from(path)),
        None => Ok(std::env::current_exe()?.with_file_name("katamaran")),
    }
}

pub fn cli(args: &[&str]) -> Result<()> {
    let binary = cli_path()?;
    runtime()?.block_on(async {
        let mut child = tokio::process::Command::new(binary)
            .args(args)
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let status = tokio::time::timeout(Duration::from_secs(120), child.wait()).await??;
        ensure!(status.success(), "katamaran exited with {status}");
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn handles_progress_and_null_results() {
        let input = b"\n{\"method\":\"progress\"}\n{\"id\":1,\"result\":null}\n";
        assert_eq!(
            runtime().unwrap().block_on(response(&input[..])).unwrap(),
            Value::Null
        );
    }
    #[test]
    fn rejects_wrong_ids_errors_and_truncated_lines() {
        for input in [
            "{\"id\":2,\"result\":1}\n",
            "{\"id\":1,\"error\":{\"message\":\"failed\"}}\n",
            "{\"id\":1,\"result\":1}",
        ] {
            assert!(
                runtime()
                    .unwrap()
                    .block_on(response(input.as_bytes()))
                    .is_err()
            );
        }
        let input = vec![b' '; (1 << 20) + 2];
        assert!(runtime().unwrap().block_on(response(&input[..])).is_err());
    }
}
