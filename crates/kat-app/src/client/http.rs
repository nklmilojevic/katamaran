use std::{io::Read, path::Path, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::{Method, blocking::Client, redirect::Policy};
use serde_json::Value;

const UNRESERVED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');
pub(super) const BODY_LIMIT: u64 = 16 * 1024 * 1024;

pub fn segment(value: &str) -> Result<String> {
    ensure!(
        !matches!(value, "" | "." | "..")
            && value.len() <= 4096
            && !value.bytes().any(|b| b.is_ascii_control()),
        "Invalid path segment"
    );
    Ok(utf8_percent_encode(value, UNRESERVED).to_string())
}

pub(super) struct Api {
    client: Client,
    host: &'static str,
}

impl Api {
    pub fn docker() -> Result<Self> {
        Self::new(&super::docker_socket()?, "docker")
    }

    pub fn kubernetes() -> Result<Self> {
        Self::new(&Self::kubernetes_socket()?, "localhost")
    }

    pub(super) fn kubernetes_socket() -> Result<std::path::PathBuf> {
        let status = crate::rpc("status", serde_json::json!({}), 3)?;
        ensure!(
            status["state"] == "running" && status["k8s"]["state"] == "running",
            "Kubernetes is not running"
        );
        let path = status["k8s"]["proxy_socket"]
            .as_str()
            .context("Kubernetes is not running")?;
        ensure!(
            Path::new(path).is_absolute(),
            "Invalid Kubernetes socket path"
        );
        Ok(path.into())
    }

    pub(super) fn new(socket: &Path, host: &'static str) -> Result<Self> {
        ensure!(socket.is_absolute(), "Invalid socket path");
        let client = Client::builder()
            .unix_socket(socket.to_owned())
            .no_proxy()
            .redirect(Policy::none())
            .connect_timeout(Duration::from_secs(3))
            .build()?;
        Ok(Self { client, host })
    }

    pub fn get(&self, path: &str) -> Result<Value> {
        let seconds = if path.starts_with("/system/df") {
            60
        } else {
            15
        };
        Ok(serde_json::from_slice(&self.request(
            Method::GET,
            path,
            None,
            seconds,
        )?)?)
    }

    pub fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        seconds: u64,
    ) -> Result<Vec<u8>> {
        ensure!(
            path.starts_with('/')
                && path.bytes().all(|b| b.is_ascii_graphic())
                && !path.contains(['#', '\\']),
            "Invalid HTTP path"
        );
        let mut request = self
            .client
            .request(method, format!("http://{}{path}", self.host))
            .timeout(Duration::from_secs(seconds));
        if let Some(body) = body {
            request = request
                .header("content-type", "application/json")
                .body(serde_json::to_vec(&body)?);
        }
        let response = request.send().context("Could not contact the runtime")?;
        let status = response.status();
        let mut bytes = Vec::new();
        if !status.is_success() && status != reqwest::StatusCode::NOT_MODIFIED {
            response.take(8192).read_to_end(&mut bytes)?;
            if let Ok(value) = serde_json::from_slice::<Value>(&bytes)
                && let Some(message) = value["message"].as_str()
            {
                bail!("{message}");
            }
            bail!("{} answered HTTP {status}", self.host);
        }
        ensure!(
            response.content_length().is_none_or(|n| n <= BODY_LIMIT),
            "Response too large"
        );
        response.take(BODY_LIMIT + 1).read_to_end(&mut bytes)?;
        ensure!(bytes.len() as u64 <= BODY_LIMIT, "Response too large");
        Ok(bytes)
    }
}

pub fn docker_json(socket: &Path, method: &str, path: &str, body: Option<Value>) -> Result<Value> {
    let bytes = Api::new(socket, "docker")?.request(method.parse()?, path, body, 15)?;
    if bytes.is_empty() {
        Ok(Value::Null)
    } else {
        Ok(serde_json::from_slice(&bytes)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{BufRead, BufReader, Write},
        os::unix::net::UnixListener,
    };

    #[test]
    fn path_segments_are_unambiguous() {
        assert_eq!(
            segment("sha256:a/b #?%😺.-_~").unwrap(),
            "sha256%3Aa%2Fb%20%23%3F%25%F0%9F%98%BA.-_~"
        );
        for bad in ["", ".", "..", "id\r", "a\nb", "x\0", "\x7f"] {
            assert!(segment(bad).is_err());
        }
    }

    #[test]
    fn handles_chunked_responses_errors_and_redirects() -> Result<()> {
        let path = std::env::temp_dir().join(format!("kat-api-{}.sock", std::process::id()));
        let listener = UnixListener::bind(&path)?;
        let server = std::thread::spawn(move || {
            for reply in [
                "200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n[]\r\n0\r\n\r\n",
                "404 Not Found\r\n\r\n{\"message\":\"gone\"}",
                "302 Found\r\nLocation: http://example.com\r\n\r\n",
                "200 OK\r\nContent-Length: 999999999\r\n\r\n",
            ] {
                let (mut stream, _) = listener.accept().unwrap();
                let mut lines = BufReader::new(&stream).lines();
                assert_eq!(lines.next().unwrap().unwrap(), "GET /v1/%23 HTTP/1.1");
                for line in lines {
                    if line.unwrap().is_empty() {
                        break;
                    }
                }
                write!(stream, "HTTP/1.1 {reply}").unwrap();
            }
        });
        let api = Api::new(&path, "docker")?;
        assert_eq!(api.get("/v1/%23")?, serde_json::json!([]));
        assert_eq!(api.get("/v1/%23").unwrap_err().to_string(), "gone");
        assert!(api.get("/v1/%23").unwrap_err().to_string().contains("302"));
        assert!(
            api.get("/v1/%23")
                .unwrap_err()
                .to_string()
                .contains("too large")
        );
        assert!(api.get("/v1/\r\n").is_err());
        server.join().unwrap();
        std::fs::remove_file(path)?;
        Ok(())
    }
}
