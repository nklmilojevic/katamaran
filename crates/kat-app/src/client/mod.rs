mod builds;
mod compose;
mod container_info;
mod docker;
mod files;
mod http;
mod info;
mod kubernetes;
pub mod logs;
mod progress;
mod shell;

pub use builds::{build_command, dockerfile};
pub use compose::act_row;
pub use container_info::{InfoGroup, container_info};
pub use docker::stats;
pub use files::{files, files_path, folders};
pub use kubernetes::{kubernetes_interest, pod_logs};

use crate::rpc;
use anyhow::{Context, Result, bail, ensure};
use http::Api;
pub use http::{docker_json, segment};
use reqwest::Method;
use serde_json::{Value, json};
use std::path::PathBuf;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Health {
    Running,
    Transitional,
    Failed,
    Stopped,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Container {
    pub image: String,
    pub service: String,
    pub status: String,
    pub state: String,
    pub health: Health,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub id: String,
    pub title: String,
    pub subtitle: String,
    pub detail: String,
    pub actions: Vec<String>,
    pub project: Option<String>,
    pub container: Option<Container>,
    pub project_paths: Vec<(String, String)>,
    pub pod_containers: Vec<String>,
    pub service_ports: Vec<u16>,
    members: Vec<compose::Member>,
}

impl Row {
    pub fn is_project(&self) -> bool {
        !self.members.is_empty()
    }
    fn new(id: &str, title: &str, subtitle: &str, detail: String, actions: &[&str]) -> Self {
        Self {
            project: None,
            container: None,
            project_paths: Vec::new(),
            pod_containers: Vec::new(),
            service_ports: Vec::new(),
            members: Vec::new(),
            id: id.to_owned(),
            title: title.to_owned(),
            subtitle: subtitle.to_owned(),
            detail,
            actions: actions.iter().map(|s| s.to_string()).collect(),
        }
    }
}

fn component(id: &str) -> Result<String> {
    ensure!(!id.contains('/'), "Invalid resource name");
    segment(id)
}

fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

fn resources(value: &Value) -> Result<&[Value]> {
    let rows = value.as_array().context("Expected a resource list")?;
    ensure!(rows.len() <= 50_000, "Too many resources");
    Ok(rows)
}

fn detail(value: &Value) -> Result<String> {
    let mut bytes = Vec::new();
    serde_json::to_writer_pretty(&mut BoundedWriter(&mut bytes), value)?;
    Ok(String::from_utf8(bytes)?)
}

struct BoundedWriter<'a>(&'a mut Vec<u8>);

impl std::io::Write for BoundedWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.0.len() + bytes.len() > 2 * 1024 * 1024 {
            return Err(std::io::Error::other("Resource exceeds display limit"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub fn docker_socket() -> Result<PathBuf> {
    let status = rpc("status", json!({}), 3)?;
    docker_path(&status)
}

fn docker_path(status: &Value) -> Result<PathBuf> {
    let path = status["docker"]["socket"]
        .as_str()
        .context("Docker is not available")?;
    ensure!(status["docker"]["state"] == "ready", "Docker is not ready");
    Ok(path.into())
}

pub fn list(section: &str, selected: Option<&str>) -> Result<Vec<Row>> {
    match section {
        "containers" | "volumes" | "images" | "networks" => docker::list(section),
        "builds" => builds::list(),
        "pods" | "services" => kubernetes::list(section, selected),
        "machines" => resources(&rpc("machine.list", json!({}), 10)?)?
            .iter()
            .map(machine)
            .collect(),
        "logs" => Ok(system_logs()),
        "activity" => docker::activity(),
        _ => bail!("Unknown section"),
    }
}

fn act(section: &str, id: &str, action: &str) -> Result<()> {
    match (section, action) {
        ("machines", _) => {
            ensure!(kat_proto::machine::name_ok(id), "Invalid machine name");
            let method = match action {
                "Shell" => return shell::open(id),
                "Stop" => "machine.stop",
                "Start" => "machine.start",
                "Delete" => "machine.delete",
                _ => bail!("Unknown machine action"),
            };
            rpc(method, json!({"name":id}), 120)?;
        }
        ("pods" | "services", "Delete") => {
            let path = kubernetes::resource_path(section, id)?;
            Api::kubernetes()?.request(Method::DELETE, &path, None, 30)?;
        }
        ("builds", "Delete") => builds::delete(id)?,
        _ => docker::act(section, id, action)?,
    }
    Ok(())
}

pub fn logs(section: &str, id: &str) -> Result<String> {
    match section {
        "pods" => kubernetes::logs(id),
        "builds" => builds::logs(id),
        _ => bail!("No logs for this resource"),
    }
}

pub fn inspect(section: &str, id: &str) -> Result<String> {
    match section {
        "containers" => {
            detail(&Api::docker()?.get(&format!("/containers/{}/json", component(id)?))?)
        }
        "builds" => builds::inspect(id),
        _ => bail!("No inspect data for this resource"),
    }
}

pub fn prune(section: &str) -> Result<String> {
    if section == "builds" {
        builds::clear()?;
        return Ok(String::new());
    }
    let bytes = docker::prune(section)?;
    Ok(format!("Reclaimed {}.", docker::size(&json!(bytes))))
}

pub fn create_machine(name: &str, distro: &str, release: Option<&str>) -> Result<()> {
    ensure!(
        name.len() <= 40 && kat_proto::machine::name_ok(name),
        "Use a lowercase letter followed by lowercase letters, digits or dashes, up to 40 characters. End with a letter or digit."
    );
    component(distro)?;
    let mut params = json!({"name":name,"distro":distro});
    if let Some(release) = release.filter(|v| !v.is_empty()) {
        component(release)?;
        params["release"] = json!(release);
    }
    rpc("machine.create", params, 600)?;
    Ok(())
}

fn machine(value: &Value) -> Result<Row> {
    let name = text(&value["name"]);
    ensure!(kat_proto::machine::name_ok(name), "Invalid machine name");
    let state = text(&value["state"]);
    let actions: &[&str] = match state {
        "running" => &["Shell", "Stop", "Delete"],
        "stopped" => &["Shell", "Start", "Delete"],
        _ => &[],
    };
    let subtitle = format!(
        "{} · {} {}  {}",
        state,
        text(&value["distro"]),
        text(&value["release"]),
        text(&value["ip"])
    );
    Ok(Row::new(
        name,
        name,
        subtitle.trim(),
        info::machine(value),
        actions,
    ))
}

fn system_logs() -> Vec<Row> {
    [
        ("daemon", "Daemon"),
        ("console", "Console"),
        ("vm", "VM"),
        ("gvproxy", "Network"),
    ]
    .into_iter()
    .map(|(id, title)| Row::new(id, title, "", String::new(), &[]))
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transient_machines_have_no_actions() -> Result<()> {
        let mut row = json!({"name":"dev","state":"starting","distro":"Ubuntu","release":"24.04"});
        assert!(machine(&row)?.actions.is_empty());
        row["state"] = json!("running");
        assert_eq!(machine(&row)?.actions, ["Shell", "Stop", "Delete"]);
        row["name"] = json!("../a");
        assert!(machine(&row).is_err());
        Ok(())
    }

    #[test]
    fn invalid_machine_names_fail_before_rpc() {
        for name in ["", "a-", "../x", "a/b", "a\0b", &"x".repeat(41)] {
            assert!(create_machine(name, "ubuntu", None).is_err());
        }
    }
}
