use super::{Api, component, text};
use anyhow::{Result, ensure};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InfoGroup {
    pub title: String,
    pub rows: Vec<InfoRow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InfoRow {
    pub label: String,
    pub value: String,
    pub port: Option<u16>,
}

impl InfoGroup {
    fn new(title: &str) -> Self {
        Self {
            title: title.to_owned(),
            rows: Vec::new(),
        }
    }

    fn add(&mut self, label: &str, value: &str) {
        self.rows.push(InfoRow {
            label: visible(label, 256),
            value: visible(value, 4096),
            port: None,
        });
    }

    fn optional(&mut self, label: &str, value: &str) {
        if !value.is_empty() {
            self.add(label, value);
        }
    }

    fn truncated(&mut self) {
        self.add("…", "More entries available in Inspect");
    }
}

fn visible(input: &str, limit: usize) -> String {
    let mut output: String = input
        .chars()
        .take(limit)
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    if input.chars().nth(limit).is_some() {
        output.push('…');
    }
    output
}

pub fn container_info(id: &str) -> Result<Vec<InfoGroup>> {
    let data = Api::docker()?.get(&format!("/containers/{}/json", component(id)?))?;
    ensure!(data["Id"] == id, "Docker returned a different container");
    Ok(groups(&data))
}

fn quoted(input: &str) -> String {
    if !input.is_empty()
        && input
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_./:=@%+,".contains(&b))
    {
        input.to_owned()
    } else {
        format!("'{}'", input.replace('\'', "'\\''"))
    }
}

fn general(data: &Value) -> InfoGroup {
    let mut group = InfoGroup::new("General");
    let config = &data["Config"];
    let labels = &config["Labels"];
    let state = &data["State"];
    group.optional("Image", text(&config["Image"]));
    let mut status = text(&state["Status"]).to_owned();
    if state["Running"] != true
        && let Some(code) = state["ExitCode"].as_i64().filter(|n| *n != 0)
    {
        status.push_str(&format!(" · exit code {code}"));
    }
    if let Some(health) = state["Health"]["Status"]
        .as_str()
        .filter(|s| !matches!(*s, "none" | ""))
    {
        status.push_str(" · ");
        status.push_str(health);
    }
    group.optional("Status", &status);
    group.add("ID", text(&data["Id"]));
    group.optional("Created", text(&data["Created"]));
    let mut command = String::new();
    for arg in data["Path"].as_str().into_iter().chain(
        data["Args"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str),
    ) {
        if command.len() > 4096 {
            break;
        }
        if !command.is_empty() {
            command.push(' ');
        }
        command.push_str(&quoted(&visible(arg, 4096)));
    }
    group.optional("Command", &command);
    let restart = text(&data["HostConfig"]["RestartPolicy"]["Name"]);
    if restart != "no" {
        group.optional("Restart", restart);
    }
    let project = text(&labels["com.docker.compose.project"]);
    if !project.is_empty() {
        let service = text(&labels["com.docker.compose.service"]);
        if service.is_empty() {
            group.add("Compose", project);
        } else {
            group.add("Compose", &format!("{project} · {service}"));
        }
    }
    group
}

fn port_number(raw: &str) -> Option<u16> {
    raw.bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| raw.parse().ok())
        .flatten()
        .filter(|n| *n > 0)
}

fn network(settings: &Value) -> InfoGroup {
    let mut group = InfoGroup::new("Network");
    let mut bindings = BTreeMap::new();
    if let Some(ports) = settings["Ports"].as_object() {
        'outer: for (key, items) in ports {
            let (port, proto) = key.split_once('/').unwrap_or((key, "tcp"));
            let Some(port) = port_number(port) else {
                continue;
            };
            let proto = match proto {
                "tcp" | "TCP" => "tcp",
                "udp" | "UDP" => "udp",
                "sctp" | "SCTP" => "sctp",
                _ => continue,
            };
            for item in items.as_array().into_iter().flatten() {
                if let Some(host) = port_number(text(&item["HostPort"])) {
                    bindings.entry((host, proto)).or_insert(port);
                    if bindings.len() > 128 {
                        break 'outer;
                    }
                }
            }
        }
    }
    let truncated = bindings.len() > 128;
    for ((host, proto), port) in bindings.into_iter().take(128) {
        group.rows.push(InfoRow {
            label: "Ports".to_owned(),
            value: format!("{host} → {port}/{proto}"),
            port: (proto == "tcp").then_some(host),
        });
    }
    if truncated {
        group.truncated();
    }
    if let Some(networks) = settings["Networks"].as_object() {
        for (name, endpoint) in networks.iter().take(64) {
            let address = text(&endpoint["IPAddress"]);
            group.add(
                name,
                if address.is_empty() {
                    "No address"
                } else {
                    address
                },
            );
        }
        if networks.len() > 64 {
            group.truncated();
        }
    }
    group
}

fn mounts(data: &Value) -> InfoGroup {
    let mut group = InfoGroup::new("Mounts");
    if let Some(items) = data.as_array() {
        for mount in items.iter().take(128) {
            let name = text(&mount["Name"]);
            let source = if mount["Type"] == "volume" && !name.is_empty() {
                name
            } else {
                text(&mount["Source"])
            };
            let access = if mount["RW"] == false {
                " (read-only)"
            } else {
                ""
            };
            group.add(text(&mount["Destination"]), &format!("{source}{access}"));
        }
        if items.len() > 128 {
            group.truncated();
        }
    }
    group
}

fn groups(data: &Value) -> Vec<InfoGroup> {
    let mut env = InfoGroup::new("Environment");
    let mut labels = InfoGroup::new("Labels");
    let config = &data["Config"];
    if let Some(items) = config["Env"].as_array() {
        for line in items.iter().take(128).filter_map(Value::as_str) {
            let (key, val) = line.split_once('=').unwrap_or((line, ""));
            env.add(key, val);
        }
        if items.len() > 128 {
            env.truncated();
        }
    }
    if let Some(items) = config["Labels"].as_object() {
        for (key, val) in items.iter().take(128) {
            labels.add(key, text(val));
        }
        if items.len() > 128 {
            labels.truncated();
        }
    }
    [
        general(data),
        network(&data["NetworkSettings"]),
        mounts(&data["Mounts"]),
        env,
        labels,
    ]
    .into_iter()
    .filter(|g| !g.rows.is_empty())
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn groups_preserve_quoted_arguments_variables_and_readonly_mounts() {
        let data = json!({"Id":"abc","Config":{"Image":"alpine","Env":["A=b=c","FLAG"],"Labels":{"com.docker.compose.project":"dev","com.docker.compose.service":"web"}},"State":{"Status":"exited","ExitCode":7,"Health":{"Status":"unhealthy"}},"Path":"echo","Args":["it's fine"],"Mounts":[{"Type":"volume","Name":"cache","Source":"/tmp","Destination":"/cache","RW":false}]});
        let output = groups(&data);
        assert_eq!(
            output.iter().map(|g| g.title.as_str()).collect::<Vec<_>>(),
            ["General", "Mounts", "Environment", "Labels"]
        );
        let field = |label: &str| {
            output[0]
                .rows
                .iter()
                .find(|r| r.label == label)
                .unwrap()
                .value
                .as_str()
        };
        assert_eq!(field("Command"), "echo 'it'\\''s fine'");
        assert_eq!(field("Status"), "exited · exit code 7 · unhealthy");
        assert_eq!(field("Compose"), "dev · web");
        assert_eq!(output[1].rows[0].value, "cache (read-only)");
        assert_eq!(output[2].rows[0].value, "b=c");
        assert_eq!(output[2].rows[1].value, "");
    }

    #[test]
    fn links_require_a_valid_tcp_binding_and_ignore_guest_host_text() {
        let settings = json!({"Ports":{
            "80/tcp":[{"HostPort":"8080","HostIp":"evil"},{"HostPort":"8080"},{"HostPort":"0"},{"HostPort":"99999"},{"HostPort":"10/path"}],
            "53/udp":[{"HostPort":"53"}],
            "22/http":[{"HostPort":"2222"}],
            "../x":[{"HostPort":"42"}]
        },"Networks":{"Ports":{"IPAddress":"https://example.invalid"}}});
        let output = network(&settings);
        assert_eq!(output.rows.len(), 3);
        assert_eq!(output.rows[0].port, None);
        assert_eq!(output.rows[1].port, Some(8080));
        assert_eq!(output.rows[1].value, "8080 → 80/tcp");
        assert_eq!(output.rows[2].port, None);
    }

    #[test]
    fn large_environments_are_bounded() {
        let output = groups(&json!({"Config":{"Env":vec!["A=foo";1000]}}));
        assert_eq!(output[1].rows.len(), 129);
        assert!(output[1].rows[128].value.contains("Inspect"));
    }
}
