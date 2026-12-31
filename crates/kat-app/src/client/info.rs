use super::text;
use serde_json::Value;

fn scalar(value: &Value) -> String {
    match value {
        Value::Bool(true) => "Yes".to_owned(),
        Value::Bool(false) => "No".to_owned(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.replace(char::is_control, " "),
        _ => String::new(),
    }
}

#[derive(Default)]
struct Info(String);

impl Info {
    fn line(&mut self, label: &str, value: &str) {
        if !value.is_empty() && self.0.len() < 128 * 1024 {
            self.0.push_str(&format!("{label:16}  {value}\n"));
        }
    }

    fn fields(&mut self, value: &Value, fields: &[(&str, &str)]) {
        for (label, key) in fields {
            self.line(label, &scalar(&value[key]));
        }
    }

    fn map(&mut self, title: &str, value: &Value) {
        if let Some(items) = value.as_object().filter(|items| !items.is_empty()) {
            self.0.push_str(&format!("\n{title}\n"));
            for (key, val) in items.iter().take(512) {
                self.line(&key.replace(char::is_control, " "), &scalar(val));
            }
        }
    }
}

fn entries(value: &Value) -> impl Iterator<Item = &Value> {
    value.as_array().into_iter().flatten().take(512)
}

pub fn docker(section: &str, v: &Value) -> String {
    let mut info = Info::default();
    match section {
        "containers" => {
            info.fields(
                v,
                &[
                    ("Image", "Image"),
                    ("Status", "Status"),
                    ("ID", "Id"),
                    ("Command", "Command"),
                ],
            );
            for port in entries(&v["Ports"]) {
                let private = scalar(&port["PrivatePort"]);
                let public = scalar(&port["PublicPort"]);
                let transport = scalar(&port["Type"]);
                let value = if public.is_empty() {
                    format!("{private}/{transport}")
                } else {
                    format!("{public} → {private}/{transport}")
                };
                info.line("Port", &value);
            }
            if let Some(networks) = v["NetworkSettings"]["Networks"].as_object() {
                for (name, network) in networks.iter().take(512) {
                    info.line(
                        "Network",
                        &format!(
                            "{}  {}",
                            name.replace(char::is_control, " "),
                            scalar(&network["IPAddress"])
                        ),
                    );
                }
            }
            for mount in entries(&v["Mounts"]) {
                let source = if text(&mount["Name"]).is_empty() {
                    &mount["Source"]
                } else {
                    &mount["Name"]
                };
                info.line(
                    "Mount",
                    &format!("{} → {}", scalar(source), scalar(&mount["Destination"])),
                );
            }
        }
        "networks" => {
            info.fields(
                v,
                &[
                    ("Name", "Name"),
                    ("ID", "Id"),
                    ("Driver", "Driver"),
                    ("Scope", "Scope"),
                    ("Internal", "Internal"),
                    ("Created", "Created"),
                ],
            );
            for config in entries(&v["IPAM"]["Config"]) {
                info.fields(config, &[("Subnet", "Subnet"), ("Gateway", "Gateway")]);
            }
        }
        "images" => {
            info.fields(v, &[("ID", "Id")]);
            info.line("Size", &super::docker::size(&v["Size"]));
            for tag in entries(&v["RepoTags"]) {
                info.line("Tag", &scalar(tag));
            }
            for digest in entries(&v["RepoDigests"]) {
                info.line("Digest", &scalar(digest));
            }
        }
        "volumes" => {
            info.fields(
                v,
                &[
                    ("Name", "Name"),
                    ("Driver", "Driver"),
                    ("Mount point", "Mountpoint"),
                    ("Created", "CreatedAt"),
                ],
            );
            info.line("Size", &super::docker::size(&v["UsageData"]["Size"]));
            info.fields(&v["UsageData"], &[("References", "RefCount")]);
        }
        _ => {}
    }
    info.map("Labels", &v["Labels"]);
    info.0
}

pub fn kubernetes(v: &Value, status: &str) -> String {
    let mut info = Info::default();
    info.fields(
        &v["metadata"],
        &[
            ("Name", "name"),
            ("Namespace", "namespace"),
            ("Created", "creationTimestamp"),
        ],
    );
    info.line("Status", status);
    info.fields(&v["status"], &[("IP", "podIP"), ("Message", "message")]);
    info.fields(
        &v["spec"],
        &[("Node", "nodeName"), ("External name", "externalName")],
    );
    for port in entries(&v["spec"]["ports"]) {
        info.line(
            "Port",
            &format!(
                "{}/{} → {}",
                scalar(&port["port"]),
                scalar(&port["protocol"]),
                scalar(&port["targetPort"])
            ),
        );
        info.fields(port, &[("Node port", "nodePort")]);
    }
    for container in entries(&v["spec"]["containers"]) {
        info.fields(container, &[("Container", "name"), ("Image", "image")]);
    }
    for state in entries(&v["status"]["containerStatuses"]) {
        info.fields(
            state,
            &[
                ("Name", "name"),
                ("Ready", "ready"),
                ("Restarts", "restartCount"),
            ],
        );
    }
    info.map("Labels", &v["metadata"]["labels"]);
    info.map("Selector", &v["spec"]["selector"]);
    info.0
}

pub fn machine(value: &Value) -> String {
    let mut info = Info::default();
    info.fields(
        value,
        &[
            ("Name", "name"),
            ("State", "state"),
            ("Distribution", "distro"),
            ("Release", "release"),
            ("IP address", "ip"),
            ("User", "user"),
            ("Default", "default"),
            ("Autostart", "autostart"),
            ("Files", "path"),
        ],
    );
    info.0
}

pub fn build(value: &Value) -> String {
    let mut info = Info::default();
    info.fields(
        value,
        &[
            ("Build", "name"),
            ("Status", "status"),
            ("Reference", "ref"),
            ("Created", "created_at"),
            ("Finished", "completed_at"),
            ("Steps", "total_steps"),
            ("Completed", "completed_steps"),
            ("Cached", "cached_steps"),
        ],
    );
    info.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn shows_ports_and_mounts_without_inserting_fake_rows() {
        let summary = docker(
            "containers",
            &json!({"Image":"nginx\nInjected","Ports":[{"PrivatePort":80,"PublicPort":8080,"Type":"tcp"}],"Mounts":[{"Name":"cache","Destination":"/data"}]}),
        );
        assert!(summary.contains("nginx Injected"));
        assert!(summary.contains("8080 → 80/tcp"));
        assert!(summary.contains("cache → /data"));
    }
}
