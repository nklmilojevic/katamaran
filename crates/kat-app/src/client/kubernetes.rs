use super::{Api, Row, component, resources, text};
use anyhow::{Context, Result, ensure};
use reqwest::Method;
use serde_json::Value;

mod watch;
pub use watch::{kubernetes_interest, list};

pub fn resource_path(section: &str, id: &str) -> Result<String> {
    let (namespace, name) = id.split_once('/').context("Missing namespace")?;
    Ok(format!(
        "/api/v1/namespaces/{}/{section}/{}",
        component(namespace)?,
        component(name)?
    ))
}

fn resource(section: &str, value: &Value) -> Result<Row> {
    let metadata = &value["metadata"];
    let name = text(&metadata["name"]);
    let namespace = metadata["namespace"].as_str().unwrap_or("default");
    component(namespace)?;
    component(name)?;
    let id = format!("{namespace}/{name}");
    let mut containers = Vec::new();
    let mut ports = Vec::new();
    let status = if section == "pods" {
        if let Some(items) = value["spec"]["containers"].as_array() {
            ensure!(items.len() <= 1024, "Too many containers in pod");
            for item in items {
                let name = text(&item["name"]);
                component(name)?;
                containers.push(name.to_owned());
            }
        }
        let states = value["status"]["containerStatuses"]
            .as_array()
            .map_or(&[][..], Vec::as_slice);
        let ready = states.iter().filter(|s| s["ready"] == true).count();
        let total = containers.len().max(states.len());
        let state = pod_status(value, states);
        let restarts = states
            .iter()
            .filter_map(|s| s["restartCount"].as_u64())
            .fold(0, u64::saturating_add);
        let mut status = format!("{state} · {ready}/{total} ready");
        if restarts > 0 {
            let suffix = if restarts == 1 { "" } else { "s" };
            status.push_str(&format!(" · {restarts} restart{suffix}"));
        }
        status
    } else {
        let (status, endpoints) = service_status(&value["spec"])?;
        ports = endpoints;
        status
    };
    let mut detail = super::info::kubernetes(value, &status);
    if section == "services" {
        if let Some(ip) = value["spec"]["clusterIP"].as_str() {
            detail.push_str(&format!("Cluster IP        {ip}\n"));
        }
        if let Some(ingress) = value["status"]["loadBalancer"]["ingress"].as_array() {
            for address in ingress.iter().take(64) {
                if let Some(host) = address["ip"]
                    .as_str()
                    .or_else(|| address["hostname"].as_str())
                {
                    detail.push_str(&format!("Load balancer     {host}\n"));
                }
            }
        }
    }
    if let Some(owners) = metadata["ownerReferences"].as_array()
        && let Some(owner) = owners
            .iter()
            .find(|o| o["controller"] == true)
            .or_else(|| owners.first())
    {
        detail.push_str(&format!(
            "Owner             {}/{}\n",
            text(&owner["kind"]),
            text(&owner["name"])
        ));
    }
    let mut row = Row::new(
        &id,
        name,
        &format!("{namespace} · {status}"),
        detail,
        &["Delete"],
    );
    row.pod_containers = containers;
    row.service_ports = ports;
    Ok(row)
}

fn port(value: &Value) -> Option<u16> {
    u16::try_from(value.as_u64()?).ok().filter(|&p| p > 0)
}

fn service_status(spec: &Value) -> Result<(String, Vec<u16>)> {
    let kind = spec["type"].as_str().unwrap_or("ClusterIP");
    let exposed = matches!(kind, "NodePort" | "LoadBalancer");
    let mut seen = std::collections::HashSet::new();
    let mut ports = Vec::new();
    let mut labels = Vec::new();
    let entries = spec["ports"].as_array().map_or(&[][..], Vec::as_slice);
    ensure!(entries.len() <= 4096, "Too many service ports");
    for entry in entries {
        let protocol = entry["protocol"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or("TCP");
        ensure!(
            protocol.len() <= 32 && !protocol.bytes().any(|b| b.is_ascii_control()),
            "Invalid service protocol"
        );
        let service = port(&entry["port"]);
        let node = port(&entry["nodePort"]).filter(|_| exposed);
        let mut label = service.unwrap_or_default().to_string();
        if let Some(n) = node {
            label.push_str(&format!(":{n}"));
        }
        labels.push(format!("{label}/{protocol}"));
        if protocol.eq_ignore_ascii_case("TCP") {
            for p in [service.filter(|_| kind == "LoadBalancer"), node]
                .into_iter()
                .flatten()
            {
                if seen.insert(p) {
                    ports.push(p);
                }
            }
        }
    }
    let mut status = kind.to_owned();
    if !labels.is_empty() {
        status.push_str(" · ");
        status.push_str(&labels.join(", "));
    }
    Ok((status, ports))
}

fn pod_status<'a>(value: &'a Value, states: &'a [Value]) -> &'a str {
    if !value["metadata"]["deletionTimestamp"].is_null() {
        return "Terminating";
    }
    for s in states {
        let reason = text(&s["state"]["waiting"]["reason"]);
        if !reason.is_empty() {
            return reason;
        }
    }
    for s in states {
        let terminated = &s["state"]["terminated"];
        if terminated["exitCode"].as_i64().unwrap_or(0) != 0 {
            return terminated["reason"]
                .as_str()
                .filter(|r| !r.is_empty())
                .unwrap_or("Error");
        }
    }
    value["status"]["reason"]
        .as_str()
        .filter(|r| !r.is_empty())
        .or_else(|| value["status"]["phase"].as_str())
        .unwrap_or("Unknown")
}

fn log_path(id: &str, container: &str) -> Result<String> {
    Ok(format!(
        "{}/log?tailLines=2000&limitBytes=2097152&container={}",
        resource_path("pods", id)?,
        component(container)?
    ))
}

pub fn pod_logs(id: &str, container: &str) -> Result<String> {
    let path = log_path(id, container)?;
    let bytes = Api::kubernetes()?.request(Method::GET, &path, None, 15)?;
    ensure!(
        bytes.len() <= 2 * 1024 * 1024,
        "Pod logs exceeded size limit"
    );
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

pub fn logs(id: &str) -> Result<String> {
    let path = resource_path("pods", id)?;
    let pod = Api::kubernetes()?.get(&path)?;
    let first = resources(&pod["spec"]["containers"])?
        .first()
        .context("No containers")?;
    pod_logs(id, text(&first["name"]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn pod_status_prioritizes_deletion_and_failures() -> Result<()> {
        let mut pod = json!({"metadata":{"name":"redis"},"status":{"phase":"Running","containerStatuses":[
            {"state":{"terminated":{"exitCode":3}}},
            {"state":{"waiting":{"reason":"CrashLoopBackOff"}}}
        ]}});
        let row = resource("pods", &pod)?;
        assert_eq!(row.id, "default/redis");
        assert_eq!(row.subtitle, "default · CrashLoopBackOff · 0/2 ready");
        pod["metadata"]["deletionTimestamp"] = json!("now");
        assert!(resource("pods", &pod)?.subtitle.contains("Terminating"));
        Ok(())
    }

    #[test]
    fn service_ports_match_exposure_type_and_protocol() -> Result<()> {
        let mut service = json!({"metadata":{"name":"svc"},"spec":{"type":"LoadBalancer","ports":[
            {"port":8080,"nodePort":31234,"protocol":"tcp"},
            {"port":9000,"nodePort":31000,"protocol":"UDP"},
            {"port":8080,"nodePort":0},
            {"port":0,"nodePort":30080,"protocol":""},
            {"port":65536,"nodePort":-1}
        ]}});
        let row = resource("services", &service)?;
        assert_eq!(row.service_ports, [8080, 31234, 30080]);
        assert!(row.subtitle.contains("8080:31234/tcp, 9000:31000/UDP"));
        service["spec"]["type"] = json!("NodePort");
        assert_eq!(
            resource("services", &service)?.service_ports,
            [31234, 30080]
        );
        service["spec"]["type"] = json!("ClusterIP");
        assert!(resource("services", &service)?.service_ports.is_empty());
        Ok(())
    }

    #[test]
    fn container_picker_preserves_order_and_escapes_the_query() -> Result<()> {
        let pod = json!({"metadata":{"name":"web","ownerReferences":[{"name":"first"},{"controller":true,"kind":"ReplicaSet","name":"rs"}]},
            "spec":{"containers":[{"name":"web"},{"name":"sidecar"}]},
            "status":{"containerStatuses":[{"ready":true,"restartCount":4},{"restartCount":1}]}
        });
        let row = resource("pods", &pod)?;
        assert_eq!(row.pod_containers, ["web", "sidecar"]);
        assert!(row.subtitle.contains("1/2 ready · 5 restarts"));
        assert!(row.detail.contains("ReplicaSet/rs"));
        assert_eq!(
            log_path("ns/pod", "side&follow=true")?,
            "/api/v1/namespaces/ns/pods/pod/log?tailLines=2000&limitBytes=2097152&container=side%26follow%3Dtrue"
        );
        for invalid in ["", "..", "a/b", "a\r"] {
            assert!(log_path("ns/pod", invalid).is_err());
        }
        Ok(())
    }

    #[test]
    fn namespace_and_resource_are_separate_segments() -> Result<()> {
        assert_eq!(
            resource_path("pods", "one/a?b")?,
            "/api/v1/namespaces/one/pods/a%3Fb"
        );
        for id in ["../x", "a/..", "ns/foo/bar", "ns/", "/b", "ns/abc\n"] {
            assert!(resource_path("services", id).is_err());
        }
        Ok(())
    }
}
