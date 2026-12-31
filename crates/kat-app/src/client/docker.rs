use super::{Api, Container, Health, Row, component, resources, rpc, segment, text};
use anyhow::{Result, bail};
use reqwest::Method;
use serde_json::{Value, json};

pub fn list(section: &str) -> Result<Vec<Row>> {
    let api = Api::docker()?;
    let path = match section {
        "containers" => "/containers/json?all=1",
        "images" => "/images/json",
        "volumes" => "/system/df?type=volume",
        "networks" => "/networks",
        _ => bail!("Unknown Docker resource"),
    };
    let response = api.get(path)?;
    let values = if section == "volumes" {
        if response["Volumes"].is_null() {
            return Ok(Vec::new());
        }
        &response["Volumes"]
    } else {
        &response
    };
    if section == "containers" {
        return super::compose::list(resources(values)?);
    }
    let mut rows = resources(values)?
        .iter()
        .map(|v| resource(section, v))
        .collect::<Result<Vec<_>>>()?;
    if section == "images" && !rows.is_empty() {
        mark_used_images(&mut rows, &api.get("/containers/json?all=1")?)?;
    }
    rows.sort_by_cached_key(|r| r.title.to_lowercase());
    Ok(rows)
}

fn mark_used_images(rows: &mut [Row], containers: &Value) -> Result<()> {
    let used = resources(containers)?
        .iter()
        .filter_map(|container| container["ImageID"].as_str())
        .collect::<std::collections::HashSet<_>>();
    for row in rows {
        if used.contains(row.id.as_str()) {
            row.actions.retain(|action| action != "Delete");
            row.subtitle.push_str(" · In use");
        }
    }
    Ok(())
}

fn short_id(id: &str) -> String {
    id.trim_start_matches("sha256:").chars().take(12).collect()
}

pub(super) fn size(bytes: &Value) -> String {
    match bytes.as_u64() {
        Some(n) if n >= 1 << 30 => format!("{:.2} GiB", n as f64 / (1u64 << 30) as f64),
        Some(n) if n >= 1 << 20 => format!("{:.1} MiB", n as f64 / (1u64 << 20) as f64),
        Some(n) if n >= 1024 => format!("{:.1} KiB", n as f64 / 1024.),
        Some(n) => format!("{n} B"),
        None => "Unknown size".to_owned(),
    }
}

pub(super) fn container_name(v: &Value) -> String {
    let name = text(&v["Names"][0]).trim_start_matches('/');
    if name.is_empty() {
        short_id(text(&v["Id"]))
    } else {
        name.to_owned()
    }
}

fn health(state: &str, status: &str) -> Health {
    match state {
        "running" if status.contains("(unhealthy)") => Health::Failed,
        "running" => Health::Running,
        "paused" | "restarting" | "created" | "removing" => Health::Transitional,
        "dead" => Health::Failed,
        _ => match status
            .strip_prefix("Exited (")
            .and_then(|s| s.split_once(')'))
            .and_then(|(code, _)| code.parse::<i32>().ok())
        {
            Some(0 | 137 | 143) | None => Health::Stopped,
            Some(_) => Health::Failed,
        },
    }
}

fn container_row(id: &str, v: &Value) -> Row {
    let title = container_name(v);
    let state = text(&v["State"]);
    let running = state == "running";
    let status = v["Status"].as_str().unwrap_or(state);
    let image = text(&v["Image"]);
    let service = v["Labels"][super::compose::SERVICE]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or(&title);
    let mut subtitle = if image.starts_with("sha256:") {
        short_id(image)
    } else {
        image.to_owned()
    };
    let ports = v["Ports"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|p| p["Type"] == "tcp")
        .filter_map(|p| u16::try_from(p["PublicPort"].as_u64()?).ok())
        .collect::<std::collections::BTreeSet<_>>();
    if let Some(port) = ports.first() {
        subtitle.push_str(&format!(" · :{port}"));
        if ports.len() > 1 {
            subtitle.push_str(&format!(" +{}", ports.len() - 1));
        }
    }
    if !running {
        subtitle.push_str(&format!(" · {status}"));
    }
    let actions: &[&str] = if running {
        &["Stop", "Restart", "Delete"]
    } else {
        &["Start", "Delete"]
    };
    let mut row = Row::new(
        id,
        &title,
        &subtitle,
        super::info::docker("containers", v),
        actions,
    );
    row.container = Some(Container {
        image: image.to_owned(),
        service: service.to_owned(),
        status: status.to_owned(),
        state: state.to_owned(),
        health: health(state, status),
    });
    row
}

pub(super) fn resource(section: &str, v: &Value) -> Result<Row> {
    let name = text(&v["Name"]);
    let id = if section == "volumes" {
        name
    } else {
        text(&v["Id"])
    };
    component(id)?;
    let mut actions: &[&str] = &["Delete"];
    let (title, subtitle) = match section {
        "containers" => return Ok(container_row(id, v)),
        "images" => {
            let title = v["RepoTags"]
                .as_array()
                .and_then(|tags| {
                    tags.iter()
                        .filter_map(Value::as_str)
                        .find(|t| *t != "<none>:<none>")
                })
                .map(str::to_owned)
                .or_else(|| {
                    text(&v["RepoDigests"][0])
                        .split_once('@')
                        .map(|(repo, _)| format!("{repo} (untagged)"))
                })
                .unwrap_or_else(|| short_id(id));
            (title, format!("{} · {}", short_id(id), size(&v["Size"])))
        }
        "volumes" => {
            let usage = &v["UsageData"];
            let refs = usage["RefCount"].as_u64();
            if refs.is_some_and(|n| n > 0) {
                actions = &[];
            }
            (
                name.to_owned(),
                format!("{} · {}", text(&v["Driver"]), size(&usage["Size"])),
            )
        }
        "networks" => {
            if matches!(name, "bridge" | "host" | "none") {
                actions = &[];
            }
            (
                name.to_owned(),
                format!("{} · {}", text(&v["Driver"]), text(&v["Scope"])),
            )
        }
        _ => bail!("Unknown Docker resource"),
    };
    Ok(Row::new(
        id,
        &title,
        &subtitle,
        super::info::docker(section, v),
        actions,
    ))
}

fn endpoint(section: &str, id: &str, action: &str) -> Result<(Method, String)> {
    let id = component(id)?;
    Ok(match (section, action) {
        ("containers", "Start") => (Method::POST, format!("/containers/{id}/start")),
        ("containers", "Stop") => (Method::POST, format!("/containers/{id}/stop?t=5")),
        ("containers", "Restart") => (Method::POST, format!("/containers/{id}/restart?t=5")),
        ("containers", "Delete") => (Method::DELETE, format!("/{section}/{id}?force=1")),
        ("images" | "networks" | "volumes", "Delete") => {
            (Method::DELETE, format!("/{section}/{id}"))
        }
        _ => bail!("Unknown Docker action"),
    })
}

pub fn act(section: &str, id: &str, action: &str) -> Result<()> {
    let (method, path) = endpoint(section, id, action)?;
    Api::docker()?.request(method, &path, None, 60)?;
    Ok(())
}

pub fn prune(section: &str) -> Result<u64> {
    let filter = match section {
        "volumes" => Some(r#"{"all":["true"]}"#),
        "images" => Some(r#"{"dangling":["false"]}"#),
        "networks" | "containers" => None,
        _ => bail!("Cannot prune this resource"),
    };
    let mut path = format!("/{section}/prune");
    if let Some(f) = filter {
        path.push_str(&format!("?filters={}", segment(f)?));
    }
    let bytes = Api::docker()?.request(Method::POST, &path, None, 300)?;
    let result: Value = serde_json::from_slice(&bytes)?;
    Ok(result["SpaceReclaimed"].as_u64().unwrap_or(0))
}

fn memory_usage(sample: &Value) -> u64 {
    let mem = &sample["memory_stats"];
    let usage = mem["usage"].as_u64().unwrap_or_default();
    let cache = mem["stats"]["inactive_file"]
        .as_u64()
        .or_else(|| mem["stats"]["total_inactive_file"].as_u64())
        .unwrap_or_default();
    usage.saturating_sub(cache)
}

fn cpu(sample: &Value) -> f64 {
    let curr = &sample["cpu_stats"];
    let prev = &sample["precpu_stats"];
    let delta = |a: &Value, b: &Value| {
        a.as_u64()
            .unwrap_or(0)
            .saturating_sub(b.as_u64().unwrap_or(0)) as f64
    };
    let elapsed = delta(&curr["system_cpu_usage"], &prev["system_cpu_usage"]);
    let used = delta(
        &curr["cpu_usage"]["total_usage"],
        &prev["cpu_usage"]["total_usage"],
    );
    if elapsed > 0. {
        100. * used / elapsed * curr["online_cpus"].as_f64().unwrap_or(1.)
    } else {
        0.
    }
}

pub fn stats(id: &str) -> Result<String> {
    let sample = Api::docker()?.get(&format!(
        "/containers/{}/stats?stream=false",
        component(id)?
    ))?;
    Ok(summary(&sample))
}

fn summary(sample: &Value) -> String {
    let mut received = 0u64;
    let mut sent = 0u64;
    if let Some(networks) = sample["networks"].as_object() {
        for net in networks.values() {
            received = received.saturating_add(net["rx_bytes"].as_u64().unwrap_or(0));
            sent = sent.saturating_add(net["tx_bytes"].as_u64().unwrap_or(0));
        }
    }
    let mut read = 0u64;
    let mut written = 0u64;
    if let Some(entries) = sample["blkio_stats"]["io_service_bytes_recursive"].as_array() {
        for entry in entries {
            let bytes = entry["value"].as_u64().unwrap_or(0);
            match text(&entry["op"]).to_ascii_lowercase().as_str() {
                "read" => read = read.saturating_add(bytes),
                "write" => written = written.saturating_add(bytes),
                _ => {}
            }
        }
    }
    format!(
        "CPU               {:.1}%\nMemory            {} of {}\nProcesses         {}\n\nNetwork received  {}\nNetwork sent      {}\nDisk read         {}\nDisk written      {}",
        cpu(sample),
        size(&json!(memory_usage(sample))),
        size(&sample["memory_stats"]["limit"]),
        sample["pids_stats"]["current"].as_u64().unwrap_or(0),
        size(&json!(received)),
        size(&json!(sent)),
        size(&json!(read)),
        size(&json!(written))
    )
}

fn activity_history(samples: &[Value], fields: &[(&str, &str)]) -> String {
    use std::fmt::Write;
    let mut output = String::new();
    for (label, key) in fields {
        let mut readings = samples
            .iter()
            .rev()
            .take(60)
            .filter_map(|s| s[*key].as_f64())
            .collect::<Vec<_>>();
        let max = readings.iter().copied().fold(1f64, f64::max);
        readings.reverse();
        if let Some(last) = readings.last() {
            let _ = writeln!(output, "{label}    {last:.1}");
            let bars = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
            for n in readings {
                output.push(bars[((n / max).clamp(0., 1.) * 7.).round() as usize]);
            }
            output.push_str("\n\n");
        }
    }
    output
}

fn one_shot_cpu(id: &str, sample: &mut Value) {
    use std::{
        collections::HashMap,
        sync::{LazyLock, Mutex},
    };
    static LAST: LazyLock<Mutex<HashMap<String, (u64, u64)>>> = LazyLock::new(Mutex::default);
    let current = &sample["cpu_stats"];
    let (Some(system), Some(usage)) = (
        current["system_cpu_usage"].as_u64(),
        current["cpu_usage"]["total_usage"].as_u64(),
    ) else {
        return;
    };
    let previous = {
        let Ok(mut map) = LAST.lock() else { return };
        if map.len() >= 8192 {
            map.clear();
        }
        map.insert(id.to_owned(), (system, usage))
    };
    let (system, usage) = previous.unwrap_or((system, usage));
    sample["precpu_stats"] = json!({"system_cpu_usage":system,"cpu_usage":{"total_usage":usage}});
}

pub fn activity() -> Result<Vec<Row>> {
    let status = rpc("status", json!({}), 3)?;
    let stats = rpc("stats", json!({}), 3).unwrap_or_default();
    let history = stats["samples"].as_array().map_or(&[][..], Vec::as_slice);
    let usage = history.last().unwrap_or(&status["usage"]);
    let samples = if history.is_empty() {
        std::slice::from_ref(usage)
    } else {
        history
    };
    let mut rows = vec![
        Row::new(
            "guest",
            "Virtual Machine",
            &format!(
                "{:.1}% CPU · {} MiB of {} MiB",
                usage["guest_cpu_percent"].as_f64().unwrap_or_default(),
                usage["guest_mem_used_mib"].as_u64().unwrap_or_default(),
                usage["guest_mem_total_mib"].as_u64().unwrap_or_default()
            ),
            activity_history(
                samples,
                &[
                    ("Guest CPU (%)", "guest_cpu_percent"),
                    ("Memory (MiB)", "guest_mem_used_mib"),
                ],
            ),
            &[],
        ),
        Row::new(
            "host",
            "Mac",
            &format!(
                "{:.1}% CPU · {} MiB footprint",
                usage["host_cpu_percent"].as_f64().unwrap_or_default(),
                usage["host_footprint_mib"].as_u64().unwrap_or_default()
            ),
            activity_history(
                samples,
                &[
                    ("Host CPU (%)", "host_cpu_percent"),
                    ("Memory footprint (MiB)", "host_footprint_mib"),
                ],
            ),
            &[],
        ),
    ];
    if status["docker"]["state"] != "ready" {
        return Ok(rows);
    }
    let api = Api::docker()?;
    let containers = api.get("/containers/json")?;
    let containers = resources(&containers)?;
    let next = std::sync::atomic::AtomicUsize::new(0);
    let start = std::time::Instant::now();
    let mut readings = std::thread::scope(|scope| -> Result<Vec<Row>> {
        let mut handles = Vec::new();
        for _ in 0..containers.len().min(4) {
            handles.push(std::thread::Builder::new().spawn_scoped(
                scope,
                || -> Result<Vec<Row>> {
                    let mut part = Vec::new();
                    while start.elapsed().as_secs() < 5 {
                        let index = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let Some(v) = containers.get(index) else {
                            break;
                        };
                        let id = text(&v["Id"]);
                        let path = format!(
                            "/containers/{}/stats?stream=false&one-shot=true",
                            component(id)?
                        );
                        let Ok(bytes) = api.request(Method::GET, &path, None, 5) else {
                            continue;
                        };
                        let mut sample: Value = serde_json::from_slice(&bytes)?;
                        one_shot_cpu(id, &mut sample);
                        let subtitle = format!(
                            "{:.1}% CPU · {} · {} PIDs",
                            cpu(&sample),
                            size(&json!(memory_usage(&sample))),
                            sample["pids_stats"]["current"]
                        );
                        part.push(Row::new(
                            id,
                            &container_name(v),
                            &subtitle,
                            summary(&sample),
                            &[],
                        ));
                    }
                    Ok(part)
                },
            )?);
        }
        let mut readings = Vec::new();
        for handle in handles {
            readings.extend(
                handle
                    .join()
                    .map_err(|_| anyhow::anyhow!("Activity worker failed"))??,
            );
        }
        Ok(readings)
    })?;
    readings.sort_by(|a, b| a.title.cmp(&b.title));
    rows.extend(readings);
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn destructive_actions_require_valid_ids() -> Result<()> {
        for bad in ["..", "a/stop", "name\r\n", ""] {
            assert!(endpoint("containers", bad, "Delete").is_err());
        }
        assert_eq!(
            endpoint("images", "sha256:aa", "Delete")?.1,
            "/images/sha256%3Aaa"
        );
        assert_eq!(
            endpoint("containers", "abc", "Delete")?.1,
            "/containers/abc?force=1"
        );
        assert!(endpoint("volumes", "cache", "Start").is_err());
        Ok(())
    }

    #[test]
    fn stopped_containers_keep_images_in_use() -> Result<()> {
        let mut rows = [
            resource("images", &json!({"Id":"sha256:abc"}))?,
            resource("images", &json!({"Id":"sha256:abcd"}))?,
        ];
        mark_used_images(
            &mut rows,
            &json!([{"State":"exited","ImageID":"sha256:abc"}]),
        )?;
        assert!(rows[0].actions.is_empty());
        assert_eq!(rows[1].actions, ["Delete"]);
        Ok(())
    }

    #[test]
    fn container_row_uses_primary_name_and_running_actions() -> Result<()> {
        let row = resource(
            "containers",
            &json!({"Id":"abc","Names":["/one","/two"],"State":"running","Status":"Up","Image":"alpine"}),
        )?;
        assert_eq!(row.title, "one");
        assert_eq!(row.subtitle, "alpine");
        assert_eq!(row.container.as_ref().unwrap().status, "Up");
        assert_eq!(row.actions, ["Stop", "Restart", "Delete"]);
        Ok(())
    }

    #[test]
    fn container_subtitles_show_unique_sorted_tcp_ports_and_short_image_ids() -> Result<()> {
        let row = resource(
            "containers",
            &json!({
                "Id":"abc","State":"exited","Status":"Exited (2)","Image":"sha256:1234567890abcdef",
                "Ports":[{"Type":"tcp","PublicPort":8080},{"Type":"udp","PublicPort":53},
                    {"Type":"tcp","PublicPort":80},{"Type":"tcp","PublicPort":80},{"Type":"tcp","PublicPort":65536}]
            }),
        )?;
        assert_eq!(row.subtitle, "1234567890ab · :80 +1 · Exited (2)");
        assert_eq!(row.container.unwrap().health, Health::Failed);
        Ok(())
    }

    #[test]
    fn health_distinguishes_normal_shutdown_from_failure() {
        for code in [0, 137, 143] {
            assert_eq!(
                health("exited", &format!("Exited ({code}) yesterday")),
                Health::Stopped
            );
        }
        assert_eq!(health("running", "Up (unhealthy)"), Health::Failed);
        assert_eq!(health("running", "Up"), Health::Running);
        assert_eq!(health("restarting", ""), Health::Transitional);
        assert_eq!(health("dead", ""), Health::Failed);
    }

    #[test]
    fn builtins_and_mounted_volumes_are_protected() -> Result<()> {
        assert!(
            resource("networks", &json!({"Name":"bridge","Id":"id"}))?
                .actions
                .is_empty()
        );
        assert!(
            resource("volumes", &json!({"Name":"v","UsageData":{"RefCount":1}}))?
                .actions
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn one_shot_samples_compute_cpu_since_the_previous_poll() {
        let mut sample = json!({"cpu_stats":{"system_cpu_usage":100,"cpu_usage":{"total_usage":20},"online_cpus":4}});
        one_shot_cpu("cpu-test", &mut sample);
        assert_eq!(cpu(&sample), 0.);
        sample["cpu_stats"]["system_cpu_usage"] = json!(200);
        sample["cpu_stats"]["cpu_usage"]["total_usage"] = json!(25);
        one_shot_cpu("cpu-test", &mut sample);
        assert_eq!(cpu(&sample), 20.);
    }

    #[test]
    fn activity_accounts_for_cache_and_cpu_count() {
        let sample = json!({"memory_stats":{"usage":100,"stats":{"inactive_file":25}},
            "cpu_stats":{"system_cpu_usage":200,"cpu_usage":{"total_usage":25},"online_cpus":4},
            "precpu_stats":{"system_cpu_usage":100,"cpu_usage":{"total_usage":20}}});
        assert_eq!(memory_usage(&sample), 75);
        assert_eq!(cpu(&sample), 20.);
    }
}
