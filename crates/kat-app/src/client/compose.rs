use super::{Row, component, docker, text};
use anyhow::{Result, ensure};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

const PROJECT: &str = "com.docker.compose.project";
pub(super) const SERVICE: &str = "com.docker.compose.service";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Member {
    id: String,
    running: bool,
}

impl Row {
    pub fn running_count(&self) -> usize {
        self.members.iter().filter(|m| m.running).count()
    }

    pub fn member_count(&self) -> usize {
        self.members.len()
    }
}

pub fn list(values: &[Value]) -> Result<Vec<Row>> {
    let mut projects: BTreeMap<&str, Vec<&Value>> = BTreeMap::new();
    let mut groups = Vec::new();
    let mut ids = HashSet::new();
    for v in values {
        let id = text(&v["Id"]);
        component(id)?;
        ensure!(ids.insert(id), "Duplicate Docker container ID");
        let name = text(&v["Labels"][PROJECT]);
        if name.is_empty() || name.len() > 255 || name.contains(char::is_control) {
            let row = docker::resource("containers", v)?;
            groups.push((v["State"] != "running", row.title.to_lowercase(), vec![row]));
        } else {
            projects.entry(name).or_default().push(v);
        }
    }
    for (name, mut values) in projects {
        values.sort_by_cached_key(|v| {
            let title = docker::container_name(v).to_lowercase();
            let service = v["Labels"][SERVICE]
                .as_str()
                .unwrap_or(&title)
                .to_lowercase();
            (service, title)
        });
        let mut children = Vec::new();
        let mut members = Vec::new();
        for value in &values {
            let mut child = docker::resource("containers", value)?;
            child.project = Some(name.to_string());
            members.push(Member {
                id: child.id.clone(),
                running: value["State"] == "running",
            });
            children.push(child);
        }
        let mut project = Row::new(&format!("project/{name}"), name, "", String::new(), &[]);
        project.members = members;
        let running = project.running_count();
        let count = project.member_count();
        project.subtitle = format!("{count} service{}", if count == 1 { "" } else { "s" });
        if running < count {
            project.actions.push("Start".into());
        }
        if running > 0 {
            project.subtitle.push_str(&format!(" · {running} running"));
            project.actions.extend(["Stop".into(), "Restart".into()]);
        }
        project.actions.push("Delete".into());
        for (label, key) in [
            ("Directory", "com.docker.compose.project.working_dir"),
            ("Compose file", "com.docker.compose.project.config_files"),
        ] {
            if let Some(path) = values
                .iter()
                .find_map(|v| v["Labels"][key].as_str().filter(|s| !s.is_empty()))
            {
                let path = if label == "Compose file" {
                    path.replace(',', "\n")
                } else {
                    path.to_owned()
                };
                project.project_paths.push((label.to_owned(), path));
            }
        }
        children.insert(0, project);
        groups.push((running == 0, name.to_lowercase(), children));
    }
    groups.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    Ok(groups.into_iter().flat_map(|(_, _, group)| group).collect())
}

fn targets<'a>(row: &'a Row, action: &'a str) -> impl Iterator<Item = &'a str> {
    row.members
        .iter()
        .filter(move |m| match action {
            "Start" => !m.running,
            "Stop" => m.running,
            "Restart" | "Delete" => true,
            _ => false,
        })
        .map(|m| m.id.as_str())
}

pub fn act_row(section: &str, row: &Row, action: &str) -> Result<()> {
    ensure!(
        row.actions.iter().any(|s| s == action),
        "Action unavailable for this resource"
    );
    if !row.is_project() {
        return super::act(section, &row.id, action);
    }
    ensure!(section == "containers", "Invalid Compose action");
    let mut errors = Vec::new();
    for id in targets(row, action) {
        if let Err(error) = docker::act(section, id, action) {
            errors.push(format!("{id}: {error}"));
        }
    }
    ensure!(errors.is_empty(), "{}", errors.join("\n"));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn project_actions_target_the_displayed_snapshot() -> Result<()> {
        let values = json!([
            {"Id":"one","State":"running","Names":["/foo-web-1"],"Labels":{(PROJECT):"foo",(SERVICE):"web"}},
            {"Id":"two","State":"exited","Names":["/foo-db-1"],"Labels":{(PROJECT):"foo",(SERVICE):"db"}},
            {"Id":"three","State":"exited","Names":["/aaa"]}
        ]);
        let rows = list(values.as_array().unwrap())?;
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0].id, "project/foo");
        assert_eq!(rows[0].subtitle, "2 services · 1 running");
        assert_eq!(rows[0].member_count(), 2);
        assert_eq!(rows[0].running_count(), 1);
        assert_eq!(rows[1].title, "foo-db-1");
        assert_eq!(rows[1].container.as_ref().unwrap().service, "db");
        assert_eq!(rows[1].project.as_deref(), Some("foo"));
        assert_eq!(rows[1].id, "two");
        assert_eq!(rows[3].id, "three");
        assert_eq!(targets(&rows[0], "Start").collect::<Vec<_>>(), ["two"]);
        assert_eq!(targets(&rows[0], "Stop").collect::<Vec<_>>(), ["one"]);
        assert_eq!(
            targets(&rows[0], "Delete").collect::<Vec<_>>(),
            ["two", "one"]
        );
        Ok(())
    }

    #[test]
    fn stopped_project_keeps_paths_separate_from_service_data() -> Result<()> {
        let rows = list(&[
            json!({"Id":"abc","Names":["/demo-api-1"],"State":"exited","Labels":{
            (PROJECT):"demo","com.docker.compose.project.working_dir":"/dev/foo,bar",
            "com.docker.compose.project.config_files":"/dev/foo.yml,/dev/bar.yml"}}),
        ])?;
        assert_eq!(rows[0].subtitle, "1 service");
        assert_eq!(rows[0].actions, ["Start", "Delete"]);
        assert_eq!(
            rows[0].project_paths,
            [
                ("Directory".to_owned(), "/dev/foo,bar".to_owned()),
                (
                    "Compose file".to_owned(),
                    "/dev/foo.yml\n/dev/bar.yml".to_owned()
                ),
            ]
        );
        assert_eq!(rows[1].container.as_ref().unwrap().service, "demo-api-1");
        Ok(())
    }

    #[test]
    fn docker_ids_cannot_alias_compose_ids() {
        assert!(list(&[json!({"Id":"project/foo"})]).is_err());
        assert!(list(&[json!({"Id":"abc"}), json!({"Id":"abc"})]).is_err());
    }
}
