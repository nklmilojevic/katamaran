//! What the export shows: `docker/volumes/<name>` is a volume's data,
//! `docker/containers/<name>` a running container's root filesystem, and
//! `machines/<name>` a Linux machine's root filesystem.

use std::path::PathBuf;
use std::sync::Arc;

use crate::fsops;
use crate::nodes::{AnchorKey, AnchorTarget, VDir};

/// Running containers: listing names and opening pinned rootfs handles.
pub trait Containers: Send + Sync {
    fn list_names(&self) -> Vec<String>;
    fn open(&self, name: &str) -> Option<AnchorTarget>;
}

/// No containers (tests, or no Docker).
pub struct NoContainers;

impl Containers for NoContainers {
    fn list_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn open(&self, _name: &str) -> Option<AnchorTarget> {
        None
    }
}

/// A fixed list (tests).
pub struct FixedContainers(pub Vec<(String, PathBuf)>);

impl Containers for FixedContainers {
    fn list_names(&self) -> Vec<String> {
        self.0.iter().map(|(n, _)| n.clone()).collect()
    }

    fn open(&self, name: &str) -> Option<AnchorTarget> {
        let (_, path) = self.0.iter().find(|(n, _)| n == name)?;
        let fd = fsops::open_root_dir(path).ok()?;
        Some(AnchorTarget {
            fd: Arc::new(fd),
            pidfd: None,
            instance_tag: None,
        })
    }
}

pub struct Layout {
    /// Docker's volumes directory: `<name>/_data` per volume.
    pub volumes: PathBuf,
    pub containers: Box<dyn Containers>,
    /// Linux machines: `<name>/rootfs` per machine.
    pub machines: PathBuf,
}

/// A name usable as an export directory entry.
fn entry_name_ok(name: &str) -> bool {
    fsops::name_ok(name.as_bytes()) && !name.starts_with('.')
}

impl Layout {
    /// The guest's Docker: `/var/lib/docker/volumes` and the containers the
    /// Docker API lists.
    pub fn docker() -> Layout {
        Layout {
            volumes: PathBuf::from("/var/lib/docker/volumes"),
            containers: Box::new(crate::docker::DockerContainers::default()),
            machines: PathBuf::from("/var/lib/katamaran/machines"),
        }
    }

    fn open_volume(&self, name: &str) -> Option<AnchorTarget> {
        if !entry_name_ok(name) {
            return None;
        }
        let fd = fsops::walk_components(&self.volumes, &[name.as_bytes(), b"_data"]).ok()?;
        Some(AnchorTarget {
            fd: Arc::new(fd),
            pidfd: None,
            instance_tag: None,
        })
    }

    fn volumes(&self) -> Vec<AnchorKey> {
        let Ok(dir) = std::fs::read_dir(&self.volumes) else {
            return Vec::new();
        };
        let mut out: Vec<_> = dir
            .filter_map(|e| e.ok()?.file_name().into_string().ok())
            .filter(|n| self.open_volume(n).is_some())
            .map(AnchorKey::Volume)
            .collect();
        out.sort_by(|a, b| a.name().cmp(b.name()));
        out
    }

    fn open_machine(&self, name: &str) -> Option<AnchorTarget> {
        if !entry_name_ok(name) {
            return None;
        }
        let fd = fsops::walk_components(&self.machines, &[name.as_bytes(), b"rootfs"]).ok()?;
        Some(AnchorTarget {
            fd: Arc::new(fd),
            pidfd: None,
            instance_tag: None,
        })
    }

    fn machines(&self) -> Vec<AnchorKey> {
        let Ok(dir) = std::fs::read_dir(&self.machines) else {
            return Vec::new();
        };
        let mut out: Vec<_> = dir
            .filter_map(|e| e.ok()?.file_name().into_string().ok())
            .filter(|n| self.open_machine(n).is_some())
            .map(AnchorKey::Machine)
            .collect();
        out.sort_by(|a, b| a.name().cmp(b.name()));
        out
    }

    fn containers(&self) -> Vec<AnchorKey> {
        let mut out: Vec<_> = self
            .containers
            .list_names()
            .into_iter()
            .filter(|n| entry_name_ok(n))
            .map(AnchorKey::Container)
            .collect();
        out.sort_by(|a, b| a.name().cmp(b.name()));
        out.dedup_by(|a, b| a == b);
        out
    }

    /// The anchors listed in a virtual directory.
    pub fn anchors(&self, v: VDir) -> Vec<AnchorKey> {
        match v {
            VDir::Volumes => self.volumes(),
            VDir::Containers => self.containers(),
            VDir::Machines => self.machines(),
            _ => Vec::new(),
        }
    }

    /// Open and pin one anchor by name.
    pub fn open_anchor(&self, v: VDir, name: &str) -> Option<(AnchorKey, AnchorTarget)> {
        if !entry_name_ok(name) {
            return None;
        }
        match v {
            VDir::Volumes => self
                .open_volume(name)
                .map(|t| (AnchorKey::Volume(name.into()), t)),
            VDir::Containers => self
                .containers
                .open(name)
                .map(|t| (AnchorKey::Container(name.into()), t)),
            VDir::Machines => self
                .open_machine(name)
                .map(|t| (AnchorKey::Machine(name.into()), t)),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists_volumes_with_data_only() {
        let d = std::env::temp_dir().join(format!("kat-nfs-layout-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        for v in ["b", "a", ".hidden"] {
            std::fs::create_dir_all(d.join(v).join("_data")).unwrap();
        }
        std::fs::create_dir_all(d.join("nodata")).unwrap();
        std::fs::write(d.join("metadata.db"), b"").unwrap();
        let c1 = d.join("c1");
        std::fs::create_dir_all(&c1).unwrap();
        let l = Layout {
            volumes: d.clone(),
            containers: Box::new(FixedContainers(vec![
                ("web".into(), c1),
                ("bad/name".into(), "/x".into()),
            ])),
            machines: d.join("machines"),
        };
        let names: Vec<_> = l
            .anchors(VDir::Volumes)
            .into_iter()
            .map(|k| k.name().to_string())
            .collect();
        assert_eq!(names, ["a", "b"]);
        assert!(l.open_anchor(VDir::Volumes, "a").is_some());
        assert!(l.open_anchor(VDir::Volumes, "nodata").is_none());
        assert!(l.open_anchor(VDir::Volumes, "..").is_none());
        assert!(l.open_anchor(VDir::Volumes, ".hidden").is_none());
        assert_eq!(
            l.anchors(VDir::Containers),
            vec![AnchorKey::Container("web".into())]
        );
        assert!(l.open_anchor(VDir::Containers, "web").is_some());
        assert!(l.open_anchor(VDir::Containers, "bad/name").is_none());
        assert!(l.anchors(VDir::Machines).is_empty());
        for m in ["dev", "half"] {
            std::fs::create_dir_all(d.join("machines").join(m)).unwrap();
        }
        std::fs::create_dir_all(d.join("machines/dev/rootfs/etc")).unwrap();
        std::fs::write(d.join("machines/.default"), b"dev\n").unwrap();
        assert_eq!(
            l.anchors(VDir::Machines),
            vec![AnchorKey::Machine("dev".into())]
        );
        assert!(l.open_anchor(VDir::Machines, "dev").is_some());
        assert!(l.open_anchor(VDir::Machines, "half").is_none());
        assert!(l.open_anchor(VDir::Machines, ".default").is_none());
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn rejects_symlink_escape_in_volumes_and_machines() {
        let d = std::env::temp_dir().join(format!("kat-nfs-layout-sym-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let outside = d.join("outside");
        std::fs::create_dir_all(outside.join("_data")).unwrap();
        std::fs::create_dir_all(outside.join("rootfs")).unwrap();
        std::fs::create_dir_all(d.join("volumes")).unwrap();
        std::fs::create_dir_all(d.join("machines")).unwrap();

        // Intermediate symlink at volumes/<name> and machines/<name>
        std::os::unix::fs::symlink(&outside, d.join("volumes/evil")).unwrap();
        std::os::unix::fs::symlink(&outside, d.join("machines/evil")).unwrap();
        // Leaf symlink at volumes/<name>/_data and machines/<name>/rootfs
        std::fs::create_dir_all(d.join("volumes/leaf")).unwrap();
        std::os::unix::fs::symlink(&outside, d.join("volumes/leaf/_data")).unwrap();
        std::fs::create_dir_all(d.join("machines/leaf")).unwrap();
        std::os::unix::fs::symlink(&outside, d.join("machines/leaf/rootfs")).unwrap();

        let l = Layout {
            volumes: d.join("volumes"),
            containers: Box::new(NoContainers),
            machines: d.join("machines"),
        };
        assert!(l.anchors(VDir::Volumes).is_empty());
        assert!(l.anchors(VDir::Machines).is_empty());
        assert!(l.open_anchor(VDir::Volumes, "evil").is_none());
        assert!(l.open_anchor(VDir::Volumes, "leaf").is_none());
        assert!(l.open_anchor(VDir::Machines, "evil").is_none());
        assert!(l.open_anchor(VDir::Machines, "leaf").is_none());
        std::fs::remove_dir_all(&d).unwrap();
    }
}
