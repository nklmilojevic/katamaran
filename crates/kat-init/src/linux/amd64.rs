use std::fs;
use std::io;
use std::path::Path;
use std::sync::OnceLock;

use super::sys;

const BINFMT_MISC: &str = "/proc/sys/fs/binfmt_misc";
const ROSETTA_TAG: &str = "rosetta";
const ROSETTA_DIR: &str = "/run/rosetta";
const QEMU: &str = "/usr/bin/qemu-x86_64";

static REGISTERED: OnceLock<Emulator> = OnceLock::new();
static REQUESTED: OnceLock<Emulator> = OnceLock::new();

// EXTERNAL: An x86-64 ELF executable: class 64-bit, little endian, `e_type` EXEC or
// DYN, `e_machine` 0x3e. The mask ignores the OS ABI and padding bytes.
const MAGIC: &[u8] = b"\x7fELF\x02\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\x00\x3e\x00";
const MASK: &[u8] =
    b"\xff\xff\xff\xff\xff\xff\xff\x00\xff\xff\xff\xff\xff\xff\xff\xff\xfe\xff\xff\xff";

// EXTERNAL: P keeps argv[0] (both handle AT_FLAGS_PRESERVE_ARGV0), O and C give
// set-user-ID binaries their credentials, F opens the interpreter at
// registration.
const FLAGS: &str = "POCF";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Emulator {
    Rosetta,
    Qemu,
}

impl Emulator {
    pub fn from_cmdline(cmdline: &str) -> Option<Emulator> {
        match cmdline
            .split_whitespace()
            .rev()
            .find_map(|a| a.strip_prefix("kat.amd64="))?
        {
            "rosetta" => Some(Emulator::Rosetta),
            "qemu" => Some(Emulator::Qemu),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Emulator::Rosetta => "rosetta",
            Emulator::Qemu => "qemu-x86_64",
        }
    }
}

pub fn setup(cmdline: &str) -> io::Result<()> {
    let Some(emulator) = Emulator::from_cmdline(cmdline) else {
        return Ok(());
    };
    let _ = REQUESTED.set(emulator);
    let interpreter = match emulator {
        Emulator::Rosetta => {
            sys::mount(
                ROSETTA_TAG,
                ROSETTA_DIR,
                "virtiofs",
                libc::MS_RDONLY | libc::MS_NODEV | libc::MS_NOSUID,
                None,
            )?;
            format!("{ROSETTA_DIR}/rosetta")
        }
        Emulator::Qemu => QEMU.to_string(),
    };
    if !sys::exists(&format!("{BINFMT_MISC}/register")) {
        sys::mount("binfmt_misc", BINFMT_MISC, "binfmt_misc", 0, None)?;
    }
    fs::write(
        format!("{BINFMT_MISC}/register"),
        registration(emulator.name(), &interpreter),
    )?;
    let _ = REGISTERED.set(emulator);
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EmulationStatus {
    Enabled,
    Disabled,
    Unknown(String),
}

pub fn status() -> EmulationStatus {
    status_from(
        REQUESTED.get().copied(),
        REGISTERED.get().copied(),
        Path::new(BINFMT_MISC),
    )
}

fn status_from(
    requested: Option<Emulator>,
    registered: Option<Emulator>,
    binfmt_dir: &Path,
) -> EmulationStatus {
    match (requested, registered) {
        (_, Some(emu)) => binfmt_handler_status(binfmt_dir, emu.name()),
        (Some(req), None) => EmulationStatus::Unknown(format!(
            "amd64 emulation ({}) was requested but failed to register at boot",
            req.name()
        )),
        (None, None) => EmulationStatus::Disabled,
    }
}

fn binfmt_handler_status(binfmt_dir: &Path, name: &str) -> EmulationStatus {
    let read =
        |path: &Path| fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()));
    let status_path = binfmt_dir.join("status");
    let global = match read(&status_path) {
        Ok(s) => s,
        Err(e) => return EmulationStatus::Unknown(e),
    };
    if global.trim() != "enabled" {
        return EmulationStatus::Unknown(format!(
            "{} reports {:?} although {name} was registered at boot",
            status_path.display(),
            global.trim()
        ));
    }
    let handler_path = binfmt_dir.join(name);
    let handler = match read(&handler_path) {
        Ok(s) => s,
        Err(e) => return EmulationStatus::Unknown(e),
    };
    match handler.lines().next().map(str::trim) {
        Some("enabled") => EmulationStatus::Enabled,
        other => EmulationStatus::Unknown(format!(
            "{} reports {:?} although {name} was registered at boot",
            handler_path.display(),
            other
        )),
    }
}

// EXTERNAL: `:name:M:offset:magic:mask:interpreter:flags`, with magic and mask
// hex-escaped so no byte can be read as a separator.
fn registration(name: &str, interpreter: &str) -> String {
    format!(
        ":{name}:M:0:{}:{}:{interpreter}:{FLAGS}",
        escape(MAGIC),
        escape(MASK)
    )
}

fn escape(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("\\x{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_emulator_from_the_cmdline() {
        assert_eq!(Emulator::from_cmdline("console=hvc0 quiet"), None);
        assert_eq!(
            Emulator::from_cmdline("a kat.amd64=rosetta b"),
            Some(Emulator::Rosetta)
        );
        assert_eq!(
            Emulator::from_cmdline("kat.amd64=rosetta kat.amd64=qemu\n"),
            Some(Emulator::Qemu)
        );
        assert_eq!(Emulator::from_cmdline("kat.amd64=off"), None);
        let nowhere = Path::new("/nonexistent-binfmt");
        assert_eq!(status_from(None, None, nowhere), EmulationStatus::Disabled);
        assert!(matches!(
            status_from(Some(Emulator::Rosetta), None, nowhere),
            EmulationStatus::Unknown(_)
        ));
    }

    #[test]
    fn registers_x86_64_elf_with_the_fix_binary_flag() {
        let r = registration("rosetta", "/run/rosetta/rosetta");
        assert!(r.starts_with(":rosetta:M:0:\\x7f\\x45\\x4c\\x46\\x02"));
        assert!(r.ends_with(":/run/rosetta/rosetta:POCF"));
        let fields: Vec<&str> = r.split(':').collect();
        assert_eq!(fields.len(), 8);
        assert_eq!(fields[4].len(), 20 * 4);
        assert_eq!(fields[5].len(), 20 * 4);
        assert_eq!(MAGIC.len(), MASK.len());
        assert!(MAGIC.iter().zip(MASK).all(|(m, k)| m & k == *m));
    }

    #[test]
    fn checks_binfmt_handler_and_global_status() {
        let dir = std::env::temp_dir().join(format!("kat-amd64-binfmt-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        assert!(matches!(
            binfmt_handler_status(&dir, "rosetta"),
            EmulationStatus::Unknown(_)
        ));

        fs::write(dir.join("status"), "enabled\n").unwrap();
        fs::write(
            dir.join("rosetta"),
            "enabled\ninterpreter /run/rosetta/rosetta\nflags: POCF\n",
        )
        .unwrap();
        assert_eq!(
            binfmt_handler_status(&dir, "rosetta"),
            EmulationStatus::Enabled
        );
        assert!(matches!(
            binfmt_handler_status(&dir, "qemu-x86_64"),
            EmulationStatus::Unknown(_)
        ));

        fs::write(
            dir.join("rosetta"),
            "disabled\ninterpreter /run/rosetta/rosetta\n",
        )
        .unwrap();
        assert!(matches!(
            binfmt_handler_status(&dir, "rosetta"),
            EmulationStatus::Unknown(_)
        ));

        fs::write(dir.join("status"), "disabled\n").unwrap();
        fs::write(
            dir.join("rosetta"),
            "enabled\ninterpreter /run/rosetta/rosetta\n",
        )
        .unwrap();
        assert!(matches!(
            binfmt_handler_status(&dir, "rosetta"),
            EmulationStatus::Unknown(_)
        ));

        fs::write(dir.join("status"), "enabled\n").unwrap();
        fs::remove_file(dir.join("rosetta")).unwrap();
        fs::create_dir(dir.join("rosetta")).unwrap();
        assert!(matches!(
            binfmt_handler_status(&dir, "rosetta"),
            EmulationStatus::Unknown(_)
        ));

        fs::remove_file(dir.join("status")).unwrap();
        fs::create_dir(dir.join("status")).unwrap();
        assert!(matches!(
            binfmt_handler_status(&dir, "rosetta"),
            EmulationStatus::Unknown(_)
        ));

        assert_eq!(status(), EmulationStatus::Disabled);

        let _ = fs::remove_dir_all(&dir);
    }
}
