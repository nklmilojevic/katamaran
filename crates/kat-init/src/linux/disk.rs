//! Grow the btrfs data filesystem at boot when the host requested a disk
//! target via `kat.disk_gib=<gib>` on the kernel command line.
//!
//! Comparing `/sys/block/<dev>/size` and the requested target against
//! `BTRFS_IOC_DEV_INFO`'s recorded `total_bytes` (aligned down to
//! `BTRFS_IOC_FS_INFO`'s `sectorsize`, matching `btrfs_ioctl_resize` in the
//! kernel) avoids false positives on replicated profiles such as DUP where
//! `statvfs` divides total blocks by the replication factor. When growth is
//! needed, `BTRFS_IOC_RESIZE` expands it online in a few milliseconds before
//! containerd, dockerd, machines, or k3s start.

use std::ffi::CString;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use crate::disk::{
    DevInfo, FsInfo, ResizePlan, grow_if_needed_with, parse_sysfs_sectors, resize_spec,
    sysfs_live_devids_in,
};

/// `_IOW(0x94, 3, struct btrfs_ioctl_vol_args)` (4096-byte argument).
const BTRFS_IOC_RESIZE: libc::c_ulong = 0x5000_9403;
/// `_IOW(0x94, 14, struct btrfs_ioctl_vol_args)` (4096-byte argument).
const BTRFS_IOC_SUBVOL_CREATE: libc::c_ulong = 0x5000_940E;
/// `_IOW(0x94, 15, struct btrfs_ioctl_vol_args)` (4096-byte argument).
const BTRFS_IOC_SNAP_DESTROY: libc::c_ulong = 0x5000_940F;
/// `_IOW(0x94, 23, struct btrfs_ioctl_vol_args_v2)` (4096-byte argument).
const BTRFS_IOC_SNAP_CREATE_V2: libc::c_ulong = 0x5000_9417;
/// `_IOWR(0x94, 30, struct btrfs_ioctl_dev_info_args)` (4096-byte argument).
const BTRFS_IOC_DEV_INFO: libc::c_ulong = 0xD000_941E;
/// `_IOR(0x94, 31, struct btrfs_ioctl_fs_info_args)` (1024-byte argument).
const BTRFS_IOC_FS_INFO: libc::c_ulong = 0x8400_941F;

const BTRFS_FIRST_FREE_OBJECTID: u64 = 256;
const BTRFS_SUPER_MAGIC: libc::c_long = 0x9123_683E;
const BTRFS_UUID_SIZE: usize = 16;
const BTRFS_FSID_SIZE: usize = 16;
const BTRFS_DEVICE_PATH_NAME_MAX: usize = 1024;
const BTRFS_SUBVOL_NAME_MAX: usize = 4039;

#[repr(C)]
struct BtrfsIoctlVolArgs {
    fd: i64,
    name: [u8; 4088],
}

#[repr(C)]
struct BtrfsIoctlVolArgsV2 {
    fd: i64,
    transid: u64,
    flags: u64,
    unused: [u64; 4],
    name: [u8; BTRFS_SUBVOL_NAME_MAX + 1],
}

#[repr(C)]
struct BtrfsIoctlDevInfoArgs {
    devid: u64,
    uuid: [u8; BTRFS_UUID_SIZE],
    bytes_used: u64,
    total_bytes: u64,
    fsid: [u8; BTRFS_FSID_SIZE],
    unused: [u64; 377],
    path: [u8; BTRFS_DEVICE_PATH_NAME_MAX],
}

#[repr(C)]
struct BtrfsIoctlFsInfoArgs {
    max_id: u64,
    num_devices: u64,
    fsid: [u8; BTRFS_FSID_SIZE],
    nodesize: u32,
    sectorsize: u32,
    clone_alignment: u32,
    csum_type: u16,
    csum_size: u16,
    flags: u64,
    generation: u64,
    metadata_uuid: [u8; BTRFS_FSID_SIZE],
    reserved: [u8; 944],
}

const _: () = assert!(std::mem::size_of::<BtrfsIoctlVolArgs>() == 4096);
const _: () = assert!(std::mem::size_of::<BtrfsIoctlVolArgsV2>() == 4096);
const _: () = assert!(std::mem::offset_of!(BtrfsIoctlVolArgsV2, transid) == 8);
const _: () = assert!(std::mem::offset_of!(BtrfsIoctlVolArgsV2, flags) == 16);
const _: () = assert!(std::mem::offset_of!(BtrfsIoctlVolArgsV2, name) == 56);
const _: () = assert!(std::mem::size_of::<BtrfsIoctlDevInfoArgs>() == 4096);
const _: () = assert!(std::mem::offset_of!(BtrfsIoctlDevInfoArgs, total_bytes) == 32);
const _: () = assert!(std::mem::offset_of!(BtrfsIoctlDevInfoArgs, path) == 3072);
const _: () = assert!(std::mem::size_of::<BtrfsIoctlFsInfoArgs>() == 1024);
const _: () = assert!(std::mem::offset_of!(BtrfsIoctlFsInfoArgs, fsid) == 16);
const _: () = assert!(std::mem::offset_of!(BtrfsIoctlFsInfoArgs, sectorsize) == 36);

/// Grow the btrfs filesystem mounted at `mount_point` up to `requested_bytes`
/// (capped at `dev_path`'s block-device size) if `requested_bytes` is `Some`
/// and exceeds Btrfs's recorded device size. Returns
/// `Ok(Some((before_bytes, after_bytes)))` when a resize ran.
pub fn grow_if_needed(
    dev_path: &str,
    mount_point: &str,
    requested_bytes: Option<u64>,
) -> io::Result<Option<(u64, u64)>> {
    if requested_bytes.is_none() {
        return Ok(None);
    }
    let fd = open_dir(mount_point)?;
    grow_if_needed_with(
        dev_path,
        requested_bytes,
        || block_device_bytes(dev_path),
        || btrfs_fs_info(fd.as_raw_fd()),
        |fsid| sysfs_live_devids_in(Path::new("/sys/fs/btrfs"), fsid),
        |devid| btrfs_dev_info(fd.as_raw_fd(), devid),
        |devid, plan| btrfs_resize(fd.as_raw_fd(), devid, plan),
    )
}

fn open_dir(mount_point: &str) -> io::Result<OwnedFd> {
    let path = CString::new(mount_point)?;
    loop {
        let fd = unsafe {
            libc::open(
                path.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
            )
        };
        if fd >= 0 {
            return Ok(unsafe { OwnedFd::from_raw_fd(fd) });
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
}

fn block_device_bytes(dev_path: &str) -> io::Result<u64> {
    let name = Path::new(dev_path)
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid device {dev_path}"),
            )
        })?;
    let sysfs = format!("/sys/block/{name}/size");
    let text = std::fs::read_to_string(&sysfs)
        .map_err(|e| io::Error::new(e.kind(), format!("read {sysfs}: {e}")))?;
    parse_sysfs_sectors(&text)
}

fn btrfs_fs_info(fd: libc::c_int) -> io::Result<FsInfo> {
    let mut args: BtrfsIoctlFsInfoArgs = unsafe { std::mem::zeroed() };
    loop {
        let rc = unsafe { libc::ioctl(fd, BTRFS_IOC_FS_INFO as _, &mut args) };
        if rc >= 0 {
            break;
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
    Ok(FsInfo {
        max_id: args.max_id,
        num_devices: args.num_devices,
        fsid: args.fsid,
        sectorsize: u64::from(args.sectorsize),
    })
}

fn btrfs_dev_info(fd: libc::c_int, devid: u64) -> io::Result<Option<DevInfo>> {
    let mut args: BtrfsIoctlDevInfoArgs = unsafe { std::mem::zeroed() };
    args.devid = devid;
    loop {
        let rc = unsafe { libc::ioctl(fd, BTRFS_IOC_DEV_INFO as _, &mut args) };
        if rc >= 0 {
            break;
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        if err.raw_os_error() == Some(libc::ENODEV) {
            return Ok(None);
        }
        return Err(err);
    }
    let path_len = args
        .path
        .iter()
        .position(|&b| b == 0)
        .unwrap_or(args.path.len());
    let path = (!args.path[..path_len].is_empty())
        .then(|| String::from_utf8_lossy(&args.path[..path_len]).into_owned());
    Ok(Some(DevInfo {
        devid: args.devid,
        total_bytes: args.total_bytes,
        path,
    }))
}

fn btrfs_resize(fd: libc::c_int, devid: u64, plan: ResizePlan) -> io::Result<()> {
    let Some(args) = resize_args(devid, plan) else {
        return Ok(());
    };
    let rc = loop {
        let rc = unsafe { libc::ioctl(fd, BTRFS_IOC_RESIZE as _, &args) };
        if rc >= 0 {
            break rc;
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(err);
        }
    };
    if rc > 0 {
        return Err(io::Error::other(format!(
            "btrfs resize returned error code {rc}"
        )));
    }
    Ok(())
}

fn resize_args(devid: u64, plan: ResizePlan) -> Option<BtrfsIoctlVolArgs> {
    let spec = resize_spec(devid, plan)?;
    let mut args = BtrfsIoctlVolArgs {
        fd: 0,
        name: [0u8; 4088],
    };
    let bytes = spec.as_bytes();
    args.name[..bytes.len()].copy_from_slice(bytes);
    Some(args)
}

fn copy_component_name(name: &str, dst: &mut [u8]) -> io::Result<()> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || name.contains('/')
        || name.contains('\0')
        || name.len() >= dst.len()
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid btrfs subvolume name {name:?}"),
        ));
    }
    dst[..name.len()].copy_from_slice(name.as_bytes());
    Ok(())
}

pub fn is_btrfs_subvol_dir(path: &Path) -> io::Result<bool> {
    let meta = std::fs::symlink_metadata(path)?;
    if !meta.is_dir() || meta.ino() != BTRFS_FIRST_FREE_OBJECTID {
        return Ok(false);
    }
    let path_str = path
        .to_str()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "non-utf8 path for statfs"))?;
    let cpath = CString::new(path_str)?;
    let mut st: libc::statfs = unsafe { std::mem::zeroed() };
    loop {
        if unsafe { libc::statfs(cpath.as_ptr(), &mut st) } == 0 {
            break;
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
    Ok((st.f_type as u64) == (BTRFS_SUPER_MAGIC as u64))
}

pub fn btrfs_subvol_create(parent_dir: &Path, name: &str) -> io::Result<()> {
    let parent_str = parent_dir
        .to_str()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "non-utf8 parent path"))?;
    let parent_fd = open_dir(parent_str)?;
    let mut args = BtrfsIoctlVolArgs {
        fd: 0,
        name: [0u8; 4088],
    };
    copy_component_name(name, &mut args.name)?;
    loop {
        let rc = unsafe {
            libc::ioctl(
                parent_fd.as_raw_fd(),
                BTRFS_IOC_SUBVOL_CREATE as _,
                &args as *const BtrfsIoctlVolArgs,
            )
        };
        if rc >= 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(io::Error::new(
                err.kind(),
                format!("btrfs subvolume create {parent_str}/{name}: {err}"),
            ));
        }
    }
}

pub fn btrfs_snap_create_v2(
    src_subvol: &Path,
    dst_parent: &Path,
    dst_name: &str,
) -> io::Result<()> {
    let src_str = src_subvol
        .to_str()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "non-utf8 src path"))?;
    let dst_str = dst_parent
        .to_str()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "non-utf8 dst path"))?;
    let src_fd = open_dir(src_str)?;
    let dst_fd = open_dir(dst_str)?;
    let mut args = BtrfsIoctlVolArgsV2 {
        fd: i64::from(src_fd.as_raw_fd()),
        transid: 0,
        flags: 0,
        unused: [0; 4],
        name: [0u8; BTRFS_SUBVOL_NAME_MAX + 1],
    };
    copy_component_name(dst_name, &mut args.name)?;
    loop {
        let rc = unsafe {
            libc::ioctl(
                dst_fd.as_raw_fd(),
                BTRFS_IOC_SNAP_CREATE_V2 as _,
                &args as *const BtrfsIoctlVolArgsV2,
            )
        };
        if rc >= 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(io::Error::new(
                err.kind(),
                format!("btrfs snapshot {src_str} -> {dst_str}/{dst_name}: {err}"),
            ));
        }
    }
}

pub fn btrfs_snap_destroy(parent_dir: &Path, name: &str) -> io::Result<()> {
    let parent_str = parent_dir
        .to_str()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "non-utf8 parent path"))?;
    let parent_fd = open_dir(parent_str)?;
    let mut args = BtrfsIoctlVolArgs {
        fd: 0,
        name: [0u8; 4088],
    };
    copy_component_name(name, &mut args.name)?;
    loop {
        let rc = unsafe {
            libc::ioctl(
                parent_fd.as_raw_fd(),
                BTRFS_IOC_SNAP_DESTROY as _,
                &args as *const BtrfsIoctlVolArgs,
            )
        };
        if rc >= 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(io::Error::new(
                err.kind(),
                format!("btrfs subvolume destroy {parent_str}/{name}: {err}"),
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resize_args_carry_nul_terminated_spec() {
        assert!(resize_args(1, ResizePlan::None).is_none());

        let args = resize_args(1, ResizePlan::Max).unwrap();
        assert_eq!(args.fd, 0);
        assert_eq!(&args.name[..4], b"max\0");
        assert!(args.name[3..].iter().all(|&b| b == 0));

        let dev2 = resize_args(2, ResizePlan::Max).unwrap();
        assert_eq!(&dev2.name[..6], b"2:max\0");
        assert!(dev2.name[5..].iter().all(|&b| b == 0));

        let exact = resize_args(1, ResizePlan::Bytes(100u64 << 30)).unwrap();
        assert_eq!(&exact.name[..13], b"107374182400\0");
        assert!(exact.name[12..].iter().all(|&b| b == 0));

        let exact_dev2 = resize_args(2, ResizePlan::Bytes(100u64 << 30)).unwrap();
        assert_eq!(&exact_dev2.name[..15], b"2:107374182400\0");
        assert!(exact_dev2.name[14..].iter().all(|&b| b == 0));
    }

    #[test]
    fn btrfs_ioctl_constants_and_layouts_match_linux_uapi() {
        use std::mem::{offset_of, size_of};
        use std::process::Command;

        struct DirGuard(std::path::PathBuf);
        impl Drop for DirGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        let dir = std::env::temp_dir().join(format!("kat-btrfs-uapi-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let _guard = DirGuard(dir.clone());
        let src = dir.join("check.c");
        let bin = dir.join("check");

        // Compile and run against the host Linux UAPI `<linux/btrfs.h>` header
        // so every hand-written ioctl number, struct size, and field offset is
        // verified directly against the kernel ABI on Linux CI.
        let program = r#"
#include <linux/btrfs.h>
#include <linux/btrfs_tree.h>
#include <linux/magic.h>
#include <stddef.h>
#include <stdio.h>
#include <sys/ioctl.h>

int main(void) {
    printf("%lu %lu %lu %lu %lu %lu\n",
        (unsigned long)BTRFS_IOC_RESIZE,
        (unsigned long)BTRFS_IOC_SUBVOL_CREATE,
        (unsigned long)BTRFS_IOC_SNAP_DESTROY,
        (unsigned long)BTRFS_IOC_SNAP_CREATE_V2,
        (unsigned long)BTRFS_IOC_DEV_INFO,
        (unsigned long)BTRFS_IOC_FS_INFO);
    printf("%llu %lu\n",
        (unsigned long long)BTRFS_FIRST_FREE_OBJECTID,
        (unsigned long)BTRFS_SUPER_MAGIC);
    printf("%zu %zu %zu\n",
        sizeof(struct btrfs_ioctl_vol_args),
        offsetof(struct btrfs_ioctl_vol_args, fd),
        offsetof(struct btrfs_ioctl_vol_args, name));
    printf("%zu %zu %zu %zu %zu\n",
        sizeof(struct btrfs_ioctl_vol_args_v2),
        offsetof(struct btrfs_ioctl_vol_args_v2, fd),
        offsetof(struct btrfs_ioctl_vol_args_v2, transid),
        offsetof(struct btrfs_ioctl_vol_args_v2, flags),
        offsetof(struct btrfs_ioctl_vol_args_v2, name));
    printf("%zu %zu %zu %zu %zu %zu\n",
        sizeof(struct btrfs_ioctl_dev_info_args),
        offsetof(struct btrfs_ioctl_dev_info_args, devid),
        offsetof(struct btrfs_ioctl_dev_info_args, uuid),
        offsetof(struct btrfs_ioctl_dev_info_args, bytes_used),
        offsetof(struct btrfs_ioctl_dev_info_args, total_bytes),
        offsetof(struct btrfs_ioctl_dev_info_args, path));
    printf("%zu %zu %zu %zu %zu\n",
        sizeof(struct btrfs_ioctl_fs_info_args),
        offsetof(struct btrfs_ioctl_fs_info_args, max_id),
        offsetof(struct btrfs_ioctl_fs_info_args, num_devices),
        offsetof(struct btrfs_ioctl_fs_info_args, fsid),
        offsetof(struct btrfs_ioctl_fs_info_args, sectorsize));
    return 0;
}
"#;
        std::fs::write(&src, program).unwrap();
        let compile = Command::new("cc")
            .args([
                "-Wall",
                "-Werror",
                src.to_str().unwrap(),
                "-o",
                bin.to_str().unwrap(),
            ])
            .output()
            .expect("invoke cc to verify <linux/btrfs.h> UAPI");
        assert!(
            compile.status.success(),
            "cc failed: {}",
            String::from_utf8_lossy(&compile.stderr)
        );
        let run = Command::new(&bin)
            .output()
            .expect("run compiled btrfs UAPI layout probe");
        assert!(
            run.status.success(),
            "probe failed: {}",
            String::from_utf8_lossy(&run.stderr)
        );

        let expected = format!(
            "{} {} {} {} {} {}\n{} {}\n{} {} {}\n{} {} {} {} {}\n{} {} {} {} {} {}\n{} {} {} {} {}\n",
            BTRFS_IOC_RESIZE,
            BTRFS_IOC_SUBVOL_CREATE,
            BTRFS_IOC_SNAP_DESTROY,
            BTRFS_IOC_SNAP_CREATE_V2,
            BTRFS_IOC_DEV_INFO,
            BTRFS_IOC_FS_INFO,
            BTRFS_FIRST_FREE_OBJECTID,
            BTRFS_SUPER_MAGIC,
            size_of::<BtrfsIoctlVolArgs>(),
            offset_of!(BtrfsIoctlVolArgs, fd),
            offset_of!(BtrfsIoctlVolArgs, name),
            size_of::<BtrfsIoctlVolArgsV2>(),
            offset_of!(BtrfsIoctlVolArgsV2, fd),
            offset_of!(BtrfsIoctlVolArgsV2, transid),
            offset_of!(BtrfsIoctlVolArgsV2, flags),
            offset_of!(BtrfsIoctlVolArgsV2, name),
            size_of::<BtrfsIoctlDevInfoArgs>(),
            offset_of!(BtrfsIoctlDevInfoArgs, devid),
            offset_of!(BtrfsIoctlDevInfoArgs, uuid),
            offset_of!(BtrfsIoctlDevInfoArgs, bytes_used),
            offset_of!(BtrfsIoctlDevInfoArgs, total_bytes),
            offset_of!(BtrfsIoctlDevInfoArgs, path),
            size_of::<BtrfsIoctlFsInfoArgs>(),
            offset_of!(BtrfsIoctlFsInfoArgs, max_id),
            offset_of!(BtrfsIoctlFsInfoArgs, num_devices),
            offset_of!(BtrfsIoctlFsInfoArgs, fsid),
            offset_of!(BtrfsIoctlFsInfoArgs, sectorsize),
        );
        assert_eq!(String::from_utf8(run.stdout).unwrap(), expected);
    }

    #[test]
    fn copy_component_name_rejects_traversal_and_empty() {
        let mut buf = [0u8; 16];
        assert!(copy_component_name("k3s", &mut buf).is_ok());
        assert_eq!(&buf[..4], b"k3s\0");
        for bad in ["", ".", "..", "a/b", "a\0b", "0123456789abcdef"] {
            let mut b = [0u8; 16];
            assert!(copy_component_name(bad, &mut b).is_err(), "{bad:?}");
        }
    }
}
