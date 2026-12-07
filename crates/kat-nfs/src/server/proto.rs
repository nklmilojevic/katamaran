use std::io;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::fsops::{SetTime, Stat};
use crate::nodes::Id;
use crate::rpc::Cred;
use crate::xdr::{Garbage, Reader, Writer};

pub const PROG_NFS: u32 = 100_003;
pub const PROG_MOUNT: u32 = 100_005;
/// Largest READ or WRITE: matches `rsize`/`wsize` on the Mac side.
pub const MAX_IO: u32 = 1 << 20;
pub(super) const FSID: u64 = u32::from_be_bytes(*b"KATN") as u64;

pub(crate) mod mount_proc {
    pub const NULL: u32 = 0;
    pub const MNT: u32 = 1;
    pub const DUMP: u32 = 2;
    pub const UMNT: u32 = 3;
    pub const UMNTALL: u32 = 4;
    pub const EXPORT: u32 = 5;
}

pub(crate) mod nfs_proc {
    pub const NULL: u32 = 0;
    pub const GETATTR: u32 = 1;
    pub const SETATTR: u32 = 2;
    pub const LOOKUP: u32 = 3;
    pub const ACCESS: u32 = 4;
    pub const READLINK: u32 = 5;
    pub const READ: u32 = 6;
    pub const WRITE: u32 = 7;
    pub const CREATE: u32 = 8;
    pub const MKDIR: u32 = 9;
    pub const SYMLINK: u32 = 10;
    pub const MKNOD: u32 = 11;
    pub const REMOVE: u32 = 12;
    pub const RMDIR: u32 = 13;
    pub const RENAME: u32 = 14;
    pub const LINK: u32 = 15;
    pub const READDIR: u32 = 16;
    pub const READDIRPLUS: u32 = 17;
    pub const FSSTAT: u32 = 18;
    pub const FSINFO: u32 = 19;
    pub const PATHCONF: u32 = 20;
    pub const COMMIT: u32 = 21;
}

pub(super) const FSF3_LINK: u32 = 0x01;
pub(super) const FSF3_SYMLINK: u32 = 0x02;
pub(super) const FSF3_HOMOGENEOUS: u32 = 0x08;
pub(super) const FSF3_CANSETTIME: u32 = 0x10;
pub(super) const FILE_SYNC: u32 = 2;
pub(super) const POST_OP_ATTR_LEN: usize = 88;

pub mod nfsstat {
    pub const OK: u32 = 0;
    pub const PERM: u32 = 1;
    pub const NOENT: u32 = 2;
    pub const IO: u32 = 5;
    pub const NXIO: u32 = 6;
    pub const ACCES: u32 = 13;
    pub const EXIST: u32 = 17;
    pub const XDEV: u32 = 18;
    pub const NODEV: u32 = 19;
    pub const NOTDIR: u32 = 20;
    pub const ISDIR: u32 = 21;
    pub const INVAL: u32 = 22;
    pub const FBIG: u32 = 27;
    pub const NOSPC: u32 = 28;
    pub const ROFS: u32 = 30;
    pub const MLINK: u32 = 31;
    pub const NAMETOOLONG: u32 = 63;
    pub const NOTEMPTY: u32 = 66;
    pub const DQUOT: u32 = 69;
    pub const STALE: u32 = 70;
    pub const BADHANDLE: u32 = 10001;
    pub const NOT_SYNC: u32 = 10002;
    pub const BAD_COOKIE: u32 = 10003;
    pub const NOTSUPP: u32 = 10004;
    pub const TOOSMALL: u32 = 10005;
    pub const SERVERFAULT: u32 = 10006;
}
pub(super) use nfsstat::*;

pub mod access {
    pub const READ: u32 = 0x01;
    pub const LOOKUP: u32 = 0x02;
    pub const MODIFY: u32 = 0x04;
    pub const EXTEND: u32 = 0x08;
    pub const DELETE: u32 = 0x10;
    pub const EXECUTE: u32 = 0x20;
}

pub(super) type R<T> = Result<T, u32>;

pub fn errno_status(e: &io::Error) -> u32 {
    let Some(n) = e.raw_os_error() else {
        return IO;
    };
    match n {
        libc::EPERM => PERM,
        libc::ENOENT => NOENT,
        libc::ENXIO => NXIO,
        libc::EACCES => ACCES,
        libc::EEXIST => EXIST,
        libc::EXDEV => XDEV,
        libc::ENODEV => NODEV,
        libc::ENOTDIR => NOTDIR,
        libc::EISDIR => ISDIR,
        libc::EINVAL => INVAL,
        libc::EFBIG => FBIG,
        libc::ENOSPC => NOSPC,
        libc::EROFS => ROFS,
        libc::EMLINK => MLINK,
        libc::ENAMETOOLONG => NAMETOOLONG,
        libc::ENOTEMPTY => NOTEMPTY,
        libc::EDQUOT => DQUOT,
        libc::ESTALE => STALE,
        libc::ELOOP => STALE,
        libc::ENOTSUP => NOTSUPP,
        _ => IO,
    }
}

pub(super) fn st_err(e: io::Error) -> u32 {
    errno_status(&e)
}

pub(super) fn walk_err(e: io::Error) -> u32 {
    match e.raw_os_error() {
        Some(libc::ENOENT | libc::ENOTDIR | libc::ELOOP) => STALE,
        _ => errno_status(&e),
    }
}

pub(super) fn now() -> (i64, u32) {
    let d = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    (d.as_secs() as i64, d.subsec_nanos())
}

/// fattr3.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fattr {
    pub ftype: u32,
    pub mode: u32,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub used: u64,
    pub rdev: (u32, u32),
    pub fileid: u64,
    pub atime: (i64, u32),
    pub mtime: (i64, u32),
    pub ctime: (i64, u32),
}

fn ftype(st: &Stat) -> u32 {
    match st.file_type() as libc::mode_t {
        libc::S_IFREG => 1,
        libc::S_IFDIR => 2,
        libc::S_IFBLK => 3,
        libc::S_IFCHR => 4,
        libc::S_IFLNK => 5,
        libc::S_IFSOCK => 6,
        libc::S_IFIFO => 7,
        _ => 1,
    }
}

pub(super) fn shown(id: u32, caller: u32) -> u32 {
    if id == 0 { caller } else { id }
}

pub(super) fn stored(id: u32, caller: u32) -> u32 {
    if id == caller { 0 } else { id }
}

pub(super) fn fattr(st: &Stat, id: Id, cred: Cred) -> Fattr {
    Fattr {
        ftype: ftype(st),
        mode: st.mode & 0o7777,
        nlink: st.nlink,
        uid: shown(st.uid, cred.uid),
        gid: shown(st.gid, cred.gid),
        size: st.size,
        used: st.blocks * 512,
        rdev: st.rdev_parts(),
        fileid: id,
        atime: st.atime,
        mtime: st.mtime,
        ctime: st.ctime,
    }
}

fn put_time(w: &mut Writer, t: (i64, u32)) {
    w.u32(t.0.clamp(0, u32::MAX as i64) as u32).u32(t.1);
}

pub(super) fn put_fattr(w: &mut Writer, a: &Fattr) {
    w.u32(a.ftype)
        .u32(a.mode)
        .u32(a.nlink)
        .u32(a.uid)
        .u32(a.gid);
    w.u64(a.size).u64(a.used).u32(a.rdev.0).u32(a.rdev.1);
    w.u64(FSID).u64(a.fileid);
    put_time(w, a.atime);
    put_time(w, a.mtime);
    put_time(w, a.ctime);
}

pub(super) fn post_op(w: &mut Writer, a: Option<Fattr>) {
    match a {
        Some(a) => {
            w.bool(true);
            put_fattr(w, &a);
        }
        None => {
            w.bool(false);
        }
    }
}

pub(super) fn wcc(w: &mut Writer, after: Option<Fattr>) {
    w.bool(false);
    post_op(w, after);
}

/// sattr3.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Sattr {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub size: Option<u64>,
    pub atime: Option<SetTime>,
    pub mtime: Option<SetTime>,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Create {
    Unchecked(Sattr),
    Guarded(Sattr),
    Exclusive([u8; 8]),
}

pub(super) fn validate_sattr(s: &Sattr) -> R<()> {
    for t in [s.atime, s.mtime] {
        if let Some(SetTime::At(_, ns)) = t
            && ns >= 1_000_000_000
        {
            return Err(INVAL);
        }
    }
    Ok(())
}

pub(super) fn get_time(a: &mut Reader) -> Result<Option<SetTime>, Garbage> {
    Ok(match a.u32()? {
        0 => None,
        1 => Some(SetTime::Now),
        2 => Some(SetTime::At(a.u32()? as i64, a.u32()?)),
        _ => return Err(Garbage),
    })
}

pub(super) fn get_sattr(a: &mut Reader) -> Result<Sattr, Garbage> {
    let mut s = Sattr::default();
    if a.bool()? {
        s.mode = Some(a.u32()? & 0o7777);
    }
    if a.bool()? {
        s.uid = Some(a.u32()?);
    }
    if a.bool()? {
        s.gid = Some(a.u32()?);
    }
    if a.bool()? {
        s.size = Some(a.u64()?);
    }
    s.atime = get_time(a)?;
    s.mtime = get_time(a)?;
    Ok(s)
}

pub(super) fn get_fh<'a>(a: &mut Reader<'a>) -> Result<&'a [u8], Garbage> {
    a.opaque(64)
}

pub(super) fn get_name<'a>(a: &mut Reader<'a>) -> Result<&'a [u8], Garbage> {
    a.opaque(1024)
}

pub(super) fn get_fixed8(a: &mut Reader) -> Result<[u8; 8], Garbage> {
    let b = a.fixed(8)?;
    Ok([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
}
