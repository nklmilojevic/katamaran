//! File and directory mutation/I/O operations for the NFSv3 server.

use std::os::fd::OwnedFd;
use std::time::Instant;

use super::proto::*;
use super::{Loc, Server};
use crate::fsops::{self, SetTime, Stat};
use crate::nodes::{HANDLE_LEN, Id, Kind};
use crate::rpc::Cred;
use crate::stats;
use crate::xdr::Writer;

impl Server {
    pub(super) fn setattr(&self, id: Id, s: Sattr, guard: Option<(i64, u32)>, cred: Cred) -> R<()> {
        if let Kind::Virtual(_) | Kind::VirtualFile(_) = self.kind(id)? {
            return Err(ACCES);
        }
        let r = self.real(id)?;
        if let Some(g) = guard
            && g != (r.st.ctime.0.clamp(0, u32::MAX as i64), r.st.ctime.1)
        {
            return Err(NOT_SYNC);
        }
        validate_sattr(&s)?;
        if let Some(size) = s.size {
            if r.st.is_dir() {
                return Err(ISDIR);
            }
            if !r.st.is_reg() {
                return Err(INVAL);
            }
            if size > i64::MAX as u64 {
                return Err(FBIG);
            }
            let fd = r
                .loc
                .open(libc::O_WRONLY | libc::O_NONBLOCK)
                .map_err(walk_err)?;
            if fsops::fstat(&fd).map_err(st_err)?.ident() != r.st.ident() {
                return Err(STALE);
            }
            fsops::ftruncate(&fd, size).map_err(st_err)?;
        }
        if s.uid.is_some() || s.gid.is_some() {
            let uid = s.uid.map(|u| stored(u, cred.uid));
            let gid = s.gid.map(|g| stored(g, cred.gid));
            r.loc.chown(uid, gid).map_err(st_err)?;
        }
        if let Some(mode) = s.mode {
            r.chmod(mode)?;
        }
        if s.atime.is_some() || s.mtime.is_some() {
            r.loc
                .utimes(
                    s.atime.unwrap_or(SetTime::Keep),
                    s.mtime.unwrap_or(SetTime::Keep),
                )
                .map_err(st_err)?;
        }
        Ok(())
    }

    pub(super) fn readlink(&self, id: Id) -> R<Vec<u8>> {
        if let Kind::Virtual(_) | Kind::VirtualFile(_) = self.kind(id)? {
            return Err(INVAL);
        }
        let r = self.real(id)?;
        match &r.loc {
            Loc::At(d, n) if r.st.is_symlink() => fsops::readlinkat(d, n).map_err(st_err),
            _ => Err(INVAL),
        }
    }

    /// The opened regular file behind `id`, checked to still be that file.
    fn open_file(&self, id: Id, flags: libc::c_int) -> R<(OwnedFd, Stat)> {
        match self.kind(id)? {
            Kind::Virtual(_) => return Err(ISDIR),
            Kind::VirtualFile(_) => return Err(ACCES),
            _ => {}
        }
        let r = self.real(id)?;
        if r.st.is_dir() {
            return Err(ISDIR);
        }
        if !r.st.is_reg() {
            return Err(INVAL);
        }
        let fd = r.loc.open(flags | libc::O_NONBLOCK).map_err(walk_err)?;
        let st = fsops::fstat(&fd).map_err(st_err)?;
        if st.ident() != r.st.ident() {
            return Err(STALE);
        }
        Ok((fd, st))
    }

    pub(super) fn read(&self, id: Id, off: u64, count: u32, cred: Cred, w: &mut Writer) -> R<()> {
        if let Kind::VirtualFile(f) = self.kind(id)? {
            w.u32(OK);
            post_op(w, Some(self.vfile_attr(f)));
            w.u32(0).bool(true).opaque(&[]);
            return Ok(());
        }
        let (fd, st) = self.open_file(id, libc::O_RDONLY)?;
        if off > i64::MAX as u64 {
            w.u32(OK);
            post_op(w, Some(fattr(&st, id, cred)));
            w.u32(0).bool(true).opaque(&[]);
            return Ok(());
        }
        let max_count = ((i64::MAX as u64 - off).min(count as u64)) as usize;
        // Read straight into the reply: status, post-read attributes, count,
        // eof, then the data as an opaque.
        let mark = w.len();
        w.u32(OK);
        let attr_pos = w.len();
        w.buf.resize(attr_pos + POST_OP_ATTR_LEN, 0);
        let head = w.len();
        w.u32(0).u32(0).u32(0);
        let start = w.len();
        let t = Instant::now();
        let n = fsops::pread_append(&fd, &mut w.buf, max_count, off);
        stats::io(stats::READ, t);
        let n = match n {
            Ok(n) => n,
            Err(e) => {
                w.buf.truncate(mark);
                return Err(st_err(e));
            }
        };
        let post_st = match fsops::fstat(&fd) {
            Ok(s) => s,
            Err(e) => {
                w.buf.truncate(mark);
                return Err(st_err(e));
            }
        };
        let mut attr_w = Writer::with_capacity(POST_OP_ATTR_LEN);
        post_op(&mut attr_w, Some(fattr(&post_st, id, cred)));
        debug_assert_eq!(attr_w.len(), POST_OP_ATTR_LEN);
        w.buf[attr_pos..attr_pos + POST_OP_ATTR_LEN].copy_from_slice(&attr_w.buf);
        w.buf.resize(start + n.div_ceil(4) * 4, 0);
        let eof = n < count as usize || off.saturating_add(n as u64) >= post_st.size;
        w.buf[head..head + 4].copy_from_slice(&(n as u32).to_be_bytes());
        w.buf[head + 4..head + 8].copy_from_slice(&(eof as u32).to_be_bytes());
        w.buf[head + 8..head + 12].copy_from_slice(&(n as u32).to_be_bytes());
        Ok(())
    }

    pub(super) fn write(&self, id: Id, off: u64, data: &[u8], cred: Cred) -> R<Fattr> {
        let (fd, _) = self.open_file(id, libc::O_WRONLY)?;
        if off > i64::MAX as u64
            || off
                .checked_add(data.len() as u64)
                .is_none_or(|end| end > i64::MAX as u64)
        {
            return Err(FBIG);
        }
        let t = Instant::now();
        let r = fsops::pwrite_all(&fd, data, off);
        stats::io(stats::WRITE, t);
        r.map_err(st_err)?;
        Ok(fattr(&fsops::fstat(&fd).map_err(st_err)?, id, cred))
    }

    /// Record a new entry and give it the directory's owner unless the
    /// client named one.
    fn adopt(
        &self,
        dir: Id,
        d: &OwnedFd,
        name: &[u8],
        parent: &Stat,
        s: &Sattr,
        cred: Cred,
    ) -> R<(Id, [u8; HANDLE_LEN], Fattr)> {
        let uid = s.uid.map_or(parent.uid, |u| stored(u, cred.uid));
        let gid = s.gid.map_or(parent.gid, |g| stored(g, cred.gid));
        fsops::chownat(d, name, Some(uid), Some(gid)).map_err(st_err)?;
        if s.atime.is_some() || s.mtime.is_some() {
            let keep = SetTime::Keep;
            fsops::utimensat(d, name, s.atime.unwrap_or(keep), s.mtime.unwrap_or(keep))
                .map_err(st_err)?;
        }
        let st = fsops::statat(d, name).map_err(st_err)?;
        let (id, fh) = self
            .lock_nodes()
            .child(dir, name, st.file_type(), st.ident(), st.nlink)
            .ok_or(STALE)?;
        Ok((id, fh, fattr(&st, id, cred)))
    }

    fn new_name<'a>(&self, name: &'a [u8]) -> R<&'a [u8]> {
        if name.len() > 255 {
            return Err(NAMETOOLONG);
        }
        if !fsops::name_ok(name) || name == b"." || name == b".." {
            return Err(INVAL);
        }
        Ok(name)
    }

    pub(super) fn create(
        &self,
        dir: Id,
        name: &[u8],
        how: Create,
        cred: Cred,
    ) -> R<(Id, [u8; HANDLE_LEN], Fattr)> {
        let name = self.new_name(name)?;
        if self.is_vfile(dir, name) {
            // UNCHECKED would open the file for writing.
            return Err(if let Create::Unchecked(_) = how {
                ACCES
            } else {
                EXIST
            });
        }
        let (parent, d) = self.real_dir(dir)?;
        let excl = libc::O_CREAT | libc::O_EXCL | libc::O_WRONLY | libc::O_NONBLOCK;
        match how {
            Create::Exclusive(verf) => {
                let (a, m) = (
                    u32::from_be_bytes([verf[0], verf[1], verf[2], verf[3]]),
                    u32::from_be_bytes([verf[4], verf[5], verf[6], verf[7]]),
                );
                match fsops::openat(&d, name, excl, 0o600) {
                    Ok(fd) => {
                        let setup = (|| {
                            fsops::fchown(&fd, Some(parent.st.uid), Some(parent.st.gid))
                                .map_err(st_err)?;
                            let (at, mt) = (SetTime::At(a as i64, 0), SetTime::At(m as i64, 0));
                            fsops::futimens(&fd, at, mt).map_err(st_err)?;
                            let st = fsops::fstat(&fd).map_err(st_err)?;
                            let (id, fh) = self
                                .lock_nodes()
                                .child(dir, name, st.file_type(), st.ident(), st.nlink)
                                .ok_or(STALE)?;
                            Ok((id, fh, fattr(&st, id, cred)))
                        })();
                        if setup.is_err() {
                            let _ = fsops::unlinkat(&d, name, false);
                        }
                        setup
                    }
                    Err(e) if e.raw_os_error() == Some(libc::EEXIST) => {
                        // A retransmission of a create that already worked.
                        let st = fsops::statat(&d, name).map_err(st_err)?;
                        if st.is_reg() && st.atime.0 == a as i64 && st.mtime.0 == m as i64 {
                            let (id, fh) = self
                                .lock_nodes()
                                .child(dir, name, st.file_type(), st.ident(), st.nlink)
                                .ok_or(STALE)?;
                            Ok((id, fh, fattr(&st, id, cred)))
                        } else {
                            Err(EXIST)
                        }
                    }
                    Err(e) => Err(st_err(e)),
                }
            }
            Create::Unchecked(s) | Create::Guarded(s) => {
                validate_sattr(&s)?;
                if let Some(size) = s.size
                    && size > i64::MAX as u64
                {
                    return Err(FBIG);
                }
                let guarded = matches!(how, Create::Guarded(_));
                let mode = s.mode.unwrap_or(0o644);
                let (fd, created_new) = match fsops::openat(&d, name, excl, 0o600) {
                    Ok(fd) => (fd, true),
                    Err(e) if e.raw_os_error() == Some(libc::EEXIST) && !guarded => {
                        let pre = fsops::statat(&d, name).map_err(st_err)?;
                        if pre.is_dir() {
                            return Err(ISDIR);
                        }
                        if !pre.is_reg() {
                            return Err(EXIST);
                        }
                        let fd = fsops::openat(&d, name, libc::O_WRONLY | libc::O_NONBLOCK, 0)
                            .map_err(|e| {
                                if e.raw_os_error() == Some(libc::ELOOP) {
                                    EXIST
                                } else {
                                    st_err(e)
                                }
                            })?;
                        let post = fsops::fstat(&fd).map_err(st_err)?;
                        if !post.is_reg() || post.ident() != pre.ident() {
                            return Err(EXIST);
                        }
                        (fd, false)
                    }
                    Err(e) => return Err(st_err(e)),
                };
                let setup = (|| {
                    if created_new {
                        let uid = s.uid.map_or(parent.st.uid, |u| stored(u, cred.uid));
                        let gid = s.gid.map_or(parent.st.gid, |g| stored(g, cred.gid));
                        // Own before chmod so setuid/setgid bits are not stripped on Linux.
                        fsops::fchown(&fd, Some(uid), Some(gid)).map_err(st_err)?;
                        fsops::fchmod(&fd, mode).map_err(st_err)?;
                    }
                    if let Some(size) = s.size {
                        fsops::ftruncate(&fd, size).map_err(st_err)?;
                    }
                    if created_new && (s.atime.is_some() || s.mtime.is_some()) {
                        let keep = SetTime::Keep;
                        fsops::futimens(&fd, s.atime.unwrap_or(keep), s.mtime.unwrap_or(keep))
                            .map_err(st_err)?;
                    }
                    let st = fsops::fstat(&fd).map_err(st_err)?;
                    let (id, fh) = self
                        .lock_nodes()
                        .child(dir, name, st.file_type(), st.ident(), st.nlink)
                        .ok_or(STALE)?;
                    Ok((id, fh, fattr(&st, id, cred)))
                })();
                if created_new && setup.is_err() {
                    let _ = fsops::unlinkat(&d, name, false);
                }
                setup
            }
        }
    }

    pub(super) fn mkdir(
        &self,
        dir: Id,
        name: &[u8],
        s: Sattr,
        cred: Cred,
    ) -> R<(Id, [u8; HANDLE_LEN], Fattr)> {
        let name = self.new_name(name)?;
        if self.is_vfile(dir, name) {
            return Err(EXIST);
        }
        let (parent, d) = self.real_dir(dir)?;
        validate_sattr(&s)?;
        let mode = s.mode.unwrap_or(0o755);
        fsops::mkdirat(&d, name, 0o700).map_err(st_err)?;
        let setup = (|| {
            let fd =
                fsops::openat(&d, name, libc::O_RDONLY | libc::O_DIRECTORY, 0).map_err(st_err)?;
            let uid = s.uid.map_or(parent.st.uid, |u| stored(u, cred.uid));
            let gid = s.gid.map_or(parent.st.gid, |g| stored(g, cred.gid));
            // Own before chmod so setgid bits are not stripped on Linux; exactly the
            // mode asked for, whatever the process umask.
            fsops::fchown(&fd, Some(uid), Some(gid)).map_err(st_err)?;
            fsops::fchmod(&fd, mode).map_err(st_err)?;
            if s.atime.is_some() || s.mtime.is_some() {
                let keep = SetTime::Keep;
                fsops::futimens(&fd, s.atime.unwrap_or(keep), s.mtime.unwrap_or(keep))
                    .map_err(st_err)?;
            }
            let st = fsops::fstat(&fd).map_err(st_err)?;
            let (id, fh) = self
                .lock_nodes()
                .child(dir, name, st.file_type(), st.ident(), st.nlink)
                .ok_or(STALE)?;
            Ok((id, fh, fattr(&st, id, cred)))
        })();
        if setup.is_err() {
            let _ = fsops::unlinkat(&d, name, true);
        }
        setup
    }

    pub(super) fn symlink(
        &self,
        dir: Id,
        name: &[u8],
        target: &[u8],
        s: Sattr,
        cred: Cred,
    ) -> R<(Id, [u8; HANDLE_LEN], Fattr)> {
        let name = self.new_name(name)?;
        if self.is_vfile(dir, name) {
            return Err(EXIST);
        }
        let (parent, d) = self.real_dir(dir)?;
        validate_sattr(&s)?;
        if target.is_empty() || target.contains(&0) {
            return Err(INVAL);
        }
        fsops::symlinkat(target, &d, name).map_err(st_err)?;
        let setup = self.adopt(dir, &d, name, &parent.st, &s, cred);
        if setup.is_err() {
            let _ = fsops::unlinkat(&d, name, false);
        }
        setup
    }

    pub(super) fn remove(&self, dir: Id, name: &[u8], is_dir: bool) -> R<()> {
        let name = self.new_name(name)?;
        let (_, d) = self.real_dir(dir)?;
        let st = fsops::statat(&d, name).map_err(st_err)?;
        if st.is_dir() != is_dir {
            return Err(if is_dir { NOTDIR } else { ISDIR });
        }
        fsops::unlinkat(&d, name, is_dir).map_err(st_err)?;
        self.lock_nodes().forget_child(dir, name);
        Ok(())
    }

    pub(super) fn rename(&self, from: Id, fname: &[u8], to: Id, tname: &[u8]) -> R<()> {
        let fname = self.new_name(fname)?;
        let tname = self.new_name(tname)?;
        let (_, fd) = self.real_dir(from)?;
        let (_, td) = self.real_dir(to)?;
        let src = fsops::statat(&fd, fname).map_err(st_err)?;
        let dst = fsops::statat(&td, tname).ok();
        fsops::renameat(&fd, fname, &td, tname).map_err(st_err)?;
        // POSIX rename between two hard links to the same file is a no-op.
        if dst.is_some_and(|d| d.ident() == src.ident()) {
            return Ok(());
        }
        let mut nodes = self.lock_nodes();
        if dst.is_some() {
            nodes.forget_child(to, tname);
        }
        nodes.moved_child(from, fname, to, tname, src.file_type(), src.ident());
        Ok(())
    }

    pub(super) fn link(&self, file: Id, dir: Id, name: &[u8]) -> R<()> {
        let name = self.new_name(name)?;
        if self.is_vfile(dir, name) {
            return Err(EXIST);
        }
        if let Kind::Virtual(_) | Kind::VirtualFile(_) = self.kind(file)? {
            return Err(ACCES);
        }
        let r = self.real(file)?;
        let Loc::At(fdir, fname) = &r.loc else {
            return Err(ACCES);
        };
        if r.st.is_dir() {
            return Err(ISDIR);
        }
        let (_, d) = self.real_dir(dir)?;
        fsops::linkat(fdir, fname, &d, name).map_err(st_err)
    }

    pub(super) fn fsstat(&self, id: Id) -> R<(u64, u64, u64, u64, u64)> {
        match self.kind(id)? {
            Kind::Virtual(_) | Kind::VirtualFile(_) => {
                let fd = fsops::open_root_dir(&self.layout.volumes)
                    .or_else(|_| fsops::open_root_dir(std::path::Path::new("/")))
                    .map_err(st_err)?;
                fsops::fsstat(&fd).map_err(st_err)
            }
            _ => match self.real(id)?.loc {
                Loc::Anchor(fd) => fsops::fsstat(&fd).map_err(st_err),
                Loc::At(fd, _) => fsops::fsstat(&fd).map_err(st_err),
            },
        }
    }
}
