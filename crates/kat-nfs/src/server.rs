//! NFSv3 (RFC 1813) and MOUNT v3 over the node table.
//!
//! The server runs as root in the guest and does not check permissions: the
//! socket it answers on is reachable only by the Mac's kernel NFS client,
//! which acts for the Mac user. Ownership is translated so the Mac user owns
//! what root owns in the guest: uid/gid 0 are shown as the caller, and a
//! chown to the caller is stored as 0. New files take their directory's
//! owner, so a file created in a database volume belongs to the database's
//! user.
//!
//! Writes go to the guest page cache and are answered `FILE_SYNC`, like a
//! Linux knfsd export with `async`: the data is as durable as any container
//! write, and the client never has to send COMMIT.

mod ops;
mod proto;
mod readdir;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::io;
use std::os::fd::OwnedFd;
use std::sync::{Arc, Mutex, MutexGuard};

use proto::*;
pub use proto::{Fattr, MAX_IO, PROG_MOUNT, PROG_NFS, Sattr, access, errno_status, nfsstat};
use readdir::Listing;

use crate::fsops::{self, SetTime, Stat};
use crate::layout::Layout;
use crate::nodes::{
    AnchorKey, AnchorTarget, HANDLE_LEN, HandleError, Id, Kind, Nodes, VDir, VFile,
};
use crate::rpc::{self, Cred};
use crate::xdr::{Garbage, Reader, Writer};

/// Where a real node is, ready for `*at` calls.
enum Loc {
    /// A pinned anchor directory.
    Anchor(Arc<OwnedFd>),
    /// A name in a directory.
    At(OwnedFd, Vec<u8>),
}

impl Loc {
    fn stat(&self) -> io::Result<Stat> {
        match self {
            Loc::Anchor(fd) => fsops::fstat(fd),
            Loc::At(d, n) => fsops::statat(d, n),
        }
    }

    /// The node itself as a directory to work in.
    fn dir(&self) -> io::Result<OwnedFd> {
        match self {
            Loc::Anchor(fd) => fd.as_ref().try_clone(),
            Loc::At(d, n) => fsops::walk(d, n),
        }
    }

    fn open(&self, flags: libc::c_int) -> io::Result<OwnedFd> {
        match self {
            Loc::Anchor(fd) => fsops::reopen_dir(fd, flags),
            Loc::At(d, n) => fsops::openat(d, n, flags, 0),
        }
    }

    fn chown(&self, uid: Option<u32>, gid: Option<u32>) -> io::Result<()> {
        match self {
            Loc::Anchor(fd) => fsops::fchown(&fsops::reopen_dir(fd, libc::O_RDONLY)?, uid, gid),
            Loc::At(d, n) => fsops::chownat(d, n, uid, gid),
        }
    }

    fn utimes(&self, atime: SetTime, mtime: SetTime) -> io::Result<()> {
        match self {
            Loc::Anchor(fd) => {
                fsops::futimens(&fsops::reopen_dir(fd, libc::O_RDONLY)?, atime, mtime)
            }
            Loc::At(d, n) => fsops::utimensat(d, n, atime, mtime),
        }
    }
}

struct Real {
    loc: Loc,
    st: Stat,
}

impl Real {
    fn chmod(&self, mode: u32) -> R<()> {
        if self.st.is_symlink() {
            return Ok(());
        }
        if self.st.is_reg() || self.st.is_dir() {
            match self.loc.open(libc::O_RDONLY | libc::O_NONBLOCK) {
                Ok(fd) => {
                    if fsops::fstat(&fd).map_err(st_err)?.ident() != self.st.ident() {
                        return Err(STALE);
                    }
                    return fsops::fchmod(&fd, mode).map_err(st_err);
                }
                // Non-root chmodding a 0000 file/dir can fail O_RDONLY with EACCES;
                // fall through to the no-follow fallback below.
                Err(e) if e.raw_os_error() == Some(libc::EACCES) => {}
                Err(e) => return Err(walk_err(e)),
            }
        }
        match &self.loc {
            Loc::Anchor(fd) => {
                let fd = fsops::reopen_dir(fd, libc::O_RDONLY).map_err(st_err)?;
                if fsops::fstat(&fd).map_err(st_err)?.ident() != self.st.ident() {
                    return Err(STALE);
                }
                fsops::fchmod(&fd, mode).map_err(st_err)
            }
            Loc::At(d, n) => fsops::chmodat_nofollow(d, n, mode, self.st.ident()).map_err(walk_err),
        }
    }
}

pub struct Server {
    layout: Layout,
    nodes: Mutex<Nodes>,
    listings: Mutex<HashMap<(Id, u64), Listing>>,
    /// Container names last listed, and when that list last changed: the
    /// `containers` directory's mtime.
    containers_seen: Mutex<(Vec<String>, (i64, u32))>,
    started: (i64, u32),
    /// Write verifier; changes when the server restarts.
    verf: u64,
    next_listing: Mutex<u64>,
}

impl Server {
    pub fn new(layout: Layout) -> Server {
        let t = now();
        let instance = (t.0 as u64) << 20 ^ t.1 as u64 ^ (std::process::id() as u64) << 44;
        Server {
            layout,
            nodes: Mutex::new(Nodes::new(instance)),
            listings: Mutex::new(HashMap::new()),
            containers_seen: Mutex::new((Vec::new(), t)),
            started: t,
            verf: instance,
            next_listing: Mutex::new(1),
        }
    }

    fn lock_nodes(&self) -> MutexGuard<'_, Nodes> {
        self.nodes.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Answer one RPC record. `None` for records that get no reply. The
    /// reply starts with 4 bytes reserved for the record mark.
    pub fn handle(&self, record: &[u8]) -> Option<Vec<u8>> {
        self.handle_in(record, Vec::new())
    }

    /// [`Server::handle`], building the reply in `buf` to reuse its space.
    pub fn handle_in(&self, record: &[u8], buf: Vec<u8>) -> Option<Vec<u8>> {
        let call = match rpc::parse_call(record) {
            Ok(c) => c,
            Err(r) => return rpc::denied(&r).map(|w| w.buf),
        };
        let (xid, cred, mut args) = (call.xid, call.cred, call.args);
        let w = match (call.prog, call.vers) {
            (PROG_NFS, 3) | (PROG_MOUNT, 3) => {
                let mut w = rpc::accepted_in(buf, xid, rpc::SUCCESS);
                let done = if call.prog == PROG_NFS {
                    self.nfs(call.proc_, cred, &mut args, &mut w)
                } else {
                    self.mount(call.proc_, cred, &mut args, &mut w)
                };
                match done {
                    Ok(true) => w,
                    Ok(false) => rpc::accepted(xid, rpc::PROC_UNAVAIL),
                    Err(Garbage) => rpc::accepted(xid, rpc::GARBAGE_ARGS),
                }
            }
            (PROG_NFS, _) | (PROG_MOUNT, _) => rpc::prog_mismatch(xid, 3, 3),
            _ => rpc::accepted(xid, rpc::PROG_UNAVAIL),
        };
        Some(w.buf)
    }

    fn mount(&self, p: u32, cred: Cred, a: &mut Reader, w: &mut Writer) -> Result<bool, Garbage> {
        match p {
            0 => {}
            1 => {
                let path = a.opaque(1024)?;
                match self.mount_path(path, cred) {
                    Ok((_, fh)) => {
                        w.u32(0).opaque(&fh);
                        w.u32(1).u32(rpc::AUTH_SYS);
                    }
                    Err(s) => {
                        w.u32(s);
                    }
                }
            }
            // DUMP: nobody is listed.
            2 => {
                w.bool(false);
            }
            // UMNT, UMNTALL: nothing to forget.
            3 => {
                a.opaque(1024)?;
            }
            4 => {}
            // EXPORT: one export, "/", open to everyone who reaches it.
            5 => {
                w.bool(true).opaque(b"/").bool(false).bool(false);
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    fn mount_path(&self, path: &[u8], cred: Cred) -> R<(Id, [u8; HANDLE_LEN])> {
        let mut id = VDir::Root.id();
        let mut fh = self.lock_nodes().handle(id);
        for name in path.split(|&b| b == b'/').filter(|n| !n.is_empty()) {
            let (next, next_fh, attr) = self.lookup(id, name, cred)?;
            if attr.ftype != 2 {
                return Err(NOTDIR);
            }
            id = next;
            fh = next_fh;
        }
        Ok((id, fh))
    }

    fn nfs(&self, p: u32, cred: Cred, a: &mut Reader, w: &mut Writer) -> Result<bool, Garbage> {
        match p {
            0 => {}
            1 => {
                let fh = get_fh(a)?;
                match self.node(fh).and_then(|id| self.attr(id, cred)) {
                    Ok(attr) => {
                        w.u32(OK);
                        put_fattr(w, &attr);
                    }
                    Err(s) => {
                        w.u32(s);
                    }
                }
            }
            2 => {
                let fh = get_fh(a)?;
                let sattr = get_sattr(a)?;
                let guard = if a.bool()? {
                    Some((a.u32()? as i64, a.u32()?))
                } else {
                    None
                };
                let id = self.node(fh);
                let r = id.and_then(|id| self.setattr(id, sattr, guard, cred));
                w.u32(r.err().unwrap_or(OK));
                wcc(w, id.ok().and_then(|id| self.attr(id, cred).ok()));
            }
            3 => {
                let dir = get_fh(a)?;
                let name = get_name(a)?;
                let dir = self.node(dir);
                match dir.and_then(|d| self.lookup(d, name, cred)) {
                    Ok((_, fh, attr)) => {
                        w.u32(OK).opaque(&fh);
                        post_op(w, Some(attr));
                    }
                    Err(s) => {
                        w.u32(s);
                    }
                }
                post_op(w, dir.ok().and_then(|d| self.attr(d, cred).ok()));
            }
            4 => {
                let fh = get_fh(a)?;
                let want = a.u32()?;
                let id = self.node(fh);
                match id.and_then(|id| self.access(id, want, cred)) {
                    Ok((attr, granted)) => {
                        w.u32(OK);
                        post_op(w, Some(attr));
                        w.u32(granted);
                    }
                    Err(s) => {
                        w.u32(s);
                        post_op(w, None);
                    }
                }
            }
            5 => {
                let fh = get_fh(a)?;
                let id = self.node(fh);
                match id.and_then(|id| self.readlink(id)) {
                    Ok(target) => {
                        w.u32(OK);
                        post_op(w, id.ok().and_then(|id| self.attr(id, cred).ok()));
                        w.opaque(&target);
                    }
                    Err(s) => {
                        w.u32(s);
                        post_op(w, None);
                    }
                }
            }
            6 => {
                let fh = get_fh(a)?;
                let (off, count) = (a.u64()?, a.u32()?);
                let id = self.node(fh);
                if let Err(s) = id.and_then(|id| self.read(id, off, count.min(MAX_IO), cred, w)) {
                    w.u32(s);
                    post_op(w, None);
                }
            }
            7 => {
                let fh = get_fh(a)?;
                let (off, count, _stable) = (a.u64()?, a.u32()?, a.u32()?);
                let data = a.opaque(MAX_IO as usize)?;
                let id = self.node(fh);
                let r = id.and_then(|id| {
                    if count as usize > data.len() {
                        return Err(INVAL);
                    }
                    self.write(id, off, &data[..count as usize], cred)
                });
                match r {
                    Ok(attr) => {
                        w.u32(OK);
                        wcc(w, Some(attr));
                        w.u32(count).u32(FILE_SYNC).u64(self.verf);
                    }
                    Err(s) => {
                        w.u32(s);
                        wcc(w, None);
                    }
                }
            }
            8 => {
                let dir = get_fh(a)?;
                let name = get_name(a)?;
                let how = match a.u32()? {
                    0 => Create::Unchecked(get_sattr(a)?),
                    1 => Create::Guarded(get_sattr(a)?),
                    2 => Create::Exclusive(get_fixed8(a)?),
                    _ => return Err(Garbage),
                };
                let dir = self.node(dir);
                let r = dir.and_then(|d| self.create(d, name, how, cred));
                self.reply_new(w, dir, r, cred);
            }
            9 => {
                let dir = get_fh(a)?;
                let name = get_name(a)?;
                let sattr = get_sattr(a)?;
                let dir = self.node(dir);
                let r = dir.and_then(|d| self.mkdir(d, name, sattr, cred));
                self.reply_new(w, dir, r, cred);
            }
            10 => {
                let dir = get_fh(a)?;
                let name = get_name(a)?;
                let sattr = get_sattr(a)?;
                let target = a.opaque(4096)?;
                let dir = self.node(dir);
                let r = dir.and_then(|d| self.symlink(d, name, target, sattr, cred));
                self.reply_new(w, dir, r, cred);
            }
            11 => {
                let dir = get_fh(a)?;
                get_name(a)?;
                let dir = self.node(dir);
                w.u32(NOTSUPP);
                wcc(w, dir.ok().and_then(|d| self.attr(d, cred).ok()));
            }
            12 | 13 => {
                let dir = get_fh(a)?;
                let name = get_name(a)?;
                let dir = self.node(dir);
                let r = dir.and_then(|d| self.remove(d, name, p == 13));
                w.u32(r.err().unwrap_or(OK));
                wcc(w, dir.ok().and_then(|d| self.attr(d, cred).ok()));
            }
            14 => {
                let from = get_fh(a)?;
                let fname = get_name(a)?;
                let to = get_fh(a)?;
                let tname = get_name(a)?;
                let (from, to) = (self.node(from), self.node(to));
                let r = from.and_then(|f| to.and_then(|t| self.rename(f, fname, t, tname)));
                w.u32(r.err().unwrap_or(OK));
                wcc(w, from.ok().and_then(|d| self.attr(d, cred).ok()));
                wcc(w, to.ok().and_then(|d| self.attr(d, cred).ok()));
            }
            15 => {
                let file = get_fh(a)?;
                let dir = get_fh(a)?;
                let name = get_name(a)?;
                let (file, dir) = (self.node(file), self.node(dir));
                let r = file.and_then(|f| dir.and_then(|d| self.link(f, d, name)));
                w.u32(r.err().unwrap_or(OK));
                post_op(w, file.ok().and_then(|f| self.attr(f, cred).ok()));
                wcc(w, dir.ok().and_then(|d| self.attr(d, cred).ok()));
            }
            16 | 17 => {
                let fh = get_fh(a)?;
                let cookie = a.u64()?;
                let verf = u64::from_be_bytes(get_fixed8(a)?);
                let plus = p == 17;
                if plus {
                    a.u32()?; // dircount: maxcount alone bounds the reply
                }
                let max = a.u32()?;
                let id = self.node(fh);
                if let Err(s) = id.and_then(|id| self.readdir(id, cookie, verf, max, plus, cred, w))
                {
                    w.u32(s);
                    post_op(w, id.ok().and_then(|d| self.attr(d, cred).ok()));
                }
            }
            18 => {
                let fh = get_fh(a)?;
                let id = self.node(fh);
                match id.and_then(|id| self.fsstat(id)) {
                    Ok((total, free, avail, files, ffree)) => {
                        w.u32(OK);
                        post_op(w, id.ok().and_then(|i| self.attr(i, cred).ok()));
                        w.u64(total)
                            .u64(free)
                            .u64(avail)
                            .u64(files)
                            .u64(ffree)
                            .u64(ffree);
                        w.u32(0);
                    }
                    Err(s) => {
                        w.u32(s);
                        post_op(w, None);
                    }
                }
            }
            19 => {
                let fh = get_fh(a)?;
                let id = self.node(fh);
                match id.and_then(|id| self.attr(id, cred)) {
                    Ok(attr) => {
                        w.u32(OK);
                        post_op(w, Some(attr));
                        w.u32(MAX_IO).u32(MAX_IO).u32(4096);
                        w.u32(MAX_IO).u32(MAX_IO).u32(4096);
                        w.u32(32768).u64(i64::MAX as u64).u32(0).u32(1);
                        // LINK | SYMLINK | HOMOGENEOUS | CANSETTIME
                        w.u32(0x1b);
                    }
                    Err(s) => {
                        w.u32(s);
                        post_op(w, None);
                    }
                }
            }
            20 => {
                let fh = get_fh(a)?;
                let id = self.node(fh);
                match id.and_then(|id| self.attr(id, cred)) {
                    Ok(attr) => {
                        w.u32(OK);
                        post_op(w, Some(attr));
                        w.u32(65000).u32(255);
                        w.bool(true).bool(true).bool(false).bool(true);
                    }
                    Err(s) => {
                        w.u32(s);
                        post_op(w, None);
                    }
                }
            }
            21 => {
                let fh = get_fh(a)?;
                a.u64()?;
                a.u32()?;
                let id = self.node(fh);
                match id.and_then(|id| self.attr(id, cred)) {
                    Ok(attr) => {
                        w.u32(OK);
                        wcc(w, Some(attr));
                        w.u64(self.verf);
                    }
                    Err(s) => {
                        w.u32(s);
                        wcc(w, None);
                    }
                }
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// CREATE, MKDIR and SYMLINK replies.
    fn reply_new(
        &self,
        w: &mut Writer,
        dir: R<Id>,
        r: R<(Id, [u8; HANDLE_LEN], Fattr)>,
        cred: Cred,
    ) {
        match r {
            Ok((_, fh, attr)) => {
                w.u32(OK).bool(true).opaque(&fh);
                post_op(w, Some(attr));
            }
            Err(s) => {
                w.u32(s);
            }
        }
        wcc(w, dir.ok().and_then(|d| self.attr(d, cred).ok()));
    }

    fn node(&self, fh: &[u8]) -> R<Id> {
        self.lock_nodes().resolve(fh).map_err(|e| match e {
            HandleError::Bad => BADHANDLE,
            HandleError::Stale => STALE,
        })
    }

    fn kind(&self, id: Id) -> R<Kind> {
        self.lock_nodes().kind(id).ok_or(STALE)
    }

    fn locate(&self, id: Id) -> R<(Loc, (u64, u64), u32)> {
        let (path, ident, expected_ftype) = {
            let nodes = self.lock_nodes();
            (
                nodes.path(id).ok_or(STALE)?,
                nodes.ident(id).ok_or(STALE)?,
                nodes.ftype(id).ok_or(STALE)?,
            )
        };
        if let Some(pidfd) = &path.anchor_pidfd
            && !fsops::pidfd_is_alive(pidfd)
        {
            self.lock_nodes().retire_anchor_id(path.anchor);
            return Err(STALE);
        }
        let anchor_ok = matches!(
            fsops::fstat(&path.anchor_fd),
            Ok(st) if st.ident() == path.anchor_ident && st.nlink > 0
        );
        // On macOS (APFS), fstat() on an unlinked open directory still reports
        // nlink == 2. Verify non-container anchors still resolve under layout.
        #[cfg(not(target_os = "linux"))]
        let anchor_ok = anchor_ok
            && match &path.anchor_key {
                AnchorKey::Volume(n) | AnchorKey::Machine(n) => self
                    .layout
                    .open_anchor(path.anchor_key.vdir(), n)
                    .and_then(|(_, t)| fsops::fstat(&t.fd).ok())
                    .is_some_and(|st| st.ident() == path.anchor_ident),
                AnchorKey::Container(_) => true,
            };
        if !anchor_ok {
            self.lock_nodes().retire_anchor_id(path.anchor);
            return Err(STALE);
        }
        let Some((last, dirs)) = path.names.split_last() else {
            return Ok((Loc::Anchor(path.anchor_fd), ident, expected_ftype));
        };
        let mut dir = path.anchor_fd.as_ref().try_clone().map_err(walk_err)?;
        for name in dirs {
            dir = fsops::walk(&dir, name).map_err(walk_err)?;
        }
        Ok((Loc::At(dir, last.clone()), ident, expected_ftype))
    }

    fn real(&self, id: Id) -> R<Real> {
        let (loc, ident, expected_ftype) = self.locate(id)?;
        let st = loc.stat().map_err(walk_err)?;
        if st.ident() != ident || st.file_type() != expected_ftype {
            return Err(STALE);
        }
        Ok(Real { loc, st })
    }

    /// A real directory to create in or remove from; virtual ones refuse.
    fn real_dir(&self, id: Id) -> R<(Real, OwnedFd)> {
        match self.kind(id)? {
            Kind::Virtual(_) => return Err(ACCES),
            Kind::VirtualFile(_) => return Err(NOTDIR),
            _ => {}
        }
        let r = self.real(id)?;
        if !r.st.is_dir() {
            return Err(NOTDIR);
        }
        let d = r.loc.dir().map_err(walk_err)?;
        Ok((r, d))
    }

    fn attr(&self, id: Id, cred: Cred) -> R<Fattr> {
        match self.kind(id)? {
            Kind::Virtual(v) => Ok(self.vattr(v, cred)),
            Kind::VirtualFile(f) => Ok(self.vfile_attr(f)),
            _ => Ok(fattr(&self.real(id)?.st, id, cred)),
        }
    }

    /// Empty, read-only and root's: only their names matter.
    fn vfile_attr(&self, f: VFile) -> Fattr {
        Fattr {
            ftype: 1,
            mode: 0o444,
            nlink: 1,
            uid: 0,
            gid: 0,
            size: 0,
            used: 0,
            rdev: (0, 0),
            fileid: f.id(),
            atime: self.started,
            mtime: self.started,
            ctime: self.started,
        }
    }

    /// Whether `name` in `dir` is one of the virtual files.
    fn is_vfile(&self, dir: Id, name: &[u8]) -> bool {
        match self.kind(dir) {
            Ok(Kind::Virtual(v)) => VFile::in_dir(v).iter().any(|f| f.name().as_bytes() == name),
            _ => false,
        }
    }

    fn vattr(&self, v: VDir, cred: Cred) -> Fattr {
        let mtime = match v {
            VDir::Volumes => {
                fsops::stat_path(&self.layout.volumes).map_or(self.started, |s| s.mtime)
            }
            VDir::Containers => self.containers_mtime(),
            VDir::Machines => {
                fsops::stat_path(&self.layout.machines).map_or(self.started, |s| s.mtime)
            }
            _ => self.started,
        };
        Fattr {
            ftype: 2,
            mode: 0o555,
            nlink: 2 + v.subdirs().len() as u32,
            uid: cred.uid,
            gid: cred.gid,
            size: 4096,
            used: 4096,
            rdev: (0, 0),
            fileid: v.id(),
            atime: mtime,
            mtime,
            ctime: mtime,
        }
    }

    /// The `containers` directory changes whenever the set of running
    /// containers does; its mtime says when that last happened.
    fn containers_mtime(&self) -> (i64, u32) {
        let anchors = self.layout.anchors(VDir::Containers);
        let names: Vec<String> = anchors.iter().map(|k| k.name().to_string()).collect();
        {
            let mut nodes = self.lock_nodes();
            nodes.prune_dead_containers();
            nodes.retain_anchors(VDir::Containers, &anchors);
        }
        let mut seen = self
            .containers_seen
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if seen.0 != names {
            *seen = (names, now());
        }
        seen.1
    }

    fn lookup(&self, dir: Id, name: &[u8], cred: Cred) -> R<(Id, [u8; HANDLE_LEN], Fattr)> {
        if name == b"." || name == b".." {
            return match self.kind(dir)? {
                Kind::Virtual(v) => {
                    let id = if name == b"." { dir } else { v.parent().id() };
                    let fh = self.lock_nodes().handle(id);
                    Ok((id, fh, self.attr(id, cred)?))
                }
                Kind::VirtualFile(_) => Err(NOTDIR),
                _ => {
                    let r = self.real(dir)?;
                    if !r.st.is_dir() {
                        return Err(NOTDIR);
                    }
                    if name == b"." {
                        let fh = self.lock_nodes().handle(dir);
                        return Ok((dir, fh, fattr(&r.st, dir, cred)));
                    }
                    let (parent, fh) = self.lock_nodes().parent_with_handle(dir).ok_or(STALE)?;
                    Ok((parent, fh, self.attr(parent, cred)?))
                }
            };
        }
        if !fsops::name_ok(name) {
            return Err(if name.len() > 255 { NAMETOOLONG } else { NOENT });
        }
        match self.kind(dir)? {
            Kind::Virtual(v) => {
                if let Some((_, sub)) = v.subdirs().iter().find(|(n, _)| n.as_bytes() == name) {
                    let id = sub.id();
                    let fh = self.lock_nodes().handle(id);
                    return Ok((id, fh, self.vattr(*sub, cred)));
                }
                if let Some(f) = VFile::in_dir(v)
                    .iter()
                    .find(|f| f.name().as_bytes() == name)
                {
                    let id = f.id();
                    let fh = self.lock_nodes().handle(id);
                    return Ok((id, fh, self.vfile_attr(*f)));
                }
                let name = std::str::from_utf8(name).map_err(|_| NOENT)?;
                let Some((key, target)) = self.layout.open_anchor(v, name) else {
                    if let Some(key) = AnchorKey::for_vdir(v, name) {
                        self.lock_nodes().retire_anchor_key(&key);
                    }
                    return Err(NOENT);
                };
                self.anchor(key, target, cred)
            }
            Kind::VirtualFile(_) => Err(NOTDIR),
            _ => {
                let r = self.real(dir)?;
                if !r.st.is_dir() {
                    return Err(NOTDIR);
                }
                let d = r.loc.dir().map_err(walk_err)?;
                if fsops::is_pseudo_fs(&d) {
                    return Err(NOENT);
                }
                let st = fsops::statat(&d, name).map_err(st_err)?;
                let (id, fh) = self
                    .lock_nodes()
                    .child(dir, name, st.file_type(), st.ident(), st.nlink)
                    .ok_or(STALE)?;
                Ok((id, fh, fattr(&st, id, cred)))
            }
        }
    }

    fn anchor(
        &self,
        key: AnchorKey,
        target: AnchorTarget,
        cred: Cred,
    ) -> R<(Id, [u8; HANDLE_LEN], Fattr)> {
        let st = fsops::fstat(&target.fd).map_err(st_err)?;
        if !st.is_dir() || st.nlink == 0 {
            return Err(NOENT);
        }
        let (id, fh) = self
            .lock_nodes()
            .anchor(key, target, st.ident(), st.file_type());
        Ok((id, fh, fattr(&st, id, cred)))
    }

    fn access(&self, id: Id, want: u32, cred: Cred) -> R<(Fattr, u32)> {
        use access::*;
        let attr = self.attr(id, cred)?;
        let granted = match self.kind(id)? {
            Kind::Virtual(_) => READ | LOOKUP | EXECUTE,
            Kind::VirtualFile(_) => READ,
            _ => match attr.ftype {
                2 => READ | LOOKUP | MODIFY | EXTEND | DELETE | EXECUTE,
                1 if attr.mode & 0o111 == 0 => READ | MODIFY | EXTEND | DELETE,
                1 => READ | MODIFY | EXTEND | DELETE | EXECUTE,
                _ => READ | MODIFY | EXTEND | DELETE,
            },
        };
        Ok((attr, want & granted))
    }
}
