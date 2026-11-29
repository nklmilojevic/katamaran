// Copyright 2019 The Chromium OS Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

#[cfg(target_os = "macos")]
use crossbeam_channel::Sender;
#[cfg(target_os = "macos")]
use utils::worker_message::WorkerMessage;

use std::convert::TryInto;
use std::ffi::{CStr, CString};
use std::fs::File;
use std::io::{self, Read, Write};
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};

use vm_memory::ByteValued;

use super::super::linux_errno::linux_error;
use super::bindings;
use super::descriptor_utils::{Reader, Writer};
use super::filesystem::{
    Context, DirEntry, Entry, Extensions, FileSystem, GetxattrReply, ListxattrReply, SecContext,
    ZeroCopyReader, ZeroCopyWriter,
};
use super::fs_utils::einval;
use super::fuse::*;
use super::sync_policy::SyncPolicy;
use super::{FsError as Error, Result};
use crate::virtio::VirtioShmRegion;


const MAX_BUFFER_SIZE: u32 = 1 << 20;
const BUFFER_HEADER_SIZE: u32 = 0x1000;
pub(super) const MAX_NAME_BUF: usize = 4096;
const MAX_PATH_BUF: usize = 4096;
const MAX_EXT_BUF: usize = 4096;
const DIRENT_PADDING: [u8; 8] = [0; 8];

/// Request header/body fields already fetched from guest memory during routing
/// so `Server` never re-reads them from guest RAM (preventing double-fetch TOCTOU).
pub(super) enum PeekedArgs {
    None,
    Read(ReadIn),
    Write(WriteIn),
    LookupName(Vec<u8>),
}

struct ZCReader<'a>(Reader<'a>);

impl ZeroCopyReader for ZCReader<'_> {
    fn read_to(&mut self, f: &File, count: usize, off: u64) -> io::Result<usize> {
        self.0.read_to_at(f, count, off)
    }
}

impl io::Read for ZCReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read(buf)
    }
}

struct ZCWriter<'a>(Writer<'a>);

impl ZeroCopyWriter for ZCWriter<'_> {
    fn write_from(&mut self, f: &File, count: usize, off: u64) -> io::Result<usize> {
        self.0.write_from_at(f, count, off)
    }
}

impl io::Write for ZCWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

pub struct Server<F: FileSystem + Sync> {
    fs: F,
    options: AtomicU64,
    policy: Arc<SyncPolicy>,
}

/// INIT flags offered to the guest. Not offered:
/// ASYNC_READ and ASYNC_DIO (keeping reads foreground lets them take the
/// synchronous path), READDIRPLUS_AUTO (READDIRPLUS is always used),
/// SUBMOUNTS, SECURITY_CTX, HANDLE_KILLPRIV_V2, locks, DAX and splice.
/// WRITEBACK_CACHE is added only when the share enables it.
const OFFERED: FsOptions = FsOptions::ATOMIC_O_TRUNC
    .union(FsOptions::BIG_WRITES)
    .union(FsOptions::HAS_IOCTL_DIR)
    .union(FsOptions::AUTO_INVAL_DATA)
    .union(FsOptions::DO_READDIRPLUS)
    .union(FsOptions::PARALLEL_DIROPS)
    .union(FsOptions::HANDLE_KILLPRIV)
    .union(FsOptions::MAX_PAGES)
    .union(FsOptions::INIT_EXT)
    .union(FsOptions::ALLOW_IDMAP);

/// Largest request payload the guest may send: 128 pages.
const MAX_PAGES_OFFERED: u32 = 128;
/// FUSE counts `max_pages` in the guest's pages, not the host's 16 KiB ones. The guest kernels
/// this serves use 4 KiB pages.
const GUEST_PAGE_SIZE: u32 = 4096;

impl<F: FileSystem + Sync> Server<F> {
    pub fn with_policy(fs: F, policy: Arc<SyncPolicy>) -> Server<F> {
        Server {
            fs,
            options: AtomicU64::new(FsOptions::empty().bits()),
            policy,
        }
    }

    /// Decide where later requests on a node returned to the guest run.
    fn note(&self, parent: u64, name: &[u8], entry: &Entry) {
        self.note_stat(parent, name, entry.inode, &entry.attr);
    }

    fn note_stat(&self, parent: u64, name: &[u8], nodeid: u64, st: &bindings::stat64) {
        if nodeid == 0 {
            return;
        }
        let name = name
            .iter()
            .position(|&b| b == 0)
            .map_or(name, |nul| &name[..nul]);
        let dir = st.st_mode as u32 & libc::S_IFMT as u32 == libc::S_IFDIR as u32;
        #[cfg(target_os = "macos")]
        let dev = st.st_dev as u32 as u64;
        #[cfg(not(target_os = "macos"))]
        let dev = st.st_dev as u64;
        self.policy
            .note_entry(parent, name, nodeid, dev, st.st_ino, dir);
    }

    #[cfg(any(test, feature = "fuzz"))]
    #[allow(clippy::cognitive_complexity)]
    pub fn handle_message(
        &self,
        mut r: Reader,
        w: Writer,
        allow_idmap: bool,
        shm_region: &Option<VirtioShmRegion>,
        exit_code: &Arc<AtomicI32>,
        #[cfg(target_os = "macos")] map_sender: &Option<Sender<WorkerMessage>>,
    ) -> Result<usize> {
        let in_header: InHeader = r.read_obj().map_err(Error::DecodeMessage)?;
        self.handle_message_with_header(
            in_header,
            PeekedArgs::None,
            r,
            w,
            allow_idmap,
            shm_region,
            exit_code,
            #[cfg(target_os = "macos")]
            map_sender,
        )
    }

    #[allow(clippy::cognitive_complexity, clippy::too_many_arguments)]
    pub(super) fn handle_message_with_header(
        &self,
        in_header: InHeader,
        args: PeekedArgs,
        r: Reader,
        w: Writer,
        allow_idmap: bool,
        shm_region: &Option<VirtioShmRegion>,
        exit_code: &Arc<AtomicI32>,
        #[cfg(target_os = "macos")] map_sender: &Option<Sender<WorkerMessage>>,
    ) -> Result<usize> {
        if in_header.len > (MAX_BUFFER_SIZE + BUFFER_HEADER_SIZE) {
            return reply_error(
                linux_error(io::Error::from_raw_os_error(libc::ENOMEM)),
                in_header.unique,
                w,
            );
        }
        let body_len = (in_header.len as usize)
            .checked_sub(size_of::<InHeader>())
            .ok_or(Error::InvalidHeaderLength)?;
        let consumed_args = match &args {
            PeekedArgs::None => 0,
            PeekedArgs::Read(_) => {
                if in_header.opcode != Opcode::Read as u32 {
                    return Err(Error::InvalidHeaderLength);
                }
                size_of::<ReadIn>()
            }
            PeekedArgs::Write(_) => {
                if in_header.opcode != Opcode::Write as u32 {
                    return Err(Error::InvalidHeaderLength);
                }
                size_of::<WriteIn>()
            }
            PeekedArgs::LookupName(name) => {
                if in_header.opcode != Opcode::Lookup as u32 {
                    return Err(Error::InvalidHeaderLength);
                }
                name.len()
            }
        };
        let remaining_body = body_len
            .checked_sub(consumed_args)
            .ok_or(Error::InvalidHeaderLength)?;
        if remaining_body > r.available_bytes() {
            return Err(Error::DecodeMessage(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "FUSE request length exceeds available descriptor bytes",
            )));
        }
        debug!("opcode: {}", in_header.opcode);
        match in_header.opcode {
            x if x == Opcode::Lookup as u32 => self.lookup(in_header, args, r, w),
            x if x == Opcode::Forget as u32 => self.forget(in_header, r), // No reply.
            x if x == Opcode::Getattr as u32 => self.getattr(in_header, r, w),
            x if x == Opcode::Setattr as u32 => self.setattr(in_header, r, w),
            x if x == Opcode::Readlink as u32 => self.readlink(in_header, w),
            x if x == Opcode::Symlink as u32 => self.symlink(in_header, r, w),
            x if x == Opcode::Mknod as u32 => self.mknod(in_header, r, w),
            x if x == Opcode::Mkdir as u32 => self.mkdir(in_header, r, w),
            x if x == Opcode::Unlink as u32 => self.unlink(in_header, r, w),
            x if x == Opcode::Rmdir as u32 => self.rmdir(in_header, r, w),
            x if x == Opcode::Rename as u32 => self.rename(in_header, r, w),
            x if x == Opcode::Link as u32 => self.link(in_header, r, w),
            x if x == Opcode::Open as u32 => self.open(in_header, r, w),
            x if x == Opcode::Read as u32 => self.read(in_header, args, r, w),
            x if x == Opcode::Write as u32 => self.write(in_header, args, r, w),
            x if x == Opcode::Statfs as u32 => self.statfs(in_header, w),
            x if x == Opcode::Release as u32 => self.release(in_header, r, w),
            x if x == Opcode::Fsync as u32 => self.fsync(in_header, r, w),
            x if x == Opcode::Setxattr as u32 => self.setxattr(in_header, r, w),
            x if x == Opcode::Getxattr as u32 => self.getxattr(in_header, r, w),
            x if x == Opcode::Listxattr as u32 => self.listxattr(in_header, r, w),
            x if x == Opcode::Removexattr as u32 => self.removexattr(in_header, r, w),
            x if x == Opcode::Flush as u32 => self.flush(in_header, r, w),
            x if x == Opcode::Init as u32 => self.init(in_header, r, w, allow_idmap),
            x if x == Opcode::Opendir as u32 => self.opendir(in_header, r, w),
            x if x == Opcode::Readdir as u32 => self.readdir(in_header, r, w),
            x if x == Opcode::Releasedir as u32 => self.releasedir(in_header, r, w),
            x if x == Opcode::Fsyncdir as u32 => self.fsyncdir(in_header, r, w),
            x if x == Opcode::Getlk as u32 => self.getlk(in_header, r, w),
            x if x == Opcode::Setlk as u32 => self.setlk(in_header, r, w),
            x if x == Opcode::Setlkw as u32 => self.setlkw(in_header, r, w),
            x if x == Opcode::Access as u32 => self.access(in_header, r, w),
            x if x == Opcode::Create as u32 => self.create(in_header, r, w),
            x if x == Opcode::Interrupt as u32 => self.interrupt(in_header),
            x if x == Opcode::Bmap as u32 => self.bmap(in_header, r, w),
            x if x == Opcode::Destroy as u32 => self.destroy(),
            x if x == Opcode::Ioctl as u32 => self.ioctl(in_header, r, w, exit_code),
            x if x == Opcode::Poll as u32 => self.poll(in_header, r, w),
            x if x == Opcode::NotifyReply as u32 => self.notify_reply(in_header, r, w),
            x if x == Opcode::BatchForget as u32 => self.batch_forget(in_header, r, w),
            x if x == Opcode::Fallocate as u32 => self.fallocate(in_header, r, w),
            x if x == Opcode::Readdirplus as u32 => self.readdirplus(in_header, r, w),
            x if x == Opcode::Rename2 as u32 => self.rename2(in_header, r, w),
            x if x == Opcode::Lseek as u32 => self.lseek(in_header, r, w),
            x if x == Opcode::CopyFileRange as u32 => self.copyfilerange(in_header, r, w),
            x if x == Opcode::SetupMapping as u32 => {
                if let Some(shm) = shm_region.as_ref() {
                    #[cfg(any(target_os = "linux", target_os = "windows"))]
                    let shm_base_addr = shm.host_addr;
                    #[cfg(target_os = "macos")]
                    let shm_base_addr = shm.guest_addr;
                    self.setupmapping(
                        in_header,
                        r,
                        w,
                        shm_base_addr,
                        shm.size as u64,
                        #[cfg(target_os = "macos")]
                        map_sender,
                    )
                } else {
                    reply_error(
                        linux_error(io::Error::from_raw_os_error(libc::ENOSYS)),
                        in_header.unique,
                        w,
                    )
                }
            }
            x if x == Opcode::RemoveMapping as u32 => {
                if let Some(shm) = shm_region.as_ref() {
                    #[cfg(any(target_os = "linux", target_os = "windows"))]
                    let shm_base_addr = shm.host_addr;
                    #[cfg(target_os = "macos")]
                    let shm_base_addr = shm.guest_addr;
                    self.removemapping(
                        in_header,
                        r,
                        w,
                        shm_base_addr,
                        shm.size as u64,
                        #[cfg(target_os = "macos")]
                        map_sender,
                    )
                } else {
                    reply_error(
                        linux_error(io::Error::from_raw_os_error(libc::ENOSYS)),
                        in_header.unique,
                        w,
                    )
                }
            }
            _ => reply_error(
                linux_error(io::Error::from_raw_os_error(libc::ENOSYS)),
                in_header.unique,
                w,
            ),
        }
    }

    fn lookup(
        &self,
        in_header: InHeader,
        args: PeekedArgs,
        mut r: Reader,
        w: Writer,
    ) -> Result<usize> {
        let buf = match args {
            PeekedArgs::LookupName(buf) => {
                if buf.len() > MAX_NAME_BUF {
                    return Err(Error::InvalidHeaderLength);
                }
                buf
            }
            PeekedArgs::None => {
                let namelen = (in_header.len as usize)
                    .checked_sub(size_of::<InHeader>())
                    .ok_or(Error::InvalidHeaderLength)?;
                read_bounded_vec(&mut r, namelen, MAX_NAME_BUF)?
            }
            _ => return Err(Error::InvalidHeaderLength),
        };

        let name = bytes_to_cstr(buf.as_ref())?;
        if let Err(e) = validate_entry_name(name) {
            return reply_error(e, in_header.unique, w);
        }

        match self
            .fs
            .lookup(Context::from(in_header), in_header.nodeid.into(), name)
        {
            Ok(entry) => {
                self.note(in_header.nodeid, &buf, &entry);
                let out = EntryOut::from(entry);

                reply_ok(Some(out), None, in_header.unique, w)
            }
            // A zero node id with a timeout lets the client cache the name as missing.
            Err(e)
                if e.raw_os_error() == Some(libc::ENOENT)
                    && !self.fs.negative_timeout().is_zero() =>
            {
                let mut entry = Entry::without_attributes();
                entry.entry_timeout = self.fs.negative_timeout();
                reply_ok(Some(EntryOut::from(entry)), None, in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn forget(&self, in_header: InHeader, mut r: Reader) -> Result<usize> {
        let ForgetIn { nlookup } = r.read_obj().map_err(Error::DecodeMessage)?;

        if self
            .fs
            .forget_evicted(Context::from(in_header), in_header.nodeid.into(), nlookup)
        {
            self.policy.forget(in_header.nodeid);
        }

        // There is no reply for forget messages.
        Ok(0)
    }

    fn getattr(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let GetattrIn { flags, fh, .. } = r.read_obj().map_err(Error::DecodeMessage)?;

        let handle = if (flags & GETATTR_FH) != 0 {
            Some(fh.into())
        } else {
            None
        };

        match self
            .fs
            .getattr(Context::from(in_header), in_header.nodeid.into(), handle)
        {
            Ok((st, timeout)) => {
                let out = AttrOut {
                    attr_valid: timeout.as_secs(),
                    attr_valid_nsec: timeout.subsec_nanos(),
                    dummy: 0,
                    attr: st.into(),
                };
                reply_ok(Some(out), None, in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn setattr(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let setattr_in: SetattrIn = r.read_obj().map_err(Error::DecodeMessage)?;

        let handle = if setattr_in.valid & FATTR_FH != 0 {
            Some(setattr_in.fh.into())
        } else {
            None
        };

        let valid = SetattrValid::from_bits_truncate(setattr_in.valid);

        let Ok(st) = bindings::stat64::try_from(setattr_in) else {
            return reply_error(einval(), in_header.unique, w);
        };

        match self.fs.setattr(
            Context::from(in_header),
            in_header.nodeid.into(),
            st,
            handle,
            valid,
        ) {
            Ok((st, timeout)) => {
                let out = AttrOut {
                    attr_valid: timeout.as_secs(),
                    attr_valid_nsec: timeout.subsec_nanos(),
                    dummy: 0,
                    attr: st.into(),
                };
                reply_ok(Some(out), None, in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn readlink(&self, in_header: InHeader, w: Writer) -> Result<usize> {
        match self
            .fs
            .readlink(Context::from(in_header), in_header.nodeid.into())
        {
            Ok(linkname) => {
                // We need to disambiguate the option type here even though it is `None`.
                reply_ok(None::<u8>, Some(&linkname), in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn symlink(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        // Unfortunately the name and linkname are encoded one after another and
        // separated by a nul character.
        let len = (in_header.len as usize)
            .checked_sub(size_of::<InHeader>())
            .ok_or(Error::InvalidHeaderLength)?;
        let buf = read_bounded_vec(&mut r, len, MAX_NAME_BUF + MAX_PATH_BUF + MAX_EXT_BUF)?;

        let mut components = buf.split_inclusive(|c| *c == b'\0');

        let name = components.next().ok_or(Error::MissingParameter)?;
        let linkname = components.next().ok_or(Error::MissingParameter)?;

        let name_cstr = bytes_to_cstr(name)?;
        if let Err(e) = validate_entry_name(name_cstr) {
            return reply_error(e, in_header.unique, w);
        }
        let linkname_cstr = bytes_to_cstr(linkname)?;

        let options = FsOptions::from_bits_truncate(self.options.load(Ordering::Acquire));

        let extensions = get_extensions(options, name.len() + linkname.len(), buf.as_slice())?;

        match self.fs.symlink(
            Context::from(in_header),
            linkname_cstr,
            in_header.nodeid.into(),
            name_cstr,
            extensions,
        ) {
            Ok(entry) => {
                self.note(in_header.nodeid, name, &entry);
                let out = EntryOut::from(entry);

                reply_ok(Some(out), None, in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn mknod(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let MknodIn {
            mode, rdev, umask, ..
        } = r.read_obj().map_err(Error::DecodeMessage)?;

        let remaining_len = (in_header.len as usize)
            .checked_sub(size_of::<InHeader>())
            .and_then(|l| l.checked_sub(size_of::<MknodIn>()))
            .ok_or(Error::InvalidHeaderLength)?;
        let buf = read_bounded_vec(&mut r, remaining_len, MAX_NAME_BUF + MAX_EXT_BUF)?;
        let mut components = buf.split_inclusive(|c| *c == b'\0');
        let name = components.next().ok_or(Error::MissingParameter)?;
        let name_cstr = bytes_to_cstr(name)?;
        if let Err(e) = validate_entry_name(name_cstr) {
            return reply_error(e, in_header.unique, w);
        }

        let options = FsOptions::from_bits_truncate(self.options.load(Ordering::Acquire));

        let extensions = get_extensions(options, name.len(), buf.as_slice())?;

        match self.fs.mknod(
            Context::from(in_header),
            in_header.nodeid.into(),
            name_cstr,
            mode,
            rdev,
            umask,
            extensions,
        ) {
            Ok(entry) => {
                self.note(in_header.nodeid, name, &entry);
                let out = EntryOut::from(entry);

                reply_ok(Some(out), None, in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn mkdir(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let MkdirIn { mode, umask } = r.read_obj().map_err(Error::DecodeMessage)?;

        let remaining_len = (in_header.len as usize)
            .checked_sub(size_of::<InHeader>())
            .and_then(|l| l.checked_sub(size_of::<MkdirIn>()))
            .ok_or(Error::InvalidHeaderLength)?;
        let buf = read_bounded_vec(&mut r, remaining_len, MAX_NAME_BUF + MAX_EXT_BUF)?;
        let mut components = buf.split_inclusive(|c| *c == b'\0');
        let name = components.next().ok_or(Error::MissingParameter)?;
        let name_cstr = bytes_to_cstr(name)?;
        if let Err(e) = validate_entry_name(name_cstr) {
            return reply_error(e, in_header.unique, w);
        }

        let options = FsOptions::from_bits_truncate(self.options.load(Ordering::Acquire));

        let extensions = get_extensions(options, name.len(), buf.as_slice())?;

        match self.fs.mkdir(
            Context::from(in_header),
            in_header.nodeid.into(),
            name_cstr,
            mode,
            umask,
            extensions,
        ) {
            Ok(entry) => {
                self.note(in_header.nodeid, name, &entry);
                let out = EntryOut::from(entry);

                reply_ok(Some(out), None, in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn unlink(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let namelen = (in_header.len as usize)
            .checked_sub(size_of::<InHeader>())
            .ok_or(Error::InvalidHeaderLength)?;
        let name = read_bounded_vec(&mut r, namelen, MAX_NAME_BUF)?;

        let name_cstr = bytes_to_cstr(&name)?;
        if let Err(e) = validate_entry_name(name_cstr) {
            return reply_error(e, in_header.unique, w);
        }

        match self
            .fs
            .unlink(Context::from(in_header), in_header.nodeid.into(), name_cstr)
        {
            Ok(()) => reply_ok(None::<u8>, None, in_header.unique, w),
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn rmdir(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let namelen = (in_header.len as usize)
            .checked_sub(size_of::<InHeader>())
            .ok_or(Error::InvalidHeaderLength)?;
        let name = read_bounded_vec(&mut r, namelen, MAX_NAME_BUF)?;

        let name_cstr = bytes_to_cstr(&name)?;
        if let Err(e) = validate_entry_name(name_cstr) {
            return reply_error(e, in_header.unique, w);
        }

        match self
            .fs
            .rmdir(Context::from(in_header), in_header.nodeid.into(), name_cstr)
        {
            Ok(()) => reply_ok(None::<u8>, None, in_header.unique, w),
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn do_rename(
        &self,
        in_header: InHeader,
        msg_size: usize,
        newdir: u64,
        flags: u32,
        mut r: Reader,
        w: Writer,
    ) -> Result<usize> {
        let buflen = (in_header.len as usize)
            .checked_sub(size_of::<InHeader>())
            .and_then(|l| l.checked_sub(msg_size))
            .ok_or(Error::InvalidHeaderLength)?;
        let buf = read_bounded_vec(&mut r, buflen, 2 * MAX_NAME_BUF)?;

        // We want to include the '\0' byte in the first slice.
        let split_pos = buf
            .iter()
            .position(|c| *c == b'\0')
            .map(|p| p + 1)
            .ok_or(Error::MissingParameter)?;

        let (oldname, newname) = buf.split_at(split_pos);
        let oldname = bytes_to_cstr(oldname)?;
        if let Err(e) = validate_entry_name(oldname) {
            return reply_error(e, in_header.unique, w);
        }
        let newname = bytes_to_cstr(newname)?;
        if let Err(e) = validate_entry_name(newname) {
            return reply_error(e, in_header.unique, w);
        }

        match self.fs.rename(
            Context::from(in_header),
            in_header.nodeid.into(),
            oldname,
            newdir.into(),
            newname,
            flags,
        ) {
            Ok(()) => reply_ok(None::<u8>, None, in_header.unique, w),
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn rename(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let RenameIn { newdir } = r.read_obj().map_err(Error::DecodeMessage)?;

        self.do_rename(in_header, size_of::<RenameIn>(), newdir, 0, r, w)
    }

    fn rename2(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let Rename2In { newdir, flags, .. } = r.read_obj().map_err(Error::DecodeMessage)?;

        #[cfg(target_os = "linux")]
        let flags = flags & (libc::RENAME_EXCHANGE | libc::RENAME_NOREPLACE);

        self.do_rename(in_header, size_of::<Rename2In>(), newdir, flags, r, w)
    }

    fn link(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let LinkIn { oldnodeid } = r.read_obj().map_err(Error::DecodeMessage)?;

        let namelen = (in_header.len as usize)
            .checked_sub(size_of::<InHeader>())
            .and_then(|l| l.checked_sub(size_of::<LinkIn>()))
            .ok_or(Error::InvalidHeaderLength)?;
        let name = read_bounded_vec(&mut r, namelen, MAX_NAME_BUF)?;

        let name_cstr = bytes_to_cstr(&name)?;
        if let Err(e) = validate_entry_name(name_cstr) {
            return reply_error(e, in_header.unique, w);
        }

        match self.fs.link(
            Context::from(in_header),
            oldnodeid.into(),
            in_header.nodeid.into(),
            name_cstr,
        ) {
            Ok(entry) => {
                self.note(in_header.nodeid, &name, &entry);
                let out = EntryOut::from(entry);

                reply_ok(Some(out), None, in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn open(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let OpenIn {
            flags, open_flags, ..
        } = r.read_obj().map_err(Error::DecodeMessage)?;

        let kill_priv = open_flags & OPEN_KILL_SUIDGID != 0;

        match self.fs.open(
            Context::from(in_header),
            in_header.nodeid.into(),
            kill_priv,
            flags,
        ) {
            Ok((handle, opts)) => {
                let out = OpenOut {
                    fh: handle.map(Into::into).unwrap_or(0),
                    open_flags: opts.bits(),
                    ..Default::default()
                };

                reply_ok(Some(out), None, in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn read(
        &self,
        in_header: InHeader,
        args: PeekedArgs,
        mut r: Reader,
        mut w: Writer,
    ) -> Result<usize> {
        let ReadIn {
            fh,
            offset,
            size,
            read_flags,
            lock_owner,
            flags,
            ..
        } = match args {
            PeekedArgs::Read(read_in) => read_in,
            PeekedArgs::None => r.read_obj().map_err(Error::DecodeMessage)?,
            _ => return Err(Error::InvalidHeaderLength),
        };

        if size > MAX_BUFFER_SIZE {
            return reply_error(
                linux_error(io::Error::from_raw_os_error(libc::ENOMEM)),
                in_header.unique,
                w,
            );
        }

        let owner = if read_flags & READ_LOCKOWNER != 0 {
            Some(lock_owner)
        } else {
            None
        };

        // Split the writer into 2 pieces: one for the `OutHeader` and the rest for the data.
        let data_writer = ZCWriter(
            w.split_at(size_of::<OutHeader>())
                .map_err(Error::QueueWriter)?,
        );

        match self.fs.read(
            Context::from(in_header),
            in_header.nodeid.into(),
            fh.into(),
            data_writer,
            size,
            offset,
            owner,
            flags,
        ) {
            Ok(count) => {
                // Don't use `reply_ok` because we need to set a custom size length for the
                // header.
                let out = OutHeader {
                    len: (size_of::<OutHeader>() + count) as u32,
                    error: 0,
                    unique: in_header.unique,
                };

                w.write_all(out.as_slice()).map_err(Error::EncodeMessage)?;
                Ok(out.len as usize)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn write(&self, in_header: InHeader, args: PeekedArgs, mut r: Reader, w: Writer) -> Result<usize> {
        let WriteIn {
            fh,
            offset,
            size,
            write_flags,
            lock_owner,
            flags,
            ..
        } = match args {
            PeekedArgs::Write(write_in) => write_in,
            PeekedArgs::None => r.read_obj().map_err(Error::DecodeMessage)?,
            _ => return Err(Error::InvalidHeaderLength),
        };

        if size > MAX_BUFFER_SIZE {
            return reply_error(
                linux_error(io::Error::from_raw_os_error(libc::ENOMEM)),
                in_header.unique,
                w,
            );
        }

        let owner = if write_flags & WRITE_LOCKOWNER != 0 {
            Some(lock_owner)
        } else {
            None
        };

        let delayed_write = write_flags & WRITE_CACHE != 0;
        let kill_priv = write_flags & WRITE_KILL_PRIV != 0;

        let data_reader = ZCReader(r);

        match self.fs.write(
            Context::from(in_header),
            in_header.nodeid.into(),
            fh.into(),
            data_reader,
            size,
            offset,
            owner,
            delayed_write,
            kill_priv,
            flags,
        ) {
            Ok(count) => {
                let out = WriteOut {
                    size: count as u32,
                    ..Default::default()
                };

                reply_ok(Some(out), None, in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn statfs(&self, in_header: InHeader, w: Writer) -> Result<usize> {
        match self
            .fs
            .statfs(Context::from(in_header), in_header.nodeid.into())
        {
            Ok(st) => reply_ok(Some(Kstatfs::from(st)), None, in_header.unique, w),
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn release(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let ReleaseIn {
            fh,
            flags,
            release_flags,
            lock_owner,
        } = r.read_obj().map_err(Error::DecodeMessage)?;

        let flush = release_flags & RELEASE_FLUSH != 0;
        let flock_release = release_flags & RELEASE_FLOCK_UNLOCK != 0;
        let lock_owner = if flush || flock_release {
            Some(lock_owner)
        } else {
            None
        };

        match self.fs.release(
            Context::from(in_header),
            in_header.nodeid.into(),
            flags,
            fh.into(),
            flush,
            flock_release,
            lock_owner,
        ) {
            Ok(()) => reply_ok(None::<u8>, None, in_header.unique, w),
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn fsync(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let FsyncIn {
            fh, fsync_flags, ..
        } = r.read_obj().map_err(Error::DecodeMessage)?;
        let datasync = fsync_flags & 0x1 != 0;

        match self.fs.fsync(
            Context::from(in_header),
            in_header.nodeid.into(),
            datasync,
            fh.into(),
        ) {
            Ok(()) => reply_ok(None::<u8>, None, in_header.unique, w),
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn setxattr(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let SetxattrIn { size, flags } = r.read_obj().map_err(Error::DecodeMessage)?;

        if size > MAX_BUFFER_SIZE {
            return reply_error(
                linux_error(io::Error::from_raw_os_error(libc::ENOMEM)),
                in_header.unique,
                w,
            );
        }

        // The name and value and encoded one after another and separated by a '\0' character.
        let len = (in_header.len as usize)
            .checked_sub(size_of::<InHeader>())
            .and_then(|l| l.checked_sub(size_of::<SetxattrIn>()))
            .ok_or(Error::InvalidHeaderLength)?;
        let cap = MAX_NAME_BUF
            .checked_add(size as usize)
            .ok_or(Error::InvalidHeaderLength)?;
        let buf = read_bounded_vec(&mut r, len, cap)?;

        // We want to include the '\0' byte in the first slice.
        let split_pos = buf
            .iter()
            .position(|c| *c == b'\0')
            .map(|p| p + 1)
            .ok_or(Error::MissingParameter)?;

        let (name, value) = buf.split_at(split_pos);

        if size != value.len() as u32 {
            return Err(Error::InvalidXattrSize((size, value.len())));
        }

        match self.fs.setxattr(
            Context::from(in_header),
            in_header.nodeid.into(),
            bytes_to_cstr(name)?,
            value,
            flags,
        ) {
            Ok(()) => reply_ok(None::<u8>, None, in_header.unique, w),
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn getxattr(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let GetxattrIn { size, .. } = r.read_obj().map_err(Error::DecodeMessage)?;

        if size > MAX_BUFFER_SIZE {
            return reply_error(
                linux_error(io::Error::from_raw_os_error(libc::ENOMEM)),
                in_header.unique,
                w,
            );
        }

        let namelen = (in_header.len as usize)
            .checked_sub(size_of::<InHeader>())
            .and_then(|l| l.checked_sub(size_of::<GetxattrIn>()))
            .ok_or(Error::InvalidHeaderLength)?;
        let name = read_bounded_vec(&mut r, namelen, MAX_NAME_BUF)?;

        match self.fs.getxattr(
            Context::from(in_header),
            in_header.nodeid.into(),
            bytes_to_cstr(&name)?,
            size,
        ) {
            Ok(GetxattrReply::Value(val)) => reply_ok(None::<u8>, Some(&val), in_header.unique, w),
            Ok(GetxattrReply::Count(count)) => {
                let out = GetxattrOut {
                    size: count,
                    ..Default::default()
                };

                reply_ok(Some(out), None, in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn listxattr(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let GetxattrIn { size, .. } = r.read_obj().map_err(Error::DecodeMessage)?;

        if size > MAX_BUFFER_SIZE {
            return reply_error(
                linux_error(io::Error::from_raw_os_error(libc::ENOMEM)),
                in_header.unique,
                w,
            );
        }

        match self
            .fs
            .listxattr(Context::from(in_header), in_header.nodeid.into(), size)
        {
            Ok(ListxattrReply::Names(val)) => reply_ok(None::<u8>, Some(&val), in_header.unique, w),
            Ok(ListxattrReply::Count(count)) => {
                let out = GetxattrOut {
                    size: count,
                    ..Default::default()
                };

                reply_ok(Some(out), None, in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn removexattr(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let namelen = (in_header.len as usize)
            .checked_sub(size_of::<InHeader>())
            .ok_or(Error::InvalidHeaderLength)?;

        let buf = read_bounded_vec(&mut r, namelen, MAX_NAME_BUF)?;

        let name = bytes_to_cstr(&buf)?;

        match self
            .fs
            .removexattr(Context::from(in_header), in_header.nodeid.into(), name)
        {
            Ok(()) => reply_ok(None::<u8>, None, in_header.unique, w),
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn flush(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let FlushIn { fh, lock_owner, .. } = r.read_obj().map_err(Error::DecodeMessage)?;

        match self.fs.flush(
            Context::from(in_header),
            in_header.nodeid.into(),
            fh.into(),
            lock_owner,
        ) {
            Ok(()) => reply_ok(None::<u8>, None, in_header.unique, w),
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn init(
        &self,
        in_header: InHeader,
        mut r: Reader,
        w: Writer,
        allow_idmap: bool,
    ) -> Result<usize> {
        let InitInCompat {
            major,
            minor,
            max_readahead,
            flags,
        } = r.read_obj().map_err(Error::DecodeMessage)?;

        let options = FsOptions::from_bits_truncate(flags as u64);

        let InitInExt { flags2, .. } = if options.contains(FsOptions::INIT_EXT) {
            r.read_obj().map_err(Error::DecodeMessage)?
        } else {
            InitInExt::default()
        };

        if major < KERNEL_VERSION {
            error!("Unsupported fuse protocol version: {major}.{minor}");
            return reply_error(
                linux_error(io::Error::from_raw_os_error(libc::EPROTO)),
                in_header.unique,
                w,
            );
        }

        if major > KERNEL_VERSION {
            // Wait for the kernel to reply back with a 7.X version.
            let out = InitOut {
                major: KERNEL_VERSION,
                minor: KERNEL_MINOR_VERSION,
                ..Default::default()
            };

            return reply_ok(Some(out), None, in_header.unique, w);
        }

        if minor < KERNEL_MINOR_VERSION {
            error!("Unsupported fuse protocol minor version: {major}.{minor}");
            return reply_error(
                linux_error(io::Error::from_raw_os_error(libc::EPROTO)),
                in_header.unique,
                w,
            );
        }

        let mut supported = OFFERED;
        if !allow_idmap {
            supported.remove(FsOptions::ALLOW_IDMAP);
        }

        let flags_64 = ((flags2 as u64) << 32) | (flags as u64);
        let capable = FsOptions::from_bits_truncate(flags_64);

        let page_size = GUEST_PAGE_SIZE;
        let max_pages = MAX_PAGES_OFFERED.min(MAX_BUFFER_SIZE / page_size);

        match self.fs.init(capable) {
            Ok(want) => {
                // The filesystem may only add WRITEBACK_CACHE (when the share
                // enables it) to the offer.
                let want = want & FsOptions::WRITEBACK_CACHE;
                let enabled = (capable & (want | supported)).bits();
                self.options.store(enabled, Ordering::Release);

                let out = InitOut {
                    major: KERNEL_VERSION,
                    minor: KERNEL_MINOR_VERSION,
                    max_readahead,
                    flags: enabled as u32,
                    max_background: u16::MAX,
                    congestion_threshold: (u16::MAX / 4) * 3,
                    max_write: max_pages * page_size,
                    time_gran: 1, // nanoseconds
                    max_pages: max_pages.try_into().unwrap(),
                    map_alignment: 0,
                    flags2: (enabled >> 32) as u32,
                    ..Default::default()
                };

                reply_ok(Some(out), None, in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn opendir(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let OpenIn { flags, .. } = r.read_obj().map_err(Error::DecodeMessage)?;

        match self
            .fs
            .opendir(Context::from(in_header), in_header.nodeid.into(), flags)
        {
            Ok((handle, opts)) => {
                let out = OpenOut {
                    fh: handle.map(Into::into).unwrap_or(0),
                    open_flags: opts.bits(),
                    ..Default::default()
                };

                reply_ok(Some(out), None, in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn do_readdir(
        &self,
        in_header: InHeader,
        mut r: Reader,
        mut w: Writer,
        plus: bool,
    ) -> Result<usize> {
        let ReadIn {
            fh, offset, size, ..
        } = r.read_obj().map_err(Error::DecodeMessage)?;

        if size > MAX_BUFFER_SIZE {
            return reply_error(
                linux_error(io::Error::from_raw_os_error(libc::ENOMEM)),
                in_header.unique,
                w,
            );
        }

        let available_bytes = w.available_bytes();
        if available_bytes < size_of::<OutHeader>() {
            return Err(Error::QueueWriter(
                super::descriptor_utils::Error::SplitOutOfBounds(size_of::<OutHeader>()),
            ));
        }
        if available_bytes < size as usize {
            return reply_error(
                linux_error(io::Error::from_raw_os_error(libc::ENOMEM)),
                in_header.unique,
                w,
            );
        }

        // Skip over enough bytes for the header.
        let mut cursor = w
            .split_at(size_of::<OutHeader>())
            .map_err(Error::QueueWriter)?;

        let res = if plus {
            self.fs.readdirplus(
                Context::from(in_header),
                in_header.nodeid.into(),
                fh.into(),
                size,
                offset,
                |d, e| {
                    let name = d.name;
                    let nodeid = e.inode;
                    let st = e.attr;
                    let added = add_dirent(&mut cursor, size, d, Some(e))?;
                    if added > 0 && nodeid != 0 {
                        self.note_stat(in_header.nodeid, name, nodeid, &st);
                    }
                    Ok(added)
                },
            )
        } else {
            self.fs.readdir(
                Context::from(in_header),
                in_header.nodeid.into(),
                fh.into(),
                size,
                offset,
                |d| add_dirent(&mut cursor, size, d, None),
            )
        };

        if let Err(e) = res {
            reply_error(e, in_header.unique, w)
        } else {
            // Don't use `reply_ok` because we need to set a custom size length for the
            // header.
            let out = OutHeader {
                len: (size_of::<OutHeader>() + cursor.bytes_written()) as u32,
                error: 0,
                unique: in_header.unique,
            };

            w.write_all(out.as_slice()).map_err(Error::EncodeMessage)?;
            Ok(out.len as usize)
        }
    }

    fn readdir(&self, in_header: InHeader, r: Reader, w: Writer) -> Result<usize> {
        self.do_readdir(in_header, r, w, false)
    }

    fn readdirplus(&self, in_header: InHeader, r: Reader, w: Writer) -> Result<usize> {
        self.do_readdir(in_header, r, w, true)
    }

    fn releasedir(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let ReleaseIn { fh, flags, .. } = r.read_obj().map_err(Error::DecodeMessage)?;

        match self.fs.releasedir(
            Context::from(in_header),
            in_header.nodeid.into(),
            flags,
            fh.into(),
        ) {
            Ok(()) => reply_ok(None::<u8>, None, in_header.unique, w),
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn fsyncdir(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let FsyncIn {
            fh, fsync_flags, ..
        } = r.read_obj().map_err(Error::DecodeMessage)?;
        let datasync = fsync_flags & 0x1 != 0;

        match self.fs.fsyncdir(
            Context::from(in_header),
            in_header.nodeid.into(),
            datasync,
            fh.into(),
        ) {
            Ok(()) => reply_ok(None::<u8>, None, in_header.unique, w),
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn getlk(&self, in_header: InHeader, mut _r: Reader, w: Writer) -> Result<usize> {
        if let Err(e) = self.fs.getlk() {
            reply_error(e, in_header.unique, w)
        } else {
            Ok(0)
        }
    }

    fn setlk(&self, in_header: InHeader, mut _r: Reader, w: Writer) -> Result<usize> {
        if let Err(e) = self.fs.setlk() {
            reply_error(e, in_header.unique, w)
        } else {
            Ok(0)
        }
    }

    fn setlkw(&self, in_header: InHeader, mut _r: Reader, w: Writer) -> Result<usize> {
        if let Err(e) = self.fs.setlkw() {
            reply_error(e, in_header.unique, w)
        } else {
            Ok(0)
        }
    }

    fn access(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let AccessIn { mask, .. } = r.read_obj().map_err(Error::DecodeMessage)?;

        match self
            .fs
            .access(Context::from(in_header), in_header.nodeid.into(), mask)
        {
            Ok(()) => reply_ok(None::<u8>, None, in_header.unique, w),
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn create(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let CreateIn {
            flags,
            mode,
            umask,
            open_flags,
            ..
        } = r.read_obj().map_err(Error::DecodeMessage)?;

        let namelen = (in_header.len as usize)
            .checked_sub(size_of::<InHeader>())
            .and_then(|l| l.checked_sub(size_of::<CreateIn>()))
            .ok_or(Error::InvalidHeaderLength)?;

        let buf = read_bounded_vec(&mut r, namelen, MAX_NAME_BUF + MAX_EXT_BUF)?;
        let mut components = buf.split_inclusive(|c| *c == b'\0');
        let name = components.next().ok_or(Error::MissingParameter)?;
        let name_cstr = bytes_to_cstr(name)?;
        if let Err(e) = validate_entry_name(name_cstr) {
            return reply_error(e, in_header.unique, w);
        }

        let options = FsOptions::from_bits_truncate(self.options.load(Ordering::Acquire));

        let extensions = get_extensions(options, name.len(), buf.as_slice())?;

        let kill_priv = open_flags & OPEN_KILL_SUIDGID != 0;

        match self.fs.create(
            Context::from(in_header),
            in_header.nodeid.into(),
            name_cstr,
            mode,
            kill_priv,
            flags,
            umask,
            extensions,
        ) {
            Ok((entry, handle, opts)) => {
                self.note(in_header.nodeid, name, &entry);
                let entry_out = EntryOut {
                    nodeid: entry.inode,
                    generation: entry.generation,
                    entry_valid: entry.entry_timeout.as_secs(),
                    attr_valid: entry.attr_timeout.as_secs(),
                    entry_valid_nsec: entry.entry_timeout.subsec_nanos(),
                    attr_valid_nsec: entry.attr_timeout.subsec_nanos(),
                    attr: entry.attr.into(),
                };
                let open_out = OpenOut {
                    fh: handle.map(Into::into).unwrap_or(0),
                    open_flags: opts.bits(),
                    ..Default::default()
                };

                // Kind of a hack to write both structs.
                reply_ok(
                    Some(entry_out),
                    Some(open_out.as_slice()),
                    in_header.unique,
                    w,
                )
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn interrupt(&self, _in_header: InHeader) -> Result<usize> {
        Ok(0)
    }

    fn bmap(&self, in_header: InHeader, mut _r: Reader, w: Writer) -> Result<usize> {
        if let Err(e) = self.fs.bmap() {
            reply_error(e, in_header.unique, w)
        } else {
            Ok(0)
        }
    }

    fn destroy(&self) -> Result<usize> {
        // No reply to this function.
        self.fs.destroy();
        self.policy.clear();

        Ok(0)
    }

    fn ioctl(
        &self,
        in_header: InHeader,
        mut r: Reader,
        w: Writer,
        exit_code: &Arc<AtomicI32>,
    ) -> Result<usize> {
        let IoctlIn {
            fh,
            flags,
            cmd,
            arg,
            in_size,
            out_size,
        } = r.read_obj().map_err(Error::DecodeMessage)?;

        match self.fs.ioctl(
            Context::from(in_header),
            in_header.nodeid.into(),
            fh.into(),
            flags,
            cmd,
            arg,
            in_size,
            out_size,
            exit_code,
        ) {
            Ok(data) => {
                let out = IoctlOut {
                    result: 0,
                    ..Default::default()
                };
                reply_ok(Some(out), Some(&data), in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn poll(&self, in_header: InHeader, mut _r: Reader, w: Writer) -> Result<usize> {
        if let Err(e) = self.fs.poll() {
            reply_error(e, in_header.unique, w)
        } else {
            Ok(0)
        }
    }

    fn notify_reply(&self, in_header: InHeader, mut _r: Reader, w: Writer) -> Result<usize> {
        if let Err(e) = self.fs.notify_reply() {
            reply_error(e, in_header.unique, w)
        } else {
            Ok(0)
        }
    }

    fn batch_forget(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let BatchForgetIn { count, .. } = r.read_obj().map_err(Error::DecodeMessage)?;

        if let Some(size) = (count as usize).checked_mul(size_of::<ForgetOne>()) {
            if size > MAX_BUFFER_SIZE as usize {
                return reply_error(
                    linux_error(io::Error::from_raw_os_error(libc::ENOMEM)),
                    in_header.unique,
                    w,
                );
            }
            if size > r.available_bytes() {
                return Err(Error::DecodeMessage(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "batch_forget count exceeds available descriptor bytes",
                )));
            }
        } else {
            return reply_error(
                linux_error(io::Error::from_raw_os_error(libc::EOVERFLOW)),
                in_header.unique,
                w,
            );
        }

        let mut requests = Vec::with_capacity(count as usize);
        for _ in 0..count {
            requests.push(
                r.read_obj::<ForgetOne>()
                    .map(|f| (f.nodeid.into(), f.nlookup))
                    .map_err(Error::DecodeMessage)?,
            );
        }

        let evicted = self
            .fs
            .batch_forget_evicted(Context::from(in_header), requests);
        self.policy.batch_forget(&evicted);

        // No reply for forget messages.
        Ok(0)
    }

    fn fallocate(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let FallocateIn {
            fh,
            offset,
            length,
            mode,
            ..
        } = r.read_obj().map_err(Error::DecodeMessage)?;

        let Some(end) = offset.checked_add(length) else {
            return reply_error(
                linux_error(io::Error::from_raw_os_error(libc::EOVERFLOW)),
                in_header.unique,
                w,
            );
        };
        if i64::try_from(end).is_err() {
            return reply_error(
                linux_error(io::Error::from_raw_os_error(libc::EOVERFLOW)),
                in_header.unique,
                w,
            );
        }

        match self.fs.fallocate(
            Context::from(in_header),
            in_header.nodeid.into(),
            fh.into(),
            mode,
            offset,
            length,
        ) {
            Ok(()) => reply_ok(None::<u8>, None, in_header.unique, w),
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn lseek(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let LseekIn {
            fh, offset, whence, ..
        } = r.read_obj().map_err(Error::DecodeMessage)?;

        match self.fs.lseek(
            Context::from(in_header),
            in_header.nodeid.into(),
            fh.into(),
            offset,
            whence,
        ) {
            Ok(offset) => {
                let out = LseekOut { offset };

                reply_ok(Some(out), None, in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn copyfilerange(&self, in_header: InHeader, mut r: Reader, w: Writer) -> Result<usize> {
        let CopyfilerangeIn {
            fh_in,
            off_in,
            nodeid_out,
            fh_out,
            off_out,
            len,
            flags,
            ..
        } = r.read_obj().map_err(Error::DecodeMessage)?;

        match self.fs.copyfilerange(
            Context::from(in_header),
            in_header.nodeid.into(),
            fh_in.into(),
            off_in,
            nodeid_out.into(),
            fh_out.into(),
            off_out,
            len,
            flags,
        ) {
            Ok(count) => {
                let Ok(size) = u32::try_from(count) else {
                    return reply_error(
                        linux_error(io::Error::from_raw_os_error(libc::EOVERFLOW)),
                        in_header.unique,
                        w,
                    );
                };
                let out = WriteOut {
                    size,
                    ..Default::default()
                };

                reply_ok(Some(out), None, in_header.unique, w)
            }
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn setupmapping(
        &self,
        in_header: InHeader,
        mut r: Reader,
        w: Writer,
        host_shm_base: u64,
        shm_size: u64,
        #[cfg(target_os = "macos")] map_sender: &Option<Sender<WorkerMessage>>,
    ) -> Result<usize> {
        let SetupmappingIn {
            fh,
            foffset,
            len,
            flags,
            moffset,
        } = r.read_obj().map_err(Error::DecodeMessage)?;

        let Some(end) = moffset.checked_add(len) else {
            return reply_error(einval(), in_header.unique, w);
        };
        if end > shm_size || host_shm_base.checked_add(end).is_none() {
            return reply_error(einval(), in_header.unique, w);
        }

        match self.fs.setupmapping(
            Context::from(in_header),
            in_header.nodeid.into(),
            fh.into(),
            foffset,
            len,
            flags,
            moffset,
            host_shm_base,
            shm_size,
            #[cfg(target_os = "macos")]
            map_sender,
        ) {
            Ok(()) => reply_ok(None::<u8>, None, in_header.unique, w),
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }

    fn removemapping(
        &self,
        in_header: InHeader,
        mut r: Reader,
        w: Writer,
        host_shm_base: u64,
        shm_size: u64,
        #[cfg(target_os = "macos")] map_sender: &Option<Sender<WorkerMessage>>,
    ) -> Result<usize> {
        let RemovemappingIn { count } = r.read_obj().map_err(Error::DecodeMessage)?;

        if let Some(size) = (count as usize).checked_mul(size_of::<RemovemappingOne>()) {
            if size > MAX_BUFFER_SIZE as usize {
                return reply_error(
                    linux_error(io::Error::from_raw_os_error(libc::ENOMEM)),
                    in_header.unique,
                    w,
                );
            }
            if size > r.available_bytes() {
                return Err(Error::DecodeMessage(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "removemapping count exceeds available descriptor bytes",
                )));
            }
        } else {
            return reply_error(
                linux_error(io::Error::from_raw_os_error(libc::EOVERFLOW)),
                in_header.unique,
                w,
            );
        }

        let mut requests = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let req = r
                .read_obj::<RemovemappingOne>()
                .map_err(Error::DecodeMessage)?;
            let Some(end) = req.moffset.checked_add(req.len) else {
                return reply_error(einval(), in_header.unique, w);
            };
            if end > shm_size || host_shm_base.checked_add(end).is_none() {
                return reply_error(einval(), in_header.unique, w);
            }
            requests.push(req);
        }

        match self.fs.removemapping(
            Context::from(in_header),
            requests,
            host_shm_base,
            shm_size,
            #[cfg(target_os = "macos")]
            map_sender,
        ) {
            Ok(()) => reply_ok(None::<u8>, None, in_header.unique, w),
            Err(e) => reply_error(e, in_header.unique, w),
        }
    }
}

fn reply_ok<T: ByteValued>(
    out: Option<T>,
    data: Option<&[u8]>,
    unique: u64,
    mut w: Writer,
) -> Result<usize> {
    let mut len = size_of::<OutHeader>();

    if out.is_some() {
        len += size_of::<T>();
    }

    if let Some(data) = data {
        len += data.len();
    }

    let header = OutHeader {
        len: len as u32,
        error: 0,
        unique,
    };

    w.write_all(header.as_slice())
        .map_err(Error::EncodeMessage)?;

    if let Some(out) = out {
        w.write_all(out.as_slice()).map_err(Error::EncodeMessage)?;
    }

    if let Some(data) = data {
        w.write_all(data).map_err(Error::EncodeMessage)?;
    }

    debug_assert_eq!(len, w.bytes_written());
    Ok(w.bytes_written())
}

fn reply_error(e: io::Error, unique: u64, mut w: Writer) -> Result<usize> {
    let header = OutHeader {
        len: size_of::<OutHeader>() as u32,
        error: -e.raw_os_error().unwrap_or(libc::EIO),
        unique,
    };

    w.write_all(header.as_slice())
        .map_err(Error::EncodeMessage)?;

    debug_assert_eq!(header.len as usize, w.bytes_written());
    Ok(w.bytes_written())
}

fn read_bounded_vec(r: &mut Reader, len: usize, cap: usize) -> Result<Vec<u8>> {
    if len > cap {
        return Err(Error::InvalidHeaderLength);
    }
    if len > r.available_bytes() {
        return Err(Error::DecodeMessage(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "request payload exceeds available descriptor bytes",
        )));
    }
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).map_err(Error::DecodeMessage)?;
    Ok(buf)
}

fn bytes_to_cstr(buf: &[u8]) -> Result<&CStr> {
    // Convert to a `CStr` first so that we can drop the '\0' byte at the end
    // and make sure there are no interior '\0' bytes.
    CStr::from_bytes_with_nul(buf).map_err(Error::InvalidCString)
}

fn validate_entry_name(name: &CStr) -> io::Result<()> {
    let bytes = name.to_bytes();
    if bytes.is_empty() || bytes == b"." || bytes == b".." || bytes.contains(&b'/') {
        return Err(einval());
    }
    Ok(())
}

fn add_dirent(
    cursor: &mut Writer,
    max: u32,
    d: DirEntry,
    entry: Option<Entry>,
) -> io::Result<usize> {
    if d.name.len() > u32::MAX as usize {
        return Err(linux_error(io::Error::from_raw_os_error(libc::EOVERFLOW)));
    }

    let dirent_len = size_of::<Dirent>()
        .checked_add(d.name.len())
        .ok_or_else(|| linux_error(io::Error::from_raw_os_error(libc::EOVERFLOW)))?;

    // Directory entries must be padded to 8-byte alignment.  If adding 7 causes
    // an overflow then this dirent cannot be properly padded.
    let padded_dirent_len = dirent_len
        .checked_add(7)
        .map(|l| l & !7)
        .ok_or_else(|| linux_error(io::Error::from_raw_os_error(libc::EOVERFLOW)))?;

    let total_len = if entry.is_some() {
        padded_dirent_len
            .checked_add(size_of::<EntryOut>())
            .ok_or_else(|| linux_error(io::Error::from_raw_os_error(libc::EOVERFLOW)))?
    } else {
        padded_dirent_len
    };

    if (max as usize).saturating_sub(cursor.bytes_written()) < total_len {
        Ok(0)
    } else {
        if let Some(entry) = entry {
            cursor.write_all(EntryOut::from(entry).as_slice())?;
        }

        let dirent = Dirent {
            ino: d.ino,
            off: d.offset,
            namelen: d.name.len() as u32,
            type_: d.type_,
        };

        cursor.write_all(dirent.as_slice())?;
        cursor.write_all(d.name)?;

        // We know that `dirent_len` <= `padded_dirent_len` due to the check above
        // so there's no need for checked arithmetic.
        let padding = padded_dirent_len - dirent_len;
        if padding > 0 {
            cursor.write_all(&DIRENT_PADDING[..padding])?;
        }

        Ok(total_len)
    }
}

fn take_object<T: ByteValued>(data: &[u8]) -> Result<(T, &[u8])> {
    if data.len() < size_of::<T>() {
        return Err(Error::DecodeMessage(einval()));
    }

    let (object_bytes, remaining_bytes) = data.split_at(size_of::<T>());
    // SAFETY: `T` implements `ByteValued` that guarantees that it is safe to instantiate
    // `T` with random data.
    let object: T = unsafe { std::ptr::read_unaligned(object_bytes.as_ptr() as *const T) };
    Ok((object, remaining_bytes))
}

fn parse_security_context(nr_secctx: u32, data: &[u8]) -> Result<Option<SecContext>> {
    // Although the FUSE security context extension allows sending several security contexts,
    // currently the guest kernel only sends one.
    if nr_secctx > 1 {
        return Err(Error::DecodeMessage(einval()));
    } else if nr_secctx == 0 {
        // No security context sent. May be no LSM supports it.
        return Ok(None);
    }

    let (secctx, data) = take_object::<Secctx>(data)?;

    if secctx.size == 0 {
        return Err(Error::DecodeMessage(einval()));
    }

    let mut components = data.split_inclusive(|c| *c == b'\0');
    let secctx_name = components.next().ok_or(Error::MissingParameter)?;
    let (_, data) = data.split_at(secctx_name.len());

    if data.len() < secctx.size as usize {
        return Err(Error::DecodeMessage(einval()));
    }

    // Fuse client aligns the whole security context block to 64 byte
    // boundary. So it is possible that after actual security context
    // of secctx.size, there are some null padding bytes left. If
    // we ever parse more data after secctx, we will have to take those
    // null bytes into account. Total size (including null bytes) is
    // available in SecctxHeader->size.
    let (remaining, _) = data.split_at(secctx.size as usize);

    let fuse_secctx = SecContext {
        name: CString::from_vec_with_nul(secctx_name.to_vec()).map_err(Error::InvalidCString2)?,
        secctx: remaining.to_vec(),
    };

    Ok(Some(fuse_secctx))
}

fn get_extensions(options: FsOptions, skip: usize, request_bytes: &[u8]) -> Result<Extensions> {
    let mut extensions = Extensions::default();

    if !(options.contains(FsOptions::SECURITY_CTX)
        || options.contains(FsOptions::CREATE_SUPP_GROUP))
    {
        return Ok(extensions);
    }

    // It's not guaranty to receive an extension even if it's supported by the guest kernel
    if request_bytes.len() < skip {
        return Err(Error::DecodeMessage(einval()));
    }

    // We need to track if a SecCtx was received, because it's valid
    // for the guest to send an empty SecCtx (i.e, nr_secctx == 0)
    let mut secctx_received = false;

    let mut buf = &request_bytes[skip..];
    while !buf.is_empty() {
        let (extension_header, remaining_bytes) = take_object::<ExtHeader>(buf)?;

        let extension_size = (extension_header.size as usize)
            .checked_sub(size_of::<ExtHeader>())
            .ok_or(Error::InvalidHeaderLength)?;

        if extension_size > remaining_bytes.len() {
            return Err(Error::InvalidHeaderLength);
        }

        let (current_extension_bytes, next_extension_bytes) =
            remaining_bytes.split_at(extension_size);

        let ext_type = ExtType::try_from(extension_header.ext_type)
            .map_err(|_| Error::DecodeMessage(einval()))?;

        match ext_type {
            ExtType::SecCtx(nr_secctx) => {
                if !options.contains(FsOptions::SECURITY_CTX) || secctx_received {
                    return Err(Error::DecodeMessage(einval()));
                }

                secctx_received = true;
                extensions.secctx = parse_security_context(nr_secctx, current_extension_bytes)?;
            }
            ExtType::SupGroups => {
                // We're not exposing this feature to the guest, so we shouldn't get
                // any messages including this extension.
                return Err(Error::DecodeMessage(einval()));
            }
        }

        // Let's process the next extension
        buf = next_extension_bytes;
    }

    // The SupGroup extension can be missing, since it is only sent if needed.
    // A SecCtx is always sent in create/synlink/mknod/mkdir if supported.
    if options.contains(FsOptions::SECURITY_CTX) && !secctx_received {
        return Err(Error::MissingExtension);
    }

    Ok(extensions)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::virtio::fs::sync_policy::NoBoundaries;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;
    use vm_memory::{Bytes, GuestAddress, GuestMemoryMmap};

    struct MockFs {
        calls: AtomicUsize,
        symlinks: Mutex<Vec<(Vec<u8>, Vec<u8>)>>,
        xattrs: Mutex<Vec<Vec<u8>>>,
        copy_return: AtomicU64,
    }

    impl MockFs {
        fn new() -> Self {
            Self {
                calls: AtomicUsize::new(0),
                symlinks: Mutex::new(Vec::new()),
                xattrs: Mutex::new(Vec::new()),
                copy_return: AtomicU64::new(0),
            }
        }
    }

    fn dummy_entry() -> Entry {
        let mut entry = Entry::without_attributes();
        entry.inode = 2;
        entry.attr.st_ino = 2;
        entry.attr.st_mode = libc::S_IFREG | 0o644;
        entry
    }

    impl FileSystem for MockFs {
        type Inode = u64;
        type Handle = u64;

        fn lookup(&self, _ctx: Context, _parent: u64, _name: &CStr) -> io::Result<Entry> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(dummy_entry())
        }

        fn symlink(
            &self,
            _ctx: Context,
            linkname: &CStr,
            _parent: u64,
            name: &CStr,
            _extensions: Extensions,
        ) -> io::Result<Entry> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.symlinks
                .lock()
                .unwrap()
                .push((linkname.to_bytes().to_vec(), name.to_bytes().to_vec()));
            Ok(dummy_entry())
        }

        fn mknod(
            &self,
            _ctx: Context,
            _inode: u64,
            _name: &CStr,
            _mode: u32,
            _rdev: u32,
            _umask: u32,
            _extensions: Extensions,
        ) -> io::Result<Entry> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(dummy_entry())
        }

        fn mkdir(
            &self,
            _ctx: Context,
            _parent: u64,
            _name: &CStr,
            _mode: u32,
            _umask: u32,
            _extensions: Extensions,
        ) -> io::Result<Entry> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(dummy_entry())
        }

        fn unlink(&self, _ctx: Context, _parent: u64, _name: &CStr) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn rmdir(&self, _ctx: Context, _parent: u64, _name: &CStr) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn rename(
            &self,
            _ctx: Context,
            _olddir: u64,
            _oldname: &CStr,
            _newdir: u64,
            _newname: &CStr,
            _flags: u32,
        ) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn link(
            &self,
            _ctx: Context,
            _inode: u64,
            _newparent: u64,
            _newname: &CStr,
        ) -> io::Result<Entry> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(dummy_entry())
        }

        fn create(
            &self,
            _ctx: Context,
            _parent: u64,
            _name: &CStr,
            _mode: u32,
            _kill_priv: bool,
            _flags: u32,
            _umask: u32,
            _extensions: Extensions,
        ) -> io::Result<(Entry, Option<u64>, super::super::filesystem::OpenOptions)> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok((
                dummy_entry(),
                Some(1),
                super::super::filesystem::OpenOptions::empty(),
            ))
        }

        fn setxattr(
            &self,
            _ctx: Context,
            _inode: u64,
            name: &CStr,
            _value: &[u8],
            _flags: u32,
        ) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.xattrs.lock().unwrap().push(name.to_bytes().to_vec());
            Ok(())
        }

        fn getxattr(
            &self,
            _ctx: Context,
            _inode: u64,
            name: &CStr,
            _size: u32,
        ) -> io::Result<GetxattrReply> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.xattrs.lock().unwrap().push(name.to_bytes().to_vec());
            Ok(GetxattrReply::Count(0))
        }

        fn removexattr(&self, _ctx: Context, _inode: u64, name: &CStr) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.xattrs.lock().unwrap().push(name.to_bytes().to_vec());
            Ok(())
        }

        fn copyfilerange(
            &self,
            _ctx: Context,
            _inode_in: u64,
            _handle_in: u64,
            _offset_in: u64,
            _inode_out: u64,
            _handle_out: u64,
            _offset_out: u64,
            _len: u64,
            _flags: u64,
        ) -> io::Result<usize> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.copy_return.load(Ordering::Relaxed) as usize)
        }

        fn setattr(
            &self,
            _ctx: Context,
            _inode: u64,
            _attr: bindings::stat64,
            _handle: Option<u64>,
            _valid: SetattrValid,
        ) -> io::Result<(bindings::stat64, std::time::Duration)> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok((dummy_entry().attr, std::time::Duration::ZERO))
        }

        fn fallocate(
            &self,
            _ctx: Context,
            _inode: u64,
            _handle: u64,
            _mode: u32,
            _offset: u64,
            _length: u64,
        ) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn setupmapping(
            &self,
            _ctx: Context,
            _inode: u64,
            _handle: u64,
            _foffset: u64,
            _len: u64,
            _flags: u64,
            _moffset: u64,
            _host_shm_base: u64,
            _shm_size: u64,
            #[cfg(target_os = "macos")] _map_sender: &Option<Sender<WorkerMessage>>,
        ) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn removemapping(
            &self,
            _ctx: Context,
            _requests: Vec<RemovemappingOne>,
            _host_shm_base: u64,
            _shm_size: u64,
            #[cfg(target_os = "macos")] _map_sender: &Option<Sender<WorkerMessage>>,
        ) -> io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    fn make_server() -> Server<MockFs> {
        Server::with_policy(MockFs::new(), Arc::new(SyncPolicy::new(Arc::new(NoBoundaries))))
    }

    fn dispatch(server: &Server<MockFs>, opcode: Opcode, body: &[u8]) -> (Result<usize>, OutHeader) {
        let mem = GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 0x10000)]).unwrap();
        let req_len = (size_of::<InHeader>() + body.len()) as u32;
        let header = InHeader {
            len: req_len,
            opcode: opcode as u32,
            unique: 42,
            nodeid: 1,
            ..Default::default()
        };
        mem.write_obj(header, GuestAddress(0x1000)).unwrap();
        mem.write_slice(body, GuestAddress(0x1000 + size_of::<InHeader>() as u64))
            .unwrap();
        let r = Reader::from_guest_buffers(&mem, [(GuestAddress(0x1000), req_len)]).unwrap();
        let w = Writer::from_guest_buffers(&mem, [(GuestAddress(0x4000), 0x1000)]).unwrap();
        let exit_code = Arc::new(AtomicI32::new(0));
        let res = server.handle_message(
            r,
            w,
            false,
            &None,
            &exit_code,
            #[cfg(target_os = "macos")]
            &None,
        );
        let out: OutHeader = mem.read_obj(GuestAddress(0x4000)).unwrap();
        (res, out)
    }

    fn c_payload(s: &[u8]) -> Vec<u8> {
        let mut v = s.to_vec();
        v.push(0);
        v
    }

    #[test]
    fn entry_name_opcodes_reject_invalid_component_names() {
        let bad_names: &[&[u8]] = &[
            b"",
            b".",
            b"..",
            b"a/b",
            b"/etc/passwd",
            b"../escape",
        ];

        for &bad in bad_names {
            let bad_c = c_payload(bad);

            // Lookup
            let s = make_server();
            let (res, out) = dispatch(&s, Opcode::Lookup, &bad_c);
            assert_eq!(res.unwrap(), size_of::<OutHeader>());
            assert_eq!(out.error, -libc::EINVAL);
            assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);

            // Symlink (bad name, valid target)
            let s = make_server();
            let mut body = bad_c.clone();
            body.extend_from_slice(b"../target\0");
            let (res, out) = dispatch(&s, Opcode::Symlink, &body);
            assert_eq!(res.unwrap(), size_of::<OutHeader>());
            assert_eq!(out.error, -libc::EINVAL);
            assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);

            // Mknod
            let s = make_server();
            let mut body = MknodIn::default().as_slice().to_vec();
            body.extend_from_slice(&bad_c);
            let (res, out) = dispatch(&s, Opcode::Mknod, &body);
            assert_eq!(res.unwrap(), size_of::<OutHeader>());
            assert_eq!(out.error, -libc::EINVAL);
            assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);

            // Mkdir
            let s = make_server();
            let mut body = MkdirIn::default().as_slice().to_vec();
            body.extend_from_slice(&bad_c);
            let (res, out) = dispatch(&s, Opcode::Mkdir, &body);
            assert_eq!(res.unwrap(), size_of::<OutHeader>());
            assert_eq!(out.error, -libc::EINVAL);
            assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);

            // Unlink
            let s = make_server();
            let (res, out) = dispatch(&s, Opcode::Unlink, &bad_c);
            assert_eq!(res.unwrap(), size_of::<OutHeader>());
            assert_eq!(out.error, -libc::EINVAL);
            assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);

            // Rmdir
            let s = make_server();
            let (res, out) = dispatch(&s, Opcode::Rmdir, &bad_c);
            assert_eq!(res.unwrap(), size_of::<OutHeader>());
            assert_eq!(out.error, -libc::EINVAL);
            assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);

            // Rename (bad oldname and bad newname)
            for (old, new) in [
                (bad_c.as_slice(), b"good\0".as_slice()),
                (b"good\0".as_slice(), bad_c.as_slice()),
            ] {
                let s = make_server();
                let mut body = RenameIn { newdir: 1 }.as_slice().to_vec();
                body.extend_from_slice(old);
                body.extend_from_slice(new);
                let (res, out) = dispatch(&s, Opcode::Rename, &body);
                assert_eq!(res.unwrap(), size_of::<OutHeader>());
                assert_eq!(out.error, -libc::EINVAL);
                assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);

                let s = make_server();
                let mut body = Rename2In {
                    newdir: 1,
                    flags: 0,
                    padding: 0,
                }
                .as_slice()
                .to_vec();
                body.extend_from_slice(old);
                body.extend_from_slice(new);
                let (res, out) = dispatch(&s, Opcode::Rename2, &body);
                assert_eq!(res.unwrap(), size_of::<OutHeader>());
                assert_eq!(out.error, -libc::EINVAL);
                assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);
            }

            // Link
            let s = make_server();
            let mut body = LinkIn { oldnodeid: 2 }.as_slice().to_vec();
            body.extend_from_slice(&bad_c);
            let (res, out) = dispatch(&s, Opcode::Link, &body);
            assert_eq!(res.unwrap(), size_of::<OutHeader>());
            assert_eq!(out.error, -libc::EINVAL);
            assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);

            // Create
            let s = make_server();
            let mut body = CreateIn::default().as_slice().to_vec();
            body.extend_from_slice(&bad_c);
            let (res, out) = dispatch(&s, Opcode::Create, &body);
            assert_eq!(res.unwrap(), size_of::<OutHeader>());
            assert_eq!(out.error, -libc::EINVAL);
            assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn entry_name_opcodes_reject_interior_and_missing_nul() {
        let interior = b"a\0b\0";
        for opcode in [Opcode::Lookup, Opcode::Unlink, Opcode::Rmdir] {
            let s = make_server();
            let (res, _) = dispatch(&s, opcode, interior);
            assert!(matches!(res, Err(Error::InvalidCString(_))));
            assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);
        }

        let s = make_server();
        let mut body = LinkIn { oldnodeid: 2 }.as_slice().to_vec();
        body.extend_from_slice(interior);
        let (res, _) = dispatch(&s, Opcode::Link, &body);
        assert!(matches!(res, Err(Error::InvalidCString(_))));
        assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);

        let s = make_server();
        let mut body = RenameIn { newdir: 1 }.as_slice().to_vec();
        body.extend_from_slice(b"good\0");
        body.extend_from_slice(interior);
        let (res, _) = dispatch(&s, Opcode::Rename, &body);
        assert!(matches!(res, Err(Error::InvalidCString(_))));
        assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);

        // Missing NUL on remaining opcodes
        for (opcode, prefix) in [
            (Opcode::Symlink, b"bad_no_nul\0target".as_slice()),
            (Opcode::Mknod, MknodIn::default().as_slice()),
            (Opcode::Mkdir, MkdirIn::default().as_slice()),
            (Opcode::Create, CreateIn::default().as_slice()),
        ] {
            let s = make_server();
            let mut body = prefix.to_vec();
            if !matches!(opcode, Opcode::Symlink) {
                body.extend_from_slice(b"no_nul");
            }
            let (res, _) = dispatch(&s, opcode, &body);
            assert!(matches!(res, Err(Error::InvalidCString(_))));
            assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn symlink_allows_relative_and_absolute_targets_and_xattr_allows_dots() {
        let s = make_server();
        let (res, out) = dispatch(&s, Opcode::Symlink, b"good_link\0../target\0");
        assert!(res.is_ok());
        assert_eq!(out.error, 0);
        assert_eq!(
            s.fs.symlinks.lock().unwrap().as_slice(),
            &[(b"../target".to_vec(), b"good_link".to_vec())]
        );

        let (res, out) = dispatch(&s, Opcode::Symlink, b"abs_link\0/etc/passwd\0");
        assert!(res.is_ok());
        assert_eq!(out.error, 0);

        let mut set_body = SetxattrIn { size: 3, flags: 0 }.as_slice().to_vec();
        set_body.extend_from_slice(b"user.foo.bar\0val");
        let (res, out) = dispatch(&s, Opcode::Setxattr, &set_body);
        assert!(res.is_ok());
        assert_eq!(out.error, 0);

        let mut get_body = GetxattrIn::default().as_slice().to_vec();
        get_body.extend_from_slice(b"user.foo.bar\0");
        let (res, out) = dispatch(&s, Opcode::Getxattr, &get_body);
        assert!(res.is_ok());
        assert_eq!(out.error, 0);

        let (res, out) = dispatch(&s, Opcode::Removexattr, b"user.foo.bar\0");
        assert!(res.is_ok());
        assert_eq!(out.error, 0);
        assert_eq!(s.fs.xattrs.lock().unwrap().len(), 3);
    }

    #[test]
    fn copyfilerange_rejects_u32_overflow_instead_of_truncating() {
        let s = make_server();
        s.fs.copy_return
            .store(u64::from(u32::MAX) + 1, Ordering::Relaxed);
        let body = CopyfilerangeIn {
            fh_in: 1,
            off_in: 0,
            nodeid_out: 2,
            fh_out: 2,
            off_out: 0,
            len: u64::from(u32::MAX) + 1,
            flags: 0,
        };
        let (res, out) = dispatch(&s, Opcode::CopyFileRange, body.as_slice());
        assert_eq!(res.unwrap(), size_of::<OutHeader>());
        assert_eq!(
            out.error,
            -linux_error(io::Error::from_raw_os_error(libc::EOVERFLOW))
                .raw_os_error()
                .unwrap()
        );
    }

    #[test]
    fn variable_length_opcodes_reject_oversized_or_truncated_lengths_without_oom() {
        let mem = GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 0x10000)]).unwrap();
        let exit_code = Arc::new(AtomicI32::new(0));
        let shm = Some(VirtioShmRegion {
            host_addr: 0,
            guest_addr: 0x1000_0000,
            size: 0x10000,
        });

        let dispatch_raw =
            |s: &Server<MockFs>, opcode: Opcode, claimed_len: u32, body: &[u8]| -> Result<usize> {
                let actual_len = (size_of::<InHeader>() + body.len()) as u32;
                let header = InHeader {
                    len: claimed_len,
                    opcode: opcode as u32,
                    unique: 99,
                    nodeid: 1,
                    ..Default::default()
                };
                mem.write_obj(header, GuestAddress(0x1000)).unwrap();
                mem.write_slice(body, GuestAddress(0x1000 + size_of::<InHeader>() as u64))
                    .unwrap();
                let r = Reader::from_guest_buffers(&mem, [(GuestAddress(0x1000), actual_len)])
                    .unwrap();
                let w = Writer::from_guest_buffers(&mem, [(GuestAddress(0x4000), 0x1000)]).unwrap();
                s.handle_message(
                    r,
                    w,
                    false,
                    &shm,
                    &exit_code,
                    #[cfg(target_os = "macos")]
                    &None,
                )
            };

        // Claimed in_header.len larger than available descriptor bytes across all 12 buffer ops.
        for (op, prefix) in [
            (Opcode::Lookup, &[][..]),
            (Opcode::Symlink, &[][..]),
            (Opcode::Mknod, MknodIn::default().as_slice()),
            (Opcode::Mkdir, MkdirIn::default().as_slice()),
            (Opcode::Unlink, &[][..]),
            (Opcode::Rmdir, &[][..]),
            (Opcode::Rename, RenameIn { newdir: 1 }.as_slice()),
            (
                Opcode::Rename2,
                Rename2In {
                    newdir: 1,
                    flags: 0,
                    padding: 0,
                }
                .as_slice(),
            ),
            (Opcode::Link, LinkIn { oldnodeid: 2 }.as_slice()),
            (Opcode::Setxattr, SetxattrIn { size: 4, flags: 0 }.as_slice()),
            (Opcode::Getxattr, GetxattrIn { size: 64, padding: 0 }.as_slice()),
            (Opcode::Removexattr, &[][..]),
            (Opcode::Create, CreateIn::default().as_slice()),
        ] {
            let s = make_server();
            let claimed = (size_of::<InHeader>() + prefix.len() + 65536) as u32;
            let res = dispatch_raw(&s, op, claimed, prefix);
            assert!(
                matches!(res, Err(Error::DecodeMessage(_))),
                "{op:?} unexpectedly returned {res:?}"
            );
            assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);
        }

        // Over-cap length even when descriptor has enough bytes (e.g., > MAX_NAME_BUF).
        let s = make_server();
        let big_name = vec![b'a'; MAX_NAME_BUF + 1];
        let res = dispatch_raw(
            &s,
            Opcode::Lookup,
            (size_of::<InHeader>() + big_name.len()) as u32,
            &big_name,
        );
        assert!(matches!(res, Err(Error::InvalidHeaderLength)));

        // Setxattr with size > MAX_BUFFER_SIZE must fail before allocating name+value.
        let s = make_server();
        let sx = SetxattrIn {
            size: MAX_BUFFER_SIZE + 1,
            flags: 0,
        };
        let res = dispatch_raw(
            &s,
            Opcode::Setxattr,
            (size_of::<InHeader>() + size_of::<SetxattrIn>()) as u32,
            sx.as_slice(),
        );
        assert!(res.is_ok());

        // BatchForget with huge count in a small descriptor must not allocate Vec::with_capacity(65536).
        let s = make_server();
        let bf = BatchForgetIn {
            count: 65536,
            dummy: 0,
        };
        let res = dispatch_raw(
            &s,
            Opcode::BatchForget,
            (size_of::<InHeader>() + size_of::<BatchForgetIn>()) as u32,
            bf.as_slice(),
        );
        assert!(matches!(res, Err(Error::DecodeMessage(_))));

        // Removemapping with huge count in a small descriptor must not allocate.
        let s = make_server();
        let rm = RemovemappingIn { count: 65536 };
        let res = dispatch_raw(
            &s,
            Opcode::RemoveMapping,
            (size_of::<InHeader>() + size_of::<RemovemappingIn>()) as u32,
            rm.as_slice(),
        );
        assert!(matches!(res, Err(Error::DecodeMessage(_))));
    }

    #[test]
    fn read_and_readdir_reject_short_writer_without_panicking() {
        let mem = GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 0x10000)]).unwrap();
        let exit_code = Arc::new(AtomicI32::new(0));
        let s = make_server();

        for wlen in [0u32, 8, 15] {
            for (op, body) in [
                (
                    Opcode::Read,
                    ReadIn {
                        fh: 1,
                        offset: 0,
                        size: 64,
                        ..Default::default()
                    }
                    .as_slice()
                    .to_vec(),
                ),
                (
                    Opcode::Readdir,
                    ReadIn {
                        fh: 1,
                        offset: 0,
                        size: wlen,
                        ..Default::default()
                    }
                    .as_slice()
                    .to_vec(),
                ),
                (
                    Opcode::Readdirplus,
                    ReadIn {
                        fh: 1,
                        offset: 0,
                        size: wlen,
                        ..Default::default()
                    }
                    .as_slice()
                    .to_vec(),
                ),
            ] {
                let req_len = (size_of::<InHeader>() + body.len()) as u32;
                let header = InHeader {
                    len: req_len,
                    opcode: op as u32,
                    unique: 7,
                    nodeid: 1,
                    ..Default::default()
                };
                mem.write_obj(header, GuestAddress(0x1000)).unwrap();
                mem.write_slice(&body, GuestAddress(0x1000 + size_of::<InHeader>() as u64))
                    .unwrap();
                let r = Reader::from_guest_buffers(&mem, [(GuestAddress(0x1000), req_len)])
                    .unwrap();
                let w = Writer::from_guest_buffers(&mem, [(GuestAddress(0x4000), wlen)]).unwrap();
                let res = s.handle_message(
                    r,
                    w,
                    false,
                    &None,
                    &exit_code,
                    #[cfg(target_os = "macos")]
                    &None,
                );
                assert!(
                    matches!(res, Err(Error::QueueWriter(_))),
                    "{op:?} wlen={wlen} returned {res:?}"
                );
            }
        }
    }

    #[test]
    fn get_extensions_rejects_oversized_extension_and_supgroups_without_panicking() {
        let ext = ExtHeader {
            size: 1024,
            ext_type: 1,
        };
        let res = get_extensions(FsOptions::SECURITY_CTX, 0, ext.as_slice());
        assert!(matches!(res, Err(Error::InvalidHeaderLength)));

        let sup = ExtHeader {
            size: size_of::<ExtHeader>() as u32,
            ext_type: 2,
        };
        let res = get_extensions(FsOptions::CREATE_SUPP_GROUP, 0, sup.as_slice());
        assert!(matches!(res, Err(Error::DecodeMessage(_))));
    }

    #[test]
    fn fallocate_setupmapping_removemapping_and_setattr_reject_overflow_without_panicking() {
        let mem = GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 0x10000)]).unwrap();
        let exit_code = Arc::new(AtomicI32::new(0));
        let shm = Some(VirtioShmRegion {
            host_addr: 0x1_0000_0000,
            guest_addr: 0x2_0000_0000,
            size: 0x10000,
        });

        let dispatch_with_shm = |s: &Server<MockFs>, opcode: Opcode, body: &[u8]| -> (Result<usize>, OutHeader) {
            let req_len = (size_of::<InHeader>() + body.len()) as u32;
            let header = InHeader {
                len: req_len,
                opcode: opcode as u32,
                unique: 77,
                nodeid: 1,
                ..Default::default()
            };
            mem.write_obj(header, GuestAddress(0x1000)).unwrap();
            mem.write_slice(body, GuestAddress(0x1000 + size_of::<InHeader>() as u64))
                .unwrap();
            let r = Reader::from_guest_buffers(&mem, [(GuestAddress(0x1000), req_len)]).unwrap();
            let w = Writer::from_guest_buffers(&mem, [(GuestAddress(0x4000), 0x1000)]).unwrap();
            let res = s.handle_message(
                r,
                w,
                false,
                &shm,
                &exit_code,
                #[cfg(target_os = "macos")]
                &None,
            );
            let out: OutHeader = mem.read_obj(GuestAddress(0x4000)).unwrap();
            (res, out)
        };

        let expected_eoverflow = -linux_error(io::Error::from_raw_os_error(libc::EOVERFLOW))
            .raw_os_error()
            .unwrap();
        let expected_einval = -einval().raw_os_error().unwrap();

        // Fallocate u64 overflow and i64::MAX overflow
        for (offset, length) in [(u64::MAX, 1u64), (i64::MAX as u64, 1u64)] {
            let s = make_server();
            let body = FallocateIn {
                fh: 1,
                offset,
                length,
                mode: 0,
                padding: 0,
            };
            let (res, out) = dispatch_with_shm(&s, Opcode::Fallocate, body.as_slice());
            assert_eq!(res.unwrap(), size_of::<OutHeader>());
            assert_eq!(out.error, expected_eoverflow);
            assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);
        }

        // SetupMapping moffset+len u64 overflow and > shm_size
        for (moffset, len) in [(u64::MAX - 0x1000, 0x2000u64), (0x10000, 0x1000)] {
            let s = make_server();
            let body = SetupmappingIn {
                fh: 1,
                foffset: 0,
                len,
                flags: 0,
                moffset,
            };
            let (res, out) = dispatch_with_shm(&s, Opcode::SetupMapping, body.as_slice());
            assert_eq!(res.unwrap(), size_of::<OutHeader>());
            assert_eq!(out.error, expected_einval);
            assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);
        }

        // RemoveMapping moffset+len u64 overflow and > shm_size
        for (moffset, len) in [(u64::MAX - 0x1000, 0x2000u64), (0x10000, 0x1000)] {
            let s = make_server();
            let mut body = RemovemappingIn { count: 1 }.as_slice().to_vec();
            body.extend_from_slice(RemovemappingOne { moffset, len }.as_slice());
            let (res, out) = dispatch_with_shm(&s, Opcode::RemoveMapping, &body);
            assert_eq!(res.unwrap(), size_of::<OutHeader>());
            assert_eq!(out.error, expected_einval);
            assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);
        }

        // Setattr with out-of-range mode on macOS must fail cleanly without panicking.
        #[cfg(target_os = "macos")]
        {
            let s = make_server();
            let body = SetattrIn {
                valid: SetattrValid::MODE.bits(),
                mode: u32::from(u16::MAX) + 1,
                ..Default::default()
            };
            let (res, out) = dispatch_with_shm(&s, Opcode::Setattr, body.as_slice());
            assert_eq!(res.unwrap(), size_of::<OutHeader>());
            assert_eq!(out.error, expected_einval);
            assert_eq!(s.fs.calls.load(Ordering::Relaxed), 0);
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn forget_batch_forget_and_destroy_clear_sync_policy_only_on_eviction() {
        use super::super::inode_alloc::InodeAllocator;
        use super::super::macos::passthrough::{Config, PassthroughFs};
        use super::super::sync_policy::{Boundaries, Peek, Route};

        struct TmpDir(std::path::PathBuf);
        impl TmpDir {
            fn new() -> Self {
                let p = std::env::temp_dir().join(format!(
                    "libkrun-server-policy-{}-{}",
                    std::process::id(),
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_nanos()
                ));
                std::fs::create_dir_all(&p).unwrap();
                Self(p)
            }
        }
        impl Drop for TmpDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        struct FakeBounds;
        impl Boundaries for FakeBounds {
            fn is_safe_dev(&self, dev: u64) -> bool {
                dev != 999
            }
            fn is_boundary_parent(&self, _dev: u64, _ino: u64) -> bool {
                false
            }
            fn is_unsafe_mountpoint(&self, _dev: u64, _ino: u64, _name: &[u8]) -> bool {
                false
            }
        }

        let dir = TmpDir::new();
        let lib = dir.0.join("Library");
        let cloud = lib.join("CloudStorage");
        std::fs::create_dir_all(&cloud).unwrap();
        std::fs::write(cloud.join("doc1"), b"1").unwrap();
        std::fs::write(cloud.join("doc2"), b"2").unwrap();

        let cfg = Config {
            root_dir: dir.0.to_str().unwrap().to_string(),
            ..Default::default()
        };
        let fs = PassthroughFs::new(cfg, Arc::new(InodeAllocator::new())).unwrap();
        let policy = Arc::new(SyncPolicy::new(Arc::new(FakeBounds)));
        let s = Server::with_policy(fs, Arc::clone(&policy));

        let mem = GuestMemoryMmap::<()>::from_ranges(&[(GuestAddress(0x1000), 0x10000)]).unwrap();
        let exit_code = Arc::new(AtomicI32::new(0));
        let dispatch = |opcode: Opcode, nodeid: u64, body: &[u8]| {
            let req_len = (size_of::<InHeader>() + body.len()) as u32;
            let header = InHeader {
                len: req_len,
                opcode: opcode as u32,
                unique: 1,
                nodeid,
                ..Default::default()
            };
            mem.write_obj(header, GuestAddress(0x1000)).unwrap();
            mem.write_slice(body, GuestAddress(0x1000 + size_of::<InHeader>() as u64))
                .unwrap();
            let r = Reader::from_guest_buffers(&mem, [(GuestAddress(0x1000), req_len)]).unwrap();
            let w = Writer::from_guest_buffers(&mem, [(GuestAddress(0x4000), 0x1000)]).unwrap();
            s.handle_message(r, w, false, &None, &exit_code, &None)
                .unwrap();
            let out: OutHeader = mem.read_obj(GuestAddress(0x4000)).unwrap();
            let entry: EntryOut = mem
                .read_obj(GuestAddress(0x4000 + size_of::<OutHeader>() as u64))
                .unwrap();
            (out, entry)
        };

        // Init
        let init_in = InitInCompat {
            major: KERNEL_VERSION,
            minor: KERNEL_MINOR_VERSION,
            ..Default::default()
        };
        dispatch(Opcode::Init, 0, init_in.as_slice());

        let (_, lib_e) = dispatch(Opcode::Lookup, ROOT_ID, b"Library\0");
        let (_, cloud_e) = dispatch(Opcode::Lookup, lib_e.nodeid, b"CloudStorage\0");
        let (_, doc1_e) = dispatch(Opcode::Lookup, cloud_e.nodeid, b"doc1\0");
        // Look up doc1 twice so refcount == 2.
        let (_, doc1_e2) = dispatch(Opcode::Lookup, cloud_e.nodeid, b"doc1\0");
        assert_eq!(doc1_e.nodeid, doc1_e2.nodeid);
        let (_, doc2_e) = dispatch(Opcode::Lookup, cloud_e.nodeid, b"doc2\0");

        let peek_open = |nodeid: u64| Peek {
            opcode: Opcode::Open as u32,
            nodeid,
            io_size: 0,
            name: None,
        };
        assert_eq!(policy.route(&peek_open(doc1_e.nodeid)), Route::Async);
        assert_eq!(policy.route(&peek_open(doc2_e.nodeid)), Route::Async);

        // Partial forget (refcount 2 -> 1) MUST NOT clear policy for doc1.
        dispatch(
            Opcode::Forget,
            doc1_e.nodeid,
            ForgetIn { nlookup: 1 }.as_slice(),
        );
        assert_eq!(policy.route(&peek_open(doc1_e.nodeid)), Route::Async);

        // Final forget (refcount 1 -> 0) evicts doc1 and clears its policy.
        dispatch(
            Opcode::Forget,
            doc1_e.nodeid,
            ForgetIn { nlookup: 1 }.as_slice(),
        );
        assert_eq!(policy.route(&peek_open(doc1_e.nodeid)), Route::BoundedOpen);

        // Batch forget evicts doc2.
        let mut bf = BatchForgetIn { count: 1, dummy: 0 }.as_slice().to_vec();
        bf.extend_from_slice(
            ForgetOne {
                nodeid: doc2_e.nodeid,
                nlookup: 1,
            }
            .as_slice(),
        );
        dispatch(Opcode::BatchForget, 0, &bf);
        assert_eq!(policy.route(&peek_open(doc2_e.nodeid)), Route::BoundedOpen);

        // Destroy clears remaining flagged nodes (e.g. cloud_e).
        assert_eq!(policy.route(&peek_open(cloud_e.nodeid)), Route::Async);
        dispatch(Opcode::Destroy, 0, &[]);
        assert_eq!(policy.route(&peek_open(cloud_e.nodeid)), Route::BoundedOpen);
    }
}
