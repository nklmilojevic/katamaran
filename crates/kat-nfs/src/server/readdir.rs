//! Paged READDIR and READDIRPLUS implementation and bounded listing cache.

use std::collections::HashMap;
use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::Server;
use super::proto::*;
use crate::fsops;
use crate::nodes::{HANDLE_LEN, Id, Kind, VDir, VFile};
use crate::rpc::Cred;
use crate::xdr::Writer;

/// Listings kept for paged READDIR(PLUS) calls.
pub(super) const MAX_LISTINGS: usize = 64;
pub(super) const MAX_LISTING_ENTRIES: usize = 250_000;
pub(super) const LISTING_TTL: Duration = Duration::from_secs(120);

pub(super) type Names = Arc<[Vec<u8>]>;

pub(super) struct Listing {
    pub(super) names: Names,
    pub(super) at: Instant,
}

fn prune_listings(listings: &mut HashMap<(Id, u64), Listing>, now: Instant) {
    listings.retain(|_, l| now.saturating_duration_since(l.at) < LISTING_TTL);
}

impl Server {
    /// All names in a directory, `.` and `..` first. Paged calls reuse the
    /// listing their verifier names, so a page boundary never skips or
    /// repeats an entry while the directory changes.
    fn listing(&self, dir: Id, cookie: u64, verf: u64) -> R<(u64, Names, bool)> {
        if cookie != 0 {
            let mut listings = self.listings.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            prune_listings(&mut listings, now);
            let Some(l) = listings.get_mut(&(dir, verf)) else {
                return Err(BAD_COOKIE);
            };
            if usize::try_from(cookie).is_ok_and(|c| c <= l.names.len()) {
                l.at = now;
                return Ok((verf, Arc::clone(&l.names), true));
            }
            return Err(BAD_COOKIE);
        }
        let mut names = vec![b".".to_vec(), b"..".to_vec()];
        match self.kind(dir)? {
            Kind::Virtual(v) => {
                names.extend(v.subdirs().iter().map(|(n, _)| n.as_bytes().to_vec()));
                names.extend(
                    VFile::in_dir(v)
                        .iter()
                        .map(|f| f.name().as_bytes().to_vec()),
                );
                let anchors = self.layout.anchors(v);
                if matches!(v, VDir::Volumes | VDir::Containers | VDir::Machines) {
                    let mut nodes = self.lock_nodes();
                    if v == VDir::Containers {
                        nodes.prune_dead_containers();
                    }
                    nodes.retain_anchors(v, &anchors);
                }
                names.extend(anchors.into_iter().map(|k| k.name().as_bytes().to_vec()));
            }
            _ => {
                let r = self.real(dir)?;
                if !r.st.is_dir() {
                    return Err(NOTDIR);
                }
                let d = r.loc.dir().map_err(walk_err)?;
                if !fsops::is_pseudo_fs(&d) {
                    names.extend(fsops::list(&d).map_err(st_err)?);
                }
            }
        }
        let names: Arc<[Vec<u8>]> = Arc::from(names);
        let verf = {
            let mut n = self.next_listing.lock().unwrap_or_else(|e| e.into_inner());
            *n += 1;
            self.verf ^ *n
        };
        Ok((verf, names, false))
    }

    fn cache_listing(&self, dir: Id, verf: u64, names: Names) {
        let mut listings = self.listings.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        prune_listings(&mut listings, now);
        let mut total_entries: usize = listings.values().map(|l| l.names.len()).sum();
        while listings.len() >= MAX_LISTINGS
            || (total_entries.saturating_add(names.len()) > MAX_LISTING_ENTRIES
                && !listings.is_empty())
        {
            let Some(oldest) = listings.iter().min_by_key(|(_, l)| l.at).map(|(k, _)| *k) else {
                break;
            };
            if let Some(removed) = listings.remove(&oldest) {
                total_entries = total_entries.saturating_sub(removed.names.len());
            }
        }
        listings.insert((dir, verf), Listing { names, at: now });
    }

    /// One entry of a listing: its node, handle, and attributes. `Ok(None)` if
    /// it went away since the listing was read; `Err(STALE)` if `dir` went stale.
    pub(super) fn entry(
        &self,
        dir: Id,
        d: Option<&OwnedFd>,
        name: &[u8],
        cred: Cred,
    ) -> R<Option<(Id, [u8; HANDLE_LEN], Fattr)>> {
        match d {
            Some(d) if name != b"." && name != b".." => {
                let Ok(st) = fsops::statat(d, name) else {
                    return Ok(None);
                };
                let (id, fh) = self
                    .lock_nodes()
                    .child(dir, name, st.file_type(), st.ident(), st.nlink)
                    .ok_or(STALE)?;
                Ok(Some((id, fh, fattr(&st, id, cred))))
            }
            _ => match self.lookup(dir, name, cred) {
                Ok(v) => Ok(Some(v)),
                Err(STALE) => Err(STALE),
                Err(_) => Ok(None),
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn readdir(
        &self,
        dir: Id,
        cookie: u64,
        verf: u64,
        max: u32,
        plus: bool,
        cred: Cred,
        w: &mut Writer,
    ) -> R<()> {
        let max = max.min(MAX_IO);
        let dattr = self.attr(dir, cred)?;
        if dattr.ftype != 2 {
            return Err(NOTDIR);
        }
        let (verf, names, from_cache) = self.listing(dir, cookie, verf)?;
        let d = match self.kind(dir)? {
            Kind::Virtual(_) => None,
            _ => Some(self.real(dir)?.loc.dir().map_err(walk_err)?),
        };
        let mark = w.len();
        w.u32(OK);
        post_op(w, Some(dattr));
        w.u64(verf);
        // Room for the RPC header, the end marker and eof.
        let budget = (max as usize).saturating_sub(w.len() - mark + 32);
        let start = w.len();
        let mut eof = true;
        let mut wrote = 0;
        for (i, name) in names.iter().enumerate().skip(cookie as usize) {
            let Some((_, fh, attr)) = (match self.entry(dir, d.as_ref(), name, cred) {
                Ok(e) => e,
                Err(s) => {
                    w.buf.truncate(mark);
                    if s == STALE {
                        self.listings
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .retain(|(d_id, _), _| *d_id != dir);
                    }
                    return Err(s);
                }
            }) else {
                continue;
            };
            let size = 4
                + 8
                + 4
                + name.len().div_ceil(4) * 4
                + 8
                + if plus { 4 + 84 + 8 + HANDLE_LEN } else { 0 };
            if w.len() - start + size > budget {
                eof = false;
                break;
            }
            w.bool(true).u64(attr.fileid).opaque(name).u64(i as u64 + 1);
            if plus {
                if name == b".." {
                    w.bool(false).bool(false);
                } else {
                    post_op(w, Some(attr));
                    w.bool(true).opaque(&fh);
                }
            }
            wrote += 1;
        }
        if wrote == 0 && !eof {
            w.buf.truncate(mark);
            return Err(TOOSMALL);
        }
        if eof {
            if from_cache {
                self.listings
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&(dir, verf));
            }
        } else if !from_cache {
            self.cache_listing(dir, verf, names);
        }
        w.bool(false).bool(eof);
        Ok(())
    }
}
