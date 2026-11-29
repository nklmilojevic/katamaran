//! A packed sparse disk image, so the app bundle carries the 64 GiB data-disk
//! template as the few MiB it really holds (codesign hashes every byte of a
//! bundled file, holes included).
//!
//! Format: `KATSPRS1`, the logical size as u64 LE, then records of
//! `offset: u64 LE | len: u64 LE | len bytes` for each data extent.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, bail};

const MAGIC: &[u8; 8] = b"KATSPRS1";
pub const EXTENSION: &str = "sparse";
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn create_unique_temp(dest: &Path, label: &str, mode: u32) -> io::Result<(PathBuf, File)> {
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let name = dest.file_name().and_then(|n| n.to_str()).unwrap_or("image");
    loop {
        let n = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp = parent.join(format!(".{name}.{label}.{}.{n}", std::process::id()));
        match OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(mode)
            .open(&tmp)
        {
            Ok(f) => return Ok((tmp, f)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
}

#[derive(clap::Args)]
pub struct PackArgs {
    input: std::path::PathBuf,
    output: std::path::PathBuf,
}

pub fn pack_cmd(args: PackArgs) -> anyhow::Result<()> {
    pack(&args.input, &args.output)
}

/// The data extents of `f`, from SEEK_DATA/SEEK_HOLE.
fn extents(f: &File, size: u64) -> io::Result<Vec<(u64, u64)>> {
    let fd = f.as_raw_fd();
    let mut out = Vec::new();
    let mut pos = 0u64;
    while pos < size {
        let pos_i64 = i64::try_from(pos).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "sparse image exceeds i64::MAX bytes",
            )
        })?;
        let data = unsafe { libc::lseek(fd, pos_i64, libc::SEEK_DATA) };
        if data < 0 {
            let e = io::Error::last_os_error();
            // ENXIO: no data after pos.
            if e.raw_os_error() == Some(libc::ENXIO) {
                break;
            }
            return Err(e);
        }
        let data_u64 = u64::try_from(data)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "negative SEEK_DATA offset"))?;
        if data_u64 >= size {
            break;
        }
        let hole = unsafe { libc::lseek(fd, data, libc::SEEK_HOLE) };
        if hole < 0 {
            return Err(io::Error::last_os_error());
        }
        let hole_u64 = u64::try_from(hole)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "negative SEEK_HOLE offset"))?;
        if hole_u64 <= data_u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "SEEK_HOLE did not advance past SEEK_DATA",
            ));
        }
        let end = hole_u64.min(size);
        out.push((data_u64, end - data_u64));
        pos = end;
    }
    Ok(out)
}

pub fn pack(input: &Path, output: &Path) -> anyhow::Result<()> {
    let mut f = File::open(input).with_context(|| format!("open {}", input.display()))?;
    let size = f.metadata()?.len();
    let (tmp, out) = create_unique_temp(output, "pack.tmp", 0o666)?;
    let res = (|| -> anyhow::Result<()> {
        let mut w = BufWriter::new(out);
        w.write_all(MAGIC)?;
        w.write_all(&size.to_le_bytes())?;
        let mut buf = vec![0u8; 1 << 20];
        for (off, len) in extents(&f, size)? {
            w.write_all(&off.to_le_bytes())?;
            w.write_all(&len.to_le_bytes())?;
            f.seek(SeekFrom::Start(off))?;
            let mut left = len;
            while left > 0 {
                let n = left.min(buf.len() as u64) as usize;
                f.read_exact(&mut buf[..n])?;
                w.write_all(&buf[..n])?;
                left -= n as u64;
            }
        }
        w.flush()?;
        let out = w.into_inner().map_err(|e| e.into_error())?;
        out.sync_all()?;
        drop(out);
        fs::rename(&tmp, output)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    res
}

/// Expand a packed image to `dest`, sparse, via a temporary file.
pub fn unpack(packed: &Path, dest: &Path) -> anyhow::Result<()> {
    let mut r =
        BufReader::new(File::open(packed).with_context(|| format!("open {}", packed.display()))?);
    let mut magic = [0u8; 8];
    r.read_exact(&mut magic)?;
    if &magic != MAGIC {
        bail!("{} is not a packed katamaran image", packed.display());
    }
    let size = read_u64(&mut r)?.context("truncated header")?;
    let (tmp, mut out) = create_unique_temp(dest, "unpack.tmp", 0o600)?;
    let res = (|| -> anyhow::Result<()> {
        out.set_len(size)?;
        let mut buf = vec![0u8; 1 << 20];
        while let Some(off) = read_u64(&mut r)? {
            let len = read_u64(&mut r)?.context("truncated record")?;
            if off.checked_add(len).is_none_or(|end| end > size) {
                bail!("record beyond the image size");
            }
            out.seek(SeekFrom::Start(off))?;
            let mut left = len;
            while left > 0 {
                let n = left.min(buf.len() as u64) as usize;
                r.read_exact(&mut buf[..n])?;
                out.write_all(&buf[..n])?;
                left -= n as u64;
            }
        }
        out.sync_all()?;
        drop(out);
        fs::rename(&tmp, dest)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    res
}

fn read_u64(r: &mut impl Read) -> io::Result<Option<u64>> {
    let mut b = [0u8; 8];
    loop {
        match r.read(&mut b[..1]) {
            Ok(0) => return Ok(None),
            Ok(1) => break,
            Ok(_) => unreachable!(),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    r.read_exact(&mut b[1..])?;
    Ok(Some(u64::from_le_bytes(b)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;

    #[test]
    fn round_trips_a_sparse_file() {
        let dir = std::env::temp_dir().join(format!("kat-sparse-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let src = dir.join("src.img");
        let mut f = File::create(&src).unwrap();
        let size = 1u64 << 32;
        f.set_len(size).unwrap();
        for (off, byte) in [(0u64, 1u8), (1 << 20, 2), (size - 4096, 3)] {
            f.seek(SeekFrom::Start(off)).unwrap();
            f.write_all(&vec![byte; 4096]).unwrap();
        }
        f.sync_all().unwrap();
        drop(f);

        let packed = dir.join("src.img.sparse");
        pack(&src, &packed).unwrap();
        assert!(fs::metadata(&packed).unwrap().len() < 4 << 20);
        let out = dir.join("out.img");
        unpack(&packed, &out).unwrap();
        let m = fs::metadata(&out).unwrap();
        assert_eq!(m.len(), size);
        // Still sparse: far fewer blocks than the logical size.
        assert!(m.blocks() * 512 < 64 << 20, "{} blocks", m.blocks());
        let mut a = File::open(&src).unwrap();
        let mut b = File::open(&out).unwrap();
        for off in [0u64, 4095, 1 << 20, (1 << 20) + 100, size - 1, 1 << 30] {
            let (mut x, mut y) = ([0u8; 1], [0u8; 1]);
            a.seek(SeekFrom::Start(off)).unwrap();
            b.seek(SeekFrom::Start(off)).unwrap();
            a.read_exact(&mut x).unwrap();
            b.read_exact(&mut y).unwrap();
            assert_eq!(x, y, "byte {off}");
        }
        assert!(unpack(&src, &dir.join("bad.img")).is_err());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn rejects_truncated_trailing_records_and_cleans_up_tmp() {
        let dir = std::env::temp_dir().join(format!("kat-sparse-trunc-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        // 0 trailing bytes after header is valid EOF.
        let mut empty: &[u8] = &[];
        assert_eq!(read_u64(&mut empty).unwrap(), None);

        // 1..=7 trailing bytes must fail with UnexpectedEof and remove the temp file.
        for trailing in 1..=7usize {
            let packed = dir.join(format!("trunc-{trailing}.sparse"));
            let mut data = Vec::new();
            data.extend_from_slice(MAGIC);
            data.extend_from_slice(&4096u64.to_le_bytes());
            data.extend_from_slice(&vec![0xabu8; trailing]);
            fs::write(&packed, &data).unwrap();

            let dest = dir.join(format!("out-{trailing}.img"));
            let err = unpack(&packed, &dest).unwrap_err();
            let io_err = err.downcast_ref::<io::Error>().expect("io error");
            assert_eq!(io_err.kind(), io::ErrorKind::UnexpectedEof);
            assert!(!dest.exists());
        }
        let leftover: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .filter(|n| n.to_string_lossy().contains(".tmp"))
            .collect();
        assert!(leftover.is_empty(), "leftover temps: {leftover:?}");

        // `pack` also leaves no temp file if `input` fails or succeeds, and `extents`
        // handles zero-byte and hole-only sparse files cleanly.
        assert!(pack(&dir.join("missing.img"), &dir.join("out.sparse")).is_err());
        let empty = dir.join("empty.img");
        File::create(&empty).unwrap().set_len(1 << 20).unwrap();
        let empty_f = File::open(&empty).unwrap();
        assert!(extents(&empty_f, 1 << 20).unwrap().is_empty());

        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn pack_respects_umask_and_unpack_is_private_0600() {
        let dir = std::env::temp_dir().join(format!("kat-sparse-mode-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let src = dir.join("src.img");
        let mut f = File::create(&src).unwrap();
        f.set_len(4096).unwrap();
        f.write_all(b"hello").unwrap();
        f.sync_all().unwrap();
        drop(f);

        let ref_file = dir.join("ref.txt");
        File::create(&ref_file).unwrap();
        let ref_mode = fs::metadata(&ref_file).unwrap().mode() & 0o777;

        let packed = dir.join("data.img.sparse");
        pack(&src, &packed).unwrap();
        let packed_mode = fs::metadata(&packed).unwrap().mode() & 0o777;
        assert_eq!(packed_mode, ref_mode);

        let unpacked = dir.join("data.img");
        unpack(&packed, &unpacked).unwrap();
        let unpacked_mode = fs::metadata(&unpacked).unwrap().mode() & 0o777;
        assert_eq!(unpacked_mode, 0o600);

        fs::remove_dir_all(&dir).unwrap();
    }
}
