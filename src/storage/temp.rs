//! Files on their way to becoming objects.

use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use bytes::Bytes;
use futures::{Stream, StreamExt};
use md5::{Digest, Md5};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;

use super::{Error, Result, Storage, tempfile_name};

pub(super) const BUCKET_TEMP_DIR: &str = ".shelfgate.tmp";

/// A client that sends nothing for this long is gone.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// A temporary path that is deleted unless it is moved into place.
#[derive(Debug)]
pub(super) struct TempPath(Option<PathBuf>);

impl TempPath {
    pub fn new(dir: &Path) -> Self {
        Self(Some(dir.join(tempfile_name("tmp"))))
    }

    /// Takes over an existing file.
    pub fn adopt(path: PathBuf) -> Self {
        Self(Some(path))
    }

    pub fn path(&self) -> &Path {
        self.0.as_deref().expect("only persist() takes the path")
    }

    pub fn persist(mut self, target: &Path) -> io::Result<()> {
        fs::rename(self.path(), target)?;
        self.0 = None;
        Ok(())
    }
}

impl Drop for TempPath {
    fn drop(&mut self) {
        if let Some(path) = &self.0 {
            let _ = fs::remove_file(path);
        }
    }
}

/// Bytes that are safely on disk but not yet visible as an object.
#[derive(Debug)]
pub struct Written {
    pub(super) temp: TempPath,
    pub size: u64,
    pub md5: [u8; 16],
    pub crc32c: u32,
}

/// Checksums a client expects its data to have.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct Digests {
    pub md5: Option<[u8; 16]>,
    pub crc32c: Option<u32>,
}

impl Digests {
    pub fn verify(&self, written: &Written) -> Result<()> {
        let matches =
            self.md5.is_none_or(|d| d == written.md5) && self.crc32c.is_none_or(|c| c == written.crc32c);
        if matches { Ok(()) } else { Err(Error::BadDigest) }
    }
}

/// A part of a file: start and end offset.
pub type Range = std::ops::Range<u64>;

impl Storage {
    /// Uploads are staged inside the bucket because buckets may be separate mounts.
    pub(super) fn bucket_temp_dir(&self, bucket: &str) -> Result<PathBuf> {
        let dir = self.bucket_dir(bucket)?.join(BUCKET_TEMP_DIR);
        match fs::create_dir(&dir) {
            Err(e) if e.kind() != io::ErrorKind::AlreadyExists => Err(e.into()),
            // Not through a symlink, which could lead anywhere.
            Err(_) if !dir.symlink_metadata()?.is_dir() => {
                Err(io::Error::from(io::ErrorKind::NotADirectory).into())
            }
            _ => Ok(dir),
        }
    }

    /// Stores a request body in `bucket`, ready to be committed.
    /// `observe` sees every chunk, for protocol-specific checksums.
    pub async fn receive<S, E>(&self, bucket: &str, body: S, observe: impl FnMut(&[u8])) -> Result<Written>
    where
        S: Stream<Item = Result<Bytes, E>> + Unpin,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        receive_into(&self.bucket_temp_dir(bucket)?, body, observe).await
    }
}

pub(super) async fn receive_into<S, E>(dir: &Path, body: S, mut observe: impl FnMut(&[u8])) -> Result<Written>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let temp = TempPath::new(dir);
    let mut file = tokio::fs::File::create_new(temp.path()).await?;
    let (mut md5, mut crc) = (Md5::new(), 0);
    let size = drain(body, &mut file, |chunk| {
        md5.update(chunk);
        crc = crc32c::crc32c_append(crc, chunk);
        observe(chunk);
    })
    .await?;
    file.sync_all().await?;
    Ok(Written { temp, size, md5: md5.finalize().into(), crc32c: crc })
}

/// Copies a body into a file and returns the number of bytes.
pub(super) async fn drain<S, E>(
    mut body: S,
    file: &mut tokio::fs::File,
    mut observe: impl FnMut(&[u8]),
) -> Result<u64>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    // Every write to a tokio file is a round trip to another thread, so batch small chunks.
    let mut file = tokio::io::BufWriter::with_capacity(256 * 1024, file);
    let mut size = 0;
    let result = loop {
        match tokio::time::timeout(IDLE_TIMEOUT, body.next()).await {
            Err(_) => break Err(Error::BodyTimeout),
            Ok(None) => break Ok(size),
            Ok(Some(Err(e))) => break Err(Error::Body(e.into())),
            Ok(Some(Ok(chunk))) => {
                observe(&chunk);
                file.write_all(&chunk).await?;
                size += chunk.len() as u64;
            }
        }
    };
    // Also on failure: a resumable upload continues from what arrived.
    file.flush().await?;
    result
}

/// Concatenates pieces of existing files into a new temporary file.
/// The MD5 is all zeroes unless `want_md5` is set.
pub(super) fn assemble(
    dir: &Path,
    sources: Vec<(File, Range)>,
    want_md5: bool,
    mut observe: impl FnMut(&[u8]),
) -> Result<Written> {
    let temp = TempPath::new(dir);
    let mut out = File::create_new(temp.path())?;
    let (mut md5, mut crc, mut size) = (Md5::new(), 0, 0);
    let mut buffer = vec![0; 1024 * 1024];
    for (mut file, range) in sources {
        file.seek(SeekFrom::Start(range.start))?;
        let mut left = range.end - range.start;
        while left > 0 {
            let want = buffer.len().min(usize::try_from(left).unwrap_or(usize::MAX));
            let n = file.read(&mut buffer[..want])?;
            if n == 0 {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
            }
            out.write_all(&buffer[..n])?;
            crc = crc32c::crc32c_append(crc, &buffer[..n]);
            observe(&buffer[..n]);
            if want_md5 {
                md5.update(&buffer[..n]);
            }
            left -= n as u64;
            size += n as u64;
        }
    }
    out.sync_all()?;
    let md5 = if want_md5 { md5.finalize().into() } else { [0; 16] };
    Ok(Written { temp, size, md5, crc32c: crc })
}

/// MD5 of each consecutive piece of a file, and the CRC32C of all of them.
pub(super) fn hash_ranges(file: &mut File, sizes: &[u64]) -> io::Result<(Vec<[u8; 16]>, u32)> {
    let mut buffer = vec![0; 1024 * 1024];
    let mut crc = 0;
    let mut digests = Vec::with_capacity(sizes.len());
    for size in sizes {
        let mut md5 = Md5::new();
        let mut piece = Read::by_ref(file).take(*size);
        loop {
            let n = piece.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            md5.update(&buffer[..n]);
            crc = crc32c::crc32c_append(crc, &buffer[..n]);
        }
        digests.push(md5.finalize().into());
    }
    Ok((digests, crc))
}
