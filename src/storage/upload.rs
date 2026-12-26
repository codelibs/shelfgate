//! Uploads that take more than one request: S3 multipart and GCS resumable.
//!
//! Each has a directory `uploads/<id>/` with `upload.json` and either one file
//! per part, named `part-<number>.<md5>.<crc32c>`, or a growing `data` file.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use futures::{Stream, StreamExt, future};
use md5::{Digest, Md5};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncSeekExt;
use uuid::Uuid;

use super::object::{Attrs, Check, ObjectInfo};
use super::sidecar::mtime_ns;
use super::temp::{Digests, Range, Written, assemble, drain, receive_into};
use super::{Error, Result, Storage, blocking, sync_dir, tempfile_name, write};

const INFO_FILE: &str = "upload.json";
const DATA_FILE: &str = "data";
/// Suffix of an upload being completed. Renaming makes completion exclusive.
const COMPLETING: &str = ".completing";
const MIN_PART_SIZE: u64 = 5 * 1024 * 1024;
/// How many completed resumable uploads to remember.
const MAX_FINISHED: usize = 1000;
const MAX_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// The two kinds have different rules for who may continue them, so an ID of
/// one is never accepted as the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UploadKind {
    /// S3: every request is authorized.
    Multipart,
    /// GCS: whoever knows the ID may continue. It must not be shown to anyone else.
    Resumable,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadInfo {
    #[serde(skip)]
    pub id: String,
    pub kind: UploadKind,
    pub bucket: String,
    pub key: String,
    pub started_ns: i64,
    /// GCS: write only if the object has this generation (0: does not exist).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_generation: Option<i64>,
    #[serde(default)]
    pub digests: Digests,
    pub attrs: Attrs,
}

#[derive(Debug, Clone)]
pub struct PartInfo {
    pub number: u32,
    /// Hex MD5.
    pub etag: String,
    pub size: u64,
    pub mtime_ns: i64,
    path: PathBuf,
}

impl Storage {
    pub fn create_upload(
        &self,
        kind: UploadKind,
        bucket: &str,
        key: &str,
        attrs: Attrs,
        if_generation: Option<i64>,
        digests: Digests,
    ) -> Result<UploadInfo> {
        attrs.check_size()?;
        self.locate(bucket, key)?;
        let id = Uuid::new_v4().simple().to_string();
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default();
        let info = UploadInfo {
            id: id.clone(),
            kind,
            bucket: bucket.to_owned(),
            key: key.to_owned(),
            started_ns: i64::try_from(now.as_nanos()).unwrap_or(i64::MAX),
            if_generation,
            digests,
            attrs,
        };
        // Appears all at once, so that there is never an upload without a readable description.
        let staged = self.system_dir("tmp").join(tempfile_name("upload"));
        let create = || {
            fs::create_dir(&staged)?;
            let mut file = File::create_new(staged.join(INFO_FILE))?;
            file.write_all(&serde_json::to_vec(&info)?)?;
            file.sync_all()?;
            sync_dir(&staged)?;
            fs::rename(&staged, self.system_dir("uploads").join(&id))?;
            sync_dir(&self.system_dir("uploads"))
        };
        create().inspect_err(|_| drop(fs::remove_dir_all(&staged)))?;
        Ok(info)
    }

    fn upload(&self, id: &str) -> Result<UploadInfo> {
        let bytes = missing_is(fs::read(self.upload_dir(id)?.join(INFO_FILE)), Error::NoSuchUpload)?;
        let mut info: UploadInfo = serde_json::from_slice(&bytes).map_err(io::Error::from)?;
        info.id = id.to_owned();
        Ok(info)
    }

    /// The multipart upload with this ID, if it belongs to this object.
    pub fn multipart(&self, id: &str, bucket: &str, key: &str) -> Result<UploadInfo> {
        let is_right = |u: &UploadInfo| u.kind == UploadKind::Multipart && u.bucket == bucket && u.key == key;
        Some(self.upload(id)?).filter(is_right).ok_or(Error::NoSuchUpload)
    }

    /// The resumable upload with this ID, if it belongs to this bucket.
    pub fn resumable(&self, id: &str, bucket: &str) -> Result<UploadInfo> {
        let is_right = |u: &UploadInfo| u.kind == UploadKind::Resumable && u.bucket == bucket;
        Some(self.upload(id)?).filter(is_right).ok_or(Error::NoSuchUpload)
    }

    /// Unfinished multipart uploads of a bucket, ordered by key, then start.
    pub fn list_multipart(&self, bucket: &str) -> Result<Vec<UploadInfo>> {
        self.bucket_dir(bucket)?;
        let mut uploads = self.uploads(bucket)?;
        uploads.retain(|u| u.kind == UploadKind::Multipart);
        uploads.sort_by(|a, b| (&a.key, a.started_ns, &a.id).cmp(&(&b.key, b.started_ns, &b.id)));
        Ok(uploads)
    }

    fn uploads(&self, bucket: &str) -> Result<Vec<UploadInfo>> {
        let mut uploads = Vec::new();
        for entry in fs::read_dir(self.system_dir("uploads"))? {
            let Ok(id) = entry?.file_name().into_string() else { continue };
            match self.upload(&id) {
                Ok(u) if u.bucket == bucket => uploads.push(u),
                Ok(_) | Err(Error::NoSuchUpload) => {}
                Err(e) => tracing::warn!(id, error = %e, "ignoring damaged upload"),
            }
        }
        Ok(uploads)
    }

    pub(super) fn drop_uploads(&self, bucket: &str) -> Result<()> {
        for upload in self.uploads(bucket)? {
            match self.abort_upload(&upload.id) {
                Ok(()) | Err(Error::NoSuchUpload) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    pub fn abort_upload(&self, id: &str) -> Result<()> {
        missing_is(self.discard(&self.upload_dir(id)?), Error::NoSuchUpload)
    }

    /// Moves an upload away before deleting it, because other requests may
    /// still be adding files to it.
    fn discard(&self, dir: &Path) -> io::Result<()> {
        let trash = self.system_dir("tmp").join(tempfile_name("discarded"));
        fs::rename(dir, &trash)?;
        if let Err(e) = fs::remove_dir_all(&trash) {
            tracing::warn!(error = %e, "could not delete an upload; the next start will");
        }
        Ok(())
    }

    // --- multipart ---

    pub async fn receive_part<S, E>(&self, id: &str, body: S, observe: impl FnMut(&[u8])) -> Result<Written>
    where
        S: Stream<Item = Result<Bytes, E>> + Unpin,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        receive_into(&self.upload_dir(id)?, body, observe).await.map_err(vanished)
    }

    /// Stages a range of an opened object as an upload part.
    pub fn stage_part_copy(&self, id: &str, file: Option<File>, range: Range) -> Result<Written> {
        let sources = file.map(|f| (f, range)).into_iter().collect();
        assemble(&self.upload_dir(id)?, sources, true, |_| {}).map_err(vanished)
    }

    /// Adds a part, replacing an earlier one with the same number.
    pub fn commit_part(&self, id: &str, number: u32, written: Written) -> Result<PartInfo> {
        let dir = self.upload_dir(id)?;
        let etag = hex::encode(written.md5);
        let path = dir.join(format!("part-{number:05}.{etag}.{:08x}", written.crc32c));
        // Or requests for the same number would remove each other's file.
        let _upload = write(self.stripe(id, ""));
        let mtime_ns = mtime_ns(&missing_is(written.temp.path().metadata(), Error::NoSuchUpload)?);
        missing_is(written.temp.persist(&path), Error::NoSuchUpload)?;
        for entry in missing_is(fs::read_dir(&dir), Error::NoSuchUpload)? {
            let other = entry?.path();
            if other != path && parse_part_name(&other).is_some_and(|(n, _)| n == number) {
                super::ignore_missing(fs::remove_file(other))?;
            }
        }
        missing_is(sync_dir(&dir), Error::NoSuchUpload)?;
        Ok(PartInfo { number, etag, size: written.size, mtime_ns, path })
    }

    pub fn list_parts(&self, id: &str) -> Result<Vec<PartInfo>> {
        list_parts_in(&self.upload_dir(id)?)
    }

    /// Checks a completion request and claims the upload, so that no other
    /// request can change it any more.
    pub fn begin_complete(&self, id: &str, wanted: &[(u32, String)]) -> Result<Completion> {
        let info = self.upload(id)?;
        let dir = self.upload_dir(id)?;
        let claimed = self.system_dir("uploads").join(format!("{id}{COMPLETING}"));
        if wanted.is_empty() {
            return Err(Error::InvalidPart);
        }
        if !wanted.is_sorted_by(|a, b| a.0 < b.0) {
            return Err(Error::InvalidPartOrder);
        }
        missing_is(fs::rename(&dir, &claimed), Error::NoSuchUpload)?;
        let mut completion = Completion { info, dir, claimed, parts: Vec::new() };
        let available = list_parts_in(&completion.claimed)?;
        for (number, etag) in wanted {
            let part = available.iter().find(|p| p.number == *number && p.etag == *etag);
            completion.parts.push(part.ok_or(Error::InvalidPart)?.clone());
        }
        if completion.parts.iter().rev().skip(1).any(|p| p.size < MIN_PART_SIZE) {
            return Err(Error::PartTooSmall);
        }
        Ok(completion)
    }

    /// Whether a completion request for this upload is still running.
    pub fn is_completing(&self, id: &str) -> Result<bool> {
        self.upload_dir(id)?;
        Ok(self.system_dir("uploads").join(format!("{id}{COMPLETING}")).exists())
    }

    /// Joins the parts. `observe` sees all data, for protocol-specific checksums.
    pub fn join_parts(&self, completion: &Completion, observe: impl FnMut(&[u8])) -> Result<Written> {
        let mut sources = Vec::with_capacity(completion.parts.len());
        for part in &completion.parts {
            sources.push((File::open(&part.path)?, 0..part.size));
        }
        assemble(&self.bucket_temp_dir(&completion.info.bucket)?, sources, false, observe)
    }

    /// Makes the joined parts an object. If this fails the upload becomes usable again.
    pub fn finish_complete(
        &self,
        completion: Completion,
        joined: Written,
        check: Option<Check>,
    ) -> Result<ObjectInfo> {
        let UploadInfo { bucket, key, attrs, .. } = &completion.info;
        let etags: Vec<_> = completion.parts.iter().map(|p| p.etag.as_str()).collect();
        let etag = multipart_etag(&etags).ok_or(Error::InvalidPart)?;
        let sizes = completion.parts.iter().map(|p| p.size).collect();
        let info = self.commit_with_etag(bucket, key, joined, attrs.clone(), etag, sizes, check)?;
        if let Err(e) = self.discard(&completion.claimed) {
            tracing::warn!(error = %e, "could not remove a completed upload");
        }
        Ok(info)
    }

    // --- resumable ---

    /// Bytes received so far.
    pub fn resumable_offset(&self, id: &str) -> Result<u64> {
        self.upload(id)?;
        match fs::metadata(self.upload_dir(id)?.join(DATA_FILE)) {
            Ok(m) => Ok(m.len()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    /// Appends a body that starts at `offset` and returns the new size. Bytes
    /// that are already stored are skipped, since clients resend after a lost reply.
    /// Returns how much is stored now, and where the body ended.
    pub async fn append_resumable<S, E>(&self, id: &str, offset: u64, mut body: S) -> Result<(u64, u64)>
    where
        S: Stream<Item = Result<Bytes, E>> + Unpin,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let _active = self.claim(id)?;
        let stored = self.resumable_offset(id)?;
        let mut skip = stored.checked_sub(offset).ok_or(Error::PreconditionFailed)?;
        let body = body.by_ref().filter_map(|chunk| {
            future::ready(match chunk {
                Ok(mut chunk) => {
                    let known = chunk.len().min(usize::try_from(skip).unwrap_or(usize::MAX));
                    skip -= known as u64;
                    let _ = chunk.split_to(known);
                    (!chunk.is_empty()).then_some(Ok(chunk))
                }
                Err(e) => Some(Err(e)),
            })
        });
        let dir = self.upload_dir(id)?;
        let mut options = tokio::fs::OpenOptions::new();
        // Not in append mode: the last write of a cancelled request may still be
        // running, and must land where this request writes the same bytes.
        let mut file = options.create(true).write(true).truncate(false).open(dir.join(DATA_FILE)).await?;
        file.seek(io::SeekFrom::Start(stored)).await?;
        let added = drain(body, &mut file, |_| {}).await?;
        file.sync_all().await?;
        if stored == 0 {
            blocking(move || Ok(sync_dir(&dir)?)).await.map_err(vanished)?;
        }
        Ok((stored + added, stored + added - skip))
    }

    pub async fn finish_resumable(
        self: &std::sync::Arc<Self>,
        id: &str,
        digests: Digests,
        check: Option<Check>,
    ) -> Result<ObjectInfo> {
        let (storage, id) = (self.clone(), id.to_owned());
        blocking(move || {
            let _active = storage.claim(&id)?;
            let upload = storage.upload(&id)?;
            let size = storage.resumable_offset(&id)?;
            let dir = storage.bucket_temp_dir(&upload.bucket)?;
            let sources = match File::open(storage.upload_dir(&id)?.join(DATA_FILE)) {
                Ok(file) => vec![(file, 0..size)],
                Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
                Err(e) => return Err(e.into()),
            };
            let written = assemble(&dir, sources, true, |_| {})?;
            upload.digests.verify(&written)?;
            digests.verify(&written)?;
            let info = storage.commit(&upload.bucket, &upload.key, written, upload.attrs, check)?;
            storage.remember_finished(FinishedUpload {
                id: id.clone(),
                bucket: upload.bucket,
                key: upload.key,
                mtime_ns: info.mtime_ns,
            });
            storage.abort_upload(&id)?;
            Ok(info)
        })
        .await
    }

    fn remember_finished(&self, upload: FinishedUpload) {
        let mut finished = self.finished_uploads.lock().unwrap_or_else(|e| e.into_inner());
        if finished.len() == MAX_FINISHED {
            finished.pop_front();
        }
        finished.push_back(upload);
    }

    /// The object a resumable upload became, unless it was replaced since.
    pub fn finished_resumable(&self, id: &str, bucket: &str) -> Result<ObjectInfo> {
        let finished = self.finished_uploads.lock().unwrap_or_else(|e| e.into_inner());
        let upload = finished.iter().find(|u| u.id == id && u.bucket == bucket).cloned();
        drop(finished);
        let upload = upload.ok_or(Error::NoSuchUpload)?;
        match self.head(bucket, &upload.key) {
            Ok(info) if info.mtime_ns == upload.mtime_ns => Ok(info),
            Ok(_) | Err(Error::NoSuchKey) => Err(Error::NoSuchUpload),
            Err(e) => Err(e),
        }
    }

    // --- housekeeping ---

    /// Removes uploads that were started more than seven days ago.
    pub fn expire_uploads(&self) -> Result<usize> {
        let mut removed = 0;
        for entry in fs::read_dir(self.system_dir("uploads"))? {
            let entry = entry?;
            let is_active = entry.file_name().to_string_lossy().ends_with(COMPLETING);
            let info = entry.path().join(INFO_FILE);
            let age = info.metadata().and_then(|m| m.modified()).ok().and_then(|t| t.elapsed().ok());
            if !is_active && age.is_some_and(|age| age > MAX_AGE) {
                self.discard(&entry.path())?;
                removed += 1;
            }
        }
        Ok(removed)
    }

    pub(super) fn restore_interrupted_uploads(&self) -> Result<()> {
        for entry in fs::read_dir(self.system_dir("uploads"))? {
            let path = entry?.path();
            if let Some(id) = path.to_str().and_then(|p| p.strip_suffix(COMPLETING)) {
                fs::rename(&path, id)?;
            }
        }
        Ok(())
    }

    /// Upload IDs come from clients, so only accept what [`Storage::create_upload`] makes.
    fn upload_dir(&self, id: &str) -> Result<PathBuf> {
        match Uuid::try_parse(id) {
            Ok(uuid) if uuid.simple().to_string() == id => Ok(self.system_dir("uploads").join(id)),
            _ => Err(Error::NoSuchUpload),
        }
    }

    fn claim(&self, id: &str) -> Result<ActiveUpload<'_>> {
        let mut active = self.active_uploads.lock().unwrap_or_else(|e| e.into_inner());
        if !active.insert(id.to_owned()) {
            return Err(Error::UploadBusy);
        }
        Ok(ActiveUpload { storage: self, id: id.to_owned() })
    }
}

#[derive(Debug, Clone)]
pub(super) struct FinishedUpload {
    id: String,
    bucket: String,
    key: String,
    mtime_ns: i64,
}

struct ActiveUpload<'a> {
    storage: &'a Storage,
    id: String,
}

impl Drop for ActiveUpload<'_> {
    fn drop(&mut self) {
        self.storage.active_uploads.lock().unwrap_or_else(|e| e.into_inner()).remove(&self.id);
    }
}

/// An upload that is being turned into an object.
#[derive(Debug)]
pub struct Completion {
    info: UploadInfo,
    dir: PathBuf,
    claimed: PathBuf,
    parts: Vec<PartInfo>,
}

impl Drop for Completion {
    fn drop(&mut self) {
        // After success the claimed directory is gone and this does nothing.
        let _ = fs::rename(&self.claimed, &self.dir);
    }
}

/// The ETag S3 gives a multipart object: MD5 over the parts' MD5s, then the part count.
pub fn multipart_etag(etags: &[&str]) -> Option<String> {
    let mut md5 = Md5::new();
    for etag in etags {
        md5.update(hex::decode(etag).ok()?);
    }
    Some(format!("{}-{}", hex::encode(md5.finalize()), etags.len()))
}

fn list_parts_in(dir: &Path) -> Result<Vec<PartInfo>> {
    let mut parts: Vec<PartInfo> = Vec::new();
    for entry in missing_is(fs::read_dir(dir), Error::NoSuchUpload)? {
        let entry = entry?;
        let path = entry.path();
        let Some((number, etag)) = parse_part_name(&path) else { continue };
        let m = missing_is(entry.metadata(), Error::NoSuchUpload)?;
        parts.push(PartInfo { number, etag, size: m.len(), mtime_ns: mtime_ns(&m), path });
    }
    // Two files with one number exist only for a moment while a part is replaced; the newer wins.
    parts.sort_by_key(|p| (p.number, std::cmp::Reverse(p.mtime_ns)));
    parts.dedup_by_key(|p| p.number);
    Ok(parts)
}

fn parse_part_name(path: &Path) -> Option<(u32, String)> {
    let mut fields = path.file_name()?.to_str()?.strip_prefix("part-")?.split('.');
    Some((fields.next()?.parse().ok()?, fields.next()?.to_owned()))
}

fn missing_is<T>(result: io::Result<T>, error: Error) -> Result<T> {
    result.map_err(|e| if e.kind() == io::ErrorKind::NotFound { error } else { e.into() })
}

/// The upload was aborted while a part was being written.
fn vanished(e: Error) -> Error {
    match e {
        Error::Io(e) if e.kind() == io::ErrorKind::NotFound => Error::NoSuchUpload,
        other => other,
    }
}
