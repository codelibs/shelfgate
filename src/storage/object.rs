use std::collections::BTreeMap;
use std::fs::{self, File, Metadata, OpenOptions};
use std::io;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};

use super::path::{DIR_MARKER, Location, parent};
use super::sidecar::{Sidecar, mtime_ns};
use super::temp::{Range, Written, assemble};
use super::{Error, Result, Storage, ignore_missing, read, sync_dir, unstorable_is_missing, write};

/// Headers and user metadata a client attached to an object.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Attrs {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_control: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_disposition: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_encoding: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_language: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires: Option<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
    /// Only S3 has these. Their number and length is limited there.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, String>,
}

/// How often a move starts again because its source was replaced meanwhile.
const MOVE_ATTEMPTS: usize = 5;

/// Listings hold the metadata of a whole page of objects in memory.
const MAX_ATTRS_BYTES: usize = 8 * 1024;

impl Attrs {
    /// What GCS clients cannot see, and so must not lose when they replace the rest.
    pub fn only_s3(&self) -> Self {
        Self { expires: self.expires.clone(), tags: self.tags.clone(), ..Self::default() }
    }

    pub(super) fn check_size(&self) -> Result<()> {
        let Self {
            content_type,
            cache_control,
            content_disposition,
            content_encoding,
            content_language,
            expires,
            metadata,
            tags: _,
        } = self;
        let headers =
            [content_type, cache_control, content_disposition, content_encoding, content_language, expires];
        let size = headers.into_iter().flatten().map(String::len).sum::<usize>()
            + metadata.iter().map(|(name, value)| name.len() + value.len()).sum::<usize>();
        if size > MAX_ATTRS_BYTES { Err(Error::MetadataTooLarge) } else { Ok(()) }
    }
}

#[derive(Debug, Clone)]
pub struct ObjectInfo {
    pub key: String,
    pub size: u64,
    pub mtime_ns: i64,
    /// Without quotes.
    pub etag: String,
    /// Unknown for files that were not written through shelfgate.
    pub crc32c: Option<u32>,
    pub parts: Vec<u64>,
    pub metageneration: i64,
    pub attrs: Attrs,
}

impl ObjectInfo {
    fn new(key: &str, file: &Metadata, sidecar: Option<Sidecar>) -> Self {
        let is_dir = key.ends_with('/');
        let size = if is_dir { 0 } else { file.len() };
        let mtime_ns = match &sidecar {
            // The time of a directory changes with its entries.
            Some(s) if is_dir => s.mtime_ns,
            _ => mtime_ns(file),
        };
        let mut info = Self {
            key: key.to_owned(),
            size,
            mtime_ns,
            etag: format!("{mtime_ns:x}-{size:x}"),
            crc32c: None,
            parts: Vec::new(),
            metageneration: 1,
            attrs: Attrs::default(),
        };
        if let Some(s) = sidecar {
            if s.crc32c.is_some() && (is_dir || s.describes(file)) {
                info.etag = s.etag;
                info.crc32c = s.crc32c;
                info.parts = s.parts;
            }
            info.metageneration = s.metageneration;
            info.attrs = s.attrs;
        }
        info
    }

    /// The stored type, or a guess from the file extension.
    pub fn content_type(&self) -> String {
        self.attrs.content_type.clone().unwrap_or_else(|| {
            mime_guess::from_path(&self.key).first_or_octet_stream().essence_str().to_owned()
        })
    }

    /// The MD5 of the content, when the ETag is one.
    pub fn md5(&self) -> Option<[u8; 16]> {
        let mut md5 = [0; 16];
        hex::decode_to_slice(&self.etag, &mut md5).ok().map(|()| md5)
    }

    /// The byte range of a 1-based part.
    pub fn part_range(&self, number: usize) -> Option<Range> {
        if self.parts.is_empty() {
            return (number == 1).then_some(0..self.size);
        }
        let len = *self.parts.get(number.checked_sub(1)?)?;
        let start = self.parts[..number - 1].iter().sum();
        Some(start..start + len)
    }
}

/// Decides, given the current object, whether a change may go ahead.
/// Runs under the same lock as the change.
pub type Check = Box<dyn Fn(Option<&ObjectInfo>) -> Result<()> + Send>;

impl Storage {
    pub fn head(&self, bucket: &str, key: &str) -> Result<ObjectInfo> {
        let location = self.locate(bucket, key).map_err(unstorable_is_missing)?;
        let _key = read(self.stripe(bucket, key));
        self.lookup(&location, key)?.ok_or(Error::NoSuchKey)
    }

    /// Opens an object. The file stays readable even if the object is replaced.
    /// "Folder" objects have no file.
    pub fn open_object(&self, bucket: &str, key: &str) -> Result<(ObjectInfo, Option<File>)> {
        let location = self.locate(bucket, key).map_err(unstorable_is_missing)?;
        let _key = read(self.stripe(bucket, key));
        let info = self.lookup(&location, key)?.ok_or(Error::NoSuchKey)?;
        if location.is_dir {
            return Ok((info, None));
        }
        let file = OpenOptions::new().read(true).custom_flags(libc::O_NOFOLLOW).open(&location.data)?;
        Ok((info, Some(file)))
    }

    /// Makes received bytes visible as an object.
    pub fn commit(
        &self,
        bucket: &str,
        key: &str,
        written: Written,
        attrs: Attrs,
        check: Option<Check>,
    ) -> Result<ObjectInfo> {
        let etag = hex::encode(written.md5);
        self.commit_with_etag(bucket, key, written, attrs, etag, Vec::new(), check)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit_with_etag(
        &self,
        bucket: &str,
        key: &str,
        written: Written,
        attrs: Attrs,
        etag: String,
        parts: Vec<u64>,
        check: Option<Check>,
    ) -> Result<ObjectInfo> {
        let _key = write(self.stripe(bucket, key));
        self.commit_locked(bucket, key, written, attrs, etag, parts, check)
    }

    /// The caller must hold the lock of the key.
    #[allow(clippy::too_many_arguments)]
    fn commit_locked(
        &self,
        bucket: &str,
        key: &str,
        written: Written,
        attrs: Attrs,
        etag: String,
        parts: Vec<u64>,
        check: Option<Check>,
    ) -> Result<ObjectInfo> {
        attrs.check_size()?;
        let location = self.locate(bucket, key)?;
        if location.is_dir && written.size > 0 {
            return Err(Error::InvalidKey("names ending in '/' are folders and cannot have content"));
        }
        let current = self.lookup(&location, key)?;
        if let Some(check) = check {
            check(current.as_ref())?;
        }
        let file = newer_file(written.temp.path(), current.map(|c| c.mtime_ns))?;
        let sidecar = Sidecar {
            object: format!("{bucket}/{key}"),
            size: file.len(),
            mtime_ns: mtime_ns(&file),
            etag,
            crc32c: Some(written.crc32c),
            parts,
            metageneration: 1,
            attrs,
        };
        let staged = self.stage_sidecar(&sidecar)?;

        // From here on only a failing disk can come between the file and its sidecar.
        let _tree = self.prepare(&location)?;
        if !location.is_dir {
            written.temp.persist(&location.data)?;
            sync_dir(parent(&location.data))?;
        }
        self.place_sidecar(staged, &location.sidecar)?;
        self.lookup(&location, key)?.ok_or(Error::NoSuchKey)
    }

    /// Returns whether there was anything to delete.
    pub fn delete(&self, bucket: &str, key: &str, check: Option<Check>) -> Result<bool> {
        let _key = write(self.stripe(bucket, key));
        self.delete_locked(bucket, key, check)
    }

    /// The caller must hold the lock of the key.
    fn delete_locked(&self, bucket: &str, key: &str, check: Option<Check>) -> Result<bool> {
        let location = match self.locate(bucket, key) {
            Err(Error::InvalidKey(_)) => return Ok(false),
            other => other?,
        };
        let current = self.lookup(&location, key)?;
        if let Some(check) = check {
            check(current.as_ref())?;
        }
        if current.is_none() {
            return Ok(false);
        }
        if !location.is_dir {
            if location.sidecar.is_dir() {
                // Left from when a directory was here.
                let _tree = write(&self.tree);
                self.clear_way(&location.sidecar)?;
            }
            fs::remove_file(&location.data)?;
        }
        ignore_missing(fs::remove_file(&location.sidecar))?;
        if location.is_dir {
            // Here the sidecar is the object.
            sync_dir(parent(&location.sidecar))?;
        }
        self.prune(&location)?;
        Ok(true)
    }

    /// Gives an object another name. For a moment, or after a crash, both names exist.
    pub fn move_object(
        &self,
        bucket: &str,
        from: &str,
        to: &str,
        source_check: Option<Check>,
        check: Option<Check>,
    ) -> Result<ObjectInfo> {
        for _ in 0..MOVE_ATTEMPTS {
            let opened = self.open_object(bucket, from)?;
            if let Some(check) = &source_check {
                check(Some(&opened.0))?;
            }
            if self.is_same_file(bucket, from, to)? {
                return Err(Error::InvalidKey("source and target of a move are the same object"));
            }
            let written = self.stage_copies(std::slice::from_ref(&opened), bucket)?;

            // Always in the same order, so that two moves cannot wait for each other.
            let (a, b) = (self.stripe_index(bucket, from), self.stripe_index(bucket, to));
            let _first = write(&self.keys[a.min(b)]);
            let _second = (a != b).then(|| write(&self.keys[a.max(b)]));
            let Some(source) = self.unless_replaced(bucket, &opened)? else { continue };
            if let Some(check) = &source_check {
                // Its metadata may have changed.
                check(Some(&source))?;
            }
            let etag = hex::encode(written.md5);
            let info = self.commit_locked(bucket, to, written, source.attrs, etag, Vec::new(), check)?;
            // NFS keeps a deleted file, and so its directory, until it is closed.
            drop(opened);
            self.delete_locked(bucket, from, None)?;
            return Ok(info);
        }
        Err(Error::PreconditionFailed)
    }

    /// Whether two names lead to the same file; deleting one would then delete both.
    fn is_same_file(&self, bucket: &str, a: &str, b: &str) -> Result<bool> {
        if !self.case_insensitive {
            return Ok(a == b);
        }
        let stat = |key: &str| -> Result<_> { Ok(self.locate(bucket, key)?.stat()?) };
        Ok(match (stat(a)?, stat(b)?) {
            (Some(a), Some(b)) => (a.dev(), a.ino()) == (b.dev(), b.ino()),
            _ => false,
        })
    }

    /// Deletes an object, unless it was deleted or replaced since it was opened.
    pub fn delete_opened(&self, bucket: &str, opened: (ObjectInfo, Option<File>)) -> Result<()> {
        let key = opened.0.key.clone();
        let _key = write(self.stripe(bucket, &key));
        if self.unless_replaced(bucket, &opened)?.is_some() {
            // NFS keeps a deleted file, and so its directory, until it is closed.
            drop(opened);
            self.delete_locked(bucket, &key, None)?;
        }
        Ok(())
    }

    /// The present state of an object, unless it was deleted or replaced since it was opened.
    fn unless_replaced(
        &self,
        bucket: &str,
        (info, file): &(ObjectInfo, Option<File>),
    ) -> Result<Option<ObjectInfo>> {
        let location = self.locate(bucket, &info.key)?;
        if let (Some(file), Some(now)) = (file, location.stat()?) {
            // Times can repeat after a delete. The inode of an open file cannot.
            let file = file.metadata()?;
            if (file.dev(), file.ino()) != (now.dev(), now.ino()) {
                return Ok(None);
            }
        }
        Ok(self.lookup(&location, &info.key)?.filter(|now| now.mtime_ns == info.mtime_ns))
    }

    /// Changes metadata without touching content.
    pub fn update_attrs(
        &self,
        bucket: &str,
        key: &str,
        check: Option<Check>,
        change: impl FnOnce(&mut Attrs),
    ) -> Result<ObjectInfo> {
        let location = self.locate(bucket, key)?;
        let _key = write(self.stripe(bucket, key));
        let current = self.lookup(&location, key)?;
        if let Some(check) = check {
            check(current.as_ref())?;
        }
        let current = current.ok_or(Error::NoSuchKey)?;
        let mut attrs = current.attrs;
        change(&mut attrs);
        attrs.check_size()?;
        let sidecar = Sidecar {
            object: format!("{bucket}/{key}"),
            size: current.size,
            mtime_ns: current.mtime_ns,
            etag: current.etag,
            crc32c: current.crc32c,
            parts: current.parts,
            metageneration: current.metageneration + 1,
            attrs,
        };
        let staged = self.stage_sidecar(&sidecar)?;
        let _tree = self.prepare(&location)?;
        self.place_sidecar(staged, &location.sidecar)?;
        self.lookup(&location, key)?.ok_or(Error::NoSuchKey)
    }

    /// Stages the joined content of opened objects in `target_bucket`.
    pub fn stage_copies(
        &self,
        objects: &[(ObjectInfo, Option<File>)],
        target_bucket: &str,
    ) -> Result<Written> {
        let files = objects.iter().filter_map(|(info, file)| Some((file.as_ref()?, 0..info.size)));
        let sources = files.map(|(file, range)| Ok((file.try_clone()?, range))).collect::<io::Result<_>>()?;
        assemble(&self.bucket_temp_dir(target_bucket)?, sources, true, |_| {})
    }

    pub(super) fn lookup(&self, location: &Location, key: &str) -> Result<Option<ObjectInfo>> {
        let Some(file) = location.stat()? else { return Ok(None) };
        let sidecar = Sidecar::read(&location.sidecar)?;
        if location.is_dir && sidecar.is_none() {
            return Ok(None);
        }
        Ok(Some(ObjectInfo::new(key, &file, sidecar)))
    }

    /// Removes directories that a delete left empty, up to the bucket or a "folder" object.
    fn prune(&self, location: &Location) -> Result<()> {
        let _tree = write(&self.tree);
        let mut data = if location.is_dir { location.data.as_path() } else { parent(&location.data) };
        let mut meta = parent(&location.sidecar);
        loop {
            // Leftovers here are harmless; an unreadable directory is not worth failing the delete.
            let meta_removed = fs::remove_dir(meta).is_ok() || !meta.exists();
            if data == location.bucket_dir
                || meta.join(DIR_MARKER).exists()
                || fs::remove_dir(data).is_err_and(|e| e.kind() != io::ErrorKind::NotFound)
            {
                return match sync_dir(data) {
                    Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e.into()),
                    _ => Ok(()),
                };
            }
            if !meta_removed {
                // Sidecars of files that were deleted outside shelfgate.
                fs::remove_dir_all(meta)?;
            }
            data = parent(data);
            meta = parent(meta);
        }
    }
}

/// Gives a file that is about to replace another a later time, which the clock alone does not
/// guarantee: some filesystems count in seconds, and clocks get set back.
fn newer_file(path: &Path, old_ns: Option<i64>) -> io::Result<Metadata> {
    let mut file = path.metadata()?;
    let Some(old_ns) = old_ns else { return Ok(file) };
    for step in [1, 1_000, 2_000_000_000] {
        if mtime_ns(&file) > old_ns {
            break;
        }
        let time = Duration::from_nanos(u64::try_from(old_ns.saturating_add(step)).unwrap_or(0));
        let handle = File::options().write(true).open(path)?;
        handle.set_modified(SystemTime::UNIX_EPOCH + time)?;
        handle.sync_all()?;
        file = path.metadata()?;
    }
    Ok(file)
}
