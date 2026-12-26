//! Objects as plain files. Knows nothing about S3 or GCS.
//!
//! Everything here is synchronous except [`Storage::receive`]; callers on the
//! async side go through [`blocking`].

mod bucket;
pub mod fsck;
mod list;
mod object;
mod path;
mod sidecar;
mod temp;
mod upload;

use std::collections::{HashSet, VecDeque};
use std::fs::{self, File, Permissions};
use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
use std::io;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};

pub use bucket::{BucketInfo, BucketSettings};
pub use list::{ListQuery, Listing};
pub use object::{Attrs, Check, ObjectInfo};
pub use path::RESERVED_BUCKET;
pub use temp::{Digests, Range, Written};
use upload::FinishedUpload;
pub use upload::{Completion, PartInfo, UploadInfo, UploadKind, multipart_etag};

/// Everything shelfgate writes besides objects lives under this name.
const SYSTEM_DIR: &str = ".shelfgate";
/// Key segments and files starting with this are neither accepted nor listed.
const RESERVED_PREFIX: &str = ".shelfgate";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the bucket does not exist")]
    NoSuchBucket,
    #[error("the bucket already exists")]
    BucketExists,
    #[error("the bucket is not empty")]
    BucketNotEmpty,
    #[error("the bucket name is not valid")]
    InvalidBucketName,
    #[error("the object does not exist")]
    NoSuchKey,
    #[error("the metadata is larger than 8 KiB")]
    MetadataTooLarge,
    #[error("the object name cannot be stored as a file: {0}")]
    InvalidKey(&'static str),
    #[error("a file and a directory cannot share a name: another object already uses part of this path")]
    KeyConflict,
    #[error("a precondition did not hold")]
    PreconditionFailed,
    #[error("the upload does not exist; it may have been completed or aborted")]
    NoSuchUpload,
    #[error("another request is writing to this upload")]
    UploadBusy,
    #[error("a part is missing or its ETag does not match")]
    InvalidPart,
    #[error("parts must be listed in ascending order")]
    InvalidPartOrder,
    #[error("every part except the last must be at least 5 MiB")]
    PartTooSmall,
    #[error("the data does not match the checksum sent with it")]
    BadDigest,
    #[error("the request body could not be read: {0}")]
    Body(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("no data was received for too long")]
    BodyTimeout,
    #[error(transparent)]
    Io(#[from] io::Error),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

pub struct Storage {
    root: PathBuf,
    /// `A` and `a` are the same file here.
    case_insensitive: bool,
    /// Striped per-key locks: a reader never pairs a file with another version's sidecar.
    keys: Vec<RwLock<()>>,
    /// Held shared while files are moved into place, exclusively while directories are removed.
    tree: RwLock<()>,
    /// Resumable sessions currently receiving a body.
    active_uploads: Mutex<HashSet<String>>,
    /// The latest completed resumable uploads, for clients that missed the reply.
    finished_uploads: Mutex<VecDeque<FinishedUpload>>,
    /// Kept as long as anything can still write.
    lock: Option<File>,
}

impl Storage {
    /// Opens a data directory without changing existing content.
    pub fn open(root: &Path) -> Result<Self> {
        let root = fs::canonicalize(root)?;
        for dir in ["meta", "uploads", "tmp", "gcs-keys"] {
            fs::create_dir_all(root.join(SYSTEM_DIR).join(dir))?;
        }
        // The names in there are the IDs that let clients continue GCS uploads.
        let uploads = root.join(SYSTEM_DIR).join("uploads");
        if uploads.metadata()?.mode() & 0o077 != 0
            && let Err(e) = fs::set_permissions(&uploads, Permissions::from_mode(0o700))
        {
            tracing::warn!(error = %e, "other users of this computer can read the IDs of unfinished uploads");
        }
        let case_insensitive = is_case_insensitive(&root.join(SYSTEM_DIR).join("tmp"))?;
        Ok(Self {
            root,
            case_insensitive,
            keys: (0..256).map(|_| RwLock::new(())).collect(),
            tree: RwLock::new(()),
            active_uploads: Mutex::default(),
            finished_uploads: Mutex::default(),
            lock: None,
        })
    }

    /// Claims the data directory for this process.
    pub fn lock_exclusive(&mut self) -> Result<()> {
        let file = File::create(self.system_dir("lock"))?;
        match file.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => {
                return Err(Error::Io(io::Error::new(
                    io::ErrorKind::ResourceBusy,
                    "another shelfgate process is using this data directory",
                )));
            }
            Err(fs::TryLockError::Error(e)) => {
                tracing::warn!(error = %e, "this filesystem does not support locks; make sure only one shelfgate uses it");
            }
        }
        self.lock = Some(file);
        Ok(())
    }

    /// Clears what a previous process left half done. Requires the exclusive lock.
    pub fn recover(&self) -> Result<()> {
        self.adopt_staged_sidecars()?;
        clear_dir(&self.system_dir("tmp"))?;
        for bucket in self.list_buckets()? {
            let tmp = self.root.join(&bucket.name).join(temp::BUCKET_TEMP_DIR);
            if tmp.symlink_metadata().is_ok_and(|m| m.is_dir()) {
                clear_dir(&tmp)?;
            }
        }
        self.restore_interrupted_uploads()?;
        if self.case_insensitive {
            tracing::warn!(
                "the data directory is case-insensitive: object names differing only in case are the same object"
            );
        }
        Ok(())
    }

    /// Fails when the data directory is not reachable.
    pub fn health(&self) -> Result<()> {
        fs::read_dir(self.system_dir("meta"))?;
        Ok(())
    }

    pub fn system_dir(&self, name: &str) -> PathBuf {
        self.root.join(SYSTEM_DIR).join(name)
    }

    fn stripe(&self, bucket: &str, key: &str) -> &RwLock<()> {
        &self.keys[self.stripe_index(bucket, key)]
    }

    fn stripe_index(&self, bucket: &str, key: &str) -> usize {
        let hash = BuildHasherDefault::<DefaultHasher>::default().hash_one((bucket, key));
        hash as usize % self.keys.len()
    }
}

// The locks guard the filesystem, not memory, so a poisoned lock is still usable.
fn read(lock: &RwLock<()>) -> RwLockReadGuard<'_, ()> {
    lock.read().unwrap_or_else(|e| e.into_inner())
}

fn write(lock: &RwLock<()>) -> RwLockWriteGuard<'_, ()> {
    lock.write().unwrap_or_else(|e| e.into_inner())
}

fn is_case_insensitive(dir: &Path) -> io::Result<bool> {
    let probe = tempfile_name("probe");
    File::create(dir.join(&probe))?;
    let found = dir.join(probe.to_uppercase()).exists();
    fs::remove_file(dir.join(probe))?;
    Ok(found)
}

fn tempfile_name(kind: &str) -> String {
    format!("{kind}-{}", uuid::Uuid::new_v4().simple())
}

/// Names that are never objects: those of shelfgate, and those that Linux gives to
/// files on NFS that were deleted while still open.
fn is_reserved(name: &str) -> bool {
    if name.strip_prefix(".nfs").is_some_and(|id| id.len() == 24 && id.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return true;
    }
    // Ignores case, because some filesystems do too.
    // `ſ` is the only other character that such filesystems take for one in the prefix.
    let folded = name.chars().map(|c| if c == 'ſ' { 's' } else { c.to_ascii_lowercase() });
    folded.take(RESERVED_PREFIX.len()).eq(RESERVED_PREFIX.chars())
}

fn clear_dir(dir: &Path) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            fs::remove_dir_all(entry.path())?;
        } else {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

/// Makes a rename or removal inside `dir` survive a power cut.
fn sync_dir(dir: &Path) -> io::Result<()> {
    match File::open(dir)?.sync_all() {
        // Some network filesystems cannot sync directories.
        Err(e) if matches!(e.kind(), io::ErrorKind::InvalidInput | io::ErrorKind::Unsupported) => Ok(()),
        other => other,
    }
}

/// A name that cannot be stored cannot exist either.
fn unstorable_is_missing(e: Error) -> Error {
    match e {
        Error::InvalidKey(_) => Error::NoSuchKey,
        other => other,
    }
}

/// Treats "not there" as success; anything else stays an error.
fn ignore_missing(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

/// Runs filesystem work off the async threads.
pub async fn blocking<T, F>(f: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(f).await.map_err(|e| Error::Io(io::Error::other(e)))?
}

#[cfg(test)]
mod tests;
