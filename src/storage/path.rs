//! Mapping names to paths, and refusing names a filesystem cannot hold.

use std::fs::{self, Metadata};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{RwLockReadGuard, RwLockWriteGuard};

use super::{Error, Result, Storage, is_reserved, read, sync_dir, write};

/// `/healthz` is answered by shelfgate itself, so no bucket can have this name.
pub const RESERVED_BUCKET: &str = "healthz";

const MAX_KEY_BYTES: usize = 1024;
const MAX_SEGMENT_BYTES: usize = 255;
/// Sidecar of an object whose key ends in `/`.
pub(super) const DIR_MARKER: &str = ".shelfgate.dir";

/// Where one object lives.
pub(super) struct Location {
    pub bucket_dir: PathBuf,
    pub data: PathBuf,
    pub sidecar: PathBuf,
    /// The key ends in `/`: the object is a directory.
    pub is_dir: bool,
}

impl Storage {
    pub(super) fn locate(&self, bucket: &str, key: &str) -> Result<Location> {
        check_key(key)?;
        let bucket_dir = self.bucket_dir(bucket)?;
        let is_dir = key.ends_with('/');
        let relative = key.trim_end_matches('/');
        let mut sidecar = self.system_dir("meta").join(bucket).join(relative);
        if is_dir {
            sidecar.push(DIR_MARKER);
        }
        Ok(Location { data: bucket_dir.join(relative), bucket_dir, sidecar, is_dir })
    }

    /// The directory of an existing bucket.
    pub(super) fn bucket_dir(&self, bucket: &str) -> Result<PathBuf> {
        if !is_accessible_bucket_name(bucket) {
            return Err(Error::NoSuchBucket);
        }
        // Permissions are tied to the exact name, so another spelling must not reach the bucket.
        if self.case_insensitive && !has_entry(&self.root, bucket)? {
            return Err(Error::NoSuchBucket);
        }
        let dir = self.root.join(bucket);
        match fs::symlink_metadata(&dir) {
            Ok(m) if m.is_dir() => Ok(dir),
            Ok(_) => Err(Error::NoSuchBucket),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Err(Error::NoSuchBucket),
            Err(e) => Err(e.into()),
        }
    }
}

impl Storage {
    /// Creates the directories an object needs, in both trees. While the
    /// returned guard is held, they stay.
    pub(super) fn prepare(&self, location: &Location) -> Result<RwLockReadGuard<'_, ()>> {
        let tree = read(&self.tree);
        if location.is_ready()? {
            return Ok(tree);
        }
        drop(tree);
        // Exclusive, so that nobody relies on a directory that a power cut could still undo.
        let tree = write(&self.tree);
        // Before anything is cleared away: a refused request must not change anything.
        location.check_kind()?;
        for dir in location.directories() {
            create_dir(&dir)?;
        }
        self.clear_way(&location.sidecar)?;
        let meta = self.system_dir("meta");
        let mut dirs: Vec<_> = location.sidecar.ancestors().skip(1).take_while(|p| *p != meta).collect();
        dirs.reverse();
        for dir in dirs {
            create_dir(dir)?;
        }
        Ok(RwLockWriteGuard::downgrade(tree))
    }
}

/// Creates a directory durably, unless it exists.
pub(super) fn create_dir(dir: &Path) -> Result<()> {
    match fs::create_dir(dir) {
        Ok(()) => sync_dir(parent(dir)).map_err(|e| {
            // The next request must not take it for durable.
            let _ = fs::remove_dir(dir);
            e.into()
        }),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => match lstat(dir)? {
            Some(m) if m.is_dir() => Ok(()),
            _ => Err(Error::KeyConflict),
        },
        Err(e) => Err(e.into()),
    }
}

impl Location {
    /// The file or directory of this object, or `None` if nothing servable is there.
    /// Never looks through symlinks, which could lead out of the bucket.
    pub fn stat(&self) -> io::Result<Option<Metadata>> {
        for dir in self.parents() {
            match lstat(&dir)? {
                Some(m) if m.is_dir() => {}
                _ => return Ok(None),
            }
        }
        Ok(lstat(&self.data)?.filter(|m| if self.is_dir { m.is_dir() } else { m.is_file() }))
    }

    /// Refuses to put a file where a directory or something else is.
    fn check_kind(&self) -> Result<()> {
        match lstat(&self.data)? {
            Some(m) if !self.is_dir && !m.is_file() => Err(Error::KeyConflict),
            _ => Ok(()),
        }
    }

    /// Whether every directory this object needs is there.
    fn is_ready(&self) -> Result<bool> {
        for path in [&self.data, &self.sidecar] {
            match fs::symlink_metadata(path) {
                Err(e) if e.kind() == io::ErrorKind::InvalidFilename => {
                    return Err(Error::InvalidKey("the path is too long for this filesystem"));
                }
                Err(e) if !is_missing(&e) => return Err(e.into()),
                _ => {}
            }
        }
        self.check_kind()?;
        for dir in self.directories() {
            match lstat(&dir)? {
                Some(m) if m.is_dir() => {}
                Some(_) => return Err(Error::KeyConflict),
                None => return Ok(false),
            }
        }
        Ok(parent(&self.sidecar).is_dir() && !self.sidecar.is_dir())
    }

    /// Directories that must exist for this object to exist, outermost first.
    fn directories(&self) -> Vec<PathBuf> {
        let mut dirs = self.parents();
        if self.is_dir {
            dirs.push(self.data.clone());
        }
        dirs
    }

    /// Directories between the bucket and the object, outermost first.
    fn parents(&self) -> Vec<PathBuf> {
        let mut dirs: Vec<_> =
            self.data.ancestors().skip(1).take_while(|p| *p != self.bucket_dir).map(Path::to_owned).collect();
        dirs.reverse();
        dirs
    }
}

pub(super) fn parent(path: &Path) -> &Path {
    path.parent().expect("paths inside the data directory have a parent")
}

fn has_entry(dir: &Path, name: &str) -> io::Result<bool> {
    for entry in fs::read_dir(dir)? {
        if entry?.file_name() == name {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `None` if there is nothing, also when the path is too long for anything to be there.
pub(super) fn lstat(path: &Path) -> io::Result<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(m) => Ok(Some(m)),
        Err(e) if is_missing(&e) || e.kind() == io::ErrorKind::InvalidFilename => Ok(None),
        Err(e) => Err(e),
    }
}

fn is_missing(e: &io::Error) -> bool {
    matches!(e.kind(), io::ErrorKind::NotFound | io::ErrorKind::NotADirectory)
}

pub(super) fn check_key(key: &str) -> Result<()> {
    if key.is_empty() {
        return Err(Error::InvalidKey("it is empty"));
    }
    if key.len() > MAX_KEY_BYTES {
        return Err(Error::InvalidKey("it is longer than 1024 bytes"));
    }
    if key.contains('\0') {
        return Err(Error::InvalidKey("it contains a NUL character"));
    }
    for segment in key.strip_suffix('/').unwrap_or(key).split('/') {
        match segment {
            "" => return Err(Error::InvalidKey("it has an empty path segment")),
            "." | ".." => return Err(Error::InvalidKey("it has a '.' or '..' path segment")),
            s if s.len() > MAX_SEGMENT_BYTES => {
                return Err(Error::InvalidKey("a path segment is longer than 255 bytes"));
            }
            s if is_reserved(s) => {
                return Err(Error::InvalidKey(
                    "path segments starting with '.shelfgate' or named like deleted files on NFS are reserved",
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Names clients can address. Wider than what may be created, so that existing
/// directories such as `My_Photos` can be served as they are.
pub(super) fn is_accessible_bucket_name(name: &str) -> bool {
    (1..=255).contains(&name.len())
        && !name.starts_with('.')
        && name != RESERVED_BUCKET
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

/// Names that both S3 and GCS accept for new buckets, plus `_`, which only GCS does.
pub(super) fn is_creatable_bucket_name(name: &str) -> bool {
    let edge = |b: Option<u8>| b.is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    is_accessible_bucket_name(name)
        && (3..=63).contains(&name.len())
        && !name.bytes().any(|b| b.is_ascii_uppercase())
        && !name.contains("..")
        && edge(name.bytes().next())
        && edge(name.bytes().last())
        && name.parse::<std::net::Ipv4Addr>().is_err()
}
