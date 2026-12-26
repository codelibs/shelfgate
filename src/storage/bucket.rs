use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

use serde::{Deserialize, Serialize};

use super::path::{DIR_MARKER, create_dir, is_accessible_bucket_name, is_creatable_bucket_name};
use super::sidecar::mtime_ns;
use super::temp::{BUCKET_TEMP_DIR, TempPath};
use super::{Error, Result, Storage, ignore_missing, sync_dir, write};

/// Next to the sidecars of a bucket, for a bucket that has settings.
pub(super) const SETTINGS_FILE: &str = ".shelfgate.bucket";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BucketSettings {
    pub metageneration: i64,
    /// Only GCS has these. Their number and length is limited there.
    pub labels: BTreeMap<String, String>,
    /// What a GCS client asked for. It has no effect, but clients compare it later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
}

impl Default for BucketSettings {
    fn default() -> Self {
        Self { metageneration: 1, labels: BTreeMap::new(), location: None }
    }
}

#[derive(Debug, Clone)]
pub struct BucketInfo {
    pub name: String,
    /// Birth time of the directory, or its mtime where the filesystem has none.
    pub created_ns: i64,
    pub settings: BucketSettings,
}

impl BucketInfo {
    fn new(name: String, m: &fs::Metadata, settings: BucketSettings) -> Self {
        let born = m.created().ok().and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok());
        let created_ns = born.and_then(|d| i64::try_from(d.as_nanos()).ok()).unwrap_or_else(|| mtime_ns(m));
        Self { name, created_ns, settings }
    }
}

impl Storage {
    pub fn list_buckets(&self) -> Result<Vec<BucketInfo>> {
        let mut buckets = Vec::new();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let dir = match entry.metadata() {
                // Deleted meanwhile.
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                other => other?,
            };
            match entry.file_name().into_string() {
                Ok(name) if dir.is_dir() && is_accessible_bucket_name(&name) => {
                    let settings = self.bucket_settings(&name)?;
                    buckets.push(BucketInfo::new(name, &dir, settings));
                }
                _ => {}
            }
        }
        buckets.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(buckets)
    }

    pub fn head_bucket(&self, name: &str) -> Result<BucketInfo> {
        let dir = self.bucket_dir(name)?.symlink_metadata()?;
        Ok(BucketInfo::new(name.to_owned(), &dir, self.bucket_settings(name)?))
    }

    fn bucket_settings(&self, name: &str) -> Result<BucketSettings> {
        match fs::read(self.system_dir("meta").join(name).join(SETTINGS_FILE)) {
            Ok(bytes) => Ok(serde_json::from_slice(&bytes).unwrap_or_else(|e| {
                tracing::warn!(bucket = name, error = %e, "ignoring damaged settings of a bucket");
                BucketSettings::default()
            })),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(BucketSettings::default()),
            Err(e) => Err(e.into()),
        }
    }

    /// Gives a bucket the labels that `change` derives from its current state.
    pub fn update_labels<E: From<Error>>(
        &self,
        name: &str,
        change: impl FnOnce(&BucketInfo) -> Result<BTreeMap<String, String>, E>,
    ) -> Result<BucketInfo, E> {
        let _tree = write(&self.tree);
        let mut bucket = self.head_bucket(name)?;
        bucket.settings.labels = change(&bucket)?;
        bucket.settings.metageneration += 1;
        self.write_settings(name, &bucket.settings)?;
        Ok(bucket)
    }

    /// The caller must hold `tree` exclusively.
    fn write_settings(&self, name: &str, settings: &BucketSettings) -> Result<()> {
        let temp = TempPath::new(&self.system_dir("tmp"));
        let mut file = File::create_new(temp.path())?;
        file.write_all(&serde_json::to_vec(settings).map_err(io::Error::from)?)?;
        file.sync_all()?;
        let dir = self.system_dir("meta").join(name);
        create_dir(&dir)?;
        temp.persist(&dir.join(SETTINGS_FILE))?;
        Ok(sync_dir(&dir)?)
    }

    pub fn create_bucket(&self, name: &str, settings: &BucketSettings) -> Result<BucketInfo> {
        if self.bucket_dir(name).is_ok() {
            return Err(Error::BucketExists);
        }
        if !is_creatable_bucket_name(name) {
            return Err(Error::InvalidBucketName);
        }
        // Exclusive, so that nobody writes to a bucket that a power cut could still undo.
        let _tree = write(&self.tree);
        match fs::create_dir(self.root.join(name)) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Err(Error::BucketExists),
            other => other?,
        }
        sync_dir(&self.root)?;
        if *settings != BucketSettings::default() {
            self.write_settings(name, settings)?;
        } else {
            // Left from a bucket whose directory was removed by hand.
            ignore_missing(fs::remove_file(self.system_dir("meta").join(name).join(SETTINGS_FILE)))?;
        }
        self.head_bucket(name)
    }

    /// Removes a bucket that holds no objects. Only ever removes empty
    /// directories, so a file that appears meanwhile makes this fail.
    pub fn delete_bucket(&self, name: &str) -> Result<()> {
        let dir = self.bucket_dir(name)?;
        let meta = self.system_dir("meta").join(name);
        let _tree = write(&self.tree);
        if contains_object(&dir, &meta)? {
            return Err(Error::BucketNotEmpty);
        }
        ignore_missing(fs::remove_dir_all(dir.join(BUCKET_TEMP_DIR)))?;
        remove_empty_dirs(&dir).map_err(|e| match e.kind() {
            io::ErrorKind::DirectoryNotEmpty | io::ErrorKind::NotADirectory => Error::BucketNotEmpty,
            _ => e.into(),
        })?;
        ignore_missing(fs::remove_dir_all(meta))?;
        // Otherwise they could still write into a new bucket with this name.
        self.drop_uploads(name)?;
        sync_dir(&self.root)?;
        Ok(())
    }
}

/// Counts anything that is not an empty directory, including files shelfgate
/// would not serve: they are still somebody's data.
fn contains_object(dir: &Path, meta: &Path) -> io::Result<bool> {
    if meta.join(DIR_MARKER).exists() {
        return Ok(true);
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_name() == BUCKET_TEMP_DIR {
            continue;
        }
        if !entry.file_type()?.is_dir() || contains_object(&entry.path(), &meta.join(entry.file_name()))? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn remove_empty_dirs(dir: &Path) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        remove_empty_dirs(&entry?.path())?;
    }
    fs::remove_dir(dir)
}
