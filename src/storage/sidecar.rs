//! What a file cannot say about itself, kept as JSON next to the data tree.

use std::fs::{self, File, Metadata};
use std::io::{self, Write};
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use serde::{Deserialize, Serialize};

use super::object::Attrs;
use super::path::parent;
use super::temp::TempPath;
use super::{Result, Storage, ignore_missing, sync_dir};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Sidecar {
    /// `<bucket>/<key>`, to finish an interrupted write after a crash.
    #[serde(default)]
    pub object: String,
    /// Size and mtime of the file this describes; if they differ, the file was changed by someone else.
    pub size: u64,
    pub mtime_ns: i64,
    pub etag: String,
    /// `None` if nobody computed checksums yet; the ETag is then meaningless too.
    pub crc32c: Option<u32>,
    /// Part sizes of a multipart upload; needed to recompute its ETag.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parts: Vec<u64>,
    pub metageneration: i64,
    #[serde(flatten)]
    pub attrs: Attrs,
}

impl Sidecar {
    pub fn describes(&self, file: &Metadata) -> bool {
        const SECOND: i64 = 1_000_000_000;
        let actual = mtime_ns(file);
        let same_time = self.mtime_ns == actual
            // Archives and copies often keep whole seconds only.
            || (actual % SECOND == 0 && self.mtime_ns.div_euclid(SECOND) == actual / SECOND);
        self.size == file.len() && same_time
    }

    /// Reads a sidecar. A damaged one counts as missing, because the object itself is still fine.
    pub fn read(path: &Path) -> io::Result<Option<Self>> {
        let bytes = match fs::read(path) {
            Ok(b) => b,
            Err(e) if is_absent(&e) => return Ok(None),
            Err(e) => return Err(e),
        };
        match serde_json::from_slice(&bytes) {
            Ok(s) => Ok(Some(s)),
            Err(e) => {
                tracing::warn!(path = %path.display(), error = %e, "ignoring damaged sidecar");
                Ok(None)
            }
        }
    }
}

fn is_absent(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::NotFound
            | io::ErrorKind::NotADirectory
            | io::ErrorKind::IsADirectory
            // Too long, which only happens to files placed by hand.
            | io::ErrorKind::InvalidFilename
    )
}

pub(super) fn mtime_ns(m: &Metadata) -> i64 {
    m.mtime().saturating_mul(1_000_000_000).saturating_add(m.mtime_nsec())
}

impl Storage {
    /// Writes a sidecar to a temporary file, so that a full disk is noticed
    /// before the object is replaced.
    pub(super) fn stage_sidecar(&self, sidecar: &Sidecar) -> Result<TempPath> {
        let temp = TempPath::new(&self.system_dir("tmp"));
        let mut file = File::create_new(temp.path())?;
        file.write_all(&serde_json::to_vec(sidecar).map_err(io::Error::from)?)?;
        file.sync_all()?;
        sync_dir(&self.system_dir("tmp"))?;
        Ok(temp)
    }

    /// The directory must exist, see [`Storage::prepare`].
    pub(super) fn place_sidecar(&self, staged: TempPath, target: &Path) -> Result<()> {
        staged.persist(target)?;
        sync_dir(parent(target))?;
        Ok(())
    }

    /// Finishes writes that a crash interrupted after the file was replaced but
    /// before its sidecar was. Otherwise new content would get old headers.
    pub(super) fn adopt_staged_sidecars(&self) -> Result<()> {
        for entry in fs::read_dir(self.system_dir("tmp"))? {
            let path = entry?.path();
            let Some(sidecar) = Sidecar::read(&path)? else { continue };
            let Some((bucket, key)) = sidecar.object.split_once('/') else { continue };
            let Ok(location) = self.locate(bucket, key) else { continue };
            let is_written = location.stat()?.is_some_and(|file| {
                location.is_dir || (sidecar.size == file.len() && sidecar.mtime_ns == mtime_ns(&file))
            });
            if is_written {
                let _tree = self.prepare(&location)?;
                self.place_sidecar(TempPath::adopt(path), &location.sidecar)?;
            }
        }
        Ok(())
    }

    /// Removes sidecars left from when an outside change turned a file into a
    /// directory or the other way round.
    pub(super) fn clear_way(&self, target: &Path) -> io::Result<()> {
        if target.is_dir() {
            fs::remove_dir_all(target)?;
        }
        let meta = self.system_dir("meta");
        for dir in target.ancestors().skip(1).take_while(|p| *p != meta) {
            if dir.is_file() {
                ignore_missing(fs::remove_file(dir))?;
            }
        }
        Ok(())
    }
}
