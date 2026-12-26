//! Compares files and sidecars. Never changes object data.

use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use super::bucket::{BucketSettings, SETTINGS_FILE};
use super::path::{DIR_MARKER, check_key, is_accessible_bucket_name, lstat};
use super::sidecar::{Sidecar, mtime_ns};
use super::temp::hash_ranges;
use super::upload::multipart_etag;
use super::{Error, Result, SYSTEM_DIR, Storage, ignore_missing};

#[derive(Debug, Clone, Copy, Default)]
pub struct Options {
    /// Read every file and compare it with its recorded checksums.
    pub verify: bool,
    /// Delete orphaned sidecars and refresh outdated ones. Sidecars of a bucket
    /// without any files are kept.
    pub repair: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// The name, file type or permissions prevent serving it over the API.
    Unservable,
    /// The file was changed outside shelfgate, so its checksums are out of date.
    Outdated,
    /// The sidecar describes a file that is gone.
    Orphan,
    /// The sidecar cannot be parsed.
    Damaged,
    /// Size and mtime are unchanged but the content is not what was uploaded.
    Corrupt,
}

#[derive(Debug)]
pub struct Problem {
    pub kind: Kind,
    pub path: PathBuf,
    pub repaired: bool,
}

#[derive(Debug, Default)]
pub struct Report {
    pub objects: u64,
    /// Objects nobody computed checksums for. Normal for files placed by hand.
    pub without_checksums: u64,
    pub problems: Vec<Problem>,
}

impl Report {
    fn add(&mut self, kind: Kind, path: &Path, repaired: bool) {
        self.problems.push(Problem { kind, path: path.to_owned(), repaired });
    }

    pub fn is_clean(&self) -> bool {
        self.problems.iter().all(|p| p.repaired)
    }
}

impl Storage {
    /// With `repair`, the caller must hold the exclusive lock.
    pub fn fsck(&self, options: Options) -> Result<Report> {
        let mut report = Report::default();
        let meta = self.system_dir("meta");
        for entry in sorted(&self.root)? {
            let name = entry.file_name();
            if name == SYSTEM_DIR {
                continue;
            }
            match name.to_str() {
                Some(n) if entry.file_type()?.is_dir() && is_accessible_bucket_name(n) => {
                    self.check_files(&entry.path(), &meta.join(n), "", options, &mut report)?;
                }
                _ => report.add(Kind::Unservable, &entry.path(), false),
            }
        }
        for entry in sorted(&meta)? {
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let data = self.root.join(entry.file_name());
            // The disk of this bucket may just not be mounted.
            let is_empty = !lstat(&data)?.is_some_and(|m| m.is_dir())
                || sorted(&data)?.iter().all(|e| e.file_name() == super::temp::BUCKET_TEMP_DIR);
            let options = Options { repair: options.repair && !is_empty, ..options };
            self.check_sidecars(&entry.path(), &data, options, &mut report)?;
        }
        Ok(report)
    }

    fn check_files(
        &self,
        dir: &Path,
        meta: &Path,
        base: &str,
        options: Options,
        report: &mut Report,
    ) -> Result<()> {
        let entries = match sorted(dir) {
            Err(e) if !base.is_empty() && is_unservable(&e) => {
                report.add(Kind::Unservable, dir, false);
                return Ok(());
            }
            other => other?,
        };
        for entry in entries {
            let path = entry.path();
            let name = entry.file_name();
            if base.is_empty() && name == super::temp::BUCKET_TEMP_DIR {
                continue;
            }
            let kind = entry.file_type()?;
            let Some(key) = name.to_str().map(|n| format!("{base}{n}")) else {
                report.add(Kind::Unservable, &path, false);
                continue;
            };
            if check_key(&key).is_err() || !(kind.is_dir() || kind.is_file()) {
                report.add(Kind::Unservable, &path, false);
            } else if kind.is_dir() {
                self.check_files(&path, &meta.join(&name), &format!("{key}/"), options, report)?;
            } else {
                match self.check_file(&path, &meta.join(&name), options, report) {
                    // Deleted meanwhile.
                    Err(Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => continue,
                    Err(Error::Io(e)) if is_unservable(&e) => report.add(Kind::Unservable, &path, false),
                    other => other?,
                }
                report.objects += 1;
            }
        }
        Ok(())
    }

    fn check_file(
        &self,
        path: &Path,
        sidecar_path: &Path,
        options: Options,
        report: &mut Report,
    ) -> Result<()> {
        let file = fs::symlink_metadata(path)?;
        // Damaged sidecars are reported by `check_sidecars`.
        let Some(mut sidecar) = Sidecar::read(sidecar_path)? else {
            report.without_checksums += 1;
            return Ok(());
        };
        let has_checksums = sidecar.crc32c.is_some();
        if !has_checksums {
            report.without_checksums += 1;
        }
        if !has_checksums || !sidecar.describes(&file) {
            if options.repair {
                let (md5, crc32c) = hash_ranges(&mut File::open(path)?, &[file.len()])?;
                sidecar.size = file.len();
                sidecar.mtime_ns = mtime_ns(&file);
                sidecar.etag = hex::encode(md5[0]);
                sidecar.crc32c = Some(crc32c);
                sidecar.parts.clear();
                self.place_sidecar(self.stage_sidecar(&sidecar)?, sidecar_path)?;
            }
            if has_checksums {
                report.add(Kind::Outdated, path, options.repair);
            }
        } else if options.verify {
            let whole = [file.len()];
            let parts = if sidecar.parts.is_empty() { &whole[..] } else { &sidecar.parts };
            let (md5, crc32c) = hash_ranges(&mut File::open(path)?, parts)?;
            let md5: Vec<_> = md5.iter().map(hex::encode).collect();
            let etag = if sidecar.parts.is_empty() {
                md5.first().cloned()
            } else {
                multipart_etag(&md5.iter().map(String::as_str).collect::<Vec<_>>())
            };
            if Some(crc32c) != sidecar.crc32c || etag.as_ref() != Some(&sidecar.etag) {
                report.add(Kind::Corrupt, path, false);
            }
        }
        Ok(())
    }

    /// Finds sidecars without a file. `meta` and `data` are the same place in the two trees.
    fn check_sidecars(&self, meta: &Path, data: &Path, options: Options, report: &mut Report) -> Result<()> {
        for entry in sorted(meta)? {
            let path = entry.path();
            if entry.file_type()?.is_dir() {
                self.check_sidecars(&path, &data.join(entry.file_name()), options, report)?;
                if options.repair {
                    // Fails, as it should, unless the directory is empty.
                    let _ = fs::remove_dir(&path);
                }
                continue;
            }
            if entry.file_name() == SETTINGS_FILE {
                if serde_json::from_slice::<BucketSettings>(&fs::read(&path)?).is_err() {
                    if options.repair {
                        ignore_missing(fs::remove_file(&path))?;
                    }
                    report.add(Kind::Damaged, &path, options.repair);
                }
                continue;
            }
            let described = if entry.file_name() == DIR_MARKER {
                lstat(data).map(|m| m.is_some_and(|m| m.is_dir()))
            } else {
                lstat(&data.join(entry.file_name())).map(|m| m.is_some_and(|m| m.is_file()))
            };
            // Without permission to look, assume the file is there.
            let described = described.unwrap_or(true);
            let kind = match described {
                false => Kind::Orphan,
                true if Sidecar::read(&path)?.is_none() => Kind::Damaged,
                true => continue,
            };
            if options.repair {
                ignore_missing(fs::remove_file(&path))?;
            }
            report.add(kind, &path, options.repair);
        }
        Ok(())
    }
}

fn is_unservable(e: &io::Error) -> bool {
    matches!(e.kind(), io::ErrorKind::PermissionDenied | io::ErrorKind::InvalidFilename)
}

fn sorted(dir: &Path) -> io::Result<Vec<fs::DirEntry>> {
    let entries = match fs::read_dir(dir) {
        // Deleted meanwhile.
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        other => other?,
    };
    let mut entries = entries.collect::<io::Result<Vec<_>>>()?;
    entries.sort_by_key(fs::DirEntry::file_name);
    Ok(entries)
}
