//! Ordered listing by walking directories, without an index.

use std::fs;
use std::io;
use std::path::Path;

use regex::Regex;

use super::path::{DIR_MARKER, check_key};
use super::{Error, ObjectInfo, Result, Storage, is_reserved};

#[derive(Debug, Clone, Default)]
pub struct ListQuery {
    pub prefix: String,
    pub delimiter: Option<String>,
    /// Only names greater than this are returned.
    pub after: Option<String>,
    pub max: usize,
    /// Only names from this one on are returned.
    pub start: String,
    /// Only names before this one are returned.
    pub end: Option<String>,
    /// Applies to keys and common prefixes.
    pub glob: Option<Regex>,
    /// Return a key that is its own common prefix, like "a/", as an object as well.
    pub trailing_delimiter: bool,
}

#[derive(Debug, Default)]
pub struct Listing {
    pub objects: Vec<ObjectInfo>,
    pub prefixes: Vec<String>,
    /// The last name on this page, when there are more. Pass it as `after`.
    pub next: Option<String>,
}

struct Walk<'a> {
    query: &'a ListQuery,
    after: &'a str,
    names: Vec<Name>,
    truncated: bool,
}

enum Name {
    Object(String),
    Prefix(String),
}

impl Storage {
    /// Lists names in byte order, as both protocols require.
    pub fn list(&self, bucket: &str, query: &ListQuery) -> Result<Listing> {
        let bucket_dir = self.bucket_dir(bucket)?;
        let mut listing = Listing::default();
        if query.max == 0 {
            return Ok(listing);
        }
        let mut walk =
            Walk { query, after: query.after.as_deref().unwrap_or(""), names: Vec::new(), truncated: false };
        walk.dir(&bucket_dir, &self.system_dir("meta").join(bucket), "")?;

        if walk.truncated {
            listing.next = walk.names.last().map(|n| match n {
                Name::Object(s) | Name::Prefix(s) => s.clone(),
            });
        }
        for name in walk.names {
            match name {
                Name::Prefix(p) => listing.prefixes.push(p),
                Name::Object(key) => match self.head(bucket, &key) {
                    Ok(info) => listing.objects.push(info),
                    // Deleted since the walk.
                    Err(Error::NoSuchKey) => {}
                    // In a directory that shows its names but nothing else.
                    Err(Error::Io(e)) if e.kind() == io::ErrorKind::PermissionDenied => {
                        tracing::warn!(bucket, key, error = %e, "leaving out an object that cannot be read");
                    }
                    Err(e) => return Err(e),
                },
            }
        }
        Ok(listing)
    }
}

impl Walk<'_> {
    /// Visits everything below `dir`, whose keys all start with `base`.
    /// Returns `false` when the page is full.
    fn dir(&mut self, dir: &Path, meta: &Path, base: &str) -> io::Result<bool> {
        if !base.is_empty() && meta.join(DIR_MARKER).exists() && !self.name(base) {
            return Ok(false);
        }
        let entries = match fs::read_dir(dir) {
            Err(e) if !base.is_empty() && e.kind() == io::ErrorKind::NotFound => return Ok(true),
            // Such as `lost+found`. One of them must not hide everything else.
            Err(e)
                if !base.is_empty()
                    && matches!(
                        e.kind(),
                        io::ErrorKind::PermissionDenied | io::ErrorKind::InvalidFilename
                    ) =>
            {
                tracing::warn!(path = %dir.display(), error = %e, "leaving out a directory that cannot be read");
                return Ok(true);
            }
            other => other?,
        };
        let mut names = Vec::new();
        for entry in entries {
            let entry = entry?;
            let Ok(name) = entry.file_name().into_string() else { continue };
            if is_reserved(&name) {
                continue;
            }
            let kind = entry.file_type()?;
            let mut full = format!("{base}{name}");
            if kind.is_dir() {
                // The slash takes part in ordering: "a.txt" sorts before "a/b".
                full.push('/');
                let prefix = &self.query.prefix;
                if (full.starts_with(prefix.as_str()) || prefix.starts_with(&full))
                    && (full.as_str() > self.after || self.after.starts_with(&full))
                    && (self.is_in_range(&full) || self.query.start.starts_with(&full))
                {
                    names.push(full);
                }
            } else if kind.is_file()
                && full.starts_with(&self.query.prefix)
                && full.as_str() > self.after
                && self.is_in_range(&full)
            {
                names.push(full);
            }
        }
        names.sort_unstable();
        for full in names {
            let go_on = if full.ends_with('/') && !self.collapses(&full) {
                let name = &full[base.len()..full.len() - 1];
                self.dir(&dir.join(name), &meta.join(name), &full)?
            } else {
                self.name(&full)
            };
            if !go_on {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn is_in_range(&self, key: &str) -> bool {
        key >= self.query.start.as_str() && self.query.end.as_deref().is_none_or(|end| key < end)
    }

    /// Whether a directory is reported as one common prefix instead of being visited.
    fn collapses(&self, dir: &str) -> bool {
        // Then only a visit shows whether anything in there is in the range.
        let is_cut = |bound: &str| bound.len() > dir.len() && bound.starts_with(dir);
        if is_cut(&self.query.start) || self.query.end.as_deref().is_some_and(is_cut) {
            return false;
        }
        self.query.delimiter.as_deref() == Some("/")
            && dir.len() > self.query.prefix.len()
            && dir.starts_with(&self.query.prefix)
    }

    /// Records a key, or the common prefix it falls under. Returns `false` when the page is full.
    fn name(&mut self, key: &str) -> bool {
        let Some(rest) = key.strip_prefix(self.query.prefix.as_str()) else { return true };
        if !self.is_in_range(key) {
            return true;
        }
        let delimiter = self.query.delimiter.as_deref().filter(|d| !d.is_empty());
        let name = match delimiter.and_then(|d| rest.find(d).map(|i| i + d.len())) {
            Some(end) => Name::Prefix(key[..self.query.prefix.len() + end].to_owned()),
            None => Name::Object(key.to_owned()),
        };
        match &name {
            Name::Prefix(p) if p.as_str() <= self.after => return true,
            Name::Prefix(p) if matches!(self.names.last(), Some(Name::Prefix(last)) if last == p) => {
                return true;
            }
            Name::Object(k) if k.as_str() <= self.after => return true,
            // For example a path too long to be a key; `fsck` reports these.
            Name::Object(k) if check_key(k).is_err() => return true,
            _ => {}
        }
        let (Name::Prefix(text) | Name::Object(text)) = &name;
        if self.query.glob.as_ref().is_some_and(|glob| !glob.is_match(text)) {
            return true;
        }
        if self.names.len() >= self.query.max {
            self.truncated = true;
            return false;
        }
        if self.query.trailing_delimiter && matches!(&name, Name::Prefix(p) if p == key) {
            // On the same page, because the next one starts after this name. If there
            // is only a directory and no object, `list` finds out.
            self.names.push(Name::Object(key.to_owned()));
        }
        self.names.push(name);
        true
    }
}
