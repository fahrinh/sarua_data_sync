//! Filesystem primitives: safe relative paths, atomic writes, locks, and metadata.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fs4::fs_std::FileExt;
use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use time::OffsetDateTime;

use crate::error::{Error, Result};

const MAX_PATH_LEN: usize = 4096;
const MAX_COMPONENT_LEN: usize = 255;

/// A normalized, root-relative workspace path.
///
/// The canonical representation always starts with `/`, uses `/` as the
/// separator, contains no `.` or `..` components, and rejects characters that
/// are ambiguous or dangerous on Windows.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RelPath(String);

impl RelPath {
    /// Parses and normalizes a relative path.
    pub fn parse(value: &str) -> Result<Self> {
        if value.is_empty() {
            return Err(Error::invalid_path("path is empty"));
        }
        if value.contains('\0') {
            return Err(Error::invalid_path("path contains NUL"));
        }
        if value.len() > MAX_PATH_LEN {
            return Err(Error::invalid_path("path is too long"));
        }

        let normalized = value.replace('\\', "/");
        if normalized.starts_with("//") {
            return Err(Error::invalid_path("UNC paths are not supported"));
        }
        let stripped = normalized.trim_start_matches('/');
        if stripped.is_empty() {
            return Err(Error::invalid_path("path has no components"));
        }

        for component in stripped.split('/') {
            validate_component(component)?;
        }

        Ok(Self(format!("/{stripped}")))
    }

    /// Returns the canonical string, including the leading slash.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the path relative to the workspace root, without a leading slash.
    #[must_use]
    pub fn relative_str(&self) -> &str {
        self.0.trim_start_matches('/')
    }

    /// Converts the path to a host path relative to the workspace root.
    #[must_use]
    pub fn to_relative_path(&self) -> PathBuf {
        PathBuf::from(self.relative_str())
    }

    /// Returns the last component.
    #[must_use]
    pub fn file_name(&self) -> &str {
        self.0.rsplit('/').next().unwrap_or("")
    }

    /// Returns the parent path, or `None` for a top-level entry.
    #[must_use]
    pub fn parent(&self) -> Option<Self> {
        let trimmed = self.0.trim_start_matches('/');
        let (parent, _) = trimmed.rsplit_once('/')?;
        Some(Self(format!("/{parent}")))
    }

    /// Returns true when this path is inside `ancestor` (strictly below it).
    #[must_use]
    pub fn is_under(&self, ancestor: &Self) -> bool {
        let prefix = ancestor.as_str().trim_end_matches('/');
        self.0.starts_with(prefix)
            && self.0.len() > prefix.len()
            && self.0.as_bytes().get(prefix.len()) == Some(&b'/')
    }

    /// Returns true when this path equals `other` or is below it.
    #[must_use]
    pub fn is_under_or_equal(&self, other: &Self) -> bool {
        self == other || self.is_under(other)
    }
}

fn validate_component(component: &str) -> Result<()> {
    if component.is_empty() {
        return Err(Error::invalid_path("path contains an empty component"));
    }
    if component == "." || component == ".." {
        return Err(Error::invalid_path(format!(
            "path contains forbidden component {component:?}"
        )));
    }
    if component.len() > MAX_COMPONENT_LEN {
        return Err(Error::invalid_path("path component is too long"));
    }
    if component.contains(':') {
        return Err(Error::invalid_path(
            "colons are not allowed in repository paths",
        ));
    }
    if component.ends_with('.') || component.ends_with(' ') {
        return Err(Error::invalid_path(
            "components may not end with a dot or space",
        ));
    }
    if component.chars().any(char::is_control) {
        return Err(Error::invalid_path("path contains a control character"));
    }

    let stem = component.split('.').next().unwrap_or(component);
    let upper = stem.to_ascii_uppercase();
    if matches!(
        upper.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    ) {
        return Err(Error::invalid_path(format!(
            "reserved Windows name {component:?}"
        )));
    }
    Ok(())
}

impl fmt::Display for RelPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl fmt::Debug for RelPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "RelPath({:?})", self.0)
    }
}

impl AsRef<str> for RelPath {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl FromStr for RelPath {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::parse(value)
    }
}

impl Serialize for RelPath {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for RelPath {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(D::Error::custom)
    }
}

use std::fmt;

/// Filesystem metadata captured in a portable shape.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsMeta {
    /// File size in bytes.
    pub size: u64,
    /// Last modification time as Unix milliseconds.
    pub modified_ms: i64,
    /// Whether the entry is a directory.
    pub is_dir: bool,
    /// Whether the entry is a regular file.
    pub is_file: bool,
    /// Whether the entry is a symbolic link.
    pub is_symlink: bool,
    /// Whether the entry is read-only.
    pub readonly: bool,
}

impl FsMeta {
    /// Captures metadata from the filesystem.
    pub fn from_metadata(metadata: &fs::Metadata) -> Result<Self> {
        let file_type = metadata.file_type();
        let modified_ms = metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .map_or(0, |duration| {
                i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
            });
        Ok(Self {
            size: metadata.len(),
            modified_ms,
            is_dir: file_type.is_dir(),
            is_file: file_type.is_file(),
            is_symlink: file_type.is_symlink(),
            readonly: metadata.permissions().readonly(),
        })
    }
}

/// Converts a Unix millisecond timestamp to an `OffsetDateTime`.
#[must_use]
pub fn timestamp_from_ms(milliseconds: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(milliseconds) * 1_000_000)
        .unwrap_or(OffsetDateTime::UNIX_EPOCH)
}

/// Returns the current Unix time in milliseconds.
#[must_use]
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_millis()).ok())
        .unwrap_or(0)
}

/// Writes `data` to `path` atomically: same-directory temp file, fsync, rename.
///
/// On platforms where renaming over an existing file is not supported, the
/// destination is removed immediately before the rename. This fallback is not
/// atomic but is only used on those platforms; refs are additionally protected
/// by the repository lock.
pub fn atomic_write(path: &Path, data: &[u8], mode: Option<u32>) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| Error::invalid_path(format!("path has no parent: {}", path.display())))?;
    fs::create_dir_all(parent)?;

    let mut temp = tempfile::Builder::new()
        .prefix(".sarua-tmp-")
        .tempfile_in(parent)?;
    temp.as_file_mut().write_all(data)?;
    temp.as_file_mut().sync_all()?;
    apply_mode(temp.as_file(), mode)?;

    if let Err(error) = temp.persist(path) {
        let persist_error = error.error;
        if persist_error.kind() != std::io::ErrorKind::AlreadyExists {
            return Err(Error::Io(persist_error));
        }
        // Windows cannot rename over an existing destination. The repo lock and
        // temp-file naming keep this window safe from this process.
        fs::remove_file(path)?;
        error
            .file
            .persist(path)
            .map_err(|error| Error::Io(error.error))?;
    }
    sync_dir(parent)?;
    Ok(())
}

/// Creates a file with `create_new` semantics, then writes and fsyncs it.
///
/// Returns `AlreadyExists` if the destination exists.
pub fn write_new(path: &Path, data: &[u8], mode: Option<u32>) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| Error::invalid_path(format!("path has no parent: {}", path.display())))?;
    fs::create_dir_all(parent)?;
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    apply_mode(&file, mode)?;
    file.write_all(data)?;
    file.sync_all()?;
    sync_dir(parent)?;
    Ok(())
}

fn apply_mode(file: &File, mode: Option<u32>) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Some(mode) = mode {
            let mut permissions = file.metadata()?.permissions();
            permissions.set_mode(mode);
            file.set_permissions(permissions)?;
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (file, mode);
    }
    Ok(())
}

/// Fsyncs a directory on Unix so a rename survives a crash. No-op elsewhere.
pub fn sync_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        let directory = File::open(path)?;
        directory.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

/// Reads a file, rejecting content larger than `max_bytes`.
pub fn read_limited(path: &Path, max_bytes: u64) -> Result<Vec<u8>> {
    let file = File::open(path)?;
    let metadata = file.metadata()?;
    if metadata.len() > max_bytes {
        return Err(Error::ObjectTooLarge(metadata.len()));
    }
    let mut data = Vec::with_capacity(usize::try_from(metadata.len()).unwrap_or(0));
    let mut reader = file.take(max_bytes.saturating_add(1));
    reader.read_to_end(&mut data)?;
    if u64::try_from(data.len()).unwrap_or(u64::MAX) > max_bytes {
        return Err(Error::ObjectTooLarge(
            u64::try_from(data.len()).unwrap_or(u64::MAX),
        ));
    }
    Ok(data)
}

/// Sets a file's modification time from Unix milliseconds.
pub fn set_modified(path: &Path, milliseconds: i64) -> Result<()> {
    let millis = milliseconds.unsigned_abs();
    let duration = Duration::from_millis(millis);
    let time = if milliseconds >= 0 {
        UNIX_EPOCH.checked_add(duration)
    } else {
        UNIX_EPOCH.checked_sub(duration)
    }
    .ok_or_else(|| Error::invalid_path("file modification time is out of range"))?;
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_times(fs::FileTimes::new().set_modified(time))?;
    Ok(())
}

/// Resolves a `RelPath` under `root`, ensuring the existing portion of the path
/// does not escape the canonical root through symlinks.
pub fn resolve_under(root: &Path, relative: &RelPath) -> Result<PathBuf> {
    let root_canonical = root.canonicalize().map_err(|error| {
        Error::invalid_path(format!(
            "cannot canonicalize workspace root {}: {error}",
            root.display()
        ))
    })?;
    let candidate = root_canonical.join(relative.to_relative_path());

    let mut existing = candidate.as_path();
    while !existing.exists() {
        existing = existing.parent().ok_or_else(|| {
            Error::invalid_path(format!(
                "path has no existing ancestor: {}",
                candidate.display()
            ))
        })?;
    }
    let existing_canonical = existing.canonicalize()?;
    if !existing_canonical.starts_with(&root_canonical) {
        return Err(Error::invalid_path(format!(
            "path escapes workspace root: {}",
            relative.as_str()
        )));
    }
    Ok(candidate)
}

/// Detects paths that differ only by case. Such paths are unsafe on Windows and
/// on case-insensitive macOS volumes.
pub fn detect_case_collisions<'a>(paths: impl IntoIterator<Item = &'a RelPath>) -> Result<()> {
    let mut seen: std::collections::HashMap<String, &RelPath> = std::collections::HashMap::new();
    for path in paths {
        let key = path.as_str().to_lowercase();
        if let Some(previous) = seen.insert(key, path) {
            if previous != path {
                return Err(Error::PathCollision(format!(
                    "{} collides with {} on a case-insensitive filesystem",
                    previous.as_str(),
                    path.as_str()
                )));
            }
        }
    }
    Ok(())
}

/// Advisory file lock held for the lifetime of the value.
#[derive(Debug)]
pub struct FileLock {
    file: File,
}

impl FileLock {
    /// Acquires an advisory lock, blocking until it is available.
    pub fn acquire(path: &Path, exclusive: bool) -> Result<Self> {
        let file = open_lock_file(path)?;
        if exclusive {
            FileExt::lock_exclusive(&file)?;
        } else {
            FileExt::lock_shared(&file)?;
        }
        Ok(Self { file })
    }

    /// Attempts to acquire an advisory lock without blocking.
    ///
    /// Returns `Ok(None)` when another process holds a conflicting lock.
    pub fn try_acquire(path: &Path, exclusive: bool) -> Result<Option<Self>> {
        let file = open_lock_file(path)?;
        let acquired = if exclusive {
            FileExt::try_lock_exclusive(&file)?
        } else {
            FileExt::try_lock_shared(&file)?
        };
        if acquired {
            Ok(Some(Self { file }))
        } else {
            Ok(None)
        }
    }
}

fn open_lock_file(path: &Path) -> Result<File> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    Ok(OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?)
}

impl Drop for FileLock {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.file);
    }
}

/// Returns available bytes on the filesystem containing `path`.
pub fn available_space(path: &Path) -> Result<u64> {
    fs2::available_space(path).map_err(Error::Io)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_paths() {
        assert_eq!(RelPath::parse("a/b.txt").unwrap().as_str(), "/a/b.txt");
        assert_eq!(RelPath::parse("/a\\b.txt").unwrap().as_str(), "/a/b.txt");
        assert_eq!(RelPath::parse("/a/b/c").unwrap().file_name(), "c");
        assert_eq!(
            RelPath::parse("/a/b/c").unwrap().parent().unwrap().as_str(),
            "/a/b"
        );
    }

    #[test]
    fn rejects_escapes_and_ambiguous_paths() {
        for value in [
            "", "/", "/a/../b", "/a/./b", "/a//b", "/a:b", "/a/CON", "/a/b.", "/a/b ", "/a/\0b",
        ] {
            assert!(RelPath::parse(value).is_err(), "accepted {value:?}");
        }
    }

    #[test]
    fn atomic_write_replaces_content() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("file");
        atomic_write(&path, b"one", None).unwrap();
        atomic_write(&path, b"two", None).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"two");
    }

    #[test]
    fn detects_case_collisions() {
        let paths = [
            RelPath::parse("/a/B").unwrap(),
            RelPath::parse("/a/b").unwrap(),
        ];
        assert!(detect_case_collisions(&paths).is_err());
    }
}
