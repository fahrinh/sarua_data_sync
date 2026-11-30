//! Local repository path layout and format marker.

use std::fs;
use std::path::{Path, PathBuf};

use crate::error::{Error, Result};
use crate::fsutil::{atomic_write, write_new};
use crate::hash::ObjectId;
use crate::store::codec::ObjectKind;

/// Current repository format marker.
pub const FORMAT_PREFIX: &str = "sarua-repo-v";
/// Current repository format version.
pub const FORMAT_VERSION: u32 = 1;

/// Paths inside one local repository.
#[derive(Clone, Debug)]
pub struct RepoLayout {
    root: PathBuf,
}

impl RepoLayout {
    /// Creates a layout rooted at `root`.
    #[must_use]
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// Repository root.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Format marker path.
    #[must_use]
    pub fn format_path(&self) -> PathBuf {
        self.root.join("format")
    }

    /// Objects directory.
    #[must_use]
    pub fn objects_dir(&self) -> PathBuf {
        self.root.join("objects")
    }

    /// Chunk objects directory.
    #[must_use]
    pub fn chunks_dir(&self) -> PathBuf {
        self.objects_dir().join("chunks")
    }

    /// File manifest objects directory.
    #[must_use]
    pub fn files_dir(&self) -> PathBuf {
        self.objects_dir().join("files")
    }

    /// Snapshot index directory.
    #[must_use]
    pub fn indexes_dir(&self) -> PathBuf {
        self.root.join("indexes")
    }

    /// Integrity check index directory.
    #[must_use]
    pub fn check_indexes_dir(&self) -> PathBuf {
        self.root.join("check").join("indexes")
    }

    /// Refs directory.
    #[must_use]
    pub fn refs_dir(&self) -> PathBuf {
        self.root.join("refs")
    }

    /// Tags directory.
    #[must_use]
    pub fn tags_dir(&self) -> PathBuf {
        self.refs_dir().join("tags")
    }

    /// Latest snapshot ref.
    #[must_use]
    pub fn latest_ref(&self) -> PathBuf {
        self.refs_dir().join("latest")
    }

    /// Last synchronized baseline ref.
    #[must_use]
    pub fn latest_sync_ref(&self) -> PathBuf {
        self.refs_dir().join("latest-sync")
    }

    /// Tag ref path.
    #[must_use]
    pub fn tag_ref(&self, tag: &str) -> PathBuf {
        self.tags_dir().join(tag)
    }

    /// Sync-source binding path.
    #[must_use]
    pub fn sync_source_path(&self) -> PathBuf {
        self.root.join("sync-source.cbor")
    }

    /// Local state directory.
    #[must_use]
    pub fn state_dir(&self) -> PathBuf {
        self.root.join("state")
    }

    /// File-state cache path.
    #[must_use]
    pub fn file_state_path(&self) -> PathBuf {
        self.state_dir().join("file-state-v1.cbor")
    }

    /// Full-latest cache path.
    #[must_use]
    pub fn full_latest_path(&self) -> PathBuf {
        self.state_dir().join("full-latest-v1.cbor")
    }

    /// Marker recording that on-demand asset downloads were enabled.
    #[must_use]
    pub fn asset_marker_path(&self) -> PathBuf {
        self.state_dir().join("asset-downloads-v1")
    }

    /// Repo lock path.
    #[must_use]
    pub fn lock_path(&self) -> PathBuf {
        self.root.join("lock")
    }

    /// Temporary staging directory.
    #[must_use]
    pub fn tmp_dir(&self) -> PathBuf {
        self.root.join("tmp")
    }

    /// Path for one object.
    #[must_use]
    pub fn object_path(&self, kind: ObjectKind, id: ObjectId) -> PathBuf {
        let hex = id.to_hex();
        let prefix = &hex[..2];
        let rest = &hex[2..];
        match kind {
            ObjectKind::Chunk => self.chunks_dir().join(prefix).join(rest),
            ObjectKind::File => self.files_dir().join(prefix).join(rest),
            ObjectKind::Index => self.indexes_dir().join(&hex),
            ObjectKind::Check => self.check_indexes_dir().join(&hex),
            ObjectKind::AssetState => self.state_dir().join("objects").join(prefix).join(rest),
        }
    }

    /// Cloud-relative key for one object. Used by the cloud repo facade.
    #[must_use]
    pub fn object_key(kind: ObjectKind, id: ObjectId) -> String {
        let hex = id.to_hex();
        let (prefix, rest) = hex.split_at(2);
        match kind {
            ObjectKind::Chunk => format!("objects/chunks/{prefix}/{rest}"),
            ObjectKind::File => format!("objects/files/{prefix}/{rest}"),
            ObjectKind::Index => format!("indexes/{hex}"),
            ObjectKind::Check => format!("check/indexes/{hex}"),
            ObjectKind::AssetState => format!("state/objects/{prefix}/{rest}"),
        }
    }

    /// Ensures all repository directories exist.
    pub fn ensure_directories(&self) -> Result<()> {
        for directory in [
            self.chunks_dir(),
            self.files_dir(),
            self.indexes_dir(),
            self.check_indexes_dir(),
            self.tags_dir(),
            self.state_dir(),
            self.tmp_dir(),
        ] {
            fs::create_dir_all(&directory)?;
        }
        Ok(())
    }

    /// Writes the format marker if missing, validating an existing marker.
    pub fn ensure_format(&self) -> Result<()> {
        let path = self.format_path();
        if path.exists() {
            let version = self.read_format_version()?;
            if version != FORMAT_VERSION {
                return Err(Error::UnsupportedRepoVersion(version));
            }
            return Ok(());
        }
        write_new(
            &path,
            format!("{FORMAT_PREFIX}{FORMAT_VERSION}\n").as_bytes(),
            Some(0o600),
        )?;
        Ok(())
    }

    /// Reads and validates the repository format version.
    pub fn read_format_version(&self) -> Result<u32> {
        let value = fs::read_to_string(self.format_path())?;
        parse_format(&value)
    }

    /// Returns true when a format marker exists.
    #[must_use]
    pub fn is_initialized(&self) -> bool {
        self.format_path().is_file()
    }

    /// Writes a ref atomically.
    pub fn write_ref(&self, path: &Path, id: ObjectId) -> Result<()> {
        atomic_write(path, id.to_hex().as_bytes(), Some(0o600))
    }

    /// Reads a ref, validating canonical lowercase hex.
    pub fn read_ref(&self, path: &Path) -> Result<ObjectId> {
        let value = fs::read_to_string(path)?;
        crate::model::validate_ref_id(value.trim())
    }
}

fn parse_format(value: &str) -> Result<u32> {
    let trimmed = value.trim();
    let raw = trimmed
        .strip_prefix(FORMAT_PREFIX)
        .ok_or_else(|| Error::RepoFatal("invalid repository format marker".to_owned()))?;
    let version = raw
        .parse::<u32>()
        .map_err(|_| Error::RepoFatal("invalid repository format version".to_owned()))?;
    if version != FORMAT_VERSION {
        return Err(Error::UnsupportedRepoVersion(version));
    }
    Ok(version)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn initializes_format_once() {
        let directory = tempfile::tempdir().unwrap();
        let layout = RepoLayout::new(directory.path());
        layout.ensure_format().unwrap();
        layout.ensure_format().unwrap();
        assert_eq!(layout.read_format_version().unwrap(), FORMAT_VERSION);
    }

    #[test]
    fn rejects_unknown_format() {
        let directory = tempfile::tempdir().unwrap();
        let layout = RepoLayout::new(directory.path());
        fs::write(layout.format_path(), "sarua-repo-v99\n").unwrap();
        assert!(matches!(
            layout.read_format_version(),
            Err(Error::UnsupportedRepoVersion(99))
        ));
    }
}
