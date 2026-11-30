//! Repository reset and temporary checkout cleanup.

use std::fs;
use std::path::Path;

use crate::error::Result;

use super::open::RepoInner;

impl RepoInner {
    /// Removes all repository metadata and reinitializes an empty repository.
    pub(crate) fn reset_sync(&self) -> Result<()> {
        let _guard = self.lock_exclusive()?;
        match fs::remove_dir_all(self.layout.root()) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        self.layout.ensure_format()?;
        self.layout.ensure_directories()?;
        self.store.clear_caches();
        self.replace_asset_runtime(None);
        self.set_object_source_inner(None);
        Ok(())
    }

    /// Removes temporary files created by this library in the workspace.
    pub(crate) fn cleanup_checkout_temps_sync(&self) -> Result<u64> {
        let _guard = self.lock_exclusive()?;
        cleanup_directory(&self.data_path, 0)
    }
}

fn cleanup_directory(directory: &Path, depth: usize) -> Result<u64> {
    if depth > 256 {
        return Ok(0);
    }
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    let mut released = 0_u64;
    for entry in entries {
        let entry = entry?;
        let metadata = fs::symlink_metadata(entry.path())?;
        if metadata.file_type().is_symlink() {
            continue;
        }
        if metadata.is_dir() {
            released += cleanup_directory(&entry.path(), depth + 1)?;
            continue;
        }
        if !metadata.is_file() {
            continue;
        }
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with(".sarua-tmp-") {
            released += metadata.len();
            match fs::remove_file(entry.path()) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
    Ok(released)
}
