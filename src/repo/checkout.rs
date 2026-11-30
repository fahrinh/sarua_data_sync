//! Checkout application with preflight hooks and atomic file replacement.

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use crate::error::{CheckoutError, Error, Result};
use crate::fsutil::{RelPath, atomic_write};
use crate::hash::ObjectId;
use crate::hooks::{CheckoutPlan, CheckoutProgress};
use crate::model::{FileManifest, SnapshotIndex};
use crate::repo::file_state::{FileStamp, FileState, save_file_state};
use crate::store::ObjectStore;

use super::open::RepoInner;
use super::scan::ScannedFile;
use super::{CheckoutOptions, CheckoutOutcome};

impl RepoInner {
    /// Checks out an index into the workspace.
    pub(crate) fn checkout_sync(
        &self,
        id: ObjectId,
        options: &CheckoutOptions,
    ) -> Result<CheckoutOutcome> {
        let _guard = self.lock_exclusive()?;
        let asset_state = self.asset_state_for_index()?;
        let deferred = asset_state
            .as_ref()
            .map(|state| &state.deferred)
            .cloned()
            .unwrap_or_default();
        let index = self.store.get_index(id)?;
        let target_files = self.get_files_sync(&index.files)?;
        let target_by_path: HashMap<RelPath, Arc<FileManifest>> = target_files
            .iter()
            .map(|file| (file.path.clone(), Arc::clone(file)))
            .collect();
        let scanned = self.scan_workspace_sync()?;
        let scanned_by_path: HashMap<&RelPath, &ScannedFile> =
            scanned.iter().map(|file| (&file.path, file)).collect();

        let mut upserts = Vec::new();
        for file in &target_files {
            if deferred.contains_key(&file.path) {
                continue;
            }
            let unchanged = scanned_by_path.get(&file.path).is_some_and(|scan| {
                scan.metadata.is_file
                    && scan.metadata.size == file.size
                    && scan.metadata.modified_ms / 1000 == file.sec_updated()
            });
            if !unchanged {
                upserts.push(file.as_ref().clone());
            }
        }

        let mut removes = Vec::new();
        for scan in &scanned {
            if target_by_path.contains_key(&scan.path) || deferred.contains_key(&scan.path) {
                continue;
            }
            removes.push(FileManifest::removal(
                scan.path.clone(),
                scan.metadata.size,
                scan.metadata.modified_ms,
            ));
        }

        let outcome = CheckoutOutcome {
            upserts: upserts.clone(),
            removes: removes.clone(),
        };
        if upserts.is_empty() && removes.is_empty() {
            self.save_checkout_state(index.as_ref(), &target_files)?;
            return Ok(outcome);
        }

        let hooks = options.hooks.as_deref();
        if let Some(hooks) = hooks {
            hooks
                .apply()
                .map_err(|error| Error::Checkout(CheckoutError::new("apply", false, error)))?;
        }

        let reader_files = target_by_path.clone();
        let store = Arc::clone(&self.store);
        let mut plan = CheckoutPlan::new(upserts.clone(), removes.clone()).with_reader(
            move |path: &RelPath| {
                let file = reader_files.get(path).ok_or_else(|| {
                    Error::NotFoundObject(format!("checkout path {}", path.as_str()))
                })?;
                open_file_with_store(&store, file)
            },
        );
        if let Some(hooks) = hooks {
            hooks
                .preflight(&plan)
                .map_err(|error| Error::Checkout(CheckoutError::new("preflight", false, error)))?;
        }
        plan.clear_reader();

        if let Some(hooks) = hooks {
            hooks
                .before(&upserts)
                .map_err(|error| Error::Checkout(CheckoutError::new("before", false, error)))?;
        }

        let total = upserts.len();
        for (position, file) in upserts.iter().enumerate() {
            let data = self.open_file_sync(file)?;
            let absolute = self.absolute_path(&file.path);
            atomic_write(&absolute, &data, None)
                .map_err(|error| Error::Checkout(CheckoutError::new("apply files", true, error)))?;
            crate::fsutil::set_modified(&absolute, file.updated_ms)?;
            crate::repo::file_state::mark_file_changed(&absolute);
            if let Some(hooks) = hooks {
                hooks.progress(&CheckoutProgress {
                    path: file.path.clone(),
                    written: u64::try_from(data.len()).unwrap_or(u64::MAX),
                    size: file.size,
                    count: position + 1,
                    total,
                });
                hooks.committed(file);
            }
        }

        for file in &removes {
            let absolute = self.absolute_path(&file.path);
            match fs::remove_file(&absolute) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(Error::Checkout(CheckoutError::new(
                        "remove files",
                        true,
                        error,
                    )));
                }
            }
            if let Some(hooks) = hooks {
                hooks.removed(file);
            }
        }

        if let Some(hooks) = hooks {
            hooks.applied();
        }
        self.save_checkout_state(index.as_ref(), &target_files)?;
        remove_empty_directories(&self.data_path, &self.data_path, 0)?;
        Ok(outcome)
    }

    fn save_checkout_state(
        &self,
        index: &SnapshotIndex,
        files: &[Arc<FileManifest>],
    ) -> Result<()> {
        let mut state = FileState::new(index.id, self.data_path_string(), &self.device.id);
        for file in files {
            let absolute = self.absolute_path(&file.path);
            let metadata = match fs::symlink_metadata(&absolute) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
                continue;
            }
            state.remember(
                file.path.clone(),
                file.id()?,
                FileStamp::from_metadata(&absolute, &metadata),
            );
        }
        save_file_state(&self.layout.file_state_path(), &state)
    }
}

fn open_file_with_store(store: &ObjectStore, file: &FileManifest) -> Result<Vec<u8>> {
    file.validate()?;
    let mut data = Vec::with_capacity(usize::try_from(file.size).unwrap_or(0));
    for chunk_id in &file.chunks {
        data.extend_from_slice(&store.get_chunk(*chunk_id)?);
    }
    if u64::try_from(data.len()).unwrap_or(u64::MAX) != file.size {
        return Err(Error::RepoFatal(format!(
            "file {} size mismatch during checkout",
            file.path.as_str()
        )));
    }
    Ok(data)
}

fn remove_empty_directories(root: &Path, directory: &Path, depth: usize) -> Result<()> {
    if depth > 256 {
        return Ok(());
    }
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let mut children = Vec::new();
    for entry in entries {
        let entry = entry?;
        let metadata = fs::symlink_metadata(entry.path())?;
        if metadata.is_dir() && !metadata.file_type().is_symlink() {
            children.push(entry.path());
        }
    }
    for child in children {
        remove_empty_directories(root, &child, depth + 1)?;
    }
    if directory != root {
        let mut entries = fs::read_dir(directory)?;
        if entries.next().is_none() {
            fs::remove_dir(directory)?;
        }
    }
    Ok(())
}
