//! Recovery and acknowledgement of interrupted asset materializations.

use std::fs;
use std::io::BufReader;

use crate::assets::state::AssetRecovery;
use crate::chunker::{ChunkStream, ChunkerConfig};
use crate::error::{Error, Result};
use crate::fsutil::RelPath;
use crate::hash::random_recovery_id;
use crate::model::FileManifest;
use crate::repo::open::RepoInner;

impl RepoInner {
    /// Resolves a pending asset apply after a crash and reports the resulting
    /// changes. Local edits that do not match the pending version are preserved
    /// and are not reported as applied.
    pub(crate) fn recover_asset_downloads_sync(&self) -> Result<Option<AssetRecovery>> {
        let _guard = self.lock_exclusive()?;
        let runtime = self.require_asset_runtime()?;
        let mut state = self.load_asset_state(&runtime)?;

        let Some(pending) = state.pending.take() else {
            return Ok(state.recovery);
        };

        let mut changed = Vec::new();
        for file in &pending.upserts {
            if self
                .local_manifest(&file.path)?
                .is_some_and(|local| local.content_eq(file))
            {
                changed.push(file.clone());
            }
        }
        // A pending removal is considered applied when the path is gone.
        for file in &pending.removes {
            if !self.absolute_path(&file.path).exists() {
                changed.push(file.clone());
            }
        }

        state.recovery = Some(AssetRecovery {
            id: random_recovery_id()?,
            files: changed,
        });
        self.save_asset_state(&runtime, &state)?;
        Ok(state.recovery)
    }

    pub(crate) fn asset_download_changes_sync(&self) -> Result<Option<AssetRecovery>> {
        let Some(runtime) = self.asset_runtime() else {
            return Ok(None);
        };
        let state = self.load_asset_state(&runtime)?;
        Ok(state.recovery)
    }

    pub(crate) fn acknowledge_asset_download_changes_sync(&self, id: &str) -> Result<()> {
        let _guard = self.lock_exclusive()?;
        let runtime = self.require_asset_runtime()?;
        let mut state = self.load_asset_state(&runtime)?;
        let Some(recovery) = &state.recovery else {
            return Err(Error::AssetApplyPending);
        };
        if recovery.id != id {
            return Err(Error::AssetApplyPending);
        }
        state.recovery = None;
        self.save_asset_state(&runtime, &state)
    }

    /// Builds a content manifest for an existing local file without persisting
    /// chunks or the manifest.
    fn local_manifest(&self, path: &RelPath) -> Result<Option<FileManifest>> {
        let absolute = self.absolute_path(path);
        let metadata = match fs::symlink_metadata(&absolute) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
            return Ok(None);
        }
        let modified_ms = metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |duration| {
                i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
            });
        let reader = BufReader::new(fs::File::open(&absolute)?);
        let mut chunks = Vec::new();
        let mut size = 0_u64;
        for chunk in ChunkStream::new(reader, ChunkerConfig::default())? {
            let chunk = chunk?;
            size += u64::try_from(chunk.data.len()).unwrap_or(u64::MAX);
            chunks.push(crate::hash::hash_chunk(&chunk.data));
        }
        Ok(Some(FileManifest::new(
            path.clone(),
            size,
            modified_ms,
            chunks,
        )?))
    }
}
