use sha2::{Digest, Sha256};

use crate::error::{Error, Result};
use crate::hash::ObjectId;
use crate::model::{SyncSourceBinding, SyncSourcePreview};
use crate::repo::Repository;
use crate::repo::open::{RepoInner, block_on};
use crate::store::atomic::{read_cbor, write_cbor_atomic};
use crate::sync::cloud_repo::CloudRepo;
use crate::sync::{classify_decisions, finalize_decisions};

const MAX_BINDING_BYTES: u64 = 64 * 1024;

const LEGACY_SOURCE_DOMAIN: &[u8] = b"sarua/legacy-sync-source/v1\0";

impl Repository {
    /// Binds download-only sync to `source` and writes the binding.
    ///
    /// The baseline is the current `latest-sync` snapshot. Explicit
    /// configuration replaces any existing binding.
    pub async fn configure_sync_source(&self, source: impl Into<String>) -> Result<()> {
        let source = source.into();
        self.run(move |inner| {
            let _guard = inner.lock_exclusive()?;
            let baseline = current_baseline(inner)?;
            let binding = SyncSourceBinding::new(source, baseline)?;
            write_binding(inner, &binding)
        })
        .await
    }

    /// Returns the stored and validated binding, if any.
    pub fn sync_source_binding(&self) -> Result<Option<SyncSourceBinding>> {
        read_binding(self.repo_inner())
    }

    /// Reports whether the bound baseline moved since the binding was written.
    ///
    /// Returns `false` when no binding exists.
    pub fn sync_source_changed(&self) -> Result<bool> {
        let inner = self.repo_inner();
        let Some(binding) = read_binding(inner)? else {
            return Ok(false);
        };
        Ok(binding.baseline != current_baseline(inner)?)
    }

    /// Previews applying the cloud index `index` without changing any state.
    pub async fn preview_sync_source(&self, index: ObjectId) -> Result<SyncSourcePreview> {
        self.run(move |inner| inner.preview_sync_source_unlocked(index))
            .await
    }

    /// Binds the legacy opaque source digest when no binding exists yet.
    pub async fn bind_legacy_sync_source(&self) -> Result<()> {
        self.run(|inner| {
            let _guard = inner.lock_exclusive()?;
            if read_binding(inner)?.is_some() {
                return Ok(());
            }
            let cloud = inner.require_cloud()?;
            let baseline = current_baseline(inner)?;
            let binding = SyncSourceBinding::new(legacy_source(&cloud), baseline)?;
            write_binding(inner, &binding)
        })
        .await
    }

    /// Runs download-only sync with an explicit source expectation.
    pub async fn sync_download_from(
        &self,
        memo: impl Into<String>,
        source: impl Into<String>,
    ) -> Result<crate::sync::SyncOutcome> {
        let options = crate::sync::SyncOptions {
            mode: crate::sync::SyncMode::DownloadOnly,
            memo: memo.into(),
        };
        let source = source.into();
        self.run(move |inner| {
            inner.sync_sync(&options, &crate::hooks::SyncHooks::default(), Some(&source))
        })
        .await
    }
}

impl RepoInner {
    pub(crate) fn check_download_guard(&self, requested_source: Option<&str>) -> Result<()> {
        let Some(binding) = read_binding(self)? else {
            return if requested_source.is_some() {
                Err(Error::SyncSourceChanged)
            } else {
                Ok(())
            };
        };
        if requested_source.is_some_and(|source| source != binding.source) {
            return Err(Error::SyncSourceChanged);
        }
        if binding.baseline != current_baseline(self)? {
            return Err(Error::SyncSourceChanged);
        }
        Ok(())
    }

    pub(crate) fn refresh_sync_source_baseline(&self) -> Result<()> {
        let Some(mut binding) = read_binding(self)? else {
            return Ok(());
        };
        let baseline = current_baseline(self)?;
        if binding.baseline == baseline {
            return Ok(());
        }
        binding.baseline = baseline;
        write_binding(self, &binding)
    }

    pub(crate) fn preview_sync_source_unlocked(
        &self,
        index: ObjectId,
    ) -> Result<SyncSourcePreview> {
        let cloud = self.require_cloud()?;
        let binding = read_binding(self)?;
        let cloud_index = block_on(cloud.read_index(index))?;
        let local = self.latest_sync()?;
        let local_files = match &local {
            Some(local) => self.get_files_sync(&local.files)?,
            None => Vec::new(),
        };
        let cloud_files = cloud_index
            .files
            .iter()
            .map(|id| block_on(cloud.read_file(*id)))
            .collect::<Result<Vec<_>>>()?;
        let base_files = match self.latest_baseline_sync()? {
            Some(base) => self.get_files_sync(&base.files)?,
            None => Vec::new(),
        };
        let plan = finalize_decisions(classify_decisions(&base_files, &local_files, &cloud_files));
        let (source, baseline) = match binding {
            Some(binding) => (Some(binding.source), binding.baseline),
            None => (None, None),
        };
        Ok(SyncSourcePreview {
            source,
            baseline,
            local_id: local.as_ref().map(|local| local.id),
            cloud_id: index,
            local_files: local_files.len(),
            cloud_files: cloud_files.len(),
            overwrite_files: plan.local_upserts.len(),
            remove_files: plan.local_removes.len(),
            conflict_files: plan.conflicts.len(),
        })
    }
}

fn read_binding(inner: &RepoInner) -> Result<Option<SyncSourceBinding>> {
    let path = inner.layout.sync_source_path();
    match read_cbor::<SyncSourceBinding>(&path, MAX_BINDING_BYTES) {
        Ok(binding) => {
            binding.validate()?;
            Ok(Some(binding))
        }
        Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn write_binding(inner: &RepoInner, binding: &SyncSourceBinding) -> Result<()> {
    binding.validate()?;
    write_cbor_atomic(&inner.layout.sync_source_path(), binding, Some(0o600))
}

fn current_baseline(inner: &RepoInner) -> Result<Option<ObjectId>> {
    Ok(inner.latest_baseline_sync()?.map(|index| index.id))
}

fn legacy_source(cloud: &CloudRepo) -> String {
    let mut hasher = Sha256::new();
    hasher.update(LEGACY_SOURCE_DOMAIN);
    hasher.update(cloud.store().name().as_bytes());
    hasher.update([0_u8]);
    hasher.update(cloud.name().as_bytes());
    hex::encode(hasher.finalize())
}
