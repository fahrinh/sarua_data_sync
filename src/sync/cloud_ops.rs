//! Cloud repository operations exposed by the CLI and host applications.

use std::collections::HashSet;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::events::TrafficStats;
use crate::hash::ObjectId;
use crate::model::{
    CheckReport, CloudRepoInfo, CloudStat, CloudUsage, PurgeStat, SnapshotIndex, SnapshotLog,
};
use crate::repo::open::{RepoInner, block_on};
use crate::repo::{Page, Repository};
use crate::store::codec::ObjectKind;
use crate::sync::cloud_repo::{CloudRepo, REF_LATEST, TAG_PREFIX};

impl RepoInner {
    pub(crate) fn require_cloud(&self) -> Result<Arc<CloudRepo>> {
        self.cloud.clone().ok_or_else(|| {
            Error::Protocol("operation requires a configured cloud backend".to_owned())
        })
    }

    pub(crate) fn cloud_latest_sync(&self) -> Result<Option<Arc<SnapshotIndex>>> {
        let cloud = self.require_cloud()?;
        block_on(cloud.latest())
    }

    pub(crate) fn cloud_repos_sync(&self) -> Result<Vec<CloudRepoInfo>> {
        let cloud = self.require_cloud()?;
        block_on(cloud.store().list_repos())
    }

    pub(crate) fn create_cloud_repo_sync(&self, name: &str) -> Result<()> {
        crate::cloud::validate_repo_name(name)?;
        let cloud = self.require_cloud()?;
        block_on(cloud.store().create_repo(name))
    }

    pub(crate) fn remove_cloud_repo_sync(&self, name: &str) -> Result<()> {
        crate::cloud::validate_repo_name(name)?;
        let cloud = self.require_cloud()?;
        block_on(cloud.store().delete_repo(name))
    }

    pub(crate) fn cloud_usage_sync(&self) -> Result<CloudUsage> {
        let cloud = self.require_cloud()?;
        block_on(cloud.store().repo_usage(cloud.name()))
    }

    pub(crate) fn cloud_stat_sync(&self) -> Result<CloudStat> {
        let usage = self.cloud_usage_sync()?;
        Ok(CloudStat {
            sync_bytes: usage.bytes,
            sync_count: usage.indexes,
            backup_bytes: 0,
            backup_count: 0,
        })
    }

    pub(crate) fn cloud_index_logs_sync(
        &self,
        page: usize,
        page_size: usize,
    ) -> Result<Page<SnapshotLog>> {
        validate_page(page_size)?;
        let page = page.max(1);
        let cloud = self.require_cloud()?;
        let mut indexes = Vec::new();
        for id in block_on(cloud.list_index_ids())? {
            match block_on(cloud.read_index(id)) {
                Ok(index) => indexes.push(index),
                Err(_) => continue,
            }
        }
        indexes.sort_by(|left: &Arc<SnapshotIndex>, right| {
            right
                .created_ms
                .cmp(&left.created_ms)
                .then_with(|| right.id.cmp(&left.id))
        });
        let total = indexes.len();
        let start = (page - 1).saturating_mul(page_size);
        let items = indexes
            .into_iter()
            .skip(start)
            .take(page_size)
            .map(|index| index.to_log())
            .collect::<Vec<_>>();
        Ok(Page {
            items,
            page,
            page_size,
            total,
            pages: total.div_ceil(page_size),
        })
    }

    pub(crate) fn cloud_tag_logs_sync(&self) -> Result<Vec<SnapshotLog>> {
        let cloud = self.require_cloud()?;
        let mut logs = Vec::new();
        for (tag, id) in block_on(cloud.list_tags())? {
            let Ok(index) = block_on(cloud.read_index(id)) else {
                continue;
            };
            let mut log = index.to_log();
            log.tag = Some(tag);
            logs.push(log);
        }
        logs.sort_by(|left, right| {
            right
                .created_ms
                .cmp(&left.created_ms)
                .then_with(|| left.tag.cmp(&right.tag))
        });
        Ok(logs)
    }

    pub(crate) fn upload_tag_sync(&self, tag: &str) -> Result<()> {
        crate::model::validate_tag_name(tag)?;
        let id = self.get_tag_sync(tag)?;
        let cloud = self.require_cloud()?;
        block_on(cloud.ensure_repo())?;
        let key = format!("{TAG_PREFIX}{tag}");
        match block_on(cloud.replace_ref(&key, id))? {
            crate::cloud::PutResult::Written { .. } => Ok(()),
            crate::cloud::PutResult::NotModified => Err(Error::Cloud(
                crate::error::CloudError::conflict("cloud tag write failed"),
            )),
        }
    }

    pub(crate) fn download_tag_sync(&self, tag: &str) -> Result<()> {
        crate::model::validate_tag_name(tag)?;
        let cloud = self.require_cloud()?;
        let key = format!("{TAG_PREFIX}{tag}");
        let Some((id, _)) = block_on(cloud.read_ref(&key))? else {
            return Err(Error::NotFoundIndex(format!("cloud tag {tag}")));
        };
        let index = block_on(cloud.read_index(id))?;
        let mut traffic = TrafficStats::default();
        let mut deferred = std::collections::BTreeSet::new();
        let mut asset = None;
        let mut dirty = false;
        self.download_snapshot_locked(
            &cloud,
            &index,
            &mut traffic,
            &mut deferred,
            &mut asset,
            &mut dirty,
        )?;
        self.add_tag_sync(id, tag)
    }

    pub(crate) fn remove_cloud_tag_sync(&self, tag: &str) -> Result<()> {
        crate::model::validate_tag_name(tag)?;
        let cloud = self.require_cloud()?;
        let key = format!("{TAG_PREFIX}{tag}");
        match block_on(cloud.delete_raw(&key, None)) {
            Ok(()) => Ok(()),
            Err(Error::Cloud(error)) if error.kind == crate::error::CloudErrorKind::NotFound => {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    pub(crate) fn check_cloud_sync(&self) -> Result<CheckReport> {
        let cloud = self.require_cloud()?;
        let mut report = CheckReport {
            check_time_ms: self.now_ms(),
            ..CheckReport::default()
        };
        let Some((index_id, _)) = block_on(cloud.read_ref(REF_LATEST))? else {
            return Ok(report);
        };
        report.check_count += 1;
        let index = match block_on(cloud.read_index(index_id)) {
            Ok(index) => index,
            Err(error) if error.is_not_found() => {
                report.missing_objects = vec![index_id];
                return Ok(report);
            }
            Err(error) => return Err(error),
        };
        let mut missing = HashSet::new();
        for file_id in &index.files {
            report.check_count += 1;
            if !block_on(cloud.contains_object(ObjectKind::File, *file_id))? {
                missing.insert(*file_id);
                continue;
            }
            let file = match block_on(cloud.read_file(*file_id)) {
                Ok(file) => file,
                Err(_) => {
                    missing.insert(*file_id);
                    continue;
                }
            };
            for chunk in &file.chunks {
                report.check_count += 1;
                if !block_on(cloud.contains_object(ObjectKind::Chunk, *chunk))? {
                    missing.insert(*chunk);
                }
            }
        }
        report.missing_objects = missing.into_iter().collect();
        report.missing_objects.sort_unstable();
        Ok(report)
    }

    pub(crate) fn repair_cloud_sync(&self) -> Result<CheckReport> {
        let cloud = self.require_cloud()?;
        let lock = block_on(cloud.acquire_lock(&self.device.id, 65_000, self.now_ms()))?;
        let result = (|| {
            let mut report = CheckReport {
                check_time_ms: self.now_ms(),
                ..CheckReport::default()
            };
            let Some((index_id, _)) = block_on(cloud.read_ref(REF_LATEST))? else {
                return Ok(report);
            };

            report.check_count += 1;
            let index = if block_on(cloud.contains_object(ObjectKind::Index, index_id))? {
                block_on(cloud.read_index(index_id))?
            } else {
                let index = match self.store.get_index(index_id) {
                    Ok(index) => index,
                    Err(error) if error.is_not_found() => {
                        report.missing_objects.push(index_id);
                        report.missing_objects.sort_unstable();
                        report.missing_objects.dedup();
                        return Ok(report);
                    }
                    Err(error) => return Err(error),
                };
                block_on(cloud.write_index(&index))?;
                report.fix_count += 1;
                index
            };

            for file_id in &index.files {
                report.check_count += 1;
                let file = if block_on(cloud.contains_object(ObjectKind::File, *file_id))? {
                    block_on(cloud.read_file(*file_id))?
                } else {
                    let file = match self.store.get_file(*file_id) {
                        Ok(file) => file,
                        Err(error) if error.is_not_found() => {
                            report.missing_objects.push(*file_id);
                            continue;
                        }
                        Err(error) => return Err(error),
                    };
                    block_on(cloud.write_file(&file))?;
                    report.fix_count += 1;
                    file
                };
                for chunk in &file.chunks {
                    report.check_count += 1;
                    if block_on(cloud.contains_object(ObjectKind::Chunk, *chunk))? {
                        continue;
                    }
                    match self.store.get_chunk(*chunk) {
                        Ok(data) => {
                            block_on(cloud.write_chunk(*chunk, &data))?;
                            report.fix_count += 1;
                        }
                        Err(error) if error.is_not_found() => {
                            report.missing_objects.push(*chunk);
                        }
                        Err(error) => return Err(error),
                    }
                }
            }

            report.missing_objects.sort_unstable();
            report.missing_objects.dedup();
            Ok(report)
        })();
        let release = block_on(cloud.release_lock(&lock));
        match (result, release) {
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
            (Ok(report), Ok(())) => Ok(report),
        }
    }

    pub(crate) fn purge_cloud_sync(&self) -> Result<PurgeStat> {
        let cloud = self.require_cloud()?;
        let lock = block_on(cloud.acquire_lock(&self.device.id, 65_000, self.now_ms()))?;
        let result = (|| {
            let mut stat = PurgeStat::default();
            let latest = block_on(cloud.read_ref(REF_LATEST))?
                .map(|(id, _)| id)
                .into_iter()
                .collect::<Vec<_>>();
            let tags = block_on(cloud.list_tags())?;
            let mut reachable_indexes: HashSet<ObjectId> = latest.into_iter().collect();
            reachable_indexes.extend(tags.iter().map(|(_, id)| *id));

            let mut reachable_files = HashSet::new();
            let mut reachable_chunks = HashSet::new();
            for id in &reachable_indexes {
                let index = block_on(cloud.read_index(*id))?;
                for file_id in &index.files {
                    reachable_files.insert(*file_id);
                    if let Ok(file) = block_on(cloud.read_file(*file_id)) {
                        reachable_chunks.extend(file.chunks.iter().copied());
                    }
                }
            }

            for id in block_on(cloud.list_index_ids())? {
                if reachable_indexes.contains(&id) {
                    continue;
                }
                let key = crate::store::layout::RepoLayout::object_key(ObjectKind::Index, id);
                if let Some(object) = block_on(cloud.store().list(cloud.name(), &key))?
                    .into_iter()
                    .find(|object| object.path == key)
                {
                    stat.size += object.size;
                }
                match block_on(cloud.store().delete(cloud.name(), &key, None)) {
                    Ok(()) => stat.indexes += 1,
                    Err(Error::Cloud(error))
                        if error.kind == crate::error::CloudErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }

            for object in block_on(cloud.store().list(cloud.name(), "check/indexes/"))? {
                let Some(name) = object.path.rsplit('/').next() else {
                    continue;
                };
                let Ok(id) = ObjectId::from_hex(name) else {
                    continue;
                };
                let Ok(check) = block_on(cloud.read_check_index(id)) else {
                    continue;
                };
                if reachable_indexes.contains(&check.index_id) {
                    continue;
                }
                match block_on(cloud.store().delete(cloud.name(), &object.path, None)) {
                    Ok(()) => {
                        stat.objects += 1;
                        stat.size += object.size;
                    }
                    Err(Error::Cloud(error))
                        if error.kind == crate::error::CloudErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }

            for (prefix, reachable) in [
                ("objects/files/", &reachable_files),
                ("objects/chunks/", &reachable_chunks),
            ] {
                for object in block_on(cloud.store().list(cloud.name(), prefix))? {
                    let Some(name) = object.path.rsplit('/').next() else {
                        continue;
                    };
                    let Ok(id) = ObjectId::from_hex(name) else {
                        continue;
                    };
                    if reachable.contains(&id) {
                        continue;
                    }
                    match block_on(cloud.store().delete(cloud.name(), &object.path, None)) {
                        Ok(()) => {
                            stat.objects += 1;
                            stat.size += object.size;
                        }
                        Err(Error::Cloud(error))
                            if error.kind == crate::error::CloudErrorKind::NotFound => {}
                        Err(error) => return Err(error),
                    }
                }
            }
            Ok(stat)
        })();
        let release = block_on(cloud.release_lock(&lock));
        match (result, release) {
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
            (Ok(stat), Ok(())) => Ok(stat),
        }
    }
}

impl Repository {
    /// Returns the latest cloud snapshot. `fast` is accepted for API parity.
    pub async fn cloud_latest(&self, _fast: bool) -> Result<Option<Arc<SnapshotIndex>>> {
        self.run(RepoInner::cloud_latest_sync).await
    }

    /// Lists cloud repositories.
    pub async fn cloud_repos(&self) -> Result<Vec<CloudRepoInfo>> {
        self.run(RepoInner::cloud_repos_sync).await
    }

    /// Creates a cloud repository namespace.
    pub async fn create_cloud_repo(&self, name: impl Into<String>) -> Result<()> {
        let name = name.into();
        self.run(move |inner| inner.create_cloud_repo_sync(&name))
            .await
    }

    /// Removes a cloud repository namespace and its objects.
    pub async fn remove_cloud_repo(&self, name: impl Into<String>) -> Result<()> {
        let name = name.into();
        self.run(move |inner| inner.remove_cloud_repo_sync(&name))
            .await
    }

    /// Returns usage of the configured cloud repository.
    pub async fn cloud_stat(&self) -> Result<CloudStat> {
        self.run(RepoInner::cloud_stat_sync).await
    }

    /// Returns raw cloud repository usage counters.
    pub async fn cloud_usage(&self) -> Result<CloudUsage> {
        self.run(RepoInner::cloud_usage_sync).await
    }

    /// Lists cloud snapshot logs, newest first.
    pub async fn cloud_logs(&self, page: usize, page_size: usize) -> Result<Page<SnapshotLog>> {
        self.run(move |inner| inner.cloud_index_logs_sync(page, page_size))
            .await
    }

    /// Lists cloud tags with their snapshot logs.
    pub async fn cloud_tag_logs(&self) -> Result<Vec<SnapshotLog>> {
        self.run(RepoInner::cloud_tag_logs_sync).await
    }

    /// Publishes a local tag to the cloud.
    pub async fn upload_tag(&self, tag: impl Into<String>) -> Result<()> {
        let tag = tag.into();
        self.run(move |inner| inner.upload_tag_sync(&tag)).await
    }

    /// Downloads a cloud tag and all referenced objects into the local repo.
    pub async fn download_tag(&self, tag: impl Into<String>) -> Result<()> {
        let tag = tag.into();
        self.run(move |inner| inner.download_tag_sync(&tag)).await
    }

    /// Removes a cloud tag.
    pub async fn remove_cloud_tag(&self, tag: impl Into<String>) -> Result<()> {
        let tag = tag.into();
        self.run(move |inner| inner.remove_cloud_tag_sync(&tag))
            .await
    }

    /// Verifies objects referenced by the cloud latest snapshot.
    pub async fn check_cloud(&self) -> Result<CheckReport> {
        self.run(RepoInner::check_cloud_sync).await
    }

    /// Re-uploads missing cloud objects referenced by the latest snapshot.
    pub async fn repair_cloud(&self) -> Result<CheckReport> {
        self.run(RepoInner::repair_cloud_sync).await
    }

    /// Deletes unreferenced cloud indexes and objects while holding the cloud lease.
    pub async fn purge_cloud(&self) -> Result<PurgeStat> {
        self.run(RepoInner::purge_cloud_sync).await
    }
}

fn validate_page(page_size: usize) -> Result<()> {
    if page_size == 0 || page_size > 1000 {
        return Err(Error::Protocol(
            "page size must be between 1 and 1000".to_owned(),
        ));
    }
    Ok(())
}
