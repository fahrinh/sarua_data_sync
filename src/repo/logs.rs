//! Snapshot listing and log views.

use std::sync::Arc;

use crate::error::{Error, Result};
use crate::model::{SnapshotIndex, SnapshotLog};

use super::Page;
use super::open::RepoInner;

impl RepoInner {
    /// Returns a page of snapshots, newest first.
    pub(crate) fn indexes_sync(
        &self,
        page: usize,
        page_size: usize,
    ) -> Result<Page<Arc<SnapshotIndex>>> {
        if page_size == 0 || page_size > 1000 {
            return Err(Error::Protocol(
                "page size must be between 1 and 1000".to_owned(),
            ));
        }
        let page = page.max(1);
        let ids = self
            .store
            .list_ids(crate::store::codec::ObjectKind::Index)?;
        let mut indexes = Vec::with_capacity(ids.len());
        for id in ids {
            indexes.push(self.store.get_index(id)?);
        }
        indexes.sort_by(|left, right| {
            right
                .created_ms
                .cmp(&left.created_ms)
                .then_with(|| right.id.cmp(&left.id))
        });
        let total = indexes.len();
        let pages = total.div_ceil(page_size);
        let start = (page - 1).saturating_mul(page_size);
        let items = indexes
            .into_iter()
            .skip(start)
            .take(page_size)
            .collect::<Vec<_>>();
        Ok(Page {
            items,
            page,
            page_size,
            total,
            pages,
        })
    }

    /// Returns a page of snapshot logs, newest first.
    pub(crate) fn index_logs_sync(
        &self,
        page: usize,
        page_size: usize,
    ) -> Result<Page<SnapshotLog>> {
        let page = self.indexes_sync(page, page_size)?;
        Ok(Page {
            items: page.items.iter().map(|index| index.to_log()).collect(),
            page: page.page,
            page_size: page.page_size,
            total: page.total,
            pages: page.pages,
        })
    }

    /// Returns tag logs, newest snapshot first.
    pub(crate) fn tag_logs_sync(&self) -> Result<Vec<SnapshotLog>> {
        let tags = self.list_tags_sync()?;
        let mut logs = Vec::with_capacity(tags.len());
        for (name, id, updated_ms) in tags {
            let index = self.store.get_index(id)?;
            let mut log = index.to_log();
            log.tag = Some(name);
            log.tag_updated_ms = Some(updated_ms);
            logs.push(log);
        }
        logs.sort_by(|left, right| {
            right
                .created_ms
                .cmp(&left.created_ms)
                .then_with(|| right.id.cmp(&left.id))
        });
        Ok(logs)
    }

    /// Counts local snapshot indexes.
    pub(crate) fn count_indexes_sync(&self) -> Result<usize> {
        Ok(self
            .store
            .list_ids(crate::store::codec::ObjectKind::Index)?
            .len())
    }
}
