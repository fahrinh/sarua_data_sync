//! File search across snapshots.

use crate::error::{Error, Result};
use crate::model::SnapshotIndex;

use super::SearchResult;
use super::open::RepoInner;

impl RepoInner {
    /// Searches file paths or exact file names across snapshots, newest first.
    pub(crate) fn search_sync(
        &self,
        keyword: &str,
        page: usize,
        page_size: usize,
        by_name: bool,
    ) -> Result<SearchResult> {
        if page_size == 0 || page_size > 1000 {
            return Err(Error::Protocol(
                "page size must be between 1 and 1000".to_owned(),
            ));
        }
        if keyword.is_empty() {
            return Ok(SearchResult::default());
        }
        let page = page.max(1);

        let mut indexes: Vec<_> = self
            .store
            .list_ids(crate::store::codec::ObjectKind::Index)?
            .into_iter()
            .map(|id| self.store.get_index(id))
            .collect::<Result<Vec<_>>>()?;
        indexes.sort_by(|left: &std::sync::Arc<SnapshotIndex>, right| {
            right
                .created_ms
                .cmp(&left.created_ms)
                .then_with(|| right.id.cmp(&left.id))
        });

        let mut files = Vec::new();
        let mut index_ids = Vec::new();
        let mut total = 0_usize;
        let start = (page - 1).saturating_mul(page_size);
        for index in indexes {
            for file in self.get_files_sync(&index.files)? {
                let matched = if by_name {
                    file.path.file_name() == keyword
                } else {
                    file.path.as_str().contains(keyword)
                };
                if !matched {
                    continue;
                }
                if total >= start && files.len() < page_size {
                    files.push(file.as_ref().clone());
                    index_ids.push(index.id);
                }
                total += 1;
            }
        }
        Ok(SearchResult {
            files,
            index_ids,
            total,
            pages: total.div_ceil(page_size),
        })
    }
}
