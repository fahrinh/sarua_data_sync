//! Local integrity verification.

use std::collections::HashSet;

use crate::error::Result;
use crate::model::CheckReport;
use crate::store::codec::ObjectKind;

use super::open::RepoInner;

impl RepoInner {
    /// Verifies every local index, file manifest, and chunk without network access.
    pub(crate) fn check_sync(&self) -> Result<CheckReport> {
        let mut report = CheckReport {
            check_time_ms: self.now_ms(),
            ..CheckReport::default()
        };
        let mut missing = HashSet::new();
        let index_ids = self.store.list_ids(ObjectKind::Index)?;
        for index_id in index_ids {
            report.check_count += 1;
            let index = match self.store.get_index(index_id) {
                Ok(index) => index,
                Err(_) => {
                    missing.insert(index_id);
                    continue;
                }
            };
            for file_id in &index.files {
                report.check_count += 1;
                let file = match self.store.get_file(*file_id) {
                    Ok(file) => file,
                    Err(_) => {
                        missing.insert(*file_id);
                        continue;
                    }
                };
                for chunk_id in &file.chunks {
                    report.check_count += 1;
                    if self.store.get_chunk(*chunk_id).is_err() {
                        missing.insert(*chunk_id);
                    }
                }
            }
        }
        report.missing_objects = missing.into_iter().collect();
        report.missing_objects.sort_unstable();
        Ok(report)
    }
}
