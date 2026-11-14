//! Snapshot diffing.

use std::collections::BTreeMap;

use crate::error::Result;
use crate::hash::ObjectId;
use crate::model::{FileManifest, IndexDiff};

use super::open::RepoInner;

impl RepoInner {
    /// Diffs two local snapshots.
    pub(crate) fn diff_index_sync(
        &self,
        left_id: ObjectId,
        right_id: ObjectId,
    ) -> Result<IndexDiff> {
        let left = self.store.get_index(left_id)?;
        let right = self.store.get_index(right_id)?;
        let left_files = self.get_files_sync(&left.files)?;
        let right_files = self.get_files_sync(&right.files)?;

        let left_map: BTreeMap<_, Arc<FileManifest>> = left_files
            .into_iter()
            .map(|file| (file.path.clone(), file))
            .collect();
        let right_map: BTreeMap<_, Arc<FileManifest>> = right_files
            .into_iter()
            .map(|file| (file.path.clone(), file))
            .collect();

        let mut result = IndexDiff {
            left: left.as_ref().clone(),
            right: right.as_ref().clone(),
            adds_left: Vec::new(),
            updates_left: Vec::new(),
            updates_right: Vec::new(),
            removes_right: Vec::new(),
        };

        for (path, left_file) in &left_map {
            match right_map.get(path) {
                None => result.adds_left.push(left_file.as_ref().clone()),
                Some(right_file) if !left_file.metadata_eq(right_file) => {
                    result.updates_left.push(left_file.as_ref().clone());
                    result.updates_right.push(right_file.as_ref().clone());
                }
                Some(_) => {}
            }
        }
        for (path, right_file) in &right_map {
            if !left_map.contains_key(path) {
                result.removes_right.push(right_file.as_ref().clone());
            }
        }
        Ok(result)
    }
}

use std::sync::Arc;
