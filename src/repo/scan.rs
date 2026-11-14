//! Workspace scanning with ignore rules and stat stamps.

use std::fs;
use std::path::PathBuf;

use crate::error::{Error, Result};
use crate::fsutil::{FsMeta, RelPath, detect_case_collisions};
use crate::ignore::IgnoreDecision;
use crate::repo::file_state::FileStamp;

use super::open::RepoInner;

/// A workspace file discovered by a scan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScannedFile {
    pub(crate) path: RelPath,
    pub(crate) absolute: PathBuf,
    pub(crate) metadata: FsMeta,
    pub(crate) stamp: FileStamp,
}

impl RepoInner {
    /// Walks the workspace and returns included regular files, sorted by path.
    pub(crate) fn scan_workspace_sync(&self) -> Result<Vec<ScannedFile>> {
        let mut files = Vec::new();
        self.walk_directory(None, 0, &mut files)?;
        files.sort_by(|left, right| left.path.cmp(&right.path));
        detect_case_collisions(files.iter().map(|file| &file.path))?;
        Ok(files)
    }

    fn walk_directory(
        &self,
        relative: Option<&RelPath>,
        depth: usize,
        files: &mut Vec<ScannedFile>,
    ) -> Result<()> {
        if depth > 256 {
            return Err(Error::SnapshotScanIncomplete(
                "directory nesting exceeds 256 levels".to_owned(),
            ));
        }
        let directory = match relative {
            Some(path) => self.absolute_path(path),
            None => self.data_path.clone(),
        };
        let entries = fs::read_dir(&directory).map_err(|error| {
            Error::SnapshotScanIncomplete(format!(
                "cannot read directory {}: {error}",
                directory.display()
            ))
        })?;

        for entry in entries {
            let entry = entry.map_err(|error| {
                Error::SnapshotScanIncomplete(format!(
                    "cannot read directory entry in {}: {error}",
                    directory.display()
                ))
            })?;
            let file_name = entry.file_name();
            let name = file_name.to_string_lossy();
            let path = join_relative(relative, &name)?;
            let absolute = self.absolute_path(&path);
            let metadata = fs::symlink_metadata(&absolute).map_err(|error| {
                Error::SnapshotScanIncomplete(format!(
                    "cannot stat {}: {error}",
                    absolute.display()
                ))
            })?;
            let stamp = FileStamp::from_metadata(&absolute, &metadata);
            let metadata = FsMeta::from_metadata(&metadata)?;

            let mut decision = self.ignore.decide(&path, &metadata);
            if decision == IgnoreDecision::Include {
                if let Some(policy) = &self.app_policy {
                    decision = policy.ignore(&path, &metadata);
                }
            }
            match decision {
                IgnoreDecision::Include => {}
                IgnoreDecision::Ignore => continue,
                IgnoreDecision::SkipDir => continue,
            }

            if metadata.is_dir {
                self.walk_directory(Some(&path), depth + 1, files)?;
            } else if metadata.is_file {
                files.push(ScannedFile {
                    path,
                    absolute,
                    metadata,
                    stamp,
                });
            }
            // Symlinks and non-regular files are intentionally skipped.
        }
        Ok(())
    }
}

fn join_relative(parent: Option<&RelPath>, name: &str) -> Result<RelPath> {
    let raw = match parent {
        Some(parent) => format!("{}/{}", parent.as_str(), name),
        None => name.to_owned(),
    };
    RelPath::parse(&raw).map_err(|error| {
        Error::SnapshotScanIncomplete(format!("invalid workspace path {raw:?}: {error}"))
    })
}
