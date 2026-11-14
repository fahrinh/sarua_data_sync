//! Workspace ignore policy: structural exclusions plus gitignore syntax.

use std::path::Path;

use ignore::Match;
use ignore::gitignore::{Gitignore, GitignoreBuilder};

use crate::error::{Error, Result};
use crate::fsutil::{FsMeta, RelPath};

/// Result of applying the ignore policy to a walked entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IgnoreDecision {
    /// Include the entry.
    Include,
    /// Ignore the entry but continue walking its parent.
    Ignore,
    /// Ignore the directory and do not descend.
    SkipDir,
}

/// Compiled ignore policy.
#[derive(Debug)]
pub struct IgnoreMatcher {
    gitignore: Gitignore,
    hidden_directories: Vec<String>,
    rule_path: Option<RelPath>,
}

impl IgnoreMatcher {
    /// Builds a matcher from gitignore-syntax lines.
    pub fn new(
        lines: &[String],
        hidden_directories: &[String],
        rule_path: Option<&RelPath>,
    ) -> Result<Self> {
        let mut builder = GitignoreBuilder::new("");
        for line in lines {
            builder
                .add_line(None, line)
                .map_err(|error| Error::invalid_path(format!("invalid ignore rule: {error}")))?;
        }
        let gitignore = builder
            .build()
            .map_err(|error| Error::invalid_path(format!("invalid ignore rules: {error}")))?;
        for name in hidden_directories {
            if name.is_empty() || name.contains('/') || name.contains('\\') {
                return Err(Error::invalid_path(format!(
                    "invalid hidden directory name {name:?}"
                )));
            }
        }
        Ok(Self {
            gitignore,
            hidden_directories: hidden_directories.to_vec(),
            rule_path: rule_path.cloned(),
        })
    }

    /// Builds an empty matcher.
    pub fn empty() -> Result<Self> {
        Self::new(&[], &[], None)
    }

    /// Applies the structural and gitignore rules to one entry.
    #[must_use]
    pub fn decide(&self, path: &RelPath, meta: &FsMeta) -> IgnoreDecision {
        let name = path.file_name();

        if meta.is_dir {
            if meta.is_symlink {
                return IgnoreDecision::SkipDir;
            }
            if name.starts_with('.') {
                let explicitly_allowed = self.hidden_directories.iter().any(|item| item == name);
                let is_rule_ancestor = self
                    .rule_path
                    .as_ref()
                    .is_some_and(|rule| rule.is_under_or_equal(path));
                if explicitly_allowed || is_rule_ancestor {
                    return self.decide_gitignore(path, true);
                }
                return IgnoreDecision::SkipDir;
            }
            return self.decide_gitignore(path, true);
        }

        if name.starts_with('.')
            || std::path::Path::new(name)
                .extension()
                .is_some_and(|extension| extension.eq_ignore_ascii_case("tmp"))
            || !meta.is_file
            || meta.is_symlink
        {
            return IgnoreDecision::Ignore;
        }
        self.decide_gitignore(path, false)
    }

    fn decide_gitignore(&self, path: &RelPath, is_dir: bool) -> IgnoreDecision {
        match self
            .gitignore
            .matched_path_or_any_parents(Path::new(path.relative_str()), is_dir)
        {
            Match::Ignore(_) => {
                if is_dir {
                    IgnoreDecision::SkipDir
                } else {
                    IgnoreDecision::Ignore
                }
            }
            Match::Whitelist(_) | Match::None => IgnoreDecision::Include,
        }
    }

    /// Returns true when a path is ignored by gitignore rules. Used to filter
    /// removals without walking the filesystem.
    #[must_use]
    pub fn is_ignored_path(&self, path: &RelPath) -> bool {
        matches!(
            self.gitignore
                .matched_path_or_any_parents(Path::new(path.relative_str()), false),
            Match::Ignore(_)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fsutil::RelPath;

    fn file_meta() -> FsMeta {
        FsMeta {
            size: 1,
            modified_ms: 0,
            is_dir: false,
            is_file: true,
            is_symlink: false,
            readonly: false,
        }
    }

    fn dir_meta() -> FsMeta {
        FsMeta {
            size: 0,
            modified_ms: 0,
            is_dir: true,
            is_file: false,
            is_symlink: false,
            readonly: false,
        }
    }

    #[test]
    fn ignores_hidden_and_tmp_files() {
        let matcher = IgnoreMatcher::empty().unwrap();
        assert_eq!(
            matcher.decide(&RelPath::parse("/.secret").unwrap(), &file_meta()),
            IgnoreDecision::Ignore
        );
        assert_eq!(
            matcher.decide(&RelPath::parse("/a.tmp").unwrap(), &file_meta()),
            IgnoreDecision::Ignore
        );
        assert_eq!(
            matcher.decide(&RelPath::parse("/.git").unwrap(), &dir_meta()),
            IgnoreDecision::SkipDir
        );
    }

    #[test]
    fn applies_gitignore_lines() {
        let matcher =
            IgnoreMatcher::new(&["*.log".to_owned(), "!keep.log".to_owned()], &[], None).unwrap();
        assert_eq!(
            matcher.decide(&RelPath::parse("/a.log").unwrap(), &file_meta()),
            IgnoreDecision::Ignore
        );
        assert_eq!(
            matcher.decide(&RelPath::parse("/keep.log").unwrap(), &file_meta()),
            IgnoreDecision::Include
        );
    }

    #[test]
    fn allows_rule_file_ancestor_hidden_directory() {
        let rule = RelPath::parse("/.siyuan/syncignore").unwrap();
        let matcher = IgnoreMatcher::new(&[], &[], Some(&rule)).unwrap();
        assert_eq!(
            matcher.decide(&RelPath::parse("/.siyuan").unwrap(), &dir_meta()),
            IgnoreDecision::Include
        );
        assert_eq!(
            matcher.decide(&RelPath::parse("/.other").unwrap(), &dir_meta()),
            IgnoreDecision::SkipDir
        );
    }
}
