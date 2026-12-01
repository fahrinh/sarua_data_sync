#![cfg(feature = "local")]

use std::fs;
use std::sync::Arc;

use async_trait::async_trait;
use sarua_data_sync::cloud::CloudStore;
use sarua_data_sync::cloud::local::LocalCloud;
use sarua_data_sync::error::{Error, Result};
use sarua_data_sync::fsutil::RelPath;
use sarua_data_sync::hooks::{
    AppPolicy, ConflictContext, ConflictDecision, ConflictResolver, ContentMerger, MergeContent,
    MergeContext, SyncHooks,
};
use sarua_data_sync::model::{ConflictSide, DeviceInfo};
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};
use sarua_data_sync::sync::{SyncMode, SyncOptions};

#[derive(Debug)]
struct AllowMerge;

impl AppPolicy for AllowMerge {
    fn allow_structured_merge(&self, _path: &RelPath) -> bool {
        true
    }
}

struct JoinMerger;

#[async_trait]
impl ContentMerger for JoinMerger {
    async fn merge(&self, context: &MergeContext<'_>) -> Result<MergeContent> {
        let mut bytes = context.local_content.to_vec();
        bytes.extend_from_slice(b"|");
        bytes.extend_from_slice(context.cloud_content);
        Ok(MergeContent::Merged(bytes))
    }
}

struct DeclineMerger;

#[async_trait]
impl ContentMerger for DeclineMerger {
    async fn merge(&self, _context: &MergeContext<'_>) -> Result<MergeContent> {
        Ok(MergeContent::Conflict)
    }
}

struct ErrorMerger;

#[async_trait]
impl ContentMerger for ErrorMerger {
    async fn merge(&self, _context: &MergeContext<'_>) -> Result<MergeContent> {
        Err(Error::RepoFatal("merger failed".to_owned()))
    }
}

struct FixedResolver {
    winner: ConflictSide,
    archive_loser: bool,
    reason: &'static str,
    fail: bool,
}

#[async_trait]
impl ConflictResolver for FixedResolver {
    async fn resolve(&self, _context: &ConflictContext<'_>) -> Result<ConflictDecision> {
        if self.fail {
            return Err(Error::RepoFatal("resolver failed".to_owned()));
        }
        Ok(ConflictDecision {
            winner: self.winner,
            archive_loser: self.archive_loser,
            reason: Some(self.reason.to_owned()),
        })
    }
}

fn device(id: &str) -> DeviceInfo {
    DeviceInfo::new(id, id, "linux").unwrap()
}

fn options(
    root: &std::path::Path,
    name: &str,
    cloud: Arc<dyn CloudStore>,
    policy: Option<Arc<dyn AppPolicy>>,
) -> RepoOptions {
    let base = root.join(name);
    let mut options = RepoOptions::new(
        base.join("data"),
        base.join("repo"),
        base.join("history"),
        base.join("tmp"),
        device(name),
        RepoKey::from_bytes([7; 32]),
    );
    options.cloud = Some(cloud);
    options.cloud_repo_name = "shared".to_owned();
    options.app_policy = policy;
    options
}

fn write(root: &std::path::Path, repo: &str, relative: &str, content: &[u8]) {
    let path = root
        .join(repo)
        .join("data")
        .join(relative.trim_start_matches('/'));
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, content).unwrap();
}

fn read(root: &std::path::Path, repo: &str, relative: &str) -> Vec<u8> {
    fs::read(
        root.join(repo)
            .join("data")
            .join(relative.trim_start_matches('/')),
    )
    .unwrap()
}

fn history_is_empty(root: &std::path::Path, repo: &str) -> bool {
    fs::read_dir(root.join(repo).join("history"))
        .map(|mut entries| entries.next().is_none())
        .unwrap_or(true)
}

async fn open_repos(
    root: &std::path::Path,
    cloud: &Arc<dyn CloudStore>,
    policy: Option<Arc<dyn AppPolicy>>,
) -> (Repository, Repository) {
    let a = Repository::init(options(root, "a", Arc::clone(cloud), None))
        .await
        .unwrap();
    let b = Repository::init(options(root, "b", Arc::clone(cloud), policy))
        .await
        .unwrap();
    (a, b)
}

async fn setup_conflict(
    root: &std::path::Path,
    cloud: &Arc<dyn CloudStore>,
    policy: Option<Arc<dyn AppPolicy>>,
) -> (Repository, Repository) {
    let (a, b) = open_repos(root, cloud, policy).await;
    write(root, "a", "/shared.txt", b"base");
    a.index("base", IndexOptions::default()).await.unwrap();
    a.sync(SyncOptions::default()).await.unwrap();
    b.sync(SyncOptions::default()).await.unwrap();
    assert_eq!(read(root, "b", "/shared.txt"), b"base");

    write(root, "a", "/shared.txt", b"cloud version");
    a.index("cloud edit", IndexOptions::default())
        .await
        .unwrap();
    a.sync(SyncOptions::default()).await.unwrap();

    write(root, "b", "/shared.txt", b"local version");
    b.index("local edit", IndexOptions::default())
        .await
        .unwrap();
    (a, b)
}

#[tokio::test]
async fn structured_merge_produces_merged_content_without_conflicts() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let (a, b) = setup_conflict(
        root.path(),
        &cloud,
        Some(Arc::new(AllowMerge) as Arc<dyn AppPolicy>),
    )
    .await;

    let hooks = SyncHooks {
        content_merger: Some(Arc::new(JoinMerger)),
        conflict_resolver: None,
    };
    let outcome = b
        .sync_with_hooks(SyncOptions::default(), hooks)
        .await
        .unwrap();

    assert_eq!(
        read(root.path(), "b", "/shared.txt"),
        b"local version|cloud version"
    );
    assert_eq!(outcome.conflict_count(), 0);
    assert!(outcome.conflicts.is_empty());
    assert!(outcome.history_paths.is_empty());
    assert!(history_is_empty(root.path(), "b"));

    a.sync(SyncOptions::default()).await.unwrap();
    assert_eq!(
        read(root.path(), "a", "/shared.txt"),
        b"local version|cloud version"
    );
}

#[tokio::test]
async fn declined_merge_falls_back_to_conflict_handling() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let (_, b) = setup_conflict(
        root.path(),
        &cloud,
        Some(Arc::new(AllowMerge) as Arc<dyn AppPolicy>),
    )
    .await;

    let hooks = SyncHooks {
        content_merger: Some(Arc::new(DeclineMerger)),
        conflict_resolver: None,
    };
    let outcome = b
        .sync_with_hooks(SyncOptions::default(), hooks)
        .await
        .unwrap();

    assert!(outcome.conflict_count() > 0);
    assert!(!outcome.conflicts.is_empty());
    assert!(!outcome.history_paths.is_empty());
    assert!(!history_is_empty(root.path(), "b"));
}

#[tokio::test]
async fn merger_error_falls_back_to_conflict_handling() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let (_, b) = setup_conflict(
        root.path(),
        &cloud,
        Some(Arc::new(AllowMerge) as Arc<dyn AppPolicy>),
    )
    .await;

    let hooks = SyncHooks {
        content_merger: Some(Arc::new(ErrorMerger)),
        conflict_resolver: None,
    };
    let outcome = b
        .sync_with_hooks(SyncOptions::default(), hooks)
        .await
        .unwrap();

    assert!(outcome.conflict_count() > 0);
    assert!(!outcome.conflicts.is_empty());
    assert!(!outcome.history_paths.is_empty());
}

#[tokio::test]
async fn merger_is_ignored_without_policy_allowance() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let (_, b) = setup_conflict(root.path(), &cloud, None).await;

    let hooks = SyncHooks {
        content_merger: Some(Arc::new(JoinMerger)),
        conflict_resolver: None,
    };
    let outcome = b
        .sync_with_hooks(SyncOptions::default(), hooks)
        .await
        .unwrap();

    assert!(outcome.conflict_count() > 0);
    assert!(!outcome.conflicts.is_empty());
}

#[tokio::test]
async fn resolver_overrides_the_default_winner_without_archiving() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let (a, b) = setup_conflict(root.path(), &cloud, None).await;

    write(root.path(), "a", "/shared.txt", b"cloud version two");
    a.index("newer cloud edit", IndexOptions::default())
        .await
        .unwrap();
    a.sync(SyncOptions::default()).await.unwrap();

    let hooks = SyncHooks {
        content_merger: None,
        conflict_resolver: Some(Arc::new(FixedResolver {
            winner: ConflictSide::Local,
            archive_loser: false,
            reason: "keep the local draft",
            fail: false,
        })),
    };
    let outcome = b
        .sync_with_hooks(SyncOptions::default(), hooks)
        .await
        .unwrap();

    assert_eq!(read(root.path(), "b", "/shared.txt"), b"local version");
    assert_eq!(outcome.conflict_details.len(), 1);
    let detail = &outcome.conflict_details[0];
    assert_eq!(detail.winner, ConflictSide::Local);
    assert_eq!(detail.reason.as_deref(), Some("keep the local draft"));
    assert!(outcome.conflicts.is_empty());
    assert!(outcome.history_paths.is_empty());
    assert!(history_is_empty(root.path(), "b"));
}

#[tokio::test]
async fn resolver_choosing_the_cloud_side_overwrites_local_and_archives_the_loser() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let (_, b) = setup_conflict(root.path(), &cloud, None).await;

    let hooks = SyncHooks {
        content_merger: None,
        conflict_resolver: Some(Arc::new(FixedResolver {
            winner: ConflictSide::Cloud,
            archive_loser: true,
            reason: "cloud wins",
            fail: false,
        })),
    };
    let outcome = b
        .sync_with_hooks(SyncOptions::default(), hooks)
        .await
        .unwrap();

    assert_eq!(read(root.path(), "b", "/shared.txt"), b"cloud version");
    assert_eq!(outcome.conflict_details.len(), 1);
    let detail = &outcome.conflict_details[0];
    assert_eq!(detail.winner, ConflictSide::Cloud);
    assert_eq!(detail.reason.as_deref(), Some("cloud wins"));
    assert_eq!(outcome.conflicts.len(), 1);
    assert_eq!(outcome.conflicts[0].path, detail.path);
    assert!(!outcome.history_paths.is_empty());
    assert!(!history_is_empty(root.path(), "b"));
}

#[tokio::test]
async fn resolver_error_aborts_sync() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let (_, b) = setup_conflict(root.path(), &cloud, None).await;

    let hooks = SyncHooks {
        content_merger: None,
        conflict_resolver: Some(Arc::new(FixedResolver {
            winner: ConflictSide::Local,
            archive_loser: true,
            reason: "unused",
            fail: true,
        })),
    };
    let baseline_before = b.latest_sync().unwrap().map(|index| index.id);
    let error = b
        .sync_with_hooks(SyncOptions::default(), hooks)
        .await
        .unwrap_err();

    assert!(matches!(error, Error::RepoFatal(message) if message == "resolver failed"));
    assert_eq!(read(root.path(), "b", "/shared.txt"), b"local version");
    assert_eq!(
        b.latest_sync().unwrap().map(|index| index.id),
        baseline_before
    );
}

#[tokio::test]
async fn hooks_do_not_run_for_upload_only_sync() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let (_, b) = setup_conflict(root.path(), &cloud, None).await;

    let hooks = SyncHooks {
        content_merger: Some(Arc::new(JoinMerger)),
        conflict_resolver: Some(Arc::new(FixedResolver {
            winner: ConflictSide::Cloud,
            archive_loser: false,
            reason: "must not run",
            fail: true,
        })),
    };
    let outcome = b
        .sync_with_hooks(
            SyncOptions {
                mode: SyncMode::UploadOnly,
                memo: "upload".to_owned(),
            },
            hooks,
        )
        .await
        .unwrap();

    assert_eq!(outcome.mode, SyncMode::UploadOnly);
    assert_eq!(read(root.path(), "b", "/shared.txt"), b"local version");
}
