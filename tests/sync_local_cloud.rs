use std::fs;
use std::sync::Arc;

use sarua_data_sync::cloud::CloudStore;
use sarua_data_sync::cloud::local::LocalCloud;
use sarua_data_sync::model::DeviceInfo;
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};
use sarua_data_sync::sync::{SyncMode, SyncOptions};

fn device(id: &str) -> DeviceInfo {
    DeviceInfo::new(id, id, "linux").unwrap()
}

fn options(
    root: &std::path::Path,
    name: &str,
    cloud: Arc<dyn CloudStore>,
    device_id: &str,
) -> RepoOptions {
    let base = root.join(name);
    let mut options = RepoOptions::new(
        base.join("data"),
        base.join("repo"),
        base.join("history"),
        base.join("tmp"),
        device(device_id),
        RepoKey::from_bytes([7; 32]),
    );
    options.cloud = Some(cloud);
    options.cloud_repo_name = "shared".to_owned();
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

#[tokio::test]
async fn two_repositories_converge_through_local_cloud() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());

    let a = Repository::init(options(root.path(), "a", Arc::clone(&cloud), "a"))
        .await
        .unwrap();
    write(root.path(), "a", "/notes/a.md", b"alpha");
    a.index("initial", IndexOptions::default()).await.unwrap();
    let first_sync = a.sync(SyncOptions::default()).await.unwrap();
    assert!(first_sync.cloud_id.is_none());
    assert!(first_sync.resulting_id.is_some());

    let b = Repository::init(options(root.path(), "b", Arc::clone(&cloud), "b"))
        .await
        .unwrap();
    let b_sync = b.sync(SyncOptions::default()).await.unwrap();
    assert!(b_sync.cloud_id.is_some());
    assert_eq!(read(root.path(), "b", "/notes/a.md"), b"alpha");
    assert!(b.latest().unwrap().is_some());

    // Both sides make disjoint changes.
    write(root.path(), "a", "/notes/a.md", b"alpha from a");
    write(root.path(), "b", "/notes/b.md", b"beta from b");
    a.index("a change", IndexOptions::default()).await.unwrap();
    b.index("b change", IndexOptions::default()).await.unwrap();
    a.sync(SyncOptions::default()).await.unwrap();
    b.sync(SyncOptions::default()).await.unwrap();
    a.sync(SyncOptions::default()).await.unwrap();

    assert_eq!(read(root.path(), "a", "/notes/a.md"), b"alpha from a");
    assert_eq!(read(root.path(), "a", "/notes/b.md"), b"beta from b");
    assert_eq!(read(root.path(), "b", "/notes/a.md"), b"alpha from a");
    assert_eq!(read(root.path(), "b", "/notes/b.md"), b"beta from b");

    // One-way download does not publish local-only changes.
    write(root.path(), "b", "/notes/local-only.md", b"local");
    b.index("local only", IndexOptions::default())
        .await
        .unwrap();
    let download = b
        .sync(SyncOptions {
            mode: SyncMode::DownloadOnly,
            memo: "download".to_owned(),
        })
        .await
        .unwrap();
    assert_eq!(download.mode, SyncMode::DownloadOnly);
    assert_eq!(read(root.path(), "b", "/notes/local-only.md"), b"local");

    // Same content with only a timestamp change must not create a conflict.
    std::thread::sleep(std::time::Duration::from_millis(20));
    write(root.path(), "b", "/notes/local-only.md", b"local");
    b.index("touch", IndexOptions::default()).await.unwrap();
    let touched = b.sync(SyncOptions::default()).await.unwrap();
    assert_eq!(touched.conflict_count(), 0);
}

#[tokio::test]
async fn concurrent_edits_create_a_conflict_and_history() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let a = Repository::init(options(root.path(), "a", Arc::clone(&cloud), "a"))
        .await
        .unwrap();
    let b = Repository::init(options(root.path(), "b", Arc::clone(&cloud), "b"))
        .await
        .unwrap();

    write(root.path(), "a", "/shared.txt", b"base");
    a.index("base", IndexOptions::default()).await.unwrap();
    a.sync(SyncOptions::default()).await.unwrap();
    b.sync(SyncOptions::default()).await.unwrap();
    assert_eq!(read(root.path(), "b", "/shared.txt"), b"base");

    write(root.path(), "a", "/shared.txt", b"version a");
    a.index("a edit", IndexOptions::default()).await.unwrap();
    a.sync(SyncOptions::default()).await.unwrap();

    write(root.path(), "b", "/shared.txt", b"version b");
    b.index("b edit", IndexOptions::default()).await.unwrap();
    let outcome = b.sync(SyncOptions::default()).await.unwrap();
    assert!(outcome.conflict_count() > 0);
    assert!(!outcome.history_paths.is_empty());
    assert!(!outcome.conflicts.is_empty());
    let final_content = read(root.path(), "b", "/shared.txt");
    assert!(final_content == b"version a" || final_content == b"version b");
    assert!(
        fs::read_dir(root.path().join("b/history"))
            .unwrap()
            .next()
            .is_some(),
        "conflict history directory is empty"
    );
}

#[tokio::test]
async fn upload_only_publishes_local_state() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let a = Repository::init(options(root.path(), "a", Arc::clone(&cloud), "a"))
        .await
        .unwrap();
    write(root.path(), "a", "/a.txt", b"a");
    a.index("a", IndexOptions::default()).await.unwrap();
    let outcome = a.sync_upload("upload").await.unwrap();
    assert_eq!(outcome.mode, SyncMode::UploadOnly);
    assert!(outcome.resulting_id.is_some());

    let b = Repository::init(options(root.path(), "b", Arc::clone(&cloud), "b"))
        .await
        .unwrap();
    b.sync(SyncOptions::default()).await.unwrap();
    assert_eq!(read(root.path(), "b", "/a.txt"), b"a");
}
