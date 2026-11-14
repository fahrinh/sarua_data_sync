use std::fs;

use sarua_data_sync::fsutil::RelPath;
use sarua_data_sync::model::{DeviceInfo, SnapshotIndex};
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};

fn device() -> DeviceInfo {
    DeviceInfo::new("device-1", "Test device", "linux").unwrap()
}

fn options(root: &std::path::Path) -> RepoOptions {
    RepoOptions::new(
        root.join("data"),
        root.join("repo"),
        root.join("history"),
        root.join("tmp"),
        device(),
        RepoKey::from_bytes([5; 32]),
    )
}

fn write(root: &std::path::Path, relative: &str, content: &[u8]) {
    let path = root.join("data").join(relative.trim_start_matches('/'));
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, content).unwrap();
}

fn read(root: &std::path::Path, relative: &str) -> Vec<u8> {
    fs::read(root.join("data").join(relative.trim_start_matches('/'))).unwrap()
}

#[tokio::test]
async fn local_snapshot_lifecycle() {
    let root = tempfile::tempdir().unwrap();
    let repo = Repository::init(options(root.path())).await.unwrap();
    assert!(repo.latest().unwrap().is_none());

    write(root.path(), "/notes/a.md", b"alpha");
    write(root.path(), "/notes/b.md", b"beta");
    let first = repo.index("first", IndexOptions::default()).await.unwrap();
    assert!(first.created);
    let first_index = first.index.clone();
    assert_eq!(repo.latest().unwrap().unwrap().id, first_index.id);
    let first_files = repo.get_files(&first_index).unwrap();
    assert_eq!(first_files.len(), 2);
    let a_file = first_files
        .iter()
        .find(|file| file.path == RelPath::parse("/notes/a.md").unwrap())
        .unwrap()
        .clone();
    assert_eq!(repo.open_file(&a_file).unwrap(), b"alpha");

    // Re-index without changes produces the same snapshot.
    let unchanged = repo
        .index("no changes", IndexOptions::default())
        .await
        .unwrap();
    assert!(!unchanged.created);
    assert_eq!(unchanged.index.id, first_index.id);

    // Modify one file, add one, and remove one.
    write(
        root.path(),
        "/notes/a.md",
        b"alpha updated with more content",
    );
    write(root.path(), "/notes/c.md", b"gamma");
    fs::remove_file(root.path().join("data/notes/b.md")).unwrap();
    let second = repo.index("second", IndexOptions::default()).await.unwrap();
    assert!(second.created);
    assert_ne!(second.index.id, first_index.id);

    let diff = repo
        .diff_index(first_index.id, second.index.id)
        .await
        .unwrap();
    assert_eq!(diff.adds_left.len(), 1); // b.md removed in second
    assert_eq!(diff.removes_right.len(), 1); // c.md added in second
    assert!(!diff.updates_left.is_empty()); // a.md changed

    // Checkout restores the first snapshot.
    let outcome = repo
        .checkout(first_index.id, Default::default())
        .await
        .unwrap();
    assert!(!outcome.upserts.is_empty());
    assert_eq!(read(root.path(), "/notes/a.md"), b"alpha");
    assert_eq!(read(root.path(), "/notes/b.md"), b"beta");
    assert!(!root.path().join("data/notes/c.md").exists());

    // Tags, logs, and search.
    repo.add_tag(first_index.id, "v1").await.unwrap();
    assert_eq!(repo.get_tag("v1").unwrap(), first_index.id);
    let tag_logs = repo.tag_logs().unwrap();
    assert_eq!(tag_logs.len(), 1);
    assert_eq!(tag_logs[0].tag.as_deref(), Some("v1"));

    let logs = repo.index_logs(1, 10).unwrap();
    assert_eq!(logs.total, 2);
    assert_eq!(logs.items[0].id, second.index.id);

    let search = repo.search("notes/", 1, 10).unwrap();
    assert!(search.total >= 2);
    assert_eq!(search.index_ids.len(), search.files.len());

    let by_name = repo.search_by_name("a.md", 1, 10).unwrap();
    assert!(
        by_name
            .files
            .iter()
            .all(|file| file.path.file_name() == "a.md")
    );

    // Memo updates do not change the snapshot identity.
    repo.set_snapshot_memo(second.index.id, "renamed memo")
        .await
        .unwrap();
    assert_eq!(
        repo.get_index(second.index.id).unwrap().memo,
        "renamed memo"
    );

    // Integrity check is clean.
    let report = repo.check().await.unwrap();
    assert!(report.missing_objects.is_empty());

    // Purge respects refs and tags.
    let purge = repo
        .purge(vec![first_index.id, second.index.id])
        .await
        .unwrap();
    assert_eq!(purge.indexes, 0);
    assert_eq!(repo.count_indexes().unwrap(), 2);

    // Reset clears the repository.
    repo.reset().await.unwrap();
    assert_eq!(repo.count_indexes().unwrap(), 0);
    assert!(repo.latest().unwrap().is_none());
}

#[tokio::test]
async fn checkout_rejects_traversal_paths() {
    let root = tempfile::tempdir().unwrap();
    let repo = Repository::init(options(root.path())).await.unwrap();
    write(root.path(), "/safe.txt", b"safe");
    let index = repo.index("first", IndexOptions::default()).await.unwrap();
    assert_eq!(index.index.count, 1);
    assert!(RelPath::parse("/../escape").is_err());
}

#[tokio::test]
async fn empty_workspace_is_rejected() {
    let root = tempfile::tempdir().unwrap();
    let repo = Repository::init(options(root.path())).await.unwrap();
    let error = repo
        .index("empty", IndexOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(error, sarua_data_sync::Error::EmptyIndex));
}

#[tokio::test]
async fn repository_must_be_initialized_before_open() {
    let root = tempfile::tempdir().unwrap();
    let error = Repository::open(options(root.path())).await.unwrap_err();
    assert!(matches!(error, sarua_data_sync::Error::RepoFatal(_)));
}

#[test]
fn snapshot_index_ids_are_stable_across_construction() {
    let device = device();
    let files = Vec::new();
    let first = SnapshotIndex::new("memo", 1, files.clone(), 0, device.clone(), [1; 16]).unwrap();
    let second = SnapshotIndex::new("other memo", 1, files, 0, device, [1; 16]).unwrap();
    assert_eq!(first.id, second.id);
    assert_ne!(first.memo, second.memo);
}
