use std::fs;

use sarua_data_sync::model::DeviceInfo;
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};

fn options(root: &std::path::Path) -> RepoOptions {
    RepoOptions::new(
        root.join("data"),
        root.join("repo"),
        root.join("history"),
        root.join("tmp"),
        DeviceInfo::new("device", "Device", "linux").unwrap(),
        RepoKey::from_bytes([11; 32]),
    )
}

fn write(root: &std::path::Path, relative: &str, content: &[u8]) {
    let path = root.join("data").join(relative.trim_start_matches('/'));
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, content).unwrap();
}

#[tokio::test]
async fn checkout_then_index_reports_no_change() {
    let root = tempfile::tempdir().unwrap();
    let repo = Repository::init(options(root.path())).await.unwrap();
    write(root.path(), "/a.txt", b"one");
    repo.index("first", IndexOptions::default()).await.unwrap();
    write(root.path(), "/a.txt", b"two");
    let second = repo.index("second", IndexOptions::default()).await.unwrap();

    repo.checkout(second.index.id, Default::default())
        .await
        .unwrap();
    let after = repo
        .index("after checkout", IndexOptions::default())
        .await
        .unwrap();
    assert!(!after.created);
    assert_eq!(after.index.id, second.index.id);
}

#[tokio::test]
async fn purge_removes_unreferenced_indexes_and_objects() {
    let root = tempfile::tempdir().unwrap();
    let repo = Repository::init(options(root.path())).await.unwrap();
    write(root.path(), "/a.txt", b"first");
    let first = repo.index("first", IndexOptions::default()).await.unwrap();
    write(root.path(), "/b.txt", b"second");
    let second = repo.index("second", IndexOptions::default()).await.unwrap();
    assert_eq!(repo.count_indexes().unwrap(), 2);

    repo.add_tag(first.index.id, "keep").await.unwrap();
    let kept = repo.purge(Vec::new()).await.unwrap();
    assert_eq!(kept.indexes, 0);
    assert_eq!(repo.count_indexes().unwrap(), 2);

    repo.remove_tag("keep").await.unwrap();
    let purged = repo.purge(Vec::new()).await.unwrap();
    assert_eq!(purged.indexes, 1);
    assert_eq!(repo.count_indexes().unwrap(), 1);
    assert_eq!(repo.latest().unwrap().unwrap().id, second.index.id);
}

#[tokio::test]
async fn cleanup_removes_stale_checkout_temps() {
    let root = tempfile::tempdir().unwrap();
    let repo = Repository::init(options(root.path())).await.unwrap();
    write(root.path(), "/a.txt", b"a");
    repo.index("first", IndexOptions::default()).await.unwrap();

    let stale = root.path().join("data/.sarua-tmp-stale");
    fs::write(&stale, b"temporary").unwrap();
    let released = repo.cleanup_checkout_temps().await.unwrap();
    assert_eq!(released, 9);
    assert!(!stale.exists());
}

#[tokio::test]
async fn memo_survives_reopen() {
    let root = tempfile::tempdir().unwrap();
    let options = options(root.path());
    let repo = Repository::init(options.clone()).await.unwrap();
    write(root.path(), "/a.txt", b"a");
    let index = repo
        .index("original", IndexOptions::default())
        .await
        .unwrap();
    repo.set_snapshot_memo(index.index.id, "changed")
        .await
        .unwrap();
    drop(repo);

    let reopened = Repository::open(options).await.unwrap();
    assert_eq!(reopened.get_index(index.index.id).unwrap().memo, "changed");
}
