#![cfg(feature = "lan")]

use std::net::SocketAddr;
use std::sync::Arc;

use sarua_data_sync::cloud::CloudStore;
use sarua_data_sync::cloud::local::LocalCloud;
use sarua_data_sync::lan::{LanOptions, Manager};
use sarua_data_sync::model::DeviceInfo;
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};

fn options(
    root: &std::path::Path,
    name: &str,
    key: [u8; 32],
    cloud: Option<Arc<dyn CloudStore>>,
) -> RepoOptions {
    let base = root.join(name);
    let mut options = RepoOptions::new(
        base.join("data"),
        base.join("repo"),
        base.join("history"),
        base.join("tmp"),
        DeviceInfo::new(name, name, "linux").unwrap(),
        RepoKey::from_bytes(key),
    );
    if let Some(cloud) = cloud {
        options.cloud = Some(cloud);
        options.cloud_repo_name = "shared".to_owned();
    }
    options
}

fn lan_options(root: &std::path::Path, name: &str, scope: &str) -> LanOptions {
    LanOptions {
        identity_path: root.join(name).join("lan-identity.cbor"),
        scope_id: scope.to_owned(),
        listen: SocketAddr::from(([127, 0, 0, 1], 0)),
        advertise: false,
        peers: Vec::new(),
        ..LanOptions::default()
    }
}

fn write(root: &std::path::Path, repo: &str, relative: &str, content: &[u8]) {
    let path = root
        .join(repo)
        .join("data")
        .join(relative.trim_start_matches('/'));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

#[tokio::test]
async fn peer_serves_chunks_and_files_and_detects_wrong_key() {
    let root = tempfile::tempdir().unwrap();
    let a = Repository::init(options(root.path(), "a", [51; 32], None))
        .await
        .unwrap();
    write(root.path(), "a", "/a.txt", b"peer content");
    let index = a.index("a", IndexOptions::default()).await.unwrap();
    let file = a.get_files(&index.index).unwrap()[0].clone();
    let chunk = file.chunks[0];

    let manager_a = Manager::start(&a, lan_options(root.path(), "a", "scope"))
        .await
        .unwrap();
    let b = Repository::init(options(root.path(), "b", [51; 32], None))
        .await
        .unwrap();
    let manager_b = Manager::start(&b, lan_options(root.path(), "b", "scope"))
        .await
        .unwrap();
    manager_b.add_peer(manager_a.address()).unwrap();

    let source = manager_b.source();
    assert_eq!(source.chunk(chunk).await.unwrap(), b"peer content");
    assert_eq!(
        source.file(file.id().unwrap()).await.unwrap().as_ref(),
        file.as_ref()
    );

    let other = Repository::init(options(root.path(), "c", [52; 32], None))
        .await
        .unwrap();
    let manager_c = Manager::start(&other, lan_options(root.path(), "c", "scope"))
        .await
        .unwrap();
    manager_c.add_peer(manager_a.address()).unwrap();
    assert!(manager_c.source().chunk(chunk).await.is_err());

    manager_a.shutdown().await;
    manager_b.shutdown().await;
    manager_c.shutdown().await;
}

#[tokio::test]
async fn sync_uses_peer_chunks_before_cloud() {
    let root = tempfile::tempdir().unwrap();
    let cloud: Arc<dyn CloudStore> = Arc::new(LocalCloud::new(root.path().join("cloud")).unwrap());
    let a = Repository::init(options(
        root.path(),
        "a",
        [61; 32],
        Some(Arc::clone(&cloud)),
    ))
    .await
    .unwrap();
    write(root.path(), "a", "/notes/a.md", b"hello over LAN");
    a.index("a", IndexOptions::default()).await.unwrap();

    let manager_a = Manager::start(&a, lan_options(root.path(), "a", "scope"))
        .await
        .unwrap();
    a.sync(Default::default()).await.unwrap();

    let b = Repository::init(options(
        root.path(),
        "b",
        [61; 32],
        Some(Arc::clone(&cloud)),
    ))
    .await
    .unwrap();
    let manager_b = Manager::start(&b, lan_options(root.path(), "b", "scope"))
        .await
        .unwrap();
    manager_b.add_peer(manager_a.address()).unwrap();
    let outcome = b.sync(Default::default()).await.unwrap();
    assert_eq!(
        std::fs::read(root.path().join("b/data/notes/a.md")).unwrap(),
        b"hello over LAN"
    );
    assert!(outcome.traffic.peer_download_chunk_count > 0);
    assert_eq!(outcome.traffic.peer_fallback_count, 0);

    manager_a.shutdown().await;
    manager_b.shutdown().await;
}
