//! Diff/planning benchmark across snapshots.

use std::fs;
use std::time::Instant;

use sarua_data_sync::model::DeviceInfo;
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};

fn options(root: &std::path::Path) -> RepoOptions {
    RepoOptions::new(
        root.join("data"),
        root.join("repo"),
        root.join("history"),
        root.join("tmp"),
        DeviceInfo::new("bench", "Bench", "linux").unwrap(),
        RepoKey::from_bytes([72; 32]),
    )
}

fn main() -> sarua_data_sync::Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let root = tempfile::tempdir()?;
    fs::create_dir_all(root.path().join("data"))?;
    for index in 0..500 {
        fs::write(
            root.path().join(format!("data/file-{index}.bin")),
            format!("initial content {index}"),
        )?;
    }
    runtime.block_on(async {
        let repo = Repository::init(options(root.path())).await?;
        let first = repo.index("first", IndexOptions::default()).await?;
        for index in (0..500).step_by(10) {
            fs::write(
                root.path().join(format!("data/file-{index}.bin")),
                format!("changed content {index}"),
            )?;
        }
        let second = repo.index("second", IndexOptions::default()).await?;
        let iterations = 50;
        let start = Instant::now();
        for _ in 0..iterations {
            let diff = repo.diff_index(first.index.id, second.index.id).await?;
            std::hint::black_box(diff.updates_right.len());
        }
        let elapsed = start.elapsed();
        println!(
            "sync-plan/diff: {} iterations in {:?} ({:.2} ms/iter, 500 files)",
            iterations,
            elapsed,
            elapsed.as_secs_f64() * 1000.0 / f64::from(iterations)
        );
        Ok(())
    })
}
