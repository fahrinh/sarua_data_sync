//! Test/manual command-line interface for `sarua_data_sync`.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand};
use sarua_data_sync::cloud::CloudStore;
use sarua_data_sync::cloud::local::LocalCloud;
use sarua_data_sync::hash::ObjectId;
use sarua_data_sync::model::DeviceInfo;
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};
use sarua_data_sync::sync::{SyncMode, SyncOptions};

#[derive(Parser, Debug)]
#[command(
    name = "sarua-sync",
    version,
    about = "Sarua data snapshot and sync tool"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Generate a new repository key.
    Keygen {
        #[arg(long, default_value = "sarua.key")]
        out: PathBuf,
    },
    /// Create or open a repository.
    Init(RepoArgs),
    /// Create a snapshot of the workspace.
    Index {
        #[command(flatten)]
        repo: RepoArgs,
        #[arg(long, default_value = "")]
        memo: String,
        #[arg(long)]
        full_check: bool,
    },
    /// List snapshots.
    Snapshot {
        #[command(flatten)]
        repo: RepoArgs,
        #[arg(long, default_value_t = 1)]
        page: usize,
        #[arg(long, default_value_t = 20)]
        page_size: usize,
    },
    /// Restore a snapshot by ID or tag.
    Checkout {
        #[command(flatten)]
        repo: RepoArgs,
        target: String,
    },
    /// Manage tags.
    Tag {
        #[command(subcommand)]
        command: TagCommand,
    },
    /// Diff two snapshots.
    Diff {
        #[command(flatten)]
        repo: RepoArgs,
        left: String,
        right: String,
    },
    /// Search file paths or names across snapshots.
    Search {
        #[command(flatten)]
        repo: RepoArgs,
        keyword: String,
        #[arg(long)]
        name: bool,
        #[arg(long, default_value_t = 1)]
        page: usize,
        #[arg(long, default_value_t = 20)]
        page_size: usize,
    },
    /// Verify repository integrity.
    Check {
        #[command(flatten)]
        repo: RepoArgs,
    },
    /// Remove unreferenced repository data.
    Purge {
        #[command(flatten)]
        repo: RepoArgs,
        #[arg(long = "retain")]
        retain: Vec<String>,
    },
    /// Synchronize with a cloud repository.
    Sync {
        #[command(flatten)]
        repo: RepoArgs,
        #[arg(long)]
        cloud: PathBuf,
        #[arg(long, default_value = "shared")]
        cloud_repo: String,
        #[arg(long)]
        download: bool,
        #[arg(long)]
        upload: bool,
        #[arg(long, default_value = "")]
        memo: String,
    },
    /// Clean up stale checkout temporary files.
    Clean {
        #[command(flatten)]
        repo: RepoArgs,
    },
}

#[derive(clap::Args, Debug)]
struct RepoArgs {
    #[arg(long)]
    data: PathBuf,
    #[arg(long)]
    repo: PathBuf,
    #[arg(long)]
    history: Option<PathBuf>,
    #[arg(long)]
    temp: Option<PathBuf>,
    #[arg(long, default_value = "local")]
    device_id: String,
    #[arg(long, default_value = "Sarua device")]
    device_name: String,
    #[arg(long, default_value = "unknown")]
    device_os: String,
    #[arg(long)]
    key: PathBuf,
}

#[derive(Subcommand, Debug)]
enum TagCommand {
    Add {
        #[command(flatten)]
        repo: RepoArgs,
        id: String,
        tag: String,
    },
    Remove {
        #[command(flatten)]
        repo: RepoArgs,
        tag: String,
    },
    List {
        #[command(flatten)]
        repo: RepoArgs,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(exit_code(&error))
        }
    }
}

async fn run(cli: Cli) -> sarua_data_sync::Result<()> {
    match cli.command {
        Command::Keygen { out } => {
            let key = RepoKey::generate()?;
            fs::write(&out, format!("{}\n", key.to_hex()))?;
            set_private_permissions(&out)?;
            println!("wrote key to {}", out.display());
            Ok(())
        }
        Command::Init(args) => {
            let repo = open_repo(&args).await?;
            println!(
                "repository ready: data={} repo={}",
                repo.data_path().display(),
                repo.repo_path().display()
            );
            Ok(())
        }
        Command::Index {
            repo,
            memo,
            full_check,
        } => {
            let repository = open_repo(&repo).await?;
            let outcome = repository
                .index(
                    memo,
                    IndexOptions {
                        full_check,
                        check_chunks: true,
                    },
                )
                .await?;
            println!(
                "{} {} (files={}, size={})",
                if outcome.created {
                    "created"
                } else {
                    "unchanged"
                },
                outcome.index.id,
                outcome.index.count,
                outcome.index.size
            );
            Ok(())
        }
        Command::Snapshot {
            repo,
            page,
            page_size,
        } => {
            let repository = open_repo(&repo).await?;
            let result = repository.index_logs(page, page_size)?;
            for log in result.items {
                println!(
                    "{}  {}  files={}  size={}  memo={}",
                    log.id, log.created, log.count, log.size_human, log.memo
                );
            }
            println!(
                "page {}/{} (total {})",
                result.page, result.pages, result.total
            );
            Ok(())
        }
        Command::Checkout { repo, target } => {
            let repository = open_repo(&repo).await?;
            let id = resolve_target(&repository, &target)?;
            let outcome = repository.checkout(id, Default::default()).await?;
            println!(
                "checked out {} (upserts={}, removes={})",
                id,
                outcome.upserts.len(),
                outcome.removes.len()
            );
            Ok(())
        }
        Command::Tag { command } => run_tag(command).await,
        Command::Diff { repo, left, right } => {
            let repository = open_repo(&repo).await?;
            let left = resolve_target(&repository, &left)?;
            let right = resolve_target(&repository, &right)?;
            let diff = repository.diff_index(left, right).await?;
            println!(
                "left={} right={} adds_left={} updates_left={} updates_right={} removes_right={}",
                diff.left.id,
                diff.right.id,
                diff.adds_left.len(),
                diff.updates_left.len(),
                diff.updates_right.len(),
                diff.removes_right.len()
            );
            Ok(())
        }
        Command::Search {
            repo,
            keyword,
            name,
            page,
            page_size,
        } => {
            let repository = open_repo(&repo).await?;
            let result = if name {
                repository.search_by_name(&keyword, page, page_size)?
            } else {
                repository.search(&keyword, page, page_size)?
            };
            for (file, index) in result.files.iter().zip(result.index_ids.iter()) {
                println!("{}  {}  {} bytes", index, file.path.as_str(), file.size);
            }
            println!("page {}/{} (total {})", page, result.pages, result.total);
            Ok(())
        }
        Command::Check { repo } => {
            let repository = open_repo(&repo).await?;
            let report = repository.check().await?;
            println!(
                "checked={} missing={} fix={}",
                report.check_count,
                report.missing_objects.len(),
                report.fix_count
            );
            for id in report.missing_objects {
                println!("missing {id}");
            }
            Ok(())
        }
        Command::Purge { repo, retain } => {
            let repository = open_repo(&repo).await?;
            let retention = retain
                .iter()
                .map(|value| parse_id(value))
                .collect::<sarua_data_sync::Result<Vec<_>>>()?;
            let stat = repository.purge(retention).await?;
            println!(
                "purged indexes={} objects={} size={}",
                stat.indexes, stat.objects, stat.size
            );
            Ok(())
        }
        Command::Sync {
            repo,
            cloud,
            cloud_repo,
            download,
            upload,
            memo,
        } => {
            if download && upload {
                return Err(sarua_data_sync::Error::Protocol(
                    "choose either --download or --upload".to_owned(),
                ));
            }
            let local_cloud = LocalCloud::new(cloud)?;
            let cloud_store: Arc<dyn CloudStore> = Arc::new(local_cloud);
            let repository = open_repo_with_cloud(&repo, cloud_store, &cloud_repo).await?;
            let mode = if download {
                SyncMode::DownloadOnly
            } else if upload {
                SyncMode::UploadOnly
            } else {
                SyncMode::TwoWay
            };
            let outcome = repository.sync(SyncOptions { mode, memo }).await?;
            println!(
                "synced mode={:?} local={:?} cloud={:?} result={:?} conflicts={} upserts={} removes={}",
                outcome.mode,
                outcome.local_id,
                outcome.cloud_id,
                outcome.resulting_id,
                outcome.conflict_count(),
                outcome.upserts.len(),
                outcome.removes.len()
            );
            for path in outcome.history_paths {
                println!("history {path}");
            }
            Ok(())
        }
        Command::Clean { repo } => {
            let repository = open_repo(&repo).await?;
            let released = repository.cleanup_checkout_temps().await?;
            println!("released {released} bytes");
            Ok(())
        }
    }
}

async fn run_tag(command: TagCommand) -> sarua_data_sync::Result<()> {
    match command {
        TagCommand::Add { repo, id, tag } => {
            let repository = open_repo(&repo).await?;
            repository.add_tag(parse_id(&id)?, tag).await?;
            Ok(())
        }
        TagCommand::Remove { repo, tag } => {
            let repository = open_repo(&repo).await?;
            repository.remove_tag(tag).await
        }
        TagCommand::List { repo } => {
            let repository = open_repo(&repo).await?;
            for log in repository.tag_logs()? {
                println!(
                    "{}  {}  memo={}  tag={}",
                    log.id,
                    log.created,
                    log.memo,
                    log.tag.unwrap_or_default()
                );
            }
            Ok(())
        }
    }
}

async fn open_repo(args: &RepoArgs) -> sarua_data_sync::Result<Repository> {
    let key = read_key(&args.key)?;
    let history = args
        .history
        .clone()
        .unwrap_or_else(|| args.data.join("../history"));
    let temp = args
        .temp
        .clone()
        .unwrap_or_else(|| args.data.join("../tmp"));
    let options = RepoOptions::new(
        &args.data,
        &args.repo,
        history,
        temp,
        DeviceInfo::new(&args.device_id, &args.device_name, &args.device_os)?,
        key,
    );
    Repository::init(options).await
}

async fn open_repo_with_cloud(
    args: &RepoArgs,
    cloud: Arc<dyn CloudStore>,
    cloud_repo: &str,
) -> sarua_data_sync::Result<Repository> {
    let key = read_key(&args.key)?;
    let history = args
        .history
        .clone()
        .unwrap_or_else(|| args.data.join("../history"));
    let temp = args
        .temp
        .clone()
        .unwrap_or_else(|| args.data.join("../tmp"));
    let mut options = RepoOptions::new(
        &args.data,
        &args.repo,
        history,
        temp,
        DeviceInfo::new(&args.device_id, &args.device_name, &args.device_os)?,
        key,
    );
    options.cloud = Some(cloud);
    options.cloud_repo_name = cloud_repo.to_owned();
    Repository::init(options).await
}

fn read_key(path: &Path) -> sarua_data_sync::Result<RepoKey> {
    let value = fs::read_to_string(path)?;
    RepoKey::from_hex(value.trim())
}

fn resolve_target(repository: &Repository, value: &str) -> sarua_data_sync::Result<ObjectId> {
    if ObjectId::is_canonical_str(value) {
        return ObjectId::from_hex(value);
    }
    repository.get_tag(value)
}

fn parse_id(value: &str) -> sarua_data_sync::Result<ObjectId> {
    if ObjectId::is_canonical_str(value) {
        ObjectId::from_hex(value)
    } else {
        Err(sarua_data_sync::Error::InvalidId(format!(
            "expected 64 lowercase hex characters, got {value:?}"
        )))
    }
}

fn set_private_permissions(path: &Path) -> sarua_data_sync::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = fs::metadata(path)?.permissions();
        permissions.set_mode(0o600);
        fs::set_permissions(path, permissions)?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

fn exit_code(error: &sarua_data_sync::Error) -> u8 {
    match error {
        sarua_data_sync::Error::NotFoundIndex(_) | sarua_data_sync::Error::NotFoundObject(_) => 3,
        sarua_data_sync::Error::CloudLocked
        | sarua_data_sync::Error::Cloud(_)
        | sarua_data_sync::Error::Checkout(_) => 4,
        sarua_data_sync::Error::RepoFatal(_)
        | sarua_data_sync::Error::InvalidId(_)
        | sarua_data_sync::Error::InvalidPath(_) => 5,
        _ => 1,
    }
}
