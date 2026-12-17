//! Shared harness for the JSON sync scenarios ported from dejavu's
//! `test/sync/sync_scenario_test.go`.
//!
//! Cases live under `tests/scenarios/testdata/<group>/config.json`, where a
//! file holds either a list of cases or one case object. Every case seeds one
//! client, indexes it and publishes it to the cloud, clones that client for
//! each named client, then replays the steps against the public
//! `sarua_data_sync` API.
//!
//! Steps use these ops: `write` (inline `content` or fixture `source`),
//! `apply_dir`, `remove`, `remove_cloud_latest`, `assert_cloud_latest`,
//! `index`, `sync`, `sync_download`, `sync_upload`, `sync_merge` (a `sync`
//! with a case-local cloud-wins `ContentMerger`), `assert`, `assert_history`,
//! and `assert_missing`.

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use async_trait::async_trait;
use sarua_data_sync::cloud::CloudStore;
use sarua_data_sync::cloud::local::LocalCloud;
use sarua_data_sync::fsutil::RelPath;
use sarua_data_sync::hooks::{AppPolicy, ContentMerger, MergeContent, MergeContext, SyncHooks};
use sarua_data_sync::model::DeviceInfo;
use sarua_data_sync::options::{RepoKey, RepoOptions};
use sarua_data_sync::repo::{IndexOptions, Repository};
use sarua_data_sync::sync::{SyncOptions, SyncOutcome};
use serde::Deserialize;

/// Base modification time used by every case: 2023-11-14T22:13:20Z.
pub const BASE_SECONDS: i64 = 1_700_000_000;

const CLOUD_REPO_NAME: &str = "shared";

/// One JSON scenario case.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScenarioCase {
    /// Case name, unique within its group.
    pub name: String,
    /// Non-empty when the case cannot run against this implementation.
    #[serde(default)]
    pub skip: String,
    /// Initial workspace files, path to content.
    #[serde(default)]
    pub seed: BTreeMap<String, String>,
    /// Fixture directory copied into the seed workspace.
    #[serde(default)]
    pub seed_dir: String,
    /// Clients cloned from the seeded workspace.
    #[serde(default)]
    pub clients: Vec<String>,
    /// Steps replayed in order.
    #[serde(default)]
    pub steps: Vec<ScenarioStep>,
    /// Expected end state per client.
    #[serde(rename = "final", default)]
    pub final_state: BTreeMap<String, ClientState>,
    /// Directory holding the case file and its fixtures.
    #[serde(skip)]
    pub base_dir: PathBuf,
}

/// One step of a scenario case.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScenarioStep {
    /// Operation name.
    pub op: String,
    /// Client the step runs on.
    #[serde(default)]
    pub client: String,
    /// Workspace-relative path.
    #[serde(default)]
    pub path: String,
    /// Inline file content.
    #[serde(default)]
    pub content: String,
    /// Fixture path used instead of `content`.
    #[serde(default)]
    pub source: String,
    /// Fixture directory for `apply_dir`.
    #[serde(default)]
    pub source_dir: String,
    /// Snapshot memo for `index`.
    #[serde(default)]
    pub memo: String,
    /// Offset in minutes from [`BASE_SECONDS`] for written files.
    #[serde(default)]
    pub minutes: i64,
    /// Expected sync outcome.
    #[serde(default)]
    pub want: Option<Expectation>,
}

/// Expected fields of a sync outcome.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Expectation {
    /// Locally applied files.
    #[serde(default)]
    pub upserts: usize,
    /// Locally removed files.
    #[serde(default)]
    pub removes: usize,
    /// Logical conflicts.
    #[serde(default)]
    pub conflicts: usize,
    /// Conflict types, in order.
    #[serde(default)]
    pub conflict_types: Vec<String>,
    /// Winning sides, in order.
    #[serde(default)]
    pub winners: Vec<String>,
    /// Losing versions materialized as conflict copies, when asserted.
    #[serde(default)]
    pub conflict_copies: Option<usize>,
    /// Conflict paths, when asserted.
    #[serde(default)]
    pub conflict_paths: Vec<String>,
    /// Archived history paths, when asserted.
    #[serde(default)]
    pub history_paths: Vec<String>,
}

/// Expected end state of one client.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientState {
    /// Path to expected content.
    #[serde(default)]
    pub files: BTreeMap<String, String>,
    /// Path to fixture whose content is expected.
    #[serde(default)]
    pub sources: BTreeMap<String, String>,
    /// Paths expected to be absent.
    #[serde(default)]
    pub missing: Vec<String>,
}

/// Per-case environment: temp root, shared cloud, and fixture base.
#[derive(Debug)]
pub struct Env {
    /// Temporary root holding clients and the cloud.
    pub root: tempfile::TempDir,
    /// Local cloud root.
    pub cloud_root: PathBuf,
    /// Directory holding the case file and its fixtures.
    pub fixture_base: PathBuf,
    cloud: Arc<dyn CloudStore>,
    key: RepoKey,
}

impl Env {
    /// Creates an isolated environment for one case.
    pub fn new(fixture_base: PathBuf) -> Self {
        let root = tempfile::tempdir().expect("create scenario temp dir");
        let cloud_root = root.path().join("cloud");
        let cloud: Arc<dyn CloudStore> =
            Arc::new(LocalCloud::new(&cloud_root).expect("create local cloud"));
        Self {
            root,
            cloud_root,
            fixture_base,
            cloud,
            key: RepoKey::from_bytes([7; 32]),
        }
    }

    fn base(&self, name: &str) -> PathBuf {
        self.root.path().join("clients").join(name)
    }

    fn options(&self, name: &str) -> RepoOptions {
        let base = self.base(name);
        let mut options = RepoOptions::new(
            base.join("data"),
            base.join("repo"),
            base.join("history"),
            base.join("temp"),
            DeviceInfo::new(name, name, "linux").expect("device info"),
            self.key.clone(),
        );
        options.cloud = Some(Arc::clone(&self.cloud));
        options.cloud_repo_name = CLOUD_REPO_NAME.to_owned();
        // Only consulted when a step supplies a `ContentMerger`.
        options.app_policy = Some(Arc::new(AllowStructuredMerge));
        options
    }

    /// Seeds the shared cloud from the case's seed files, then returns the
    /// seeded client. The seed sync must publish without conflicts.
    pub async fn seed(&self, case: &ScenarioCase) -> Client {
        assert!(
            !case.seed.is_empty() || !case.seed_dir.is_empty(),
            "case [{}] seed must contain at least one file or seedDir",
            case.name
        );
        let client = Client::init(self, "seed").await;
        if !case.seed_dir.is_empty() {
            let source = fixture_path(&case.base_dir, &case.seed_dir);
            copy_dir(&source, &client.data_path);
            touch_dir(&client.data_path, BASE_SECONDS);
        }
        for (path, content) in &case.seed {
            write_file(&client.data_path, path, content.as_bytes(), BASE_SECONDS);
        }
        client
            .repo
            .index("seed", IndexOptions::default())
            .await
            .expect("seed index");
        let outcome = client
            .repo
            .sync(SyncOptions::default())
            .await
            .expect("seed sync");
        assert_eq!(outcome.conflict_count(), 0, "seed sync created conflicts");
        assert!(
            outcome.upserts.is_empty() && outcome.removes.is_empty(),
            "seed sync must not move files"
        );
        client
    }

    /// Clones the seeded workspace and repository into a new client.
    pub async fn clone_client(&self, seed: &Client, name: &str) -> Client {
        let base = self.base(name);
        copy_dir(&seed.data_path, &base.join("data"));
        copy_dir(&seed.repo_path, &base.join("repo"));
        let repo = Repository::open(self.options(name))
            .await
            .expect("open cloned repository");
        Client::with_paths(name, base, repo)
    }

    fn cloud_latest(&self) -> PathBuf {
        self.cloud_root
            .join("repos")
            .join(CLOUD_REPO_NAME)
            .join("refs")
            .join("latest")
    }
}

/// One scenario client with its workspace and open repository.
#[derive(Debug)]
pub struct Client {
    /// Client name from the case.
    pub name: String,
    /// Workspace root.
    pub data_path: PathBuf,
    /// Repository metadata root.
    pub repo_path: PathBuf,
    /// Conflict history root.
    pub history_path: PathBuf,
    /// Staging root.
    #[expect(
        dead_code,
        reason = "kept for parity with the reference client shape; checkout scenarios would use it"
    )]
    pub temp_path: PathBuf,
    /// Open repository handle.
    pub repo: Repository,
}

impl Client {
    async fn init(env: &Env, name: &str) -> Self {
        let base = env.base(name);
        let repo = Repository::init(env.options(name))
            .await
            .expect("init repository");
        Self::with_paths(name, base, repo)
    }

    fn with_paths(name: &str, base: PathBuf, repo: Repository) -> Self {
        Self {
            name: name.to_owned(),
            data_path: base.join("data"),
            repo_path: base.join("repo"),
            history_path: base.join("history"),
            temp_path: base.join("temp"),
            repo,
        }
    }
}

#[derive(Debug)]
struct AllowStructuredMerge;

impl AppPolicy for AllowStructuredMerge {
    fn allow_structured_merge(&self, _path: &RelPath) -> bool {
        true
    }
}

/// A merger that accepts the cloud bytes, so a structured merge converges on
/// the cloud version without a conflict.
struct CloudWinsMerger;

#[async_trait]
impl ContentMerger for CloudWinsMerger {
    async fn merge(&self, context: &MergeContext<'_>) -> sarua_data_sync::Result<MergeContent> {
        Ok(MergeContent::Merged(context.cloud_content.to_vec()))
    }
}

/// Runs one named case from `tests/scenarios/testdata/<group>/config.json`.
pub async fn run_case(group: &str, case_name: &str) {
    let cases = load_group(group);
    let case = cases
        .iter()
        .find(|case| case.name == case_name)
        .unwrap_or_else(|| panic!("scenario case [{group}/{case_name}] not found"));
    if !case.skip.is_empty() {
        eprintln!("scenario [{group}/{case_name}] skipped: {}", case.skip);
        return;
    }

    let env = Env::new(case.base_dir.clone());
    let seed = env.seed(case).await;
    let mut clients = BTreeMap::new();
    for name in &case.clients {
        assert!(
            !name.is_empty(),
            "case [{}] has empty client name",
            case.name
        );
        assert!(
            !clients.contains_key(name),
            "case [{}] has duplicate client [{name}]",
            case.name
        );
        clients.insert(name.clone(), env.clone_client(&seed, name).await);
    }

    for (position, step) in case.steps.iter().enumerate() {
        let client = clients.get(&step.client).unwrap_or_else(|| {
            panic!(
                "case [{}] step [{}] references unknown client [{}]",
                case.name,
                position + 1,
                step.client
            )
        });
        run_step(&env, client, position + 1, step).await;
    }

    for (name, state) in &case.final_state {
        let client = clients.get(name).unwrap_or_else(|| {
            panic!(
                "case [{}] final references unknown client [{name}]",
                case.name
            )
        });
        assert_final(&env, case, client, state);
    }
}

async fn run_step(env: &Env, client: &Client, position: usize, step: &ScenarioStep) {
    let tag = format!("[{}] step {position} ({})", client.name, step.op);
    match step.op.as_str() {
        "write" => {
            let content = if step.source.is_empty() {
                step.content.clone().into_bytes()
            } else {
                fs::read(fixture_path(&env.fixture_base, &step.source)).expect("read step source")
            };
            write_file(
                &client.data_path,
                &step.path,
                &content,
                BASE_SECONDS + step.minutes * 60,
            );
        }
        "apply_dir" => {
            assert!(
                !step.source_dir.is_empty(),
                "{tag}: apply_dir needs sourceDir"
            );
            let source = fixture_path(&env.fixture_base, &step.source_dir);
            copy_dir(&source, &client.data_path);
            touch_dir(&client.data_path, BASE_SECONDS + step.minutes * 60);
        }
        "remove" => remove_file(&client.data_path, &step.path),
        "remove_cloud_latest" => remove_cloud_latest(env),
        "assert_cloud_latest" => assert_cloud_latest(env),
        "index" => {
            let memo = if step.memo.is_empty() {
                "sync scenario index"
            } else {
                &step.memo
            };
            client
                .repo
                .index(memo, IndexOptions::default())
                .await
                .expect("index");
        }
        "sync" => {
            let outcome = client
                .repo
                .sync(SyncOptions::default())
                .await
                .expect("sync");
            assert_want(&tag, &outcome, step.want.as_ref());
        }
        "sync_download" => {
            let outcome = client
                .repo
                .sync_download("[Download]")
                .await
                .expect("sync download");
            assert_want(&tag, &outcome, step.want.as_ref());
        }
        "sync_upload" => {
            let outcome = client
                .repo
                .sync_upload("[Upload]")
                .await
                .expect("sync upload");
            assert_want(&tag, &outcome, step.want.as_ref());
        }
        "sync_merge" => {
            let hooks = SyncHooks {
                content_merger: Some(Arc::new(CloudWinsMerger)),
                conflict_resolver: None,
            };
            let outcome = client
                .repo
                .sync_with_hooks(SyncOptions::default(), hooks)
                .await
                .expect("sync with merge");
            assert_want(&tag, &outcome, step.want.as_ref());
        }
        "assert" => assert_content(&client.data_path, &step.path, step.content.as_bytes(), &tag),
        "assert_history" => assert_history(client, &step.path, step.content.as_bytes(), &tag),
        "assert_missing" => assert_missing(&client.data_path, &step.path, &tag),
        other => panic!("{tag}: unknown op [{other}]"),
    }
}

fn assert_want(tag: &str, outcome: &SyncOutcome, want: Option<&Expectation>) {
    let Some(want) = want else {
        return;
    };
    assert_eq!(outcome.upserts.len(), want.upserts, "{tag}: upserts");
    assert_eq!(outcome.removes.len(), want.removes, "{tag}: removes");
    assert_eq!(outcome.conflict_count(), want.conflicts, "{tag}: conflicts");
    if let Some(copies) = want.conflict_copies {
        assert_eq!(outcome.conflicts.len(), copies, "{tag}: conflict copies");
    }
    if !want.conflict_types.is_empty() {
        assert_eq!(
            outcome.conflict_details.len(),
            want.conflict_types.len(),
            "{tag}: conflict type count"
        );
        for (detail, wanted) in outcome.conflict_details.iter().zip(&want.conflict_types) {
            assert_eq!(
                detail.conflict_type.as_str(),
                wanted,
                "{tag}: conflict type for {}",
                detail.path.as_str()
            );
        }
    }
    if !want.winners.is_empty() {
        assert_eq!(
            outcome.conflict_details.len(),
            want.winners.len(),
            "{tag}: conflict winner count"
        );
        for (detail, wanted) in outcome.conflict_details.iter().zip(&want.winners) {
            assert_eq!(
                detail.winner.as_str(),
                wanted,
                "{tag}: conflict winner for {}",
                detail.path.as_str()
            );
        }
    }
    let conflict_paths: Vec<String> = outcome
        .conflict_paths()
        .iter()
        .map(|path| path.as_str().to_owned())
        .collect();
    assert_paths(tag, "conflict", &conflict_paths, &want.conflict_paths);
    let history_paths: Vec<String> = outcome
        .history_paths
        .iter()
        .map(|path| path.as_str().to_owned())
        .collect();
    assert_paths(tag, "history", &history_paths, &want.history_paths);
}

fn assert_paths(tag: &str, kind: &str, got: &[String], want: &[String]) {
    if want.is_empty() {
        return;
    }
    assert_eq!(got, want, "{tag}: {kind} paths");
}

fn assert_final(env: &Env, case: &ScenarioCase, client: &Client, state: &ClientState) {
    let tag = format!("case [{}] final [{}]", case.name, client.name);
    for (path, content) in &state.files {
        assert_content(&client.data_path, path, content.as_bytes(), &tag);
    }
    for (path, source) in &state.sources {
        let content = fs::read(fixture_path(&env.fixture_base, source))
            .unwrap_or_else(|error| panic!("{tag}: read final source [{source}]: {error}"));
        assert_content(&client.data_path, path, &content, &tag);
    }
    for path in &state.missing {
        assert_missing(&client.data_path, path, &tag);
    }
}

fn assert_content(data_path: &Path, rel_path: &str, want: &[u8], tag: &str) {
    let rel = RelPath::parse(rel_path).expect("valid workspace path");
    let path = data_path.join(rel.to_relative_path());
    let got = fs::read(&path).unwrap_or_else(|error| panic!("{tag}: read [{rel_path}]: {error}"));
    assert_eq!(got.as_slice(), want, "{tag}: content of [{rel_path}]");
}

fn assert_missing(data_path: &Path, rel_path: &str, tag: &str) {
    let rel = RelPath::parse(rel_path).expect("valid workspace path");
    let path = data_path.join(rel.to_relative_path());
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => panic!("{tag}: stat [{rel_path}]: {error}"),
        Ok(_) => panic!("{tag}: expected [{rel_path}] to be missing"),
    }
}

fn assert_history(client: &Client, rel_path: &str, want: &[u8], tag: &str) {
    let rel = RelPath::parse(rel_path).expect("valid workspace path");
    let mut matches = Vec::new();
    for entry in fs::read_dir(&client.history_path).expect("read history dir") {
        let entry = entry.expect("read history entry");
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !entry.file_type().expect("history entry type").is_dir() || !name.ends_with("-sync") {
            continue;
        }
        let candidate = entry.path().join(rel.to_relative_path());
        if candidate.is_file() {
            matches.push(candidate);
        }
    }
    assert_eq!(
        matches.len(),
        1,
        "{tag}: expected one history file for [{rel_path}], got {}",
        matches.len()
    );
    let got = fs::read(&matches[0]).expect("read history file");
    assert_eq!(
        got.as_slice(),
        want,
        "{tag}: history content of [{rel_path}]"
    );
}

fn remove_file(data_path: &Path, rel_path: &str) {
    let rel = RelPath::parse(rel_path).expect("valid workspace path");
    let path = data_path.join(rel.to_relative_path());
    match fs::remove_file(&path) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => panic!("remove [{rel_path}]: {error}"),
    }
}

fn remove_cloud_latest(env: &Env) {
    let path = env.cloud_latest();
    match fs::remove_file(&path) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => panic!("remove cloud latest: {error}"),
    }
}

fn assert_cloud_latest(env: &Env) {
    let path = env.cloud_latest();
    fs::metadata(&path)
        .unwrap_or_else(|error| panic!("stat cloud latest [{}]: {error}", path.display()));
}

fn write_file(data_path: &Path, rel_path: &str, content: &[u8], seconds: i64) {
    let rel = RelPath::parse(rel_path).expect("valid workspace path");
    let path = data_path.join(rel.to_relative_path());
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create file parent");
    }
    fs::write(&path, content).expect("write workspace file");
    set_mtime(&path, seconds);
}

fn set_mtime(path: &Path, seconds: i64) {
    let time = if seconds >= 0 {
        UNIX_EPOCH + Duration::from_secs(u64::try_from(seconds).expect("non-negative time"))
    } else {
        UNIX_EPOCH - Duration::from_secs(seconds.unsigned_abs())
    };
    let file = fs::OpenOptions::new()
        .write(true)
        .open(path)
        .expect("open file for mtime");
    file.set_times(fs::FileTimes::new().set_modified(time))
        .expect("set mtime");
}

fn touch_dir(dir: &Path, seconds: i64) {
    for file in walk_files(dir) {
        set_mtime(&file, seconds);
    }
}

fn walk_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(current) = pending.pop() {
        for entry in fs::read_dir(&current).expect("walk dir") {
            let entry = entry.expect("walk entry");
            let file_type = entry.file_type().expect("walk entry type");
            if file_type.is_dir() {
                pending.push(entry.path());
            } else if file_type.is_file() {
                files.push(entry.path());
            }
        }
    }
    files.sort();
    files
}

fn copy_dir(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).expect("create copy target");
    for entry in fs::read_dir(src).expect("read copy source") {
        let entry = entry.expect("copy entry");
        let target = dst.join(entry.file_name());
        let file_type = entry.file_type().expect("copy entry type");
        if file_type.is_dir() {
            copy_dir(&entry.path(), &target);
        } else if file_type.is_file() {
            copy_file(&entry.path(), &target);
        }
    }
}

fn copy_file(src: &Path, dst: &Path) {
    fs::copy(src, dst).expect("copy file");
    let modified = fs::metadata(src)
        .and_then(|metadata| metadata.modified())
        .expect("read source mtime");
    let file = fs::OpenOptions::new()
        .write(true)
        .open(dst)
        .expect("open copy for mtime");
    file.set_times(fs::FileTimes::new().set_modified(modified))
        .expect("set copy mtime");
}

fn fixture_path(base_dir: &Path, rel_path: &str) -> PathBuf {
    let rel = RelPath::parse(rel_path).expect("valid fixture path");
    base_dir.join(rel.to_relative_path())
}

/// Root of the scenario testdata tree.
pub fn testdata_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("scenarios")
        .join("testdata")
}

/// Loads every case in one group.
pub fn load_group(group: &str) -> Vec<ScenarioCase> {
    let base = testdata_root().join(group);
    let path = base.join("config.json");
    let data = fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read [{}]: {error}", path.display()));
    let mut cases: Vec<ScenarioCase> = if data.trim_start().starts_with('[') {
        serde_json::from_str(&data)
            .unwrap_or_else(|error| panic!("parse [{}]: {error}", path.display()))
    } else {
        vec![
            serde_json::from_str(&data)
                .unwrap_or_else(|error| panic!("parse [{}]: {error}", path.display())),
        ]
    };
    for case in &mut cases {
        assert!(
            !case.name.is_empty(),
            "case in [{}] has empty name",
            path.display()
        );
        case.base_dir = base.clone();
    }
    cases
}

fn available_groups() -> Vec<String> {
    let mut groups = Vec::new();
    for entry in fs::read_dir(testdata_root()).expect("read testdata root") {
        let entry = entry.expect("read testdata entry");
        if entry.file_type().expect("testdata entry type").is_dir()
            && entry.path().join("config.json").is_file()
        {
            groups.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    groups.sort();
    groups
}

/// Asserts that every JSON case is declared exactly once as a test, and that
/// every declared test names an existing case.
pub fn assert_declared_cases(declared: &[(&str, &str)]) {
    let mut actual = Vec::new();
    for group in available_groups() {
        for case in load_group(&group) {
            actual.push((group.clone(), case.name));
        }
    }
    for (group, name) in &actual {
        let count = declared
            .iter()
            .filter(|(declared_group, declared_name)| {
                declared_group == group && declared_name == name
            })
            .count();
        assert_eq!(
            count, 1,
            "case [{group}/{name}] must be declared exactly once"
        );
    }
    for (group, name) in declared {
        assert!(
            actual
                .iter()
                .any(|(actual_group, actual_name)| actual_group == group && actual_name == name),
            "declared case [{group}/{name}] does not exist"
        );
    }
}
