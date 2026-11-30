#[cfg(feature = "cli")]
mod cli {
    use std::fs;
    use std::path::Path;
    use std::process::{Command, Output};

    fn run(arguments: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_sarua-sync"))
            .args(arguments)
            .output()
            .expect("run sarua-sync")
    }

    fn success(arguments: &[&str]) -> String {
        let output = run(arguments);
        assert!(
            output.status.success(),
            "command failed: {}\nstdout: {}\nstderr: {}",
            arguments.join(" "),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    fn repo_arguments<'a>(data: &'a Path, repo: &'a Path, key: &'a Path) -> Vec<&'a str> {
        let data = data.to_str().unwrap();
        let repo = repo.to_str().unwrap();
        let key = key.to_str().unwrap();
        vec!["--data", data, "--repo", repo, "--key", key]
    }

    #[test]
    fn cli_prints_help() {
        let output = run(&["--help"]);
        assert!(output.status.success());
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("Sarua data snapshot and sync tool"));
        assert!(stdout.contains("sync"));
        assert!(stdout.contains("asset"));
    }

    #[test]
    fn cli_snapshot_tag_and_asset_smoke() {
        let root = tempfile::tempdir().unwrap();
        let key = root.path().join("sarua.key");
        success(&["keygen", "--out", key.to_str().unwrap()]);

        let data = root.path().join("data");
        let repo = root.path().join("repo");
        let state = root.path().join("asset-state.cbor");
        fs::create_dir_all(data.join("notes")).unwrap();
        fs::write(data.join("notes/a.md"), b"hello cli").unwrap();

        let mut arguments = vec!["init"];
        arguments.extend(repo_arguments(&data, &repo, &key));
        success(&arguments);

        let mut arguments = vec!["index", "--json", "--memo", "first"];
        arguments.extend(repo_arguments(&data, &repo, &key));
        let indexed: serde_json::Value = serde_json::from_str(&success(&arguments)).unwrap();
        let id = indexed["id"].as_str().unwrap().to_owned();
        assert_eq!(indexed["created"], true);

        let mut arguments = vec!["snapshot", "list", "--json"];
        arguments.extend(repo_arguments(&data, &repo, &key));
        let listing: serde_json::Value = serde_json::from_str(&success(&arguments)).unwrap();
        assert_eq!(listing["total"], 1);

        let mut arguments = vec!["tag", "add", &id, "v1"];
        arguments.extend(repo_arguments(&data, &repo, &key));
        success(&arguments);
        let mut arguments = vec!["tag", "list", "--json"];
        arguments.extend(repo_arguments(&data, &repo, &key));
        let tags: serde_json::Value = serde_json::from_str(&success(&arguments)).unwrap();
        assert_eq!(tags[0]["tag"], "v1");

        let mut arguments = vec!["checkout", "v1"];
        arguments.extend(repo_arguments(&data, &repo, &key));
        success(&arguments);
        assert_eq!(fs::read(data.join("notes/a.md")).unwrap(), b"hello cli");

        let mut arguments = vec![
            "asset",
            "configure",
            "--state",
            state.to_str().unwrap(),
            "--scope",
            "test",
            "--on-demand",
        ];
        arguments.extend(repo_arguments(&data, &repo, &key));
        success(&arguments);
        let mut arguments = vec!["asset", "list", "--json"];
        arguments.extend(repo_arguments(&data, &repo, &key));
        let assets: serde_json::Value = serde_json::from_str(&success(&arguments)).unwrap();
        assert_eq!(assets.as_array().unwrap().len(), 0);
        let mut arguments = vec!["asset", "clear"];
        arguments.extend(repo_arguments(&data, &repo, &key));
        success(&arguments);

        let status: serde_json::Value =
            serde_json::from_str(&success(&["lan", "status", "--json"])).unwrap();
        assert!(status["lan_enabled"].is_boolean());
    }

    #[test]
    fn cli_sync_through_local_cloud() {
        let root = tempfile::tempdir().unwrap();
        let key = root.path().join("sarua.key");
        success(&["keygen", "--out", key.to_str().unwrap()]);
        let cloud = root.path().join("cloud");
        let cloud = cloud.to_str().unwrap();

        for name in ["a", "b"] {
            let data = root.path().join(name).join("data");
            let repo = root.path().join(name).join("repo");
            fs::create_dir_all(&data).unwrap();
            if name == "a" {
                fs::write(data.join("a.txt"), "from a").unwrap();
            }
            let mut arguments = vec!["init"];
            arguments.extend(repo_arguments(&data, &repo, &key));
            success(&arguments);
            if name == "a" {
                let mut arguments = vec!["index", "--memo", name];
                arguments.extend(repo_arguments(&data, &repo, &key));
                success(&arguments);
            }
            let mut arguments = vec!["sync", "--cloud", cloud, "--cloud-repo", "shared"];
            arguments.extend(repo_arguments(&data, &repo, &key));
            success(&arguments);
        }
        let data_a = root.path().join("a/data/a.txt");
        let data_b = root.path().join("b/data/a.txt");
        assert_eq!(fs::read(&data_b).unwrap(), b"from a");
        assert_eq!(fs::read(&data_a).unwrap(), b"from a");
    }
}
