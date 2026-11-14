#[cfg(feature = "cli")]
#[test]
fn cli_prints_help() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_sarua-sync"))
        .arg("--help")
        .output()
        .expect("run sarua-sync");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Sarua data snapshot and sync tool"));
    assert!(stdout.contains("sync"));
}
