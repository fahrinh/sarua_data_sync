use sarua_data_sync::fsutil::{RelPath, detect_case_collisions, resolve_under};

#[test]
fn rejects_traversal_and_platform_ambiguous_paths() {
    for value in [
        "",
        "/",
        "/../etc/passwd",
        "/a/../../b",
        "/a/./b",
        "/a//b",
        "/a\\..\\b",
        "/C:/Windows/System32",
        "/a:b",
        "/CON",
        "/con.txt",
        "/a/NUL",
        "/a/trailing.",
        "/a/trailing ",
        "/a/\0b",
    ] {
        assert!(RelPath::parse(value).is_err(), "accepted {value:?}");
    }
}

#[test]
fn accepts_normal_paths() {
    for value in [
        "a",
        "/a",
        "a/b.txt",
        "/notes/2026/November/a.md",
        "/.siyuan/syncignore",
        "/a/b-c_d.e",
    ] {
        let path = RelPath::parse(value).unwrap();
        assert!(path.as_str().starts_with('/'));
    }
}

#[test]
fn rejects_case_collisions() {
    let paths = [
        RelPath::parse("/notes/A.md").unwrap(),
        RelPath::parse("/notes/a.md").unwrap(),
    ];
    assert!(detect_case_collisions(&paths).is_err());
}

#[cfg(unix)]
#[test]
fn rejects_symlink_escape() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    symlink(outside.path(), root.path().join("link")).unwrap();

    let path = RelPath::parse("/link/escape.txt").unwrap();
    assert!(resolve_under(root.path(), &path).is_err());
}

#[test]
fn resolves_contained_paths() {
    let root = tempfile::tempdir().unwrap();
    let path = RelPath::parse("/notes/a.md").unwrap();
    let resolved = resolve_under(root.path(), &path).unwrap();
    assert!(resolved.starts_with(root.path().canonicalize().unwrap()));
}
