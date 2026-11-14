#![no_main]

use libfuzzer_sys::fuzz_target;
use sarua_data_sync::fsutil::RelPath;

fuzz_target!(|data: &[u8]| {
    let value = String::from_utf8_lossy(data);
    if let Ok(path) = RelPath::parse(&value) {
        let canonical = path.as_str();
        assert!(canonical.starts_with('/'));
        assert!(!canonical.contains("/../"));
        assert!(!canonical.contains("/./"));
        assert!(!canonical.contains("//"));
    }
});
