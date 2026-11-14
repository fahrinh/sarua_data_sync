#![no_main]

use libfuzzer_sys::fuzz_target;
use sarua_data_sync::model::FileManifest;

fuzz_target!(|data: &[u8]| {
    if let Ok(manifest) = ciborium::de::from_reader::<FileManifest, _>(data) {
        let _ = manifest.validate();
        let _ = manifest.id();
    }
});
