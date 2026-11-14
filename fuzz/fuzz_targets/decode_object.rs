#![no_main]

use libfuzzer_sys::fuzz_target;
use sarua_data_sync::options::RepoKey;
use sarua_data_sync::store::codec::{Codec, ObjectKind};

fuzz_target!(|data: &[u8]| {
    let codec = Codec::new(RepoKey::from_bytes([0x5A; 32]));
    let _ = codec.decode(ObjectKind::Chunk, data);
    let _ = codec.decode(ObjectKind::File, data);
    let _ = codec.decode(ObjectKind::Index, data);
});
