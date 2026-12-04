//! Any state and any patch operations, as JSON: applying returns Ok or a
//! typed error, never panics (out-of-range splices, multi-byte characters,
//! paths through scalars).
#![no_main]

use durable_engine::StatePatch;
use libfuzzer_sys::fuzz_target;
use serde_json::Value;

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let Some((state, ops)) = text.split_once('\n') else {
        return;
    };
    let (Ok(mut state), Ok(ops)) = (serde_json::from_str::<Value>(state), serde_json::from_str(ops)) else {
        return;
    };
    let _ = StatePatch { schema: 1, ops }.apply(&mut state);
});
