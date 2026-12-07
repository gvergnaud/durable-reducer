//! Any state and any patch operations (the patch.ts format), as JSON:
//! applying returns Ok or a typed error, never panics (indexes past the end,
//! moves into themselves, paths through scalars), and the size change read
//! from the old state, when it tells, is the applied state's.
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
    let patch = StatePatch { schema: 1, ops };
    let before = durable_engine::json_len(&state);
    let change = patch.size_change(&state, before);
    if patch.apply(&mut state).is_ok() {
        if let Some(change) = change {
            assert_eq!(before as i64 + change, durable_engine::json_len(&state) as i64);
        }
    }
});
