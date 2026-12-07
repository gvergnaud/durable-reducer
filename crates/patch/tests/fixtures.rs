//! The cases of `tests/fixtures/patch-fixtures.json`, made by the dashboard's patch.ts
//! (`tools/patch-fixtures`): Rust makes the same patch as TS, and reaches the same state.

use durable_patch::{applied, diff, Op};
use serde_json::Value;

fn fixtures() -> Value {
    serde_json::from_str(include_str!("fixtures/patch-fixtures.json")).expect("fixtures")
}

fn ops(value: &Value) -> Vec<Op> {
    serde_json::from_value(value.clone()).expect("ops")
}

#[test]
fn diff_makes_the_patch_ts_makes() {
    let fixtures = fixtures();
    let cases = fixtures["diff"].as_array().unwrap();
    assert!(cases.len() > 600);
    let mut wrong = Vec::new();
    for case in cases {
        let made = diff(&case["old"], &case["new"]);
        let expected = ops(&case["patch"]);
        if made != expected {
            wrong.push(format!(
                "{}: made {}\n  ts {}",
                case["name"],
                serde_json::to_string(&made).unwrap(),
                serde_json::to_string(&expected).unwrap()
            ));
        }
    }
    assert!(wrong.is_empty(), "{} of {} differ:\n{}", wrong.len(), cases.len(), wrong.join("\n"));
}

#[test]
fn a_patch_serializes_as_patch_ts_writes_it() {
    let fixtures = fixtures();
    for case in fixtures["diff"].as_array().unwrap() {
        let made = serde_json::to_string(&diff(&case["old"], &case["new"])).unwrap();
        assert_eq!(made, serde_json::to_string(&case["patch"]).unwrap(), "{}", case["name"]);
    }
}

#[test]
fn apply_reaches_the_state_ts_reaches() {
    let fixtures = fixtures();
    for section in ["diff", "apply"] {
        for case in fixtures[section].as_array().unwrap() {
            let state = applied(&case["old"], &ops(&case["patch"])).unwrap_or_else(|e| panic!("{}: {e}", case["name"]));
            assert_eq!(state, case["applied"], "{}", case["name"]);
        }
    }
}

#[test]
fn a_diff_applied_gives_the_new_state() {
    let fixtures = fixtures();
    let mut ts_misses = 0;
    for case in fixtures["diff"].as_array().unwrap() {
        let state = applied(&case["old"], &diff(&case["old"], &case["new"])).unwrap();
        // patch.ts's own quirks, kept: a replace of the root key "" (path "/") replaces the
        // root, and an object root that becomes an array (or the reverse) is replaced, then
        // its items added again. TS misses the new state there too.
        if case["applied"] != case["new"] {
            ts_misses += 1;
            continue;
        }
        assert_eq!(state, case["new"], "{}", case["name"]);
    }
    assert!(ts_misses < 30, "{ts_misses} cases where patch.ts misses the new state");
}

#[test]
fn a_failed_test_leaves_the_state_as_it_was() {
    let state = serde_json::json!({"a": 1, "b": [1]});
    let patch = ops(&serde_json::json!([
        {"op": "add", "path": "/b/-", "value": 2},
        {"op": "test", "path": "/a", "value": 2},
    ]));
    let error = applied(&state, &patch).unwrap_err();
    assert_eq!(error.index, 1);
    assert_eq!(state, serde_json::json!({"a": 1, "b": [1]}));
}

#[test]
fn numbers_compare_as_javascript_numbers() {
    let old = serde_json::json!({"a": 1, "b": [2.0]});
    let new = serde_json::json!({"a": 1.0, "b": [2]});
    assert!(diff(&old, &new).is_empty());
    let test = ops(&serde_json::json!([{"op": "test", "path": "/b", "value": [2.0]}]));
    assert!(applied(&new, &test).is_ok());
}

#[test]
fn size_change_matches_the_applied_state_when_it_can_tell() {
    use durable_patch::{json_len, size_change};
    let fixtures = fixtures();
    let (mut told, mut total) = (0, 0);
    for section in ["diff", "apply"] {
        for case in fixtures[section].as_array().unwrap() {
            total += 1;
            let ops = ops(&case["patch"]);
            let before = json_len(&case["old"]);
            if let Some(change) = size_change(&case["old"], before, &ops) {
                told += 1;
                let after = json_len(&applied(&case["old"], &ops).unwrap());
                assert_eq!(before as i64 + change, after as i64, "{}", case["name"]);
            }
        }
    }
    // A diff's patch reads only what it did not change, but for the mixed-root quirk.
    assert!(told * 10 > total * 8, "size told for {told} of {total}");
}

#[test]
fn apply_owned_reaches_the_state_apply_reaches() {
    let fixtures = fixtures();
    for section in ["diff", "apply"] {
        for case in fixtures[section].as_array().unwrap() {
            let mut state = case["old"].clone();
            durable_patch::apply_owned(&mut state, ops(&case["patch"])).unwrap();
            assert_eq!(state, case["applied"], "{}", case["name"]);
        }
    }
    let mut state = serde_json::json!({"a": [1]});
    let error = durable_patch::apply_owned(&mut state, ops(&serde_json::json!([{"op": "replace", "path": "/a/5", "value": 1}])))
        .unwrap_err();
    assert_eq!((error.op, error.path.as_str()), ("replace", "/a/5"));
}
