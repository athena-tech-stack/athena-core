use super::validate_session_tool_output;
use serde_json::{json, Value};

fn point() -> Value {
    json!({
        "event_id": "9007199254740993", "run_sequence": "9",
        "execution_attempt_id": "c528bf78-8717-40dd-9c4e-682878819b38",
        "value": 0.25, "step": 2.5, "created_at": "2026-11-20T00:00:00Z",
    })
}

fn series() -> Value {
    json!({"run_id": "e9dce38c-cfca-4345-8b6e-7c0aee417d33", "node_id": null, "name": "Train/Loss_v2.0-avg"})
}

fn page(point: Value) -> Value {
    json!({
        "series": series(), "points": [point], "snapshot_upper_sequence": "12",
        "source_point_count": 1, "sampled": false, "has_more": false, "next_cursor": null,
    })
}

fn listed(point: Value) -> Value {
    json!({"series": [{"key": series(), "point_count": 1, "first": point, "latest": point}], "next_cursor": null})
}

#[test]
fn observe_outputs_require_numeric_points_and_complete_series() {
    let mut point = point();
    for step in [json!(2.5), Value::Null] {
        point["step"] = step;
        for output in [page(point.clone()), listed(point.clone())] {
            validate_session_tool_output("athena_observe", &output).unwrap();
        }
    }
    for field in [
        "event_id",
        "run_sequence",
        "execution_attempt_id",
        "value",
        "step",
        "created_at",
    ] {
        let mut malformed = point.clone();
        malformed.as_object_mut().unwrap().remove(field);
        for output in [page(malformed.clone()), listed(malformed.clone())] {
            assert!(
                validate_session_tool_output("athena_observe", &output).is_err(),
                "missing {field}"
            );
        }
    }
    for (field, value) in [
        ("value", json!("0.25")),
        ("value", json!(true)),
        ("value", Value::Null),
        ("value", json!({"scalar": 0.25})),
        ("step", json!("2.5")),
        ("step", json!([])),
        ("labels", json!({})),
        ("event_id", json!(9007199254740993_u64)),
        ("run_sequence", json!("-1")),
        ("created_at", json!("yesterday")),
        ("execution_attempt_id", json!("invalid")),
    ] {
        let mut malformed = point.clone();
        malformed[field] = value;
        for output in [page(malformed.clone()), listed(malformed.clone())] {
            assert!(
                validate_session_tool_output("athena_observe", &output).is_err(),
                "{field}: {malformed}"
            );
        }
    }
    for (pointer, invalid) in [
        ("/series/0/key", json!({})),
        ("/series/0/first", Value::Null),
        ("/series/0/latest", Value::Null),
        ("/series/0/point_count", json!(0)),
    ] {
        let mut output = listed(point.clone());
        *output.pointer_mut(pointer).unwrap() = invalid;
        assert!(
            validate_session_tool_output("athena_observe", &output).is_err(),
            "{pointer}"
        );
    }
}

#[test]
fn observe_outputs_preserve_empty_pages_and_pagination() {
    let mut output = page(point());
    output["points"] = json!([]);
    output["source_point_count"] = json!(0);
    output["snapshot_upper_sequence"] = json!("0");
    for sampled in [false, true] {
        output["sampled"] = json!(sampled);
        validate_session_tool_output("athena_observe", &output).unwrap();
    }
    validate_session_tool_output(
        "athena_observe",
        &json!({"series": [], "next_cursor": null}),
    )
    .unwrap();
    output = page(point());
    output["has_more"] = json!(true);
    output["next_cursor"] = json!("opaque-signed-cursor");
    validate_session_tool_output("athena_observe", &output).unwrap();
    output["series"]["name"] = json!("Train Loss");
    assert!(validate_session_tool_output("athena_observe", &output).is_err());
}
