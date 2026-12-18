use athena_core_control::{gate_predicate_display, GatePredicate};
use serde_json::Value;

#[test]
fn projects_typed_references_through_nested_display_nodes() {
    let fixture: Value = serde_json::from_str(include_str!(
        "fixtures/gate_predicate_references_display.json"
    ))
    .unwrap();
    let predicate = GatePredicate::from_value(fixture["predicate"].clone()).unwrap();
    assert_eq!(
        serde_json::to_value(gate_predicate_display(&predicate)).unwrap(),
        fixture["display"]
    );
}
