use super::{
    browser_run_control_state_response, browser_run_detail_base_response, parse_bulk_run_ids,
    projections, require_node_ids, run_inspect_payload, session_tool_list_scope, NodeIdsBody,
};
use athena_core_control::{PublishedRefSelector, RunLaunchSource, RunStatus};
use athena_core_control_service::store::RunBrowserProjectionRow;
use chrono::{DateTime, Utc};
use serde_json::json;
use uuid::Uuid;

#[test]
fn bulk_delete_validates_the_complete_uuid_set_before_work() {
    let valid = Uuid::new_v4();
    assert_eq!(
        parse_bulk_run_ids(&json!({"run_ids": [valid, Uuid::new_v4()]}))
            .unwrap()
            .len(),
        2
    );
    assert!(parse_bulk_run_ids(&json!({"run_ids": [valid, "not-a-uuid"]})).is_err());
    assert!(parse_bulk_run_ids(&json!({"run_ids": []})).is_err());
    assert!(parse_bulk_run_ids(&json!({"run_ids": vec![Uuid::nil(); 101]})).is_err());
    assert!(parse_bulk_run_ids(&json!({"run_ids": valid})).is_err());
}

#[test]
fn run_list_scope_defaults_to_the_available_grouping_context() {
    let session_id = Some(Uuid::new_v4());

    assert_eq!(session_tool_list_scope(&json!({}), session_id), "session");
    assert_eq!(session_tool_list_scope(&json!({}), None), "all");
    assert_eq!(
        session_tool_list_scope(&json!({"scope": "all"}), session_id),
        "all"
    );
    assert_eq!(
        session_tool_list_scope(&json!({"scope": "session"}), None),
        "session"
    );
}

#[test]
fn release_node_ids_are_a_strict_non_empty_string_list() {
    let valid: NodeIdsBody =
        serde_json::from_value(json!({"node_ids": ["a", "b"]})).expect("valid body");
    assert_eq!(require_node_ids(valid).unwrap(), ["a", "b"]);

    let empty: NodeIdsBody =
        serde_json::from_value(json!({"node_ids": []})).expect("typed empty body");
    assert!(require_node_ids(empty).is_err());
    assert!(serde_json::from_value::<NodeIdsBody>(json!({})).is_err());
    assert!(serde_json::from_value::<NodeIdsBody>(json!({"node_ids": ["a", 2]})).is_err());
    assert!(serde_json::from_value::<NodeIdsBody>(json!({"node_ids": "a"})).is_err());
}

#[test]
fn inspect_http_and_session_tool_share_the_canonical_payload_shape() {
    let run_id = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
    let created_at = DateTime::parse_from_rfc3339("2026-06-26T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let projection = RunBrowserProjectionRow {
        overview: athena_core_control_service::store::RunOverviewProjectionRow {
            summary: athena_core_control_service::store::RunSummaryProjectionRow {
                run_id,
                lab_id: Uuid::parse_str("33333333-2222-4333-8444-555555555555").unwrap(),
                principal_user_id: Some(
                    Uuid::parse_str("44444444-2222-4333-8444-555555555555").unwrap(),
                ),
                principal_display_name: None,
                launch_source: RunLaunchSource::PublishedRef {
                    repo_id: "example.com/repo".to_string(),
                    repo_url: "https://example.com/repo.git".to_string(),
                    requested_ref: PublishedRefSelector::Commit {
                        commit_sha: "abc123".to_string(),
                    },
                    commit_sha: "abc123".to_string(),
                },
                launch_session_id: None,
                name: None,
                run_number: 1,
                workflow_key: "workflows/main.py:main".to_string(),
                status: RunStatus::Running,
                started_at: Some(created_at),
                completed_at: None,
                failure: None,
                created_at,
                node_count: Some(0),
                has_held_nodes: false,
                has_pause_gate: false,
                latest_attempt_statuses: Vec::new(),
            },
            held_nodes: None,
            pause_gate: None,
            pause_review_id: None,
            pause_input_schema: None,
            placement: None,
            attempts: Vec::new(),
        },
        plan: athena_core_control_service::store::RunInspectionPlan {
            execution_plan_id: Some(
                Uuid::parse_str("55555555-2222-4333-8444-555555555555").unwrap(),
            ),
            compiled_plan: Some(
                athena_core_control::workflow_model::executable_test_support::workflow(
                    Default::default(),
                ),
            ),
        },
        experiment_id: Uuid::parse_str("22222222-2222-4333-8444-555555555555").unwrap(),
        attempts: Vec::new(),
        latest_attempts: Vec::new(),
        outputs: Vec::new(),
        compute_pool_names_by_id: Default::default(),
        compute_endpoint_names_by_id: Default::default(),
    };

    let payload = run_inspect_payload(projection.clone(), json!({"nodes": [], "edges": []}), None)
        .unwrap_or_else(|_| panic!("inspect payload"));

    assert_eq!(payload["attempts"], json!([]));
    assert_eq!(payload["execution_attempts"], json!([]));
    assert!(payload["effective_policies_yaml"].as_str().is_some());
    assert!(payload["source_branch_seed_name"].is_null());
    assert_eq!(payload["runtime_child_projections"], json!({}));
    assert!(payload.get("steps").is_none());
    assert!(payload.get("discovery_target").is_none());
    assert_eq!(payload["graph"], json!({"nodes": [], "edges": []}));

    // Exercise real run producers against the generated tool contracts;
    // an empty list or preview alone cannot detect a stale run field.
    for failure in [
        None,
        Some(athena_core_control::Failure::known(
            athena_core_control::FailureKind::FailedPrecondition,
            "preparation_failed",
            "exact diagnostic\nwith detail",
        )),
        Some(
            athena_core_control::Failure::outcome_unknown(
                athena_core_control::FailureKind::Unavailable,
                "command_outcome_ambiguous",
                "Endpoint command outcome is unresolved",
            )
            .retryable(true),
        ),
    ] {
        let mut projection = projection.clone();
        projection.overview.summary.status = if failure.is_some() {
            RunStatus::Failed
        } else {
            RunStatus::Running
        };
        projection.overview.summary.failure = failure.clone();
        let detail =
            serde_json::to_value(browser_run_detail_base_response(projection.clone())).unwrap();
        assert!(detail.get("run_profile").is_some());
        assert!(detail.get("run_profile_yaml").is_some());
        assert_eq!(detail["failure"], serde_json::to_value(&failure).unwrap());
        let receipt =
            projections::session_run_receipt(athena_core_control_service::store::RunReceiptRow {
                run_id: projection.overview.summary.run_id,
                run_number: projection.overview.summary.run_number,
                status: projection.overview.summary.status,
                launch_source: projection.overview.summary.launch_source.clone(),
            });
        assert_eq!(receipt["run_id"], json!(projection.overview.summary.run_id));
        assert_eq!(
            receipt["run_number"],
            json!(projection.overview.summary.run_number)
        );
        assert_eq!(receipt["status"], detail["status"]);
        assert_eq!(receipt["launch_source"], detail["launch_source"]);
        for tool_name in ["athena_run_plan", "athena_run_control"] {
            athena_core_control::validate_session_tool_output(tool_name, &receipt).unwrap();
            assert!(athena_core_control::validate_session_tool_output(tool_name, &detail).is_err());
        }
        let inspect = super::inspection::inspect_run(projection.clone(), &json!({})).unwrap();
        athena_core_control::validate_session_tool_output("athena_run_get", &inspect)
            .expect("granular run inspection output");
        assert_eq!(
            inspect["data"]["failure"],
            serde_json::to_value(&failure).unwrap()
        );
        assert!(inspect["data"].get("error_message").is_none());
        assert!(inspect["data"].get("run_profile").is_none());
        for view in ["graph", "nodes", "plan", "profile"] {
            let page =
                super::inspection::inspect_run(projection.clone(), &json!({"view": view})).unwrap();
            athena_core_control::validate_session_tool_output("athena_run_get", &page)
                .unwrap_or_else(|error| panic!("{view}: {error}"));
        }
        let control = serde_json::to_value(browser_run_control_state_response({
            athena_core_control_service::store::RunControlStateRead {
                run_id: projection.overview.summary.run_id,
                status: projection.overview.summary.status,
                held_nodes: projection.overview.held_nodes.clone(),
                pause_gate: projection.overview.pause_gate.clone(),
                pause_review_id: projection.overview.pause_review_id,
                pause_input_schema: projection.overview.pause_input_schema.clone(),
                has_held_nodes: false,
                has_pause_gate: false,
                latest_attempt_statuses: projection
                    .latest_attempts
                    .iter()
                    .map(|a| a.status)
                    .collect(),
                started_at: projection.overview.summary.started_at,
                completed_at: projection.overview.summary.completed_at,
                failure: projection.overview.summary.failure.clone(),
            }
        }))
        .unwrap();
        let summary = projections::browser_run_summary_response(projection);
        let list = serde_json::to_value(
            projections::browser_run_list_response(vec![summary], 1, 0).unwrap(),
        )
        .unwrap();
        for (tool_name, value) in [("athena_node_control", control), ("athena_run_get", list)] {
            athena_core_control::validate_session_tool_output(tool_name, &value)
                .unwrap_or_else(|error| panic!("{tool_name}: {error}"));
            let mut retired = value.clone();
            let run = if retired.get("runs").is_some() {
                &mut retired["runs"][0]
            } else {
                &mut retired
            };
            assert_eq!(run["failure"], serde_json::to_value(&failure).unwrap());
            run.as_object_mut().unwrap().remove("failure");
            run["error_message"] = json!("retired field");
            assert!(
                athena_core_control::validate_session_tool_output(tool_name, &retired).is_err()
            );
        }
    }
}
