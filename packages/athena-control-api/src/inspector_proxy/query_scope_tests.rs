use super::*;

#[test]
fn empty_target_is_an_allowed_empty_subset() {
    let session = [Uuid::new_v4(), Uuid::new_v4()];
    assert!(query_run_scope_allowed(&session, &[]));
}

#[test]
fn subset_targets_are_allowed() {
    let a = Uuid::new_v4();
    let b = Uuid::new_v4();
    assert!(query_run_scope_allowed(&[a, b], &[a]));
    assert!(query_run_scope_allowed(&[a, b], &[a, b]));
}

#[test]
fn a_target_outside_the_session_is_rejected() {
    let a = Uuid::new_v4();
    let outsider = Uuid::new_v4();
    assert!(!query_run_scope_allowed(&[a], &[outsider]));
    assert!(!query_run_scope_allowed(&[a], &[a, outsider]));
}

#[test]
fn inspector_admission_preserves_policy_faults() {
    let denied = store_response(StoreError::Forbidden("denied".to_string()));
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);

    let fault = store_response(StoreError::Internal("evaluator failed".to_string()));
    assert_eq!(fault.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

#[test]
fn only_canonical_queries_admit() {
    assert!(is_canonical_inspector_query("get_run_profile"));
    assert!(is_canonical_inspector_query("query_events"));
    assert!(is_canonical_inspector_query("list_metric_series"));
    assert!(is_canonical_inspector_query("read_metric_points"));
    assert!(is_canonical_inspector_query("search_artifacts"));
    assert!(!is_canonical_inspector_query("latest_artifacts"));
    assert!(!is_canonical_inspector_query("drop_table"));
    assert!(!is_canonical_inspector_query(""));
    assert_eq!(
        inspector_query_action("query_events"),
        Some(athena_core_control::LabAction::ViewRuns)
    );
    assert_eq!(
        inspector_query_action("search_artifacts"),
        Some(athena_core_control::LabAction::ViewArtifacts)
    );
    assert_eq!(
        inspector_query_action("get_run_profile"),
        Some(athena_core_control::LabAction::ViewRuns)
    );
}

#[test]
fn inspector_artifact_search_params_match_the_public_bridge_filter() {
    let run_id = Uuid::new_v4();
    let params: SearchArtifactsParams = serde_json::from_value(serde_json::json!({
        "run_ids": [run_id],
        "node_id": "evaluate",
        "tags": ["final"],
        "name_pattern": "summary",
        "mime_type": "application/json",
        "limit": 1000,
        "cursor": "opaque"
    }))
    .expect("the public bridge artifact filter must remain server-admissible");

    assert_eq!(params._run_ids, vec![run_id]);
    assert_eq!(params.node_id.as_deref(), Some("evaluate"));
    assert_eq!(params.tags, ["final"]);
    assert_eq!(params.name_pattern.as_deref(), Some("summary"));
    assert_eq!(params.mime_type.as_deref(), Some("application/json"));
    assert_eq!(params.limit, 1000);
    assert_eq!(params.cursor.as_deref(), Some("opaque"));
}

#[test]
fn query_run_ids_are_strict_and_distinguish_omitted_from_empty() {
    let run_id = Uuid::new_v4();
    assert_eq!(
        parse_inspector_query_run_ids(&serde_json::json!({})),
        Ok(None)
    );
    assert_eq!(
        parse_inspector_query_run_ids(&serde_json::json!({ "run_ids": [] })),
        Ok(Some(Vec::new()))
    );
    assert_eq!(
        parse_inspector_query_run_ids(&serde_json::json!({ "run_ids": [run_id.to_string()] })),
        Ok(Some(vec![run_id]))
    );
    assert_eq!(
        parse_inspector_query_run_ids(
            &serde_json::json!({ "run_ids": [run_id.to_string(), run_id.to_string()] })
        ),
        Ok(Some(vec![run_id]))
    );
    assert!(parse_inspector_query_run_ids(
        &serde_json::json!({ "run_ids": [run_id.to_string(), "not-a-uuid"] })
    )
    .is_err());
    assert!(parse_inspector_query_run_ids(&serde_json::json!({ "run_ids": null })).is_err());
}

#[derive(Debug, thiserror::Error)]
#[error("opaque storage failure")]
struct InspectorDatabaseFailure(&'static str);

impl sqlx::error::DatabaseError for InspectorDatabaseFailure {
    fn message(&self) -> &str {
        "opaque storage failure"
    }
    fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
        Some(self.0.into())
    }
    fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        self
    }
    fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
        self
    }
    fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
        self
    }
    fn kind(&self) -> sqlx::error::ErrorKind {
        sqlx::error::ErrorKind::Other
    }
}

#[tokio::test]
async fn inspector_reads_preserve_transient_storage_failures_without_reclassifying_denials() {
    let database = |code| {
        StoreError::Database(sqlx::Error::Database(Box::new(InspectorDatabaseFailure(
            code,
        ))))
    };
    for (error, expected_status, expected_retryable) in [
        (
            sqlx::Error::PoolTimedOut.into(),
            StatusCode::SERVICE_UNAVAILABLE,
            true,
        ),
        (database("40P01"), StatusCode::SERVICE_UNAVAILABLE, true),
        (database("40001"), StatusCode::SERVICE_UNAVAILABLE, true),
        (database("08006"), StatusCode::SERVICE_UNAVAILABLE, true),
        (database("23505"), StatusCode::INTERNAL_SERVER_ERROR, false),
        (
            StoreError::Forbidden("denied".into()),
            StatusCode::FORBIDDEN,
            false,
        ),
        (
            StoreError::Internal("pool timed out; 40P01".into()),
            StatusCode::INTERNAL_SERVER_ERROR,
            false,
        ),
    ] {
        let response = store_response(error);
        assert_eq!(response.status(), expected_status);
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["failure"]["retryable"], expected_retryable);
        assert_eq!(body["failure"]["certainty"], "known");
    }
}

#[test]
fn unified_artifact_query_accepts_canonical_selectors_and_rejects_ambiguous_shapes() {
    let params: SearchArtifactsParams = serde_json::from_value(serde_json::json!({
        "selection": "latest_per_run", "target": {"node": "sweep.*"}
    }))
    .unwrap();
    assert_eq!(params.selection, ArtifactSelection::LatestPerRun);
    assert!(params.target.unwrap().matches("sweep[3]/train", None));
    for invalid in [
        serde_json::json!({"selection": "newest"}),
        serde_json::json!({"target": {"node": "["}}),
        serde_json::json!({"target": {"node": "train", "block": {"repo_url": "x", "block_key": "a:b"}}}),
    ] {
        assert!(serde_json::from_value::<SearchArtifactsParams>(invalid).is_err());
    }
}
