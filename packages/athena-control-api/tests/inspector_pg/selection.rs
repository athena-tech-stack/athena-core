use super::*;
use athena_core_control::node_target::NodeTarget;
use athena_core_control_service::store::MetricSeriesListFilter;

#[tokio::test]
async fn query_scopes_distinguish_omitted_empty_and_exact_run_selections() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let attachment = seed_attachment(&pool, &seed).await;
    let auth = AuthConfig::default();
    let (token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.user_id)
            .await
            .unwrap();
    let router = bootstrap_routes(PgCoreControlStore::new(pool), auth, inspector_origin());
    let query = |name: &str, params: serde_json::Value| {
        serde_json::json!({
            "session_key": athena_control_api::inspector_proxy::build_inspector_session_key(attachment, "my_inspector", &[seed.run_a, seed.run_b]),
            "context": { "package_name": "my_inspector", "run_ids": [seed.run_a, seed.run_b] },
            "query_name": name, "params": params,
        })
    };
    for (name, field, base) in [
        ("query_events", "events", serde_json::json!({})),
        ("list_metric_series", "series", serde_json::json!({})),
        ("search_artifacts", "artifacts", serde_json::json!({})),
        (
            "search_artifacts",
            "artifacts",
            serde_json::json!({"selection": "latest_per_run"}),
        ),
    ] {
        let (status, default) =
            post_inspector_query(&router, attachment, &token, query(name, base.clone())).await;
        assert_eq!(status, axum::http::StatusCode::OK, "{name}: {default}");
        assert!(!default[field].as_array().unwrap().is_empty(), "{name}");
        for ids in [
            serde_json::json!([]),
            serde_json::json!([seed.run_a]),
            serde_json::json!([seed.run_b]),
        ] {
            let mut params = base.clone();
            params["run_ids"] = ids.clone();
            let (status, body) =
                post_inspector_query(&router, attachment, &token, query(name, params)).await;
            assert_eq!(status, axum::http::StatusCode::OK, "{name}: {body}");
            let expected = if ids == serde_json::json!([seed.run_a]) {
                default[field].clone()
            } else {
                serde_json::json!([])
            };
            assert_eq!(body[field], expected, "{name}, {ids}");
            if field != "events" {
                assert!(body["next_cursor"].is_null());
            }
        }
        let mut outside = base.clone();
        outside["run_ids"] = serde_json::json!([Uuid::new_v4()]);
        assert_eq!(
            post_inspector_query(&router, attachment, &token, query(name, outside))
                .await
                .0,
            axum::http::StatusCode::FORBIDDEN
        );
        let mut empty = base;
        empty["run_ids"] = serde_json::json!([]);
        assert_eq!(
            post_inspector_query(&router, attachment, "", query(name, empty))
                .await
                .0,
            axum::http::StatusCode::UNAUTHORIZED
        );
    }
}

#[tokio::test]
async fn selectors_use_frozen_identity_and_keep_run_node_pairs_together() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let store = PgCoreControlStore::new(pool);
    // Reuse the canonical producer fixture, without changing the artifact's Run.
    sqlx::query!(
        "UPDATE artifacts SET producer_attempt_id = $1, node_id = 'metrics' WHERE id = $2",
        seed.metric_attempt_id,
        seed.artifact_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    let block: NodeTarget = serde_json::from_value(serde_json::json!({"block": {
        "repo_url": "https://example.com/inspector.git", "block_key": "blocks/metrics.py:metrics"
    }}))
    .unwrap();
    let pattern: NodeTarget =
        serde_json::from_value(serde_json::json!({"node": "metric.*"})).unwrap();
    let a = store
        .resolve_node_target(&[seed.run_a], &block)
        .await
        .unwrap();
    assert_eq!(a, vec![(seed.run_a, "metrics".to_owned())]);
    assert_eq!(
        a,
        store
            .resolve_node_target(&[seed.run_a], &pattern)
            .await
            .unwrap()
    );
    let b = store
        .resolve_node_target(&[seed.run_b], &block)
        .await
        .unwrap();
    let wrong: NodeTarget = serde_json::from_value(serde_json::json!({"block": {
        "repo_url": "https://example.com/other.git", "block_key": "blocks/metrics.py:metrics"
    }}))
    .unwrap();
    let absent = store
        .resolve_node_target(&[seed.run_a], &wrong)
        .await
        .unwrap();
    assert!(absent.is_empty());
    for (selected, expected) in [(&a, 1), (&b, 0), (&absent, 0)] {
        let page = inspector_search_artifacts(
            &store,
            &[seed.run_a, seed.run_b],
            None,
            &[],
            None,
            None,
            1,
            None,
            Some(selected),
        )
        .await
        .unwrap();
        assert_eq!(page.artifacts.len(), expected);
        let latest = inspector_latest_artifacts(
            &store,
            &[seed.run_a, seed.run_b],
            None,
            &[],
            None,
            None,
            Some(selected),
        )
        .await
        .unwrap();
        assert_eq!(latest.len(), expected);
        let series = store
            .list_metric_series(MetricSeriesListFilter {
                run_ids: vec![seed.run_a, seed.run_b],
                metric_names: vec![],
                node_id: None,
                node_targets: Some(selected.clone()),
                after: None,
                limit: 100,
            })
            .await
            .unwrap();
        assert_eq!(series.len(), expected * 2);
    }
}
