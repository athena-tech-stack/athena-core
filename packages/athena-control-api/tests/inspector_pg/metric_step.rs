use super::*;
use axum::{
    body::Body,
    http::{Request, StatusCode},
    Router,
};
use serde_json::{json, Value};

struct Fixture {
    seed: Seed,
    store: PgCoreControlStore,
    router: Router,
    token: String,
}

impl Fixture {
    async fn new() -> Option<Self> {
        let pool = connect().await?;
        let seed = seed(&pool).await;
        let store = PgCoreControlStore::new(pool.clone());
        let auth = AuthConfig {
            secret_key: "metric-step-test-secret".into(),
            ..AuthConfig::default()
        };
        let (token, _) =
            athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.user_id)
                .await
                .expect("browser session");
        let router = athena_control_api::events::routes(store.clone(), auth.clone())
            .merge(bootstrap_routes(store.clone(), auth, inspector_origin()));
        Some(Self {
            seed,
            store,
            router,
            token,
        })
    }

    fn series(&self) -> Value {
        json!({"run_id": self.seed.run_a, "node_id": "metrics", "name": "step_loss"})
    }

    async fn append(&self, attempt: Uuid, step: Option<Value>, value: f64) -> Value {
        let mut payload = json!({"value": value});
        if let Some(step) = step {
            payload["step"] = step;
        }
        let event = self
            .store
            .append_event(
                &Uuid::new_v4().to_string(),
                EventAppend {
                    run_id: self.seed.run_a,
                    execution_attempt_id: Some(attempt),
                    event_type: "metric".into(),
                    event_name: Some("step_loss".into()),
                    node_id: Some("metrics".into()),
                    payload,
                },
            )
            .await
            .expect("append metric")
            .event;
        json!(event.id.to_string())
    }

    async fn post(&self, path: &str, body: Value) -> (StatusCode, Value) {
        let metric_response = path.starts_with("/api/metrics/")
            || matches!(
                body["query_name"].as_str(),
                Some("read_metric_points" | "list_metric_series")
            );
        let response = self
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header("Authorization", format!("Bearer {}", self.token))
                    .header("Content-Type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .expect("metric response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!(String::from_utf8_lossy(&bytes)));
        if status.is_success() && metric_response {
            athena_core_control::session_tool_catalog::validate_session_tool_output(
                "athena_observe",
                &body,
            )
            .expect("metric HTTP responses must satisfy the shared tool output contract");
        }
        (status, body)
    }

    async fn read(&self, mode: Value) -> Value {
        let (status, body) = self
            .post(
                "/api/v1/metrics/points",
                json!({"series": self.series(), "mode": mode}),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body
    }
}

#[tokio::test]
async fn metric_names_are_preserved_and_shared_by_append_and_queries() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let event = |name: Option<String>| EventAppend {
        run_id: f.seed.run_a,
        execution_attempt_id: Some(f.seed.metric_attempt_id),
        event_type: "metric".into(),
        event_name: name,
        node_id: Some("metrics".into()),
        payload: json!({"value": 0.25, "step": 2.5}),
    };
    let names = [
        "Train/Loss_v2.0-avg",
        "train/Loss_v2.0-avg",
        "Train_Loss_v2.0-avg",
    ];
    let mut events = Vec::new();
    for name in names {
        events.push(
            f.store
                .append_event(&Uuid::new_v4().to_string(), event(Some(name.into())))
                .await
                .unwrap()
                .event,
        );
    }
    for name in [
        "",
        " Train/Loss_v2.0-avg",
        "Train/Loss_v2.0-avg ",
        "Train Loss_v2.0-avg",
        "Train+Loss_v2.0-avg",
        "é",
        &"a".repeat(256),
    ] {
        let rejected = f
            .store
            .append_event(&Uuid::new_v4().to_string(), event(Some(name.into())))
            .await;
        assert!(
            matches!(
                rejected,
                Err(athena_core_control_service::store::StoreError::Validation(
                    _
                ))
            ),
            "{name:?}"
        );
        assert!(matches!(
            f.store.get_run_api_metric(f.seed.run_a, name).await,
            Err(athena_core_control_service::store::StoreError::Validation(
                _
            ))
        ));
        let (status, _) = f
            .post(
                "/api/v1/metrics/series",
                json!({"run_ids": [f.seed.run_a], "metric_names": [name]}),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "list {name:?}");
        for kind in ["raw", "sampled"] {
            let (status, _) = f.post("/api/v1/metrics/points", json!({
                "series": {"run_id": f.seed.run_a, "node_id": "metrics", "name": name}, "mode": {"kind": kind},
            })).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{kind}: {name:?}");
        }
    }
    assert!(matches!(
        f.store
            .append_event(&Uuid::new_v4().to_string(), event(None))
            .await,
        Err(athena_core_control_service::store::StoreError::Validation(
            _
        ))
    ));
    for (name, expected) in names.into_iter().zip(&events) {
        for kind in ["raw", "sampled"] {
            let (status, body) = f.post("/api/v1/metrics/points", json!({
                "series": {"run_id": f.seed.run_a, "node_id": "metrics", "name": name}, "mode": {"kind": kind},
            })).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(body["series"]["name"], name);
            assert_eq!(body["source_point_count"], 1);
            assert_eq!(ids(&body), vec![json!(expected.id.to_string())]);
        }
    }
    let (status, listed) = f
        .post(
            "/api/v1/metrics/series",
            json!({"run_ids": [f.seed.run_a], "metric_names": names}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["series"].as_array().unwrap().len(), 3);
    let (status, empty) = f.post("/api/v1/metrics/points", json!({
        "series": {"run_id": f.seed.run_a, "node_id": "metrics", "name": "TRAIN/LOSS_v2.0-avg"},
        "mode": {"kind": "raw"},
    })).await;
    assert_eq!(status, StatusCode::OK);
    assert!(ids(&empty).is_empty());
    let next = f
        .store
        .append_event(&Uuid::new_v4().to_string(), event(Some("next".into())))
        .await
        .unwrap()
        .event;
    assert_eq!(next.run_sequence, events.last().unwrap().run_sequence + 1);
}

fn ids(page: &Value) -> Vec<Value> {
    page["points"]
        .as_array()
        .unwrap()
        .iter()
        .map(|point| point["event_id"].clone())
        .collect()
}

#[tokio::test]
async fn metric_step_matches_exact_numbers_and_preserves_repeated_samples_and_retries() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let first = f.seed.metric_attempt_id;
    let retry = Uuid::new_v4();
    sqlx::query!(
        r#"
        INSERT INTO execution_attempts (
            id, execution_plan_id, run_id, node_id, attempt_number, status, resolution,
            execution_backend, queue_timeout_s, priority, system_retry_count, system_retry_limit,
            runner_reconnect_grace_s, placement_failures
        )
        SELECT $2, execution_plan_id, run_id, node_id, attempt_number + 1, 'succeeded', resolution,
            execution_backend, queue_timeout_s, priority, system_retry_count, system_retry_limit,
            runner_reconnect_grace_s, placement_failures
        FROM execution_attempts WHERE id = $1
        "#,
        first,
        retry,
    )
    .execute(f.store.pool())
    .await
    .unwrap();
    let zero_a = f.append(first, Some(json!(-0.0)), 0.1).await;
    let zero_b = f.append(first, Some(json!(0)), 0.2).await;
    let fraction = f.append(first, Some(json!(0.25)), 0.3).await;
    let a = f.append(first, Some(json!(1000)), 0.4).await;
    let b = f.append(first, Some(json!(1000.0)), 0.5).await;
    let c = f.append(retry, Some(json!(1000)), 0.6).await;
    f.append(retry, Some(json!(1000.25)), 0.7).await;
    f.append(retry, None, 0.8).await;
    f.append(retry, Some(Value::Null), 0.9).await;

    let page = f.read(json!({"kind": "raw", "step": 1000})).await;
    assert_eq!(ids(&page), vec![c, b, a]);
    assert_eq!(page["source_point_count"], 3);
    assert_eq!(page["points"][0]["execution_attempt_id"], retry.to_string());
    assert_eq!(page["points"][1]["execution_attempt_id"], first.to_string());
    assert_eq!(page["has_more"], false);
    assert!(page["next_cursor"].is_null());

    let zero = f
        .read(json!({"kind": "raw", "step": -0.0, "limit": 1, "direction": "forward"}))
        .await;
    assert_eq!(ids(&zero), vec![zero_a]);
    assert_eq!(zero["source_point_count"], 2);
    let next = f.read(json!({"kind": "raw", "step": 0, "cursor": zero["next_cursor"], "direction": "forward"})).await;
    assert_eq!(ids(&next), vec![zero_b]);
    assert_eq!(
        ids(&f.read(json!({"kind": "raw", "step": 0.25})).await),
        vec![fraction]
    );
    let missing = f.read(json!({"kind": "raw", "step": 999.99})).await;
    assert!(ids(&missing).is_empty());
    assert_eq!(missing["source_point_count"], 0);
    assert_eq!(missing["has_more"], false);
    assert!(missing["next_cursor"].is_null());
    let all = f.read(json!({"kind": "raw"})).await;
    assert_eq!(ids(&all).len(), 9);
    assert_eq!(all["source_point_count"], 9);
    let sampled = f.read(json!({"kind": "sampled", "max_points": 2})).await;
    assert_eq!(sampled["source_point_count"], 9);
    assert_eq!(ids(&sampled).len(), 2);
}

#[tokio::test]
async fn metric_step_pages_bind_filter_and_snapshot_across_rest_and_inspector_reads() {
    for direction in ["forward", "backward"] {
        let Some(f) = Fixture::new().await else {
            return;
        };
        let attempt = f.seed.metric_attempt_id;
        let a = f.append(attempt, Some(json!(1000)), 1.0).await;
        f.append(attempt, Some(json!(999)), 2.0).await;
        let b = f.append(attempt, Some(json!(1000)), 3.0).await;
        let c = f.append(attempt, Some(json!(1000)), 4.0).await;
        let expected = if direction == "forward" {
            vec![a, b, c]
        } else {
            vec![c, b, a]
        };
        let first = f
            .read(json!({"kind": "raw", "step": 1000, "limit": 1, "direction": direction}))
            .await;
        assert_eq!(ids(&first), expected[..1]);
        assert_eq!(first["source_point_count"], 3);
        assert_eq!(first["has_more"], true);
        f.append(attempt, Some(json!(1000)), 99.0).await;

        for mode in [
            json!({"kind": "raw", "step": 1001, "cursor": first["next_cursor"], "direction": direction}),
            json!({"kind": "raw", "cursor": first["next_cursor"], "direction": direction}),
        ] {
            let (status, _) = f
                .post(
                    "/api/v1/metrics/points",
                    json!({"series": f.series(), "mode": mode}),
                )
                .await;
            assert_eq!(status, StatusCode::CONFLICT);
        }
        let unfiltered = f
            .read(json!({"kind": "raw", "limit": 1, "direction": direction}))
            .await;
        let (status, _) = f.post("/api/v1/metrics/points", json!({
            "series": f.series(),
            "mode": {"kind": "raw", "step": 1000, "cursor": unfiltered["next_cursor"], "direction": direction},
        })).await;
        assert_eq!(status, StatusCode::CONFLICT);

        let attachment = seed_attachment(f.store.pool(), &f.seed).await;
        let base = format!("/api/attachments/{attachment}/inspector-sessions");
        let context = json!({"package_name": "my_inspector", "run_ids": [f.seed.run_a]});
        let (status, bootstrap) = f.post(&format!("{base}/bootstrap"), context.clone()).await;
        assert_eq!(status, StatusCode::OK, "{bootstrap}");
        let (status, rest) = f.post(&format!("{base}/query"), json!({
            "session_key": bootstrap["session_key"],
            "context": context,
            "query_name": "read_metric_points",
            "params": {"series": f.series(), "mode": {
                "kind": "raw", "step": 1000.0, "cursor": first["next_cursor"], "direction": direction,
            }},
        })).await;
        assert_eq!(status, StatusCode::OK, "{rest}");
        assert_eq!(ids(&rest), expected[1..]);
        assert_eq!(rest["source_point_count"], 3);
        assert_eq!(
            rest["snapshot_upper_sequence"],
            first["snapshot_upper_sequence"]
        );
        assert_eq!(rest["has_more"], false);
        assert!(rest["next_cursor"].is_null());
        let fresh = f.read(json!({"kind": "raw", "step": 1000})).await;
        assert_eq!(fresh["source_point_count"], 4);
    }
}

#[tokio::test]
async fn metric_step_reads_keep_authorization_and_reject_invalid_request_shapes() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    for mode in [
        json!({"kind": "raw", "step": "1000"}),
        json!({"kind": "raw", "step": true}),
        serde_json::from_str(r#"{"kind":"raw","step":1e400}"#).unwrap(),
        json!({"kind": "sampled", "step": 1000}),
    ] {
        let (status, _) = f
            .post(
                "/api/v1/metrics/points",
                json!({"series": f.series(), "mode": mode}),
            )
            .await;
        assert!(status.is_client_error());
    }
    let Some(other) = Fixture::new().await else {
        return;
    };
    other
        .append(other.seed.metric_attempt_id, Some(json!(1000)), 1.0)
        .await;
    let (status, _) = f
        .post(
            "/api/v1/metrics/points",
            json!({
                "series": other.series(), "mode": {"kind": "raw", "step": 1000},
            }),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}
