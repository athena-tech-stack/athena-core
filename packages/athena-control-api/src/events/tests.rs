use athena_core_control_service::store::{EventProjectionRow, PgCoreControlStore};
use axum::{
    body::{to_bytes, Body},
    http::{header::AUTHORIZATION, Request, StatusCode},
};
use chrono::{DateTime, Utc};
use jsonwebtoken::{encode, EncodingKey, Header};
use serde::Serialize;
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use tower::ServiceExt;
use uuid::Uuid;

use crate::auth::AuthConfig;

use super::{
    metrics::{MetricPointReadMode, ReadMetricPointsRequest},
    query::RunEventQueryDirection,
    responses::event_projection_response,
    routes, session_query_direction,
    types::SessionEventQueryResponse,
};

#[derive(Serialize)]
struct TestClaims {
    sub: String,
    #[serde(rename = "type")]
    token_type: String,
    exp: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    scope: Option<String>,
}

fn token(user_id: Uuid, scope: Option<&str>) -> String {
    let claims = TestClaims {
        sub: user_id.to_string(),
        token_type: "access".to_string(),
        exp: 4_102_444_800,
        scope: scope.map(str::to_string),
    };
    format!(
        "Bearer {}",
        encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(b"dev-secret-key-change-in-production"),
        )
        .expect("token")
    )
}

fn lazy_router() -> axum::Router {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://athena:athena@127.0.0.1/athena")
        .expect("lazy pool");
    routes(PgCoreControlStore::new(pool), AuthConfig::default())
}

async fn status_of(request: Request<Body>) -> (StatusCode, Value) {
    let response = lazy_router().oneshot(request).await.expect("response");
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    (status, value)
}

#[tokio::test]
async fn product_event_routes_are_rust_control_api_owned() {
    // Router construction fails loudly if the canonical static route set conflicts.
    let _ = lazy_router();
}

#[tokio::test]
async fn metric_series_routes_reject_missing_auth_before_store_work() {
    let (status, _) = status_of(
        Request::builder()
            .method("POST")
            .uri("/api/v1/metrics/series")
            .header("content-type", "application/json")
            .body(Body::from(
                r#"{"run_ids":["11111111-2222-3333-4444-555555555555"]}"#,
            ))
            .expect("request"),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn product_event_read_routes_reject_scoped_tokens() {
    let (status, value) = status_of(
        Request::builder()
            .uri("/api/v1/events/progress/latest?run_id=11111111-2222-3333-4444-555555555555")
            .header(AUTHORIZATION, token(Uuid::new_v4(), Some("run:read")))
            .body(Body::empty())
            .expect("request"),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        value["failure"]["message"],
        "scoped tokens cannot access browser API routes"
    );
}

/// Humans have no generic Run-event append authority. The bare route remains
/// absent while the named read-only browser projections stay mounted.
#[tokio::test]
async fn browser_event_router_does_not_expose_human_event_ingress() {
    let response = lazy_router()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/events")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(
        response.status(),
        StatusCode::NOT_FOUND,
        "POST /api/events must remain absent",
    );
}

#[tokio::test]
async fn metric_routes_require_post() {
    for path in ["/api/v1/metrics/series", "/api/v1/metrics/points"] {
        let response = lazy_router()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(path)
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED, "{path}");
    }
}

#[test]
fn session_event_query_result_always_serializes_total() {
    let without_total = serde_json::to_value(SessionEventQueryResponse {
        events: Vec::new(),
        total: None,
        has_more: false,
        next_cursor: None,
        run_ids: Vec::new(),
    })
    .expect("serialize event query");
    assert_eq!(without_total.get("total"), Some(&Value::Null));

    let with_total = serde_json::to_value(SessionEventQueryResponse {
        events: Vec::new(),
        total: Some(3),
        has_more: false,
        next_cursor: None,
        run_ids: Vec::new(),
    })
    .expect("serialize event query");
    assert_eq!(with_total["total"], 3);
}

#[test]
fn event_and_metric_requests_share_direction_semantics() {
    assert_eq!(
        session_query_direction(&json!({})).expect("default direction"),
        RunEventQueryDirection::Backward
    );
    assert_eq!(
        session_query_direction(&json!({"direction": "backward"})).expect("backward direction"),
        RunEventQueryDirection::Backward
    );

    let request: ReadMetricPointsRequest = serde_json::from_value(json!({
        "series": {"run_id": Uuid::nil(), "node_id": "train", "name": "loss"},
        "mode": {"kind": "raw", "direction": "backward", "limit": 20}
    }))
    .expect("raw metric request");
    assert!(matches!(
        request.mode,
        MetricPointReadMode::Raw {
            direction: RunEventQueryDirection::Backward,
            limit: Some(20),
            cursor: None,
            step: None,
        }
    ));
}

#[test]
fn metric_step_request_preserves_raw_json_decimal_numbers() {
    for step in ["0", "-0.0", "0.25", "1000", "1000.0", "1e3"] {
        let request: ReadMetricPointsRequest = serde_json::from_str(&format!(
            r#"{{"series":{{"run_id":"{}","name":"loss"}},"mode":{{"kind":"raw","step":{step}}}}}"#,
            Uuid::nil(),
        ))
        .expect("raw JSON metric step");
        let MetricPointReadMode::Raw {
            step: Some(value), ..
        } = request.mode
        else {
            panic!("expected a raw metric step");
        };
        assert_eq!(value.as_f64(), step.parse::<f64>().ok());
    }
}

#[test]
fn metric_step_request_rejects_non_numeric_and_sampled_filters() {
    for mode in [
        json!({"kind": "raw", "step": "1000"}),
        json!({"kind": "raw", "step": true}),
        json!({"kind": "sampled", "step": 1000}),
    ] {
        assert!(serde_json::from_value::<ReadMetricPointsRequest>(json!({
            "series": {"run_id": Uuid::nil(), "name": "loss"},
            "mode": mode,
        }))
        .is_err());
    }
}

#[test]
fn event_projection_response_owns_metric_display_shape() {
    let run_id = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
    let created_at = DateTime::parse_from_rfc3339("2026-06-26T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let response = event_projection_response(EventProjectionRow {
        id: 7,
        run_id,
        run_sequence: 3,
        execution_attempt_id: Some(Uuid::nil()),
        event_type: "metric".to_string(),
        event_name: Some("train/loss".to_string()),
        node_id: Some("train".to_string()),
        payload: json!({"value": 0.42, "step": 3}),
        created_at,
    });
    assert_eq!(response.id, "7");
    assert_eq!(response.run_sequence, "3");
    assert_eq!(response.execution_attempt_id, Some(Uuid::nil().to_string()));
    assert_eq!(response.run_id, run_id.to_string());
    assert_eq!(response.created_at, "2026-06-26T00:00:00+00:00");
    assert_eq!(response.display.category, "metric");
    assert_eq!(response.display.severity, "info");
    assert_eq!(response.display.summary, "train/loss: 0.42");
    assert_eq!(
        response.display.payload,
        json!({"name": "train/loss", "value": 0.42})
    );
}

#[test]
fn event_projection_response_owns_error_log_display_shape() {
    let run_id = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
    let response = event_projection_response(EventProjectionRow {
        id: 9,
        run_id,
        run_sequence: 4,
        execution_attempt_id: None,
        event_type: "log".to_string(),
        event_name: None,
        node_id: None,
        payload: json!({"message": "boom", "level": "error", "traceback": "trace"}),
        created_at: Utc::now(),
    });
    assert_eq!(response.display.severity, "error");
    assert_eq!(response.display.summary, "[ERROR] boom");
    assert_eq!(response.display.detail.as_deref(), Some("trace"));
}
