use athena_core_control_service::store::{GateCreate, PgCoreControlStore};
use axum::{
    body::{to_bytes, Body},
    http::{header::AUTHORIZATION, Request, StatusCode},
};
use jsonwebtoken::{encode, EncodingKey, Header};
use serde::Serialize;
use serde_json::Value;
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use tower::ServiceExt;
use uuid::Uuid;

use crate::auth::AuthConfig;

use super::routes;
use super::{
    payloads::{
        gate_budget_from_request, gate_create_from_request, gate_firing_page, gate_request_digest,
    },
    populate_lazy_wake_seed, require_wake_gate_principal,
    types::{CreateGateRequest, GateRouteState, RetireGateRequest, SetGateBudgetRequest},
};

fn test_routes(pool: sqlx::PgPool) -> axum::Router {
    routes(
        PgCoreControlStore::new(pool),
        AuthConfig::default(),
        None,
        Default::default(),
    )
}

#[derive(Serialize)]
struct TestClaims {
    sub: String,
    #[serde(rename = "type")]
    token_type: String,
    exp: usize,
}

fn test_auth(user_id: Uuid) -> String {
    let claims = TestClaims {
        sub: user_id.to_string(),
        token_type: "access".to_string(),
        exp: 4_102_444_800,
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

#[tokio::test]
async fn product_gate_routes_are_rust_control_api_owned() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://athena:athena@127.0.0.1/athena")
        .expect("lazy pool");
    let router = test_routes(pool);
    let _ = router;
}

#[tokio::test]
async fn product_gate_routes_reject_missing_auth_before_store_work() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://athena:athena@127.0.0.1/athena")
        .expect("lazy pool");
    let response = test_routes(pool)
        .oneshot(
            Request::builder()
                .uri("/api/v1/runs/11111111-2222-3333-4444-555555555555/overlay/gates")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn product_gate_routes_validate_path_before_auth_db_lookup() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://athena:athena@127.0.0.1/athena")
        .expect("lazy pool");
    let response = test_routes(pool)
        .oneshot(
            Request::builder()
                .uri("/api/v1/runs/not-a-uuid/overlay/gates")
                .header(AUTHORIZATION, test_auth(Uuid::new_v4()))
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value: Value = serde_json::from_slice(&body).expect("json");
    assert_eq!(value["failure"]["message"], "run_id must be a UUID");
}

#[tokio::test]
async fn wake_gate_mutation_is_reserved_for_the_run_principal() {
    let principal_user_id = Uuid::new_v4();
    let editor_user_id = Uuid::new_v4();
    let control_actions = athena_core_control::normalize_gate_actions(&[serde_json::json!({
        "action": "pause",
        "action_params": {}
    })])
    .expect("control action");
    assert!(
        require_wake_gate_principal(editor_user_id, principal_user_id, &control_actions).is_ok()
    );

    let wake_actions = athena_core_control::normalize_gate_actions(&[serde_json::json!({
        "action": "wake",
        "action_params": {
            "context": "inspect",
            "agent_mode": "new_once"
        }
    })])
    .expect("wake action");
    assert!(
        require_wake_gate_principal(principal_user_id, principal_user_id, &wake_actions).is_ok()
    );
    let response =
        require_wake_gate_principal(editor_user_id, principal_user_id, &wake_actions).unwrap_err();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn sessionless_runtime_wake_skips_model_selection_before_database_work() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://athena:athena@127.0.0.1:1/unreachable")
        .expect("lazy unreachable pool");
    let state = GateRouteState {
        store: PgCoreControlStore::new(pool),
        credential_cipher: None,
        inference: Arc::default(),
    };
    let mut gate = GateCreate {
        run_id: Uuid::new_v4(),
        created_by: Some(Uuid::new_v4()),
        name: "sessionless lazy wake".to_string(),
        description: None,
        predicate: athena_core_control::GatePredicate::from_value(serde_json::json!({
            "type": "run_status",
            "status": "failed",
        }))
        .expect("predicate"),
        actions: athena_core_control::normalize_gate_actions(&[serde_json::json!({
            "action": "wake",
            "action_params": {
                "context": "inspect the failure",
                "agent_mode": "new_once",
            }
        })])
        .expect("wake action"),
        budget: Some(1),
        input_schema: None,
        lazy_wake_model_route_id: None,
        wake_transcript_seed: None,
    };

    populate_lazy_wake_seed(
        &state,
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
        None,
        &mut gate,
    )
    .await
    .expect("sessionless admission must return before model or database lookup");
    assert_eq!(gate.wake_transcript_seed, None);
}

#[test]
fn firing_history_page_defaults_and_bounds_are_canonical() {
    assert_eq!(gate_firing_page(None, None).unwrap(), (None, 25));
    assert_eq!(
        gate_firing_page(Some(7), Some(100)).unwrap(),
        (Some(7), 100)
    );
    assert!(gate_firing_page(Some(0), None).is_err());
    assert!(gate_firing_page(None, Some(101)).is_err());
}

#[test]
fn browser_gate_create_requires_one_key_and_delegates_the_gate_shape() {
    let request: CreateGateRequest = serde_json::from_value(serde_json::json!({
        "idempotency_key": "gate-intent-1",
        "name": "Stop on failure",
        "description": null,
        "predicate": {"runStatus": {"status": "RUN_STATUS_FAILED"}},
        "actions": [{"pause": {}}],
    }))
    .expect("valid browser gate command");
    assert_eq!(request.idempotency_key, "gate-intent-1");

    for malformed in [
        serde_json::json!({
            "name": "missing key",
            "predicate": {"runStatus": {"status": "RUN_STATUS_FAILED"}},
            "actions": [{"pause": {}}],
        }),
        serde_json::json!({
            "idempotency_key": "gate-intent-2",
            "name": "unknown field",
            "predicate": {"runStatus": {"status": "RUN_STATUS_FAILED"}},
            "actions": [{"pause": {}}],
            "not_a_gate_field": true,
        }),
    ] {
        assert!(serde_json::from_value::<CreateGateRequest>(malformed).is_err());
    }
}

#[test]
fn browser_gate_mutations_require_one_key_and_delegate_semantic_fields() {
    let request: SetGateBudgetRequest = serde_json::from_value(serde_json::json!({
        "idempotency_key": "gate-budget-intent-1",
        "budget": {"remaining": "3"},
    }))
    .expect("valid budget command");
    assert_eq!(request.idempotency_key, "gate-budget-intent-1");
    assert_eq!(gate_budget_from_request(request).unwrap(), Some(3));

    let retire: RetireGateRequest = serde_json::from_value(serde_json::json!({
        "idempotency_key": "gate-retire-intent-1",
    }))
    .expect("valid retire command");
    assert_eq!(retire.idempotency_key, "gate-retire-intent-1");

    assert!(serde_json::from_value::<SetGateBudgetRequest>(
        serde_json::json!({"budget": {"remaining": "3"}})
    )
    .is_err());
    assert!(
        serde_json::from_value::<SetGateBudgetRequest>(serde_json::json!({
            "idempotency_key": "gate-budget-intent-2",
            "budget": {"remaining": "3"},
            "unexpected": true,
        }))
        .is_err()
    );
    assert!(serde_json::from_value::<RetireGateRequest>(serde_json::json!({})).is_err());
}

#[test]
fn proto_gate_admission_owns_default_budget_and_semantic_rejections() {
    let admit = |value| {
        let gate = athena_proto::json::from_value(value).unwrap();
        gate_create_from_request(Uuid::new_v4(), Uuid::new_v4(), gate)
    };
    let gate = serde_json::json!({
        "name": "review",
        "predicate": {"runStatus": {"status": "RUN_STATUS_FAILED"}},
        "actions": [{"pause": {}}],
    });
    assert_eq!(admit(gate.clone()).unwrap().budget, Some(1));
    for (budget, expected) in [
        (serde_json::json!({"remaining": "0"}), Some(0)),
        (serde_json::json!({"unlimited": {}}), None),
    ] {
        let mut request = gate.clone();
        request["budget"] = budget;
        assert_eq!(admit(request).unwrap().budget, expected);
    }
    let mut nonfinite = gate.clone();
    nonfinite["predicate"] = serde_json::json!({"metricThreshold": {
        "metricName": "loss", "operator": "METRIC_COMPARISON_OPERATOR_GREATER_THAN",
        "threshold": "Infinity", "node": "train",
    }});
    assert!(admit(nonfinite).is_err());
    for action in [
        serde_json::json!({"wake": {"context":"inspect", "agentId":Uuid::new_v4(), "approvalMode":"AGENT_APPROVAL_MODE_SKIP"}}),
        serde_json::json!({"wake": {"context":"inspect", "agentId":Uuid::new_v4(), "modelSelector":{"modelKey":"model"}}}),
        serde_json::json!({"wake": {"context":"inspect"}}),
        serde_json::json!({"start": {"runs": {"runIds": ["11111111-2222-4333-8444-555555555555", "11111111-2222-4333-8444-555555555555"]}}}),
    ] {
        let mut request = gate.clone();
        request["actions"] = serde_json::json!([action]);
        assert!(admit(request).is_err());
    }
    let mut oversized = gate;
    oversized["budget"] = serde_json::json!({"remaining": u64::MAX.to_string()});
    assert!(admit(oversized).is_err());
}

#[test]
fn run_controls_default_to_source_and_reject_explicit_empty_destinations() {
    use prost::Message;
    let admit = |action: serde_json::Value| {
        let gate: athena_proto::run::v1::GateDefinition = athena_proto::json::from_value(
            serde_json::json!({"name":"control", "predicate":{"runStatus":{"status":"RUN_STATUS_FAILED"}}, "actions":[action]})
        ).unwrap();
        let gate =
            athena_proto::run::v1::GateDefinition::decode(gate.encode_to_vec().as_slice()).unwrap();
        gate_create_from_request(Uuid::new_v4(), Uuid::new_v4(), gate)
    };
    for kind in ["start", "resume", "pause", "hold", "kill"] {
        let mut params = match kind {
            "hold" => serde_json::json!({"node":"train"}),
            "kill" => serde_json::json!({"run":{}}),
            _ => serde_json::json!({}),
        };
        assert!(
            admit(serde_json::json!({kind:params})).is_ok(),
            "{kind}: omitted targets source Run"
        );
        params["runs"] = serde_json::json!({});
        assert!(
            admit(serde_json::json!({kind:params})).is_err(),
            "{kind}: unselected"
        );
        params["runs"] = serde_json::json!({"runIds":[]});
        assert!(
            admit(serde_json::json!({kind:params})).is_err(),
            "{kind}: empty set"
        );
        params["runs"] = serde_json::json!({"runIds":[Uuid::new_v4()]});
        assert!(
            admit(serde_json::json!({kind:params})).is_ok(),
            "{kind}: explicit set"
        );
        params.as_object_mut().unwrap().remove("runs");
        assert!(
            admit(serde_json::json!({kind:params})).is_ok(),
            "{kind}: source"
        );
    }
}

#[test]
fn browser_gate_digest_binds_normalized_meaning_and_creator() {
    let run_id = Uuid::new_v4();
    let first_user = Uuid::new_v4();
    let second_user = Uuid::new_v4();
    let input = athena_proto::json::from_value(serde_json::json!({
        "name": "  Stop on failure  ",
        "description": "  Inspect the Run.  ",
        "predicate": {"runStatus": {"status": "RUN_STATUS_FAILED"}},
        "actions": [{"pause": {}}],
    }))
    .expect("canonical Gate input");
    let first = gate_create_from_request(run_id, first_user, input).expect("normalized Gate");
    let first_digest = gate_request_digest(&first).expect("first digest");

    let mut typed = first.clone();
    typed.input_schema = Some(serde_json::json!({"type": "object", "required": ["approved"]}));
    assert_ne!(first_digest, gate_request_digest(&typed).unwrap());
    let equivalent = athena_proto::json::from_value(serde_json::json!({
        "actions": [{"pause": {}}],
        "predicate": {"runStatus": {"status": "RUN_STATUS_FAILED"}},
        "description": "Inspect the Run.",
        "name": "Stop on failure",
    }))
    .expect("equivalent Gate input");
    let equivalent =
        gate_create_from_request(run_id, first_user, equivalent).expect("equivalent Gate");
    assert_eq!(
        first_digest,
        gate_request_digest(&equivalent).expect("equivalent digest")
    );

    let other_creator = athena_proto::json::from_value(serde_json::json!({
        "name": "Stop on failure",
        "description": "Inspect the Run.",
        "predicate": {"runStatus": {"status": "RUN_STATUS_FAILED"}},
        "actions": [{"pause": {}}],
    }))
    .expect("other-creator Gate input");
    let other_creator =
        gate_create_from_request(run_id, second_user, other_creator).expect("other creator Gate");
    assert_ne!(
        first_digest,
        gate_request_digest(&other_creator).expect("other creator digest")
    );
}

#[tokio::test]
async fn gate_reads_share_authorization_across_browser_and_tools() {
    let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
        return;
    };
    let router = test_routes(fixture.store.pool().clone());
    let uri = format!("/api/v1/runs/{}/overlay/gates", fixture.run_id);
    let browser = router
        .clone()
        .oneshot(
            Request::builder()
                .uri(&uri)
                .header(AUTHORIZATION, test_auth(fixture.user_id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(browser.status(), StatusCode::OK);
    let browser: Value =
        serde_json::from_slice(&to_bytes(browser.into_body(), 1024 * 1024).await.unwrap()).unwrap();
    let human_principal =
        athena_core_control_service::store::session_api_authority::SessionApiPrincipal::Human {
            user_id: fixture.user_id,
        };
    let tool = super::execute_session_gate_tool(
        &fixture.store,
        None,
        Default::default(),
        Uuid::new_v4(),
        &human_principal,
        fixture.run_id,
        "gate.list",
        &serde_json::json!({}),
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(browser, tool);
    crate::test_support::require_explicit_lab_membership(
        fixture.store.pool(),
        fixture.lab_id,
        fixture.user_id,
    )
    .await;
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        fixture.lab_id,
        fixture.user_id
    )
    .execute(fixture.store.pool())
    .await
    .unwrap();
    let browser = router
        .oneshot(
            Request::builder()
                .uri(&uri)
                .header(AUTHORIZATION, test_auth(fixture.user_id))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(browser.status(), StatusCode::FORBIDDEN);
    assert!(super::execute_session_gate_tool(
        &fixture.store,
        None,
        Default::default(),
        Uuid::new_v4(),
        &human_principal,
        fixture.run_id,
        "gate.list",
        &serde_json::json!({}),
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .is_err());
}

#[tokio::test]
async fn lab_mcp_gate_replay_requires_a_live_credential() {
    use athena_core_control::{ApiCredentialKind, FailureKind, LabRole, LabRoleRef};
    use athena_core_control_service::store::{
        rbac::authenticate_api_credential, session_api_authority::SessionApiPrincipal,
    };

    let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
        return;
    };
    let store = &fixture.store;
    let created = store
        .create_lab_credential(
            fixture.lab_id,
            fixture.user_id,
            ApiCredentialKind::LabMcp,
            "Gate editor",
            LabRoleRef::built_in(LabRole::Editor),
            None,
        )
        .await
        .unwrap();
    let credential = authenticate_api_credential(store.pool(), &created.token)
        .await
        .unwrap()
        .unwrap();
    let credential_id = credential.id;
    let principal = SessionApiPrincipal::ApiCredential(Box::new(credential));
    let command_id = Uuid::new_v4();
    let input = serde_json::json!({
        "name": "Stop on failure",
        "predicate": {"runStatus": {"status": "RUN_STATUS_FAILED"}},
        "actions": [{"pause": {}}],
    });
    let cancellation = tokio_util::sync::CancellationToken::new();
    let create = async |caller: &SessionApiPrincipal| {
        super::execute_session_gate_tool(
            store,
            None,
            Default::default(),
            command_id,
            caller,
            fixture.run_id,
            "athena_create_gate",
            &input,
            &cancellation,
        )
        .await
    };
    let gate = create(&principal).await.unwrap();
    assert_eq!(create(&principal).await.unwrap(), gate);
    let creator = SessionApiPrincipal::Human {
        user_id: fixture.user_id,
    };
    assert_eq!(
        create(&creator).await.unwrap_err().failure.kind,
        FailureKind::Conflict
    );
    store
        .revoke_lab_credential(fixture.lab_id, credential_id, fixture.user_id)
        .await
        .unwrap();
    assert_eq!(
        create(&principal).await.unwrap_err().failure.kind,
        FailureKind::PermissionDenied
    );
}
