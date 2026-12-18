use super::*;
use crate::{
    auth_routes::issue_browser_session,
    session_fanout::SessionStreamFanout,
    session_tool_executor::{SessionToolExecutor, SessionToolRequest},
    tool_application::{execution::test_application, ToolApplication},
};
use athena_core_control::{
    validate_and_classify_session_tool, validate_session_tool_output, ToolActorRoute,
    ToolRoutingFacts,
};
use axum::{
    body::{to_bytes, Body},
    http::{Method, Request},
};
use serde_json::json;
use sqlx::{postgres::PgPoolOptions, PgPool};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

#[path = "../../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod postgres;

#[path = "../../../athena-core-control-service/tests/model_route_fixture/mod.rs"]
mod model_route_fixture;

const KEY: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
const VALUE: &str = "credential-value-sentinel";
const REPLACEMENT: &str = "replacement-value-sentinel";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Surface {
    Http,
    Managed,
    McpLab,
    McpSession,
}
const SURFACES: [Surface; 4] = [
    Surface::Http,
    Surface::Managed,
    Surface::McpLab,
    Surface::McpSession,
];

struct Fixture {
    pool: PgPool,
    lab_id: Uuid,
    user_id: Uuid,
    viewer_id: Uuid,
    outsider_id: Uuid,
    session_id: Uuid,
    agents: std::collections::HashMap<Uuid, Uuid>,
    cipher: Arc<CredentialCipher>,
    application: ToolApplication,
    router: Router,
}

impl Fixture {
    async fn new() -> Option<Self> {
        let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
            println!("skipped: ATHENA_TEST_DATABASE_URL not set");
            return None;
        };
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect(&url)
            .await
            .unwrap();
        let user_id = Uuid::new_v4();
        let viewer_id = Uuid::new_v4();
        let outsider_id = Uuid::new_v4();
        for id in [user_id, viewer_id, outsider_id] {
            postgres::seed_user_with_personal_team(
                &pool,
                id,
                format!("credential-{id}@test.local"),
            )
            .await;
        }
        let team_id =
            sqlx::query_scalar!("SELECT personal_team_id FROM users WHERE id = $1", user_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        sqlx::query!(
            "INSERT INTO team_members (id, team_id, user_id, role) VALUES ($1, $2, $3, 'member')",
            Uuid::new_v4(),
            team_id,
            viewer_id
        )
        .execute(&pool)
        .await
        .unwrap();
        let lab_id = Uuid::new_v4();
        sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) VALUES ($1, $2, $3, 'Credential test', $4, 'main')",
            lab_id, user_id, team_id, format!("credential-{lab_id}")).execute(&pool).await.unwrap();
        for (id, role) in [(user_id, "editor"), (viewer_id, "viewer")] {
            sqlx::query!(
                "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, $4)",
                Uuid::new_v4(),
                lab_id,
                id,
                role
            )
            .execute(&pool)
            .await
            .unwrap();
        }
        let session_id = Uuid::new_v4();
        sqlx::query!("INSERT INTO athena_sessions (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, total_turns, total_cost_microusd) VALUES ($1, $2, $3, 'Credential test', 0, 0, 0, 0)",
            session_id, lab_id, user_id).execute(&pool).await.unwrap();
        let route = model_route_fixture::seed_model_route(
            &pool,
            team_id,
            "openai_chat_completions",
            "credential-test",
        )
        .await;
        let mut agents = std::collections::HashMap::new();
        for owner in [user_id, viewer_id, outsider_id] {
            let agent_id = Uuid::new_v4();
            // Durable Agents can outlive the owner's lab access. Managed calls
            // must exercise that authority check with an actual owned Agent.
            sqlx::query!(
                "INSERT INTO session_transcripts (id, session_id, user_id, ordinal, model_route_id, starter_preview, status, pending_directive_count) VALUES ($1, $2, $3, 1, $4, 'Credential test', 'idle', 0)",
                agent_id, session_id, owner, route.model_route_id,
            )
            .execute(&pool)
            .await
            .unwrap();
            agents.insert(owner, agent_id);
        }
        let cipher = Arc::new(CredentialCipher::from_keys(KEY, None).unwrap());
        let mut application = test_application(pool.clone(), 8).unwrap();
        application.launch_services.credential_cipher = Some(cipher.clone());
        let router = routes(
            application.store.clone(),
            AuthConfig::default(),
            Some(cipher.clone()),
        );
        Some(Self {
            pool,
            lab_id,
            user_id,
            viewer_id,
            outsider_id,
            session_id,
            agents,
            cipher,
            application,
            router,
        })
    }

    async fn call(
        &self,
        surface: Surface,
        user_id: Uuid,
        mut input: Value,
    ) -> Result<Value, Value> {
        match surface {
            Surface::Http => {
                let action = input["action"].as_str().unwrap().to_owned();
                let mut fields = input.as_object().unwrap().clone();
                fields.remove("action");
                let credential_id = fields.remove("credential_id");
                let base = format!("/api/v1/labs/{}/credentials", self.lab_id);
                let (method, path, body) = match action.as_str() {
                    "create" => {
                        let kind = fields.remove("credential_type").unwrap();
                        let path = if kind == "secret" {
                            "secrets"
                        } else {
                            "providers"
                        };
                        (
                            Method::POST,
                            format!("{base}/{path}"),
                            Some(Value::Object(fields)),
                        )
                    }
                    "update" => (
                        Method::PATCH,
                        format!("{base}/{}", credential_id.unwrap().as_str().unwrap()),
                        Some(Value::Object(fields)),
                    ),
                    "delete" => (
                        Method::DELETE,
                        format!("{base}/{}", credential_id.unwrap().as_str().unwrap()),
                        None,
                    ),
                    "get" => (
                        Method::GET,
                        format!("{base}/{}", credential_id.unwrap().as_str().unwrap()),
                        None,
                    ),
                    "list" => {
                        let query = fields
                            .iter()
                            .map(|(key, value)| {
                                format!(
                                    "{key}={}",
                                    value
                                        .as_str()
                                        .map(str::to_owned)
                                        .unwrap_or_else(|| value.to_string())
                                )
                            })
                            .collect::<Vec<_>>()
                            .join("&");
                        (Method::GET, format!("{base}?{query}"), None)
                    }
                    _ => panic!("unsupported test action"),
                };
                let (token, _) = issue_browser_session(&self.pool, &AuthConfig::default(), user_id)
                    .await
                    .unwrap();
                let response = self
                    .router
                    .clone()
                    .oneshot(
                        Request::builder()
                            .method(method)
                            .uri(path)
                            .header("Authorization", format!("Bearer {token}"))
                            .header("Content-Type", "application/json")
                            .body(body.map_or_else(Body::empty, |v| Body::from(v.to_string())))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let status = response.status();
                let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
                let output = if bytes.is_empty() {
                    Value::Null
                } else {
                    serde_json::from_slice(&bytes).unwrap()
                };
                if status.is_success() {
                    assert_eq!(
                        status,
                        match action.as_str() {
                            "create" => StatusCode::CREATED,
                            "delete" => StatusCode::NO_CONTENT,
                            _ => StatusCode::OK,
                        }
                    );
                    Ok(output)
                } else {
                    Err(output)
                }
            }
            Surface::Managed => {
                let transcript_id = self.agents[&user_id];
                let invocation_meta =
                    validate_and_classify_session_tool("athena_credential", &input)
                        .expect("managed calls passed the catalog boundary");
                let executor = SessionToolExecutor::new(
                    self.application.clone(),
                    SessionStreamFanout::new(self.pool.clone(), self.application.runtime.clone()),
                );
                let output = executor
                    .execute(SessionToolRequest {
                        command_id: Uuid::new_v4(),
                        lab_id: self.lab_id,
                        session_id: self.session_id,
                        transcript_id,
                        user_id,
                        tool_name: "athena_credential".into(),
                        tool_input: input,
                        invocation_meta,
                        routing_facts: ToolRoutingFacts {
                            actor: ToolActorRoute {
                                session_id: self.session_id,
                                transcript_id,
                                user_id,
                            },
                            target_attachment_id: None,
                            attachment_snapshot: vec![],
                            routing_error: None,
                            input_error: None,
                            model_tool_format: "function".into(),
                        },
                        cancellation: CancellationToken::new(),
                    })
                    .await;
                assert!(output.deferred_question.is_none());
                if output.is_error {
                    Err(output.value)
                } else {
                    Ok(output.value)
                }
            }
            Surface::McpLab | Surface::McpSession => {
                if surface == Surface::McpLab {
                    input["lab_id"] = json!(self.lab_id);
                } else {
                    input["session_id"] = json!(self.session_id);
                }
                self.application
                    .execute_external(
                        user_id,
                        "athena_credential".into(),
                        input,
                        CancellationToken::new(),
                    )
                    .await
                    .map_err(|error| serde_json::to_value(error).unwrap())
            }
        }
    }

    async fn payload(&self, kind: &str, id: Uuid) -> Option<String> {
        let encrypted = if kind == "secret" {
            Some(
                sqlx::query_scalar!("SELECT encrypted_value FROM credentials WHERE id = $1", id)
                    .fetch_one(&self.pool)
                    .await
                    .unwrap(),
            )
        } else {
            sqlx::query_scalar!("SELECT v.encrypted_value FROM provider_connection_secret_versions v JOIN provider_connections c ON c.active_secret_version_id = v.id WHERE c.id = $1", id)
                .fetch_one(&self.pool).await.unwrap()
        };
        encrypted.map(|encrypted| {
            assert_ne!(encrypted, VALUE);
            assert_ne!(encrypted, REPLACEMENT);
            self.cipher.decrypt(&encrypted).unwrap()
        })
    }

    async fn versions(&self, id: Uuid) -> (i64, i64) {
        let row = sqlx::query!("SELECT count(*) AS \"total!\", count(*) FILTER (WHERE is_active = false AND revoked_at IS NOT NULL) AS \"revoked!\" FROM provider_connection_secret_versions WHERE provider_connection_id = $1", id)
            .fetch_one(&self.pool).await.unwrap();
        (row.total, row.revoked)
    }
}

fn assert_metadata(output: &Value) {
    validate_session_tool_output("athena_credential", output).unwrap();
    assert!(output.get("value").is_none());
    assert!(output.get("encrypted_value").is_none());
    assert!(!output.to_string().contains(VALUE));
    assert!(!output.to_string().contains(REPLACEMENT));
}

fn assert_failure(error: Value, kind: &str) {
    assert_eq!(error["failure"]["kind"], kind, "{error}");
    assert_eq!(error["failure"]["certainty"], "known", "{error}");
    assert!(!error.to_string().contains(VALUE));
    assert!(!error.to_string().contains(REPLACEMENT));
}

fn creation(kind: &str, name: &str) -> Value {
    let mut input = json!({"action":"create", "credential_type":"secret", "name":name, "description":"initial", "value":VALUE});
    if kind != "secret" {
        input["credential_type"] = json!("provider");
        input["provider_type"] = json!(kind);
        input["config"] = json!({"region":"us-east-1", "old":"removed-on-replacement"});
        if kind == "shared_fs" {
            input.as_object_mut().unwrap().remove("value");
            input["config"] = json!({"allowed_prefixes":["/data/../shared/"]});
        }
    }
    input
}

#[tokio::test]
async fn credential_crud_surfaces_share_storage_rotation_and_metadata() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    for surface in SURFACES {
        for kind in ["secret", "gcs", "s3", "shared_fs"] {
            let name = format!("{surface:?}-{kind}");
            let create = creation(kind, &name);
            let created = f.call(surface, f.user_id, create.clone()).await.unwrap();
            assert_metadata(&created);
            let id: Uuid = serde_json::from_value(created["id"].clone()).unwrap();
            assert_eq!(created["lab_id"], json!(f.lab_id));
            assert_eq!(created["created_by"], json!(f.user_id));
            assert_eq!(
                f.payload(kind, id).await.as_deref(),
                if kind == "shared_fs" {
                    None
                } else {
                    Some(VALUE)
                }
            );
            if kind == "shared_fs" {
                assert_eq!(created["config"]["allowed_prefixes"], json!(["/shared"]));
            }
            assert_failure(
                f.call(surface, f.user_id, create).await.unwrap_err(),
                "conflict",
            );

            let mut patch = json!({"action":"update", "credential_id":id, "name":format!("{name}-renamed"), "description":null, "is_active":false});
            if kind != "shared_fs" {
                patch["value"] = json!(REPLACEMENT);
            }
            if kind != "secret" {
                patch["config"] = if kind == "shared_fs" {
                    json!({"allowed_prefixes":["/next/../data"]})
                } else {
                    json!({"region":"us-west-2"})
                };
            }
            let updated = f.call(surface, f.user_id, patch).await.unwrap();
            assert_metadata(&updated);
            assert_eq!(updated["id"], json!(id));
            assert_eq!(updated["description"], Value::Null);
            assert_eq!(updated["is_active"], false);
            if kind != "secret" {
                assert!(updated["config"].get("old").is_none());
            }
            assert_eq!(
                f.payload(kind, id).await.as_deref(),
                if kind == "shared_fs" {
                    None
                } else {
                    Some(REPLACEMENT)
                }
            );
            if matches!(kind, "gcs" | "s3") {
                assert_eq!(f.versions(id).await, (2, 1));
            }
            if kind == "shared_fs" {
                assert_eq!(f.versions(id).await, (1, 0));
            }

            let listed = f
                .call(
                    surface,
                    f.user_id,
                    json!({"action":"list", "active_only":true}),
                )
                .await
                .unwrap();
            assert!(!listed["credentials"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["id"] == json!(id)));
            let enabled = f
                .call(
                    surface,
                    f.user_id,
                    json!({"action":"update", "credential_id":id, "is_active":true}),
                )
                .await
                .unwrap();
            assert_eq!(enabled["description"], Value::Null);
            assert_eq!(enabled["config"], updated["config"]);
            assert_eq!(enabled["name"], updated["name"]);
            assert_eq!(
                enabled,
                f.call(
                    surface,
                    f.user_id,
                    json!({"action":"get", "credential_id":id})
                )
                .await
                .unwrap()
            );
            if matches!(kind, "gcs" | "s3") {
                assert_eq!(f.versions(id).await, (2, 1));
            }

            let reserved = f
                .call(
                    surface,
                    f.user_id,
                    creation(kind, &format!("{name}-reserved")),
                )
                .await
                .unwrap();
            assert_failure(f.call(surface, f.user_id, json!({"action":"update", "credential_id":id, "name":reserved["name"], "value":VALUE})).await.unwrap_err(), "conflict");
            assert_eq!(
                f.payload(kind, id).await.as_deref(),
                if kind == "shared_fs" {
                    None
                } else {
                    Some(REPLACEMENT)
                }
            );
            assert_eq!(
                enabled,
                f.call(
                    surface,
                    f.user_id,
                    json!({"action":"get", "credential_id":id})
                )
                .await
                .unwrap()
            );

            for deleted_id in [json!(id), reserved["id"].clone()] {
                let receipt = f
                    .call(
                        surface,
                        f.user_id,
                        json!({"action":"delete", "credential_id":deleted_id}),
                    )
                    .await
                    .unwrap();
                if surface != Surface::Http {
                    assert_eq!(receipt, json!({"credential_id":deleted_id, "deleted":true}));
                }
            }
            assert_failure(
                f.call(
                    surface,
                    f.user_id,
                    json!({"action":"get", "credential_id":id}),
                )
                .await
                .unwrap_err(),
                "not_found",
            );
            assert_failure(
                f.call(
                    surface,
                    f.user_id,
                    json!({"action":"delete", "credential_id":id}),
                )
                .await
                .unwrap_err(),
                "not_found",
            );
            if kind != "secret" {
                assert_eq!(f.versions(id).await, (0, 0));
            }
        }
    }
    let audits = sqlx::query!(
        "SELECT action, details FROM audit_logs WHERE lab_id = $1",
        f.lab_id
    )
    .fetch_all(&f.pool)
    .await
    .unwrap();
    // Per surface/kind: two creates, two successful updates, two deletes.
    assert_eq!(audits.len(), SURFACES.len() * 4 * 6);
    for audit in audits {
        let details = audit.details.unwrap_or_default();
        assert!(!details.contains(VALUE));
        assert!(!details.contains(REPLACEMENT));
        assert!(
            audit.action.starts_with("credential.")
                || audit.action.starts_with("provider_connection.")
        );
    }
}

#[tokio::test]
async fn credential_crud_enforces_read_manage_and_lab_scope_on_every_surface() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let credential = f
        .call(Surface::Http, f.user_id, creation("secret", "scoped"))
        .await
        .unwrap();
    for surface in SURFACES {
        for input in [
            json!({"action":"list"}),
            json!({"action":"get", "credential_id":credential["id"]}),
        ] {
            assert_metadata(&f.call(surface, f.viewer_id, input.clone()).await.unwrap());
            assert_failure(
                f.call(surface, f.outsider_id, input).await.unwrap_err(),
                "permission_denied",
            );
        }
        for input in [
            creation("secret", "forbidden"),
            creation("s3", "forbidden"),
            json!({"action":"update", "credential_id":credential["id"], "value":REPLACEMENT}),
            json!({"action":"delete", "credential_id":credential["id"]}),
        ] {
            assert_failure(
                f.call(surface, f.viewer_id, input.clone())
                    .await
                    .unwrap_err(),
                "permission_denied",
            );
            assert_failure(
                f.call(surface, f.outsider_id, input).await.unwrap_err(),
                "permission_denied",
            );
        }
    }
    let other = Fixture::new().await.unwrap();
    for surface in SURFACES {
        for input in [
            json!({"action":"get", "credential_id":credential["id"]}),
            json!({"action":"update", "credential_id":credential["id"], "value":REPLACEMENT}),
            json!({"action":"delete", "credential_id":credential["id"]}),
        ] {
            assert_failure(
                other.call(surface, other.user_id, input).await.unwrap_err(),
                "not_found",
            );
        }
    }
    let id = serde_json::from_value(credential["id"].clone()).unwrap();
    assert_eq!(f.payload("secret", id).await.as_deref(), Some(VALUE));
    let count = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM audit_logs WHERE lab_id = $1",
        f.lab_id
    )
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(count, 1, "denied mutations wrote no audit rows");
}

#[tokio::test]
async fn credential_crud_validation_is_shared_and_never_echoes_values() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let secret = f
        .call(Surface::Http, f.user_id, creation("secret", "validation"))
        .await
        .unwrap();
    for surface in SURFACES {
        assert_failure(f.call(surface, f.user_id, json!({"action":"update", "credential_id":secret["id"], "config":{}, "value":VALUE})).await.unwrap_err(), "invalid_argument");
        let mut shared = creation("shared_fs", &format!("invalid-{surface:?}"));
        shared["config"] = json!({"allowed_prefixes":["relative/path"]});
        assert_failure(
            f.call(surface, f.user_id, shared).await.unwrap_err(),
            "conflict",
        );
    }
    // Managed malformed calls are rejected before execution by the catalog
    // tests; exercise the external and HTTP admission boundaries here.
    for surface in [Surface::Http, Surface::McpLab, Surface::McpSession] {
        for input in [
            json!({"action":"create", "credential_type":"secret", "name":"missing"}),
            json!({"action":"create", "credential_type":"secret", "name":"empty", "value":""}),
            json!({"action":"create", "credential_type":"secret", "name":"mixed", "value":VALUE, "config":{}}),
            json!({"action":"update", "credential_id":secret["id"]}),
            json!({"action":"update", "credential_id":secret["id"], "value":null}),
            json!({"action":"update", "credential_id":secret["id"], "name":null}),
            json!({"action":"update", "credential_id":secret["id"], "config":null}),
            json!({"action":"update", "credential_id":secret["id"], "is_active":null}),
            json!({"action":"update", "credential_id":secret["id"], "credential_type":"provider", "value":VALUE}),
            json!({"action":"update", "credential_id":secret["id"], "provider_type":"s3", "value":VALUE}),
            json!({"action":"update", "credential_id":secret["id"], "value":{"nested":VALUE}}),
        ] {
            assert_failure(
                f.call(surface, f.user_id, input).await.unwrap_err(),
                "invalid_argument",
            );
        }
        for provider in ["gcs", "s3"] {
            for value in [Value::Null, json!(""), json!(" \n ")] {
                let input = json!({"action":"create", "credential_type":"provider", "provider_type":provider, "name":"missing-value", "value":value});
                assert_failure(
                    f.call(surface, f.user_id, input).await.unwrap_err(),
                    if surface == Surface::Http {
                        "conflict"
                    } else {
                        "invalid_argument"
                    },
                );
            }
        }
    }
    let error = credential_error(StoreError::Database(sqlx::Error::Protocol(VALUE.into())));
    assert!(!serde_json::to_string(&error).unwrap().contains(VALUE));
}

#[tokio::test]
async fn credential_crud_concurrent_provider_creation_has_one_winner_and_one_conflict() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let (managed, external) = tokio::join!(
        f.call(Surface::Managed, f.user_id, creation("s3", "concurrent")),
        f.call(Surface::McpLab, f.user_id, creation("s3", "concurrent")),
    );
    let (created, error) = match (managed, external) {
        (Ok(created), Err(error)) | (Err(error), Ok(created)) => (created, error),
        other => panic!("expected one committed create and one conflict: {other:?}"),
    };
    assert_failure(error, "conflict");
    let id = serde_json::from_value(created["id"].clone()).unwrap();
    assert_eq!(f.versions(id).await, (1, 0));
    assert_eq!(f.payload("s3", id).await.as_deref(), Some(VALUE));
    let audit_count = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM audit_logs WHERE lab_id = $1",
        f.lab_id
    )
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(audit_count, 1);
}
