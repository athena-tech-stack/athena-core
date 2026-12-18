//! Artifact metadata read family: list, search, get, and get-by-hash. Every row carries the
//! `data_access_kind`/`data_access_reason` capability classification (the
//! same pure core the access routes use) and the provider-connection name.

use crate::ApplicationError;

mod queries;
pub(crate) use queries::query_artifacts;

use athena_core_control_service::{
    crypto::CredentialCipher,
    store::{credentials as creds, PgCoreControlStore},
};
use athena_data_plane::artifact_access as access;
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json, Router,
};
use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde_json::Value;
use sqlx::PgPool;
use std::sync::Arc;
use uuid::Uuid;

use crate::auth::{authenticate_api_caller, authorize_api_lab_action, AuthConfig};

pub const MODULE_OWNER: &str = "artifact metadata reads";

#[derive(Clone)]
pub(crate) struct ArtifactsReadState {
    pub(crate) store: PgCoreControlStore,
    pub(crate) cipher: Option<Arc<CredentialCipher>>,
}

#[derive(Clone)]
struct ArtifactsReadHttpState {
    auth: AuthConfig,
    read: ArtifactsReadState,
}

pub fn public_api_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    cipher: Option<Arc<CredentialCipher>>,
) -> aide::axum::ApiRouter {
    let state = ArtifactsReadState { store, cipher };
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/artifacts",
            aide::axum::routing::get_with(list_artifacts, |op| {
                op.id("list_artifacts")
                    .tag("Artifacts")
                    .summary("List artifacts in a lab")
                    .description("List artifacts in a lab with optional run, node, MIME type, and sort filters.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/artifacts/search",
            aide::axum::routing::post_with(search_artifacts, |op| {
                op.id("search_artifacts")
                    .tag("Artifacts")
                    .summary("Search artifacts")
                    .description("Search lab artifacts by tags, content hash, name pattern, runs, and MIME type.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/artifacts/by-hash/:content_hash",
            aide::axum::routing::get_with(get_by_hash, |op| {
                op.id("get_artifact_by_hash")
                    .tag("Artifacts")
                    .summary("Look up an artifact by content hash")
                    .description("Find the latest artifact in a lab matching an exact content hash.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/artifacts/:artifact_id",
            aide::axum::routing::get_with(get_artifact, |op| {
                op.id("get_artifact")
                    .tag("Artifacts")
                    .summary("Get an artifact by ID")
                    .description("Retrieve metadata and access capabilities for a single artifact.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/artifacts/:artifact_id/lineage",
            aide::axum::routing::get_with(get_artifact_lineage, |op| {
                op.id("get_artifact_lineage")
                    .tag("Artifacts")
                    .summary("Get artifact lineage")
                    .description("Traverse upstream input and downstream output lineage for an artifact.")
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(ArtifactsReadHttpState { auth, read: state })
}

pub fn routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    cipher: Option<Arc<CredentialCipher>>,
) -> Router {
    public_api_routes(store, auth, cipher).into()
}

#[derive(serde::Serialize, JsonSchema)]
struct ArtifactLineageNodeResponse {
    id: Uuid,
    name: String,
    run_id: Option<Uuid>,
    node_id: Option<String>,
    created_at: String,
}

#[derive(serde::Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum ArtifactLineageAvailabilityResponse {
    Available,
    NoProducer,
    ProducerHistoryDeleted,
}

#[derive(serde::Serialize, JsonSchema)]
struct ArtifactLineageResponse {
    artifact_id: Uuid,
    artifact_name: String,
    availability: ArtifactLineageAvailabilityResponse,
    inputs: Vec<ArtifactLineageNodeResponse>,
    outputs: Vec<ArtifactLineageNodeResponse>,
}

fn lineage_node_response(
    row: athena_core_control_service::store::artifact_lineage::ArtifactLineageNode,
) -> ArtifactLineageNodeResponse {
    ArtifactLineageNodeResponse {
        id: row.id,
        name: row.name,
        run_id: row.run_id,
        node_id: row.node_id,
        created_at: row.created_at.to_rfc3339(),
    }
}

fn lineage_response(
    lineage: athena_core_control_service::store::artifact_lineage::ArtifactLineage,
) -> ArtifactLineageResponse {
    use athena_core_control_service::store::artifact_lineage::ArtifactLineageAvailability;
    let availability = match lineage.availability {
        ArtifactLineageAvailability::Available => ArtifactLineageAvailabilityResponse::Available,
        ArtifactLineageAvailability::NoProducer => ArtifactLineageAvailabilityResponse::NoProducer,
        ArtifactLineageAvailability::ProducerHistoryDeleted => {
            ArtifactLineageAvailabilityResponse::ProducerHistoryDeleted
        }
    };
    ArtifactLineageResponse {
        artifact_id: lineage.artifact_id,
        artifact_name: lineage.artifact_name,
        availability,
        inputs: lineage
            .inputs
            .into_iter()
            .map(lineage_node_response)
            .collect(),
        outputs: lineage
            .outputs
            .into_iter()
            .map(lineage_node_response)
            .collect(),
    }
}

/// Traverse resolved inputs through producing attempts in both directions.
async fn get_artifact_lineage(
    State(ArtifactsReadHttpState { auth, read: state }): State<ArtifactsReadHttpState>,
    crate::ApiPath(artifact_id): crate::ApiPath<Uuid>,
    headers: HeaderMap,
) -> Result<Json<ArtifactLineageResponse>, ApplicationError> {
    let lineage = athena_core_control_service::store::artifact_lineage::get_artifact_lineage(
        state.store.pool(),
        artifact_id,
    )
    .await
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let Some(lineage) = lineage else {
        return Err(detail(StatusCode::NOT_FOUND, "Artifact not found"));
    };
    admit_lab_member(&state, &auth, &headers, lineage.lab_id).await?;
    Ok(Json(lineage_response(lineage)))
}

fn lineage_json(
    lineage: athena_core_control_service::store::artifact_lineage::ArtifactLineage,
) -> Value {
    serde_json::to_value(lineage_response(lineage)).expect("artifact lineage serializes to JSON")
}

// ---------------------------------------------------------------------------
// Row shape + response building
// ---------------------------------------------------------------------------

#[derive(sqlx::FromRow)]
pub(crate) struct ArtifactRow {
    pub(crate) id: Uuid,
    pub(crate) content_hash: Option<String>,
    pub(crate) lab_id: Uuid,
    pub(crate) run_id: Option<Uuid>,
    pub(crate) source_state: String,
    pub(crate) node_id: Option<String>,
    pub(crate) created_by: Option<Uuid>,
    pub(crate) producer_attempt_id: Option<Uuid>,
    pub(crate) producer_attempt_number: Option<i32>,
    pub(crate) producer_attempt_status: Option<String>,
    pub(crate) output_node_id: Option<String>,
    pub(crate) name: String,
    pub(crate) format: Option<String>,
    pub(crate) mime_type: Option<String>,
    pub(crate) size_bytes: Option<i64>,
    pub(crate) tags: Vec<String>,
    pub(crate) metadata: Value,
    pub(crate) source_kind: String,
    pub(crate) external_uri: Option<String>,
    pub(crate) provider_connection_id: Option<Uuid>,
    pub(crate) params_hash: Option<String>,
    pub(crate) code_sha: Option<String>,
    pub(crate) reuse_kind: Option<String>,
    pub(crate) reuse_source_run_id: Option<Uuid>,
    pub(crate) reuse_source_artifact_id: Option<Uuid>,
    pub(crate) created_at: DateTime<Utc>,
}

pub(crate) async fn load_artifact_row(
    pool: &PgPool,
    artifact_id: Uuid,
) -> Result<Option<ArtifactRow>, sqlx::Error> {
    sqlx::query_as!(
        ArtifactRow,
        r#"
        SELECT artifact.id, artifact.content_hash, artifact.lab_id,
               artifact.run_id, artifact.node_id, artifact.created_by,
               CASE WHEN artifact.run_id IS NULL THEN 'none'
                    WHEN EXISTS (SELECT 1 FROM runs WHERE id = artifact.run_id) THEN 'available'
                    ELSE 'deleted' END AS "source_state!",
               artifact.name, artifact.format, artifact.mime_type,
               artifact.size_bytes, artifact.tags, artifact.metadata,
               artifact.source_kind, artifact.external_uri,
               artifact.provider_connection_id, artifact.params_hash, artifact.code_sha,
               artifact.producer_attempt_id,
               producer.attempt_number AS "producer_attempt_number?",
               producer.status AS "producer_attempt_status?",
               NULL::text AS "output_node_id?",
               NULL::text AS "reuse_kind?",
               NULL::uuid AS "reuse_source_run_id?",
               NULL::uuid AS "reuse_source_artifact_id?",
               artifact.created_at
        FROM artifacts artifact
        LEFT JOIN execution_attempts producer ON producer.id = artifact.producer_attempt_id
        WHERE artifact.id = $1
        "#,
        artifact_id,
    )
    .fetch_optional(pool)
    .await
}

/// Classify one row exactly as `describe_artifact_access` does, resolving
/// the provider payload through the credentials domain when linked.
async fn classify(
    state: &ArtifactsReadState,
    row: &ArtifactRow,
) -> (access::ArtifactAccessCapability, Option<String>) {
    let mut provider_name = None;
    let provider = match (row.provider_connection_id, &state.cipher) {
        (Some(provider_id), Some(cipher)) => {
            match creds::resolve_lab_provider_active_payload(
                state.store.pool(),
                cipher,
                row.lab_id,
                provider_id,
            )
            .await
            {
                Ok(Some((connection, payload))) => {
                    provider_name = Some(connection.name.clone());
                    Some(access::ProviderAccessInputs {
                        provider_type: connection.provider_type,
                        config: connection
                            .config_json
                            .unwrap_or_else(|| serde_json::json!({})),
                        payload,
                    })
                }
                _ => None,
            }
        }
        (Some(provider_id), None) => {
            // No cipher: the name still resolves; the payload cannot.
            provider_name = sqlx::query_scalar!(
                "SELECT name FROM provider_connections WHERE id = $1 AND lab_id = $2",
                provider_id,
                row.lab_id,
            )
            .fetch_optional(state.store.pool())
            .await
            .ok()
            .flatten();
            None
        }
        _ => None,
    };
    let inputs = access::ArtifactAccessInputs {
        source_kind: row.source_kind.clone(),
        content_hash: row.content_hash.clone(),
        external_uri: row.external_uri.clone(),
        mime_type: row.mime_type.clone(),
        provider,
    };
    (access::describe_artifact_access(&inputs), provider_name)
}

#[derive(serde::Serialize, JsonSchema)]
struct ArtifactProducerAttemptResponse {
    id: Uuid,
    number: Option<i32>,
    status: Option<String>,
}

#[derive(serde::Serialize, JsonSchema)]
struct ArtifactReuseResponse {
    kind: String,
    source_run_id: Option<Uuid>,
    source_artifact_id: Option<Uuid>,
}

#[derive(serde::Serialize, JsonSchema)]
struct ArtifactResponse {
    id: Uuid,
    content_hash: Option<String>,
    lab_id: Uuid,
    run_id: Option<Uuid>,
    source_state: String,
    node_id: Option<String>,
    created_by: Option<Uuid>,
    producer_attempt: Option<ArtifactProducerAttemptResponse>,
    output_node_id: Option<String>,
    name: String,
    format: Option<String>,
    mime_type: Option<String>,
    size_bytes: Option<i64>,
    tags: Vec<String>,
    metadata: Value,
    source_kind: String,
    external_uri: Option<String>,
    provider_connection_id: Option<Uuid>,
    provider_connection_name: Option<String>,
    data_access_kind: String,
    data_access_reason: String,
    params_hash: Option<String>,
    code_sha: Option<String>,
    reuse: Option<ArtifactReuseResponse>,
    created_at: String,
}

#[derive(serde::Serialize, JsonSchema)]
struct ArtifactListResponse {
    artifacts: Vec<ArtifactResponse>,
    total: i64,
    has_more: bool,
}

async fn artifact_response(state: &ArtifactsReadState, row: ArtifactRow) -> ArtifactResponse {
    let (capability, provider_name) = classify(state, &row).await;
    let reuse = row.reuse_kind.map(|kind| ArtifactReuseResponse {
        kind,
        source_run_id: row.reuse_source_run_id,
        source_artifact_id: row.reuse_source_artifact_id,
    });
    let producer_attempt = row
        .producer_attempt_id
        .filter(|_| row.producer_attempt_number.is_some())
        .map(|id| ArtifactProducerAttemptResponse {
            id,
            number: row.producer_attempt_number,
            status: row.producer_attempt_status,
        });
    ArtifactResponse {
        id: row.id,
        content_hash: row.content_hash,
        lab_id: row.lab_id,
        run_id: row.run_id,
        source_state: row.source_state,
        node_id: row.node_id,
        created_by: row.created_by,
        producer_attempt,
        output_node_id: row.output_node_id,
        name: row.name,
        format: row.format,
        mime_type: row.mime_type,
        size_bytes: row.size_bytes,
        tags: row.tags,
        metadata: row.metadata,
        source_kind: row.source_kind,
        external_uri: row.external_uri,
        provider_connection_id: row.provider_connection_id,
        provider_connection_name: provider_name,
        data_access_kind: capability.data_access_kind.to_string(),
        data_access_reason: capability.data_access_reason.to_string(),
        params_hash: row.params_hash,
        code_sha: row.code_sha,
        reuse,
        created_at: row.created_at.to_rfc3339(),
    }
}

pub(crate) async fn artifact_json(state: &ArtifactsReadState, row: ArtifactRow) -> Value {
    serde_json::to_value(artifact_response(state, row).await)
        .expect("artifact response serializes to JSON")
}

// ---------------------------------------------------------------------------
// Shared admission + errors
// ---------------------------------------------------------------------------

async fn admit_lab_member(
    state: &ArtifactsReadState,
    auth: &AuthConfig,
    headers: &HeaderMap,
    lab_id: Uuid,
) -> Result<(), ApplicationError> {
    let principal = authenticate_api_caller(state.store.pool(), auth, headers).await?;
    authorize_api_lab_action(
        &state.store,
        &principal,
        lab_id,
        athena_core_control::LabAction::ViewArtifacts,
    )
    .await
    .map(|_| ())
}

fn detail(status: StatusCode, message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(status, message)
}

// ---------------------------------------------------------------------------
// Filters shared by list and search
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Default, serde::Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ArtifactSortBy {
    #[default]
    CreatedAt,
    SizeBytes,
    Name,
}

#[derive(Clone, Copy, Default, serde::Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ArtifactSortOrder {
    Asc,
    #[default]
    Desc,
}

#[derive(Clone, Copy, Default, serde::Deserialize, JsonSchema)]
pub(crate) struct ArtifactSort {
    #[serde(default)]
    pub(crate) sort_by: ArtifactSortBy,
    #[serde(default)]
    pub(crate) sort_order: ArtifactSortOrder,
}

pub(crate) struct ArtifactFilters {
    pub(crate) kind: Option<String>,
    pub(crate) lab_id: Uuid,
    pub(crate) run_ids: Vec<Uuid>,
    pub(crate) node_id: Option<String>,
    pub(crate) mime_type: Option<String>,
    pub(crate) tags: Vec<String>,
    pub(crate) content_hash: Option<String>,
    pub(crate) name_pattern: Option<String>,
    pub(crate) sort: ArtifactSort,
    pub(crate) limit: i64,
    pub(crate) offset: i64,
}

async fn list_response(
    state: &ArtifactsReadState,
    filters: ArtifactFilters,
) -> Result<Json<ArtifactListResponse>, ApplicationError> {
    let (rows, total, has_more) = query_artifacts(state, &filters).await?;
    let mut artifacts = Vec::with_capacity(rows.len());
    for row in rows {
        artifacts.push(artifact_response(state, row).await);
    }
    Ok(Json(ArtifactListResponse {
        artifacts,
        total,
        has_more,
    }))
}

// ---------------------------------------------------------------------------
// Routes
// ---------------------------------------------------------------------------

#[derive(serde::Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ListQuery {
    lab_id: Uuid,
    run_id: Option<Uuid>,
    run_ids: Option<String>,
    node_id: Option<String>,
    mime_type: Option<String>,
    #[serde(flatten)]
    sort: ArtifactSort,
    #[serde(default = "default_limit")]
    limit: i64,
    #[serde(default)]
    offset: i64,
}

fn default_limit() -> i64 {
    100
}

async fn list_artifacts(
    State(ArtifactsReadHttpState { auth, read: state }): State<ArtifactsReadHttpState>,
    crate::ApiQuery(query): crate::ApiQuery<ListQuery>,
    headers: HeaderMap,
) -> Result<Json<ArtifactListResponse>, ApplicationError> {
    admit_lab_member(&state, &auth, &headers, query.lab_id).await?;
    if query.run_id.is_some() && query.run_ids.as_deref().unwrap_or("").trim() != "" {
        return Err(detail(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Provide either run_id or run_ids, not both",
        ));
    }
    let mut run_ids: Vec<Uuid> = Vec::new();
    if let Some(run_id) = query.run_id {
        run_ids.push(run_id);
    }
    if let Some(raw) = query.run_ids.as_deref() {
        for part in raw.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            match Uuid::parse_str(part) {
                Ok(id) => run_ids.push(id),
                Err(_) => {
                    return Err(detail(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        format!("Invalid run id '{part}'"),
                    ))
                }
            }
        }
    }
    list_response(
        &state,
        ArtifactFilters {
            kind: None,
            lab_id: query.lab_id,
            run_ids,
            node_id: query.node_id,
            mime_type: query.mime_type,
            tags: Vec::new(),
            content_hash: None,
            name_pattern: None,
            sort: query.sort,
            limit: query.limit.clamp(1, 1000),
            offset: query.offset.max(0),
        },
    )
    .await
}

#[derive(serde::Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct SearchBody {
    lab_id: Uuid,
    run_id: Option<Uuid>,
    run_ids: Option<Vec<Uuid>>,
    node_id: Option<String>,
    mime_type: Option<String>,
    tags: Option<Vec<String>>,
    content_hash: Option<String>,
    name_pattern: Option<String>,
    #[serde(flatten)]
    sort: ArtifactSort,
    #[serde(default = "default_limit")]
    limit: i64,
    #[serde(default)]
    offset: i64,
}

async fn search_artifacts(
    State(ArtifactsReadHttpState { auth, read: state }): State<ArtifactsReadHttpState>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<SearchBody>,
) -> Result<Json<ArtifactListResponse>, ApplicationError> {
    admit_lab_member(&state, &auth, &headers, body.lab_id).await?;
    if body.run_id.is_some() && body.run_ids.as_deref().map(|ids| !ids.is_empty()) == Some(true) {
        return Err(detail(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Provide either run_id or run_ids, not both",
        ));
    }
    let mut run_ids = body.run_ids.unwrap_or_default();
    if let Some(run_id) = body.run_id {
        run_ids.push(run_id);
    }
    list_response(
        &state,
        ArtifactFilters {
            kind: None,
            lab_id: body.lab_id,
            run_ids,
            node_id: body.node_id,
            mime_type: body.mime_type,
            tags: body.tags.unwrap_or_default(),
            content_hash: body.content_hash,
            name_pattern: body.name_pattern,
            sort: body.sort,
            limit: body.limit.clamp(1, 1000),
            offset: body.offset.max(0),
        },
    )
    .await
}

async fn get_artifact(
    State(ArtifactsReadHttpState { auth, read: state }): State<ArtifactsReadHttpState>,
    crate::ApiPath(artifact_id): crate::ApiPath<Uuid>,
    headers: HeaderMap,
) -> Result<Json<ArtifactResponse>, ApplicationError> {
    let row = load_artifact_row(state.store.pool(), artifact_id)
        .await
        .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let Some(row) = row else {
        return Err(detail(StatusCode::NOT_FOUND, "Artifact not found"));
    };
    admit_lab_member(&state, &auth, &headers, row.lab_id).await?;
    Ok(Json(artifact_response(&state, row).await))
}

pub(crate) async fn execute_session_artifact_tool_for_user(
    store: &PgCoreControlStore,
    user_id: Uuid,
    lab_id: Uuid,
    cipher: Option<Arc<CredentialCipher>>,
    operation: &str,
    input: &Value,
    run_ids: Vec<Uuid>,
) -> Result<Value, ApplicationError> {
    athena_core_control_service::store::lab_access::require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ViewArtifacts,
    )
    .await
    .map_err(|error| match error {
        athena_core_control_service::store::StoreError::Forbidden(message) => {
            detail(StatusCode::FORBIDDEN, message)
        }
        other => detail(StatusCode::INTERNAL_SERVER_ERROR, other.to_string()),
    })?;
    let state = ArtifactsReadState {
        store: store.clone(),
        cipher,
    };
    match operation {
        "search" => {
            let strings = |field: &str| {
                input
                    .get(field)
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            };
            let optional = |field: &str| {
                input
                    .get(field)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_string)
            };
            let Json(value) = list_response(
                &state,
                ArtifactFilters {
                    kind: None,
                    lab_id,
                    run_ids,
                    node_id: optional("node_id"),
                    mime_type: optional("mime_type"),
                    tags: strings("tags"),
                    content_hash: optional("content_hash"),
                    name_pattern: optional("name_pattern"),
                    sort: serde_json::from_value(input.clone()).map_err(|error| {
                        detail(StatusCode::UNPROCESSABLE_ENTITY, error.to_string())
                    })?,
                    limit: input
                        .get("limit")
                        .and_then(Value::as_i64)
                        .unwrap_or(10)
                        .clamp(1, 100),
                    offset: input
                        .get("offset")
                        .and_then(Value::as_i64)
                        .unwrap_or(0)
                        .max(0),
                },
            )
            .await?;
            Ok(serde_json::to_value(value).expect("artifact list serializes to JSON"))
        }
        "get" | "lineage" => {
            let artifact_id = input
                .get("artifact_id")
                .and_then(Value::as_str)
                .and_then(|value| Uuid::parse_str(value.trim()).ok())
                .ok_or_else(|| {
                    detail(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "artifact_id must be a UUID",
                    )
                })?;
            if operation == "lineage" {
                let lineage =
                    athena_core_control_service::store::artifact_lineage::get_artifact_lineage(
                        store.pool(),
                        artifact_id,
                    )
                    .await
                    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
                    .filter(|lineage| lineage.lab_id == lab_id)
                    .ok_or_else(|| detail(StatusCode::NOT_FOUND, "Artifact not found"))?;
                return Ok(lineage_json(lineage));
            }
            let row = load_artifact_row(store.pool(), artifact_id)
                .await
                .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
            let row = row.ok_or_else(|| detail(StatusCode::NOT_FOUND, "Artifact not found"))?;
            if row.lab_id != lab_id {
                return Err(detail(StatusCode::NOT_FOUND, "Artifact not found"));
            }
            Ok(artifact_json(&state, row).await)
        }
        _ => Err(detail(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("unsupported artifact operation: {operation}"),
        )),
    }
}

#[derive(serde::Deserialize, JsonSchema)]
struct ByHashQuery {
    lab_id: Uuid,
}

pub(crate) async fn load_artifact_by_hash(
    pool: &PgPool,
    lab_id: Uuid,
    content_hash: &str,
) -> Result<Option<ArtifactRow>, sqlx::Error> {
    sqlx::query_as!(
        ArtifactRow,
        r#"
        SELECT artifact.id, artifact.content_hash, artifact.lab_id,
               artifact.run_id, artifact.node_id, artifact.created_by,
               CASE WHEN artifact.run_id IS NULL THEN 'none'
                    WHEN EXISTS (SELECT 1 FROM runs WHERE id = artifact.run_id) THEN 'available'
                    ELSE 'deleted' END AS "source_state!",
               artifact.name, artifact.format, artifact.mime_type,
               artifact.size_bytes, artifact.tags, artifact.metadata,
               artifact.source_kind, artifact.external_uri,
               artifact.provider_connection_id, artifact.params_hash, artifact.code_sha,
               artifact.producer_attempt_id,
               producer.attempt_number AS "producer_attempt_number?",
               producer.status AS "producer_attempt_status?",
               NULL::text AS "output_node_id?",
               NULL::text AS "reuse_kind?",
               NULL::uuid AS "reuse_source_run_id?",
               NULL::uuid AS "reuse_source_artifact_id?",
               artifact.created_at
        FROM artifacts artifact
        LEFT JOIN execution_attempts producer ON producer.id = artifact.producer_attempt_id
        WHERE artifact.lab_id = $1 AND artifact.content_hash = $2
        ORDER BY artifact.created_at DESC LIMIT 1
        "#,
        lab_id,
        content_hash,
    )
    .fetch_optional(pool)
    .await
}

async fn get_by_hash(
    State(ArtifactsReadHttpState { auth, read: state }): State<ArtifactsReadHttpState>,
    crate::ApiPath(content_hash): crate::ApiPath<String>,
    crate::ApiQuery(query): crate::ApiQuery<ByHashQuery>,
    headers: HeaderMap,
) -> Result<Json<ArtifactResponse>, ApplicationError> {
    admit_lab_member(&state, &auth, &headers, query.lab_id).await?;
    let row = load_artifact_by_hash(state.store.pool(), query.lab_id, &content_hash)
        .await
        .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let Some(row) = row else {
        return Err(detail(StatusCode::NOT_FOUND, "Artifact not found"));
    };
    Ok(Json(artifact_response(&state, row).await))
}
