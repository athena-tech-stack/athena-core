//! Native usage reads: team usage (admin, Decimal money), the storage summary
//! and per-lab breakdown, and personal usage. Turn metering is recorded
//! durably by the Rust turn driver and hosted usage consumer.

use athena_core_control::TeamAction;
use athena_core_control_service::store::{
    authorization::load_effective_team_role, PgCoreControlStore, StoreError,
};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use uuid::Uuid;

use crate::auth::{authenticate_human_user, AuthConfig};
use crate::edition::EditionExtension;

pub const MODULE_OWNER: &str = "usage and storage reads";

#[derive(Clone)]
struct UsageState {
    store: PgCoreControlStore,
    auth: AuthConfig,
    edition: EditionExtension,
}

pub fn routes(store: PgCoreControlStore, auth: AuthConfig, edition: EditionExtension) -> Router {
    let state = UsageState {
        store,
        auth,
        edition,
    };
    Router::new()
        .route("/api/teams/:team_id/usage", get(team_usage))
        .route("/api/teams/:team_id/usage/me", get(personal_usage))
        .route("/api/teams/:team_id/usage/storage", get(team_storage))
        .route(
            "/api/teams/:team_id/usage/storage/breakdown",
            get(storage_breakdown),
        )
        .with_state(state)
}

fn error_response(status: StatusCode, detail: String) -> Response {
    crate::ApplicationError::known_from_status(status, detail).into_response()
}

fn store_error(error: StoreError) -> Response {
    crate::ApplicationError::known_from_store_error(error).into_response()
}

fn usage_days(raw: Option<&str>) -> Result<i64, Response> {
    match raw {
        None => Ok(30),
        Some(raw) => raw
            .parse::<i64>()
            .ok()
            .filter(|days| (1..=365).contains(days))
            .ok_or_else(|| {
                error_response(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "days must be an integer between 1 and 365".to_string(),
                )
            }),
    }
}

async fn authorize_team(
    state: &UsageState,
    headers: &HeaderMap,
    team_id: Uuid,
    action: TeamAction,
) -> Result<Uuid, Response> {
    let user = authenticate_human_user(state.store.pool(), &state.auth, headers)
        .await
        .map_err(IntoResponse::into_response)?;
    let role = load_effective_team_role(state.store.pool(), team_id, user.user_id)
        .await
        .map_err(store_error)?;
    let Some(_) = role else {
        return Err(error_response(
            StatusCode::NOT_FOUND,
            "Team membership not found".to_string(),
        ));
    };
    state
        .store
        .authorize_team_action(team_id, user.user_id, action)
        .await
        .map_err(|error| match (action, error) {
            (TeamAction::ViewUsage, StoreError::Forbidden(_)) => error_response(
                StatusCode::FORBIDDEN,
                "Only team admins can view team usage".to_string(),
            ),
            (_, error) => store_error(error),
        })?;
    Ok(user.user_id)
}

#[derive(Debug, Serialize)]
struct ModelUsageProjection {
    model: String,
    cost_usd: Option<f64>,
    count: i64,
}

#[derive(Debug, sqlx::FromRow)]
struct TeamUsageItemRow {
    created_at: chrono::DateTime<chrono::Utc>,
    model: String,
    input_tokens: i64,
    output_tokens: i64,
    cost_usd: Option<Decimal>,
    connection_scope: String,
    turn_source: String,
    usage_details: Option<Value>,
    email: Option<String>,
}

#[derive(Debug, sqlx::FromRow)]
struct MemberUsageRow {
    user_id: Uuid,
    email: String,
    cost_usd: Option<Decimal>,
    count: i64,
}

#[derive(Debug, sqlx::FromRow)]
struct ModelUsageRow {
    model: String,
    cost_usd: Option<Decimal>,
    count: i64,
}

#[derive(Debug, sqlx::FromRow)]
struct LabUsageRow {
    lab_id: Option<Uuid>,
    lab_name: Option<String>,
    cost_usd: Option<Decimal>,
    count: i64,
}

#[derive(Debug, sqlx::FromRow)]
struct TurnSourceUsageRow {
    turn_source: String,
    cost_usd: Option<Decimal>,
    count: i64,
}

#[derive(Debug, sqlx::FromRow)]
struct TeamExecutionUsageRow {
    total_attempts: i64,
    executed_attempts: i64,
    cached_attempts: i64,
    succeeded_attempts: i64,
    failed_attempts: i64,
    total_compute_ms: i64,
    total_gpu_ms: i64,
}

#[derive(Debug)]
struct TeamUsageAggregates {
    total_cost_usd: Decimal,
    by_member: Vec<MemberUsageRow>,
    by_model: Vec<ModelUsageRow>,
    by_lab: Vec<LabUsageRow>,
    by_turn_source: Vec<TurnSourceUsageRow>,
    execution: TeamExecutionUsageRow,
}

#[derive(Debug)]
struct TeamUsageSnapshot {
    items: Vec<TeamUsageItemRow>,
    total_cost_usd: Decimal,
    by_member: Vec<MemberUsageRow>,
    by_model: Vec<ModelUsageRow>,
    by_lab: Vec<LabUsageRow>,
    by_turn_source: Vec<TurnSourceUsageRow>,
    execution: TeamExecutionUsageRow,
}

#[derive(Debug, sqlx::FromRow)]
struct PersonalUsageItemRow {
    created_at: chrono::DateTime<chrono::Utc>,
    model: String,
    input_tokens: i64,
    output_tokens: i64,
    cost_usd: Option<Decimal>,
    connection_scope: String,
    turn_source: String,
    usage_details: Option<Value>,
}

#[derive(Debug)]
struct PersonalUsageSnapshot {
    total_cost_usd: Decimal,
    items: Vec<PersonalUsageItemRow>,
}

async fn team_usage_items_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    team_id: Uuid,
    window_start: chrono::DateTime<chrono::Utc>,
    cutoff: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<TeamUsageItemRow>, sqlx::Error> {
    sqlx::query_as!(
        TeamUsageItemRow,
        "SELECT l.created_at, model.model_key AS model, l.input_tokens, l.output_tokens, \
                l.cost_usd, connection.scope AS connection_scope, l.turn_source, l.usage_details, \
                u.email AS \"email?\" \
         FROM usage_ledger l \
         JOIN models model ON model.id = l.model_id \
         JOIN inference_connections connection ON connection.id = l.inference_connection_id \
         LEFT JOIN users u ON u.id = l.user_id \
         WHERE l.team_id = $1 AND l.created_at >= $2 AND l.created_at <= $3 \
         ORDER BY l.created_at DESC, l.id DESC LIMIT 500",
        team_id,
        window_start,
        cutoff,
    )
    .fetch_all(&mut **tx)
    .await
}

async fn team_usage_aggregates_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    team_id: Uuid,
    window_start: chrono::DateTime<chrono::Utc>,
    cutoff: chrono::DateTime<chrono::Utc>,
) -> Result<TeamUsageAggregates, sqlx::Error> {
    let total = sqlx::query_scalar!(
        "SELECT COALESCE(SUM(cost_usd), 0)::numeric AS \"total!\" \
         FROM usage_ledger \
         WHERE team_id = $1 AND created_at >= $2 AND created_at <= $3",
        team_id,
        window_start,
        cutoff,
    )
    .fetch_one(&mut **tx)
    .await?;
    let member_rows = sqlx::query_as!(
        MemberUsageRow,
        "SELECT l.user_id AS \"user_id!\", COALESCE(u.email, '') AS \"email!\", \
                SUM(l.cost_usd)::numeric AS \"cost_usd?\", COUNT(*)::bigint AS \"count!\" \
         FROM usage_ledger l LEFT JOIN users u ON u.id = l.user_id \
         WHERE l.team_id = $1 AND l.created_at >= $2 AND l.created_at <= $3 \
               AND l.user_id IS NOT NULL \
         GROUP BY l.user_id, u.email \
         ORDER BY SUM(l.cost_usd) DESC, l.user_id",
        team_id,
        window_start,
        cutoff,
    )
    .fetch_all(&mut **tx)
    .await?;
    let model_rows = sqlx::query_as!(
        ModelUsageRow,
        "SELECT model.model_key AS model, SUM(usage.cost_usd)::numeric AS \"cost_usd?\", \
                COUNT(*)::bigint AS \"count!\" \
         FROM usage_ledger usage \
         JOIN models model ON model.id = usage.model_id \
         WHERE usage.team_id = $1 AND usage.created_at >= $2 AND usage.created_at <= $3 \
         GROUP BY model.id, model.model_key \
         ORDER BY SUM(usage.cost_usd) DESC NULLS LAST, model.model_key",
        team_id,
        window_start,
        cutoff,
    )
    .fetch_all(&mut **tx)
    .await?;
    let lab_rows = sqlx::query_as!(
        LabUsageRow,
        "SELECT usage.lab_id AS \"lab_id?\", lab.name AS \"lab_name?\", \
                SUM(usage.cost_usd)::numeric AS \"cost_usd?\", COUNT(*)::bigint AS \"count!\" \
         FROM usage_ledger usage \
         LEFT JOIN labs lab ON lab.id = usage.lab_id \
         WHERE usage.team_id = $1 AND usage.created_at >= $2 AND usage.created_at <= $3 \
         GROUP BY usage.lab_id, lab.name \
         ORDER BY SUM(usage.cost_usd) DESC NULLS LAST, lab.name NULLS LAST, usage.lab_id",
        team_id,
        window_start,
        cutoff,
    )
    .fetch_all(&mut **tx)
    .await?;
    let turn_source_rows = sqlx::query_as!(
        TurnSourceUsageRow,
        "SELECT turn_source, SUM(cost_usd)::numeric AS \"cost_usd?\", \
                COUNT(*)::bigint AS \"count!\" \
         FROM usage_ledger \
         WHERE team_id = $1 AND created_at >= $2 AND created_at <= $3 \
         GROUP BY turn_source \
         ORDER BY turn_source",
        team_id,
        window_start,
        cutoff,
    )
    .fetch_all(&mut **tx)
    .await?;
    let execution = sqlx::query_as!(
        TeamExecutionUsageRow,
        "SELECT COUNT(*)::bigint AS \"total_attempts!\", \
                COUNT(*) FILTER (WHERE resolution = 'executed')::bigint AS \"executed_attempts!\", \
                COUNT(*) FILTER (WHERE resolution = 'cached')::bigint AS \"cached_attempts!\", \
                COUNT(*) FILTER (WHERE status = 'succeeded')::bigint AS \"succeeded_attempts!\", \
                COUNT(*) FILTER (WHERE status = 'failed')::bigint AS \"failed_attempts!\", \
                COALESCE(SUM(duration_ms), 0)::bigint AS \"total_compute_ms!\", \
                COALESCE(SUM(duration_ms * gpu_count::bigint), 0)::bigint AS \"total_gpu_ms!\" \
         FROM execution_usage_ledger \
         WHERE team_id = $1 AND completed_at >= $2 AND completed_at <= $3",
        team_id,
        window_start,
        cutoff,
    )
    .fetch_one(&mut **tx)
    .await?;
    Ok(TeamUsageAggregates {
        total_cost_usd: total,
        by_member: member_rows,
        by_model: model_rows,
        by_lab: lab_rows,
        by_turn_source: turn_source_rows,
        execution,
    })
}

async fn load_team_usage_snapshot(
    pool: &sqlx::PgPool,
    team_id: Uuid,
    days: i64,
) -> Result<TeamUsageSnapshot, StoreError> {
    let mut tx = pool.begin().await?;
    sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    let cutoff = sqlx::query_scalar!(r#"SELECT transaction_timestamp() AS "cutoff!""#)
        .fetch_one(&mut *tx)
        .await?;
    let window_start = cutoff - chrono::Duration::days(days);
    let items = team_usage_items_tx(&mut tx, team_id, window_start, cutoff).await?;
    let aggregates = team_usage_aggregates_tx(&mut tx, team_id, window_start, cutoff).await?;
    tx.commit().await?;
    Ok(TeamUsageSnapshot {
        items,
        total_cost_usd: aggregates.total_cost_usd,
        by_member: aggregates.by_member,
        by_model: aggregates.by_model,
        by_lab: aggregates.by_lab,
        by_turn_source: aggregates.by_turn_source,
        execution: aggregates.execution,
    })
}

async fn team_usage(
    State(state): State<UsageState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
    crate::ApiQuery(params): crate::ApiQuery<HashMap<String, String>>,
) -> Result<Json<Value>, Response> {
    authorize_team(&state, &headers, team_id, TeamAction::ViewUsage).await?;
    let days = usage_days(params.get("days").map(String::as_str))?;
    // The bounded activity list and every complete aggregate come from one
    // repeatable-read snapshot with one exact time window.
    let snapshot = load_team_usage_snapshot(state.store.pool(), team_id, days)
        .await
        .map_err(store_error)?;

    let items: Vec<Value> = snapshot
        .items
        .into_iter()
        .map(|row| {
            json!({
                "date": row.created_at.to_rfc3339(),
                "model": row.model,
                "input_tokens": row.input_tokens,
                "output_tokens": row.output_tokens,
                "cost_usd": row.cost_usd.and_then(|value| value.to_f64()),
                "connection_scope": row.connection_scope,
                "turn_source": row.turn_source,
                "user_email": row.email,
                "usage_details": row.usage_details,
            })
        })
        .collect();
    let by_member: Vec<Value> = snapshot
        .by_member
        .into_iter()
        .map(|row| {
            json!({
                "user_id": row.user_id.to_string(),
                "email": row.email,
                "cost_usd": row.cost_usd.and_then(|value| value.to_f64()),
                "count": row.count,
            })
        })
        .collect();
    let by_model: Vec<ModelUsageProjection> = snapshot
        .by_model
        .into_iter()
        .map(|row| ModelUsageProjection {
            model: row.model,
            cost_usd: row.cost_usd.and_then(|value| value.to_f64()),
            count: row.count,
        })
        .collect();
    let by_lab: Vec<Value> = snapshot
        .by_lab
        .into_iter()
        .map(|row| {
            json!({
                "lab_id": row.lab_id.map(|lab_id| lab_id.to_string()),
                "lab_name": row.lab_name,
                "cost_usd": row.cost_usd.and_then(|value| value.to_f64()),
                "count": row.count,
            })
        })
        .collect();
    let by_turn_source: Vec<Value> = snapshot
        .by_turn_source
        .into_iter()
        .map(|row| {
            json!({
                "turn_source": row.turn_source,
                "cost_usd": row.cost_usd.and_then(|value| value.to_f64()),
                "count": row.count,
            })
        })
        .collect();
    Ok(Json(json!({
        "total_cost_usd": snapshot.total_cost_usd.to_f64().unwrap_or(0.0),
        "items": items,
        "by_member": by_member,
        "by_model": by_model,
        "by_lab": by_lab,
        "by_turn_source": by_turn_source,
        "execution": {
            "total_attempts": snapshot.execution.total_attempts,
            "executed_attempts": snapshot.execution.executed_attempts,
            "cached_attempts": snapshot.execution.cached_attempts,
            "succeeded_attempts": snapshot.execution.succeeded_attempts,
            "failed_attempts": snapshot.execution.failed_attempts,
            "total_compute_ms": snapshot.execution.total_compute_ms,
            "total_gpu_ms": snapshot.execution.total_gpu_ms,
        },
    })))
}

/// Canonical exact-byte storage projection shared by the core and hosted HTTP
/// surfaces. `team_storage_usage` owns the serialized aggregate used by quota
/// and billing; the component reads expose which physical namespaces comprise
/// that aggregate without leaking the persistence field name onto the wire.
#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct TeamStorageProjection {
    pub billable_storage_bytes: i64,
    pub managed_artifact_bytes: i64,
    pub code_bundle_bytes: i64,
}

/// One lab's exact physical storage and durable object counts. Counts are
/// intentionally counts, not byte estimates.
#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct LabStorageProjection {
    pub lab_id: Uuid,
    pub lab_name: String,
    pub billable_storage_bytes: i64,
    pub managed_artifact_bytes: i64,
    pub code_bundle_bytes: i64,
    pub run_count: i64,
    pub event_count: i64,
    pub artifact_count: i64,
    pub execution_output_count: i64,
}

pub async fn load_team_storage_projection(
    pool: &sqlx::PgPool,
    team_id: Uuid,
) -> Result<TeamStorageProjection, sqlx::Error> {
    sqlx::query_as!(
        TeamStorageProjection,
        r#"WITH
        artifact_usage AS (
            SELECT COALESCE(SUM(blob.size_bytes), 0)::bigint AS bytes
            FROM managed_artifact_blobs blob
            JOIN labs lab ON lab.id = blob.lab_id
            WHERE lab.team_id = $1
        ),
        distinct_bundles AS (
            SELECT bundle.lab_id, bundle.content_hash,
                   MAX(bundle.size_bytes)::bigint AS size_bytes
            FROM code_bundles bundle
            JOIN labs lab ON lab.id = bundle.lab_id
            WHERE lab.team_id = $1
            GROUP BY bundle.lab_id, bundle.content_hash
        ),
        bundle_usage AS (
            SELECT COALESCE(SUM(size_bytes), 0)::bigint AS bytes
            FROM distinct_bundles
        )
        SELECT usage.managed_blob_bytes AS "billable_storage_bytes!",
               artifact_usage.bytes AS "managed_artifact_bytes!",
               bundle_usage.bytes AS "code_bundle_bytes!"
        FROM artifact_usage
        CROSS JOIN bundle_usage
        JOIN team_storage_usage usage ON usage.team_id = $1"#,
        team_id,
    )
    .fetch_one(pool)
    .await
}

pub async fn load_team_storage_breakdown(
    pool: &sqlx::PgPool,
    team_id: Uuid,
) -> Result<Vec<LabStorageProjection>, sqlx::Error> {
    sqlx::query_as!(
        LabStorageProjection,
        r#"WITH
        team_labs AS (
            SELECT lab.id, lab.name
            FROM labs lab
            WHERE lab.team_id = $1
        ),
        run_usage AS (
            SELECT run.lab_id, COUNT(run.id)::bigint AS count
            FROM team_labs lab
            JOIN runs run ON run.lab_id = lab.id
            GROUP BY run.lab_id
        ),
        event_usage AS (
            SELECT run.lab_id, COUNT(event.id)::bigint AS count
            FROM team_labs lab
            JOIN runs run ON run.lab_id = lab.id
            JOIN events event ON event.run_id = run.id
            GROUP BY run.lab_id
        ),
        artifact_usage AS (
            SELECT artifact.lab_id, COUNT(artifact.id)::bigint AS count
            FROM team_labs lab
            JOIN artifacts artifact ON artifact.lab_id = lab.id
            GROUP BY artifact.lab_id
        ),
        output_usage AS (
            SELECT output.lab_id, COUNT(output.id)::bigint AS count
            FROM team_labs lab
            JOIN execution_outputs output ON output.lab_id = lab.id
            WHERE NOT output.is_list_page AND output.deleted_at IS NULL
            GROUP BY output.lab_id
        ),
        managed_artifact_usage AS (
            SELECT blob.lab_id, COALESCE(SUM(blob.size_bytes), 0)::bigint AS bytes
            FROM team_labs lab
            JOIN managed_artifact_blobs blob ON blob.lab_id = lab.id
            GROUP BY blob.lab_id
        ),
        distinct_bundles AS (
            SELECT bundle.lab_id, bundle.content_hash,
                   MAX(bundle.size_bytes)::bigint AS size_bytes
            FROM team_labs lab
            JOIN code_bundles bundle ON bundle.lab_id = lab.id
            GROUP BY bundle.lab_id, bundle.content_hash
        ),
        bundle_usage AS (
            SELECT bundle.lab_id, COALESCE(SUM(bundle.size_bytes), 0)::bigint AS bytes
            FROM distinct_bundles bundle
            GROUP BY bundle.lab_id
        )
        SELECT lab.id AS "lab_id!",
               lab.name AS "lab_name!",
               (COALESCE(managed_artifact_usage.bytes, 0)
                + COALESCE(bundle_usage.bytes, 0))::bigint AS "billable_storage_bytes!",
               COALESCE(managed_artifact_usage.bytes, 0)::bigint AS "managed_artifact_bytes!",
               COALESCE(bundle_usage.bytes, 0)::bigint AS "code_bundle_bytes!",
               COALESCE(run_usage.count, 0)::bigint AS "run_count!",
               COALESCE(event_usage.count, 0)::bigint AS "event_count!",
               COALESCE(artifact_usage.count, 0)::bigint AS "artifact_count!",
               COALESCE(output_usage.count, 0)::bigint AS "execution_output_count!"
        FROM team_labs lab
        LEFT JOIN run_usage ON run_usage.lab_id = lab.id
        LEFT JOIN event_usage ON event_usage.lab_id = lab.id
        LEFT JOIN artifact_usage ON artifact_usage.lab_id = lab.id
        LEFT JOIN output_usage ON output_usage.lab_id = lab.id
        LEFT JOIN managed_artifact_usage ON managed_artifact_usage.lab_id = lab.id
        LEFT JOIN bundle_usage ON bundle_usage.lab_id = lab.id
        ORDER BY lab.name ASC, lab.id ASC"#,
        team_id,
    )
    .fetch_all(pool)
    .await
}

pub fn storage_usage_percent(billable_storage_bytes: i64, limit_bytes: i64) -> f64 {
    if limit_bytes <= 0 {
        return 0.0;
    }
    (billable_storage_bytes as f64 / limit_bytes as f64 * 1000.0).round() / 10.0
}

#[derive(Debug, Serialize)]
struct TeamStorageSummaryResponse {
    #[serde(flatten)]
    storage: TeamStorageProjection,
    limit_bytes: i64,
    usage_percent: f64,
}

async fn team_storage(
    State(state): State<UsageState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
) -> Result<Json<Value>, Response> {
    authorize_team(&state, &headers, team_id, TeamAction::ViewStorage).await?;
    let storage = load_team_storage_projection(state.store.pool(), team_id)
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    let limit_bytes = state
        .edition
        .limits
        .team_limits(state.store.pool(), team_id)
        .await
        .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
        .storage_policy
        .limit_bytes();
    let usage_percent = storage_usage_percent(storage.billable_storage_bytes, limit_bytes);
    serde_json::to_value(TeamStorageSummaryResponse {
        storage,
        limit_bytes,
        usage_percent,
    })
    .map(Json)
    .map_err(|error| error_response(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))
}

async fn storage_breakdown(
    State(state): State<UsageState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
) -> Result<Json<Value>, Response> {
    authorize_team(&state, &headers, team_id, TeamAction::ViewStorage).await?;
    let labs = load_team_storage_breakdown(state.store.pool(), team_id)
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
    Ok(Json(json!({ "labs": labs })))
}

async fn load_personal_usage_snapshot(
    pool: &sqlx::PgPool,
    team_id: Uuid,
    user_id: Uuid,
    days: i64,
) -> Result<PersonalUsageSnapshot, StoreError> {
    // The activity table is capped independently from the full-window total.
    let total_cost_usd = sqlx::query_scalar!(
        "SELECT COALESCE(SUM(cost_usd), 0)::numeric AS \"total!\" \
         FROM usage_ledger \
         WHERE team_id = $1 AND user_id = $2 \
               AND created_at >= now() - ($3 || ' days')::interval",
        team_id,
        user_id,
        days.to_string(),
    )
    .fetch_one(pool)
    .await?;
    let items = sqlx::query_as!(
        PersonalUsageItemRow,
        "SELECT usage.created_at, model.model_key AS model, usage.input_tokens, \
                usage.output_tokens, usage.cost_usd, \
                connection.scope AS connection_scope, usage.turn_source, usage.usage_details \
         FROM usage_ledger usage \
         JOIN models model ON model.id = usage.model_id \
         JOIN inference_connections connection ON connection.id = usage.inference_connection_id \
         WHERE usage.team_id = $1 AND usage.user_id = $2 \
               AND usage.created_at >= now() - ($3 || ' days')::interval \
         ORDER BY usage.created_at DESC LIMIT 500",
        team_id,
        user_id,
        days.to_string(),
    )
    .fetch_all(pool)
    .await?;
    Ok(PersonalUsageSnapshot {
        total_cost_usd,
        items,
    })
}

async fn personal_usage(
    State(state): State<UsageState>,
    headers: HeaderMap,
    crate::ApiPath(team_id): crate::ApiPath<Uuid>,
    crate::ApiQuery(params): crate::ApiQuery<HashMap<String, String>>,
) -> Result<Json<Value>, Response> {
    let user_id = authorize_team(&state, &headers, team_id, TeamAction::View).await?;
    let days = usage_days(params.get("days").map(String::as_str))?;
    let snapshot = load_personal_usage_snapshot(state.store.pool(), team_id, user_id, days)
        .await
        .map_err(store_error)?;
    let items: Vec<Value> = snapshot
        .items
        .into_iter()
        .map(|row| {
            json!({
                "date": row.created_at.to_rfc3339(),
                "model": row.model,
                "input_tokens": row.input_tokens,
                "output_tokens": row.output_tokens,
                "cost_usd": row.cost_usd.and_then(|value| value.to_f64()),
                "connection_scope": row.connection_scope,
                "turn_source": row.turn_source,
                "user_email": Value::Null,
                "usage_details": row.usage_details,
            })
        })
        .collect();
    Ok(Json(json!({
        "total_cost_usd": snapshot.total_cost_usd.to_f64().unwrap_or(0.0),
        "items": items,
    })))
}

#[cfg(test)]
mod usage_window_contract_tests {
    use super::*;

    #[test]
    fn usage_days_defaults_and_accepts_the_bounded_window() {
        assert_eq!(usage_days(None).expect("default"), 30);
        assert_eq!(usage_days(Some("1")).expect("lower bound"), 1);
        assert_eq!(usage_days(Some("365")).expect("upper bound"), 365);
    }

    #[test]
    fn usage_days_rejects_invalid_or_out_of_range_values() {
        for raw in ["", "oops", "0", "-1", "366"] {
            assert!(
                usage_days(Some(raw)).is_err(),
                "unexpectedly accepted {raw}"
            );
        }
    }

    #[test]
    fn model_usage_preserves_the_count_wire_field() {
        let value = serde_json::to_value(ModelUsageProjection {
            model: "model".to_string(),
            cost_usd: Some(1.0),
            count: 2,
        })
        .expect("model usage projection");
        assert_eq!(value["count"], 2);
        assert!(value.get("request_count").is_none());
    }
}

#[cfg(test)]
mod usage_snapshot_pg_tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;

    static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    async fn test_pool() -> Option<sqlx::PgPool> {
        let Ok(database_url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
            println!("skipped: ATHENA_TEST_DATABASE_URL not set");
            return None;
        };
        Some(
            PgPoolOptions::new()
                .max_connections(4)
                .connect(&database_url)
                .await
                .expect("connect to ATHENA_TEST_DATABASE_URL"),
        )
    }

    async fn seed_team(pool: &sqlx::PgPool, team_id: Uuid) {
        sqlx::query!(
            "INSERT INTO teams (id, name, slug, created_at) \
             VALUES ($1, 'Usage snapshot test', $2, now())",
            team_id,
            format!("usage-snapshot-{team_id}"),
        )
        .execute(pool)
        .await
        .expect("seed usage team");
    }

    async fn cleanup_team(pool: &sqlx::PgPool, team_id: Uuid, user_ids: &[Uuid]) {
        sqlx::query!("DELETE FROM usage_ledger WHERE team_id = $1", team_id)
            .execute(pool)
            .await
            .expect("delete usage rows");
        sqlx::query!("DELETE FROM users WHERE id = ANY($1)", user_ids)
            .execute(pool)
            .await
            .expect("delete usage users");
        sqlx::query!("DELETE FROM teams WHERE id = $1", team_id)
            .execute(pool)
            .await
            .expect("delete usage team");
    }

    #[tokio::test]
    async fn usage_queries_share_one_repeatable_read_snapshot() {
        let _guard = TEST_LOCK.lock().await;
        let Some(pool) = test_pool().await else {
            return;
        };
        let team_id = Uuid::new_v4();
        let user_id = Uuid::new_v4();
        seed_team(&pool, team_id).await;
        sqlx::query!(
            "INSERT INTO users \
                 (id, email, is_active, email_verified, personal_team_id, selected_team_id, created_at) \
             VALUES ($1, $2, true, true, $3, $3, now())",
            user_id,
            format!("usage-{user_id}@example.test"),
            team_id,
        )
        .execute(&pool)
        .await
        .expect("seed usage user");
        sqlx::query!(
            "INSERT INTO team_members (id, team_id, user_id, role, created_at) \
             VALUES ($1, $2, $3, 'admin', now())",
            Uuid::new_v4(),
            team_id,
            user_id,
        )
        .execute(&pool)
        .await
        .expect("seed usage membership");
        sqlx::query!(
            "INSERT INTO usage_ledger \
                 (id, user_id, team_id, session_id, input_tokens, output_tokens, num_turns, \
                  cost_usd, model_id, model_route_id, inference_connection_id, created_at) \
             SELECT $1, $2, $3, $4, 1, 1, 1, $5, route.model_id, route.id, \
                    route.inference_connection_id, now() - interval '2 minutes' \
             FROM model_routes route \
             JOIN inference_connections connection ON connection.id = route.inference_connection_id \
             WHERE connection.scope = 'installation' \
             ORDER BY route.sort_order, route.id LIMIT 1",
            Uuid::new_v4(),
            user_id,
            team_id,
            format!("base-{team_id}"),
            Decimal::ONE,
        )
        .execute(&pool)
        .await
        .expect("seed committed usage");

        let mut writer = pool.begin().await.expect("begin concurrent writer");
        sqlx::query!(
            "INSERT INTO usage_ledger \
                 (id, user_id, team_id, session_id, input_tokens, output_tokens, num_turns, \
                  cost_usd, model_id, model_route_id, inference_connection_id, created_at) \
             SELECT $1, $2, $3, $4, 2, 2, 1, $5, route.model_id, route.id, \
                    route.inference_connection_id, now() - interval '1 minute' \
             FROM model_routes route \
             JOIN inference_connections connection ON connection.id = route.inference_connection_id \
             WHERE connection.scope = 'installation' \
             ORDER BY route.sort_order, route.id LIMIT 1",
            Uuid::new_v4(),
            user_id,
            team_id,
            format!("late-{team_id}"),
            Decimal::from(2),
        )
        .execute(&mut *writer)
        .await
        .expect("seed uncommitted usage");

        let mut reader = pool.begin().await.expect("begin usage reader");
        sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *reader)
            .await
            .expect("set snapshot isolation");
        let cutoff = sqlx::query_scalar!(r#"SELECT transaction_timestamp() AS "cutoff!""#)
            .fetch_one(&mut *reader)
            .await
            .expect("capture cutoff");
        let window_start = cutoff - chrono::Duration::days(30);
        let items = team_usage_items_tx(&mut reader, team_id, window_start, cutoff)
            .await
            .expect("read activity snapshot");
        writer.commit().await.expect("commit concurrent usage");
        let aggregates = team_usage_aggregates_tx(&mut reader, team_id, window_start, cutoff)
            .await
            .expect("read aggregate snapshot");
        reader.commit().await.expect("commit usage reader");

        assert_eq!(items.len(), 1);
        assert_eq!(aggregates.total_cost_usd, Decimal::ONE);
        assert_eq!(aggregates.by_member.len(), 1);
        assert_eq!(aggregates.by_member[0].cost_usd, Some(Decimal::ONE));
        assert_eq!(aggregates.by_member[0].count, 1);
        assert_eq!(aggregates.by_model.len(), 1);
        assert_eq!(aggregates.by_lab.len(), 1);
        assert_eq!(aggregates.by_lab[0].lab_id, None);
        assert_eq!(aggregates.by_lab[0].lab_name, None);
        assert_eq!(aggregates.by_lab[0].cost_usd, Some(Decimal::ONE));
        assert_eq!(aggregates.by_lab[0].count, 1);
        let expected_model: String = sqlx::query_scalar!(
            "SELECT model.model_key FROM model_routes route \
             JOIN models model ON model.id = route.model_id \
             JOIN inference_connections connection ON connection.id = route.inference_connection_id \
             WHERE connection.scope = 'installation' \
             ORDER BY route.sort_order, route.id LIMIT 1"
        )
        .fetch_one(&pool)
        .await
        .expect("managed model key");
        assert_eq!(aggregates.by_model[0].model, expected_model);

        let fresh = load_team_usage_snapshot(&pool, team_id, 30)
            .await
            .expect("fresh usage snapshot");
        assert_eq!(fresh.items.len(), 2);
        assert_eq!(fresh.total_cost_usd, Decimal::from(3));
        assert_eq!(fresh.by_model.iter().map(|row| row.count).sum::<i64>(), 2);
        assert_eq!(fresh.by_lab.iter().map(|row| row.count).sum::<i64>(), 2);
        assert_eq!(fresh.by_lab.len(), 1);
        assert_eq!(fresh.by_lab[0].lab_id, None);
        assert_eq!(
            fresh
                .by_model
                .iter()
                .filter_map(|row| row.cost_usd)
                .sum::<Decimal>(),
            fresh.total_cost_usd
        );

        cleanup_team(&pool, team_id, &[user_id]).await;
    }

    #[tokio::test]
    async fn complete_usage_summaries_are_not_capped_with_activity() {
        let _guard = TEST_LOCK.lock().await;
        let Some(pool) = test_pool().await else {
            return;
        };
        let team_id = Uuid::new_v4();
        seed_team(&pool, team_id).await;
        sqlx::query!(
            "INSERT INTO usage_ledger \
                 (id, team_id, session_id, input_tokens, output_tokens, num_turns, cost_usd, \
                  model_id, model_route_id, inference_connection_id, created_at) \
             SELECT md5($1::uuid::text || ':' || item::text)::uuid, $1::uuid, \
                    'bulk-' || item::text, 1, 1, 1, 0.010000, route.model_id, route.id, \
                    route.inference_connection_id, now() - interval '1 day' \
             FROM generate_series(1, 501) AS item \
             CROSS JOIN LATERAL ( \
                 SELECT route.* FROM model_routes route \
                 JOIN inference_connections connection \
                   ON connection.id = route.inference_connection_id \
                 WHERE connection.scope = 'installation' \
                 ORDER BY route.sort_order, route.id LIMIT 1 \
             ) route",
            team_id,
        )
        .execute(&pool)
        .await
        .expect("seed capped activity window");
        sqlx::query!(
            "INSERT INTO usage_ledger \
                 (id, team_id, session_id, input_tokens, output_tokens, num_turns, cost_usd, \
                  model_id, model_route_id, inference_connection_id, created_at) \
             SELECT $1, $2, $3, 1, 1, 1, 99.000000, route.model_id, route.id, \
                    route.inference_connection_id, now() - interval '31 days' \
             FROM model_routes route \
             JOIN inference_connections connection ON connection.id = route.inference_connection_id \
             WHERE connection.scope = 'installation' \
             ORDER BY route.sort_order, route.id LIMIT 1",
            Uuid::new_v4(),
            team_id,
            format!("old-{team_id}"),
        )
        .execute(&pool)
        .await
        .expect("seed out-of-window usage");

        let snapshot = load_team_usage_snapshot(&pool, team_id, 30)
            .await
            .expect("load capped usage snapshot");
        assert_eq!(snapshot.items.len(), 500);
        assert_eq!(snapshot.total_cost_usd, Decimal::new(501, 2));
        assert!(snapshot.by_member.is_empty());
        assert_eq!(
            snapshot.by_model.iter().map(|row| row.count).sum::<i64>(),
            501
        );
        assert_eq!(
            snapshot
                .by_model
                .iter()
                .filter_map(|row| row.cost_usd)
                .sum::<Decimal>(),
            snapshot.total_cost_usd
        );
        assert_eq!(snapshot.by_lab.len(), 1);
        assert_eq!(snapshot.by_lab[0].lab_id, None);
        assert_eq!(snapshot.by_lab[0].lab_name, None);
        assert_eq!(snapshot.by_lab[0].count, 501);
        assert_eq!(snapshot.by_lab[0].cost_usd, Some(snapshot.total_cost_usd));

        cleanup_team(&pool, team_id, &[]).await;
    }

    #[tokio::test]
    async fn personal_usage_is_scoped_to_one_team() {
        let _guard = TEST_LOCK.lock().await;
        let Some(pool) = test_pool().await else {
            return;
        };
        let selected_team_id = Uuid::new_v4();
        let other_team_id = Uuid::new_v4();
        let user_id = Uuid::new_v4();
        let model_id = Uuid::new_v4();
        let connection_id = Uuid::new_v4();
        let route_id = Uuid::new_v4();
        seed_team(&pool, selected_team_id).await;
        seed_team(&pool, other_team_id).await;
        sqlx::query!(
            "INSERT INTO users \
                 (id, email, is_active, email_verified, personal_team_id, selected_team_id, created_at) \
             VALUES ($1, $2, true, true, $3, $3, now())",
            user_id,
            format!("personal-usage-{user_id}@example.test"),
            selected_team_id,
        )
        .execute(&pool)
        .await
        .expect("seed personal usage user");
        sqlx::query!(
            "INSERT INTO team_members (id, team_id, user_id, role, created_at) \
             VALUES ($1, $2, $3, 'admin', now())",
            Uuid::new_v4(),
            selected_team_id,
            user_id,
        )
        .execute(&pool)
        .await
        .expect("seed personal usage membership");
        sqlx::query!(
            "INSERT INTO models \
                 (id, scope, team_id, model_key, name, label, provenance, \
                  context_window_tokens, auto_compact_input_tokens, is_active, sort_order) \
             VALUES ($1, 'team', $2, $3, $3, $3, 'test', 100000, 90000, true, 0)",
            model_id,
            selected_team_id,
            format!("personal-usage-{model_id}"),
        )
        .execute(&pool)
        .await
        .expect("seed personal usage model");
        sqlx::query!(
            "INSERT INTO inference_connections \
                 (id, scope, name, endpoint_url, auth_mode, secret_source, is_active, bootstrap_key) \
             VALUES ($1, 'installation', $2, 'https://inference.test/v1', 'none', 'none', true, $3)",
            connection_id,
            format!("personal-usage-{connection_id}"),
            format!("personal-usage-{connection_id}"),
        )
        .execute(&pool)
        .await
        .expect("seed personal usage connection");
        sqlx::query!(
            "INSERT INTO model_routes \
                 (id, model_id, inference_connection_id, adapter, \
                  is_active, sort_order) \
             VALUES ($1, $2, $3, 'anthropic_messages', true, 0)",
            route_id,
            model_id,
            connection_id,
        )
        .execute(&pool)
        .await
        .expect("seed personal usage route");

        for (team_id, input_tokens, cost_usd) in [
            (selected_team_id, 11_i64, Decimal::ONE),
            (other_team_id, 22_i64, Decimal::from(2)),
        ] {
            sqlx::query!(
                "INSERT INTO usage_ledger \
                     (id, user_id, team_id, session_id, input_tokens, output_tokens, num_turns, \
                      cost_usd, model_id, model_route_id, inference_connection_id, created_at) \
                 VALUES ($1, $2, $3, $4, $5, 1, 1, $6, $7, $8, $9, \
                         now() - interval '1 minute')",
                Uuid::new_v4(),
                user_id,
                team_id,
                format!("personal-{team_id}"),
                input_tokens,
                cost_usd,
                model_id,
                route_id,
                connection_id,
            )
            .execute(&pool)
            .await
            .expect("seed personal usage row");
        }

        let snapshot = load_personal_usage_snapshot(&pool, selected_team_id, user_id, 30)
            .await
            .expect("load selected-team personal usage");
        assert_eq!(snapshot.total_cost_usd, Decimal::ONE);
        assert_eq!(snapshot.items.len(), 1);
        assert_eq!(snapshot.items[0].input_tokens, 11);

        cleanup_team(&pool, other_team_id, &[]).await;
        sqlx::query!(
            "DELETE FROM usage_ledger WHERE team_id = $1",
            selected_team_id
        )
        .execute(&pool)
        .await
        .expect("delete selected-team personal usage rows");
        sqlx::query!("DELETE FROM model_routes WHERE id = $1", route_id)
            .execute(&pool)
            .await
            .expect("delete personal usage route");
        sqlx::query!("DELETE FROM models WHERE id = $1", model_id)
            .execute(&pool)
            .await
            .expect("delete personal usage model");
        sqlx::query!(
            "DELETE FROM inference_connections WHERE id = $1",
            connection_id
        )
        .execute(&pool)
        .await
        .expect("delete personal usage connection");
        cleanup_team(&pool, selected_team_id, &[user_id]).await;
    }
}

#[cfg(test)]
mod storage_contract_tests {
    use super::*;
    use std::collections::BTreeSet;

    fn object_keys(value: &Value) -> BTreeSet<&str> {
        value
            .as_object()
            .expect("JSON object")
            .keys()
            .map(String::as_str)
            .collect()
    }

    #[test]
    fn team_storage_summary_has_one_exact_byte_contract() {
        let value = serde_json::to_value(TeamStorageSummaryResponse {
            storage: TeamStorageProjection {
                billable_storage_bytes: 30,
                managed_artifact_bytes: 20,
                code_bundle_bytes: 10,
            },
            limit_bytes: 100,
            usage_percent: 30.0,
        })
        .expect("storage summary");

        assert_eq!(
            object_keys(&value),
            BTreeSet::from([
                "billable_storage_bytes",
                "code_bundle_bytes",
                "limit_bytes",
                "managed_artifact_bytes",
                "usage_percent",
            ])
        );
    }

    #[test]
    fn lab_storage_projection_exposes_counts_without_synthetic_bytes() {
        let value = serde_json::to_value(LabStorageProjection {
            lab_id: Uuid::nil(),
            lab_name: "Lab".to_string(),
            billable_storage_bytes: 30,
            managed_artifact_bytes: 20,
            code_bundle_bytes: 10,
            run_count: 2,
            event_count: 3,
            artifact_count: 4,
            execution_output_count: 5,
        })
        .expect("lab storage projection");

        assert_eq!(
            object_keys(&value),
            BTreeSet::from([
                "artifact_count",
                "billable_storage_bytes",
                "code_bundle_bytes",
                "event_count",
                "execution_output_count",
                "lab_id",
                "managed_artifact_bytes",
                "lab_name",
                "run_count",
            ])
        );
    }

    #[test]
    fn usage_percent_uses_the_exact_managed_byte_aggregate() {
        assert_eq!(storage_usage_percent(1, 3), 33.3);
        assert_eq!(storage_usage_percent(100, 0), 0.0);
    }
}
