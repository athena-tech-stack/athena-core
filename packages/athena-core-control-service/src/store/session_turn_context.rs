//! Durable read models and allocation helpers for model turn context.

use serde_json::Value;
use sqlx::PgPool;
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

use super::{session_turns::compaction_summary_cutoff, StoreError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnContextActor {
    pub session_id: Uuid,
    pub transcript_id: Uuid,
    pub user_id: Uuid,
    pub display_name: Option<String>,
}

/// One model-visible transcript row selected inside the durable context
/// snapshot transaction. Transport projection belongs to the caller.
#[derive(Debug, Clone, PartialEq)]
pub struct TurnContextTranscriptItem {
    pub seq: i64,
    pub kind: String,
    pub payload: Value,
    pub role: String,
    pub turn_id: String,
}

/// The complete durable context snapshot selected for one worker assignment.
/// This is a store projection, not a remotely callable core-control surface.
#[derive(Debug, Clone, PartialEq)]
pub struct TurnContextInputs {
    /// Private execution identity selected with the provider-visible context.
    /// The owning transcript, stable user ID, and optional display name are
    /// projected to the runtime worker; session identity remains server-side.
    pub actor: TurnContextActor,
    /// Ordered private surface pins corresponding to `attachment_payloads`.
    /// This is never serialized into the runtime-worker request.
    pub attachment_pins: Vec<super::session_attachments::AttachmentContextPin>,
    pub transcript_items: Vec<TurnContextTranscriptItem>,
    /// Latest materialized ingress when compaction covers the entire ingress tail.
    pub compacted_ingress: Option<(String, Value)>,
    pub latest_summary: Option<Value>,
    pub provider_state: Option<Value>,
    pub attachment_payloads: Vec<Value>,
    /// Active or outcome-uncertain endpoint process handles owned by this
    /// private transcript. Rebuilt from durable rows for every model sample.
    pub process_session_payloads: Vec<Value>,
    /// Eligible authoring daemons captured with the exact attachment routes.
    /// This is private control-plane context and is not serialized directly
    /// into the worker protocol.
    pub authoring_compute_endpoints: Vec<TurnAuthoringComputeEndpoint>,
    pub connected_compute_endpoint_count: i32,
    pub model_route_id: Uuid,
    pub thinking: Option<athena_core_control::inference::ThinkingChoice>,
    pub approval_mode: String,
    pub session_title: String,
    pub session_user_settings: super::session_patch::SessionUserSettings,
    pub context_generation: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnAuthoringComputeEndpoint {
    pub compute_endpoint_id: Uuid,
    pub name: String,
    pub machine_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::FromRow)]
pub struct ModelContextPolicy {
    pub context_window_tokens: i64,
    pub auto_compact_input_tokens: i64,
}

pub async fn model_context_policy(
    pool: &PgPool,
    model_route_id: Uuid,
) -> Result<Option<ModelContextPolicy>, StoreError> {
    Ok(athena_core_control_service::query_as_checked!(
        "SELECT model.context_window_tokens, model.auto_compact_input_tokens \
         FROM model_routes route \
         JOIN models model ON model.id = route.model_id \
         WHERE route.id = $1 AND route.is_active = true AND model.is_active = true",
        model_route_id,
    )
    .fetch_optional(pool)
    .await?)
}

/// The next turn_index for a transcript.
pub async fn next_turn_index(pool: &PgPool, transcript_id: Uuid) -> Result<i32, StoreError> {
    let max: Option<i32> = sqlx::query_scalar!(
        "SELECT MAX(turn_index) FROM session_turns WHERE transcript_id = $1",
        transcript_id,
    )
    .fetch_one(pool)
    .await?;
    Ok(max.unwrap_or(-1) + 1)
}

/// Allocate the next logical index and carry the latest provider continuation
/// into the new turn's durable before-state.
pub async fn next_turn_context(
    pool: &PgPool,
    transcript_id: Uuid,
) -> Result<(i32, i64, Option<Value>), StoreError> {
    let context_generation: i64 = sqlx::query_scalar!(
        "SELECT context_generation FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(pool)
    .await?;
    let latest = athena_core_control_service::query_as_checked!(
        (i32, Option<Value>),
        "SELECT turn_index, \
                CASE WHEN context_generation = $2 THEN provider_state_after ELSE NULL END \
         FROM session_turns WHERE transcript_id = $1 ORDER BY turn_index DESC LIMIT 1",
        transcript_id,
        context_generation
    )
    .fetch_optional(pool)
    .await?;
    Ok(match latest {
        Some((turn_index, provider_state)) => (
            turn_index.saturating_add(1),
            context_generation,
            provider_state,
        ),
        None => (0, context_generation, None),
    })
}

#[derive(sqlx::FromRow)]
struct TurnContextTranscriptItemRow {
    seq: i32,
    role: String,
    kind: String,
    payload: Value,
    turn_id: Option<Uuid>,
}

#[derive(sqlx::FromRow)]
struct TurnContextSummaryRow {
    seq: i32,
    payload: Value,
}

/// Select transcript items, the latest compaction summary and provider
/// continuation state, attachment projections, and session config in one
/// durable snapshot.
pub async fn turn_context_inputs(
    pool: &PgPool,
    session_id: Uuid,
    transcript_id: Uuid,
) -> Result<TurnContextInputs, StoreError> {
    super::read_snapshot::retry_read_snapshot(
        || turn_context_inputs_once(pool, session_id, transcript_id),
        StoreError::is_retryable_transaction_failure,
    )
    .await
}

async fn turn_context_inputs_once(
    pool: &PgPool,
    session_id: Uuid,
    transcript_id: Uuid,
) -> Result<TurnContextInputs, StoreError> {
    // One lifecycle transaction owns the complete context projection. Session
    // and transcript locks prevent model changes, archival, transcript close,
    // and canonical session-first attachment mutations from interleaving a
    // mixed provider/continuation/surface snapshot. PostgreSQL can abort this
    // repeatable-read transaction when a concurrent session writer commits
    // while the session row lock is waiting; the public entry point restarts
    // the complete snapshot on a serialization failure or deadlock.
    let mut tx = pool.begin().await?;
    sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await?;
    super::session_lifecycle::lock_active_transcript_for_session(
        &mut tx,
        session_id,
        transcript_id,
    )
    .await?;
    let actor = athena_core_control_service::query_as_checked!(
        (Uuid, Option<String>),
        "SELECT transcript.user_id, actor.display_name \
         FROM session_transcripts transcript \
         JOIN users actor ON actor.id = transcript.user_id \
         WHERE transcript.id = $1 AND transcript.session_id = $2 \
           AND transcript.ended_at IS NULL",
        transcript_id,
        session_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "SessionTranscript",
        id: transcript_id,
    })?;
    let (actor_user_id, actor_display_name) = actor;
    let latest_summary = sqlx::query_as!(
        TurnContextSummaryRow,
        "SELECT seq, payload FROM session_transcript_items \
         WHERE transcript_id = $1 AND kind = 'compaction_summary' \
           AND visible_to_model = true \
         ORDER BY seq DESC LIMIT 1",
        transcript_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    let covers_through_seq = latest_summary
        .as_ref()
        .map(|summary| compaction_summary_cutoff(summary.seq, &summary.payload))
        .transpose()?;
    let items = sqlx::query_as!(
        TurnContextTranscriptItemRow,
        "SELECT seq, role, kind, turn_id, \
                CASE WHEN kind = 'session_context' THEN payload->'change' ELSE payload END AS \"payload!\" \
         FROM session_transcript_items \
         WHERE transcript_id = $1 AND visible_to_model = true \
           AND kind != 'compaction_summary' \
           AND ($2::integer IS NULL OR seq > $2) \
         ORDER BY seq ASC",
        transcript_id,
        covers_through_seq
    )
    .fetch_all(&mut *tx)
    .await?;
    let compacted_ingress = if covers_through_seq.is_some()
        && !items
            .iter()
            .any(|row| matches!(row.kind.as_str(), "user_message" | "run_wake"))
    {
        sqlx::query!(
            "SELECT kind, payload FROM session_transcript_items WHERE transcript_id = $1 \
             AND visible_to_model AND kind IN ('user_message', 'run_wake') AND seq <= $2 ORDER BY seq DESC LIMIT 1",
            transcript_id, covers_through_seq
        ).fetch_optional(&mut *tx).await?.map(|row| (row.kind, row.payload))
    } else {
        None
    };
    let provider_state = sqlx::query_scalar!(
        "SELECT provider_state_after FROM session_turns \
         WHERE transcript_id = $1 AND provider_state_after IS NOT NULL \
           AND context_generation = ( \
               SELECT context_generation FROM session_transcripts WHERE id = $1 \
           ) \
           AND model_route_id = ( \
               SELECT model_route_id FROM session_transcripts WHERE id = $1 \
           ) \
         ORDER BY turn_index DESC LIMIT 1",
        transcript_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    let process_session_payloads =
        super::session_process_sessions::context_payloads_tx(&mut tx, transcript_id).await?;
    let attachments = super::session_attachments::lock_session_attachment_contexts_tx(
        &mut tx,
        session_id,
        actor_user_id,
        None,
    )
    .await?;
    let mut attachment_payloads = Vec::with_capacity(attachments.len());
    let mut attachment_pins = Vec::with_capacity(attachments.len());
    for attachment in &attachments {
        if let Some(mut snapshot) = super::session_attachments::attachment_context_snapshot_tx(
            &mut tx,
            attachment.id,
            actor_user_id,
        )
        .await?
        {
            let payload = &mut snapshot.payload;
            let workspace: Option<(String, Option<String>)> =
                athena_core_control_service::query_as_checked!(
                    "SELECT name, repo_url FROM workspaces WHERE id = $1",
                    attachment.workspace_id
                )
                .fetch_optional(&mut *tx)
                .await?;
            let host_compute_endpoint_id = payload
                .get("host_compute_endpoint_id")
                .and_then(Value::as_str)
                .and_then(|id| Uuid::parse_str(id).ok());
            let host: Option<(String, bool)> = match host_compute_endpoint_id {
                Some(host_compute_endpoint_id) => athena_core_control_service::query_as_checked!("SELECT name, \
                            COALESCE(status = 'connected' AND connection_lease_expires_at > now(), false) \
                     FROM compute_endpoints WHERE id = $1", host_compute_endpoint_id)
                .fetch_optional(&mut *tx)
                .await?,
                None => None,
            };
            if let Some(object) = payload.as_object_mut() {
                if let Some((workspace_name, repo_url)) = workspace {
                    object.insert("workspace_name".to_string(), Value::String(workspace_name));
                    object.insert(
                        "repo_url".to_string(),
                        repo_url.map(Value::String).unwrap_or(Value::Null),
                    );
                }
                if let Some((_compute_endpoint_name, connected)) = host {
                    object.insert("host_connected".to_string(), Value::Bool(connected));
                } else {
                    object.insert("host_connected".to_string(), Value::Bool(false));
                }
                // Expose the observed host for topology inspection. Execution still
                // uses the private, generation-pinned attachment route, never a
                // host ID supplied by the model.
                object.remove("host_compute_endpoint_name");
                object.remove("preferred_compute_endpoint_id");
            }
            attachment_payloads.push(snapshot.payload);
            attachment_pins.push(snapshot.pin);
        }
    }
    let transcript_context = athena_core_control_service::query_as_checked!(
        (
            Uuid,
            Uuid,
            i64,
            String,
            Option<Value>,
            sqlx::types::Json<Vec<athena_core_control::inference::ThinkingChoice>>
        ),
        "SELECT session.lab_id, transcript.model_route_id AS \"model_route_id!\", \
                transcript.context_generation AS \"context_generation!\", \
                session.title AS \"title!\", transcript.thinking, route.thinking_options \
         FROM athena_sessions session \
         JOIN session_transcripts transcript \
           ON transcript.id = $2 AND transcript.session_id = session.id \
         JOIN model_routes route ON route.id = transcript.model_route_id \
         WHERE session.id = $1 AND session.archived_at IS NULL \
           AND session.archive_operation_id IS NULL \
           AND transcript.ended_at IS NULL",
        session_id,
        transcript_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "SessionTranscript",
        id: transcript_id,
    })?;
    let (lab_id, model_route_id, context_generation, session_title, requested, options) =
        transcript_context;
    let path = super::agent_tree::lineage_tx(&mut tx, transcript_id).await?;
    path.require_active()?;
    let approval_mode = path.approval_mode()?.as_str().to_owned();
    let requested = requested
        .map(serde_json::from_value)
        .transpose()
        .map_err(|error| {
            StoreError::Internal(format!("invalid stored thinking choice: {error}"))
        })?;
    let thinking = athena_core_control::inference::select_thinking(&options, requested.as_ref())
        .map_err(|reason| StoreError::Validation(reason.into()))?;
    let workspace_ids = attachments
        .iter()
        .map(|attachment| attachment.workspace_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let authoring_scope = super::session_authoring_placement::lock_authoring_placement_scope_tx(
        &mut tx,
        lab_id,
        session_id,
        actor_user_id,
    )
    .await?;
    let eligible_endpoint_mounts =
        super::session_authoring_placement::eligible_authoring_endpoint_mounts_tx(
            &mut tx,
            lab_id,
            actor_user_id,
            &workspace_ids,
            authoring_scope,
        )
        .await?;
    let authoring_compute_endpoints = eligible_endpoint_mounts
        .into_iter()
        .map(|endpoint| {
            (
                endpoint.compute_endpoint_id,
                TurnAuthoringComputeEndpoint {
                    compute_endpoint_id: endpoint.compute_endpoint_id,
                    name: endpoint.compute_endpoint_name,
                    machine_id: endpoint.machine_id,
                },
            )
        })
        .collect::<BTreeMap<_, _>>()
        .into_values()
        .collect::<Vec<_>>();
    let connected_compute_endpoint_count = i32::try_from(authoring_compute_endpoints.len())
        .map_err(|_| {
            StoreError::Conflict(
                "connected authoring compute_endpoint count exceeds protocol range".to_string(),
            )
        })?;
    let session_user_settings =
        super::session_patch::session_user_settings_tx(&mut tx, session_id, actor_user_id).await?;
    let inputs = TurnContextInputs {
        session_user_settings,
        actor: TurnContextActor {
            session_id,
            transcript_id,
            user_id: actor_user_id,
            display_name: actor_display_name,
        },
        attachment_pins,
        transcript_items: items
            .into_iter()
            .map(|row| TurnContextTranscriptItem {
                seq: i64::from(row.seq),
                role: row.role,
                kind: row.kind,
                payload: row.payload,
                turn_id: row.turn_id.map(|id| id.to_string()).unwrap_or_default(),
            })
            .collect(),
        compacted_ingress,
        latest_summary: latest_summary.map(|summary| summary.payload),
        provider_state: provider_state.flatten(),
        attachment_payloads,
        process_session_payloads,
        authoring_compute_endpoints,
        connected_compute_endpoint_count,
        model_route_id,
        thinking,
        approval_mode,
        session_title,
        context_generation,
    };
    tx.commit().await?;
    Ok(inputs)
}
