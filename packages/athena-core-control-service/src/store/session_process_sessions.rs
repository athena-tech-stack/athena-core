//! Durable control-plane ownership for endpoint process sessions.

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::StoreError;

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct ProcessSessionRoute {
    pub id: Uuid,
    pub session_id: Uuid,
    pub transcript_id: Option<Uuid>,
    pub attachment_id: Uuid,
    pub start_turn_call_id: Option<Uuid>,
    pub compute_endpoint_id: Uuid,
    pub connection_generation: i64,
    pub materialization_binding_id: Uuid,
    pub state: String,
    pub tty: bool,
    pub exit_code: Option<i32>,
    pub final_projection: Option<Value>,
}

impl ProcessSessionRoute {
    pub fn terminal_projection(&self) -> Result<Option<&Value>, StoreError> {
        if !matches!(self.state.as_str(), "exited" | "terminated" | "lost") {
            return Ok(None);
        }
        self.final_projection.as_ref().map(Some).ok_or_else(|| {
            StoreError::Conflict(
                "terminal process session is missing its durable result".to_string(),
            )
        })
    }
}

pub struct CreateProcessSessionRoute {
    pub id: Uuid,
    pub session_id: Uuid,
    pub transcript_id: Option<Uuid>,
    pub user_id: Uuid,
    pub attachment_id: Uuid,
    pub start_turn_call_id: Option<Uuid>,
    pub compute_endpoint_id: Uuid,
    pub connection_generation: i64,
    pub materialization_binding_id: Uuid,
    pub tty: bool,
}

#[derive(Debug, serde::Serialize, sqlx::FromRow)]
pub struct ProcessSessionSummary {
    #[serde(rename = "process_session_id")]
    pub id: Uuid,
    pub attachment_id: Uuid,
    pub state: String,
    pub tty: bool,
    pub exit_code: Option<i32>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Recovery reads include terminal observations, but never private managed-Agent handles.
/// Session authorization is performed by the application in this same transaction.
pub async fn list_direct_for_actor_tx(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    user_id: Uuid,
    limit: i64,
    offset: i64,
) -> Result<Vec<ProcessSessionSummary>, StoreError> {
    if !(1..=101).contains(&limit) || offset < 0 {
        return Err(StoreError::Validation(
            "invalid process recovery page".into(),
        ));
    }
    Ok(sqlx::query_as!(
        ProcessSessionSummary,
        "SELECT process.id, process.attachment_id, process.state, process.tty, \
                process.exit_code, process.created_at, process.updated_at \
         FROM session_process_sessions process \
         JOIN session_attachments attachment ON attachment.id = process.attachment_id \
           AND attachment.session_id = process.session_id \
         WHERE process.session_id = $1 AND attachment.user_id = $2 \
           AND process.transcript_id IS NULL AND process.start_turn_call_id IS NULL \
         ORDER BY process.created_at DESC, process.id DESC LIMIT $3 OFFSET $4",
        session_id,
        user_id,
        limit,
        offset,
    )
    .fetch_all(&mut **tx)
    .await?)
}

pub async fn create_starting(
    pool: &PgPool,
    route: CreateProcessSessionRoute,
) -> Result<ProcessSessionRoute, StoreError> {
    let mut tx = pool.begin().await?;
    match (route.transcript_id, route.start_turn_call_id) {
        (Some(transcript_id), Some(call_id)) => {
            super::session_lifecycle::lock_user_active_transcript_for_session(
                &mut tx,
                route.session_id,
                transcript_id,
                route.user_id,
            )
            .await?;
            let owns_call = sqlx::query_scalar!(
                "SELECT EXISTS(SELECT 1 FROM session_turn_calls call \
                 JOIN session_turns turn ON turn.id = call.turn_id \
                 WHERE call.id = $1 AND turn.transcript_id = $2 \
                   AND turn.session_id = $3) AS \"value!\"",
                call_id,
                transcript_id,
                route.session_id,
            )
            .fetch_one(&mut *tx)
            .await?;
            if !owns_call {
                return Err(StoreError::Validation(
                    "process call does not belong to its Agent".into(),
                ));
            }
        }
        (None, None) => {
            super::session_lifecycle::lock_active_session(&mut tx, route.session_id).await?;
        }
        _ => {
            return Err(StoreError::Validation(
                "process Agent and turn call must be supplied together".into(),
            ))
        }
    }
    let attachment = sqlx::query_scalar!(
        "SELECT id FROM session_attachments \
         WHERE id = $1 AND session_id = $2 AND user_id = $3 FOR SHARE",
        route.attachment_id,
        route.session_id,
        route.user_id,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Session attachment",
        id: route.attachment_id,
    })?;
    let exact_endpoint = sqlx::query_scalar!(
        "SELECT id FROM compute_endpoints \
         WHERE id = $1 AND connection_generation = $2 AND revoked_at IS NULL \
         FOR SHARE",
        route.compute_endpoint_id,
        route.connection_generation,
    )
    .fetch_optional(&mut *tx)
    .await?;
    if exact_endpoint.is_none() {
        return Err(StoreError::Conflict(
            "process session endpoint generation is no longer current".to_string(),
        ));
    }
    let inserted = sqlx::query_as!(
        ProcessSessionRoute,
        r#"INSERT INTO session_process_sessions
             (id, session_id, transcript_id, attachment_id, start_turn_call_id,
              compute_endpoint_id, connection_generation, materialization_binding_id,
              state, tty, created_at, updated_at)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'starting', $9, now(), now())
           ON CONFLICT (id) DO NOTHING
           RETURNING id, session_id, transcript_id, attachment_id, start_turn_call_id,
                     compute_endpoint_id, connection_generation, materialization_binding_id,
                     state, tty, exit_code, final_projection"#,
        route.id,
        route.session_id,
        route.transcript_id,
        attachment,
        route.start_turn_call_id,
        route.compute_endpoint_id,
        route.connection_generation,
        route.materialization_binding_id,
        route.tty,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let process = match inserted {
        Some(inserted) => inserted,
        None => sqlx::query_as!(
            ProcessSessionRoute,
            r#"SELECT process.id, process.session_id, process.transcript_id,
                      process.attachment_id, process.start_turn_call_id,
                      process.compute_endpoint_id, process.connection_generation,
                      process.materialization_binding_id, process.state, process.tty,
                      process.exit_code, process.final_projection
               FROM session_process_sessions process
               JOIN session_attachments attachment
                 ON attachment.id = process.attachment_id
                AND attachment.session_id = process.session_id
               LEFT JOIN session_transcripts transcript
                 ON transcript.id = process.transcript_id
               WHERE process.id = $1
                 AND process.session_id = $2
                 AND process.transcript_id IS NOT DISTINCT FROM $3
                 AND attachment.user_id = $4
                 AND (process.transcript_id IS NULL OR
                      (transcript.user_id = $4 AND transcript.ended_at IS NULL))"#,
            route.id,
            route.session_id,
            route.transcript_id,
            route.user_id,
        )
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| {
            StoreError::Conflict("process session route was not created for this owner".to_string())
        })?,
    };
    tx.commit().await?;
    Ok(process)
}

pub async fn load_for_actor(
    pool: &PgPool,
    process_session_id: Uuid,
    session_id: Uuid,
    transcript_id: Option<Uuid>,
    user_id: Uuid,
) -> Result<Option<ProcessSessionRoute>, StoreError> {
    Ok(sqlx::query_as!(
        ProcessSessionRoute,
        r#"SELECT process.id, process.session_id, process.transcript_id,
                  process.attachment_id, process.start_turn_call_id,
                  process.compute_endpoint_id, process.connection_generation,
                  process.materialization_binding_id, process.state, process.tty,
                  process.exit_code, process.final_projection
           FROM session_process_sessions process
           JOIN session_attachments attachment
             ON attachment.id = process.attachment_id
            AND attachment.session_id = process.session_id
           LEFT JOIN session_transcripts transcript
             ON transcript.id = process.transcript_id
           WHERE process.id = $1
             AND process.session_id = $2
             AND process.transcript_id IS NOT DISTINCT FROM $3
             AND attachment.user_id = $4
             AND (process.transcript_id IS NULL OR
                      (transcript.user_id = $4 AND transcript.ended_at IS NULL))"#,
        process_session_id,
        session_id,
        transcript_id,
        user_id,
    )
    .fetch_optional(pool)
    .await?)
}

pub async fn record_observation(
    pool: &PgPool,
    route: &ProcessSessionRoute,
    command_id: Uuid,
    state: &str,
    exit_code: Option<i32>,
    projection: &Value,
) -> Result<Value, StoreError> {
    if !matches!(state, "running" | "exited" | "terminated" | "lost") {
        return Err(StoreError::Validation(
            "invalid process session observation state".to_string(),
        ));
    }
    let mut tx = pool.begin().await?;
    let current = sqlx::query!(
        "SELECT state, final_projection FROM session_process_sessions \
         WHERE id = $1 AND connection_generation = $2 FOR UPDATE",
        route.id,
        route.connection_generation,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| {
        StoreError::Conflict(
            "process session route changed before its observation was stored".to_string(),
        )
    })?;
    if matches!(current.state.as_str(), "exited" | "terminated" | "lost") {
        let projection = current.final_projection.ok_or_else(|| {
            StoreError::Conflict(
                "terminal process session is missing its durable result".to_string(),
            )
        })?;
        tx.commit().await?;
        return Ok(projection);
    }

    let completed = state != "running";
    let updated = sqlx::query!(
        r#"UPDATE session_process_sessions
           SET state = $3,
               exit_code = $4,
               last_command_id = $5,
               updated_at = now(),
               completed_at = CASE WHEN $6 THEN COALESCE(completed_at, now()) ELSE NULL END,
               final_projection = CASE WHEN $6 THEN $7::jsonb ELSE NULL END
           WHERE id = $1
             AND connection_generation = $2"#,
        route.id,
        route.connection_generation,
        state,
        exit_code,
        command_id,
        completed,
        projection,
    )
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if updated != 1 {
        return Err(StoreError::Conflict(
            "process session route changed before its observation was stored".to_string(),
        ));
    }
    tx.commit().await?;
    Ok(projection.clone())
}

/// A replacement endpoint process cannot address process handles owned by the
/// superseded generation. Close only those exact routes in the same
/// transaction that advances the endpoint generation. Same-launch reconnects
/// do not call this function and keep their process sessions addressable.
pub(crate) async fn terminalize_superseded_generation_tx(
    tx: &mut Transaction<'_, Postgres>,
    compute_endpoint_id: Uuid,
    connection_generation: i64,
) -> Result<u64, StoreError> {
    let updated = sqlx::query!(
        r#"UPDATE session_process_sessions
           SET state = 'lost',
               exit_code = NULL,
               updated_at = now(),
               completed_at = COALESCE(completed_at, now()),
               final_projection = jsonb_build_object(
                   'process_session_id', id::text,
                   'phase', 'lost',
                   'running', false,
                   'exit_code', NULL,
                   'tty', tty,
                   'output', '',
                   'output_truncation', jsonb_build_object(
                       'strategy', 'head_tail',
                       'collection_cap_bytes', 1048576,
                       'collection_original_bytes', 0,
                       'collection_omitted_bytes', 0,
                       'collection_truncated', false,
                       'model_cap_bytes', 40000,
                       'model_original_bytes', 0,
                       'model_omitted_bytes', 0,
                       'model_truncated', false
                   )
               )
           WHERE compute_endpoint_id = $1
             AND connection_generation = $2
             AND state IN ('starting', 'running', 'outcome_unknown')"#,
        compute_endpoint_id,
        connection_generation,
    )
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(updated)
}

/// Preserve ambiguity when an endpoint command crossed durable dispatch but
/// no typed observation came back. Mutating commands are never guessed or
/// automatically replayed from this state.
pub async fn record_outcome_unknown(
    pool: &PgPool,
    route: &ProcessSessionRoute,
    command_id: Uuid,
) -> Result<(), StoreError> {
    let updated = sqlx::query!(
        "UPDATE session_process_sessions \
         SET state = 'outcome_unknown', exit_code = NULL, last_command_id = $3, \
             updated_at = now(), completed_at = NULL, final_projection = NULL \
         WHERE id = $1 AND connection_generation = $2 \
           AND state IN ('starting', 'running', 'outcome_unknown')",
        route.id,
        route.connection_generation,
        command_id,
    )
    .execute(pool)
    .await?
    .rows_affected();
    if updated > 1 {
        return Err(StoreError::Conflict(
            "process session ambiguity update matched more than one route".to_string(),
        ));
    }
    Ok(())
}

/// Resolve a crashed start owner after its bounded admission window. A later
/// poll or explicit termination can still reconcile the exact endpoint UUID.
pub(crate) async fn resolve_stale_starting_tx(
    tx: &mut Transaction<'_, Postgres>,
    transcript_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE session_process_sessions \
         SET state = 'outcome_unknown', updated_at = now() \
         WHERE transcript_id = $1 AND state = 'starting' \
           AND updated_at <= now() - interval '60 seconds'",
        transcript_id,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Model-visible active/uncertain process handles for one private transcript.
/// Terminal rows remain durable history but do not grow every future prompt.
pub(crate) async fn context_payloads_tx(
    tx: &mut Transaction<'_, Postgres>,
    transcript_id: Uuid,
) -> Result<Vec<Value>, StoreError> {
    resolve_stale_starting_tx(tx, transcript_id).await?;
    let rows = sqlx::query_as!(
        ProcessSessionSummary,
        "SELECT id, attachment_id, state, tty, exit_code, created_at, updated_at \
         FROM session_process_sessions \
         WHERE transcript_id = $1 \
           AND state IN ('starting', 'running', 'outcome_unknown') \
         ORDER BY created_at ASC, id ASC",
        transcript_id,
    )
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows.into_iter().map(|row| json!(row)).collect())
}

pub(crate) async fn attachment_has_active_process_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
) -> Result<bool, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM session_process_sessions \
         WHERE attachment_id = $1 \
           AND state IN ('starting', 'running', 'outcome_unknown')) AS \"value!\"",
        attachment_id,
    )
    .fetch_one(&mut **tx)
    .await?)
}

pub(crate) async fn session_has_active_process_tx(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
) -> Result<bool, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM session_process_sessions \
         WHERE session_id = $1 \
           AND state IN ('starting', 'running', 'outcome_unknown')) AS \"value!\"",
        session_id,
    )
    .fetch_one(&mut **tx)
    .await?)
}
