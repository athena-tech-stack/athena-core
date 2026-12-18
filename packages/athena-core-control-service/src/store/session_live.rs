//! Coherent, caller-scoped live Agent facts. Authorization remains with callers;
//! transcript metadata, turn phase, calls, and pending membership share one snapshot.

use athena_core_control::session_active_runtime_projection_policy;
use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::{
    session_receipts::{active_approval_request_tx, PendingTurnRequest},
    StoreError,
};

#[derive(Debug, sqlx::FromRow)]
pub struct LiveTranscript {
    pub parent_agent_id: Option<Uuid>,
    pub agent_status: String,
    pub activity: Option<String>,
    pub active_tools: Vec<String>,
    pub id: Uuid,
    pub session_id: Uuid,
    pub ordinal: i32,
    pub model_route_id: Uuid,
    pub thinking: Option<serde_json::Value>,
    pub approval_mode: String,
    pub memory_namespaces: Option<Vec<String>>,
    pub title: Option<String>,
    pub starter_preview: Option<String>,
    pub status: Option<String>,
    pub pending_directive_count: i32,
    pub created_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
}

#[derive(Debug, sqlx::FromRow, serde::Serialize)]
pub struct LiveToolCall {
    pub turn_call_id: Uuid,
    pub tool_index: i32,
    pub tool_use_id: Option<String>,
    pub tool_name: String,
    pub state: String,
}

#[derive(Debug)]
pub struct LiveRuntime {
    pub turn_id: Uuid,
    pub turn_index: i32,
    pub turn_phase: String,
    pub calls: Vec<LiveToolCall>,
    pub pending: Option<(PendingTurnRequest, String)>,
}

#[derive(Debug)]
pub struct DelegatedRequest {
    pub agent_id: Uuid,
    pub agent_ordinal: i32,
    pub agent_name: String,
    pub agent_starter_preview: Option<String>,
    pub session_id: Uuid,
    pub session_title: String,
    pub route: Option<athena_core_control::SessionAttachmentRoute>,
    pub pending: PendingTurnRequest,
}

#[derive(Debug)]
pub struct LiveAgentSnapshot {
    pub effective_approval_mode: athena_core_control::AgentApprovalMode,
    pub delegated_requests: Vec<DelegatedRequest>,
    pub children: Vec<super::agent_tree::Relative>,
    pub transcript: LiveTranscript,
    pub runtime: Option<LiveRuntime>,
}

#[derive(Debug)]
pub struct LiveSessionSnapshot {
    pub transcripts: Vec<LiveTranscript>,
    pub runtime: Option<LiveRuntime>,
}

async fn begin_snapshot(pool: &PgPool) -> Result<Transaction<'_, Postgres>, StoreError> {
    let mut tx = pool.begin().await?;
    sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

/// Exact historical reads remain possible after close; closed Agents have no live runtime.
/// Session scope is explicit even after the caller has authorized the exact Agent.
pub async fn agent_snapshot(
    pool: &PgPool,
    session_id: Uuid,
    agent_id: Uuid,
) -> Result<Option<LiveAgentSnapshot>, StoreError> {
    let mut tx = begin_snapshot(pool).await?;
    let snapshot = agent_snapshot_tx(&mut tx, session_id, agent_id).await?;
    tx.commit().await?;
    Ok(snapshot)
}

pub async fn agent_snapshot_tx(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    agent_id: Uuid,
) -> Result<Option<LiveAgentSnapshot>, StoreError> {
    let transcript =
        sqlx::query_as!(LiveTranscript,
        r#"SELECT t.id, t.session_id, t.parent_agent_id, a.status AS "agent_status!",
                a.activity AS "activity?", a.active_tools AS "active_tools!", t.ordinal,
                t.model_route_id, t.thinking, t.approval_mode, t.memory_namespaces,
                t.title, t.starter_preview, t.status, t.pending_directive_count, t.created_at, t.ended_at
         FROM session_transcripts t JOIN agent_activity a ON a.id = t.id
         WHERE t.id = $1 AND t.session_id = $2"#,
        agent_id, session_id,
    )
        .fetch_optional(&mut **tx)
        .await?;
    let Some(transcript) = transcript else {
        return Ok(None);
    };
    let runtime = if transcript.ended_at.is_none() {
        runtime_tx(tx, agent_id).await?
    } else {
        None
    };
    let delegated_requests =
        if transcript.parent_agent_id.is_none() && transcript.ended_at.is_none() {
            delegated_requests_tx(tx, agent_id).await?
        } else {
            Vec::new()
        };
    let children = if transcript.ended_at.is_none() {
        super::agent_tree::family_tx(tx, agent_id)
            .await?
            .into_iter()
            .filter(|relative| relative.relationship == "child")
            .collect()
    } else {
        Vec::new()
    };
    let effective_approval_mode = if transcript.parent_agent_id.is_some() {
        super::agent_tree::lineage_tx(tx, agent_id)
            .await?
            .approval_mode()?
    } else {
        transcript
            .approval_mode
            .parse()
            .map_err(|_| StoreError::Internal("Invalid Agent approval mode".into()))?
    };
    Ok(Some(LiveAgentSnapshot {
        effective_approval_mode,
        delegated_requests,
        children,
        transcript,
        runtime,
    }))
}

/// Collection membership is owner-private and visible/open only. Exact Agent reads
/// deliberately use a different membership rule.
pub async fn session_snapshot(
    pool: &PgPool,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<LiveSessionSnapshot, StoreError> {
    let mut tx = begin_snapshot(pool).await?;
    let snapshot = session_snapshot_tx(&mut tx, session_id, user_id).await?;
    tx.commit().await?;
    Ok(snapshot)
}

pub async fn session_snapshot_tx(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<LiveSessionSnapshot, StoreError> {
    let transcripts =
        sqlx::query_as!(LiveTranscript,
        r#"SELECT t.id, t.session_id, t.parent_agent_id, a.status AS "agent_status!",
                a.activity AS "activity?", a.active_tools AS "active_tools!", t.ordinal,
                t.model_route_id, t.thinking, t.approval_mode, t.memory_namespaces,
                t.title, t.starter_preview, t.status, t.pending_directive_count, t.created_at, t.ended_at
         FROM session_transcripts t JOIN agent_activity a ON a.id = t.id
         WHERE t.session_id = $1 AND t.user_id = $2 AND t.ended_at IS NULL AND t.visible
         ORDER BY t.created_at ASC, t.id ASC"#,
        session_id, user_id,
    )
        .fetch_all(&mut **tx)
        .await?;
    let runtime = if let Some(transcript) = transcripts.last() {
        runtime_tx(tx, transcript.id).await?
    } else {
        None
    };
    Ok(LiveSessionSnapshot {
        transcripts,
        runtime,
    })
}

async fn runtime_tx(
    tx: &mut Transaction<'_, Postgres>,
    agent_id: Uuid,
) -> Result<Option<LiveRuntime>, StoreError> {
    let policy = session_active_runtime_projection_policy();
    let latest = sqlx::query!(
        "SELECT id, turn_index, phase FROM session_turns \
         WHERE transcript_id = $1 ORDER BY turn_index DESC LIMIT 1",
        agent_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(turn) = latest else {
        return Ok(None);
    };
    if !policy.active_turn_phases.contains(&turn.phase) {
        return Ok(None);
    }
    let calls = sqlx::query_as!(
        LiveToolCall,
        "SELECT id AS turn_call_id, tool_index, tool_use_id, tool_name, state \
         FROM session_turn_calls WHERE turn_id = $1 AND state = ANY($2) \
         ORDER BY tool_index ASC, id ASC",
        turn.id,
        &policy.active_tool_call_states,
    )
    .fetch_all(&mut **tx)
    .await?;
    let pending = if turn.phase == policy.waiting_session_question_phase {
        sqlx::query!(
            "SELECT request_id, kind, state, payload FROM session_pending_requests \
             WHERE turn_id = $1 AND kind = 'session_question' AND state = ANY($2) \
             ORDER BY created_at ASC, id ASC LIMIT 1",
            turn.id,
            &policy.active_pending_request_states,
        )
        .fetch_optional(&mut **tx)
        .await?
        .map(|row| {
            (
                PendingTurnRequest {
                    request_id: row.request_id,
                    kind: row.kind,
                    payload: row.payload,
                    ordinal: 1,
                    total: 1,
                },
                row.state,
            )
        })
    } else if turn.phase == policy.waiting_approval_phase {
        active_approval_request_tx(tx, turn.id, &policy.active_pending_request_states).await?
    } else {
        None
    };
    Ok(Some(LiveRuntime {
        turn_id: turn.id,
        turn_index: turn.turn_index,
        turn_phase: turn.phase,
        calls,
        pending,
    }))
}

/// Project original pending rows in the same snapshot as the root. The route
/// belongs to the planned call, even if the user's selection has since changed.
async fn delegated_requests_tx(
    tx: &mut Transaction<'_, Postgres>,
    root: Uuid,
) -> Result<Vec<DelegatedRequest>, StoreError> {
    let rows = sqlx::query!(
        r#"WITH RECURSIVE children AS (
            SELECT id FROM session_transcripts WHERE parent_agent_id = $1 AND ended_at IS NULL
            UNION ALL
            SELECT t.id FROM children c JOIN session_transcripts t ON t.parent_agent_id = c.id
            WHERE t.ended_at IS NULL
        )
        SELECT t.id, t.session_id, t.ordinal AS "agent_ordinal!",
               COALESCE(NULLIF(t.title,''), 'Agent ' || t.ordinal) AS "name!",
               t.starter_preview AS "agent_starter_preview?",
               COALESCE(NULLIF(s.title,''), s.id::text) AS "title!", r.request_id, r.kind, r.payload,
               call.routing_facts AS "facts?",
               row_number() OVER (PARTITION BY turn.id, r.approval_phase_index ORDER BY call.tool_index, r.id) AS "ordinal!",
               count(*) OVER (PARTITION BY turn.id, r.approval_phase_index) AS "total!"
        FROM children c JOIN session_transcripts t ON t.id = c.id
        JOIN athena_sessions s ON s.id = t.session_id
        JOIN session_turns turn ON turn.transcript_id = t.id
        JOIN session_pending_requests r ON r.turn_id = turn.id
        LEFT JOIN session_turn_calls call ON call.id = r.turn_call_id AND call.turn_id = turn.id
        WHERE r.state = 'pending' AND turn.phase IN ('waiting_approval','waiting_session_question')
          AND s.archived_at IS NULL AND s.archive_operation_id IS NULL AND t.lifecycle_generation = s.lifecycle_generation
        ORDER BY r.created_at, r.id"#, root
    ).fetch_all(&mut **tx).await?;
    rows.into_iter()
        .map(|row| {
            let route = row
                .facts
                .as_ref()
                .map(|facts| {
                    athena_core_control::ToolRoutingFacts::from_value(facts)
                        .and_then(|f| f.attachment_route())
                })
                .transpose()
                .map_err(StoreError::Conflict)?
                .flatten();
            Ok(DelegatedRequest {
                agent_id: row.id,
                agent_ordinal: row.agent_ordinal,
                agent_name: row.name,
                agent_starter_preview: row.agent_starter_preview,
                session_id: row.session_id,
                session_title: row.title,
                route,
                pending: PendingTurnRequest {
                    request_id: row.request_id,
                    kind: row.kind,
                    payload: row.payload,
                    ordinal: row.ordinal,
                    total: row.total,
                },
            })
        })
        .collect()
}
