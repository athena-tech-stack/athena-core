//! Shared-session and caller-private transcript lifecycle admission.
//!
//! A session is a lab-visible container. Human transcript state remains
//! private to the user who created it. Session archival fences the shared
//! container without taking ownership of runs, authoring contexts, or
//! materialization bindings.

use athena_core_control::AgentAuthority;
use chrono::{DateTime, Utc};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::{
    agent_tree,
    session_api_authority::{self, SessionApiPrincipal},
    session_archive_plan::lock_archive_plan,
    session_idempotency::{self, LedgerIdentity},
    session_work, StoreError,
};

/// The attachment identity revalidated while holding its active parent
/// session's lifecycle lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::FromRow)]
pub struct LockedSessionAttachment {
    pub attachment_id: Uuid,
    pub session_id: Uuid,
    pub user_id: Uuid,
    pub workspace_id: Uuid,
    pub selected_authoring_context_id: Uuid,
    pub version: i32,
}

/// Canonical durable result of an idempotent transcript-create command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreatedSessionTranscript {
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
    #[serde(default)]
    pub authority: AgentAuthority,
    #[serde(default)]
    pub memory_namespaces: Option<Vec<String>>,
    pub starter_preview: String,
    pub status: String,
    pub pending_directive_count: i32,
    pub created_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
struct CreatedSessionTranscriptRow {
    parent_agent_id: Option<Uuid>,
    id: Uuid,
    session_id: Uuid,
    controller_run_id: Option<Uuid>,
    controller_node_id: Option<String>,
    ordinal: i32,
    model_route_id: Uuid,
    thinking: Option<serde_json::Value>,
    approval_mode: String,
    authority_kind: String,
    authority_role: Option<String>,
    authority_custom_role_id: Option<Uuid>,
    memory_namespaces: Option<Vec<String>>,
    starter_preview: String,
    status: String,
    pending_directive_count: i32,
    created_at: DateTime<Utc>,
    ended_at: Option<DateTime<Utc>>,
}

struct LockedLifecycleTranscript {
    transcript: CreatedSessionTranscript,
    controller: Option<super::SessionControllerProvenance>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatePublicAgentOutcome {
    pub effective_approval_mode: athena_core_control::AgentApprovalMode,
    pub transcript: CreatedSessionTranscript,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone)]
pub struct CreatePublicAgent {
    pub principal: SessionApiPrincipal,
    pub session_id: Uuid,
    pub model_route_id: Option<Uuid>,
    pub thinking: Option<athena_core_control::inference::ThinkingChoice>,
    pub approval_mode: Option<athena_core_control::AgentApprovalMode>,
    pub requested_authority: Option<AgentAuthority>,
    pub memory_namespaces: Option<Vec<String>>,
    pub title: Option<String>,
    /// Promotes a controller-provenance Agent into the owner's ordinary
    /// collection. Ordinary Agents are always collection-visible.
    pub controller_visible: bool,
    pub idempotency_key: String,
    pub request_digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct CreatePublicAgentReplay {
    transcript_id: Uuid,
}

#[derive(Debug, Clone)]
pub struct PublicAgentLifecycleCommand {
    pub principal: SessionApiPrincipal,
    pub agent_id: Uuid,
    pub idempotency_key: String,
    pub request_digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicAgentLifecycleOutcome {
    pub agent_id: Uuid,
    pub session_id: Uuid,
    pub parent: Option<(Uuid, Uuid)>,
    pub closed_agent_ids: Vec<Uuid>,
    pub changed: bool,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct PublicAgentLifecycleReplay {
    agent_id: Uuid,
    changed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClearSessionTranscriptOutcome {
    pub transcript: CreatedSessionTranscript,
    pub archived_entry_count: i64,
    pub cleared_pending_directive_count: u64,
    #[serde(default)]
    pub closed_descendant_ids: Vec<Uuid>,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionArchiveAttachmentOperation {
    pub claim_id: Uuid,
    pub operation_kind: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionArchiveMaterializationIntent {
    pub intent_id: Uuid,
    pub status: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveSessionOutcome {
    pub session_id: Uuid,
    pub visible: bool,
    pub open_transcript_ids: Vec<Uuid>,
    pub idempotent_replay: bool,
}

/// Internal recovery state committed before transcript supervisors drain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveSessionFence {
    pub operation_id: Uuid,
    pub session_id: Uuid,
    pub visible: bool,
    pub lifecycle_generation: i64,
    pub open_transcript_ids: Vec<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrepareArchiveSessionOutcome {
    Fenced(ArchiveSessionFence),
    Completed(ArchiveSessionOutcome),
}

#[derive(Debug, thiserror::Error)]
pub enum ArchiveSessionError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("session attachment operations are still running")]
    AttachmentOperations(Vec<SessionArchiveAttachmentOperation>),
    #[error("session attachment materialization is still running")]
    MaterializationIntents(Vec<SessionArchiveMaterializationIntent>),
    #[error("session has active or queued agent work")]
    ActiveAgentWork,
}

impl From<sqlx::Error> for ArchiveSessionError {
    fn from(error: sqlx::Error) -> Self {
        Self::Store(StoreError::Database(error))
    }
}

fn created_transcript_from_row(
    row: CreatedSessionTranscriptRow,
) -> Result<CreatedSessionTranscript, StoreError> {
    let authority = AgentAuthority::from_stored(
        &row.authority_kind,
        row.authority_role.as_deref(),
        row.authority_custom_role_id,
    )
    .map_err(|_| StoreError::Internal("invalid stored agent authority".to_string()))?;
    Ok(CreatedSessionTranscript {
        parent_agent_id: row.parent_agent_id,
        activity: None,
        active_tools: Vec::new(),
        agent_status: if row.ended_at.is_some() {
            "closed"
        } else {
            "idle"
        }
        .into(),
        id: row.id,
        session_id: row.session_id,
        ordinal: row.ordinal,
        model_route_id: row.model_route_id,
        thinking: row.thinking,
        approval_mode: row.approval_mode,
        authority,
        memory_namespaces: row.memory_namespaces,
        starter_preview: row.starter_preview,
        status: row.status,
        pending_directive_count: row.pending_directive_count,
        created_at: row.created_at,
        ended_at: row.ended_at,
    })
}

fn locked_transcript_from_row(
    row: CreatedSessionTranscriptRow,
) -> Result<LockedLifecycleTranscript, StoreError> {
    let controller = super::SessionControllerProvenance::from_columns(
        row.controller_run_id,
        row.controller_node_id.clone(),
    )?;
    Ok(LockedLifecycleTranscript {
        transcript: created_transcript_from_row(row)?,
        controller,
    })
}

async fn lifecycle_command_replay<T: DeserializeOwned>(
    tx: &mut Transaction<'_, Postgres>,
    operation_id: Uuid,
    command_kind: &str,
    command_scope: &str,
) -> Result<Option<T>, StoreError> {
    let encoded = sqlx::query_scalar!(
        "SELECT result FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = $2 AND command_scope = $3 \
         FOR UPDATE",
        operation_id.to_string(),
        command_kind,
        command_scope
    )
    .fetch_optional(&mut **tx)
    .await?;
    encoded
        .map(|value| {
            serde_json::from_value(value).map_err(|error| {
                StoreError::Conflict(format!(
                    "invalid {command_kind} idempotency result: {error}"
                ))
            })
        })
        .transpose()
}

async fn record_lifecycle_command<T: Serialize>(
    tx: &mut Transaction<'_, Postgres>,
    operation_id: Uuid,
    command_kind: &str,
    command_scope: &str,
    outcome: &T,
) -> Result<(), StoreError> {
    let encoded = serde_json::to_value(outcome).map_err(|error| {
        StoreError::Internal(format!("could not encode {command_kind} outcome: {error}"))
    })?;
    sqlx::query!(
        "INSERT INTO core_control_idempotency_keys \
             (request_id, command_kind, command_scope, run_id, result) \
         VALUES ($1, $2, $3, NULL, $4)",
        operation_id.to_string(),
        command_kind,
        command_scope,
        encoded
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn touch_user_state(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query!(
        "INSERT INTO session_user_states \
             (id, session_id, user_id, created_at, updated_at, last_activity) \
         VALUES ($1, $2, $3, now(), now(), now()) \
         ON CONFLICT (session_id, user_id) DO UPDATE \
             SET updated_at = now(), last_activity = now()",
        Uuid::new_v4(),
        session_id,
        user_id
    )
    .execute(&mut **tx)
    .await?;
    sqlx::query!(
        "UPDATE athena_sessions SET last_activity = now() WHERE id = $1",
        session_id
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn replay_created_agent(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    transcript_id: Uuid,
    user_id: Uuid,
) -> Result<CreatePublicAgentOutcome, StoreError> {
    let row = sqlx::query_as!(
        CreatedSessionTranscriptRow,
        "SELECT id, session_id, parent_agent_id, controller_run_id, controller_node_id, ordinal, \
                model_route_id, thinking, approval_mode, \
                authority_kind, authority_role, authority_custom_role_id, \
                memory_namespaces, starter_preview, status, pending_directive_count, \
                created_at, ended_at \
         FROM session_transcripts \
         WHERE id = $1 AND session_id = $2 AND user_id = $3",
        transcript_id,
        session_id,
        user_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "SessionTranscript",
        id: transcript_id,
    })?;
    let mut transcript = created_transcript_from_row(row)?;
    let observed = sqlx::query!(
        r#"SELECT status AS "status!", activity AS "activity?", active_tools AS "active_tools!"
           FROM agent_activity WHERE id=$1"#,
        transcript_id
    )
    .fetch_one(&mut **tx)
    .await?;
    transcript.agent_status = observed.status;
    transcript.activity = observed.activity;
    transcript.active_tools = observed.active_tools;
    Ok(CreatePublicAgentOutcome {
        effective_approval_mode: agent_tree::lineage_tx(tx, transcript_id)
            .await?
            .approval_mode()?,
        transcript,
        idempotent_replay: true,
    })
}

async fn lifecycle_transcript_for_update(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    transcript_id: Uuid,
    user_id: Uuid,
) -> Result<LockedLifecycleTranscript, StoreError> {
    let row = sqlx::query_as!(
        CreatedSessionTranscriptRow,
        "SELECT id, session_id, parent_agent_id, controller_run_id, controller_node_id, ordinal, \
                model_route_id, thinking, approval_mode, \
                authority_kind, authority_role, authority_custom_role_id, \
                memory_namespaces, starter_preview, status, pending_directive_count, \
                created_at, ended_at \
         FROM session_transcripts \
         WHERE id = $1 AND session_id = $2 AND user_id = $3 \
         FOR UPDATE",
        transcript_id,
        session_id,
        user_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "SessionTranscript",
        id: transcript_id,
    })?;
    locked_transcript_from_row(row)
}

/// Read an accepted public Agent creation before resolving a moving default
/// model. Authorization and idempotency are checked under the same locks as
/// the final command; absence only means the caller must continue admission.
pub async fn preflight_create_public_agent(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    principal: &SessionApiPrincipal,
    session_id: Uuid,
    idempotency_key: &str,
    request_digest: &str,
) -> Result<Option<CreatePublicAgentOutcome>, StoreError> {
    let mut tx = pool.begin().await?;
    let authorized = session_api_authority::authorize_session_private_mutation_tx(
        &mut tx,
        authorization,
        principal,
        session_id,
    )
    .await?;
    let command_scope =
        session_idempotency::mutation_scope(&authorized.authority, session_id.to_string());
    let ledger = LedgerIdentity {
        key: idempotency_key,
        command_kind: "create_agent",
        command_scope: &command_scope,
        lab_id: authorized.authority.lab_id,
        principal_user_id: authorized.authority.principal_user_id,
        request_digest,
    };
    let replay =
        session_idempotency::lock_and_replay_tx::<CreatePublicAgentReplay>(&mut tx, &ledger)
            .await?;
    let transcript = match replay {
        Some(replay) => Some(
            replay_created_agent(
                &mut tx,
                session_id,
                replay.transcript_id,
                authorized.authority.principal_user_id,
            )
            .await?,
        ),
        None => None,
    };
    tx.commit().await?;
    Ok(transcript)
}

/// Create one caller-private public Agent with durable controller provenance.
///
/// Exact replay is returned before active-session or moving-default checks.
/// New creation keeps human membership or the action attempt fence through
/// the transcript insert and ledger write.
pub async fn create_public_agent(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    command: CreatePublicAgent,
) -> Result<CreatePublicAgentOutcome, StoreError> {
    let mut memory_namespaces = command
        .memory_namespaces
        .map(athena_core_control::notes::normalize_memory_namespaces)
        .transpose()
        .map_err(StoreError::Validation)?;
    let mut tx = pool.begin().await?;
    let parent_agent_id = command.principal.managed_agent_id();
    if let Some(parent) = parent_agent_id {
        agent_tree::lock_tree_tx(&mut tx, parent, Some(command.session_id)).await?;
    }
    let authorized = session_api_authority::authorize_session_private_mutation_tx(
        &mut tx,
        authorization,
        &command.principal,
        command.session_id,
    )
    .await?;
    let command_scope =
        session_idempotency::mutation_scope(&authorized.authority, command.session_id.to_string());
    let ledger = LedgerIdentity {
        key: &command.idempotency_key,
        command_kind: "create_agent",
        command_scope: &command_scope,
        lab_id: authorized.authority.lab_id,
        principal_user_id: authorized.authority.principal_user_id,
        request_digest: &command.request_digest,
    };
    if let Some(replay) =
        session_idempotency::lock_and_replay_tx::<CreatePublicAgentReplay>(&mut tx, &ledger).await?
    {
        let outcome = replay_created_agent(
            &mut tx,
            command.session_id,
            replay.transcript_id,
            authorized.authority.principal_user_id,
        )
        .await?;
        tx.commit().await?;
        return Ok(outcome);
    }
    lock_visible_active_session(&mut tx, authorized.authority.lab_id, command.session_id).await?;
    let mut approval_mode = command.approval_mode.unwrap_or_default();
    let mut route = command.model_route_id;
    let mut requested_thinking = command.thinking;
    if let Some(parent) = parent_agent_id {
        let path = agent_tree::admit_child_tx(&mut tx, parent).await?;
        let ceiling = path.approval_mode()?;
        approval_mode = command.approval_mode.unwrap_or(ceiling);
        if approval_mode > ceiling {
            return Err(StoreError::Forbidden(
                "Child approval mode exceeds its parent".into(),
            ));
        }
        if let Some(grant) = &memory_namespaces {
            path.check_memory(grant)?;
        } else {
            memory_namespaces = path.memory_namespaces();
        }
        if let Some(requested) = command.requested_authority {
            path.check_role_tx(&mut tx, requested).await?;
        }
        if route.is_none() {
            route = Some(path.agent().model_route_id);
            if requested_thinking.is_none() {
                requested_thinking = path
                    .agent()
                    .thinking
                    .clone()
                    .map(serde_json::from_value)
                    .transpose()
                    .map_err(|_| StoreError::Internal("Invalid stored Agent thinking".into()))?;
            }
        }
    }
    let route = route
        .ok_or_else(|| StoreError::Validation("Agent requires a resolved model route".into()))?;
    let next_ordinal = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(ordinal), 0) + 1 \
         FROM session_transcripts WHERE session_id = $1 AND user_id = $2",
        command.session_id,
        authorized.authority.principal_user_id
    )
    .fetch_one(&mut *tx)
    .await?;
    let controller_run_id = authorized
        .authority
        .controller
        .as_ref()
        .map(super::SessionControllerProvenance::run_id);
    let controller_node_id = authorized
        .authority
        .controller
        .as_ref()
        .map(super::SessionControllerProvenance::node_id);
    let thinking = super::session_agent_config::pin_route_tx(
        &mut tx,
        authorization,
        &authorized.authority,
        route,
        requested_thinking.as_ref(),
    )
    .await?;
    let visible = parent_agent_id.is_none()
        && (authorized.authority.controller.is_none() || command.controller_visible);
    let ceiling = if authorized.authority.controller.is_some() || parent_agent_id.is_some() {
        super::rbac::CallerAuthorityCeiling::RunAction {
            run_authority: authorized.authority.run_authority,
            principal_credential_id: authorized.authority.principal_credential_id,
        }
    } else if let Some(cred) = authorized.authority.credential.as_deref() {
        super::rbac::CallerAuthorityCeiling::ApiCredential(cred.clone())
    } else {
        super::rbac::CallerAuthorityCeiling::Human
    };
    let (resolved_authority, _effective_role, owner_credential_id) =
        super::rbac::resolve_and_authorize_agent_authority_tx(
            &mut tx,
            authorized.authority.lab_id,
            authorized.authority.principal_user_id,
            &ceiling,
            command.requested_authority,
        )
        .await?;
    let (authority_kind, authority_role, authority_custom_role_id) = resolved_authority.to_stored();
    let title = super::session_agent_config::normalize_agent_title(command.title.as_deref())
        .map_err(StoreError::Validation)?;
    let transcript_id = Uuid::new_v4();
    let row = sqlx::query_as!(
        CreatedSessionTranscriptRow,
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, controller_run_id, controller_node_id, visible, \
              lifecycle_generation, ordinal, model_route_id, approval_mode, thinking, \
              authority_kind, authority_role, authority_custom_role_id, owner_credential_id, \
              memory_namespaces, title, starter_preview, status, pending_directive_count, parent_agent_id) \
         SELECT $1, $2, $3, $4, $5, $6, lifecycle_generation, $7, $8, $9, $10, \
                $11, $12, $13, $14, $15, $16, 'Empty agent', 'idle', 0, $17 \
         FROM athena_sessions \
         WHERE id = $2 AND archived_at IS NULL AND archive_operation_id IS NULL \
         RETURNING id, session_id, parent_agent_id, controller_run_id, controller_node_id, ordinal, \
                   model_route_id, thinking, approval_mode, \
                   authority_kind, authority_role, authority_custom_role_id, \
                   memory_namespaces, starter_preview, status, pending_directive_count, created_at, ended_at",
        transcript_id,
        command.session_id,
        authorized.authority.principal_user_id,
        controller_run_id,
        controller_node_id,
        visible,
        next_ordinal,
        route,
        approval_mode.as_str(),
        thinking,
        authority_kind,
        authority_role,
        authority_custom_role_id,
        owner_credential_id,
        memory_namespaces.as_deref(),
        title,
        parent_agent_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Session",
        id: command.session_id,
    })?;
    if command.requested_authority.is_some() || resolved_authority != AgentAuthority::Owner {
        super::rbac::record_agent_authority_created_tx(
            &mut tx,
            authorized.authority.lab_id,
            command.session_id,
            transcript_id,
            authorized.authority.principal_user_id,
            resolved_authority,
        )
        .await?;
    }
    touch_user_state(
        &mut tx,
        command.session_id,
        authorized.authority.principal_user_id,
    )
    .await?;
    session_idempotency::record_tx(&mut tx, &ledger, &CreatePublicAgentReplay { transcript_id })
        .await?;
    tx.commit().await?;
    Ok(CreatePublicAgentOutcome {
        effective_approval_mode: approval_mode,
        transcript: created_transcript_from_row(row)?,
        idempotent_replay: false,
    })
}

pub async fn resume_public_agent(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    command: PublicAgentLifecycleCommand,
) -> Result<PublicAgentLifecycleOutcome, StoreError> {
    mutate_public_agent_lifecycle(pool, authorization, command, PublicAgentLifecycle::Open).await
}

/// Close one quiescent authorized Agent.
pub async fn close_public_agent(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    command: PublicAgentLifecycleCommand,
) -> Result<PublicAgentLifecycleOutcome, StoreError> {
    mutate_public_agent_lifecycle(pool, authorization, command, PublicAgentLifecycle::Closed).await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublicAgentLifecycle {
    Open,
    Closed,
}

impl PublicAgentLifecycle {
    const fn command_kind(self) -> &'static str {
        match self {
            Self::Open => "resume_agent",
            Self::Closed => "close_agent",
        }
    }
}

async fn mutate_public_agent_lifecycle(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    command: PublicAgentLifecycleCommand,
    target: PublicAgentLifecycle,
) -> Result<PublicAgentLifecycleOutcome, StoreError> {
    let (mut tx, authorized, members) =
        agent_tree::begin_supervision(pool, authorization, &command.principal, command.agent_id)
            .await?;
    let command_scope =
        session_idempotency::mutation_scope(&authorized.authority, command.agent_id.to_string());
    let ledger = LedgerIdentity {
        key: &command.idempotency_key,
        command_kind: target.command_kind(),
        command_scope: &command_scope,
        lab_id: authorized.authority.lab_id,
        principal_user_id: authorized.authority.principal_user_id,
        request_digest: &command.request_digest,
    };
    if let Some(replay) =
        session_idempotency::lock_and_replay_tx::<PublicAgentLifecycleReplay>(&mut tx, &ledger)
            .await?
    {
        if replay.agent_id != command.agent_id {
            return Err(StoreError::Internal(
                "Agent lifecycle idempotency result has the wrong Agent".to_string(),
            ));
        }
        tx.commit().await?;
        return Ok(PublicAgentLifecycleOutcome {
            agent_id: command.agent_id,
            session_id: authorized.session_id,
            parent: None,
            closed_agent_ids: Vec::new(),
            changed: replay.changed,
            idempotent_replay: true,
        });
    }
    let lifecycle = session_api_authority::require_current_agent_tx(&mut tx, &authorized).await?;
    let lineage = agent_tree::lineage_tx(&mut tx, command.agent_id).await?;
    let parent = lineage
        .members()
        .get(1)
        .map(|parent| (parent.session_id, parent.id));
    let (changed, closed_agent_ids) = match target {
        PublicAgentLifecycle::Open if lifecycle.ended => {
            if let Some(parent_id) = lineage.agent().parent_agent_id {
                agent_tree::admit_child_tx(&mut tx, parent_id).await?;
            }
            let _transcript = sqlx::query_as!(
                CreatedSessionTranscriptRow,
                "UPDATE session_transcripts SET ended_at = NULL, status = 'idle' \
                 WHERE id = $1 AND session_id = $2 AND user_id = $3 \
                 RETURNING id, session_id, parent_agent_id, controller_run_id, controller_node_id, ordinal, \
                           model_route_id, thinking, approval_mode, \
                           authority_kind, authority_role, authority_custom_role_id, \
                           memory_namespaces, starter_preview, status, pending_directive_count, created_at, ended_at",
                command.agent_id,
                authorized.session_id,
                authorized.owner_user_id,
            )
            .fetch_one(&mut *tx)
            .await?;
            (true, Vec::new())
        }
        PublicAgentLifecycle::Open => (false, Vec::new()),
        PublicAgentLifecycle::Closed if lifecycle.ended => {
            return Err(StoreError::coded_conflict(
                super::StoreConflictKind::AgentClosed,
            ));
        }
        PublicAgentLifecycle::Closed => {
            for member in &members {
                if session_work::transcript_has_active_agent_work_tx(&mut tx, member.id).await? {
                    return Err(StoreError::Conflict(
                        "Agent subtree has active or queued work".to_string(),
                    ));
                }
            }
            let ids = members.iter().map(|member| member.id).collect::<Vec<_>>();
            sqlx::query!(
                "UPDATE session_transcripts SET ended_at = now() WHERE id = ANY($1) AND ended_at IS NULL",
                &ids
            )
            .execute(&mut *tx)
            .await?;
            (true, ids)
        }
    };
    if changed {
        touch_user_state(&mut tx, authorized.session_id, authorized.owner_user_id).await?;
    }
    session_idempotency::record_tx(
        &mut tx,
        &ledger,
        &PublicAgentLifecycleReplay {
            agent_id: command.agent_id,
            changed,
        },
    )
    .await?;
    tx.commit().await?;
    Ok(PublicAgentLifecycleOutcome {
        agent_id: command.agent_id,
        session_id: authorized.session_id,
        parent,
        closed_agent_ids,
        changed,
        idempotent_replay: false,
    })
}

/// Clear one caller-private root transcript, recursively closing any open
/// descendants, and atomically allocate its replacement.
pub async fn clear_session_transcript(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    operation_id: Uuid,
    lab_id: Uuid,
    session_id: Uuid,
    transcript_id: Uuid,
    user_id: Uuid,
) -> Result<ClearSessionTranscriptOutcome, StoreError> {
    const COMMAND_KIND: &str = "clear_session_transcript";
    let command_scope = format!("{session_id}:{transcript_id}:{user_id}");
    let (mut tx, members) = loop {
        let mut tx = pool.begin().await?;
        let members = match agent_tree::lock_tree_tx(&mut tx, transcript_id, None).await {
            Ok(Some(members)) => members,
            Ok(None) => {
                tx.rollback().await?;
                continue;
            }
            Err(StoreError::NotFound { .. }) => Vec::new(),
            Err(error) => return Err(error),
        };
        break (tx, members);
    };
    lock_visible_active_session(&mut tx, lab_id, session_id).await?;
    let source =
        lifecycle_transcript_for_update(&mut tx, session_id, transcript_id, user_id).await?;
    super::authorization::authorize_lab_action_after_resource_lock_tx(
        &mut tx,
        authorization,
        lab_id,
        user_id,
        athena_core_control::LabAction::UseSessions,
    )
    .await?;
    agent_tree::lock_members_tx(&mut tx, &members).await?;
    let source_visible = sqlx::query_scalar!(
        "SELECT visible FROM session_transcripts WHERE id = $1",
        transcript_id,
    )
    .fetch_one(&mut *tx)
    .await?;
    let transcript = source.transcript;
    let controller_run_id = source
        .controller
        .as_ref()
        .map(super::SessionControllerProvenance::run_id);
    let controller_node_id = source
        .controller
        .as_ref()
        .map(super::SessionControllerProvenance::node_id);
    if let Some(mut outcome) = lifecycle_command_replay::<ClearSessionTranscriptOutcome>(
        &mut tx,
        operation_id,
        COMMAND_KIND,
        &command_scope,
    )
    .await?
    {
        outcome.idempotent_replay = true;
        tx.commit().await?;
        return Ok(outcome);
    }
    if agent_tree::lineage_tx(&mut tx, transcript_id)
        .await?
        .agent()
        .parent_agent_id
        .is_some()
    {
        return Err(StoreError::Conflict(
            "Clear is only supported on root agents.".into(),
        ));
    }
    if transcript.ended_at.is_some() {
        return Err(StoreError::Conflict("Agent is already closed.".to_string()));
    }
    for member in &members {
        if session_work::transcript_has_active_agent_work_tx(&mut tx, member.id).await? {
            return Err(StoreError::Conflict(
                if member.id == transcript_id {
                    "Agent has active or queued work."
                } else {
                    "Agent subtree has active or queued work."
                }
                .to_string(),
            ));
        }
    }

    let cleared_pending_directive_count = sqlx::query!(
        "UPDATE session_directives SET status = 'dropped', completed_at = now() \
         WHERE transcript_id = $1 AND status IN ('pending', 'processing')",
        transcript_id
    )
    .execute(&mut *tx)
    .await?
    .rows_affected();
    let archived_entry_count = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_transcript_items WHERE transcript_id = $1",
        transcript_id
    )
    .fetch_one(&mut *tx)
    .await?;
    let member_ids = members.iter().map(|member| member.id).collect::<Vec<_>>();
    sqlx::query!(
        "UPDATE session_transcripts SET ended_at = now() WHERE id = ANY($1) AND ended_at IS NULL",
        &member_ids
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "UPDATE session_transcripts SET status = 'idle', ended_at = now() \
         WHERE id = $1 AND session_id = $2 AND user_id = $3",
        transcript_id,
        session_id,
        user_id
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "UPDATE session_turns SET provider_state_after = NULL WHERE transcript_id = $1",
        transcript_id
    )
    .execute(&mut *tx)
    .await?;

    let next_ordinal = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(ordinal), 0) + 1 \
         FROM session_transcripts WHERE session_id = $1 AND user_id = $2",
        session_id,
        user_id
    )
    .fetch_one(&mut *tx)
    .await?;
    let owner_credential_id = sqlx::query_scalar!(
        "SELECT owner_credential_id FROM session_transcripts WHERE id = $1",
        transcript.id,
    )
    .fetch_one(&mut *tx)
    .await?;
    let (authority_kind, authority_role, authority_custom_role_id) =
        transcript.authority.to_stored();
    let new_transcript_id = Uuid::new_v4();
    let row = sqlx::query_as!(
        CreatedSessionTranscriptRow,
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, controller_run_id, controller_node_id, visible, \
              lifecycle_generation, ordinal, model_route_id, approval_mode, thinking, \
              authority_kind, authority_role, authority_custom_role_id, owner_credential_id, \
              memory_namespaces, starter_preview, status, pending_directive_count) \
         SELECT $1, $2, $3, $4, $5, $6, lifecycle_generation, $7, $8, $9, $10, \
                $11, $12, $13, $14, $15, 'Empty agent', 'idle', 0 \
         FROM athena_sessions WHERE id = $2 \
         RETURNING id, session_id, parent_agent_id, controller_run_id, controller_node_id, ordinal, \
                   model_route_id, thinking, approval_mode, \
                   authority_kind, authority_role, authority_custom_role_id, \
                   memory_namespaces, starter_preview, status, pending_directive_count, created_at, ended_at",
        new_transcript_id,
        session_id,
        user_id,
        controller_run_id,
        controller_node_id,
        source_visible,
        next_ordinal,
        transcript.model_route_id,
        transcript.approval_mode,
        transcript.thinking,
        authority_kind,
        authority_role,
        authority_custom_role_id,
        owner_credential_id,
        transcript.memory_namespaces.as_deref()
    )
    .fetch_one(&mut *tx)
    .await?;
    touch_user_state(&mut tx, session_id, user_id).await?;
    let outcome = ClearSessionTranscriptOutcome {
        transcript: created_transcript_from_row(row)?,
        archived_entry_count,
        cleared_pending_directive_count,
        closed_descendant_ids: member_ids
            .into_iter()
            .filter(|id| *id != transcript_id)
            .collect(),
        idempotent_replay: false,
    };
    record_lifecycle_command(
        &mut tx,
        operation_id,
        COMMAND_KIND,
        &command_scope,
        &outcome,
    )
    .await?;
    tx.commit().await?;
    Ok(outcome)
}

/// Lock a non-archived session for trusted runtime persistence.
pub async fn lock_active_session(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
) -> Result<Uuid, StoreError> {
    sqlx::query_scalar!(
        "SELECT id FROM athena_sessions \
         WHERE id = $1 AND archived_at IS NULL AND archive_operation_id IS NULL \
         FOR UPDATE",
        session_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Session",
        id: session_id,
    })
}

/// Lock one lab-visible active session. Human role authorization remains an
/// edge concern; this store boundary guarantees only shared-session identity.
pub async fn lock_visible_active_session(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    session_id: Uuid,
) -> Result<Uuid, StoreError> {
    sqlx::query_scalar!(
        "SELECT id FROM athena_sessions \
         WHERE id = $1 AND lab_id = $2 \
           AND archived_at IS NULL AND archive_operation_id IS NULL \
         FOR UPDATE",
        session_id,
        lab_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Session",
        id: session_id,
    })
}

pub async fn active_transcript_lifecycle_generation(
    pool: &PgPool,
    transcript_id: Uuid,
) -> Result<Option<i64>, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT transcript.lifecycle_generation \
         FROM session_transcripts transcript \
         JOIN athena_sessions session ON session.id = transcript.session_id \
         WHERE transcript.id = $1 AND transcript.ended_at IS NULL \
           AND session.archived_at IS NULL AND session.archive_operation_id IS NULL \
           AND transcript.lifecycle_generation = session.lifecycle_generation",
        transcript_id
    )
    .fetch_optional(pool)
    .await?)
}

/// Lock an active session and one open transcript for trusted runtime work.
pub async fn lock_active_transcript_for_session(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    transcript_id: Uuid,
) -> Result<Uuid, StoreError> {
    lock_active_session(tx, session_id).await?;
    sqlx::query_scalar!(
        "SELECT transcript.id FROM session_transcripts transcript \
         JOIN athena_sessions session ON session.id = transcript.session_id \
         WHERE transcript.id = $1 AND transcript.session_id = $2 \
           AND transcript.ended_at IS NULL \
           AND transcript.lifecycle_generation = session.lifecycle_generation \
         FOR UPDATE OF transcript",
        transcript_id,
        session_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "SessionTranscript",
        id: transcript_id,
    })
}

/// Lock an active caller-private transcript for a human mutation.
pub async fn lock_user_active_transcript_for_session(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    transcript_id: Uuid,
    user_id: Uuid,
) -> Result<Uuid, StoreError> {
    lock_active_session(tx, session_id).await?;
    sqlx::query_scalar!(
        "SELECT transcript.id FROM session_transcripts transcript \
         JOIN athena_sessions session ON session.id = transcript.session_id \
         WHERE transcript.id = $1 AND transcript.session_id = $2 \
           AND transcript.user_id = $3 AND transcript.ended_at IS NULL \
           AND transcript.lifecycle_generation = session.lifecycle_generation \
         FOR UPDATE OF transcript",
        transcript_id,
        session_id,
        user_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "SessionTranscript",
        id: transcript_id,
    })
}

/// Resolve a transcript's immutable parent, then lock trusted runtime state.
pub async fn lock_active_transcript(
    tx: &mut Transaction<'_, Postgres>,
    transcript_id: Uuid,
) -> Result<Uuid, StoreError> {
    let session_id = sqlx::query_scalar!(
        "SELECT session_id FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "SessionTranscript",
        id: transcript_id,
    })?;
    lock_active_transcript_for_session(tx, session_id, transcript_id).await?;
    Ok(session_id)
}

async fn lock_attachment_for_session(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    attachment_id: Uuid,
) -> Result<LockedSessionAttachment, StoreError> {
    sqlx::query_as!(
        LockedSessionAttachment,
        "SELECT id AS attachment_id, session_id, user_id, workspace_id, \
                selected_authoring_context_id, version \
         FROM session_attachments \
         WHERE id = $1 AND session_id = $2 \
         FOR UPDATE",
        attachment_id,
        session_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Session attachment",
        id: attachment_id,
    })
}

pub async fn lock_active_session_attachment(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
) -> Result<LockedSessionAttachment, StoreError> {
    let session_id = sqlx::query_scalar!(
        "SELECT session_id FROM session_attachments WHERE id = $1",
        attachment_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Session attachment",
        id: attachment_id,
    })?;
    lock_active_session(tx, session_id).await?;
    lock_attachment_for_session(tx, session_id, attachment_id).await
}

/// Admit one attachment mutation for a user who can see the shared session.
pub async fn lock_visible_active_session_attachment(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
) -> Result<LockedSessionAttachment, StoreError> {
    let visible = sqlx::query_scalar!(
        "SELECT EXISTS( \
             SELECT 1 FROM athena_sessions session \
             JOIN effective_lab_members member ON member.lab_id = session.lab_id \
             WHERE session.id = $1 AND session.lab_id = $2 AND member.user_id = $3 \
               AND session.archived_at IS NULL \
               AND session.archive_operation_id IS NULL) AS \"value!\"",
        session_id,
        lab_id,
        user_id
    )
    .fetch_one(&mut **tx)
    .await?;
    if !visible {
        return Err(StoreError::NotFound {
            entity: "Session",
            id: session_id,
        });
    }
    lock_visible_active_session(tx, lab_id, session_id).await?;
    sqlx::query_as!(
        LockedSessionAttachment,
        "SELECT id AS attachment_id, session_id, user_id, workspace_id, \
                selected_authoring_context_id, version \
         FROM session_attachments \
         WHERE id = $1 AND session_id = $2 AND user_id = $3 \
         FOR UPDATE",
        attachment_id,
        session_id,
        user_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Session attachment",
        id: attachment_id,
    })
}

#[derive(Debug, Clone, Copy, sqlx::FromRow)]
struct LockedArchiveSession {
    visible: bool,
    archived_at: Option<DateTime<Utc>>,
    archive_operation_id: Option<Uuid>,
    lifecycle_generation: i64,
}

async fn lock_session_for_archive(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    session_id: Uuid,
) -> Result<LockedArchiveSession, StoreError> {
    let session = sqlx::query_as!(
        LockedArchiveSession,
        "SELECT session.visible, session.archived_at, session.archive_operation_id, \
                session.lifecycle_generation \
         FROM athena_sessions session \
         WHERE session.id = $1 AND session.lab_id = $2 \
         FOR UPDATE OF session",
        session_id,
        lab_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Session",
        id: session_id,
    })?;
    Ok(session)
}

/// Validate blockers and durably fence any ordinary shared session.
pub async fn prepare_archive_session(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    operation_id: Uuid,
    lab_id: Uuid,
    session_id: Uuid,
    principal: &SessionApiPrincipal,
) -> Result<PrepareArchiveSessionOutcome, ArchiveSessionError> {
    const COMMAND_KIND: &str = "archive_session";
    const FENCE_COMMAND_KIND: &str = "archive_session_fence";
    let command_scope = session_id.to_string();
    let mut tx = pool.begin().await?;
    let authorized = session_api_authority::authorize_session_archive_tx(
        &mut tx,
        authorization,
        principal,
        session_id,
    )
    .await?;
    if authorized.authority.lab_id != lab_id {
        return Err(StoreError::NotFound {
            entity: "Session",
            id: session_id,
        }
        .into());
    }
    let row = lock_session_for_archive(&mut tx, lab_id, session_id).await?;
    if let Some(mut outcome) = lifecycle_command_replay::<ArchiveSessionOutcome>(
        &mut tx,
        operation_id,
        COMMAND_KIND,
        &command_scope,
    )
    .await?
    {
        outcome.idempotent_replay = true;
        tx.commit().await?;
        return Ok(PrepareArchiveSessionOutcome::Completed(outcome));
    }
    if let Some(fence) = lifecycle_command_replay::<ArchiveSessionFence>(
        &mut tx,
        operation_id,
        FENCE_COMMAND_KIND,
        &command_scope,
    )
    .await?
    {
        if fence.session_id != session_id
            || fence.visible != row.visible
            || row.archive_operation_id != Some(operation_id)
            || row.lifecycle_generation != fence.lifecycle_generation
            || row.archived_at.is_some()
        {
            return Err(StoreError::Conflict(
                "archive-session fence does not match its original request".to_string(),
            )
            .into());
        }
        tx.commit().await?;
        return Ok(PrepareArchiveSessionOutcome::Fenced(fence));
    }
    if row.archived_at.is_some() {
        return Err(StoreError::NotFound {
            entity: "Session",
            id: session_id,
        }
        .into());
    }
    if row.archive_operation_id.is_some() {
        return Err(
            StoreError::Conflict("session archive is already in progress".to_string()).into(),
        );
    }

    let plan = lock_archive_plan(&mut tx, session_id).await?;
    let lifecycle_generation = row.lifecycle_generation.checked_add(1).ok_or_else(|| {
        StoreError::Conflict("session lifecycle generation is exhausted".to_string())
    })?;
    let updated_generation = sqlx::query_scalar!(
        "UPDATE athena_sessions \
         SET archive_operation_id = $2, lifecycle_generation = $3, last_activity = now() \
         WHERE id = $1 AND archived_at IS NULL AND archive_operation_id IS NULL \
           AND lifecycle_generation = $4 \
         RETURNING lifecycle_generation",
        session_id,
        operation_id,
        lifecycle_generation,
        row.lifecycle_generation
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("session archive fence lost admission".to_string()))?;
    super::session_runtime_claims::invalidate_session_claims_tx(&mut tx, session_id).await?;
    let fence = ArchiveSessionFence {
        operation_id,
        session_id,
        visible: row.visible,
        lifecycle_generation: updated_generation,
        open_transcript_ids: plan.open_transcript_ids,
    };
    record_lifecycle_command(
        &mut tx,
        operation_id,
        FENCE_COMMAND_KIND,
        &command_scope,
        &fence,
    )
    .await?;
    tx.commit().await?;
    Ok(PrepareArchiveSessionOutcome::Fenced(fence))
}

/// Finalize one fenced archive. Runs, code contexts, attachment rows, and
/// materializations remain durable and untouched.
pub async fn archive_session(
    pool: &PgPool,
    fence: &ArchiveSessionFence,
) -> Result<ArchiveSessionOutcome, ArchiveSessionError> {
    const COMMAND_KIND: &str = "archive_session";
    const FENCE_COMMAND_KIND: &str = "archive_session_fence";
    let command_scope = fence.session_id.to_string();
    let mut tx = pool.begin().await?;
    let row = sqlx::query_as!(
        LockedArchiveSession,
        "SELECT visible, archived_at, archive_operation_id, lifecycle_generation \
         FROM athena_sessions WHERE id = $1 FOR UPDATE",
        fence.session_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Session",
        id: fence.session_id,
    })?;
    if let Some(mut outcome) = lifecycle_command_replay::<ArchiveSessionOutcome>(
        &mut tx,
        fence.operation_id,
        COMMAND_KIND,
        &command_scope,
    )
    .await?
    {
        outcome.idempotent_replay = true;
        tx.commit().await?;
        return Ok(outcome);
    }
    let durable_fence = lifecycle_command_replay::<ArchiveSessionFence>(
        &mut tx,
        fence.operation_id,
        FENCE_COMMAND_KIND,
        &command_scope,
    )
    .await?
    .ok_or_else(|| StoreError::Conflict("session archive fence is missing".to_string()))?;
    if durable_fence != *fence
        || row.visible != fence.visible
        || row.archived_at.is_some()
        || row.archive_operation_id != Some(fence.operation_id)
        || row.lifecycle_generation != fence.lifecycle_generation
    {
        return Err(StoreError::Conflict(
            "session archive fence no longer owns this lifecycle generation".to_string(),
        )
        .into());
    }

    let plan = lock_archive_plan(&mut tx, fence.session_id).await?;
    if plan.open_transcript_ids != fence.open_transcript_ids {
        return Err(StoreError::Conflict(
            "session transcript set changed after archive fencing".to_string(),
        )
        .into());
    }
    sqlx::query!(
        "UPDATE session_attachment_mutation_claims \
         SET status = 'expired', completed_at = now() \
         WHERE session_id = $1 AND status = 'active' AND lease_expires_at <= now()",
        fence.session_id
    )
    .execute(&mut *tx)
    .await?;

    if !plan.open_transcript_ids.is_empty() {
        sqlx::query!(
            "UPDATE session_directives SET status = 'dropped', completed_at = now() \
             WHERE transcript_id = ANY($1) AND status IN ('pending', 'processing')",
            &plan.open_transcript_ids
        )
        .execute(&mut *tx)
        .await?;
        super::session_graph_cleanup::cancel_requests_tx(&mut tx, &plan.open_transcript_ids)
            .await?;
        super::session_graph_cleanup::retire_turns_tx(
            &mut tx,
            &plan.open_transcript_ids,
            super::session_graph_cleanup::Boundary::Terminal,
        )
        .await?;
        sqlx::query!(
            "UPDATE session_transcripts SET status = 'idle', ended_at = now() \
             WHERE id = ANY($1)",
            &plan.open_transcript_ids
        )
        .execute(&mut *tx)
        .await?;
    }
    let archived = sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now(), last_activity = now() \
         WHERE id = $1 AND archive_operation_id = $2 AND lifecycle_generation = $3",
        fence.session_id,
        fence.operation_id,
        fence.lifecycle_generation
    )
    .execute(&mut *tx)
    .await?;
    if archived.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "session archive fence lost finalization ownership".to_string(),
        )
        .into());
    }
    let outcome = ArchiveSessionOutcome {
        session_id: fence.session_id,
        visible: fence.visible,
        open_transcript_ids: plan.open_transcript_ids,
        idempotent_replay: false,
    };
    record_lifecycle_command(
        &mut tx,
        fence.operation_id,
        COMMAND_KIND,
        &command_scope,
        &outcome,
    )
    .await?;
    tx.commit().await?;
    Ok(outcome)
}

#[cfg(test)]
mod tests;
