use super::*;
use crate::store::{
    session_api_authority::{self, SessionApiAuthority, SessionApiPrincipal},
    session_idempotency::{self, LedgerIdentity},
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone)]
pub struct SessionAttachmentAdmissionInput {
    pub attachment_id: Uuid,
    pub workspace_id: Uuid,
    /// Canonical repository identity resolved before branch admission. The
    /// final transaction revalidates it so a workspace cannot be retargeted
    /// between ambient branch resolution and attachment insertion.
    pub expected_repo_id: String,
    pub seed_branch_name: String,
    pub seed_commit_sha: Option<String>,
    pub branch_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendedSessionAttachment {
    pub attachment_id: Uuid,
    pub workspace_id: Uuid,
    pub position: i32,
    pub branch_name: String,
}

#[derive(Debug, Clone)]
pub struct PublicSessionMutationPreflight<T> {
    pub authority: SessionApiAuthority,
    pub replay: Option<T>,
}

#[derive(Debug, Clone)]
pub struct CreatePublicSession {
    pub principal: SessionApiPrincipal,
    pub lab_id: Uuid,
    pub session_id: Uuid,
    pub title: String,
    pub visible: bool,
    pub idempotency_key: String,
    pub request_digest: String,
    pub authoring_compute_pool_id: Option<Uuid>,
    pub attachments: Vec<SessionAttachmentAdmissionInput>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatePublicSessionOutcome {
    pub session_id: Uuid,
    pub principal_user_id: Uuid,
    pub attachments: Vec<AppendedSessionAttachment>,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone)]
pub struct AddPublicSessionRepos {
    pub principal: SessionApiPrincipal,
    pub session_id: Uuid,
    pub idempotency_key: String,
    pub request_digest: String,
    pub attachments: Vec<SessionAttachmentAdmissionInput>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddPublicSessionReposOutcome {
    pub session_id: Uuid,
    pub principal_user_id: Uuid,
    pub attachments: Vec<AppendedSessionAttachment>,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteSessionAttachmentOutcome {
    pub attachment_id: Uuid,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct DeleteSessionAttachmentReplay {
    request_fingerprint: String,
    attachment_id: Uuid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicSessionReplay {
    pub session_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicSessionReposReplay {
    pub session_id: Uuid,
    pub attachments: Vec<AppendedSessionAttachment>,
}

async fn insert_session_attachment_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    lab_id: Uuid,
    session_id: Uuid,
    actor_user_id: Uuid,
    position: i32,
    input: &SessionAttachmentAdmissionInput,
    branch_name: &str,
) -> Result<(), StoreError> {
    let seed_branch_name = athena_core_control::repo_identity::canonicalize_branch_name(
        &input.seed_branch_name,
        Some("origin"),
    )
    .map_err(|error| StoreError::Validation(error.to_string()))?;
    let seed_commit_sha = canonical_seed_commit_sha(input.seed_commit_sha.as_deref())?;
    let workspace = athena_core_control_service::query_as_checked!(
        (String, Option<String>),
        "SELECT name, repo_url FROM workspaces WHERE id = $1 AND lab_id = $2",
        input.workspace_id,
        lab_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "workspace",
        id: input.workspace_id,
    })?;
    let repo_url = workspace
        .1
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| StoreError::Validation("Workspace repo is not configured.".to_string()))?;
    let repo_id = athena_core_control::normalize_repo_identity(repo_url);
    if input.expected_repo_id.is_empty() || repo_id != input.expected_repo_id {
        return Err(StoreError::Conflict(
            "Workspace repository identity changed during session admission.".to_string(),
        ));
    }
    let authoring_context_id = sqlx::query_scalar!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name, \
              created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, now(), now()) \
         ON CONFLICT (workspace_id, branch_name) WHERE retired_at IS NULL DO UPDATE SET \
             lab_id = EXCLUDED.lab_id, repo_id = EXCLUDED.repo_id, \
             repo_url = EXCLUDED.repo_url, display_name = EXCLUDED.display_name, \
             updated_at = now() \
         WHERE authoring_contexts.lab_id = EXCLUDED.lab_id \
         RETURNING id",
        Uuid::new_v4(),
        lab_id,
        input.workspace_id,
        repo_id,
        repo_url,
        branch_name,
        workspace.0
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| {
        StoreError::Conflict("Canonical workspace branch belongs to another lab.".to_string())
    })?;
    sqlx::query!(
        "INSERT INTO authoring_context_verification_states \
             (id, authoring_context_id, last_verified_snapshot_commit_sha, \
              created_at, updated_at) \
         VALUES ($1, $2, NULL, now(), now()) \
         ON CONFLICT (authoring_context_id) DO NOTHING",
        Uuid::new_v4(),
        authoring_context_id
    )
    .execute(&mut **tx)
    .await?;
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, \
              seed_commit_sha, selected_authoring_context_id, \
              preferred_compute_endpoint_id, version, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULL, 1, now(), now())",
        input.attachment_id,
        session_id,
        actor_user_id,
        input.workspace_id,
        position,
        seed_branch_name,
        seed_commit_sha,
        authoring_context_id
    )
    .execute(&mut **tx)
    .await
    .map_err(super::map_attachment_selected_context_write_error)?;
    Ok(())
}

// Contexts are shared across sessions. Acquire their upsert locks by canonical
// identity, independently of attachment presentation order.
async fn insert_session_attachments_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    lab_id: Uuid,
    session_id: Uuid,
    actor_user_id: Uuid,
    first_position: i32,
    inputs: &[SessionAttachmentAdmissionInput],
) -> Result<Vec<AppendedSessionAttachment>, StoreError> {
    let mut ordered = inputs
        .iter()
        .enumerate()
        .map(|(offset, input)| {
            let branch = athena_core_control::repo_identity::canonicalize_branch_name(
                &input.branch_name,
                Some("origin"),
            )
            .map_err(|error| StoreError::Validation(error.to_string()))?;
            Ok((offset, input, branch))
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    // Rust string order matches the C collation used by context snapshot locks.
    ordered.sort_by(|a, b| (a.1.workspace_id, &a.2).cmp(&(b.1.workspace_id, &b.2)));
    let mut attachments = Vec::with_capacity(inputs.len());
    for (offset, input, branch) in ordered {
        let offset = i32::try_from(offset)
            .map_err(|_| StoreError::Validation("too many session attachments".to_string()))?;
        let position = first_position
            .checked_add(offset)
            .ok_or_else(|| StoreError::Validation("too many session attachments".to_string()))?;
        insert_session_attachment_tx(
            tx,
            lab_id,
            session_id,
            actor_user_id,
            position,
            input,
            &branch,
        )
        .await?;
        attachments.push(AppendedSessionAttachment {
            attachment_id: input.attachment_id,
            workspace_id: input.workspace_id,
            position,
            branch_name: input.branch_name.clone(),
        });
    }
    attachments.sort_by_key(|attachment| attachment.position);
    Ok(attachments)
}

async fn append_session_attachments_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    lab_id: Uuid,
    session_id: Uuid,
    actor_user_id: Uuid,
    inputs: &[SessionAttachmentAdmissionInput],
) -> Result<Vec<AppendedSessionAttachment>, StoreError> {
    if super::super::session_work::session_user_has_active_agent_work_tx(
        tx,
        session_id,
        actor_user_id,
    )
    .await?
    {
        return Err(StoreError::Conflict(
            "session has active or queued agent work".to_string(),
        ));
    }
    sqlx::query!(
        "INSERT INTO session_user_states \
             (id, session_id, user_id, created_at, updated_at, last_activity) \
         SELECT $1, session.id, member.user_id, now(), now(), now() \
         FROM athena_sessions session \
         JOIN effective_lab_members member \
           ON member.lab_id = session.lab_id AND member.user_id = $3 \
         WHERE session.id = $2 \
         ON CONFLICT (session_id, user_id) DO NOTHING",
        Uuid::new_v4(),
        session_id,
        actor_user_id
    )
    .execute(&mut **tx)
    .await?;
    let has_session_user_state = sqlx::query_scalar!(
        "SELECT EXISTS( \
             SELECT 1 FROM session_user_states \
             WHERE session_id = $1 AND user_id = $2 \
         ) AS \"value!\"",
        session_id,
        actor_user_id
    )
    .fetch_one(&mut **tx)
    .await?;
    if !has_session_user_state {
        return Err(StoreError::NotFound {
            entity: "Session",
            id: session_id,
        });
    }
    let active_session_mutation: bool = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM session_attachment_mutation_claims \
         WHERE session_id = $1 AND user_id = $2 \
           AND status = 'active' AND lease_expires_at > now()) \
         AS \"value!\"",
        session_id,
        actor_user_id
    )
    .fetch_one(&mut **tx)
    .await?;
    if active_session_mutation {
        return Err(StoreError::Conflict(
            "session attachment operations are still running".to_string(),
        ));
    }
    let first_position = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(position), -1) + 1 AS \"value!\" \
         FROM session_attachments WHERE session_id = $1 AND user_id = $2",
        session_id,
        actor_user_id
    )
    .fetch_one(&mut **tx)
    .await?;
    insert_session_attachments_tx(
        tx,
        lab_id,
        session_id,
        actor_user_id,
        first_position,
        inputs,
    )
    .await
}

/// Check one public Session creation replay before resolving workspace or
/// daemon state. Human membership or the exact action-attempt fence is held
/// while the ledger identity is checked.
pub async fn preflight_create_public_session(
    pool: &PgPool,
    authorization: &super::super::authorization::AuthorizationService,
    principal: &SessionApiPrincipal,
    requested_lab_id: Option<Uuid>,
    idempotency_key: &str,
    request_digest: &str,
) -> Result<PublicSessionMutationPreflight<PublicSessionReplay>, StoreError> {
    let mut tx = pool.begin().await?;
    let authority = session_api_authority::authorize_session_creation_tx(
        &mut tx,
        authorization,
        principal,
        requested_lab_id,
    )
    .await?;
    let command_scope = public_session_command_scope(&authority, authority.lab_id);
    let ledger = LedgerIdentity {
        key: idempotency_key,
        command_kind: "create_public_session",
        command_scope: &command_scope,
        lab_id: authority.lab_id,
        principal_user_id: authority.principal_user_id,
        request_digest,
    };
    let replay =
        session_idempotency::lock_and_replay_tx::<PublicSessionReplay>(&mut tx, &ledger).await?;
    tx.commit().await?;
    Ok(PublicSessionMutationPreflight { authority, replay })
}

/// Create one shared Session and the effective principal's ordered private
/// SessionRepos in one transaction.
///
/// Authority is reacquired after ambient branch resolution and remains held
/// through every insert and the durable idempotency result.
pub async fn create_public_session(
    pool: &PgPool,
    authorization: &super::super::authorization::AuthorizationService,
    command: CreatePublicSession,
) -> Result<CreatePublicSessionOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let authority = session_api_authority::authorize_session_creation_tx(
        &mut tx,
        authorization,
        &command.principal,
        Some(command.lab_id),
    )
    .await?;
    let command_scope = public_session_command_scope(&authority, command.lab_id);
    let ledger = LedgerIdentity {
        key: &command.idempotency_key,
        command_kind: "create_public_session",
        command_scope: &command_scope,
        lab_id: authority.lab_id,
        principal_user_id: authority.principal_user_id,
        request_digest: &command.request_digest,
    };
    if let Some(replay) =
        session_idempotency::lock_and_replay_tx::<PublicSessionReplay>(&mut tx, &ledger).await?
    {
        tx.commit().await?;
        return Ok(CreatePublicSessionOutcome {
            session_id: replay.session_id,
            principal_user_id: authority.principal_user_id,
            attachments: Vec::new(),
            idempotent_replay: true,
        });
    }

    if let Some(pool_id) = command.authoring_compute_pool_id {
        if authority.managed_agent_id.is_some() {
            return Err(StoreError::Forbidden(
                "Managed Agents cannot set authoring placement".into(),
            ));
        }
        super::super::session_authoring_placement::validate_selected_authoring_pool_tx(
            &mut tx,
            authority.lab_id,
            authority.principal_user_id,
            pool_id,
        )
        .await?;
    }

    super::super::session_initialization::initialize_session_tx(
        &mut tx,
        super::super::session_initialization::InitialSession {
            created_by_agent_id: authority.managed_agent_id,
            session_id: command.session_id,
            lab_id: authority.lab_id,
            user_id: authority.principal_user_id,
            title: &command.title,
            visible: command.visible,
            controller: authority.controller.as_ref(),
            authoring_compute_pool_id: command.authoring_compute_pool_id,
        },
    )
    .await?;

    let attachments = insert_session_attachments_tx(
        &mut tx,
        authority.lab_id,
        command.session_id,
        authority.principal_user_id,
        0,
        &command.attachments,
    )
    .await?;
    session_idempotency::record_tx(
        &mut tx,
        &ledger,
        &PublicSessionReplay {
            session_id: command.session_id,
        },
    )
    .await?;
    tx.commit().await?;
    Ok(CreatePublicSessionOutcome {
        session_id: command.session_id,
        principal_user_id: authority.principal_user_id,
        attachments,
        idempotent_replay: false,
    })
}

/// Check one private SessionRepo append replay before resolving moving
/// workspace, branch, or daemon state. Exact replay wins before lifecycle,
/// while a replay miss must still prove the Session is active under the
/// already-held Session lock before ambient compilation may begin.
pub async fn preflight_add_public_session_repos(
    pool: &PgPool,
    authorization: &super::super::authorization::AuthorizationService,
    principal: &SessionApiPrincipal,
    session_id: Uuid,
    idempotency_key: &str,
    request_digest: &str,
) -> Result<PublicSessionMutationPreflight<PublicSessionReposReplay>, StoreError> {
    let mut tx = pool.begin().await?;
    let authorized = session_api_authority::authorize_session_private_mutation_tx(
        &mut tx,
        authorization,
        principal,
        session_id,
    )
    .await?;
    let command_scope = public_session_repos_command_scope(&authorized.authority, session_id);
    let ledger = LedgerIdentity {
        key: idempotency_key,
        command_kind: "add_public_session_repos",
        command_scope: &command_scope,
        lab_id: authorized.authority.lab_id,
        principal_user_id: authorized.authority.principal_user_id,
        request_digest,
    };
    let replay =
        session_idempotency::lock_and_replay_tx::<PublicSessionReposReplay>(&mut tx, &ledger)
            .await?;
    if replay.is_none() {
        super::super::session_lifecycle::lock_visible_active_session(
            &mut tx,
            authorized.authority.lab_id,
            session_id,
        )
        .await?;
    }
    tx.commit().await?;
    Ok(PublicSessionMutationPreflight {
        authority: authorized.authority,
        replay,
    })
}

/// Append ordered private SessionRepos while retaining human membership or the
/// exact action-attempt fence through the final ledger commit.
pub async fn add_public_session_repos(
    pool: &PgPool,
    authorization: &super::super::authorization::AuthorizationService,
    command: AddPublicSessionRepos,
) -> Result<AddPublicSessionReposOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let authorized = session_api_authority::authorize_session_private_mutation_tx(
        &mut tx,
        authorization,
        &command.principal,
        command.session_id,
    )
    .await?;
    let command_scope =
        public_session_repos_command_scope(&authorized.authority, command.session_id);
    let ledger = LedgerIdentity {
        key: &command.idempotency_key,
        command_kind: "add_public_session_repos",
        command_scope: &command_scope,
        lab_id: authorized.authority.lab_id,
        principal_user_id: authorized.authority.principal_user_id,
        request_digest: &command.request_digest,
    };
    if let Some(replay) =
        session_idempotency::lock_and_replay_tx::<PublicSessionReposReplay>(&mut tx, &ledger)
            .await?
    {
        tx.commit().await?;
        return Ok(AddPublicSessionReposOutcome {
            session_id: replay.session_id,
            principal_user_id: authorized.authority.principal_user_id,
            attachments: replay.attachments,
            idempotent_replay: true,
        });
    }
    if command.attachments.is_empty() {
        return Err(StoreError::Validation(
            "repos must not be empty".to_string(),
        ));
    }
    super::super::session_lifecycle::lock_visible_active_session(
        &mut tx,
        authorized.authority.lab_id,
        command.session_id,
    )
    .await?;
    let attachments = append_session_attachments_tx(
        &mut tx,
        authorized.authority.lab_id,
        command.session_id,
        authorized.authority.principal_user_id,
        &command.attachments,
    )
    .await?;
    session_idempotency::record_tx(
        &mut tx,
        &ledger,
        &PublicSessionReposReplay {
            session_id: command.session_id,
            attachments: attachments.clone(),
        },
    )
    .await?;
    tx.commit().await?;
    Ok(AddPublicSessionReposOutcome {
        session_id: command.session_id,
        principal_user_id: authorized.authority.principal_user_id,
        attachments,
        idempotent_replay: false,
    })
}

fn public_session_command_scope(authority: &SessionApiAuthority, lab_id: Uuid) -> String {
    session_idempotency::mutation_scope(authority, format!("lab:{lab_id}"))
}

fn public_session_repos_command_scope(authority: &SessionApiAuthority, session_id: Uuid) -> String {
    session_idempotency::mutation_scope(authority, format!("session:{session_id}"))
}

pub async fn delete_session_attachment(
    pool: &PgPool,
    authorization: &super::super::authorization::AuthorizationService,
    principal: &SessionApiPrincipal,
    operation_id: Uuid,
    lab_id: Uuid,
    session_id: Uuid,
    attachment_id: Uuid,
    request_fingerprint: &str,
) -> Result<DeleteSessionAttachmentOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let authorized = session_api_authority::authorize_session_attachment_mutation_tx(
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
        });
    }
    let actor_user_id = authorized.authority.principal_user_id;
    let command_scope = public_session_repos_command_scope(&authorized.authority, session_id);
    let operation_key = operation_id.to_string();
    let ledger = LedgerIdentity {
        key: &operation_key,
        command_kind: "delete_session_attachment",
        command_scope: &command_scope,
        lab_id,
        principal_user_id: actor_user_id,
        request_digest: request_fingerprint,
    };
    if let Some(replay) =
        session_idempotency::lock_and_replay_tx::<DeleteSessionAttachmentReplay>(&mut tx, &ledger)
            .await?
    {
        if replay.request_fingerprint != request_fingerprint
            || replay.attachment_id != attachment_id
        {
            return Err(StoreError::Conflict(
                "operation id was already used with a different attachment deletion".to_string(),
            ));
        }
        tx.commit().await?;
        return Ok(DeleteSessionAttachmentOutcome {
            attachment_id,
            idempotent_replay: true,
        });
    }
    super::super::session_lifecycle::lock_visible_active_session(&mut tx, lab_id, session_id)
        .await?;
    if super::super::session_work::session_user_has_active_agent_work_tx(
        &mut tx,
        session_id,
        actor_user_id,
    )
    .await?
    {
        return Err(StoreError::Conflict(
            "session has active or queued agent work".to_string(),
        ));
    }
    let locked_attachment = sqlx::query_scalar!(
        "SELECT id FROM session_attachments \
         WHERE id = $1 AND session_id = $2 AND user_id = $3 FOR UPDATE",
        attachment_id,
        session_id,
        actor_user_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Session attachment",
        id: attachment_id,
    })?;
    if super::super::session_process_sessions::attachment_has_active_process_tx(
        &mut tx,
        locked_attachment,
    )
    .await?
    {
        return Err(StoreError::Conflict(
            "terminate active process sessions before deleting the attachment".to_string(),
        ));
    }
    let active_mutation: bool = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM session_attachment_mutation_claims \
         WHERE attachment_id = $1 AND user_id = $2 \
           AND status = 'active' AND lease_expires_at > now()) \
         AS \"value!\"",
        attachment_id,
        actor_user_id
    )
    .fetch_one(&mut *tx)
    .await?;
    if active_mutation {
        return Err(StoreError::Conflict(
            "session attachment operations are still running".to_string(),
        ));
    }
    let active_placement: bool = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM session_attachment_placement_intents \
         WHERE attachment_id = $1 AND \
           (status = 'pending' OR (status = 'dispatching' AND lease_expires_at > now()))) \
         AS \"value!\"",
        attachment_id
    )
    .fetch_one(&mut *tx)
    .await?;
    if active_placement {
        return Err(StoreError::Conflict(
            "session attachment materialization is still running".to_string(),
        ));
    }
    let deleted = sqlx::query_scalar!(
        "DELETE FROM session_attachments \
         WHERE id = $1 AND session_id = $2 AND user_id = $3 RETURNING id",
        locked_attachment,
        session_id,
        actor_user_id
    )
    .fetch_one(&mut *tx)
    .await?;
    let replay = DeleteSessionAttachmentReplay {
        request_fingerprint: request_fingerprint.to_string(),
        attachment_id: deleted,
    };
    session_idempotency::record_tx(&mut tx, &ledger, &replay).await?;
    tx.commit().await?;
    Ok(DeleteSessionAttachmentOutcome {
        attachment_id: deleted,
        idempotent_replay: false,
    })
}

fn canonical_seed_commit_sha(value: Option<&str>) -> Result<Option<&str>, StoreError> {
    let Some(value) = value else {
        return Ok(None);
    };
    let commit_sha = value.trim();
    let is_lower_hex = commit_sha
        .bytes()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
    if commit_sha != value || commit_sha.len() != 40 || !is_lower_hex {
        return Err(StoreError::Validation(
            "seed_commit_sha must be an exact 40-character lowercase commit id".to_string(),
        ));
    }
    Ok(Some(commit_sha))
}
