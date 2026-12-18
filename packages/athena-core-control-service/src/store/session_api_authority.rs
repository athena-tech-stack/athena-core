//! Transactional authority for the canonical Repo, Session, and Agent API.
//!
//! Human authority comes from a current lab-membership row. Action authority
//! comes from an exact current execution-attempt capability and the immutable
//! principal and lab of its Run. Creation provenance is attribution, not a
//! controller ownership boundary. Mutation callers must keep the
//! transaction passed to these helpers open through their final durable write
//! and idempotency record.

use athena_core_control::{agent_tree::AgentOperation, AgentAuthority, LabAction};

use super::authorization::AuthorizationService;

use super::*;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct McpReplScope {
    pub grant_id: Uuid,
    pub user_id: Uuid,
    pub resource: String,
    pub lab_id: Uuid,
    pub session_id: Uuid,
}

impl McpReplScope {
    pub fn require_lab(&self, lab_id: Uuid) -> Result<(), StoreError> {
        if self.lab_id != lab_id {
            return Err(StoreError::Forbidden(
                "MCP kernel is bound to a different Lab".into(),
            ));
        }
        Ok(())
    }

    pub fn require_session(&self, session_id: Uuid) -> Result<(), StoreError> {
        if self.session_id != session_id {
            return Err(StoreError::Forbidden(
                "MCP kernel is bound to a different Session".into(),
            ));
        }
        Ok(())
    }

    pub async fn verify(&self, pool: &PgPool) -> Result<(), StoreError> {
        let mut tx = pool.begin().await?;
        self.lock_tx(&mut tx).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Lock the originating MCP OAuth grant and user row (`g, u`) without
    /// locking `athena_sessions`, so callers that subsequently lock
    /// `athena_sessions` `FOR UPDATE` never perform a `SHARE -> UPDATE`
    /// lock upgrade or invert lock order.
    pub async fn lock_grant_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<(), StoreError> {
        sqlx::query_scalar!(
            "SELECT g.id FROM mcp_oauth_grants g JOIN users u ON u.id = g.user_id
             WHERE g.id = $1 AND g.user_id = $2 AND g.resource = $3 AND g.scope = 'athena:tools'
               AND g.revoked_at IS NULL AND g.expires_at > clock_timestamp() AND u.is_active
             FOR SHARE OF g, u",
            self.grant_id,
            self.user_id,
            self.resource,
        )
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| StoreError::Forbidden("MCP grant or Session is no longer active".into()))?;
        Ok(())
    }

    pub async fn lock_tx(&self, tx: &mut Transaction<'_, Postgres>) -> Result<(), StoreError> {
        self.lock_grant_tx(tx).await?;
        sqlx::query_scalar!(
            "SELECT id FROM athena_sessions
             WHERE id = $1 AND lab_id = $2
               AND archived_at IS NULL AND archive_operation_id IS NULL
             FOR SHARE",
            self.session_id,
            self.lab_id,
        )
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| StoreError::Forbidden("MCP grant or Session is no longer active".into()))?;
        Ok(())
    }
}

/// The authenticated principal admitted at the transport boundary.
#[derive(Debug, Clone)]
pub enum SessionApiPrincipal {
    McpRepl(McpReplScope),
    Human {
        user_id: Uuid,
    },
    ApiCredential(Box<super::rbac::AuthenticatedApiCredential>),
    Action {
        action_match: ActionAttemptMatch,
    },
    ManagedAgent {
        agent_id: Uuid,
        owner_user_id: Uuid,
        lab_id: Uuid,
        session_id: Uuid,
    },
}

impl SessionApiPrincipal {
    pub fn managed_agent_id(&self) -> Option<Uuid> {
        match self {
            Self::ManagedAgent { agent_id, .. } => Some(*agent_id),
            _ => None,
        }
    }
}

/// Exact action authority derived under the current attempt fence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionSessionApiScope {
    pub lab_id: Uuid,
    pub principal_user_id: Uuid,
    pub launch_session_id: Option<Uuid>,
    pub launch_transcript_id: Option<Uuid>,
    pub run_authority: AgentAuthority,
    pub principal_credential_id: Option<Uuid>,
    pub controller: SessionControllerProvenance,
}

/// Effective authority used to hydrate Session and Agent state for one caller.
#[derive(Debug, Clone)]
pub struct SessionApiAuthority {
    pub managed_agent_id: Option<Uuid>,
    pub lab_id: Uuid,
    pub principal_user_id: Uuid,
    pub run_authority: AgentAuthority,
    pub principal_credential_id: Option<Uuid>,
    pub credential: Option<Box<super::rbac::AuthenticatedApiCredential>>,
    pub controller: Option<SessionControllerProvenance>,
}

/// One Session admitted for the effective principal.
#[derive(Debug, Clone)]
pub struct AuthorizedSession {
    pub can_view_private_state: bool,
    pub session_id: Uuid,
    pub authority: SessionApiAuthority,
}

/// One Agent admitted for the effective principal.
///
/// Human owners retain their existing authority. Current action controllers
/// may operate controller-created Agents throughout their lab.
/// A human lab member may also receive read-only authority for an Agent with
/// durable controller provenance. Ordinary human Agents remain owner-private.
#[derive(Debug, Clone)]
pub struct AuthorizedAgent {
    pub agent_id: Uuid,
    pub session_id: Uuid,
    pub owner_user_id: Uuid,
    pub authority: SessionApiAuthority,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CurrentAgentLifecycle {
    pub ended: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
struct SessionAuthorityRow {
    session_id: Uuid,
    lab_id: Uuid,
    is_active: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
struct AgentAuthorityRow {
    agent_id: Uuid,
    session_id: Uuid,
    lab_id: Uuid,
    user_id: Uuid,
    controller_run_id: Option<Uuid>,
    controller_node_id: Option<String>,
    session_is_active: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TargetAccess {
    ActiveRead,
    HistoricalRead,
    Mutation,
}

/// Lock the current action attempt and derive its durable Session API scope.
///
/// The returned controller is the current Run/node, not the launch Run's
/// parent lineage. The Run and attempt locks remain held by `tx`.
pub async fn lock_action_scope_tx(
    tx: &mut Transaction<'_, Postgres>,
    action_match: &ActionAttemptMatch,
) -> Result<ActionSessionApiScope, StoreError> {
    let attempt = action_fence::lock_current_action_attempt_tx(tx, action_match)
        .await?
        .ok_or_else(|| {
            StoreError::Forbidden("Action attempt capability is no longer current".to_string())
        })?;
    let run = sqlx::query!(
        r#"
        SELECT lab_id,
               principal_user_id AS "principal_user_id?",
               launch_session_id,
               launch_transcript_id,
               authority_kind,
               authority_role,
               authority_custom_role_id,
               principal_credential_id
        FROM runs
        WHERE id = $1
        "#,
        attempt.run_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: attempt.run_id,
    })?;
    let principal_user_id = run.principal_user_id.ok_or_else(|| {
        StoreError::Conflict(format!(
            "active Run {} has no runtime principal",
            attempt.run_id
        ))
    })?;
    let run_authority = AgentAuthority::from_stored(
        &run.authority_kind,
        run.authority_role.as_deref(),
        run.authority_custom_role_id,
    )
    .map_err(|_| StoreError::Internal("invalid stored run authority".to_string()))?;

    Ok(ActionSessionApiScope {
        lab_id: run.lab_id,
        principal_user_id,
        launch_session_id: run.launch_session_id,
        launch_transcript_id: run.launch_transcript_id,
        run_authority,
        principal_credential_id: run.principal_credential_id,
        controller: SessionControllerProvenance::new(attempt.run_id, attempt.node_id)?,
    })
}

/// Authorize a lab-scoped read while retaining human membership or action
/// attempt authority in the caller-owned transaction.
pub async fn authorize_lab_read_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    lab_id: Uuid,
) -> Result<SessionApiAuthority, StoreError> {
    authorize_lab_tx(
        tx,
        authorization,
        principal,
        lab_id,
        LabAction::ViewSessions,
    )
    .await
}

/// Both preflight (including replay) and admission enforce the kernel's Session pin.
pub(super) async fn authorize_session_creation_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    requested_lab_id: Option<Uuid>,
) -> Result<SessionApiAuthority, StoreError> {
    if matches!(principal, SessionApiPrincipal::McpRepl(_)) {
        return Err(StoreError::Forbidden(
            "MCP kernel cannot create another Session".into(),
        ));
    }
    authorize_requested_lab_shared_mutation_tx(tx, authorization, principal, requested_lab_id).await
}

/// Resolve the optional lab selector for shared Session and Repo mutations.
pub async fn authorize_requested_lab_shared_mutation_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    requested_lab_id: Option<Uuid>,
) -> Result<SessionApiAuthority, StoreError> {
    match principal {
        SessionApiPrincipal::McpRepl(scope) => {
            authorize_lab_tx(
                tx,
                authorization,
                principal,
                requested_lab_id.unwrap_or(scope.lab_id),
                LabAction::ManageSessions,
            )
            .await
        }
        SessionApiPrincipal::Human { user_id } => {
            let lab_id = requested_lab_id.ok_or_else(|| {
                StoreError::Validation("lab_id is required for human callers".to_string())
            })?;
            lock_human_lab_membership_tx(
                tx,
                authorization,
                lab_id,
                *user_id,
                LabAction::ManageSessions,
            )
            .await?;
            Ok(human_authority(lab_id, *user_id))
        }
        SessionApiPrincipal::ApiCredential(cred) => {
            let lab_id = requested_lab_id.or(cred.lab_id).ok_or_else(|| {
                StoreError::Validation("lab_id is required for API key callers".to_string())
            })?;
            authorize_api_credential_lab_access_tx(
                tx,
                authorization,
                cred,
                lab_id,
                LabAction::ManageSessions,
            )
            .await
        }
        SessionApiPrincipal::Action { action_match } => {
            let scope = lock_action_scope_tx(tx, action_match).await?;
            if requested_lab_id.is_some_and(|lab_id| lab_id != scope.lab_id) {
                return Err(StoreError::Forbidden(
                    "Action attempt cannot access a different lab".to_string(),
                ));
            }
            authorize_action_lab_access_tx(tx, authorization, &scope, LabAction::ManageSessions)
                .await?;
            Ok(action_authority(scope))
        }
        SessionApiPrincipal::ManagedAgent { lab_id, .. } => {
            if requested_lab_id.is_some_and(|req| req != *lab_id) {
                return Err(StoreError::Forbidden(
                    "Managed agent cannot access a different lab".to_string(),
                ));
            }
            authorize_managed_agent_lab_access_tx(
                tx,
                authorization,
                principal,
                LabAction::ManageSessions,
            )
            .await
        }
    }
}

/// Authorize one Session read. The target remains locked for the transaction,
/// so callers may safely compose the authorization with one consistent
/// caller-private projection.
pub async fn authorize_session_read_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    session_id: Uuid,
) -> Result<AuthorizedSession, StoreError> {
    authorize_session_tx(
        tx,
        authorization,
        principal,
        session_id,
        LabAction::ViewSessions,
        TargetAccess::ActiveRead,
    )
    .await
}

/// Authorize archival before acquiring the lifecycle fence.
pub async fn authorize_session_archive_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    session_id: Uuid,
) -> Result<AuthorizedSession, StoreError> {
    if matches!(
        principal,
        SessionApiPrincipal::McpRepl(_) | SessionApiPrincipal::ManagedAgent { .. }
    ) {
        return Err(StoreError::Forbidden(
            "Python kernels cannot archive Sessions".into(),
        ));
    }
    authorize_session_shared_mutation_tx(tx, authorization, principal, session_id).await
}

/// Authorize one shared Session mutation. This deliberately locks and
/// authorizes archived targets so the caller can check durable idempotent
/// replay before applying current lifecycle admission to a new request.
/// Callers must keep `tx` open through the mutation and its idempotency write.
pub async fn authorize_session_shared_mutation_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    session_id: Uuid,
) -> Result<AuthorizedSession, StoreError> {
    authorize_session_tx(
        tx,
        authorization,
        principal,
        session_id,
        LabAction::ManageSessions,
        TargetAccess::Mutation,
    )
    .await
}

/// Authorize a caller-private mutation rooted in one shared Session, such as
/// adding the caller's SessionRepos or creating the caller's Agent. Human
/// callers need current Viewer membership; action callers are lab-scoped.
/// Archived targets remain
/// authorizable for replay-before-ambient-state ordering. Callers must retain
/// `tx` through commit.
pub async fn authorize_session_private_mutation_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    session_id: Uuid,
) -> Result<AuthorizedSession, StoreError> {
    authorize_session_tx(
        tx,
        authorization,
        principal,
        session_id,
        LabAction::UseSessions,
        TargetAccess::Mutation,
    )
    .await
}

/// Attachment lifecycle uses the shared attachment permission while retaining
/// the caller's private attachment ownership and current attempt fence.
pub async fn authorize_session_attachment_mutation_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    session_id: Uuid,
) -> Result<AuthorizedSession, StoreError> {
    authorize_session_tx(
        tx,
        authorization,
        principal,
        session_id,
        LabAction::ManageAttachments,
        TargetAccess::Mutation,
    )
    .await
}

pub async fn authorize_session_publication_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    session_id: Uuid,
) -> Result<AuthorizedSession, StoreError> {
    let session =
        authorize_session_attachment_mutation_tx(tx, authorization, principal, session_id).await?;
    authorize_lab_tx(
        tx,
        authorization,
        principal,
        session.authority.lab_id,
        LabAction::PublishCode,
    )
    .await?;
    Ok(session)
}

/// Authorize one Agent read. Ordinary human Agents remain owner-private, while
/// controller-created Agents are readable by lab members who may view Runs.
pub async fn authorize_agent_read_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    agent_id: Uuid,
) -> Result<AuthorizedAgent, StoreError> {
    authorize_agent_tx(
        tx,
        authorization,
        principal,
        agent_id,
        LabAction::ViewSessions,
        AgentOperation::ReadHistory,
        TargetAccess::ActiveRead,
    )
    .await
}

/// Authorize one Agent for a durable historical projection.
///
/// This deliberately includes ended Agents and archived Sessions so a caller
/// can still resolve the exact result of an already-accepted message receipt.
/// It remains read-only and retains current lab membership or action-attempt
/// authority plus exact Agent ownership or controller provenance.
pub async fn authorize_agent_historical_read_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    agent_id: Uuid,
) -> Result<AuthorizedAgent, StoreError> {
    authorize_agent_tx(
        tx,
        authorization,
        principal,
        agent_id,
        LabAction::ViewSessions,
        AgentOperation::ReadHistory,
        TargetAccess::HistoricalRead,
    )
    .await
}

/// Authorize the immutable origin pair already derived from one locked action
/// attempt. This keeps the global Run/attempt -> Session -> Agent lock order and
/// requires the two Run provenance fields to describe one caller-owned Agent in
/// the Run's exact lab. It never falls back to controller-created resources.
pub async fn authorize_action_origin_agent_historical_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    scope: ActionSessionApiScope,
    session_id: Uuid,
    agent_id: Uuid,
) -> Result<AuthorizedAgent, StoreError> {
    if scope.launch_session_id != Some(session_id) || scope.launch_transcript_id != Some(agent_id) {
        return Err(StoreError::NotFound {
            entity: "Agent",
            id: agent_id,
        });
    }
    let session =
        match lock_session_authority_row_tx(tx, session_id, TargetAccess::HistoricalRead).await {
            Ok(session) => session,
            Err(StoreError::NotFound { .. }) => {
                return Err(StoreError::NotFound {
                    entity: "Agent",
                    id: agent_id,
                });
            }
            Err(error) => return Err(error),
        };
    if session.lab_id != scope.lab_id {
        return Err(StoreError::NotFound {
            entity: "Agent",
            id: agent_id,
        });
    }
    let target = lock_historical_agent_authority_row_in_session_tx(tx, &session, agent_id).await?;
    if target.lab_id != scope.lab_id || target.user_id != scope.principal_user_id {
        return Err(StoreError::NotFound {
            entity: "Agent",
            id: agent_id,
        });
    }
    lock_human_lab_membership_tx(
        tx,
        authorization,
        scope.lab_id,
        scope.principal_user_id,
        LabAction::ViewSessions,
    )
    .await?;
    Ok(AuthorizedAgent {
        agent_id: target.agent_id,
        session_id: target.session_id,
        owner_user_id: target.user_id,
        authority: action_authority(scope),
    })
}

/// Authorize one caller-private Agent mutation. Human callers need current
/// Viewer membership plus exact transcript ownership; action callers may
/// also control other controller-created Agents in their lab. Ended Agents and archived Sessions
/// remain authorizable for replay-before-ambient-state ordering. Callers must
/// retain `tx` through commit.
pub async fn authorize_agent_mutation_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    agent_id: Uuid,
) -> Result<AuthorizedAgent, StoreError> {
    authorize_agent_tx(
        tx,
        authorization,
        principal,
        agent_id,
        LabAction::UseSessions,
        AgentOperation::Supervise,
        TargetAccess::Mutation,
    )
    .await
}

pub(super) async fn authorize_agent_send_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    agent_id: Uuid,
) -> Result<AuthorizedAgent, StoreError> {
    authorize_agent_tx(
        tx,
        authorization,
        principal,
        agent_id,
        LabAction::UseSessions,
        AgentOperation::Send,
        TargetAccess::Mutation,
    )
    .await
}

/// Apply current lifecycle admission to an already-authorized Agent mutation.
///
/// Mutation authorization deliberately admits inactive geometry so an exact
/// idempotent replay can win first. New work calls this afterward while the
/// same Session and Agent locks remain held. An exactly authorized ended Agent
/// has the governed `AGENT_CLOSED` conflict; archived or lifecycle-mismatched
/// geometry remains concealed as not found.
pub async fn require_active_agent_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorized: &AuthorizedAgent,
) -> Result<(), StoreError> {
    let lifecycle = require_current_agent_tx(tx, authorized).await?;
    if lifecycle.ended {
        return Err(StoreError::coded_conflict(StoreConflictKind::AgentClosed));
    }
    Ok(())
}

/// Require current Session/Agent geometry while permitting an ended Agent.
/// Lifecycle mutations use this after exact replay admission so resume can
/// reopen a closed Agent without admitting archived or stale generations.
pub async fn require_current_agent_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorized: &AuthorizedAgent,
) -> Result<CurrentAgentLifecycle, StoreError> {
    let state = sqlx::query!(
        "SELECT transcript.ended_at IS NOT NULL AS \"ended!\", \
                session.archived_at IS NULL \
                    AND session.archive_operation_id IS NULL \
                    AND transcript.lifecycle_generation = session.lifecycle_generation \
                    AS \"active_geometry!\" \
         FROM session_transcripts transcript \
         JOIN athena_sessions session ON session.id = transcript.session_id \
         WHERE transcript.id = $1 AND transcript.session_id = $2 \
           AND transcript.user_id = $3",
        authorized.agent_id,
        authorized.session_id,
        authorized.owner_user_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(state) = state else {
        return Err(StoreError::NotFound {
            entity: "Agent",
            id: authorized.agent_id,
        });
    };
    if !state.active_geometry {
        return Err(StoreError::NotFound {
            entity: "Agent",
            id: authorized.agent_id,
        });
    }
    Ok(CurrentAgentLifecycle { ended: state.ended })
}

/// Convenience wrapper for a standalone Session read. Mutations deliberately
/// have no pool wrapper because their action fence must survive through commit.
pub async fn authorize_session_read(
    pool: &PgPool,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    session_id: Uuid,
) -> Result<AuthorizedSession, StoreError> {
    let mut tx = pool.begin().await?;
    let authorized =
        authorize_session_read_tx(&mut tx, authorization, principal, session_id).await?;
    tx.commit().await?;
    Ok(authorized)
}

/// Convenience wrapper for a standalone Agent read. Mutations deliberately
/// have no pool wrapper because their action fence must survive through commit.
pub async fn authorize_agent_read(
    pool: &PgPool,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    agent_id: Uuid,
) -> Result<AuthorizedAgent, StoreError> {
    let mut tx = pool.begin().await?;
    let authorized = authorize_agent_read_tx(&mut tx, authorization, principal, agent_id).await?;
    tx.commit().await?;
    Ok(authorized)
}

/// Convenience wrapper for a durable historical Agent projection.
pub async fn authorize_agent_historical_read(
    pool: &PgPool,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    agent_id: Uuid,
) -> Result<AuthorizedAgent, StoreError> {
    let mut tx = pool.begin().await?;
    let authorized =
        authorize_agent_historical_read_tx(&mut tx, authorization, principal, agent_id).await?;
    tx.commit().await?;
    Ok(authorized)
}

pub async fn authorize_lab_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    lab_id: Uuid,
    human_action: LabAction,
) -> Result<SessionApiAuthority, StoreError> {
    match principal {
        SessionApiPrincipal::Human { user_id }
        | SessionApiPrincipal::McpRepl(McpReplScope { user_id, .. }) => {
            if let SessionApiPrincipal::McpRepl(scope) = principal {
                scope.require_lab(lab_id)?;
                scope.lock_tx(tx).await?;
            }
            lock_human_lab_membership_tx(tx, authorization, lab_id, *user_id, human_action).await?;
            Ok(human_authority(lab_id, *user_id))
        }
        SessionApiPrincipal::ApiCredential(cred) => {
            authorize_api_credential_lab_access_tx(tx, authorization, cred, lab_id, human_action)
                .await
        }
        SessionApiPrincipal::Action { action_match } => {
            let scope = lock_action_scope_tx(tx, action_match).await?;
            if scope.lab_id != lab_id {
                return Err(StoreError::Forbidden(
                    "Action attempt cannot access a different lab".to_string(),
                ));
            }
            authorize_action_lab_access_tx(tx, authorization, &scope, human_action).await?;
            Ok(action_authority(scope))
        }
        SessionApiPrincipal::ManagedAgent {
            lab_id: managed_lab_id,
            ..
        } => {
            if *managed_lab_id != lab_id {
                return Err(StoreError::Forbidden(
                    "Managed agent cannot access a different lab".to_string(),
                ));
            }
            authorize_managed_agent_lab_access_tx(tx, authorization, principal, human_action).await
        }
    }
}

async fn authorize_session_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    session_id: Uuid,
    human_action: LabAction,
    access: TargetAccess,
) -> Result<AuthorizedSession, StoreError> {
    match principal {
        SessionApiPrincipal::Human { user_id }
        | SessionApiPrincipal::McpRepl(McpReplScope { user_id, .. }) => {
            if let SessionApiPrincipal::McpRepl(scope) = principal {
                scope.require_session(session_id)?;
                // Lock (g, u) before locking athena_sessions once in its final
                // mode so concurrent mutations never upgrade SHARE -> UPDATE.
                scope.lock_grant_tx(tx).await?;
            }
            let target = lock_session_authority_row_tx(tx, session_id, access).await?;
            if let SessionApiPrincipal::McpRepl(scope) = principal {
                if target.lab_id != scope.lab_id || !target.is_active {
                    return Err(StoreError::Forbidden(
                        "MCP grant or Session is no longer active".into(),
                    ));
                }
            }
            lock_human_lab_membership_tx(tx, authorization, target.lab_id, *user_id, human_action)
                .await?;
            Ok(AuthorizedSession {
                can_view_private_state: true,
                session_id: target.session_id,
                authority: human_authority(target.lab_id, *user_id),
            })
        }
        SessionApiPrincipal::ApiCredential(cred) => {
            let target = lock_session_authority_row_tx(tx, session_id, access).await?;
            let authority = authorize_api_credential_lab_access_tx(
                tx,
                authorization,
                cred,
                target.lab_id,
                human_action,
            )
            .await?;
            Ok(AuthorizedSession {
                can_view_private_state: true,
                session_id: target.session_id,
                authority,
            })
        }
        SessionApiPrincipal::Action { action_match } => {
            // Keep the global parent Run -> attempt -> target resource order.
            let scope = lock_action_scope_tx(tx, action_match).await?;
            let target = lock_session_authority_row_tx(tx, session_id, access).await?;
            if !action_authorizes_session(&scope, &target) {
                return Err(StoreError::NotFound {
                    entity: "Session",
                    id: session_id,
                });
            }
            authorize_action_lab_access_tx(tx, authorization, &scope, human_action).await?;
            Ok(AuthorizedSession {
                can_view_private_state: true,
                session_id: target.session_id,
                authority: action_authority(scope),
            })
        }
        SessionApiPrincipal::ManagedAgent {
            agent_id,
            session_id: current,
            lab_id: managed_lab_id,
            ..
        } => {
            let target = lock_session_authority_row_tx(tx, session_id, access).await?;
            if target.lab_id != *managed_lab_id {
                return Err(StoreError::NotFound {
                    entity: "Session",
                    id: session_id,
                });
            }
            let can_view_private_state = if session_id == *current {
                true
            } else if let Some(creator) = sqlx::query_scalar!(
                "SELECT created_by_agent_id FROM athena_sessions WHERE id = $1",
                session_id
            )
            .fetch_one(&mut **tx)
            .await?
            {
                let source = super::agent_tree::lineage_tx(tx, *agent_id).await?;
                let created_by = super::agent_tree::lineage_tx(tx, creator).await?;
                source.root().id == created_by.root().id
            } else {
                false
            };
            if access == TargetAccess::Mutation && !can_view_private_state {
                return Err(StoreError::NotFound {
                    entity: "Session",
                    id: session_id,
                });
            }
            let auth =
                authorize_managed_agent_lab_access_tx(tx, authorization, principal, human_action)
                    .await?;
            Ok(AuthorizedSession {
                can_view_private_state,
                session_id: target.session_id,
                authority: auth,
            })
        }
    }
}

async fn authorize_agent_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    agent_id: Uuid,
    human_action: LabAction,
    operation: AgentOperation,
    access: TargetAccess,
) -> Result<AuthorizedAgent, StoreError> {
    match principal {
        SessionApiPrincipal::Human { user_id }
        | SessionApiPrincipal::McpRepl(McpReplScope { user_id, .. }) => {
            if let SessionApiPrincipal::McpRepl(scope) = principal {
                // Keep global (g, u) -> athena_sessions -> session_transcripts
                // lock order consistent with authorize_lab_tx and authorize_session_tx.
                scope.lock_grant_tx(tx).await?;
            }
            let target = lock_agent_authority_row_tx(tx, agent_id, access).await?;
            if let SessionApiPrincipal::McpRepl(scope) = principal {
                if target.session_id != scope.session_id {
                    return Err(StoreError::NotFound {
                        entity: "Agent",
                        id: agent_id,
                    });
                }
                if target.lab_id != scope.lab_id || !target.session_is_active {
                    return Err(StoreError::Forbidden(
                        "MCP grant or Session is no longer active".into(),
                    ));
                }
            }
            let action = if target.user_id == *user_id {
                human_action
            } else if access != TargetAccess::Mutation
                && is_controller_agent_tx(tx, agent_id).await?
            {
                LabAction::ViewRuns
            } else {
                return Err(StoreError::NotFound {
                    entity: "Agent",
                    id: agent_id,
                });
            };
            lock_human_lab_membership_tx(tx, authorization, target.lab_id, *user_id, action)
                .await?;
            Ok(AuthorizedAgent {
                agent_id: target.agent_id,
                session_id: target.session_id,
                owner_user_id: target.user_id,
                authority: human_authority(target.lab_id, *user_id),
            })
        }
        SessionApiPrincipal::ApiCredential(cred) => {
            let target = lock_agent_authority_row_tx(tx, agent_id, access).await?;
            let action = if target.user_id == cred.created_by_user_id {
                human_action
            } else if access != TargetAccess::Mutation
                && is_controller_agent_tx(tx, agent_id).await?
            {
                LabAction::ViewRuns
            } else {
                return Err(StoreError::NotFound {
                    entity: "Agent",
                    id: agent_id,
                });
            };
            let authority = authorize_api_credential_lab_access_tx(
                tx,
                authorization,
                cred,
                target.lab_id,
                action,
            )
            .await?;
            Ok(AuthorizedAgent {
                agent_id: target.agent_id,
                session_id: target.session_id,
                owner_user_id: target.user_id,
                authority,
            })
        }
        SessionApiPrincipal::Action { action_match } => {
            // Keep the global parent Run -> attempt -> target resource order.
            let scope = lock_action_scope_tx(tx, action_match).await?;
            let target = lock_agent_authority_row_tx(tx, agent_id, access).await?;
            let authorized_controller = action_authorizes_agent(&scope, &target)
                || (target.lab_id == scope.lab_id && is_controller_agent_tx(tx, agent_id).await?);
            if !authorized_controller {
                return Err(StoreError::NotFound {
                    entity: "Agent",
                    id: agent_id,
                });
            }
            let action = if target.user_id == scope.principal_user_id {
                human_action
            } else if access == TargetAccess::Mutation {
                LabAction::ManageRuns
            } else {
                LabAction::ViewRuns
            };
            authorize_action_lab_access_tx(tx, authorization, &scope, action).await?;
            Ok(AuthorizedAgent {
                agent_id: target.agent_id,
                session_id: target.session_id,
                owner_user_id: target.user_id,
                authority: action_authority(scope),
            })
        }
        SessionApiPrincipal::ManagedAgent {
            agent_id: sender,
            lab_id,
            ..
        } => {
            // Serialize concurrent cross-Agent mutations within the same tree on
            // the root row after locking all involved Sessions in UUID order.
            if access == TargetAccess::Mutation {
                let recipient_session = super::agent_tree::lineage_tx(tx, agent_id)
                    .await?
                    .agent()
                    .session_id;
                super::agent_tree::lock_tree_tx(tx, *sender, Some(recipient_session)).await?;
            }
            let target = lock_agent_authority_row_tx(tx, agent_id, access).await?;
            let actor = super::agent_tree::lineage_tx(tx, *sender).await?;
            let recipient = super::agent_tree::lineage_tx(tx, agent_id).await?;
            let relation = actor.relationship_to(&recipient);
            if target.lab_id != *lab_id || !relation.permits(operation) {
                return Err(StoreError::NotFound {
                    entity: "Agent",
                    id: agent_id,
                });
            }
            let authority =
                authorize_managed_agent_lab_access_tx(tx, authorization, principal, human_action)
                    .await?;
            Ok(AuthorizedAgent {
                agent_id: target.agent_id,
                session_id: target.session_id,
                owner_user_id: target.user_id,
                authority,
            })
        }
    }
}

async fn authorize_managed_agent_lab_access_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    action: LabAction,
) -> Result<SessionApiAuthority, StoreError> {
    let SessionApiPrincipal::ManagedAgent {
        agent_id,
        lab_id,
        owner_user_id,
        session_id,
        ..
    } = *principal
    else {
        return Err(StoreError::Forbidden("Expected a managed Agent".into()));
    };
    let path = super::agent_tree::lock_lineage_tx(tx, agent_id).await?;
    path.require_active()?;
    if (
        path.agent().lab_id,
        path.agent().user_id,
        path.agent().session_id,
    ) != (lab_id, owner_user_id, session_id)
    {
        return Err(StoreError::Forbidden(
            "Agent identity does not match its Session".into(),
        ));
    }
    let grant = super::rbac::resolve_agent_grant_tx(tx, lab_id, agent_id).await?;
    grant.authorize_tx(tx, authorization, action).await?;
    Ok(SessionApiAuthority {
        managed_agent_id: Some(agent_id),
        lab_id,
        principal_user_id: owner_user_id,
        run_authority: path.agent().authority()?,
        principal_credential_id: path.root().owner_credential_id,
        credential: None,
        controller: None,
    })
}

async fn authorize_action_lab_access_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    scope: &ActionSessionApiScope,
    action: LabAction,
) -> Result<(), StoreError> {
    lock_human_lab_membership_tx(
        tx,
        authorization,
        scope.lab_id,
        scope.principal_user_id,
        action,
    )
    .await?;
    if let Some(credential_id) = scope.principal_credential_id {
        super::rbac::authorize_credential_lab_action_tx(
            tx,
            authorization,
            credential_id,
            scope.lab_id,
            action,
        )
        .await?;
    }
    super::authorization::authorize_run_authority_action_tx(
        &mut **tx,
        scope.lab_id,
        scope.run_authority,
        action,
    )
    .await
}

async fn authorize_api_credential_lab_access_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    cred: &super::rbac::AuthenticatedApiCredential,
    lab_id: Uuid,
    action: LabAction,
) -> Result<SessionApiAuthority, StoreError> {
    if cred.kind == athena_core_control::ApiCredentialKind::LabMcp {
        return Err(StoreError::Forbidden(
            "MCP tokens cannot call this API".to_string(),
        ));
    }
    let (current, _) =
        super::rbac::authorize_credential_lab_action_tx(tx, authorization, cred.id, lab_id, action)
            .await?;
    Ok(api_credential_authority(lab_id, &current))
}

pub(super) async fn lock_human_lab_membership_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    action: LabAction,
) -> Result<(), StoreError> {
    super::authorization::authorize_lab_action_after_resource_lock_tx(
        &mut **tx,
        authorization,
        lab_id,
        user_id,
        action,
    )
    .await?;
    Ok(())
}

async fn lock_session_authority_row_tx(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    access: TargetAccess,
) -> Result<SessionAuthorityRow, StoreError> {
    let row = match access {
        TargetAccess::Mutation => {
            sqlx::query_as!(
                SessionAuthorityRow,
                r#"
            SELECT id AS session_id,
                   lab_id,
                   (archived_at IS NULL AND archive_operation_id IS NULL) AS "is_active!"
            FROM athena_sessions
            WHERE id = $1
            FOR UPDATE
            "#,
                session_id,
            )
            .fetch_optional(&mut **tx)
            .await?
        }
        TargetAccess::HistoricalRead => {
            sqlx::query_as!(
                SessionAuthorityRow,
                r#"
                SELECT id AS session_id,
                       lab_id,
                       (archived_at IS NULL AND archive_operation_id IS NULL) AS "is_active!"
                FROM athena_sessions
                WHERE id = $1
                FOR SHARE
                "#,
                session_id,
            )
            .fetch_optional(&mut **tx)
            .await?
        }
        TargetAccess::ActiveRead => {
            sqlx::query_as!(
                SessionAuthorityRow,
                r#"
            SELECT id AS session_id,
                   lab_id,
                   (archived_at IS NULL AND archive_operation_id IS NULL) AS "is_active!"
            FROM athena_sessions
            WHERE id = $1
              AND archived_at IS NULL
              AND archive_operation_id IS NULL
            FOR SHARE
            "#,
                session_id,
            )
            .fetch_optional(&mut **tx)
            .await?
        }
    };
    row.ok_or(StoreError::NotFound {
        entity: "Session",
        id: session_id,
    })
}

async fn lock_agent_authority_row_tx(
    tx: &mut Transaction<'_, Postgres>,
    agent_id: Uuid,
    access: TargetAccess,
) -> Result<AgentAuthorityRow, StoreError> {
    // Resolve immutable parent identity without taking a target lock, then
    // preserve the repository-wide Session -> transcript lock order. The
    // locked transcript query revalidates every resolved fact.
    let session_id = sqlx::query_scalar!(
        "SELECT session_id FROM session_transcripts WHERE id = $1",
        agent_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Agent",
        id: agent_id,
    })?;
    let session = match lock_session_authority_row_tx(tx, session_id, access).await {
        Err(StoreError::NotFound { .. }) if access == TargetAccess::ActiveRead => {
            return Err(StoreError::NotFound {
                entity: "Agent",
                id: agent_id,
            });
        }
        result => result?,
    };
    let row = match access {
        TargetAccess::Mutation => {
            sqlx::query_as!(
                AgentAuthorityRow,
                r#"
            SELECT transcript.id AS agent_id,
                   transcript.session_id,
                   session.lab_id,
                   transcript.user_id,
                   transcript.controller_run_id,
                   transcript.controller_node_id,
                   (session.archived_at IS NULL AND session.archive_operation_id IS NULL) AS "session_is_active!"
            FROM session_transcripts transcript
            JOIN athena_sessions session ON session.id = transcript.session_id
            WHERE transcript.id = $1
              AND transcript.session_id = $2
            FOR UPDATE OF transcript
            "#,
                agent_id,
                session_id,
            )
            .fetch_optional(&mut **tx)
            .await?
        }
        TargetAccess::HistoricalRead => {
            sqlx::query_as!(
                AgentAuthorityRow,
                r#"
                SELECT transcript.id AS agent_id,
                       transcript.session_id,
                       session.lab_id,
                       transcript.user_id,
                       transcript.controller_run_id,
                       transcript.controller_node_id,
                       (session.archived_at IS NULL AND session.archive_operation_id IS NULL) AS "session_is_active!"
                FROM session_transcripts transcript
                JOIN athena_sessions session ON session.id = transcript.session_id
                WHERE transcript.id = $1
                  AND transcript.session_id = $2
                FOR SHARE OF transcript
                "#,
                agent_id,
                session_id,
            )
            .fetch_optional(&mut **tx)
            .await?
        }
        TargetAccess::ActiveRead => {
            sqlx::query_as!(
                AgentAuthorityRow,
                r#"
            SELECT transcript.id AS agent_id,
                   transcript.session_id,
                   session.lab_id,
                   transcript.user_id,
                   transcript.controller_run_id,
                   transcript.controller_node_id,
                   (session.archived_at IS NULL AND session.archive_operation_id IS NULL) AS "session_is_active!"
            FROM session_transcripts transcript
            JOIN athena_sessions session ON session.id = transcript.session_id
            WHERE transcript.id = $1
              AND transcript.session_id = $2
              AND transcript.ended_at IS NULL
              AND transcript.lifecycle_generation = session.lifecycle_generation
              AND session.archived_at IS NULL
              AND session.archive_operation_id IS NULL
            FOR SHARE OF transcript
            "#,
                agent_id,
                session_id,
            )
            .fetch_optional(&mut **tx)
            .await?
        }
    };
    let target = row.ok_or(StoreError::NotFound {
        entity: "Agent",
        id: agent_id,
    })?;
    if target.session_id != session.session_id || target.lab_id != session.lab_id {
        return Err(StoreError::Internal(
            "Agent parent changed while its authority was locked".to_string(),
        ));
    }
    Ok(target)
}

async fn lock_historical_agent_authority_row_in_session_tx(
    tx: &mut Transaction<'_, Postgres>,
    session: &SessionAuthorityRow,
    agent_id: Uuid,
) -> Result<AgentAuthorityRow, StoreError> {
    let target = sqlx::query_as!(
        AgentAuthorityRow,
        r#"
        SELECT transcript.id AS agent_id,
               transcript.session_id,
               parent.lab_id,
               transcript.user_id,
               transcript.controller_run_id,
               transcript.controller_node_id,
               (parent.archived_at IS NULL AND parent.archive_operation_id IS NULL) AS "session_is_active!"
        FROM session_transcripts transcript
        JOIN athena_sessions parent ON parent.id = transcript.session_id
        WHERE transcript.id = $1
          AND transcript.session_id = $2
          AND parent.lab_id = $3
        FOR SHARE OF transcript
        "#,
        agent_id,
        session.session_id,
        session.lab_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Agent",
        id: agent_id,
    })?;
    if target.session_id != session.session_id || target.lab_id != session.lab_id {
        return Err(StoreError::Internal(
            "Origin Agent parent changed while its Session was locked".to_string(),
        ));
    }
    Ok(target)
}

fn human_authority(lab_id: Uuid, user_id: Uuid) -> SessionApiAuthority {
    SessionApiAuthority {
        managed_agent_id: None,
        lab_id,
        principal_user_id: user_id,
        run_authority: AgentAuthority::Owner,
        principal_credential_id: None,
        credential: None,
        controller: None,
    }
}

fn api_credential_authority(
    lab_id: Uuid,
    cred: &super::rbac::AuthenticatedApiCredential,
) -> SessionApiAuthority {
    SessionApiAuthority {
        managed_agent_id: None,
        lab_id,
        principal_user_id: cred.created_by_user_id,
        run_authority: AgentAuthority::Owner,
        principal_credential_id: Some(cred.id),
        credential: Some(Box::new(cred.clone())),
        controller: None,
    }
}

fn action_authority(scope: ActionSessionApiScope) -> SessionApiAuthority {
    SessionApiAuthority {
        managed_agent_id: None,
        lab_id: scope.lab_id,
        principal_user_id: scope.principal_user_id,
        run_authority: scope.run_authority,
        principal_credential_id: scope.principal_credential_id,
        credential: None,
        controller: Some(scope.controller),
    }
}

fn action_authorizes_session(scope: &ActionSessionApiScope, target: &SessionAuthorityRow) -> bool {
    target.lab_id == scope.lab_id
}

async fn is_controller_agent_tx(
    tx: &mut Transaction<'_, Postgres>,
    agent_id: Uuid,
) -> Result<bool, StoreError> {
    Ok(super::agent_tree::lineage_tx(tx, agent_id)
        .await?
        .root()
        .controller_run_id
        .is_some())
}

fn action_authorizes_agent(scope: &ActionSessionApiScope, target: &AgentAuthorityRow) -> bool {
    target.lab_id == scope.lab_id
        && (target.user_id == scope.principal_user_id
            || (target.controller_run_id.is_some() && target.controller_node_id.is_some()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn action_scope() -> ActionSessionApiScope {
        ActionSessionApiScope {
            lab_id: Uuid::new_v4(),
            principal_user_id: Uuid::new_v4(),
            launch_session_id: Some(Uuid::new_v4()),
            launch_transcript_id: Some(Uuid::new_v4()),
            run_authority: AgentAuthority::Owner,
            principal_credential_id: None,
            controller: SessionControllerProvenance::new(Uuid::new_v4(), "controller")
                .expect("controller"),
        }
    }

    #[test]
    fn action_session_authority_is_lab_wide() {
        let scope = action_scope();
        let session = SessionAuthorityRow {
            session_id: Uuid::new_v4(),
            lab_id: scope.lab_id,
            is_active: true,
        };
        assert!(action_authorizes_session(&scope, &session));
        assert!(!action_authorizes_session(
            &scope,
            &SessionAuthorityRow {
                lab_id: Uuid::new_v4(),
                ..session
            }
        ));
    }

    #[test]
    fn action_agent_authority_is_lab_wide_for_controllers_and_owner_private_for_chats() {
        let scope = action_scope();
        let agent = AgentAuthorityRow {
            agent_id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
            lab_id: scope.lab_id,
            user_id: Uuid::new_v4(),
            controller_run_id: Some(Uuid::new_v4()),
            controller_node_id: Some("another-controller".into()),
            session_is_active: true,
        };
        assert!(action_authorizes_agent(&scope, &agent));
        assert!(!action_authorizes_agent(
            &scope,
            &AgentAuthorityRow {
                lab_id: Uuid::new_v4(),
                ..agent.clone()
            }
        ));
        let private = AgentAuthorityRow {
            controller_run_id: None,
            controller_node_id: None,
            ..agent.clone()
        };
        assert!(!action_authorizes_agent(&scope, &private));
        assert!(action_authorizes_agent(
            &scope,
            &AgentAuthorityRow {
                user_id: scope.principal_user_id,
                ..private
            }
        ));
        assert!(!action_authorizes_agent(
            &scope,
            &AgentAuthorityRow {
                controller_node_id: None,
                ..agent.clone()
            }
        ));
        assert!(!action_authorizes_agent(
            &scope,
            &AgentAuthorityRow {
                controller_run_id: None,
                ..agent
            }
        ));
    }
}
