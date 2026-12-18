//! DB-backed membership facts composed with the pluggable tenant role policy.
//!
//! Point and transactional authorization share the same typed request. The
//! transactional variants hold membership and containing-scope rows through
//! commit so revocation and protected durable mutations have deterministic
//! ordering.

use std::{collections::BTreeSet, sync::Arc};

use athena_core_control::{
    AuthorizationDecision, BuiltInRolePolicy, EffectiveLabRole, EffectiveTeamRole, LabAction,
    LabRole, LabRoleRef, PrincipalRef, RoleGrant, RolePolicyEvaluator, RolePolicyRequest,
    ScopeResourceRef, TeamAction, TeamRole, TeamRoleRef,
};
use serde::Serialize;
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use super::{PgCoreControlStore, StoreError};

mod team_access;
pub use team_access::{TeamAccessPolicy, UnrestrictedTeamAccess};

/// Process-local policy evaluator configuration carried by the durable store.
///
/// The default is the exact built-in role table. A qualified policy-engine
/// adapter can be injected without changing protected operation call sites.
#[derive(Debug, Clone)]
pub struct AuthorizationService {
    evaluator: Arc<dyn RolePolicyEvaluator>,
    team_access: Arc<dyn TeamAccessPolicy>,
}

impl Default for AuthorizationService {
    fn default() -> Self {
        Self::new(Arc::new(BuiltInRolePolicy))
    }
}

impl AuthorizationService {
    pub fn new(evaluator: Arc<dyn RolePolicyEvaluator>) -> Self {
        Self {
            evaluator,
            team_access: Arc::new(UnrestrictedTeamAccess),
        }
    }

    pub fn with_team_access(mut self, policy: Arc<dyn TeamAccessPolicy>) -> Self {
        self.team_access = policy;
        self
    }

    pub async fn check_team_action(
        &self,
        connection: &mut PgConnection,
        team_id: Uuid,
        action: impl Into<athena_core_control::ScopeAction>,
    ) -> Result<(), StoreError> {
        self.team_access
            .check(connection, team_id, action.into())
            .await
    }

    pub async fn check_lab_action(
        &self,
        connection: &mut PgConnection,
        lab_id: Uuid,
        action: LabAction,
    ) -> Result<(), StoreError> {
        let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", lab_id)
            .fetch_optional(&mut *connection)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Lab",
                id: lab_id,
            })?;
        self.check_team_action(connection, team_id, action).await
    }

    pub fn policy_revision(&self) -> &str {
        self.evaluator.policy_revision()
    }

    pub fn evaluate(
        &self,
        request: &RolePolicyRequest,
    ) -> Result<AuthorizationDecision, StoreError> {
        let decision = self.evaluator.evaluate(request).map_err(|error| {
            trace_evaluation_failure(request, self.policy_revision(), &error.to_string());
            StoreError::Internal(error.to_string())
        })?;
        self.validate_decision(request, &decision)
            .inspect_err(|error| {
                trace_evaluation_failure(request, self.policy_revision(), &error.to_string());
            })?;
        trace_decision(request, &decision);
        Ok(decision)
    }

    pub fn evaluate_batch(
        &self,
        requests: &[RolePolicyRequest],
    ) -> Result<Vec<AuthorizationDecision>, StoreError> {
        let decisions = self.evaluator.evaluate_batch(requests).map_err(|error| {
            for request in requests {
                trace_evaluation_failure(request, self.policy_revision(), &error.to_string());
            }
            StoreError::Internal(error.to_string())
        })?;
        if decisions.len() != requests.len() {
            tracing::error!(
                authorization_policy_revision = self.policy_revision(),
                authorization_request_count = requests.len(),
                authorization_decision_count = decisions.len(),
                "authorization evaluator returned a malformed batch"
            );
            return Err(StoreError::Internal(format!(
                "authorization evaluator returned {} decisions for {} requests",
                decisions.len(),
                requests.len()
            )));
        }
        for (request, decision) in requests.iter().zip(&decisions) {
            self.validate_decision(request, decision)
                .inspect_err(|error| {
                    trace_evaluation_failure(request, self.policy_revision(), &error.to_string());
                })?;
            trace_decision(request, decision);
        }
        Ok(decisions)
    }

    fn validate_decision(
        &self,
        request: &RolePolicyRequest,
        decision: &AuthorizationDecision,
    ) -> Result<(), StoreError> {
        if decision.policy_revision() != self.policy_revision() {
            return Err(StoreError::Internal(format!(
                "authorization evaluator revision mismatch: expected {}, received {}",
                self.policy_revision(),
                decision.policy_revision()
            )));
        }
        if decision.is_allowed()
            && !decision.determining_role().is_some_and(|role| {
                request
                    .grants()
                    .iter()
                    .any(|grant| grant.scope() == request.resource() && grant.role() == role)
            })
        {
            return Err(StoreError::Internal(
                "authorization evaluator allowed without an applicable determining grant"
                    .to_string(),
            ));
        }
        Ok(())
    }

    pub fn effective_lab_decision(
        &self,
        principal: PrincipalRef,
        lab_id: Uuid,
        role: &EffectiveLabRole,
        action: LabAction,
    ) -> Result<AuthorizationDecision, StoreError> {
        let request = RolePolicyRequest::new(
            principal,
            action,
            ScopeResourceRef::Lab(lab_id),
            vec![RoleGrant::effective_lab(lab_id, role)],
        )
        .map_err(|error| StoreError::Internal(error.to_string()))?;
        self.evaluate(&request)
    }

    pub fn effective_team_decision(
        &self,
        principal: PrincipalRef,
        team_id: Uuid,
        role: &EffectiveTeamRole,
        action: TeamAction,
    ) -> Result<AuthorizationDecision, StoreError> {
        let request = RolePolicyRequest::new(
            principal,
            action,
            ScopeResourceRef::Team(team_id),
            vec![RoleGrant::effective_team(team_id, role)],
        )
        .map_err(|error| StoreError::Internal(error.to_string()))?;
        self.evaluate(&request)
    }

    pub fn effective_team_capabilities(
        &self,
        principal: PrincipalRef,
        team_id: Uuid,
        role: &EffectiveTeamRole,
    ) -> Result<TeamCapabilities, StoreError> {
        let grant = RoleGrant::effective_team(team_id, role);
        let requests = TeamCapabilities::ACTIONS
            .iter()
            .copied()
            .map(|action| {
                RolePolicyRequest::new(
                    principal,
                    action,
                    ScopeResourceRef::Team(team_id),
                    vec![grant.clone()],
                )
                .map_err(|error| StoreError::Internal(error.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        TeamCapabilities::from_decisions(&self.evaluate_batch(&requests)?)
    }

    pub fn effective_lab_capabilities(
        &self,
        principal: PrincipalRef,
        lab_id: Uuid,
        role: &EffectiveLabRole,
    ) -> Result<LabCapabilities, StoreError> {
        let grant = RoleGrant::effective_lab(lab_id, role);
        let requests = LabCapabilities::ACTIONS
            .iter()
            .copied()
            .map(|action| {
                RolePolicyRequest::new(
                    principal,
                    action,
                    ScopeResourceRef::Lab(lab_id),
                    vec![grant.clone()],
                )
                .map_err(|error| StoreError::Internal(error.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        LabCapabilities::from_decisions(&self.evaluate_batch(&requests)?)
    }
}

fn trace_decision(request: &RolePolicyRequest, decision: &AuthorizationDecision) {
    let (principal_kind, principal_id) = principal_audit_fields(request.principal());
    tracing::debug!(
        authorization_action = request.action().id(),
        authorization_effect = decision.effect().id(),
        authorization_reason = decision.reason().id(),
        authorization_policy_revision = decision.policy_revision(),
        authorization_principal_kind = principal_kind,
        authorization_principal_id = principal_id.as_deref().unwrap_or(""),
        authorization_resource_kind = request.resource().kind().id(),
        authorization_resource_id = %request.resource().id(),
        authorization_determining_role = decision
            .determining_role()
            .map(|role| role.as_str())
            .unwrap_or(""),
        "authorization role-policy decision"
    );
}

fn trace_evaluation_failure(request: &RolePolicyRequest, revision: &str, error: &str) {
    let (principal_kind, principal_id) = principal_audit_fields(request.principal());
    tracing::error!(
        authorization_action = request.action().id(),
        authorization_policy_revision = revision,
        authorization_principal_kind = principal_kind,
        authorization_principal_id = principal_id.as_deref().unwrap_or(""),
        authorization_resource_kind = request.resource().kind().id(),
        authorization_resource_id = %request.resource().id(),
        %error,
        "authorization evaluator failed closed"
    );
}

fn principal_audit_fields(principal: PrincipalRef) -> (&'static str, Option<String>) {
    match principal {
        PrincipalRef::HumanUser(id) => ("human_user", Some(id.to_string())),
        PrincipalRef::TeamCredential(id) => ("team_credential", Some(id.to_string())),
        PrincipalRef::LabCredential(id) => ("lab_credential", Some(id.to_string())),
        PrincipalRef::Agent(id) => ("agent", Some(id.to_string())),
        PrincipalRef::ActionAttempt(id) => ("action_attempt", Some(id.to_string())),
        PrincipalRef::ComputeEndpoint(id) => ("compute_endpoint", Some(id.to_string())),
        PrincipalRef::InternalService(service) => (
            "internal_service",
            Some(
                match service {
                    athena_core_control::InternalServicePrincipal::ControlPlane => "control_plane",
                    athena_core_control::InternalServicePrincipal::RuntimePlane => "runtime_plane",
                    athena_core_control::InternalServicePrincipal::Scheduler => "scheduler",
                }
                .to_string(),
            ),
        ),
    }
}

/// Canonical browser affordances derived from policy decisions, never from a
/// browser-side role table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct TeamCapabilities {
    pub can_update_team: bool,
    pub can_list_members: bool,
    pub can_manage_members: bool,
    pub can_list_invites: bool,
    pub can_manage_invites: bool,
    pub can_list_labs: bool,
    pub can_create_lab: bool,
    pub can_view_team_usage: bool,
    pub can_view_team_storage: bool,
    pub can_view_model_catalog: bool,
    pub can_manage_model_catalog: bool,
    pub can_view_model_connections: bool,
    pub can_manage_model_connections: bool,
    pub can_view_api_credentials: bool,
    pub can_manage_api_credentials: bool,
    pub can_manage_roles: bool,
}

impl TeamCapabilities {
    const ACTIONS: [TeamAction; 16] = [
        TeamAction::Update,
        TeamAction::ListMembers,
        TeamAction::ManageMembers,
        TeamAction::ListInvites,
        TeamAction::ManageInvites,
        TeamAction::ListLabs,
        TeamAction::CreateLab,
        TeamAction::ViewUsage,
        TeamAction::ViewStorage,
        TeamAction::ViewModelCatalog,
        TeamAction::ManageModelCatalog,
        TeamAction::ViewModelConnections,
        TeamAction::ManageModelConnections,
        TeamAction::ViewApiCredentials,
        TeamAction::ManageApiCredentials,
        TeamAction::ManageRoles,
    ];

    fn from_decisions(decisions: &[AuthorizationDecision]) -> Result<Self, StoreError> {
        let allowed = decisions
            .iter()
            .map(AuthorizationDecision::is_allowed)
            .collect::<Vec<_>>();
        let [can_update_team, can_list_members, can_manage_members, can_list_invites, can_manage_invites, can_list_labs, can_create_lab, can_view_team_usage, can_view_team_storage, can_view_model_catalog, can_manage_model_catalog, can_view_model_connections, can_manage_model_connections, can_view_api_credentials, can_manage_api_credentials, can_manage_roles] =
            allowed.as_slice()
        else {
            return Err(StoreError::Internal(
                "authorization capability projection length mismatch".to_string(),
            ));
        };
        Ok(Self {
            can_update_team: *can_update_team,
            can_list_members: *can_list_members,
            can_manage_members: *can_manage_members,
            can_list_invites: *can_list_invites,
            can_manage_invites: *can_manage_invites,
            can_list_labs: *can_list_labs,
            can_create_lab: *can_create_lab,
            can_view_team_usage: *can_view_team_usage,
            can_view_team_storage: *can_view_team_storage,
            can_view_model_catalog: *can_view_model_catalog,
            can_manage_model_catalog: *can_manage_model_catalog,
            can_view_model_connections: *can_view_model_connections,
            can_manage_model_connections: *can_manage_model_connections,
            can_view_api_credentials: *can_view_api_credentials,
            can_manage_api_credentials: *can_manage_api_credentials,
            can_manage_roles: *can_manage_roles,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct LabCapabilities {
    pub can_manage_sessions: bool,
    pub can_manage_notes: bool,
    pub can_update_lab: bool,
    pub can_delete_lab: bool,
    pub can_view_access: bool,
    pub can_view_roles: bool,
    pub can_view_api_credentials: bool,
    pub can_manage_access: bool,
    pub can_manage_roles: bool,
    pub can_manage_api_credentials: bool,
}

impl LabCapabilities {
    const ACTIONS: [LabAction; 10] = [
        LabAction::ManageSessions,
        LabAction::ManageNotes,
        LabAction::Update,
        LabAction::Delete,
        LabAction::ViewAccess,
        LabAction::ViewRoles,
        LabAction::ViewApiCredentials,
        LabAction::ManageAccess,
        LabAction::ManageRoles,
        LabAction::ManageApiCredentials,
    ];

    fn from_decisions(decisions: &[AuthorizationDecision]) -> Result<Self, StoreError> {
        let [sessions, notes, update_lab, delete_lab, view_access, view_roles, view_api_credentials, manage_access, manage_roles, manage_api_credentials] =
            decisions
        else {
            return Err(StoreError::Internal(
                "authorization capability projection length mismatch".to_string(),
            ));
        };
        Ok(Self {
            can_manage_sessions: sessions.is_allowed(),
            can_manage_notes: notes.is_allowed(),
            can_update_lab: update_lab.is_allowed(),
            can_delete_lab: delete_lab.is_allowed(),
            can_view_access: view_access.is_allowed(),
            can_view_roles: view_roles.is_allowed(),
            can_view_api_credentials: view_api_credentials.is_allowed(),
            can_manage_access: manage_access.is_allowed(),
            can_manage_roles: manage_roles.is_allowed(),
            can_manage_api_credentials: manage_api_credentials.is_allowed(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizedTeam {
    pub team_id: Uuid,
    pub user_id: Uuid,
    pub effective_role: EffectiveTeamRole,
    pub decision: AuthorizationDecision,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizedLab {
    pub lab_id: Uuid,
    pub team_id: Uuid,
    pub user_id: Uuid,
    pub effective_role: EffectiveLabRole,
    pub decision: AuthorizationDecision,
}

impl PgCoreControlStore {
    pub async fn authorize_team_action(
        &self,
        team_id: Uuid,
        user_id: Uuid,
        action: TeamAction,
    ) -> Result<AuthorizedTeam, StoreError> {
        authorize_team_action(self.pool(), self.authorization(), team_id, user_id, action).await
    }

    pub async fn authorize_team_action_tx(
        &self,
        connection: &mut PgConnection,
        team_id: Uuid,
        user_id: Uuid,
        action: TeamAction,
    ) -> Result<AuthorizedTeam, StoreError> {
        authorize_team_action_tx(connection, self.authorization(), team_id, user_id, action).await
    }

    pub async fn authorize_lab_action(
        &self,
        lab_id: Uuid,
        user_id: Uuid,
        action: LabAction,
    ) -> Result<AuthorizedLab, StoreError> {
        authorize_lab_action(self.pool(), self.authorization(), lab_id, user_id, action).await
    }

    pub async fn authorize_lab_action_tx(
        &self,
        connection: &mut PgConnection,
        lab_id: Uuid,
        user_id: Uuid,
        action: LabAction,
    ) -> Result<AuthorizedLab, StoreError> {
        authorize_lab_action_tx(connection, self.authorization(), lab_id, user_id, action).await
    }

    /// Authorize a Lab mutation while acquiring the final Lab-row write lock
    /// in the admission query. Membership remains protected through commit.
    pub async fn authorize_lab_action_for_update_tx(
        &self,
        connection: &mut PgConnection,
        lab_id: Uuid,
        user_id: Uuid,
        action: LabAction,
    ) -> Result<AuthorizedLab, StoreError> {
        authorize_lab_action_for_update_tx(
            connection,
            self.authorization(),
            lab_id,
            user_id,
            action,
        )
        .await
    }
}

fn team_denied(action: TeamAction) -> StoreError {
    StoreError::Forbidden(format!("Permission {} is required", action.id()))
}

fn lab_denied(action: LabAction) -> StoreError {
    StoreError::Forbidden(format!("Permission {} is required", action.id()))
}

/// Decode the closed durable team-role set. Unknown stored values are corrupt
/// state.
pub fn parse_team_role(value: &str) -> Result<TeamRole, StoreError> {
    value
        .parse::<TeamRole>()
        .map_err(|_| StoreError::Internal("invalid durable team role".to_string()))
}

pub(crate) fn parse_custom_team_actions(
    actions: &[String],
) -> Result<BTreeSet<TeamAction>, StoreError> {
    let mut parsed = BTreeSet::new();
    for raw in actions {
        let action = raw
            .parse::<TeamAction>()
            .map_err(|_| StoreError::Internal(format!("invalid stored team action '{raw}'")))?;
        parsed.insert(action);
    }
    Ok(parsed)
}

pub async fn resolve_team_role_ref_tx(
    connection: &mut PgConnection,
    team_id: Uuid,
    role_ref: TeamRoleRef,
) -> Result<EffectiveTeamRole, StoreError> {
    match role_ref {
        TeamRoleRef::BuiltIn { role } => Ok(EffectiveTeamRole::BuiltIn(role)),
        TeamRoleRef::Custom { role_id } => {
            let row = sqlx::query!(
                "SELECT id, name, actions FROM team_roles WHERE id = $1 AND team_id = $2",
                role_id,
                team_id,
            )
            .fetch_optional(&mut *connection)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "TeamRole",
                id: role_id,
            })?;
            Ok(EffectiveTeamRole::Custom {
                id: row.id,
                name: row.name,
                actions: parse_custom_team_actions(&row.actions)?,
            })
        }
    }
}

pub async fn load_effective_team_role_tx(
    connection: &mut PgConnection,
    team_id: Uuid,
    user_id: Uuid,
    lock_share: bool,
) -> Result<Option<EffectiveTeamRole>, StoreError> {
    let row = if lock_share {
        sqlx::query!(
            r#"
            SELECT tm.role, tm.custom_role_id
            FROM team_members tm
            WHERE tm.team_id = $1 AND tm.user_id = $2 FOR SHARE
            "#,
            team_id,
            user_id,
        )
        .fetch_optional(&mut *connection)
        .await?
        .map(|row| (row.role, row.custom_role_id))
    } else {
        sqlx::query!(
            r#"
            SELECT tm.role, tm.custom_role_id
            FROM team_members tm
            WHERE tm.team_id = $1 AND tm.user_id = $2
            "#,
            team_id,
            user_id,
        )
        .fetch_optional(&mut *connection)
        .await?
        .map(|row| (row.role, row.custom_role_id))
    };
    let Some((role_str, custom_role_id)) = row else {
        return Ok(None);
    };
    let role_ref = TeamRoleRef::from_stored(&role_str, custom_role_id)
        .map_err(|_| StoreError::Internal("invalid durable team role".to_string()))?;
    resolve_team_role_ref_tx(connection, team_id, role_ref)
        .await
        .map(Some)
}

pub async fn load_effective_team_role(
    pool: &PgPool,
    team_id: Uuid,
    user_id: Uuid,
) -> Result<Option<EffectiveTeamRole>, StoreError> {
    let mut connection = pool.acquire().await?;
    load_effective_team_role_tx(&mut connection, team_id, user_id, false).await
}

pub async fn authorize_team_action(
    pool: &PgPool,
    authorization: &AuthorizationService,
    team_id: Uuid,
    user_id: Uuid,
    action: TeamAction,
) -> Result<AuthorizedTeam, StoreError> {
    let mut connection = pool.acquire().await?;
    let effective_role = load_effective_team_role_tx(&mut connection, team_id, user_id, false)
        .await?
        .ok_or_else(|| StoreError::Forbidden("Not a member of this team".to_string()))?;
    authorize_loaded_effective_team_role(
        &mut connection,
        authorization,
        team_id,
        user_id,
        effective_role,
        action,
    )
    .await
}

pub async fn authorize_team_action_tx(
    connection: &mut PgConnection,
    authorization: &AuthorizationService,
    team_id: Uuid,
    user_id: Uuid,
    action: TeamAction,
) -> Result<AuthorizedTeam, StoreError> {
    let effective_role = load_effective_team_role_tx(connection, team_id, user_id, true)
        .await?
        .ok_or_else(|| StoreError::Forbidden("Not a member of this team".to_string()))?;
    authorize_loaded_effective_team_role(
        connection,
        authorization,
        team_id,
        user_id,
        effective_role,
        action,
    )
    .await
}

pub async fn authorize_loaded_effective_team_role(
    connection: &mut PgConnection,
    authorization: &AuthorizationService,
    team_id: Uuid,
    user_id: Uuid,
    effective_role: EffectiveTeamRole,
    action: TeamAction,
) -> Result<AuthorizedTeam, StoreError> {
    let decision = authorization.effective_team_decision(
        PrincipalRef::HumanUser(user_id),
        team_id,
        &effective_role,
        action,
    )?;
    if !decision.is_allowed() {
        return Err(team_denied(action));
    }
    authorization
        .check_team_action(connection, team_id, action)
        .await?;
    Ok(AuthorizedTeam {
        team_id,
        user_id,
        effective_role,
        decision,
    })
}

pub(crate) fn parse_custom_lab_actions(
    actions: &[String],
) -> Result<BTreeSet<LabAction>, StoreError> {
    let mut parsed = BTreeSet::new();
    for raw in actions {
        let action = raw
            .parse::<LabAction>()
            .map_err(|_| StoreError::Internal(format!("invalid stored lab action '{raw}'")))?;
        parsed.insert(action);
    }
    Ok(parsed)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LabLockMode {
    None,
    Share,
    ForNoKeyUpdate,
    AfterResourceLock,
}

pub async fn resolve_lab_role_ref_tx(
    connection: &mut PgConnection,
    lab_id: Uuid,
    role_ref: LabRoleRef,
) -> Result<EffectiveLabRole, StoreError> {
    match role_ref {
        LabRoleRef::BuiltIn { role } => Ok(EffectiveLabRole::BuiltIn(role)),
        LabRoleRef::Custom { role_id } => {
            let row = sqlx::query!(
                "SELECT id, name, actions FROM lab_roles WHERE id = $1 AND lab_id = $2 FOR SHARE",
                role_id,
                lab_id,
            )
            .fetch_optional(&mut *connection)
            .await?
            .ok_or_else(|| StoreError::NotFound {
                entity: "LabRole",
                id: role_id,
            })?;
            Ok(EffectiveLabRole::Custom {
                id: row.id,
                name: row.name,
                actions: parse_custom_lab_actions(&row.actions)?,
            })
        }
    }
}

/// Enforce a Run's persisted authority ceiling (`AgentAuthority`) for an action.
///
/// `AgentAuthority::Owner` imposes no additional restriction beyond the owning
/// user's live lab role. `AgentAuthority::LabRole` requires the pinned role to
/// grant `action`.
pub async fn authorize_run_authority_action_tx(
    connection: &mut PgConnection,
    lab_id: Uuid,
    run_authority: athena_core_control::AgentAuthority,
    action: LabAction,
) -> Result<(), StoreError> {
    if let athena_core_control::AgentAuthority::LabRole { role } = run_authority {
        let effective = resolve_lab_role_ref_tx(connection, lab_id, role).await?;
        if !effective.grants(action) {
            return Err(StoreError::Forbidden(format!(
                "Run authority role '{}' does not grant {}",
                effective.name(),
                action.id(),
            )));
        }
    }
    Ok(())
}

pub(crate) async fn resolve_effective_lab_role_tx(
    connection: &mut PgConnection,
    lab_id: Uuid,
    user_id: Uuid,
    lock_mode: LabLockMode,
) -> Result<(Uuid, EffectiveLabRole), StoreError> {
    let (team_id, default_team_role, default_team_custom_role_id) = match lock_mode {
        LabLockMode::None | LabLockMode::AfterResourceLock => {
            let row = sqlx::query!(
                r#"
                SELECT l.team_id, l.default_team_role, l.default_team_custom_role_id
                FROM labs l WHERE l.id = $1
                "#,
                lab_id,
            )
            .fetch_optional(&mut *connection)
            .await?
            .ok_or_else(|| {
                StoreError::Forbidden("You do not have access to this lab".to_string())
            })?;
            (
                row.team_id,
                row.default_team_role,
                row.default_team_custom_role_id,
            )
        }
        LabLockMode::Share => {
            let row = sqlx::query!(
                r#"
                SELECT l.team_id, l.default_team_role, l.default_team_custom_role_id
                FROM labs l WHERE l.id = $1 FOR SHARE
                "#,
                lab_id,
            )
            .fetch_optional(&mut *connection)
            .await?
            .ok_or_else(|| {
                StoreError::Forbidden("You do not have access to this lab".to_string())
            })?;
            (
                row.team_id,
                row.default_team_role,
                row.default_team_custom_role_id,
            )
        }
        LabLockMode::ForNoKeyUpdate => {
            let row = sqlx::query!(
                r#"
                SELECT l.team_id, l.default_team_role, l.default_team_custom_role_id
                FROM labs l WHERE l.id = $1 FOR NO KEY UPDATE
                "#,
                lab_id,
            )
            .fetch_optional(&mut *connection)
            .await?
            .ok_or_else(|| {
                StoreError::Forbidden("You do not have access to this lab".to_string())
            })?;
            (
                row.team_id,
                row.default_team_role,
                row.default_team_custom_role_id,
            )
        }
    };

    let lock_share = !matches!(lock_mode, LabLockMode::None);
    let effective_team_role =
        load_effective_team_role_tx(connection, team_id, user_id, lock_share).await?;

    if matches!(
        effective_team_role,
        Some(EffectiveTeamRole::BuiltIn(TeamRole::Admin))
    ) {
        return Ok((team_id, EffectiveLabRole::BuiltIn(LabRole::Admin)));
    }

    let explicit = match lock_mode {
        LabLockMode::None => sqlx::query!(
            r#"
            SELECT m.role, m.custom_role_id
            FROM lab_members m
            WHERE m.lab_id = $1 AND m.user_id = $2
            "#,
            lab_id,
            user_id,
        )
        .fetch_optional(&mut *connection)
        .await?
        .map(|row| (row.role, row.custom_role_id)),
        LabLockMode::Share | LabLockMode::ForNoKeyUpdate | LabLockMode::AfterResourceLock => {
            sqlx::query!(
                r#"
                SELECT m.role, m.custom_role_id
                FROM lab_members m
                WHERE m.lab_id = $1 AND m.user_id = $2 FOR SHARE
                "#,
                lab_id,
                user_id,
            )
            .fetch_optional(&mut *connection)
            .await?
            .map(|row| (row.role, row.custom_role_id))
        }
    };

    let role_ref = if let Some((role, custom_role_id)) = explicit {
        LabRoleRef::from_stored(&role, custom_role_id)
            .map_err(|_| StoreError::Internal("invalid durable lab role".to_string()))?
    } else if effective_team_role.is_some() {
        let Some(default_role) = default_team_role else {
            return Err(StoreError::Forbidden(
                "You do not have access to this lab".to_string(),
            ));
        };
        LabRoleRef::from_stored(&default_role, default_team_custom_role_id)
            .map_err(|_| StoreError::Internal("invalid durable lab default role".to_string()))?
    } else {
        return Err(StoreError::Forbidden(
            "You do not have access to this lab".to_string(),
        ));
    };

    let effective_role = resolve_lab_role_ref_tx(connection, lab_id, role_ref).await?;
    Ok((team_id, effective_role))
}

pub async fn resolve_effective_lab_role(
    pool: &PgPool,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<(Uuid, EffectiveLabRole), StoreError> {
    let mut connection = pool.acquire().await?;
    resolve_effective_lab_role_tx(&mut connection, lab_id, user_id, LabLockMode::None).await
}

pub async fn authorize_lab_action(
    pool: &PgPool,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    action: LabAction,
) -> Result<AuthorizedLab, StoreError> {
    let mut connection = pool.acquire().await?;
    let (team_id, effective_role) =
        resolve_effective_lab_role_tx(&mut connection, lab_id, user_id, LabLockMode::None).await?;
    authorize_loaded_effective_lab_role(
        &mut connection,
        authorization,
        lab_id,
        team_id,
        user_id,
        effective_role,
        action,
    )
    .await
}

pub async fn authorize_lab_action_tx(
    connection: &mut PgConnection,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    action: LabAction,
) -> Result<AuthorizedLab, StoreError> {
    let grant = authorize_lab_role_tx(connection, authorization, lab_id, user_id, action).await?;
    authorization
        .check_team_action(connection, grant.team_id, action)
        .await?;
    Ok(grant)
}

/// Canonical caller principal for authorization across human users,
/// Team API keys, and Lab API keys / Lab MCP credentials.
#[derive(Debug, Clone)]
pub enum ApiCallerPrincipal {
    HumanUser(Uuid),
    TeamCredential {
        credential_id: Uuid,
        team_id: Uuid,
        effective_role: EffectiveTeamRole,
    },
    LabCredential {
        credential_id: Uuid,
        lab_id: Uuid,
        effective_role: EffectiveLabRole,
    },
}

/// Authorize a `TeamAction` for any canonical API caller (human or Team API key).
pub async fn authorize_principal_team_action(
    pool: &PgPool,
    authorization: &AuthorizationService,
    caller: &ApiCallerPrincipal,
    team_id: Uuid,
    action: TeamAction,
) -> Result<(), StoreError> {
    let mut connection = pool.acquire().await?;
    authorize_principal_team_action_tx(&mut connection, authorization, caller, team_id, action)
        .await
}

/// Authorize a `TeamAction` for any canonical API caller (human or Team API key).
pub async fn authorize_principal_team_action_tx(
    connection: &mut PgConnection,
    authorization: &AuthorizationService,
    caller: &ApiCallerPrincipal,
    team_id: Uuid,
    action: TeamAction,
) -> Result<(), StoreError> {
    match caller {
        ApiCallerPrincipal::HumanUser(user_id) => {
            authorize_team_action_tx(connection, authorization, team_id, *user_id, action).await?;
            Ok(())
        }
        ApiCallerPrincipal::TeamCredential {
            credential_id,
            team_id: cred_team_id,
            effective_role,
        } => {
            if *cred_team_id != team_id {
                return Err(StoreError::Forbidden(
                    "Team API key does not belong to this team".to_string(),
                ));
            }
            let decision = authorization.effective_team_decision(
                PrincipalRef::TeamCredential(*credential_id),
                team_id,
                effective_role,
                action,
            )?;
            if !decision.is_allowed() {
                return Err(StoreError::Forbidden(format!(
                    "Team API key lacks permission {}",
                    action.id()
                )));
            }
            authorization
                .check_team_action(connection, team_id, action)
                .await?;
            Ok(())
        }
        ApiCallerPrincipal::LabCredential { .. } => Err(StoreError::Forbidden(
            "Lab credentials cannot perform team-scoped actions".to_string(),
        )),
    }
}

/// Authorize a `LabAction` for any canonical API caller (human or Lab credential).
pub async fn authorize_principal_lab_action_tx(
    connection: &mut PgConnection,
    authorization: &AuthorizationService,
    caller: &ApiCallerPrincipal,
    lab_id: Uuid,
    team_id: Uuid,
    action: LabAction,
) -> Result<(), StoreError> {
    match caller {
        ApiCallerPrincipal::HumanUser(user_id) => {
            authorize_lab_action_tx(connection, authorization, lab_id, *user_id, action).await?;
            Ok(())
        }
        ApiCallerPrincipal::LabCredential {
            credential_id,
            lab_id: cred_lab_id,
            effective_role,
        } => {
            if *cred_lab_id != lab_id {
                return Err(StoreError::Forbidden(
                    "Lab credential is not scoped to this lab".to_string(),
                ));
            }
            let decision = authorization.effective_lab_decision(
                PrincipalRef::LabCredential(*credential_id),
                lab_id,
                effective_role,
                action,
            )?;
            if !decision.is_allowed() {
                return Err(StoreError::Forbidden(format!(
                    "Lab credential lacks permission {}",
                    action.id()
                )));
            }
            authorization
                .check_team_action(connection, team_id, action)
                .await?;
            Ok(())
        }
        ApiCallerPrincipal::TeamCredential { .. } => Err(StoreError::Forbidden(
            "Team API keys require a lab-scoped credential for this action".to_string(),
        )),
    }
}

/// Authorize lab deletion for any canonical API caller:
/// - Human user: allowed by `LabAction::Delete` on the lab OR `TeamAction::DeleteLab` on its team.
/// - Team API key: allowed by `TeamAction::DeleteLab` on the lab's team.
/// - Lab credential: allowed by `LabAction::Delete` on that exact lab.
pub async fn authorize_principal_lab_delete_tx(
    connection: &mut PgConnection,
    authorization: &AuthorizationService,
    caller: &ApiCallerPrincipal,
    lab_id: Uuid,
    team_id: Uuid,
) -> Result<(), StoreError> {
    match caller {
        ApiCallerPrincipal::HumanUser(_) => {
            match authorize_principal_lab_action_tx(
                connection,
                authorization,
                caller,
                lab_id,
                team_id,
                LabAction::Delete,
            )
            .await
            {
                Ok(()) => Ok(()),
                Err(StoreError::Forbidden(_)) => {
                    authorize_principal_team_action_tx(
                        connection,
                        authorization,
                        caller,
                        team_id,
                        TeamAction::DeleteLab,
                    )
                    .await
                }
                Err(error) => Err(error),
            }
        }
        ApiCallerPrincipal::TeamCredential { .. } => {
            authorize_principal_team_action_tx(
                connection,
                authorization,
                caller,
                team_id,
                TeamAction::DeleteLab,
            )
            .await
        }
        ApiCallerPrincipal::LabCredential { .. } => {
            authorize_principal_lab_action_tx(
                connection,
                authorization,
                caller,
                lab_id,
                team_id,
                LabAction::Delete,
            )
            .await
        }
    }
}

/// Credential validation survives service restrictions so admitted work can
/// report completion and clean up. New operations use `authorize_lab_action_tx`.
pub(crate) async fn authorize_lab_role_tx(
    connection: &mut PgConnection,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    action: LabAction,
) -> Result<AuthorizedLab, StoreError> {
    let (team_id, effective_role) =
        resolve_effective_lab_role_tx(connection, lab_id, user_id, LabLockMode::Share).await?;
    effective_lab_role_grant(
        authorization,
        lab_id,
        team_id,
        user_id,
        effective_role,
        action,
    )
}

pub async fn authorize_lab_action_for_update_tx(
    connection: &mut PgConnection,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    action: LabAction,
) -> Result<AuthorizedLab, StoreError> {
    let (team_id, effective_role) =
        resolve_effective_lab_role_tx(connection, lab_id, user_id, LabLockMode::ForNoKeyUpdate)
            .await?;
    authorize_loaded_effective_lab_role(
        connection,
        authorization,
        lab_id,
        team_id,
        user_id,
        effective_role,
        action,
    )
    .await
}

/// Authorize after a caller has already locked a lab-owned resource.
///
/// Session and transcript authorities use the repository-wide resource-first
/// lock order. This variant therefore locks only membership rows while
/// reading the lab's containing team, avoiding a resource -> lab-row inversion
/// with lab deletion. Callers must retain the transaction through their final
/// protected read or write.
pub async fn authorize_lab_action_after_resource_lock_tx(
    connection: &mut PgConnection,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    action: LabAction,
) -> Result<AuthorizedLab, StoreError> {
    let (team_id, effective_role) =
        resolve_effective_lab_role_tx(connection, lab_id, user_id, LabLockMode::AfterResourceLock)
            .await?;
    authorize_loaded_effective_lab_role(
        connection,
        authorization,
        lab_id,
        team_id,
        user_id,
        effective_role,
        action,
    )
    .await
}

pub async fn authorize_loaded_effective_lab_role(
    connection: &mut PgConnection,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    team_id: Uuid,
    user_id: Uuid,
    effective_role: EffectiveLabRole,
    action: LabAction,
) -> Result<AuthorizedLab, StoreError> {
    let grant = effective_lab_role_grant(
        authorization,
        lab_id,
        team_id,
        user_id,
        effective_role,
        action,
    )?;
    authorization
        .check_team_action(connection, team_id, action)
        .await?;
    Ok(grant)
}

fn effective_lab_role_grant(
    authorization: &AuthorizationService,
    lab_id: Uuid,
    team_id: Uuid,
    user_id: Uuid,
    effective_role: EffectiveLabRole,
    action: LabAction,
) -> Result<AuthorizedLab, StoreError> {
    let decision = authorization.effective_lab_decision(
        PrincipalRef::HumanUser(user_id),
        lab_id,
        &effective_role,
        action,
    )?;
    if !decision.is_allowed() {
        return Err(lab_denied(action));
    }
    Ok(AuthorizedLab {
        lab_id,
        team_id,
        user_id,
        effective_role,
        decision,
    })
}

pub async fn authorize_lab_principal_action(
    connection: &mut PgConnection,
    authorization: &AuthorizationService,
    principal: PrincipalRef,
    lab_id: Uuid,
    team_id: Uuid,
    effective_role: &EffectiveLabRole,
    action: LabAction,
) -> Result<AuthorizationDecision, StoreError> {
    let decision =
        authorization.effective_lab_decision(principal, lab_id, effective_role, action)?;
    if !decision.is_allowed() {
        return Err(lab_denied(action));
    }
    authorization
        .check_team_action(connection, team_id, action)
        .await?;
    Ok(decision)
}

#[cfg(test)]
mod tests;
