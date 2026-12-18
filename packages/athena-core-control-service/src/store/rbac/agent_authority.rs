//! Owned Agent authority (`/role`) persistence and effective role resolution.

use athena_core_control::{
    can_assign_agent_role, AgentAuthority, ApiCredentialKind, EffectiveLabRole, LabAction, LabRole,
    LabRoleRef, TeamRole,
};
use serde_json::json;
use sqlx::{PgConnection, Postgres, Transaction};
use uuid::Uuid;

use super::{record_access_audit_tx, AgentAuthorityProjection, AuthenticatedApiCredential};
use crate::store::{
    authorization::{resolve_effective_lab_role_tx, resolve_lab_role_ref_tx, LabLockMode},
    PgCoreControlStore, StoreError,
};

/// Effective role ceiling for a caller creating or updating an Agent's authority.
#[derive(Debug, Clone)]
pub enum CallerAuthorityCeiling {
    /// Direct human user; effective role is live-resolved for the user in the lab.
    Human,
    /// Scoped API credential; effective role is resolved from the credential in the lab.
    ApiCredential(AuthenticatedApiCredential),
    /// Executing block action; effective role is bounded by its Run's persisted authority.
    RunAction {
        run_authority: AgentAuthority,
        principal_credential_id: Option<Uuid>,
    },
}

/// Resolve the effective Lab Role granted to an API credential within `lab_id`.
pub async fn resolve_credential_effective_lab_role_tx(
    conn: &mut PgConnection,
    lab_id: Uuid,
    cred: &AuthenticatedApiCredential,
) -> Result<EffectiveLabRole, StoreError> {
    match cred.kind {
        ApiCredentialKind::LabApiKey | ApiCredentialKind::LabMcp => {
            if cred.lab_id != Some(lab_id) {
                return Err(StoreError::Forbidden(
                    "Lab credential cannot access a different lab".to_string(),
                ));
            }
            cred.effective_lab_role.clone().ok_or_else(|| {
                StoreError::Forbidden("Lab credential has no resolved lab role".to_string())
            })
        }
        ApiCredentialKind::TeamApiKey => {
            let effective_team_role = cred.effective_team_role.as_ref().ok_or_else(|| {
                StoreError::Forbidden("Team API key has no bound team role".to_string())
            })?;
            let row = sqlx::query!(
                "SELECT team_id, default_team_role, default_team_custom_role_id \
                 FROM labs WHERE id = $1 FOR SHARE",
                lab_id,
            )
            .fetch_optional(&mut *conn)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Lab",
                id: lab_id,
            })?;
            if row.team_id != cred.team_id {
                return Err(StoreError::Forbidden(
                    "Team API key cannot access a lab in another team".to_string(),
                ));
            }
            if matches!(
                effective_team_role,
                athena_core_control::EffectiveTeamRole::BuiltIn(TeamRole::Admin)
            ) {
                return Ok(EffectiveLabRole::BuiltIn(LabRole::Admin));
            }
            let Some(default_role) = row.default_team_role.as_deref() else {
                return Err(StoreError::Forbidden(
                    "Team API key has no default role in this lab".to_string(),
                ));
            };
            let role_ref = LabRoleRef::from_stored(default_role, row.default_team_custom_role_id)
                .map_err(|_| {
                StoreError::Internal("invalid lab default team role".to_string())
            })?;
            resolve_lab_role_ref_tx(conn, lab_id, role_ref).await
        }
    }
}

pub async fn authorize_credential_lab_action_tx(
    conn: &mut PgConnection,
    authorization: &crate::store::authorization::AuthorizationService,
    credential_id: Uuid,
    lab_id: Uuid,
    action: LabAction,
) -> Result<(AuthenticatedApiCredential, EffectiveLabRole), StoreError> {
    let credential = super::credentials::lock_active_credential(conn, credential_id).await?;
    let effective = resolve_credential_effective_lab_role_tx(conn, lab_id, &credential).await?;
    let principal = match credential.kind {
        ApiCredentialKind::LabApiKey | ApiCredentialKind::LabMcp => {
            athena_core_control::PrincipalRef::LabCredential(credential.id)
        }
        ApiCredentialKind::TeamApiKey => {
            athena_core_control::PrincipalRef::TeamCredential(credential.id)
        }
    };
    crate::store::authorization::authorize_lab_principal_action(
        conn,
        authorization,
        principal,
        lab_id,
        credential.team_id,
        &effective,
        action,
    )
    .await?;
    Ok((credential, effective))
}

/// Resolve, default, and authorize an Agent's target authority under `ceiling`.
///
/// Returns `(resolved_authority, effective_lab_role, owner_credential_id)`.
pub async fn resolve_and_authorize_agent_authority_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    principal_user_id: Uuid,
    ceiling: &CallerAuthorityCeiling,
    requested: Option<AgentAuthority>,
) -> Result<(AgentAuthority, EffectiveLabRole, Option<Uuid>), StoreError> {
    let (caller_effective_role, default_authority, owner_credential_id, narrowed_ceiling) =
        match ceiling {
            CallerAuthorityCeiling::Human => {
                let (_team_id, role) = resolve_effective_lab_role_tx(
                    &mut *tx,
                    lab_id,
                    principal_user_id,
                    LabLockMode::Share,
                )
                .await?;
                (role, AgentAuthority::Owner, None, false)
            }
            CallerAuthorityCeiling::ApiCredential(cred) => {
                let role = resolve_credential_effective_lab_role_tx(&mut *tx, lab_id, cred).await?;
                let default_auth = AgentAuthority::LabRole {
                    role: role.role_ref(),
                };
                (role, default_auth, Some(cred.id), true)
            }
            CallerAuthorityCeiling::RunAction {
                run_authority,
                principal_credential_id,
            } => match *run_authority {
                AgentAuthority::Owner => {
                    let (_team_id, role) = resolve_effective_lab_role_tx(
                        &mut *tx,
                        lab_id,
                        principal_user_id,
                        LabLockMode::Share,
                    )
                    .await?;
                    (role, AgentAuthority::Owner, *principal_credential_id, false)
                }
                AgentAuthority::LabRole { role } => {
                    let effective = resolve_lab_role_ref_tx(&mut *tx, lab_id, role).await?;
                    (effective, *run_authority, *principal_credential_id, true)
                }
            },
        };

    let target_authority = requested.unwrap_or(default_authority);
    let effective_role = match target_authority {
        AgentAuthority::Owner => {
            if narrowed_ceiling {
                let (_team_id, owner_role) = resolve_effective_lab_role_tx(
                    &mut *tx,
                    lab_id,
                    principal_user_id,
                    LabLockMode::Share,
                )
                .await?;
                if !can_assign_agent_role(&caller_effective_role, &owner_role) {
                    return Err(StoreError::Forbidden(
                        "Cannot assign owner authority that exceeds your effective lab role"
                            .to_string(),
                    ));
                }
                owner_role
            } else {
                caller_effective_role
            }
        }
        AgentAuthority::LabRole { role } => {
            let target = resolve_lab_role_ref_tx(&mut *tx, lab_id, role).await?;
            if !can_assign_agent_role(&caller_effective_role, &target) {
                return Err(StoreError::Forbidden(
                    "You can only assign a role whose permissions are a subset of your own lab role"
                        .to_string(),
                ));
            }
            target
        }
    };

    Ok((target_authority, effective_role, owner_credential_id))
}

/// Persist an authorized Agent authority update and record its access audit log.
pub async fn apply_agent_authority_update_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    session_id: Uuid,
    agent_id: Uuid,
    actor_user_id: Uuid,
    authority: AgentAuthority,
) -> Result<(), StoreError> {
    let (kind, role_str, custom_role_id) = authority.to_stored();
    sqlx::query!(
        "UPDATE session_transcripts \
         SET authority_kind = $2, authority_role = $3, authority_custom_role_id = $4, \
             context_generation = context_generation + 1 \
         WHERE id = $1",
        agent_id,
        kind,
        role_str,
        custom_role_id,
    )
    .execute(&mut **tx)
    .await?;

    record_access_audit_tx(
        &mut *tx,
        actor_user_id,
        "agent.authority_updated",
        "session_transcript",
        agent_id,
        Some(lab_id),
        json!({
            "session_id": session_id,
            "authority": authority,
        }),
    )
    .await
}

/// Record an access audit entry when a new Agent is created with an explicit or
/// narrowed authority.
pub async fn record_agent_authority_created_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    session_id: Uuid,
    agent_id: Uuid,
    actor_user_id: Uuid,
    authority: AgentAuthority,
) -> Result<(), StoreError> {
    record_access_audit_tx(
        &mut *tx,
        actor_user_id,
        "agent.authority_updated",
        "session_transcript",
        agent_id,
        Some(lab_id),
        json!({
            "session_id": session_id,
            "authority": authority,
        }),
    )
    .await
}

impl PgCoreControlStore {
    pub async fn read_owned_agent_authority(
        &self,
        lab_id: Uuid,
        session_id: Uuid,
        agent_id: Uuid,
        user_id: Uuid,
    ) -> Result<AgentAuthority, StoreError> {
        let mut tx = self.pool().begin().await?;
        resolve_effective_lab_role_tx(&mut tx, lab_id, user_id, LabLockMode::Share).await?;
        let row = sqlx::query!(
            "SELECT st.authority_kind, st.authority_role, st.authority_custom_role_id \
             FROM session_transcripts st JOIN athena_sessions s ON s.id = st.session_id \
             WHERE st.id = $1 AND st.session_id = $2 AND s.lab_id = $3 AND st.user_id = $4",
            agent_id,
            session_id,
            lab_id,
            user_id,
        )
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Agent",
            id: agent_id,
        })?;
        let authority = AgentAuthority::from_stored(
            &row.authority_kind,
            row.authority_role.as_deref(),
            row.authority_custom_role_id,
        )
        .map_err(|_| StoreError::Internal("invalid stored agent authority".to_string()))?;
        tx.commit().await?;
        Ok(authority)
    }

    pub async fn update_agent_authority(
        &self,
        lab_id: Uuid,
        session_id: Uuid,
        agent_id: Uuid,
        actor_user_id: Uuid,
        authority: AgentAuthority,
    ) -> Result<AgentAuthorityProjection, StoreError> {
        let mut tx = self.pool().begin().await?;
        let (_team_id, caller_role) =
            resolve_effective_lab_role_tx(&mut tx, lab_id, actor_user_id, LabLockMode::Share)
                .await?;

        let transcript = sqlx::query!(
            "SELECT st.user_id \
             FROM session_transcripts st \
             JOIN athena_sessions s ON s.id = st.session_id \
             WHERE st.id = $1 AND st.session_id = $2 AND s.lab_id = $3 \
             FOR UPDATE OF st",
            agent_id,
            session_id,
            lab_id,
        )
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Agent",
            id: agent_id,
        })?;

        if transcript.user_id != actor_user_id && !caller_role.grants(LabAction::ManageRoles) {
            return Err(StoreError::Forbidden(
                "Only the agent owner or a lab admin can change this agent's role".to_string(),
            ));
        }

        let (resolved_authority, effective_role, _) = resolve_and_authorize_agent_authority_tx(
            &mut tx,
            lab_id,
            actor_user_id,
            &CallerAuthorityCeiling::Human,
            Some(authority),
        )
        .await?;

        apply_agent_authority_update_tx(
            &mut tx,
            lab_id,
            session_id,
            agent_id,
            actor_user_id,
            resolved_authority,
        )
        .await?;

        tx.commit().await?;
        Ok(AgentAuthorityProjection {
            agent_id,
            authority: resolved_authority,
            effective_role_name: effective_role.name().to_owned(),
        })
    }

    /// Return the exact live grant that authorized the action, so a launch
    /// cannot capture a different ceiling from a second read.
    pub async fn authorize_agent_action(
        &self,
        lab_id: Uuid,
        agent_id: Uuid,
        action: LabAction,
    ) -> Result<AgentGrant, StoreError> {
        let mut tx = self.pool().begin().await?;
        let grant = resolve_agent_grant_tx(&mut tx, lab_id, agent_id).await?;
        grant
            .authorize_tx(&mut tx, self.authorization(), action)
            .await?;
        tx.commit().await?;
        Ok(grant)
    }

    pub async fn resolve_agent_grant(
        &self,
        lab_id: Uuid,
        agent_id: Uuid,
    ) -> Result<AgentGrant, StoreError> {
        let mut tx = self.pool().begin().await?;
        let grant = resolve_agent_grant_tx(&mut tx, lab_id, agent_id).await?;
        tx.commit().await?;
        Ok(grant)
    }
}

/// Every role is an independent ceiling. An intersection need not be a named role.
pub struct AgentGrant {
    pub session_id: Uuid,
    pub user_id: Uuid,
    pub credential_id: Option<Uuid>,
    team_id: Uuid,
    agent_id: Uuid,
    lab_id: Uuid,
    roles: Vec<EffectiveLabRole>,
}

impl AgentGrant {
    pub fn named_role(&self) -> Option<&EffectiveLabRole> {
        self.roles
            .iter()
            .find(|role| self.roles.iter().all(|limit| role.is_subset_of(limit)))
    }

    pub fn roles(&self) -> &[EffectiveLabRole] {
        &self.roles
    }

    pub async fn authorize_tx(
        &self,
        connection: &mut PgConnection,
        authorization: &crate::store::authorization::AuthorizationService,
        action: LabAction,
    ) -> Result<(), StoreError> {
        if action == LabAction::ManageCompute {
            return Err(StoreError::Forbidden(
                "Agents cannot manage compute pools".into(),
            ));
        }
        for role in &self.roles {
            crate::store::authorization::authorize_lab_principal_action(
                connection,
                authorization,
                athena_core_control::PrincipalRef::Agent(self.agent_id),
                self.lab_id,
                self.team_id,
                role,
                action,
            )
            .await?;
        }
        Ok(())
    }
}

pub(crate) async fn resolve_agent_grant_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    agent_id: Uuid,
) -> Result<AgentGrant, StoreError> {
    let path = crate::store::agent_tree::lineage_tx(tx, agent_id).await?;
    path.require_active()?;
    let agent = path.agent();
    if agent.lab_id != lab_id {
        return Err(StoreError::NotFound {
            entity: "Agent",
            id: agent_id,
        });
    }
    let (team_id, owner) =
        resolve_effective_lab_role_tx(tx, lab_id, agent.user_id, LabLockMode::Share).await?;
    let mut roles = vec![owner];
    let credential_id = path.root().owner_credential_id;
    if let Some(id) = credential_id {
        let credential = super::credentials::lock_active_credential(tx, id).await?;
        roles.push(resolve_credential_effective_lab_role_tx(tx, lab_id, &credential).await?);
    }
    for ancestor in path.members() {
        if let AgentAuthority::LabRole { role } = ancestor.authority()? {
            let resolved = resolve_lab_role_ref_tx(tx, lab_id, role).await?;
            if !roles.contains(&resolved) {
                roles.push(resolved);
            }
        }
    }
    Ok(AgentGrant {
        session_id: agent.session_id,
        user_id: agent.user_id,
        credential_id,
        team_id,
        lab_id,
        agent_id,
        roles,
    })
}
