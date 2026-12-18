//! Custom Team Roles, Custom Lab Roles, assignable role queries, and team member role assignment.

use athena_core_control::{
    can_assign_agent_role, can_grant_lab_role_actions, EffectiveLabRole, LabAction, LabRole,
    LabRoleRef, TeamAction, TeamRole, TeamRoleRef,
};
use serde_json::json;
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::{
    map_unique_conflict, record_access_audit_tx, validate_action_ids, validate_role_name,
    validate_team_action_ids, validate_team_role_name, CustomLabRoleRecord, CustomTeamRoleRecord,
};
use crate::store::{
    authorization::{
        parse_custom_lab_actions, resolve_effective_lab_role_tx, resolve_team_role_ref_tx,
        LabLockMode,
    },
    PgCoreControlStore, StoreError,
};

/// Authenticated caller for custom Lab Role queries and mutations.
#[derive(Debug, Clone)]
pub enum LabRoleCaller {
    Human { user_id: Uuid },
    LabCredential { credential_id: Uuid },
}

impl PgCoreControlStore {
    async fn authorize_lab_role_caller_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        lab_id: Uuid,
        caller: &LabRoleCaller,
        required_action: LabAction,
    ) -> Result<(Uuid, EffectiveLabRole, Option<Uuid>), StoreError> {
        match caller {
            LabRoleCaller::Human { user_id } => {
                self.authorize_lab_action_tx(tx, lab_id, *user_id, required_action)
                    .await?;
                let (_team_id, effective_role) =
                    resolve_effective_lab_role_tx(&mut *tx, lab_id, *user_id, LabLockMode::None)
                        .await?;
                Ok((*user_id, effective_role, None))
            }
            LabRoleCaller::LabCredential { credential_id } => {
                let (credential, effective_role) = super::authorize_credential_lab_action_tx(
                    tx,
                    self.authorization(),
                    *credential_id,
                    lab_id,
                    required_action,
                )
                .await?;
                if credential.lab_id != Some(lab_id) {
                    return Err(StoreError::Forbidden(
                        "Lab role operations require a credential scoped to the lab".to_string(),
                    ));
                }
                let self_custom_role_id = match &effective_role {
                    EffectiveLabRole::Custom { id, .. } => Some(*id),
                    EffectiveLabRole::BuiltIn(_) => None,
                };
                Ok((
                    credential.created_by_user_id,
                    effective_role,
                    self_custom_role_id,
                ))
            }
        }
    }

    pub async fn list_lab_roles(
        &self,
        lab_id: Uuid,
        actor_user_id: Uuid,
    ) -> Result<Vec<CustomLabRoleRecord>, StoreError> {
        self.list_lab_roles_for_caller(
            lab_id,
            &LabRoleCaller::Human {
                user_id: actor_user_id,
            },
        )
        .await
    }

    pub async fn list_lab_roles_for_caller(
        &self,
        lab_id: Uuid,
        caller: &LabRoleCaller,
    ) -> Result<Vec<CustomLabRoleRecord>, StoreError> {
        let mut tx = self.pool().begin().await?;
        self.authorize_lab_role_caller_tx(&mut tx, lab_id, caller, LabAction::ViewRoles)
            .await?;
        let rows = sqlx::query!(
            r#"
            SELECT
                r.id,
                r.lab_id,
                r.name,
                r.description,
                r.actions,
                r.created_at,
                r.updated_at,
                (
                    (SELECT count(*) FROM lab_members lm WHERE lm.custom_role_id = r.id)
                    + (SELECT count(*) FROM labs l WHERE l.default_team_custom_role_id = r.id)
                    + (SELECT count(*) FROM api_credentials ac WHERE ac.custom_role_id = r.id AND ac.revoked_at IS NULL)
                    + (SELECT count(*) FROM session_transcripts st WHERE st.authority_custom_role_id = r.id)
                    + (SELECT count(*) FROM runs rn WHERE rn.authority_custom_role_id = r.id)
                ) AS "usage_count!"
            FROM lab_roles r
            WHERE r.lab_id = $1
            ORDER BY r.name ASC
            "#,
            lab_id,
        )
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;

        Ok(rows
            .into_iter()
            .map(|row| CustomLabRoleRecord {
                id: row.id,
                lab_id: row.lab_id,
                name: row.name,
                description: row.description,
                actions: row.actions,
                usage_count: row.usage_count,
                created_at: row.created_at,
                updated_at: row.updated_at,
            })
            .collect())
    }

    pub async fn get_lab_role_for_caller(
        &self,
        lab_id: Uuid,
        role_id: Uuid,
        caller: &LabRoleCaller,
    ) -> Result<CustomLabRoleRecord, StoreError> {
        self.list_lab_roles_for_caller(lab_id, caller)
            .await?
            .into_iter()
            .find(|role| role.id == role_id)
            .ok_or(StoreError::NotFound {
                entity: "LabRole",
                id: role_id,
            })
    }

    /// List lab roles assignable by the caller (for the Agent `/role` picker).
    pub async fn list_assignable_lab_roles(
        &self,
        lab_id: Uuid,
        actor_user_id: Uuid,
    ) -> Result<
        (
            EffectiveLabRole,
            Vec<(LabRoleRef, String, Vec<String>, bool)>,
        ),
        StoreError,
    > {
        let mut connection = self.pool().acquire().await?;
        let (_team_id, caller_role) = resolve_effective_lab_role_tx(
            &mut connection,
            lab_id,
            actor_user_id,
            LabLockMode::None,
        )
        .await?;
        drop(connection);
        let roles = self
            .list_assignable_lab_roles_for_effective_role(lab_id, &caller_role)
            .await?;
        Ok((caller_role, roles))
    }

    /// List lab roles assignable under an already-resolved effective role ceiling
    /// (e.g., an in-session Agent's intersected authority or a scoped Lab credential).
    pub async fn list_assignable_lab_roles_for_effective_role(
        &self,
        lab_id: Uuid,
        caller_role: &EffectiveLabRole,
    ) -> Result<Vec<(LabRoleRef, String, Vec<String>, bool)>, StoreError> {
        self.list_lab_roles_for_ceiling(lab_id, std::slice::from_ref(caller_role))
            .await
    }

    pub async fn list_lab_roles_for_ceiling(
        &self,
        lab_id: Uuid,
        limits: &[EffectiveLabRole],
    ) -> Result<Vec<(LabRoleRef, String, Vec<String>, bool)>, StoreError> {
        let mut connection = self.pool().acquire().await?;
        let mut roles = Vec::new();
        for built_in in LabRole::ALL {
            let effective = EffectiveLabRole::BuiltIn(built_in);
            let assignable = !limits.is_empty()
                && limits
                    .iter()
                    .all(|limit| can_assign_agent_role(limit, &effective));
            let actions = effective
                .actions()
                .into_iter()
                .map(|action| action.id().to_owned())
                .collect();
            roles.push((
                LabRoleRef::built_in(built_in),
                built_in.as_str().to_owned(),
                actions,
                assignable,
            ));
        }
        let custom_rows = sqlx::query!(
            "SELECT id, name, actions FROM lab_roles WHERE lab_id = $1 ORDER BY name ASC",
            lab_id,
        )
        .fetch_all(&mut *connection)
        .await?;
        for row in custom_rows {
            let actions_set = parse_custom_lab_actions(&row.actions)?;
            let effective = EffectiveLabRole::Custom {
                id: row.id,
                name: row.name.clone(),
                actions: actions_set,
            };
            let assignable = !limits.is_empty()
                && limits
                    .iter()
                    .all(|limit| can_assign_agent_role(limit, &effective));
            roles.push((
                LabRoleRef::custom(row.id),
                row.name,
                row.actions,
                assignable,
            ));
        }
        Ok(roles)
    }

    pub async fn create_lab_role(
        &self,
        lab_id: Uuid,
        actor_user_id: Uuid,
        name: &str,
        description: Option<&str>,
        actions: &[String],
    ) -> Result<CustomLabRoleRecord, StoreError> {
        self.create_lab_role_for_caller(
            lab_id,
            &LabRoleCaller::Human {
                user_id: actor_user_id,
            },
            name,
            description,
            actions,
        )
        .await
    }

    pub async fn create_lab_role_for_caller(
        &self,
        lab_id: Uuid,
        caller: &LabRoleCaller,
        name: &str,
        description: Option<&str>,
        actions: &[String],
    ) -> Result<CustomLabRoleRecord, StoreError> {
        let name = validate_role_name(name)?;
        let normalized_actions = validate_action_ids(actions)?;
        let requested_action_set = parse_custom_lab_actions(&normalized_actions)?;
        let description = description
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);

        let mut tx = self.pool().begin().await?;
        let (actor_user_id, caller_role, _) = self
            .authorize_lab_role_caller_tx(&mut tx, lab_id, caller, LabAction::ManageRoles)
            .await?;
        if !can_grant_lab_role_actions(&caller_role, &requested_action_set) {
            return Err(StoreError::Forbidden(
                "You can only grant permissions that are a subset of your own lab role".to_string(),
            ));
        }

        let role_id = Uuid::new_v4();
        let row = sqlx::query!(
            "INSERT INTO lab_roles (id, lab_id, name, description, actions, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, now(), now()) \
             RETURNING created_at, updated_at",
            role_id,
            lab_id,
            &name,
            description.as_deref(),
            &normalized_actions,
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| map_unique_conflict(error, "A role with this name already exists"))?;

        record_access_audit_tx(
            &mut tx,
            actor_user_id,
            "lab_role.created",
            "lab_role",
            role_id,
            Some(lab_id),
            json!({
                "name": name,
                "actions": normalized_actions,
            }),
        )
        .await?;

        tx.commit().await?;
        Ok(CustomLabRoleRecord {
            id: role_id,
            lab_id,
            name,
            description,
            actions: normalized_actions,
            usage_count: 0,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
    }

    pub async fn update_lab_role(
        &self,
        lab_id: Uuid,
        role_id: Uuid,
        actor_user_id: Uuid,
        name: Option<&str>,
        description: Option<Option<&str>>,
        actions: Option<&[String]>,
    ) -> Result<CustomLabRoleRecord, StoreError> {
        self.update_lab_role_for_caller(
            lab_id,
            role_id,
            &LabRoleCaller::Human {
                user_id: actor_user_id,
            },
            name,
            description,
            actions,
        )
        .await
    }

    pub async fn update_lab_role_for_caller(
        &self,
        lab_id: Uuid,
        role_id: Uuid,
        caller: &LabRoleCaller,
        name: Option<&str>,
        description: Option<Option<&str>>,
        actions: Option<&[String]>,
    ) -> Result<CustomLabRoleRecord, StoreError> {
        let mut tx = self.pool().begin().await?;
        let (actor_user_id, caller_role, self_custom_role_id) = self
            .authorize_lab_role_caller_tx(&mut tx, lab_id, caller, LabAction::ManageRoles)
            .await?;
        if self_custom_role_id == Some(role_id) {
            return Err(StoreError::Forbidden(
                "A scoped credential cannot modify its own bound custom role".to_string(),
            ));
        }

        let existing = sqlx::query!(
            "SELECT id, lab_id, name, description, actions, created_at, updated_at \
             FROM lab_roles WHERE id = $1 AND lab_id = $2 FOR UPDATE",
            role_id,
            lab_id,
        )
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "LabRole",
            id: role_id,
        })?;

        let next_name = match name {
            Some(value) => validate_role_name(value)?,
            None => existing.name.clone(),
        };
        let next_description = match description {
            Some(Some(value)) => {
                let trimmed = value.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed.to_owned())
                }
            }
            Some(None) => None,
            None => existing.description.clone(),
        };
        let next_actions = match actions {
            Some(values) => {
                let normalized = validate_action_ids(values)?;
                let requested_action_set = parse_custom_lab_actions(&normalized)?;
                if !can_grant_lab_role_actions(&caller_role, &requested_action_set) {
                    return Err(StoreError::Forbidden(
                        "You can only grant permissions that are a subset of your own lab role"
                            .to_string(),
                    ));
                }
                normalized
            }
            None => existing.actions.clone(),
        };

        let updated_at = sqlx::query_scalar!(
            "UPDATE lab_roles \
             SET name = $3, description = $4, actions = $5, updated_at = now() \
             WHERE id = $1 AND lab_id = $2 \
             RETURNING updated_at",
            role_id,
            lab_id,
            &next_name,
            next_description.as_deref(),
            &next_actions,
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| map_unique_conflict(error, "A role with this name already exists"))?;

        record_access_audit_tx(
            &mut tx,
            actor_user_id,
            "lab_role.updated",
            "lab_role",
            role_id,
            Some(lab_id),
            json!({
                "before": { "name": existing.name, "actions": existing.actions },
                "after": { "name": next_name, "actions": next_actions },
            }),
        )
        .await?;

        let usage_count = sqlx::query_scalar!(
            r#"
            SELECT (
                (SELECT count(*) FROM lab_members lm WHERE lm.custom_role_id = $1)
                + (SELECT count(*) FROM labs l WHERE l.default_team_custom_role_id = $1)
                + (SELECT count(*) FROM api_credentials ac WHERE ac.custom_role_id = $1 AND ac.revoked_at IS NULL)
                + (SELECT count(*) FROM session_transcripts st WHERE st.authority_custom_role_id = $1)
                + (SELECT count(*) FROM runs rn WHERE rn.authority_custom_role_id = $1)
            ) AS "count!"
            "#,
            role_id,
        )
        .fetch_one(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(CustomLabRoleRecord {
            id: role_id,
            lab_id,
            name: next_name,
            description: next_description,
            actions: next_actions,
            usage_count,
            created_at: existing.created_at,
            updated_at,
        })
    }

    pub async fn delete_lab_role(
        &self,
        lab_id: Uuid,
        role_id: Uuid,
        actor_user_id: Uuid,
    ) -> Result<(), StoreError> {
        self.delete_lab_role_for_caller(
            lab_id,
            role_id,
            &LabRoleCaller::Human {
                user_id: actor_user_id,
            },
        )
        .await
    }

    pub async fn delete_lab_role_for_caller(
        &self,
        lab_id: Uuid,
        role_id: Uuid,
        caller: &LabRoleCaller,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool().begin().await?;
        let (actor_user_id, _caller_role, self_custom_role_id) = self
            .authorize_lab_role_caller_tx(&mut tx, lab_id, caller, LabAction::ManageRoles)
            .await?;
        if self_custom_role_id == Some(role_id) {
            return Err(StoreError::Forbidden(
                "A scoped credential cannot delete its own bound custom role".to_string(),
            ));
        }

        let existing = sqlx::query!(
            "SELECT name, actions FROM lab_roles WHERE id = $1 AND lab_id = $2 FOR UPDATE",
            role_id,
            lab_id,
        )
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "LabRole",
            id: role_id,
        })?;

        let result = sqlx::query!(
            "DELETE FROM lab_roles WHERE id = $1 AND lab_id = $2",
            role_id,
            lab_id,
        )
        .execute(&mut *tx)
        .await;
        if let Err(error) = result {
            if let sqlx::Error::Database(db_err) = &error {
                if db_err.code().as_deref() == Some("23503") {
                    return Err(StoreError::Conflict(
                        "Cannot delete this role while it is assigned to members, lab access, credentials, agents, or runs".to_string(),
                    ));
                }
            }
            return Err(error.into());
        }

        record_access_audit_tx(
            &mut tx,
            actor_user_id,
            "lab_role.deleted",
            "lab_role",
            role_id,
            Some(lab_id),
            json!({
                "name": existing.name,
                "actions": existing.actions,
            }),
        )
        .await?;

        tx.commit().await?;
        Ok(())
    }

    pub async fn list_team_roles(
        &self,
        team_id: Uuid,
        actor_user_id: Uuid,
    ) -> Result<Vec<CustomTeamRoleRecord>, StoreError> {
        self.authorize_team_action(team_id, actor_user_id, TeamAction::View)
            .await?;
        let rows = sqlx::query!(
            r#"
            SELECT
                r.id,
                r.team_id,
                r.name,
                r.description,
                r.actions,
                r.created_at,
                r.updated_at,
                (
                    (SELECT count(*) FROM team_members tm WHERE tm.custom_role_id = r.id)
                    + (SELECT count(*) FROM api_credentials ac WHERE ac.team_custom_role_id = r.id AND ac.revoked_at IS NULL)
                ) AS "usage_count!"
            FROM team_roles r
            WHERE r.team_id = $1
            ORDER BY r.name ASC
            "#,
            team_id,
        )
        .fetch_all(self.pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| CustomTeamRoleRecord {
                id: row.id,
                team_id: row.team_id,
                name: row.name,
                description: row.description,
                actions: row.actions,
                usage_count: row.usage_count,
                created_at: row.created_at,
                updated_at: row.updated_at,
            })
            .collect())
    }

    pub async fn create_team_role(
        &self,
        team_id: Uuid,
        actor_user_id: Uuid,
        name: &str,
        description: Option<&str>,
        actions: &[String],
    ) -> Result<CustomTeamRoleRecord, StoreError> {
        let name = validate_team_role_name(name)?;
        let normalized_actions = validate_team_action_ids(actions)?;
        let description = description
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);

        let mut tx = self.pool().begin().await?;
        self.authorize_team_action_tx(&mut tx, team_id, actor_user_id, TeamAction::ManageRoles)
            .await?;

        let role_id = Uuid::new_v4();
        let row = sqlx::query!(
            "INSERT INTO team_roles (id, team_id, name, description, actions, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, now(), now()) \
             RETURNING created_at, updated_at",
            role_id,
            team_id,
            &name,
            description.as_deref(),
            &normalized_actions,
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| map_unique_conflict(error, "A team role with this name already exists"))?;

        record_access_audit_tx(
            &mut tx,
            actor_user_id,
            "team_role.created",
            "team_role",
            role_id,
            None,
            json!({ "team_id": team_id, "name": name, "actions": normalized_actions }),
        )
        .await?;

        tx.commit().await?;
        Ok(CustomTeamRoleRecord {
            id: role_id,
            team_id,
            name,
            description,
            actions: normalized_actions,
            usage_count: 0,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
    }

    pub async fn update_team_role(
        &self,
        team_id: Uuid,
        role_id: Uuid,
        actor_user_id: Uuid,
        name: Option<&str>,
        description: Option<Option<&str>>,
        actions: Option<&[String]>,
    ) -> Result<CustomTeamRoleRecord, StoreError> {
        let mut tx = self.pool().begin().await?;
        self.authorize_team_action_tx(&mut tx, team_id, actor_user_id, TeamAction::ManageRoles)
            .await?;

        let existing = sqlx::query!(
            "SELECT id, team_id, name, description, actions, created_at, updated_at \
             FROM team_roles WHERE id = $1 AND team_id = $2 FOR UPDATE",
            role_id,
            team_id,
        )
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "TeamRole",
            id: role_id,
        })?;

        let next_name = match name {
            Some(value) => validate_team_role_name(value)?,
            None => existing.name.clone(),
        };
        let next_description = match description {
            Some(Some(value)) => {
                let trimmed = value.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed.to_owned())
                }
            }
            Some(None) => None,
            None => existing.description.clone(),
        };
        let next_actions = match actions {
            Some(values) => validate_team_action_ids(values)?,
            None => existing.actions.clone(),
        };

        let updated_at = sqlx::query_scalar!(
            "UPDATE team_roles \
             SET name = $3, description = $4, actions = $5, updated_at = now() \
             WHERE id = $1 AND team_id = $2 \
             RETURNING updated_at",
            role_id,
            team_id,
            &next_name,
            next_description.as_deref(),
            &next_actions,
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| map_unique_conflict(error, "A team role with this name already exists"))?;

        record_access_audit_tx(
            &mut tx,
            actor_user_id,
            "team_role.updated",
            "team_role",
            role_id,
            None,
            json!({
                "team_id": team_id,
                "before": { "name": existing.name, "actions": existing.actions },
                "after": { "name": next_name, "actions": next_actions },
            }),
        )
        .await?;

        let usage_count = sqlx::query_scalar!(
            r#"
            SELECT (
                (SELECT count(*) FROM team_members tm WHERE tm.custom_role_id = $1)
                + (SELECT count(*) FROM api_credentials ac WHERE ac.team_custom_role_id = $1 AND ac.revoked_at IS NULL)
            ) AS "count!"
            "#,
            role_id,
        )
        .fetch_one(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(CustomTeamRoleRecord {
            id: role_id,
            team_id,
            name: next_name,
            description: next_description,
            actions: next_actions,
            usage_count,
            created_at: existing.created_at,
            updated_at,
        })
    }

    pub async fn delete_team_role(
        &self,
        team_id: Uuid,
        role_id: Uuid,
        actor_user_id: Uuid,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool().begin().await?;
        self.authorize_team_action_tx(&mut tx, team_id, actor_user_id, TeamAction::ManageRoles)
            .await?;

        let existing = sqlx::query!(
            "SELECT name, actions FROM team_roles WHERE id = $1 AND team_id = $2 FOR UPDATE",
            role_id,
            team_id,
        )
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "TeamRole",
            id: role_id,
        })?;

        let result = sqlx::query!(
            "DELETE FROM team_roles WHERE id = $1 AND team_id = $2",
            role_id,
            team_id,
        )
        .execute(&mut *tx)
        .await;
        if let Err(error) = result {
            if let sqlx::Error::Database(db_err) = &error {
                if db_err.code().as_deref() == Some("23503") {
                    return Err(StoreError::Conflict(
                        "Cannot delete this team role while it is assigned to members or Team API keys".to_string(),
                    ));
                }
            }
            return Err(error.into());
        }

        record_access_audit_tx(
            &mut tx,
            actor_user_id,
            "team_role.deleted",
            "team_role",
            role_id,
            None,
            json!({ "team_id": team_id, "name": existing.name, "actions": existing.actions }),
        )
        .await?;

        tx.commit().await?;
        Ok(())
    }

    pub async fn update_team_member_role_ref(
        &self,
        team_id: Uuid,
        actor_user_id: Uuid,
        target_user_id: Uuid,
        role: TeamRoleRef,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool().begin().await?;
        self.authorize_team_action_tx(&mut tx, team_id, actor_user_id, TeamAction::ManageMembers)
            .await?;

        let owns_personal_team: bool = sqlx::query_scalar!(
            "SELECT personal_team_id = $1 AS \"value!\" FROM users WHERE id = $2 FOR UPDATE",
            team_id,
            target_user_id
        )
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "User",
            id: target_user_id,
        })?;
        if owns_personal_team
            && !matches!(
                role,
                TeamRoleRef::BuiltIn {
                    role: TeamRole::Admin
                }
            )
        {
            return Err(StoreError::Forbidden(
                "The personal team owner must remain an admin".to_string(),
            ));
        }

        let existing = sqlx::query!(
            "SELECT role FROM team_members WHERE team_id = $1 AND user_id = $2 FOR UPDATE",
            team_id,
            target_user_id,
        )
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "TeamMember",
            id: target_user_id,
        })?;

        if existing.role == TeamRole::Admin.as_str()
            && !matches!(
                role,
                TeamRoleRef::BuiltIn {
                    role: TeamRole::Admin
                }
            )
        {
            let admin_count = sqlx::query_scalar!(
                "SELECT count(*) AS \"count!\" FROM team_members WHERE team_id = $1 AND role = 'admin'",
                team_id,
            )
            .fetch_one(&mut *tx)
            .await?;
            if admin_count <= 1 {
                return Err(StoreError::Conflict(
                    "Team must retain at least one Admin".to_string(),
                ));
            }
        }

        let _ = resolve_team_role_ref_tx(&mut tx, team_id, role).await?;
        let (role_str, custom_role_id) = role.to_stored();
        sqlx::query!(
            "UPDATE team_members SET role = $3, custom_role_id = $4 \
             WHERE team_id = $1 AND user_id = $2",
            team_id,
            target_user_id,
            role_str,
            custom_role_id,
        )
        .execute(&mut *tx)
        .await?;

        record_access_audit_tx(
            &mut tx,
            actor_user_id,
            "team_member.role_updated",
            "team_member",
            target_user_id,
            None,
            json!({ "team_id": team_id, "target_user_id": target_user_id, "role": role }),
        )
        .await?;

        tx.commit().await?;
        Ok(())
    }
}
