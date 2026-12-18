//! Lab access projections, default team role, and explicit member overrides.

use athena_core_control::{can_assign_lab_role, LabAction, LabRoleRef, TeamRole, TeamRoleRef};
use serde_json::json;
use uuid::Uuid;

use super::{record_access_audit_tx, LabAccessProjection, LabMemberAccessRecord, TeamUserSummary};
use crate::store::{authorization::resolve_lab_role_ref_tx, PgCoreControlStore, StoreError};

impl PgCoreControlStore {
    pub async fn get_lab_access(
        &self,
        lab_id: Uuid,
        actor_user_id: Uuid,
    ) -> Result<LabAccessProjection, StoreError> {
        let authorized = self
            .authorize_lab_action(lab_id, actor_user_id, LabAction::ViewAccess)
            .await?;
        let lab_row = sqlx::query!(
            "SELECT l.team_id, l.default_team_role, l.default_team_custom_role_id, \
                    r.name AS \"custom_role_name?\" \
             FROM labs l \
             LEFT JOIN lab_roles r ON r.id = l.default_team_custom_role_id \
             WHERE l.id = $1",
            lab_id,
        )
        .fetch_optional(self.pool())
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Lab",
            id: lab_id,
        })?;

        let (default_team_role, default_team_role_name) = match lab_row.default_team_role.as_deref()
        {
            None => (None, None),
            Some(role_str) => {
                let role_ref =
                    LabRoleRef::from_stored(role_str, lab_row.default_team_custom_role_id)
                        .map_err(|_| {
                            StoreError::Internal("invalid durable lab default role".to_string())
                        })?;
                let role_name = match role_ref {
                    LabRoleRef::BuiltIn { role } => role.as_str().to_owned(),
                    LabRoleRef::Custom { .. } => lab_row
                        .custom_role_name
                        .unwrap_or_else(|| "custom".to_owned()),
                };
                (Some(role_ref), Some(role_name))
            }
        };

        let member_rows = sqlx::query!(
            "SELECT lm.user_id, u.email, u.display_name, lm.role, lm.custom_role_id, \
                    r.name AS \"custom_role_name?\", lm.created_at \
             FROM lab_members lm \
             JOIN users u ON u.id = lm.user_id \
             LEFT JOIN lab_roles r ON r.id = lm.custom_role_id \
             WHERE lm.lab_id = $1 \
             ORDER BY u.email ASC",
            lab_id,
        )
        .fetch_all(self.pool())
        .await?;

        let mut explicit_members = Vec::with_capacity(member_rows.len());
        for row in member_rows {
            let role_ref = LabRoleRef::from_stored(&row.role, row.custom_role_id)
                .map_err(|_| StoreError::Internal("invalid durable lab member role".to_string()))?;
            let role_name = match role_ref {
                LabRoleRef::BuiltIn { role } => role.as_str().to_owned(),
                LabRoleRef::Custom { .. } => {
                    row.custom_role_name.unwrap_or_else(|| "custom".to_owned())
                }
            };
            explicit_members.push(LabMemberAccessRecord {
                user_id: row.user_id,
                email: row.email,
                display_name: row.display_name,
                role: role_ref,
                role_name,
                created_at: row.created_at,
            });
        }

        let team_rows = sqlx::query!(
            "SELECT tm.user_id, u.email, u.display_name, tm.role, tm.custom_role_id, \
                    tr.name AS \"custom_role_name?\" \
             FROM team_members tm \
             JOIN users u ON u.id = tm.user_id \
             LEFT JOIN team_roles tr ON tr.id = tm.custom_role_id \
             WHERE tm.team_id = $1 \
             ORDER BY u.email ASC",
            authorized.team_id,
        )
        .fetch_all(self.pool())
        .await?;

        let mut team_members = Vec::with_capacity(team_rows.len());
        for row in team_rows {
            let team_role = TeamRoleRef::from_stored(&row.role, row.custom_role_id)
                .map_err(|_| StoreError::Internal("invalid durable team role".to_string()))?;
            let team_role_name = match team_role {
                TeamRoleRef::BuiltIn { role } => role.as_str().to_owned(),
                TeamRoleRef::Custom { .. } => {
                    row.custom_role_name.unwrap_or_else(|| "custom".to_owned())
                }
            };
            team_members.push(TeamUserSummary {
                user_id: row.user_id,
                email: row.email,
                display_name: row.display_name,
                team_role,
                team_role_name,
                has_implicit_lab_access: matches!(
                    team_role,
                    TeamRoleRef::BuiltIn {
                        role: TeamRole::Admin
                    }
                ),
            });
        }

        Ok(LabAccessProjection {
            lab_id,
            team_id: lab_row.team_id,
            default_team_role,
            default_team_role_name,
            explicit_members,
            team_members,
        })
    }

    pub async fn update_lab_default_team_role(
        &self,
        lab_id: Uuid,
        actor_user_id: Uuid,
        default_role: Option<LabRoleRef>,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool().begin().await?;
        let authorized = self
            .authorize_lab_action_for_update_tx(
                &mut tx,
                lab_id,
                actor_user_id,
                LabAction::ManageAccess,
            )
            .await?;

        if let Some(role_ref) = default_role {
            let resolved_role = resolve_lab_role_ref_tx(&mut tx, lab_id, role_ref).await?;
            if !can_assign_lab_role(&authorized.effective_role, &resolved_role) {
                return Err(StoreError::Forbidden(
                    "Cannot set a default lab role that exceeds your effective lab role"
                        .to_string(),
                ));
            }
        }

        let (role_str, custom_role_id) = match default_role {
            None => (None, None),
            Some(role_ref) => {
                let (role, custom_id) = role_ref.to_stored();
                (Some(role), custom_id)
            }
        };

        sqlx::query!(
            "UPDATE labs \
             SET default_team_role = $2, default_team_custom_role_id = $3, updated_at = now() \
             WHERE id = $1",
            lab_id,
            role_str,
            custom_role_id,
        )
        .execute(&mut *tx)
        .await?;

        record_access_audit_tx(
            &mut tx,
            actor_user_id,
            "lab_access.default_team_role_updated",
            "lab",
            lab_id,
            Some(lab_id),
            json!({
                "default_team_role": default_role,
            }),
        )
        .await?;

        tx.commit().await?;
        Ok(())
    }

    pub async fn upsert_lab_member(
        &self,
        lab_id: Uuid,
        actor_user_id: Uuid,
        target_user_id: Uuid,
        role: LabRoleRef,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool().begin().await?;
        let authorized = self
            .authorize_lab_action_tx(&mut tx, lab_id, actor_user_id, LabAction::ManageAccess)
            .await?;

        let target_in_team = sqlx::query_scalar!(
            "SELECT EXISTS(SELECT 1 FROM team_members WHERE team_id = $1 AND user_id = $2) AS \"exists!\"",
            authorized.team_id,
            target_user_id,
        )
        .fetch_one(&mut *tx)
        .await?;
        if !target_in_team {
            return Err(StoreError::Validation(
                "User must be a member of the lab's team".to_string(),
            ));
        }

        let resolved_role = resolve_lab_role_ref_tx(&mut tx, lab_id, role).await?;
        if !can_assign_lab_role(&authorized.effective_role, &resolved_role) {
            return Err(StoreError::Forbidden(
                "Cannot assign a lab member role that exceeds your effective lab role".to_string(),
            ));
        }
        let (role_str, custom_role_id) = role.to_stored();

        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role, custom_role_id, created_at) \
             VALUES ($1, $2, $3, $4, $5, now()) \
             ON CONFLICT (lab_id, user_id) \
             DO UPDATE SET role = EXCLUDED.role, custom_role_id = EXCLUDED.custom_role_id",
            Uuid::new_v4(),
            lab_id,
            target_user_id,
            role_str,
            custom_role_id,
        )
        .execute(&mut *tx)
        .await?;

        record_access_audit_tx(
            &mut tx,
            actor_user_id,
            "lab_member.upserted",
            "lab_member",
            target_user_id,
            Some(lab_id),
            json!({
                "target_user_id": target_user_id,
                "role": role,
            }),
        )
        .await?;

        tx.commit().await?;
        Ok(())
    }

    pub async fn remove_lab_member_override(
        &self,
        lab_id: Uuid,
        actor_user_id: Uuid,
        target_user_id: Uuid,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool().begin().await?;
        self.authorize_lab_action_tx(&mut tx, lab_id, actor_user_id, LabAction::ManageAccess)
            .await?;

        sqlx::query!(
            "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
            lab_id,
            target_user_id,
        )
        .execute(&mut *tx)
        .await?;

        record_access_audit_tx(
            &mut tx,
            actor_user_id,
            "lab_member.override_removed",
            "lab_member",
            target_user_id,
            Some(lab_id),
            json!({
                "target_user_id": target_user_id,
            }),
        )
        .await?;

        tx.commit().await?;
        Ok(())
    }
}
