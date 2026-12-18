//! Resource authorization and navigation shared by notes and Agent messages.

use super::{lab_access::require_lab_access_tx, PgCoreControlStore, StoreError};
use athena_core_control::{references::*, LabAction};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

fn target_action(kind: ReferenceType) -> LabAction {
    match kind {
        ReferenceType::Note => LabAction::ViewNotes,
        ReferenceType::Session | ReferenceType::Agent => LabAction::ViewSessions,
        ReferenceType::Run => LabAction::ViewRuns,
        ReferenceType::Artifact => LabAction::ViewArtifacts,
        ReferenceType::Gate => LabAction::ViewGates,
        ReferenceType::Inspector => LabAction::ViewOverlayInspectors,
    }
}

pub(super) async fn validate_target(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &super::authorization::AuthorizationService,
    lab: Uuid,
    user: Uuid,
    target: &ReferenceTarget,
) -> Result<(), StoreError> {
    require_lab_access_tx(tx, authorization, lab, user, target_action(target.kind)).await?;
    let valid = sqlx::query_scalar!(
        "SELECT EXISTS (
            SELECT 1 FROM notes WHERE $1 = 'note' AND id = $2 AND lab_id = $3
            UNION ALL SELECT 1 FROM athena_sessions WHERE $1 = 'session' AND id = $2 AND lab_id = $3
            UNION ALL SELECT 1 FROM runs WHERE $1 = 'run' AND id = $2 AND lab_id = $3
            UNION ALL SELECT 1 FROM artifacts WHERE $1 = 'artifact' AND id = $2 AND lab_id = $3
            UNION ALL SELECT 1 FROM gates g JOIN runs r ON r.id = g.run_id WHERE $1 = 'gate' AND g.id = $2 AND r.lab_id = $3
            UNION ALL SELECT 1 FROM overlay_inspectors i JOIN session_attachments a ON a.id = i.attachment_id JOIN athena_sessions s ON s.id = a.session_id
                WHERE $1 = 'inspector' AND i.id = $2 AND s.lab_id = $3 AND a.user_id = $4 AND s.archived_at IS NULL AND s.archive_operation_id IS NULL
            UNION ALL SELECT 1 FROM session_transcripts c JOIN athena_sessions s ON s.id = c.session_id
                WHERE $1 = 'agent' AND c.id = $2 AND s.lab_id = $3
                  AND (c.user_id = $4 OR EXISTS (SELECT 1 FROM runs r WHERE r.id = c.controller_run_id AND r.lab_id = $3 AND c.controller_node_id IS NOT NULL))
        ) AS \"valid!\"", target.kind.as_str(), target.id, lab, user)
        .fetch_one(&mut **tx).await?;
    if !valid {
        return Err(StoreError::Validation(
            "Target is unavailable in this lab or to this caller".into(),
        ));
    }
    if target.kind == ReferenceType::Agent {
        super::session_api_authority::authorize_agent_historical_read_tx(
            tx,
            authorization,
            &super::session_api_authority::SessionApiPrincipal::Human { user_id: user },
            target.id,
        )
        .await?;
    }
    Ok(())
}

pub(super) async fn validate_link(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &super::authorization::AuthorizationService,
    lab: Uuid,
    user: Uuid,
    link: &ReferenceLink,
) -> Result<(), StoreError> {
    if link.lab_id != lab {
        return Err(StoreError::Validation(
            "Target is unavailable in this lab or to this caller".into(),
        ));
    }
    validate_target(tx, authorization, lab, user, &link.target).await?;
    if !link.run_ids().is_empty() {
        require_lab_access_tx(tx, authorization, lab, user, LabAction::ViewRuns).await?;
        let count = sqlx::query_scalar!(
            "SELECT count(*) AS \"count!\" FROM runs WHERE lab_id = $1 AND id = ANY($2)",
            lab,
            link.run_ids()
        )
        .fetch_one(&mut **tx)
        .await?;
        if count as usize != link.run_ids().len() {
            return Err(StoreError::Validation(
                "Target is unavailable in this lab or to this caller".into(),
            ));
        }
    }
    Ok(())
}

impl PgCoreControlStore {
    pub async fn resolve_reference(
        &self,
        lab: Uuid,
        user: Uuid,
        link: ReferenceLink,
        urls: &ReferenceUrls,
    ) -> Result<ReferenceLocation, StoreError> {
        self.resolve_reference_in_scope(lab, user, None, link, urls)
            .await
    }

    pub async fn resolve_reference_in_scope(
        &self,
        lab: Uuid,
        user: Uuid,
        agent_id: Option<Uuid>,
        link: ReferenceLink,
        urls: &ReferenceUrls,
    ) -> Result<ReferenceLocation, StoreError> {
        let link = link.normalize().map_err(StoreError::Validation)?;
        let target = &link.target;
        let mut tx = self.pool().begin().await?;
        require_lab_access_tx(&mut tx, self.authorization(), lab, user, LabAction::View).await?;
        let mut location = ReferenceLocation {
            status: ReferenceStatus::Unavailable,
            label: format!("{} · {}", target.kind.as_str(), &target.id.to_string()[..8]),
            link: link.clone(),
            url: urls.url(&link).map_err(StoreError::Validation)?,
            session_id: None,
            run_id: None,
            node_id: None,
            attachment_id: None,
        };
        if link.lab_id != lab {
            tx.commit().await?;
            return Ok(location);
        }
        match require_lab_access_tx(
            &mut tx,
            self.authorization(),
            lab,
            user,
            target_action(target.kind),
        )
        .await
        {
            Ok(_) => {}
            Err(StoreError::Forbidden(_)) => {
                tx.commit().await?;
                return Ok(location);
            }
            Err(error) => return Err(error),
        }
        if let (Some(agent_id), ReferenceType::Note) = (agent_id, target.kind) {
            super::notes::require_note_reference_tx(&mut tx, lab, target.id, agent_id).await?;
        }
        let Some(record) = sqlx::query!(
            "SELECT label, deleted, owner_user_id, controller_run_id FROM reference_targets
             WHERE lab_id = $1 AND target_type = $2 AND target_id = $3",
            lab,
            target.kind.as_str(),
            target.id
        )
        .fetch_optional(&mut *tx)
        .await?
        else {
            tx.commit().await?;
            return Ok(location);
        };
        if record.deleted {
            // Resource-owned scope survives deletion, including private ownership.
            // Controller Agents retain the same Run-provenance read authority as
            // live historical Agents; ordinary Agents and Inspectors stay private.
            if record.owner_user_id.is_some_and(|owner| owner != user) {
                let shared_controller = target.kind == ReferenceType::Agent
                    && sqlx::query_scalar!(
                        "SELECT EXISTS (SELECT 1 FROM runs WHERE id = $1 AND lab_id = $2) AS \"exists!\"",
                        record.controller_run_id, lab
                    ).fetch_one(&mut *tx).await?;
                if !shared_controller {
                    tx.commit().await?;
                    return Ok(location);
                }
                match require_lab_access_tx(
                    &mut tx,
                    self.authorization(),
                    lab,
                    user,
                    LabAction::ViewRuns,
                )
                .await
                {
                    Ok(_) => {}
                    Err(StoreError::Forbidden(_)) => {
                        tx.commit().await?;
                        return Ok(location);
                    }
                    Err(error) => return Err(error),
                }
            }
            location.status = ReferenceStatus::Deleted;
            location.label = record.label;
            tx.commit().await?;
            return Ok(location);
        }
        match validate_link(&mut tx, self.authorization(), lab, user, &link).await {
            Ok(()) => {}
            Err(
                StoreError::Forbidden(_) | StoreError::Validation(_) | StoreError::NotFound { .. },
            ) => {
                tx.commit().await?;
                return Ok(location);
            }
            Err(error) => return Err(error),
        }
        location.status = ReferenceStatus::Available;
        location.label = record.label;
        match target.kind {
            ReferenceType::Agent => {
                let row = sqlx::query!("SELECT session_id, user_id, controller_run_id, controller_node_id FROM session_transcripts WHERE id = $1", target.id).fetch_one(&mut *tx).await?;
                location.session_id = Some(row.session_id);
                if row.user_id != user {
                    require_lab_access_tx(
                        &mut tx,
                        self.authorization(),
                        lab,
                        user,
                        LabAction::ViewRuns,
                    )
                    .await?;
                    location.run_id = row.controller_run_id;
                    location.node_id = row.controller_node_id;
                }
            }
            ReferenceType::Artifact => {
                require_lab_access_tx(
                    &mut tx,
                    self.authorization(),
                    lab,
                    user,
                    LabAction::ViewArtifacts,
                )
                .await?;
                location.run_id =
                    sqlx::query_scalar!("SELECT run_id FROM artifacts WHERE id = $1", target.id)
                        .fetch_one(&mut *tx)
                        .await?;
            }
            ReferenceType::Session => {
                require_lab_access_tx(
                    &mut tx,
                    self.authorization(),
                    lab,
                    user,
                    LabAction::ViewSessions,
                )
                .await?;
                location.session_id = Some(target.id);
            }
            ReferenceType::Run => {
                require_lab_access_tx(
                    &mut tx,
                    self.authorization(),
                    lab,
                    user,
                    LabAction::ViewRuns,
                )
                .await?;
                location.run_id = Some(target.id);
                location.session_id = sqlx::query_scalar!(
                    "SELECT launch_session_id FROM runs WHERE id = $1",
                    target.id
                )
                .fetch_one(&mut *tx)
                .await?;
            }
            ReferenceType::Gate => {
                require_lab_access_tx(
                    &mut tx,
                    self.authorization(),
                    lab,
                    user,
                    LabAction::ViewRuns,
                )
                .await?;
                let owner = sqlx::query!("SELECT g.run_id, r.launch_session_id FROM gates g JOIN runs r ON r.id = g.run_id WHERE g.id = $1", target.id).fetch_one(&mut *tx).await?;
                location.run_id = Some(owner.run_id);
                location.session_id = owner.launch_session_id;
            }
            ReferenceType::Inspector => {
                let owner = sqlx::query!("SELECT a.id AS attachment_id, a.session_id FROM overlay_inspectors i JOIN session_attachments a ON a.id = i.attachment_id WHERE i.id = $1", target.id).fetch_one(&mut *tx).await?;
                location.attachment_id = Some(owner.attachment_id);
                location.session_id = Some(owner.session_id);
            }
            ReferenceType::Note => {}
        }
        tx.commit().await?;
        Ok(location)
    }
}
