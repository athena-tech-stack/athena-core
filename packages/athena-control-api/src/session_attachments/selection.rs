//! Shared attachment selection. Transport adapters supply an authenticated
//! user; this operation owns authorization, CAS selection, and preparation.

use super::*;

pub(crate) struct SelectAttachmentBranchCommand {
    pub lab_id: Uuid,
    pub session_id: Uuid,
    pub attachment_id: Uuid,
    pub branch_name: String,
    pub expected_version: i32,
}

pub(crate) async fn select_attachment_branch_for_user(
    store_db: &PgCoreControlStore,
    runtime: &athena_runtime_plane_service::state::RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    user_id: Uuid,
    command: SelectAttachmentBranchCommand,
) -> Result<Value, ApplicationError> {
    let SelectAttachmentBranchCommand {
        lab_id,
        session_id,
        attachment_id,
        ..
    } = command;
    athena_core_control_service::store::lab_access::require_lab_access(
        store_db.pool(),
        store_db.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ManageAttachments,
    )
    .await
    .map_err(store_error)?;
    let branch_name = athena_core_control::repo_identity::canonicalize_branch_name(
        &command.branch_name,
        Some("origin"),
    )
    .map_err(|error| app_error(StatusCode::BAD_REQUEST, error.to_string()))?;
    if command.expected_version < 1 {
        return Err(app_error(
            StatusCode::BAD_REQUEST,
            "expected_version must be positive".to_string(),
        ));
    }

    let geometry = athena_core_control_service::query_as_checked!(
        (Uuid, Option<String>, String),
        "SELECT attachment.workspace_id, workspace.repo_url, workspace.name \
         FROM session_attachments attachment \
         JOIN athena_sessions session ON session.id = attachment.session_id \
         JOIN workspaces workspace \
           ON workspace.id = attachment.workspace_id AND workspace.lab_id = session.lab_id \
         JOIN effective_lab_members member \
           ON member.lab_id = session.lab_id AND member.user_id = $4 \
         WHERE attachment.id = $3 AND attachment.session_id = $2 \
           AND attachment.user_id = $4 \
           AND session.lab_id = $1 \
           AND session.archived_at IS NULL AND session.archive_operation_id IS NULL",
        lab_id,
        session_id,
        attachment_id,
        user_id
    )
    .fetch_optional(store_db.pool())
    .await
    .map_err(|error| app_error(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
    .ok_or_else(|| {
        app_error(
            StatusCode::NOT_FOUND,
            "Session attachment not found".to_string(),
        )
    })?;
    let repo_url = geometry
        .1
        .as_deref()
        .map(athena_core_control::normalize_repo_identity)
        .filter(|repo_id| !repo_id.is_empty())
        .ok_or_else(|| {
            app_error(
                StatusCode::CONFLICT,
                "Session attachment repository identity is unavailable".to_string(),
            )
        })?;
    let authoring_context_id =
        athena_core_control_service::store::authoring_context::upsert_canonical_authoring_context(
            store_db.pool(),
            geometry.0,
            lab_id,
            &repo_url,
            geometry.1.as_deref(),
            &branch_name,
            Some("origin"),
            Some(&geometry.2),
        )
        .await
        .map_err(dispatched_store_error)?;
    let claim = athena_core_control_service::store::session_attachment_mutations::claim_visible_attachment_mutation(
        store_db.pool(),
        store_db.authorization(),
        lab_id,
        session_id,
        user_id,
        attachment_id,
        "select_branch",
        chrono::Duration::seconds(90),
    )
    .await
    .map_err(store_error)?;
    let selection_result = async {
        let mut tx = store_db
            .pool()
            .begin()
            .await
            .map_err(StoreError::from)
            .map_err(store_error)?;
        let current = store::resolve_attachment_availability_selection_tx(
            &mut tx,
            lab_id,
            session_id,
            user_id,
            attachment_id,
        )
        .await
        .map_err(store_error)?
        .ok_or_else(|| {
            app_error(
                StatusCode::NOT_FOUND,
                "Session attachment not found".to_string(),
            )
        })?;
        tx.commit()
            .await
            .map_err(StoreError::from)
            .map_err(store_error)?;
        if current.selection_version != command.expected_version {
            return Err(app_error(
                StatusCode::CONFLICT,
                "attachment selection changed; refresh and retry".to_string(),
            ));
        }
        if current.selected_authoring_context_id != authoring_context_id
            && current.surface.materialization_binding_id.is_some()
        {
            let target = resolve_claimed_durable_preferred_target(store_db.pool(), claim)
                .await
                .map_err(store_error)?;
            observe_claimed_attachment_mutation(store_db, runtime, waiters, &target, None).await?;
        }
        store::select_attachment_authoring_context(
            store_db.pool(),
            store::SelectAttachmentAuthoringContext {
                lab_id,
                session_id,
                user_id,
                attachment_id,
                authoring_context_id,
                expected_version: command.expected_version,
            },
            claim,
        )
        .await
        .map_err(dispatched_store_error)
    }
    .await;
    let selection_mutation = match selection_result {
        Ok(mutation) => mutation,
        Err(error) => {
            // The probe is read-only and the selection transaction rolled back.
            athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                store_db.pool(), claim, false,
            )
            .await
            .map_err(store_error)?;
            return Err(error);
        }
    };
    let committed_payload = selection_mutation.committed_payload;
    let selection = selection_mutation.selection;
    let selection_changed = selection.selection_version > command.expected_version;
    if selection_changed {
        crate::session_notifications::publish_user_session_collection_invalidated(
            runtime, user_id, lab_id, session_id,
        );
    }
    let placement_result: Result<Json<Value>, ApplicationError> = async {
        crate::session_attachments::prepare_session_attachment_for_user(
            store_db,
            runtime,
            waiters,
            lab_id,
            session_id,
            user_id,
            attachment_id,
        )
        .await
    }
    .await;
    match placement_result {
        Ok(Json(payload)) => Ok(postcommit_selection_payload(
            committed_payload,
            Some(payload),
        )),
        Err(error) => {
            tracing::warn!(
                session_id = %session_id,
                attachment_id = %attachment_id,
                user_id = %user_id,
                status = %error.status(),
                "attachment selection committed while placement remains pending"
            );
            let refreshed_payload =
                match store::attachment_projection_payload(store_db.pool(), attachment_id, user_id)
                    .await
                {
                    Ok(payload) => payload,
                    Err(reload_error) => {
                        tracing::warn!(
                            session_id = %session_id,
                            attachment_id = %attachment_id,
                            user_id = %user_id,
                            %reload_error,
                            "committed attachment selection projection refresh failed"
                        );
                        None
                    }
                };
            Ok(postcommit_selection_payload(
                committed_payload,
                refreshed_payload,
            ))
        }
    }
}
