//! Settlement of the attachment intent from its durable command outcome.
use crate::ApplicationError;
use athena_core_control_service::store::session_attachments as attachment_store;
use athena_proto::runtime::endpoint::v1::{endpoint_command, MaterializationFence};
use axum::http::StatusCode;
use sqlx::PgPool;
use tracing::warn;
use uuid::Uuid;
fn fence_matches(
    fence: Option<&MaterializationFence>,
    workspace_id: Uuid,
    authoring_context_id: Uuid,
    materialization_binding_id: Uuid,
    branch_name: &str,
) -> bool {
    fence.is_some_and(|fence| {
        fence.workspace_id == workspace_id.to_string()
            && fence.authoring_context_id == authoring_context_id.to_string()
            && fence.context_materialization_binding_id == materialization_binding_id.to_string()
            && fence.branch_name == branch_name
    })
}

pub(crate) async fn project_completed_materializations(
    pool: &PgPool,
    command_ids: Option<&[Uuid]>,
    shutdown: &tokio_util::sync::CancellationToken,
) -> Result<u64, sqlx::Error> {
    let mut projected = 0;
    // A malformed result must not strand later completions behind the first page.
    let mut after_id: Option<Uuid> = None;
    while !shutdown.is_cancelled() {
        let page = sqlx::query_scalar!(
            "SELECT command.id \
         FROM compute_endpoint_outbound_commands command \
         WHERE ($1::uuid[] IS NULL OR command.id = ANY($1)) \
           AND ($2::uuid IS NULL OR command.id > $2) \
           AND command.completed_at IS NOT NULL AND command.result_proto IS NOT NULL \
           AND ( \
             EXISTS ( \
               SELECT 1 FROM session_attachment_initialization_intents initialization \
               WHERE initialization.command_id = command.id \
                 AND initialization.status = 'dispatching' \
                 AND initialization.lease_expires_at > now() \
             ) OR EXISTS ( \
               SELECT 1 FROM session_attachment_placement_intents placement \
               WHERE placement.operation_id = command.id \
                 AND placement.ensure_request_id = command.id::text \
                 AND placement.status = 'dispatching' \
                 AND placement.lease_expires_at > now() \
             ) \
           ) \
         ORDER BY command.id LIMIT 32",
            command_ids,
            after_id
        )
        .fetch_all(pool)
        .await?;
        let page_len = page.len();
        for command_id in page {
            if shutdown.is_cancelled() {
                return Ok(projected);
            }
            after_id = Some(command_id);
            match project_completed_materialization(pool, command_id).await {
                Ok(true) => projected += 1,
                Ok(false) => {}
                Err(error) => {
                    warn!(
                        %error,
                        %command_id,
                        "completed materialization result was not projectable"
                    );
                }
            }
        }
        if page_len < 32 {
            break;
        }
    }
    Ok(projected)
}

pub(crate) async fn project_completed_materialization(
    pool: &PgPool,
    command_id: Uuid,
) -> Result<bool, String> {
    let Some(completed) =
        crate::endpoint_command_journal::completed_command(pool, command_id).await?
    else {
        return Ok(false);
    };
    let command = completed.command;
    let result = completed.result;
    use athena_core_control_service::store::session_attachments as attachment_store;
    if let Some(plan) = attachment_store::load_attachment_initialization_plan(pool, command_id)
        .await
        .map_err(|error| error.to_string())?
    {
        let payload_matches = match command.payload.as_ref() {
            Some(endpoint_command::Payload::EnsureMaterialization(ensure)) => {
                ensure.commit_sha == plan.head_sha
                    && ensure.requested_path.is_none()
                    && fence_matches(
                        ensure.materialization.as_ref(),
                        plan.workspace_id,
                        plan.claim.authoring_context_id,
                        plan.id,
                        &plan.branch_name,
                    )
            }
            _ => false,
        };
        if completed.compute_endpoint_id != plan.target_compute_endpoint_id
            || completed.target_connection_generation != plan.target_connection_generation
            || !payload_matches
        {
            let error = ApplicationError::known_conflict(
                "attachment_command_mismatch",
                "initialization command does not match its durable intent",
            );
            attachment_store::abort_attachment_initialization(pool, &plan, &error.failure)
                .await
                .map_err(|error| error.to_string())?;
            return Err(error.failure.message);
        }
        settle_initialization(pool, &plan, result)
            .await
            .map_err(|error| error.failure.message)?;
        return Ok(true);
    }

    let requires_ensure = match command.payload.as_ref() {
        Some(
            endpoint_command::Payload::EnsureMaterialization(_)
            | endpoint_command::Payload::AdoptManagedWorktree(_),
        ) => true,
        Some(endpoint_command::Payload::GetMaterializationStatus(_)) => false,
        _ => return Ok(false),
    };
    let Some(plan) = attachment_store::load_attachment_placement_plan_for_projection(
        pool,
        command_id,
        requires_ensure,
    )
    .await
    .map_err(|error| error.to_string())?
    else {
        return Ok(false);
    };
    let binding_id = plan
        .target_materialization_binding_id
        .unwrap_or(plan.intent_id);
    let payload_matches = match command.payload.as_ref() {
        Some(endpoint_command::Payload::AdoptManagedWorktree(_)) => {
            matches!(
                plan.strategy,
                attachment_store::AttachmentPlacementStrategy::Adopt
                    | attachment_store::AttachmentPlacementStrategy::AdoptExisting
            ) && super::placement::adoption_request(&plan).ok().as_ref() == command.payload.as_ref()
        }
        Some(endpoint_command::Payload::EnsureMaterialization(ensure)) if requires_ensure => {
            ensure.commit_sha.as_str() == plan.published_head_sha.as_deref().unwrap_or_default()
                && ensure.requested_path.is_none()
                && fence_matches(
                    ensure.materialization.as_ref(),
                    plan.workspace_id,
                    plan.authoring_context_id,
                    binding_id,
                    &plan.branch_name,
                )
        }
        Some(endpoint_command::Payload::GetMaterializationStatus(status)) if !requires_ensure => {
            plan.target_materialized_path.as_deref() == Some(status.expected_path.as_str())
                && fence_matches(
                    status.materialization.as_ref(),
                    plan.workspace_id,
                    plan.authoring_context_id,
                    binding_id,
                    &plan.branch_name,
                )
        }
        _ => false,
    };
    if completed.compute_endpoint_id != plan.target_compute_endpoint_id
        || completed.target_connection_generation != plan.target_connection_generation
        || !payload_matches
    {
        let error = ApplicationError::known_conflict(
            "attachment_command_mismatch",
            "placement command does not match its durable intent",
        );
        attachment_store::abort_attachment_placement(pool, &plan, &error.failure)
            .await
            .map_err(|error| error.to_string())?;
        return Err(error.failure.message);
    }
    settle_placement(pool, &plan, Some(result))
        .await
        .map_err(|error| error.failure.message)?;
    Ok(true)
}

pub(crate) async fn settle_initialization(
    pool: &PgPool,
    plan: &attachment_store::AttachmentInitializationPlan,
    response: athena_proto::runtime::endpoint::v1::CommandResult,
) -> Result<Uuid, ApplicationError> {
    let observation = match crate::materialization_io::validate_typed_ensure_response(
        response,
        crate::materialization_io::ExactMaterializationTarget {
            workspace_id: plan.workspace_id,
            repo_surface_kind: "managed_worktree",
            authoring_context_id: plan.claim.authoring_context_id,
            materialization_binding_id: plan.id,
            branch_name: &plan.branch_name,
            expected_worktree_path: None,
        },
        &plan.head_sha,
    ) {
        Ok(observation) => observation,
        Err(error) => {
            let indeterminate = error.is_indeterminate();
            let application_error = match error {
                crate::materialization_io::ExactMaterializationValidationError::Rejected {
                    ref failure
                } => {
                    let status = if error.is_indeterminate() {
                        StatusCode::GATEWAY_TIMEOUT
                    } else {
                        StatusCode::CONFLICT
                    };
                    failure
                        .clone()
                        .map(|failure| ApplicationError::from_protocol_failure(failure, athena_core_control::FailureCertainty::Unknown))
                        .unwrap_or_else(|| {
                            ApplicationError::outcome_unknown_from_status(
                                status,
                                "Attachment initialization failed.",
                            )
                        })
                        .with_http_status(status)
                }
                crate::materialization_io::ExactMaterializationValidationError::WorktreeMissing {
                    ..
                } => ApplicationError::known_from_status(
                    StatusCode::CONFLICT,
                    "Attachment initialization failed.".to_string(),
                ),
                crate::materialization_io::ExactMaterializationValidationError::GeometryMismatch => ApplicationError::outcome_unknown_from_status(
                    StatusCode::BAD_GATEWAY,
                    "Attachment initialization returned a different repository surface."
                        .to_string(),
                ),
            };
            if !indeterminate {
                attachment_store::abort_attachment_initialization(
                    pool,
                    plan,
                    &application_error.failure,
                )
                .await
                .map_err(initialization_store_error)?;
            }
            return Err(application_error);
        }
    };
    if let Err(error) = attachment_store::finalize_attachment_initialization(
        pool,
        plan,
        attachment_store::AttachmentInitializationObservation {
            head_sha: observation.head_sha,
            materialized_path: observation.worktree_path,
        },
    )
    .await
    {
        let already_finalized =
            attachment_store::completed_attachment_initialization_binding(pool, plan)
                .await
                .map_err(initialization_store_error)
                .map_err(unresolved_attachment_initialization_error)?
                == Some(plan.id);
        if !already_finalized {
            let error =
                unresolved_attachment_initialization_error(initialization_store_error(error));
            attachment_store::abort_attachment_initialization(pool, plan, &error.failure)
                .await
                .map_err(initialization_store_error)
                .map_err(unresolved_attachment_initialization_error)?;
            return Err(error);
        }
    }
    Ok(plan.id)
}

fn initialization_error(status: StatusCode, message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(status, message)
}
pub(crate) fn initialization_store_error(
    error: athena_core_control_service::store::StoreError,
) -> ApplicationError {
    if error.conflict_kind().is_some() {
        return ApplicationError::known_from_store_error(error);
    }
    match error {
        athena_core_control_service::store::StoreError::Forbidden(message) => {
            initialization_error(StatusCode::FORBIDDEN, message)
        }
        athena_core_control_service::store::StoreError::NotFound {
            entity: "Session", ..
        } => initialization_error(StatusCode::NOT_FOUND, "Session not found"),
        athena_core_control_service::store::StoreError::NotFound { entity, .. } => {
            initialization_error(StatusCode::NOT_FOUND, format!("{entity} not found"))
        }
        athena_core_control_service::store::StoreError::Validation(message) => {
            initialization_error(StatusCode::UNPROCESSABLE_ENTITY, message)
        }
        athena_core_control_service::store::StoreError::Conflict(message) => {
            initialization_error(StatusCode::CONFLICT, message)
        }
        other => initialization_error(StatusCode::INTERNAL_SERVER_ERROR, other.to_string()),
    }
}

fn unresolved_attachment_initialization_error(error: ApplicationError) -> ApplicationError {
    error.with_certainty(athena_core_control::FailureCertainty::Unknown)
}

pub(crate) struct SettledPlacement {
    pub binding_id: Uuid,
    pub materialized_path: String,
}

/// Both foreground execution and the recovery projector settle through this operation.
pub(crate) async fn settle_placement(
    pool: &PgPool,
    plan: &attachment_store::AttachmentPlacementPlan,
    response: Option<athena_proto::runtime::endpoint::v1::CommandResult>,
) -> Result<SettledPlacement, ApplicationError> {
    use super::placement::{
        placement_observation, reuse_existing_observation, PlacementObservationFailure,
    };
    let observation = if let Some(response) = response {
        let parsed = if plan.requires_ensure {
            placement_observation(response, plan)
        } else {
            reuse_existing_observation(response, plan)
                .map_err(PlacementObservationFailure::Definite)
        };
        match parsed {
            Ok(observation) => Some(observation),
            Err(failure) => {
                let indeterminate = failure.is_indeterminate();
                let error = failure.into_error();
                if !indeterminate {
                    attachment_store::abort_attachment_placement(pool, plan, &error.failure)
                        .await
                        .map_err(super::store_error)?;
                }
                return Err(error);
            }
        }
    } else {
        None
    };
    let Some(materialized_path) = observation
        .as_ref()
        .map(|value| value.materialized_path.clone())
        .or_else(|| plan.target_materialized_path.clone())
    else {
        let error = ApplicationError::known_from_status(
            StatusCode::CONFLICT,
            "Pinned placement produced no materialized path.",
        );
        attachment_store::abort_attachment_placement(pool, plan, &error.failure)
            .await
            .map_err(super::store_error)?;
        return Err(error);
    };
    let binding_id = match attachment_store::finalize_attachment_placement(pool, plan, observation)
        .await
    {
        Ok(binding_id) => binding_id,
        Err(error) => match attachment_store::completed_attachment_placement_binding(pool, plan)
            .await
            .map_err(super::store_error)
            .map_err(unresolved_attachment_initialization_error)?
        {
            Some(binding_id) => binding_id,
            None => {
                let error = unresolved_attachment_initialization_error(super::store_error(error));
                attachment_store::abort_attachment_placement(pool, plan, &error.failure)
                    .await
                    .map_err(super::store_error)
                    .map_err(unresolved_attachment_initialization_error)?;
                return Err(error);
            }
        },
    };
    Ok(SettledPlacement {
        binding_id,
        materialized_path,
    })
}

/// The attachment application owns composition. The journal owns the staged command fact.
pub(crate) async fn commit_command_intent(
    mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
    endpoint_id: Uuid,
    command: &athena_proto::runtime::endpoint::v1::EndpointCommand,
) -> Result<(), ApplicationError> {
    let ingress =
        crate::endpoint_command_journal::ingress(endpoint_id, command).map_err(|message| {
            ApplicationError::outcome_unknown_from_status(
                StatusCode::INTERNAL_SERVER_ERROR,
                message,
            )
        })?;
    crate::endpoint_command_journal::enqueue_tx(&mut tx, &ingress)
        .await
        .map_err(|error| {
            crate::workspaces_control::endpoint_mutation_round_trip_failure_error(error.into())
        })?;
    tx.commit().await.map_err(|error| {
        ApplicationError::outcome_unknown_from_status(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Attachment command commit outcome is uncertain: {error}"),
        )
    })
}
