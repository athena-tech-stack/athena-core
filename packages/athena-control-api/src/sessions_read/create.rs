use crate::session_attachments::settlement::initialization_store_error as session_admission_error;
use crate::ApplicationError;

use super::*;
use athena_core_control_service::store::authoring_context::has_released_repository_root_binding;
use athena_core_control_service::store::session_attachment_mutations::abandon_attachment_mutation_claim;

#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BrowserRequestedRepo {
    canonical_ref: String,
    branch_name: String,
}

#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SessionCreateBody {
    idempotency_key: String,
    title: Option<String>,
    repos: Vec<BrowserRequestedRepo>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AttachmentInitializationOutcome {
    AlreadyMaterialized,
    Initialized,
    PendingNoCompute,
    PreferredBindingUnavailable,
    ReleasedRootUnavailable,
}

fn existing_initialization_outcome(
    materialization_binding_id: Option<Uuid>,
    preferred_compute_endpoint_id: Option<Uuid>,
) -> Option<AttachmentInitializationOutcome> {
    if materialization_binding_id.is_some() {
        return Some(AttachmentInitializationOutcome::AlreadyMaterialized);
    }
    // A missing preferred binding is durable affinity, not permission to place
    // elsewhere. With no preference, explicit session preparation may instead
    // initialize the actor's exact selected context on an eligible daemon.
    preferred_compute_endpoint_id
        .is_some()
        .then_some(AttachmentInitializationOutcome::PreferredBindingUnavailable)
}

fn released_root_initialization_outcome(
    has_released_repository_root: bool,
) -> Option<AttachmentInitializationOutcome> {
    has_released_repository_root.then_some(AttachmentInitializationOutcome::ReleasedRootUnavailable)
}

fn connected_generation(
    runtime: &athena_runtime_plane_service::state::RuntimePlaneState,
    lab_id: Uuid,
    workspace_id: Uuid,
    compute_endpoint_id: Uuid,
) -> Result<athena_runtime_plane::ComputeEndpointConnectionGeneration, ApplicationError> {
    runtime
        .endpoints
        .snapshot()
        .map_err(|_| {
            detail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "endpoint registry poisoned",
            )
        })?
        .snapshot(compute_endpoint_id)
        .filter(|snapshot| {
            snapshot.lab_id == lab_id && snapshot.workspace_ids.contains(&workspace_id)
        })
        .map(|snapshot| snapshot.connection_generation)
        .ok_or_else(|| {
            detail(
                StatusCode::CONFLICT,
                "Selected compute endpoint is no longer connected to this repository.",
            )
        })
}

fn initialization_target<'a>(
    workspace_id: Uuid,
    authoring_context_id: Uuid,
    materialization_binding_id: Uuid,
    branch_name: &'a str,
) -> crate::materialization_io::ExactMaterializationTarget<'a> {
    crate::materialization_io::ExactMaterializationTarget {
        workspace_id,
        repo_surface_kind: "managed_worktree",
        authoring_context_id,
        materialization_binding_id,
        branch_name,
        expected_worktree_path: None,
    }
}

pub(crate) async fn initialize_missing_session_attachment(
    store: &athena_core_control_service::store::PgCoreControlStore,
    runtime: &athena_runtime_plane_service::state::RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    principal: &athena_core_control_service::store::session_api_authority::SessionApiPrincipal,
    selection_fence: athena_core_control_service::store::session_attachment_mutations::AttachmentSelectionFence<'_>,
) -> Result<AttachmentInitializationOutcome, ApplicationError> {
    if runtime.shutdown.is_cancelled() {
        return Err(ApplicationError::known_unavailable(
            "process_stopping",
            "Process is shutting down",
        ));
    }
    let attachment = attachment_store::get_session_attachment_for_session(
        store.pool(),
        session_id,
        user_id,
        attachment_id,
    )
    .await
    .map_err(session_admission_error)?
    .ok_or_else(|| detail(StatusCode::NOT_FOUND, "Session attachment not found"))?;
    let selection = attachment_store::resolve_attachment_selection(
        store.pool(),
        lab_id,
        session_id,
        user_id,
        attachment.id,
    )
    .await
    .map_err(session_admission_error)?
    .ok_or_else(|| detail(StatusCode::NOT_FOUND, "Session attachment not found"))?;
    if !selection_fence.matches(&selection) {
        return Err(ApplicationError::known_conflict(
            athena_core_control_service::store::StoreConflictKind::AttachmentSelectionChanged
                .code(),
            "Attachment selection changed before preparation",
        ));
    }
    if let Some(outcome) = existing_initialization_outcome(
        selection.surface.materialization_binding_id,
        selection.preferred_compute_endpoint_id,
    ) {
        return Ok(outcome);
    }
    let seed_branch_name = attachment
        .seed_branch_name
        .as_deref()
        .map(str::trim)
        .filter(|branch| !branch.is_empty())
        .ok_or_else(|| {
            detail(
                StatusCode::CONFLICT,
                "Session attachment has no seed branch.",
            )
        })?;
    let (authoring_placement_scope, target) =
        crate::session_attachments::select_session_authoring_target(
            store,
            runtime,
            lab_id,
            session_id,
            user_id,
            attachment.workspace_id,
            selection.selected_authoring_context_id,
            None,
        )
        .await?;
    let Some(target) = target else {
        return Ok(AttachmentInitializationOutcome::PendingNoCompute);
    };
    if target.kind
        != athena_core_control_service::store::session_authoring_placement::
            AuthoringPlacementTargetKind::NewEndpoint
    {
        return Ok(AttachmentInitializationOutcome::AlreadyMaterialized);
    }
    let compute_endpoint_id = target.endpoint.compute_endpoint_id;
    let connection_generation = connected_generation(
        runtime,
        lab_id,
        attachment.workspace_id,
        compute_endpoint_id,
    )?;
    let durable_connection_generation =
        i64::try_from(connection_generation.get()).map_err(|_| {
            detail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "compute endpoint connection generation exceeds the durable range",
            )
        })?;
    let claim = athena_core_control_service::store::session_attachment_mutations::claim_public_attachment_selection_mutation(
        store.pool(),
        store.authorization(),
        principal,
        session_id,
        attachment.id,
        selection_fence,
        "attachment_initialization",
        chrono::Duration::minutes(2),
    )
    .await
    .map_err(session_admission_error)?;
    let has_released_repository_root = match has_released_repository_root_binding(
        store.pool(),
        selection.selected_authoring_context_id,
        attachment.workspace_id,
        compute_endpoint_id,
    )
    .await
    {
        Ok(has_released_repository_root) => has_released_repository_root,
        Err(error) => {
            let error = session_admission_error(error);
            attachment_store::fail_attachment_preparation_claim(
                store.pool(),
                claim,
                &error.failure,
            )
            .await
            .map_err(session_admission_error)?;
            return Err(error);
        }
    };
    if let Some(outcome) = released_root_initialization_outcome(has_released_repository_root) {
        abandon_attachment_mutation_claim(store.pool(), claim)
            .await
            .map_err(session_admission_error)?;
        return Ok(outcome);
    }
    let initialization = async {
        let claimed_selection = attachment_store::resolve_attachment_selection(
            store.pool(),
            lab_id,
            session_id,
            user_id,
            attachment.id,
        )
        .await
        .map_err(session_admission_error)?
        .ok_or_else(|| detail(StatusCode::NOT_FOUND, "Session attachment not found"))?;
        if claimed_selection.selected_authoring_context_id
            != selection.selected_authoring_context_id
            || claimed_selection.selection_version != selection.selection_version
        {
            return Err(detail(
                StatusCode::CONFLICT,
                "Session attachment selection changed before initialization.",
            ));
        }
        let target_branch_name = claimed_selection.branch_name.as_str();
        let selection_is_initial = claimed_selection.selection_version == 1;
        let durable_published_head = claimed_selection
            .published_head_sha
            .as_deref()
            .map(str::trim)
            .filter(|head| !head.is_empty());
        let head_sha =
            if let Some(published_head) = durable_published_head {
                published_head.to_string()
            } else if selection_is_initial {
                match attachment.seed_commit_sha.as_deref() {
                    Some(seed_commit_sha) => {
                        if target_branch_name == seed_branch_name {
                            athena_core_control_service::store::authoring_context::initialize_canonical_authoring_context_remote_head(
                                    store.pool(),
                                    claimed_selection.selected_authoring_context_id,
                                    seed_commit_sha,
                                )
                                .await
                                .map_err(session_admission_error)?
                        } else {
                            seed_commit_sha.to_string()
                        }
                    }
                    None if target_branch_name != seed_branch_name => {
                        return Err(detail(
                            StatusCode::CONFLICT,
                            "New session branch has no exact seed commit.",
                        ));
                    }
                    None => {
                        let remote_head =
                            crate::workspaces_control::resolve_origin_branch_head_on_generation(
                                runtime,
                                waiters,
                                attachment.workspace_id,
                                compute_endpoint_id,
                                connection_generation,
                                target_branch_name,
                            )
                            .await?;
                        let published_head =
                            athena_core_control_service::store::authoring_context::initialize_canonical_authoring_context_remote_head(
                                store.pool(),
                                claimed_selection.selected_authoring_context_id,
                                &remote_head,
                            )
                            .await
                            .map_err(session_admission_error)?;
                        published_head
                    }
                }
            } else {
                let remote_head =
                    crate::workspaces_control::resolve_origin_branch_head_on_generation(
                        runtime,
                        waiters,
                        attachment.workspace_id,
                        compute_endpoint_id,
                        connection_generation,
                        target_branch_name,
                    )
                    .await?;
                let published_head =
                    athena_core_control_service::store::authoring_context::initialize_canonical_authoring_context_remote_head(
                        store.pool(),
                        claimed_selection.selected_authoring_context_id,
                        &remote_head,
                    )
                    .await
                    .map_err(session_admission_error)?;
                published_head
            };
        let target = initialization_target(
            attachment.workspace_id,
            claimed_selection.selected_authoring_context_id,
            claim.id,
            target_branch_name,
        );
        let materialization = crate::materialization_io::planned_materialization_fence(target)
            .map_err(|message| detail(StatusCode::CONFLICT, message))?;
        let request = crate::materialization_io::typed_ensure_request(materialization, &head_sha)
            .map_err(|message| detail(StatusCode::INTERNAL_SERVER_ERROR, message))?;
        Ok((claimed_selection, head_sha, request))
    }
    .await;
    let (selection, head_sha, request) = match initialization {
        Ok(initialization) => initialization,
        Err(error) => {
            attachment_store::fail_attachment_preparation_claim(
                store.pool(),
                claim,
                &error.failure,
            )
            .await
            .map_err(session_admission_error)?;
            return Err(error);
        }
    };
    let target_branch_name = selection.branch_name.as_str();
    let command_id = crate::endpoint_transport::endpoint_command_id(
        compute_endpoint_id,
        &format!(
            "session-attachment-initialize:{}:{}",
            claim.id, claim.claim_token
        ),
    );
    let command = crate::endpoint_transport::build_endpoint_command(
        command_id,
        connection_generation,
        std::time::Duration::from_secs(60),
        request,
    );
    let mut tx = store
        .pool()
        .begin()
        .await
        .map_err(athena_core_control_service::store::StoreError::from)
        .map_err(session_admission_error)?;
    // Command lock precedes the existing attachment/context/endpoint lock order.
    crate::endpoint_command_journal::lock_enqueue_tx(&mut tx, command_id)
        .await
        .map_err(athena_core_control_service::store::StoreError::from)
        .map_err(session_admission_error)?;
    let initialization_plan = match attachment_store::prepare_attachment_initialization_tx(
        &mut tx,
        command_id,
        claim,
        lab_id,
        attachment.workspace_id,
        selection.selection_version,
        authoring_placement_scope,
        compute_endpoint_id,
        durable_connection_generation,
        &target.endpoint.repository_mount_path,
        &target.endpoint.repository_remote_name,
        target_branch_name,
        &head_sha,
        chrono::Duration::minutes(2),
    )
    .await
    {
        Ok(plan) => plan,
        Err(error) => {
            tx.rollback()
                .await
                .map_err(athena_core_control_service::store::StoreError::from)
                .map_err(session_admission_error)?;
            let error = session_admission_error(error);
            attachment_store::fail_attachment_preparation_claim(
                store.pool(),
                claim,
                &error.failure,
            )
            .await
            .map_err(session_admission_error)?;
            return Err(error);
        }
    };
    if let Err(error) = crate::session_attachments::settlement::commit_command_intent(
        tx,
        compute_endpoint_id,
        &command,
    )
    .await
    {
        if error.failure.certainty == athena_core_control::FailureCertainty::Known {
            attachment_store::fail_attachment_preparation_claim(
                store.pool(),
                claim,
                &error.failure,
            )
            .await
            .map_err(session_admission_error)?;
        }
        return Err(error);
    }
    let response = match crate::endpoint_transport::endpoint_command_round_trip(
        runtime,
        waiters,
        compute_endpoint_id,
        connection_generation,
        command,
        std::time::Duration::from_secs(60),
        Some(&runtime.shutdown),
    )
    .await
    {
        Ok(response) => response,
        Err(crate::endpoint_transport::EndpointCommandRoundTripFailure::NotPersisted(message)) => {
            let error = crate::workspaces_control::endpoint_mutation_round_trip_failure_error(
                crate::endpoint_transport::EndpointCommandRoundTripFailure::NotPersisted(message),
            );
            attachment_store::abort_attachment_initialization(
                store.pool(),
                &initialization_plan,
                &error.failure,
            )
            .await
            .map_err(session_admission_error)?;
            return Err(error);
        }
        Err(error) => {
            // The stable command may already be accepted or running. Keep the
            // bounded claim until recovery observes its replayable result.
            return Err(
                crate::workspaces_control::endpoint_mutation_round_trip_failure_error(error),
            );
        }
    };
    crate::session_attachments::settlement::settle_initialization(
        store.pool(),
        &initialization_plan,
        response,
    )
    .await?;
    crate::discovery::schedule_discovery_refresh(
        crate::discovery::DiscoveryRefreshState {
            store: store.clone(),
            runtime: runtime.clone(),
            waiters: waiters.clone(),
        },
        selection.selected_authoring_context_id,
        compute_endpoint_id,
    );
    Ok(AttachmentInitializationOutcome::Initialized)
}

/// Create one ordinary lab-visible session. There is no root get-or-create or
/// parent lineage. Attachments are inserted in exact request order; repeated
/// repository selections remain distinct only when their selected authoring
/// contexts differ.
pub(super) async fn create_session(
    State(state): State<SessionsReadState>,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<SessionCreateBody>,
) -> Result<Response, ApplicationError> {
    let caller = browser_agent_caller(&state, &headers).await?;
    let crate::run_api::RunCaller::Human { user_id } = caller else {
        unreachable!("browser auth is human-only")
    };
    let session = state
        .application
        .create_session(
            &caller,
            crate::session_api::CreateSessionCommand {
                requested_lab_id: Some(lab_id),
                title: body.title,
                repos: body
                    .repos
                    .into_iter()
                    .map(|repo| crate::session_api::RequestedRepo {
                        canonical_ref: repo.canonical_ref,
                        branch_name: repo.branch_name,
                    })
                    .collect(),
                authoring_pool: None,
                visible: true,
                idempotency_key: body.idempotency_key,
            },
        )
        .await?;
    let row = reload_session_row(&state, session.id, user_id).await?;
    Ok((
        StatusCode::CREATED,
        Json(summary_payload(&state.store, &row, user_id, Some(true)).await?),
    )
        .into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prepare_initializes_hostless_selection_but_not_a_missing_preferred_binding() {
        assert_eq!(
            existing_initialization_outcome(None, Some(Uuid::new_v4())),
            Some(AttachmentInitializationOutcome::PreferredBindingUnavailable)
        );
        assert_eq!(existing_initialization_outcome(None, None), None);
        assert_eq!(
            released_root_initialization_outcome(true),
            Some(AttachmentInitializationOutcome::ReleasedRootUnavailable)
        );
        assert_eq!(released_root_initialization_outcome(false), None);
    }
}
