use crate::ApplicationError;
use athena_core_control_service::store::session_attachment_mutations::{
    AttachmentMutationClaim, AttachmentSelectionFence,
};

use super::*;
use athena_core_control_service::store::session_api_authority::SessionApiPrincipal;
use tokio_util::sync::CancellationToken;

mod preparation;
pub(super) use preparation::prepare_session;
pub(crate) use preparation::{
    prepare_hostless_tool_route, prepare_session_attachment_for_principal,
    prepare_session_attachment_for_user, prepare_session_attachments_for_user,
};

fn unresolved_placement_error(error: ApplicationError) -> ApplicationError {
    error.with_certainty(athena_core_control::FailureCertainty::Unknown)
}

#[derive(Debug, Clone, Copy)]
pub(super) enum PlacementSelectionFence<'a> {
    /// Explicit HTTP placement resolves the attachment's current selection.
    Current,
    /// Server-owned automatic placement must remain pinned to the selection
    /// snapshot that caused it.
    Snapshot {
        principal: &'a SessionApiPrincipal,
        selection: AttachmentSelectionFence<'a>,
        authoring_placement_scope:
            athena_core_control::authoring_placement::AuthoringPlacementScope,
    },
    /// Model-step placement retains the complete compiled routing fence.
    ModelStep(&'a athena_core_control::SessionAttachmentRoute),
}

fn durable_connection_generation(
    generation: athena_runtime_plane::ComputeEndpointConnectionGeneration,
) -> Result<i64, ApplicationError> {
    i64::try_from(generation.get()).map_err(|_| {
        app_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "compute endpoint connection generation exceeds the durable range".to_string(),
        )
    })
}

fn connected_target_generation(
    state: &CommandsState,
    lab_id: Uuid,
    workspace_id: Uuid,
    compute_endpoint_id: Uuid,
) -> Result<athena_runtime_plane::ComputeEndpointConnectionGeneration, ApplicationError> {
    state
        .runtime
        .endpoints
        .snapshot()
        .map_err(|_| {
            app_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "endpoint registry poisoned".to_string(),
            )
        })?
        .snapshot(compute_endpoint_id)
        .filter(|snapshot| {
            snapshot.lab_id == lab_id && snapshot.workspace_ids.contains(&workspace_id)
        })
        .map(|snapshot| snapshot.connection_generation)
        .ok_or_else(|| {
            app_error(
                StatusCode::CONFLICT,
                "Target compute endpoint is not connected to this repository.".to_string(),
            )
        })
}

fn connected_authoring_endpoint_generations(
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    workspace_id: Uuid,
) -> Result<Vec<(Uuid, i64)>, ApplicationError> {
    let registry = runtime.endpoints.snapshot().map_err(|_| {
        app_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "endpoint registry poisoned".to_string(),
        )
    })?;
    registry
        .connected_compute_endpoints_for_workspace(workspace_id)
        .into_iter()
        .filter_map(|compute_endpoint_id| {
            registry
                .snapshot(compute_endpoint_id)
                .filter(|snapshot| {
                    snapshot.lab_id == lab_id && snapshot.workspace_ids.contains(&workspace_id)
                })
                .map(|snapshot| (compute_endpoint_id, snapshot.connection_generation))
        })
        .map(|(compute_endpoint_id, generation)| {
            durable_connection_generation(generation)
                .map(|generation| (compute_endpoint_id, generation))
        })
        .collect()
}

pub(crate) async fn select_session_authoring_target(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    workspace_id: Uuid,
    authoring_context_id: Uuid,
    preferred_compute_endpoint_id: Option<Uuid>,
) -> Result<
    (
        athena_core_control::authoring_placement::AuthoringPlacementScope,
        Option<
            athena_core_control_service::store::session_authoring_placement::
                AuthoringPlacementTarget,
        >,
    ), ApplicationError,
>{
    let connected = connected_authoring_endpoint_generations(runtime, lab_id, workspace_id)?;
    athena_core_control_service::store::session_authoring_placement::
        select_authoring_placement_target(
            store.pool(),
            lab_id,
            session_id,
            user_id,
            workspace_id,
            authoring_context_id,
            preferred_compute_endpoint_id,
            &connected,
        )
        .await
        .map_err(store_error)
}

pub(super) fn adoption_request(
    plan: &store::AttachmentPlacementPlan,
) -> Result<athena_proto::runtime::endpoint::v1::endpoint_command::Payload, ApplicationError> {
    use athena_proto::runtime::endpoint::v1::{endpoint_command, AdoptManagedWorktreeCommand};
    Ok(endpoint_command::Payload::AdoptManagedWorktree(
        AdoptManagedWorktreeCommand {
            worktree_path: plan.target_materialized_path.clone().ok_or_else(|| {
                app_error(
                    StatusCode::CONFLICT,
                    "Adoption requires a pinned checkout path.".into(),
                )
            })?,
            materialization: Some(placement_materialization_fence(plan)?),
        },
    ))
}

async fn find_adoption_source(
    state: &CommandsState,
    lab_id: Uuid,
    selection: &store::AttachmentSelectionProjection,
    target_endpoint_id: Uuid,
    sources: &[store::ManagedWorktreeAdoptionSource],
) -> Result<Option<store::ManagedWorktreeAdoption>, ApplicationError> {
    let candidates = sources
        .iter()
        .filter(|source| source.compute_endpoint_id != target_endpoint_id)
        .collect::<Vec<_>>();
    if candidates.is_empty() {
        return Ok(None);
    }
    let Some(worktree_path) = discover_adoption_checkout(
        state,
        lab_id,
        selection.workspace_id,
        &selection.branch_name,
        target_endpoint_id,
    )
    .await?
    else {
        return Ok(None);
    };
    if candidates.len() != 1 {
        return Err(app_error(StatusCode::CONFLICT, "Automatic checkout continuity has ambiguous source bindings; use explicit adopt placement.".into()));
    }
    Ok(Some(store::ManagedWorktreeAdoption {
        source_binding_id: Some(candidates[0].binding_id),
        worktree_path,
    }))
}

async fn discover_adoption_checkout(
    state: &CommandsState,
    lab_id: Uuid,
    workspace_id: Uuid,
    branch_name: &str,
    target_endpoint_id: Uuid,
) -> Result<Option<String>, ApplicationError> {
    use athena_proto::runtime::endpoint::v1::{
        command_result, endpoint_command, FindManagedWorktreeCommand,
    };
    let generation = connected_target_generation(state, lab_id, workspace_id, target_endpoint_id)?;
    let response = crate::workspaces_control::endpoint_round_trip_outcome_on_generation_with_id(
        &state.runtime,
        &state.waiters,
        target_endpoint_id,
        generation,
        Uuid::new_v4(),
        endpoint_command::Payload::FindManagedWorktree(FindManagedWorktreeCommand {
            workspace_id: workspace_id.to_string(),
            branch_name: branch_name.to_owned(),
        }),
        std::time::Duration::from_secs(30),
    )
    .await
    .map_err(crate::workspaces_control::endpoint_read_round_trip_failure_error)?;
    match response.outcome {
        Some(command_result::Outcome::ManagedWorktreeFound(found)) => Ok(found.worktree_path),
        Some(command_result::Outcome::Failure(failure)) => {
            Err(ApplicationError::from_protocol_failure(
                failure,
                athena_core_control::FailureCertainty::Known,
            ))
        }
        _ => Err(app_error(
            StatusCode::BAD_GATEWAY,
            "Adoption probe returned an invalid response.".into(),
        )),
    }
}

async fn probe_adoption_sources<F, Fut, T>(
    endpoints: Vec<Uuid>,
    mut probe: F,
) -> Result<Option<(Uuid, T)>, ApplicationError>
where
    F: FnMut(Uuid) -> Fut + Send,
    Fut: std::future::Future<Output = Result<Option<T>, ApplicationError>> + Send,
{
    for endpoint in endpoints {
        if let Some(source) = probe(endpoint).await? {
            return Ok(Some((endpoint, source)));
        }
    }
    Ok(None)
}

fn ensure_request(
    plan: &store::AttachmentPlacementPlan,
) -> Result<athena_proto::runtime::endpoint::v1::endpoint_command::Payload, ApplicationError> {
    let published_head_sha = plan.published_head_sha.as_deref().ok_or_else(|| {
        app_error(
            StatusCode::CONFLICT,
            "Attachment branch has no published head to place.".to_string(),
        )
    })?;
    let fence = placement_materialization_fence(plan)?;
    crate::materialization_io::typed_ensure_request(fence, published_head_sha)
        .map_err(|message| app_error(StatusCode::INTERNAL_SERVER_ERROR, message.to_owned()))
}

fn status_request(
    plan: &store::AttachmentPlacementPlan,
) -> Result<athena_proto::runtime::endpoint::v1::endpoint_command::Payload, ApplicationError> {
    let fence = placement_materialization_fence(plan)?;
    let expected_path = plan.target_materialized_path.as_deref().ok_or_else(|| {
        app_error(
            StatusCode::CONFLICT,
            "Existing target binding has no exact materialized path.".to_string(),
        )
    })?;
    crate::materialization_io::typed_status_request(fence, expected_path)
        .map_err(|message| app_error(StatusCode::CONFLICT, message.to_owned()))
}

fn placement_materialization_fence(
    plan: &store::AttachmentPlacementPlan,
) -> Result<athena_proto::runtime::endpoint::v1::MaterializationFence, ApplicationError> {
    let target = exact_target(plan);
    if plan.target_materialization_binding_id.is_none() {
        return crate::materialization_io::planned_materialization_fence(target)
            .map_err(|message| app_error(StatusCode::CONFLICT, message));
    }
    // The prepare transaction already locked and validated this exact binding,
    // context, endpoint and branch. Construct from those facts without a second
    // pool checkout or a competing interpretation of the selected binding.
    Ok(athena_proto::runtime::endpoint::v1::MaterializationFence {
        workspace_id: target.workspace_id.to_string(),
        authoring_context_id: target.authoring_context_id.to_string(),
        context_materialization_binding_id: target.materialization_binding_id.to_string(),
        branch_name: target.branch_name.to_owned(),
    })
}

fn exact_target<'a>(
    plan: &'a store::AttachmentPlacementPlan,
) -> crate::materialization_io::ExactMaterializationTarget<'a> {
    crate::materialization_io::ExactMaterializationTarget {
        workspace_id: plan.workspace_id,
        repo_surface_kind: &plan.target_kind,
        authoring_context_id: plan.authoring_context_id,
        materialization_binding_id: plan
            .target_materialization_binding_id
            .unwrap_or(plan.intent_id),
        branch_name: &plan.branch_name,
        expected_worktree_path: plan.target_materialized_path.as_deref(),
    }
}

pub(super) enum PlacementObservationFailure {
    Definite(ApplicationError),
    Indeterminate(ApplicationError),
}

impl PlacementObservationFailure {
    pub(super) fn into_error(self) -> ApplicationError {
        match self {
            Self::Definite(response) | Self::Indeterminate(response) => response,
        }
    }

    pub(super) fn is_indeterminate(&self) -> bool {
        matches!(self, Self::Indeterminate(_))
    }
}

pub(super) fn placement_observation(
    payload: athena_proto::runtime::endpoint::v1::CommandResult,
    plan: &store::AttachmentPlacementPlan,
) -> Result<store::AttachmentPlacementObservation, PlacementObservationFailure> {
    let validation = if matches!(
        plan.strategy,
        store::AttachmentPlacementStrategy::Adopt
            | store::AttachmentPlacementStrategy::AdoptExisting
    ) {
        crate::materialization_io::validate_typed_status_response(payload, exact_target(plan))
    } else {
        let published_head_sha = plan.published_head_sha.as_deref().ok_or_else(|| {
            PlacementObservationFailure::Definite(app_error(
                StatusCode::CONFLICT,
                "Attachment branch has no published head to place.".to_owned(),
            ))
        })?;
        crate::materialization_io::validate_typed_ensure_response(
            payload,
            exact_target(plan),
            published_head_sha,
        )
    };
    let observation = validation.map_err(|error| {
        let indeterminate = error.is_indeterminate();
        let error = match error {
            crate::materialization_io::ExactMaterializationValidationError::Rejected {
                failure,
            } => failure
                .map(|failure| {
                    ApplicationError::from_protocol_failure(
                        failure,
                        athena_core_control::FailureCertainty::Unknown,
                    )
                })
                .unwrap_or_else(|| {
                    ApplicationError::outcome_unknown_from_status(
                        StatusCode::GATEWAY_TIMEOUT,
                        "Attachment placement failed.",
                    )
                })
                .with_http_status(if indeterminate {
                    StatusCode::GATEWAY_TIMEOUT
                } else {
                    StatusCode::CONFLICT
                }),
            crate::materialization_io::ExactMaterializationValidationError::WorktreeMissing {
                ..
            } => ApplicationError::known_from_status(
                StatusCode::CONFLICT,
                "Target binding does not match the pinned clean published placement.".to_string(),
            ),
            crate::materialization_io::ExactMaterializationValidationError::GeometryMismatch => {
                ApplicationError::outcome_unknown_from_status(
                    StatusCode::BAD_GATEWAY,
                    "Attachment placement returned an invalid materialization result.".to_string(),
                )
            }
        };
        let response = error;
        if indeterminate {
            PlacementObservationFailure::Indeterminate(response)
        } else {
            PlacementObservationFailure::Definite(response)
        }
    })?;
    Ok(store::AttachmentPlacementObservation {
        target_kind: plan.target_kind.clone(),
        authoring_context_id: plan.authoring_context_id,
        branch_name: plan.branch_name.clone(),
        head_sha: observation.head_sha,
        is_dirty: observation.is_dirty,
        materialized_path: observation.worktree_path,
    })
}

pub(super) fn reuse_existing_observation(
    payload: athena_proto::runtime::endpoint::v1::CommandResult,
    plan: &store::AttachmentPlacementPlan,
) -> Result<store::AttachmentPlacementObservation, ApplicationError> {
    let observation =
        crate::materialization_io::validate_typed_status_response(payload, exact_target(plan))
            .map_err(|_| {
                app_error(
                    StatusCode::CONFLICT,
                    "Existing target binding could not be proven on the current daemon generation."
                        .to_string(),
                )
            })?;
    Ok(store::AttachmentPlacementObservation {
        target_kind: plan.target_kind.clone(),
        authoring_context_id: plan.authoring_context_id,
        branch_name: plan.branch_name.clone(),
        head_sha: observation.head_sha,
        is_dirty: observation.is_dirty,
        materialized_path: observation.worktree_path,
    })
}

fn pinned_placement_reply(
    route: &athena_core_control::SessionAttachmentRoute,
    plan: &store::AttachmentPlacementPlan,
    materialization_binding_id: Uuid,
    worktree_path: &str,
) -> Json<Value> {
    Json(json!({
        "attachment_id": route.attachment_id,
        "authoring_context_id": route.authoring_context_id,
        "routed_selection_version": route.selection_version,
        "repo_id": route.repo_id,
        "branch_name": plan.branch_name,
        "published_head_sha": plan.published_head_sha,
        "placement_status": "placed",
        "placement_strategy": plan.strategy.as_str(),
        "materialization_binding_id": materialization_binding_id,
        "host_compute_endpoint_id": plan.target_compute_endpoint_id,
        "connection_generation": plan.target_connection_generation,
        "target_kind": plan.target_kind,
        "worktree_path": worktree_path,
    }))
}

async fn abort_plan(
    state: &CommandsState,
    plan: &store::AttachmentPlacementPlan,
    error: &ApplicationError,
) -> Result<(), ApplicationError> {
    store::abort_attachment_placement(state.store.pool(), plan, &error.failure)
        .await
        .map_err(store_error)
}

fn body_policy(strategy: AttachmentPlacementStrategyBody) -> store::AttachmentPlacementPolicy {
    match strategy {
        AttachmentPlacementStrategyBody::ReuseExisting => {
            store::AttachmentPlacementPolicy::ReuseExisting
        }
        AttachmentPlacementStrategyBody::Adopt => store::AttachmentPlacementPolicy::Adopt,
        AttachmentPlacementStrategyBody::Portable => store::AttachmentPlacementPolicy::Portable,
        AttachmentPlacementStrategyBody::PublishedHead => {
            store::AttachmentPlacementPolicy::PublishedHead
        }
    }
}

pub(super) async fn place_attachment(
    State(CommandsHttpState {
        auth,
        commands: state,
        ..
    }): State<CommandsHttpState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id, attachment_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<ComputeEndpointPlacementBody>,
) -> Result<Json<Value>, ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &auth, &headers).await?;
    let cancellation = CancellationToken::new();
    place_attachment_for_user(
        &state,
        lab_id,
        session_id,
        attachment_id,
        user.user_id,
        body.compute_endpoint_id,
        body_policy(body.strategy),
        PlacementSelectionFence::Current,
        &cancellation,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn place_attachment_for_user(
    state: &CommandsState,
    lab_id: Uuid,
    session_id: Uuid,
    attachment_id: Uuid,
    user_id: Uuid,
    compute_endpoint_id: Uuid,
    policy: store::AttachmentPlacementPolicy,
    selection_fence: PlacementSelectionFence<'_>,
    cancellation: &CancellationToken,
    adoption: Option<store::ManagedWorktreeAdoption>,
) -> Result<Json<Value>, ApplicationError> {
    athena_core_control_service::store::lab_access::require_lab_access(
        state.store.pool(),
        state.store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ManageAttachments,
    )
    .await
    .map_err(store_error)?;

    let claim = match selection_fence {
        PlacementSelectionFence::ModelStep(route) => {
            if route.attachment_id != attachment_id {
                return Err(app_error(
                    StatusCode::CONFLICT,
                    "Pinned placement route does not match the attachment.".to_string(),
                ));
            }
            athena_core_control_service::store::session_attachment_mutations::claim_visible_attachment_selection_mutation(
                state.store.pool(),
                state.store.authorization(),
                lab_id,
                session_id,
                user_id,
                attachment_id,
                route.authoring_context_id,
                route.selection_version,
                "attachment_placement",
                chrono::Duration::seconds(ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS),
            )
            .await
            .map_err(store_error)?
        }
        PlacementSelectionFence::Snapshot {
            principal,
            selection,
            ..
        } => {
            athena_core_control_service::store::session_attachment_mutations::claim_public_attachment_selection_mutation(
                state.store.pool(),
                state.store.authorization(),
                principal,
                session_id,
                attachment_id,
                selection,
                "attachment_placement",
                chrono::Duration::seconds(ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS),
            )
            .await
            .map_err(store_error)?
        }
        PlacementSelectionFence::Current => {
            claim_command_mutation(
                state,
                lab_id,
                session_id,
                user_id,
                attachment_id,
                "attachment_placement",
            )
            .await?
        }
    };
    if cancellation.is_cancelled() {
        let error = crate::tool_application::interrupted_error();
        fail_preparation_claim(state, claim, &error).await?;
        return Err(error);
    }

    if adoption.is_none() {
        refresh_placement_source(state, lab_id, claim, policy, selection_fence, cancellation)
            .await?;
    }
    execute_claimed_placement(
        state,
        lab_id,
        claim,
        compute_endpoint_id,
        policy,
        selection_fence,
        cancellation,
        adoption,
    )
    .await
}

async fn refresh_placement_source(
    state: &CommandsState,
    lab_id: Uuid,
    claim: AttachmentMutationClaim,
    policy: store::AttachmentPlacementPolicy,
    selection_fence: PlacementSelectionFence<'_>,
    cancellation: &CancellationToken,
) -> Result<(), ApplicationError> {
    let session_id = claim.session_id;
    let attachment_id = claim.attachment_id;
    let user_id = claim.user_id;
    let pinned_route = match selection_fence {
        PlacementSelectionFence::ModelStep(route) => Some(route),
        _ => None,
    };
    if matches!(
        policy,
        store::AttachmentPlacementPolicy::Automatic | store::AttachmentPlacementPolicy::Portable
    ) {
        // Availability retains the exact preferred binding even when it is
        // outside the selected destination pool or its observation is stale.
        let selection = match async {
            let mut tx = state.store.pool().begin().await?;
            let selection = store::resolve_attachment_availability_selection_tx(
                &mut tx,
                lab_id,
                session_id,
                user_id,
                attachment_id,
            )
            .await?;
            tx.commit().await?;
            Ok::<_, StoreError>(selection)
        }
        .await
        {
            Ok(Some(selection)) => selection,
            Ok(None) => {
                let error = app_error(
                    StatusCode::NOT_FOUND,
                    "Session attachment not found".to_string(),
                );
                fail_preparation_claim(state, claim, &error).await?;
                return Err(error);
            }
            Err(error) => {
                let error = store_error(error);
                fail_preparation_claim(state, claim, &error).await?;
                return Err(error);
            }
        };
        let preferred_is_live = match pinned_route {
            Some(route) => route.connection_generation.is_some(),
            None => selection.preferred_compute_endpoint_id.is_some_and(
                |preferred_compute_endpoint_id| {
                    connected_target_generation(
                        state,
                        lab_id,
                        selection.workspace_id,
                        preferred_compute_endpoint_id,
                    )
                    .is_ok()
                },
            ),
        };
        // Refresh live preferred bytes under the placement claim before the
        // store evaluates portability. Offline sources use durable observations.
        if preferred_is_live && selection.surface.materialization_binding_id.is_some() {
            let source_target = match pinned_route {
                Some(route) => {
                    let geometry = match (
                        route.materialization_binding_id,
                        route.compute_endpoint_id,
                        route.connection_generation,
                        route.target_kind.clone(),
                        route.worktree_path.clone(),
                    ) {
                        (
                            Some(materialization_binding_id),
                            Some(compute_endpoint_id),
                            Some(connection_generation),
                            Some(target_kind),
                            Some(worktree_path),
                        ) => PinnedBindingGeometry {
                            authoring_context_id: route.authoring_context_id,
                            materialization_binding_id,
                            compute_endpoint_id,
                            connection_generation,
                            target_kind,
                            worktree_path,
                        },
                        _ => {
                            let error = app_error(
                                StatusCode::CONFLICT,
                                "Pinned placement source has incomplete geometry.".to_string(),
                            );
                            fail_preparation_claim(state, claim, &error).await?;
                            return Err(error);
                        }
                    };
                    resolve_claimed_pinned_target(state.store.pool(), claim, &geometry).await
                }
                None => resolve_claimed_durable_preferred_target(state.store.pool(), claim).await,
            };
            let source_target = match source_target {
                Ok(target) => target,
                Err(error) => {
                    let error = store_error(error);
                    fail_preparation_claim(state, claim, &error).await?;
                    return Err(error);
                }
            };
            let observation = observe_claimed_attachment_mutation(
                &state.store,
                &state.runtime,
                &state.waiters,
                &source_target,
                Some(cancellation),
            )
            .await;
            if let Err(error) = observation {
                fail_preparation_claim(state, claim, &error).await?;
                return Err(error);
            }
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn execute_claimed_placement(
    state: &CommandsState,
    lab_id: Uuid,
    claim: AttachmentMutationClaim,
    compute_endpoint_id: Uuid,
    policy: store::AttachmentPlacementPolicy,
    selection_fence: PlacementSelectionFence<'_>,
    cancellation: &CancellationToken,
    adoption: Option<store::ManagedWorktreeAdoption>,
) -> Result<Json<Value>, ApplicationError> {
    let session_id = claim.session_id;
    let attachment_id = claim.attachment_id;
    let user_id = claim.user_id;
    let pinned_route = match selection_fence {
        PlacementSelectionFence::ModelStep(route) => Some(route),
        PlacementSelectionFence::Current | PlacementSelectionFence::Snapshot { .. } => None,
    };
    let expected_selection_version = match selection_fence {
        PlacementSelectionFence::Current => None,
        PlacementSelectionFence::Snapshot { selection, .. } => Some(selection.version()),
        PlacementSelectionFence::ModelStep(route) => Some(route.selection_version),
    };
    let expected_authoring_placement_scope = match selection_fence {
        PlacementSelectionFence::Snapshot {
            authoring_placement_scope,
            ..
        } => Some(authoring_placement_scope),
        PlacementSelectionFence::Current | PlacementSelectionFence::ModelStep(_) => None,
    };
    if cancellation.is_cancelled() {
        let error = crate::tool_application::interrupted_error();
        fail_preparation_claim(state, claim, &error).await?;
        return Err(error);
    }

    let access =
        match store::resolve_access_target(state.store.pool(), session_id, user_id, attachment_id)
            .await
        {
            Ok(Some(access)) if access.lab_id == lab_id => access,
            Ok(_) => {
                let error = app_error(
                    StatusCode::NOT_FOUND,
                    "Session attachment not found".to_string(),
                );
                fail_preparation_claim(state, claim, &error).await?;
                return Err(error);
            }
            Err(error) => {
                let error = store_error(error);
                fail_preparation_claim(state, claim, &error).await?;
                return Err(error);
            }
        };
    let target_generation = match connected_target_generation(
        state,
        lab_id,
        access.workspace_id,
        compute_endpoint_id,
    ) {
        Ok(generation) => generation,
        Err(error) => {
            fail_preparation_claim(state, claim, &error).await?;
            return Err(error);
        }
    };
    let target_generation_durable = match durable_connection_generation(target_generation) {
        Ok(generation) => generation,
        Err(error) => {
            fail_preparation_claim(state, claim, &error).await?;
            return Err(error);
        }
    };
    let command_id = Uuid::new_v4();
    let prepared = async {
        let adoption = if policy == store::AttachmentPlacementPolicy::Adopt {
            let selection = store::resolve_attachment_selection(state.store.pool(), lab_id, session_id, user_id, attachment_id)
                .await.map_err(store_error)?.ok_or_else(|| app_error(StatusCode::NOT_FOUND, "Session attachment not found".into()))?;
            if selection.selected_authoring_context_id != claim.authoring_context_id {
                return Err(app_error(StatusCode::CONFLICT, "Attachment selection changed before adoption.".into()));
            }
            let (_, eligible) = athena_core_control_service::store::session_authoring_placement::eligible_authoring_endpoint_mounts(
                state.store.pool(), lab_id, session_id, user_id, &[access.workspace_id],
            ).await.map_err(store_error)?;
            if !eligible.iter().any(|endpoint| endpoint.compute_endpoint_id == compute_endpoint_id) {
                return Err(app_error(StatusCode::CONFLICT, "Adoption target is not eligible for this attachment.".into()));
            }
            let worktree_path = discover_adoption_checkout(
                state,
                lab_id,
                access.workspace_id,
                &selection.branch_name,
                compute_endpoint_id,
            )
            .await?
            .ok_or_else(|| {
                app_error(
                    StatusCode::CONFLICT,
                    "No matching destination checkout; adopt never creates a checkout.".into(),
                )
            })?;
            Some(store::ManagedWorktreeAdoption {
                source_binding_id: None,
                worktree_path,
            })
        } else {
            adoption
        };
        let mut tx = state
            .store
            .pool()
            .begin()
            .await
            .map_err(StoreError::from)
            .map_err(store_error)?;
        crate::endpoint_command_journal::lock_enqueue_tx(&mut tx, command_id)
            .await
            .map_err(StoreError::from)
            .map_err(store_error)?;
        let plan = store::prepare_attachment_placement_tx(
            &mut tx,
            command_id,
            claim,
            compute_endpoint_id,
            target_generation_durable,
            policy,
            chrono::Duration::seconds(ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS),
            expected_selection_version,
            expected_authoring_placement_scope,
            adoption,
        )
        .await
        .map_err(store_error)?;
        if pinned_route.is_some_and(|route| {
            route.authoring_context_id != plan.authoring_context_id
                || route.branch_name != plan.branch_name
                || (policy != store::AttachmentPlacementPolicy::Adopt
                    && route.published_head_sha != plan.published_head_sha)
        }) {
            return Err(app_error(
                StatusCode::CONFLICT,
                "Pinned placement source changed before execution.".to_string(),
            ));
        }
        if cancellation.is_cancelled() {
            return Err(crate::tool_application::interrupted_error());
        }

        let request = if matches!(
            plan.strategy,
            store::AttachmentPlacementStrategy::Adopt
                | store::AttachmentPlacementStrategy::AdoptExisting
        ) {
            Some(adoption_request(&plan)?)
        } else if plan.requires_ensure {
            Some(ensure_request(&plan)?)
        } else if plan.strategy == store::AttachmentPlacementStrategy::ReuseExisting {
            Some(status_request(&plan)?)
        } else {
            None
        };
        let command = request.map(|request| {
            crate::endpoint_transport::build_endpoint_command(
                command_id,
                target_generation,
                std::time::Duration::from_secs(30),
                request,
            )
        });
        if cancellation.is_cancelled() {
            return Err(crate::tool_application::interrupted_error());
        }
        if let Some(command) = &command {
            super::settlement::commit_command_intent(tx, plan.target_compute_endpoint_id, command)
                .await?;
        } else {
            tx.commit()
                .await
                .map_err(StoreError::from)
                .map_err(store_error)
                .map_err(unresolved_placement_error)?;
        }
        Ok::<_, ApplicationError>((plan, command))
    }
    .await;
    let (plan, command) = match prepared {
        Ok(prepared) => prepared,
        Err(error) => {
            if error.failure.certainty == athena_core_control::FailureCertainty::Known {
                fail_preparation_claim(state, claim, &error).await?;
            }
            return Err(error);
        }
    };
    let response = if let Some(command) = command {
        let is_ensure = plan.requires_ensure;
        let round_trip = crate::endpoint_transport::endpoint_command_round_trip(
            &state.runtime,
            &state.waiters,
            plan.target_compute_endpoint_id,
            target_generation,
            command,
            std::time::Duration::from_secs(30),
            Some(&state.runtime.shutdown),
        );
        tokio::pin!(round_trip);
        let response = if is_ensure {
            round_trip.await
        } else {
            tokio::select! {
                _ = cancellation.cancelled() => {
                    let error = crate::tool_application::interrupted_error();
                    abort_plan(state, &plan, &error).await?;
                    return Err(error);
                }
                response = &mut round_trip => response,
            }
        };
        let response = match response {
            Ok(response) => response,
            Err(crate::endpoint_transport::EndpointCommandRoundTripFailure::NotPersisted(
                message,
            )) => {
                let failure =
                    crate::endpoint_transport::EndpointCommandRoundTripFailure::NotPersisted(
                        message,
                    );
                let error = if is_ensure {
                    crate::workspaces_control::endpoint_mutation_round_trip_failure_error(failure)
                } else {
                    crate::workspaces_control::endpoint_read_round_trip_failure_error(failure)
                };
                abort_plan(state, &plan, &error).await?;
                return Err(error);
            }
            Err(error) => {
                let error = if is_ensure {
                    crate::workspaces_control::endpoint_mutation_round_trip_failure_error(error)
                } else {
                    crate::workspaces_control::endpoint_read_round_trip_failure_error(error)
                };
                return Err(error);
            }
        };
        Some(response)
    } else {
        None
    };
    if cancellation.is_cancelled() && !plan.requires_ensure {
        let error = crate::tool_application::interrupted_error();
        abort_plan(state, &plan, &error).await?;
        return Err(error);
    }
    let settled = super::settlement::settle_placement(state.store.pool(), &plan, response).await?;
    let materialization_binding_id = settled.binding_id;
    let placed_worktree_path = settled.materialized_path;
    crate::discovery::schedule_discovery_refresh(
        crate::discovery::DiscoveryRefreshState {
            store: state.store.clone(),
            runtime: state.runtime.clone(),
            waiters: state.waiters.clone(),
        },
        plan.authoring_context_id,
        plan.target_compute_endpoint_id,
    );
    match pinned_route {
        Some(route) => Ok(pinned_placement_reply(
            route,
            &plan,
            materialization_binding_id,
            &placed_worktree_path,
        )),
        None => command_reply(state, attachment_id, user_id)
            .await
            .map_err(unresolved_placement_error),
    }
}

async fn fail_preparation_claim(
    state: &CommandsState,
    claim: AttachmentMutationClaim,
    error: &ApplicationError,
) -> Result<(), ApplicationError> {
    store::fail_attachment_preparation_claim(state.store.pool(), claim, &error.failure)
        .await
        .map_err(store_error)
}

#[cfg(test)]
mod tests;
