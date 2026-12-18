use crate::ApplicationError;

use super::*;
use athena_proto::runtime::endpoint::v1::{
    command_result, endpoint_command, CommandResult, ExecuteRepositoryToolCommand,
    GitCommitCommand, MaterializationFence,
};
use std::collections::BTreeSet;
use tokio_util::sync::CancellationToken;

mod commit;

const APPLY_PATCH_TOOL_NAME: &str = "apply_patch";
const APPLY_PATCH_REQUEST_TIMEOUT_SECONDS: u64 = 120;

fn unresolved_repository_mutation_error(error: ApplicationError) -> ApplicationError {
    error.with_certainty(athena_core_control::FailureCertainty::Unknown)
}

fn materialization_fence(
    workspace_id: Uuid,
    surface: &store::AttachmentRuntimeSurface,
) -> Result<MaterializationFence, ApplicationError> {
    let materialization_binding_id = surface.materialization_binding_id.ok_or_else(|| {
        app_error(
            StatusCode::CONFLICT,
            "Session attachment has no materialization binding.".to_owned(),
        )
    })?;
    let branch_name = surface
        .branch_name
        .as_deref()
        .map(str::trim)
        .filter(|branch| !branch.is_empty())
        .ok_or_else(|| {
            app_error(
                StatusCode::CONFLICT,
                "Session attachment has no selected branch.".to_owned(),
            )
        })?;
    Ok(MaterializationFence {
        workspace_id: workspace_id.to_string(),
        authoring_context_id: surface.authoring_context_id.to_string(),
        context_materialization_binding_id: materialization_binding_id.to_string(),
        branch_name: branch_name.to_owned(),
    })
}

fn apply_patch_request(
    workspace_id: Uuid,
    surface: &store::AttachmentRuntimeSurface,
    patch: String,
    workdir: Option<String>,
) -> Result<(endpoint_command::Payload, MaterializationFence), ApplicationError> {
    let mut parameters = Map::new();
    parameters.insert("patch_text".to_owned(), Value::String(patch));
    let prepared =
        materialization_tool_parameters_decision(MaterializationToolParametersSelection {
            tool_name: APPLY_PATCH_TOOL_NAME.to_owned(),
            parameters,
            workdir: workdir.unwrap_or_else(|| ".".to_owned()),
        });
    let materialization = materialization_fence(workspace_id, surface)?;
    let parameters = crate::endpoint_transport::encode_json_document(
        &Value::Object(prepared.parameters),
        crate::endpoint_transport::REPOSITORY_TOOL_DOCUMENT_CODEC,
    )
    .map_err(|error| {
        app_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Repository tool input could not be encoded: {error}"),
        )
    })?;
    Ok((
        endpoint_command::Payload::ExecuteRepositoryTool(ExecuteRepositoryToolCommand {
            materialization: Some(materialization.clone()),
            tool_name: APPLY_PATCH_TOOL_NAME.to_owned(),
            parameters: Some(parameters),
        }),
        materialization,
    ))
}

#[derive(Debug)]
enum RepositoryToolResultError {
    Failure(athena_proto::common::v1::Failure),
    Invalid(String),
}

enum RepositoryToolRoundTripFailure {
    NotPersisted(String),
    Application(ApplicationError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RepositoryMutationFailureDisposition {
    ConfirmedFailure,
    OutcomeUnknown,
}

fn repository_mutation_failure_disposition(
    failure: &athena_proto::common::v1::Failure,
) -> RepositoryMutationFailureDisposition {
    if crate::endpoint_transport::failure_outcome_is_unknown(failure) {
        RepositoryMutationFailureDisposition::OutcomeUnknown
    } else {
        RepositoryMutationFailureDisposition::ConfirmedFailure
    }
}

fn commit_outcome_unknown_error(
    status: StatusCode,
    cause: impl std::fmt::Display,
) -> ApplicationError {
    ApplicationError::outcome_unknown(
        athena_core_control::FailureKind::Unavailable,
        "git_commit_outcome_unknown",
        format!(
            "Git commit outcome is unknown. Cause: {cause}\n\
             The attachment remains fenced against repository \
             mutations for up to {ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS} seconds from \
             mutation-claim acquisition."
        ),
    )
    .retryable(true)
    .with_http_status(status)
}

fn apply_patch_result(
    result: CommandResult,
    expected_materialization: &MaterializationFence,
) -> Result<Value, RepositoryToolResultError> {
    match result.outcome {
        Some(command_result::Outcome::RepositoryTool(result))
            if result.tool_name == APPLY_PATCH_TOOL_NAME
                && result.materialization.as_ref() == Some(expected_materialization) =>
        {
            crate::endpoint_transport::decode_json_document(
                result.content.as_ref(),
                crate::endpoint_transport::REPOSITORY_TOOL_DOCUMENT_CODEC,
            )
            .map_err(|error| RepositoryToolResultError::Invalid(error.to_string()))
        }
        Some(command_result::Outcome::Failure(failure)) => {
            Err(RepositoryToolResultError::Failure(failure))
        }
        _ => Err(RepositoryToolResultError::Invalid(
            "Endpoint returned a repository-tool result for different materialization geometry."
                .to_owned(),
        )),
    }
}

#[derive(sqlx::FromRow)]
struct SessionComputeEndpointRow {
    id: Uuid,
    compute_pool_id: Uuid,
    compute_pool_scope: String,
    compute_pool_name: String,
    compute_identity_id: Option<Uuid>,
    enrolled_by_user_id: Option<Uuid>,
    name: String,
    machine_id: String,
    status: String,
    telemetry_json: Value,
}

#[derive(sqlx::FromRow)]
struct SessionEndpointRepositoryMountRow {
    workspace_id: Uuid,
    workspace_name: String,
    repo_url: Option<String>,
    local_path: String,
    canonical_remote_name: String,
    authoring_context_id: Option<Uuid>,
    current_branch: Option<String>,
    last_commit_sha: Option<String>,
    is_dirty: bool,
}

pub(super) async fn list_session_daemons(
    State(CommandsHttpState {
        auth,
        commands: state,
        ..
    }): State<CommandsHttpState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id)): crate::ApiPath<(Uuid, Uuid)>,
) -> Result<Json<Value>, ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &auth, &headers).await?;
    list_session_daemons_for_user(
        &state.store,
        &state.runtime,
        lab_id,
        session_id,
        user.user_id,
    )
    .await
    .map(Json)
}

pub(crate) async fn list_session_daemons_for_user(
    application_store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<Value, ApplicationError> {
    let (document, _) = session_daemon_page_for_user(
        application_store,
        runtime,
        lab_id,
        session_id,
        user_id,
        0,
        None,
    )
    .await?;
    serde_json::to_value(document)
        .map_err(|error| ApplicationError::known_internal(error.to_string()))
}

#[derive(serde::Serialize)]
pub(crate) struct SessionDaemonDocument {
    pub authoring_compute_pool_id: Option<Uuid>,
    pub authoring_pool_version: i32,
    pub compute_endpoints: Vec<Value>,
}

pub(crate) async fn session_daemon_page_for_user(
    application_store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    offset: i64,
    limit: Option<i64>,
) -> Result<(SessionDaemonDocument, usize), ApplicationError> {
    require_attachment_read_role(application_store, lab_id, user_id).await?;
    if store::visible_session(application_store.pool(), lab_id, session_id, user_id, false)
        .await
        .map_err(store_error)?
        .is_none()
    {
        return Err(app_error(
            StatusCode::NOT_FOUND,
            "Session not found".to_string(),
        ));
    }
    let attachments =
        store::list_session_attachments(application_store.pool(), session_id, user_id)
            .await
            .map_err(store_error)?;
    let workspace_ids = attachments
        .iter()
        .map(|attachment| attachment.workspace_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let (scope, eligible_mounts) =
        athena_core_control_service::store::session_authoring_placement::
            eligible_authoring_endpoint_mounts(
                application_store.pool(),
                lab_id,
                session_id,
                user_id,
                &workspace_ids,
            )
            .await
            .map_err(store_error)?;
    let eligible_compute_endpoint_generations = eligible_mounts
        .into_iter()
        .map(|endpoint| (endpoint.compute_endpoint_id, endpoint.connection_generation))
        .collect::<std::collections::BTreeMap<_, _>>();
    let connected_compute_endpoint_ids = {
        let registry = runtime.endpoints.snapshot().map_err(|_| {
            app_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "endpoint registry poisoned".to_string(),
            )
        })?;
        registry
            .connected_compute_endpoints_for_lab(lab_id)
            .into_iter()
            .filter(|endpoint_id| {
                let Some(expected_generation) =
                    eligible_compute_endpoint_generations.get(endpoint_id)
                else {
                    return false;
                };
                registry
                    .connection_generation(*endpoint_id)
                    .and_then(|generation| i64::try_from(generation.get()).ok())
                    == Some(*expected_generation)
            })
            .collect::<Vec<_>>()
    };
    let total = connected_compute_endpoint_ids.len();
    let compute_endpoints = sqlx::query_as!(
        SessionComputeEndpointRow,
        "SELECT endpoint.id, endpoint.compute_pool_id, \
                pool.scope AS compute_pool_scope, pool.name AS compute_pool_name, \
                endpoint.compute_identity_id, \
                endpoint.enrolled_by_user_id, \
                endpoint.name, endpoint.machine_id, endpoint.status, endpoint.telemetry_json \
         FROM compute_endpoints endpoint \
         JOIN compute_pools pool ON pool.id = endpoint.compute_pool_id \
         WHERE endpoint.id = ANY($1) AND pool.lab_id = $2 \
         ORDER BY endpoint.name COLLATE \"C\" ASC, endpoint.id ASC LIMIT $3 OFFSET $4",
        &connected_compute_endpoint_ids,
        lab_id,
        limit,
        offset
    )
    .fetch_all(application_store.pool())
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;

    let visible_identities =
        athena_core_control_service::store::compute_identities::list_compute_identities(
            application_store.pool(),
            application_store.authorization(),
            lab_id,
            user_id,
            false,
        )
        .await
        .map_err(store_error)?
        .identities
        .into_iter()
        .map(|result| (result.identity.id, result.identity.name))
        .collect::<std::collections::BTreeMap<_, _>>();
    let mut payloads = Vec::with_capacity(compute_endpoints.len());
    for compute_endpoint in compute_endpoints {
        let repository_mounts = sqlx::query_as!(
            SessionEndpointRepositoryMountRow,
            "SELECT mount.workspace_id, workspace.name AS workspace_name, workspace.repo_url, \
                    mount.local_path, mount.canonical_remote_name, \
                    binding.authoring_context_id AS \"authoring_context_id?\", \
                    context.branch_name AS \"current_branch?\", \
                    observation.observed_head_sha AS last_commit_sha, \
                    COALESCE(observation.observed_is_dirty, false) AS \"is_dirty!\" \
             FROM compute_endpoint_repository_mounts mount \
             JOIN workspaces workspace ON workspace.id = mount.workspace_id \
             JOIN compute_endpoints endpoint ON endpoint.id = mount.compute_endpoint_id \
             LEFT JOIN context_materialization_bindings binding \
               ON binding.compute_endpoint_id = mount.compute_endpoint_id \
              AND binding.workspace_id = mount.workspace_id \
              AND binding.binding_kind = 'repository_root' \
              AND binding.binding_state = 'active' AND binding.released_at IS NULL \
             LEFT JOIN authoring_contexts context \
               ON context.id = binding.authoring_context_id \
             LEFT JOIN context_materialization_observations observation \
               ON observation.materialization_binding_id = binding.id \
              AND observation.authoring_context_id = binding.authoring_context_id \
              AND observation.connection_generation = endpoint.connection_generation \
             WHERE mount.compute_endpoint_id = $1 \
               AND mount.workspace_id = ANY($2) \
             ORDER BY lower(workspace.name), mount.workspace_id",
            compute_endpoint.id,
            &workspace_ids
        )
        .fetch_all(application_store.pool())
        .await
        .map_err(|error| store_error(StoreError::from(error)))?;
        let repository_mounts: Vec<Value> = repository_mounts
            .into_iter()
            .map(|binding| {
                json!({
                    "workspace_id": binding.workspace_id,
                    "workspace_name": binding.workspace_name,
                    "repo_url": binding.repo_url,
                    "local_path": binding.local_path,
                    "canonical_remote_name": binding.canonical_remote_name,
                    "authoring_context_id": binding.authoring_context_id,
                    "current_branch": binding.current_branch,
                    "last_commit_sha": binding.last_commit_sha,
                    "is_dirty": binding.is_dirty,
                })
            })
            .collect();
        let mut mounted = Vec::new();
        for attachment in &attachments {
            let surface = store::resolve_attachment_runtime_surface(
                application_store.pool(),
                attachment.id,
                user_id,
            )
            .await
            .map_err(store_error)?;
            if surface
                .as_ref()
                .and_then(|value| value.host_compute_endpoint_id)
                != Some(compute_endpoint.id)
            {
                continue;
            }
            if let Some(projection) = store::attachment_projection_payload(
                application_store.pool(),
                attachment.id,
                user_id,
            )
            .await
            .map_err(store_error)?
            {
                mounted.push(projection);
            }
        }
        payloads.push(json!({
            "compute_endpoint_id": compute_endpoint.id,
            "compute_pool": {
                "compute_pool_id": compute_endpoint.compute_pool_id,
                "scope": compute_endpoint.compute_pool_scope,
                "name": compute_endpoint.compute_pool_name,
            },
            "compute_identity_id": compute_endpoint.compute_identity_id.filter(|id| visible_identities.contains_key(id)),
            "compute_identity_name": compute_endpoint.compute_identity_id.and_then(|id| visible_identities.get(&id)),
            "enrolled_by_user_id": compute_endpoint.enrolled_by_user_id,
            "name": compute_endpoint.name,
            "machine_id": compute_endpoint.machine_id,
            "status": compute_endpoint.status,
            "repository_mounts": repository_mounts,
            "mounted_session_attachments": mounted,
            "telemetry": compute_endpoint.telemetry_json,
        }));
    }
    Ok((
        SessionDaemonDocument {
            authoring_compute_pool_id: scope.selected_compute_pool_id,
            authoring_pool_version: scope.version,
            compute_endpoints: payloads,
        },
        total,
    ))
}

/// Apply a patch through the session tool's exact compiled attachment route.
/// The route pins attachment identity, AuthoringContext, worktree, endpoint,
/// and endpoint generation across the durable mutation claim and daemon call.
pub(crate) async fn apply_attachment_patch_for_user(
    application: &AttachmentRepoApplication,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    route: &athena_core_control::SessionAttachmentRoute,
    patch: String,
    workdir: Option<String>,
    cancellation: &CancellationToken,
) -> Result<Value, ApplicationError> {
    require_attachment_mutation_role(&application.store, lab_id, user_id).await?;
    let attachment_id = route.attachment_id;
    let target =
        store::resolve_access_target(application.store.pool(), session_id, user_id, attachment_id)
            .await
            .map_err(store_error)?
            .ok_or_else(|| {
                app_error(
                    StatusCode::NOT_FOUND,
                    "Session attachment not found".to_string(),
                )
            })?;
    if target.lab_id != lab_id {
        return Err(app_error(
            StatusCode::NOT_FOUND,
            "Session attachment not found".to_string(),
        ));
    }
    let binding_id = route.materialization_binding_id.ok_or_else(|| {
        app_error(
            StatusCode::CONFLICT,
            "Pinned tool route has no materialization binding.".to_string(),
        )
    })?;
    let surface = store::resolve_authoring_context_binding_surface(
        application.store.pool(),
        attachment_id,
        user_id,
        route.authoring_context_id,
        binding_id,
    )
    .await
    .map_err(store_error)?
    .ok_or_else(|| {
        app_error(
            StatusCode::CONFLICT,
            "Pinned attachment binding is no longer available.".to_string(),
        )
    })?;
    let compute_endpoint_id = route.compute_endpoint_id.ok_or_else(|| {
        app_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Pinned tool route has no host compute endpoint.".to_string(),
        )
    })?;
    let generation = route.connection_generation.ok_or_else(|| {
        app_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Pinned tool route has no connection generation.".to_string(),
        )
    })?;
    if surface.materialization_binding_id != Some(binding_id)
        || surface.host_compute_endpoint_id != Some(compute_endpoint_id)
        || surface.connection_generation != Some(generation)
        || route.target_kind.as_deref() != Some(surface.target_kind)
        || route.worktree_path.as_deref() != surface.worktree_path.as_deref()
    {
        return Err(app_error(
            StatusCode::CONFLICT,
            "Pinned attachment materialization changed before tool execution.".to_string(),
        ));
    }
    let route_connection_generation = u64::try_from(generation)
        .map_err(|_| {
            app_error(
                StatusCode::CONFLICT,
                "Pinned tool route has an invalid connection generation.".to_string(),
            )
        })
        .and_then(|generation| {
            athena_runtime_plane::ComputeEndpointConnectionGeneration::new(generation)
                .map_err(|error| app_error(StatusCode::CONFLICT, error.to_string()))
        })?;
    let request_timeout = APPLY_PATCH_REQUEST_TIMEOUT_SECONDS;
    // Acquire the durable fence only after validating the pinned route. Known
    // pre-dispatch and daemon failures release it; indeterminate durable
    // dispatch outcomes retain the bounded lease.
    let mutation_claim = athena_core_control_service::store::session_attachment_mutations::claim_visible_attachment_binding_mutation(
        application.store.pool(),
        application.store.authorization(),
        lab_id,
        session_id,
        user_id,
        attachment_id,
        route.authoring_context_id,
        route.materialization_binding_id.expect("validated pinned binding"),
        APPLY_PATCH_TOOL_NAME,
        chrono::Duration::seconds(
            i64::try_from(request_timeout.saturating_add(60)).unwrap_or(i64::MAX),
        ),
    )
    .await
    .map_err(store_error)?;
    abandon_claim_if_interrupted(application.store.pool(), mutation_claim, cancellation).await?;
    let claimed_mutation_target = match resolve_claimed_pinned_target(
        application.store.pool(),
        mutation_claim,
        &PinnedBindingGeometry {
            authoring_context_id: route.authoring_context_id,
            materialization_binding_id: route
                .materialization_binding_id
                .expect("validated pinned binding"),
            compute_endpoint_id: route
                .compute_endpoint_id
                .expect("validated pinned endpoint"),
            connection_generation: generation,
            target_kind: route
                .target_kind
                .clone()
                .expect("validated pinned target kind"),
            worktree_path: route
                .worktree_path
                .clone()
                .expect("validated pinned worktree path"),
        },
    )
    .await
    .map_err(store_error)
    {
        Ok(target) => target,
        Err(error) => {
            athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                application.store.pool(), mutation_claim, false,
            )
            .await
            .map_err(store_error)?;
            return Err(error);
        }
    };
    if target.attachment_id != claimed_mutation_target.access.attachment_id
        || target.session_id != claimed_mutation_target.access.session_id
        || target.workspace_id != claimed_mutation_target.access.workspace_id
        || surface.target_kind != claimed_mutation_target.surface.target_kind
        || surface.authoring_context_id != claimed_mutation_target.surface.authoring_context_id
        || surface.materialization_binding_id
            != claimed_mutation_target.surface.materialization_binding_id
        || surface.worktree_path != claimed_mutation_target.surface.worktree_path
        || compute_endpoint_id != claimed_mutation_target.compute_endpoint_id
    {
        athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
            application.store.pool(), mutation_claim, false,
        )
        .await
        .map_err(store_error)?;
        return Err(app_error(
            StatusCode::CONFLICT,
            "Session attachment placement changed; retry the operation.".to_string(),
        ));
    }
    let compute_endpoint_id = claimed_mutation_target.compute_endpoint_id;
    let request = apply_patch_request(
        claimed_mutation_target.access.workspace_id,
        &claimed_mutation_target.surface,
        patch,
        workdir,
    );
    let (request_payload, expected_materialization) = match request {
        Ok(request) => request,
        Err(error) => {
            athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                application.store.pool(), mutation_claim, false,
            )
            .await
            .map_err(store_error)?;
            return Err(error);
        }
    };
    let request_timeout = std::time::Duration::from_secs(request_timeout);
    let command_id = crate::endpoint_transport::endpoint_command_id(
        compute_endpoint_id,
        &format!(
            "attachment-tool:{}:{}:{APPLY_PATCH_TOOL_NAME}",
            mutation_claim.id, mutation_claim.claim_token
        ),
    );
    abandon_claim_if_interrupted(application.store.pool(), mutation_claim, cancellation).await?;
    let round_trip = async {
        crate::workspaces_control::endpoint_round_trip_outcome_on_generation_with_id(
            &application.runtime,
            &application.waiters,
            compute_endpoint_id,
            route_connection_generation,
            command_id,
            request_payload,
            request_timeout,
        )
        .await
        .map_err(|failure| match failure {
            crate::endpoint_transport::EndpointCommandRoundTripFailure::NotPersisted(message) => {
                RepositoryToolRoundTripFailure::NotPersisted(message)
            }
            failure => RepositoryToolRoundTripFailure::Application(
                crate::workspaces_control::endpoint_mutation_round_trip_failure_error(failure),
            ),
        })
    };
    tokio::pin!(round_trip);
    let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(30));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    heartbeat.tick().await;
    let result = loop {
        tokio::select! {
            result = &mut round_trip => break result,
            _ = heartbeat.tick() => {
                if let Err(error) = athena_core_control_service::store::session_attachment_mutations::renew_attachment_mutation_claim(
                    application.store.pool(),
                    mutation_claim,
                    chrono::Duration::seconds(90),
                ).await {
                    // The original lease covers the full bounded daemon timeout.
                    // A transient renewal failure therefore does not abandon the
                    // durable fence while the operation is still in flight.
                    tracing::warn!(%error, claim_id = %mutation_claim.id, %attachment_id, "attachment mutation claim heartbeat failed");
                }
            }
        }
    };
    let result = match result {
        Ok(result) => result,
        // The command never crossed the durable dispatch boundary, so no
        // mutation can be in flight and the exact claim is safe to release.
        Err(RepositoryToolRoundTripFailure::NotPersisted(message)) => {
            athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                application.store.pool(),
                mutation_claim,
                false,
            )
            .await
            .map_err(store_error)?;
            return Err(
                crate::workspaces_control::endpoint_mutation_round_trip_failure_error(
                    crate::endpoint_transport::EndpointCommandRoundTripFailure::NotPersisted(
                        message,
                    ),
                ),
            );
        }
        // A timeout or indeterminate disconnect may have happened after
        // durable dispatch. Keep the bounded claim live so later mutations do
        // not race unknown work.
        Err(RepositoryToolRoundTripFailure::Application(error)) => return Err(error),
    };
    let payload = match apply_patch_result(result, &expected_materialization) {
        Ok(payload) => payload,
        Err(RepositoryToolResultError::Failure(failure)) => {
            if repository_mutation_failure_disposition(&failure)
                == RepositoryMutationFailureDisposition::ConfirmedFailure
            {
                athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                    application.store.pool(),
                    mutation_claim,
                    false,
                )
                .await
                .map_err(store_error)?;
            }
            return Err(ApplicationError::from_protocol_failure(
                failure,
                athena_core_control::FailureCertainty::Unknown,
            )
            .with_http_status(StatusCode::CONFLICT));
        }
        Err(RepositoryToolResultError::Invalid(message)) => {
            // A mismatched durable result cannot prove whether a mutation
            // happened. Keep the mutation claim live until its bounded lease
            // expires.
            return Err(ApplicationError::outcome_unknown_from_status(
                StatusCode::BAD_GATEWAY,
                message,
            ));
        }
    };
    observe_claimed_attachment_mutation(
        &application.store,
        &application.runtime,
        &application.waiters,
        &claimed_mutation_target,
        None,
    )
    .await
    .map_err(unresolved_repository_mutation_error)?;
    athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
        application.store.pool(),
        mutation_claim,
        true,
    )
    .await
    .map_err(store_error)
    .map_err(unresolved_repository_mutation_error)?;
    schedule_claimed_attachment_discovery(application, &claimed_mutation_target);
    Ok(payload)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CommitAttachmentBody {
    message: Option<String>,
}

pub(super) async fn commit_attachment(
    State(CommandsHttpState {
        auth,
        commands: state,
        ..
    }): State<CommandsHttpState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id, attachment_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<CommitAttachmentBody>,
) -> Result<Json<Value>, ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &auth, &headers).await?;
    let application = attachment_repo_application(
        state.store.clone(),
        state.runtime.clone(),
        state.waiters.clone(),
    );
    let payload = commit_attachment_for_user(
        &application,
        lab_id,
        session_id,
        user.user_id,
        attachment_id,
        body.message.as_deref(),
    )
    .await?;
    Ok(Json(payload))
}

/// Commit the exact effective attachment surface for an authenticated user.
/// This is the single application operation used by both the public commit
/// route and server-owned Publish-and-Run preparation.
pub(crate) async fn commit_attachment_for_user(
    application: &AttachmentRepoApplication,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    message: Option<&str>,
) -> Result<Value, ApplicationError> {
    require_attachment_mutation_role(&application.store, lab_id, user_id).await?;
    let (_, surface, _) = command_target_for_user(
        application.store.pool(),
        lab_id,
        session_id,
        attachment_id,
        user_id,
    )
    .await?;
    let cancellation = CancellationToken::new();
    commit_attachment_for_context_outcome(
        application,
        lab_id,
        session_id,
        user_id,
        attachment_id,
        surface.authoring_context_id,
        message,
        None,
        None,
        &cancellation,
    )
    .await
    .map(|outcome| outcome.payload)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn commit_attachment_for_route(
    application: &AttachmentRepoApplication,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    route: &athena_core_control::SessionAttachmentRoute,
    message: Option<&str>,
    cancellation: &CancellationToken,
) -> Result<Value, ApplicationError> {
    Ok(commit_attachment_for_context_outcome(
        application,
        lab_id,
        session_id,
        user_id,
        route.attachment_id,
        route.authoring_context_id,
        message,
        None,
        Some(route),
        cancellation,
    )
    .await?
    .payload)
}

pub(crate) struct AttachmentCommitOutcome {
    pub payload: Value,
    pub head_sha: String,
}

/// Commit the exact attachment context reserved by a Preparing run.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn commit_attachment_for_preparing_run(
    application: &AttachmentRepoApplication,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
    preparation_claim: athena_core_control_service::store::RunPreparationClaim,
    message: Option<&str>,
    pinned_route: Option<&athena_core_control::SessionAttachmentRoute>,
    cancellation: &CancellationToken,
) -> Result<AttachmentCommitOutcome, ApplicationError> {
    commit_attachment_for_context_outcome(
        application,
        lab_id,
        session_id,
        user_id,
        attachment_id,
        authoring_context_id,
        message,
        Some(preparation_claim),
        pinned_route,
        cancellation,
    )
    .await
}

/// Internal result pinned to the daemon-returned revision, never a mutable projection reread.
#[allow(clippy::too_many_arguments)]
async fn commit_attachment_for_context_outcome(
    application: &AttachmentRepoApplication,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
    message: Option<&str>,
    preparation_claim: Option<athena_core_control_service::store::RunPreparationClaim>,
    pinned_route: Option<&athena_core_control::SessionAttachmentRoute>,
    cancellation: &CancellationToken,
) -> Result<AttachmentCommitOutcome, ApplicationError> {
    let pool = application.store.pool();
    require_attachment_mutation_role(&application.store, lab_id, user_id).await?;
    if store::visible_session(pool, lab_id, session_id, user_id, false)
        .await
        .map_err(store_error)?
        .is_none()
    {
        return Err(app_error(
            StatusCode::NOT_FOUND,
            "Session not found".to_string(),
        ));
    }
    let target = store::resolve_access_target(pool, session_id, user_id, attachment_id)
        .await
        .map_err(store_error)?
        .ok_or_else(|| {
            app_error(
                StatusCode::NOT_FOUND,
                "Session attachment not found".to_string(),
            )
        })?;
    let mutation_claim = commit::claim_attachment_commit_mutation(
        pool,
        application.store.authorization(),
        lab_id,
        session_id,
        user_id,
        attachment_id,
        authoring_context_id,
        pinned_route
            .as_ref()
            .and_then(|route| route.materialization_binding_id),
        preparation_claim.is_some(),
        chrono::Duration::seconds(ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS),
        cancellation,
    )
    .await
    .map_err(|error| match error {
        StoreError::InterruptPending => crate::tool_application::interrupted_error(),
        error => store_error(error),
    })?;
    abandon_claim_if_interrupted(application.store.pool(), mutation_claim, cancellation).await?;
    if let Some(preparation_claim) = preparation_claim {
        let renewed = match application
            .store
            .renew_run_preparation(preparation_claim, super::RUN_PREPARATION_LEASE_SECONDS)
            .await
        {
            Ok(renewed) => renewed,
            Err(error) => {
                athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                    pool,
                    mutation_claim,
                    false,
                )
                .await
                .map_err(store_error)?;
                return Err(store_error(error));
            }
        };
        if !renewed {
            athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                pool,
                mutation_claim,
                false,
            )
            .await
            .map_err(store_error)?;
            return Err(store_error(StoreError::coded_conflict(
                athena_core_control_service::store::StoreConflictKind::RunPreparationLeaseLost,
            )));
        }
    }
    let preparing_run_id = preparation_claim.map(|claim| claim.run_id);
    let surface_result = match pinned_route {
        Some(route) => {
            let binding_id = match route.materialization_binding_id {
                Some(binding_id) => binding_id,
                None => {
                    athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                        pool,
                        mutation_claim,
                        false,
                    )
                    .await
                    .map_err(store_error)?;
                    return Err(app_error(
                        StatusCode::CONFLICT,
                        "Pinned commit route has no materialization binding.".to_string(),
                    ));
                }
            };
            store::resolve_authoring_context_binding_surface(
                pool,
                attachment_id,
                mutation_claim.user_id,
                mutation_claim.authoring_context_id,
                binding_id,
            )
            .await
        }
        None => {
            store::resolve_authoring_context_runtime_surface(
                pool,
                attachment_id,
                mutation_claim.user_id,
                mutation_claim.authoring_context_id,
            )
            .await
        }
    };
    let surface = match surface_result {
        Ok(Some(surface)) => surface,
        Ok(None) => {
            athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                pool,
                mutation_claim,
                false,
            )
            .await
            .map_err(store_error)?;
            return Err(app_error(
                StatusCode::CONFLICT,
                "Reserved attachment surface has no active materialization.".to_string(),
            ));
        }
        Err(error) => {
            athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                pool,
                mutation_claim,
                false,
            )
            .await
            .map_err(store_error)?;
            return Err(store_error(error));
        }
    };
    let Some(compute_endpoint_id) = surface.host_compute_endpoint_id else {
        athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
            pool,
            mutation_claim,
            false,
        )
        .await
        .map_err(store_error)?;
        return Err(app_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Reserved attachment surface has no host compute endpoint.".to_string(),
        ));
    };
    let Some(materialization_binding_id) = surface.materialization_binding_id else {
        athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
            pool,
            mutation_claim,
            false,
        )
        .await
        .map_err(store_error)?;
        return Err(app_error(
            StatusCode::CONFLICT,
            "Reserved attachment surface has no materialization binding.".to_string(),
        ));
    };
    let exact_generation = (|| {
        let generation = if let Some(route) = pinned_route {
            let generation = route.connection_generation.ok_or_else(|| {
                app_error(
                    StatusCode::CONFLICT,
                    "Pinned commit route has no connection generation.".to_string(),
                )
            })?;
            if route.materialization_binding_id != Some(materialization_binding_id)
                || route.compute_endpoint_id != Some(compute_endpoint_id)
                || route.target_kind.as_deref() != Some(surface.target_kind)
                || route.worktree_path.as_deref() != surface.worktree_path.as_deref()
                || surface.connection_generation != Some(generation)
            {
                return Err(app_error(
                    StatusCode::CONFLICT,
                    "Pinned commit materialization changed before execution.".to_string(),
                ));
            }
            generation
        } else {
            surface.connection_generation.ok_or_else(|| {
                app_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Reserved attachment surface has no live connection generation.".to_string(),
                )
            })?
        };
        let generation = u64::try_from(generation).map_err(|_| {
            app_error(
                StatusCode::CONFLICT,
                "Reserved attachment host has an invalid connection generation.".to_string(),
            )
        })?;
        athena_runtime_plane::ComputeEndpointConnectionGeneration::new(generation)
            .map_err(|error| app_error(StatusCode::CONFLICT, error.to_string()))
    })();
    let exact_generation = match exact_generation {
        Ok(generation) => generation,
        Err(error) => {
            athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                pool,
                mutation_claim,
                false,
            )
            .await
            .map_err(store_error)?;
            return Err(error);
        }
    };

    let message = message
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .unwrap_or(AUTO_COMMIT_MESSAGE);

    let materialization = match materialization_fence(target.workspace_id, &surface) {
        Ok(materialization) => materialization,
        Err(error) => {
            athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                pool,
                mutation_claim,
                false,
            )
            .await
            .map_err(store_error)?;
            return Err(error);
        }
    };
    let request_payload = endpoint_command::Payload::GitCommit(GitCommitCommand {
        materialization: Some(materialization),
        message: message.to_string(),
        paths: Vec::new(),
    });
    if let Some(run_id) = preparing_run_id {
        let status = match application.store.get_run_status(run_id).await {
            Ok(status) => status,
            Err(error) => {
                athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                    pool,
                    mutation_claim,
                    false,
                )
                .await
                .map_err(store_error)?;
                return Err(store_error(error));
            }
        };
        if status != athena_core_control::lifecycle::RunStatus::Preparing {
            athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                pool,
                mutation_claim,
                false,
            )
            .await
            .map_err(store_error)?;
            return Err(app_error(
                StatusCode::CONFLICT,
                "Publish-and-Run preparation is no longer active.".to_string(),
            ));
        }
    }

    // Publish-and-Run survives preparation-lease and attachment-claim
    // takeover. Its Git command therefore uses the reserved Run and semantic
    // phase, while standalone commits retain claim-scoped identity.
    let command_scope = commit::attachment_commit_command_scope(
        mutation_claim.id,
        mutation_claim.claim_token,
        preparing_run_id,
    );
    let command_id =
        crate::endpoint_transport::endpoint_command_id(compute_endpoint_id, &command_scope);
    abandon_claim_if_interrupted(application.store.pool(), mutation_claim, cancellation).await?;
    let result = match crate::workspaces_control::endpoint_round_trip_outcome_on_generation_with_id(
        &application.runtime,
        &application.waiters,
        compute_endpoint_id,
        exact_generation,
        command_id,
        request_payload,
        std::time::Duration::from_secs(60),
    )
    .await
    {
        Ok(result) => result,
        Err(crate::endpoint_transport::EndpointCommandRoundTripFailure::NotPersisted(message)) => {
            // The worker serialized this stable ID and proved that no row was
            // inserted. Close the claim so the commit can be retried cleanly.
            athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                pool,
                mutation_claim,
                false,
            )
            .await
            .map_err(store_error)?;
            return Err(
                crate::workspaces_control::endpoint_mutation_round_trip_failure_error(
                    crate::endpoint_transport::EndpointCommandRoundTripFailure::NotPersisted(
                        message,
                    ),
                ),
            );
        }
        // The durable command may already be accepted or running. Retain the
        // bounded claim until that command can no longer mutate the repository.
        Err(failure) => {
            let status = if matches!(
                failure,
                crate::endpoint_transport::EndpointCommandRoundTripFailure::TimedOut
            ) {
                StatusCode::GATEWAY_TIMEOUT
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            };
            return Err(commit_outcome_unknown_error(status, failure));
        }
    };
    let head = match result.outcome {
        Some(command_result::Outcome::GitCommit(result)) => {
            if !crate::endpoint_transport::is_canonical_git_commit_id(&result.commit_sha) {
                return Err(commit_outcome_unknown_error(
                    StatusCode::BAD_GATEWAY,
                    "Endpoint returned an invalid Git commit ID.",
                ));
            }
            result.commit_sha
        }
        Some(command_result::Outcome::Failure(failure)) => {
            match repository_mutation_failure_disposition(&failure) {
                RepositoryMutationFailureDisposition::OutcomeUnknown => {
                    return Err(commit_outcome_unknown_error(
                        StatusCode::GATEWAY_TIMEOUT,
                        format_args!("{}: {}", failure.code, failure.message),
                    ));
                }
                RepositoryMutationFailureDisposition::ConfirmedFailure => {
                    athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim(
                        pool,
                        mutation_claim,
                        false,
                    )
                    .await
                    .map_err(store_error)?;
                    return Err(ApplicationError::from_protocol_failure(
                        failure,
                        athena_core_control::FailureCertainty::Unknown,
                    )
                    .with_http_status(StatusCode::CONFLICT));
                }
            }
        }
        _ => {
            // A mismatched replayable result cannot prove whether the commit
            // happened. Keep the mutation claim live for its bounded fence.
            return Err(commit_outcome_unknown_error(
                StatusCode::BAD_GATEWAY,
                "Endpoint returned no Git commit result.",
            ));
        }
    };
    let mut tx = pool
        .begin()
        .await
        .map_err(|error| store_error(StoreError::from(error)))
        .map_err(unresolved_repository_mutation_error)?;
    store::record_local_attachment_head_tx(
        &mut tx,
        mutation_claim,
        materialization_binding_id,
        &head,
    )
    .await
    .map_err(store_error)
    .map_err(unresolved_repository_mutation_error)?;
    athena_core_control_service::store::session_attachment_mutations::complete_attachment_mutation_claim_tx(
        &mut tx,
        mutation_claim,
        true,
    )
    .await
    .map_err(store_error)
    .map_err(unresolved_repository_mutation_error)?;
    tx.commit()
        .await
        .map_err(|error| store_error(StoreError::from(error)))
        .map_err(unresolved_repository_mutation_error)?;

    application.schedule_discovery_refresh(authoring_context_id, compute_endpoint_id);

    let payload = match pinned_route {
        Some(route) => {
            let state = if route.published_head_sha.as_deref() == Some(head.as_str()) {
                "ready"
            } else {
                "unpublished"
            };
            json!({
                "attachment_id": attachment_id,
                "authoring_context_id": authoring_context_id,
                "selection_version": route.selection_version,
                "repo_id": route.repo_id.clone(),
                "branch_name": route.branch_name.clone(),
                "head_sha": head.clone(),
                "published_head_sha": route.published_head_sha.clone(),
                "is_dirty": false,
                "state": state,
                "materialization_binding_id": materialization_binding_id,
                "host_compute_endpoint_id": compute_endpoint_id,
                "connection_generation": route.connection_generation,
                "target_kind": surface.target_kind,
                "worktree_path": surface.worktree_path.clone(),
            })
        }
        None => store::attachment_projection_payload(pool, attachment_id, user_id)
            .await
            .map_err(store_error)
            .and_then(|payload| {
                payload.ok_or_else(|| {
                    app_error(
                        StatusCode::NOT_FOUND,
                        "Session attachment not found".to_string(),
                    )
                })
            })
            .map_err(unresolved_repository_mutation_error)?,
    };
    Ok(AttachmentCommitOutcome {
        payload,
        head_sha: head,
    })
}

#[cfg(test)]
mod protocol_tests;
