//! Explicit inspector refresh over the caller's pinned materialization.

use super::exact_materialization::command_failure;
use super::*;
use athena_core_control::SessionAttachmentRoute;
use athena_core_control_service::store::{inspector_projection, session_attachments};
use athena_proto::runtime::endpoint::v1::{
    command_result, endpoint_command, MaterializationFence, RefreshInspectorsCommand,
};

#[allow(clippy::too_many_arguments)]
pub(super) async fn refresh_for_route(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    route: &SessionAttachmentRoute,
    input: &Value,
    cancellation: &CancellationToken,
) -> Result<Value, ApplicationError> {
    let conflict = || {
        route_error(
            StatusCode::CONFLICT,
            "inspector attachment route changed or is unavailable",
        )
    };
    let before = session_attachments::resolve_attachment_run_source_for_route(
        store.pool(),
        lab_id,
        user_id,
        route,
    )
    .await
    .map_err(discovery_store_error)?
    .filter(|source| source.session_id == session_id && source.has_live_host)
    .ok_or_else(conflict)?;
    let binding_id = route.materialization_binding_id.ok_or_else(conflict)?;
    let endpoint_id = route.compute_endpoint_id.ok_or_else(conflict)?;
    let generation = route.connection_generation.ok_or_else(conflict)?;
    let path = route.worktree_path.as_deref().ok_or_else(conflict)?;
    let connection_generation = u64::try_from(generation)
        .ok()
        .and_then(|value| {
            athena_runtime_plane::ComputeEndpointConnectionGeneration::new(value).ok()
        })
        .ok_or_else(conflict)?;
    let fence = MaterializationFence {
        workspace_id: route.workspace_id.to_string(),
        authoring_context_id: route.authoring_context_id.to_string(),
        context_materialization_binding_id: binding_id.to_string(),
        branch_name: route.branch_name.clone(),
    };
    let request = crate::workspaces_control::endpoint_read_round_trip_on_generation(
        runtime,
        waiters,
        endpoint_id,
        connection_generation,
        Uuid::new_v4(),
        endpoint_command::Payload::RefreshInspectors(RefreshInspectorsCommand {
            materialization: Some(fence.clone()),
        }),
        std::time::Duration::from_secs(75),
    );
    let result = tokio::select! {
        _ = cancellation.cancelled() => return Err(AttachmentDiscoveryError::interrupted().into_application_error()),
        result = request => result?,
    };
    let result = match result.outcome {
        Some(command_result::Outcome::InspectorCatalog(result)) => result,
        Some(command_result::Outcome::Failure(failure)) => {
            return Err(discovery_refresh_error(command_failure(failure)))
        }
        _ => {
            return Err(route_error(
                StatusCode::BAD_GATEWAY,
                "endpoint returned an invalid inspector catalog result",
            ))
        }
    };
    if result.materialization.as_ref() != Some(&fence) || result.materialized_path != path {
        return Err(conflict());
    }
    let catalog = typed_inspector_catalog(result.catalog.ok_or_else(|| {
        route_error(
            StatusCode::BAD_GATEWAY,
            "endpoint omitted the inspector catalog",
        )
    })?)
    .map_err(discovery_refresh_error)?;
    let after = session_attachments::resolve_attachment_run_source_for_route(
        store.pool(),
        lab_id,
        user_id,
        route,
    )
    .await
    .map_err(discovery_store_error)?
    .filter(|source| {
        source.session_id == session_id && source.selection_version == before.selection_version
    })
    .ok_or_else(conflict)?;
    let changed = inspector_projection::persist_inspector_catalog(
        store.pool(),
        inspector_projection::InspectorProjectionWrite {
            binding_id,
            authoring_context_id: route.authoring_context_id,
            workspace_id: route.workspace_id,
            endpoint_id,
            generation,
            branch_name: &route.branch_name,
            materialized_path: path,
            catalog: &catalog,
        },
    )
    .await
    .map_err(discovery_store_error)?;
    if changed {
        publish_authoring_context_projection_updated(
            store,
            runtime,
            lab_id,
            route.authoring_context_id,
        )
        .await;
    }
    // A heartbeat may already have committed a newer observation while this reply was in flight.
    let retained = inspector_projection::read_inspector_catalog(
        store.pool(),
        binding_id,
        route.authoring_context_id,
    )
    .await
    .map_err(discovery_store_error)?
    .filter(|retained| {
        retained.is_current
            && retained.generation == generation
            && retained.catalog.sequence >= catalog.sequence
    })
    .ok_or_else(conflict)?;
    let mut source = attachment_source_projection(
        route.attachment_id,
        route.workspace_id,
        None,
        Some(&after.repo_url),
        Some(&route.branch_name),
        after.head_sha.as_deref(),
        after.is_dirty,
        &after.state,
        None,
    );
    source["inspector_binding_id"] = serde_json::json!(binding_id);
    source["inspector_availability"] = serde_json::json!(if retained.catalog.error.is_some() {
        "error"
    } else {
        "ready"
    });
    source["inspector_error"] = serde_json::json!(retained.catalog.error);
    inspection::inspect_inspectors(&source, &retained.catalog.inspectors, input)
}
