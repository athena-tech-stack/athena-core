//! Connected-only, best-effort cancellation; only build settlement releases source ownership.
use super::*;
use athena_proto::runtime::endpoint::v1::CancelCommand;
use athena_runtime_plane::ComputeEndpointConnectionGeneration;

pub(super) async fn cancel_build(
    state: &ImageToolState,
    lab_id: Uuid,
    user_id: Uuid,
    build_id: Uuid,
) -> Result<Value, ApplicationError> {
    athena_core_control_service::store::lab_access::require_lab_access(
        state.store.pool(),
        state.store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ManageSessionImages,
    )
    .await
    .map_err(store_error)?;
    let mut tx = state
        .store
        .pool()
        .begin()
        .await
        .map_err(StoreError::from)
        .map_err(store_error)?;
    let build = build_store::lock_image_build(&mut tx, build_id)
        .await
        .map_err(store_error)?
        .filter(|build| build.lab_id == lab_id)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "Image build not found"))?;
    if !matches!(build.status.as_str(), "running" | "unknown") {
        return Ok(
            json!({"image_build": image_build_payload(&build), "cancellation_requested": false}),
        );
    }
    let target = sqlx::query!(
        "SELECT command.compute_endpoint_id, endpoint.connection_generation, command.expires_at \
         FROM compute_endpoint_outbound_commands command \
         JOIN compute_endpoints endpoint ON endpoint.id=command.compute_endpoint_id \
         WHERE command.id=$1",
        build_id,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(StoreError::from)
    .map_err(store_error)?
    .ok_or_else(|| {
        error(
            StatusCode::CONFLICT,
            "Image build has no durable command to cancel",
        )
    })?;
    let cancel_id = crate::endpoint_transport::endpoint_command_id(
        target.compute_endpoint_id,
        &format!("image-build-cancel:{build_id}"),
    );
    // Serialize replacement with command admission, then fence the endpoint before
    // touching its command row (the same lock order used by delivery).
    crate::endpoint_command_journal::lock_enqueue_tx(&mut tx, cancel_id)
        .await
        .map_err(StoreError::from)
        .map_err(store_error)?;
    let generation = target
        .connection_generation
        .and_then(|value| u64::try_from(value).ok())
        .and_then(|value| ComputeEndpointConnectionGeneration::new(value).ok())
        .ok_or_else(|| {
            error(
                StatusCode::CONFLICT,
                "Image build endpoint has no execution generation",
            )
        })?;
    if !athena_core_control_service::store::action_fence::lock_live_compute_endpoint_generation_tx(
        &mut tx,
        target.compute_endpoint_id,
        generation.get() as i64,
    )
    .await
    .map_err(store_error)?
    {
        return Err(error(
            StatusCode::CONFLICT,
            "Image build endpoint is disconnected; retry cancellation when connected",
        ));
    }
    // A lost acceptance may still arrive: retain the stable command identity and
    // payload so the endpoint's journal deduplicates a renewed delivery attempt.
    sqlx::query!(
        "DELETE FROM compute_endpoint_outbound_commands \
         WHERE id=$1 AND accepted_at IS NULL AND expires_at <= now()",
        cancel_id,
    )
    .execute(&mut *tx)
    .await
    .map_err(StoreError::from)
    .map_err(store_error)?;
    let already_requested = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM compute_endpoint_outbound_commands WHERE id=$1) AS \"exists!\"",
        cancel_id,
    ).fetch_one(&mut *tx).await.map_err(StoreError::from).map_err(store_error)?;
    if !already_requested {
        let timeout = (target.expires_at - Utc::now())
            .to_std()
            .unwrap_or_default()
            .max(Duration::from_secs(60));
        let command = crate::endpoint_transport::build_endpoint_command(
            cancel_id,
            generation,
            timeout,
            endpoint_command::Payload::Cancel(CancelCommand {
                target_command_id: build_id.to_string(),
                reason: "Image build cancelled by user".into(),
            }),
        );
        let ingress =
            crate::endpoint_command_journal::ingress(target.compute_endpoint_id, &command)
                .map_err(|message| error(StatusCode::INTERNAL_SERVER_ERROR, message))?;
        crate::endpoint_command_journal::enqueue_tx(&mut tx, &ingress)
            .await
            .map_err(|failure| {
                crate::workspaces_control::endpoint_mutation_round_trip_failure_error(
                    failure.into(),
                )
            })?;
    }
    tx.commit().await.map_err(|failure| {
        outcome_unknown_error(StatusCode::INTERNAL_SERVER_ERROR, failure.to_string())
    })?;
    Ok(json!({"image_build": image_build_payload(&build), "cancellation_requested": true}))
}
