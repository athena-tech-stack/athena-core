//! The scheduler settles durable build receipts independently of their callers.
use super::*;
use build_store::{captured_claim, fail_build_tx, lock_image_build};

fn validate_command(
    build: &ImageBuildRow,
    command: &EndpointCommand,
    result: &CommandResult,
) -> Result<(), ApplicationError> {
    let mismatch = || {
        error(
            StatusCode::CONFLICT,
            "Image command does not match the captured build source and destination",
        )
    };
    if command.command_id != build.id.to_string()
        || result.command_id != command.command_id
        || command.payload_digest != athena_proto::endpoint_command_payload_digest(command)
    {
        return Err(mismatch());
    }
    let Some(endpoint_command::Payload::BuildImage(request)) = &command.payload else {
        return Err(mismatch());
    };
    let expected = request.expected.as_ref().ok_or_else(mismatch)?;
    let spec = inspection::spec_from_inspection(expected.image_spec.clone())?;
    if build.repo_url != athena_core_control::normalize_repo_identity(&expected.repo_url)
        || build.commit_sha != expected.commit_sha
        || build.is_dirty != expected.is_dirty
        || build.image_spec != serde_json::to_value(&spec).expect("image spec serializes")
        || build.image_uri.as_deref() != Some(request.image_uri.as_str())
        || image_spec_hash(&build.image_spec).map_err(|_| mismatch())? != build.image_spec_hash
        || image_spec_fingerprint(&build.image_spec, build.commit_sha.as_deref().unwrap_or(""))
            .map_err(|_| mismatch())?
            != (
                build.fingerprint_mode.clone(),
                build.image_fingerprint.clone(),
            )
        || spec.platform != build.platform
    {
        return Err(mismatch());
    }
    match request
        .source
        .as_ref()
        .and_then(|source| source.source.as_ref())
    {
        Some(image_build_source::Source::Scanner(scanner)) => {
            let fence = scanner.materialization.as_ref().ok_or_else(mismatch)?;
            inspection::validate_scanner_inspection(expected, fence, &build.repo_url)?;
            if build.mutation_claim_token.is_none() {
                return Err(mismatch());
            }
        }
        Some(image_build_source::Source::Block(block)) => {
            if expected.repo_url != block.repo_url
                || expected.commit_sha.as_deref() != Some(&block.commit_sha)
                || expected.is_dirty
                || expected.materialization.is_some()
                || expected.image_spec != block.image_spec
                || build.mutation_claim_id.is_some()
                || build.mutation_claim_token.is_some()
            {
                return Err(mismatch());
            }
        }
        None => return Err(mismatch()),
    }
    if let Some(command_result::Outcome::ImageBuild(output)) = &result.outcome {
        validate_build_result(output, expected, &request.image_uri)?;
    }
    Ok(())
}

pub(super) async fn validate_captured_authority(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    build: &ImageBuildRow,
    endpoint_id: Uuid,
    command: &EndpointCommand,
) -> Result<Option<AttachmentMutationClaim>, ApplicationError> {
    let claim = captured_claim(tx, build).await.map_err(store_error)?;
    let Some(claim) = claim else { return Ok(None) };
    let Some(endpoint_command::Payload::BuildImage(request)) = &command.payload else {
        unreachable!("validated command")
    };
    let expected = request.expected.as_ref().expect("validated inspection");
    let materialization = expected
        .materialization
        .as_ref()
        .expect("validated scanner materialization");
    let fence = materialization
        .materialization
        .as_ref()
        .expect("validated materialization fence");
    let mismatch = || {
        error(
            StatusCode::CONFLICT,
            "Captured image build materialization changed before settlement",
        )
    };
    let binding =
        Uuid::parse_str(&fence.context_materialization_binding_id).map_err(|_| mismatch())?;
    if !athena_core_control_service::store::action_fence::lock_current_compute_endpoint_generation_tx(
        tx, endpoint_id, i64::try_from(command.target_connection_generation).map_err(|_| mismatch())?,
    ).await.map_err(store_error)? { return Err(mismatch()); }
    let target =
        crate::claimed_mutation_target::resolve_claimed_binding_target_tx(tx, claim, binding)
            .await
            .map_err(store_error)?;
    if target.access.lab_id != build.lab_id
        || athena_core_control::normalize_repo_identity(
            target.access.repo_url.as_deref().unwrap_or(""),
        ) != build.repo_url
        || target.claim.authoring_context_id.to_string() != fence.authoring_context_id
        || target.access.workspace_id.to_string() != fence.workspace_id
        || target.compute_endpoint_id != endpoint_id
        || target.surface.connection_generation
            != i64::try_from(command.target_connection_generation).ok()
        || target.surface.branch_name.as_deref() != Some(&fence.branch_name)
        || target.surface.worktree_path.as_deref() != Some(&materialization.materialized_path)
    {
        return Err(mismatch());
    }
    // Expired/replaced authority cannot be renewed or reacquired during recovery.
    // The endpoint receipt remains exact, but it must not change current lookup.
    athena_core_control_service::store::session_attachment_mutations::lock_live_attachment_mutation_claim_tx(tx, claim)
        .await.map_err(store_error)?;
    Ok(Some(claim))
}

pub(in crate::session_image_tools) async fn finalize_failure(
    pool: &sqlx::PgPool,
    claim: Option<AttachmentMutationClaim>,
    build_id: Uuid,
    message: &str,
) -> Result<(), ApplicationError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(StoreError::from)
        .map_err(store_error)?;
    if let Some(build) = lock_image_build(&mut tx, build_id)
        .await
        .map_err(store_error)?
    {
        if !matches!(build.status.as_str(), "running" | "unknown") {
            return Ok(());
        }
        fail_build_tx(&mut tx, &build, message, FailureCertainty::Known, None)
            .await
            .map_err(store_error)?;
    } else if let Some(claim) = claim {
        // Inspection can fail before a durable build exists. The admitted
        // claim still belongs to this invocation and needs its normal cleanup.
        athena_core_control_service::store::session_attachment_mutations::abandon_attachment_mutation_claim_tx(&mut tx, claim)
            .await.map_err(store_error)?;
    }
    tx.commit().await.map_err(|failure| {
        outcome_unknown_error(StatusCode::INTERNAL_SERVER_ERROR, failure.to_string())
    })?;
    Ok(())
}

pub(super) async fn register_build(
    pool: &sqlx::PgPool,
    build_id: Uuid,
    endpoint_id: Uuid,
    command: &EndpointCommand,
    result: &CommandResult,
) -> Result<ImageBuildRow, ApplicationError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(StoreError::from)
        .map_err(store_error)?;
    let build = lock_image_build(&mut tx, build_id)
        .await
        .map_err(store_error)?
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "Image build not found"))?;
    let validation = validate_command(&build, command, result);
    if !matches!(build.status.as_str(), "running" | "unknown") {
        validation?;
        return match &result.outcome {
            Some(command_result::Outcome::ImageBuild(output))
                if build.image_digest.as_deref() == Some(&output.image_digest) =>
            {
                Ok(build)
            }
            Some(command_result::Outcome::Failure(failure))
                if build.status == "failed"
                    && build.error_message.as_deref() == Some(&failure.message) =>
            {
                Ok(build)
            }
            _ => Err(error(
                StatusCode::CONFLICT,
                "Image build already has a different terminal result",
            )),
        };
    }
    let build = if let Err(invalid) = validation {
        fail_build_tx(
            &mut tx,
            &build,
            &invalid.failure.message,
            invalid.failure.certainty,
            None,
        )
        .await
        .map_err(store_error)?
    } else {
        match &result.outcome {
            Some(command_result::Outcome::ImageBuild(output)) => {
                match validate_captured_authority(&mut tx, &build, endpoint_id, command).await {
                    Ok(claim) => {
                        if let Some(claim) = claim {
                            complete_attachment_mutation_claim_tx(&mut tx, claim, true)
                                .await
                                .map_err(store_error)?;
                        }
                        complete_build_tx(&mut tx, &build, CompletedImage::Built(output))
                            .await
                            .map_err(store_error)?
                    }
                    Err(failure) if !failure.status().is_server_error() => fail_build_tx(
                        &mut tx,
                        &build,
                        &format!(
                            "Image was built, but registration authority expired or changed: {}",
                            failure.failure.message
                        ),
                        FailureCertainty::Known,
                        Some(output),
                    )
                    .await
                    .map_err(store_error)?,
                    Err(failure) => return Err(failure),
                }
            }
            Some(command_result::Outcome::Failure(failure)) => {
                let failure = ApplicationError::from_protocol_failure(
                    failure.clone(),
                    FailureCertainty::Unknown,
                );
                fail_build_tx(
                    &mut tx,
                    &build,
                    &failure.failure.message,
                    failure.failure.certainty,
                    None,
                )
                .await
                .map_err(store_error)?
            }
            _ => fail_build_tx(
                &mut tx,
                &build,
                "Endpoint returned an invalid image build result",
                FailureCertainty::Unknown,
                None,
            )
            .await
            .map_err(store_error)?,
        }
    };
    tx.commit().await.map_err(|failure| {
        outcome_unknown_error(StatusCode::INTERNAL_SERVER_ERROR, failure.to_string())
    })?;
    Ok(build)
}

pub(in crate::session_image_tools) async fn recover_builds(
    pool: &sqlx::PgPool,
    cutoff: DateTime<Utc>,
) -> Result<u64, ApplicationError> {
    let candidates = build_store::recovery_candidates(pool, cutoff)
        .await
        .map_err(store_error)?;
    let mut settled = 0;
    for row in candidates {
        if let Some(completed) = crate::endpoint_command_journal::completed_command(pool, row.id)
            .await
            .map_err(|message| error(StatusCode::CONFLICT, message))?
        {
            let command = completed.command;
            let result = completed.result;
            let build = register_build(
                pool,
                row.id,
                completed.compute_endpoint_id,
                &command,
                &result,
            )
            .await?;
            settled += u64::from(build.status != row.status);
        } else {
            let mut tx = pool
                .begin()
                .await
                .map_err(StoreError::from)
                .map_err(store_error)?;
            let Some(build) = lock_image_build(&mut tx, row.id)
                .await
                .map_err(store_error)?
            else {
                continue;
            };
            if build.status != "running" {
                continue;
            }
            // Serialize the resultless decision against durable endpoint result
            // persistence. A later exact result may still settle `unknown`.
            if crate::endpoint_command_journal::command_result_or_live_lease_tx(&mut tx, row.id)
                .await
                .map_err(StoreError::from)
                .map_err(store_error)?
            {
                continue;
            }
            let claim = match captured_claim(&mut tx, &build).await.map_err(store_error) {
                Ok(claim) => claim,
                Err(error) if !error.status().is_server_error() => None,
                Err(error) => return Err(error),
            };
            if let Some(claim) = claim {
                // The lifecycle lock serializes this resultless decision with
                // lease renewal and abandonment of this exact claim.
                match athena_core_control_service::store::session_attachment_mutations::lock_live_attachment_mutation_claim_tx(&mut tx, claim).await {
                    Ok(()) => continue,
                    Err(StoreError::NotFound { .. } | StoreError::Conflict(_) | StoreError::Forbidden(_)) => {},
                    Err(failure) => return Err(store_error(failure)),
                }
            }
            fail_build_tx(&mut tx, &build,
                "Image build was interrupted; the external build or push outcome is unknown. No build or push will be replayed.",
                FailureCertainty::Unknown, None).await.map_err(store_error)?;
            tx.commit().await.map_err(|failure| {
                outcome_unknown_error(StatusCode::INTERNAL_SERVER_ERROR, failure.to_string())
            })?;
            settled += 1;
        }
    }
    Ok(settled)
}

#[cfg(test)]
mod tests;
