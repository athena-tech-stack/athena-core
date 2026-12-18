use crate::ApplicationError;

use super::*;

pub(super) fn publication_claim_error(error: StoreError) -> ApplicationError {
    match error {
        StoreError::InterruptPending => crate::tool_application::interrupted_error(),
        error => store_error(error),
    }
}

fn schedule_finalized_publication_discovery(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
    pending_preparing_finalization: &Option<PendingPreparingPublication>,
) {
    if pending_preparing_finalization.is_none() {
        state.schedule_discovery_refresh(
            claimed.claim.authoring_context_id,
            claimed.compute_endpoint_id,
        );
    }
}

async fn release_publication_claim_on_pre_dispatch_failure<T>(
    state: &AttachmentRepoApplication,
    claimed: &store::ClaimedPublicationSurface,
    cancellation: &tokio_util::sync::CancellationToken,
    result: Result<T, ApplicationError>,
) -> Result<T, ApplicationError> {
    match result {
        Ok(value) => Ok(value),
        Err(error) => {
            if cancellation.is_cancelled() {
                release_publication_claim(state, claimed).await;
            } else {
                abandon_publication_claim(state, claimed).await;
            }
            Err(error)
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_claimed_publication_operation(
    state: &AttachmentRepoApplication,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
    upload_code_bundle: bool,
    preparing: PreparingPublicationRequest<'_>,
    pinned_route: Option<&athena_core_control::SessionAttachmentRoute>,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<PublicationCommandOutcome, ApplicationError> {
    require_attachment_mutation_role(&state.store, lab_id, user_id).await?;
    let operation = store::PublicationOperation::Publish;
    let claimed = if let Some(route) = pinned_route {
        let materialization_binding_id = route.materialization_binding_id.ok_or_else(|| {
            app_error(
                StatusCode::CONFLICT,
                "Pinned publication route has no materialization binding.".to_string(),
            )
        })?;
        store::wait_claim_visible_pinned_publication_surface(
            state.store.pool(),
            state.store.authorization(),
            lab_id,
            session_id,
            user_id,
            attachment_id,
            authoring_context_id,
            materialization_binding_id,
            operation,
            chrono::Duration::seconds(ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS),
            cancellation,
        )
        .await
    } else {
        store::wait_claim_visible_publication_surface_for_context(
            state.store.pool(),
            state.store.authorization(),
            lab_id,
            session_id,
            user_id,
            attachment_id,
            authoring_context_id,
            operation,
            chrono::Duration::seconds(ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS),
            cancellation,
        )
        .await
    }
    .map_err(publication_claim_error)?;
    execute_claimed_publication_operation(
        state,
        claimed,
        None,
        None,
        upload_code_bundle,
        Some(preparing),
        pinned_route,
        cancellation,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_claimed_publication_operation(
    state: &AttachmentRepoApplication,
    claimed: store::ClaimedPublicationSurface,
    expected_head_sha: Option<String>,
    mode: Option<String>,
    upload_code_bundle: bool,
    preparing: Option<PreparingPublicationRequest<'_>>,
    pinned_route: Option<&athena_core_control::SessionAttachmentRoute>,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<PublicationCommandOutcome, ApplicationError> {
    let user_id = claimed.claim.user_id;
    let attachment_id = claimed.claim.attachment_id;
    let operation = claimed.operation;
    if cancellation.is_cancelled() {
        release_publication_claim(state, &claimed).await;
        return Err(crate::tool_application::interrupted_error());
    }
    if let Some(route) = pinned_route {
        let logical_surface_matches = route.authoring_context_id
            == claimed.claim.authoring_context_id
            && route.repo_id == claimed.repo_id
            && route.branch_name == claimed.branch_name
            && route.published_head_sha == claimed.published_head_sha;
        let geometry_matches = route.materialization_binding_id
            == Some(claimed.materialization_binding_id)
            && route.compute_endpoint_id == Some(claimed.compute_endpoint_id)
            && route.target_kind.as_deref() == Some(claimed.target_kind.as_str())
            && route.worktree_path.as_deref() == claimed.worktree_path.as_deref();
        if !logical_surface_matches || !geometry_matches {
            abandon_publication_claim(state, &claimed).await;
            return Err(app_error(
                StatusCode::CONFLICT,
                "Pinned publication surface changed before execution.".to_string(),
            ));
        }
    }
    if let Some(preparing) = preparing {
        release_publication_claim_on_pre_dispatch_failure(
            state,
            &claimed,
            cancellation,
            require_preparing_attachment_run(state, &claimed, preparing).await,
        )
        .await?;
    }
    let connection_generation = match claimed_publication_connection_generation(state, &claimed) {
        Ok(connection_generation) => connection_generation,
        Err(error) => {
            abandon_publication_claim(state, &claimed).await;
            return Err(error);
        }
    };
    if pinned_route.is_some_and(|route| {
        i64::try_from(connection_generation.get()).ok() != route.connection_generation
    }) {
        abandon_publication_claim(state, &claimed).await;
        return Err(app_error(
            StatusCode::CONFLICT,
            "Pinned publication connection generation is no longer active.".to_string(),
        ));
    }

    // The claim is the mutation fence. Only after it exists do we ask the
    // pinned materialization for live facts and persist those facts.
    let observed = match observe_or_recover_claimed_publication_surface(
        state,
        &claimed,
        connection_generation.clone(),
        cancellation,
    )
    .await
    {
        Ok(observed) => observed,
        Err(failure) => {
            let should_release_claim = failure.should_release_claim();
            let response = failure.into_error();
            if should_release_claim {
                if cancellation.is_cancelled() {
                    release_publication_claim(state, &claimed).await;
                } else {
                    abandon_publication_claim(state, &claimed).await;
                }
            } else {
                cap_unknown_publication_claim(state, &claimed).await;
            }
            return Err(response);
        }
    };
    let durable_connection_generation = release_publication_claim_on_pre_dispatch_failure(
        state,
        &claimed,
        cancellation,
        i64::try_from(connection_generation.get()).map_err(|_| {
            app_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "attachment daemon generation exceeds the durable range".to_string(),
            )
        }),
    )
    .await?;
    let claimed = match store::persist_claimed_live_observation(
        state.store.pool(),
        &claimed,
        durable_connection_generation,
        observed,
    )
    .await
    {
        Ok(claimed) => claimed,
        Err(error) => {
            abandon_publication_claim(state, &claimed).await;
            return Err(store_error(error));
        }
    };
    if operation == store::PublicationOperation::Publish {
        release_publication_claim_on_pre_dispatch_failure(
            state,
            &claimed,
            cancellation,
            require_expected_published_head(
                expected_head_sha.as_deref(),
                claimed.published_head_sha.as_deref(),
            ),
        )
        .await?;
    }
    if let Some(preparing) = preparing {
        if claimed.is_dirty || claimed.head_sha.as_deref() != Some(preparing.expected_commit_sha) {
            abandon_publication_claim(state, &claimed).await;
            return Err(app_error(
                StatusCode::CONFLICT,
                "The reserved attachment revision changed before publication.".to_string(),
            ));
        }
    }
    let availability =
        match store::claimed_availability_decision(state.store.pool(), &claimed).await {
            Ok(availability) => availability,
            Err(error) => {
                abandon_publication_claim(state, &claimed).await;
                return Err(store_error(error));
            }
        };
    let blocked_message = match operation {
        store::PublicationOperation::Publish => availability.publish.block_message(),
        store::PublicationOperation::Reconcile => availability.reconcile.block_message(),
    };
    if let Some(message) = blocked_message {
        let message = message.to_string();
        abandon_publication_claim(state, &claimed).await;
        return Err(app_error(StatusCode::CONFLICT, message));
    }

    let staged_discovery = if operation == store::PublicationOperation::Publish {
        let head_sha = release_publication_claim_on_pre_dispatch_failure(
            state,
            &claimed,
            cancellation,
            claimed.head_sha.as_deref().ok_or_else(|| {
                app_error(
                    StatusCode::CONFLICT,
                    "Publish requires a committed attachment head.".to_string(),
                )
            }),
        )
        .await?;
        let prepared = prepare_exact_publication(
            state,
            &claimed,
            head_sha,
            upload_code_bundle,
            connection_generation.clone(),
            cancellation,
        )
        .await;
        match prepared {
            Ok(discovery) => {
                if cancellation.is_cancelled() {
                    release_publication_claim(state, &claimed).await;
                    return Err(crate::tool_application::interrupted_error());
                }
                Some(discovery)
            }
            Err(error) => {
                if error.failure.certainty == athena_core_control::FailureCertainty::Unknown {
                    cap_unknown_publication_claim(state, &claimed).await;
                } else if cancellation.is_cancelled() {
                    release_publication_claim(state, &claimed).await;
                } else {
                    abandon_publication_claim(state, &claimed).await;
                }
                return Err(error);
            }
        }
    } else {
        None
    };

    // Status probing is part of the claimed operation and can consume a
    // material portion of the original lease. Re-arm the same token before
    // the mutating RPC so finalization never depends on request timing.
    release_publication_claim_on_pre_dispatch_failure(
        state,
        &claimed,
        cancellation,
        renew_publication_claim(state, &claimed).await,
    )
    .await?;

    let expected_reconcile_mode = match operation {
        store::PublicationOperation::Reconcile => Some(
            release_publication_claim_on_pre_dispatch_failure(
                state,
                &claimed,
                cancellation,
                publication_reconcile_mode(mode.as_deref()),
            )
            .await?,
        ),
        store::PublicationOperation::Publish => None,
    };
    let request = match operation {
        store::PublicationOperation::Publish => {
            let commit_sha = release_publication_claim_on_pre_dispatch_failure(
                state,
                &claimed,
                cancellation,
                claimed.head_sha.as_deref().ok_or_else(|| {
                    app_error(
                        StatusCode::CONFLICT,
                        "Publish requires an exact committed attachment head.".to_string(),
                    )
                }),
            )
            .await?;
            publication_push_request(&claimed, commit_sha)
        }
        store::PublicationOperation::Reconcile => publication_reconcile_request(
            &claimed,
            expected_head_sha,
            expected_reconcile_mode.expect("validated reconcile mode"),
        ),
    };
    if let Some(preparing) = preparing {
        release_publication_claim_on_pre_dispatch_failure(
            state,
            &claimed,
            cancellation,
            require_preparing_attachment_run(state, &claimed, preparing).await,
        )
        .await?;
    }
    if cancellation.is_cancelled() {
        release_publication_claim(state, &claimed).await;
        return Err(crate::tool_application::interrupted_error());
    }
    let stable_command_scope =
        preparing.map(|preparing| format!("publish-and-run:{}:git-push", preparing.claim.run_id));
    let result = match publication_endpoint_round_trip_outcome(
        state,
        &claimed,
        connection_generation,
        "mutate-remote",
        stable_command_scope.as_deref(),
        request,
        std::time::Duration::from_secs(60),
    )
    .await
    {
        Ok(result) => result,
        Err(failure) => {
            let failure = publication_mutation_dispatch_failure(failure);
            let should_release_claim = failure.should_release_claim();
            let response = failure.into_error();
            if should_release_claim {
                // Proven global absence means Git never received this command.
                abandon_publication_claim(state, &claimed).await;
            } else {
                cap_unknown_publication_claim(state, &claimed).await;
            }
            // Indeterminate persistence or execution keeps the bounded claim so
            // another writer cannot race an unknown remote mutation.
            return Err(response);
        }
    };

    // Every interpreted daemon result below is still owned by this exact
    // claim. Renew once more before the transactional terminal transition;
    // an expired or superseded claim fails closed and is recovered by the
    // normal lost-response path on a later invocation.
    if let Err(error) = renew_publication_claim(state, &claimed).await {
        let error = error.with_certainty(athena_core_control::FailureCertainty::Unknown);
        return Err(finish_failed_publication_claim(state, &claimed, error).await);
    }

    let outcome = match result.outcome {
        Some(outcome) => outcome,
        None => {
            let error = ApplicationError::outcome_unknown_from_status(
                StatusCode::BAD_GATEWAY,
                "Session attachment host omitted the Git operation result.".to_owned(),
            );
            cap_unknown_publication_claim(state, &claimed).await;
            return Err(error);
        }
    };
    if let command_result::Outcome::Failure(failure) = &outcome {
        if crate::endpoint_transport::failure_outcome_is_unknown(failure) {
            let error = ApplicationError::from_protocol_failure(
                failure.clone(),
                athena_core_control::FailureCertainty::Unknown,
            )
            .with_http_status(StatusCode::GATEWAY_TIMEOUT);
            cap_unknown_publication_claim(state, &claimed).await;
            return Err(error);
        }
        abandon_publication_claim(state, &claimed).await;
        return Err(ApplicationError::from_protocol_failure(
            failure.clone(),
            athena_core_control::FailureCertainty::Known,
        )
        .with_http_status(StatusCode::CONFLICT));
    }

    let head_sha = match (operation, outcome) {
        (store::PublicationOperation::Publish, command_result::Outcome::GitPush(pushed))
            if Some(pushed.remote_head_sha.as_str()) == claimed.head_sha.as_deref()
                && crate::endpoint_transport::is_canonical_git_commit_id(
                    &pushed.remote_head_sha,
                ) =>
        {
            pushed.remote_head_sha
        }
        (
            store::PublicationOperation::Reconcile,
            command_result::Outcome::MaterializationReconciled(reconciled),
        ) if reconciled.materialization.as_ref()
            == Some(&claimed_materialization_fence(&claimed))
            && reconciled.remote_name == claimed.canonical_remote_name
            && reconciled.branch_name == claimed.branch_name
            && Some(reconciled.mode) == expected_reconcile_mode.map(|mode| mode as i32)
            && crate::endpoint_transport::is_canonical_git_commit_id(&reconciled.head_sha) =>
        {
            reconciled.head_sha
        }
        _ => {
            let error = ApplicationError::outcome_unknown_from_status(
                StatusCode::BAD_GATEWAY,
                "Session attachment host returned the wrong Git operation result.".to_owned(),
            );
            cap_unknown_publication_claim(state, &claimed).await;
            return Err(error);
        }
    };
    let pending_preparing_finalization = match operation {
        store::PublicationOperation::Publish => {
            match finalize_publication_contract(
                state,
                &claimed,
                &head_sha,
                staged_discovery.as_ref(),
                preparing,
            )
            .await
            {
                Ok(finalization) => finalization,
                Err(error) => {
                    return Err(finish_failed_publication_claim(state, &claimed, error).await)
                }
            }
        }
        store::PublicationOperation::Reconcile => {
            if let Err(error) =
                store::finalize_reconciled_head(state.store.pool(), &claimed, &head_sha).await
            {
                let error = ApplicationError::from_dispatched_store_mutation(error);
                return Err(finish_failed_publication_claim(state, &claimed, error).await);
            }
            None
        }
    };
    schedule_finalized_publication_discovery(state, &claimed, &pending_preparing_finalization);
    let payload = if pending_preparing_finalization.is_some() {
        Value::Null
    } else {
        publication_operation_reply(
            state,
            attachment_id,
            user_id,
            &claimed,
            &head_sha,
            operation,
            pinned_route,
        )
        .await?
    };
    Ok(PublicationCommandOutcome {
        payload,
        head_sha,
        pending_preparing_finalization,
    })
}
