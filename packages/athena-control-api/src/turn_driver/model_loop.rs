//! Claimed-directive model loop and its tool-result continuations.

use super::*;

/// Drive one claimed directive to completion. Loops continuation turns while the
/// frontier's outcome is `continue` (tool results must feed back to the model).
/// Every sample reads the current causal transcript boundary; there is no
/// product-level sample cap or secondary continuation directive path.
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub(super) async fn drive_directive(
    pool: &PgPool,
    gateway: &RuntimeWorkerGateway,
    edition: &EditionExtension,
    tool_executor: &SessionToolExecutor,
    transcript_id: Uuid,
    directive_id: Uuid,
    config: TurnDriverConfig,
) -> Result<DirectiveOutcome, StoreError> {
    let facts = session_facts(pool, transcript_id)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "SessionTranscript",
            id: transcript_id,
        })?;
    let model_access = model_access::resolve_test_model_access(
        pool,
        facts.team_id,
        facts.model_route_id,
        "test-credential",
    )
    .await?;
    let lifecycle_generation: i64 = sqlx::query_scalar!(
        "SELECT lifecycle_generation FROM session_transcripts WHERE id = $1",
        transcript_id
    )
    .fetch_one(pool)
    .await?;
    let candidate = runtime_claims::TranscriptRuntimeCandidate {
        transcript_id,
        team_id: facts.team_id,
        lifecycle_generation,
        adapter: model_access.adapter.clone(),
        requires_inference_worker: true,
    };
    let claim = match runtime_claims::try_claim_transcript(
        pool,
        &candidate,
        Uuid::new_v4(),
        i64::MAX,
        config.claim_lease_ttl,
    )
    .await?
    {
        runtime_claims::TranscriptClaimOutcome::Claimed(claim) => claim,
        outcome => {
            return Err(StoreError::Conflict(format!(
                "test transcript claim was not admitted: {outcome:?}"
            )))
        }
    };
    let snapshot = supervisor::TurnModelSnapshot {
        session_id: facts.session_id,
        transcript_id: facts.transcript_id,
        model_route_id: facts.model_route_id,
        team_id: facts.team_id,
        has_lab_access: facts.has_lab_access,
    };
    let driver_stop = tokio_util::sync::CancellationToken::new();
    let body = drive_directive_with_model_snapshot(
        pool,
        gateway,
        edition,
        tool_executor,
        &claim,
        transcript_id,
        directive_id,
        &model_access,
        &snapshot,
        &config,
        &driver_stop,
    );
    tokio::pin!(body);
    // Direct-driver tests bypass the production supervisor, which normally
    // renews this claim while provider retries or tool calls are in flight.
    let mut heartbeat = tokio::time::interval_at(
        tokio::time::Instant::now() + config.claim_heartbeat,
        config.claim_heartbeat,
    );
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            result = &mut body => return result,
            _ = heartbeat.tick() => {
                if !runtime_claims::renew_transcript_claim(pool, &claim, config.claim_lease_ttl).await? {
                    driver_stop.cancel();
                    return body.await;
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn drive_directive_with_model_snapshot(
    pool: &PgPool,
    gateway: &RuntimeWorkerGateway,
    edition: &EditionExtension,
    tool_executor: &SessionToolExecutor,
    claim: &runtime_claims::TranscriptDriverClaim,
    transcript_id: Uuid,
    directive_id: Uuid,
    model_access: &model_access::ResolvedModelAccess,
    snapshot: &supervisor::TurnModelSnapshot,
    _config: &TurnDriverConfig,
    driver_stop: &tokio_util::sync::CancellationToken,
) -> Result<DirectiveOutcome, StoreError> {
    if driver_stop.is_cancelled() {
        return Err(supervisor::driver_stopped_error());
    }
    supervisor::revalidate_turn_model_snapshot(pool, claim, transcript_id, snapshot).await?;
    let directive_kind = queue::directive_kind(pool, directive_id)
        .await?
        .ok_or_else(|| {
            StoreError::Conflict(format!(
                "claimed directive {directive_id} has no durable directive row"
            ))
        })?;
    let final_outcome = match drive_model_turns(
        pool,
        gateway,
        edition,
        tool_executor,
        claim,
        transcript_id,
        directive_id,
        model_access,
        &directive_kind,
        snapshot,
        driver_stop,
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(error) if is_interrupt_pending(&error) => DirectiveOutcome::Interrupt,
        Err(error) => return Err(error),
    };
    if final_outcome == DirectiveOutcome::Interrupt {
        apply_pending_interrupt(pool, claim, transcript_id).await?;
        publish_transcript_state(tool_executor.store(), gateway, transcript_id).await;
        return Ok(final_outcome);
    }
    if final_outcome != DirectiveOutcome::Wait {
        match complete_step(pool, claim, directive_id, final_outcome).await {
            Ok(()) => {}
            Err(error) if is_interrupt_pending(&error) => {
                apply_pending_interrupt(pool, claim, transcript_id).await?;
                publish_transcript_state(tool_executor.store(), gateway, transcript_id).await;
                return Ok(DirectiveOutcome::Interrupt);
            }
            Err(error) => return Err(error),
        }
        // Publish after the directive's terminal transition commits. A
        // pre-completion projection still reports the claimed directive as
        // active and can leave a live browser view stuck in `processing`.
        publish_transcript_state(tool_executor.store(), gateway, transcript_id).await;
    }
    Ok(final_outcome)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn drive_model_turns(
    pool: &PgPool,
    gateway: &RuntimeWorkerGateway,
    edition: &EditionExtension,
    tool_executor: &SessionToolExecutor,
    claim: &runtime_claims::TranscriptDriverClaim,
    transcript_id: Uuid,
    directive_id: Uuid,
    model_access: &model_access::ResolvedModelAccess,
    initial_directive_kind: &str,
    snapshot: &supervisor::TurnModelSnapshot,
    driver_stop: &tokio_util::sync::CancellationToken,
) -> Result<DirectiveOutcome, StoreError> {
    if driver_stop.is_cancelled() {
        return Err(supervisor::driver_stopped_error());
    }
    if model_access.model_route_id != snapshot.model_route_id {
        return Err(StoreError::TurnModelSnapshotChanged);
    }
    let model_policy = turns::ModelContextPolicy {
        context_window_tokens: model_access.context_window_tokens,
        auto_compact_input_tokens: model_access.auto_compact_input_tokens,
    };
    let mut directive_kind = initial_directive_kind;
    let mut force_compaction = false;
    let mut context_limit_recoveries = 0_u32;
    let mut completed_samples = 0_u64;
    let final_outcome = loop {
        let sample_index = completed_samples.checked_add(1).ok_or_else(|| {
            StoreError::Conflict("model sample sequence exhausted its wire identity".to_string())
        })?;
        if driver_stop.is_cancelled() {
            return Err(supervisor::driver_stopped_error());
        }
        let facts =
            supervisor::revalidate_turn_model_snapshot(pool, claim, transcript_id, snapshot)
                .await?;
        let mut compaction_passes = 0_u32;
        loop {
            match maybe_compact_before_turn(
                pool,
                gateway,
                edition,
                claim,
                &facts,
                transcript_id,
                directive_id,
                model_access,
                &model_policy,
                force_compaction,
                driver_stop,
            )
            .await
            {
                Ok(CompactionAdmission::NotRequired) => break,
                Ok(CompactionAdmission::Installed) => {
                    force_compaction = false;
                    compaction_passes += 1;
                    if compaction_passes < 3 {
                        continue;
                    }
                    let remaining_step = read_resolved_agent_step(
                        pool,
                        facts.session_id,
                        transcript_id,
                        model_access.model_route_id,
                    )
                    .await?;
                    if context_pressure_tokens(
                        pool,
                        transcript_id,
                        &remaining_step.context_inputs,
                        &remaining_step.visible_tool_revisions,
                    )
                    .await?
                        < model_policy.auto_compact_input_tokens
                    {
                        break;
                    }
                    terminalize_directive_with_notice(
                        pool,
                        tool_executor.store(),
                        gateway,
                        claim,
                        directive_id,
                        "error",
                        queue::DirectiveNotice::Message("This session still exceeds the selected model's context policy after three compaction checkpoints."),
                    )
                    .await?;
                    return Ok(DirectiveOutcome::Drop);
                }
                Ok(CompactionAdmission::RetryLater) => {
                    queue::complete_directive(pool, claim, directive_id, "pending").await?;
                    return Ok(DirectiveOutcome::Wait);
                }
                Ok(CompactionAdmission::Interrupted) => {
                    return Ok(DirectiveOutcome::Interrupt);
                }
                Ok(CompactionAdmission::PolicyDenied(message)) => {
                    terminalize_directive_with_notice(
                        pool,
                        tool_executor.store(),
                        gateway,
                        claim,
                        directive_id,
                        "error",
                        queue::DirectiveNotice::Message(&message),
                    )
                    .await?;
                    return Ok(DirectiveOutcome::Drop);
                }
                Err(error) if is_interrupt_pending(&error) => {
                    return Ok(DirectiveOutcome::Interrupt);
                }
                Err(error) if supervisor::is_transcript_runtime_claim_lost(&error) => {
                    return Err(error);
                }
                Err(error) => {
                    tracing::warn!(%error, %transcript_id, %directive_id,
                        "required session compaction failed closed");
                    terminalize_directive_with_notice(
                        pool,
                        tool_executor.store(),
                        gateway,
                        claim,
                        directive_id,
                        "error",
                        queue::DirectiveNotice::Message("Athena could not install the required context checkpoint, so it did not send an oversized model request."),
                    )
                    .await?;
                    return Ok(DirectiveOutcome::Drop);
                }
            }
        }
        // Credential resolution and dispatch use one exact route snapshot.
        // Re-admit immediately before handing the key to a worker so a model
        // change forces the supervisor to resolve a new credential instead of
        // reusing this one under fresh session facts.
        let facts =
            supervisor::revalidate_turn_model_snapshot(pool, claim, transcript_id, snapshot)
                .await?;
        let adapter = crate::runtime::inference_adapter_from_storage(&model_access.adapter)
            .map_err(StoreError::Validation)?;
        if !gateway.has_connected_worker_for_adapter(adapter).await {
            queue::complete_directive(pool, claim, directive_id, "pending").await?;
            return Ok(DirectiveOutcome::Wait);
        }
        let inputs = turns::turn_context_inputs(pool, facts.session_id, transcript_id).await?;
        if inputs.model_route_id != model_access.model_route_id {
            return Err(StoreError::TurnModelSnapshotChanged);
        }
        let focus = sample_focus(&inputs);
        let runtime_context = match build_session_runtime_context(
            tool_executor.store(),
            &facts,
            &focus.run_ids,
        )
        .await
        {
            Ok(context) => context,
            Err(StoreError::Database(error)) => {
                tracing::warn!(
                    %error,
                    %transcript_id,
                    %directive_id,
                    "session runtime context read failed; returning directive to pending"
                );
                queue::complete_directive(pool, claim, directive_id, "pending").await?;
                return Ok(DirectiveOutcome::Wait);
            }
            Err(error) => return Err(error),
        };
        let visible = session_context::visible_facts(&inputs, &runtime_context, &focus)?;
        let mut resolved_step = resolved_agent_step(inputs)?;
        let mut receipt =
            session_context::prepare(pool, claim, directive_id, &mut resolved_step, &visible)
                .await?;
        let context_inputs = &resolved_step.context_inputs;
        let admission_tokens = inference_admission::reserved_input_tokens(
            context_pressure_tokens(
                pool,
                transcript_id,
                context_inputs,
                &resolved_step.visible_tool_revisions,
            )
            .await?,
        );
        if driver_stop.is_cancelled() {
            return Err(supervisor::driver_stopped_error());
        }
        let stream_occurrence_id = Uuid::new_v4();
        let mut provider_attempt = 0_u32;
        let outcome = loop {
            provider_attempt += 1;
            if driver_stop.is_cancelled() {
                return Err(supervisor::driver_stopped_error());
            }
            if !queue::runtime_assignment_allowed(pool, claim, transcript_id, directive_id).await? {
                return Ok(DirectiveOutcome::Interrupt);
            }
            let Some(admission) = inference_admission::admit(
                pool,
                gateway,
                claim,
                directive_id,
                model_access.model_route_id,
                admission_tokens,
                driver_stop,
            )
            .await?
            else {
                return Ok(DirectiveOutcome::Interrupt);
            };
            supervisor::revalidate_turn_model_snapshot(pool, claim, transcript_id, snapshot)
                .await?;
            if let Some(message) = model_access::recheck_resolved_model_access_policy(
                pool,
                edition,
                snapshot.team_id,
                model_access,
            )
            .await?
            {
                terminalize_directive_with_notice(
                    pool,
                    tool_executor.store(),
                    gateway,
                    claim,
                    directive_id,
                    "error",
                    queue::DirectiveNotice::Message(&message),
                )
                .await?;
                return Ok(DirectiveOutcome::Drop);
            }
            let assigned = match dispatch_model_turn(
                gateway,
                ModelTurnDispatch {
                    thinking: resolved_step.thinking.as_ref(),
                    transcript_id,
                    directive_id,
                    stream_occurrence_id,
                    model_access,
                    directive_kind,
                    context_inputs: context_inputs.clone(),
                    sample_index,
                    context_limit_recovery_attempt: context_limit_recoveries,
                    provider_attempt,
                },
                pool,
                claim,
                receipt.take(),
            )
            .await
            {
                Ok(assigned) => assigned,
                Err(ModelTurnDispatchError::Assignment(_)) => {
                    queue::complete_directive(pool, claim, directive_id, "pending").await?;
                    return Ok(DirectiveOutcome::Wait);
                }
                Err(ModelTurnDispatchError::Receipt(error)) => return Err(error),
                Err(ModelTurnDispatchError::Contract(error)) => {
                    tracing::error!(%error, %transcript_id, %directive_id,
                        "canonical model-turn assignment was invalid");
                    terminalize_directive_with_notice(
                        pool,
                        tool_executor.store(),
                        gateway,
                        claim,
                        directive_id,
                        "error",
                        queue::DirectiveNotice::Message(INTERNAL_SESSION_FAILURE_NOTICE),
                    )
                    .await?;
                    return Ok(DirectiveOutcome::Drop);
                }
            };
            let observed = observe_provider_task(
                pool,
                gateway,
                claim,
                runtime_claims::ProviderActivity::Model,
                assigned,
                driver_stop,
            )
            .await?;
            admission.observe(pool, &observed).await;
            let retryable = match &observed {
                AwaitTaskOutcome::Finished(TaskOutcome::Failed(error)) => {
                    super::worker_failure(error).is_some_and(|failure| failure.retryable)
                }
                AwaitTaskOutcome::Finished(TaskOutcome::Cancelled | TaskOutcome::Lost) => true,
                _ => false,
            };
            if retryable && provider_attempt < MAX_PROVIDER_ATTEMPTS {
                if let Ok(payload) = session_assistant_text_reset_stream_payload(directive_id) {
                    gateway
                        .publish_active_session_payload(transcript_id, payload)
                        .await;
                }
                tokio::select! {
                    _ = driver_stop.cancelled() => return Err(supervisor::driver_stopped_error()),
                    _ = tokio::time::sleep(provider_retry_delay(provider_attempt)) => {}
                }
                continue;
            }
            break observed;
        };
        if matches!(&outcome, AwaitTaskOutcome::DriverStopped) {
            return Err(supervisor::driver_stopped_error());
        }
        supervisor::ensure_active_transcript_driver_claim(pool, claim, transcript_id).await?;
        let final_outcome = match outcome {
            AwaitTaskOutcome::DriverStopped => unreachable!("handled before claim revalidation"),
            AwaitTaskOutcome::Interrupted {
                interrupt_directive_id,
            } => {
                tracing::debug!(%transcript_id, %directive_id, %interrupt_directive_id,
                    "model task cancelled by matching durable interrupt");
                return Ok(DirectiveOutcome::Interrupt);
            }
            AwaitTaskOutcome::Finished(TaskOutcome::ModelTurn(result)) => {
                let (provider_disposition, truncation_reason) =
                    canonical_turn_disposition(&result)?;
                let provider_requests_continuation = provider_disposition == "continue";
                if truncation_reason == "context_limit" {
                    if context_limit_recoveries == 0 {
                        context_limit_recoveries += 1;
                        force_compaction = true;
                        if let Ok(payload) =
                            session_assistant_text_reset_stream_payload(directive_id)
                        {
                            gateway
                                .publish_active_session_payload(transcript_id, payload)
                                .await;
                        }
                        continue;
                    }
                    terminalize_directive_with_notice(
                        pool,
                        tool_executor.store(),
                        gateway,
                        claim,
                        directive_id,
                        "error",
                        queue::DirectiveNotice::Message("The selected model still rejected the compacted context, so Athena stopped without committing partial output."),
                    )
                    .await?;
                    return Ok(DirectiveOutcome::Drop);
                }
                completed_samples = sample_index;
                let has_tool_calls = result.content_blocks.iter().any(|block| {
                    matches!(
                        block.kind.as_ref(),
                        Some(worker_pb::model_content_block::Kind::ToolCall(_))
                    )
                });
                let outcome = match persist_and_run_frontier(
                    pool,
                    gateway,
                    edition,
                    tool_executor,
                    driver_stop,
                    claim,
                    &facts,
                    transcript_id,
                    directive_id,
                    stream_occurrence_id,
                    &resolved_step,
                    model_access,
                    result,
                )
                .await
                {
                    Ok(outcome) => outcome,
                    Err(error) if is_interrupt_pending(&error) => {
                        return Ok(DirectiveOutcome::Interrupt)
                    }
                    Err(error) => return Err(error),
                };
                if outcome == DirectiveOutcome::Continue {
                    match admit_pending_ingress_after_tool_frontier(
                        pool,
                        tool_executor.store(),
                        gateway,
                        claim,
                        transcript_id,
                        directive_id,
                    )
                    .await
                    {
                        Ok(()) => {}
                        Err(error) if is_interrupt_pending(&error) => {
                            return Ok(DirectiveOutcome::Interrupt)
                        }
                        Err(error) => return Err(error),
                    }
                }
                if provider_requests_continuation
                    && !has_tool_calls
                    && outcome == DirectiveOutcome::Complete
                {
                    directive_kind = "provider_continuation";
                    tracing::debug!(%transcript_id, %directive_id, provider_disposition,
                        sample_index, "scheduling provider-requested continuation");
                    DirectiveOutcome::Continue
                } else {
                    if outcome == DirectiveOutcome::Continue {
                        directive_kind = "tool_results";
                    }
                    outcome
                }
            }
            AwaitTaskOutcome::Finished(TaskOutcome::Failed(error)) => {
                if super::worker_failure(&error)
                    .is_some_and(|failure| failure.code == "provider_context_limit")
                    && context_limit_recoveries == 0
                {
                    context_limit_recoveries += 1;
                    force_compaction = true;
                    if let Ok(payload) = session_assistant_text_reset_stream_payload(directive_id) {
                        gateway
                            .publish_active_session_payload(transcript_id, payload)
                            .await;
                    }
                    continue;
                }
                let failure_category = model_failure_category(&error);
                let (transcript_status, notice) = model_failure_notice(&error);
                let failure = super::worker_failure(&error);
                tracing::warn!(
                    %transcript_id,
                    %directive_id,
                    failure_category,
                    code = failure.map(|failure| failure.code.as_str()).unwrap_or("invalid_failure"),
                    retryable = failure.is_some_and(|failure| failure.retryable),
                    provider_status = error.provider_status,
                    provider = %error.provider,
                    provider_request_id = %error.provider_request_id,
                    provider_error_type = %error.provider_error_type,
                    provider_error_code = %error.provider_error_code,
                    error = %failure.map(|failure| failure.message.as_str()).unwrap_or("worker returned an invalid failure"),
                    "session model turn failed"
                );
                terminalize_directive_with_notice(
                    pool,
                    tool_executor.store(),
                    gateway,
                    claim,
                    directive_id,
                    transcript_status,
                    queue::DirectiveNotice::Failure(&notice),
                )
                .await?;
                return Ok(DirectiveOutcome::Drop);
            }
            AwaitTaskOutcome::Finished(TaskOutcome::Cancelled | TaskOutcome::Lost) => {
                terminalize_directive_with_notice(
                    pool,
                    tool_executor.store(),
                    gateway,
                    claim,
                    directive_id,
                    "error",
                    queue::DirectiveNotice::Message("The runtime worker could not complete this model request after three attempts."),
                )
                .await?;
                return Ok(DirectiveOutcome::Drop);
            }
            AwaitTaskOutcome::Finished(_) => {
                return Err(StoreError::Conflict(
                    "worker returned the wrong result type for a model turn".to_string(),
                ));
            }
        };
        // `continue` means the tool results feed a continuation turn; any other
        // outcome (complete / wait for approval / fail) is terminal.
        if final_outcome != DirectiveOutcome::Continue {
            break final_outcome;
        }
    };
    Ok(final_outcome)
}
