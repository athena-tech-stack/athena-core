use super::*;

pub(super) fn is_transcript_runtime_claim_lost(error: &StoreError) -> bool {
    matches!(error, StoreError::TranscriptRuntimeClaimLost)
}

pub(super) fn driver_stopped_error() -> StoreError {
    StoreError::TranscriptRuntimeClaimLost
}

pub(super) async fn ensure_active_transcript_driver_claim(
    pool: &PgPool,
    claim: &runtime_claims::TranscriptDriverClaim,
    transcript_id: Uuid,
) -> Result<(), StoreError> {
    if claim.transcript_id != transcript_id
        || !runtime_claims::validate_transcript_claim(pool, claim).await?
    {
        return Err(StoreError::TranscriptRuntimeClaimLost);
    }
    Ok(())
}

async fn recover_unstarted_processing_or_apply_stop(
    pool: &PgPool,
    claim: &runtime_claims::TranscriptDriverClaim,
    transcript_id: Uuid,
) -> Result<Vec<Uuid>, StoreError> {
    loop {
        match queue::recover_unstarted_processing(pool, claim, transcript_id).await {
            Ok(requeued) => return Ok(requeued),
            Err(error) if is_interrupt_pending(&error) => {
                apply_pending_interrupt(pool, claim, transcript_id).await?;
            }
            Err(error) => return Err(error),
        }
    }
}

async fn reset_recovered_directive_streams(
    gateway: &RuntimeWorkerGateway,
    transcript_id: Uuid,
    directive_ids: &[Uuid],
) {
    for directive_id in directive_ids {
        if let Ok(payload) = session_assistant_text_reset_stream_payload(*directive_id) {
            gateway
                .publish_active_session_payload(transcript_id, payload)
                .await;
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TurnModelSnapshot {
    pub(super) session_id: Uuid,
    pub(super) transcript_id: Uuid,
    pub(super) model_route_id: Uuid,
    pub(super) team_id: Uuid,
    pub(super) has_lab_access: bool,
}

pub(super) struct TurnCredentials {
    pub(super) model_access: model_access::ResolvedModelAccess,
    pub(super) snapshot: TurnModelSnapshot,
}

pub(super) enum TurnCredentialResolution {
    Ready(TurnCredentials),
    Unavailable {
        message: String,
        snapshot: TurnModelSnapshot,
    },
}

impl TurnModelSnapshot {
    fn from_facts(facts: &SessionFacts) -> Self {
        Self {
            session_id: facts.session_id,
            transcript_id: facts.transcript_id,
            model_route_id: facts.model_route_id,
            team_id: facts.team_id,
            has_lab_access: facts.has_lab_access,
        }
    }
}

pub(super) async fn revalidate_turn_model_snapshot(
    pool: &PgPool,
    claim: &runtime_claims::TranscriptDriverClaim,
    transcript_id: Uuid,
    snapshot: &TurnModelSnapshot,
) -> Result<SessionFacts, StoreError> {
    if transcript_id != snapshot.transcript_id {
        return Err(StoreError::TurnModelSnapshotChanged);
    }
    let mut tx = pool.begin().await?;
    athena_core_control_service::store::session_lifecycle::lock_active_transcript_for_session(
        &mut tx,
        snapshot.session_id,
        transcript_id,
    )
    .await?;
    runtime_claims::require_transcript_claim_tx(&mut tx, claim, transcript_id).await?;
    let current = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid, Uuid, Uuid, Uuid, Uuid, bool),
        "SELECT session.id, transcript.id, transcript.model_route_id, \
                transcript.user_id, session.lab_id, lab.team_id, \
                EXISTS (SELECT 1 FROM effective_lab_members member \
                        WHERE member.lab_id = session.lab_id \
                          AND member.user_id = transcript.user_id) \
         FROM athena_sessions session \
         JOIN session_transcripts transcript \
           ON transcript.id = $2 AND transcript.session_id = session.id \
         JOIN labs lab ON lab.id = session.lab_id \
         WHERE session.id = $1",
        snapshot.session_id,
        transcript_id
    )
    .fetch_one(&mut *tx)
    .await?;
    if current.1 != snapshot.transcript_id
        || current.2 != snapshot.model_route_id
        || current.5 != snapshot.team_id
        || current.6 != snapshot.has_lab_access
    {
        tx.rollback().await?;
        return Err(StoreError::TurnModelSnapshotChanged);
    }
    let mode = athena_core_control_service::store::agent_tree::lineage_tx(&mut tx, transcript_id)
        .await?
        .approval_mode()?;
    tx.commit().await?;
    Ok(SessionFacts {
        session_id: current.0,
        transcript_id: current.1,
        model_route_id: current.2,
        user_id: current.3,
        lab_id: current.4,
        team_id: current.5,
        has_lab_access: current.6,
        approval_mode: mode.as_str().to_owned(),
    })
}

pub(super) fn is_turn_model_snapshot_change(error: &StoreError) -> bool {
    matches!(error, StoreError::TurnModelSnapshotChanged)
}

async fn model_display_name(pool: &PgPool, model_route_id: Uuid) -> Result<String, StoreError> {
    let label: Option<String> = sqlx::query_scalar!(
        "SELECT model.label FROM model_routes route \
         JOIN models model ON model.id = route.model_id WHERE route.id = $1",
        model_route_id
    )
    .fetch_optional(pool)
    .await?;
    Ok(label.unwrap_or_else(|| model_route_id.to_string()))
}

/// Resolve the exact transcript-owned model. Unavailable selections fail
/// explicitly and are never replaced or mutated at runtime.
pub(super) async fn resolve_turn_credentials(
    pool: &PgPool,
    cipher: Option<&athena_core_control_service::crypto::CredentialCipher>,
    inference: &crate::config::InferenceConfig,
    edition: &EditionExtension,
    transcript_id: Uuid,
) -> Result<TurnCredentialResolution, StoreError> {
    let facts = session_facts(pool, transcript_id)
        .await?
        .ok_or_else(|| StoreError::NotFound {
            entity: "SessionTranscript",
            id: transcript_id,
        })?;
    if !facts.has_lab_access {
        return Ok(TurnCredentialResolution::Unavailable {
            message: "You no longer have access to this session's lab.".to_string(),
            snapshot: TurnModelSnapshot::from_facts(&facts),
        });
    }
    match model_access::resolve_model_access(
        pool,
        cipher,
        inference,
        edition,
        facts.team_id,
        facts.lab_id,
        facts.model_route_id,
    )
    .await?
    {
        model_access::ModelAccessResolution::Ready(model_access) => {
            return Ok(TurnCredentialResolution::Ready(TurnCredentials {
                model_access,
                snapshot: TurnModelSnapshot::from_facts(&facts),
            }));
        }
        model_access::ModelAccessResolution::PolicyDenied { message } => {
            return Ok(TurnCredentialResolution::Unavailable {
                message,
                snapshot: TurnModelSnapshot::from_facts(&facts),
            });
        }
        model_access::ModelAccessResolution::RouteUnavailable => {}
    }
    let unavailable_display = model_display_name(pool, facts.model_route_id).await?;
    Ok(TurnCredentialResolution::Unavailable {
        message: format!(
            "Agent model \"{unavailable_display}\" is unavailable. Select an available model for this agent before retrying."
        ),
        snapshot: TurnModelSnapshot::from_facts(&facts),
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn resume_permission_response(
    pool: &PgPool,
    gateway: &RuntimeWorkerGateway,
    edition: &EditionExtension,
    tool_executor: &SessionToolExecutor,
    claim: &runtime_claims::TranscriptDriverClaim,
    transcript_id: Uuid,
    response_directive_id: Uuid,
    model_access: &model_access::ResolvedModelAccess,
    snapshot: &TurnModelSnapshot,
    _config: TurnDriverConfig,
    driver_stop: &tokio_util::sync::CancellationToken,
) -> Result<bool, StoreError> {
    let payload: Value = sqlx::query_scalar!(
        "SELECT payload FROM session_directives WHERE id = $1 AND transcript_id = $2",
        response_directive_id,
        transcript_id
    )
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| StoreError::NotFound {
        entity: "SessionDirective",
        id: response_directive_id,
    })?;
    let request_id = payload
        .get("request_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|request_id| !request_id.is_empty())
        .ok_or_else(|| {
            StoreError::Validation("permission response request_id is required".to_string())
        })?;
    let approved = payload
        .get("approved")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let response_turn_id: Option<Uuid> = sqlx::query_scalar!(
        "SELECT turn_id FROM session_pending_requests \
         WHERE request_id = $1 AND kind = 'permission_request' LIMIT 1",
        request_id
    )
    .fetch_optional(pool)
    .await?;
    let mut published_through_seq = match response_turn_id {
        Some(turn_id) => latest_turn_item_seq(pool, turn_id).await?,
        None => 0,
    };
    let resumed = permissions::resume_approval(
        pool,
        claim,
        transcript_id,
        response_directive_id,
        request_id,
        approved,
    )
    .await?;
    published_through_seq = publish_turn_entries(
        pool,
        gateway,
        transcript_id,
        resumed.turn_id,
        published_through_seq,
    )
    .await;
    queue::complete_directive(pool, claim, response_directive_id, "processed").await?;
    if resumed.waiting_for_more {
        return Ok(true);
    }
    let Some(source_directive_id) = resumed.source_directive_id else {
        turns::set_turn_phase(pool, claim, resumed.turn_id, "failed", true).await?;
        return Ok(false);
    };
    let Some(facts) = session_facts(pool, transcript_id).await? else {
        queue::complete_directive(pool, claim, source_directive_id, "failed").await?;
        return Ok(false);
    };
    let mut outcome = match run_frontier(
        pool,
        gateway,
        tool_executor,
        driver_stop,
        claim,
        &facts,
        transcript_id,
        source_directive_id,
        resumed.turn_id,
        published_through_seq,
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(error) if is_interrupt_pending(&error) => DirectiveOutcome::Interrupt,
        Err(error) => return Err(error),
    };
    if outcome == DirectiveOutcome::Continue {
        match admit_pending_ingress_after_tool_frontier(
            pool,
            tool_executor.store(),
            gateway,
            claim,
            transcript_id,
            source_directive_id,
        )
        .await
        {
            Ok(()) => {}
            Err(error) if is_interrupt_pending(&error) => outcome = DirectiveOutcome::Interrupt,
            Err(error) => return Err(error),
        }
    }
    if outcome == DirectiveOutcome::Continue {
        outcome = match drive_model_turns(
            pool,
            gateway,
            edition,
            tool_executor,
            claim,
            transcript_id,
            source_directive_id,
            model_access,
            "tool_results",
            snapshot,
            driver_stop,
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(error) if is_interrupt_pending(&error) => DirectiveOutcome::Interrupt,
            Err(error) => return Err(error),
        };
    }
    if outcome == DirectiveOutcome::Interrupt {
        apply_pending_interrupt(pool, claim, transcript_id).await?;
        return Ok(false);
    }
    let waiting = outcome == DirectiveOutcome::Wait;
    if !waiting {
        complete_step(pool, claim, source_directive_id, outcome).await?;
    }
    Ok(waiting)
}

#[derive(sqlx::FromRow)]
struct RecoverableTurnRow {
    turn_id: Uuid,
    source_directive_id: Uuid,
    phase: String,
    provider_disposition: String,
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn recover_active_turn(
    pool: &PgPool,
    gateway: &RuntimeWorkerGateway,
    edition: &EditionExtension,
    tool_executor: &SessionToolExecutor,
    claim: &runtime_claims::TranscriptDriverClaim,
    transcript_id: Uuid,
    model_access: &model_access::ResolvedModelAccess,
    snapshot: &TurnModelSnapshot,
    _config: TurnDriverConfig,
    driver_stop: &tokio_util::sync::CancellationToken,
) -> Result<bool, StoreError> {
    let Some(turn) = sqlx::query_as!(
        RecoverableTurnRow,
        "SELECT turn.id AS turn_id, turn.source_directive_id AS \"source_directive_id!\", \
                turn.phase, turn.provider_disposition \
         FROM session_turns turn \
         JOIN session_directives directive ON directive.id = turn.source_directive_id \
         WHERE turn.transcript_id = $1 AND directive.status = 'processing' \
         ORDER BY turn.turn_index DESC LIMIT 1",
        transcript_id
    )
    .fetch_optional(pool)
    .await?
    else {
        return Ok(false);
    };
    if matches!(
        turn.phase.as_str(),
        "waiting_approval" | "waiting_session_question"
    ) {
        return Ok(false);
    }
    let Some(facts) = session_facts(pool, transcript_id).await? else {
        queue::complete_directive(pool, claim, turn.source_directive_id, "failed").await?;
        return Ok(false);
    };
    let calls = turns::list_turn_calls(pool, turn.turn_id).await?;
    let mut published_through_seq = latest_turn_item_seq(pool, turn.turn_id).await?;
    let mut mutation_outcome_unknown = false;
    if turn.phase == "scheduling" {
        for call in calls.iter().filter(|call| call.state == "running") {
            let read_only = tool_call_is_read_only(call);
            if read_only && call.execution_attempt_count <= 1 {
                turns::requeue_interrupted_read_only_call(
                    pool,
                    claim,
                    facts.session_id,
                    transcript_id,
                    turn.turn_id,
                    call.id,
                )
                .await?;
                continue;
            }
            mutation_outcome_unknown |= !read_only;
            let ExecutedToolCall::Completed {
                output,
                is_error,
                call_state,
                status,
                deferred_question: None,
            } = uncertain_tool_call_result(call)
            else {
                unreachable!("uncertain tool projection is terminal")
            };
            let (result_block, item_payload) = durable_tool_result(call, &output, is_error, status);
            if let Err(error) = turns::complete_call_result(
                pool,
                claim,
                turns::CompleteCallResult {
                    session_id: facts.session_id,
                    transcript_id,
                    directive_id: turn.source_directive_id,
                    turn_id: turn.turn_id,
                    turn_call_id: call.id,
                    tool_index: call.tool_index,
                    state: call_state,
                    result_block: &result_block,
                    item_payload: &item_payload,
                    deferred_question: None,
                },
            )
            .await
            {
                if is_interrupt_pending(&error) {
                    apply_pending_interrupt(pool, claim, transcript_id).await?;
                    return Ok(false);
                }
                return Err(error);
            }
        }
    }
    published_through_seq = publish_turn_entries(
        pool,
        gateway,
        transcript_id,
        turn.turn_id,
        published_through_seq,
    )
    .await;
    if mutation_outcome_unknown {
        complete_step(
            pool,
            claim,
            turn.source_directive_id,
            DirectiveOutcome::Fail,
        )
        .await?;
        return Ok(false);
    }
    let provider_requests_continuation = turn.provider_disposition == "continue";
    let mut outcome = if turn.phase == "complete" {
        if provider_requests_continuation || calls.iter().any(|call| call.result_block.is_some()) {
            DirectiveOutcome::Continue
        } else {
            DirectiveOutcome::Complete
        }
    } else if turn.phase == "scheduling" {
        match run_frontier(
            pool,
            gateway,
            tool_executor,
            driver_stop,
            claim,
            &facts,
            transcript_id,
            turn.source_directive_id,
            turn.turn_id,
            published_through_seq,
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(error) if is_interrupt_pending(&error) => DirectiveOutcome::Interrupt,
            Err(error) => return Err(error),
        }
    } else {
        DirectiveOutcome::Fail
    };
    if outcome == DirectiveOutcome::Continue {
        match admit_pending_ingress_after_tool_frontier(
            pool,
            tool_executor.store(),
            gateway,
            claim,
            transcript_id,
            turn.source_directive_id,
        )
        .await
        {
            Ok(()) => {}
            Err(error) if is_interrupt_pending(&error) => outcome = DirectiveOutcome::Interrupt,
            Err(error) => return Err(error),
        }
    }
    if outcome == DirectiveOutcome::Continue {
        let continuation_kind = if provider_requests_continuation
            && !calls.iter().any(|call| call.result_block.is_some())
        {
            "provider_continuation"
        } else {
            "tool_results"
        };
        outcome = match drive_model_turns(
            pool,
            gateway,
            edition,
            tool_executor,
            claim,
            transcript_id,
            turn.source_directive_id,
            model_access,
            continuation_kind,
            snapshot,
            driver_stop,
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(error) if is_interrupt_pending(&error) => DirectiveOutcome::Interrupt,
            Err(error) => return Err(error),
        };
    }
    if outcome == DirectiveOutcome::Interrupt {
        apply_pending_interrupt(pool, claim, transcript_id).await?;
        return Ok(false);
    }
    let waiting = outcome == DirectiveOutcome::Wait;
    if !waiting {
        complete_step(pool, claim, turn.source_directive_id, outcome).await?;
    }
    Ok(waiting)
}

/// Resolve the transcript's exact inference route, then drive it until a
/// durable boundary is reached.
/// until the queue is dry or reaches a human boundary.
async fn drive_claimed_transcript_loop(
    pool: PgPool,
    gateway: RuntimeWorkerGateway,
    edition: EditionExtension,
    tool_executor: SessionToolExecutor,
    cipher: Option<std::sync::Arc<athena_core_control_service::crypto::CredentialCipher>>,
    inference: std::sync::Arc<crate::config::InferenceConfig>,
    transcript_id: Uuid,
    config: TurnDriverConfig,
    claim: &runtime_claims::TranscriptDriverClaim,
    driver_stop: &tokio_util::sync::CancellationToken,
) {
    if claim.transcript_id != transcript_id {
        tracing::error!(%transcript_id, claim_transcript_id = %claim.transcript_id,
            "transcript driver claim identity mismatch");
        return;
    }
    match runtime_claims::validate_transcript_claim(&pool, claim).await {
        Ok(true) => {}
        Ok(false) => return,
        Err(error) => {
            tracing::warn!(%error, %transcript_id, "transcript runtime claim validation failed");
            return;
        }
    }
    match athena_core_control_service::store::session_lifecycle::active_transcript_lifecycle_generation(
        &pool,
        transcript_id,
    )
    .await
    {
        Ok(Some(_)) => {}
        Ok(None) => return,
        Err(error) => {
            tracing::warn!(%error, %transcript_id, "transcript lifecycle admission failed");
            return;
        }
    }
    // Stop/interrupt never depends on model access. Recovery checks for it
    // while holding the same transcript lifecycle lock used to requeue an
    // unstarted source, closing the Stop-vs-recovery race at one durable
    // boundary.
    match recover_unstarted_processing_or_apply_stop(&pool, claim, transcript_id).await {
        Ok(requeued) => {
            reset_recovered_directive_streams(&gateway, transcript_id, &requeued).await;
        }
        Err(error) if is_transcript_runtime_claim_lost(&error) => return,
        Err(error) => {
            tracing::warn!(%error, %transcript_id, "unstarted transcript recovery failed");
            return;
        }
    }

    const MAX_CREDENTIAL_SNAPSHOT_ATTEMPTS: usize = 4;
    'credential_snapshot: for credential_attempt in 0..MAX_CREDENTIAL_SNAPSHOT_ATTEMPTS {
        let credentials = match resolve_turn_credentials(
            &pool,
            cipher.as_deref(),
            &inference,
            &edition,
            transcript_id,
        )
        .await
        {
            Ok(TurnCredentialResolution::Ready(credentials)) => credentials,
            Ok(TurnCredentialResolution::Unavailable { message, snapshot }) => {
                match revalidate_turn_model_snapshot(&pool, claim, transcript_id, &snapshot).await {
                    Ok(_) => {}
                    Err(error) if is_turn_model_snapshot_change(&error) => {
                        continue 'credential_snapshot;
                    }
                    Err(error) => {
                        tracing::error!(%error, %transcript_id, "transcript model snapshot validation failed");
                        return;
                    }
                }
                let processing: Option<Uuid> = match sqlx::query_scalar!(
                    "SELECT id FROM session_directives \
                 WHERE transcript_id = $1 AND status = 'processing' \
                 ORDER BY started_at ASC NULLS LAST, created_at ASC LIMIT 1",
                    transcript_id
                )
                .fetch_optional(&pool)
                .await
                {
                    Ok(processing) => processing,
                    Err(error) => {
                        tracing::error!(%error, %transcript_id,
                            "processing directive lookup failed without model access");
                        return;
                    }
                };
                let directive_id = match processing {
                    Some(directive_id) => Some(directive_id),
                    None => match claim_step(&pool, claim, transcript_id).await {
                        Ok(DriverStep::Claimed { directive_id, .. }) => Some(directive_id),
                        Ok(DriverStep::ClaimLost) => continue 'credential_snapshot,
                        Ok(DriverStep::Idle) => None,
                        Err(error) if is_transcript_runtime_claim_lost(&error) => return,
                        Err(error) => {
                            tracing::error!(%error, %transcript_id,
                                "directive claim failed without model access");
                            return;
                        }
                    },
                };
                if let Some(directive_id) = directive_id {
                    match queue::directive_kind(&pool, directive_id).await {
                        Ok(Some(kind)) if kind == "interrupt" => match queue::interrupt_transcript(
                            &pool,
                            claim,
                            transcript_id,
                            directive_id,
                        )
                        .await
                        {
                            Ok(()) => {}
                            Err(error) if is_transcript_runtime_claim_lost(&error) => return,
                            Err(error) => {
                                tracing::warn!(%error, %transcript_id, %directive_id,
                                        "Stop failed without model access");
                                return;
                            }
                        },
                        Ok(Some(_)) => match terminalize_directive_with_notice(
                            &pool,
                            tool_executor.store(),
                            &gateway,
                            claim,
                            directive_id,
                            "error",
                            queue::DirectiveNotice::Message(&message),
                        )
                        .await
                        {
                            Ok(()) => {}
                            Err(error) if is_transcript_runtime_claim_lost(&error) => return,
                            Err(error) if is_interrupt_pending(&error) => {
                                match apply_pending_interrupt(&pool, claim, transcript_id).await {
                                    Ok(()) => {}
                                    Err(error) if is_transcript_runtime_claim_lost(&error) => {
                                        return;
                                    }
                                    Err(error) => {
                                        tracing::warn!(%error, %transcript_id,
                                            "could not apply pending Stop without model access");
                                        return;
                                    }
                                }
                            }
                            Err(error) => {
                                tracing::error!(%error, %transcript_id, %directive_id,
                                    "directive terminalization failed without model access");
                                return;
                            }
                        },
                        Ok(None) => {
                            tracing::warn!(%transcript_id, %directive_id,
                                "claimed directive disappeared before model-access handling");
                            return;
                        }
                        Err(error) => {
                            tracing::error!(%error, %transcript_id, %directive_id,
                                "directive kind lookup failed without model access");
                            return;
                        }
                    }
                }
                publish_transcript_state(tool_executor.store(), &gateway, transcript_id).await;
                return;
            }
            Err(error) => {
                tracing::error!(%error, %transcript_id, "transcript model access resolution failed");
                publish_transcript_state(tool_executor.store(), &gateway, transcript_id).await;
                return;
            }
        };
        let TurnCredentials {
            model_access,
            snapshot,
        } = credentials;
        match revalidate_turn_model_snapshot(&pool, claim, transcript_id, &snapshot).await {
            Ok(_) => {}
            Err(error) if is_turn_model_snapshot_change(&error) => {
                continue 'credential_snapshot;
            }
            Err(error) => {
                tracing::error!(%error, %transcript_id, "transcript model snapshot validation failed");
                return;
            }
        }
        match recover_active_turn(
            &pool,
            &gateway,
            &edition,
            &tool_executor,
            claim,
            transcript_id,
            &model_access,
            &snapshot,
            config,
            driver_stop,
        )
        .await
        {
            Ok(true) => {
                publish_transcript_state(tool_executor.store(), &gateway, transcript_id).await;
                return;
            }
            Ok(false) => {}
            Err(error) if is_turn_model_snapshot_change(&error) => {
                match recover_unstarted_processing_or_apply_stop(&pool, claim, transcript_id).await
                {
                    Ok(requeued) => {
                        reset_recovered_directive_streams(&gateway, transcript_id, &requeued).await;
                    }
                    Err(error) if is_transcript_runtime_claim_lost(&error) => return,
                    Err(error) => {
                        tracing::warn!(%error, %transcript_id,
                            "unstarted transcript recovery failed after model change");
                        publish_transcript_state(tool_executor.store(), &gateway, transcript_id)
                            .await;
                        return;
                    }
                }
                continue 'credential_snapshot;
            }
            Err(error) if is_transcript_runtime_claim_lost(&error) => return,
            Err(error) if is_interrupt_pending(&error) => {
                match apply_pending_interrupt(&pool, claim, transcript_id).await {
                    Ok(()) => {}
                    Err(error) if is_transcript_runtime_claim_lost(&error) => return,
                    Err(error) => {
                        tracing::warn!(%error, %transcript_id,
                            "could not apply pending Stop after recovery fence");
                        return;
                    }
                }
                publish_transcript_state(tool_executor.store(), &gateway, transcript_id).await;
                return;
            }
            Err(error) => {
                tracing::error!(%error, %transcript_id, "active turn recovery failed");
                publish_transcript_state(tool_executor.store(), &gateway, transcript_id).await;
                return;
            }
        }
        let mut snapshot_changed = false;
        loop {
            match claim_step(&pool, claim, transcript_id).await {
                Ok(DriverStep::Claimed { directive_id, .. }) => {
                    publish_transcript_state(tool_executor.store(), &gateway, transcript_id).await;
                    match queue::directive_kind(&pool, directive_id).await {
                        Ok(Some(kind)) if kind == "interrupt" => match queue::interrupt_transcript(
                            &pool,
                            claim,
                            transcript_id,
                            directive_id,
                        )
                        .await
                        {
                            Ok(()) => {}
                            Err(error) if is_transcript_runtime_claim_lost(&error) => return,
                            Err(error) => {
                                tracing::warn!(%error, %transcript_id, %directive_id,
                                        "claimed Stop transition failed");
                                return;
                            }
                        },
                        Ok(Some(kind)) if kind == "permission_response" => {
                            match resume_permission_response(
                                &pool,
                                &gateway,
                                &edition,
                                &tool_executor,
                                claim,
                                transcript_id,
                                directive_id,
                                &model_access,
                                &snapshot,
                                config,
                                driver_stop,
                            )
                            .await
                            {
                                Ok(true) => break,
                                Ok(false) => {}
                                Err(error) if is_turn_model_snapshot_change(&error) => {
                                    snapshot_changed = true;
                                    break;
                                }
                                Err(error) if is_transcript_runtime_claim_lost(&error) => return,
                                Err(error) if is_interrupt_pending(&error) => {
                                    match apply_pending_interrupt(&pool, claim, transcript_id).await
                                    {
                                        Ok(()) => {}
                                        Err(error) if is_transcript_runtime_claim_lost(&error) => {
                                            return;
                                        }
                                        Err(error) => {
                                            tracing::warn!(%error, %transcript_id,
                                                "could not apply pending Stop after permission fence");
                                            return;
                                        }
                                    }
                                    break;
                                }
                                Err(error) => {
                                    tracing::error!(
                                        %error,
                                        %transcript_id,
                                        %directive_id,
                                        "permission response directive failed"
                                    );
                                    if terminalize_directive_with_notice(
                                        &pool,
                                        tool_executor.store(),
                                        &gateway,
                                        claim,
                                        directive_id,
                                        "error",
                                        queue::DirectiveNotice::Message(
                                            INTERNAL_SESSION_FAILURE_NOTICE,
                                        ),
                                    )
                                    .await
                                    .is_err()
                                    {
                                        let _ = queue::complete_directive(
                                            &pool,
                                            claim,
                                            directive_id,
                                            "failed",
                                        )
                                        .await;
                                    }
                                }
                            }
                        }
                        Ok(Some(_)) => {
                            match drive_directive_with_model_snapshot(
                                &pool,
                                &gateway,
                                &edition,
                                &tool_executor,
                                claim,
                                transcript_id,
                                directive_id,
                                &model_access,
                                &snapshot,
                                &config,
                                driver_stop,
                            )
                            .await
                            {
                                Ok(outcome) if outcome == DirectiveOutcome::Wait => break,
                                Ok(_) => {}
                                Err(error) if is_turn_model_snapshot_change(&error) => {
                                    snapshot_changed = true;
                                    break;
                                }
                                Err(error) if is_transcript_runtime_claim_lost(&error) => return,
                                Err(error) if is_interrupt_pending(&error) => {
                                    match apply_pending_interrupt(&pool, claim, transcript_id).await
                                    {
                                        Ok(()) => {}
                                        Err(error) if is_transcript_runtime_claim_lost(&error) => {
                                            return;
                                        }
                                        Err(error) => {
                                            tracing::warn!(%error, %transcript_id,
                                                "could not apply pending Stop after checkpoint fence");
                                            return;
                                        }
                                    }
                                    break;
                                }
                                Err(error) => {
                                    tracing::error!(
                                        %error,
                                        %transcript_id,
                                        %directive_id,
                                        "session directive failed"
                                    );
                                    if terminalize_directive_with_notice(
                                        &pool,
                                        tool_executor.store(),
                                        &gateway,
                                        claim,
                                        directive_id,
                                        "error",
                                        queue::DirectiveNotice::Message(
                                            INTERNAL_SESSION_FAILURE_NOTICE,
                                        ),
                                    )
                                    .await
                                    .is_err()
                                    {
                                        let _ = queue::complete_directive(
                                            &pool,
                                            claim,
                                            directive_id,
                                            "failed",
                                        )
                                        .await;
                                    }
                                }
                            }
                        }
                        Ok(None) => {
                            tracing::warn!(%transcript_id, %directive_id,
                                "claimed directive disappeared before dispatch");
                            return;
                        }
                        Err(error) => {
                            tracing::error!(%error, %transcript_id, %directive_id,
                                "claimed directive kind lookup failed");
                            return;
                        }
                    }
                }
                Ok(DriverStep::ClaimLost) => continue,
                Ok(DriverStep::Idle) => break,
                Err(error) if is_transcript_runtime_claim_lost(&error) => return,
                Err(error) => {
                    tracing::error!(%error, %transcript_id, "transcript directive claim failed");
                    return;
                }
            }
        }
        if snapshot_changed {
            match recover_unstarted_processing_or_apply_stop(&pool, claim, transcript_id).await {
                Ok(requeued) => {
                    reset_recovered_directive_streams(&gateway, transcript_id, &requeued).await;
                }
                Err(error) if is_transcript_runtime_claim_lost(&error) => return,
                Err(error) => {
                    tracing::warn!(%error, %transcript_id,
                        "unstarted transcript recovery failed after model change");
                    break 'credential_snapshot;
                }
            }
            if credential_attempt + 1 == MAX_CREDENTIAL_SNAPSHOT_ATTEMPTS {
                tracing::warn!(
                    %transcript_id,
                    "transcript model changed repeatedly while preparing provider dispatch"
                );
                break 'credential_snapshot;
            }
            continue 'credential_snapshot;
        }
        break 'credential_snapshot;
    }
    publish_transcript_state(tool_executor.store(), &gateway, transcript_id).await;
}

/// Run one transcript while renewing its durable ownership proof. Queue wait is
/// outside this function and therefore outside directive/model timeouts.
pub async fn run_transcript_loop(
    pool: PgPool,
    gateway: RuntimeWorkerGateway,
    edition: EditionExtension,
    tool_executor: SessionToolExecutor,
    cipher: Option<std::sync::Arc<athena_core_control_service::crypto::CredentialCipher>>,
    inference: std::sync::Arc<crate::config::InferenceConfig>,
    transcript_id: Uuid,
    config: TurnDriverConfig,
    claim: runtime_claims::TranscriptDriverClaim,
    cancellation: tokio_util::sync::CancellationToken,
    shutdown: tokio_util::sync::CancellationToken,
) {
    let _active_driver_metric = crate::edge::middleware::metrics::active_transcript_driver();
    let driver_stop = tokio_util::sync::CancellationToken::new();
    let body = drive_claimed_transcript_loop(
        pool.clone(),
        gateway,
        edition,
        tool_executor,
        cipher,
        inference,
        transcript_id,
        config,
        &claim,
        &driver_stop,
    );
    tokio::pin!(body);
    let mut heartbeat = tokio::time::interval_at(
        tokio::time::Instant::now() + config.claim_heartbeat,
        config.claim_heartbeat,
    );
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut stop_requested = false;
    loop {
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                stop_requested = true;
                driver_stop.cancel();
                break;
            }
            _ = shutdown.cancelled() => {
                stop_requested = true;
                driver_stop.cancel();
                break;
            }
            _ = heartbeat.tick() => {
                match runtime_claims::renew_transcript_claim(&pool, &claim, config.claim_lease_ttl).await {
                    Ok(true) => {}
                    Ok(false) => {
                        tracing::warn!(%transcript_id, claim_token = %claim.claim_token,
                            "transcript runtime claim was fenced");
                        stop_requested = true;
                        driver_stop.cancel();
                        break;
                    }
                    Err(error) => {
                        tracing::warn!(%error, %transcript_id,
                            "transcript runtime claim heartbeat failed");
                        stop_requested = true;
                        driver_stop.cancel();
                        break;
                    }
                }
            }
            _ = &mut body => break,
        }
    }
    if stop_requested {
        (&mut body).await;
    }
    if let Err(error) = runtime_claims::release_transcript_claim(&pool, &claim).await {
        tracing::warn!(%error, %transcript_id, "transcript runtime claim release failed");
    }
}

/// Start the cross-replica transcript coordinator. PostgreSQL directives are
/// the unbounded queue; this process only creates tasks after both local and
/// team-wide capacity have been acquired.
pub fn spawn_pending_transcript_scheduler(
    pool: PgPool,
    gateway: RuntimeWorkerGateway,
    edition: EditionExtension,
    tool_executor: SessionToolExecutor,
    cipher: Option<std::sync::Arc<athena_core_control_service::crypto::CredentialCipher>>,
    inference: std::sync::Arc<crate::config::InferenceConfig>,
    runtime: RuntimePlaneState,
    config: TurnDriverConfig,
) -> tokio::task::JoinHandle<()> {
    let local_capacity = std::sync::Arc::new(tokio::sync::Semaphore::new(
        config.transcript_capacity_per_replica,
    ));
    let shutdown = runtime.shutdown.clone();
    let process_id = runtime.process_id;
    let scheduler_wake = runtime.transcript_scheduler_wake.clone();
    let transcript_runtimes = runtime.transcript_runtimes.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(config.scheduler_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut transcript_tasks = tokio::task::JoinSet::new();
        // Resume each pass after the last team considered. When local capacity
        // fills partway through a round, the next wake therefore serves the
        // remaining teams before wrapping to lower UUIDs.
        let mut fair_cursor = None;
        loop {
            while transcript_tasks.try_join_next().is_some() {}
            tokio::select! {
                _ = ticker.tick() => {}
                _ = scheduler_wake.notified() => {}
                _ = shutdown.cancelled() => break,
            }

            let mut saturated_teams = std::collections::HashSet::<Uuid>::new();
            let mut skipped_transcripts = std::collections::HashSet::<Uuid>::new();
            let mut team_limits = std::collections::HashMap::<Uuid, i64>::new();
            let available_adapters = gateway.connected_worker_adapters().await;
            let available_adapter_names = available_adapters
                .iter()
                .filter_map(|adapter| crate::runtime::inference_adapter_storage_name(*adapter).ok())
                .map(str::to_string)
                .collect::<Vec<_>>();
            'drain: loop {
                if local_capacity.available_permits() == 0 || shutdown.is_cancelled() {
                    break;
                }
                let round_start = fair_cursor;
                let mut after_team_id = round_start;
                let mut through_team_id = None;
                let mut wrapped = round_start.is_none();
                let mut saw_candidate = false;
                loop {
                    let excluded_teams = saturated_teams.iter().copied().collect::<Vec<_>>();
                    let excluded_transcripts =
                        skipped_transcripts.iter().copied().collect::<Vec<_>>();
                    let candidates = match runtime_claims::fair_runnable_candidates(
                        &pool,
                        after_team_id,
                        through_team_id,
                        &available_adapter_names,
                        &excluded_teams,
                        &excluded_transcripts,
                        256,
                    )
                    .await
                    {
                        Ok(candidates) => candidates,
                        Err(error) => {
                            tracing::warn!(%error, "session transcript scheduler scan failed");
                            break 'drain;
                        }
                    };
                    if candidates.is_empty() {
                        if !wrapped {
                            after_team_id = None;
                            through_team_id = round_start;
                            wrapped = true;
                            continue;
                        }
                        break;
                    }
                    saw_candidate = true;
                    let page_is_full = candidates.len() == 256;
                    for candidate in candidates {
                        fair_cursor = Some(candidate.team_id);
                        after_team_id = Some(candidate.team_id);
                        if shutdown.is_cancelled() {
                            break 'drain;
                        }
                        if candidate.requires_inference_worker
                            && match crate::runtime::inference_adapter_from_storage(
                                &candidate.adapter,
                            ) {
                                Ok(adapter) => {
                                    !gateway.has_connected_worker_for_adapter(adapter).await
                                }
                                Err(error) => {
                                    tracing::error!(
                                        %error,
                                        transcript_id = %candidate.transcript_id,
                                        "runnable transcript has an invalid inference adapter"
                                    );
                                    true
                                }
                            }
                        {
                            skipped_transcripts.insert(candidate.transcript_id);
                            continue;
                        }
                        let permit = match local_capacity.clone().try_acquire_owned() {
                            Ok(permit) => permit,
                            Err(_) => break 'drain,
                        };
                        let team_limit = match team_limits.get(&candidate.team_id).copied() {
                            Some(limit) => limit,
                            None => {
                                match edition.limits.team_limits(&pool, candidate.team_id).await {
                                    Ok(limits) => {
                                        let limit = limits.max_active_agent_transcripts;
                                        team_limits.insert(candidate.team_id, limit);
                                        limit
                                    }
                                    Err(error) => {
                                        tracing::warn!(%error, team_id = %candidate.team_id,
                                        "active transcript team limit resolution failed");
                                        saturated_teams.insert(candidate.team_id);
                                        drop(permit);
                                        continue;
                                    }
                                }
                            }
                        };
                        let claim = match runtime_claims::try_claim_transcript(
                            &pool,
                            &candidate,
                            process_id,
                            team_limit,
                            config.claim_lease_ttl,
                        )
                        .await
                        {
                            Ok(runtime_claims::TranscriptClaimOutcome::Claimed(claim)) => {
                                crate::edge::middleware::metrics::record_transcript_claim_admitted(
                                );
                                claim
                            }
                            Ok(runtime_claims::TranscriptClaimOutcome::TeamAtCapacity) => {
                                crate::edge::middleware::metrics::record_transcript_team_capacity_wait();
                                saturated_teams.insert(candidate.team_id);
                                drop(permit);
                                continue;
                            }
                            Ok(runtime_claims::TranscriptClaimOutcome::AlreadyClaimed)
                            | Ok(runtime_claims::TranscriptClaimOutcome::NotRunnable) => {
                                skipped_transcripts.insert(candidate.transcript_id);
                                drop(permit);
                                continue;
                            }
                            Err(error) => {
                                tracing::warn!(%error, transcript_id = %candidate.transcript_id,
                                    "transcript runtime claim failed");
                                skipped_transcripts.insert(candidate.transcript_id);
                                drop(permit);
                                continue;
                            }
                        };
                        let transcript_id = candidate.transcript_id;
                        let Some(registration) = transcript_runtimes.try_register(transcript_id)
                        else {
                            let _ = runtime_claims::release_transcript_claim(&pool, &claim).await;
                            skipped_transcripts.insert(transcript_id);
                            drop(permit);
                            continue;
                        };
                        let cancellation = registration.cancellation();
                        let task_pool = pool.clone();
                        let task_gateway = gateway.clone();
                        let task_edition = edition.clone();
                        let task_tool_executor = tool_executor.clone();
                        let task_cipher = cipher.clone();
                        let task_inference = inference.clone();
                        let task_wake = scheduler_wake.clone();
                        let task_shutdown = shutdown.clone();
                        transcript_tasks.spawn(async move {
                            let _registration = registration;
                            let _permit = permit;
                            run_transcript_loop(
                                task_pool,
                                task_gateway,
                                task_edition,
                                task_tool_executor,
                                task_cipher,
                                task_inference,
                                transcript_id,
                                config,
                                claim,
                                cancellation,
                                task_shutdown,
                            )
                            .await;
                            task_wake.notify_one();
                        });
                    }
                    if !page_is_full {
                        if !wrapped {
                            after_team_id = None;
                            through_team_id = round_start;
                            wrapped = true;
                            continue;
                        }
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                if !saw_candidate {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(25);
        loop {
            if transcript_tasks.is_empty() {
                break;
            }
            match tokio::time::timeout_at(deadline, transcript_tasks.join_next()).await {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(_) => {
                    transcript_tasks.abort_all();
                    while transcript_tasks.join_next().await.is_some() {}
                    break;
                }
            }
        }
    })
}
