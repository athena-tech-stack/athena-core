use super::*;

pub(super) fn validate_recovered_command(
    recovered: &crate::journal::PendingCommand,
    command: EndpointCommand,
) -> Result<EndpointCommand, EndpointRuntimeError> {
    if command.command_id != recovered.command_id {
        return Err(EndpointRuntimeError::Recovery(format!(
            "redelivered command {} has mismatched durable identity",
            recovered.command_id
        )));
    }
    if command.target_connection_generation != recovered.connection_generation {
        return Err(EndpointRuntimeError::Recovery(format!(
            "redelivered command {} has mismatched durable generation",
            recovered.command_id
        )));
    }
    let digest = endpoint_command_payload_digest(&command);
    if command.payload_digest.as_slice() != digest.as_slice()
        || hex_encode(&digest) != recovered.digest
    {
        return Err(EndpointRuntimeError::Recovery(format!(
            "redelivered command {} has mismatched durable digest",
            recovered.command_id
        )));
    }
    Ok(command)
}

pub(super) fn recovery_state(
    snapshot: &RecoverySnapshot,
    active_attempts: &[ActiveAttempt],
) -> Result<EndpointRecoveryState, EndpointRuntimeError> {
    let commands = snapshot
        .commands
        .iter()
        .map(|command| {
            let phase = match command.status.as_str() {
                "accepted" => LocalCommandPhase::Accepted,
                "running" => LocalCommandPhase::Running,
                "completed" => LocalCommandPhase::Completed,
                other => {
                    return Err(EndpointRuntimeError::Recovery(format!(
                        "unsupported local command phase {other}"
                    )))
                }
            };
            Ok(LocalCommandState {
                command_id: command.command_id.clone(),
                payload_digest: hex_decode_32(&command.digest)?.to_vec(),
                phase: phase.into(),
                result_id: command.result_id.clone(),
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let unacked_attempt_event_ids = snapshot
        .events
        .iter()
        .map(|event| event.event_id.clone())
        .collect::<Vec<_>>();
    let mut identity = Vec::new();
    for attempt in active_attempts {
        identity.extend_from_slice(&attempt.encode_to_vec());
    }
    for command in &commands {
        identity.extend_from_slice(&command.encode_to_vec());
    }
    for event_id in &unacked_attempt_event_ids {
        identity.extend_from_slice(event_id.as_bytes());
        identity.push(0);
    }
    let mut uuid_bytes: [u8; 16] = Sha256::digest(identity)[..16]
        .try_into()
        .expect("SHA-256 contains 16 bytes");
    uuid_bytes[6] = (uuid_bytes[6] & 0x0f) | 0x40;
    uuid_bytes[8] = (uuid_bytes[8] & 0x3f) | 0x80;
    Ok(EndpointRecoveryState {
        snapshot_id: Uuid::from_bytes(uuid_bytes).to_string(),
        active_attempts: active_attempts.to_vec(),
        commands,
        unacked_attempt_event_ids,
    })
}

pub(super) fn active_attempt_from_resource(resource: &ManagedResource) -> Option<ActiveAttempt> {
    let owner = resource.owner.attempt()?;
    Some(ActiveAttempt {
        execution_attempt_id: owner.attempt_id.clone(),
        dispatch_id: owner.dispatch_id.clone(),
        compute_endpoint_backend_id: owner.compute_endpoint_backend_id.clone(),
    })
}

pub(super) fn validate_recovered_attempt_fence(
    action: &athena_proto::runtime::endpoint::v1::AttemptReconcileAction,
    local: &ActiveAttempt,
    fence: &AttemptFence,
) -> Result<(), EndpointRuntimeError> {
    if fence.execution_attempt_id != action.execution_attempt_id
        || fence.execution_attempt_id != local.execution_attempt_id
        || fence.dispatch_id != action.dispatch_id
        || fence.dispatch_id != local.dispatch_id
        || fence.compute_endpoint_backend_id != local.compute_endpoint_backend_id
        || fence.dispatch_token.is_empty()
        || fence.dispatch_token.trim() != fence.dispatch_token
    {
        return Err(EndpointRuntimeError::Recovery(format!(
            "continued attempt {} carried a mismatched recovery capability",
            action.execution_attempt_id
        )));
    }
    Ok(())
}

#[derive(Debug, Default)]
pub(super) struct PendingAttemptEvents {
    pub(super) event_ids: Vec<String>,
    pub(super) killed_event_ids: Vec<String>,
    pub(super) terminal: bool,
    pub(super) event_delivery_diagnostic:
        Option<athena_proto::runtime::block::v1::EventDeliveryDiagnostic>,
}

pub(super) fn pending_attempt_events(
    snapshot: &RecoverySnapshot,
) -> Result<BTreeMap<(String, String), PendingAttemptEvents>, EndpointRuntimeError> {
    let mut attempts = BTreeMap::<(String, String), PendingAttemptEvents>::new();
    for pending in &snapshot.events {
        let event = AttemptEvent::decode(pending.event_bytes.as_slice()).map_err(|error| {
            EndpointRuntimeError::Recovery(format!(
                "attempt event {} is corrupt: {error}",
                pending.event_id
            ))
        })?;
        if event.event_id != pending.event_id {
            return Err(EndpointRuntimeError::Recovery(format!(
                "attempt event {} has mismatched durable identity",
                pending.event_id
            )));
        }
        let (attempt_id, event_kind) = attempt_event_identity(&event)?;
        if attempt_id != pending.attempt_id || event_kind != pending.event_kind {
            return Err(EndpointRuntimeError::Recovery(format!(
                "attempt event {} has mismatched durable attempt identity",
                pending.event_id
            )));
        }
        let attempt = event
            .attempt
            .as_ref()
            .expect("identity validation requires it");
        if attempt.dispatch_id.is_empty() || attempt.compute_endpoint_backend_id.is_empty() {
            return Err(EndpointRuntimeError::Recovery(format!(
                "attempt event {} has an incomplete attempt fence",
                pending.event_id
            )));
        }
        let state = attempts
            .entry((
                attempt.execution_attempt_id.clone(),
                attempt.dispatch_id.clone(),
            ))
            .or_default();
        state.event_ids.push(pending.event_id.clone());
        if let Some(diagnostic) = event
            .event
            .as_ref()
            .and_then(|event| event.event_delivery_diagnostic())
        {
            state.event_delivery_diagnostic = Some(diagnostic.clone());
        }
        if matches!(event.event.as_ref(), Some(attempt_event::Event::Killed(_))) {
            state.killed_event_ids.push(pending.event_id.clone());
        }
        state.terminal |= !matches!(
            event.event.as_ref(),
            Some(attempt_event::Event::ResourceCreated(_))
        );
    }
    Ok(attempts)
}

pub(super) fn merge_pending_event_attempts(
    base: Vec<ActiveAttempt>,
    snapshot: &RecoverySnapshot,
) -> Result<Vec<ActiveAttempt>, EndpointRuntimeError> {
    let mut attempts = base
        .into_iter()
        .map(|attempt| {
            (
                (
                    attempt.execution_attempt_id.clone(),
                    attempt.dispatch_id.clone(),
                ),
                attempt,
            )
        })
        .collect::<BTreeMap<_, _>>();
    for pending in &snapshot.events {
        let event = AttemptEvent::decode(pending.event_bytes.as_slice()).map_err(|error| {
            EndpointRuntimeError::Recovery(format!(
                "attempt event {} is corrupt: {error}",
                pending.event_id
            ))
        })?;
        let attempt = event.attempt.ok_or_else(|| {
            EndpointRuntimeError::Recovery(format!(
                "attempt event {} omitted its attempt fence",
                pending.event_id
            ))
        })?;
        let active = ActiveAttempt {
            execution_attempt_id: attempt.execution_attempt_id,
            dispatch_id: attempt.dispatch_id,
            compute_endpoint_backend_id: attempt.compute_endpoint_backend_id,
        };
        let key = (
            active.execution_attempt_id.clone(),
            active.dispatch_id.clone(),
        );
        match attempts.get(&key) {
            Some(existing)
                if existing.compute_endpoint_backend_id != active.compute_endpoint_backend_id =>
            {
                return Err(EndpointRuntimeError::Recovery(format!(
                    "attempt event {} disagrees with the local backend identity",
                    pending.event_id
                )));
            }
            Some(_) => {}
            None => {
                attempts.insert(key, active);
            }
        }
    }
    Ok(attempts.into_values().collect())
}

pub(super) fn replay_frames(
    fence: &athena_proto::runtime::endpoint::v1::SessionFence,
    plan: &athena_proto::runtime::endpoint::v1::ReconcilePlan,
    recovered: &RecoverySnapshot,
    external_orchestrator: bool,
) -> Result<Vec<endpoint_session_request::Body>, EndpointRuntimeError> {
    let command_actions = plan
        .commands
        .iter()
        .map(|action| (action.command_id.as_str(), action.disposition))
        .collect::<BTreeMap<_, _>>();
    let mut frames = Vec::new();
    for command in &recovered.commands {
        if CommandReconcileDisposition::try_from(
            *command_actions
                .get(command.command_id.as_str())
                .ok_or_else(|| {
                    EndpointRuntimeError::Recovery("command replay action is missing".to_owned())
                })?,
        ) == Ok(CommandReconcileDisposition::WaitForResult)
        {
            let bytes = command.result_bytes.as_ref().ok_or_else(|| {
                EndpointRuntimeError::Recovery("completed command result is missing".to_owned())
            })?;
            let mut result = CommandResult::decode(bytes.as_slice()).map_err(|error| {
                EndpointRuntimeError::Recovery(format!(
                    "completed command result is corrupt: {error}"
                ))
            })?;
            result.fence = Some(fence.clone());
            frames.push(endpoint_session_request::Body::CommandResult(result));
        }
    }
    let replay_ids = plan
        .replay_attempt_event_ids
        .iter()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    let attempt_actions = plan
        .attempts
        .iter()
        .map(|action| {
            (
                (
                    action.execution_attempt_id.as_str(),
                    action.dispatch_id.as_str(),
                ),
                action,
            )
        })
        .collect::<BTreeMap<_, _>>();
    for event in &recovered.events {
        if replay_ids.contains(event.event_id.as_str()) {
            let mut event =
                AttemptEvent::decode(event.event_bytes.as_slice()).map_err(|error| {
                    EndpointRuntimeError::Recovery(format!(
                        "attempt event outbox is corrupt: {error}"
                    ))
                })?;
            let attempt = event.attempt.as_ref().ok_or_else(|| {
                EndpointRuntimeError::Recovery("attempt event omitted its attempt".to_owned())
            })?;
            if let Some(action) = attempt_actions.get(&(
                attempt.execution_attempt_id.as_str(),
                attempt.dispatch_id.as_str(),
            )) {
                match AttemptReconcileDisposition::try_from(action.disposition) {
                    Ok(AttemptReconcileDisposition::Continue) => {}
                    Ok(AttemptReconcileDisposition::Cancel)
                        if matches!(
                            event.event.as_ref(),
                            Some(attempt_event::Event::Killed(_))
                        ) => {}
                    _ => continue,
                }
                event.attempt = action.attempt_fence.clone();
            } else if !external_orchestrator {
                return Err(EndpointRuntimeError::Recovery(
                    "attempt event has no reconciliation action".to_owned(),
                ));
            }
            event.fence = Some(fence.clone());
            frames.push(endpoint_session_request::Body::AttemptEvent(event));
        }
    }
    Ok(frames)
}
