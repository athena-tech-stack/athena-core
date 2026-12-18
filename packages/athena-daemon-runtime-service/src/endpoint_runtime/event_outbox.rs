//! Durable attempt events retain dispatch authority across transport reconnection.
use super::*;

/// Persist an attempt callback before it enters the in-memory delivery queue.
/// The stored frame intentionally has no transport-session fence. Reconnect
/// replay installs the current fence, while the immutable attempt capability
/// and event identity remain byte-for-byte stable.
pub(crate) async fn persist_attempt_event_draft(
    journal: &EndpointJournal,
    draft: &AttemptEventDraft,
) -> Result<AttemptEvent, EndpointRuntimeError> {
    Uuid::parse_str(&draft.event_id)
        .map_err(|_| EndpointRuntimeError::Protocol("event_id is not a UUID".to_owned()))?;
    let event = AttemptEvent {
        fence: None,
        event_id: draft.event_id.clone(),
        attempt: Some(draft.attempt.clone()),
        event: Some(draft.event.clone()),
    };
    let bytes = event.encode_to_vec();
    let digest = hex_encode(&Sha256::digest(&bytes));
    let (attempt_id, event_kind) = attempt_event_identity(&event)?;
    journal
        .enqueue_event(
            event.event_id.clone(),
            digest,
            event_kind,
            attempt_id,
            bytes,
        )
        .await?;
    Ok(event)
}

pub(super) fn attempt_event_identity(
    event: &AttemptEvent,
) -> Result<(String, &'static str), EndpointRuntimeError> {
    let attempt_id = event
        .attempt
        .as_ref()
        .map(|attempt| attempt.execution_attempt_id.clone())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            EndpointRuntimeError::Protocol("attempt event omitted its attempt".to_owned())
        })?;
    let kind = match event.event {
        Some(attempt_event::Event::ResourceCreated(_)) => "attempt_resource_created",
        Some(attempt_event::Event::KubernetesResourceCleaned(_)) => "kubernetes_resource_cleaned",
        Some(attempt_event::Event::Completed(_)) => "attempt_completed",
        Some(attempt_event::Event::Failed(_)) => "attempt_failed",
        Some(attempt_event::Event::Killed(_)) => "attempt_killed",
        None => {
            return Err(EndpointRuntimeError::Protocol(
                "attempt event omitted its body".to_owned(),
            ))
        }
    };
    Ok((attempt_id, kind))
}
