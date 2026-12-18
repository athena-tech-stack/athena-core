use athena_proto::{json, session::v1 as pb};
use serde_json::Value;
use uuid::Uuid;

pub use pb::SessionStreamPayload;

/// Internal delivery position; WatchAgent exposes a signed caller-scoped cursor.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionStreamEnvelope {
    pub event_id: u64,
    pub payload: SessionStreamPayload,
}

fn payload(value: pb::session_stream_payload::Payload) -> Result<SessionStreamPayload, String> {
    let result = SessionStreamPayload {
        payload: Some(value),
    };
    validate(&result)?;
    Ok(result)
}

fn validate(value: &SessionStreamPayload) -> Result<(), String> {
    use pb::session_stream_payload::Payload;
    let uuid = |value: &str| {
        Uuid::parse_str(value)
            .map(|_| ())
            .map_err(|e| e.to_string())
    };
    match value
        .payload
        .as_ref()
        .ok_or("session stream payload variant is required")?
    {
        Payload::Connected(value) | Payload::ResyncRequired(value) | Payload::Deleted(value) => {
            uuid(&value.agent_id)?
        }
        Payload::Session(value) => {
            let session = value
                .session
                .as_ref()
                .and_then(|value| value.session.as_ref())
                .ok_or("session state is required")?;
            let agent = value
                .agent
                .as_ref()
                .and_then(|value| value.agent.as_ref())
                .ok_or("Agent state is required")?;
            uuid(&session.id)?;
            uuid(&agent.id)?;
            if agent.session_id != session.id {
                return Err("Agent state belongs to another Session".into());
            }
        }
        Payload::Entry(value) => {
            uuid(&value.id)?;
            uuid(&value.agent_id)?;
            if value.content.is_none() {
                return Err("Agent item content is required".into());
            }
        }
        Payload::Directive(value) => {
            uuid(&value.directive_id)?;
            if value.kind.is_empty() {
                return Err("directive kind is required".into());
            }
            if !matches!(
                pb::DirectiveDeliveryMode::try_from(value.delivery_mode),
                Ok(pb::DirectiveDeliveryMode::Manual | pb::DirectiveDeliveryMode::Auto)
            ) {
                return Err("directive delivery mode is required".into());
            }
        }
        Payload::AssistantTextDelta(value) => {
            uuid(&value.directive_id)?;
            if value.stream_id.is_empty() {
                return Err("text stream ID is required".into());
            }
        }
        Payload::AssistantTextCommit(value) => {
            uuid(&value.directive_id)?;
            if value.stream_id.is_empty() {
                return Err("text stream ID is required".into());
            }
            let item = value
                .entry
                .as_ref()
                .ok_or("committed Agent item is required")?;
            uuid(&item.id)?;
            uuid(&item.agent_id)?;
            if !matches!(&item.content, Some(pb::agent_item::Content::AssistantMessage(message)) if message.stream_id.as_deref() == Some(value.stream_id.as_str()))
            {
                return Err("committed assistant item must identify its text stream".into());
            }
        }
        Payload::AssistantTextReset(value) => uuid(&value.directive_id)?,
        Payload::Cleared(value) => uuid(&value.open_agent_id)?,
        Payload::CompactionNotice(_) => {}
    }
    Ok(())
}

pub fn session_state_stream_payload(
    session: pb::SessionSummary,
    agent: pb::AgentSummary,
) -> Result<SessionStreamPayload, String> {
    payload(pb::session_stream_payload::Payload::Session(
        pb::SessionStateEvent {
            session: Some(session),
            agent: Some(agent),
        },
    ))
}

pub fn session_entry_stream_payload(entry: pb::AgentItem) -> Result<SessionStreamPayload, String> {
    payload(pb::session_stream_payload::Payload::Entry(entry))
}

pub fn session_directive_stream_payload(
    directive: pb::QueueDirectivePreview,
) -> Result<SessionStreamPayload, String> {
    payload(pb::session_stream_payload::Payload::Directive(directive))
}

pub fn session_assistant_text_delta_stream_payload(
    directive_id: Uuid,
    stream_id: impl Into<String>,
    delta: impl Into<String>,
) -> Result<SessionStreamPayload, String> {
    payload(pb::session_stream_payload::Payload::AssistantTextDelta(
        pb::AssistantTextDelta {
            directive_id: directive_id.to_string(),
            stream_id: stream_id.into(),
            delta: delta.into(),
        },
    ))
}

pub fn assistant_text_stream_id(
    directive_id: Uuid,
    stream_occurrence_id: Uuid,
    stream_key: impl AsRef<str>,
) -> String {
    format!(
        "{}:{}:{}",
        directive_id,
        stream_occurrence_id,
        stream_key.as_ref().trim()
    )
}

pub fn session_assistant_text_delta_stream_payload_for_stream_key(
    directive_id: Uuid,
    stream_occurrence_id: Uuid,
    stream_key: impl AsRef<str>,
    delta: impl Into<String>,
) -> Result<SessionStreamPayload, String> {
    session_assistant_text_delta_stream_payload(
        directive_id,
        assistant_text_stream_id(directive_id, stream_occurrence_id, stream_key),
        delta,
    )
}

pub fn session_assistant_text_commit_stream_payload(
    directive_id: Uuid,
    stream_id: impl Into<String>,
    entry: pb::AgentItem,
) -> Result<SessionStreamPayload, String> {
    payload(pb::session_stream_payload::Payload::AssistantTextCommit(
        pb::AssistantTextCommit {
            directive_id: directive_id.to_string(),
            stream_id: stream_id.into(),
            entry: Some(entry),
        },
    ))
}

pub fn session_assistant_text_reset_stream_payload(
    directive_id: Uuid,
) -> Result<SessionStreamPayload, String> {
    payload(pb::session_stream_payload::Payload::AssistantTextReset(
        pb::AssistantTextReset {
            directive_id: directive_id.to_string(),
        },
    ))
}

pub fn session_compaction_notice_stream_payload() -> Result<SessionStreamPayload, String> {
    payload(pb::session_stream_payload::Payload::CompactionNotice(()))
}

pub fn session_cleared_stream_payload(
    cleared: pb::SessionClearResponse,
) -> Result<SessionStreamPayload, String> {
    payload(pb::session_stream_payload::Payload::Cleared(cleared))
}

pub fn is_terminal_session_stream_payload(payload: &SessionStreamPayload) -> bool {
    matches!(
        &payload.payload,
        Some(
            pb::session_stream_payload::Payload::Deleted(_)
                | pb::session_stream_payload::Payload::ResyncRequired(_)
        )
    )
}

pub fn session_stream_payload_event_type(payload: &SessionStreamPayload) -> &'static str {
    use pb::session_stream_payload::Payload;
    match payload
        .payload
        .as_ref()
        .expect("validated session stream variant")
    {
        Payload::Connected(_) => "connected",
        Payload::ResyncRequired(_) => "resync_required",
        Payload::Deleted(_) => "deleted",
        Payload::Session(_) => "session",
        Payload::Entry(_) => "entry",
        Payload::Directive(_) => "directive",
        Payload::AssistantTextDelta(_) => "assistant_text_delta",
        Payload::AssistantTextReset(_) => "assistant_text_reset",
        Payload::AssistantTextCommit(_) => "assistant_text_commit",
        Payload::CompactionNotice(_) => "compaction_notice",
        Payload::Cleared(_) => "cleared",
    }
}

pub fn session_stream_payload_from_value(value: Value) -> Result<SessionStreamPayload, String> {
    let payload = json::from_value(value).map_err(|error| error.to_string())?;
    validate(&payload)?;
    Ok(payload)
}

pub fn session_stream_payload_value(payload: &SessionStreamPayload) -> Value {
    json::to_value(payload).expect("validated session stream message serializes")
}
