//! Canonical pending input projection for the browser and external Agent reads.
use crate::run_api::proto_timestamp;
use crate::ApplicationError;
use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use athena_proto::{json as proto_json, session::v1 as pb};
use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;

fn detail(status: StatusCode, message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(status, message)
}

#[derive(sqlx::FromRow)]
struct PendingDirectiveRow {
    id: Uuid,
    source_run_id: Option<Uuid>,
    coalescing_key: Option<String>,
    payload: Value,
    created_at: DateTime<Utc>,
}

fn directive_cause_event_ids(payload: &Value) -> Vec<Uuid> {
    payload
        .get("_routing")
        .and_then(|routing| routing.get("cause_event_ids"))
        .and_then(Value::as_array)
        .map(|ids| {
            ids.iter()
                .filter_map(|id| id.as_str().and_then(|id| Uuid::parse_str(id).ok()))
                .collect()
        })
        .unwrap_or_default()
}

/// Mirror of `pending_directive_queue`: the visible pending queue for a
/// transcript — Rust-owned user_message directive groups (preview text resolved
/// from the cause event's content) plus engine wake groups from the core
/// projection, split manual/auto by the runtime-plane delivery policy
/// (user_message = manual, engine system_event = auto).
pub(crate) async fn pending_agent_inputs_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    session_id: Uuid,
    transcript_id: Uuid,
    user_id: Uuid,
) -> Result<pb::SessionQueueSummary, ApplicationError> {
    let authorized = athena_core_control_service::store::session_api_authority::authorize_agent_historical_read(
        store.pool(),
        store.authorization(),
        &athena_core_control_service::store::session_api_authority::SessionApiPrincipal::Human {
            user_id,
        },
        transcript_id,
    )
    .await
    .map_err(|error| match error {
        StoreError::NotFound { .. } | StoreError::Forbidden(_) => {
            detail(StatusCode::NOT_FOUND, "Transcript not found")
        }
        other => detail(StatusCode::INTERNAL_SERVER_ERROR, other.to_string()),
    })?;
    if authorized.authority.lab_id != lab_id || authorized.session_id != session_id {
        return Err(detail(StatusCode::NOT_FOUND, "Transcript not found"));
    }
    super::active_session_row_for_user(store, lab_id, session_id, user_id).await?;

    let directives = sqlx::query_as!(
        PendingDirectiveRow,
        "SELECT id, source_run_id, coalescing_key, payload, created_at FROM session_directives \
         WHERE transcript_id = $1 AND status = 'pending' AND kind = 'user_message' \
         ORDER BY created_at ASC",
        transcript_id,
    )
    .fetch_all(store.pool())
    .await
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;

    // Resolve preview text from the directives' cause events (content lives on
    // the event, not the directive).
    let cause_ids: Vec<Uuid> = directives
        .iter()
        .flat_map(|directive| directive_cause_event_ids(&directive.payload))
        .collect();
    let mut payload_by_event: std::collections::HashMap<Uuid, Value> =
        std::collections::HashMap::new();
    if !cause_ids.is_empty() {
        let rows = sqlx::query!(
            "SELECT id, payload FROM session_events WHERE id = ANY($1)",
            &cause_ids,
        )
        .fetch_all(store.pool())
        .await
        .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
        for row in rows {
            let (id, payload) = (row.id, row.payload);
            payload_by_event.insert(id, payload);
        }
    }
    let directive_previews: Vec<pb::QueueDirectivePreview> =
        directives
            .iter()
            .map(|directive| {
                let cause_event_ids = directive_cause_event_ids(&directive.payload);
                let source_event_id = cause_event_ids.first().copied();
                let source_payload =
                    source_event_id.and_then(|event_id| payload_by_event.get(&event_id));
                let preview_text = cause_event_ids
                    .iter()
                    .filter_map(|event_id| payload_by_event.get(event_id))
                    .find_map(|payload| {
                        payload
                            .get("content")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|content| !content.is_empty())
                    })
                    .unwrap_or("Queued message");
                let attachments = source_payload.and_then(|payload| payload.get("attachments"))
                .map(athena_core_control_service::store::message_attachments::snapshots_from_native)
                .transpose().map_err(ApplicationError::known_internal)?.unwrap_or_default();
                Ok(pb::QueueDirectivePreview {
                    directive_id: directive.id.to_string(),
                    kind: "user_message".into(),
                    delivery_mode: pb::DirectiveDeliveryMode::Manual as i32,
                    source_event_id: source_event_id.map(|id| id.to_string()),
                    source_run_id: directive.source_run_id.map(|id| id.to_string()),
                    coalescing_key: directive.coalescing_key.clone(),
                    created_at: Some(proto_timestamp(directive.created_at)),
                    preview_text: preview_text.to_string(),
                    attachments,
                })
            })
            .collect::<Result<_, ApplicationError>>()?;

    // Group user_message directives by coalescing_key (queried oldest-first, so
    // within each group the first index is oldest and the last is newest).
    let mut groups: Vec<pb::QueueGroupSummary> = Vec::new();
    let mut by_key: std::collections::BTreeMap<Option<String>, Vec<usize>> =
        std::collections::BTreeMap::new();
    for (index, directive) in directives.iter().enumerate() {
        by_key
            .entry(directive.coalescing_key.clone())
            .or_default()
            .push(index);
    }
    for (coalescing_key, indices) in &by_key {
        let newest = &directives[*indices.last().unwrap()];
        let oldest = &directives[*indices.first().unwrap()];
        let group_directives = indices
            .iter()
            .map(|index| directive_previews[*index].clone())
            .collect::<Vec<_>>();
        groups.push(pb::QueueGroupSummary {
            delivery_mode: pb::DirectiveDeliveryMode::Manual as i32,
            kind: "user_message".into(),
            source_run_id: None,
            coalescing_key: coalescing_key.clone(),
            count: queue_count(indices.len())?,
            directive_count: queue_count(indices.len())?,
            latest_summary: group_directives
                .last()
                .expect("nonempty directive group")
                .preview_text
                .clone(),
            oldest_created_at: Some(proto_timestamp(oldest.created_at)),
            newest_created_at: Some(proto_timestamp(newest.created_at)),
            directives: group_directives,
        });
    }
    let manual_pending_count = queue_count(directives.len())?;

    // Engine wake groups from the core projection (delivery_mode auto).
    let projection = store
        .get_engine_session_projection(session_id, transcript_id)
        .await
        .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let transcript_projection = projection
        .transcripts
        .iter()
        .find(|transcript| transcript.transcript_id == transcript_id);
    let engine_pending = transcript_projection
        .map(|transcript| queue_count(transcript.pending_engine_directive_count))
        .transpose()?
        .unwrap_or(0);
    if let Some(transcript) = transcript_projection {
        for group in &transcript.pending_engine_groups {
            groups.push(pb::QueueGroupSummary {
                delivery_mode: pb::DirectiveDeliveryMode::Auto as i32,
                kind: "system_event".into(),
                source_run_id: group.source_run_id.map(|id| id.to_string()),
                coalescing_key: group.coalescing_key.clone(),
                count: queue_count(group.count)?,
                directive_count: queue_count(group.directives.len())?,
                latest_summary: group.latest_summary.clone(),
                oldest_created_at: Some(proto_timestamp(group.oldest_created_at)),
                newest_created_at: Some(proto_timestamp(group.newest_created_at)),
                directives: group
                    .directives
                    .iter()
                    .map(|directive| pb::QueueDirectivePreview {
                        directive_id: directive.directive_id.to_string(),
                        kind: "system_event".into(),
                        delivery_mode: pb::DirectiveDeliveryMode::Auto as i32,
                        source_event_id: directive.source_event_id.map(|id| id.to_string()),
                        source_run_id: directive.source_run_id.map(|id| id.to_string()),
                        coalescing_key: directive.coalescing_key.clone(),
                        created_at: Some(proto_timestamp(directive.created_at)),
                        preview_text: directive.preview_text.clone(),
                        attachments: Vec::new(),
                    })
                    .collect(),
            });
        }
    }

    groups.sort_by_key(|group| {
        std::cmp::Reverse(
            group
                .newest_created_at
                .as_ref()
                .map(|time| (time.seconds, time.nanos)),
        )
    });
    let pending_count = manual_pending_count
        .checked_add(engine_pending)
        .ok_or_else(|| ApplicationError::known_internal("pending directive count overflow"))?;
    Ok(pb::SessionQueueSummary {
        pending_count,
        manual_pending_count,
        auto_pending_count: engine_pending,
        groups,
    })
}

impl super::SessionApplication {
    pub(crate) async fn pending_inputs(
        &self,
        user_id: Uuid,
        agent_id: Uuid,
        limit: usize,
        offset: usize,
    ) -> Result<Value, ApplicationError> {
        if !(1..=100).contains(&limit) {
            return Err(detail(
                StatusCode::UNPROCESSABLE_ENTITY,
                "limit must be between 1 and 100",
            ));
        }
        let agent = self
            .get_agent(&crate::run_api::RunCaller::Human { user_id }, agent_id)
            .await?;
        let lab_id = self.session_lab_for_user(user_id, agent.session_id).await?;
        let queue =
            pending_agent_inputs_for_user(&self.store, lab_id, agent.session_id, agent_id, user_id)
                .await?;
        let mut inputs = queue
            .groups
            .iter()
            .flat_map(|group| &group.directives)
            .skip(offset)
            .take(limit + 1)
            .map(proto_json::to_value)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| ApplicationError::known_internal(error.to_string()))?;
        let has_more = inputs.len() > limit;
        inputs.truncate(limit);
        Ok(serde_json::json!({
            "pending_count": queue.pending_count,
            "manual_pending_count": queue.manual_pending_count, "auto_pending_count": queue.auto_pending_count,
            "pending_inputs": inputs, "next_offset": has_more.then(|| offset.saturating_add(limit)),
        }))
    }
}

fn queue_count(value: impl TryInto<u32>) -> Result<u32, ApplicationError> {
    value
        .try_into()
        .map_err(|_| ApplicationError::known_internal("invalid queue count"))
}
