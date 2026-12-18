//! Pending queue reads and transient directive previews.

use super::*;
use sqlx::PgPool;

/// Project the user-message directive created by ingress. Its preview comes
/// from the causal event, matching main's directive stream projection rather
/// than the routing-only directive payload.
pub(crate) async fn projected_user_message_directive(
    pool: &PgPool,
    directive_id: Uuid,
    event_id: Uuid,
) -> Result<Option<pb::QueueDirectivePreview>, ApplicationError> {
    #[derive(sqlx::FromRow)]
    struct DirectiveProjectionRow {
        kind: String,
        source_run_id: Option<Uuid>,
        coalescing_key: Option<String>,
        created_at: DateTime<Utc>,
        payload: Value,
    }
    let row = sqlx::query_as!(
        DirectiveProjectionRow,
        "SELECT d.kind, d.source_run_id, d.coalescing_key, d.created_at, e.payload \
         FROM session_directives d \
         JOIN session_events e ON e.id = $2 AND e.transcript_id = d.transcript_id \
         WHERE d.id = $1",
        directive_id,
        event_id,
    )
    .fetch_optional(pool)
    .await
    .map_err(|error| ApplicationError::known_internal(error.to_string()))?;
    row.map(|row| {
        let content = row
            .payload
            .get("content")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|content| !content.is_empty())
            .unwrap_or("Queued message");
        let attachments = row
            .payload
            .get("attachments")
            .map(athena_core_control_service::store::message_attachments::snapshots_from_native)
            .transpose()
            .map_err(ApplicationError::known_internal)?
            .unwrap_or_default();
        Ok(pb::QueueDirectivePreview {
            directive_id: directive_id.to_string(),
            kind: row.kind,
            delivery_mode: pb::DirectiveDeliveryMode::Manual as i32,
            source_event_id: Some(event_id.to_string()),
            source_run_id: row.source_run_id.map(|id| id.to_string()),
            coalescing_key: row.coalescing_key,
            created_at: Some(proto_timestamp(row.created_at)),
            preview_text: content.to_string(),
            attachments,
        })
    })
    .transpose()
}

pub(super) async fn list_session_queue(
    State(state): State<SessionsReadState>,
    crate::ApiPath((lab_id, session_id, transcript_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    headers: HeaderMap,
) -> Result<Json<proto_json::ProtoJson<pb::SessionQueueSummary>>, ApplicationError> {
    let caller = browser_agent_caller(&state, &headers).await?;
    let crate::run_api::RunCaller::Human { user_id } = caller else {
        unreachable!("browser auth is human-only")
    };
    crate::session_api::pending_agent_inputs_for_user(
        &state.store,
        lab_id,
        session_id,
        transcript_id,
        user_id,
    )
    .await
    .map(|queue| Json(proto_json::ProtoJson(queue)))
}
