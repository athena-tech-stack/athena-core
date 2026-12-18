use athena_core_control::event_display_projection;
use athena_core_control_service::store::{EventProjectionRow, LatestProgressProjectionRow};

use super::types::{EventProjectionResponse, LatestProgressItemResponse};

pub(super) fn event_projection_response(event: EventProjectionRow) -> EventProjectionResponse {
    let display = event_display_projection(
        &event.event_type,
        event.event_name.as_deref(),
        &event.payload,
    );
    EventProjectionResponse {
        id: event.id.to_string(),
        run_id: event.run_id.to_string(),
        run_sequence: event.run_sequence.to_string(),
        execution_attempt_id: event.execution_attempt_id.map(|id| id.to_string()),
        event_type: event.event_type,
        event_name: event.event_name,
        node_id: event.node_id,
        payload: event.payload,
        created_at: event.created_at.to_rfc3339(),
        display,
    }
}

pub(super) fn latest_progress_response(
    progress: LatestProgressProjectionRow,
) -> LatestProgressItemResponse {
    LatestProgressItemResponse {
        event_id: progress.event_id.to_string(),
        current: progress.current,
        total: progress.total,
        message: progress.message,
        created_at: progress.created_at,
    }
}
