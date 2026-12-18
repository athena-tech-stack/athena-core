//! Committed stream delivery uses the same row and Protobuf projection as history.

use athena_core_control_service::store::session_agent_items::{self, VisibleAgentItemScope};
use athena_runtime_plane::{
    session_assistant_text_commit_stream_payload, session_entry_stream_payload,
    SessionStreamPayload,
};
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    application::store_error, grpc::projection, items::project_item, resources, AgentItemContent,
};
use crate::application_error::ApplicationError;

pub(crate) struct ProjectedAgentEntry {
    pub seq: i32,
    pub payload: SessionStreamPayload,
}

pub(crate) async fn projected_turn_entries_after(
    pool: &PgPool,
    agent_id: Uuid,
    turn_id: Uuid,
    after_seq: i32,
) -> Result<Vec<ProjectedAgentEntry>, ApplicationError> {
    projected_entries(
        pool,
        agent_id,
        VisibleAgentItemScope::DirectTurn(turn_id),
        after_seq,
        i64::MAX,
    )
    .await
}

pub(crate) async fn projected_entry_by_id(
    pool: &PgPool,
    agent_id: Uuid,
    item_id: Uuid,
) -> Result<Option<ProjectedAgentEntry>, ApplicationError> {
    Ok(
        projected_entries(pool, agent_id, VisibleAgentItemScope::Item(item_id), 0, 1)
            .await?
            .pop(),
    )
}

/// Internal publication reads: the writer already owns the exact Agent route;
/// existing Session stream admission authorizes recipients, including observers.
async fn projected_entries(
    pool: &PgPool,
    agent_id: Uuid,
    scope: VisibleAgentItemScope,
    after_seq: i32,
    limit: i64,
) -> Result<Vec<ProjectedAgentEntry>, ApplicationError> {
    resources::retry_session_projection(|| async {
        let mut tx = resources::begin_session_projection(pool).await?;
        let fence = session_agent_items::agent_item_snapshot_fence_tx(&mut tx, agent_id)
            .await
            .map_err(ApplicationError::known_from_store_error)?;
        let rows = session_agent_items::list_visible_agent_items_tx(
            &mut tx,
            session_agent_items::VisibleAgentItemsPageQuery {
                agent_id,
                scope,
                cursor_sequence: after_seq,
                snapshot_sequence: fence.snapshot_sequence,
                snapshot_ui_visibility_generation: fence.ui_visibility_generation,
                latest: false,
                limit,
            },
        )
        .await
        .map_err(ApplicationError::known_from_store_error)?;
        let entries = rows
            .into_iter()
            .map(|row| project_stream_item(agent_id, row))
            .collect::<Result<_, _>>()?;
        tx.commit().await.map_err(store_error)?;
        Ok(entries)
    })
    .await
}

pub(super) fn project_stream_item(
    agent_id: Uuid,
    row: session_agent_items::VisibleAgentItemRow,
) -> Result<ProjectedAgentEntry, ApplicationError> {
    let seq = row.sequence;
    let directive_id = row.directive_id;
    let item = project_item(agent_id, row)?;
    let stream = match &item.content {
        AgentItemContent::AssistantMessage(message) => directive_id.zip(message.stream_id.clone()),
        _ => None,
    };
    let encoded = projection::agent_item(item)?;
    let payload = match stream {
        Some((directive_id, stream_id)) => {
            session_assistant_text_commit_stream_payload(directive_id, stream_id, encoded)
        }
        None => session_entry_stream_payload(encoded),
    }
    .map_err(ApplicationError::known_internal)?;
    Ok(ProjectedAgentEntry { seq, payload })
}
