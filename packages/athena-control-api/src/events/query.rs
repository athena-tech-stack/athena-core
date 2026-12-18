//! Canonical durable Run-event history query.
//!
//! Protobuf and bounded session-tool adapters own authentication and wire
//! projection only. Snapshot capture, signed vector cursors, retention checks,
//! filtering, ordering, and pagination live here once.

use athena_core_control_service::store::{
    EventProjectionRow, EventQueryDirection, EventQueryFilter, MetricStepRange, PgCoreControlStore,
    RunEventCursorPosition, StoreError,
};
use serde::Deserialize;
use std::collections::BTreeMap;
use uuid::Uuid;

use super::cursor::{
    advance_positions, decode_cursor, encode_cursor, initial_positions, latest_positions,
    scope_digest, set_snapshot_uppers, validate_cursor_state, CursorDecodeError, CursorMode,
    CursorPosition, CursorStateError,
};

const WATCH_REPLAY_LIMIT: i64 = 512;

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RunEventQueryDirection {
    Forward,
    #[default]
    Backward,
}

#[derive(Debug, Clone)]
pub(crate) struct RunEventQuery {
    pub run_ids: Vec<Uuid>,
    pub event_types: Vec<String>,
    pub event_name: Option<String>,
    pub node_id: Option<String>,
    pub node_id_exact: bool,
    pub metric_steps: MetricStepRange,
    pub direction: RunEventQueryDirection,
    pub limit: usize,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct RunEventQueryPage {
    pub events: Vec<EventProjectionRow>,
    pub has_more: bool,
    pub next_cursor: Option<String>,
    pub snapshot_uppers: BTreeMap<Uuid, i64>,
}

#[derive(Debug, Clone)]
pub(crate) struct RunEventWatchQuery {
    pub run_ids: Vec<Uuid>,
    pub event_types: Vec<String>,
    pub event_name: Option<String>,
    pub node_id: Option<String>,
    pub start: RunEventWatchStart,
}

#[derive(Debug, Clone)]
pub(crate) enum RunEventWatchStart {
    Latest,
    Beginning,
    Resume(String),
}

#[derive(Debug)]
pub(crate) struct RunEventWatch {
    run_ids: Vec<Uuid>,
    event_types: Vec<String>,
    event_name: Option<String>,
    node_id: Option<String>,
    scope: String,
    positions: Vec<CursorPosition>,
}

#[derive(Debug)]
pub(crate) struct RunEventWatchBatch {
    /// Every event is paired with the signed checkpoint immediately following
    /// it. Consumers may replay at most the last uncheckpointed event.
    pub events: Vec<(EventProjectionRow, String)>,
    /// Advances over filtered events even when there is no visible event.
    pub filtered_checkpoint: Option<String>,
    pub has_more: bool,
}

#[derive(Debug)]
pub(crate) enum RunEventQueryError {
    InvalidCursor,
    CursorScopeMismatch,
    InvalidCursorState,
    RetentionGap,
    Store(StoreError),
}

impl From<StoreError> for RunEventQueryError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

fn validate_metric_filter(
    event_types: &[String],
    event_name: Option<&str>,
) -> Result<(), StoreError> {
    if !event_types.is_empty() && event_types.iter().all(|event_type| event_type == "metric") {
        if let Some(name) = event_name {
            athena_core_control::run_events::validate_metric_name(name)
                .map_err(StoreError::Validation)?;
        }
    }
    Ok(())
}

/// Query one immutable per-Run journal snapshot.
///
/// `limit`, filters, and Run authorization are validated by the invoking
/// adapter. The cursor is transport-neutral because it binds to the normalized
/// semantic query scope rather than an adapter or transport name.
pub(crate) async fn query_run_events(
    store: &PgCoreControlStore,
    cursor_secret: &str,
    query: RunEventQuery,
) -> Result<RunEventQueryPage, RunEventQueryError> {
    validate_metric_filter(&query.event_types, query.event_name.as_deref())?;
    let mode = match query.direction {
        RunEventQueryDirection::Forward => CursorMode::Forward,
        RunEventQueryDirection::Backward => CursorMode::Backward,
    };
    let store_direction = match mode {
        CursorMode::Forward => EventQueryDirection::Forward,
        CursorMode::Backward => EventQueryDirection::Backward,
    };
    let scope = scope_digest(
        if query.node_id_exact {
            "query-exact-node"
        } else {
            "query"
        },
        &query.run_ids,
        &query.event_types,
        query.event_name.as_deref(),
        query.node_id.as_deref(),
        query.metric_steps,
    );
    let high_waters = store.get_run_event_high_waters(&query.run_ids).await?;
    let mut positions = match query.cursor {
        Some(cursor) => {
            decode_cursor(&cursor, cursor_secret, mode, &scope).map_err(|error| match error {
                CursorDecodeError::Invalid => RunEventQueryError::InvalidCursor,
                CursorDecodeError::ScopeMismatch => RunEventQueryError::CursorScopeMismatch,
            })?
        }
        None => initial_positions(&high_waters, mode).map_err(cursor_state_error)?,
    };
    validate_cursor_state(&positions, &high_waters, mode).map_err(cursor_state_error)?;
    let snapshot_uppers = positions
        .iter()
        .map(|position| (position.run_id, position.snapshot_upper))
        .collect();

    let query_limit = query
        .limit
        .checked_add(1)
        .and_then(|value| i64::try_from(value).ok())
        .ok_or(RunEventQueryError::InvalidCursorState)?;
    let mut events = store
        .list_events(EventQueryFilter {
            run_ids: query.run_ids.clone(),
            event_types: query.event_types.clone(),
            event_name: query.event_name.clone(),
            node_id: query.node_id.clone(),
            node_id_exact: query.node_id_exact,
            metric_steps: query.metric_steps,
            direction: store_direction,
            positions: positions
                .iter()
                .map(|position| RunEventCursorPosition {
                    run_id: position.run_id,
                    position: position.position,
                    snapshot_upper: position.snapshot_upper,
                })
                .collect(),
            limit: query_limit,
        })
        .await?;
    let has_more = events.len() > query.limit;
    if has_more {
        events.truncate(query.limit);
    }
    advance_positions(&mut positions, &events, mode).map_err(cursor_state_error)?;
    let next_cursor = has_more.then(|| encode_cursor(cursor_secret, mode, &scope, &positions));
    Ok(RunEventQueryPage {
        events,
        has_more,
        next_cursor,
        snapshot_uppers,
    })
}

pub(crate) async fn start_run_event_watch(
    store: &PgCoreControlStore,
    cursor_secret: &str,
    query: RunEventWatchQuery,
) -> Result<(RunEventWatch, String), RunEventQueryError> {
    validate_metric_filter(&query.event_types, query.event_name.as_deref())?;
    let scope = scope_digest(
        "watch",
        &query.run_ids,
        &query.event_types,
        query.event_name.as_deref(),
        query.node_id.as_deref(),
        MetricStepRange::default(),
    );
    let high_waters = store.get_run_event_high_waters(&query.run_ids).await?;
    let positions = match query.start {
        RunEventWatchStart::Resume(token) => {
            decode_cursor(&token, cursor_secret, CursorMode::Forward, &scope).map_err(|error| {
                match error {
                    CursorDecodeError::Invalid => RunEventQueryError::InvalidCursor,
                    CursorDecodeError::ScopeMismatch => RunEventQueryError::CursorScopeMismatch,
                }
            })?
        }
        RunEventWatchStart::Latest => latest_positions(&high_waters),
        RunEventWatchStart::Beginning => {
            initial_positions(&high_waters, CursorMode::Forward).map_err(cursor_state_error)?
        }
    };
    validate_cursor_state(&positions, &high_waters, CursorMode::Forward)
        .map_err(cursor_state_error)?;
    let checkpoint = encode_cursor(cursor_secret, CursorMode::Forward, &scope, &positions);
    Ok((
        RunEventWatch {
            run_ids: query.run_ids,
            event_types: query.event_types,
            event_name: query.event_name,
            node_id: query.node_id,
            scope,
            positions,
        },
        checkpoint,
    ))
}

pub(crate) async fn read_run_event_watch_batch(
    store: &PgCoreControlStore,
    cursor_secret: &str,
    watch: &mut RunEventWatch,
) -> Result<RunEventWatchBatch, RunEventQueryError> {
    let seal = store
        .capture_and_seal_run_event_delivery(&watch.run_ids, 8_192)
        .await?;
    validate_cursor_state(&watch.positions, &seal.high_waters, CursorMode::Forward)
        .map_err(cursor_state_error)?;
    set_snapshot_uppers(&mut watch.positions, &seal.high_waters).map_err(cursor_state_error)?;
    let delivered = store
        .list_delivered_events(EventQueryFilter {
            run_ids: watch.run_ids.clone(),
            // Cursor sequencing always advances over the complete journal.
            event_types: Vec::new(),
            event_name: None,
            node_id: None,
            node_id_exact: false,
            metric_steps: Default::default(),
            direction: EventQueryDirection::Forward,
            positions: watch
                .positions
                .iter()
                .map(|position| RunEventCursorPosition {
                    run_id: position.run_id,
                    position: position.position,
                    snapshot_upper: position.snapshot_upper,
                })
                .collect(),
            limit: WATCH_REPLAY_LIMIT,
        })
        .await?;
    let has_more = delivered.len() == WATCH_REPLAY_LIMIT as usize;
    let mut events = Vec::new();
    let mut filtered = false;
    for delivered in delivered {
        let event = delivered.event;
        advance_positions(
            &mut watch.positions,
            std::slice::from_ref(&event),
            CursorMode::Forward,
        )
        .map_err(cursor_state_error)?;
        let checkpoint = encode_cursor(
            cursor_secret,
            CursorMode::Forward,
            &watch.scope,
            &watch.positions,
        );
        if watch.matches(&event) {
            events.push((event, checkpoint));
            filtered = false;
        } else {
            filtered = true;
        }
    }
    let filtered_checkpoint = filtered.then(|| {
        encode_cursor(
            cursor_secret,
            CursorMode::Forward,
            &watch.scope,
            &watch.positions,
        )
    });
    Ok(RunEventWatchBatch {
        events,
        filtered_checkpoint,
        has_more,
    })
}

impl RunEventWatch {
    fn matches(&self, event: &EventProjectionRow) -> bool {
        (self.event_types.is_empty() || self.event_types.contains(&event.event_type))
            && self
                .event_name
                .as_ref()
                .is_none_or(|event_name| event.event_name.as_ref() == Some(event_name))
            && self
                .node_id
                .as_ref()
                .is_none_or(|node_id| event.node_id.as_ref() == Some(node_id))
    }
}

fn cursor_state_error(error: CursorStateError) -> RunEventQueryError {
    match error {
        CursorStateError::Invalid => RunEventQueryError::InvalidCursorState,
        CursorStateError::RetentionGap => RunEventQueryError::RetentionGap,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metric_only_filters_validate_names_without_restricting_other_event_names() {
        let metric = vec!["metric".to_string()];
        assert!(validate_metric_filter(&metric, Some("Train/Loss_v2.0-avg")).is_ok());
        assert!(validate_metric_filter(&metric, None).is_ok());
        for name in ["", "train loss", " loss", "loss ", "é"] {
            assert!(validate_metric_filter(&metric, Some(name)).is_err());
            assert!(validate_metric_filter(&["progress".to_string()], Some(name)).is_ok());
            assert!(validate_metric_filter(&[], Some(name)).is_ok());
        }
    }
}
