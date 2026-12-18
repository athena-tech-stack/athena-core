use athena_core_control::EventDisplayProjection;
use athena_core_control_service::store::PgCoreControlStore;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

use crate::auth::AuthConfig;

#[derive(Clone)]
pub(crate) struct EventRouteState {
    pub(crate) store: PgCoreControlStore,
    pub(crate) auth: AuthConfig,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
pub(super) struct LatestProgressQuery {
    pub(super) run_id: String,
}

#[derive(Debug, Serialize, PartialEq)]
pub(super) struct EventProjectionResponse {
    pub(super) id: String,
    pub(super) run_id: String,
    pub(super) run_sequence: String,
    pub(super) execution_attempt_id: Option<String>,
    pub(super) event_type: String,
    pub(super) event_name: Option<String>,
    pub(super) node_id: Option<String>,
    pub(super) payload: Value,
    pub(super) created_at: String,
    pub(super) display: EventDisplayProjection,
}

#[derive(Debug, Serialize)]
pub(super) struct SessionEventQueryResponse {
    pub(super) events: Vec<EventProjectionResponse>,
    pub(super) total: Option<u32>,
    pub(super) has_more: bool,
    pub(super) next_cursor: Option<String>,
    pub(super) run_ids: Vec<String>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(super) struct LatestProgressItemResponse {
    pub(super) event_id: String,
    pub(super) current: Value,
    pub(super) total: Value,
    pub(super) message: Value,
    pub(super) created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(super) struct LatestProgressResponse {
    pub(super) progress: BTreeMap<String, LatestProgressItemResponse>,
}
