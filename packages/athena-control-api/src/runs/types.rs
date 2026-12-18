use athena_core_control_service::store::PgCoreControlStore;
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;

use crate::auth::AuthConfig;

#[derive(Clone)]
pub(super) struct RunDiagnosticRouteState {
    pub(super) store: PgCoreControlStore,
    pub(super) auth: AuthConfig,
    pub(super) data_plane: crate::data_plane::DataPlaneState,
}

#[derive(Debug, Serialize)]
pub(super) struct BrowserRunNodeArtifactsResponse {
    pub(super) artifacts: BTreeMap<String, String>,
}

#[derive(Debug, Serialize)]
pub(super) struct BrowserRunDebugResponse {
    pub(super) run_id: String,
    pub(super) status: String,
    pub(super) attempts: Vec<BrowserRunDebugAttemptResponse>,
}

#[derive(Debug, Serialize)]
pub(crate) struct BrowserRunDebugAttemptResponse {
    pub(super) id: String,
    pub(super) node_id: String,
    pub(super) attempt_number: u32,
    pub(super) status: String,
    pub(super) resolution: String,
    pub(super) execution_backend: String,
    pub(super) workspace_id: Option<String>,
    pub(super) compute_pool_id: Option<String>,
    pub(super) compute_endpoint_id: Option<String>,
    pub(super) compute_endpoint_backend_id: Option<String>,
    pub(super) claimed_connection_generation: Option<i64>,
    pub(super) dispatch_id: Option<String>,
    pub(super) enqueued_at: Option<DateTime<Utc>>,
    pub(super) queue_expires_at: Option<DateTime<Utc>>,
    pub(super) queue_timeout_s: i32,
    pub(super) priority: i32,
    pub(super) claimed_at: Option<DateTime<Utc>>,
    pub(super) lease_expires_at: Option<DateTime<Utc>>,
    pub(super) system_retry_count: i32,
    pub(super) block_retry_count: i32,
    pub(super) system_retry_limit: i32,
    pub(super) block_retry_limit: i32,
    pub(super) placement_failures: Vec<Value>,
    pub(super) backend_handle: Option<Value>,
    pub(super) error_message: Option<String>,
    pub(super) started_at: Option<DateTime<Utc>>,
    pub(super) completed_at: Option<DateTime<Utc>>,
    pub(super) last_observed_at: Option<DateTime<Utc>>,
    pub(super) created_at: DateTime<Utc>,
}
