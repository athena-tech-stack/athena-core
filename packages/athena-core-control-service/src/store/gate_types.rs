use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateListFilter {
    All,
    NonRetired,
    ActiveOnly,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GateCreate {
    pub run_id: Uuid,
    pub created_by: Option<Uuid>,
    pub name: String,
    pub description: Option<String>,
    pub predicate: GatePredicate,
    pub actions: Vec<GateActionDefinition>,
    pub budget: Option<i64>,
    pub input_schema: Option<serde_json::Value>,
    /// Exact route resolved by the control edge for this gate's single lazy
    /// wake action. Sessionless gates carry no route because they cannot
    /// construct an Agent.
    pub lazy_wake_model_route_id: Option<Uuid>,
    pub wake_transcript_seed: Option<RunWakeTranscriptSeed>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateProjectionRow {
    pub gate_id: Uuid,
    pub run_id: Uuid,
    pub created_by: Option<Uuid>,
    pub name: String,
    pub description: Option<String>,
    pub predicate: GatePredicate,
    pub actions: Vec<GateActionDefinition>,
    pub wake_target_mode: Option<GateWakeTargetMode>,
    pub wake_target_agent_id: Option<Uuid>,
    pub budget: Option<i64>,
    pub input_schema: Option<serde_json::Value>,
    pub source: String,
    pub active_from_sequence: i64,
    pub retired_from_sequence: Option<i64>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GateCommandOutcome {
    pub gate: GateProjectionRow,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetireGateOutcome {
    pub gate_id: Uuid,
    pub retired: bool,
    pub retired_from_sequence: Option<i64>,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GateWebhookDispatch {
    pub claim_token: Uuid,
    pub gate_firing_id: Uuid,
    pub action_index: usize,
    pub lab_id: Uuid,
    pub run_id: Uuid,
    pub gate_id: Uuid,
    pub gate_name: String,
    pub url: String,
    pub secret_ref: Option<String>,
    pub trigger_event: serde_json::Value,
    pub input_schema: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GateFiringActionOutcome {
    pub action_index: usize,
    pub action: GateActionKind,
    pub status: String,
    pub result: serde_json::Value,
    pub live_routes: Vec<AttemptRouteRow>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GateFiringHistoryActionRow {
    pub run_results: Vec<GateRunActionResult>,
    pub action_index: usize,
    pub action: GateActionKind,
    pub status: String,
    pub result: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
pub struct GateFiringDecision {
    pub run_id: Option<Uuid>,
    pub node_ids: Vec<String>,
    pub input: Option<serde_json::Value>,
    pub resolved_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GateFiringHistoryRow {
    pub firing_id: Uuid,
    pub gate_id: Uuid,
    pub trigger_event: EventProjectionRow,
    pub budget_before: Option<i64>,
    pub budget_after: Option<i64>,
    pub fired_at: DateTime<Utc>,
    pub decisions: Vec<GateFiringDecision>,
    pub resolved_at: Option<DateTime<Utc>>,
    pub has_open_reviews: bool,
    pub actions: Vec<GateFiringHistoryActionRow>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GateFiringHistoryPage {
    pub firings: Vec<GateFiringHistoryRow>,
    pub has_more: bool,
    pub next_before_sequence: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GateFireOutcome {
    pub gate: GateProjectionRow,
    pub fired: bool,
    pub idempotent_replay: bool,
    pub created_event_id: Option<i64>,
    pub gate_firing_id: Option<Uuid>,
    pub actions: Vec<GateFiringActionOutcome>,
    pub notification: Option<RunLiveNotification>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GateEvaluationFireOutcome {
    pub gate: GateProjectionRow,
    pub created_event_id: Option<i64>,
    pub gate_firing_id: Uuid,
    pub actions: Vec<GateFiringActionOutcome>,
    pub notification: Option<RunLiveNotification>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GateEvaluationOutcome {
    pub run_id: Uuid,
    pub trigger_event_id: i64,
    pub trigger_run_sequence: i64,
    pub evaluated: bool,
    pub idempotent_replay: bool,
    pub fired_gates: Vec<GateEvaluationFireOutcome>,
    pub skipped_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PolicyEvaluationBatchOutcome {
    pub run_id: Uuid,
    pub from_sequence: i64,
    pub through_sequence: i64,
    pub evaluations: Vec<GateEvaluationOutcome>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReleaseHeldNodesOutcome {
    pub run_id: Uuid,
    pub released_node_ids: Vec<String>,
    pub held_nodes: Option<serde_json::Value>,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone)]
pub struct GateMutationAudit {
    pub principal: session_api_authority::SessionApiPrincipal,
    pub user_id: Uuid,
    pub action: String,
    pub lab_id: Uuid,
    pub details: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct GateRunActionResult {
    pub run_id: Uuid,
    pub status: String,
    pub result: serde_json::Value,
}

#[derive(Debug, Clone)]
pub struct GateRunDeliveryOutcome {
    pub run_id: Uuid,
    pub notification: Option<RunLiveNotification>,
}
