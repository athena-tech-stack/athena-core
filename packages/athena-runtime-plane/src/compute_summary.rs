use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};

use athena_core_control::discovery_model::ExecutionBackend;
use athena_core_control::launch_policy::ComputePoolScope;
use athena_proto::{execution::v1 as execution_pb, json::ProtoJson};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// An endpoint is green only while its server-issued connection lease is
/// valid. The source applies that lease check before this browser projection.
pub const COMPUTE_SUMMARY_LIVE_THRESHOLD_SECONDS: i64 = 60;
/// Retain recently lost endpoints for ten minutes so their work can be
/// attributed without exposing the full endpoint history.
pub const COMPUTE_SUMMARY_OFFLINE_RETENTION_SECONDS: i64 = 600;
pub const COMPUTE_SUMMARY_WAITING_RUN_DETAILS_LIMIT: usize = 10;

const fn default_visible() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ComputeSummarySource {
    pub computed_at: String,
    #[serde(default)]
    pub pools: Vec<ComputePoolSource>,
    #[serde(default)]
    pub endpoints: Vec<ComputeEndpointSource>,
    #[serde(default)]
    pub pending_attempts: Vec<ComputePendingAttemptSource>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ComputePoolSource {
    pub id: Uuid,
    pub scope: ComputePoolScope,
    pub name: String,
    pub owner_user_id: Option<Uuid>,
    pub connected_authoring_daemon_count: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ComputeEndpointSource {
    pub lab_id: Uuid,
    pub pool_id: Uuid,
    pub compute_identity_id: Option<Uuid>,
    pub compute_identity_name: Option<String>,
    pub enrolled_by_user_id: Option<Uuid>,
    pub kind: String,
    pub id: Uuid,
    pub name: String,
    pub status: String,
    pub limit: Option<u32>,
    pub active_count: u32,
    pub connection_generation: i64,
    pub last_heartbeat_at: Option<String>,
    pub created_at: Option<String>,
    #[serde(default = "default_visible")]
    pub visible: bool,
    #[serde(default)]
    pub backends: Vec<ComputeBackendSource>,
    #[serde(default)]
    pub running_attempts: Vec<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ComputeBackendSource {
    pub id: Uuid,
    pub backend: ExecutionBackend,
    pub status: String,
    pub limit: Option<u32>,
    pub active_count: u32,
    pub heartbeat_at: Option<String>,
    #[serde(default)]
    pub capabilities: Option<Value>,
    #[serde(default = "default_visible")]
    pub visible: bool,
    #[serde(default)]
    pub running_attempts: Vec<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ComputePendingAttemptSource {
    pub run_id: Uuid,
    pub run_number: i64,
    pub run_name: Option<String>,
    pub node_id: String,
    pub pool_id: Uuid,
    pub pool_scope: String,
    pub pool_name: String,
    #[serde(default)]
    pub wanted_backends: Vec<ExecutionBackend>,
    pub enqueued_at: Option<String>,
    pub created_at: Option<String>,
    pub priority: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ComputeSummaryBrowserPayload {
    pub pools: Vec<ComputePoolSummary>,
    pub waiting_runs: Vec<ComputeWaitingRun>,
    pub waiting_runs_total: u32,
    pub waiting_runs_truncated: bool,
    pub freshness: ComputeSummaryFreshness,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ComputeSummaryFreshness {
    pub live_threshold_seconds: i64,
    pub offline_retention_seconds: i64,
    pub computed_at: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ComputePoolSummary {
    pub id: Uuid,
    pub scope: String,
    pub name: String,
    pub owner_user_id: Option<Uuid>,
    pub connected_authoring_daemon_count: u32,
    pub status: String,
    pub slots: ComputePoolSlots,
    pub waiting_count: u32,
    pub endpoints: Vec<ComputeEndpointSummary>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ComputePoolSlots {
    pub limit: Option<u32>,
    pub active_count: u32,
    pub claim_budget: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ComputeEndpointSummary {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub pool_id: Uuid,
    pub compute_identity_id: Option<Uuid>,
    pub compute_identity_name: Option<String>,
    pub enrolled_by_user_id: Option<Uuid>,
    pub kind: String,
    pub name: String,
    pub status: String,
    pub limit: Option<u32>,
    pub active_count: u32,
    pub claim_budget: Option<u32>,
    pub connection_generation: i64,
    pub last_heartbeat_at: Option<String>,
    pub created_at: Option<String>,
    pub backends: Vec<ComputeBackendSummary>,
    pub running_attempts: Vec<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ComputeBackendSummary {
    pub id: Uuid,
    pub backend: ExecutionBackend,
    pub status: String,
    pub limit: Option<u32>,
    pub active_count: u32,
    pub capabilities: Option<Value>,
    pub running_attempts: Vec<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ComputeWaitingRun {
    pub run_id: Uuid,
    pub run_number: i64,
    pub run_name: Option<String>,
    pub node_id: String,
    pub pool_id: Uuid,
    pub pool_ref: ProtoJson<execution_pb::ComputePoolRef>,
    pub wanted_backends: Vec<ExecutionBackend>,
    pub unmet_backend: Option<ExecutionBackend>,
    pub diagnosis: String,
    pub queue_position: Option<u32>,
    pub offline_endpoint: Option<ComputeOfflineEndpoint>,
    pub enqueued_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ComputeOfflineEndpoint {
    pub name: String,
    pub last_seen_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
struct BackendLedgerEntry {
    pool_id: Uuid,
    backend: ExecutionBackend,
    status: String,
    claim_budget: Option<u32>,
    heartbeat_at: Option<String>,
    endpoint_name: String,
}

pub fn compute_summary_browser_payload(
    source: ComputeSummarySource,
) -> ComputeSummaryBrowserPayload {
    let mut payload = compute_summary_payload(source);
    payload
        .waiting_runs
        .truncate(COMPUTE_SUMMARY_WAITING_RUN_DETAILS_LIMIT);
    payload.waiting_runs_truncated =
        payload.waiting_runs_total as usize > payload.waiting_runs.len();
    payload
}

/// Complete canonical document. Tool inspection applies its shared byte/page budget
/// after projection; the browser keeps its existing short waiting-work preview.
pub fn compute_summary_payload(source: ComputeSummarySource) -> ComputeSummaryBrowserPayload {
    let now = parse_time(Some(source.computed_at.as_str())).unwrap_or_else(|| Utc::now());
    let mut endpoints_by_pool: BTreeMap<Uuid, Vec<ComputeEndpointSummary>> = BTreeMap::new();
    let mut ledger: HashMap<Uuid, BackendLedgerEntry> = HashMap::new();

    for endpoint in source.endpoints {
        let (pool_id, summary, entries) = compute_endpoint_summary(endpoint, now);
        for entry in entries {
            ledger.insert(entry.0, entry.1);
        }
        if summary.visible {
            endpoints_by_pool
                .entry(pool_id)
                .or_default()
                .push(summary.summary);
        }
    }

    let pending_by_pool = pending_counts_by_pool(&source.pending_attempts);
    let pools = summarize_pools(source.pools.clone(), &endpoints_by_pool, &pending_by_pool);
    let waiting_runs = diagnose_waiting_runs(source.pools, source.pending_attempts, &ledger);
    let waiting_runs_total = u32::try_from(waiting_runs.1).unwrap_or(u32::MAX);
    let waiting_runs_truncated = waiting_runs.1 > waiting_runs.0.len();

    ComputeSummaryBrowserPayload {
        pools,
        waiting_runs: waiting_runs.0,
        waiting_runs_total,
        waiting_runs_truncated,
        freshness: ComputeSummaryFreshness {
            live_threshold_seconds: COMPUTE_SUMMARY_LIVE_THRESHOLD_SECONDS,
            offline_retention_seconds: COMPUTE_SUMMARY_OFFLINE_RETENTION_SECONDS,
            computed_at: source.computed_at,
        },
    }
}

fn compute_endpoint_summary(
    endpoint: ComputeEndpointSource,
    now: DateTime<Utc>,
) -> (
    Uuid,
    VisibleComputeEndpointSummary,
    Vec<(Uuid, BackendLedgerEntry)>,
) {
    let pool_id = endpoint.pool_id;
    let endpoint_status =
        derive_freshness(&endpoint.status, endpoint.last_heartbeat_at.as_deref(), now);
    let endpoint_claim_budget =
        claim_budget(&endpoint_status, endpoint.limit, endpoint.active_count);
    let mut backend_summaries = Vec::new();
    let mut running_attempts = endpoint.running_attempts;
    let mut ledger_entries = Vec::new();
    for backend in endpoint.backends {
        let summary = compute_backend_summary(backend, &endpoint_status, now);
        let backend_claim_budget = claim_budget(
            &summary.summary.status,
            summary.summary.limit,
            summary.summary.active_count,
        );
        ledger_entries.push((
            summary.summary.id,
            BackendLedgerEntry {
                pool_id,
                backend: summary.summary.backend.clone(),
                status: summary.summary.status.clone(),
                claim_budget: combined_claim_budget(endpoint_claim_budget, backend_claim_budget),
                heartbeat_at: endpoint.last_heartbeat_at.clone(),
                endpoint_name: endpoint.name.clone(),
            },
        ));
        running_attempts.extend(summary.summary.running_attempts.clone());
        if summary.visible {
            backend_summaries.push(summary.summary);
        }
    }
    (
        pool_id,
        VisibleComputeEndpointSummary {
            visible: endpoint.visible,
            summary: ComputeEndpointSummary {
                id: endpoint.id,
                lab_id: endpoint.lab_id,
                pool_id: endpoint.pool_id,
                compute_identity_id: endpoint.compute_identity_id,
                compute_identity_name: endpoint.compute_identity_name,
                enrolled_by_user_id: endpoint.enrolled_by_user_id,
                kind: endpoint.kind,
                name: endpoint.name,
                status: endpoint_status,
                limit: endpoint.limit,
                active_count: endpoint.active_count,
                claim_budget: endpoint_claim_budget,
                connection_generation: endpoint.connection_generation,
                last_heartbeat_at: endpoint.last_heartbeat_at,
                created_at: endpoint.created_at,
                backends: backend_summaries,
                running_attempts,
            },
        },
        ledger_entries,
    )
}

fn claim_budget(status: &str, limit: Option<u32>, active_count: u32) -> Option<u32> {
    if status == "live" {
        limit.map(|limit| limit.saturating_sub(active_count))
    } else {
        Some(0)
    }
}

fn combined_claim_budget(endpoint: Option<u32>, backend: Option<u32>) -> Option<u32> {
    match (endpoint, backend) {
        (Some(endpoint), Some(backend)) => Some(endpoint.min(backend)),
        (Some(budget), None) | (None, Some(budget)) => Some(budget),
        (None, None) => None,
    }
}

struct VisibleComputeEndpointSummary {
    visible: bool,
    summary: ComputeEndpointSummary,
}

struct VisibleComputeBackendSummary {
    visible: bool,
    summary: ComputeBackendSummary,
}

fn compute_backend_summary(
    backend: ComputeBackendSource,
    endpoint_status: &str,
    now: DateTime<Utc>,
) -> VisibleComputeBackendSummary {
    let observed = derive_freshness(&backend.status, backend.heartbeat_at.as_deref(), now);
    let status = if endpoint_status == "live" {
        observed
    } else {
        endpoint_status.to_owned()
    };
    VisibleComputeBackendSummary {
        visible: backend.visible,
        summary: ComputeBackendSummary {
            id: backend.id,
            backend: backend.backend,
            status: status.clone(),
            limit: backend.limit,
            active_count: backend.active_count,
            capabilities: backend.capabilities,
            running_attempts: backend.running_attempts,
        },
    }
}

fn summarize_pools(
    pools: Vec<ComputePoolSource>,
    endpoints_by_pool: &BTreeMap<Uuid, Vec<ComputeEndpointSummary>>,
    pending_by_pool: &HashMap<Uuid, usize>,
) -> Vec<ComputePoolSummary> {
    pools
        .into_iter()
        .map(|pool| {
            let endpoints = endpoints_by_pool.get(&pool.id).cloned().unwrap_or_default();
            let active_total = endpoints
                .iter()
                .map(|endpoint| endpoint.active_count)
                .fold(0, u32::saturating_add);
            let live_endpoints = endpoints
                .iter()
                .filter(|endpoint| endpoint.status == "live")
                .collect::<Vec<_>>();
            let (limit, claim_budget) = pool_capacity(&live_endpoints);
            let statuses = endpoints
                .iter()
                .map(|endpoint| endpoint.status.clone())
                .collect::<Vec<_>>();
            ComputePoolSummary {
                id: pool.id,
                scope: pool.scope.as_str().to_owned(),
                name: pool.name,
                owner_user_id: pool.owner_user_id,
                connected_authoring_daemon_count: pool.connected_authoring_daemon_count,
                status: best_freshness(&statuses),
                slots: ComputePoolSlots {
                    limit,
                    active_count: active_total,
                    claim_budget,
                },
                waiting_count: u32::try_from(*pending_by_pool.get(&pool.id).unwrap_or(&0))
                    .unwrap_or(u32::MAX),
                endpoints,
            }
        })
        .collect()
}

fn pool_capacity(live_endpoints: &[&ComputeEndpointSummary]) -> (Option<u32>, Option<u32>) {
    if live_endpoints.is_empty() {
        return (Some(0), Some(0));
    }
    let mut limit = Some(0_u32);
    let mut claim_budget = Some(0_u32);
    for endpoint in live_endpoints {
        if let Some(current) = limit {
            limit = endpoint
                .limit
                .map(|endpoint_limit| current.saturating_add(endpoint_limit));
        }
        if let Some(current) = claim_budget {
            claim_budget = endpoint
                .claim_budget
                .map(|endpoint_budget| current.saturating_add(endpoint_budget));
        }
    }
    (limit, claim_budget)
}

fn pending_counts_by_pool(pending: &[ComputePendingAttemptSource]) -> HashMap<Uuid, usize> {
    let mut counts = HashMap::new();
    for attempt in pending {
        *counts.entry(attempt.pool_id).or_insert(0) += 1;
    }
    counts
}

fn diagnose_waiting_runs(
    pools: Vec<ComputePoolSource>,
    mut pending: Vec<ComputePendingAttemptSource>,
    ledger: &HashMap<Uuid, BackendLedgerEntry>,
) -> (Vec<ComputeWaitingRun>, usize) {
    let pool_by_id = pools
        .into_iter()
        .map(|pool| (pool.id, pool))
        .collect::<HashMap<_, _>>();
    pending.sort_by(compare_pending_attempts);
    let mut waiting_runs = Vec::new();
    let mut waiting_runs_total = 0_usize;
    let mut competition_position: HashMap<(Uuid, Vec<ExecutionBackend>), u32> = HashMap::new();
    for attempt in pending {
        let Some(pool) = pool_by_id.get(&attempt.pool_id) else {
            continue;
        };
        let mut wanted_key = attempt.wanted_backends.clone();
        wanted_key.sort();
        wanted_key.dedup();
        let position = competition_position
            .entry((attempt.pool_id, wanted_key))
            .and_modify(|count| *count = count.saturating_add(1))
            .or_insert(1);
        waiting_runs_total += 1;
        let wanted = attempt.wanted_backends.clone();
        let wanted_set = wanted.iter().cloned().collect::<HashSet<_>>();
        let matching = ledger
            .values()
            .filter(|entry| entry.pool_id == attempt.pool_id && wanted_set.contains(&entry.backend))
            .collect::<Vec<_>>();
        let mut diagnosis = "at_capacity".to_owned();
        let mut unmet_backend = None;
        let mut queue_position = None;
        let mut offline_endpoint = None;
        if matching.is_empty() {
            diagnosis = "no_endpoint".to_owned();
            unmet_backend = wanted.first().cloned();
        } else if !matching.iter().any(|entry| entry.status == "live") {
            diagnosis = "endpoints_offline".to_owned();
            let last_seen = matching.iter().max_by(|left, right| {
                cmp_optional_time(left.heartbeat_at.as_ref(), right.heartbeat_at.as_ref())
            });
            offline_endpoint = last_seen.map(|entry| ComputeOfflineEndpoint {
                name: entry.endpoint_name.clone(),
                last_seen_at: entry.heartbeat_at.clone(),
            });
        } else {
            queue_position = Some(*position);
            if matching
                .iter()
                .any(|entry| entry.status == "live" && entry.claim_budget != Some(0))
            {
                diagnosis = "awaiting_claim".to_owned();
            }
        }
        waiting_runs.push(ComputeWaitingRun {
            run_id: attempt.run_id,
            run_number: attempt.run_number,
            run_name: attempt.run_name,
            node_id: attempt.node_id,
            pool_id: attempt.pool_id,
            pool_ref: ProtoJson(execution_pb::ComputePoolRef {
                scope: match pool.scope {
                    ComputePoolScope::Personal => execution_pb::ComputePoolScope::Personal as i32,
                    ComputePoolScope::Lab => execution_pb::ComputePoolScope::Lab as i32,
                },
                name: pool.name.clone(),
            }),
            wanted_backends: wanted,
            unmet_backend,
            diagnosis,
            queue_position,
            offline_endpoint,
            enqueued_at: attempt.enqueued_at,
        });
    }
    (waiting_runs, waiting_runs_total)
}

fn derive_freshness(status: &str, _heartbeat_at: Option<&str>, _now: DateTime<Utc>) -> String {
    if status != "connected" {
        return "disconnected".to_owned();
    }
    "live".to_owned()
}

fn best_freshness(statuses: &[String]) -> String {
    statuses
        .iter()
        .min_by_key(|status| freshness_rank(status))
        .cloned()
        .unwrap_or_else(|| "disconnected".to_owned())
}

fn freshness_rank(status: &str) -> u8 {
    match status {
        "live" => 0,
        _ => 1,
    }
}

fn parse_time(value: Option<&str>) -> Option<DateTime<Utc>> {
    value
        .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
        .map(|value| value.with_timezone(&Utc))
}

fn compare_pending_attempts(
    left: &ComputePendingAttemptSource,
    right: &ComputePendingAttemptSource,
) -> Ordering {
    left.priority
        .is_none()
        .cmp(&right.priority.is_none())
        .then_with(|| left.priority.unwrap_or(0).cmp(&right.priority.unwrap_or(0)))
        .then_with(|| cmp_optional_time(left.enqueued_at.as_ref(), right.enqueued_at.as_ref()))
        .then_with(|| cmp_optional_time(left.created_at.as_ref(), right.created_at.as_ref()))
        .then_with(|| left.pool_id.cmp(&right.pool_id))
        .then_with(|| left.run_id.cmp(&right.run_id))
        .then_with(|| left.node_id.cmp(&right.node_id))
}

fn cmp_optional_time(left: Option<&String>, right: Option<&String>) -> Ordering {
    match (
        parse_time(left.map(String::as_str)),
        parse_time(right.map(String::as_str)),
    ) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some(left), Some(right)) => left.cmp(&right),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn id(index: u128) -> Uuid {
        Uuid::from_u128(index)
    }

    fn source_with_endpoint(
        computed_at: &str,
        heartbeat_at: &str,
        endpoint_status: &str,
        pending: Vec<ComputePendingAttemptSource>,
    ) -> ComputeSummarySource {
        ComputeSummarySource {
            computed_at: computed_at.to_owned(),
            pools: vec![ComputePoolSource {
                id: id(1),
                scope: ComputePoolScope::Lab,
                name: "default".to_owned(),
                owner_user_id: None,
                connected_authoring_daemon_count: 1,
            }],
            endpoints: vec![ComputeEndpointSource {
                lab_id: id(10),
                pool_id: id(1),
                compute_identity_id: Some(id(2)),
                compute_identity_name: Some("fleet".to_owned()),
                enrolled_by_user_id: None,
                kind: "runner".to_owned(),
                id: id(3),
                name: "endpoint-a".to_owned(),
                status: endpoint_status.to_owned(),
                limit: Some(5),
                active_count: 2,
                connection_generation: 7,
                last_heartbeat_at: Some(heartbeat_at.to_owned()),
                created_at: None,
                visible: true,
                backends: vec![ComputeBackendSource {
                    id: id(5),
                    backend: ExecutionBackend::Process,
                    status: endpoint_status.to_owned(),
                    limit: Some(3),
                    active_count: 2,
                    heartbeat_at: Some(heartbeat_at.to_owned()),
                    capabilities: Some(json!({"version": 1, "kind": "process"})),
                    visible: true,
                    running_attempts: vec![json!({"run_id": id(9), "node_id": "train"})],
                }],
                running_attempts: vec![],
            }],
            pending_attempts: pending,
        }
    }

    fn pending(node: &str, backend: &str, index: u128) -> ComputePendingAttemptSource {
        ComputePendingAttemptSource {
            run_id: id(100 + index),
            run_number: index as i64,
            run_name: None,
            node_id: node.to_owned(),
            pool_id: id(1),
            pool_scope: "lab".to_owned(),
            pool_name: "default".to_owned(),
            wanted_backends: vec![ExecutionBackend::parse(backend).expect("test backend")],
            enqueued_at: Some("2026-06-26T09:59:50+00:00".to_owned()),
            created_at: Some("2026-06-26T09:59:40+00:00".to_owned()),
            priority: None,
        }
    }

    #[test]
    fn endpoint_capacity_is_counted_once_across_backends() {
        let mut source = source_with_endpoint(
            "2026-06-26T10:00:00+00:00",
            "2026-06-26T09:59:30+00:00",
            "connected",
            vec![pending("eval", "process", 1)],
        );
        source.endpoints[0].backends.push(ComputeBackendSource {
            id: id(6),
            backend: ExecutionBackend::Docker,
            status: "connected".to_owned(),
            limit: Some(3),
            active_count: 0,
            heartbeat_at: Some("2026-06-26T09:59:30+00:00".to_owned()),
            capabilities: Some(json!({
                "version": 1,
                "kind": "docker",
                "cpu_millicores": 4_000,
                "memory_bytes": 8_589_934_592_u64,
                "gpus": [],
            })),
            visible: true,
            running_attempts: vec![],
        });
        let payload = compute_summary_browser_payload(source);

        assert_eq!(payload.pools[0].status, "live");
        assert_eq!(payload.pools[0].slots.active_count, 2);
        assert_eq!(payload.pools[0].slots.limit, Some(5));
        assert_eq!(payload.pools[0].slots.claim_budget, Some(3));
        assert_eq!(payload.pools[0].connected_authoring_daemon_count, 1);
        assert_eq!(payload.pools[0].endpoints.len(), 1);
        assert_eq!(payload.pools[0].endpoints[0].backends.len(), 2);
        assert_eq!(
            payload.pools[0].endpoints[0].backends[1].capabilities,
            Some(json!({
                "version": 1,
                "kind": "docker",
                "cpu_millicores": 4_000,
                "memory_bytes": 8_589_934_592_u64,
                "gpus": [],
            }))
        );
        assert_eq!(payload.waiting_runs[0].diagnosis, "awaiting_claim");
    }

    #[test]
    fn waiting_run_is_at_capacity_when_endpoint_or_compatible_backend_is_full() {
        for (endpoint_active_count, backend_active_count) in [(5, 2), (2, 3)] {
            let mut source = source_with_endpoint(
                "2026-06-26T10:00:00+00:00",
                "2026-06-26T09:59:30+00:00",
                "connected",
                vec![pending("eval", "process", 1)],
            );
            source.endpoints[0].active_count = endpoint_active_count;
            source.endpoints[0].backends[0].active_count = backend_active_count;

            let payload = compute_summary_browser_payload(source);

            assert_eq!(payload.waiting_runs[0].diagnosis, "at_capacity");
        }
    }

    #[test]
    fn waiting_run_diagnosis_uses_only_compatible_backend_capacity() {
        let mut source = source_with_endpoint(
            "2026-06-26T10:00:00+00:00",
            "2026-06-26T09:59:30+00:00",
            "connected",
            vec![
                pending("process-step", "process", 1),
                pending("docker-step", "docker", 2),
            ],
        );
        source.endpoints[0].active_count = 3;
        source.endpoints[0].backends[0].active_count = 3;
        source.endpoints[0].backends.push(ComputeBackendSource {
            id: id(6),
            backend: ExecutionBackend::Docker,
            status: "connected".to_owned(),
            limit: Some(3),
            active_count: 0,
            heartbeat_at: Some("2026-06-26T09:59:30+00:00".to_owned()),
            capabilities: None,
            visible: true,
            running_attempts: vec![],
        });

        let payload = compute_summary_browser_payload(source);
        let by_node = payload
            .waiting_runs
            .iter()
            .map(|waiting| (waiting.node_id.as_str(), waiting.diagnosis.as_str()))
            .collect::<HashMap<_, _>>();

        assert_eq!(by_node["process-step"], "at_capacity");
        assert_eq!(by_node["docker-step"], "awaiting_claim");
    }

    #[test]
    fn lease_derived_status_drives_pool_and_endpoint_status() {
        let live = compute_summary_browser_payload(source_with_endpoint(
            "2026-06-26T10:00:00+00:00",
            "2026-06-26T09:59:30+00:00",
            "connected",
            vec![],
        ));
        assert_eq!(live.pools[0].status, "live");

        let grey = compute_summary_browser_payload(source_with_endpoint(
            "2026-06-26T10:00:00+00:00",
            "2026-06-26T09:58:00+00:00", // 120s old
            "disconnected",
            vec![],
        ));
        assert_eq!(grey.pools[0].status, "disconnected");
        assert_eq!(grey.pools[0].endpoints[0].status, "disconnected");
        assert_eq!(grey.pools[0].slots.claim_budget, Some(0));
        assert_eq!(grey.pools[0].slots.active_count, 2);

        let disconnected = compute_summary_browser_payload(source_with_endpoint(
            "2026-06-26T10:00:00+00:00",
            "2026-06-26T09:53:20+00:00", // active attempt retained beyond the recent window
            "disconnected",
            vec![],
        ));
        assert_eq!(disconnected.pools[0].status, "disconnected");
        assert_eq!(disconnected.pools[0].endpoints.len(), 1);
        assert_eq!(disconnected.pools[0].endpoints[0].status, "disconnected");
    }

    #[test]
    fn non_connected_states_are_never_fresh() {
        for status in ["pending", "disconnected", "revoked"] {
            let payload = compute_summary_browser_payload(source_with_endpoint(
                "2026-06-26T10:00:00+00:00",
                "2026-06-26T09:59:30+00:00",
                status,
                vec![],
            ));
            assert_eq!(payload.pools[0].status, "disconnected", "{status}");
            assert_eq!(payload.pools[0].endpoints[0].status, "disconnected");
        }
    }

    #[test]
    fn hidden_idle_endpoint_keeps_its_pool_empty_but_diagnoses_waiting_work() {
        let mut source = source_with_endpoint(
            "2026-06-26T10:00:00+00:00",
            "2026-06-26T09:53:20+00:00",
            "disconnected",
            vec![pending("train", "process", 1)],
        );
        source.endpoints[0].visible = false;
        source.endpoints[0].backends[0].visible = false;

        let payload = compute_summary_browser_payload(source);

        assert!(payload.pools[0].endpoints.is_empty());
        assert_eq!(payload.pools[0].slots.limit, Some(0));
        assert_eq!(payload.waiting_runs[0].diagnosis, "endpoints_offline");
    }

    #[test]
    fn visible_offline_active_endpoint_keeps_its_claim_budget_closed() {
        let payload = compute_summary_browser_payload(source_with_endpoint(
            "2026-06-26T10:00:00+00:00",
            "2026-06-26T09:53:20+00:00",
            "disconnected",
            vec![],
        ));

        assert_eq!(payload.pools[0].endpoints.len(), 1);
        assert_eq!(payload.pools[0].endpoints[0].active_count, 2);
        assert_eq!(payload.pools[0].endpoints[0].claim_budget, Some(0));
        assert_eq!(payload.pools[0].slots.limit, Some(0));
    }

    #[test]
    fn hidden_dead_backend_does_not_split_endpoint_capacity() {
        let mut source = source_with_endpoint(
            "2026-06-26T10:00:00+00:00",
            "2026-06-26T09:59:30+00:00",
            "connected",
            vec![],
        );
        source.endpoints[0].backends.push(ComputeBackendSource {
            id: id(6),
            backend: ExecutionBackend::Kubernetes,
            status: "disconnected".to_owned(),
            limit: Some(1),
            active_count: 0,
            heartbeat_at: Some("2026-06-26T09:53:20+00:00".to_owned()),
            capabilities: None,
            visible: false,
            running_attempts: vec![],
        });

        let payload = compute_summary_browser_payload(source);

        assert_eq!(payload.pools[0].slots.limit, Some(5));
        assert_eq!(payload.pools[0].endpoints[0].backends.len(), 1);
        assert_eq!(
            payload.pools[0].endpoints[0].backends[0].backend,
            ExecutionBackend::Process
        );
    }

    #[test]
    fn waiting_run_with_offline_endpoints_is_diagnosed() {
        let payload = compute_summary_browser_payload(source_with_endpoint(
            "2026-06-26T10:00:00+00:00",
            "2026-06-26T09:53:20+00:00", // disconnected
            "disconnected",
            vec![pending("train", "process", 1)],
        ));
        assert_eq!(payload.waiting_runs[0].diagnosis, "endpoints_offline");
        assert!(payload.waiting_runs[0].offline_endpoint.is_some());
        assert_eq!(payload.pools[0].waiting_count, 1);
    }

    #[test]
    fn waiting_runs_cap_details_but_keep_exact_totals() {
        let pending_rows: Vec<ComputePendingAttemptSource> = (0..11)
            .map(|index| pending("train", "process", index))
            .collect();
        let payload = compute_summary_browser_payload(source_with_endpoint(
            "2026-06-26T10:00:00+00:00",
            "2026-06-26T09:59:30+00:00",
            "connected",
            pending_rows,
        ));
        assert_eq!(payload.waiting_runs.len(), 10);
        assert_eq!(payload.waiting_runs_total, 11);
        assert!(payload.waiting_runs_truncated);
        assert_eq!(payload.pools[0].waiting_count, 11);
    }

    #[test]
    fn complete_document_keeps_waiting_attempts_beyond_browser_preview() {
        let source = source_with_endpoint(
            "2026-06-26T10:00:00+00:00",
            "2026-06-26T09:59:30+00:00",
            "connected",
            (0..23)
                .map(|index| pending("train", "process", index))
                .collect(),
        );
        let complete = compute_summary_payload(source.clone());
        let browser = compute_summary_browser_payload(source);
        assert_eq!(complete.waiting_runs.len(), 23);
        assert_eq!(complete.waiting_runs_total, browser.waiting_runs_total);
        assert!(!complete.waiting_runs_truncated);
        assert_eq!(browser.waiting_runs.len(), 10);
        assert!(browser.waiting_runs_truncated);
        assert_eq!(complete.pools, browser.pools);
    }

    #[test]
    fn waiting_run_with_unsupported_backend_has_no_endpoint() {
        let payload = compute_summary_browser_payload(source_with_endpoint(
            "2026-06-26T10:00:00+00:00",
            "2026-06-26T09:59:30+00:00",
            "connected",
            vec![pending("train", "docker", 1)],
        ));
        assert_eq!(payload.waiting_runs[0].diagnosis, "no_endpoint");
        assert_eq!(
            payload.waiting_runs[0].unmet_backend,
            Some(ExecutionBackend::Docker)
        );
        assert_eq!(payload.waiting_runs[0].queue_position, None);
    }
}
