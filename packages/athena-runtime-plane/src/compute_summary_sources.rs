//! Pure source builders for the endpoint-backed compute summary.
//!
//! A compute endpoint is one connected daemon or runner process. Backend rows
//! describe capabilities inside that process; they are not independent
//! workers and must never multiply the endpoint's shared capacity.

use std::collections::BTreeMap;

use athena_core_control::discovery_model::ExecutionBackend;
use athena_core_control::launch_policy::effective_backend_preferences as canonical_backend_preferences;
use athena_core_control::RunnerCapabilities;
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{json, Value};
use uuid::Uuid;

fn iso(value: Option<DateTime<Utc>>) -> Value {
    match value {
        Some(ts) => Value::String(ts.to_rfc3339_opts(SecondsFormat::AutoSi, false)),
        None => Value::Null,
    }
}

#[derive(Debug, Clone)]
pub struct SummaryPool {
    pub id: Uuid,
    pub scope: String,
    pub name: String,
    pub owner_user_id: Option<Uuid>,
    pub connected_authoring_daemon_count: u32,
}

#[derive(Debug, Clone)]
pub struct SummaryComputeEndpoint {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub compute_pool_id: Uuid,
    pub compute_identity_id: Option<Uuid>,
    pub compute_identity_name: Option<String>,
    pub enrolled_by_user_id: Option<Uuid>,
    pub kind: String,
    pub name: String,
    pub status: String,
    pub limit: Option<i64>,
    pub connection_generation: i64,
    pub last_heartbeat_at: Option<DateTime<Utc>>,
    pub created_at: Option<DateTime<Utc>>,
    /// Whether the endpoint belongs in the normal live pool projection.
    /// Hidden endpoints remain in the source so waiting-run diagnosis can
    /// distinguish an offline known backend from a missing backend.
    pub visible: bool,
}

#[derive(Debug, Clone)]
pub struct SummaryComputeBackend {
    pub id: Uuid,
    pub compute_endpoint_id: Uuid,
    pub backend: ExecutionBackend,
    pub status: String,
    pub limit: Option<i64>,
    pub last_heartbeat_at: Option<DateTime<Utc>>,
    pub capabilities: Option<RunnerCapabilities>,
    /// Whether this capability belongs in its endpoint's visible tile.
    pub visible: bool,
}

/// A live or pending attempt projection from durable control-plane state.
#[derive(Debug, Clone)]
pub struct SummaryAttempt {
    pub run_id: Uuid,
    pub node_id: String,
    pub compute_pool_id: Option<Uuid>,
    pub compute_endpoint_id: Option<Uuid>,
    pub compute_endpoint_backend_id: Option<Uuid>,
    pub started_at: Option<DateTime<Utc>>,
    pub enqueued_at: Option<DateTime<Utc>>,
    pub created_at: Option<DateTime<Utc>>,
    pub priority: Option<i64>,
    pub node_environment: Option<Value>,
    pub placement_backends: Option<Value>,
    pub run_number: i64,
    pub run_name: Option<String>,
}

/// Busy counts and drawer payloads grouped once by endpoint and optionally by
/// backend. Endpoint counts include every attributed backend attempt.
#[derive(Debug, Default)]
pub struct BusyLedger {
    pub by_endpoint: BTreeMap<Uuid, i64>,
    pub by_backend: BTreeMap<Uuid, i64>,
    pub unattributed_attempts_by_endpoint: BTreeMap<Uuid, Vec<Value>>,
    pub attempts_by_backend: BTreeMap<Uuid, Vec<Value>>,
}

pub fn running_attempt_payload(attempt: &SummaryAttempt) -> Value {
    json!({
        "run_id": attempt.run_id.to_string(),
        "run_number": attempt.run_number,
        "run_name": attempt.run_name,
        "node_id": attempt.node_id,
        "started_at": iso(attempt.started_at),
    })
}

pub fn build_busy_ledger(attempts: &[SummaryAttempt]) -> BusyLedger {
    let mut ledger = BusyLedger::default();
    for attempt in attempts {
        let Some(endpoint_id) = attempt.compute_endpoint_id else {
            continue;
        };
        let payload = running_attempt_payload(attempt);
        *ledger.by_endpoint.entry(endpoint_id).or_insert(0) += 1;
        if let Some(backend_id) = attempt.compute_endpoint_backend_id {
            *ledger.by_backend.entry(backend_id).or_insert(0) += 1;
            ledger
                .attempts_by_backend
                .entry(backend_id)
                .or_default()
                .push(payload);
        } else {
            ledger
                .unattributed_attempts_by_endpoint
                .entry(endpoint_id)
                .or_default()
                .push(payload);
        }
    }
    ledger
}

pub fn pool_source(pool: &SummaryPool) -> Value {
    json!({
        "id": pool.id.to_string(),
        "scope": pool.scope,
        "name": pool.name,
        "owner_user_id": pool.owner_user_id.map(|id| id.to_string()),
        "connected_authoring_daemon_count": pool.connected_authoring_daemon_count,
    })
}

fn backend_source(row: &SummaryComputeBackend, busy: &BusyLedger) -> Value {
    json!({
        "id": row.id.to_string(),
        "backend": row.backend,
        "status": row.status,
        "limit": row.limit,
        "active_count": busy.by_backend.get(&row.id).copied().unwrap_or(0),
        "heartbeat_at": iso(row.last_heartbeat_at),
        "capabilities": row.capabilities.as_ref().map(RunnerCapabilities::to_advertised_value),
        "visible": row.visible,
        "running_attempts": busy.attempts_by_backend.get(&row.id).cloned().unwrap_or_default(),
    })
}

/// Build one summary item per endpoint. Multiple backend capabilities remain
/// nested inside that item and therefore cannot double-count endpoint limits.
pub fn build_endpoint_sources(
    endpoints: &[SummaryComputeEndpoint],
    backends: &[SummaryComputeBackend],
    busy: &BusyLedger,
) -> BTreeMap<Uuid, Vec<Value>> {
    let mut backends_by_endpoint: BTreeMap<Uuid, Vec<&SummaryComputeBackend>> = BTreeMap::new();
    for backend in backends {
        backends_by_endpoint
            .entry(backend.compute_endpoint_id)
            .or_default()
            .push(backend);
    }

    let mut endpoints_by_pool: BTreeMap<Uuid, Vec<Value>> = BTreeMap::new();
    for endpoint in endpoints {
        let active_count = busy.by_endpoint.get(&endpoint.id).copied().unwrap_or(0);
        let backend_sources = backends_by_endpoint
            .get(&endpoint.id)
            .map(|rows| {
                rows.iter()
                    .map(|row| backend_source(row, busy))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        endpoints_by_pool
            .entry(endpoint.compute_pool_id)
            .or_default()
            .push(json!({
                "id": endpoint.id.to_string(),
                "lab_id": endpoint.lab_id.to_string(),
                "pool_id": endpoint.compute_pool_id.to_string(),
                "compute_identity_id": endpoint.compute_identity_id.map(|id| id.to_string()),
                "compute_identity_name": endpoint.compute_identity_name,
                "enrolled_by_user_id": endpoint.enrolled_by_user_id.map(|id| id.to_string()),
                "kind": endpoint.kind,
                "name": endpoint.name,
                "status": endpoint.status,
                "limit": endpoint.limit,
                "active_count": active_count,
                "connection_generation": endpoint.connection_generation,
                "last_heartbeat_at": iso(endpoint.last_heartbeat_at),
                "created_at": iso(endpoint.created_at),
                "visible": endpoint.visible,
                "backends": backend_sources,
                "running_attempts": busy.unattributed_attempts_by_endpoint
                    .get(&endpoint.id)
                    .cloned()
                    .unwrap_or_default(),
            }));
    }
    endpoints_by_pool
}

/// Strict launch-time backend order. Requested backends must be a non-empty
/// subset of the executable environment's supported backends.
pub fn effective_backend_preferences(
    environment: Option<&Value>,
    placement_backends: Option<&Value>,
    node_id: &str,
) -> Result<Vec<ExecutionBackend>, String> {
    let label = format!("node '{node_id}'");
    let Some(environment) = environment.and_then(Value::as_object) else {
        return Err(format!("{label} environment is missing"));
    };
    canonical_backend_preferences(node_id, environment.get("backends"), placement_backends)
        .map_err(|error| error.to_string())
}

pub fn sort_pending_attempts(attempts: &mut [SummaryAttempt]) {
    attempts.sort_by_key(|attempt| {
        (
            attempt.priority.is_none(),
            attempt.priority.unwrap_or(0),
            attempt.enqueued_at.is_none(),
            attempt.enqueued_at.unwrap_or(DateTime::<Utc>::MAX_UTC),
            attempt.created_at.is_none(),
            attempt.created_at.unwrap_or(DateTime::<Utc>::MAX_UTC),
            attempt
                .compute_pool_id
                .map(|id| id.to_string())
                .unwrap_or_default(),
            attempt.run_id.to_string(),
            attempt.node_id.clone(),
        )
    });
}

pub fn pending_attempt_source(
    attempt: &SummaryAttempt,
    pool: &SummaryPool,
) -> Result<Value, String> {
    let wanted = effective_backend_preferences(
        attempt.node_environment.as_ref(),
        attempt.placement_backends.as_ref(),
        &attempt.node_id,
    )?;
    Ok(json!({
        "run_id": attempt.run_id.to_string(),
        "run_number": attempt.run_number,
        "run_name": attempt.run_name,
        "node_id": attempt.node_id,
        "pool_id": pool.id.to_string(),
        "pool_scope": pool.scope,
        "pool_name": pool.name,
        "wanted_backends": wanted,
        "enqueued_at": iso(attempt.enqueued_at),
        "created_at": iso(attempt.created_at),
        "priority": attempt.priority,
    }))
}

pub fn build_compute_summary_source(
    pools: &[SummaryPool],
    endpoints_by_pool: BTreeMap<Uuid, Vec<Value>>,
    pending_ordered: &[SummaryAttempt],
    computed_at: DateTime<Utc>,
) -> Value {
    let pool_by_id = pools
        .iter()
        .map(|pool| (pool.id, pool))
        .collect::<BTreeMap<_, _>>();
    let mut pending_attempts = Vec::new();
    for attempt in pending_ordered {
        let Some(pool_id) = attempt.compute_pool_id else {
            continue;
        };
        let Some(pool) = pool_by_id.get(&pool_id) else {
            continue;
        };
        if let Ok(source) = pending_attempt_source(attempt, pool) {
            pending_attempts.push(source);
        }
    }
    let endpoints = endpoints_by_pool
        .into_values()
        .flatten()
        .collect::<Vec<_>>();
    json!({
        "computed_at": computed_at.to_rfc3339_opts(SecondsFormat::AutoSi, false),
        "pools": pools.iter().map(pool_source).collect::<Vec<_>>(),
        "endpoints": endpoints,
        "pending_attempts": pending_attempts,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(index: u128) -> Uuid {
        Uuid::from_u128(index)
    }

    fn endpoint() -> SummaryComputeEndpoint {
        SummaryComputeEndpoint {
            id: id(2),
            lab_id: id(10),
            compute_pool_id: id(1),
            compute_identity_id: Some(id(3)),
            compute_identity_name: Some("fleet".to_owned()),
            enrolled_by_user_id: None,
            kind: "runner".to_owned(),
            name: "worker-a".to_owned(),
            status: "connected".to_owned(),
            limit: Some(4),
            connection_generation: 1,
            last_heartbeat_at: None,
            created_at: None,
            visible: true,
        }
    }

    fn attempt(backend_id: Option<Uuid>) -> SummaryAttempt {
        SummaryAttempt {
            run_id: id(20),
            node_id: "train".to_owned(),
            compute_pool_id: Some(id(1)),
            compute_endpoint_id: Some(id(2)),
            compute_endpoint_backend_id: backend_id,
            started_at: None,
            enqueued_at: None,
            created_at: None,
            priority: None,
            node_environment: Some(json!({"backends": ["docker"]})),
            placement_backends: None,
            run_number: 1,
            run_name: None,
        }
    }

    #[test]
    fn one_endpoint_contains_multiple_backends_without_capacity_duplication() {
        let backends = vec![
            SummaryComputeBackend {
                id: id(4),
                compute_endpoint_id: id(2),
                backend: ExecutionBackend::Docker,
                status: "connected".to_owned(),
                limit: Some(2),
                last_heartbeat_at: None,
                capabilities: Some(RunnerCapabilities::Docker {
                    cpu_millicores: 4_000,
                    memory_bytes: 8 * 1024 * 1024 * 1024,
                    gpus: vec![],
                }),
                visible: true,
            },
            SummaryComputeBackend {
                id: id(5),
                compute_endpoint_id: id(2),
                backend: ExecutionBackend::Kubernetes,
                status: "connected".to_owned(),
                limit: Some(2),
                last_heartbeat_at: None,
                capabilities: Some(RunnerCapabilities::Kubernetes {
                    accelerator_profiles: vec![],
                }),
                visible: true,
            },
        ];
        let busy = build_busy_ledger(&[attempt(Some(id(4)))]);
        let grouped = build_endpoint_sources(&[endpoint()], &backends, &busy);
        let item = &grouped[&id(1)][0];
        assert_eq!(item["limit"], 4);
        assert_eq!(item["active_count"], 1);
        assert_eq!(item["backends"].as_array().unwrap().len(), 2);
        assert_eq!(item["backends"][0]["active_count"], 1);
        assert_eq!(item["backends"][1]["active_count"], 0);
        assert_eq!(item["backends"][0]["capabilities"]["kind"], "docker");
        assert_eq!(item["backends"][1]["capabilities"]["kind"], "kubernetes");
    }

    #[test]
    fn authoring_only_endpoint_remains_visible_without_execution_capacity() {
        let mut authoring_only = endpoint();
        authoring_only.kind = "daemon".to_owned();
        authoring_only.limit = Some(0);
        let historical_backend = SummaryComputeBackend {
            id: id(4),
            compute_endpoint_id: authoring_only.id,
            backend: ExecutionBackend::Process,
            status: "disconnected".to_owned(),
            limit: Some(1),
            last_heartbeat_at: None,
            capabilities: None,
            visible: false,
        };

        let grouped = build_endpoint_sources(
            &[authoring_only],
            &[historical_backend],
            &BusyLedger::default(),
        );

        let endpoints = grouped.values().next().expect("pool remains visible");
        assert_eq!(endpoints.len(), 1);
        assert_eq!(endpoints[0]["limit"], 0);
        assert_eq!(endpoints[0]["active_count"], 0);
    }

    #[test]
    fn zero_limit_endpoint_with_active_attempt_remains_attributable() {
        let mut endpoint = endpoint();
        endpoint.limit = Some(0);
        let busy = build_busy_ledger(&[attempt(None)]);

        let grouped = build_endpoint_sources(&[endpoint], &[], &busy);

        assert_eq!(grouped[&id(1)][0]["active_count"], 1);
    }

    #[test]
    fn backend_preferences_are_strict_and_ordered() {
        let environment = json!({"backends": [" Docker ", "kubernetes", "docker"]});
        assert_eq!(
            effective_backend_preferences(Some(&environment), None, "train").unwrap(),
            vec![ExecutionBackend::Docker, ExecutionBackend::Kubernetes]
        );
        assert_eq!(
            effective_backend_preferences(
                Some(&environment),
                Some(&json!([" KUBERNETES ", "docker", "kubernetes"])),
                "train",
            )
            .unwrap(),
            vec![ExecutionBackend::Kubernetes, ExecutionBackend::Docker]
        );
        let error =
            effective_backend_preferences(Some(&environment), Some(&json!(["process"])), "train")
                .unwrap_err();
        assert_eq!(
            error,
            "Node 'train' placement.backends must be a subset of environment.backends; unsupported backend(s): process"
        );
    }

    #[test]
    fn pending_attempts_sort_by_priority_then_enqueue_time() {
        let mut low = attempt(None);
        low.run_id = id(30);
        low.priority = Some(20);
        let mut high = attempt(None);
        high.run_id = id(31);
        high.priority = Some(5);
        let mut rows = vec![low, high];
        sort_pending_attempts(&mut rows);
        assert_eq!(rows[0].run_id, id(31));
    }
}
