//! Canonical enrollment projection for a durable compute endpoint.
//!
//! Persistence rows intentionally carry team ownership, connection owners,
//! lease deadlines, and telemetry. None of those implementation details are
//! part of the endpoint/browser contract. Enrollment uses this module so its
//! HTTP response cannot drift from the typed endpoint identity and backend
//! model.

use athena_core_control_service::store::compute_endpoints::{
    ComputeEndpointBackendRow, ComputeEndpointRow,
};
use serde_json::{json, Value};

pub(crate) fn endpoint_payload(
    endpoint: &ComputeEndpointRow,
    backends: &[ComputeEndpointBackendRow],
) -> Result<Value, &'static str> {
    let generation = endpoint
        .connection_generation
        .filter(|generation| *generation > 0)
        .ok_or("connected compute endpoint is missing a connection generation")?;
    let endpoint_backends = backends
        .iter()
        .filter(|backend| backend.compute_endpoint_id == endpoint.id)
        .map(|backend| {
            json!({
                "id": backend.id,
                "backend": backend.backend,
                "status": backend.status,
                "limit": backend.lane_limit,
            })
        })
        .collect::<Vec<_>>();
    let authoring_only = endpoint.kind == "daemon"
        && endpoint.worker_limit == Some(0)
        && endpoint_backends.is_empty();
    if endpoint_backends.is_empty() && !authoring_only {
        return Err("connected compute endpoint has no backends");
    }
    if endpoint.worker_limit == Some(0) && !authoring_only {
        return Err("zero-capacity daemon endpoint cannot advertise compute backends");
    }
    Ok(json!({
        "id": endpoint.id,
        "lab_id": endpoint.lab_id,
        "pool_id": endpoint.compute_pool_id,
        "compute_identity_id": endpoint.compute_identity_id,
        "kind": endpoint.kind,
        "name": endpoint.name,
        "status": endpoint.status,
        "limit": endpoint.worker_limit,
        "connection_generation": generation,
        "backends": endpoint_backends,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use uuid::Uuid;

    fn endpoint() -> ComputeEndpointRow {
        ComputeEndpointRow {
            id: Uuid::new_v4(),
            compute_pool_id: Uuid::new_v4(),
            compute_identity_id: None,
            enrolled_by_user_id: Some(Uuid::new_v4()),
            lab_id: Uuid::new_v4(),
            team_id: Uuid::new_v4(),
            kind: "daemon".to_owned(),
            machine_id: "machine".to_owned(),
            name: "local".to_owned(),
            status: "connected".to_owned(),
            worker_limit: Some(1),
            telemetry: json!({"private": true}),
            connected_at: Some(Utc::now()),
            reservation_expires_at: None,
            last_heartbeat_at: Some(Utc::now()),
            disconnected_at: None,
            revoked_at: None,
            connection_owner_id: Some(Uuid::new_v4()),
            connection_generation: Some(7),
            connection_lease_expires_at: Some(Utc::now()),
            created_at: Utc::now(),
        }
    }

    #[test]
    fn projection_hides_persistence_and_human_ownership_fields() {
        let endpoint = endpoint();
        let backend = ComputeEndpointBackendRow {
            id: Uuid::new_v4(),
            compute_endpoint_id: endpoint.id,
            backend: athena_core_control::discovery_model::ExecutionBackend::Process,
            status: "connected".to_owned(),
            lane_limit: Some(1),
            last_heartbeat_at: Some(Utc::now()),
            disconnected_at: None,
            created_at: Utc::now(),
        };
        let payload = endpoint_payload(&endpoint, &[backend]).expect("payload");
        assert_eq!(payload["connection_generation"], 7);
        assert_eq!(payload["backends"][0]["backend"], "process");
        assert!(payload.get("team_id").is_none());
        assert!(payload.get("enrolled_by_user_id").is_none());
        assert!(payload.get("telemetry").is_none());
        assert!(payload.get("connection_owner_id").is_none());
        assert!(payload.get("launch_id").is_none());
        assert!(payload.get("endpoint_key").is_none());
    }

    #[test]
    fn projection_requires_the_runtime_fence_and_capability_rows() {
        let mut endpoint = endpoint();
        endpoint.connection_generation = None;
        assert!(endpoint_payload(&endpoint, &[]).is_err());
        endpoint.connection_generation = Some(1);
        assert!(endpoint_payload(&endpoint, &[]).is_err());

        endpoint.worker_limit = Some(0);
        let payload = endpoint_payload(&endpoint, &[]).expect("authoring-only endpoint");
        assert_eq!(payload["limit"], 0);
        assert_eq!(payload["backends"], json!([]));
    }
}
