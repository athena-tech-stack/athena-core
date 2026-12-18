use athena_core_control_service::store::compute_endpoints::ComputeEndpointRow;
use chrono::{DateTime, Utc};
use tonic::Status;
use uuid::Uuid;

use super::{EndpointSessionAuthority, EndpointSessionIdentity, SessionFence};

/// Expiry requires a new transport and reconciliation, but does not supersede
/// the endpoint process generation. Never admit more work on the expired socket.
pub(super) fn verify_durable_lease(
    endpoint: &ComputeEndpointRow,
    generation: u64,
    owner_id: Uuid,
    now: DateTime<Utc>,
) -> Result<(), Status> {
    let generation = i64::try_from(generation)
        .map_err(|_| Status::aborted("endpoint connection generation is invalid"))?;
    if endpoint.revoked_at.is_some() || endpoint.connection_generation != Some(generation) {
        return Err(Status::aborted("endpoint transport session was superseded"));
    }
    // Maintenance clears ownership and lease fields without changing generation.
    if endpoint.status == "disconnected" && endpoint.connection_owner_id.is_none() {
        return Err(Status::unavailable(
            "endpoint transport lease ended; reconnect and reconcile",
        ));
    }
    if endpoint.status != "connected" || endpoint.connection_owner_id != Some(owner_id) {
        return Err(Status::aborted(
            "endpoint transport session no longer owns its durable lease",
        ));
    }
    if endpoint
        .connection_lease_expires_at
        .is_none_or(|expires_at| expires_at <= now)
    {
        return Err(Status::unavailable(
            "endpoint transport lease expired; reconnect and reconcile",
        ));
    }
    Ok(())
}

/// Both replacement and maintenance cancel sockets. Consult the authority
/// instead of treating the cancellation token itself as proof of replacement.
pub(super) async fn cancelled_session_status(
    authority: &dyn EndpointSessionAuthority,
    identity: &EndpointSessionIdentity,
) -> Status {
    let fence = SessionFence {
        compute_endpoint_id: identity.compute_endpoint_id.to_string(),
        connection_generation: identity.connection_generation,
        transport_session_id: identity.transport_session_id.to_string(),
    };
    match authority.verify(identity, &fence).await {
        Err(status) => status,
        Ok(()) => Status::unavailable("endpoint transport session closed; reconnect and reconcile"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;
    use tonic::Code;

    fn connected_endpoint(owner_id: Uuid, now: DateTime<Utc>) -> ComputeEndpointRow {
        ComputeEndpointRow {
            id: Uuid::new_v4(),
            compute_pool_id: Uuid::new_v4(),
            compute_identity_id: None,
            enrolled_by_user_id: Some(Uuid::new_v4()),
            lab_id: Uuid::new_v4(),
            team_id: Uuid::new_v4(),
            kind: "runner".to_owned(),
            machine_id: "test-machine".to_owned(),
            name: "test-endpoint".to_owned(),
            status: "connected".to_owned(),
            worker_limit: Some(1),
            telemetry: serde_json::json!({}),
            connected_at: Some(now),
            reservation_expires_at: None,
            last_heartbeat_at: Some(now),
            disconnected_at: None,
            revoked_at: None,
            connection_owner_id: Some(owner_id),
            connection_generation: Some(7),
            connection_lease_expires_at: Some(now + Duration::seconds(60)),
            created_at: now,
        }
    }

    #[test]
    fn lease_expiry_rejects_work_but_preserves_process_recovery() {
        let now = Utc::now();
        let owner = Uuid::new_v4();
        let mut endpoint = connected_endpoint(owner, now);
        assert!(verify_durable_lease(&endpoint, 7, owner, now).is_ok());
        for expiry in [None, Some(now), Some(now - Duration::seconds(1))] {
            endpoint.connection_lease_expires_at = expiry;
            assert_eq!(
                verify_durable_lease(&endpoint, 7, owner, now)
                    .unwrap_err()
                    .code(),
                Code::Unavailable
            );
        }
        endpoint.status = "disconnected".to_owned();
        endpoint.connection_owner_id = None;
        endpoint.connection_lease_expires_at = None;
        assert_eq!(
            verify_durable_lease(&endpoint, 7, owner, now)
                .unwrap_err()
                .code(),
            Code::Unavailable
        );
    }

    #[test]
    fn expiry_cannot_hide_replacement_or_revocation() {
        let now = Utc::now();
        let owner = Uuid::new_v4();
        for state in [
            "generation",
            "owner",
            "revoked",
            "disconnected_generation",
            "invalid",
        ] {
            let mut endpoint = connected_endpoint(owner, now);
            endpoint.connection_lease_expires_at = Some(now);
            match state {
                "generation" => endpoint.connection_generation = Some(8),
                "owner" => endpoint.connection_owner_id = Some(Uuid::new_v4()),
                "revoked" => endpoint.revoked_at = Some(now),
                "disconnected_generation" => {
                    endpoint.status = "disconnected".to_owned();
                    endpoint.connection_owner_id = None;
                    endpoint.connection_generation = Some(8);
                }
                _ => endpoint.status = "pending".to_owned(),
            }
            assert_eq!(
                verify_durable_lease(&endpoint, 7, owner, now)
                    .unwrap_err()
                    .code(),
                Code::Aborted,
                "{state}"
            );
        }
    }
}
