use super::*;
use athena_core_control_service::store::compute_endpoints::get_compute_endpoint;
use chrono::Utc;

async fn heartbeat_fixture(store: &PgCoreControlStore) -> ApplyComputeEndpointHeartbeat {
    let seed = seed(store.pool()).await;
    let owner = Uuid::new_v4();
    sqlx::query!(
        "UPDATE compute_endpoints SET kind = 'daemon', connection_owner_id = $2 WHERE id = $1",
        seed.compute_endpoint_id,
        owner,
    )
    .execute(store.pool())
    .await
    .unwrap();
    ApplyComputeEndpointHeartbeat {
        compute_endpoint_id: seed.compute_endpoint_id,
        connection_owner_id: owner,
        connection_generation: seed.connection_generation,
        connection_lease_expires_at: Utc::now() + chrono::Duration::minutes(5),
        telemetry: serde_json::json!({"heartbeat": "accepted"}),
        worker_limit: None,
        backends: vec![ComputeEndpointBackendRegistration {
            backend: athena_core_control::discovery_model::ExecutionBackend::Process,
            lane_limit: None,
        }],
        bindings: Vec::new(),
        materializations: Vec::new(),
    }
}

async fn endpoint_snapshot(store: &PgCoreControlStore, id: Uuid) -> serde_json::Value {
    serde_json::to_value(get_compute_endpoint(store.pool(), id).await.unwrap()).unwrap()
}

#[tokio::test]
async fn heartbeat_classifies_session_loss_without_mutating_endpoint() {
    let Some(store) = connect_store().await else {
        return;
    };
    let command = heartbeat_fixture(&store).await;
    let accepted = store
        .apply_compute_endpoint_status_heartbeat(command.clone())
        .await
        .expect("current owner can renew its connection");
    assert_eq!(accepted.endpoint.telemetry, command.telemetry);
    assert!(accepted.endpoint.last_heartbeat_at.is_some());
    assert_eq!(
        accepted
            .endpoint
            .connection_lease_expires_at
            .map(|expiry| expiry.timestamp_micros()),
        Some(command.connection_lease_expires_at.timestamp_micros())
    );

    let generation = command.connection_generation;
    for (label, status, owner, generation, revoked_at, expected) in [
        (
            "disconnected",
            "disconnected",
            None,
            generation,
            None,
            StoreConflictKind::EndpointSessionDisconnected,
        ),
        (
            "new generation",
            "disconnected",
            None,
            generation + 1,
            None,
            StoreConflictKind::EndpointSessionSuperseded,
        ),
        (
            "new owner",
            "connected",
            Some(Uuid::new_v4()),
            generation,
            None,
            StoreConflictKind::EndpointSessionSuperseded,
        ),
        (
            "revoked",
            "revoked",
            None,
            generation,
            Some(Utc::now()),
            StoreConflictKind::EndpointSessionSuperseded,
        ),
        (
            "missing owner",
            "connected",
            None,
            generation,
            None,
            StoreConflictKind::EndpointSessionSuperseded,
        ),
        (
            "pending",
            "pending",
            None,
            generation,
            None,
            StoreConflictKind::EndpointSessionSuperseded,
        ),
    ] {
        sqlx::query!(
            "UPDATE compute_endpoints SET status = $2, connection_owner_id = $3, \
             connection_generation = $4, revoked_at = $5, connection_lease_expires_at = NULL \
             WHERE id = $1",
            command.compute_endpoint_id,
            status,
            owner,
            generation,
            revoked_at,
        )
        .execute(store.pool())
        .await
        .unwrap();
        let before = endpoint_snapshot(&store, command.compute_endpoint_id).await;
        let error = store
            .apply_compute_endpoint_status_heartbeat(command.clone())
            .await
            .unwrap_err();
        assert_eq!(error.conflict_kind(), Some(expected), "{label}");
        assert_eq!(
            endpoint_snapshot(&store, command.compute_endpoint_id).await,
            before,
            "{label}"
        );
    }

    let error = store
        .apply_compute_endpoint_status_heartbeat(ApplyComputeEndpointHeartbeat {
            compute_endpoint_id: Uuid::new_v4(),
            ..command
        })
        .await
        .unwrap_err();
    assert_eq!(
        error.conflict_kind(),
        Some(StoreConflictKind::EndpointSessionSuperseded)
    );
}

#[tokio::test]
async fn heartbeat_classifies_the_state_committed_while_it_waits_for_the_row_lock() {
    let Some(store) = connect_store().await else {
        return;
    };
    for transition in ["disconnect", "replace", "revoke"] {
        let command = heartbeat_fixture(&store).await;
        let observed = get_compute_endpoint(store.pool(), command.compute_endpoint_id)
            .await
            .unwrap();
        assert_eq!(observed.status, "connected");
        assert_eq!(
            observed.connection_owner_id,
            Some(command.connection_owner_id)
        );
        assert_eq!(
            observed.connection_generation,
            Some(command.connection_generation)
        );

        // Hold the lifecycle change uncommitted so the heartbeat starts against
        // the previously valid connection, then demonstrably waits for its row.
        let mut writer = store.pool().begin().await.unwrap();
        sqlx::query!(
            "UPDATE compute_endpoints SET status = $2, connection_owner_id = $3, \
             connection_generation = $4, revoked_at = $5, connection_lease_expires_at = NULL \
             WHERE id = $1",
            command.compute_endpoint_id,
            if transition == "revoke" {
                "revoked"
            } else {
                "disconnected"
            },
            None::<Uuid>,
            command.connection_generation + i64::from(transition == "replace"),
            (transition == "revoke").then(Utc::now),
        )
        .execute(&mut *writer)
        .await
        .unwrap();
        let name = format!("heartbeat-lock-{}", Uuid::new_v4());
        let heartbeat_pool = connect_named_pool(&name).await;
        let heartbeat_store = PgCoreControlStore::new(heartbeat_pool.clone());
        let heartbeat_command = command.clone();
        let heartbeat = tokio::spawn(async move {
            heartbeat_store
                .apply_compute_endpoint_status_heartbeat(heartbeat_command)
                .await
        });
        wait_for_database_lock(store.pool(), &name).await;
        writer.commit().await.unwrap();

        let error = timeout(Duration::from_secs(5), heartbeat)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        let expected = if transition == "disconnect" {
            StoreConflictKind::EndpointSessionDisconnected
        } else {
            StoreConflictKind::EndpointSessionSuperseded
        };
        assert_eq!(error.conflict_kind(), Some(expected), "{transition}");
        let retained = get_compute_endpoint(store.pool(), command.compute_endpoint_id)
            .await
            .unwrap();
        assert_eq!(
            retained.telemetry, observed.telemetry,
            "rejected heartbeat must not write"
        );
        assert_eq!(retained.last_heartbeat_at, observed.last_heartbeat_at);
        assert!(retained.connection_owner_id.is_none());
        assert!(retained.connection_lease_expires_at.is_none());
        heartbeat_pool.close().await;
    }
}
