use super::*;
use sqlx::postgres::PgListener;

async fn notification(listener: &mut PgListener) -> sqlx::postgres::PgNotification {
    tokio::time::timeout(Duration::from_secs(3), listener.recv())
        .await
        .expect("committed work wakes its consumer")
        .unwrap()
}

async fn assert_quiet(listener: &mut PgListener) {
    assert!(
        tokio::time::timeout(Duration::from_millis(75), listener.recv())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn registry_hints_follow_commits_and_targeted_reads_preserve_other_endpoints() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let other =
        seed_discovery_endpoint(&pool, &surface, surface.compute_pool_id, 1, "wakeups").await;
    let runtime = RuntimePlaneState::default();
    reconcile_endpoint_registry(&pool, &runtime, None)
        .await
        .unwrap();
    let mut listener = PgListener::connect_with(&pool).await.unwrap();
    listener.listen("athena_endpoint_registry").await.unwrap();

    sqlx::query!(
        "UPDATE compute_endpoints SET last_heartbeat_at = now(), \
         connection_lease_expires_at = now() + interval '15 minutes' WHERE id = $1",
        surface.compute_endpoint_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_quiet(&mut listener).await;

    let mut tx = pool.begin().await.unwrap();
    sqlx::query!(
        "UPDATE compute_endpoints SET status = 'disconnected' WHERE id = $1",
        surface.compute_endpoint_id
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    assert_quiet(&mut listener).await;
    tx.rollback().await.unwrap();
    assert_quiet(&mut listener).await;

    sqlx::query!(
        "UPDATE compute_endpoints SET status = 'disconnected' WHERE id = $1",
        surface.compute_endpoint_id
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        notification(&mut listener).await.payload(),
        surface.compute_endpoint_id.to_string()
    );
    reconcile_endpoint_registry(&pool, &runtime, Some(&[surface.compute_endpoint_id]))
        .await
        .unwrap();
    let registry = runtime.endpoints.snapshot().unwrap();
    let connected = registry.connected_compute_endpoint_ids_all();
    assert!(!connected.contains(&surface.compute_endpoint_id));
    assert!(connected.contains(&other));
    assert!(registry
        .workspace_ids(other)
        .contains(&surface.workspace_id));

    sqlx::query!(
        "DELETE FROM compute_endpoint_repository_mounts WHERE compute_endpoint_id = $1",
        other
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        notification(&mut listener).await.payload(),
        other.to_string()
    );
    reconcile_endpoint_registry(&pool, &runtime, Some(&[other]))
        .await
        .unwrap();
    assert!(runtime
        .endpoints
        .snapshot()
        .unwrap()
        .workspace_ids(other)
        .is_empty());
}

#[tokio::test]
async fn command_hints_follow_pending_work_and_results_have_their_own_channel() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let mut listener = PgListener::connect_with(&pool).await.unwrap();
    listener
        .listen_all(["athena_endpoint_commands", "athena_endpoint_results"])
        .await
        .unwrap();
    let id = Uuid::new_v4();
    let command = ensure_command(
        id,
        surface.generation,
        persistence_fence(&surface),
        &surface.head_sha,
    );
    for commit in [false, true] {
        let mut tx = pool.begin().await.unwrap();
        sqlx::query!(
            "INSERT INTO compute_endpoint_outbound_commands \
             (id, compute_endpoint_id, target_connection_generation, payload_proto, payload_digest, expires_at) \
             VALUES ($1, $2, $3, $4, $5, now() + interval '1 minute')",
            id, surface.compute_endpoint_id, surface.generation,
            command.encode_to_vec(), command.payload_digest,
        ).execute(&mut *tx).await.unwrap();
        assert_quiet(&mut listener).await;
        if commit {
            tx.commit().await.unwrap();
            let hint = notification(&mut listener).await;
            assert_eq!(hint.channel(), "athena_endpoint_commands");
            assert_eq!(hint.payload(), surface.compute_endpoint_id.to_string());
        } else {
            tx.rollback().await.unwrap();
            assert_quiet(&mut listener).await;
        }
    }
    sqlx::query!(
        "UPDATE compute_endpoint_outbound_commands SET claimed_at = now(), \
         claimed_by_connection_generation = $2 WHERE id = $1",
        id,
        surface.generation,
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_quiet(&mut listener).await;
    let mut retargeted = command.clone();
    retargeted.target_connection_generation = (surface.generation + 1) as u64;
    for changed in [true, false] {
        sqlx::query!(
            "UPDATE compute_endpoint_outbound_commands \
             SET target_connection_generation = $2, payload_proto = $3, \
                 claimed_by_connection_generation = NULL, claimed_at = NULL, \
                 last_error = NULL \
             WHERE id = $1",
            id,
            surface.generation + 1,
            retargeted.encode_to_vec(),
        )
        .execute(&pool)
        .await
        .unwrap();
        if changed {
            let hint = notification(&mut listener).await;
            assert_eq!(hint.channel(), "athena_endpoint_commands");
            assert_eq!(hint.payload(), surface.compute_endpoint_id.to_string());
        }
        assert_quiet(&mut listener).await;
    }
    sqlx::query!(
        "UPDATE compute_endpoint_outbound_commands SET accepted_at = now() WHERE id = $1",
        id,
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_quiet(&mut listener).await;
    let result = failure_result(id, Uuid::new_v4(), "test_failure");
    sqlx::query!(
        "UPDATE compute_endpoint_outbound_commands SET accepted_at = now(), \
         completed_at = now(), result_id = $2, result_proto = $3 WHERE id = $1",
        id,
        Uuid::parse_str(&result.result_id).unwrap(),
        result.encode_to_vec(),
    )
    .execute(&pool)
    .await
    .unwrap();
    let hint = notification(&mut listener).await;
    assert_eq!(hint.channel(), "athena_endpoint_results");
    assert_eq!(hint.payload(), id.to_string());
    assert_quiet(&mut listener).await;
}
