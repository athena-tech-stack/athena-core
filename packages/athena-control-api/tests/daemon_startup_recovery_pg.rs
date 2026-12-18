//! Multi-replica startup must retire only expired durable endpoint leases.
//! A second API process cannot disconnect a healthy connection owned by the
//! first process, and stale teardown commands cannot disconnect an adopted
//! generation.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use athena_core_control_service::store::{ComputeEndpointConnectionTeardown, PgCoreControlStore};
use athena_runtime_plane_service::state::RuntimePlaneState;
use chrono::Utc;
use sqlx::postgres::PgPoolOptions;

#[tokio::test]
async fn startup_expiry_preserves_live_owner_and_fences_stale_generation() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let user_id = uuid::Uuid::new_v4();
    let team_id = uuid::Uuid::new_v4();
    let lab_id = uuid::Uuid::new_v4();
    let compute_pool_id = uuid::Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("startup-daemon-{user_id}@t.local"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'sd', $2, now())",
        team_id,
        format!("sd-{team_id}")
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'sd', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("sd-{lab_id}")
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata, created_at) \
         VALUES ($1, $2, 'personal', $3, 'default', '{}'::jsonb, now())",
        compute_pool_id,
        lab_id,
        user_id
    )
    .execute(&pool)
    .await
    .unwrap();

    let live_endpoint_id = uuid::Uuid::new_v4();
    let live_owner_id = uuid::Uuid::new_v4();
    let live_backend_id = uuid::Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, \
              launch_id, name, status, telemetry_json, connection_owner_id, \
              connection_generation, connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, 'live', 'connected', '{}'::jsonb, \
                 $6, 7, now() + interval '10 minutes')",
        live_endpoint_id,
        compute_pool_id,
        user_id,
        format!("machine-{live_endpoint_id}"),
        uuid::Uuid::new_v4(),
        live_owner_id
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends \
             (id, compute_endpoint_id, backend, status, last_heartbeat_at) \
         VALUES ($1, $2, 'process', 'connected', now())",
        live_backend_id,
        live_endpoint_id
    )
    .execute(&pool)
    .await
    .unwrap();

    let expired_endpoint_id = uuid::Uuid::new_v4();
    let expired_owner_id = uuid::Uuid::new_v4();
    let expired_backend_id = uuid::Uuid::new_v4();
    let revoked_endpoint_id = uuid::Uuid::new_v4();
    for (endpoint_id, backend_id) in [
        (expired_endpoint_id, expired_backend_id),
        (revoked_endpoint_id, uuid::Uuid::new_v4()),
    ] {
        sqlx::query!(
            "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, \
              launch_id, name, status, telemetry_json, connection_owner_id, \
              connection_generation, connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, 'expired', 'connected', '{}'::jsonb, \
                 $6, 3, now() - interval '1 minute')",
            endpoint_id,
            compute_pool_id,
            user_id,
            format!("machine-{endpoint_id}"),
            uuid::Uuid::new_v4(),
            expired_owner_id
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query!(
            "INSERT INTO compute_endpoint_backends \
             (id, compute_endpoint_id, backend, status, last_heartbeat_at) \
         VALUES ($1, $2, 'process', 'connected', now())",
            backend_id,
            endpoint_id
        )
        .execute(&pool)
        .await
        .unwrap();
    }
    // Revocation excludes an endpoint from lease expiry even if its lease remains.
    sqlx::query!(
        "UPDATE compute_endpoints SET revoked_at = now() WHERE id = $1",
        revoked_endpoint_id
    )
    .execute(&pool)
    .await
    .unwrap();

    let store = PgCoreControlStore::new(pool.clone());
    let runtime = RuntimePlaneState::default();
    let response_waiters = athena_control_api::endpoint_transport::new_response_waiters();
    let expired = athena_control_api::maintenance::expire_stale_compute_endpoint_runtime_leases(
        &store,
        &runtime,
        &response_waiters,
    )
    .await
    .expect("startup lease expiry");
    assert!(expired >= 1);
    let revoked = athena_core_control_service::store::compute_endpoints::get_compute_endpoint(
        &pool,
        revoked_endpoint_id,
    )
    .await
    .unwrap();
    assert!(revoked.revoked_at.is_some());
    assert_eq!(revoked.connection_owner_id, Some(expired_owner_id));
    assert!(revoked.connection_lease_expires_at.is_some());

    let live: (String, Option<uuid::Uuid>, Option<i64>, bool) =
        athena_core_control_service::query_as_checked!(
            "SELECT status, connection_owner_id, connection_generation, \
                    COALESCE(connection_lease_expires_at > now(), false) \
             FROM compute_endpoints WHERE id = $1",
            live_endpoint_id
        )
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        live,
        ("connected".to_string(), Some(live_owner_id), Some(7), true),
        "another API replica must not disconnect a live endpoint"
    );
    let live_backend_status: String = sqlx::query_scalar!(
        "SELECT status FROM compute_endpoint_backends WHERE id = $1",
        live_backend_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(live_backend_status, "connected");

    let expired_row: (String, Option<uuid::Uuid>, Option<i64>, bool) =
        athena_core_control_service::query_as_checked!(
            "SELECT status, connection_owner_id, connection_generation, \
                    connection_lease_expires_at IS NULL \
             FROM compute_endpoints WHERE id = $1",
            expired_endpoint_id
        )
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        expired_row,
        ("disconnected".to_string(), None, Some(3), true)
    );
    let expired_backend_status: String = sqlx::query_scalar!(
        "SELECT status FROM compute_endpoint_backends WHERE id = $1",
        expired_backend_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(expired_backend_status, "disconnected");

    let adopted_owner_id = uuid::Uuid::new_v4();
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET connection_owner_id = $2, connection_generation = 8, \
             connection_lease_expires_at = now() + interval '10 minutes' \
         WHERE id = $1",
        live_endpoint_id,
        adopted_owner_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let stale_teardown = store
        .teardown_compute_endpoint_connection(ComputeEndpointConnectionTeardown {
            compute_endpoint_id: live_endpoint_id,
            connection_owner_id: live_owner_id,
            connection_generation: 7,
            disconnected_at: Utc::now(),
        })
        .await
        .expect("stale teardown is an idempotent no-op");
    assert!(stale_teardown.is_none());
    let adopted: (String, Option<uuid::Uuid>, Option<i64>) =
        athena_core_control_service::query_as_checked!(
            "SELECT status, connection_owner_id, connection_generation \
             FROM compute_endpoints WHERE id = $1",
            live_endpoint_id
        )
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        adopted,
        ("connected".to_string(), Some(adopted_owner_id), Some(8))
    );
}
