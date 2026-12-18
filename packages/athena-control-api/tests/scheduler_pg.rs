//! PG-backed smoke of the native execution-scheduler tick against the real
//! head-migrated schema: it drains any work left by earlier suites and proves
//! an immediate second pass is idempotent. Skips without
//! ATHENA_TEST_DATABASE_URL.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use athena_control_api::scheduler::{run_scheduler_tick, ExecutionSchedulerConfig};
use athena_core_control_service::store::PgCoreControlStore;
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::http::StatusCode;
use sqlx::postgres::PgPoolOptions;
use std::{sync::OnceLock, time::Duration};
use tokio::{net::TcpListener, sync::Mutex};

fn test_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

async fn seed_team_storage_usage(pool: &sqlx::PgPool, team_id: uuid::Uuid) {
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) \
         VALUES ($1, $2, 0) ON CONFLICT (team_id) DO NOTHING",
        uuid::Uuid::new_v4(),
        team_id,
    )
    .execute(pool)
    .await
    .expect("seed canonical team storage usage");
}

fn scheduler_config() -> ExecutionSchedulerConfig {
    ExecutionSchedulerConfig {
        interval: Duration::from_secs(5),
        startup_grace_seconds: 300,
        image_build_recovery_after: Duration::from_secs(1_800),
    }
}

#[tokio::test]
async fn scheduler_tick_is_idempotent_without_due_work() {
    let _guard = test_lock().lock().await;
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let store = PgCoreControlStore::new(pool);
    let runtime_state = RuntimePlaneState::default();
    // This suite owns a fresh database: unrelated suites cannot introduce
    // deadlines that become due between these two observations.
    let progressed = run_scheduler_tick(&store, &runtime_state, scheduler_config())
        .await
        .expect("scheduler tick executes against the real schema");
    assert_eq!(
        progressed, 0,
        "no attempt deadlines are due in this fixture"
    );
    let replayed = run_scheduler_tick(&store, &runtime_state, scheduler_config())
        .await
        .expect("scheduler tick replays against the real schema");
    assert_eq!(replayed, 0, "an immediate replay must be idempotent");
}

#[tokio::test]
async fn expire_stale_preparing_runs_is_clean_with_none_stale() {
    let _guard = test_lock().lock().await;
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let store = PgCoreControlStore::new(pool);
    let runtime = RuntimePlaneState::default();
    // No runs stuck preparing past the window -> zero failed, and the native
    // list query executes against the real schema.
    let failed = athena_control_api::maintenance::expire_stale_preparing_runs(&store, &runtime)
        .await
        .expect("preparing-run expiry executes against the real schema");
    assert_eq!(failed, 0);
}

async fn seed_compute_owner(
    pool: &sqlx::PgPool,
    prefix: &str,
) -> (uuid::Uuid, uuid::Uuid, uuid::Uuid) {
    let suffix = uuid::Uuid::new_v4();
    let user_id = uuid::Uuid::new_v4();
    let team_id = uuid::Uuid::new_v4();
    let lab_id = uuid::Uuid::new_v4();
    let compute_pool_id = uuid::Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        pool,
        user_id,
        format!("{prefix}-{suffix}@test.local"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, $2, $3, now())",
        team_id,
        format!("{prefix} team"),
        format!("{prefix}-{suffix}")
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, $4, $5, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("{prefix} lab"),
        format!("{prefix}-{lab_id}")
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'personal', $3, 'default', '{}'::jsonb)",
        compute_pool_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .unwrap();
    (user_id, lab_id, compute_pool_id)
}

#[tokio::test]
async fn maintenance_expires_an_exact_stale_compute_endpoint_runtime_lease() {
    let _guard = test_lock().lock().await;
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (user_id, lab_id, compute_pool_id) = seed_compute_owner(&pool, "endpoint-lease").await;
    let compute_endpoint_id = uuid::Uuid::new_v4();
    let compute_endpoint_backend_id = uuid::Uuid::new_v4();
    let connection_owner_id = uuid::Uuid::new_v4();
    let connection_generation = 7_i64;
    let workspace_id = uuid::Uuid::new_v4();
    let authoring_context_id = uuid::Uuid::new_v4();
    let materialization_binding_id = uuid::Uuid::new_v4();
    let observed_head_sha = "b".repeat(40);
    let repo_id = format!("example.test/runtime-lease-{workspace_id}");
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url) \
         VALUES ($1, $2, 'runtime lease repo', $3)",
        workspace_id,
        lab_id,
        &repo_id
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         VALUES ($1, $2, $3, $4, $4, 'feature/dirty', 'feature/dirty')",
        authoring_context_id,
        lab_id,
        workspace_id,
        &repo_id
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!("INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, launch_id, \
              name, status, telemetry_json, connected_at, last_heartbeat_at, \
              connection_owner_id, connection_generation, connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, 'daemon', 'connected', '{}'::jsonb, \
                 now(), now(), $6, $7, now() - interval '1 minute')", compute_endpoint_id, compute_pool_id, user_id, format!("machine-{compute_endpoint_id}"), uuid::Uuid::new_v4(), connection_owner_id, connection_generation)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO compute_endpoint_repository_mounts \
             (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
         VALUES ($1, $2, $3, '/repos/runtime-lease', 'origin')",
        uuid::Uuid::new_v4(),
        compute_endpoint_id,
        workspace_id
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, \
              binding_kind, binding_state, materialized_path, bound_at) \
         VALUES ($1, $2, $3, $4, 'managed_worktree', 'active', \
                 '/worktrees/runtime-lease-dirty', now())",
        materialization_binding_id,
        authoring_context_id,
        compute_endpoint_id,
        workspace_id
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO context_materialization_observations \
             (materialization_binding_id, authoring_context_id, connection_generation, \
              observed_head_sha, observed_is_dirty, last_seen_at, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, true, now(), now(), now())",
        materialization_binding_id,
        authoring_context_id,
        connection_generation,
        &observed_head_sha
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends \
             (id, compute_endpoint_id, backend, status, last_heartbeat_at) \
         VALUES ($1, $2, 'process', 'connected', now())",
        compute_endpoint_backend_id,
        compute_endpoint_id
    )
    .execute(&pool)
    .await
    .unwrap();

    let runtime = RuntimePlaneState::default();
    runtime
        .endpoints
        .register(
            athena_runtime_plane::EndpointRegistration {
                compute_endpoint_id,
                lab_id,
                connection_generation:
                    athena_runtime_plane::ComputeEndpointConnectionGeneration::new(
                        connection_generation as u64,
                    )
                    .expect("positive connection generation"),
                workspace_ids: std::collections::BTreeSet::from([workspace_id]),
            },
            chrono::Utc::now(),
        )
        .unwrap();
    let store = PgCoreControlStore::new(pool.clone());
    let waiters = athena_control_api::endpoint_transport::new_response_waiters();
    let expired = athena_control_api::maintenance::expire_stale_compute_endpoint_runtime_leases(
        &store, &runtime, &waiters,
    )
    .await
    .expect("runtime lease expiry");
    assert!(expired >= 1);
    assert!(runtime
        .endpoints
        .snapshot()
        .unwrap()
        .connection_generation(compute_endpoint_id)
        .is_none());

    let endpoint: (String, Option<uuid::Uuid>, Option<i64>, bool) =
        athena_core_control_service::query_as_checked!(
            "SELECT status, connection_owner_id, connection_generation, \
                connection_lease_expires_at IS NULL \
         FROM compute_endpoints WHERE id = $1",
            compute_endpoint_id
        )
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(endpoint, ("disconnected".to_owned(), None, Some(7), true));
    let backend_status: String = sqlx::query_scalar!(
        "SELECT status FROM compute_endpoint_backends WHERE id = $1",
        compute_endpoint_backend_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(backend_status, "disconnected");
    let binding: (String, Option<chrono::DateTime<chrono::Utc>>) =
        athena_core_control_service::query_as_checked!(
            "SELECT binding_state, released_at \
         FROM context_materialization_bindings WHERE id = $1",
            materialization_binding_id
        )
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(binding, ("active".to_owned(), None));
    let observation: (Option<i64>, Option<String>, bool) =
        athena_core_control_service::query_as_checked!(
            "SELECT connection_generation, observed_head_sha, observed_is_dirty \
         FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
            materialization_binding_id
        )
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        observation,
        (Some(connection_generation), Some(observed_head_sha), true)
    );
}

#[tokio::test]
async fn cleanup_old_audit_logs_executes_against_the_schema() {
    let _guard = test_lock().lock().await;
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let store = PgCoreControlStore::new(pool);
    // The retention DELETE executes against the real audit_logs schema (nothing
    // older than 90 days seeded -> zero deleted, but the query is validated).
    let deleted = athena_control_api::maintenance::cleanup_old_audit_logs(&store, 90)
        .await
        .expect("audit cleanup executes against the real schema");
    let _ = deleted;
}

#[tokio::test]
async fn managed_blob_gc_restores_a_re_referenced_blob_and_never_deletes_it() {
    let _guard = test_lock().lock().await;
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
    test_support::seed_user_with_personal_team(&pool, user_id, format!("gc-{user_id}@t.local"))
        .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) VALUES ($1,'g',$2,now())",
        team_id,
        format!("g-{team_id}")
    )
    .execute(&pool)
    .await
    .unwrap();
    // Maintenance locks this canonical accounting row before sweeping bundles.
    seed_team_storage_usage(&pool, team_id).await;
    sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) VALUES ($1,$2,$3,'g',$4,'main',now())", lab_id, user_id, team_id, format!("g-{lab_id}")).execute(&pool).await.unwrap();
    let content_hash = format!("{:0<64}", &uuid::Uuid::new_v4().simple().to_string());
    let blob_id = uuid::Uuid::new_v4();
    // A GC-pending, zero-ref tracked blob...
    sqlx::query!("INSERT INTO managed_artifact_blobs (id, lab_id, content_hash, size_bytes, ref_count, gc_pending_at) \
         VALUES ($1, $2, $3, 100, 0, now())", blob_id, lab_id, &content_hash).execute(&pool).await.unwrap();
    // ...that a live managed artifact still references.
    sqlx::query!(
        "INSERT INTO artifacts (id, lab_id, name, content_hash, source_kind, tags, metadata) \
         VALUES (gen_random_uuid(), $1, 'a', $2, 'managed', '{}'::varchar[], '{}'::jsonb)",
        lab_id,
        &content_hash
    )
    .execute(&pool)
    .await
    .unwrap();

    let store = PgCoreControlStore::new(pool.clone());
    let data_plane =
        athena_control_api::data_plane::DataPlaneState::from_pairs(std::env::vars().collect());
    let (deleted, freed) =
        athena_control_api::storage_cleanup::sweep_managed_blob_gc(&store, &data_plane)
            .await
            .expect("blob gc sweep");
    assert_eq!(deleted, 0, "a re-referenced blob is never deleted");
    assert_eq!(freed, 0);
    // The blob was restored (ref_count set to the live count, gc cleared), not deleted.
    let (ref_count, gc_pending): (i32, Option<chrono::DateTime<chrono::Utc>>) =
        athena_core_control_service::query_as_checked!(
            "SELECT ref_count, gc_pending_at FROM managed_artifact_blobs WHERE id = $1",
            blob_id
        )
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(ref_count, 1, "restored to the live reference count");
    assert!(gc_pending.is_none(), "gc_pending cleared");
}

fn storage_test_data_plane(origin: String) -> athena_control_api::data_plane::DataPlaneState {
    athena_control_api::data_plane::DataPlaneState::from_pairs(vec![
        (
            "MANAGED_ARTIFACT_STORE_PROVIDER".to_string(),
            "s3".to_string(),
        ),
        (
            "MANAGED_ARTIFACT_STORE_S3_BUCKET".to_string(),
            "managed".to_string(),
        ),
        (
            "MANAGED_ARTIFACT_STORE_S3_ENDPOINT_URL".to_string(),
            origin.clone(),
        ),
        (
            "MANAGED_ARTIFACT_STORE_S3_RUNNER_ENDPOINT_URL".to_string(),
            "http://runner.test".to_string(),
        ),
        (
            "MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID".to_string(),
            "test".to_string(),
        ),
        (
            "MANAGED_ARTIFACT_STORE_S3_SECRET_ACCESS_KEY".to_string(),
            "test-secret".to_string(),
        ),
        ("CODE_BUNDLE_STORE_PROVIDER".to_string(), "s3".to_string()),
        (
            "CODE_BUNDLE_STORE_S3_BUCKET".to_string(),
            "bundles".to_string(),
        ),
        ("CODE_BUNDLE_STORE_S3_ENDPOINT_URL".to_string(), origin),
        (
            "CODE_BUNDLE_STORE_S3_ACCESS_KEY_ID".to_string(),
            "test".to_string(),
        ),
        (
            "CODE_BUNDLE_STORE_S3_SECRET_ACCESS_KEY".to_string(),
            "test-secret".to_string(),
        ),
    ])
}

async fn seed_managed_storage_deletions(pool: &sqlx::PgPool) -> (uuid::Uuid, uuid::Uuid) {
    let team_id = uuid::Uuid::new_v4();
    let lab_id = uuid::Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'storage deletion', $2, now())",
        team_id,
        format!("storage-deletion-{team_id}"),
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) \
         VALUES ($1, $2, 30)",
        uuid::Uuid::new_v4(),
        team_id,
    )
    .execute(pool)
    .await
    .unwrap();
    seed_team_storage_usage(pool, team_id).await;
    for (store_role, object_key, accounted_bytes) in [
        ("managed_artifact", "labs/deleted/artifact", 10_i64),
        ("code_bundle", "labs/deleted/bundle", 20_i64),
    ] {
        sqlx::query!(
            "INSERT INTO managed_storage_deletions \
                 (id, team_id, lab_id, store_role, object_key, accounted_bytes, not_before) \
             VALUES ($1, $2, $3, $4, $5, $6, now())",
            uuid::Uuid::new_v4(),
            team_id,
            lab_id,
            store_role,
            object_key,
            accounted_bytes,
        )
        .execute(pool)
        .await
        .unwrap();
    }
    sqlx::query!(
        "DELETE FROM managed_storage_deletions WHERE team_id <> $1",
        team_id,
    )
    .execute(pool)
    .await
    .unwrap();

    (team_id, lab_id)
}

#[tokio::test]
async fn managed_storage_deletion_sweep_releases_bytes_after_absent_objects() {
    let _guard = test_lock().lock().await;
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (team_id, lab_id) = seed_managed_storage_deletions(&pool).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let respond = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let delete_started = std::sync::Arc::new(tokio::sync::Notify::new());
    let server_respond = respond.clone();
    let server_started = delete_started.clone();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(move |uri: axum::http::Uri| {
                let respond = server_respond.clone();
                let started = server_started.clone();
                async move {
                    // The maintenance clock also sweeps expired uploads and
                    // blobs left by other tests in the shared database. Only
                    // this fixture's queued objects simulate a stalled store.
                    let owned_object = uri.path().ends_with("/labs/deleted/artifact")
                        || uri.path().ends_with("/labs/deleted/bundle");
                    if owned_object && !respond.load(std::sync::atomic::Ordering::SeqCst) {
                        started.notify_one();
                        // Accept the DELETE but never return response headers.
                        std::future::pending::<()>().await;
                    }
                    StatusCode::NOT_FOUND
                }
            }),
        )
        .await
        .unwrap();
    });
    let data_plane = storage_test_data_plane(origin);
    let store = PgCoreControlStore::new(pool.clone());
    let config = athena_control_api::maintenance::MaintenanceConfig {
        interval: Duration::from_secs(1),
        session_stream_retention: Duration::from_secs(86_400),
        session_stream_replay_limit: 1_024,
        audit_retention_days: 90,
    };
    let shutdown = tokio_util::sync::CancellationToken::new();
    let maintenance = athena_control_api::maintenance::spawn_maintenance(
        store.clone(),
        RuntimePlaneState::default(),
        athena_control_api::endpoint_transport::new_response_waiters(),
        shutdown.clone(),
        config,
    );
    let cleanup = athena_control_api::storage_cleanup::spawn_storage_cleanup(
        store.clone(),
        data_plane.clone(),
        shutdown.clone(),
        Duration::from_secs(86_400),
    );
    tokio::time::timeout(Duration::from_secs(3), delete_started.notified())
        .await
        .expect("maintenance reaches the stalled storage server");

    // Metadata expiry must progress independently, before the stalled DELETE's
    // five-second operation deadline. Storage cleanup holds no maintenance lease.
    let (user_id, _, compute_pool_id) = seed_compute_owner(&pool, "cleanup-recovery").await;
    let endpoint_id = uuid::Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, \
              launch_id, name, status, telemetry_json, connection_owner_id, \
              connection_generation, connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, 'cleanup recovery', 'connected', '{}'::jsonb, \
                 $6, 1, now() - interval '1 minute')",
        endpoint_id,
        compute_pool_id,
        user_id,
        format!("machine-{endpoint_id}"),
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4(),
    )
    .execute(&pool)
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let status = sqlx::query_scalar!(
                "SELECT status FROM compute_endpoints WHERE id = $1",
                endpoint_id
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            if status == "disconnected" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("metadata expiry must progress while storage DELETE is still stalled");
    shutdown.cancel();
    maintenance.await.unwrap();
    cleanup.await.unwrap();

    let pending = sqlx::query_scalar!(
        "SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = $1",
        team_id,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pending, 30, "unconfirmed deletion must retain accounting");

    sqlx::query!(
        "UPDATE managed_storage_deletions SET claim_expires_at = now() - interval '1 second' \
         WHERE team_id = $1 AND claim_id IS NOT NULL",
        team_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let cancel = tokio_util::sync::CancellationToken::new();
    let maintenance = athena_control_api::storage_cleanup::spawn_storage_cleanup(
        store.clone(),
        data_plane.clone(),
        cancel.clone(),
        Duration::from_secs(86_400),
    );
    tokio::time::timeout(Duration::from_secs(3), delete_started.notified())
        .await
        .unwrap();
    cancel.cancel();
    tokio::time::timeout(Duration::from_millis(500), maintenance)
        .await
        .expect("cancellation must interrupt a pending deletion")
        .unwrap();
    let next_owner =
        athena_control_api::cluster_lease::try_tick_lease(&pool, "athena:maintenance-clock")
            .await
            .unwrap()
            .expect("cancellation releases cluster maintenance ownership");
    next_owner.rollback().await.unwrap();

    // Expired durable claims replay after timeout/cancellation. A confirmed 404
    // finalizes their original accounting exactly once.
    sqlx::query!(
        "UPDATE managed_storage_deletions SET claim_expires_at = now() - interval '1 second' \
         WHERE team_id = $1 AND claim_id IS NOT NULL",
        team_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    respond.store(true, std::sync::atomic::Ordering::SeqCst);
    let completed =
        athena_control_api::storage_cleanup::sweep_managed_storage_deletions(&store, &data_plane)
            .await
            .expect("sweep durable storage deletions");
    assert_eq!(completed, (2, 30));
    let state: (i64, i64) = athena_core_control_service::query_as_checked!(
        "SELECT usage.managed_blob_bytes, \
                (SELECT COUNT(*)::bigint FROM managed_storage_deletions \
                 WHERE lab_id = $2) \
         FROM team_storage_usage usage WHERE usage.team_id = $1",
        team_id,
        lab_id,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(state, (0, 0));
    server.abort();
}

#[tokio::test]
async fn managed_storage_cleanup_drains_slow_deletes_without_a_tick_budget() {
    let _guard = test_lock().lock().await;
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let (team_id, lab_id) = seed_managed_storage_deletions(&pool).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let requests = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let server_requests = requests.clone();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(move |uri: axum::http::Uri| {
                let requests = server_requests.clone();
                async move {
                    if !uri.path().ends_with("/labs/deleted/artifact")
                        && !uri.path().ends_with("/labs/deleted/bundle")
                    {
                        return StatusCode::NOT_FOUND;
                    }
                    let index = requests.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    if index == 0 {
                        StatusCode::NO_CONTENT
                    } else {
                        StatusCode::NOT_FOUND
                    }
                }
            }),
        )
        .await
        .unwrap();
    });
    let data_plane = storage_test_data_plane(origin);
    let store = PgCoreControlStore::new(pool.clone());
    let shutdown = tokio_util::sync::CancellationToken::new();
    let cleanup = athena_control_api::storage_cleanup::spawn_storage_cleanup(
        store,
        data_plane,
        shutdown.clone(),
        Duration::from_secs(86_400),
    );
    tokio::time::timeout(Duration::from_secs(7), async {
        loop {
            let usage = sqlx::query_scalar!(
                "SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = $1",
                team_id,
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            if usage == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("slow successful deletes and 404s must finish without waiting for another tick");
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(1), cleanup)
        .await
        .unwrap()
        .unwrap();
    let pending = sqlx::query_scalar!(
        "SELECT count(*) FROM managed_storage_deletions WHERE lab_id = $1",
        lab_id,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pending, Some(0));
    assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 2);
    server.abort();
}

#[tokio::test]
async fn managed_upload_cleanup_finishes_all_claimed_objects_with_independent_timeouts() {
    let _guard = test_lock().lock().await;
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
    test_support::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("slow-upload-cleanup-{user_id}@t.local"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'finalized staging', $2, now())",
        team_id,
        format!("slow-upload-cleanup-{team_id}")
    )
    .execute(&pool)
    .await
    .unwrap();
    seed_team_storage_usage(&pool, team_id).await;
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'finalized staging', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("slow-upload-cleanup-{lab_id}")
    )
    .execute(&pool)
    .await
    .unwrap();
    let content_hash = format!("{:0<64}", uuid::Uuid::new_v4().simple());
    let upload_id = uuid::Uuid::new_v4();
    let blob_key = athena_data_plane::managed_blob_key(&lab_id.to_string(), &content_hash);
    let staging_key =
        athena_data_plane::managed_artifact_upload_staging_key(&upload_id.to_string());
    sqlx::query!(
        "INSERT INTO artifact_uploads \
             (id, lab_id, expected_content_hash, expected_size_bytes, blob_key, staging_key, \
              status, owner_kind, created_by, created_at) \
         VALUES ($1, $2, $3, 10, $4, $5, 'uploaded', 'user', $6, now() - interval '2 days')",
        upload_id,
        lab_id,
        &content_hash,
        &blob_key,
        &staging_key,
        user_id
    )
    .execute(&pool)
    .await
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let deleted_paths = std::sync::Arc::new(Mutex::new(Vec::new()));
    let server_paths = deleted_paths.clone();
    let staging_path = format!("/managed/artifacts/{staging_key}");
    let blob_path = format!("/managed/artifacts/{blob_key}");
    let expected_paths = vec![staging_path.clone(), blob_path.clone()];
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(move |uri: axum::http::Uri| {
                let paths = server_paths.clone();
                let is_claimed_object = uri.path() == staging_path || uri.path() == blob_path;
                async move {
                    if !is_claimed_object {
                        return StatusCode::NOT_FOUND;
                    }
                    paths.lock().await.push(uri.path().to_string());
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    StatusCode::NO_CONTENT
                }
            }),
        )
        .await
        .unwrap();
    });
    let data_plane = storage_test_data_plane(origin);
    let store = PgCoreControlStore::new(pool.clone());
    // A slow candidate query has its own operation deadline; it does not
    // consume the time allowed for subsequent object deletion.
    let discovery_connections = (pool.acquire().await.unwrap(), pool.acquire().await.unwrap());
    let release_connections = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(3)).await;
        drop(discovery_connections);
    });
    let (abandoned, deleted) = tokio::time::timeout(
        Duration::from_secs(12),
        athena_control_api::storage_cleanup::sweep_abandoned_managed_uploads(&store, &data_plane),
    )
    .await
    .expect("each claimed object gets its own operation deadline")
    .expect("multi-object cleanup sweep");
    release_connections.await.unwrap();
    assert!(abandoned >= 1);
    assert_eq!(deleted, 2, "both staging and final objects were deleted");
    assert_eq!(*deleted_paths.lock().await, expected_paths);
    let row: (
        String,
        Option<String>,
        Option<uuid::Uuid>,
        Option<chrono::DateTime<chrono::Utc>>,
    ) = athena_core_control_service::query_as_checked!(
        "SELECT status, staging_key, promotion_claim_id, promotion_claim_expires_at \
         FROM artifact_uploads WHERE id = $1",
        upload_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        row,
        ("abandoned".to_string(), None, None, None),
        "finalization clears the reservation and cleanup claim after all deletes finish"
    );
    server.abort();
}

#[tokio::test]
async fn abandoned_upload_sweep_marks_expired_tracked_upload_without_storage_delete() {
    let _guard = test_lock().lock().await;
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
    test_support::seed_user_with_personal_team(&pool, user_id, format!("up-{user_id}@t.local"))
        .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) VALUES ($1,'u',$2,now())",
        team_id,
        format!("u-{team_id}")
    )
    .execute(&pool)
    .await
    .unwrap();
    seed_team_storage_usage(&pool, team_id).await;
    sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) VALUES ($1,$2,$3,'u',$4,'main',now())", lab_id, user_id, team_id, format!("u-{lab_id}")).execute(&pool).await.unwrap();
    let content_hash = format!("{:0<64}", &uuid::Uuid::new_v4().simple().to_string());
    let upload_id = uuid::Uuid::new_v4();
    // A durable blob already tracks this content -> the expired upload is abandoned
    // WITHOUT deleting the shared object.
    sqlx::query!("INSERT INTO managed_artifact_blobs (id, lab_id, content_hash, size_bytes, ref_count) VALUES (gen_random_uuid(), $1, $2, 10, 1)", lab_id, &content_hash).execute(&pool).await.unwrap();
    sqlx::query!(
        "INSERT INTO artifact_uploads \
         (id, lab_id, expected_content_hash, expected_size_bytes, blob_key, status, \
          owner_kind, created_by, created_at) \
         VALUES ($1, $2, $3, 10, $4, 'pending', 'user', $5, now() - interval '2 days')",
        upload_id,
        lab_id,
        &content_hash,
        format!("staging/{upload_id}"),
        user_id
    )
    .execute(&pool)
    .await
    .unwrap();

    let store = PgCoreControlStore::new(pool.clone());
    let data_plane =
        athena_control_api::data_plane::DataPlaneState::from_pairs(std::env::vars().collect());
    let (abandoned, deleted) =
        athena_control_api::storage_cleanup::sweep_abandoned_managed_uploads(&store, &data_plane)
            .await
            .expect("abandoned-upload sweep");
    assert!(abandoned >= 1, "the expired upload was abandoned");
    assert_eq!(deleted, 0, "tracked content -> no storage object deleted");
    let status: String = sqlx::query_scalar!(
        "SELECT status FROM artifact_uploads WHERE id = $1",
        upload_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(status, "abandoned");
}

#[tokio::test]
async fn finalized_staging_sweep_retains_evidence_when_delete_is_unavailable() {
    let _guard = test_lock().lock().await;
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
    test_support::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("finalized-staging-{user_id}@t.local"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'finalized staging', $2, now())",
        team_id,
        format!("finalized-staging-{team_id}")
    )
    .execute(&pool)
    .await
    .unwrap();
    seed_team_storage_usage(&pool, team_id).await;
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'finalized staging', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("finalized-staging-{lab_id}")
    )
    .execute(&pool)
    .await
    .unwrap();

    let content_hash = format!("{:0<64}", uuid::Uuid::new_v4().simple());
    let upload_id = uuid::Uuid::new_v4();
    let blob_key = athena_data_plane::managed_blob_key(&lab_id.to_string(), &content_hash);
    let staging_key =
        athena_data_plane::managed_artifact_upload_staging_key(&upload_id.to_string());
    sqlx::query!(
        "INSERT INTO artifact_uploads \
             (id, lab_id, expected_content_hash, expected_size_bytes, blob_key, staging_key, \
              status, owner_kind, created_by, created_at, finalized_at) \
         VALUES ($1, $2, $3, 10, $4, $5, 'finalized', 'user', $6, now(), now())",
        upload_id,
        lab_id,
        &content_hash,
        &blob_key,
        &staging_key,
        user_id
    )
    .execute(&pool)
    .await
    .unwrap();

    let store = PgCoreControlStore::new(pool.clone());
    let data_plane = athena_control_api::data_plane::DataPlaneState::default();
    let _ =
        athena_control_api::storage_cleanup::sweep_abandoned_managed_uploads(&store, &data_plane)
            .await
            .expect("finalized staging sweep");

    let row: (
        String,
        Option<String>,
        Option<uuid::Uuid>,
        Option<chrono::DateTime<chrono::Utc>>,
    ) = athena_core_control_service::query_as_checked!(
        "SELECT status, staging_key, promotion_claim_id, promotion_claim_expires_at \
         FROM artifact_uploads WHERE id = $1",
        upload_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row.0, "finalized");
    assert_eq!(row.1.as_deref(), Some(staging_key.as_str()));
    assert!(row.2.is_some(), "failed delete retains its cleanup claim");
    assert!(
        row.3
            .is_some_and(|expires_at| expires_at > chrono::Utc::now()),
        "failed delete retains expiry-bounded retry evidence"
    );
}

#[tokio::test]
async fn code_bundle_gc_executes_and_skips_without_a_backend() {
    let _guard = test_lock().lock().await;
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    // No CODE_BUNDLE_STORE_* env -> presigned delete fails -> the candidate is
    // left in place (never a row-delete without a confirmed object-delete).
    std::env::remove_var("CODE_BUNDLE_STORE_PROVIDER");
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let user_id = uuid::Uuid::new_v4();
    let team_id = uuid::Uuid::new_v4();
    let lab_id = uuid::Uuid::new_v4();
    test_support::seed_user_with_personal_team(&pool, user_id, format!("cb-{user_id}@t.local"))
        .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) VALUES ($1,'c',$2,now())",
        team_id,
        format!("c-{team_id}")
    )
    .execute(&pool)
    .await
    .unwrap();
    seed_team_storage_usage(&pool, team_id).await;
    sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) VALUES ($1,$2,$3,'c',$4,'main',now())", lab_id, user_id, team_id, format!("c-{lab_id}")).execute(&pool).await.unwrap();
    let bundle_id = uuid::Uuid::new_v4();
    sqlx::query!("INSERT INTO code_bundles (id, lab_id, repo_url, commit_sha, storage_key, content_hash, size_bytes, created_at) \
         VALUES ($1, $2, 'https://github.com/acme/p.git', 'abc123', $3, $4, 10, now() - interval '30 days')", bundle_id, lab_id, athena_data_plane::code_bundle_key(
        &lab_id.to_string(),
        &"d".repeat(64),
    ), "d".repeat(64))
    .execute(&pool)
    .await
    .unwrap();

    let store = PgCoreControlStore::new(pool.clone());
    let data_plane =
        athena_control_api::data_plane::DataPlaneState::from_pairs(std::env::vars().collect());
    let other_scan =
        athena_control_api::cluster_lease::try_tick_lease(&pool, "athena:code-bundle-gc")
            .await
            .unwrap()
            .unwrap();
    let skipped = tokio::time::timeout(
        Duration::from_secs(1),
        athena_control_api::storage_cleanup::sweep_unreferenced_code_bundles(
            &store,
            &data_plane,
            Duration::from_secs(7 * 24 * 60 * 60),
        ),
    )
    .await
    .expect("a competing scan must skip without waiting")
    .unwrap();
    assert_eq!(skipped, (0, 0, 0));
    let claim = sqlx::query_scalar!(
        "SELECT gc_claim_id FROM code_bundles WHERE id = $1",
        bundle_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(claim.is_none(), "a skipped scan must not claim an object");
    other_scan.rollback().await.unwrap();
    let (rows, objects, freed) =
        athena_control_api::storage_cleanup::sweep_unreferenced_code_bundles(
            &store,
            &data_plane,
            Duration::from_secs(7 * 24 * 60 * 60),
        )
        .await
        .expect("code-bundle sweep executes against the real schema");
    assert_eq!(
        (rows, objects, freed),
        (0, 0, 0),
        "no backend -> nothing deleted"
    );
    let exists: bool = sqlx::query_scalar!(
        "SELECT EXISTS (SELECT 1 FROM code_bundles WHERE id = $1) AS \"value!\"",
        bundle_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        exists,
        "the candidate row was not deleted without a confirmed object delete"
    );
    let claim = sqlx::query_scalar!(
        "SELECT gc_claim_id FROM code_bundles WHERE id = $1",
        bundle_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        claim.is_some(),
        "the next scan must run after the lease is released"
    );
    let next_scan =
        athena_control_api::cluster_lease::try_tick_lease(&pool, "athena:code-bundle-gc")
            .await
            .unwrap()
            .expect("an unsuccessful object deletion must release scan ownership");
    next_scan.rollback().await.unwrap();
}

#[tokio::test]
async fn bundle_upload_sweep_abandons_expired_but_keeps_a_retained_object() {
    let _guard = test_lock().lock().await;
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
    test_support::seed_user_with_personal_team(&pool, user_id, format!("cbu-{user_id}@t.local"))
        .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) VALUES ($1,'cu',$2,now())",
        team_id,
        format!("cu-{team_id}")
    )
    .execute(&pool)
    .await
    .unwrap();
    seed_team_storage_usage(&pool, team_id).await;
    sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) VALUES ($1,$2,$3,'cu',$4,'main',now())", lab_id, user_id, team_id, format!("cu-{lab_id}")).execute(&pool).await.unwrap();
    let content_hash = "1".repeat(64);
    let storage_key = athena_data_plane::code_bundle_key(&lab_id.to_string(), &content_hash);
    // A durable bundle retains this storage key...
    sqlx::query!("INSERT INTO code_bundles (id, lab_id, repo_url, commit_sha, storage_key, content_hash, size_bytes, created_at) \
         VALUES (gen_random_uuid(), $1, 'https://github.com/acme/q.git', 'c1', $2, $3, 10, now())", lab_id, &storage_key, &content_hash)
    .execute(&pool)
    .await
    .unwrap();
    // ...so an expired promotion for the same key is abandoned but its final
    // object is retained. The fixture omits staging cleanup evidence so this
    // no-backend test exercises only the durable final-object decision.
    let upload_id = uuid::Uuid::new_v4();
    let promotion_claim_id = uuid::Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO code_bundle_uploads \
             (id, lab_id, repo_url, commit_sha, expected_content_hash, expected_size_bytes, \
              storage_key, status, created_at, promotion_claim_id, promotion_claim_expires_at) \
         VALUES ($1, $2, 'https://github.com/acme/q.git', 'c1', $3, 10, $4, \
                 'promoting', now() - interval '2 days', $5, now() - interval '1 minute')",
        upload_id,
        lab_id,
        &content_hash,
        &storage_key,
        promotion_claim_id
    )
    .execute(&pool)
    .await
    .unwrap();

    let store = PgCoreControlStore::new(pool.clone());
    let data_plane =
        athena_control_api::data_plane::DataPlaneState::from_pairs(std::env::vars().collect());
    let (abandoned, deleted) =
        athena_control_api::storage_cleanup::sweep_abandoned_code_bundle_uploads(
            &store,
            &data_plane,
        )
        .await
        .expect("bundle-upload sweep");
    assert!(abandoned >= 1, "the expired upload was abandoned");
    assert_eq!(deleted, 0, "retained storage key -> object kept");
    let status: String = sqlx::query_scalar!(
        "SELECT status FROM code_bundle_uploads WHERE id = $1",
        upload_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(status, "abandoned");
}

#[tokio::test]
async fn startup_recovery_runs_cleanly_against_the_schema() {
    let _guard = test_lock().lock().await;
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let store = PgCoreControlStore::new(pool);
    let runtime = RuntimePlaneState::default();
    // Reads the startup-recovery state and expires stale preparing runs against
    // the real schema; a no-op on a clean DB (asserts it does not panic/error).
    athena_control_api::scheduler::run_startup_recovery(&store, &runtime, scheduler_config()).await;
}

#[path = "scheduler_pg/storage_cleanup.rs"]
mod storage_cleanup;
