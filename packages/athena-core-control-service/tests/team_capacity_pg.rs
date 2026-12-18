//! Postgres coverage for team-wide, cross-lab capacity admission.

#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;

use std::env;

use athena_core_control_service::store::authoring_context::{
    apply_compute_endpoint_topology, ApplyComputeEndpointTopology,
    ComputeEndpointRepositoryMountInput,
};
use athena_core_control_service::store::compute_endpoints::{
    connect_compute_endpoint, ComputeEndpointBackendRegistration, ConnectComputeEndpoint,
};
use athena_core_control_service::store::{
    ComputeEndpointConnectionTeardown, ComputeEndpointGenerationDisconnect, PgCoreControlStore,
    StoreError,
};
use chrono::{Duration, Utc};
use sqlx::PgPool;
use uuid::Uuid;

struct TeamFixture {
    lab_ids: [Uuid; 2],
    compute_endpoint_ids: [Uuid; 2],
}

async fn test_pool() -> Option<PgPool> {
    let Ok(url) = env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(PgPool::connect(&url).await.expect("connect test database"))
}

async fn seed_team_fixture(pool: &PgPool, endpoint_kind: &str) -> TeamFixture {
    let team_id = Uuid::new_v4();
    let user_id = Uuid::new_v4();
    let suffix = Uuid::new_v4().simple().to_string();

    sqlx::query!(
        "INSERT INTO teams (id, name, slug) VALUES ($1, $2, $3)",
        team_id,
        format!("capacity-{suffix}"),
        format!("capacity-{suffix}")
    )
    .execute(pool)
    .await
    .expect("seed team");
    test_support::seed_unverified_user_with_personal_team_selection(
        pool,
        user_id,
        format!("capacity-{suffix}@example.com"),
        team_id,
    )
    .await;
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        team_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed team member");

    let mut lab_ids = [Uuid::nil(); 2];
    let mut compute_endpoint_ids = [Uuid::nil(); 2];
    for index in 0..2 {
        let lab_id = Uuid::new_v4();
        let compute_pool_id = Uuid::new_v4();
        let compute_identity_id = Uuid::new_v4();
        let compute_endpoint_id = Uuid::new_v4();
        lab_ids[index] = lab_id;
        compute_endpoint_ids[index] = compute_endpoint_id;

        sqlx::query!(
            "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
             VALUES ($1, $2, $3, $4, $5, 'main')",
            lab_id,
            user_id,
            team_id,
            format!("capacity-{suffix}-{index}"),
            format!("capacity-{suffix}-{index}")
        )
        .execute(pool)
        .await
        .expect("seed lab");
        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role) \
             VALUES ($1, $2, $3, 'editor')",
            Uuid::new_v4(),
            lab_id,
            user_id
        )
        .execute(pool)
        .await
        .expect("seed lab member");
        sqlx::query!(
            "INSERT INTO compute_pools (id, lab_id, scope, owner_user_id, name, metadata) \
             VALUES ($1, $2, 'lab', NULL, $3, '{}'::jsonb)",
            compute_pool_id,
            lab_id,
            format!("pool-{index}")
        )
        .execute(pool)
        .await
        .expect("seed compute pool");
        sqlx::query!(
            "INSERT INTO compute_identities \
                 (id, compute_pool_id, created_by_user_id, owner_user_id, name, status, daemon_enabled, \
                  allowed_backends, metadata) \
             VALUES ($1, $2, $3, $3, $4, 'active', true, $5, '{}'::jsonb)",
            compute_identity_id,
            compute_pool_id,
            user_id,
            format!("identity-{index}"),
            if endpoint_kind == "daemon" {
                serde_json::json!(["process"])
            } else {
                serde_json::json!(["docker"])
            }
        )
        .execute(pool)
        .await
        .expect("seed compute identity");
        sqlx::query!(
            "INSERT INTO compute_endpoints \
                 (id, compute_pool_id, compute_identity_id, kind, machine_id, endpoint_instance_id, \
                  launch_id, name, status, telemetry_json) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'pending', '{}'::jsonb)",
            compute_endpoint_id,
            compute_pool_id,
            compute_identity_id,
            endpoint_kind,
            format!("machine-{suffix}-{index}"),
            Uuid::new_v4(),
            Uuid::new_v4(),
            format!("endpoint-{index}")
        )
        .execute(pool)
        .await
        .expect("seed compute endpoint");
    }

    TeamFixture {
        lab_ids,
        compute_endpoint_ids,
    }
}

fn topology_command(fixture: &TeamFixture, index: usize) -> ApplyComputeEndpointTopology {
    ApplyComputeEndpointTopology {
        lab_id: fixture.lab_ids[index],
        compute_endpoint_id: fixture.compute_endpoint_ids[index],
        enrolled_by_user_id: None,
        repositories: vec![ComputeEndpointRepositoryMountInput {
            repo_id: format!("https://example.test/capacity-{index}.git"),
            workspace_name: format!("capacity-{index}"),
            requested_name: None,
            local_path: Some(format!("/tmp/capacity-{index}")),
            canonical_remote_name: Some("origin".to_string()),
            current_branch: None,
            last_commit_sha: None,
            is_dirty: false,
        }],
        workspace_limit_per_team: Some(1),
    }
}

#[tokio::test]
async fn empty_runner_topology_does_not_acquire_a_database_connection() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgresql://unused:unused@127.0.0.1/unused")
        .unwrap();
    pool.close().await;
    let fixture = TeamFixture {
        lab_ids: [Uuid::new_v4(), Uuid::new_v4()],
        compute_endpoint_ids: [Uuid::new_v4(), Uuid::new_v4()],
    };
    let mut command = topology_command(&fixture, 0);
    command.repositories.clear();
    let outcome = apply_compute_endpoint_topology(&pool, command)
        .await
        .expect("runner enrollment has no topology to persist");
    assert!(outcome.repositories.is_empty());
}

#[tokio::test]
async fn topology_admission_does_not_wait_for_lab_foreign_key_readers() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let fixture = seed_team_fixture(&pool, "daemon").await;
    let mut reader = pool.begin().await.unwrap();
    sqlx::query!(
        "SELECT id FROM labs WHERE id = $1 FOR KEY SHARE",
        fixture.lab_ids[0]
    )
    .fetch_one(&mut *reader)
    .await
    .unwrap();

    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        apply_compute_endpoint_topology(&pool, topology_command(&fixture, 0)),
    )
    .await
    .expect("GC and run foreign-key readers must not block topology admission")
    .expect("admit topology while the reader still holds its lock");
    reader.rollback().await.unwrap();
}

#[tokio::test]
async fn topology_lock_contention_times_out_and_releases_the_connection() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let fixture = seed_team_fixture(&pool, "daemon").await;
    let mut writer = pool.begin().await.unwrap();
    sqlx::query!(
        "SELECT id FROM labs WHERE id = $1 FOR UPDATE",
        fixture.lab_ids[0]
    )
    .fetch_one(&mut *writer)
    .await
    .unwrap();

    let error = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        apply_compute_endpoint_topology(&pool, topology_command(&fixture, 0)),
    )
    .await
    .expect("a blocked enrollment must release its pool connection promptly")
    .expect_err("the lab writer prevents admission");
    assert!(error.is_retryable_transaction_failure());
    assert!(matches!(
        error,
        StoreError::Database(sqlx::Error::Database(ref database))
            if database.code().as_deref() == Some("55P03")
    ));
    writer.rollback().await.unwrap();
    apply_compute_endpoint_topology(&pool, topology_command(&fixture, 0))
        .await
        .expect("retry the whole admission after contention clears");
}

#[tokio::test]
async fn workspace_admission_is_atomic_across_labs_in_one_team() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let fixture = seed_team_fixture(&pool, "daemon").await;

    let (left, right) = tokio::join!(
        apply_compute_endpoint_topology(&pool, topology_command(&fixture, 0)),
        apply_compute_endpoint_topology(&pool, topology_command(&fixture, 1)),
    );
    let outcomes = [left, right];
    assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 1);
    let rejected = outcomes
        .iter()
        .find_map(|outcome| outcome.as_ref().err())
        .expect("one cross-lab workspace admission must be rejected");
    assert!(matches!(
        rejected,
        StoreError::LimitExceeded {
            resource: "workspace",
            scope: "team",
            limit: 1,
        }
    ));
}

fn connect_command(
    compute_endpoint_id: Uuid,
    connection_owner_id: Uuid,
    endpoint_kind: &str,
) -> ConnectComputeEndpoint {
    ConnectComputeEndpoint {
        compute_endpoint_id,
        connection_owner_id,
        connection_lease_expires_at: Utc::now() + Duration::minutes(5),
        telemetry: serde_json::json!({}),
        worker_limit: None,
        backends: vec![ComputeEndpointBackendRegistration {
            backend: if endpoint_kind == "daemon" {
                athena_core_control::discovery_model::ExecutionBackend::Process
            } else {
                athena_core_control::discovery_model::ExecutionBackend::Docker
            },
            lane_limit: None,
        }],
        live_endpoint_limit_per_team: Some(1),
    }
}

async fn assert_live_endpoint_limit_and_release(pool: &PgPool, endpoint_kind: &str) {
    let fixture = seed_team_fixture(pool, endpoint_kind).await;
    let owner_ids = [Uuid::new_v4(), Uuid::new_v4()];
    let commands = [
        connect_command(fixture.compute_endpoint_ids[0], owner_ids[0], endpoint_kind),
        connect_command(fixture.compute_endpoint_ids[1], owner_ids[1], endpoint_kind),
    ];

    let (left, right) = tokio::join!(
        connect_compute_endpoint(pool, commands[0].clone()),
        connect_compute_endpoint(pool, commands[1].clone()),
    );
    let outcomes = [left, right];
    let admitted_index = outcomes
        .iter()
        .position(Result::is_ok)
        .expect("one endpoint must be admitted");
    let rejected_index = 1 - admitted_index;
    assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 1);
    let expected_resource = if endpoint_kind == "daemon" {
        "live_daemon_endpoint"
    } else {
        "live_runner_endpoint"
    };
    assert!(matches!(
        outcomes[rejected_index].as_ref().expect_err("one rejection"),
        StoreError::LimitExceeded {
            resource,
            scope: "team",
            limit: 1,
        } if *resource == expected_resource
    ));

    let admitted = outcomes[admitted_index]
        .as_ref()
        .expect("admitted endpoint outcome");
    let store = PgCoreControlStore::new(pool.clone());
    store
        .teardown_compute_endpoint_connection(ComputeEndpointConnectionTeardown {
            compute_endpoint_id: fixture.compute_endpoint_ids[admitted_index],
            connection_owner_id: owner_ids[admitted_index],
            connection_generation: admitted
                .endpoint
                .connection_generation
                .expect("connected endpoint generation"),
            disconnected_at: Utc::now(),
        })
        .await
        .expect("disconnect admitted endpoint")
        .expect("exact generation disconnects");

    connect_compute_endpoint(pool, commands[rejected_index].clone())
        .await
        .expect("released team capacity admits the waiting endpoint");
}

#[tokio::test]
async fn live_daemon_and_runner_admission_is_team_wide_and_disconnect_releases_capacity() {
    let Some(pool) = test_pool().await else {
        return;
    };
    assert_live_endpoint_limit_and_release(&pool, "daemon").await;
    assert_live_endpoint_limit_and_release(&pool, "runner").await;
}

#[tokio::test]
async fn generation_disconnect_is_atomic_idempotent_and_generation_fenced() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let fixture = seed_team_fixture(&pool, "daemon").await;
    let compute_endpoint_id = fixture.compute_endpoint_ids[0];
    let connection_owner_id = Uuid::new_v4();
    let connected = connect_compute_endpoint(
        &pool,
        connect_command(compute_endpoint_id, connection_owner_id, "daemon"),
    )
    .await
    .expect("connect endpoint");
    let connection_generation = connected
        .endpoint
        .connection_generation
        .expect("connected endpoint generation");
    let store = PgCoreControlStore::new(pool.clone());

    let generation_command = ComputeEndpointGenerationDisconnect {
        compute_endpoint_id,
        connection_generation,
        disconnected_at: Utc::now() - Duration::seconds(2),
    };
    let exact_command = ComputeEndpointConnectionTeardown {
        compute_endpoint_id,
        connection_owner_id,
        connection_generation,
        disconnected_at: Utc::now() - Duration::seconds(1),
    };
    let (generation_disconnect, exact_teardown) = tokio::join!(
        store.disconnect_compute_endpoint_generation(generation_command),
        store.teardown_compute_endpoint_connection(exact_command.clone()),
    );
    let generation_disconnect = generation_disconnect
        .expect("generation disconnect racing exact teardown")
        .expect("matching generation disconnect outcome");
    let exact_teardown = exact_teardown
        .expect("exact teardown racing disconnect")
        .expect("exact teardown is idempotent when generation disconnect wins");
    assert_eq!(exact_teardown, generation_disconnect);
    assert_eq!(
        generation_disconnect.connection_generation,
        connection_generation
    );

    let initially_disconnected_at = sqlx::query_scalar!(
        "SELECT disconnected_at FROM compute_endpoints WHERE id = $1",
        compute_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("load disconnect timestamp")
    .expect("endpoint is disconnected");
    let repeated = store
        .disconnect_compute_endpoint_generation(ComputeEndpointGenerationDisconnect {
            compute_endpoint_id,
            connection_generation,
            disconnected_at: Utc::now(),
        })
        .await
        .expect("repeat disconnect")
        .expect("repeat is idempotently successful");
    assert_eq!(repeated, generation_disconnect);
    let repeated_disconnected_at = sqlx::query_scalar!(
        "SELECT disconnected_at FROM compute_endpoints WHERE id = $1",
        compute_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("reload disconnect timestamp")
    .expect("endpoint remains disconnected");
    assert_eq!(repeated_disconnected_at, initially_disconnected_at);

    let repeated_exact = store
        .teardown_compute_endpoint_connection(ComputeEndpointConnectionTeardown {
            disconnected_at: Utc::now(),
            ..exact_command.clone()
        })
        .await
        .expect("repeat exact teardown")
        .expect("repeat exact teardown is idempotently successful");
    assert_eq!(repeated_exact, generation_disconnect);
    let exact_repeated_disconnected_at = sqlx::query_scalar!(
        "SELECT disconnected_at FROM compute_endpoints WHERE id = $1",
        compute_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("reload exact teardown timestamp")
    .expect("endpoint remains disconnected after exact teardown");
    assert_eq!(exact_repeated_disconnected_at, initially_disconnected_at);

    let replacement_owner_id = Uuid::new_v4();
    sqlx::query!(
        "UPDATE compute_endpoints SET status = 'connected', disconnected_at = NULL, \
             connection_owner_id = $2, connection_generation = $3, \
             connection_lease_expires_at = now() + interval '5 minutes' WHERE id = $1",
        compute_endpoint_id,
        replacement_owner_id,
        connection_generation
    )
    .execute(&pool)
    .await
    .expect("install replacement owner");
    assert!(store
        .teardown_compute_endpoint_connection(ComputeEndpointConnectionTeardown {
            disconnected_at: Utc::now(),
            ..exact_command.clone()
        })
        .await
        .expect("stale-owner exact teardown")
        .is_none());
    let replacement_owner = sqlx::query!(
        "SELECT status, connection_owner_id, connection_generation \
         FROM compute_endpoints WHERE id = $1",
        compute_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("load replacement owner");
    assert_eq!(replacement_owner.status, "connected");
    assert_eq!(
        replacement_owner.connection_owner_id,
        Some(replacement_owner_id)
    );
    assert_eq!(
        replacement_owner.connection_generation,
        Some(connection_generation)
    );

    let replacement_generation = connection_generation + 1;
    sqlx::query!(
        "UPDATE compute_endpoints SET status = 'connected', disconnected_at = NULL, \
             connection_owner_id = $2, connection_generation = $3, \
             connection_lease_expires_at = now() + interval '5 minutes' WHERE id = $1",
        compute_endpoint_id,
        replacement_owner_id,
        replacement_generation
    )
    .execute(&pool)
    .await
    .expect("install replacement generation");
    assert!(store
        .teardown_compute_endpoint_connection(ComputeEndpointConnectionTeardown {
            disconnected_at: Utc::now(),
            ..exact_command
        })
        .await
        .expect("stale-generation exact teardown")
        .is_none());
    assert!(store
        .disconnect_compute_endpoint_generation(ComputeEndpointGenerationDisconnect {
            compute_endpoint_id,
            connection_generation,
            disconnected_at: Utc::now(),
        })
        .await
        .expect("stale disconnect command")
        .is_none());
    let replacement = sqlx::query!(
        "SELECT status, connection_owner_id, connection_generation \
         FROM compute_endpoints WHERE id = $1",
        compute_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("load replacement generation");
    assert_eq!(replacement.status, "connected");
    assert_eq!(replacement.connection_owner_id, Some(replacement_owner_id));
    assert_eq!(
        replacement.connection_generation,
        Some(replacement_generation)
    );

    sqlx::query!(
        "UPDATE compute_endpoints SET connection_owner_id = NULL WHERE id = $1",
        compute_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("seed invalid owner state");
    let error = store
        .disconnect_compute_endpoint_generation(ComputeEndpointGenerationDisconnect {
            compute_endpoint_id,
            connection_generation: replacement_generation,
            disconnected_at: Utc::now(),
        })
        .await
        .expect_err("connected endpoint without an owner is invalid");
    assert!(matches!(
        error,
        StoreError::Conflict(message) if message.contains("has no connection owner")
    ));
    let exact_error = store
        .teardown_compute_endpoint_connection(ComputeEndpointConnectionTeardown {
            compute_endpoint_id,
            connection_owner_id: replacement_owner_id,
            connection_generation: replacement_generation,
            disconnected_at: Utc::now(),
        })
        .await
        .expect_err("exact teardown rejects the same invalid owner state");
    assert!(matches!(
        exact_error,
        StoreError::Conflict(message) if message.contains("has no connection owner")
    ));
}
