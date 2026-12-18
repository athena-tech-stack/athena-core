use super::*;
use athena_core_control::discovery_model::InspectorCatalog;
use athena_core_control_service::store::inspector_projection::{
    persist_inspector_catalog, read_inspector_catalog, InspectorProjectionWrite,
};
use std::{str::FromStr, time::Duration};
use tokio::time::{sleep, timeout};

async fn writer_pool() -> (String, sqlx::PgPool) {
    let application = format!("inspector-writer-{}", Uuid::new_v4());
    let options = sqlx::postgres::PgConnectOptions::from_str(
        &std::env::var("ATHENA_TEST_DATABASE_URL").unwrap(),
    )
    .unwrap()
    .application_name(&application);
    let catalog_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .unwrap();
    (application, catalog_pool)
}

async fn wait_for_lock(pool: &sqlx::PgPool, application: &str) {
    timeout(Duration::from_secs(5), async {
        loop {
            let waiting = sqlx::query_scalar!(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name = $1 AND wait_event_type = 'Lock') AS \"waiting!\"",
                application,
            ).fetch_one(pool).await.unwrap();
            if waiting { break; }
            sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("catalog writer reached its lock");
}

#[tokio::test]
async fn inspector_catalog_and_heartbeat_share_endpoint_first_lock_order() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let binding = sqlx::query!(
        "SELECT compute_endpoint_id, materialized_path FROM context_materialization_bindings WHERE id = $1",
        seed.binding_id,
    ).fetch_one(&pool).await.unwrap();
    let endpoint_id = binding.compute_endpoint_id;
    let mut heartbeat = pool.begin().await.unwrap();
    sqlx::query!(
        "SELECT id FROM compute_endpoints WHERE id = $1 FOR UPDATE",
        endpoint_id
    )
    .fetch_one(&mut *heartbeat)
    .await
    .unwrap();

    let (application, catalog_pool) = writer_pool().await;
    let binding_id = seed.binding_id;
    let authoring_context_id = seed.authoring_context_id;
    let workspace_id = seed.workspace_id;
    let materialized_path = binding.materialized_path.clone();
    let writer = tokio::spawn(async move {
        persist_inspector_catalog(
            &catalog_pool,
            InspectorProjectionWrite {
                binding_id,
                authoring_context_id,
                workspace_id,
                endpoint_id,
                generation: 1,
                branch_name: "main",
                materialized_path: &materialized_path,
                catalog: &InspectorCatalog {
                    sequence: 2,
                    inspectors: vec![],
                    error: None,
                },
            },
        )
        .await
    });
    wait_for_lock(&pool, &application).await;

    // This is the next heartbeat lock. The old joined catalog query retained
    // the binding while waiting for the endpoint, closing a deadlock cycle.
    timeout(Duration::from_secs(2), sqlx::query!(
        "UPDATE context_materialization_bindings SET materialized_path = materialized_path WHERE id = $1",
        binding_id,
    ).execute(&mut *heartbeat)).await.expect("heartbeat can lock its binding").unwrap();
    heartbeat.commit().await.unwrap();
    assert!(timeout(Duration::from_secs(5), writer)
        .await
        .unwrap()
        .unwrap()
        .unwrap());
    let retained = read_inspector_catalog(&pool, binding_id, authoring_context_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retained.catalog.sequence, 2);

    let write = |generation, catalog| InspectorProjectionWrite {
        binding_id,
        authoring_context_id,
        workspace_id,
        endpoint_id,
        generation,
        branch_name: "main",
        materialized_path: &binding.materialized_path,
        catalog,
    };
    let old = InspectorCatalog {
        sequence: 1,
        inspectors: vec![],
        error: None,
    };
    assert!(!persist_inspector_catalog(&pool, write(1, &old))
        .await
        .unwrap());
    sqlx::query!(
        "UPDATE compute_endpoints SET connection_generation = 2 WHERE id = $1",
        endpoint_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let newer = InspectorCatalog {
        sequence: 3,
        inspectors: vec![],
        error: None,
    };
    assert!(!persist_inspector_catalog(&pool, write(1, &newer))
        .await
        .unwrap());
    assert!(persist_inspector_catalog(&pool, write(2, &old))
        .await
        .unwrap());
    sqlx::query!("UPDATE authoring_contexts SET retired_at = now(), retirement_operation_id = $2 WHERE id = $1", authoring_context_id, Uuid::new_v4())
        .execute(&pool).await.unwrap();
    assert!(!persist_inspector_catalog(&pool, write(2, &newer))
        .await
        .unwrap());
}

#[tokio::test]
async fn overlapping_catalog_failure_retains_last_successful_bundle() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let binding = sqlx::query!(
        "SELECT compute_endpoint_id, materialized_path FROM context_materialization_bindings WHERE id = $1",
        seed.binding_id,
    ).fetch_one(&pool).await.unwrap();
    let mut success = read_inspector_catalog(&pool, seed.binding_id, seed.authoring_context_id)
        .await
        .unwrap()
        .unwrap()
        .catalog;
    let revision = "c".repeat(64);
    test_support::seed_registered_inspector_bundle(&pool, seed.lab_id, &revision).await;
    success.sequence += 1;
    success.inspectors[0].bundle_revision = Some(revision.clone());
    let failure = InspectorCatalog {
        sequence: success.sequence + 1,
        error: Some("invalid configuration".into()),
        inspectors: vec![],
    };
    let mut hold = pool.begin().await.unwrap();
    sqlx::query!(
        "SELECT revision FROM inspector_bundles WHERE lab_id = $1 AND revision = $2 FOR UPDATE",
        seed.lab_id,
        &revision
    )
    .fetch_one(&mut *hold)
    .await
    .unwrap();

    let publish = |writer_pool: sqlx::PgPool, catalog: InspectorCatalog| {
        let path = binding.materialized_path.clone();
        tokio::spawn(async move {
            persist_inspector_catalog(
                &writer_pool,
                InspectorProjectionWrite {
                    binding_id: seed.binding_id,
                    authoring_context_id: seed.authoring_context_id,
                    workspace_id: seed.workspace_id,
                    endpoint_id: binding.compute_endpoint_id,
                    generation: 1,
                    branch_name: "main",
                    materialized_path: &path,
                    catalog: &catalog,
                },
            )
            .await
            .unwrap()
        })
    };
    let (first, first_pool) = writer_pool().await;
    let publishing_success = publish(first_pool, success);
    wait_for_lock(&pool, &first).await;
    let (second, second_pool) = writer_pool().await;
    let publishing_failure = publish(second_pool, failure.clone());
    wait_for_lock(&pool, &second).await;
    hold.commit().await.unwrap();
    assert!(publishing_success.await.unwrap());
    assert!(publishing_failure.await.unwrap());

    let retained = read_inspector_catalog(&pool, seed.binding_id, seed.authoring_context_id)
        .await
        .unwrap()
        .unwrap()
        .catalog;
    assert_eq!(retained.sequence, failure.sequence);
    assert_eq!(retained.error, failure.error);
    assert_eq!(
        retained.inspectors[0].bundle_revision.as_ref(),
        Some(&revision)
    );
    let current = sqlx::query_scalar!(
        "SELECT revision FROM inspector_bundle_references WHERE binding_id = $1 AND is_current",
        seed.binding_id
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(current, vec![revision]);
}
