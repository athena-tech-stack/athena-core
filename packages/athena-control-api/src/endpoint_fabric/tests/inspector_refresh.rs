use super::*;
use athena_proto::{
    discovery::v1::{InspectorBuildStatus, InspectorCatalogObservation, InspectorDescriptor},
    runtime::endpoint::v1::{EndpointCommand, InspectorCatalogResult},
};
use athena_runtime_plane_service::state::EndpointCommandPersistenceAck;
use prost::Message;

#[tokio::test]
async fn inspector_view_refreshes_only_the_pinned_inspector_catalog() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    crate::test_support::seed_registered_inspector_bundle(&pool, surface.lab_id, &"c".repeat(64))
        .await;
    let binding = seed_discovery_binding(
        &pool,
        &surface,
        surface.compute_endpoint_id,
        surface.generation,
        "inspectors",
        "python-unchanged",
    )
    .await;
    let selection = resolve_attachment_selection(
        &pool,
        surface.lab_id,
        surface.session_id,
        surface.user_id,
        surface.attachment_id,
    )
    .await
    .unwrap()
    .unwrap();
    let route = route_from_selection(&surface, &selection);
    let store = PgCoreControlStore::new(pool.clone());
    let runtime = RuntimePlaneState::default();
    runtime
        .endpoints
        .register(
            athena_runtime_plane::EndpointRegistration {
                compute_endpoint_id: surface.compute_endpoint_id,
                lab_id: surface.lab_id,
                connection_generation:
                    athena_runtime_plane::ComputeEndpointConnectionGeneration::new(
                        surface.generation as u64,
                    )
                    .unwrap(),
                workspace_ids: [surface.workspace_id].into_iter().collect(),
            },
            Utc::now(),
        )
        .unwrap();
    let waiters = new_response_waiters();
    let responders = waiters.clone();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(8);
    *runtime.endpoint_command_ingress.lock().unwrap() = Some(sender);
    let task = tokio::spawn(async move {
        let ingress = tokio::time::timeout(std::time::Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        let command = EndpointCommand::decode(ingress.command_proto.as_slice()).unwrap();
        let Some(endpoint_command::Payload::RefreshInspectors(refresh)) = command.payload else {
            panic!("inspector view must not invoke Python discovery");
        };
        ingress
            .persisted
            .unwrap()
            .send(EndpointCommandPersistenceAck::Persisted)
            .unwrap();
        responders
            .lock()
            .unwrap()
            .remove(&ingress.command_id)
            .unwrap()
            .send(CommandResult {
                command_id: ingress.command_id.to_string(),
                result_id: Uuid::new_v4().to_string(),
                fence: None,
                outcome: Some(command_result::Outcome::InspectorCatalog(
                    InspectorCatalogResult {
                        materialization: refresh.materialization,
                        materialized_path: "/worktrees/discovery-inspectors".into(),
                        catalog: Some(InspectorCatalogObservation {
                            sequence: 1,
                            error: None,
                            inspectors: vec![InspectorDescriptor {
                                name: "chart".into(),
                                entry: Some("dist/index.html".into()),
                                build_status: InspectorBuildStatus::Succeeded as i32,
                                bundle_revision: Some("c".repeat(64)),
                                ..Default::default()
                            }],
                        }),
                    },
                )),
            })
            .unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(200), receiver.recv())
                .await
                .is_err()
        );
    });
    let result = crate::discovery::session_discovery_for_user(&store, &runtime, &waiters, 60,
        surface.lab_id, Some(surface.session_id), surface.user_id, Some(&route),
        &serde_json::json!({"source_id": format!("attachment:{}", surface.attachment_id), "view": "inspectors"}),
        &tokio_util::sync::CancellationToken::new(),
    ).await.unwrap();
    assert_eq!(result["data"][0]["bundle_revision"], "c".repeat(64));
    let retained =
        athena_core_control_service::store::inspector_projection::read_inspector_catalog(
            &pool,
            binding,
            surface.authoring_context_id,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retained.catalog.inspectors[0].name, "chart");
    let blocks =
        athena_core_control_service::store::discovery_projection::load_live_discovery_projection(
            &pool, binding,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(discovery_marker(&blocks.snapshot), Some("python-unchanged"));
    let composed = crate::discovery::resolve_attachment_discovery_for_route_over(
        &store,
        &runtime,
        None,
        60,
        surface.lab_id,
        surface.session_id,
        surface.user_id,
        &route,
        crate::discovery::AttachmentDiscoveryReadPolicy::Projected,
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        discovery_marker(&composed.snapshot),
        Some("python-unchanged")
    );
    assert_eq!(composed.snapshot.inspectors, retained.catalog.inspectors);
    assert_eq!(composed.source["inspector_availability"], "ready");
    task.await.unwrap();
}

#[tokio::test]
async fn inspector_view_uses_published_snapshot_with_an_offline_pinned_endpoint() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    seed_discovery_binding(
        &pool,
        &surface,
        surface.compute_endpoint_id,
        surface.generation,
        "offline-inspectors",
        "live",
    )
    .await;
    let selection = resolve_attachment_selection(
        &pool,
        surface.lab_id,
        surface.session_id,
        surface.user_id,
        surface.attachment_id,
    )
    .await
    .unwrap()
    .unwrap();
    let mut route = route_from_selection(&surface, &selection);
    assert_eq!(route.compute_endpoint_id, Some(surface.compute_endpoint_id));
    let mut published = marked_discovery_snapshot("published");
    published
        .inspectors
        .push(athena_core_control::discovery_model::InspectorDescriptor {
            name: "published-chart".into(),
            display_name: None,
            description: None,
            path: None,
            entry: Some("dist/index.html".into()),
            multi_run: None,
            build_status: None,
            build_error: None,
            build_log: None,
            bundle_revision: None,
        });
    let published_payload = published.to_storage_json().unwrap();
    sqlx::query!(
        "INSERT INTO published_snapshots \
             (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, \
              sdk_versions, scan_errors, created_at) \
         VALUES ($1, $2, $3, $4, '{}'::jsonb, $5, '{}'::jsonb, '[]'::jsonb, now())",
        Uuid::new_v4(),
        surface.lab_id,
        surface.repo_id,
        surface.head_sha,
        published_payload,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "UPDATE compute_endpoints SET status = 'disconnected', connection_owner_id = NULL, connection_lease_expires_at = NULL WHERE id = $1",
        surface.compute_endpoint_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    // An offline durable pin retains its binding and endpoint, but has no live generation.
    route.connection_generation = None;
    let runtime = RuntimePlaneState::default();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(8);
    *runtime.endpoint_command_ingress.lock().unwrap() = Some(sender);
    let result = crate::discovery::session_discovery_for_user(
        &PgCoreControlStore::new(pool.clone()), &runtime, &new_response_waiters(), 60,
        surface.lab_id, Some(surface.session_id), surface.user_id, Some(&route),
        &serde_json::json!({"source_id": format!("attachment:{}", surface.attachment_id), "view": "inspectors"}),
        &tokio_util::sync::CancellationToken::new(),
    ).await.unwrap();
    assert_eq!(result["data"][0]["name"], "published-chart");
    assert!(
        receiver.try_recv().is_err(),
        "offline discovery must not dispatch a refresh"
    );
}
