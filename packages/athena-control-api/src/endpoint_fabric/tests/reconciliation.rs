use super::*;
use crate::{
    endpoint_transport::take_local_response_waiter,
    run_api::RunCaller,
    runtime::RuntimeWorkerGateway,
    session_api::{ReconcileSessionRepoCommand, SessionApplication, SessionRepoReconcileMode},
};
use athena_proto::runtime::endpoint::v1::MaterializationReconciledResult;

#[tokio::test]
async fn lazy_reconciliation_waits_for_placement_and_uses_the_advanced_selection() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let runtime = RuntimePlaneState::default();
    let waiters = new_response_waiters();
    let (sender, mut ingress) = tokio::sync::mpsc::channel(4);
    *runtime.endpoint_command_ingress.lock().unwrap() = Some(sender);
    let app = SessionApplication::new(
        PgCoreControlStore::new(pool.clone()),
        runtime.clone(),
        RuntimeWorkerGateway::new(None, Duration::from_secs(5)),
        None,
        Default::default(),
        waiters.clone(),
        "lazy-reconciliation".into(),
        8,
    );
    let caller = RunCaller::Human {
        user_id: surface.user_id,
    };
    let request = ReconcileSessionRepoCommand {
        session_id: surface.session_id,
        attachment_id: surface.attachment_id,
        expected_selection_version: 1,
        mode: SessionRepoReconcileMode::FfOnly,
        expected_remote_head_sha: None,
    };
    let head = "c".repeat(40);
    let endpoint = async {
        loop {
            let waiting = sqlx::query_scalar!(
                "SELECT EXISTS(SELECT 1 FROM interactive_connection_leases WHERE user_id = $1 AND surface = 'session_prepare') AS \"waiting!\"",
                surface.user_id,
            ).fetch_one(&pool).await.unwrap();
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        seed_discovery_binding(
            &pool,
            &surface,
            surface.compute_endpoint_id,
            surface.generation,
            "reconcile",
            "ready",
        )
        .await;
        let mut tx = pool.begin().await.unwrap();
        athena_core_control_service::store::session_attachments::set_attachment_preferred_compute_endpoint_tx(
            &mut tx, surface.attachment_id, surface.user_id, surface.authoring_context_id, 1,
            surface.compute_endpoint_id,
        ).await.unwrap();
        tx.commit().await.unwrap();
        let generation = athena_runtime_plane::ComputeEndpointConnectionGeneration::new(
            surface.generation as u64,
        )
        .unwrap();
        runtime
            .endpoints
            .register(
                athena_runtime_plane::EndpointRegistration {
                    compute_endpoint_id: surface.compute_endpoint_id,
                    lab_id: surface.lab_id,
                    connection_generation: generation,
                    workspace_ids: [surface.workspace_id].into_iter().collect(),
                },
                Utc::now(),
            )
            .unwrap();
        for _ in 0..2 {
            let message = ingress.recv().await.unwrap();
            let command = EndpointCommand::decode(message.command_proto.as_slice()).unwrap();
            let reply = match command.payload.unwrap() {
                endpoint_command::Payload::GetMaterializationStatus(status) => {
                    materialization_result(
                        message.command_id,
                        Uuid::new_v4(),
                        status.materialization.unwrap(),
                        &surface.head_sha,
                        "/worktrees/discovery-reconcile",
                    )
                }
                endpoint_command::Payload::ReconcileMaterialization(reconcile) => CommandResult {
                    command_id: command.command_id,
                    result_id: Uuid::new_v4().to_string(),
                    fence: None,
                    outcome: Some(command_result::Outcome::MaterializationReconciled(
                        MaterializationReconciledResult {
                            materialization: reconcile.materialization,
                            mode: reconcile.mode,
                            remote_name: reconcile.remote_name,
                            branch_name: reconcile.branch_name,
                            head_sha: head.clone(),
                        },
                    )),
                },
                unexpected => panic!("unexpected reconciliation command: {unexpected:?}"),
            };
            let ack = persist_one_command(&pool, &message).await;
            message.persisted.unwrap().send(ack).unwrap();
            take_local_response_waiter(
                &runtime,
                &waiters,
                surface.compute_endpoint_id,
                &generation,
                message.command_id,
            )
            .unwrap()
            .send(reply)
            .unwrap();
        }
    };
    let (repo, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(app.reconcile_session_repo(&caller, request), endpoint)
    })
    .await
    .expect("reconciliation and endpoint responses complete");
    let (repo, _) = repo.unwrap();
    assert_eq!(repo.id, surface.attachment_id);
    assert_eq!(repo.selection_version, 2);
    assert_eq!(repo.authoring.head_sha.as_deref(), Some(head.as_str()));
}
