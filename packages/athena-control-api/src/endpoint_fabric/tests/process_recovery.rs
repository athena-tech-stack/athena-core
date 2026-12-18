//! Recover direct process handles through the public tool application after response loss.

use super::*;
use athena_proto::runtime::endpoint::v1::{ProcessSessionPhase, ProcessSessionResult};
use athena_runtime_plane::{ComputeEndpointConnectionGeneration, EndpointRegistration};
use athena_runtime_plane_service::state::EndpointCommandIngress;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use crate::tool_application::ToolApplication;

async fn process_application(pool: &PgPool, surface: &Surface) -> ToolApplication {
    seed_discovery_binding(
        pool,
        surface,
        surface.compute_endpoint_id,
        surface.generation,
        "process-recovery",
        "process-recovery",
    )
    .await;
    let app = crate::tool_application::execution::test_application(pool.clone(), 1).unwrap();
    app.runtime
        .endpoints
        .register(
            EndpointRegistration {
                compute_endpoint_id: surface.compute_endpoint_id,
                lab_id: surface.lab_id,
                connection_generation: ComputeEndpointConnectionGeneration::new(
                    surface.generation as u64,
                )
                .unwrap(),
                workspace_ids: [surface.workspace_id].into_iter().collect(),
            },
            Utc::now(),
        )
        .unwrap();
    app
}

async fn answer(
    app: &ToolApplication,
    mut ingress: EndpointCommandIngress,
    outcome: command_result::Outcome,
) {
    let ack = persist_one_command(app.store.pool(), &ingress).await;
    assert_eq!(ack, EndpointCommandPersistenceAck::Persisted);
    ingress.persisted.take().unwrap().send(ack).unwrap();
    crate::endpoint_transport::take_local_response_waiter(
        &app.runtime,
        &app.waiters,
        ingress.compute_endpoint_id,
        &ingress.target_connection_generation,
        ingress.command_id,
    )
    .unwrap()
    .send(CommandResult {
        command_id: ingress.command_id.to_string(),
        result_id: Uuid::new_v4().to_string(),
        outcome: Some(outcome),
        ..Default::default()
    })
    .unwrap();
}

fn observed(id: &str, phase: ProcessSessionPhase) -> command_result::Outcome {
    command_result::Outcome::ProcessSession(ProcessSessionResult {
        process_session_id: id.into(),
        phase: phase as i32,
        exit_code: (phase == ProcessSessionPhase::Terminated).then_some(143),
        ..Default::default()
    })
}

async fn processes(app: &ToolApplication, user_id: Uuid, session_id: Uuid) -> Value {
    app.execute_external(
        user_id,
        "athena_session".into(),
        json!({"action":"processes","session_id":session_id}),
        CancellationToken::new(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn ambiguous_start_recovers_the_same_handle_for_poll_and_termination() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let app = process_application(&pool, &surface).await;
    let (sender, mut commands) = tokio::sync::mpsc::channel::<EndpointCommandIngress>(1);
    *app.runtime.endpoint_command_ingress.lock().unwrap() = Some(sender);
    let responder = app.clone();
    let endpoint_id = surface.compute_endpoint_id;
    let generation = surface.generation;
    let endpoint = tokio::spawn(async move {
        let mut process_id = String::new();
        for expected in ["start", "poll", "terminate"] {
            let ingress = commands.recv().await.unwrap();
            assert_eq!(ingress.compute_endpoint_id, endpoint_id);
            assert_eq!(
                ingress.target_connection_generation,
                ComputeEndpointConnectionGeneration::new(generation as u64).unwrap()
            );
            let command = EndpointCommand::decode(ingress.command_proto.as_slice()).unwrap();
            let outcome = match (expected, command.payload.unwrap()) {
                ("start", endpoint_command::Payload::StartProcessSession(start)) => {
                    process_id = start.process_session_id;
                    command_result::Outcome::Failure(Failure {
                        code: "process_session_io_failed".into(),
                        message: "The process may have started; its response was lost".into(),
                        retryable: false,
                        kind: FailureKind::Unavailable as i32,
                        certainty: FailureCertainty::Unknown as i32,
                    })
                }
                ("poll", endpoint_command::Payload::InteractProcessSession(poll)) => {
                    assert_eq!(poll.process_session_id, process_id);
                    assert!(poll.chars.is_none());
                    observed(&process_id, ProcessSessionPhase::Running)
                }
                ("terminate", endpoint_command::Payload::TerminateProcessSession(terminate)) => {
                    assert_eq!(terminate.process_session_id, process_id);
                    observed(&process_id, ProcessSessionPhase::Terminated)
                }
                other => panic!("unexpected recovery command: {other:?}"),
            };
            answer(&responder, ingress, outcome).await;
        }
    });
    let error = app
        .execute_external(
            surface.user_id,
            "exec_command".into(),
            json!({"session_id":surface.session_id,"cmd":"sleep 60","yield_time_ms":250}),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        error.failure.certainty,
        athena_core_control::FailureCertainty::Unknown
    );
    assert_eq!(error.failure.code, "process_session_io_failed");
    let saved_id = error
        .process_session_id
        .expect("saved handle in ambiguous error");

    // A fresh application has no MCP-connection-owned process state.
    let replica = crate::tool_application::execution::test_application(pool.clone(), 1).unwrap();
    let listed = processes(&replica, surface.user_id, surface.session_id).await;
    assert_eq!(listed["processes"].as_array().unwrap().len(), 1);
    assert_eq!(
        listed["processes"][0]["process_session_id"],
        saved_id.to_string()
    );
    assert_eq!(
        listed["processes"][0]["attachment_id"],
        surface.attachment_id.to_string()
    );
    assert_eq!(listed["processes"][0]["state"], "outcome_unknown");
    assert!(listed["processes"][0]["created_at"].as_str().is_some());
    assert_eq!(listed["next_offset"], Value::Null);
    let denied = replica
        .execute_external(
            Uuid::new_v4(),
            "athena_session".into(),
            json!({"action":"processes","session_id":surface.session_id}),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        denied.failure.certainty,
        athena_core_control::FailureCertainty::Known
    );

    for (action, phase) in [("poll", "running"), ("terminate", "terminated")] {
        let result = app.execute_external(surface.user_id, "write_stdin".into(),
            json!({"session_id":surface.session_id,"action":action,"process_session_id":saved_id}),
            CancellationToken::new()).await.unwrap();
        assert_eq!(result["process_session_id"], saved_id.to_string());
        assert_eq!(result["phase"], phase);
    }
    endpoint.await.unwrap();
    assert_eq!(
        processes(&replica, surface.user_id, surface.session_id).await["processes"][0]["state"],
        "terminated"
    );
}

#[tokio::test]
async fn dropped_start_response_leaves_a_recoverable_direct_process_without_restarting() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let app = process_application(&pool, &surface).await;
    let (sender, mut commands) = tokio::sync::mpsc::channel::<EndpointCommandIngress>(1);
    *app.runtime.endpoint_command_ingress.lock().unwrap() = Some(sender);
    let mut start = Box::pin(app.execute_external(
        surface.user_id,
        "exec_command".into(),
        json!({"session_id":surface.session_id,"cmd":"sleep 60","yield_time_ms":250}),
        CancellationToken::new(),
    ));
    assert!(futures_util::poll!(&mut start).is_pending());
    let ingress = tokio::time::timeout(Duration::from_secs(10), commands.recv())
        .await
        .unwrap()
        .unwrap();
    let command = EndpointCommand::decode(ingress.command_proto.as_slice()).unwrap();
    let Some(endpoint_command::Payload::StartProcessSession(command)) = command.payload else {
        panic!("expected a single start");
    };
    drop(start); // The caller never receives the successful response below.
    answer(
        &app,
        ingress,
        observed(&command.process_session_id, ProcessSessionPhase::Running),
    )
    .await;
    drop(
        tokio::time::timeout(Duration::from_secs(10), app.acquire())
            .await
            .unwrap()
            .unwrap(),
    );
    let replica = crate::tool_application::execution::test_application(pool.clone(), 1).unwrap();
    let listed = processes(&replica, surface.user_id, surface.session_id).await;
    assert_eq!(listed["processes"].as_array().unwrap().len(), 1);
    assert_eq!(
        listed["processes"][0]["process_session_id"],
        command.process_session_id
    );
    assert_eq!(listed["processes"][0]["state"], "running");
    assert!(
        commands.try_recv().is_err(),
        "recovery performs no start, poll or termination"
    );
}
