use super::*;
use sqlx::postgres::PgPoolOptions;

const ATTEMPT_ID: Uuid = Uuid::from_u128(1);
const ENDPOINT_ID: Uuid = Uuid::from_u128(2);
const BACKEND_ID: Uuid = Uuid::from_u128(3);
const DISPATCH_ID: &str = "00000000-0000-0000-0000-000000000004";

fn claims(dispatch_id: &str) -> RecoveryCapabilityClaims<'_> {
    RecoveryCapabilityClaims {
        execution_attempt_id: ATTEMPT_ID,
        dispatch_id,
        compute_endpoint_id: ENDPOINT_ID,
        compute_endpoint_backend_id: BACKEND_ID,
        connection_generation: 7,
    }
}

#[test]
fn recovery_capability_is_opaque_fresh_and_exactly_fenced() {
    let durable = ActionAttemptCapability::new("durable-dispatch-secret").expect("capability");
    let token = mint_recovery_capability(&durable, claims(DISPATCH_ID));
    let second = mint_recovery_capability(&durable, claims(DISPATCH_ID));

    assert!(is_recovery_capability(&token));
    assert_ne!(token, second);
    assert!(!token.contains(durable.expose()));
    assert!(verify_recovery_capability(
        &token,
        &durable,
        claims(DISPATCH_ID)
    ));

    let wrong_attempt = RecoveryCapabilityClaims {
        execution_attempt_id: Uuid::from_u128(10),
        ..claims(DISPATCH_ID)
    };
    assert!(!verify_recovery_capability(&token, &durable, wrong_attempt));
    let wrong_endpoint = RecoveryCapabilityClaims {
        compute_endpoint_id: Uuid::from_u128(11),
        ..claims(DISPATCH_ID)
    };
    assert!(!verify_recovery_capability(
        &token,
        &durable,
        wrong_endpoint
    ));
    let wrong_backend = RecoveryCapabilityClaims {
        compute_endpoint_backend_id: Uuid::from_u128(12),
        ..claims(DISPATCH_ID)
    };
    assert!(!verify_recovery_capability(&token, &durable, wrong_backend));
    let wrong_generation = RecoveryCapabilityClaims {
        connection_generation: 8,
        ..claims(DISPATCH_ID)
    };
    assert!(!verify_recovery_capability(
        &token,
        &durable,
        wrong_generation
    ));
    assert!(!verify_recovery_capability(
        &token,
        &durable,
        claims("00000000-0000-0000-0000-000000000005")
    ));

    let signature = token.rsplit_once('.').expect("signature").1;
    let changed_nonce = format!(
        "{RECOVERY_CAPABILITY_PREFIX}.{}.{}",
        Uuid::from_u128(99).simple(),
        signature
    );
    assert!(!verify_recovery_capability(
        &changed_nonce,
        &durable,
        claims(DISPATCH_ID)
    ));
}

#[test]
fn malformed_recovery_capability_is_never_accepted() {
    let durable = ActionAttemptCapability::new("durable-dispatch-secret").expect("capability");
    for token in [
        RECOVERY_CAPABILITY_PREFIX,
        "athena-recovery-v1.",
        "athena-recovery-v1.not-a-uuid.00",
        "athena-recovery-v1.00000000000000000000000000000001.not-hex",
        "athena-recovery-v1.00000000000000000000000000000001.00.extra",
    ] {
        assert!(!verify_recovery_capability(
            token,
            &durable,
            claims(DISPATCH_ID)
        ));
    }
}

#[tokio::test]
async fn command_recovery_adopts_replacement_and_current_generation_late_acceptance() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("test database");
    let user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let compute_pool_id = Uuid::new_v4();
    let endpoint_id = Uuid::new_v4();
    let runtime = RuntimePlaneState::default();
    crate::test_support::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("endpoint-command-restart-{user_id}@test.local"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
             VALUES ($1, 'endpoint restart', $2, now())",
        team_id,
        format!("endpoint-restart-{team_id}")
    )
    .execute(&pool)
    .await
    .expect("team");
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) \
             VALUES ($1, $2, $3, 'endpoint restart', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("endpoint-restart-{lab_id}")
    )
    .execute(&pool)
    .await
    .expect("lab");
    sqlx::query!(
        "INSERT INTO compute_pools \
                 (id, lab_id, scope, owner_user_id, name, metadata, created_at) \
             VALUES ($1, $2, 'personal', $3, 'restart', '{}'::jsonb, now())",
        compute_pool_id,
        lab_id,
        user_id
    )
    .execute(&pool)
    .await
    .expect("pool");
    sqlx::query!(
        "INSERT INTO compute_endpoints \
                 (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, \
                  machine_id, launch_id, name, status, worker_limit, telemetry_json, \
                  connection_owner_id, connection_generation, connection_lease_expires_at, \
                  created_at) \
             VALUES ($1, $2, $3, $4, 'runner', $5, $6, 'restart runner', \
                     'connected', 1, '{}'::jsonb, $7, 2, now() + interval '5 minutes', now())",
        endpoint_id,
        Uuid::new_v4(),
        compute_pool_id,
        user_id,
        format!("machine-{endpoint_id}"),
        Uuid::new_v4(),
        runtime.process_id,
    )
    .execute(&pool)
    .await
    .expect("endpoint");

    let command_id = Uuid::new_v4();
    let mut command = EndpointCommand {
        command_id: command_id.to_string(),
        target_connection_generation: 1,
        payload: Some(endpoint_command::Payload::Drain(
            athena_proto::runtime::endpoint::v1::DrainEndpointCommand { grace_seconds: 5 },
        )),
        ..EndpointCommand::default()
    };
    command.payload_digest = endpoint_command_payload_digest(&command).to_vec();
    sqlx::query!(
        "INSERT INTO compute_endpoint_outbound_commands \
                 (id, compute_endpoint_id, expires_at, target_connection_generation, \
                  payload_proto, payload_digest, accepted_at) \
             VALUES ($1, $2, now() + interval '5 minutes', 1, $3, $4, now())",
        command_id,
        endpoint_id,
        command.encode_to_vec(),
        &command.payload_digest,
    )
    .execute(&pool)
    .await
    .expect("command");

    let result_id = Uuid::new_v4();
    let sink = PgEndpointDurableSink::new(
        PgCoreControlStore::new(pool.clone()),
        runtime,
        crate::data_plane::DataPlaneState::default(),
        crate::config::PlatformExecutionImages::default(),
        60,
        crate::edition::core_edition().limits,
    );
    let identity = EndpointSessionIdentity {
        compute_endpoint_id: endpoint_id,
        compute_pool_id,
        connection_generation: 2,
        transport_session_id: Uuid::new_v4(),
        role: athena_proto::runtime::endpoint::v1::EndpointRole::Runner,
        cancellation: tokio_util::sync::CancellationToken::new(),
        credential_expires_unix_ms: u64::MAX,
        capabilities: Vec::new(),
        worker_limit: Some(1),
        backends: Vec::new(),
        telemetry: json!({}),
    };
    let replay = sink
        .reconcile(
            &identity,
            ReconcileSnapshot {
                snapshot_id: Uuid::new_v4().to_string(),
                commands: vec![athena_proto::runtime::endpoint::v1::LocalCommandState {
                    command_id: command_id.to_string(),
                    payload_digest: command.payload_digest.clone(),
                    phase: LocalCommandPhase::Accepted.into(),
                    result_id: None,
                }],
                ..ReconcileSnapshot::default()
            },
        )
        .await
        .expect("accepted command recovery");
    assert_eq!(
        CommandReconcileDisposition::try_from(replay.commands[0].disposition),
        Ok(CommandReconcileDisposition::Replay)
    );
    let redelivered = replay.commands[0]
        .command
        .as_ref()
        .expect("Replay carries the server-owned command body");
    assert_eq!(redelivered.command_id, command.command_id);
    assert_eq!(redelivered.target_connection_generation, 2);
    assert_eq!(redelivered.payload_digest, command.payload_digest);
    assert_eq!(redelivered.payload, command.payload);

    let plan = sink
        .reconcile(
            &identity,
            ReconcileSnapshot {
                snapshot_id: Uuid::new_v4().to_string(),
                commands: vec![athena_proto::runtime::endpoint::v1::LocalCommandState {
                    command_id: command_id.to_string(),
                    payload_digest: command.payload_digest.clone(),
                    phase: LocalCommandPhase::Completed.into(),
                    result_id: Some(result_id.to_string()),
                }],
                ..ReconcileSnapshot::default()
            },
        )
        .await
        .expect("replacement reconciliation");
    assert_eq!(
        CommandReconcileDisposition::try_from(plan.commands[0].disposition),
        Ok(CommandReconcileDisposition::WaitForResult)
    );
    assert!(
        plan.commands[0].command.is_none(),
        "only Replay may carry a command body"
    );
    let row = sqlx::query!(
        "SELECT target_connection_generation, payload_proto \
             FROM compute_endpoint_outbound_commands WHERE id = $1",
        command_id
    )
    .fetch_one(&pool)
    .await
    .expect("adopted command");
    assert_eq!(row.target_connection_generation, 2);
    assert_eq!(
        EndpointCommand::decode(row.payload_proto.as_slice())
            .expect("adopted payload")
            .target_connection_generation,
        2
    );

    let acknowledged_id = Uuid::new_v4();
    let mut acknowledged_command = EndpointCommand {
        command_id: acknowledged_id.to_string(),
        target_connection_generation: 1,
        payload: Some(endpoint_command::Payload::Drain(
            athena_proto::runtime::endpoint::v1::DrainEndpointCommand { grace_seconds: 7 },
        )),
        ..EndpointCommand::default()
    };
    acknowledged_command.payload_digest =
        endpoint_command_payload_digest(&acknowledged_command).to_vec();
    let acknowledged_result_id = Uuid::new_v4();
    let acknowledged_result = CommandResult {
        fence: None,
        command_id: acknowledged_id.to_string(),
        result_id: acknowledged_result_id.to_string(),
        outcome: Some(command_result::Outcome::Completed(
            athena_proto::runtime::endpoint::v1::EmptyCommandResult {},
        )),
    };
    sqlx::query!(
        "INSERT INTO compute_endpoint_outbound_commands \
                 (id, compute_endpoint_id, expires_at, target_connection_generation, \
                  payload_proto, payload_digest, accepted_at, result_id, result_proto, \
                  completed_at) \
             VALUES ($1, $2, now() + interval '5 minutes', 1, $3, $4, now(), $5, $6, now())",
        acknowledged_id,
        endpoint_id,
        acknowledged_command.encode_to_vec(),
        &acknowledged_command.payload_digest,
        acknowledged_result_id,
        acknowledged_result.encode_to_vec(),
    )
    .execute(&pool)
    .await
    .expect("server-completed command");
    let acknowledged = sink
        .reconcile(
            &identity,
            ReconcileSnapshot {
                snapshot_id: Uuid::new_v4().to_string(),
                commands: vec![athena_proto::runtime::endpoint::v1::LocalCommandState {
                    command_id: acknowledged_id.to_string(),
                    payload_digest: acknowledged_command.payload_digest.clone(),
                    phase: LocalCommandPhase::Completed.into(),
                    result_id: Some(acknowledged_result_id.to_string()),
                }],
                ..ReconcileSnapshot::default()
            },
        )
        .await
        .expect("completed result acknowledgement recovery");
    assert_eq!(
        CommandReconcileDisposition::try_from(acknowledged.commands[0].disposition),
        Ok(CommandReconcileDisposition::ResultAcknowledged)
    );
    assert!(
        acknowledged.commands[0].command.is_none(),
        "acknowledged commands must not be redelivered"
    );
    let preserved = sqlx::query!(
        "SELECT target_connection_generation, payload_proto, result_id \
             FROM compute_endpoint_outbound_commands WHERE id = $1",
        acknowledged_id,
    )
    .fetch_one(&pool)
    .await
    .expect("preserved server result");
    assert_eq!(preserved.target_connection_generation, 1);
    assert_eq!(preserved.result_id, Some(acknowledged_result_id));
    assert_eq!(
        EndpointCommand::decode(preserved.payload_proto.as_slice())
            .expect("preserved command")
            .target_connection_generation,
        1
    );

    let late_id = Uuid::new_v4();
    let mut late_command = EndpointCommand {
        command_id: late_id.to_string(),
        target_connection_generation: 2,
        payload: Some(endpoint_command::Payload::Drain(
            athena_proto::runtime::endpoint::v1::DrainEndpointCommand { grace_seconds: 9 },
        )),
        ..EndpointCommand::default()
    };
    late_command.payload_digest = endpoint_command_payload_digest(&late_command).to_vec();
    sqlx::query!(
        "INSERT INTO compute_endpoint_outbound_commands \
                 (id, compute_endpoint_id, expires_at, target_connection_generation, \
                  payload_proto, payload_digest) \
             VALUES ($1, $2, now() - interval '5 minutes', 2, $3, $4)",
        late_id,
        endpoint_id,
        late_command.encode_to_vec(),
        &late_command.payload_digest,
    )
    .execute(&pool)
    .await
    .expect("late current-generation command");

    sink.persist_command_accepted(
        &identity,
        CommandAccepted {
            fence: None,
            command_id: late_id.to_string(),
            payload_digest: late_command.payload_digest,
        },
    )
    .await
    .expect("late acceptance stays command-scoped");
    let late_accepted = sqlx::query!(
        "SELECT accepted_at IS NOT NULL AS \"accepted!: bool\" \
             FROM compute_endpoint_outbound_commands WHERE id = $1",
        late_id,
    )
    .fetch_one(&pool)
    .await
    .expect("late acceptance");
    assert!(late_accepted.accepted);
}
