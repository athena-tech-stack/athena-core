use super::*;
use athena_proto::runtime::endpoint::v1::CommandResult;
use prost::Message;

#[test]
fn relative_journal_directory_resolves_execution_paths_absolutely() {
    let directory = tempfile::tempdir_in(".").unwrap();
    let relative = directory
        .path()
        .strip_prefix(std::env::current_dir().unwrap())
        .unwrap_or(directory.path())
        .join("state");
    assert!(relative.is_relative());
    let journal = EndpointJournal::open(&relative).unwrap();
    assert_eq!(journal.state_dir(), relative.canonicalize().unwrap());
    assert!(journal
        .state_dir()
        .join("execution/worktrees")
        .is_absolute());
}

#[test]
fn journal_rejects_unsupported_versions_without_initializing_them() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join(DATABASE_FILE);
    let connection = Connection::open(&path).expect("journal");
    connection
        .pragma_update(None, "user_version", 4)
        .expect("newer journal version");
    drop(connection);

    assert!(matches!(
        maintenance::open_connection(&path),
        Err(JournalError::Upgrade(_))
    ));
    let connection = Connection::open(&path).expect("unchanged journal");
    let version: i32 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .expect("journal version");
    assert_eq!(version, 4);
    let table_count: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'",
            [],
            |row| row.get(0),
        )
        .expect("schema unchanged");
    assert_eq!(table_count, 0);
}

#[test]
fn pre_v25_journals_are_rejected_with_clear_upgrade_error() {
    for legacy_version in [0_i32, 1_i32] {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join(DATABASE_FILE);
        let connection = maintenance::open_connection(&path).expect("initialize journal");
        connection
            .pragma_update(None, "user_version", legacy_version)
            .expect("set legacy version");
        drop(connection);

        let error =
            maintenance::open_connection(&path).expect_err("pre-v25 journal must be rejected");
        assert!(matches!(error, JournalError::Upgrade(_)), "{error:?}");
        assert!(error.to_string().contains("pre-V25"), "{error}");
    }
}

#[test]
fn drained_v2_journal_auto_upgrades_to_v3_while_undrained_v2_fails_closed() {
    // Drained v2 journal upgrades seamlessly to v3.
    let drained_dir = tempfile::tempdir().expect("drained dir");
    let drained_path = drained_dir.path().join(DATABASE_FILE);
    let conn = maintenance::open_connection(&drained_path).expect("init");
    conn.pragma_update(None, "user_version", 2).expect("set v2");
    drop(conn);
    let upgraded = maintenance::open_connection(&drained_path).expect("drained v2 upgrades");
    let version: i32 = upgraded
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .expect("version");
    assert_eq!(version, 3);
    drop(upgraded);

    // Undrained v2 journal fails closed without mutating version.
    let undrained_dir = tempfile::tempdir().expect("undrained dir");
    let undrained_path = undrained_dir.path().join(DATABASE_FILE);
    let conn = maintenance::open_connection(&undrained_path).expect("init");
    conn.execute(
        "INSERT INTO delivery_outbox (event_id, digest, event_kind, attempt_id, event_bytes, status, persisted_at)
         VALUES ('ev-1', 'dg', 'attempt_failed', 'att-1', X'01', 'pending', 1)",
        [],
    )
    .expect("insert pending event");
    conn.pragma_update(None, "user_version", 2).expect("set v2");
    drop(conn);
    let error =
        maintenance::open_connection(&undrained_path).expect_err("undrained v2 must fail closed");
    assert!(matches!(error, JournalError::Upgrade(_)), "{error:?}");
    assert!(error.to_string().contains("undrained"), "{error}");
}

#[tokio::test]
async fn local_journal_rejects_kubernetes_launch_and_resource_records() {
    let directory = tempfile::tempdir().unwrap();
    let journal = EndpointJournal::open(directory.path()).unwrap();
    let owner = ResourceOwner::Attempt {
        attempt: AttemptResourceOwner {
            run_id: "run".into(),
            node_id: "node".into(),
            attempt_id: "att".into(),
            dispatch_id: "disp".into(),
            compute_endpoint_backend_id: "backend".into(),
        },
    };
    let intent = LaunchIntent {
        resource_id: "disp".into(),
        owner: owner.clone(),
        execution_generation: 1,
        resource_kind: ManagedResourceKind::Kubernetes,
        resource_name: Some("compute/disp".into()),
        docker_host: None,
    };
    assert!(matches!(
        journal.begin_launch(intent).await,
        Err(JournalError::IdentityConflict(_))
    ));
    let resource = ManagedResource {
        resource_id: "disp".into(),
        owner,
        execution_generation: 1,
        identity: ManagedResourceIdentity::Kubernetes {
            target: crate::kubernetes::KubernetesTarget {
                server: "https://cluster.example".into(),
                certificate_authority_data: None,
                tls_server_name: None,
                insecure_skip_tls_verify: false,
            },
            namespace: "compute".into(),
            name: "disp".into(),
            uid: "uid".into(),
        },
    };
    assert!(matches!(
        journal.record_resource(resource).await,
        Err(JournalError::IdentityConflict(_))
    ));
}

#[test]
fn docker_resource_identity_requires_docker_host() {
    let missing_host = serde_json::json!({
        "kind": "docker",
        "container_id": "cid-1",
        "ownership_label": "lbl-1"
    });
    assert!(serde_json::from_value::<ManagedResourceIdentity>(missing_host).is_err());
}

#[tokio::test]
async fn replays_only_unacknowledged_effects_and_cleanup_obligations() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    journal
        .record_connection(ConnectionFact {
            endpoint_id: "endpoint-1".to_owned(),
            boot_id: "boot-1".to_owned(),
            connection_generation: 7,
            transport_session_id: Some("transport-1".to_owned()),
            role: EndpointRole::Sync,
        })
        .await
        .expect("connection");
    journal
        .accept_command("command-1", "digest-1", "endpoint-1", 7)
        .await
        .expect("accept");
    journal
        .mark_command_running("command-1")
        .await
        .expect("running");
    journal
        .complete_command("command-1", "result-1", b"result-payload".to_vec())
        .await
        .expect("complete");
    journal
        .enqueue_event(
            "event-1",
            "digest-2",
            "attempt_completed",
            "attempt-1",
            b"event-payload".to_vec(),
        )
        .await
        .expect("event");
    journal
        .begin_launch(LaunchIntent {
            resource_id: "dispatch-1".to_owned(),
            owner: crate::journal::ResourceOwner::Attempt {
                attempt: crate::journal::AttemptResourceOwner {
                    run_id: "run-1".to_owned(),
                    node_id: "node-1".to_owned(),
                    attempt_id: "attempt-1".to_owned(),
                    dispatch_id: "dispatch-1".to_owned(),
                    compute_endpoint_backend_id: "backend-1".to_owned(),
                },
            },
            execution_generation: 3,
            resource_kind: ManagedResourceKind::Process,
            resource_name: None,
            docker_host: None,
        })
        .await
        .expect("launch intent");
    journal
        .record_resource(ManagedResource {
            resource_id: "dispatch-1".to_owned(),
            owner: crate::journal::ResourceOwner::Attempt {
                attempt: crate::journal::AttemptResourceOwner {
                    run_id: "run-1".to_owned(),
                    node_id: "node-1".to_owned(),
                    attempt_id: "attempt-1".to_owned(),
                    dispatch_id: "dispatch-1".to_owned(),
                    compute_endpoint_backend_id: "backend-1".to_owned(),
                },
            },
            execution_generation: 3,
            identity: ManagedResourceIdentity::Process {
                pid: 123,
                process_start_id: "start-123".to_owned(),
                process_group_id: 123,
            },
        })
        .await
        .expect("resource");
    journal
        .mark_launch_running("dispatch-1")
        .await
        .expect("running");

    let recovery = journal.recover().await.expect("recover");
    assert_eq!(
        recovery
            .connection
            .expect("connection")
            .connection_generation,
        7
    );
    assert_eq!(recovery.commands.len(), 1);
    assert_eq!(recovery.commands[0].status, "completed");
    assert_eq!(
        recovery.commands[0].result_bytes.as_deref(),
        Some(b"result-payload".as_slice())
    );
    assert_eq!(recovery.events.len(), 1);
    assert_eq!(recovery.events[0].event_bytes, b"event-payload");
    assert_eq!(recovery.resources.len(), 1);

    journal
        .acknowledge_command("command-1", "result-1")
        .await
        .expect("ack command");
    journal
        .acknowledge_event("event-1")
        .await
        .expect("ack event");
    journal
        .mark_resource_cleaned("dispatch-1")
        .await
        .expect("clean resource");
    let recovery = journal.recover().await.expect("recover clean");
    assert!(recovery.commands.is_empty());
    assert!(recovery.events.is_empty());
    assert!(recovery.resources.is_empty());
}

#[tokio::test]
async fn launch_intent_is_recovered_until_running_or_cleaned() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let intent = LaunchIntent {
        resource_id: "dispatch-1".to_owned(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: "run-1".to_owned(),
                node_id: "node-1".to_owned(),
                attempt_id: "attempt-1".to_owned(),
                dispatch_id: "dispatch-1".to_owned(),
                compute_endpoint_backend_id: "backend-1".to_owned(),
            },
        },
        execution_generation: 3,
        resource_kind: ManagedResourceKind::Docker,
        resource_name: Some("athena-dispatch1".to_owned()),
        docker_host: Some("unix:///tmp/athena-test-docker.sock".to_owned()),
    };
    journal
        .begin_launch(intent.clone())
        .await
        .expect("launch intent");
    let recovery = journal.recover().await.expect("recover intent");
    assert_eq!(
        recovery.pending_launches,
        vec![PendingLaunch {
            intent: intent.clone(),
            resource: None,
        }]
    );
    assert!(recovery.resources.is_empty());

    let resource = ManagedResource {
        resource_id: intent.resource_id.clone(),
        owner: intent.owner.clone(),
        execution_generation: intent.execution_generation,
        identity: ManagedResourceIdentity::Docker {
            docker_host: "unix:///tmp/athena-test-docker.sock".to_owned(),
            container_id: "container-1".to_owned(),
            ownership_label: "dev.athena/resource-id=dispatch-1".to_owned(),
        },
    };
    let mut wrong_engine = resource.clone();
    if let ManagedResourceIdentity::Docker { docker_host, .. } = &mut wrong_engine.identity {
        *docker_host = "tcp://127.0.0.1:2375".to_owned();
    }
    assert!(matches!(
        journal.record_resource(wrong_engine).await,
        Err(JournalError::IdentityConflict(_))
    ));
    journal
        .record_resource(resource)
        .await
        .expect("created resource");
    let recovery = journal.recover().await.expect("recover created");
    assert_eq!(recovery.pending_launches.len(), 1);
    assert!(recovery.pending_launches[0].resource.is_some());
    assert!(recovery.resources.is_empty());

    journal
        .mark_launch_running(&intent.resource_id)
        .await
        .expect("running");
    let recovery = journal.recover().await.expect("recover running");
    assert!(recovery.pending_launches.is_empty());
    assert_eq!(recovery.resources.len(), 1);
}

#[tokio::test]
async fn crash_restart_adopts_connection_and_resource_generation_atomically() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    journal
        .record_connection(ConnectionFact {
            endpoint_id: "endpoint-1".to_owned(),
            boot_id: "boot-1".to_owned(),
            connection_generation: 3,
            transport_session_id: Some("transport-1".to_owned()),
            role: EndpointRole::Runner,
        })
        .await
        .expect("connection");
    let intent = LaunchIntent {
        resource_id: "dispatch-1".to_owned(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: "run-1".to_owned(),
                node_id: "node-1".to_owned(),
                attempt_id: "attempt-1".to_owned(),
                dispatch_id: "dispatch-1".to_owned(),
                compute_endpoint_backend_id: "backend-1".to_owned(),
            },
        },
        execution_generation: 3,
        resource_kind: ManagedResourceKind::Docker,
        resource_name: Some("athena-dispatch1".to_owned()),
        docker_host: Some("tcp://127.0.0.1:2375".to_owned()),
    };
    journal.begin_launch(intent.clone()).await.expect("launch");
    journal
        .record_resource(ManagedResource {
            resource_id: intent.resource_id.clone(),
            owner: intent.owner.clone(),
            execution_generation: 3,
            identity: ManagedResourceIdentity::Docker {
                docker_host: "tcp://127.0.0.1:2375".to_owned(),
                container_id: "container-1".to_owned(),
                ownership_label: "dev.athena/resource-id=dispatch-1".to_owned(),
            },
        })
        .await
        .expect("resource");
    journal
        .mark_launch_running("dispatch-1")
        .await
        .expect("running");

    journal
        .adopt_process_generation(ConnectionFact {
            endpoint_id: "endpoint-1".to_owned(),
            boot_id: "boot-2".to_owned(),
            connection_generation: 4,
            transport_session_id: None,
            role: EndpointRole::Runner,
        })
        .await
        .expect("adopt restart generation");
    let recovered = journal.recover().await.expect("recover adopted state");
    assert_eq!(
        recovered.connection,
        Some(ConnectionFact {
            endpoint_id: "endpoint-1".to_owned(),
            boot_id: "boot-2".to_owned(),
            connection_generation: 4,
            transport_session_id: None,
            role: EndpointRole::Runner,
        })
    );
    assert_eq!(recovered.resources[0].execution_generation, 4);
}

#[tokio::test]
async fn crash_restart_rebinds_a_completed_command_result_without_losing_it() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    journal
        .record_connection(ConnectionFact {
            endpoint_id: "endpoint-1".to_owned(),
            boot_id: "boot-1".to_owned(),
            connection_generation: 3,
            transport_session_id: Some("transport-1".to_owned()),
            role: EndpointRole::Sync,
        })
        .await
        .expect("connection");
    let command_id = uuid::Uuid::new_v4().to_string();
    journal
        .accept_command(command_id.clone(), "payload-digest", "endpoint-1", 3)
        .await
        .expect("accept");
    journal
        .mark_command_running(command_id.clone())
        .await
        .expect("running");
    let result = athena_proto::runtime::endpoint::v1::CommandResult {
        command_id: command_id.clone(),
        result_id: uuid::Uuid::new_v4().to_string(),
        outcome: Some(
            athena_proto::runtime::endpoint::v1::command_result::Outcome::Completed(
                athena_proto::runtime::endpoint::v1::EmptyCommandResult {},
            ),
        ),
        ..Default::default()
    };
    journal
        .complete_command(command_id, result.result_id.clone(), result.encode_to_vec())
        .await
        .expect("complete");

    journal
        .adopt_process_generation(ConnectionFact {
            endpoint_id: "endpoint-1".to_owned(),
            boot_id: "boot-2".to_owned(),
            connection_generation: 4,
            transport_session_id: None,
            role: EndpointRole::Sync,
        })
        .await
        .expect("adopt");
    let recovered = journal.recover().await.expect("recover");
    assert_eq!(recovered.commands[0].connection_generation, 4);
    assert_eq!(recovered.commands[0].digest, "payload-digest");
    assert_eq!(recovered.commands[0].status, "completed");
    assert_eq!(
        CommandResult::decode(
            recovered.commands[0]
                .result_bytes
                .as_deref()
                .expect("result")
        )
        .expect("result frame")
        .result_id,
        result.result_id
    );
}

#[tokio::test]
async fn duplicate_ids_require_the_same_digest_and_fence() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    journal
        .accept_command("command-1", "digest-1", "endpoint-1", 1)
        .await
        .expect("initial");
    journal
        .accept_command("command-1", "digest-1", "endpoint-1", 1)
        .await
        .expect("idempotent");
    let error = journal
        .accept_command("command-1", "different", "endpoint-1", 1)
        .await
        .expect_err("identity conflict");
    assert!(matches!(error, JournalError::IdentityConflict(_)));
    let error = journal
        .accept_command("command-1", "digest-1", "endpoint-2", 1)
        .await
        .expect_err("endpoint identity conflict");
    assert!(matches!(error, JournalError::IdentityConflict(_)));
    let error = journal
        .accept_command("command-1", "digest-1", "endpoint-1", 2)
        .await
        .expect_err("generation identity conflict");
    assert!(matches!(error, JournalError::IdentityConflict(_)));
}

#[tokio::test]
async fn running_phase_precedes_completion_and_survives_recovery() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    journal
        .accept_command("command-1", "digest-1", "endpoint-1", 1)
        .await
        .expect("accept");
    journal
        .mark_command_running("command-1")
        .await
        .expect("running");
    journal
        .mark_command_running("command-1")
        .await
        .expect("idempotent running");

    let recovery = journal.recover().await.expect("recover running");
    assert_eq!(recovery.commands.len(), 1);
    assert_eq!(recovery.commands[0].status, "running");

    journal
        .complete_command("command-1", "result-1", b"result-payload".to_vec())
        .await
        .expect("complete");
    let disposition = journal
        .mark_command_running("command-1")
        .await
        .expect("completed command is a terminal start tombstone");
    assert_eq!(disposition, CommandStartDisposition::AlreadyTerminal);
}

#[tokio::test]
async fn command_acknowledgement_requires_the_exact_durable_result() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    journal
        .accept_command("command-1", "digest-1", "endpoint-1", 1)
        .await
        .expect("accept");
    journal
        .mark_command_running("command-1")
        .await
        .expect("running");
    journal
        .complete_command("command-1", "result-1", b"result-payload".to_vec())
        .await
        .expect("complete");

    let error = journal
        .acknowledge_command("command-1", "other-result")
        .await
        .expect_err("mismatched result must not acknowledge");
    assert!(matches!(error, JournalError::IdentityConflict(_)));
    assert_eq!(
        journal
            .recover()
            .await
            .expect("still pending")
            .commands
            .len(),
        1
    );
    journal
        .acknowledge_command("command-1", "result-1")
        .await
        .expect("exact acknowledgement");
    assert!(journal
        .recover()
        .await
        .expect("acknowledged")
        .commands
        .is_empty());
}

#[tokio::test]
async fn process_session_terminal_handle_retires_only_after_result_ack() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let process_session_id = uuid::Uuid::new_v4().to_string();
    let command_id = uuid::Uuid::new_v4().to_string();

    journal
        .begin_process_session(&process_session_id, true)
        .await
        .expect("begin process session");
    journal
        .record_process_session_running(&process_session_id, 123, "boot:123", 123)
        .await
        .expect("record process identity");
    journal
        .record_process_session_terminal(
            &process_session_id,
            "exited",
            b"done".to_vec(),
            4,
            0,
            false,
            Some(0),
            Some(command_id.clone()),
        )
        .await
        .expect("record bounded terminal projection");
    assert_eq!(
        journal
            .recover()
            .await
            .expect("recover terminal process")
            .process_sessions
            .len(),
        1
    );

    journal
        .accept_command(&command_id, "digest", "endpoint", 1)
        .await
        .expect("accept projection command");
    journal
        .mark_command_running(&command_id)
        .await
        .expect("run projection command");
    journal
        .complete_command(&command_id, "result", vec![1])
        .await
        .expect("persist projection result");
    journal
        .acknowledge_command(&command_id, "result")
        .await
        .expect("acknowledge projection result");

    assert!(journal
        .recover()
        .await
        .expect("recover acknowledged process")
        .process_sessions
        .is_empty());
}

#[test]
fn prune_removes_only_expired_terminal_receipts() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("maintenance.sqlite3");
    let mut connection = maintenance::open_connection(&path).expect("database");
    let expired = maintenance::now_seconds() - RETENTION_SECONDS - 1;
    connection
        .execute(
            "INSERT INTO command_receipts (
                 command_id, digest, endpoint_id,
                 connection_generation, status, result_id, result_bytes,
                 accepted_at, completed_at, acknowledged_at
             ) VALUES (?1, 'digest', 'endpoint-1', 1, ?2, ?3, ?4, ?5, ?5, ?6)",
            rusqlite::params![
                "expired",
                "acknowledged",
                "result-expired",
                vec![1_u8],
                expired,
                expired
            ],
        )
        .expect("expired receipt");
    connection
        .execute(
            "INSERT INTO command_receipts (
                 command_id, digest, endpoint_id,
                 connection_generation, status, accepted_at
             ) VALUES ('pending', 'digest', 'endpoint-1', 1, 'running', ?1)",
            [expired],
        )
        .expect("pending receipt");
    connection
        .execute(
            "INSERT INTO command_receipts (
                 command_id, digest, endpoint_id,
                 connection_generation, status, result_id, result_bytes,
                 accepted_at, completed_at
             ) VALUES (
                 'unacknowledged', 'digest', 'endpoint-1', 1, 'completed',
                 'result-unacknowledged', X'01', ?1, ?1
             )",
            [expired],
        )
        .expect("unacknowledged receipt");
    for (process_session_id, state, terminal_command_id) in [
        ("expired-process", "exited", Some("expired")),
        (
            "unacknowledged-process",
            "terminated",
            Some("unacknowledged"),
        ),
        ("active-process", "running", None),
    ] {
        connection
            .execute(
                "INSERT INTO process_sessions (
                     process_session_id, state, tty, terminal_command_id,
                     created_at, updated_at
                 ) VALUES (?1, ?2, 0, ?3, ?4, ?4)",
                rusqlite::params![process_session_id, state, terminal_command_id, expired],
            )
            .expect("process session");
    }

    maintenance::prune(&mut connection).expect("prune");
    let ids = connection
        .prepare("SELECT command_id FROM command_receipts ORDER BY command_id")
        .expect("query")
        .query_map([], |row| row.get::<_, String>(0))
        .expect("rows")
        .collect::<Result<Vec<_>, _>>()
        .expect("ids");
    assert_eq!(ids, vec!["pending", "unacknowledged"]);
    let process_ids = connection
        .prepare("SELECT process_session_id FROM process_sessions ORDER BY process_session_id")
        .expect("query process sessions")
        .query_map([], |row| row.get::<_, String>(0))
        .expect("process session rows")
        .collect::<Result<Vec<_>, _>>()
        .expect("process session ids");
    assert_eq!(
        process_ids,
        vec!["active-process", "unacknowledged-process"]
    );
}

#[test]
fn state_directory_is_single_instance_and_private() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let state = directory.path().join("endpoint");
    let first = EndpointJournal::open(&state).expect("first");
    let error = EndpointJournal::open(&state).expect_err("second is fenced");
    assert!(matches!(error, JournalError::AlreadyRunning(_)));
    let mode = fs::metadata(&state).expect("metadata").permissions().mode() & 0o777;
    assert_eq!(mode, 0o700);
    drop(first);
}
