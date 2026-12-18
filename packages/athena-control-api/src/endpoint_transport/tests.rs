use athena_core_control_service::store::authoring_context::{
    HeartbeatBindingApply, HeartbeatMaterializationApply,
};
use athena_proto::execution::v1::ExecutionBackend;
use athena_proto::runtime::endpoint::v1::{
    command_result, endpoint_command, AuthoringContextObservation, BackendCapability,
    CommandResult, DrainEndpointCommand, EndpointCommand, EndpointRole, Hello,
    MaterializationFence, ObservationConfidence,
};
use athena_proto::transport::CURRENT_ENDPOINT_PROTOCOL_REVISION;
use uuid::Uuid;

use super::endpoint_command_payload_digest;

fn drain_command(grace_seconds: u32) -> EndpointCommand {
    let mut command = EndpointCommand {
        command_id: Uuid::new_v4().to_string(),
        target_connection_generation: 7,
        deadline_unix_ms: 1,
        payload_digest: Vec::new(),
        payload: Some(endpoint_command::Payload::Drain(DrainEndpointCommand {
            grace_seconds,
        })),
    };
    command.payload_digest = endpoint_command_payload_digest(&command).to_vec();
    command
}

#[test]
fn endpoint_command_digest_is_payload_only_and_variant_sensitive() {
    let command = drain_command(30);
    let mut replay = command.clone();
    replay.command_id = Uuid::new_v4().to_string();
    replay.target_connection_generation += 1;
    replay.deadline_unix_ms += 1;
    assert_eq!(
        endpoint_command_payload_digest(&command),
        endpoint_command_payload_digest(&replay)
    );

    let changed = drain_command(31);
    assert_ne!(
        endpoint_command_payload_digest(&command),
        endpoint_command_payload_digest(&changed)
    );
}

#[test]
fn stored_command_failures_require_canonical_metadata_before_recovery() {
    use athena_core_control::{Failure, FailureCertainty, FailureKind};
    use prost::Message;

    for certainty in [FailureCertainty::Known, FailureCertainty::Unknown] {
        let failure = crate::application_error::encode_protocol_failure(Failure {
            kind: FailureKind::Unavailable,
            code: "git_failed".to_owned(),
            message: "exact\ndiagnostic".to_owned(),
            retryable: true,
            certainty,
        });
        let result = CommandResult {
            command_id: Uuid::new_v4().to_string(),
            result_id: Uuid::new_v4().to_string(),
            outcome: Some(command_result::Outcome::Failure(failure.clone())),
            ..Default::default()
        };
        let decoded =
            crate::endpoint_command_journal::decode_stored_command_result(&result.encode_to_vec())
                .unwrap();
        assert_eq!(decoded, result);
        assert_eq!(
            super::failure_outcome_is_unknown(&failure),
            certainty == FailureCertainty::Unknown
        );

        for invalid in [
            athena_proto::common::v1::Failure {
                kind: 0,
                ..failure.clone()
            },
            athena_proto::common::v1::Failure {
                certainty: 0,
                ..failure.clone()
            },
            athena_proto::common::v1::Failure {
                kind: 99,
                ..failure.clone()
            },
            athena_proto::common::v1::Failure {
                message: "diagnostic\n".to_string(),
                ..failure.clone()
            },
            athena_proto::common::v1::Failure {
                code: String::new(),
                ..failure.clone()
            },
        ] {
            let invalid = CommandResult {
                outcome: Some(command_result::Outcome::Failure(invalid)),
                ..result.clone()
            };
            assert!(
                crate::endpoint_command_journal::decode_stored_command_result(
                    &invalid.encode_to_vec()
                )
                .is_err()
            );
        }
    }
    assert!(
        crate::endpoint_command_journal::decode_stored_command_result(
            &CommandResult::default().encode_to_vec()
        )
        .is_err()
    );
}

#[test]
fn endpoint_git_commit_ids_require_exact_sha_shape() {
    for value in ["a".repeat(40), "B".repeat(64)] {
        assert!(super::is_canonical_git_commit_id(&value));
    }
    for value in [
        "a".repeat(39),
        "a".repeat(41),
        "z".repeat(40),
        format!(" {}", "a".repeat(40)),
        "HEAD".to_owned(),
        String::new(),
    ] {
        assert!(!super::is_canonical_git_commit_id(&value));
    }
}

#[test]
fn expired_endpoint_credentials_have_no_session_lifetime() {
    assert_eq!(
        super::gateway::credential_lifetime(0),
        std::time::Duration::ZERO
    );
}

#[test]
fn heartbeat_preserves_materialization_branch_for_transactional_store_validation() {
    let observation = AuthoringContextObservation {
        inspector_catalog: None,
        materialization: Some(MaterializationFence {
            workspace_id: Uuid::new_v4().to_string(),
            authoring_context_id: Uuid::new_v4().to_string(),
            context_materialization_binding_id: Uuid::new_v4().to_string(),
            branch_name: "feature/canonical".to_owned(),
        }),
        materialized_path: "/tmp/athena-worktree".to_owned(),
        observed_head_sha: Some("0123456789abcdef0123456789abcdef01234567".to_owned()),
        is_dirty: false,
        confidence: ObservationConfidence::Exact as i32,
    };

    let applied = super::gateway::materialization_heartbeat_observation(&observation)
        .expect("valid heartbeat observation");
    assert_eq!(applied.branch_name, "feature/canonical");
}

#[test]
fn heartbeat_workspace_status_targets_union_repository_and_materialization_observations() {
    let first_workspace_id = Uuid::from_u128(1);
    let second_workspace_id = Uuid::from_u128(2);
    let bindings = vec![HeartbeatBindingApply {
        workspace_id: second_workspace_id,
        repo_url: None,
        canonical_remote_name: None,
        current_branch: None,
        current_branch_supplied: false,
        last_commit_sha: None,
        last_commit_sha_supplied: false,
        is_dirty: None,
        is_dirty_supplied: false,
    }];
    let materializations = vec![
        HeartbeatMaterializationApply {
            materialization_binding_id: Uuid::new_v4(),
            authoring_context_id: Uuid::new_v4(),
            workspace_id: first_workspace_id,
            branch_name: "main".to_owned(),
            materialized_path: "/tmp/first".to_owned(),
            observed_head_sha: None,
            observed_is_dirty: false,
            observation_confidence: "exact".to_owned(),
        },
        HeartbeatMaterializationApply {
            materialization_binding_id: Uuid::new_v4(),
            authoring_context_id: Uuid::new_v4(),
            workspace_id: second_workspace_id,
            branch_name: "main".to_owned(),
            materialized_path: "/tmp/second".to_owned(),
            observed_head_sha: None,
            observed_is_dirty: false,
            observation_confidence: "exact".to_owned(),
        },
    ];

    assert_eq!(
        super::gateway::heartbeat_workspace_ids(&bindings, &materializations),
        vec![first_workspace_id, second_workspace_id],
    );
    assert!(super::gateway::heartbeat_workspace_ids(&[], &[]).is_empty());
}

fn hello(protocol_revision: i32) -> Hello {
    Hello {
        compute_endpoint_id: Uuid::new_v4().to_string(),
        machine_id: "machine-1".to_owned(),
        connection_generation: 1,
        role: EndpointRole::Sync.into(),
        endpoint_version: "test-version".to_owned(),
        protocol_revision,
        backend: None,
        repositories: Vec::new(),
        authoring_contexts: Vec::new(),
    }
}

#[test]
fn endpoint_admission_requires_current_protocol_revision() {
    super::gateway::validate_hello(&hello(CURRENT_ENDPOINT_PROTOCOL_REVISION.into()))
        .expect("current protocol revision is admitted");

    for revision in [
        0,
        CURRENT_ENDPOINT_PROTOCOL_REVISION as i32 - 1,
        CURRENT_ENDPOINT_PROTOCOL_REVISION as i32 + 1,
        i32::MAX,
    ] {
        let error = super::gateway::validate_hello(&hello(revision))
            .expect_err("every incompatible protocol revision must be rejected");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            error.message(),
            format!(
                "only {} is supported",
                CURRENT_ENDPOINT_PROTOCOL_REVISION.as_str_name()
            ),
        );
    }
}

#[test]
fn endpoint_command_failures_require_the_canonical_failure_contract() {
    let invalid = CommandResult {
        outcome: Some(command_result::Outcome::Failure(
            athena_proto::common::v1::Failure::default(),
        )),
        ..Default::default()
    };
    let error = super::gateway::validate_command_result(&invalid)
        .expect_err("malformed endpoint failure must be rejected before persistence");
    assert_eq!(error.code(), tonic::Code::InvalidArgument);

    let valid = CommandResult {
        outcome: Some(command_result::Outcome::Failure(
            athena_proto::common::v1::Failure {
                kind: athena_proto::common::v1::FailureKind::Unavailable as i32,
                code: "git_commit_outcome_unknown".to_owned(),
                message: "commit outcome could not be observed".to_owned(),
                retryable: true,
                certainty: athena_proto::common::v1::FailureCertainty::Unknown as i32,
            },
        )),
        ..Default::default()
    };
    super::gateway::validate_command_result(&valid).expect("canonical failure is accepted");
}

#[test]
fn endpoint_admission_does_not_compare_package_versions() {
    let mut old_release = hello(CURRENT_ENDPOINT_PROTOCOL_REVISION.into());
    old_release.endpoint_version = "0.1.0".to_owned();
    super::gateway::validate_hello(&old_release).expect("older package release is admitted");

    let mut newer_release = old_release;
    newer_release.endpoint_version = "99.0.0".to_owned();
    super::gateway::validate_hello(&newer_release).expect("newer package release is admitted");
}

#[test]
fn kubernetes_endpoint_admission_requires_platform_materialization() {
    let mut runner = hello(CURRENT_ENDPOINT_PROTOCOL_REVISION.into());
    runner.role = EndpointRole::Runner.into();
    runner.backend = Some(BackendCapability {
        backend: ExecutionBackend::Kubernetes.into(),
        ..BackendCapability::default()
    });

    let error = super::gateway::validate_role_capabilities(EndpointRole::Runner, &runner, false)
        .expect_err("Kubernetes must have a platform materializer");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        error.message(),
        "Kubernetes execution is unavailable because the control plane has no materializer image configured",
    );

    super::gateway::validate_role_capabilities(EndpointRole::Runner, &runner, true)
        .expect("configured Kubernetes execution");
}
