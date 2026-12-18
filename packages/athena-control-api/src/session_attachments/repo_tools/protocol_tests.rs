use super::commit::attachment_commit_command_scope;
use super::*;

#[test]
fn tool_results_must_echo_the_exact_materialization_geometry() {
    let materialization = MaterializationFence {
        workspace_id: Uuid::new_v4().to_string(),
        authoring_context_id: Uuid::new_v4().to_string(),
        context_materialization_binding_id: Uuid::new_v4().to_string(),
        branch_name: "session/one".to_string(),
    };
    let summary = json!("Applied patch to files:\nupdate src/lib.rs");
    let content = crate::endpoint_transport::encode_json_document(
        &summary,
        crate::endpoint_transport::REPOSITORY_TOOL_DOCUMENT_CODEC,
    )
    .expect("encoded tool result");
    let receipt = json!({
        "operation": "apply_patch",
        "files": [{"path": "src/lib.rs", "operation": "update"}],
        "diff": "--- a/src/lib.rs\n+++ b/src/lib.rs",
    });
    let metadata = crate::endpoint_transport::encode_json_document(
        &receipt,
        crate::endpoint_transport::REPOSITORY_TOOL_DOCUMENT_CODEC,
    )
    .expect("encoded patch receipt");
    let decoded_receipt = crate::endpoint_transport::decode_json_document(
        Some(&metadata),
        crate::endpoint_transport::REPOSITORY_TOOL_DOCUMENT_CODEC,
    )
    .expect("decoded patch receipt");
    assert_eq!(decoded_receipt, receipt);
    let result = CommandResult {
        fence: None,
        command_id: Uuid::new_v4().to_string(),
        result_id: Uuid::new_v4().to_string(),
        outcome: Some(command_result::Outcome::RepositoryTool(
            athena_proto::runtime::endpoint::v1::RepositoryToolResult {
                materialization: Some(materialization.clone()),
                tool_name: APPLY_PATCH_TOOL_NAME.to_string(),
                content: Some(content.clone()),
                metadata: Some(metadata.clone()),
            },
        )),
    };
    let output = apply_patch_result(result, &materialization).expect("exact tool result");
    assert_eq!(output, summary);
    assert!(output.is_string(), "patch receipt must remain out-of-band");
    athena_core_control::validate_session_tool_output(APPLY_PATCH_TOOL_NAME, &output)
        .expect("registered apply_patch output schema");
    let routing_facts = athena_core_control::ToolRoutingFacts {
        actor: athena_core_control::ToolActorRoute {
            session_id: Uuid::new_v4(),
            transcript_id: Uuid::new_v4(),
            user_id: Uuid::new_v4(),
        },
        target_attachment_id: None,
        attachment_snapshot: Vec::new(),
        routing_error: None,
        input_error: None,
        model_tool_format: "function".to_owned(),
    }
    .into_value();
    let projection = athena_core_control::tool_result_projection(
        athena_core_control::ToolResultProjectionInputs {
            tool_index: 0,
            tool_use_id: Some("patch-call"),
            tool_name: APPLY_PATCH_TOOL_NAME,
            tool_input: &json!({"patch": "*** Begin Patch\n*** End Patch"}),
            invocation_meta: &json!({"executor_surface": "daemon"}),
            routing_facts: &routing_facts,
            output: &output,
            is_error: false,
            status: "completed",
        },
    );
    assert_eq!(projection.result_block["content"], summary);
    assert_eq!(
        projection.item_payload["response_payload"],
        json!({"value": summary})
    );

    let wrong = CommandResult {
        fence: None,
        command_id: Uuid::new_v4().to_string(),
        result_id: Uuid::new_v4().to_string(),
        outcome: Some(command_result::Outcome::RepositoryTool(
            athena_proto::runtime::endpoint::v1::RepositoryToolResult {
                materialization: Some(MaterializationFence {
                    context_materialization_binding_id: Uuid::new_v4().to_string(),
                    ..materialization.clone()
                }),
                tool_name: APPLY_PATCH_TOOL_NAME.to_string(),
                content: Some(content),
                metadata: Some(metadata),
            },
        )),
    };
    assert!(matches!(
        apply_patch_result(wrong, &materialization),
        Err(RepositoryToolResultError::Invalid(_))
    ));
}

#[test]
fn apply_patch_failures_preserve_only_unknown_outcomes() {
    for code in ["request_timeout", "git_commit_outcome_unknown"] {
        let failure = athena_proto::common::v1::Failure {
            code: code.to_owned(),
            message: "outcome unknown".to_owned(),
            retryable: true,
            kind: athena_proto::common::v1::FailureKind::Unavailable as i32,
            certainty: athena_proto::common::v1::FailureCertainty::Unknown as i32,
        };
        assert_eq!(
            repository_mutation_failure_disposition(&failure),
            RepositoryMutationFailureDisposition::OutcomeUnknown
        );
    }
    for code in [
        "repository_tool_io_failed",
        "patch_transaction_invalid",
        "patch_transaction_conflict",
        "invalid_patch",
    ] {
        let failure = athena_proto::common::v1::Failure {
            code: code.to_owned(),
            message: "definite failure".to_owned(),
            retryable: false,
            kind: athena_proto::common::v1::FailureKind::FailedPrecondition as i32,
            certainty: athena_proto::common::v1::FailureCertainty::Known as i32,
        };
        assert_eq!(
            repository_mutation_failure_disposition(&failure),
            RepositoryMutationFailureDisposition::ConfirmedFailure
        );
    }
}

#[test]
fn commit_failures_release_only_confirmed_outcomes() {
    for code in [
        "git_identity_missing",
        "git_failed",
        "git_start_failed",
        "nothing_to_commit",
    ] {
        let confirmed = athena_proto::common::v1::Failure {
            code: code.to_owned(),
            message: "No commit was created; HEAD is unchanged".to_owned(),
            retryable: false,
            kind: athena_proto::common::v1::FailureKind::FailedPrecondition as i32,
            certainty: athena_proto::common::v1::FailureCertainty::Known as i32,
        };
        assert_eq!(
            repository_mutation_failure_disposition(&confirmed),
            RepositoryMutationFailureDisposition::ConfirmedFailure
        );
    }

    let ambiguous = athena_proto::common::v1::Failure {
        code: "git_failed".to_owned(),
        message: "commit command failed after staging".to_owned(),
        retryable: false,
        kind: athena_proto::common::v1::FailureKind::FailedPrecondition as i32,
        certainty: athena_proto::common::v1::FailureCertainty::Unknown as i32,
    };
    assert_eq!(
        repository_mutation_failure_disposition(&ambiguous),
        RepositoryMutationFailureDisposition::OutcomeUnknown
    );
}

#[test]
fn unknown_commit_error_preserves_the_cause_and_bounded_fence() {
    let failure = athena_proto::common::v1::Failure {
        code: "git_failed".to_owned(),
        message: "fatal: Unable to create '/repo/.git/index.lock': File exists.".to_owned(),
        retryable: false,
        kind: athena_proto::common::v1::FailureKind::FailedPrecondition as i32,
        certainty: athena_proto::common::v1::FailureCertainty::Unknown as i32,
    };
    let error = commit_outcome_unknown_error(
        StatusCode::GATEWAY_TIMEOUT,
        format_args!("{}: {}", failure.code, failure.message),
    );

    assert_eq!(error.failure.code, "git_commit_outcome_unknown");
    assert_eq!(
        error.failure.certainty,
        athena_core_control::FailureCertainty::Unknown
    );
    assert!(error.failure.retryable);
    assert_eq!(error.http_status, Some(StatusCode::GATEWAY_TIMEOUT));
    let response = serde_json::to_value(&error).unwrap();
    assert_eq!(
        response["failure"]["message"],
        "Git commit outcome is unknown. Cause: git_failed: \
         fatal: Unable to create '/repo/.git/index.lock': File exists.\n\
         The attachment remains fenced against repository \
         mutations for up to 120 seconds from mutation-claim acquisition."
    );
    assert!(!error.failure.message.contains("retry"));
    assert!(!error.failure.message.contains("wait"));
}

#[test]
fn unknown_commit_error_preserves_transport_failures() {
    use crate::endpoint_transport::EndpointCommandRoundTripFailure;

    for (failure, cause) in [
        (
            EndpointCommandRoundTripFailure::TimedOut,
            "endpoint command timed out",
        ),
        (
            EndpointCommandRoundTripFailure::Indeterminate("connection lost".to_owned()),
            "endpoint command outcome is indeterminate: connection lost",
        ),
    ] {
        let error = commit_outcome_unknown_error(StatusCode::SERVICE_UNAVAILABLE, failure);
        assert!(error.failure.message.contains(cause));
    }
}

#[test]
fn publish_and_run_commit_scope_survives_claim_takeover() {
    let run_id = Uuid::new_v4();
    let first = attachment_commit_command_scope(Uuid::new_v4(), Uuid::new_v4(), Some(run_id));
    let takeover = attachment_commit_command_scope(Uuid::new_v4(), Uuid::new_v4(), Some(run_id));
    assert_eq!(first, takeover);
    assert_ne!(
        first,
        attachment_commit_command_scope(Uuid::new_v4(), Uuid::new_v4(), Some(Uuid::new_v4()))
    );

    let standalone_first = attachment_commit_command_scope(Uuid::new_v4(), Uuid::new_v4(), None);
    let standalone_second = attachment_commit_command_scope(Uuid::new_v4(), Uuid::new_v4(), None);
    assert_ne!(standalone_first, standalone_second);
}
