//! Exact materialization protocol I/O shared by materialization workflows.
//!
//! This module owns only canonical endpoint-command construction and strict
//! response geometry validation. Callers continue to own eligibility,
//! placement strategy, claims, retries, publication, durable finalization, and
//! endpoint preference changes.

use athena_proto::runtime::endpoint::v1::{
    command_result, endpoint_command, EnsureMaterializationCommand,
    GetMaterializationStatusCommand, MaterializationResult,
};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Debug, Clone, Copy)]
pub(crate) struct ExactMaterializationTarget<'a> {
    pub workspace_id: Uuid,
    pub repo_surface_kind: &'a str,
    pub authoring_context_id: Uuid,
    pub materialization_binding_id: Uuid,
    pub branch_name: &'a str,
    pub expected_worktree_path: Option<&'a str>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ExactMaterializationObservation {
    pub head_sha: String,
    pub is_dirty: bool,
    pub worktree_path: String,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ExactMaterializationValidationError {
    WorktreeMissing {
        worktree_path: String,
    },
    Rejected {
        failure: Option<athena_proto::common::v1::Failure>,
    },
    GeometryMismatch,
}

impl ExactMaterializationValidationError {
    /// Whether a mutating materialization command may have taken effect even
    /// though its returned result cannot prove the exact final geometry.
    pub(crate) fn is_indeterminate(&self) -> bool {
        match self {
            Self::GeometryMismatch => true,
            Self::Rejected {
                failure: Some(failure),
            } => crate::endpoint_transport::failure_outcome_is_unknown(failure),
            Self::Rejected { failure: None } => true,
            Self::WorktreeMissing { .. } => false,
        }
    }
}

pub(crate) async fn exact_materialization_fence(
    pool: &PgPool,
    compute_endpoint_id: Uuid,
    target: ExactMaterializationTarget<'_>,
) -> Result<athena_proto::runtime::endpoint::v1::MaterializationFence, String> {
    if target.repo_surface_kind.trim().is_empty() {
        return Err("materialization target kind must not be empty".to_owned());
    }
    if target.branch_name.trim().is_empty() {
        return Err("materialization target branch must not be empty".to_owned());
    }
    crate::endpoint_transport::resolve_materialization_fence(
        pool,
        compute_endpoint_id,
        target.workspace_id,
        Some(target.authoring_context_id),
        Some(target.branch_name),
    )
    .await
    .map_err(|error| error.to_string())
    .and_then(|fence| {
        (fence.context_materialization_binding_id == target.materialization_binding_id.to_string())
            .then_some(fence)
            .ok_or_else(|| "endpoint materialization binding changed before dispatch".to_owned())
    })
}

pub(crate) fn planned_materialization_fence(
    target: ExactMaterializationTarget<'_>,
) -> Result<athena_proto::runtime::endpoint::v1::MaterializationFence, String> {
    if target.repo_surface_kind != "managed_worktree" {
        return Err("only a managed worktree may use a planned materialization fence".to_owned());
    }
    if target.branch_name.trim().is_empty() {
        return Err("materialization target branch must not be empty".to_owned());
    }
    Ok(athena_proto::runtime::endpoint::v1::MaterializationFence {
        workspace_id: target.workspace_id.to_string(),
        authoring_context_id: target.authoring_context_id.to_string(),
        context_materialization_binding_id: target.materialization_binding_id.to_string(),
        branch_name: target.branch_name.to_owned(),
    })
}

pub(crate) fn typed_status_request(
    materialization: athena_proto::runtime::endpoint::v1::MaterializationFence,
    expected_path: &str,
) -> Result<endpoint_command::Payload, &'static str> {
    let expected_path = expected_path.trim();
    if expected_path.is_empty() {
        return Err("materialization status target path must not be empty");
    }
    Ok(endpoint_command::Payload::GetMaterializationStatus(
        GetMaterializationStatusCommand {
            materialization: Some(materialization),
            expected_path: expected_path.to_owned(),
        },
    ))
}

pub(crate) fn typed_ensure_request(
    materialization: athena_proto::runtime::endpoint::v1::MaterializationFence,
    head_sha: &str,
) -> Result<endpoint_command::Payload, &'static str> {
    if !crate::endpoint_transport::is_canonical_git_commit_id(head_sha) {
        return Err("materialization target head must be an exact Git object ID");
    }
    Ok(endpoint_command::Payload::EnsureMaterialization(
        EnsureMaterializationCommand {
            materialization: Some(materialization),
            commit_sha: head_sha.to_owned(),
            requested_path: None,
        },
    ))
}

fn typed_materialization_observation(
    materialization: MaterializationResult,
    target: ExactMaterializationTarget<'_>,
    expected_head_sha: Option<&str>,
    require_clean: bool,
) -> Result<ExactMaterializationObservation, ExactMaterializationValidationError> {
    let fence = materialization
        .materialization
        .as_ref()
        .ok_or(ExactMaterializationValidationError::GeometryMismatch)?;
    let observed_context = Uuid::parse_str(&fence.authoring_context_id).ok();
    let observed_binding = Uuid::parse_str(&fence.context_materialization_binding_id).ok();
    let head_sha = materialization.head_sha.as_deref();
    let worktree_path = materialization.materialized_path.trim();
    if fence.workspace_id != target.workspace_id.to_string()
        || observed_context != Some(target.authoring_context_id)
        || observed_binding != Some(target.materialization_binding_id)
        || fence.branch_name != target.branch_name
        || !head_sha.is_some_and(crate::endpoint_transport::is_canonical_git_commit_id)
        || expected_head_sha
            .map(str::trim)
            .is_some_and(|expected| head_sha != Some(expected))
        || (require_clean && materialization.is_dirty)
        || worktree_path.is_empty()
        || target
            .expected_worktree_path
            .is_some_and(|expected| worktree_path != expected)
    {
        return Err(ExactMaterializationValidationError::GeometryMismatch);
    }
    Ok(ExactMaterializationObservation {
        head_sha: head_sha
            .expect("validated typed materialization head")
            .to_owned(),
        is_dirty: materialization.is_dirty,
        worktree_path: worktree_path.to_owned(),
    })
}

fn typed_result(
    result: athena_proto::runtime::endpoint::v1::CommandResult,
    target: ExactMaterializationTarget<'_>,
    expected_head_sha: Option<&str>,
    require_clean: bool,
) -> Result<ExactMaterializationObservation, ExactMaterializationValidationError> {
    match result.outcome {
        Some(command_result::Outcome::Materialization(materialization)) => {
            typed_materialization_observation(
                materialization,
                target,
                expected_head_sha,
                require_clean,
            )
        }
        Some(command_result::Outcome::Failure(failure)) if failure.code == "worktree_missing" => {
            Err(ExactMaterializationValidationError::WorktreeMissing {
                worktree_path: target.expected_worktree_path.unwrap_or_default().to_owned(),
            })
        }
        Some(command_result::Outcome::Failure(failure)) => {
            Err(ExactMaterializationValidationError::Rejected {
                failure: Some(failure),
            })
        }
        _ => Err(ExactMaterializationValidationError::GeometryMismatch),
    }
}

pub(crate) fn validate_typed_status_response(
    result: athena_proto::runtime::endpoint::v1::CommandResult,
    target: ExactMaterializationTarget<'_>,
) -> Result<ExactMaterializationObservation, ExactMaterializationValidationError> {
    typed_result(result, target, None, false)
}

pub(crate) fn validate_typed_ensure_response(
    result: athena_proto::runtime::endpoint::v1::CommandResult,
    target: ExactMaterializationTarget<'_>,
    expected_head_sha: &str,
) -> Result<ExactMaterializationObservation, ExactMaterializationValidationError> {
    typed_result(result, target, Some(expected_head_sha), true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_proto::{
        common::v1::Failure as CommandFailure,
        runtime::endpoint::v1::{command_result, CommandResult, MaterializationFence},
    };

    fn target<'a>(
        workspace_id: Uuid,
        authoring_context_id: Uuid,
        expected_worktree_path: Option<&'a str>,
    ) -> ExactMaterializationTarget<'a> {
        ExactMaterializationTarget {
            workspace_id,
            repo_surface_kind: "managed_worktree",
            authoring_context_id,
            materialization_binding_id: authoring_context_id,
            branch_name: "feature/a",
            expected_worktree_path,
        }
    }

    fn fence(workspace_id: Uuid, authoring_context_id: Uuid) -> MaterializationFence {
        MaterializationFence {
            workspace_id: workspace_id.to_string(),
            authoring_context_id: authoring_context_id.to_string(),
            context_materialization_binding_id: authoring_context_id.to_string(),
            branch_name: "feature/a".to_string(),
        }
    }

    fn materialization_result(
        fence: MaterializationFence,
        path: &str,
        head_sha: &str,
        is_dirty: bool,
    ) -> CommandResult {
        CommandResult {
            fence: None,
            command_id: "command".to_string(),
            result_id: "result".to_string(),
            outcome: Some(command_result::Outcome::Materialization(
                MaterializationResult {
                    materialization: Some(fence),
                    materialized_path: path.to_string(),
                    head_sha: Some(head_sha.to_string()),
                    is_dirty,
                },
            )),
        }
    }

    fn failure_result(code: &str) -> CommandResult {
        CommandResult {
            fence: None,
            command_id: "command".to_string(),
            result_id: "result".to_string(),
            outcome: Some(command_result::Outcome::Failure(CommandFailure {
                code: code.to_owned(),
                message: "failure".to_string(),
                retryable: false,
                kind: athena_proto::common::v1::FailureKind::FailedPrecondition as i32,
                certainty: if matches!(
                    code,
                    "head_unreachable" | "target_dirty" | "existing_worktree_conflict"
                ) {
                    athena_proto::common::v1::FailureCertainty::Known as i32
                } else {
                    athena_proto::common::v1::FailureCertainty::Unknown as i32
                },
            })),
        }
    }

    #[test]
    fn requests_carry_only_the_typed_operation_and_exact_fence() {
        let workspace_id = Uuid::new_v4();
        let authoring_context_id = Uuid::new_v4();
        let materialization = fence(workspace_id, authoring_context_id);
        assert_eq!(
            planned_materialization_fence(target(workspace_id, authoring_context_id, None))
                .expect("planned managed-worktree fence"),
            materialization
        );

        let endpoint_command::Payload::GetMaterializationStatus(status) =
            typed_status_request(materialization.clone(), "/tmp/worktree")
                .expect("typed status request")
        else {
            panic!("status request must be typed");
        };
        assert_eq!(status.materialization, Some(materialization.clone()));
        assert_eq!(status.expected_path, "/tmp/worktree");

        let head_sha = "a".repeat(40);
        let endpoint_command::Payload::EnsureMaterialization(ensure) =
            typed_ensure_request(materialization.clone(), &head_sha).expect("ensure request")
        else {
            panic!("ensure request must be typed");
        };
        assert_eq!(ensure.materialization, Some(materialization));
        assert_eq!(ensure.commit_sha, head_sha);
        assert!(ensure.requested_path.is_none());
    }

    #[test]
    fn status_requires_the_exact_typed_geometry() {
        let workspace_id = Uuid::new_v4();
        let authoring_context_id = Uuid::new_v4();
        let target = target(workspace_id, authoring_context_id, Some("/tmp/worktree"));
        let materialization = fence(workspace_id, authoring_context_id);
        let head_sha = "a".repeat(40);
        let observation = validate_typed_status_response(
            materialization_result(materialization.clone(), "/tmp/worktree", &head_sha, true),
            target,
        )
        .expect("exact typed status");
        assert!(observation.is_dirty);

        assert_eq!(
            validate_typed_status_response(
                materialization_result(materialization, "/tmp/other", &head_sha, true),
                target,
            ),
            Err(ExactMaterializationValidationError::GeometryMismatch)
        );

        let mut wrong_binding = fence(workspace_id, authoring_context_id);
        wrong_binding.context_materialization_binding_id = Uuid::new_v4().to_string();
        assert_eq!(
            validate_typed_status_response(
                materialization_result(wrong_binding, "/tmp/worktree", &head_sha, true),
                target,
            ),
            Err(ExactMaterializationValidationError::GeometryMismatch)
        );
    }

    #[test]
    fn ensure_requires_the_exact_clean_head() {
        let workspace_id = Uuid::new_v4();
        let authoring_context_id = Uuid::new_v4();
        let target = target(workspace_id, authoring_context_id, None);
        let materialization = fence(workspace_id, authoring_context_id);
        let head_a = "a".repeat(40);
        let head_b = "b".repeat(40);
        validate_typed_ensure_response(
            materialization_result(materialization.clone(), "/tmp/worktree", &head_a, false),
            target,
            &head_a,
        )
        .expect("exact typed ensure");

        assert_eq!(
            validate_typed_ensure_response(
                materialization_result(materialization.clone(), "/tmp/worktree", &head_a, true,),
                target,
                &head_a,
            ),
            Err(ExactMaterializationValidationError::GeometryMismatch)
        );
        assert_eq!(
            validate_typed_ensure_response(
                materialization_result(materialization, "/tmp/worktree", &head_b, false,),
                target,
                &head_a,
            ),
            Err(ExactMaterializationValidationError::GeometryMismatch)
        );
    }

    #[test]
    fn missing_worktree_is_a_distinct_planner_signal() {
        let workspace_id = Uuid::new_v4();
        let authoring_context_id = Uuid::new_v4();
        let error = validate_typed_status_response(
            CommandResult {
                fence: None,
                command_id: "command".to_string(),
                result_id: "result".to_string(),
                outcome: Some(command_result::Outcome::Failure(CommandFailure {
                    code: "worktree_missing".to_string(),
                    message: "missing".to_string(),
                    retryable: false,
                    kind: athena_proto::common::v1::FailureKind::NotFound as i32,
                    certainty: athena_proto::common::v1::FailureCertainty::Known as i32,
                })),
            },
            target(workspace_id, authoring_context_id, Some("/tmp/worktree")),
        )
        .expect_err("missing worktree");
        assert_eq!(
            error,
            ExactMaterializationValidationError::WorktreeMissing {
                worktree_path: "/tmp/worktree".to_string(),
            }
        );
    }

    #[test]
    fn mutating_validation_distinguishes_unknown_from_definite_rejection() {
        let workspace_id = Uuid::new_v4();
        let authoring_context_id = Uuid::new_v4();
        let target = target(workspace_id, authoring_context_id, None);

        for code in [
            "request_timeout",
            athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE,
            "",
            "   ",
        ] {
            let error =
                validate_typed_ensure_response(failure_result(code), target, &"a".repeat(40))
                    .expect_err("ambiguous endpoint failure");
            assert!(error.is_indeterminate(), "code {code} must remain fenced");
        }

        let malformed =
            validate_typed_ensure_response(CommandResult::default(), target, &"a".repeat(40))
                .expect_err("missing exact result geometry");
        assert!(malformed.is_indeterminate());

        assert!(ExactMaterializationValidationError::Rejected {
            failure: Some(athena_proto::common::v1::Failure {
                code: "missing_code".to_owned(),
                message: "missing code".to_owned(),
                retryable: false,
                kind: athena_proto::common::v1::FailureKind::FailedPrecondition as i32,
                certainty: athena_proto::common::v1::FailureCertainty::Unknown as i32,
            }),
        }
        .is_indeterminate());

        for code in [
            "head_unreachable",
            "target_dirty",
            "existing_worktree_conflict",
        ] {
            let rejected =
                validate_typed_ensure_response(failure_result(code), target, &"a".repeat(40))
                    .expect_err("definite typed rejection");
            assert!(!rejected.is_indeterminate(), "code {code} is preflight");
        }
    }
}
