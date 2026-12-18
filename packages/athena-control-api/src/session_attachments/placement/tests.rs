use super::*;

#[tokio::test]
async fn adoption_search_reaches_checkout_beyond_first_destination() {
    let empty_endpoint = Uuid::new_v4();
    let checkout_endpoint = Uuid::new_v4();
    let preferred_binding = Uuid::new_v4();
    let mut probed = Vec::new();
    let adopted =
        probe_adoption_sources::<_, _, Uuid>(vec![empty_endpoint, checkout_endpoint], |endpoint| {
            probed.push(endpoint);
            std::future::ready(Ok(
                (endpoint == checkout_endpoint).then_some(preferred_binding)
            ))
        })
        .await
        .unwrap();
    assert_eq!(adopted, Some((checkout_endpoint, preferred_binding)));
    assert_eq!(probed, [empty_endpoint, checkout_endpoint]);

    let absent =
        probe_adoption_sources::<_, _, Uuid>(vec![empty_endpoint, checkout_endpoint], |_| {
            std::future::ready(Ok(None))
        })
        .await
        .unwrap();
    assert!(
        absent.is_none(),
        "new placement is considered only after every probe misses"
    );
}

#[tokio::test]
async fn adoption_probe_errors_do_not_try_another_endpoint() {
    let endpoints = vec![Uuid::new_v4(), Uuid::new_v4()];
    let mut probed = Vec::new();
    let result = probe_adoption_sources::<_, _, Uuid>(endpoints.clone(), |endpoint| {
        probed.push(endpoint);
        std::future::ready(Err(app_error(
            StatusCode::BAD_GATEWAY,
            "uncertain probe".to_owned(),
        )))
    })
    .await;
    assert!(result.is_err());
    assert_eq!(probed, endpoints[..1]);
}

fn plan() -> store::AttachmentPlacementPlan {
    let published = "a".repeat(40);
    store::AttachmentPlacementPlan {
            intent_id: Uuid::new_v4(),
            operation_id: Uuid::new_v4(),
            claim: athena_core_control_service::store::session_attachment_mutations::AttachmentMutationClaim {
                id: Uuid::new_v4(),
                claim_token: Uuid::new_v4(),
                session_id: Uuid::new_v4(),
                attachment_id: Uuid::new_v4(),
                user_id: Uuid::new_v4(),
                authoring_context_id: Uuid::new_v4(),
            },
            strategy: store::AttachmentPlacementStrategy::PublishedHead,
            lab_id: Uuid::new_v4(),
            workspace_id: Uuid::new_v4(),
            authoring_context_id: Uuid::new_v4(),
            authoring_placement_scope:
                athena_core_control::authoring_placement::AuthoringPlacementScope::
                    ABSENT_ANY_VISIBLE,
            target_compute_endpoint_id: Uuid::new_v4(),
            target_connection_generation: 1,
            target_repository_mount_path: "/workspace/repo".to_string(),
            target_repository_remote_name: "origin".to_string(),
            target_kind: "managed_worktree".to_string(),
            target_materialization_binding_id: None,
            target_materialized_path: None,
            source_materialization_binding_id: None,
            source_compute_endpoint_id: None,
            branch_name: "main".to_string(),
            published_head_sha: Some(published),
            requires_ensure: true,
        }
}

fn route(plan: &store::AttachmentPlacementPlan) -> athena_core_control::SessionAttachmentRoute {
    athena_core_control::SessionAttachmentRoute {
        attachment_id: plan.claim.attachment_id,
        workspace_id: plan.workspace_id,
        selection_version: 4,
        authoring_context_id: plan.authoring_context_id,
        repo_id: "github.com/acme/repo".to_string(),
        branch_name: plan.branch_name.clone(),
        published_head_sha: plan.published_head_sha.clone(),
        materialization_binding_id: None,
        compute_endpoint_id: None,
        connection_generation: None,
        target_kind: None,
        worktree_path: None,
    }
}

fn ensure_failure(code: &str) -> athena_proto::runtime::endpoint::v1::CommandResult {
    use athena_proto::{
        common::v1::{Failure, FailureCertainty, FailureKind},
        runtime::endpoint::v1::command_result,
    };

    athena_proto::runtime::endpoint::v1::CommandResult {
        fence: None,
        command_id: Uuid::new_v4().to_string(),
        result_id: Uuid::new_v4().to_string(),
        outcome: Some(command_result::Outcome::Failure(Failure {
            code: code.to_owned(),
            message: "failure".to_string(),
            retryable: false,
            kind: FailureKind::FailedPrecondition as i32,
            certainty: if code == "head_unreachable" {
                FailureCertainty::Known as i32
            } else {
                FailureCertainty::Unknown as i32
            },
        })),
    }
}

#[test]
fn new_placement_preallocates_its_intent_as_the_typed_binding_identity() {
    let plan = plan();
    assert!(plan.target_materialization_binding_id.is_none());
    let target = exact_target(&plan);
    assert_eq!(target.materialization_binding_id, plan.intent_id);
    let fence = crate::materialization_io::planned_materialization_fence(target)
        .expect("planned materialization fence");
    assert_eq!(
        fence.context_materialization_binding_id,
        plan.intent_id.to_string()
    );
}

#[test]
fn pinned_placement_reply_is_owned_by_the_finalized_plan() {
    let plan = plan();
    let route = route(&plan);
    let binding_id = Uuid::new_v4();

    let Json(payload) = pinned_placement_reply(&route, &plan, binding_id, "/tmp/placed-worktree");

    assert_eq!(payload["attachment_id"], route.attachment_id.to_string());
    assert_eq!(
        payload["authoring_context_id"],
        route.authoring_context_id.to_string()
    );
    assert_eq!(payload["repo_id"], route.repo_id);
    assert_eq!(
        payload["materialization_binding_id"],
        binding_id.to_string()
    );
    assert_eq!(
        payload["host_compute_endpoint_id"],
        plan.target_compute_endpoint_id.to_string()
    );
    assert_eq!(payload["worktree_path"], "/tmp/placed-worktree");
}

#[test]
fn mutating_placement_retains_unknown_ensure_outcomes() {
    let plan = plan();
    for code in [
        "request_timeout",
        athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE,
        "",
        "   ",
    ] {
        let result = placement_observation(ensure_failure(code), &plan);
        assert!(matches!(
            result,
            Err(PlacementObservationFailure::Indeterminate(_))
        ));
        let response = result.err().unwrap().into_error();
        let failure = &response.failure;
        assert_eq!(
            failure.certainty,
            athena_core_control::FailureCertainty::Unknown
        );
        assert!(!failure.retryable);
    }

    assert!(matches!(
        placement_observation(
            athena_proto::runtime::endpoint::v1::CommandResult::default(),
            &plan,
        ),
        Err(PlacementObservationFailure::Indeterminate(_))
    ));
    assert!(matches!(
        placement_observation(ensure_failure("head_unreachable"), &plan),
        Err(PlacementObservationFailure::Definite(_))
    ));
}
