use std::collections::BTreeMap;

use super::ATHENA_WORKSPACE_ENV;
use athena_proto::runtime::block::v1::BlockWorkerProtocolRevision;
use athena_proto::runtime::endpoint::v1::AttemptAssignment;

pub(super) fn worker_environment(
    endpoint: &str,
    compute_endpoint_id: &str,
    endpoint_version: &str,
    workspace: &str,
    assignment: &AttemptAssignment,
) -> BTreeMap<String, String> {
    let attempt = assignment.attempt.as_ref().expect("validated assignment");
    let mut environment = BTreeMap::from([
        (
            "ATHENA_BLOCK_WORKER_ENDPOINT".to_owned(),
            endpoint.to_owned(),
        ),
        ("ATHENA_CONTROL_ENDPOINT".to_owned(), endpoint.to_owned()),
        (ATHENA_WORKSPACE_ENV.to_owned(), workspace.to_owned()),
        (
            "ATHENA_BLOCK_WORKER_ADMISSION_TOKEN".to_owned(),
            attempt.dispatch_token.clone(),
        ),
        (
            "ATHENA_BLOCK_WORKER_DISPATCH_ID".to_owned(),
            attempt.dispatch_id.clone(),
        ),
        (
            "ATHENA_BLOCK_WORKER_EXECUTION_ATTEMPT_ID".to_owned(),
            attempt.execution_attempt_id.clone(),
        ),
        (
            "ATHENA_BLOCK_WORKER_COMPUTE_ENDPOINT_ID".to_owned(),
            compute_endpoint_id.to_owned(),
        ),
        (
            "ATHENA_BLOCK_WORKER_COMPUTE_ENDPOINT_BACKEND_ID".to_owned(),
            attempt.compute_endpoint_backend_id.clone(),
        ),
        (
            "ATHENA_BLOCK_WORKER_ID".to_owned(),
            format!("attempt-{}", attempt.execution_attempt_id.replace('-', "")),
        ),
        (
            "ATHENA_BLOCK_WORKER_VERSION".to_owned(),
            endpoint_version.to_owned(),
        ),
        (
            "ATHENA_BLOCK_WORKER_PROTOCOL_REVISION".to_owned(),
            (BlockWorkerProtocolRevision::ExactV18 as i32).to_string(),
        ),
    ]);
    for item in &assignment.environment {
        environment.insert(item.name.clone(), item.value.clone());
    }
    environment
}

// Honor explicit sensitivity as well as conventional credential names.
pub(super) fn diagnostic_secrets(assignment: &AttemptAssignment) -> Vec<String> {
    let mut secrets: Vec<String> = assignment
        .attempt
        .iter()
        .map(|attempt| attempt.dispatch_token.clone())
        .collect();
    secrets.extend(
        assignment
            .environment
            .iter()
            .filter(|item| {
                let name = item.name.to_ascii_lowercase();
                item.sensitive
                    || ["token", "secret", "password", "key", "credential"]
                        .iter()
                        .any(|part| name.contains(part))
            })
            .map(|item| item.value.clone()),
    );
    secrets
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_proto::runtime::endpoint::v1::AttemptFence;

    #[test]
    fn every_backend_uses_hosted_admission_with_only_workspace_placement_differing() {
        let assignment = AttemptAssignment {
            attempt: Some(AttemptFence {
                execution_attempt_id: "attempt-123".into(),
                dispatch_id: "dispatch".into(),
                dispatch_token: "capability".into(),
                compute_endpoint_backend_id: "backend".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut process = worker_environment(
            "https://hosted.example",
            "endpoint",
            "0.6.8",
            "/local/worktree",
            &assignment,
        );
        let mut container = worker_environment(
            "https://hosted.example",
            "endpoint",
            "0.6.8",
            "/athena/workspace",
            &assignment,
        );
        assert_eq!(
            process.remove(ATHENA_WORKSPACE_ENV).as_deref(),
            Some("/local/worktree")
        );
        assert_eq!(
            container.remove(ATHENA_WORKSPACE_ENV).as_deref(),
            Some("/athena/workspace")
        );
        assert_eq!(process, container);
        assert_eq!(
            process["ATHENA_BLOCK_WORKER_ENDPOINT"],
            "https://hosted.example"
        );
        assert_eq!(process["ATHENA_BLOCK_WORKER_ADMISSION_TOKEN"], "capability");
        assert_eq!(process["ATHENA_BLOCK_WORKER_DISPATCH_ID"], "dispatch");
        assert!(!process.contains_key("ATHENA_BLOCK_WORKER_CONNECTION_GENERATION"));
    }
}
