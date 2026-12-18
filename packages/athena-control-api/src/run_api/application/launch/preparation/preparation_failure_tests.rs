use super::*;
use axum::http::StatusCode;
use axum::response::IntoResponse;

#[test]
fn launch_certainty_distinguishes_rejection_from_unresolved_admission() {
    use athena_core_control::FailureCertainty;

    for error in [
        StoreError::Validation("invalid launch".to_string()),
        StoreError::Forbidden("launch is forbidden".to_string()),
        StoreError::Conflict("launch key has different inputs".to_string()),
        StoreError::LimitExceeded {
            resource: "runs",
            scope: "team",
            limit: 1,
        },
    ] {
        let error = crate::run_api::launch_admission_error(error);
        assert_eq!(error.failure.certainty, FailureCertainty::Known);
    }
    for error in [
        StoreError::Database(sqlx::Error::PoolTimedOut),
        StoreError::Internal("lost commit response".to_string()),
    ] {
        let error = crate::run_api::launch_admission_error(error);
        assert_eq!(error.failure.certainty, FailureCertainty::Unknown);
        assert!(!error.failure.retryable);
    }

    let original = ApplicationError::known_conflict("projection_failed", "exact detail")
        .with_http_status(StatusCode::BAD_GATEWAY);
    let response = unresolved_launch_error(original.clone());
    let mut expected = original.failure;
    expected.certainty = FailureCertainty::Unknown;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(response.failure, expected);
}

#[tokio::test]
async fn preparation_persistence_and_http_preserve_the_endpoint_failure() {
    use athena_core_control::{Failure, FailureCertainty, FailureKind};
    for certainty in [FailureCertainty::Known, FailureCertainty::Unknown] {
        for retryable in [false, true] {
            let failure = Failure {
                kind: FailureKind::FailedPrecondition,
                code: "git_commit_failed".to_owned(),
                message: "index.lock already exists".to_owned(),
                retryable,
                certainty,
            };
            let protocol = crate::application_error::encode_protocol_failure(failure.clone());
            let error = ApplicationError::from_protocol_failure(
                protocol,
                athena_core_control::FailureCertainty::Unknown,
            )
            .with_http_status(StatusCode::GATEWAY_TIMEOUT);
            let persisted = error.failure.clone();
            let response = error.into_response();
            assert_eq!(persisted, failure);
            assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
            let bytes = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body, json!({"failure": failure}));
        }
    }
}

#[tokio::test]
async fn preparation_failure_preserves_the_response_and_its_exact_detail() {
    let response = ApplicationError::known_conflict(
        "conflict",
        "index.lock already exists [code: git_commit_stage_failed; retryable: no]".to_owned(),
    );
    let persisted = response.failure.clone();
    let response = response.into_response();

    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(
        persisted,
        athena_core_control::Failure::known(
            athena_core_control::FailureKind::Conflict,
            "conflict",
            "index.lock already exists [code: git_commit_stage_failed; retryable: no]",
        )
    );
    let bytes = axum::body::to_bytes(response.into_body(), 256 * 1024)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap(),
        json!({
            "failure": {
                "kind": "conflict",
                "code": "conflict",
                "message": "index.lock already exists [code: git_commit_stage_failed; retryable: no]",
                "retryable": false,
                "certainty": "known"
            }
        })
    );
}
