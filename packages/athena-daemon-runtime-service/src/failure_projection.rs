use athena_core_control::{Failure, FailureCertainty, FailureKind};
use athena_proto::common::v1 as pb;
use athena_proto::runtime::endpoint::v1::AttemptFailed;

use crate::endpoint_runtime::EndpointApplicationError;

pub(crate) fn encode_failure(failure: Failure) -> pb::Failure {
    pb::Failure {
        code: failure.code,
        message: failure.message,
        retryable: failure.retryable,
        kind: encode_kind(failure.kind),
        certainty: encode_certainty(failure.certainty),
    }
}

pub(crate) fn endpoint_application_failure(error: EndpointApplicationError) -> pb::Failure {
    encode_failure(error.into())
}

pub(crate) fn materializer_failure_message(
    error: EndpointApplicationError,
    secrets: &[String],
) -> String {
    let mut failure = Failure::from(error);
    // Bound the message before encoding, leaving room for JSON escaping within
    // Kubernetes' 4 KiB termination-message limit. Never truncate serialized JSON.
    failure.message = crate::attempt_diagnostics::safe_text(&failure.message, secrets, 512)
        .trim()
        .to_owned();
    serde_json::to_string(&failure).expect("Failure serializes to JSON")
}

pub(crate) fn attempt_application_failure(error: EndpointApplicationError) -> AttemptFailed {
    AttemptFailed {
        failure: Some(endpoint_application_failure(error)),
        traceback: String::new(),
        event_delivery_diagnostic: None,
    }
}

#[cfg(test)]
pub(crate) fn known_attempt_failure(
    kind: FailureKind,
    code: impl Into<String>,
    message: impl Into<String>,
    retryable: bool,
) -> AttemptFailed {
    AttemptFailed {
        failure: Some(known_failure(kind, code, message, retryable)),
        traceback: String::new(),
        event_delivery_diagnostic: None,
    }
}

pub(crate) fn known_failure(
    kind: FailureKind,
    code: impl Into<String>,
    message: impl Into<String>,
    retryable: bool,
) -> pb::Failure {
    let code = code.into();
    let message = message.into();
    encode_failure(Failure::known(kind, code.trim(), message.trim()).retryable(retryable))
}

pub(crate) fn decode_failure(failure: pb::Failure) -> Result<Failure, &'static str> {
    let kind = decode_kind(failure.kind).ok_or("failure kind is invalid")?;
    let certainty = decode_certainty(failure.certainty).ok_or("failure certainty is invalid")?;
    let failure = Failure {
        kind,
        code: failure.code,
        message: failure.message,
        retryable: failure.retryable,
        certainty,
    };
    failure.validate()?;
    Ok(failure)
}

fn encode_kind(kind: FailureKind) -> i32 {
    (match kind {
        FailureKind::InvalidArgument => pb::FailureKind::InvalidArgument,
        FailureKind::Unauthenticated => pb::FailureKind::Unauthenticated,
        FailureKind::PermissionDenied => pb::FailureKind::PermissionDenied,
        FailureKind::NotFound => pb::FailureKind::NotFound,
        FailureKind::Conflict => pb::FailureKind::Conflict,
        FailureKind::FailedPrecondition => pb::FailureKind::FailedPrecondition,
        FailureKind::ResourceExhausted => pb::FailureKind::ResourceExhausted,
        FailureKind::Unavailable => pb::FailureKind::Unavailable,
        FailureKind::Internal => pb::FailureKind::Internal,
    }) as i32
}

fn decode_kind(kind: i32) -> Option<FailureKind> {
    match pb::FailureKind::try_from(kind).ok()? {
        pb::FailureKind::Unspecified => None,
        pb::FailureKind::InvalidArgument => Some(FailureKind::InvalidArgument),
        pb::FailureKind::Unauthenticated => Some(FailureKind::Unauthenticated),
        pb::FailureKind::PermissionDenied => Some(FailureKind::PermissionDenied),
        pb::FailureKind::NotFound => Some(FailureKind::NotFound),
        pb::FailureKind::Conflict => Some(FailureKind::Conflict),
        pb::FailureKind::FailedPrecondition => Some(FailureKind::FailedPrecondition),
        pb::FailureKind::ResourceExhausted => Some(FailureKind::ResourceExhausted),
        pb::FailureKind::Unavailable => Some(FailureKind::Unavailable),
        pb::FailureKind::Internal => Some(FailureKind::Internal),
    }
}

fn encode_certainty(certainty: FailureCertainty) -> i32 {
    (match certainty {
        FailureCertainty::Known => pb::FailureCertainty::Known,
        FailureCertainty::Unknown => pb::FailureCertainty::Unknown,
    }) as i32
}

fn decode_certainty(certainty: i32) -> Option<FailureCertainty> {
    match pb::FailureCertainty::try_from(certainty).ok()? {
        pb::FailureCertainty::Unspecified => None,
        pb::FailureCertainty::Known => Some(FailureCertainty::Known),
        pb::FailureCertainty::Unknown => Some(FailureCertainty::Unknown),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failure_round_trip_preserves_every_field() {
        let expected =
            Failure::outcome_unknown(FailureKind::Unavailable, "upstream_timeout", "timed out")
                .retryable(true);
        let actual = decode_failure(encode_failure(expected.clone())).unwrap();
        assert_eq!(actual, expected);
    }

    #[test]
    fn materializer_record_redacts_and_bounds_the_message_without_truncating_json() {
        let url = "https://storage.example/bundle?signature=private-value".to_owned();
        for message in [
            format!("connection failed for {url}: token=hidden-value"),
            format!("{} {url}: token=hidden-value", "界\u{0001}".repeat(4096)),
            "\u{0001}".repeat(4096),
        ] {
            let error =
                EndpointApplicationError::known_unavailable("code_bundle_download_failed", message)
                    .with_certainty(FailureCertainty::Unknown);
            let encoded = materializer_failure_message(error, std::slice::from_ref(&url));
            assert!(encoded.len() <= 4096);
            assert!(!encoded.contains("private-value"));
            assert!(!encoded.contains("hidden-value"));
            let failure: Failure = serde_json::from_str(&encoded).unwrap();
            failure.validate().unwrap();
            assert_eq!(failure.kind, FailureKind::Unavailable);
            assert_eq!(failure.code, "code_bundle_download_failed");
            assert_eq!(failure.certainty, FailureCertainty::Unknown);
            assert!(failure.retryable);
        }
    }

    #[test]
    fn endpoint_failure_projection_preserves_application_owned_kind_and_diagnostics() {
        let error = EndpointApplicationError {
            kind: FailureKind::Internal,
            code: "\u{2003}backend_command_failed\t".into(),
            message: "\n  docker failed:\n  diagnostic detail\u{3000}".into(),
            retryable: true,
            certainty: FailureCertainty::Unknown,
            grpc_code: Some(tonic::Code::ResourceExhausted),
        };
        let failure = decode_failure(endpoint_application_failure(error.clone())).unwrap();
        assert_eq!(failure.code, "backend_command_failed");
        assert_eq!(failure.message, "docker failed:\n  diagnostic detail");
        assert_eq!(failure.kind, FailureKind::Internal);
        assert_eq!(failure.certainty, FailureCertainty::Unknown);
        assert!(failure.retryable);
        assert_eq!(
            decode_failure(attempt_application_failure(error).failure.unwrap()).unwrap(),
            failure
        );
        let known = decode_failure(known_failure(
            FailureKind::Internal,
            "worker_failed",
            "\nworker failed\n",
            false,
        ))
        .unwrap();
        assert_eq!(known.message, "worker failed");
    }
}
