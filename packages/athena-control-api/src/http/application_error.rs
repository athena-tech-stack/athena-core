//! HTTP projection of the canonical application failure. Status overrides never change failure semantics.
use crate::application_error::ApplicationError;
#[cfg(test)]
use crate::application_error::{decode_protocol_failure, encode_protocol_failure};
#[cfg(test)]
use athena_core_control::Failure;
use athena_core_control::{FailureCertainty, FailureKind};
use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::Serialize;
impl ApplicationError {
    pub fn with_http_status(mut self, status: StatusCode) -> Self {
        self.http_status = Some(status);
        self
    }

    pub fn known_from_status(status: StatusCode, message: impl Into<String>) -> Self {
        Self::from_status_with_certainty(status, message, FailureCertainty::Known)
    }

    pub fn outcome_unknown_from_status(status: StatusCode, message: impl Into<String>) -> Self {
        Self::from_status_with_certainty(status, message, FailureCertainty::Unknown)
    }

    fn from_status_with_certainty(
        status: StatusCode,
        message: impl Into<String>,
        certainty: FailureCertainty,
    ) -> Self {
        let (kind, code) = match status {
            StatusCode::BAD_REQUEST
            | StatusCode::LENGTH_REQUIRED
            | StatusCode::METHOD_NOT_ALLOWED
            | StatusCode::RANGE_NOT_SATISFIABLE
            | StatusCode::UNPROCESSABLE_ENTITY
            | StatusCode::UNSUPPORTED_MEDIA_TYPE => {
                (FailureKind::InvalidArgument, "invalid_argument")
            }
            StatusCode::UNAUTHORIZED => (FailureKind::Unauthenticated, "unauthenticated"),
            StatusCode::FORBIDDEN => (FailureKind::PermissionDenied, "permission_denied"),
            StatusCode::NOT_FOUND => (FailureKind::NotFound, "not_found"),
            StatusCode::PAYLOAD_TOO_LARGE | StatusCode::TOO_MANY_REQUESTS => {
                (FailureKind::ResourceExhausted, "resource_exhausted")
            }
            StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::BAD_GATEWAY
            | StatusCode::GATEWAY_TIMEOUT => (FailureKind::Unavailable, "unavailable"),
            StatusCode::CONFLICT => (FailureKind::Conflict, "conflict"),
            StatusCode::GONE | StatusCode::PRECONDITION_FAILED => {
                (FailureKind::FailedPrecondition, "failed_precondition")
            }
            _ => (FailureKind::Internal, "internal"),
        };
        match certainty {
            FailureCertainty::Known => Self::known(kind, code, message),
            FailureCertainty::Unknown => Self::outcome_unknown(kind, code, message),
        }
        .retryable(kind == FailureKind::Unavailable)
        .with_http_status(status)
    }

    pub fn status(&self) -> StatusCode {
        self.http_status
            .unwrap_or_else(|| status_for_kind(self.failure.kind))
    }

    /// Serialize the canonical failure together with domain-owned diagnostics.
    /// The failure remains the only error envelope; typed diagnostics are
    /// adjacent fields and never redefine classification or message semantics.
    pub fn into_response_with<T>(self, details: T) -> Response
    where
        T: Serialize,
    {
        self.report_terminal_failure();
        let status = self.status();
        (
            status,
            Json(ApplicationFailureBody {
                error: self,
                details,
            }),
        )
            .into_response()
    }
}

fn status_for_kind(kind: FailureKind) -> StatusCode {
    match kind {
        FailureKind::InvalidArgument => StatusCode::BAD_REQUEST,
        FailureKind::Unauthenticated => StatusCode::UNAUTHORIZED,
        FailureKind::PermissionDenied => StatusCode::FORBIDDEN,
        FailureKind::NotFound => StatusCode::NOT_FOUND,
        FailureKind::Conflict | FailureKind::FailedPrecondition => StatusCode::CONFLICT,
        FailureKind::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
        FailureKind::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        FailureKind::Internal => StatusCode::INTERNAL_SERVER_ERROR,
    }
}
#[derive(Serialize)]
struct ApplicationFailureBody<T> {
    #[serde(flatten)]
    error: ApplicationError,
    #[serde(flatten)]
    details: T,
}

#[derive(Serialize)]
struct NoFailureDetails {}

impl IntoResponse for ApplicationError {
    fn into_response(self) -> Response {
        self.into_response_with(NoFailureDetails {})
    }
}

#[derive(schemars::JsonSchema)]
#[allow(dead_code)]
pub struct ApiErrorEnvelope {
    /// Machine-readable failure classification (e.g. `invalid_argument`, `unauthenticated`, `permission_denied`, `not_found`).
    code: String,
    /// Human-readable error message.
    detail: String,
    /// Whether retrying the request may succeed.
    retryable: bool,
}

impl aide::OperationOutput for ApplicationError {
    type Inner = ApiErrorEnvelope;

    fn operation_response(
        ctx: &mut aide::gen::GenContext,
        operation: &mut aide::openapi::Operation,
    ) -> Option<aide::openapi::Response> {
        Json::<ApiErrorEnvelope>::operation_response(ctx, operation)
    }

    fn inferred_responses(
        ctx: &mut aide::gen::GenContext,
        operation: &mut aide::openapi::Operation,
    ) -> Vec<(Option<u16>, aide::openapi::Response)> {
        if let Some(response) = Self::operation_response(ctx, operation) {
            vec![(None, response)]
        } else {
            Vec::new()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[tokio::test]
    async fn http_and_grpc_project_the_original_failure_without_reclassifying_it() {
        for certainty in [FailureCertainty::Known, FailureCertainty::Unknown] {
            for retryable in [false, true] {
                let failure = Failure {
                    kind: FailureKind::Conflict,
                    code: "operation_failed".to_owned(),
                    message: "exact diagnostic\nwith detail".to_owned(),
                    retryable,
                    certainty,
                };
                let invalid_certainty = match certainty {
                    FailureCertainty::Known => FailureCertainty::Unknown,
                    FailureCertainty::Unknown => FailureCertainty::Known,
                };
                let error = ApplicationError::from_protocol_failure(
                    encode_protocol_failure(failure.clone()),
                    invalid_certainty,
                )
                .with_http_status(StatusCode::GATEWAY_TIMEOUT);
                let grpc = crate::run_api::grpc_support::application_status(error.clone());
                assert_eq!(grpc.code(), tonic::Code::FailedPrecondition);
                let status = athena_proto::google::rpc::Status::decode(grpc.details()).unwrap();
                let detail = status
                    .details
                    .iter()
                    .find(|detail| {
                        detail.type_url == "type.googleapis.com/athena.common.v1.Failure"
                    })
                    .unwrap();
                let decoded =
                    athena_proto::common::v1::Failure::decode(detail.value.as_slice()).unwrap();
                assert_eq!(decode_protocol_failure(decoded).unwrap(), failure);

                let response = error.into_response_with(serde_json::json!({"run_id": "run-1"}));
                assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
                let bytes = axum::body::to_bytes(response.into_body(), 4096)
                    .await
                    .unwrap();
                let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(
                    body,
                    serde_json::json!({"failure": failure, "run_id": "run-1"})
                );
            }
        }
    }

    #[test]
    fn malformed_endpoint_failure_uses_the_operation_owners_certainty() {
        for certainty in [FailureCertainty::Known, FailureCertainty::Unknown] {
            let error = ApplicationError::from_protocol_failure(Default::default(), certainty);
            assert_eq!(error.failure.code, "invalid_failure_contract");
            assert_eq!(error.failure.certainty, certainty);
            assert!(!error.failure.retryable);
        }
    }

    #[test]
    fn status_mapping_requires_certainty_without_changing_retryability() {
        let known = ApplicationError::known_from_status(
            StatusCode::SERVICE_UNAVAILABLE,
            "temporarily unavailable",
        );
        let unknown = ApplicationError::outcome_unknown_from_status(
            StatusCode::SERVICE_UNAVAILABLE,
            "temporarily unavailable",
        );

        assert_eq!(known.failure.kind, unknown.failure.kind);
        assert_eq!(known.failure.code, unknown.failure.code);
        assert!(known.failure.retryable);
        assert!(unknown.failure.retryable);
        assert_eq!(known.failure.certainty, FailureCertainty::Known);
        assert_eq!(unknown.failure.certainty, FailureCertainty::Unknown);
    }

    #[tokio::test]
    async fn endpoint_dispatch_proof_survives_the_http_projection() {
        use crate::endpoint_transport::EndpointCommandRoundTripFailure;
        for (result, status, certainty) in [
            (
                EndpointCommandRoundTripFailure::NotPersisted("absent".into()),
                StatusCode::SERVICE_UNAVAILABLE,
                FailureCertainty::Known,
            ),
            (
                EndpointCommandRoundTripFailure::Indeterminate("ack lost".into()),
                StatusCode::SERVICE_UNAVAILABLE,
                FailureCertainty::Unknown,
            ),
            (
                EndpointCommandRoundTripFailure::TimedOut,
                StatusCode::GATEWAY_TIMEOUT,
                FailureCertainty::Unknown,
            ),
        ] {
            let error =
                crate::workspaces_control::endpoint_mutation_round_trip_failure_error(result);
            assert_eq!(error.failure.certainty, certainty);
            assert!(error.failure.retryable);
            let expected = serde_json::json!({"failure": error.failure});
            let response = error.into_response();
            assert_eq!(response.status(), status);
            let bytes = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
                expected
            );
        }
    }
}
