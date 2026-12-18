use athena_core_control::{Failure, FailureCertainty, FailureKind};

#[derive(Debug, Clone, thiserror::Error)]
#[error("{code}: {message}")]
pub struct EndpointApplicationError {
    pub kind: FailureKind,
    pub code: String,
    pub message: String,
    pub retryable: bool,
    pub certainty: FailureCertainty,
    pub grpc_code: Option<tonic::Code>,
}

impl From<EndpointApplicationError> for Failure {
    fn from(error: EndpointApplicationError) -> Self {
        Self {
            kind: error.kind,
            code: error.code.trim().to_owned(),
            message: error.message.trim().to_owned(),
            retryable: error.retryable,
            certainty: error.certainty,
        }
    }
}

impl From<Failure> for EndpointApplicationError {
    fn from(failure: Failure) -> Self {
        Self {
            kind: failure.kind,
            code: failure.code,
            message: failure.message,
            retryable: failure.retryable,
            certainty: failure.certainty,
            grpc_code: None,
        }
    }
}

impl EndpointApplicationError {
    pub(crate) fn known(
        kind: FailureKind,
        code: impl Into<String>,
        message: impl Into<String>,
        retryable: bool,
    ) -> Self {
        Self {
            kind,
            code: code.into(),
            message: message.into(),
            retryable,
            certainty: FailureCertainty::Known,
            grpc_code: None,
        }
    }

    pub(crate) fn outcome_unknown(
        kind: FailureKind,
        code: impl Into<String>,
        message: impl Into<String>,
        retryable: bool,
    ) -> Self {
        Self {
            certainty: FailureCertainty::Unknown,
            ..Self::known(kind, code, message, retryable)
        }
    }

    pub(crate) fn known_invalid_argument(
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self::known(FailureKind::InvalidArgument, code, message, false)
    }

    pub(crate) fn known_not_found(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::known(FailureKind::NotFound, code, message, false)
    }

    pub(crate) fn known_conflict(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::known(FailureKind::Conflict, code, message, false)
    }

    pub(crate) fn known_permission_denied(
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self::known(FailureKind::PermissionDenied, code, message, false)
    }

    pub(crate) fn known_failed_precondition(
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self::known(FailureKind::FailedPrecondition, code, message, false)
    }

    pub(crate) fn known_unavailable(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::known(FailureKind::Unavailable, code, message, true)
    }

    pub(crate) fn known_resource_exhausted(
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self::known(FailureKind::ResourceExhausted, code, message, false)
    }

    pub(crate) fn known_internal(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::known(FailureKind::Internal, code, message, false)
    }

    pub(crate) fn with_certainty(mut self, certainty: FailureCertainty) -> Self {
        self.certainty = certainty;
        self
    }
}
