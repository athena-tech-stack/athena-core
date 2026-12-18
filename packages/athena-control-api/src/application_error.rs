use athena_core_control::{Failure, FailureCertainty, FailureKind};
use athena_core_control_service::store::{StoreConflictKind, StoreError};
use serde::Serialize;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FieldViolation {
    pub field: String,
    pub description: String,
}

/// Transport-neutral application failure plus domain-owned typed details.
/// Boundaries project this value; they never parse transport responses back
/// into it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, thiserror::Error)]
#[error("{message}", message = .failure.message)]
pub struct ApplicationError {
    pub failure: Failure,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub field_violations: Vec<FieldViolation>,
    #[serde(rename = "issues", skip_serializing_if = "Vec::is_empty")]
    pub readiness_issues: Vec<crate::run_api::launch::readiness::ReadinessIssue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub process_session_id: Option<Uuid>,
    // Optional HTTP projection metadata; native failure semantics remain in `failure`.
    #[serde(skip)]
    pub(crate) http_status: Option<axum::http::StatusCode>,
    /// Preserve database retry classification for an operation owner to restart
    /// its transaction or project recovery through its protocol. This metadata
    /// alone is not a client retry directive.
    #[serde(skip)]
    pub(crate) retryable_transaction: bool,
    /// Storage availability is a fact; the protocol owner decides recovery.
    /// This never authorizes replay of the surrounding operation.
    #[serde(skip)]
    pub(crate) transient_storage_failure: bool,
}

impl ApplicationError {
    /// Call only when an operation's failure leaves the application boundary.
    /// Constructing an error during a retry must not report a terminal failure.
    pub(crate) fn report_terminal_failure(&self) {
        if self.failure.kind == FailureKind::Internal {
            tracing::error!(
                code = %self.failure.code,
                certainty = ?self.failure.certainty,
                error = %self.failure.message,
                "application operation failed",
            );
        }
    }

    pub fn from_failure(failure: Failure) -> Self {
        Self {
            failure,
            field_violations: Vec::new(),
            readiness_issues: Vec::new(),
            process_session_id: None,
            http_status: None,
            retryable_transaction: false,
            transient_storage_failure: false,
        }
    }

    pub fn known(kind: FailureKind, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::from_failure(Failure::known(kind, code, message))
    }

    pub fn outcome_unknown(
        kind: FailureKind,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self::from_failure(Failure::outcome_unknown(kind, code, message))
    }

    // Valid producer failures pass through unchanged. Only a malformed payload
    // uses the operation owner's explicit certainty for the protocol error.
    pub(crate) fn from_protocol_failure(
        failure: athena_proto::common::v1::Failure,
        invalid_certainty: FailureCertainty,
    ) -> Self {
        match decode_protocol_failure(failure) {
            Ok(failure) => Self::from_failure(failure),
            Err(message) => {
                let message = format!("Endpoint returned an invalid Failure: {message}");
                match invalid_certainty {
                    FailureCertainty::Known => {
                        Self::known(FailureKind::Internal, "invalid_failure_contract", message)
                    }
                    FailureCertainty::Unknown => Self::outcome_unknown(
                        FailureKind::Internal,
                        "invalid_failure_contract",
                        message,
                    ),
                }
            }
        }
    }

    pub(crate) fn with_certainty(mut self, certainty: FailureCertainty) -> Self {
        self.failure.certainty = certainty;
        self
    }

    pub(crate) fn with_process_session_id(mut self, process_session_id: Uuid) -> Self {
        self.process_session_id = Some(process_session_id);
        self
    }

    pub(crate) fn with_readiness_issues(
        mut self,
        issues: Vec<crate::run_api::launch::readiness::ReadinessIssue>,
    ) -> Self {
        self.readiness_issues = issues;
        self
    }

    pub fn known_invalid(
        code: impl Into<String>,
        field: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        let message = message.into();
        Self {
            failure: Failure::known(FailureKind::InvalidArgument, code, message.clone()),
            field_violations: vec![FieldViolation {
                field: field.into(),
                description: message,
            }],
            readiness_issues: Vec::new(),
            process_session_id: None,
            http_status: None,
            retryable_transaction: false,
            transient_storage_failure: false,
        }
    }

    pub fn known_unauthenticated(message: impl Into<String>) -> Self {
        Self::known(FailureKind::Unauthenticated, "unauthenticated", message)
    }

    pub fn known_forbidden(message: impl Into<String>) -> Self {
        Self::known(FailureKind::PermissionDenied, "permission_denied", message)
    }

    pub fn known_not_found(entity: &'static str, id: Uuid) -> Self {
        Self::known(
            FailureKind::NotFound,
            "not_found",
            format!("{entity} {id} was not found"),
        )
    }

    pub fn known_missing(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::known(FailureKind::NotFound, code, message)
    }

    pub fn known_conflict(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::known(FailureKind::Conflict, code, message)
    }

    pub fn known_failed_precondition(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::known(FailureKind::FailedPrecondition, code, message)
    }

    pub fn known_resource_exhausted(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::known(FailureKind::ResourceExhausted, code, message)
    }

    pub fn known_unavailable(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::known(FailureKind::Unavailable, code, message).retryable(true)
    }

    pub fn known_internal(message: impl Into<String>) -> Self {
        Self::known(FailureKind::Internal, "internal", message)
    }

    pub fn retryable(mut self, retryable: bool) -> Self {
        self.failure.retryable = retryable;
        self
    }
}

pub(crate) fn decode_protocol_failure(
    failure: athena_proto::common::v1::Failure,
) -> Result<Failure, &'static str> {
    use athena_proto::common::v1::{FailureCertainty as ProtoCertainty, FailureKind as ProtoKind};

    let kind = match ProtoKind::try_from(failure.kind).ok() {
        Some(ProtoKind::InvalidArgument) => FailureKind::InvalidArgument,
        Some(ProtoKind::Unauthenticated) => FailureKind::Unauthenticated,
        Some(ProtoKind::PermissionDenied) => FailureKind::PermissionDenied,
        Some(ProtoKind::NotFound) => FailureKind::NotFound,
        Some(ProtoKind::Conflict) => FailureKind::Conflict,
        Some(ProtoKind::FailedPrecondition) => FailureKind::FailedPrecondition,
        Some(ProtoKind::ResourceExhausted) => FailureKind::ResourceExhausted,
        Some(ProtoKind::Unavailable) => FailureKind::Unavailable,
        Some(ProtoKind::Internal) => FailureKind::Internal,
        Some(ProtoKind::Unspecified) | None => return Err("failure kind is invalid"),
    };
    let certainty = match ProtoCertainty::try_from(failure.certainty).ok() {
        Some(ProtoCertainty::Known) => FailureCertainty::Known,
        Some(ProtoCertainty::Unknown) => FailureCertainty::Unknown,
        Some(ProtoCertainty::Unspecified) | None => return Err("failure certainty is invalid"),
    };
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

pub(crate) fn encode_protocol_failure(failure: Failure) -> athena_proto::common::v1::Failure {
    use athena_proto::common::v1::{FailureCertainty as ProtoCertainty, FailureKind as ProtoKind};

    let kind = match failure.kind {
        FailureKind::InvalidArgument => ProtoKind::InvalidArgument,
        FailureKind::Unauthenticated => ProtoKind::Unauthenticated,
        FailureKind::PermissionDenied => ProtoKind::PermissionDenied,
        FailureKind::NotFound => ProtoKind::NotFound,
        FailureKind::Conflict => ProtoKind::Conflict,
        FailureKind::FailedPrecondition => ProtoKind::FailedPrecondition,
        FailureKind::ResourceExhausted => ProtoKind::ResourceExhausted,
        FailureKind::Unavailable => ProtoKind::Unavailable,
        FailureKind::Internal => ProtoKind::Internal,
    } as i32;
    let certainty = match failure.certainty {
        FailureCertainty::Known => ProtoCertainty::Known,
        FailureCertainty::Unknown => ProtoCertainty::Unknown,
    } as i32;
    athena_proto::common::v1::Failure {
        code: failure.code,
        message: failure.message,
        retryable: failure.retryable,
        kind,
        certainty,
    }
}

impl ApplicationError {
    pub fn known_from_store_error(error: StoreError) -> Self {
        Self::from_store_error_with_certainty(error, FailureCertainty::Known)
    }

    pub fn outcome_unknown_from_store_error(error: StoreError) -> Self {
        Self::from_store_error_with_certainty(error, FailureCertainty::Unknown)
    }

    pub fn from_dispatched_store_mutation(error: StoreError) -> Self {
        if matches!(&error, StoreError::Database(_) | StoreError::Internal(_)) {
            Self::outcome_unknown_from_store_error(error)
        } else {
            Self::known_from_store_error(error)
        }
    }

    pub fn from_store_error_with_certainty(error: StoreError, certainty: FailureCertainty) -> Self {
        let retryable_transaction = error.is_retryable_transaction_failure();
        let transient_storage_failure =
            athena_core_control_service::store::is_transient_infrastructure_error(&error);
        let mut error = Self::known_store_error(error);
        error.retryable_transaction = retryable_transaction;
        error.transient_storage_failure = transient_storage_failure;
        match certainty {
            FailureCertainty::Known => error,
            FailureCertainty::Unknown => error.with_certainty(FailureCertainty::Unknown),
        }
    }

    fn known_store_error(error: StoreError) -> Self {
        if let Some(kind) = error.conflict_kind() {
            return match kind {
                StoreConflictKind::EndpointSessionDisconnected => Self::known_unavailable(
                    kind.code(),
                    "Endpoint transport session is disconnected; reconnect and reconcile",
                ),
                StoreConflictKind::EndpointSessionSuperseded => Self::known_conflict(
                    kind.code(),
                    "Endpoint transport session was superseded",
                ),
                StoreConflictKind::IdempotencyConflict => Self::known_conflict(
                    kind.code(),
                    "The idempotency key was already used by a different principal or for a different request",
                ),
                StoreConflictKind::RunLaunchDeleted => Self::known_missing(
                    kind.code(),
                    "The Run created by this idempotency key was deleted",
                ),
                StoreConflictKind::RunPreparationLeaseLost => Self::known_conflict(
                    kind.code(),
                    "Publish-and-Run preparation ownership moved to another server",
                ),
                StoreConflictKind::RunPolicyEvaluationPending => Self::known_unavailable(
                    kind.code(),
                    "Run policy evaluation has not caught up to the event journal",
                ),
                StoreConflictKind::RunNotRunning => Self::known_failed_precondition(
                    kind.code(), "Run must be running to admit node execution",
                ),
                StoreConflictKind::NodeHeld => Self::known_failed_precondition(
                    kind.code(), "Node execution is held",
                ),
                StoreConflictKind::ChildRunAncestryInvalid => Self::known_failed_precondition(
                    kind.code(),
                    "The parent Run has incomplete or cyclic launch ancestry",
                ),
                StoreConflictKind::MemoryAccessDisabled => {
                    Self::known_failed_precondition(kind.code(), "Memory access disabled")
                }
                StoreConflictKind::AttachmentSelectionChanged => Self::known_conflict(
                    kind.code(), "Attachment selection changed before mutation",
                ),
                StoreConflictKind::AttachmentMutationBusy => Self::known_conflict(
                    kind.code(),
                    "Another operation is using this checkout. Wait for it to finish, then retry.",
                ),
                StoreConflictKind::AgentClosed => {
                    Self::known_failed_precondition(kind.code(), "Agent is closed")
                }
            };
        }
        match error {
            StoreError::CredentialDecryption => Self::known_internal("Failed to decrypt secrets"),
            StoreError::NotFound { entity, id } => Self::known_not_found(entity, id),
            StoreError::Validation(message) => {
                Self::known(FailureKind::InvalidArgument, "validation", message)
            }
            StoreError::Conflict(message) => Self::known_conflict("conflict", message),
            error @ (StoreError::RunSchedulerLeaseLost
            | StoreError::TranscriptRuntimeClaimLost
            | StoreError::TurnModelSnapshotChanged) => {
                Self::known_conflict("conflict", error.to_string())
            }
            StoreError::Forbidden(message) => Self::known_forbidden(message),
            StoreError::LimitExceeded {
                resource,
                scope,
                limit,
            } => Self::known_resource_exhausted(
                "limit_exceeded",
                format!("{resource} limit exceeded for {scope} ({limit})"),
            ),
            StoreError::InterruptPending => {
                Self::known_failed_precondition("interrupt_pending", "session interrupt is pending")
            }
            StoreError::Internal(message) => Self::known_internal(message),
            StoreError::Database(error) => {
                tracing::debug!(%error, "public resource application store attempt failed");
                Self::known_internal("Service storage operation failed")
            }
        }
    }
}

#[cfg(test)]
mod reporting_tests {
    use super::*;
    use axum::response::IntoResponse;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    use tracing_subscriber::{layer::Context, prelude::*, Layer};

    struct Errors(Arc<AtomicUsize>);
    impl<S: tracing::Subscriber> Layer<S> for Errors {
        fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
            if *event.metadata().level() == tracing::Level::ERROR {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    #[tokio::test]
    async fn attempts_are_not_reported_as_terminal_failures() {
        let errors = Arc::new(AtomicUsize::new(0));
        let subscriber = tracing_subscriber::registry().with(Errors(errors.clone()));
        let _guard = tracing::subscriber::set_default(subscriber);
        let error =
            ApplicationError::known_from_store_error(StoreError::Database(sqlx::Error::PoolClosed));
        assert_eq!(errors.load(Ordering::SeqCst), 0);
        let _response = error.into_response();
        assert_eq!(errors.load(Ordering::SeqCst), 1);

        errors.store(0, Ordering::SeqCst);
        let mut attempts = 0;
        let recovered = athena_core_control_service::store::read_snapshot::retry_read_snapshot(
            || {
                attempts += 1;
                std::future::ready(if attempts < 3 {
                    Err(ApplicationError::known_internal("transient attempt"))
                } else {
                    Ok(())
                })
            },
            |_| true,
        )
        .await;
        assert!(recovered.is_ok());
        assert_eq!(attempts, 3);
        assert_eq!(errors.load(Ordering::SeqCst), 0);

        let exhausted: Result<(), ApplicationError> =
            athena_core_control_service::store::read_snapshot::retry_read_snapshot(
                || std::future::ready(Err(ApplicationError::known_internal("transient attempt"))),
                |_| true,
            )
            .await;
        assert_eq!(errors.load(Ordering::SeqCst), 0);
        let _status = crate::run_api::grpc_support::application_status(exhausted.unwrap_err());
        assert_eq!(errors.load(Ordering::SeqCst), 1);
    }
}
