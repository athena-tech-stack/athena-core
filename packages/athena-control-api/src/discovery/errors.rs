use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DiscoveryRefreshFailure {
    pub failure: athena_core_control::Failure,
}

impl DiscoveryRefreshFailure {
    pub(crate) fn materialization_changed() -> Self {
        Self {
            failure: athena_core_control::Failure::known(
                athena_core_control::FailureKind::Conflict,
                "materialization_changed",
                "Attachment materialization changed while discovery was running.",
            )
            .retryable(true),
        }
    }

    pub(crate) fn invalid_response(detail: impl Into<String>) -> Self {
        Self {
            failure: athena_core_control::Failure::known(
                athena_core_control::FailureKind::Internal,
                "scanner_runtime_error",
                detail,
            ),
        }
    }
}

pub(super) fn route_error(status: StatusCode, detail: &str) -> ApplicationError {
    ApplicationError::known_from_status(status, detail)
}

#[derive(Debug)]
pub(crate) struct AttachmentDiscoveryError {
    pub application: ApplicationError,
}

impl AttachmentDiscoveryError {
    pub(super) fn route(status: StatusCode, detail: impl Into<String>) -> Self {
        Self {
            application: ApplicationError::known_from_status(status, detail),
        }
    }

    pub(super) fn refresh(error: DiscoveryRefreshFailure) -> Self {
        Self {
            application: ApplicationError::from_failure(error.failure),
        }
    }

    pub(super) fn store(error: StoreError) -> Self {
        match error {
            StoreError::InterruptPending => Self::interrupted(),
            error => Self {
                application: ApplicationError::from_dispatched_store_mutation(error),
            },
        }
    }

    pub(super) fn interrupted() -> Self {
        Self {
            application: crate::tool_application::interrupted_error(),
        }
    }

    pub(super) fn into_application_error(self) -> ApplicationError {
        self.application
    }
}
