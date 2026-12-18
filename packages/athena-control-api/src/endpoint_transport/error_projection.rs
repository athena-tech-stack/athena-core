//! Failure projection for the reconnectable endpoint protocol.
//!
//! Transient storage interruption closes the stream with Unavailable.
//! Recovery belongs to the reconnect/reconciliation protocol, not statement
//! retries or replaying the whole operation here. Earlier effects may have
//! committed, so preserve the operation owner's outcome certainty.

use athena_core_control::{Failure, FailureKind};
use athena_core_control_service::store::{is_transient_infrastructure_error, StoreError};
use tonic::Status;

use crate::ApplicationError;

pub(crate) fn application_error(mut error: ApplicationError) -> ApplicationError {
    let recovery = if error.retryable_transaction {
        Some((
            "endpoint_transaction_interrupted",
            "Endpoint storage transaction was interrupted; reconnect and reconcile",
        ))
    } else if error.transient_storage_failure {
        Some((
            "endpoint_storage_unavailable",
            "Endpoint storage is temporarily unavailable; reconnect and reconcile",
        ))
    } else {
        None
    };
    if let Some((code, message)) = recovery {
        error.failure = Failure {
            kind: FailureKind::Unavailable,
            code: code.to_owned(),
            message: message.to_owned(),
            retryable: true,
            certainty: error.failure.certainty,
        };
    }
    error
}

pub(crate) fn application_status(error: ApplicationError) -> Status {
    crate::run_api::grpc_support::application_status(application_error(error))
}

pub(crate) fn store_status(error: impl Into<StoreError>) -> Status {
    application_status(ApplicationError::from_dispatched_store_mutation(
        error.into(),
    ))
}

#[track_caller]
pub(crate) fn store_status_for(operation: &'static str, error: impl Into<StoreError>) -> Status {
    let error = error.into();
    log_store_failure(operation, &error);
    store_status(error)
}

#[track_caller]
pub(crate) fn log_store_failure(operation: &'static str, error: &StoreError) {
    let sqlstate = match error {
        StoreError::Database(sqlx::Error::Database(database)) => database.code(),
        _ => None,
    };
    tracing::warn!(
        operation,
        source_file = std::panic::Location::caller().file(),
        source_line = std::panic::Location::caller().line(),
        sqlstate = sqlstate.as_deref(),
        pool_timed_out = matches!(error, StoreError::Database(sqlx::Error::PoolTimedOut)),
        retryable_transaction = error.is_retryable_transaction_failure(),
        transient_infrastructure = is_transient_infrastructure_error(error),
        error = %error,
        "endpoint store operation failed"
    );
}

#[cfg(test)]
mod tests;
