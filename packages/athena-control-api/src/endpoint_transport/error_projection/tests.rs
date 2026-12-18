use super::*;
use athena_core_control::FailureCertainty;
use athena_core_control_service::store::StoreConflictKind;
use athena_proto::{common::v1 as common_pb, google::rpc as rpc_pb};
use prost::Message;
use std::{borrow::Cow, error::Error};
use tonic::Code;

#[derive(Debug, thiserror::Error)]
#[error("opaque database diagnostic")]
struct DatabaseFailure(&'static str);

impl sqlx::error::DatabaseError for DatabaseFailure {
    fn message(&self) -> &str {
        "opaque database diagnostic"
    }
    fn code(&self) -> Option<Cow<'_, str>> {
        Some(Cow::Borrowed(self.0))
    }
    fn as_error(&self) -> &(dyn Error + Send + Sync + 'static) {
        self
    }
    fn as_error_mut(&mut self) -> &mut (dyn Error + Send + Sync + 'static) {
        self
    }
    fn into_error(self: Box<Self>) -> Box<dyn Error + Send + Sync + 'static> {
        self
    }
    fn kind(&self) -> sqlx::error::ErrorKind {
        sqlx::error::ErrorKind::Other
    }
}

fn database_failure(code: &'static str) -> StoreError {
    sqlx::Error::Database(Box::new(DatabaseFailure(code))).into()
}

fn failure(status: &Status) -> Failure {
    let envelope = rpc_pb::Status::decode(status.details()).expect("structured gRPC failure");
    assert_eq!(envelope.code, status.code() as i32);
    assert_eq!(envelope.message, status.message());
    let detail = envelope
        .details
        .iter()
        .find(|detail| detail.type_url == "type.googleapis.com/athena.common.v1.Failure")
        .expect("canonical Failure");
    crate::application_error::decode_protocol_failure(
        common_pb::Failure::decode(detail.value.as_slice()).unwrap(),
    )
    .unwrap()
}

#[test]
fn transaction_aborts_request_reconciliation_with_preserved_certainty() {
    for code in ["40P01", "40001", "55P03", "57014"] {
        // Durable storage operations may have committed earlier effects.
        let status = store_status(database_failure(code));
        assert_eq!(status.code(), Code::Unavailable);
        let projected = failure(&status);
        assert_eq!(projected.kind, FailureKind::Unavailable);
        assert_eq!(projected.code, "endpoint_transaction_interrupted");
        assert!(projected.retryable);
        assert_eq!(projected.certainty, FailureCertainty::Unknown);

        // Work claims carry the same metadata through ApplicationError; the
        // endpoint boundary must not erase the operation owner's certainty.
        for certainty in [FailureCertainty::Known, FailureCertainty::Unknown] {
            let error = ApplicationError::known_from_store_error(database_failure(code))
                .with_certainty(certainty);
            let status = application_status(error);
            assert_eq!(status.code(), Code::Unavailable);
            assert!(failure(&status).retryable);
            assert_eq!(failure(&status).certainty, certainty);
        }
    }
}

#[test]
fn pool_timeouts_request_reconciliation_with_preserved_certainty() {
    // Failure to acquire a later connection does not prove that the whole
    // operation had no effects. Reconnect must reconcile, not replay it.
    let status = store_status(sqlx::Error::PoolTimedOut);
    assert_eq!(status.code(), Code::Unavailable);
    let projected = failure(&status);
    assert_eq!(projected.kind, FailureKind::Unavailable);
    assert_eq!(projected.code, "endpoint_storage_unavailable");
    assert!(projected.retryable);
    assert_eq!(projected.certainty, FailureCertainty::Unknown);

    for certainty in [FailureCertainty::Known, FailureCertainty::Unknown] {
        let error = ApplicationError::known_from_store_error(sqlx::Error::PoolTimedOut.into())
            .with_certainty(certainty);
        assert!(!error.retryable_transaction);
        let status = application_status(error);
        assert_eq!(status.code(), Code::Unavailable);
        assert!(failure(&status).retryable);
        assert_eq!(failure(&status).certainty, certainty);
    }
}

#[test]
fn storage_connection_loss_requests_reconciliation_without_authorizing_transaction_replay() {
    let mut errors = vec![
        sqlx::Error::Io(std::io::Error::from(std::io::ErrorKind::ConnectionReset)).into(),
        sqlx::Error::PoolClosed.into(),
        sqlx::Error::WorkerCrashed.into(),
    ];
    errors.extend(["08006", "08007", "57P01", "57P03"].map(database_failure));
    for error in errors {
        assert!(is_transient_infrastructure_error(&error));
        assert!(!error.is_retryable_transaction_failure());
        let status = store_status(error);
        let projected = failure(&status);
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(projected.code, "endpoint_storage_unavailable");
        assert_eq!(projected.certainty, FailureCertainty::Unknown);
    }
}

#[test]
fn other_database_and_internal_errors_are_not_reconnect_directives() {
    for error in [
        database_failure("23505"),
        database_failure("XX000"),
        StoreError::Internal("deadlock detected; 40P01".to_owned()),
        StoreError::Internal("pool timed out while waiting for an open connection".to_owned()),
    ] {
        let status = store_status(error);
        assert_eq!(status.code(), Code::Internal);
        assert!(!failure(&status).retryable);
    }
}

#[test]
fn disconnected_session_projects_reconnect_with_known_outcome() {
    let status = store_status(StoreError::coded_conflict(
        StoreConflictKind::EndpointSessionDisconnected,
    ));
    let projected = failure(&status);
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(projected.kind, FailureKind::Unavailable);
    assert_eq!(
        projected.code,
        StoreConflictKind::EndpointSessionDisconnected.code()
    );
    assert!(projected.retryable);
    assert_eq!(projected.certainty, FailureCertainty::Known);
}

#[test]
fn fencing_and_validation_keep_their_typed_terminal_meaning() {
    let status = store_status(StoreError::coded_conflict(
        StoreConflictKind::EndpointSessionSuperseded,
    ));
    assert_eq!(status.code(), Code::Aborted);
    assert_eq!(
        failure(&status).code,
        StoreConflictKind::EndpointSessionSuperseded.code()
    );
    assert!(!failure(&status).retryable);
    assert_eq!(failure(&status).certainty, FailureCertainty::Known);

    for message in ["connection generation is stale", "deadlock detected; 40P01"] {
        let status = store_status(StoreError::Conflict(message.to_owned()));
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert!(!failure(&status).retryable);
    }
    let status = store_status(StoreError::Validation("invalid heartbeat".to_owned()));
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(!failure(&status).retryable);
}

#[test]
fn endpoint_recovery_policy_does_not_change_general_application_projection() {
    for error in [database_failure("40P01"), sqlx::Error::PoolTimedOut.into()] {
        let error = ApplicationError::known_from_store_error(error);
        let status = crate::run_api::grpc_support::application_status(error);
        assert_eq!(status.code(), Code::Internal);
        assert!(!failure(&status).retryable);
    }
}
