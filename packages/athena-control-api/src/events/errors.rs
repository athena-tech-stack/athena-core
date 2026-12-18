use crate::ApplicationError;

use athena_core_control_service::store::StoreError;
use axum::http::StatusCode;

pub(super) fn bad_request_error(message: impl Into<String>) -> ApplicationError {
    app_error(StatusCode::BAD_REQUEST, message)
}

pub(super) fn conflict_error(message: impl Into<String>) -> ApplicationError {
    app_error(StatusCode::CONFLICT, message)
}

pub(super) fn gone_error(message: impl Into<String>) -> ApplicationError {
    app_error(StatusCode::GONE, message)
}

pub(super) fn store_error(error: StoreError) -> ApplicationError {
    ApplicationError::known_from_store_error(error)
}

pub(super) fn app_error(status: StatusCode, message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(status, message)
}
