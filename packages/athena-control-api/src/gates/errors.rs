use crate::ApplicationError;

use athena_core_control_service::store::StoreError;
use axum::http::StatusCode;

pub(super) fn bad_request_error(message: impl Into<String>) -> ApplicationError {
    app_error(StatusCode::BAD_REQUEST, message)
}

pub(super) fn sql_error_response(error: sqlx::Error) -> ApplicationError {
    app_error(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
}

pub(super) fn store_error(error: StoreError) -> ApplicationError {
    ApplicationError::known_from_store_error(error)
}

pub(super) fn app_error(status: StatusCode, message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(status, message)
}
