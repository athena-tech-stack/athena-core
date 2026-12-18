//! Shared model-tool adapters over Athena application services.
//!
//! Managed turns and external clients supply their authorized context here.
//! This layer owns neither model turns nor transport sessions. Resource services
//! remain responsible for authorization, concurrency, and durable outcomes.

mod compute_identity;
mod compute_pool;
mod context;
pub(crate) mod execution;
mod external;
mod inspectors;
mod lab_roles;
mod labs;
mod reference_links;
pub(crate) mod repos;
pub(crate) use execution::{ToolApplication, ToolPrincipal};
pub(crate) use external::ExternalToolCaller;
pub(crate) mod models;
pub(crate) mod operations;
pub(crate) mod sessions;
pub(crate) mod skills;

#[cfg(test)]
mod note_tests;

pub(crate) fn decode<T: serde::de::DeserializeOwned>(
    value: &serde_json::Value,
) -> Result<T, crate::ApplicationError> {
    serde_json::from_value(value.clone()).map_err(|error| {
        crate::ApplicationError::known(
            athena_core_control::FailureKind::InvalidArgument,
            "invalid_tool_input",
            error.to_string(),
        )
    })
}

pub(crate) fn project<T: serde::Serialize>(
    value: T,
) -> Result<serde_json::Value, crate::ApplicationError> {
    serde_json::to_value(value)
        .map_err(|error| crate::ApplicationError::known_internal(error.to_string()))
}

use crate::ApplicationError;
use athena_core_control::FailureKind;
use tokio_util::sync::CancellationToken;

pub(crate) fn interrupted_error() -> ApplicationError {
    ApplicationError::known(
        FailureKind::Unavailable,
        "session_tool_interrupted",
        "Session tool execution was interrupted.",
    )
}

pub(crate) fn require_not_cancelled(
    cancellation: &CancellationToken,
) -> Result<(), ApplicationError> {
    if cancellation.is_cancelled() {
        Err(interrupted_error())
    } else {
        Ok(())
    }
}
