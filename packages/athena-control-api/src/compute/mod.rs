//! Unified compute control surface.
//!
//! Pools are placement destinations, identities are optional durable
//! enrollment principals, and endpoints are the actual daemon/runner
//! processes. Human enrollment creates an endpoint directly; headless
//! enrollment exchanges a compute-identity token for endpoint credentials.

mod enrollment;
mod management;
mod payload;
pub(crate) mod poll;
pub(crate) mod pools;
mod summary;

pub use enrollment::enrollment_routes;
pub use management::management_routes;
pub(crate) use management::{
    create_identity_for_user, list_identities_for_user, revoke_identity_for_user,
    rotate_identity_token_for_user,
};
pub(crate) use payload::endpoint_payload;
pub(crate) use poll::{claim_compute_endpoint_work, ClaimedAttemptAction, ClaimedComputeWork};
pub(crate) use summary::{compute_inspection_for_user, compute_summary_for_user};
pub use summary::{public_summary_api_routes, summary_routes};

pub const MODULE_OWNER: &str =
    "compute pools, enrollment identities, endpoint lifecycle, and runtime protocol";

fn empty_object() -> serde_json::Value {
    serde_json::json!({})
}

fn normalized_name(name: &str, noun: &str) -> Result<String, crate::ApplicationError> {
    let name = name.trim();
    if name.is_empty() || name.chars().count() > 255 {
        return Err(crate::ApplicationError::known_from_status(
            axum::http::StatusCode::BAD_REQUEST,
            format!("{noun} name must contain 1 to 255 characters"),
        ));
    }
    Ok(name.to_owned())
}
