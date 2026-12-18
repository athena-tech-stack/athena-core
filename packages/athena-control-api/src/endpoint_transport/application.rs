//! Native application helpers for typed endpoint commands.
//!
//! These helpers resolve server-owned placement fences and encode the few
//! recursive application documents that intentionally use `EncodedValue`.
//! They do not interpret command kinds or translate a generic JSON protocol.

use athena_proto::codecs::JSON_MEDIA_TYPE;
use athena_proto::runtime::endpoint::v1::MaterializationFence;
use athena_proto::value::v1::{encoded_value, EncodedValue};
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

pub(crate) use athena_proto::codecs::REPOSITORY_TOOL_DOCUMENT as REPOSITORY_TOOL_DOCUMENT_CODEC;

#[derive(Debug, thiserror::Error)]
pub(crate) enum EndpointApplicationError {
    #[error("endpoint application value is invalid: {0}")]
    Invalid(String),
    #[error("endpoint materialization fence could not be resolved: {0}")]
    Fence(String),
    #[error("endpoint application storage failed: {0}")]
    Store(#[from] sqlx::Error),
}

pub(crate) async fn resolve_materialization_fence(
    pool: &PgPool,
    compute_endpoint_id: Uuid,
    workspace_id: Uuid,
    authoring_context_id: Option<Uuid>,
    expected_branch_name: Option<&str>,
) -> Result<MaterializationFence, EndpointApplicationError> {
    let row = sqlx::query!(
        "SELECT binding.id, binding.authoring_context_id, context.branch_name \
         FROM context_materialization_bindings binding \
         JOIN authoring_contexts context ON context.id = binding.authoring_context_id \
         WHERE binding.compute_endpoint_id = $1 AND binding.workspace_id = $2 \
           AND binding.binding_state = 'active' AND binding.released_at IS NULL \
           AND ($3::uuid IS NULL OR binding.authoring_context_id = $3) \
         ORDER BY CASE WHEN binding.binding_kind = 'repository_root' THEN 0 ELSE 1 END, \
                  binding.bound_at DESC, binding.id \
         LIMIT 1",
        compute_endpoint_id,
        workspace_id,
        authoring_context_id
    )
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| {
        EndpointApplicationError::Fence(format!(
            "endpoint {compute_endpoint_id} has no active binding for workspace {workspace_id}"
        ))
    })?;
    let branch_name = canonical_materialization_branch(row.branch_name, expected_branch_name)?;
    Ok(MaterializationFence {
        workspace_id: workspace_id.to_string(),
        authoring_context_id: row.authoring_context_id.to_string(),
        context_materialization_binding_id: row.id.to_string(),
        branch_name,
    })
}

fn canonical_materialization_branch(
    canonical_branch_name: String,
    expected_branch_name: Option<&str>,
) -> Result<String, EndpointApplicationError> {
    if expected_branch_name.is_some_and(|expected| expected != canonical_branch_name) {
        return Err(EndpointApplicationError::Fence(
            "requested branch does not match the canonical AuthoringContext".to_owned(),
        ));
    }
    Ok(canonical_branch_name)
}

pub(crate) fn encode_json_document(
    value: &Value,
    codec: &str,
) -> Result<EncodedValue, EndpointApplicationError> {
    let bytes = serde_json::to_vec(value)
        .map_err(|error| EndpointApplicationError::Invalid(error.to_string()))?;
    Ok(EncodedValue {
        codec: codec.to_owned(),
        body: Some(encoded_value::Body::InlineBytes(bytes)),
        media_type: Some(JSON_MEDIA_TYPE.to_owned()),
        schema_uri: None,
    })
}

pub(crate) fn decode_json_document(
    value: Option<&EncodedValue>,
    expected_codec: &str,
) -> Result<Value, EndpointApplicationError> {
    let value = value.ok_or_else(|| {
        EndpointApplicationError::Invalid("encoded JSON document is required".to_owned())
    })?;
    if value.codec != expected_codec || value.media_type.as_deref() != Some(JSON_MEDIA_TYPE) {
        return Err(EndpointApplicationError::Invalid(format!(
            "expected {expected_codec} encoded as {JSON_MEDIA_TYPE}"
        )));
    }
    let encoded_value::Body::InlineBytes(bytes) = value.body.as_ref().ok_or_else(|| {
        EndpointApplicationError::Invalid("encoded JSON document body is required".to_owned())
    })?
    else {
        return Err(EndpointApplicationError::Invalid(
            "application JSON must be delivered inline".to_owned(),
        ));
    };
    serde_json::from_slice(bytes)
        .map_err(|error| EndpointApplicationError::Invalid(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::canonical_materialization_branch;

    #[test]
    fn materialization_branch_is_canonical_and_caller_cannot_override_it() {
        assert_eq!(
            canonical_materialization_branch("main".to_owned(), Some("main"))
                .expect("matching branch"),
            "main"
        );
        assert!(
            canonical_materialization_branch("main".to_owned(), Some("feature/other"))
                .expect_err("mismatched caller branch must fail")
                .to_string()
                .contains("canonical AuthoringContext")
        );
        assert_eq!(
            canonical_materialization_branch("main".to_owned(), None)
                .expect("canonical branch without an expectation"),
            "main"
        );
    }
}
