//! Map the worker's diagnostic observations into the durable store contract.

use athena_core_control_service::store::{session_turns::NewTurnDiagnostics, StoreError};
use athena_proto::runtime::worker::v1 as pb;

pub(super) fn from_proto(
    observed: Option<&pb::ModelTurnDiagnostics>,
) -> Result<Option<NewTurnDiagnostics>, StoreError> {
    observed
        .map(|value| {
            let optional = |value: &str| (!value.is_empty()).then(|| value.to_owned());
            Ok(NewTurnDiagnostics {
                request_model_key: value.request_model_key.clone(),
                request_started_at: chrono::DateTime::from_timestamp_millis(
                    value.request_started_at_unix_ms,
                )
                .ok_or_else(|| StoreError::Validation("invalid provider request time".into()))?,
                system_prefix_sha256: value.system_prefix_sha256.clone(),
                tool_schema_sha256: value.tool_schema_sha256.clone(),
                tool_count: i32::try_from(value.tool_count)
                    .map_err(|_| StoreError::Validation("tool count exceeds i32".into()))?,
                usage_reported: value.usage_reported,
                cache_read_tokens_reported: value.cache_read_tokens_reported,
                cache_write_tokens_reported: value.cache_write_tokens_reported,
                provider_request_id: optional(&value.provider_request_id),
                provider_response_id: optional(&value.provider_response_id),
                response_model_key: optional(&value.response_model_key),
            })
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnostics_preserve_missing_capture_and_explicit_false() {
        assert!(from_proto(None).unwrap().is_none());
        let observed = pb::ModelTurnDiagnostics {
            request_model_key: "sampled-model".into(),
            request_started_at_unix_ms: 1_700_000_000_000,
            system_prefix_sha256: "a".repeat(64),
            tool_schema_sha256: "b".repeat(64),
            usage_reported: true,
            cache_read_tokens_reported: false,
            ..Default::default()
        };
        let stored = from_proto(Some(&observed)).unwrap().unwrap();
        stored.validate().unwrap();
        assert!(!stored.cache_read_tokens_reported);
        assert!(stored.provider_request_id.is_none());
        assert_eq!(
            stored.request_started_at.timestamp_millis(),
            1_700_000_000_000
        );
        let invalid = pb::ModelTurnDiagnostics {
            tool_count: u32::MAX,
            ..observed
        };
        assert!(from_proto(Some(&invalid)).is_err());
    }
}
