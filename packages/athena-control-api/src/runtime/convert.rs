//! Exact JSON envelopes for opaque runtime-worker payloads.
//!
//! Dynamic payloads remain JSON because their shape is catalog or
//! provider-owned. They travel in `JsonObject` bytes rather than protobuf
//! `Struct`, whose number representation coerces every JSON integer to f64.

use std::collections::BTreeSet;

use athena_proto::runtime::worker::v1::{
    InferenceAdapter, InferenceAuthScheme, InferenceTarget, JsonObject,
};
use serde_json::Value;
use url::Url;

use crate::config::validate_inference_auth_header_name;
use crate::turn_driver::model_access::validate_inference_credential_header_value;

pub fn inference_adapter_from_storage(value: &str) -> Result<InferenceAdapter, String> {
    match value {
        "anthropic_messages" => Ok(InferenceAdapter::AnthropicMessages),
        "openai_responses" => Ok(InferenceAdapter::OpenaiResponses),
        "openai_chat_completions" => Ok(InferenceAdapter::OpenaiChatCompletions),
        other => Err(format!("unsupported inference adapter {other:?}")),
    }
}

pub(crate) fn inference_adapter_storage_name(
    adapter: InferenceAdapter,
) -> Result<&'static str, String> {
    match adapter {
        InferenceAdapter::AnthropicMessages => Ok("anthropic_messages"),
        InferenceAdapter::OpenaiResponses => Ok("openai_responses"),
        InferenceAdapter::OpenaiChatCompletions => Ok("openai_chat_completions"),
        InferenceAdapter::Unspecified => {
            Err("unspecified inference adapter has no storage identity".to_string())
        }
    }
}

pub(crate) fn inference_auth_scheme_from_storage(
    value: &str,
) -> Result<InferenceAuthScheme, String> {
    match value {
        "none" => Ok(InferenceAuthScheme::None),
        "bearer" => Ok(InferenceAuthScheme::Bearer),
        "api_key_header" => Ok(InferenceAuthScheme::Header),
        other => Err(format!("unsupported inference auth mode {other:?}")),
    }
}

pub(super) fn validated_worker_adapters(
    advertised: &[i32],
) -> Result<Vec<InferenceAdapter>, String> {
    let mut adapters = BTreeSet::new();
    for raw in advertised {
        let adapter = InferenceAdapter::try_from(*raw)
            .map_err(|_| format!("worker advertised unknown inference adapter {raw}"))?;
        if adapter == InferenceAdapter::Unspecified {
            return Err("worker advertised an unspecified inference adapter".to_string());
        }
        adapters.insert(adapter);
    }
    if adapters.is_empty() {
        return Err("worker must advertise at least one inference adapter".to_string());
    }
    Ok(adapters.into_iter().collect())
}

pub(super) fn inference_target_adapter(
    target: Option<&InferenceTarget>,
) -> Result<InferenceAdapter, String> {
    let target = target.ok_or_else(|| "inference_target is required".to_string())?;
    if target.route_id.trim().is_empty() {
        return Err("inference_target.route_id is required".to_string());
    }
    let adapter = InferenceAdapter::try_from(target.adapter)
        .map_err(|_| format!("inference_target.adapter {} is unknown", target.adapter))?;
    if adapter == InferenceAdapter::Unspecified {
        return Err("inference_target.adapter is required".to_string());
    }
    let endpoint = Url::parse(&target.endpoint_url)
        .map_err(|_| "inference_target.endpoint_url must be an absolute URL".to_string())?;
    if !matches!(endpoint.scheme(), "http" | "https") || endpoint.host_str().is_none() {
        return Err("inference_target.endpoint_url must be an absolute HTTP(S) URL".to_string());
    }
    if !endpoint.username().is_empty() || endpoint.password().is_some() {
        return Err("inference_target.endpoint_url must not contain credentials".to_string());
    }
    if endpoint.fragment().is_some() {
        return Err("inference_target.endpoint_url must not contain a fragment".to_string());
    }
    if target.model_key.trim().is_empty() {
        return Err("inference_target.model_key is required".to_string());
    }
    let auth_scheme = InferenceAuthScheme::try_from(target.auth_scheme).map_err(|_| {
        format!(
            "inference_target.auth_scheme {} is unknown",
            target.auth_scheme
        )
    })?;
    if validate_inference_credential_header_value(&target.ephemeral_credential).is_err() {
        return Err(
            "inference_target.ephemeral_credential is not a valid header value".to_string(),
        );
    }
    match auth_scheme {
        InferenceAuthScheme::Unspecified => {
            return Err("inference_target.auth_scheme is required".to_string())
        }
        InferenceAuthScheme::None
            if !target.ephemeral_credential.trim().is_empty()
                || !target.auth_header_name.trim().is_empty() =>
        {
            return Err(
                "no-auth inference targets must not carry a credential or auth header".to_string(),
            )
        }
        InferenceAuthScheme::Bearer if target.ephemeral_credential.trim().is_empty() => {
            return Err(
                "inference_target.ephemeral_credential is required for authenticated routes"
                    .to_string(),
            )
        }
        InferenceAuthScheme::Bearer if !target.auth_header_name.trim().is_empty() => {
            return Err(
                "bearer inference targets must not override the Authorization header".to_string(),
            )
        }
        InferenceAuthScheme::Header => {
            if target.ephemeral_credential.trim().is_empty() {
                return Err(
                    "inference_target.ephemeral_credential is required for authenticated routes"
                        .to_string(),
                );
            }
            if validate_inference_auth_header_name(&target.auth_header_name).is_err() {
                return Err(
                    "inference_target.auth_header_name must be a valid HTTP header for header-auth routes"
                        .to_string(),
                );
            }
        }
        _ => {}
    }
    Ok(adapter)
}

pub(crate) fn json_to_object(value: Value) -> Result<JsonObject, String> {
    if !value.is_object() {
        return Err("must be a JSON object".to_string());
    }
    let utf8_json = serde_json::to_vec(&value)
        .map_err(|error| format!("could not encode JSON object: {error}"))?;
    Ok(JsonObject { utf8_json })
}

pub(crate) fn json_object_to_value(value: &JsonObject) -> Result<Value, String> {
    let decoded: Value = serde_json::from_slice(&value.utf8_json)
        .map_err(|error| format!("contains invalid JSON: {error}"))?;
    if !decoded.is_object() {
        return Err("must contain a JSON object".to_string());
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target() -> InferenceTarget {
        InferenceTarget {
            thinking: None,
            route_id: "route-1".to_string(),
            adapter: InferenceAdapter::AnthropicMessages as i32,
            endpoint_url: "https://api.anthropic.com/v1/messages".to_string(),
            model_key: "claude-example".to_string(),
            auth_scheme: InferenceAuthScheme::Header as i32,
            ephemeral_credential: "secret".to_string(),
            auth_header_name: "x-api-key".to_string(),
        }
    }

    #[test]
    fn worker_adapters_are_typed_deduplicated_capabilities() {
        assert_eq!(
            validated_worker_adapters(&[
                InferenceAdapter::OpenaiResponses as i32,
                InferenceAdapter::AnthropicMessages as i32,
                InferenceAdapter::OpenaiResponses as i32,
            ])
            .expect("valid adapters"),
            vec![
                InferenceAdapter::AnthropicMessages,
                InferenceAdapter::OpenaiResponses,
            ]
        );
        assert!(validated_worker_adapters(&[]).is_err());
        assert!(validated_worker_adapters(&[InferenceAdapter::Unspecified as i32]).is_err());
        assert!(validated_worker_adapters(&[99]).is_err());
    }

    #[test]
    fn storage_names_map_once_to_wire_enums() {
        assert_eq!(
            inference_adapter_from_storage("openai_chat_completions").expect("known adapter"),
            InferenceAdapter::OpenaiChatCompletions
        );
        assert_eq!(
            inference_auth_scheme_from_storage("api_key_header").expect("known auth mode"),
            InferenceAuthScheme::Header
        );
        assert_eq!(
            inference_adapter_storage_name(InferenceAdapter::OpenaiResponses)
                .expect("known adapter"),
            "openai_responses"
        );
        assert!(inference_adapter_from_storage("openai").is_err());
        assert!(inference_auth_scheme_from_storage("api_key").is_err());
    }

    #[test]
    fn inference_target_requires_complete_route_snapshot() {
        assert_eq!(
            inference_target_adapter(Some(&target())).expect("valid target"),
            InferenceAdapter::AnthropicMessages
        );

        let mut invalid = target();
        invalid.endpoint_url = "api.example.test/v1/messages".to_string();
        assert!(inference_target_adapter(Some(&invalid)).is_err());

        let mut fragment = target();
        fragment.endpoint_url = "https://api.example.test/v1/messages#ignored".to_string();
        assert!(inference_target_adapter(Some(&fragment)).is_err());

        let mut header_injection = target();
        header_injection.ephemeral_credential = "secret\r\nx-injected: true".to_string();
        assert!(inference_target_adapter(Some(&header_injection)).is_err());

        let mut invalid_header = target();
        invalid_header.auth_header_name = "not a header".to_string();
        assert!(inference_target_adapter(Some(&invalid_header)).is_err());

        let mut no_auth = target();
        no_auth.auth_scheme = InferenceAuthScheme::None as i32;
        no_auth.ephemeral_credential.clear();
        no_auth.auth_header_name.clear();
        assert_eq!(
            inference_target_adapter(Some(&no_auth)).expect("no-auth target"),
            InferenceAdapter::AnthropicMessages
        );
    }

    #[test]
    fn json_object_round_trips_numbers_exactly() {
        let value = serde_json::json!({
            "run_number": 71,
            "max_tokens": 3,
            "nested": {"ratio": 71.0},
        });
        let encoded = json_to_object(value.clone()).expect("object encodes");
        assert_eq!(
            json_object_to_value(&encoded).expect("object decodes"),
            value
        );
        assert!(json_to_object(Value::String("scalar".to_string())).is_err());
    }

    #[test]
    fn json_object_preserves_arbitrary_size_integers() {
        let positive = "100000000000000000000000000000000000000000000000000000000000000000123";
        let negative = "-100000000000000000000000000000000000000000000000000000000000000000456";
        let encoded = JsonObject {
            utf8_json: format!(r#"{{"negative":{negative},"positive":{positive}}}"#).into_bytes(),
        };
        let decoded = json_object_to_value(&encoded).expect("object decodes");
        assert_eq!(decoded["positive"].to_string(), positive);
        assert_eq!(decoded["negative"].to_string(), negative);
        let reencoded = json_to_object(decoded).expect("object re-encodes");
        assert_eq!(reencoded.utf8_json, encoded.utf8_json);
    }

    #[test]
    fn json_object_rejects_non_object_wire_payloads() {
        let encoded = JsonObject {
            utf8_json: br#"[1, 2]"#.to_vec(),
        };
        assert!(json_object_to_value(&encoded).is_err());
    }
}
