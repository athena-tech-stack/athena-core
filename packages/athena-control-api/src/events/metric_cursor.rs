use athena_core_control::node_target::NodeTarget;
use athena_core_control_service::store::MetricSeriesKey;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

const CURSOR_VERSION: &str = "ms1";
const CURSOR_KEY_LABEL: &[u8] = b"athena:metric-series-cursor:ms1";
const MAX_CURSOR_BYTES: usize = 16 * 1024;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum MetricCursorError {
    Invalid,
    ScopeMismatch,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CursorPayload {
    scope_digest: String,
    run_id: String,
    node_id: Option<String>,
    name: String,
}

#[derive(Debug, Serialize)]
struct CursorScope {
    run_ids: Vec<String>,
    metric_names: Vec<String>,
    node_id: Option<String>,
    target: Option<NodeTarget>,
}

pub(super) fn metric_series_scope_digest(
    run_ids: &[Uuid],
    metric_names: &[String],
    node_id: Option<&str>,
    target: Option<&NodeTarget>,
) -> String {
    let mut run_ids = run_ids.iter().map(Uuid::to_string).collect::<Vec<_>>();
    run_ids.sort();
    run_ids.dedup();
    let mut metric_names = metric_names.to_vec();
    metric_names.sort();
    metric_names.dedup();
    let canonical = serde_json::to_vec(&CursorScope {
        target: target.cloned(),
        run_ids,
        metric_names,
        node_id: node_id.map(str::to_owned),
    })
    .expect("metric cursor scope is serializable");
    URL_SAFE_NO_PAD.encode(Sha256::digest(canonical))
}

pub(super) fn encode_metric_series_cursor(
    secret: &str,
    scope_digest: &str,
    key: &MetricSeriesKey,
) -> String {
    let payload = CursorPayload {
        scope_digest: scope_digest.to_string(),
        run_id: key.run_id.to_string(),
        node_id: key.node_id.clone(),
        name: key.name.clone(),
    };
    let payload_bytes = serde_json::to_vec(&payload).expect("metric cursor is serializable");
    let encoded_payload = URL_SAFE_NO_PAD.encode(payload_bytes);
    let signing_input = format!("{CURSOR_VERSION}.{encoded_payload}");
    let signature = metric_cursor_mac(secret, signing_input.as_bytes());
    format!(
        "{signing_input}.{}",
        URL_SAFE_NO_PAD.encode(signature.finalize().into_bytes())
    )
}

pub(super) fn decode_metric_series_cursor(
    token: &str,
    secret: &str,
    expected_scope_digest: &str,
) -> Result<MetricSeriesKey, MetricCursorError> {
    if token.is_empty() || token.len() > MAX_CURSOR_BYTES {
        return Err(MetricCursorError::Invalid);
    }
    let mut parts = token.split('.');
    let version = parts.next().ok_or(MetricCursorError::Invalid)?;
    let encoded_payload = parts.next().ok_or(MetricCursorError::Invalid)?;
    let encoded_signature = parts.next().ok_or(MetricCursorError::Invalid)?;
    if parts.next().is_some()
        || version != CURSOR_VERSION
        || encoded_payload.is_empty()
        || encoded_signature.is_empty()
    {
        return Err(MetricCursorError::Invalid);
    }
    let signature = URL_SAFE_NO_PAD
        .decode(encoded_signature)
        .map_err(|_| MetricCursorError::Invalid)?;
    let signing_input = format!("{CURSOR_VERSION}.{encoded_payload}");
    metric_cursor_mac(secret, signing_input.as_bytes())
        .verify_slice(&signature)
        .map_err(|_| MetricCursorError::Invalid)?;
    let payload_bytes = URL_SAFE_NO_PAD
        .decode(encoded_payload)
        .map_err(|_| MetricCursorError::Invalid)?;
    let payload: CursorPayload =
        serde_json::from_slice(&payload_bytes).map_err(|_| MetricCursorError::Invalid)?;
    let canonical = serde_json::to_vec(&payload).map_err(|_| MetricCursorError::Invalid)?;
    if canonical != payload_bytes {
        return Err(MetricCursorError::Invalid);
    }
    if payload.scope_digest != expected_scope_digest {
        return Err(MetricCursorError::ScopeMismatch);
    }
    let run_id = Uuid::parse_str(&payload.run_id).map_err(|_| MetricCursorError::Invalid)?;
    if run_id.to_string() != payload.run_id || payload.name.trim().is_empty() {
        return Err(MetricCursorError::Invalid);
    }
    Ok(MetricSeriesKey {
        run_id,
        node_id: payload.node_id,
        name: payload.name,
    })
}

fn metric_cursor_mac(secret: &str, signing_input: &[u8]) -> HmacSha256 {
    let mut derivation =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    derivation.update(CURSOR_KEY_LABEL);
    let key = derivation.finalize().into_bytes();
    let mut mac = HmacSha256::new_from_slice(&key).expect("HMAC output is a valid key");
    mac.update(signing_input);
    mac
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_round_trips_and_binds_scope() {
        let key = MetricSeriesKey {
            run_id: Uuid::new_v4(),
            node_id: Some("train".to_string()),
            name: "loss".to_string(),
        };
        let token = encode_metric_series_cursor("secret", "scope", &key);
        assert_eq!(
            decode_metric_series_cursor(&token, "secret", "scope"),
            Ok(key)
        );
        assert_eq!(
            decode_metric_series_cursor(&token, "secret", "other"),
            Err(MetricCursorError::ScopeMismatch)
        );
        assert_eq!(
            decode_metric_series_cursor(&token, "different-secret", "scope"),
            Err(MetricCursorError::Invalid)
        );
    }

    #[test]
    fn scope_is_independent_of_filter_order() {
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        assert_eq!(
            metric_series_scope_digest(
                &[first, second],
                &["loss".to_string(), "accuracy".to_string()],
                None,
                None
            ),
            metric_series_scope_digest(
                &[second, first],
                &["accuracy".to_string(), "loss".to_string()],
                None,
                None
            )
        );
    }
}
