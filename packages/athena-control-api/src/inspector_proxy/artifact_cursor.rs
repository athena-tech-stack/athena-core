use athena_core_control::node_target::NodeTarget;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::queries::ArtifactCursorPosition;

const CURSOR_VERSION: &str = "ia1";
const CURSOR_KEY_LABEL: &[u8] = b"athena:inspector-artifact-cursor:ia1";
const MAX_CURSOR_BYTES: usize = 16 * 1024;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ArtifactCursorError {
    Invalid,
    ScopeMismatch,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CursorPayload {
    scope_digest: String,
    created_at: DateTime<Utc>,
    id: Uuid,
}

#[derive(Debug, Serialize)]
struct CursorScope<'a> {
    run_ids: Vec<String>,
    node_id: Option<&'a str>,
    tags: Vec<&'a str>,
    name_pattern: Option<&'a str>,
    mime_type: Option<&'a str>,
    target: Option<NodeTarget>,
}

pub(super) fn artifact_scope_digest(
    run_ids: &[Uuid],
    node_id: Option<&str>,
    tags: &[String],
    name_pattern: Option<&str>,
    mime_type: Option<&str>,
    target: Option<&NodeTarget>,
) -> String {
    let mut run_ids = run_ids.iter().map(Uuid::to_string).collect::<Vec<_>>();
    run_ids.sort();
    run_ids.dedup();
    let mut tags = tags.iter().map(String::as_str).collect::<Vec<_>>();
    tags.sort_unstable();
    tags.dedup();
    let canonical = serde_json::to_vec(&CursorScope {
        target: target.cloned(),
        run_ids,
        node_id,
        tags,
        name_pattern,
        mime_type,
    })
    .expect("artifact cursor scope is serializable");
    URL_SAFE_NO_PAD.encode(Sha256::digest(canonical))
}

pub(super) fn encode_artifact_cursor(
    secret: &str,
    scope_digest: &str,
    position: &ArtifactCursorPosition,
) -> String {
    let payload = CursorPayload {
        scope_digest: scope_digest.to_string(),
        created_at: position.created_at,
        id: position.id,
    };
    let encoded_payload = URL_SAFE_NO_PAD
        .encode(serde_json::to_vec(&payload).expect("artifact cursor is serializable"));
    let signing_input = format!("{CURSOR_VERSION}.{encoded_payload}");
    let signature = artifact_cursor_mac(secret, signing_input.as_bytes());
    format!(
        "{signing_input}.{}",
        URL_SAFE_NO_PAD.encode(signature.finalize().into_bytes())
    )
}

pub(super) fn decode_artifact_cursor(
    token: &str,
    secret: &str,
    expected_scope_digest: &str,
) -> Result<ArtifactCursorPosition, ArtifactCursorError> {
    if token.is_empty() || token.len() > MAX_CURSOR_BYTES {
        return Err(ArtifactCursorError::Invalid);
    }
    let mut parts = token.split('.');
    let version = parts.next().ok_or(ArtifactCursorError::Invalid)?;
    let encoded_payload = parts.next().ok_or(ArtifactCursorError::Invalid)?;
    let encoded_signature = parts.next().ok_or(ArtifactCursorError::Invalid)?;
    if parts.next().is_some()
        || version != CURSOR_VERSION
        || encoded_payload.is_empty()
        || encoded_signature.is_empty()
    {
        return Err(ArtifactCursorError::Invalid);
    }
    let signature = URL_SAFE_NO_PAD
        .decode(encoded_signature)
        .map_err(|_| ArtifactCursorError::Invalid)?;
    let signing_input = format!("{CURSOR_VERSION}.{encoded_payload}");
    artifact_cursor_mac(secret, signing_input.as_bytes())
        .verify_slice(&signature)
        .map_err(|_| ArtifactCursorError::Invalid)?;
    let payload_bytes = URL_SAFE_NO_PAD
        .decode(encoded_payload)
        .map_err(|_| ArtifactCursorError::Invalid)?;
    let payload: CursorPayload =
        serde_json::from_slice(&payload_bytes).map_err(|_| ArtifactCursorError::Invalid)?;
    if payload.scope_digest != expected_scope_digest {
        return Err(ArtifactCursorError::ScopeMismatch);
    }
    Ok(ArtifactCursorPosition {
        created_at: payload.created_at,
        id: payload.id,
    })
}

fn artifact_cursor_mac(secret: &str, signing_input: &[u8]) -> HmacSha256 {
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
        let position = ArtifactCursorPosition {
            created_at: Utc::now(),
            id: Uuid::new_v4(),
        };
        let token = encode_artifact_cursor("secret", "scope", &position);
        assert_eq!(
            decode_artifact_cursor(&token, "secret", "scope"),
            Ok(position)
        );
        assert_eq!(
            decode_artifact_cursor(&token, "secret", "other"),
            Err(ArtifactCursorError::ScopeMismatch)
        );
        let mut tampered = token.into_bytes();
        let last = tampered.last_mut().expect("cursor has a signature");
        *last = if *last == b'A' { b'B' } else { b'A' };
        assert_eq!(
            decode_artifact_cursor(
                std::str::from_utf8(&tampered).expect("tampered cursor stays UTF-8"),
                "secret",
                "scope"
            ),
            Err(ArtifactCursorError::Invalid)
        );
    }

    #[test]
    fn scope_digest_is_insensitive_to_run_and_tag_order() {
        let run_a = Uuid::new_v4();
        let run_b = Uuid::new_v4();
        assert_eq!(
            artifact_scope_digest(
                &[run_a, run_b],
                Some("train"),
                &["final".to_owned(), "summary".to_owned()],
                Some("report"),
                Some("application/json"),
                None
            ),
            artifact_scope_digest(
                &[run_b, run_a],
                Some("train"),
                &["summary".to_owned(), "final".to_owned()],
                Some("report"),
                Some("application/json"),
                None
            )
        );
    }
}
