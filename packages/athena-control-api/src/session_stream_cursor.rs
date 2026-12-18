use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use uuid::Uuid;

const VERSION: &str = "ssc1";
const KEY_LABEL: &[u8] = b"athena:session-stream-cursor:ssc1";
const MAX_CURSOR_BYTES: usize = 4 * 1024;
type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Payload {
    transcript_id: String,
    principal_user_id: String,
    position: String,
}

pub(crate) fn encode(
    secret: &str,
    transcript_id: Uuid,
    principal_user_id: Uuid,
    position: u64,
) -> String {
    let payload = Payload {
        transcript_id: transcript_id.to_string(),
        principal_user_id: principal_user_id.to_string(),
        position: position.to_string(),
    };
    let payload = serde_json::to_vec(&payload).expect("session stream cursor is serializable");
    let encoded = URL_SAFE_NO_PAD.encode(payload);
    let input = format!("{VERSION}.{encoded}");
    let signature = mac(secret, input.as_bytes()).finalize().into_bytes();
    format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature))
}

pub(crate) fn decode(
    cursor: &str,
    secret: &str,
    expected_transcript_id: Uuid,
    expected_principal_user_id: Uuid,
) -> Option<u64> {
    if cursor.is_empty() || cursor.len() > MAX_CURSOR_BYTES {
        return None;
    }
    let mut parts = cursor.split('.');
    let version = parts.next()?;
    let payload = parts.next()?;
    let signature = parts.next()?;
    if parts.next().is_some() || version != VERSION || payload.is_empty() || signature.is_empty() {
        return None;
    }
    let signature = URL_SAFE_NO_PAD.decode(signature).ok()?;
    let input = format!("{VERSION}.{payload}");
    mac(secret, input.as_bytes())
        .verify_slice(&signature)
        .ok()?;
    let payload_bytes = URL_SAFE_NO_PAD.decode(payload).ok()?;
    let parsed: Payload = serde_json::from_slice(&payload_bytes).ok()?;
    if serde_json::to_vec(&parsed).ok()? != payload_bytes
        || canonical_uuid(&parsed.transcript_id)? != expected_transcript_id
        || canonical_uuid(&parsed.principal_user_id)? != expected_principal_user_id
    {
        return None;
    }
    let position = parsed.position.parse::<u64>().ok()?;
    if position.to_string() != parsed.position {
        return None;
    }
    Some(position)
}

fn canonical_uuid(value: &str) -> Option<Uuid> {
    let parsed = Uuid::parse_str(value).ok()?;
    (!parsed.is_nil() && parsed.to_string() == value).then_some(parsed)
}

fn mac(secret: &str, input: &[u8]) -> HmacSha256 {
    let mut key_seed =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    key_seed.update(KEY_LABEL);
    let key = key_seed.finalize().into_bytes();
    let mut mac = HmacSha256::new_from_slice(&key).expect("HMAC output is a valid key");
    mac.update(input);
    mac
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_is_opaque_signed_and_exactly_scoped() {
        let transcript_id = Uuid::new_v4();
        let user_id = Uuid::new_v4();
        let cursor = encode("secret", transcript_id, user_id, 42);

        assert_eq!(decode(&cursor, "secret", transcript_id, user_id), Some(42));
        assert_eq!(decode(&cursor, "secret", Uuid::new_v4(), user_id), None);
        assert_eq!(
            decode(&cursor, "secret", transcript_id, Uuid::new_v4()),
            None
        );
        assert_eq!(
            decode(&format!("{cursor}x"), "secret", transcript_id, user_id),
            None
        );
        assert_eq!(
            decode(&cursor, "other-secret", transcript_id, user_id),
            None
        );
    }

    #[test]
    fn zero_is_a_valid_empty_stream_checkpoint() {
        let transcript_id = Uuid::new_v4();
        let user_id = Uuid::new_v4();
        let cursor = encode("secret", transcript_id, user_id, 0);

        assert_eq!(decode(&cursor, "secret", transcript_id, user_id), Some(0));
    }
}
