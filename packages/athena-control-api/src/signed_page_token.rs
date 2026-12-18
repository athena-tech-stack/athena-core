//! Signed pagination envelope. Callers own payload meaning and authority checks.
use crate::run_api::ApplicationError;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use hmac::{Hmac, Mac};
use serde::{de::DeserializeOwned, Serialize};
use sha2::Sha256;
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;
const MAX_TOKEN_BYTES: usize = 4 * 1024;

pub(crate) struct SignedPageToken {
    pub version: &'static str,
    pub key_label: &'static [u8],
}

impl SignedPageToken {
    fn mac(&self, secret: &str, input: &[u8]) -> HmacSha256 {
        let mut seed =
            HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
        seed.update(self.key_label);
        let mut mac = HmacSha256::new_from_slice(&seed.finalize().into_bytes())
            .expect("HMAC output is a valid key");
        mac.update(input);
        mac
    }

    pub fn encode<T: Serialize>(&self, secret: &str, payload: &T) -> String {
        let bytes = serde_json::to_vec(payload).expect("page token is serializable");
        let input = format!("{}.{}", self.version, URL_SAFE_NO_PAD.encode(bytes));
        let signature = self.mac(secret, input.as_bytes()).finalize().into_bytes();
        format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature))
    }

    pub fn decode<T: DeserializeOwned + Serialize>(
        &self,
        token: &str,
        secret: &str,
    ) -> Result<Option<T>, ApplicationError> {
        if token.is_empty() {
            return Ok(None);
        }
        if token.len() > MAX_TOKEN_BYTES {
            return Err(invalid_token());
        }
        let mut parts = token.split('.');
        let version = parts.next().ok_or_else(invalid_token)?;
        let payload = parts.next().ok_or_else(invalid_token)?;
        let signature = parts.next().ok_or_else(invalid_token)?;
        if parts.next().is_some()
            || version != self.version
            || payload.is_empty()
            || signature.is_empty()
        {
            return Err(invalid_token());
        }
        let signature = URL_SAFE_NO_PAD
            .decode(signature)
            .map_err(|_| invalid_token())?;
        let input = format!("{version}.{payload}");
        self.mac(secret, input.as_bytes())
            .verify_slice(&signature)
            .map_err(|_| invalid_token())?;
        let bytes = URL_SAFE_NO_PAD
            .decode(payload)
            .map_err(|_| invalid_token())?;
        let parsed: T = serde_json::from_slice(&bytes).map_err(|_| invalid_token())?;
        if serde_json::to_vec(&parsed).map_err(|_| invalid_token())? != bytes {
            return Err(invalid_token());
        }
        Ok(Some(parsed))
    }
}

pub(crate) fn canonical_uuid(value: &str) -> Result<Uuid, ApplicationError> {
    let parsed = Uuid::parse_str(value).map_err(|_| invalid_token())?;
    if parsed.is_nil() || parsed.to_string() != value {
        return Err(invalid_token());
    }
    Ok(parsed)
}

pub(crate) fn invalid_token() -> ApplicationError {
    ApplicationError::known_invalid(
        "invalid_page_token",
        "page.page_token",
        "page_token is invalid",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Payload {
        id: String,
    }

    const CODEC: SignedPageToken = SignedPageToken {
        version: "test1",
        key_label: b"scope-one",
    };

    #[test]
    fn envelope_requires_exact_version_key_and_canonical_json() {
        let payload = Payload {
            id: Uuid::new_v4().to_string(),
        };
        let token = CODEC.encode("secret", &payload);
        assert_eq!(
            CODEC.decode::<Payload>(&token, "secret").unwrap(),
            Some(payload)
        );
        assert!(CODEC.decode::<Payload>(&token, "other-secret").is_err());
        for codec in [
            SignedPageToken {
                version: "test2",
                key_label: b"scope-one",
            },
            SignedPageToken {
                version: "test1",
                key_label: b"scope-two",
            },
        ] {
            assert!(codec.decode::<Payload>(&token, "secret").is_err());
        }
        for json in [
            r#"{ "id": "x" }"#,
            r#"{"id":"x","extra":true}"#,
            r#"{"id":"x","id":"y"}"#,
        ] {
            let input = format!("test1.{}", URL_SAFE_NO_PAD.encode(json));
            let signature = CODEC
                .mac("secret", input.as_bytes())
                .finalize()
                .into_bytes();
            let token = format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature));
            assert!(CODEC.decode::<Payload>(&token, "secret").is_err());
        }
        assert!(CODEC
            .decode::<Payload>(&"x".repeat(MAX_TOKEN_BYTES + 1), "secret")
            .is_err());
        assert_eq!(CODEC.decode::<Payload>("", "secret").unwrap(), None);
    }

    #[test]
    fn identifiers_must_be_non_nil_and_canonical() {
        let id = "abcdefab-1234-4567-89ab-abcdefabcdef";
        assert_eq!(canonical_uuid(id).unwrap().to_string(), id);
        assert!(canonical_uuid(&id.to_uppercase()).is_err());
        assert!(canonical_uuid("00000000-0000-0000-0000-000000000000").is_err());
    }
}
