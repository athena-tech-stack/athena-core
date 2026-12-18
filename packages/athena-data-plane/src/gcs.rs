//! GCS V4 signed URLs.
//!
//! [`BlobSigner`] supplies the signature; [`KeyFileSigner`] performs local
//! RSA-SHA256 PKCS#1 v1.5 signing with a service-account private key.

use chrono::{DateTime, Utc};
use percent_encoding::utf8_percent_encode;
use rsa::pkcs1v15::SigningKey;
use rsa::pkcs8::DecodePrivateKey;
use rsa::signature::{SignatureEncoding, Signer};
use rsa::RsaPrivateKey;
use sha2::{Digest, Sha256};
use std::path::Path;

use crate::errors::SigningError;
use crate::s3::SIGV4_ENCODE;

const GCS_HOST: &str = "storage.googleapis.com";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ServiceAccountIdentity(String);

impl ServiceAccountIdentity {
    pub(crate) fn parse(raw: &str) -> Result<Self, SigningError> {
        const INVALID_IDENTITY: &str =
            "GCS signing service account identity must be a valid gserviceaccount.com email";

        let normalized = raw.trim().to_ascii_lowercase();
        if normalized.is_empty() || normalized.len() > 254 || !normalized.is_ascii() {
            return Err(SigningError::Config(INVALID_IDENTITY.to_string()));
        }
        let Some((local, domain)) = normalized.split_once('@') else {
            return Err(SigningError::Config(INVALID_IDENTITY.to_string()));
        };
        if local.is_empty()
            || local.len() > 64
            || local.starts_with('-')
            || local.starts_with('.')
            || local.ends_with('-')
            || local.ends_with('.')
            || local.contains("..")
            || domain.contains('@')
            || !domain.ends_with(".gserviceaccount.com")
        {
            return Err(SigningError::Config(INVALID_IDENTITY.to_string()));
        }
        let local_valid = local
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.'));
        let domain_valid = domain.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        });
        if !local_valid || !domain_valid {
            return Err(SigningError::Config(INVALID_IDENTITY.to_string()));
        }
        Ok(Self(normalized))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) fn into_string(self) -> String {
        self.0
    }
}

/// Validate and canonicalize the service-account identity used by both local
/// key-file and IAM Credentials signing.
pub fn canonical_service_account_email(raw: &str) -> Result<String, SigningError> {
    ServiceAccountIdentity::parse(raw).map(ServiceAccountIdentity::into_string)
}

/// Produces the raw RSA-SHA256 signature over the V4 string-to-sign.
pub trait BlobSigner {
    fn service_account_email(&self) -> &str;
    fn sign(&self, string_to_sign: &[u8]) -> Result<Vec<u8>, SigningError>;
}

/// Local signing with the service account's PKCS#8 private key.
pub struct KeyFileSigner {
    email: String,
    key: SigningKey<Sha256>,
}

impl KeyFileSigner {
    pub fn from_pkcs8_pem(email: &str, private_key_pem: &str) -> Result<Self, SigningError> {
        let email = ServiceAccountIdentity::parse(email)?.into_string();
        let key = RsaPrivateKey::from_pkcs8_pem(private_key_pem)
            .map_err(|error| SigningError::Config(format!("invalid GCS private key: {error}")))?;
        Ok(Self {
            email,
            key: SigningKey::new(key),
        })
    }
}

/// Load the one supported local GCS signing credential shape from disk.
/// Startup validation and request-time signer construction share this path so
/// a key file cannot pass one parser and fail a second, subtly different one.
pub fn key_file_signer_from_path(path: impl AsRef<Path>) -> Result<KeyFileSigner, SigningError> {
    let path = path.as_ref();
    let display = path.display();
    let raw = std::fs::read_to_string(path).map_err(|error| {
        SigningError::Config(format!(
            "failed to read GCS credentials '{display}': {error}"
        ))
    })?;
    let credentials: serde_json::Value = serde_json::from_str(&raw).map_err(|error| {
        SigningError::Config(format!(
            "GCS credentials '{display}' are not valid JSON: {error}"
        ))
    })?;
    if credentials.get("type").and_then(serde_json::Value::as_str) != Some("service_account") {
        return Err(SigningError::Config(format!(
            "GCS credentials '{display}' must be a standard service-account JSON key (type=service_account)"
        )));
    }
    let client_email = credentials
        .get("client_email")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            SigningError::Config(format!(
                "GCS credentials '{display}' are missing client_email"
            ))
        })?;
    let private_key = credentials
        .get("private_key")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            SigningError::Config(format!(
                "GCS credentials '{display}' are missing private_key"
            ))
        })?;
    KeyFileSigner::from_pkcs8_pem(client_email, private_key)
}

impl BlobSigner for KeyFileSigner {
    fn service_account_email(&self) -> &str {
        &self.email
    }

    fn sign(&self, string_to_sign: &[u8]) -> Result<Vec<u8>, SigningError> {
        Ok(self.key.sign(string_to_sign).to_vec())
    }
}

/// A canonical V4 request awaiting its RSA signature.
#[derive(Debug, Clone)]
pub struct GcsSigningRequest {
    unsigned_url: String,
    string_to_sign: Vec<u8>,
}

impl GcsSigningRequest {
    pub fn string_to_sign(&self) -> &[u8] {
        &self.string_to_sign
    }

    pub fn finish(self, signature: &[u8]) -> Result<String, SigningError> {
        if signature.is_empty() {
            return Err(SigningError::Signing(
                "GCS signer returned an empty signature".to_string(),
            ));
        }
        Ok(format!(
            "{}&X-Goog-Signature={}",
            self.unsigned_url,
            hex::encode(signature)
        ))
    }

    pub fn sign_with(self, signer: &dyn BlobSigner) -> Result<String, SigningError> {
        let signature = signer.sign(&self.string_to_sign)?;
        self.finish(&signature)
    }
}

pub struct GcsUrlBuilder {
    pub bucket: String,
}

impl GcsUrlBuilder {
    /// V4 signed GET; `response_content_type` becomes the signed
    /// `response-content-type` query parameter (Python's `response_type`).
    pub fn presign_get(
        &self,
        signer: &dyn BlobSigner,
        key: &str,
        expires_in_seconds: u64,
        response_content_type: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<String, SigningError> {
        self.presign_get_with_response_headers(
            signer,
            key,
            expires_in_seconds,
            response_content_type,
            None,
            now,
        )
    }

    /// V4 signed GET with optional response header overrides. Keeping the
    /// disposition inside the signature lets browsers download large objects
    /// directly without proxying their bytes through Athena.
    pub fn presign_get_with_response_headers(
        &self,
        signer: &dyn BlobSigner,
        key: &str,
        expires_in_seconds: u64,
        response_content_type: Option<&str>,
        response_content_disposition: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<String, SigningError> {
        self.prepare_get_with_response_headers(
            signer.service_account_email(),
            key,
            expires_in_seconds,
            response_content_type,
            response_content_disposition,
            now,
        )?
        .sign_with(signer)
    }

    pub fn prepare_get(
        &self,
        service_account_email: &str,
        key: &str,
        expires_in_seconds: u64,
        response_content_type: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<GcsSigningRequest, SigningError> {
        self.prepare_get_with_response_headers(
            service_account_email,
            key,
            expires_in_seconds,
            response_content_type,
            None,
            now,
        )
    }

    pub fn prepare_get_with_response_headers(
        &self,
        service_account_email: &str,
        key: &str,
        expires_in_seconds: u64,
        response_content_type: Option<&str>,
        response_content_disposition: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<GcsSigningRequest, SigningError> {
        let mut extra_query = Vec::new();
        if let Some(content_type) = response_content_type {
            extra_query.push((
                "response-content-type".to_string(),
                content_type.to_string(),
            ));
        }
        if let Some(content_disposition) = response_content_disposition {
            extra_query.push((
                "response-content-disposition".to_string(),
                content_disposition.to_string(),
            ));
        }
        self.prepare(
            service_account_email,
            "GET",
            key,
            expires_in_seconds,
            &extra_query,
            &[],
            now,
        )
    }

    /// V4 signed PUT; `content_type` is a signed header the uploader must
    /// send (Python passes `content_type=` and returns it in headers).
    pub fn presign_put(
        &self,
        signer: &dyn BlobSigner,
        key: &str,
        expires_in_seconds: u64,
        content_type: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<String, SigningError> {
        self.prepare_put(
            signer.service_account_email(),
            key,
            expires_in_seconds,
            content_type,
            now,
        )?
        .sign_with(signer)
    }

    pub fn prepare_put(
        &self,
        service_account_email: &str,
        key: &str,
        expires_in_seconds: u64,
        content_type: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<GcsSigningRequest, SigningError> {
        let upload_content_type = content_type.unwrap_or("application/octet-stream");
        let signed_headers = [("content-type".to_string(), upload_content_type.to_string())];
        self.prepare(
            service_account_email,
            "PUT",
            key,
            expires_in_seconds,
            &[],
            &signed_headers,
            now,
        )
    }

    /// A signed generation-zero precondition permits creation only while no live
    /// object exists; the uploader cannot remove the precondition and overwrite it.
    pub fn prepare_create(
        &self,
        service_account_email: &str,
        key: &str,
        expires_in_seconds: u64,
        content_type: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<(GcsSigningRequest, Vec<(String, String)>), SigningError> {
        let headers = vec![
            (
                "content-type".to_string(),
                content_type
                    .unwrap_or("application/octet-stream")
                    .to_string(),
            ),
            ("x-goog-if-generation-match".to_string(), "0".to_string()),
        ];
        let request = self.prepare(
            service_account_email,
            "PUT",
            key,
            expires_in_seconds,
            &[],
            &headers,
            now,
        )?;
        Ok((request, headers))
    }

    /// V4 signed DELETE (staging cleanup after promotion).
    pub fn presign_delete(
        &self,
        signer: &dyn BlobSigner,
        key: &str,
        expires_in_seconds: u64,
        now: DateTime<Utc>,
    ) -> Result<String, SigningError> {
        self.prepare_delete(signer.service_account_email(), key, expires_in_seconds, now)?
            .sign_with(signer)
    }

    pub fn prepare_delete(
        &self,
        service_account_email: &str,
        key: &str,
        expires_in_seconds: u64,
        now: DateTime<Utc>,
    ) -> Result<GcsSigningRequest, SigningError> {
        self.prepare(
            service_account_email,
            "DELETE",
            key,
            expires_in_seconds,
            &[],
            &[],
            now,
        )
    }

    /// V4 signed XML-API copy: a PUT to `dest_key` carrying the signed
    /// `x-goog-copy-source` header (the caller must send the same header).
    pub fn presign_copy(
        &self,
        signer: &dyn BlobSigner,
        source_key: &str,
        dest_key: &str,
        expires_in_seconds: u64,
        content_type: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<(String, Vec<(String, String)>), SigningError> {
        let (request, headers) = self.prepare_copy(
            signer.service_account_email(),
            source_key,
            dest_key,
            expires_in_seconds,
            content_type,
            now,
        )?;
        Ok((request.sign_with(signer)?, headers))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prepare_copy(
        &self,
        service_account_email: &str,
        source_key: &str,
        dest_key: &str,
        expires_in_seconds: u64,
        content_type: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<(GcsSigningRequest, Vec<(String, String)>), SigningError> {
        let copy_source = format!("/{}/{}", self.bucket, source_key.trim_start_matches('/'));
        let mut signed_headers = vec![("x-goog-copy-source".to_string(), copy_source.clone())];
        let mut response_headers = vec![("x-goog-copy-source".to_string(), copy_source)];
        if let Some(content_type) = content_type {
            signed_headers.push(("content-type".to_string(), content_type.to_string()));
            signed_headers.push((
                "x-goog-metadata-directive".to_string(),
                "REPLACE".to_string(),
            ));
            response_headers.push(("Content-Type".to_string(), content_type.to_string()));
            response_headers.push((
                "x-goog-metadata-directive".to_string(),
                "REPLACE".to_string(),
            ));
        }
        signed_headers.sort();
        let request = self.prepare(
            service_account_email,
            "PUT",
            dest_key,
            expires_in_seconds,
            &[],
            &signed_headers,
            now,
        )?;
        Ok((request, response_headers))
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare(
        &self,
        service_account_email: &str,
        method: &str,
        key: &str,
        expires_in_seconds: u64,
        extra_query: &[(String, String)],
        signed_headers_extra: &[(String, String)],
        now: DateTime<Utc>,
    ) -> Result<GcsSigningRequest, SigningError> {
        if expires_in_seconds == 0 || expires_in_seconds > 604_800 {
            return Err(SigningError::Invalid(format!(
                "expires_in_seconds must be in 1..=604800, got {expires_in_seconds}"
            )));
        }

        let goog_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let datestamp = now.format("%Y%m%d").to_string();
        let scope = format!("{datestamp}/auto/storage/goog4_request");
        let service_account_email = ServiceAccountIdentity::parse(service_account_email)?;
        let credential = format!("{}/{scope}", service_account_email.as_str());

        let encoded_key = key
            .split('/')
            .map(|segment| utf8_percent_encode(segment, SIGV4_ENCODE).to_string())
            .collect::<Vec<_>>()
            .join("/");
        let uri_path = format!("/{}/{}", self.bucket, encoded_key);

        let mut header_pairs: Vec<(String, String)> =
            vec![("host".to_string(), GCS_HOST.to_string())];
        header_pairs.extend(signed_headers_extra.iter().cloned());
        header_pairs.sort();
        let signed_header_names = header_pairs
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>()
            .join(";");
        let canonical_headers: String = header_pairs
            .iter()
            .map(|(name, value)| format!("{name}:{}\n", value.trim()))
            .collect();

        let mut query: Vec<(String, String)> = vec![
            (
                "X-Goog-Algorithm".to_string(),
                "GOOG4-RSA-SHA256".to_string(),
            ),
            ("X-Goog-Credential".to_string(), credential),
            ("X-Goog-Date".to_string(), goog_date.clone()),
            ("X-Goog-Expires".to_string(), expires_in_seconds.to_string()),
            (
                "X-Goog-SignedHeaders".to_string(),
                signed_header_names.clone(),
            ),
        ];
        query.extend(extra_query.iter().cloned());
        query.sort();
        let canonical_query = query
            .iter()
            .map(|(name, value)| {
                format!(
                    "{}={}",
                    utf8_percent_encode(name, SIGV4_ENCODE),
                    utf8_percent_encode(value, SIGV4_ENCODE)
                )
            })
            .collect::<Vec<_>>()
            .join("&");

        let canonical_request = format!(
            "{method}\n{uri_path}\n{canonical_query}\n{canonical_headers}\n{signed_header_names}\nUNSIGNED-PAYLOAD"
        );
        let string_to_sign = format!(
            "GOOG4-RSA-SHA256\n{goog_date}\n{scope}\n{}",
            hex::encode(Sha256::digest(canonical_request.as_bytes()))
        );

        Ok(GcsSigningRequest {
            unsigned_url: format!("https://{GCS_HOST}{uri_path}?{canonical_query}"),
            string_to_sign: string_to_sign.into_bytes(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use rsa::pkcs8::EncodePrivateKey;

    struct FixedSigner {
        email: String,
    }

    impl BlobSigner for FixedSigner {
        fn service_account_email(&self) -> &str {
            &self.email
        }
        fn sign(&self, _string_to_sign: &[u8]) -> Result<Vec<u8>, SigningError> {
            Ok(vec![0xAB; 4])
        }
    }

    fn builder() -> GcsUrlBuilder {
        GcsUrlBuilder {
            bucket: "athena-artifacts".to_string(),
        }
    }

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 7, 6, 12, 0, 0).unwrap()
    }

    #[test]
    fn service_account_identity_is_shared_and_canonical() {
        let identity = ServiceAccountIdentity::parse("  SA@P.IAM.GSERVICEACCOUNT.COM  ")
            .expect("valid service account identity");
        assert_eq!(identity.as_str(), "sa@p.iam.gserviceaccount.com");

        for invalid in [
            "not-an-email",
            "sa@example.test",
            ".sa@p.iam.gserviceaccount.com",
            "sa@@p.iam.gserviceaccount.com",
        ] {
            let error = ServiceAccountIdentity::parse(invalid)
                .expect_err("malformed identity must fail")
                .to_string();
            assert!(error.contains("service account identity"));
            assert!(!error.contains(invalid));
        }
    }

    #[test]
    fn get_url_has_v4_shape_and_signed_response_type() {
        let signer = FixedSigner {
            email: "signer@athena-project.iam.gserviceaccount.com".to_string(),
        };
        let url = builder()
            .presign_get(
                &signer,
                "labs/l1/sha256/ab/cd/abcd",
                900,
                Some("application/json"),
                now(),
            )
            .unwrap();
        assert!(url.starts_with(
            "https://storage.googleapis.com/athena-artifacts/labs/l1/sha256/ab/cd/abcd?"
        ));
        assert!(url.contains("X-Goog-Algorithm=GOOG4-RSA-SHA256"));
        assert!(url.contains(
            "X-Goog-Credential=signer%40athena-project.iam.gserviceaccount.com%2F20260706%2Fauto%2Fstorage%2Fgoog4_request"
        ));
        assert!(url.contains("X-Goog-Date=20260706T120000Z"));
        assert!(url.contains("X-Goog-Expires=900"));
        assert!(url.contains("X-Goog-SignedHeaders=host"));
        assert!(url.contains("response-content-type=application%2Fjson"));
        assert!(url.ends_with("&X-Goog-Signature=abababab"));
    }

    #[test]
    fn get_url_signs_download_content_disposition() {
        let signer = FixedSigner {
            email: "signer@athena-project.iam.gserviceaccount.com".to_string(),
        };
        let url = builder()
            .presign_get_with_response_headers(
                &signer,
                "labs/l1/result.json",
                900,
                Some("application/json"),
                Some("attachment; filename=\"result.json\""),
                now(),
            )
            .unwrap();

        assert!(url
            .contains("response-content-disposition=attachment%3B%20filename%3D%22result.json%22"));
    }

    #[test]
    fn put_signs_content_type_header() {
        let signer = FixedSigner {
            email: "s@p.iam.gserviceaccount.com".to_string(),
        };
        let url = builder()
            .presign_put(&signer, "staging/x", 900, Some("text/plain"), now())
            .unwrap();
        assert!(url.contains("X-Goog-SignedHeaders=content-type%3Bhost"));
    }

    #[test]
    fn create_signs_the_generation_zero_precondition() {
        let signer = FixedSigner {
            email: "s@p.iam.gserviceaccount.com".into(),
        };
        let (request, headers) = builder()
            .prepare_create(signer.service_account_email(), "bundle", 900, None, now())
            .unwrap();
        let unrestricted = builder()
            .prepare_put(signer.service_account_email(), "bundle", 900, None, now())
            .unwrap();
        assert_ne!(request.string_to_sign(), unrestricted.string_to_sign());
        let url = request.sign_with(&signer).unwrap();
        assert!(
            url.contains("X-Goog-SignedHeaders=content-type%3Bhost%3Bx-goog-if-generation-match")
        );
        assert!(headers.contains(&("x-goog-if-generation-match".into(), "0".into())));
    }

    /// Deterministic end-to-end: a generated RSA key signs; verify the
    /// signature verifies against the reconstructed string-to-sign, proving
    /// the canonicalization + PKCS#1 v1.5 pipeline is self-consistent.
    #[test]
    fn key_file_signature_verifies_against_reconstructed_string_to_sign() {
        use rsa::pkcs1v15::VerifyingKey;
        use rsa::signature::Verifier;

        let mut rng = rsa::rand_core::OsRng;
        let private = RsaPrivateKey::new(&mut rng, 2048).expect("keygen");
        let pem = private
            .to_pkcs8_pem(rsa::pkcs8::LineEnding::LF)
            .expect("pem");
        let signer =
            KeyFileSigner::from_pkcs8_pem("sa@p.iam.gserviceaccount.com", &pem).expect("signer");

        let url = builder()
            .presign_get(&signer, "labs/l1/x", 300, None, now())
            .unwrap();
        let signature_hex = url.split("X-Goog-Signature=").nth(1).expect("signature");
        let signature_bytes = hex::decode(signature_hex).expect("hex");

        // Reconstruct the string-to-sign exactly as presign() builds it.
        let canonical_query = url
            .split('?')
            .nth(1)
            .unwrap()
            .rsplit_once("&X-Goog-Signature=")
            .unwrap()
            .0
            .to_string();
        let canonical_request = format!(
            "GET\n/athena-artifacts/labs/l1/x\n{canonical_query}\nhost:storage.googleapis.com\n\nhost\nUNSIGNED-PAYLOAD"
        );
        let string_to_sign = format!(
            "GOOG4-RSA-SHA256\n20260706T120000Z\n20260706/auto/storage/goog4_request\n{}",
            hex::encode(Sha256::digest(canonical_request.as_bytes()))
        );

        let verifying_key = VerifyingKey::<Sha256>::new(private.to_public_key());
        let signature =
            rsa::pkcs1v15::Signature::try_from(signature_bytes.as_slice()).expect("sig");
        verifying_key
            .verify(string_to_sign.as_bytes(), &signature)
            .expect("signature must verify");
    }

    #[test]
    fn rejects_out_of_range_expiry() {
        let signer = FixedSigner {
            email: "s@p".to_string(),
        };
        assert!(builder().presign_get(&signer, "k", 0, None, now()).is_err());
        assert!(builder()
            .presign_get(&signer, "k", 604_801, None, now())
            .is_err());
    }
}
