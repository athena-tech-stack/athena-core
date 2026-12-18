//! Artifact access classification and direct-URL resolution — the pure core
//! of `artifact_access_service.py`. DB reads (the artifact row, the provider
//! payload via the credentials domain) happen in the caller; this module
//! owns the decisions and the signing, so its behavior is table-testable
//! without IO.

use chrono::{DateTime, Utc};

use crate::errors::SigningError;
use crate::gcs::{GcsUrlBuilder, KeyFileSigner};
use crate::s3::S3Signer;

pub const DATA_ACCESS_DIRECT_URL: &str = "direct_url";
pub const DATA_ACCESS_REFERENCE_ONLY: &str = "reference_only";
pub const DATA_ACCESS_REASON_MANAGED: &str = "managed";
pub const DATA_ACCESS_REASON_EXTERNAL_OBJECT_STORE: &str = "external_object_store";
pub const DATA_ACCESS_REASON_SHARED_FILESYSTEM: &str = "shared_filesystem";
pub const DATA_ACCESS_REASON_UNSUPPORTED_EXTERNAL: &str = "unsupported_external";
pub const DATA_ACCESS_REASON_SIGNING_UNAVAILABLE: &str = "signing_unavailable";
pub const DELIVERY_KIND_SIGNED_URL: &str = "signed_url";

pub const MANAGED_ARTIFACT_SOURCE: &str = "managed";
pub const EXTERNAL_GCS_SOURCE: &str = "external_gcs";
pub const EXTERNAL_S3_SOURCE: &str = "external_s3";
pub const EXTERNAL_FILE_SOURCE: &str = "external_file";

/// Python clamps to [60, 3600] via clamp_expires_in.
pub fn clamp_expires_in(expires_in: i64) -> u64 {
    expires_in.clamp(60, 3600) as u64
}

/// The caller-resolved facts about an artifact and (when linked) its
/// provider connection's decrypted payload.
#[derive(Debug, Clone)]
pub struct ArtifactAccessInputs {
    pub source_kind: String,
    pub content_hash: Option<String>,
    pub external_uri: Option<String>,
    pub mime_type: Option<String>,
    /// (provider_type, config_json, decrypted payload) — present only when
    /// the linked connection is active, type-matching, and decryptable.
    pub provider: Option<ProviderAccessInputs>,
}

#[derive(Debug, Clone)]
pub struct ProviderAccessInputs {
    pub provider_type: String,
    pub config: serde_json::Value,
    pub payload: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ArtifactAccessCapability {
    pub data_access_kind: &'static str,
    pub data_access_reason: &'static str,
}

/// Mirror of `describe_artifact_access`.
pub fn describe_artifact_access(inputs: &ArtifactAccessInputs) -> ArtifactAccessCapability {
    match inputs.source_kind.as_str() {
        MANAGED_ARTIFACT_SOURCE => {
            if inputs.content_hash.as_deref().unwrap_or("").is_empty() {
                reference_only(DATA_ACCESS_REASON_SIGNING_UNAVAILABLE)
            } else {
                direct(DATA_ACCESS_REASON_MANAGED)
            }
        }
        EXTERNAL_FILE_SOURCE => reference_only(DATA_ACCESS_REASON_SHARED_FILESYSTEM),
        EXTERNAL_GCS_SOURCE => provider_capability(inputs, "gcs"),
        EXTERNAL_S3_SOURCE => provider_capability(inputs, "s3"),
        _ => reference_only(DATA_ACCESS_REASON_UNSUPPORTED_EXTERNAL),
    }
}

fn provider_capability(
    inputs: &ArtifactAccessInputs,
    provider_type: &str,
) -> ArtifactAccessCapability {
    match &inputs.provider {
        Some(provider) if provider.provider_type == provider_type && provider.payload.is_some() => {
            direct(DATA_ACCESS_REASON_EXTERNAL_OBJECT_STORE)
        }
        _ => reference_only(DATA_ACCESS_REASON_SIGNING_UNAVAILABLE),
    }
}

fn direct(reason: &'static str) -> ArtifactAccessCapability {
    ArtifactAccessCapability {
        data_access_kind: DATA_ACCESS_DIRECT_URL,
        data_access_reason: reason,
    }
}

fn reference_only(reason: &'static str) -> ArtifactAccessCapability {
    ArtifactAccessCapability {
        data_access_kind: DATA_ACCESS_REFERENCE_ONLY,
        data_access_reason: reason,
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ArtifactDirectAccess {
    pub delivery_kind: &'static str,
    pub access_url: String,
    pub expires_at: DateTime<Utc>,
    pub data_access_kind: &'static str,
    pub data_access_reason: &'static str,
}

/// Error surface parity: 409 artifact_reference_only when signing inputs are
/// absent; 503 artifact_signing_unavailable when signing itself fails.
#[derive(Debug, thiserror::Error)]
pub enum ArtifactAccessError {
    #[error("{message}")]
    ReferenceOnly { message: String },
    #[error("{message}")]
    SigningUnavailable { message: String },
}

impl ArtifactAccessError {
    pub fn status_code(&self) -> u16 {
        match self {
            Self::ReferenceOnly { .. } => 409,
            Self::SigningUnavailable { .. } => 503,
        }
    }

    pub fn error_code(&self) -> &'static str {
        match self {
            Self::ReferenceOnly { .. } => "artifact_reference_only",
            Self::SigningUnavailable { .. } => "artifact_signing_unavailable",
        }
    }
}

fn reference_only_error(reason: &str) -> ArtifactAccessError {
    ArtifactAccessError::ReferenceOnly {
        message: format!("Artifact data is reference-only for this deployment ({reason})."),
    }
}

fn signing_unavailable(message: impl Into<String>) -> ArtifactAccessError {
    ArtifactAccessError::SigningUnavailable {
        message: message.into(),
    }
}

/// `gs://bucket/key` → (bucket, key); mirror of `_parse_gcs_uri`.
pub fn parse_gcs_uri(uri: &str) -> Result<(String, String), ArtifactAccessError> {
    parse_object_uri(uri, "gs").map_err(signing_unavailable)
}

/// `s3://bucket/key` → (bucket, key); mirror of `_parse_s3_uri`.
pub fn parse_s3_uri(uri: &str) -> Result<(String, String), ArtifactAccessError> {
    parse_object_uri(uri, "s3").map_err(signing_unavailable)
}

fn parse_object_uri(uri: &str, scheme: &str) -> Result<(String, String), String> {
    let parsed = url::Url::parse(uri).map_err(|_| format!("Invalid {scheme} URI: {uri}"))?;
    if parsed.scheme() != scheme {
        return Err(format!("Not a {} URI: {uri}", scheme.to_uppercase()));
    }
    let bucket = parsed.host_str().unwrap_or("").to_string();
    let key = parsed.path().trim_start_matches('/').to_string();
    if bucket.is_empty() || key.is_empty() {
        return Err(format!("Invalid {} URI: {uri}", scheme.to_uppercase()));
    }
    Ok((bucket, key))
}

/// External GCS: service-account JSON payload → V4 signed GET.
pub fn resolve_external_gcs_url(
    external_uri: &str,
    payload: &str,
    expires_in: u64,
    content_type: Option<&str>,
    now: DateTime<Utc>,
) -> Result<String, ArtifactAccessError> {
    resolve_external_gcs_url_with_disposition(
        external_uri,
        payload,
        expires_in,
        content_type,
        None,
        now,
    )
}

pub fn resolve_external_gcs_url_with_disposition(
    external_uri: &str,
    payload: &str,
    expires_in: u64,
    content_type: Option<&str>,
    content_disposition: Option<&str>,
    now: DateTime<Utc>,
) -> Result<String, ArtifactAccessError> {
    let (bucket, key) = parse_gcs_uri(external_uri)?;
    let signer = external_gcs_signer(payload)?;
    let builder = GcsUrlBuilder { bucket };
    builder
        .presign_get_with_response_headers(
            &signer,
            &key,
            expires_in,
            content_type,
            content_disposition,
            now,
        )
        .map_err(|error: SigningError| signing_unavailable(error.to_string()))
}

/// External S3: payload keys + provider config → SigV4 presigned GET.
pub fn resolve_external_s3_url(
    external_uri: &str,
    provider_config: &serde_json::Value,
    payload: &str,
    expires_in: u64,
    content_type: Option<&str>,
    now: DateTime<Utc>,
) -> Result<String, ArtifactAccessError> {
    resolve_external_s3_url_with_disposition(
        external_uri,
        provider_config,
        payload,
        expires_in,
        content_type,
        None,
        now,
    )
}

pub fn resolve_external_s3_url_with_disposition(
    external_uri: &str,
    provider_config: &serde_json::Value,
    payload: &str,
    expires_in: u64,
    content_type: Option<&str>,
    content_disposition: Option<&str>,
    now: DateTime<Utc>,
) -> Result<String, ArtifactAccessError> {
    let (signer, key) = external_s3_signer(external_uri, provider_config, payload)?;
    signer
        .presign_get_with_response_headers(&key, expires_in, content_type, content_disposition, now)
        .map(|presigned| presigned.url)
        .map_err(|error| signing_unavailable(error.to_string()))
}

fn external_gcs_signer(payload: &str) -> Result<KeyFileSigner, ArtifactAccessError> {
    let info: serde_json::Value = serde_json::from_str(payload)
        .map_err(|_| signing_unavailable("GCS provider connection payload cannot sign URLs."))?;
    let email = info
        .get("client_email")
        .and_then(|value| value.as_str())
        .unwrap_or("");
    let private_key = info
        .get("private_key")
        .and_then(|value| value.as_str())
        .unwrap_or("");
    KeyFileSigner::from_pkcs8_pem(email, private_key)
        .map_err(|_| signing_unavailable("GCS provider connection payload cannot sign URLs."))
}

fn external_s3_signer(
    external_uri: &str,
    provider_config: &serde_json::Value,
    payload: &str,
) -> Result<(S3Signer, String), ArtifactAccessError> {
    let (bucket, key) = parse_s3_uri(external_uri)?;
    let payload: serde_json::Value = serde_json::from_str(payload)
        .map_err(|_| signing_unavailable("S3 provider connection payload must be valid JSON."))?;
    let access_key_id = string_field(&payload, "access_key_id");
    let secret_access_key = string_field(&payload, "secret_access_key");
    let session_token =
        Some(string_field(&payload, "session_token")).filter(|token| !token.is_empty());
    if access_key_id.is_empty() || secret_access_key.is_empty() {
        return Err(signing_unavailable(
            "S3 provider connection payload must include access_key_id and secret_access_key.",
        ));
    }
    let endpoint_url =
        Some(string_field(provider_config, "endpoint_url")).filter(|value| !value.is_empty());
    let region = Some(string_field(provider_config, "region"))
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "us-east-1".to_string());
    let path_style = provider_config
        .get("path_style")
        .and_then(|value| value.as_bool())
        .unwrap_or(false);

    Ok((
        S3Signer {
            bucket,
            region,
            endpoint_url,
            access_key_id,
            secret_access_key,
            session_token,
            force_path_style: path_style,
        },
        key,
    ))
}

fn string_field(value: &serde_json::Value, field: &str) -> String {
    value
        .get(field)
        .and_then(|value| value.as_str())
        .unwrap_or("")
        .trim()
        .to_string()
}

/// The full resolve, mirroring `resolve_artifact_direct_access`'s external
/// branches (managed resolution needs the deployment store and stays with
/// the caller that owns `BlobStoreConfig`).
pub fn resolve_external_direct_access(
    inputs: &ArtifactAccessInputs,
    expires_in: i64,
    now: DateTime<Utc>,
) -> Result<ArtifactDirectAccess, ArtifactAccessError> {
    resolve_external_direct_access_with_disposition(inputs, expires_in, None, now)
}

pub fn resolve_external_direct_access_with_disposition(
    inputs: &ArtifactAccessInputs,
    expires_in: i64,
    content_disposition: Option<&str>,
    now: DateTime<Utc>,
) -> Result<ArtifactDirectAccess, ArtifactAccessError> {
    let expires_in = clamp_expires_in(expires_in);
    let capability = describe_artifact_access(inputs);
    let external_uri = inputs.external_uri.as_deref().unwrap_or("");
    let (provider_type, missing_uri_message) = match inputs.source_kind.as_str() {
        EXTERNAL_GCS_SOURCE => ("gcs", "External GCS artifact is missing its URI."),
        EXTERNAL_S3_SOURCE => ("s3", "External S3 artifact is missing its URI."),
        EXTERNAL_FILE_SOURCE => {
            return Err(reference_only_error(DATA_ACCESS_REASON_SHARED_FILESYSTEM));
        }
        other => {
            return Err(signing_unavailable(format!(
                "resolve_external_direct_access does not handle source_kind '{other}'"
            )));
        }
    };
    if external_uri.is_empty() {
        return Err(signing_unavailable(missing_uri_message));
    }
    let provider = inputs
        .provider
        .as_ref()
        .filter(|provider| provider.provider_type == provider_type);
    let Some(provider) = provider else {
        return Err(reference_only_error(DATA_ACCESS_REASON_SIGNING_UNAVAILABLE));
    };
    let Some(payload) = provider.payload.as_deref() else {
        return Err(reference_only_error(DATA_ACCESS_REASON_SIGNING_UNAVAILABLE));
    };
    let access_url = match provider_type {
        "gcs" => resolve_external_gcs_url_with_disposition(
            external_uri,
            payload,
            expires_in,
            inputs.mime_type.as_deref(),
            content_disposition,
            now,
        )?,
        _ => resolve_external_s3_url_with_disposition(
            external_uri,
            &provider.config,
            payload,
            expires_in,
            inputs.mime_type.as_deref(),
            content_disposition,
            now,
        )?,
    };
    Ok(ArtifactDirectAccess {
        delivery_kind: DELIVERY_KIND_SIGNED_URL,
        access_url,
        expires_at: now + chrono::Duration::seconds(expires_in as i64),
        data_access_kind: capability.data_access_kind,
        data_access_reason: capability.data_access_reason,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn managed(content_hash: Option<&str>) -> ArtifactAccessInputs {
        ArtifactAccessInputs {
            source_kind: MANAGED_ARTIFACT_SOURCE.to_string(),
            content_hash: content_hash.map(str::to_string),
            external_uri: None,
            mime_type: None,
            provider: None,
        }
    }

    #[test]
    fn classification_table_matches_python() {
        assert_eq!(
            describe_artifact_access(&managed(Some("abc"))),
            ArtifactAccessCapability {
                data_access_kind: DATA_ACCESS_DIRECT_URL,
                data_access_reason: DATA_ACCESS_REASON_MANAGED,
            }
        );
        assert_eq!(
            describe_artifact_access(&managed(None)).data_access_reason,
            DATA_ACCESS_REASON_SIGNING_UNAVAILABLE
        );
        let file = ArtifactAccessInputs {
            source_kind: EXTERNAL_FILE_SOURCE.to_string(),
            ..managed(None)
        };
        assert_eq!(
            describe_artifact_access(&file).data_access_reason,
            DATA_ACCESS_REASON_SHARED_FILESYSTEM
        );
        let s3_no_provider = ArtifactAccessInputs {
            source_kind: EXTERNAL_S3_SOURCE.to_string(),
            ..managed(None)
        };
        assert_eq!(
            describe_artifact_access(&s3_no_provider).data_access_reason,
            DATA_ACCESS_REASON_SIGNING_UNAVAILABLE
        );
        let unknown = ArtifactAccessInputs {
            source_kind: "mystery".to_string(),
            ..managed(None)
        };
        assert_eq!(
            describe_artifact_access(&unknown).data_access_reason,
            DATA_ACCESS_REASON_UNSUPPORTED_EXTERNAL
        );
    }

    #[test]
    fn uri_parsing_matches_python() {
        assert_eq!(
            parse_s3_uri("s3://bucket/some/key.bin").unwrap(),
            ("bucket".to_string(), "some/key.bin".to_string())
        );
        assert!(parse_s3_uri("gs://bucket/key").is_err());
        assert!(parse_gcs_uri("gs://bucket").is_err());
        assert_eq!(clamp_expires_in(10), 60);
        assert_eq!(clamp_expires_in(7200), 3600);
    }

    #[test]
    fn s3_external_resolution_presigns_with_provider_config() {
        let inputs = ArtifactAccessInputs {
            source_kind: EXTERNAL_S3_SOURCE.to_string(),
            content_hash: None,
            external_uri: Some("s3://models/checkpoints/best.pt".to_string()),
            mime_type: Some("application/octet-stream".to_string()),
            provider: Some(ProviderAccessInputs {
                provider_type: "s3".to_string(),
                config: serde_json::json!({
                    "endpoint_url": "http://127.0.0.1:9000",
                    "region": "us-east-1",
                    "path_style": true,
                }),
                payload: Some(
                    serde_json::json!({
                        "access_key_id": "AKIDEXAMPLE",
                        "secret_access_key": "secret",
                    })
                    .to_string(),
                ),
            }),
        };
        let now = chrono::DateTime::parse_from_rfc3339("2026-07-06T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let access = resolve_external_direct_access(&inputs, 600, now).expect("resolves");
        assert_eq!(access.delivery_kind, DELIVERY_KIND_SIGNED_URL);
        assert!(access
            .access_url
            .starts_with("http://127.0.0.1:9000/models/"));
        assert!(access.access_url.contains("X-Amz-Signature="));
        assert!(access
            .access_url
            .contains("response-content-type=application%2Foctet-stream"));
        assert_eq!(
            access.data_access_reason,
            DATA_ACCESS_REASON_EXTERNAL_OBJECT_STORE
        );

        // Missing provider → the 409 reference-only error.
        let mut no_provider = inputs.clone();
        no_provider.provider = None;
        let error = resolve_external_direct_access(&no_provider, 600, now).unwrap_err();
        assert_eq!(error.status_code(), 409);
        assert_eq!(error.error_code(), "artifact_reference_only");
    }
}
