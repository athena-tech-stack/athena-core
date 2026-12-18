//! Blob-store configuration from `MANAGED_ARTIFACT_STORE_*` and
//! `CODE_BUNDLE_STORE_*` environment variables for S3 and GCS.

use crate::errors::SigningError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreRole {
    ManagedArtifact,
    CodeBundle,
    InspectorBundle,
}

impl StoreRole {
    fn env_prefix(self) -> &'static str {
        match self {
            Self::ManagedArtifact => "MANAGED_ARTIFACT_STORE",
            Self::CodeBundle | Self::InspectorBundle => "CODE_BUNDLE_STORE",
        }
    }

    pub fn describe(self) -> &'static str {
        match self {
            Self::ManagedArtifact => "managed artifact store",
            Self::CodeBundle => "code bundle store",
            Self::InspectorBundle => "inspector bundle store",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GcsSigningConfig {
    KeyFile { credentials_path: String },
    IamCredentials { service_account_email: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlobStoreConfig {
    S3 {
        bucket: String,
        prefix: String,
        region: String,
        endpoint_url: Option<String>,
        public_endpoint_url: Option<String>,
        runner_endpoint_url: Option<String>,
        access_key_id: Option<String>,
        secret_access_key: Option<String>,
        session_token: Option<String>,
        force_path_style: bool,
    },
    Gcs {
        bucket: String,
        prefix: String,
        signing: GcsSigningConfig,
    },
}

impl BlobStoreConfig {
    /// Resolve one store role from an env lookup (injectable for tests).
    pub fn resolve(
        role: StoreRole,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self, SigningError> {
        let prefix = role.env_prefix();
        let var = |suffix: &str| {
            env(&format!("{prefix}_{suffix}"))
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let required = |suffix: &str| {
            var(suffix).ok_or_else(|| {
                SigningError::Config(format!(
                    "{prefix}_{suffix} is required in resolved storage configuration."
                ))
            })
        };

        let provider = var("PROVIDER").ok_or_else(|| {
            SigningError::Config(format!("{prefix}_PROVIDER must be explicitly set."))
        })?;
        match provider.as_str() {
            "s3" => {
                let bucket = var("S3_BUCKET").ok_or_else(|| {
                    SigningError::Config(format!("{prefix}_S3_BUCKET must be explicitly set."))
                })?;
                let access_key_id = var("S3_ACCESS_KEY_ID");
                let secret_access_key = var("S3_SECRET_ACCESS_KEY");
                let session_token = var("S3_SESSION_TOKEN");
                validate_s3_credentials(
                    prefix,
                    access_key_id.as_deref(),
                    secret_access_key.as_deref(),
                    session_token.as_deref(),
                    env,
                )?;
                let endpoint = |suffix: &str| {
                    var(suffix)
                        .map(|value| canonical_http_origin(&format!("{prefix}_{suffix}"), &value))
                        .transpose()
                };
                let endpoint_url = endpoint("S3_ENDPOINT_URL")?;
                let public_endpoint_url = endpoint("S3_PUBLIC_ENDPOINT_URL")?;
                let runner_endpoint_url = endpoint("S3_RUNNER_ENDPOINT_URL")?;
                if role == StoreRole::ManagedArtifact
                    && runner_endpoint_url.is_none()
                    && public_endpoint_url
                        .as_deref()
                        .or(endpoint_url.as_deref())
                        .is_some_and(endpoint_is_loopback)
                {
                    return Err(SigningError::Config(format!(
                        "{prefix}_S3_RUNNER_ENDPOINT_URL must be set when the signed public endpoint is loopback."
                    )));
                }
                Ok(Self::S3 {
                    bucket,
                    prefix: required("S3_PREFIX")?,
                    region: required("S3_REGION")?,
                    endpoint_url,
                    public_endpoint_url,
                    runner_endpoint_url,
                    access_key_id,
                    secret_access_key,
                    session_token,
                    force_path_style: parse_bool(
                        &format!("{prefix}_S3_FORCE_PATH_STYLE"),
                        &required("S3_FORCE_PATH_STYLE")?,
                    )?,
                })
            }
            "gcs" => {
                let bucket = var("GCS_BUCKET").ok_or_else(|| {
                    SigningError::Config(format!("{prefix}_GCS_BUCKET must be explicitly set."))
                })?;
                let signing = resolve_gcs_signing(env)?;
                Ok(Self::Gcs {
                    bucket,
                    prefix: required("GCS_PREFIX")?,
                    signing,
                })
            }
            other => Err(SigningError::Config(format!(
                "Unsupported blob-store provider '{other}' for {}.",
                role.describe()
            ))),
        }
    }

    /// The object-key prefix join, matching `BlobStore._make_key`
    /// (prefix and key trimmed of slashes, joined with one).
    pub fn make_object_key(&self, key: &str) -> String {
        let prefix = match self {
            Self::S3 { prefix, .. } | Self::Gcs { prefix, .. } => prefix,
        };
        crate::keys::make_object_key(prefix, key)
    }
}

fn validate_s3_credentials(
    prefix: &str,
    access_key_id: Option<&str>,
    secret_access_key: Option<&str>,
    session_token: Option<&str>,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<(), SigningError> {
    if access_key_id.is_some() != secret_access_key.is_some() {
        return Err(SigningError::Config(format!(
            "{prefix} S3 role credentials must include both access key ID and secret access key."
        )));
    }
    if session_token.is_some() && access_key_id.is_none() {
        return Err(SigningError::Config(format!(
            "{prefix}_S3_SESSION_TOKEN requires {prefix}_S3_ACCESS_KEY_ID and {prefix}_S3_SECRET_ACCESS_KEY."
        )));
    }

    // Explicit role credentials win over the ambient AWS chain. Only inspect
    // the environment pair when it is the credential source this role will
    // actually use; a partial pair is guaranteed to fail before the default
    // provider chain can run.
    if access_key_id.is_none() {
        let ambient = |name: &str| {
            env(name)
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let ambient_access_key = ambient("AWS_ACCESS_KEY_ID");
        let ambient_secret_key = ambient("AWS_SECRET_ACCESS_KEY");
        if ambient_access_key.is_some() != ambient_secret_key.is_some() {
            return Err(SigningError::Config(
                "AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be configured together."
                    .to_string(),
            ));
        }
    }
    Ok(())
}

fn resolve_gcs_signing(
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<GcsSigningConfig, SigningError> {
    let value = |name: &str| {
        env(name)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    };
    let credentials_path = value("GOOGLE_APPLICATION_CREDENTIALS");
    let service_account_email = value("ATHENA_GCS_SIGNING_SERVICE_ACCOUNT");
    match (credentials_path, service_account_email) {
        (Some(credentials_path), None) => {
            crate::gcs::key_file_signer_from_path(&credentials_path)?;
            Ok(GcsSigningConfig::KeyFile { credentials_path })
        }
        (None, Some(service_account_email)) => Ok(GcsSigningConfig::IamCredentials {
            service_account_email: crate::gcs::canonical_service_account_email(
                &service_account_email,
            )?,
        }),
        (Some(_), Some(_)) => Err(SigningError::Config(
            "GCS signing must configure exactly one of GOOGLE_APPLICATION_CREDENTIALS or ATHENA_GCS_SIGNING_SERVICE_ACCOUNT."
                .to_string(),
        )),
        (None, None) => Err(SigningError::Config(
            "GCS signing requires exactly one of GOOGLE_APPLICATION_CREDENTIALS or ATHENA_GCS_SIGNING_SERVICE_ACCOUNT."
                .to_string(),
        )),
    }
}

fn canonical_http_origin(name: &str, value: &str) -> Result<String, SigningError> {
    let parsed = url::Url::parse(value)
        .map_err(|_| SigningError::Config(format!("{name} must be an absolute HTTP(S) origin.")))?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(SigningError::Config(format!(
            "{name} must be an absolute HTTP(S) origin."
        )));
    }
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.path() != "/"
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(SigningError::Config(format!(
            "{name} must contain only an HTTP(S) scheme, host, and optional port."
        )));
    }
    Ok(parsed.origin().ascii_serialization())
}

fn endpoint_is_loopback(value: &str) -> bool {
    let Ok(parsed) = url::Url::parse(value) else {
        return false;
    };
    let Some(host) = parsed.host_str() else {
        return false;
    };
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

fn parse_bool(name: &str, raw: &str) -> Result<bool, SigningError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(SigningError::Config(format!("{name} must be a boolean."))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rsa::pkcs8::{EncodePrivateKey, LineEnding};
    use rsa::RsaPrivateKey;
    use std::collections::HashMap;

    fn env_from(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let mut map: HashMap<String, String> = [
            ("MANAGED_ARTIFACT_STORE_S3_PREFIX", "artifacts"),
            ("MANAGED_ARTIFACT_STORE_S3_REGION", "us-east-1"),
            ("MANAGED_ARTIFACT_STORE_S3_FORCE_PATH_STYLE", "true"),
            ("MANAGED_ARTIFACT_STORE_GCS_PREFIX", "artifacts"),
            ("CODE_BUNDLE_STORE_S3_PREFIX", "code-bundles"),
            ("CODE_BUNDLE_STORE_S3_REGION", "us-east-1"),
            ("CODE_BUNDLE_STORE_S3_FORCE_PATH_STYLE", "true"),
            ("CODE_BUNDLE_STORE_GCS_PREFIX", "code-bundles"),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
        map.extend(
            pairs
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string())),
        );
        move |name: &str| map.get(name).cloned()
    }

    fn write_service_account_key_file() -> std::path::PathBuf {
        let private_key =
            RsaPrivateKey::new(&mut rsa::rand_core::OsRng, 2048).expect("test key generation");
        let private_key = private_key
            .to_pkcs8_pem(LineEnding::LF)
            .expect("test key encoding");
        let path = std::env::temp_dir().join(format!(
            "athena-gcs-service-account-{}-{}.json",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time")
                .as_nanos()
        ));
        std::fs::write(
            &path,
            serde_json::json!({
                "type": "service_account",
                "client_email": "signer@athena-test.iam.gserviceaccount.com",
                "private_key": private_key.to_string(),
            })
            .to_string(),
        )
        .expect("write test service-account key");
        path
    }

    #[test]
    fn resolved_storage_requires_all_selected_provider_settings() {
        let values = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3"),
            ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "test-bucket"),
        ]);
        for missing in [
            "MANAGED_ARTIFACT_STORE_S3_PREFIX",
            "MANAGED_ARTIFACT_STORE_S3_REGION",
            "MANAGED_ARTIFACT_STORE_S3_FORCE_PATH_STYLE",
        ] {
            let error = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &|name| {
                if name == missing {
                    None
                } else {
                    values(name)
                }
            })
            .expect_err("the storage layer must not choose deployment defaults");
            assert!(error.to_string().contains(missing));
        }
    }

    #[test]
    fn resolves_explicit_s3_configuration() {
        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3"),
            ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "athena-artifacts"),
        ]);
        let config = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env).unwrap();
        assert_eq!(
            config,
            BlobStoreConfig::S3 {
                bucket: "athena-artifacts".to_string(),
                prefix: "artifacts".to_string(),
                region: "us-east-1".to_string(),
                endpoint_url: None,
                public_endpoint_url: None,
                runner_endpoint_url: None,
                access_key_id: None,
                secret_access_key: None,
                session_token: None,
                force_path_style: true,
            }
        );
    }

    #[test]
    fn s3_explicit_credentials_must_be_a_complete_pair() {
        for (name, value, expected) in [
            (
                "MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID",
                "access",
                "both access key ID and secret access key",
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_SECRET_ACCESS_KEY",
                "secret",
                "both access key ID and secret access key",
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_SESSION_TOKEN",
                "session",
                "S3_SESSION_TOKEN requires",
            ),
        ] {
            let env = env_from(&[
                ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3"),
                ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "athena-artifacts"),
                (name, value),
            ]);
            let error = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env)
                .expect_err("partial S3 credentials must fail")
                .to_string();
            assert!(error.contains(expected), "unexpected error: {error}");
        }

        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3"),
            ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "athena-artifacts"),
            ("MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID", "access"),
            ("MANAGED_ARTIFACT_STORE_S3_SECRET_ACCESS_KEY", "secret"),
            ("MANAGED_ARTIFACT_STORE_S3_SESSION_TOKEN", "session"),
        ]);
        BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env)
            .expect("complete explicit S3 credentials");
    }

    #[test]
    fn active_ambient_s3_credentials_must_be_a_complete_pair() {
        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3"),
            ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "athena-artifacts"),
            ("AWS_ACCESS_KEY_ID", "access"),
        ]);
        let error = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env)
            .expect_err("partial ambient S3 credentials must fail")
            .to_string();
        assert!(error.contains("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY"));

        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3"),
            ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "athena-artifacts"),
            ("AWS_ACCESS_KEY_ID", "access"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
        ]);
        BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env)
            .expect("complete ambient S3 credentials");
    }

    #[test]
    fn resolves_gcs_roles_with_the_shared_json_key_file() {
        let key_file = write_service_account_key_file();
        let key_file = key_file.to_string_lossy().into_owned();
        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "gcs"),
            ("MANAGED_ARTIFACT_STORE_GCS_BUCKET", "athena-artifacts"),
            ("CODE_BUNDLE_STORE_PROVIDER", "gcs"),
            ("CODE_BUNDLE_STORE_GCS_BUCKET", "athena-bundles"),
            ("GOOGLE_APPLICATION_CREDENTIALS", &key_file),
        ]);
        let managed = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env).unwrap();
        assert_eq!(
            managed,
            BlobStoreConfig::Gcs {
                bucket: "athena-artifacts".to_string(),
                prefix: "artifacts".to_string(),
                signing: GcsSigningConfig::KeyFile {
                    credentials_path: key_file.clone(),
                },
            }
        );
        let bundles = BlobStoreConfig::resolve(StoreRole::CodeBundle, &env).unwrap();
        assert_eq!(
            bundles,
            BlobStoreConfig::Gcs {
                bucket: "athena-bundles".to_string(),
                prefix: "code-bundles".to_string(),
                signing: GcsSigningConfig::KeyFile {
                    credentials_path: key_file.clone(),
                },
            }
        );
        std::fs::remove_file(key_file).expect("remove test key file");
    }

    #[test]
    fn resolves_gcs_iam_signing_identity_canonically() {
        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "gcs"),
            ("MANAGED_ARTIFACT_STORE_GCS_BUCKET", "athena-artifacts"),
            (
                "ATHENA_GCS_SIGNING_SERVICE_ACCOUNT",
                "  Runtime@Athena-Test.IAM.GServiceAccount.Com ",
            ),
        ]);
        let config = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env).unwrap();
        assert_eq!(
            config,
            BlobStoreConfig::Gcs {
                bucket: "athena-artifacts".to_string(),
                prefix: "artifacts".to_string(),
                signing: GcsSigningConfig::IamCredentials {
                    service_account_email: "runtime@athena-test.iam.gserviceaccount.com"
                        .to_string(),
                },
            }
        );
    }

    #[test]
    fn gcs_requires_exactly_one_signing_mode() {
        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "gcs"),
            ("MANAGED_ARTIFACT_STORE_GCS_BUCKET", "athena-artifacts"),
        ]);
        let error = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env)
            .expect_err("GCS without a signing mode must fail")
            .to_string();
        assert!(error.contains("exactly one"));

        let key_file = write_service_account_key_file();
        let key_file_string = key_file.to_string_lossy().into_owned();
        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "gcs"),
            ("MANAGED_ARTIFACT_STORE_GCS_BUCKET", "athena-artifacts"),
            ("GOOGLE_APPLICATION_CREDENTIALS", &key_file_string),
            (
                "ATHENA_GCS_SIGNING_SERVICE_ACCOUNT",
                "runtime@athena-test.iam.gserviceaccount.com",
            ),
        ]);
        let error = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env)
            .expect_err("GCS with two signing modes must fail")
            .to_string();
        std::fs::remove_file(key_file).unwrap();
        assert!(error.contains("exactly one"));
    }

    #[test]
    fn gcs_iam_signing_identity_must_be_a_service_account_email() {
        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "gcs"),
            ("MANAGED_ARTIFACT_STORE_GCS_BUCKET", "athena-artifacts"),
            ("ATHENA_GCS_SIGNING_SERVICE_ACCOUNT", "user@example.com"),
        ]);
        let error = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env)
            .expect_err("non-service-account IAM identity must fail")
            .to_string();
        assert!(error.contains("valid gserviceaccount.com email"));
    }

    #[test]
    fn gcs_key_file_must_exist_and_contain_signing_credentials() {
        let missing = std::env::temp_dir().join(format!(
            "athena-missing-gcs-credentials-{}-{}.json",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let missing_string = missing.to_string_lossy().into_owned();
        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "gcs"),
            ("MANAGED_ARTIFACT_STORE_GCS_BUCKET", "athena-artifacts"),
            ("GOOGLE_APPLICATION_CREDENTIALS", &missing_string),
        ]);
        let error = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env)
            .expect_err("missing GCS key file must fail")
            .to_string();
        assert!(error.contains("failed to read GCS credentials"));

        let malformed = std::env::temp_dir().join(format!(
            "athena-malformed-gcs-credentials-{}-{}.json",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(
            &malformed,
            r#"{"type":"service_account","client_email":"sa@example.test"}"#,
        )
        .unwrap();
        let malformed_string = malformed.to_string_lossy().into_owned();
        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "gcs"),
            ("MANAGED_ARTIFACT_STORE_GCS_BUCKET", "athena-artifacts"),
            ("GOOGLE_APPLICATION_CREDENTIALS", &malformed_string),
        ]);
        let error = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env)
            .expect_err("GCS key without private_key must fail")
            .to_string();
        std::fs::remove_file(&malformed).unwrap();
        assert!(error.contains("missing private_key"));

        let non_service = std::env::temp_dir().join(format!(
            "athena-non-service-gcs-credentials-{}-{}.json",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(&non_service, r#"{"type":"authorized_user"}"#).unwrap();
        let non_service_string = non_service.to_string_lossy().into_owned();
        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "gcs"),
            ("MANAGED_ARTIFACT_STORE_GCS_BUCKET", "athena-artifacts"),
            ("GOOGLE_APPLICATION_CREDENTIALS", &non_service_string),
        ]);
        let error = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env)
            .expect_err("non-service-account GCS credentials must fail")
            .to_string();
        std::fs::remove_file(&non_service).unwrap();
        assert!(error.contains("type=service_account"));
    }

    #[test]
    fn missing_provider_and_bucket_error_like_python() {
        let env = env_from(&[]);
        let error = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env).unwrap_err();
        assert!(error
            .to_string()
            .contains("MANAGED_ARTIFACT_STORE_PROVIDER must be explicitly set."));

        let env = env_from(&[("CODE_BUNDLE_STORE_PROVIDER", "s3")]);
        let error = BlobStoreConfig::resolve(StoreRole::CodeBundle, &env).unwrap_err();
        assert!(error
            .to_string()
            .contains("CODE_BUNDLE_STORE_S3_BUCKET must be explicitly set."));
    }

    #[test]
    fn unsupported_provider_is_rejected() {
        let env = env_from(&[("MANAGED_ARTIFACT_STORE_PROVIDER", "azure")]);
        let error = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env).unwrap_err();
        assert!(error
            .to_string()
            .contains("Unsupported blob-store provider"));
    }

    #[test]
    fn loopback_public_endpoint_requires_an_explicit_runner_endpoint() {
        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3"),
            ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "b"),
            (
                "MANAGED_ARTIFACT_STORE_S3_PUBLIC_ENDPOINT_URL",
                "http://localhost:9000",
            ),
        ]);
        let error = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env)
            .expect_err("runner endpoint is required");
        assert!(error
            .to_string()
            .contains("MANAGED_ARTIFACT_STORE_S3_RUNNER_ENDPOINT_URL must be set"));
    }

    #[test]
    fn resolves_distinct_public_and_runner_endpoints() {
        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3"),
            ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "b"),
            (
                "MANAGED_ARTIFACT_STORE_S3_PUBLIC_ENDPOINT_URL",
                "http://localhost:9000",
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_RUNNER_ENDPOINT_URL",
                "http://host.docker.internal:9000",
            ),
        ]);
        let config = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env).unwrap();
        let BlobStoreConfig::S3 {
            public_endpoint_url,
            runner_endpoint_url,
            ..
        } = config
        else {
            panic!("expected s3");
        };
        assert_eq!(
            public_endpoint_url.as_deref(),
            Some("http://localhost:9000")
        );
        assert_eq!(
            runner_endpoint_url.as_deref(),
            Some("http://host.docker.internal:9000")
        );
    }

    #[test]
    fn endpoint_urls_must_be_absolute_http_origins() {
        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3"),
            ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "b"),
            (
                "MANAGED_ARTIFACT_STORE_S3_RUNNER_ENDPOINT_URL",
                "minio:9000",
            ),
        ]);
        let error = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env)
            .expect_err("relative endpoint must fail");
        assert!(error.to_string().contains("absolute HTTP(S) origin"));
    }

    #[test]
    fn endpoint_origins_are_canonicalized_when_loaded() {
        let env = env_from(&[
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3"),
            ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "b"),
            (
                "MANAGED_ARTIFACT_STORE_S3_ENDPOINT_URL",
                "HTTP://S3.EXAMPLE.TEST:80/",
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_PUBLIC_ENDPOINT_URL",
                "HTTPS://PUBLIC.EXAMPLE.TEST:443/",
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_RUNNER_ENDPOINT_URL",
                "HTTP://HOST.DOCKER.INTERNAL:80/",
            ),
        ]);
        let config = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env)
            .expect("canonical S3 endpoint origins");
        let BlobStoreConfig::S3 {
            endpoint_url,
            public_endpoint_url,
            runner_endpoint_url,
            ..
        } = config
        else {
            panic!("expected S3 config");
        };
        assert_eq!(endpoint_url.as_deref(), Some("http://s3.example.test"));
        assert_eq!(
            public_endpoint_url.as_deref(),
            Some("https://public.example.test")
        );
        assert_eq!(
            runner_endpoint_url.as_deref(),
            Some("http://host.docker.internal")
        );
    }

    #[test]
    fn endpoint_origins_reject_non_origin_components_without_echoing_values() {
        for value in [
            "https://user:do-not-log@s3.example.test",
            "https://s3.example.test/path",
            "https://s3.example.test?token=do-not-log",
            "https://s3.example.test/#do-not-log",
        ] {
            let env = env_from(&[
                ("CODE_BUNDLE_STORE_PROVIDER", "s3"),
                ("CODE_BUNDLE_STORE_S3_BUCKET", "b"),
                ("CODE_BUNDLE_STORE_S3_ENDPOINT_URL", value),
            ]);
            let error = BlobStoreConfig::resolve(StoreRole::CodeBundle, &env)
                .expect_err("non-origin endpoint must fail")
                .to_string();
            assert!(error.contains("CODE_BUNDLE_STORE_S3_ENDPOINT_URL"));
            assert!(!error.contains(value));
            assert!(!error.contains("do-not-log"));
        }
    }

    #[test]
    fn force_path_style_only_false_disables() {
        let base = [
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3"),
            ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "b"),
        ];
        for (raw, expected) in [
            ("false", false),
            ("FALSE", false),
            ("true", true),
            ("1", true),
        ] {
            let mut pairs = base.to_vec();
            pairs.push(("MANAGED_ARTIFACT_STORE_S3_FORCE_PATH_STYLE", raw));
            let env = env_from(&pairs);
            let config = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env).unwrap();
            let BlobStoreConfig::S3 {
                force_path_style, ..
            } = config
            else {
                panic!("expected s3");
            };
            assert_eq!(force_path_style, expected, "raw={raw}");
        }
        let mut pairs = base.to_vec();
        pairs.push(("MANAGED_ARTIFACT_STORE_S3_FORCE_PATH_STYLE", "sometimes"));
        let error = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env_from(&pairs))
            .expect_err("invalid boolean");
        assert!(error.to_string().contains("must be a boolean"));
    }
}
