use super::*;
use aws_credential_types::provider::error::CredentialsError;
#[cfg(test)]
use serde_json::json;

#[derive(Clone, Copy)]
pub(super) enum SignedUrlAudience {
    Internal,
    Public,
    Runner,
}

fn parse_role(role: &str) -> Result<StoreRole, Response> {
    match role {
        "managed_artifact" => Ok(StoreRole::ManagedArtifact),
        "code_bundle" => Ok(StoreRole::CodeBundle),
        "inspector_bundle" => Ok(StoreRole::InspectorBundle),
        other => Err(error_response(
            StatusCode::BAD_REQUEST,
            &format!("unknown store role '{other}'"),
        )),
    }
}

/// Internal server-owned copy from a staging key to its durable key.
pub(crate) async fn presigned_role_copy(
    state: &DataPlaneState,
    role: StoreRole,
    source_key: &str,
    dest_key: &str,
    content_type: Option<&str>,
) -> Result<(String, Vec<(String, String)>), Response> {
    let config = state.resolve(role).map_err(signing_error_response)?;
    let source_object = config.make_object_key(source_key);
    let dest_object = config.make_object_key(dest_key);
    match &config {
        BlobStoreConfig::S3 { .. } => {
            let signer = match s3_signer_for(state, &config, SignedUrlAudience::Internal).await {
                Ok(signer) => signer,
                Err(error) => return Err(signing_error_response(error)),
            };
            signer
                .presign_copy(&source_object, &dest_object, 300, content_type, Utc::now())
                .map(|presigned| (presigned.url, presigned.headers))
                .map_err(|error| error_response(StatusCode::BAD_REQUEST, &error.to_string()))
        }
        BlobStoreConfig::Gcs { .. } => gcs_presign_copy(
            state,
            &config,
            &source_object,
            &dest_object,
            300,
            content_type,
            Utc::now(),
        )
        .await
        .map_err(signing_error_response),
    }
}

pub(crate) async fn presigned_role_create(
    state: &DataPlaneState,
    role: StoreRole,
    key: &str,
    content_type: Option<&str>,
) -> Result<(String, Vec<(String, String)>), Response> {
    let config = state.resolve(role).map_err(signing_error_response)?;
    let object_key = config.make_object_key(key);
    let expires = managed_upload_url_expires_seconds(state);
    match &config {
        BlobStoreConfig::S3 { .. } => {
            let signer = s3_signer_for(state, &config, SignedUrlAudience::Public)
                .await
                .map_err(signing_error_response)?;
            signer
                .presign_create(&object_key, expires, content_type, Utc::now())
                .map(|signed| (signed.url, signed.headers))
                .map_err(signing_error_response)
        }
        BlobStoreConfig::Gcs {
            bucket, signing, ..
        } => {
            let signer = gcs_request_signer(signing).map_err(signing_error_response)?;
            let (request, headers) = GcsUrlBuilder {
                bucket: bucket.clone(),
            }
            .prepare_create(
                signer.service_account_email(),
                &object_key,
                expires,
                content_type,
                Utc::now(),
            )
            .map_err(signing_error_response)?;
            finish_gcs_request(state, signer, request)
                .await
                .map(|url| (url, headers))
                .map_err(signing_error_response)
        }
    }
}

pub(crate) async fn presigned_role_put(
    state: &DataPlaneState,
    role: StoreRole,
    key: &str,
    content_type: Option<&str>,
) -> Result<(String, Vec<(String, String)>, String), Response> {
    presigned_role_put_for_audience(state, role, key, content_type, SignedUrlAudience::Public)
        .await
        .map_err(signing_error_response)
}

pub(crate) async fn presigned_managed_internal_put(
    state: &DataPlaneState,
    key: &str,
    content_type: Option<&str>,
) -> Result<(String, Vec<(String, String)>, String), SigningError> {
    presigned_role_put_for_audience(
        state,
        StoreRole::ManagedArtifact,
        key,
        content_type,
        SignedUrlAudience::Internal,
    )
    .await
}

async fn presigned_role_put_for_audience(
    state: &DataPlaneState,
    role: StoreRole,
    key: &str,
    content_type: Option<&str>,
    audience: SignedUrlAudience,
) -> Result<(String, Vec<(String, String)>, String), SigningError> {
    // Main intentionally gives direct artifact and code-bundle uploads a long
    // window. Both stores share this setting so URL expiry and abandoned-upload
    // recovery use the same clock.
    let expires = managed_upload_url_expires_seconds(state);
    let config = state.resolve(role)?;
    let object_key = config.make_object_key(key);
    let expires_at = (Utc::now() + chrono::Duration::seconds(expires as i64)).to_rfc3339();
    match &config {
        BlobStoreConfig::S3 { .. } => {
            let signer = s3_signer_for(state, &config, audience).await?;
            signer
                .presign_put(&object_key, expires, content_type, Utc::now())
                .map(|presigned| (presigned.url, presigned.headers, expires_at))
        }
        BlobStoreConfig::Gcs { .. } => {
            let content_type_value = content_type.unwrap_or("application/octet-stream");
            gcs_presign_put(
                state,
                &config,
                &object_key,
                expires,
                content_type,
                Utc::now(),
            )
            .await
            .map(|url| {
                (
                    url,
                    vec![("Content-Type".to_string(), content_type_value.to_string())],
                    expires_at,
                )
            })
        }
    }
}

/// Caller-facing DELETE capability for one configured store.
pub(crate) async fn presigned_role_delete(
    state: &DataPlaneState,
    role: StoreRole,
    key: &str,
) -> Result<String, Response> {
    presigned_role_delete_for_audience(state, role, key, SignedUrlAudience::Public).await
}

/// Internal server-owned DELETE URL for one configured store.
pub(crate) async fn presigned_role_internal_delete(
    state: &DataPlaneState,
    role: StoreRole,
    key: &str,
) -> Result<String, Response> {
    presigned_role_delete_for_audience(state, role, key, SignedUrlAudience::Internal).await
}

async fn presigned_role_delete_for_audience(
    state: &DataPlaneState,
    role: StoreRole,
    key: &str,
    audience: SignedUrlAudience,
) -> Result<String, Response> {
    let config = state.resolve(role).map_err(signing_error_response)?;
    let object_key = config.make_object_key(key);
    match &config {
        BlobStoreConfig::S3 { .. } => {
            let signer = match s3_signer_for(state, &config, audience).await {
                Ok(signer) => signer,
                Err(error) => return Err(signing_error_response(error)),
            };
            signer
                .presign_delete(&object_key, 300, Utc::now())
                .map(|presigned| presigned.url)
                .map_err(|error| error_response(StatusCode::BAD_REQUEST, &error.to_string()))
        }
        BlobStoreConfig::Gcs { .. } => {
            gcs_presign_delete(state, &config, &object_key, 300, Utc::now())
                .await
                .map_err(signing_error_response)
        }
    }
}

/// Caller-facing GET URL for one managed-artifact key.
pub(crate) async fn presigned_managed_get_url(
    state: &DataPlaneState,
    key: &str,
    expires_in_seconds: u64,
) -> Result<String, Response> {
    presigned_role_get_url(state, StoreRole::ManagedArtifact, key, expires_in_seconds).await
}

pub(crate) async fn presigned_managed_copy(
    state: &DataPlaneState,
    source_key: &str,
    dest_key: &str,
    content_type: Option<&str>,
) -> Result<(String, Vec<(String, String)>), Response> {
    presigned_role_copy(
        state,
        StoreRole::ManagedArtifact,
        source_key,
        dest_key,
        content_type,
    )
    .await
}

/// Server-owned cleanup URL for a managed-artifact key.
pub(crate) async fn presigned_managed_delete(
    state: &DataPlaneState,
    key: &str,
) -> Result<String, Response> {
    presigned_role_internal_delete(state, StoreRole::ManagedArtifact, key).await
}

pub(crate) async fn presigned_managed_runner_put(
    state: &DataPlaneState,
    key: &str,
    content_type: Option<&str>,
) -> Result<(String, Vec<(String, String)>, String), Response> {
    presigned_role_put_for_audience(
        state,
        StoreRole::ManagedArtifact,
        key,
        content_type,
        SignedUrlAudience::Runner,
    )
    .await
    .map_err(signing_error_response)
}

pub(crate) async fn presigned_role_get_url(
    state: &DataPlaneState,
    role: StoreRole,
    key: &str,
    expires_in_seconds: u64,
) -> Result<String, Response> {
    presigned_role_get_url_for_audience(
        state,
        role,
        key,
        expires_in_seconds,
        SignedUrlAudience::Public,
    )
    .await
    .map_err(signing_error_response)
}

/// Internal server-owned GET URL for one configured store.
pub(crate) async fn presigned_role_internal_get_url(
    state: &DataPlaneState,
    role: StoreRole,
    key: &str,
    expires_in_seconds: u64,
) -> Result<String, SigningError> {
    presigned_role_get_url_for_audience(
        state,
        role,
        key,
        expires_in_seconds,
        SignedUrlAudience::Internal,
    )
    .await
}

async fn presigned_role_get_url_for_audience(
    state: &DataPlaneState,
    role: StoreRole,
    key: &str,
    expires_in_seconds: u64,
    audience: SignedUrlAudience,
) -> Result<String, SigningError> {
    let config = state.resolve(role)?;
    let object_key = config.make_object_key(key);
    match &config {
        BlobStoreConfig::S3 { .. } => {
            let signer = s3_signer_for(state, &config, audience).await?;
            signer
                .presign_get(&object_key, expires_in_seconds, None, Utc::now())
                .map(|presigned| presigned.url)
        }
        BlobStoreConfig::Gcs { .. } => {
            gcs_presign_get(
                state,
                &config,
                &object_key,
                expires_in_seconds,
                None,
                Utc::now(),
            )
            .await
        }
    }
}

pub(crate) async fn presigned_managed_runner_get_url(
    state: &DataPlaneState,
    key: &str,
    expires_in_seconds: u64,
) -> Result<String, Response> {
    presigned_role_get_url_for_audience(
        state,
        StoreRole::ManagedArtifact,
        key,
        expires_in_seconds,
        SignedUrlAudience::Runner,
    )
    .await
    .map_err(signing_error_response)
}

pub(crate) async fn presigned_managed_internal_get_url(
    state: &DataPlaneState,
    key: &str,
    expires_in_seconds: u64,
) -> Result<String, SigningError> {
    presigned_role_internal_get_url(state, StoreRole::ManagedArtifact, key, expires_in_seconds)
        .await
}

async fn presigned_role_health_get_url(
    state: &DataPlaneState,
    role: StoreRole,
) -> Result<String, Response> {
    presigned_role_internal_get_url(state, role, "__athena_healthcheck__", 60)
        .await
        .map_err(signing_error_response)
}

/// Serve-time reachability check for configured durable stores. A signed GET
/// for a deliberately absent key proves signing, DNS/TLS, bucket routing, and
/// read authorization; a normal object-not-found response is healthy while a
/// missing bucket or any authorization/server failure is fatal.
pub async fn validate_durable_storage(state: &DataPlaneState) -> Result<(), String> {
    let mut roles = vec![StoreRole::ManagedArtifact];
    if state.code_bundle_store.configured() {
        roles.push(StoreRole::CodeBundle);
    }
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()
        .map_err(|error| format!("durable storage probe client failed: {error}"))?;
    for role in roles {
        let url = presigned_role_health_get_url(state, role)
            .await
            .map_err(|_| format!("could not sign {} health probe", role.describe()))?;
        let response = client
            .get(url)
            .send()
            .await
            .map_err(|error| format!("{} is unreachable: {error}", role.describe()))?;
        if response.status().is_success() {
            continue;
        }
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        if !durable_probe_response_is_healthy(status, &body) {
            return Err(format!(
                "{} health probe failed with HTTP {status}",
                role.describe()
            ));
        }
    }
    Ok(())
}

fn durable_probe_response_is_healthy(status: StatusCode, body: &str) -> bool {
    if status.is_success() {
        return true;
    }
    let normalized = body.to_ascii_lowercase();
    status == StatusCode::NOT_FOUND
        && !normalized.contains("nosuchbucket")
        && !normalized.contains("bucket does not exist")
        && !normalized.contains("specified bucket does not exist")
}

pub(super) async fn presign_get(
    State(state): State<DataPlaneState>,
    crate::ApiJson(request): crate::ApiJson<PresignGetRequest>,
) -> Response {
    let role = match parse_role(&request.role) {
        Ok(role) => role,
        Err(response) => return response,
    };
    let config = match state.resolve(role) {
        Ok(config) => config,
        Err(error) => return signing_error_response(error),
    };
    let object_key = config.make_object_key(&request.key);
    match &config {
        BlobStoreConfig::S3 { .. } => match s3_signer(&state, &config).await {
            Ok(signer) => respond(signer.presign_get(
                &object_key,
                request.expires_in_seconds,
                request.response_content_type.as_deref(),
                Utc::now(),
            )),
            Err(error) => signing_error_response(error),
        },
        BlobStoreConfig::Gcs { .. } => {
            let expires_at =
                Utc::now() + chrono::Duration::seconds(request.expires_in_seconds as i64);
            match gcs_presign_get(
                &state,
                &config,
                &object_key,
                request.expires_in_seconds,
                request.response_content_type.as_deref(),
                Utc::now(),
            )
            .await
            {
                Ok(url) => (
                    StatusCode::OK,
                    Json(PresignResponse {
                        url,
                        headers: Vec::new(),
                        expires_at: expires_at.to_rfc3339(),
                    }),
                )
                    .into_response(),
                Err(error) => signing_error_response(error),
            }
        }
    }
}

pub(super) async fn presign_put(
    State(state): State<DataPlaneState>,
    crate::ApiJson(request): crate::ApiJson<PresignPutRequest>,
) -> Response {
    let role = match parse_role(&request.role) {
        Ok(role) => role,
        Err(response) => return response,
    };
    let config = match state.resolve(role) {
        Ok(config) => config,
        Err(error) => return signing_error_response(error),
    };
    let object_key = config.make_object_key(&request.key);
    match &config {
        BlobStoreConfig::S3 { .. } => match s3_signer(&state, &config).await {
            Ok(signer) => respond(signer.presign_put(
                &object_key,
                request.expires_in_seconds,
                request.content_type.as_deref(),
                Utc::now(),
            )),
            Err(error) => signing_error_response(error),
        },
        BlobStoreConfig::Gcs { .. } => {
            let content_type = request
                .content_type
                .clone()
                .unwrap_or_else(|| "application/octet-stream".to_string());
            let expires_at =
                Utc::now() + chrono::Duration::seconds(request.expires_in_seconds as i64);
            match gcs_presign_put(
                &state,
                &config,
                &object_key,
                request.expires_in_seconds,
                Some(&content_type),
                Utc::now(),
            )
            .await
            {
                Ok(url) => (
                    StatusCode::OK,
                    Json(PresignResponse {
                        url,
                        headers: vec![("Content-Type".to_string(), content_type)],
                        expires_at: expires_at.to_rfc3339(),
                    }),
                )
                    .into_response(),
                Err(error) => signing_error_response(error),
            }
        }
    }
}

pub(super) async fn presign_delete(
    State(state): State<DataPlaneState>,
    crate::ApiJson(request): crate::ApiJson<PresignDeleteRequest>,
) -> Response {
    let role = match parse_role(&request.role) {
        Ok(role) => role,
        Err(response) => return response,
    };
    let expires_in_seconds = 300;
    match presigned_role_delete(&state, role, &request.key).await {
        Ok(url) => (
            StatusCode::OK,
            Json(PresignResponse {
                url,
                headers: Vec::new(),
                expires_at: (Utc::now() + chrono::Duration::seconds(expires_in_seconds))
                    .to_rfc3339(),
            }),
        )
            .into_response(),
        Err(response) => response,
    }
}

fn respond(
    result: Result<athena_data_plane::PresignedUrl, athena_data_plane::SigningError>,
) -> Response {
    match result {
        Ok(presigned) => (
            StatusCode::OK,
            Json(PresignResponse {
                url: presigned.url,
                headers: presigned.headers,
                expires_at: presigned.expires_at.to_rfc3339(),
            }),
        )
            .into_response(),
        Err(error) => error_response(StatusCode::BAD_REQUEST, &error.to_string()),
    }
}

pub(super) async fn s3_signer(
    state: &DataPlaneState,
    config: &BlobStoreConfig,
) -> Result<S3Signer, SigningError> {
    s3_signer_for(state, config, SignedUrlAudience::Public).await
}

pub(super) async fn s3_signer_for(
    state: &DataPlaneState,
    config: &BlobStoreConfig,
    audience: SignedUrlAudience,
) -> Result<S3Signer, SigningError> {
    let BlobStoreConfig::S3 {
        bucket,
        region,
        endpoint_url,
        public_endpoint_url,
        runner_endpoint_url,
        access_key_id,
        secret_access_key,
        session_token,
        force_path_style,
        ..
    } = config
    else {
        unreachable!("caller matched provider");
    };
    let (access_key_id, secret_access_key, session_token) = if access_key_id.is_some()
        || secret_access_key.is_some()
    {
        let access_key_id = access_key_id.clone().ok_or_else(|| {
            SigningError::Config(
                "S3 role credentials must include both access key ID and secret access key"
                    .to_string(),
            )
        })?;
        let secret_access_key = secret_access_key.clone().ok_or_else(|| {
            SigningError::Config(
                "S3 role credentials must include both access key ID and secret access key"
                    .to_string(),
            )
        })?;
        (access_key_id, secret_access_key, session_token.clone())
    } else {
        let ambient_access_key = state.env_value("AWS_ACCESS_KEY_ID");
        let ambient_secret_key = state.env_value("AWS_SECRET_ACCESS_KEY");
        if ambient_access_key.is_some() || ambient_secret_key.is_some() {
            let access_key_id = ambient_access_key.ok_or_else(|| {
                    SigningError::Config("AWS environment credentials must include both access key ID and secret access key".to_string())
                })?;
            let secret_access_key = ambient_secret_key.ok_or_else(|| {
                    SigningError::Config("AWS environment credentials must include both access key ID and secret access key".to_string())
                })?;
            let session_token = state.env_value("AWS_SESSION_TOKEN");
            (access_key_id, secret_access_key, session_token)
        } else {
            if !state.allow_ambient_aws_credentials {
                return Err(SigningError::Config(
                    "S3 presigning could not resolve AWS credentials".to_string(),
                ));
            }
            let provider = state
                .aws_credentials_provider
                .get_or_init(|| async { DefaultCredentialsChain::builder().build().await })
                .await;
            let credentials =
                provider
                    .provide_credentials()
                    .await
                    .map_err(|error| match error {
                        CredentialsError::ProviderTimedOut(_) => {
                            SigningError::Transient("S3 credential provider timed out".to_string())
                        }
                        _ => SigningError::Config(format!(
                            "S3 presigning could not resolve AWS credentials: {error}"
                        )),
                    })?;
            (
                credentials.access_key_id().to_string(),
                credentials.secret_access_key().to_string(),
                credentials.session_token().map(str::to_string),
            )
        }
    };
    Ok(S3Signer {
        bucket: bucket.clone(),
        region: region.clone(),
        endpoint_url: match audience {
            SignedUrlAudience::Internal => {
                endpoint_url.clone().or_else(|| public_endpoint_url.clone())
            }
            SignedUrlAudience::Public => {
                public_endpoint_url.clone().or_else(|| endpoint_url.clone())
            }
            SignedUrlAudience::Runner => runner_endpoint_url
                .clone()
                .or_else(|| public_endpoint_url.clone())
                .or_else(|| endpoint_url.clone()),
        },
        access_key_id,
        secret_access_key,
        force_path_style: *force_path_style,
        session_token,
    })
}

enum GcsRequestSigner<'a> {
    KeyFile(KeyFileSigner),
    Iam(&'a str),
}

impl GcsRequestSigner<'_> {
    fn service_account_email(&self) -> &str {
        match self {
            Self::KeyFile(signer) => signer.service_account_email(),
            Self::Iam(service_account_email) => service_account_email,
        }
    }
}

fn gcs_request_signer(signing: &GcsSigningConfig) -> Result<GcsRequestSigner<'_>, SigningError> {
    match signing {
        GcsSigningConfig::KeyFile { credentials_path } => {
            athena_data_plane::gcs::key_file_signer_from_path(credentials_path)
                .map(GcsRequestSigner::KeyFile)
        }
        GcsSigningConfig::IamCredentials {
            service_account_email,
        } => Ok(GcsRequestSigner::Iam(service_account_email)),
    }
}

async fn finish_gcs_request(
    state: &DataPlaneState,
    signer: GcsRequestSigner<'_>,
    request: GcsSigningRequest,
) -> Result<String, SigningError> {
    match signer {
        GcsRequestSigner::KeyFile(signer) => request.sign_with(&signer),
        GcsRequestSigner::Iam(service_account_email) => {
            let signer = state
                .gcs_iam_signer
                .get_or_try_init(|| async {
                    gcs_iam::GcsIamSigner::production(service_account_email)
                })
                .await?;
            if signer.service_account_email() != service_account_email {
                return Err(SigningError::Config(
                    "GCS signing service account changed after startup".to_string(),
                ));
            }
            let signature = signer.sign(request.string_to_sign()).await?;
            request.finish(&signature)
        }
    }
}

pub(super) async fn gcs_presign_get(
    state: &DataPlaneState,
    config: &BlobStoreConfig,
    key: &str,
    expires_in_seconds: u64,
    response_content_type: Option<&str>,
    now: chrono::DateTime<Utc>,
) -> Result<String, SigningError> {
    gcs_presign_get_with_response_headers(
        state,
        config,
        key,
        expires_in_seconds,
        response_content_type,
        None,
        now,
    )
    .await
}

pub(super) async fn gcs_presign_get_with_response_headers(
    state: &DataPlaneState,
    config: &BlobStoreConfig,
    key: &str,
    expires_in_seconds: u64,
    response_content_type: Option<&str>,
    response_content_disposition: Option<&str>,
    now: chrono::DateTime<Utc>,
) -> Result<String, SigningError> {
    let BlobStoreConfig::Gcs {
        bucket, signing, ..
    } = config
    else {
        unreachable!("caller matched provider");
    };
    let signer = gcs_request_signer(signing)?;
    let request = GcsUrlBuilder {
        bucket: bucket.clone(),
    }
    .prepare_get_with_response_headers(
        signer.service_account_email(),
        key,
        expires_in_seconds,
        response_content_type,
        response_content_disposition,
        now,
    )?;
    finish_gcs_request(state, signer, request).await
}

async fn gcs_presign_put(
    state: &DataPlaneState,
    config: &BlobStoreConfig,
    key: &str,
    expires_in_seconds: u64,
    content_type: Option<&str>,
    now: chrono::DateTime<Utc>,
) -> Result<String, SigningError> {
    let BlobStoreConfig::Gcs {
        bucket, signing, ..
    } = config
    else {
        unreachable!("caller matched provider");
    };
    let signer = gcs_request_signer(signing)?;
    let request = GcsUrlBuilder {
        bucket: bucket.clone(),
    }
    .prepare_put(
        signer.service_account_email(),
        key,
        expires_in_seconds,
        content_type,
        now,
    )?;
    finish_gcs_request(state, signer, request).await
}

async fn gcs_presign_delete(
    state: &DataPlaneState,
    config: &BlobStoreConfig,
    key: &str,
    expires_in_seconds: u64,
    now: chrono::DateTime<Utc>,
) -> Result<String, SigningError> {
    let BlobStoreConfig::Gcs {
        bucket, signing, ..
    } = config
    else {
        unreachable!("caller matched provider");
    };
    let signer = gcs_request_signer(signing)?;
    let request = GcsUrlBuilder {
        bucket: bucket.clone(),
    }
    .prepare_delete(signer.service_account_email(), key, expires_in_seconds, now)?;
    finish_gcs_request(state, signer, request).await
}

#[allow(clippy::too_many_arguments)]
async fn gcs_presign_copy(
    state: &DataPlaneState,
    config: &BlobStoreConfig,
    source_key: &str,
    dest_key: &str,
    expires_in_seconds: u64,
    content_type: Option<&str>,
    now: chrono::DateTime<Utc>,
) -> Result<(String, Vec<(String, String)>), SigningError> {
    let BlobStoreConfig::Gcs {
        bucket, signing, ..
    } = config
    else {
        unreachable!("caller matched provider");
    };
    let signer = gcs_request_signer(signing)?;
    let (request, headers) = GcsUrlBuilder {
        bucket: bucket.clone(),
    }
    .prepare_copy(
        signer.service_account_email(),
        source_key,
        dest_key,
        expires_in_seconds,
        content_type,
        now,
    )?;
    finish_gcs_request(state, signer, request)
        .await
        .map(|url| (url, headers))
}

pub(crate) fn signing_error_response(error: SigningError) -> Response {
    let status = match error {
        SigningError::Invalid(_) => StatusCode::BAD_REQUEST,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    };
    error_response(status, &error.to_string())
}

pub(super) fn error_response(status: StatusCode, detail: &str) -> Response {
    crate::ApplicationError::known_from_status(status, detail).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tower::ServiceExt;

    fn minio_state() -> DataPlaneState {
        DataPlaneState::from_pairs(vec![
            (
                "MANAGED_ARTIFACT_STORE_PROVIDER".to_string(),
                "s3".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_BUCKET".to_string(),
                "athena-dev".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_ENDPOINT_URL".to_string(),
                "http://minio:9000".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_PUBLIC_ENDPOINT_URL".to_string(),
                "http://localhost:9000".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_RUNNER_ENDPOINT_URL".to_string(),
                "http://host.docker.internal:9000".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID".to_string(),
                "athena".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_SECRET_ACCESS_KEY".to_string(),
                "athena-secret".to_string(),
            ),
        ])
    }

    async fn post_json(
        state: DataPlaneState,
        path: &str,
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        let response = routes(state)
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri(path)
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(body.to_string()))
                    .expect("request"),
            )
            .await
            .expect("response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    #[tokio::test]
    async fn presigns_get_with_store_prefix_applied() {
        let (status, body) = post_json(
            minio_state(),
            "/v1/data-plane/presign-get",
            json!({
                "role": "managed_artifact",
                "key": "labs/l1/sha256/ab/cd/abcd",
                "expires_in_seconds": 900,
                "response_content_type": "application/json",
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let url = body["url"].as_str().expect("url");
        assert!(url
            .starts_with("http://localhost:9000/athena-dev/artifacts/labs/l1/sha256/ab/cd/abcd?"));
        assert!(url.contains("X-Amz-Signature="));
        assert!(body["expires_at"].as_str().is_some());
    }

    #[tokio::test]
    async fn transfer_capabilities_use_the_selected_network_audience() {
        let state = minio_state();
        let public = crate::data_plane::presigned_managed_transfer_get_url(
            &state,
            "labs/l1/blob",
            300,
            crate::data_plane::ArtifactTransferAudience::Public,
        )
        .await
        .expect("public get URL");
        let runner = crate::data_plane::presigned_managed_transfer_get_url(
            &state,
            "labs/l1/blob",
            300,
            crate::data_plane::ArtifactTransferAudience::Runner,
        )
        .await
        .expect("runner get URL");
        let (public_put, _, _) = crate::data_plane::presigned_managed_transfer_put(
            &state,
            "staging/public",
            None,
            crate::data_plane::ArtifactTransferAudience::Public,
        )
        .await
        .expect("public put URL");
        let (runner_put, _, _) = crate::data_plane::presigned_managed_transfer_put(
            &state,
            "staging/runner",
            None,
            crate::data_plane::ArtifactTransferAudience::Runner,
        )
        .await
        .expect("runner put URL");

        assert!(public.starts_with("http://localhost:9000/"));
        assert!(public_put.starts_with("http://localhost:9000/"));
        assert!(runner.starts_with("http://host.docker.internal:9000/"));
        assert!(runner_put.starts_with("http://host.docker.internal:9000/"));
    }

    #[tokio::test]
    async fn public_and_server_owned_s3_operations_use_exact_audience_origins() {
        let state = minio_state();
        let public_get =
            presigned_role_get_url(&state, StoreRole::ManagedArtifact, "labs/l1/blob", 300)
                .await
                .expect("public get URL");
        let (public_put, _, _) =
            presigned_role_put(&state, StoreRole::ManagedArtifact, "staging/public", None)
                .await
                .expect("public put URL");
        let public_delete =
            presigned_role_delete(&state, StoreRole::ManagedArtifact, "staging/public")
                .await
                .expect("public delete URL");

        let internal_get = presigned_managed_internal_get_url(&state, "labs/l1/blob", 300)
            .await
            .expect("internal get URL");
        let (internal_put, _, _) = presigned_role_put_for_audience(
            &state,
            StoreRole::ManagedArtifact,
            "staging/internal",
            None,
            SignedUrlAudience::Internal,
        )
        .await
        .expect("internal put URL");
        let internal_delete = presigned_managed_delete(&state, "staging/internal")
            .await
            .expect("internal delete URL");
        let (internal_copy, _) =
            presigned_managed_copy(&state, "staging/internal", "labs/l1/blob", None)
                .await
                .expect("internal copy URL");

        for url in [public_get, public_put, public_delete] {
            assert!(url.starts_with("http://localhost:9000/"));
        }
        for url in [internal_get, internal_put, internal_delete, internal_copy] {
            assert!(url.starts_with("http://minio:9000/"));
        }
    }

    #[tokio::test]
    async fn durable_health_probe_prefers_internal_s3_endpoint_with_public_fallback() {
        let internal = presigned_role_health_get_url(&minio_state(), StoreRole::ManagedArtifact)
            .await
            .expect("internal health URL");
        assert!(internal.starts_with("http://minio:9000/"));

        let state_without_internal_endpoint = DataPlaneState::from_pairs(vec![
            (
                "MANAGED_ARTIFACT_STORE_PROVIDER".to_string(),
                "s3".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_BUCKET".to_string(),
                "athena-dev".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_PUBLIC_ENDPOINT_URL".to_string(),
                "http://storage.example.test".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_RUNNER_ENDPOINT_URL".to_string(),
                "http://runner-storage.example.test".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID".to_string(),
                "athena".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_SECRET_ACCESS_KEY".to_string(),
                "athena-secret".to_string(),
            ),
        ]);
        let fallback = presigned_role_health_get_url(
            &state_without_internal_endpoint,
            StoreRole::ManagedArtifact,
        )
        .await
        .expect("fallback health URL");
        assert!(fallback.starts_with("http://storage.example.test/"));
    }

    #[tokio::test]
    async fn s3_presigning_preserves_role_scoped_temporary_credentials() {
        let state = DataPlaneState::from_pairs(vec![
            (
                "MANAGED_ARTIFACT_STORE_PROVIDER".to_string(),
                "s3".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_BUCKET".to_string(),
                "athena-dev".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID".to_string(),
                "temporary-key".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_SECRET_ACCESS_KEY".to_string(),
                "temporary-secret".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_SESSION_TOKEN".to_string(),
                "temporary-token".to_string(),
            ),
        ]);
        let (status, body) = post_json(
            state,
            "/v1/data-plane/presign-get",
            json!({ "role": "managed_artifact", "key": "k", "expires_in_seconds": 300 }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let url = body["url"].as_str().expect("url");
        assert!(url.contains("X-Amz-Credential=temporary-key%2F"));
        assert!(url.contains("X-Amz-Security-Token=temporary-token"));
    }

    #[tokio::test]
    async fn s3_presigning_uses_standard_aws_environment_credentials() {
        let state = DataPlaneState::from_pairs(vec![
            (
                "MANAGED_ARTIFACT_STORE_PROVIDER".to_string(),
                "s3".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_BUCKET".to_string(),
                "athena-dev".to_string(),
            ),
            ("AWS_ACCESS_KEY_ID".to_string(), "ambient-key".to_string()),
            (
                "AWS_SECRET_ACCESS_KEY".to_string(),
                "ambient-secret".to_string(),
            ),
            ("AWS_SESSION_TOKEN".to_string(), "ambient-token".to_string()),
        ]);
        let (status, body) = post_json(
            state,
            "/v1/data-plane/presign-get",
            json!({ "role": "managed_artifact", "key": "k", "expires_in_seconds": 300 }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let url = body["url"].as_str().expect("url");
        assert!(url.contains("X-Amz-Credential=ambient-key%2F"));
        assert!(url.contains("X-Amz-Security-Token=ambient-token"));
    }

    #[tokio::test]
    async fn s3_presigning_rejects_partial_role_credentials() {
        let state = DataPlaneState::from_pairs(vec![
            (
                "MANAGED_ARTIFACT_STORE_PROVIDER".to_string(),
                "s3".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_BUCKET".to_string(),
                "athena-dev".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID".to_string(),
                "incomplete".to_string(),
            ),
        ]);
        let (status, body) = post_json(
            state,
            "/v1/data-plane/presign-get",
            json!({ "role": "managed_artifact", "key": "k", "expires_in_seconds": 300 }),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body["failure"]["message"]
            .as_str()
            .expect("error")
            .contains("both access key ID and secret access key"));
    }

    #[tokio::test]
    async fn presign_put_returns_required_headers() {
        let (status, body) = post_json(
            minio_state(),
            "/v1/data-plane/presign-put",
            json!({
                "role": "managed_artifact",
                "key": "staging/x",
                "expires_in_seconds": 300,
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["headers"][0][0].as_str(), Some("Content-Type"),);
        assert_eq!(
            body["headers"][0][1].as_str(),
            Some("application/octet-stream"),
        );
    }

    #[tokio::test]
    async fn presign_delete_supports_code_bundle_cleanup() {
        let state = DataPlaneState::from_pairs(vec![
            (
                "MANAGED_ARTIFACT_STORE_PROVIDER".to_string(),
                "s3".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_BUCKET".to_string(),
                "athena-dev".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID".to_string(),
                "athena".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_SECRET_ACCESS_KEY".to_string(),
                "athena-secret".to_string(),
            ),
            ("CODE_BUNDLE_STORE_PROVIDER".to_string(), "s3".to_string()),
            (
                "CODE_BUNDLE_STORE_S3_BUCKET".to_string(),
                "athena-bundles".to_string(),
            ),
            (
                "CODE_BUNDLE_STORE_S3_ACCESS_KEY_ID".to_string(),
                "athena".to_string(),
            ),
            (
                "CODE_BUNDLE_STORE_S3_SECRET_ACCESS_KEY".to_string(),
                "athena-secret".to_string(),
            ),
        ]);
        let (status, body) = post_json(
            state,
            "/v1/data-plane/presign-delete",
            json!({
                "role": "code_bundle",
                "key": "code-bundle-uploads/test/payload.tar.gz",
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let url = body["url"].as_str().expect("delete URL");
        assert!(url.contains("athena-bundles/code-bundles/code-bundle-uploads/test/payload.tar.gz"));
        assert!(url.contains("X-Amz-Signature="));
    }

    #[tokio::test]
    async fn managed_upload_presign_uses_the_configured_main_lifetime() {
        let state = DataPlaneState::from_pairs(vec![
            (
                "MANAGED_ARTIFACT_STORE_PROVIDER".to_string(),
                "s3".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_BUCKET".to_string(),
                "athena-dev".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID".to_string(),
                "athena".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_SECRET_ACCESS_KEY".to_string(),
                "athena-secret".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_UPLOAD_URL_EXPIRES_SECONDS".to_string(),
                "7200".to_string(),
            ),
        ]);
        let (url, _, _) = presigned_role_put(
            &state,
            StoreRole::ManagedArtifact,
            "staging/configured",
            None,
        )
        .await
        .expect("presigned upload");
        assert!(url.contains("X-Amz-Expires=7200"));
    }

    #[tokio::test]
    async fn unknown_role_and_missing_config_are_client_errors() {
        let (status, body) = post_json(
            minio_state(),
            "/v1/data-plane/presign-get",
            json!({ "role": "bogus", "key": "k", "expires_in_seconds": 300 }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["failure"]["message"]
            .as_str()
            .unwrap()
            .contains("unknown store role"));

        let (status, body) = post_json(
            minio_state(),
            "/v1/data-plane/presign-get",
            json!({ "role": "code_bundle", "key": "k", "expires_in_seconds": 300 }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["failure"]["message"]
            .as_str()
            .unwrap()
            .contains("CODE_BUNDLE_STORE_PROVIDER must be explicitly set."));
    }

    #[test]
    fn durable_health_probe_accepts_missing_objects_but_not_missing_buckets() {
        assert!(durable_probe_response_is_healthy(
            StatusCode::NOT_FOUND,
            "<Code>NoSuchKey</Code>"
        ));
        assert!(!durable_probe_response_is_healthy(
            StatusCode::NOT_FOUND,
            "<Code>NoSuchBucket</Code>"
        ));
        assert!(!durable_probe_response_is_healthy(
            StatusCode::FORBIDDEN,
            "AccessDenied"
        ));
    }
}
