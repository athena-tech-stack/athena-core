//! Shared authenticated REST client for CLI control-plane operations.
//!
//! Endpoint commands use typed gRPC. REST covers bootstrap, code-bundle
//! registration, and the application tool API used by the MCP adapter.

use std::{
    collections::BTreeMap,
    path::Path,
    process::Stdio,
    sync::{Arc, RwLock},
    time::Duration,
};

use athena_core_control::discovery_model::ExecutionBackend;
use reqwest::{Method, StatusCode};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::credentials::{
    normalize_server_url, CredentialError, CredentialPaths, EndpointCredential, UserCredential,
};

// The server allows 60 seconds for preparation plus 30 seconds for endpoint delivery.
const INITIAL_SESSION_REPOSITORY_APPEND_TIMEOUT: Duration = Duration::from_secs(100);
const CODE_BUNDLE_NETWORK_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Debug, thiserror::Error)]
pub enum ControlClientError {
    #[error(transparent)]
    Credential(#[from] CredentialError),
    #[error("control request failed: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("control request returned HTTP {status}: {detail}")]
    Http {
        status: u16,
        detail: String,
        failure: Option<athena_core_control::Failure>,
    },
    #[error("control response is invalid: {0}")]
    Contract(String),
    #[error("authentication did not complete: {0}")]
    Authentication(String),
    #[error("control request was cancelled")]
    Cancelled,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EndpointBackend {
    pub id: Uuid,
    pub backend: ExecutionBackend,
    pub status: Option<String>,
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ComputeEndpoint {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub pool_id: Uuid,
    pub compute_identity_id: Option<Uuid>,
    pub kind: String,
    pub name: String,
    pub status: String,
    pub limit: Option<u32>,
    pub connection_generation: u64,
    pub backends: Vec<EndpointBackend>,
}

#[derive(Clone, Deserialize)]
pub struct RuntimeAuth {
    pub access_token: String,
    pub refresh_token: String,
    pub token_type: String,
    pub actor_type: String,
    pub actor_id: Uuid,
    pub expires_at: String,
}

impl std::fmt::Debug for RuntimeAuth {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RuntimeAuth")
            .field("access_token", &"<redacted>")
            .field("refresh_token", &"<redacted>")
            .field("token_type", &self.token_type)
            .field("actor_type", &self.actor_type)
            .field("actor_id", &self.actor_id)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct EnrollmentResponse {
    pub endpoint: ComputeEndpoint,
    pub runtime_auth: RuntimeAuth,
    pub repositories: Vec<RepositoryBinding>,
    pub dashboard_url: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RepositoryBinding {
    pub workspace_id: Uuid,
    pub workspace_name: String,
    pub repo_url: String,
    pub local_path: String,
    pub created_workspace: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct BackendDeclaration {
    pub backend: ExecutionBackend,
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RepositoryDeclaration {
    pub git_remote: String,
    pub canonical_remote_name: String,
    pub name: String,
    pub local_path: String,
    pub last_commit_sha: Option<String>,
    pub current_branch: Option<String>,
    pub is_dirty: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct EnrollmentRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kubernetes_config: Option<athena_core_control::kubernetes::KubernetesInstallationConfig>,
    pub kind: String,
    pub launch_id: Uuid,
    pub endpoint_instance_id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_connection_generation: Option<u64>,
    pub name: String,
    pub machine_id: String,
    pub limit: Option<u32>,
    pub backends: Vec<BackendDeclaration>,
    pub repositories: Vec<RepositoryDeclaration>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lab_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool_ref:
        Option<athena_proto::json::ProtoJson<athena_proto::execution::v1::ComputePoolRef>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct CreatedLab {
    pub id: Uuid,
    pub name: String,
    pub slug: String,
    pub initial_session_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct LabSummary {
    pub id: Uuid,
    pub name: String,
    pub slug: String,
    pub daemon_status: String,
}

#[derive(Debug, Deserialize)]
struct LabsResponse {
    labs: Vec<LabSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRepositorySelection {
    pub canonical_ref: String,
    pub branch_name: String,
}

impl SessionRepositorySelection {
    pub(crate) fn is_valid(&self) -> bool {
        !self.canonical_ref.trim().is_empty()
            && !self.canonical_ref.contains('\0')
            && !self.branch_name.trim().is_empty()
            && !self.branch_name.contains('\0')
    }
}

#[derive(Debug, Serialize)]
struct CreateLabRequest<'a> {
    name: &'a str,
}

#[derive(Debug, Serialize)]
struct AppendSessionRepositoriesRequest<'a> {
    idempotency_key: &'a str,
    repos: &'a [SessionRepositorySelection],
}

#[derive(Debug, Deserialize)]
struct SessionMutationResponse {
    id: Uuid,
}

#[derive(Debug, Serialize)]
struct CodeBundleIdentityRequest<'a> {
    lab_id: Uuid,
    repo_url: &'a str,
    commit_sha: &'a str,
    content_hash: &'a str,
    size_bytes: i64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CodeBundleRecord {
    bundle_id: Uuid,
    storage_key: String,
    content_hash: String,
    size_bytes: i64,
    archive_format: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CodeBundleUploadPreparation {
    upload_required: bool,
    storage_key: String,
    upload_id: Option<Uuid>,
    upload_url: Option<String>,
    upload_headers: BTreeMap<String, String>,
    #[allow(dead_code)]
    expires_at: Option<String>,
    code_bundle: Option<CodeBundleRecord>,
}

#[derive(Debug, Serialize)]
struct CodeBundleRegistrationRequest<'a> {
    lab_id: Uuid,
    repo_url: &'a str,
    commit_sha: &'a str,
    content_hash: &'a str,
    size_bytes: i64,
    upload_id: Uuid,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CodeBundleRegistrationResponse {
    code_bundle: CodeBundleRecord,
}

#[derive(Clone)]
pub struct ControlClient {
    server_url: String,
    bearer_token: Arc<RwLock<Option<String>>>,
    http: reqwest::Client,
}

impl std::fmt::Debug for ControlClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ControlClient")
            .field("server_url", &self.server_url)
            .field(
                "bearer_token",
                &self
                    .bearer_token
                    .read()
                    .expect("control client bearer lock poisoned")
                    .as_ref()
                    .map(|_| "<redacted>"),
            )
            .finish_non_exhaustive()
    }
}

impl ControlClient {
    pub async fn upload_inspector_bundle(
        &self,
        binding_id: Uuid,
        revision: &str,
        bytes: Vec<u8>,
    ) -> Result<(), ControlClientError> {
        use athena_core_control::inspector_bundle::{
            CommitInspectorBundle, InspectorBundlePreparation, PrepareInspectorBundle,
        };
        let preparation: InspectorBundlePreparation = self
            .post(
                "compute/inspector-bundles/uploads",
                &PrepareInspectorBundle {
                    binding_id,
                    revision: revision.to_owned(),
                    size_bytes: bytes.len() as u64,
                },
            )
            .await?;
        let InspectorBundlePreparation::Upload {
            upload_id,
            url,
            headers,
        } = preparation
        else {
            return Ok(());
        };
        let mut upload = self
            .http
            .put(url)
            .timeout(Duration::from_secs(120))
            .body(bytes);
        for (name, value) in headers {
            upload = upload.header(name, value);
        }
        let response = upload.send().await.map_err(|_| {
            ControlClientError::Contract("inspector bundle upload transport failed".into())
        })?;
        // A retried create-only PUT can find the bytes from the previous attempt.
        // Commit still verifies the stored object before accepting this revision.
        if !response.status().is_success()
            && response.status() != reqwest::StatusCode::PRECONDITION_FAILED
        {
            return Err(ControlClientError::Contract(
                "inspector bundle upload failed".into(),
            ));
        }
        let _: Value = self
            .request_with_timeout(
                Method::POST,
                "compute/inspector-bundles/commit",
                Some(&CommitInspectorBundle {
                    upload_id,
                    binding_id,
                }),
                Some(Duration::from_secs(150)),
            )
            .await?;
        Ok(())
    }

    pub fn new(server_url: &str, bearer_token: Option<String>) -> Result<Self, ControlClientError> {
        Ok(Self {
            server_url: normalize_server_url(server_url)?,
            bearer_token: Arc::new(RwLock::new(bearer_token)),
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(10))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
        })
    }

    pub fn server_url(&self) -> &str {
        &self.server_url
    }

    pub fn set_bearer_token(&self, token: String) {
        *self
            .bearer_token
            .write()
            .expect("control client bearer lock poisoned") = Some(token);
    }

    pub async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T, ControlClientError> {
        self.request(Method::GET, path, None::<&Value>).await
    }

    pub(crate) async fn resolve_scanner_image(
        &self,
        request: &athena_core_control::image_specs::ResolveImageRequest,
    ) -> Result<athena_core_control::image_specs::ResolveImageResponse, ControlClientError> {
        // The scanner startup deadline owns this whole operation.
        self.request_with_timeout(Method::POST, "compute/images/resolve", Some(request), None)
            .await
    }

    pub async fn post<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T, ControlClientError> {
        self.request(Method::POST, path, Some(body)).await
    }

    async fn request<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
    ) -> Result<T, ControlClientError> {
        self.request_with_timeout(method, path, body, Some(Duration::from_secs(30)))
            .await
    }

    async fn request_with_timeout<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
        timeout: Option<Duration>,
    ) -> Result<T, ControlClientError> {
        let response = self.send(method, path, body, timeout).await?;
        let status = response.status();
        let bytes = response.bytes().await?;
        if !status.is_success() {
            let payload = serde_json::from_slice::<Value>(&bytes).ok();
            let failure = payload
                .as_ref()
                .and_then(|payload| payload.get("failure"))
                .cloned()
                .and_then(|failure| {
                    serde_json::from_value::<athena_core_control::Failure>(failure).ok()
                })
                .filter(|failure| failure.validate().is_ok());
            let detail = failure
                .as_ref()
                .map(|failure| failure.message.clone())
                .or_else(|| {
                    payload
                        .as_ref()
                        .and_then(|payload| payload.get("detail"))
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .unwrap_or_else(|| String::from_utf8_lossy(&bytes).trim().to_owned());
            return Err(ControlClientError::Http {
                status: status.as_u16(),
                detail,
                failure,
            });
        }
        serde_json::from_slice(&bytes)
            .map_err(|error| ControlClientError::Contract(error.to_string()))
    }

    async fn send<B: Serialize + ?Sized>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
        timeout: Option<Duration>,
    ) -> Result<reqwest::Response, ControlClientError> {
        let url = format!(
            "{}/api/{}",
            self.server_url,
            path.trim().trim_start_matches('/')
        );
        let mut request = self.http.request(method, url);
        let bearer_token = self
            .bearer_token
            .read()
            .expect("control client bearer lock poisoned")
            .clone();
        if let Some(token) = bearer_token
            .as_deref()
            .map(str::trim)
            .filter(|token| !token.is_empty())
        {
            request = request.bearer_auth(token);
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        if let Some(timeout) = timeout {
            request = request.timeout(timeout);
        }
        Ok(request.send().await?)
    }

    pub(crate) async fn ensure_code_bundle(
        &self,
        lab_id: Uuid,
        repo_url: &str,
        commit_sha: &str,
        content_hash: &str,
        size_bytes: u64,
        archive_path: &Path,
        cancellation: &CancellationToken,
    ) -> Result<(), ControlClientError> {
        let registered_size = i64::try_from(size_bytes).map_err(|_| {
            ControlClientError::Contract("code bundle is too large to register".to_owned())
        })?;
        let identity = CodeBundleIdentityRequest {
            lab_id,
            repo_url,
            commit_sha,
            content_hash,
            size_bytes: registered_size,
        };
        let preparation: CodeBundleUploadPreparation = cancellable(
            cancellation,
            self.request_with_timeout(
                Method::POST,
                "code-bundles/uploads",
                Some(&identity),
                Some(CODE_BUNDLE_NETWORK_TIMEOUT),
            ),
        )
        .await?;
        if preparation.storage_key.trim().is_empty() {
            return Err(ControlClientError::Contract(
                "code bundle upload response omitted its storage key".to_owned(),
            ));
        }
        if !preparation.upload_required {
            let bundle = preparation.code_bundle.ok_or_else(|| {
                ControlClientError::Contract(
                    "reused code bundle response omitted the durable bundle".to_owned(),
                )
            })?;
            return validate_code_bundle_record(bundle, content_hash, registered_size);
        }

        let upload_id = preparation.upload_id.ok_or_else(|| {
            ControlClientError::Contract(
                "code bundle upload response omitted its upload identity".to_owned(),
            )
        })?;
        let upload_url = preparation
            .upload_url
            .filter(|url| !url.trim().is_empty())
            .ok_or_else(|| {
                ControlClientError::Contract(
                    "code bundle upload response omitted its signed URL".to_owned(),
                )
            })?;
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::CONTENT_TYPE,
            reqwest::header::HeaderValue::from_static("application/gzip"),
        );
        for (name, value) in preparation.upload_headers {
            let name =
                reqwest::header::HeaderName::from_bytes(name.as_bytes()).map_err(|error| {
                    ControlClientError::Contract(format!(
                        "code bundle upload response contained an invalid header name: {error}"
                    ))
                })?;
            let value = reqwest::header::HeaderValue::from_str(&value).map_err(|error| {
                ControlClientError::Contract(format!(
                    "code bundle upload response contained an invalid header value: {error}"
                ))
            })?;
            headers.insert(name, value);
        }
        let archive = tokio::fs::File::open(archive_path).await.map_err(|error| {
            ControlClientError::Contract(format!(
                "staged code bundle could not be opened for upload: {error}"
            ))
        })?;
        let current_size = archive.metadata().await.map_err(|error| {
            ControlClientError::Contract(format!(
                "staged code bundle metadata could not be read: {error}"
            ))
        })?;
        if current_size.len() != size_bytes {
            return Err(ControlClientError::Contract(
                "staged code bundle size changed before upload".to_owned(),
            ));
        }
        let response = cancellable(cancellation, async {
            self.http
                .put(upload_url)
                .headers(headers)
                .header(reqwest::header::CONTENT_LENGTH, size_bytes)
                .timeout(CODE_BUNDLE_NETWORK_TIMEOUT)
                .body(reqwest::Body::from(archive))
                .send()
                .await
                .map_err(ControlClientError::from)
        })
        .await?;
        if !response.status().is_success() {
            let status = response.status();
            let detail = response.text().await.unwrap_or_default();
            return Err(ControlClientError::Http {
                status: status.as_u16(),
                detail: detail.trim().to_owned(),
                failure: None,
            });
        }

        let registration = CodeBundleRegistrationRequest {
            lab_id,
            repo_url,
            commit_sha,
            content_hash,
            size_bytes: registered_size,
            upload_id,
        };
        let registered: CodeBundleRegistrationResponse = cancellable(
            cancellation,
            self.request_with_timeout(
                Method::POST,
                "code-bundles/register",
                Some(&registration),
                Some(CODE_BUNDLE_NETWORK_TIMEOUT),
            ),
        )
        .await?;
        validate_code_bundle_record(registered.code_bundle, content_hash, registered_size)
    }

    pub async fn current_user(&self) -> Result<Value, ControlClientError> {
        self.get("auth/me").await
    }

    pub async fn list_labs(&self) -> Result<Vec<LabSummary>, ControlClientError> {
        let response: LabsResponse = self.get("v1/labs").await?;
        validate_lab_summaries(&response.labs)?;
        Ok(response.labs)
    }

    pub async fn get_lab(&self, lab_id: Uuid) -> Result<LabSummary, ControlClientError> {
        let lab: LabSummary = self.get(&format!("v1/labs/{lab_id}")).await?;
        validate_lab_summaries(std::slice::from_ref(&lab))?;
        if lab.id != lab_id {
            return Err(ControlClientError::Contract(
                "lab response does not match the requested id".to_owned(),
            ));
        }
        Ok(lab)
    }

    pub async fn create_lab(&self, name: &str) -> Result<CreatedLab, ControlClientError> {
        let name = name.trim();
        if name.is_empty() {
            return Err(ControlClientError::Contract(
                "lab name must be non-empty".to_owned(),
            ));
        }
        let created: CreatedLab = self.post("v1/labs", &CreateLabRequest { name }).await?;
        if created.id.is_nil()
            || created.initial_session_id.is_nil()
            || created.name != name
            || created.slug.trim().is_empty()
        {
            return Err(ControlClientError::Contract(
                "lab creation response failed its identity fence".to_owned(),
            ));
        }
        Ok(created)
    }

    pub async fn append_session_repositories(
        &self,
        lab_id: Uuid,
        session_id: Uuid,
        idempotency_key: &str,
        repositories: &[SessionRepositorySelection],
    ) -> Result<(), ControlClientError> {
        if lab_id.is_nil()
            || session_id.is_nil()
            || idempotency_key.is_empty()
            || idempotency_key.contains('\0')
            || idempotency_key.len() > 255
        {
            return Err(ControlClientError::Contract(
                "session attachment idempotency key is invalid".to_owned(),
            ));
        }
        if repositories.is_empty() || repositories.iter().any(|repository| !repository.is_valid()) {
            return Err(ControlClientError::Contract(
                "initial session repositories are invalid".to_owned(),
            ));
        }
        let response: SessionMutationResponse = self
            .request_with_timeout(
                Method::POST,
                &format!("labs/{lab_id}/sessions/{session_id}/attachments"),
                Some(&AppendSessionRepositoriesRequest {
                    idempotency_key,
                    repos: repositories,
                }),
                Some(INITIAL_SESSION_REPOSITORY_APPEND_TIMEOUT),
            )
            .await?;
        if response.id != session_id {
            return Err(ControlClientError::Contract(
                "session attachment response changed the session identity".to_owned(),
            ));
        }
        Ok(())
    }

    pub async fn enroll(
        &self,
        request: &EnrollmentRequest,
    ) -> Result<EnrollmentResponse, ControlClientError> {
        let response: EnrollmentResponse = self.post("compute/enroll", request).await?;
        validate_enrollment(request, &response)?;
        Ok(response)
    }

    pub async fn disconnect(
        &self,
        endpoint_id: Uuid,
        generation: u64,
    ) -> Result<(), ControlClientError> {
        let response: Value = self
            .post(
                &format!("compute/endpoints/{endpoint_id}/disconnect"),
                &json!({"connection_generation": generation}),
            )
            .await?;
        if response.get("endpoint_id").and_then(Value::as_str) != Some(&endpoint_id.to_string())
            || response
                .get("connection_generation")
                .and_then(Value::as_u64)
                != Some(generation)
            || response.get("status").and_then(Value::as_str) != Some("disconnected")
        {
            return Err(ControlClientError::Contract(
                "disconnect response failed its endpoint fence".to_owned(),
            ));
        }
        Ok(())
    }

    pub async fn refresh_endpoint(
        &mut self,
        paths: &CredentialPaths,
        endpoint_id: Uuid,
    ) -> Result<EndpointCredential, ControlClientError> {
        let credential = paths.endpoint(&endpoint_id.to_string())?.ok_or_else(|| {
            ControlClientError::Authentication("credentials are missing".to_owned())
        })?;
        let response: Value = self
            .post(
                "compute/auth/refresh",
                &json!({"refresh_token": credential.refresh_token}),
            )
            .await?;
        let auth = response
            .get("runtime_auth")
            .ok_or_else(|| ControlClientError::Contract("runtime_auth is missing".to_owned()))?
            .clone();
        let auth: RuntimeAuth = serde_json::from_value(auth)
            .map_err(|error| ControlClientError::Contract(error.to_string()))?;
        validate_runtime_auth(endpoint_id, &auth)?;
        let credential = EndpointCredential {
            server_url: self.server_url.clone(),
            access_token: auth.access_token,
            refresh_token: auth.refresh_token,
        };
        paths.save_endpoint(&endpoint_id.to_string(), credential.clone())?;
        self.set_bearer_token(credential.access_token.clone());
        Ok(credential)
    }
}

async fn cancellable<T>(
    cancellation: &CancellationToken,
    operation: impl std::future::Future<Output = Result<T, ControlClientError>>,
) -> Result<T, ControlClientError> {
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(ControlClientError::Cancelled),
        result = operation => result,
    }
}

fn validate_code_bundle_record(
    bundle: CodeBundleRecord,
    expected_hash: &str,
    expected_size: i64,
) -> Result<(), ControlClientError> {
    if bundle.bundle_id.is_nil()
        || bundle.storage_key.trim().is_empty()
        || bundle.content_hash != expected_hash
        || bundle.size_bytes != expected_size
        || bundle.archive_format != "tar.gz"
    {
        return Err(ControlClientError::Contract(
            "code bundle response changed the immutable archive identity".to_owned(),
        ));
    }
    Ok(())
}

/// Validate/refresh the saved login without opening a browser or writing to
/// stdout. Machine protocols use this and ask users to run `athena login` when
/// no usable login remains.
pub(crate) async fn authenticate_saved_user(
    paths: &CredentialPaths,
    server_url: &str,
) -> Result<Option<UserCredential>, ControlClientError> {
    if let Some(credential) = paths.user(server_url)? {
        let client = ControlClient::new(server_url, Some(credential.access_token.clone()))?;
        match client.current_user().await {
            Ok(_) => return Ok(Some(credential)),
            Err(ControlClientError::Http { status: 401, .. })
                if credential.refresh_token.is_some() =>
            {
                let refresh_client = ControlClient::new(server_url, None)?;
                let response: Value = refresh_client
                    .post(
                        "auth/refresh",
                        &json!({"refresh_token": credential.refresh_token}),
                    )
                    .await?;
                let access_token = required_text(&response, "access_token")?;
                let refresh_token = response
                    .get("refresh_token")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let updated = UserCredential {
                    access_token,
                    refresh_token,
                    email: credential.email,
                };
                paths.save_user(server_url, updated.clone(), true)?;
                return Ok(Some(updated));
            }
            Err(ControlClientError::Http { status: 401, .. }) => {}
            Err(error) => return Err(error),
        }
    }

    Ok(None)
}

pub async fn ensure_user_authenticated(
    paths: &CredentialPaths,
    server_url: &str,
    web_url: Option<&str>,
) -> Result<UserCredential, ControlClientError> {
    if let Some(credential) = authenticate_saved_user(paths, server_url).await? {
        return Ok(credential);
    }

    let client = ControlClient::new(server_url, None)?;
    let session: Value = client.post("auth/login-session", &json!({})).await?;
    let session_id = required_text(&session, "session_id")?;
    let auth_url = match web_url {
        Some(web_url) => format!(
            "{}/auth/cli?session={session_id}",
            web_url.trim().trim_end_matches('/')
        ),
        None => required_text(&session, "auth_url")?,
    };
    println!("Open this URL to authenticate:\n\n  {auth_url}\n");
    try_open_browser(&auth_url).await;

    for _ in 0..300 {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let status: Value = client
            .get(&format!("auth/login-session/{session_id}"))
            .await?;
        match status.get("status").and_then(Value::as_str) {
            Some("pending") => continue,
            Some("approved") => {
                let access_token = required_text(&status, "access_token")?;
                let refresh_token = status
                    .get("refresh_token")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let authenticated = ControlClient::new(server_url, Some(access_token.clone()))?;
                let user = authenticated.current_user().await?;
                let credential = UserCredential {
                    access_token,
                    refresh_token,
                    email: user.get("email").and_then(Value::as_str).map(str::to_owned),
                };
                paths.save_user(server_url, credential.clone(), true)?;
                return Ok(credential);
            }
            Some("denied") => {
                return Err(ControlClientError::Authentication(
                    "browser login was denied".to_owned(),
                ));
            }
            Some("expired") => {
                return Err(ControlClientError::Authentication(
                    "browser login expired".to_owned(),
                ));
            }
            other => {
                return Err(ControlClientError::Contract(format!(
                    "unknown browser login status {other:?}"
                )));
            }
        }
    }
    Err(ControlClientError::Authentication(
        "browser login timed out".to_owned(),
    ))
}

fn validate_enrollment(
    request: &EnrollmentRequest,
    response: &EnrollmentResponse,
) -> Result<(), ControlClientError> {
    if response.endpoint.kind != request.kind
        || response.endpoint.connection_generation == 0
        || request
            .lab_id
            .is_some_and(|lab_id| response.endpoint.lab_id != lab_id)
        || response.runtime_auth.actor_id != response.endpoint.id
        || response.runtime_auth.token_type != "bearer"
        || response.runtime_auth.actor_type != "compute_endpoint"
    {
        return Err(ControlClientError::Contract(
            "enrollment response failed its role or identity fence".to_owned(),
        ));
    }
    let requested = request
        .backends
        .iter()
        .map(|backend| backend.backend.as_str())
        .collect::<Vec<_>>();
    let returned = response
        .endpoint
        .backends
        .iter()
        .map(|backend| backend.backend.as_str())
        .collect::<Vec<_>>();
    if requested != returned || response.endpoint.limit != request.limit {
        return Err(ControlClientError::Contract(
            "enrollment changed endpoint capabilities".to_owned(),
        ));
    }
    Ok(())
}

fn validate_lab_summaries(labs: &[LabSummary]) -> Result<(), ControlClientError> {
    if labs.iter().any(|lab| {
        lab.id.is_nil()
            || lab.name.trim().is_empty()
            || lab.slug.trim().is_empty()
            || lab.daemon_status.trim().is_empty()
    }) {
        return Err(ControlClientError::Contract(
            "lab list response failed its identity fence".to_owned(),
        ));
    }
    Ok(())
}

fn validate_runtime_auth(endpoint_id: Uuid, auth: &RuntimeAuth) -> Result<(), ControlClientError> {
    if auth.actor_id != endpoint_id
        || auth.actor_type != "compute_endpoint"
        || auth.token_type != "bearer"
        || auth.access_token.trim().is_empty()
        || auth.refresh_token.trim().is_empty()
    {
        return Err(ControlClientError::Contract(
            "runtime credential identity is invalid".to_owned(),
        ));
    }
    Ok(())
}

fn required_text(payload: &Value, key: &str) -> Result<String, ControlClientError> {
    payload
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| ControlClientError::Contract(format!("{key} is required")))
}

async fn try_open_browser(url: &str) {
    let (program, arguments): (&str, Vec<&str>) = if cfg!(target_os = "macos") {
        ("/usr/bin/open", vec![url])
    } else {
        ("xdg-open", vec![url])
    };
    let _ = Command::new(program)
        .args(arguments)
        .env_clear()
        .envs(crate::process_environment::repository_process_environment())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
}

pub fn is_unauthorized(error: &ControlClientError) -> bool {
    matches!(
        error,
        ControlClientError::Http {
            status,
            ..
        } if *status == StatusCode::UNAUTHORIZED.as_u16()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_auth_debug_output_redacts_tokens() {
        let auth = RuntimeAuth {
            access_token: "access-secret".to_owned(),
            refresh_token: "refresh-secret".to_owned(),
            token_type: "bearer".to_owned(),
            actor_type: "compute_endpoint".to_owned(),
            actor_id: Uuid::new_v4(),
            expires_at: "2099-01-01T00:00:00Z".to_owned(),
        };
        let output = format!("{auth:?}");
        assert!(!output.contains("access-secret"));
        assert!(!output.contains("refresh-secret"));
        assert!(output.contains("<redacted>"));
    }

    #[test]
    fn control_client_debug_output_redacts_bearer_token() {
        let client =
            ControlClient::new("https://example.test", Some("bearer-secret".to_owned())).unwrap();
        let output = format!("{client:?}");
        assert!(!output.contains("bearer-secret"));
        assert!(output.contains("<redacted>"));
    }

    #[test]
    fn lab_list_has_a_typed_validated_client_boundary() {
        let lab_id = Uuid::new_v4();
        let response: LabsResponse = serde_json::from_value(json!({
            "labs": [{
                "id": lab_id,
                "name": "Research",
                "slug": "research",
                "daemon_status": "connected",
                "description": null,
            }],
            "total": 1,
        }))
        .expect("typed labs response");

        assert_eq!(
            response.labs,
            vec![LabSummary {
                id: lab_id,
                name: "Research".to_owned(),
                slug: "research".to_owned(),
                daemon_status: "connected".to_owned(),
            }]
        );
        validate_lab_summaries(&response.labs).expect("valid lab identity");

        let invalid = [LabSummary {
            id: Uuid::nil(),
            name: "Research".to_owned(),
            slug: "research".to_owned(),
            daemon_status: "connected".to_owned(),
        }];
        assert!(validate_lab_summaries(&invalid).is_err());
    }

    fn enrollment(kind: &str, backends: &[&str]) -> (EnrollmentRequest, EnrollmentResponse) {
        let endpoint_id = Uuid::new_v4();
        let request = EnrollmentRequest {
            kubernetes_config: None,
            kind: kind.to_owned(),
            launch_id: Uuid::new_v4(),
            endpoint_instance_id: Uuid::new_v4(),
            expected_connection_generation: None,
            name: "endpoint".to_owned(),
            machine_id: "machine".to_owned(),
            limit: Some(1),
            backends: backends
                .iter()
                .map(|backend| BackendDeclaration {
                    backend: ExecutionBackend::parse(backend).expect("test backend"),
                    limit: Some(1),
                })
                .collect(),
            repositories: Vec::new(),
            lab_id: None,
            pool_ref: None,
        };
        let response = EnrollmentResponse {
            endpoint: ComputeEndpoint {
                id: endpoint_id,
                lab_id: Uuid::new_v4(),
                pool_id: Uuid::new_v4(),
                compute_identity_id: None,
                kind: kind.to_owned(),
                name: "endpoint".to_owned(),
                status: "connected".to_owned(),
                limit: Some(1),
                connection_generation: 1,
                backends: backends
                    .iter()
                    .map(|backend| EndpointBackend {
                        id: Uuid::new_v4(),
                        backend: ExecutionBackend::parse(backend).expect("test backend"),
                        status: Some("connected".to_owned()),
                        limit: Some(1),
                    })
                    .collect(),
            },
            runtime_auth: RuntimeAuth {
                access_token: "access".to_owned(),
                refresh_token: "refresh".to_owned(),
                token_type: "bearer".to_owned(),
                actor_type: "compute_endpoint".to_owned(),
                actor_id: endpoint_id,
                expires_at: "future".to_owned(),
            },
            repositories: Vec::new(),
            dashboard_url: None,
        };
        (request, response)
    }

    #[test]
    fn enrollment_preserves_role_and_backend_order() {
        let (request, response) = enrollment("runner", &["docker", "kubernetes"]);
        validate_enrollment(&request, &response).expect("valid");
        let mut drifted = response.clone();
        drifted.endpoint.backends.reverse();
        assert!(validate_enrollment(&request, &drifted).is_err());
    }

    #[test]
    fn lab_bootstrap_requests_match_the_canonical_wire_contract() {
        assert_eq!(
            serde_json::to_value(CreateLabRequest {
                name: "Fixture Lab"
            })
            .expect("create request"),
            json!({"name": "Fixture Lab"})
        );

        let repositories = vec![
            SessionRepositorySelection {
                canonical_ref: "https://github.com/athenalabs/second.git".to_owned(),
                branch_name: "feature/two".to_owned(),
            },
            SessionRepositorySelection {
                canonical_ref: "https://github.com/athenalabs/first.git".to_owned(),
                branch_name: "main".to_owned(),
            },
        ];
        assert_eq!(
            serde_json::to_value(AppendSessionRepositoriesRequest {
                idempotency_key: "first-sync-key",
                repos: &repositories,
            })
            .expect("attachment request"),
            json!({
                "idempotency_key": "first-sync-key",
                "repos": [
                    {
                        "canonical_ref": "https://github.com/athenalabs/second.git",
                        "branch_name": "feature/two",
                    },
                    {
                        "canonical_ref": "https://github.com/athenalabs/first.git",
                        "branch_name": "main",
                    }
                ]
            })
        );
    }

    #[test]
    fn enrollment_cannot_drift_from_an_explicit_lab() {
        let (mut request, mut response) = enrollment("daemon", &["process"]);
        request.lab_id = Some(Uuid::new_v4());
        response.endpoint.lab_id = request.lab_id.expect("lab id");
        validate_enrollment(&request, &response).expect("matching lab");

        response.endpoint.lab_id = Uuid::new_v4();
        assert!(validate_enrollment(&request, &response).is_err());
    }
}
