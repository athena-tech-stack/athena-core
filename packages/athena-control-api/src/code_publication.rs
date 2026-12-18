//! Commit-targeted publication and standalone code-bundle upload.
//!
//! Both operations target an exact repository commit on an online synced
//! endpoint without touching or requiring an active session attachment or
//! advancing `published_branch_heads`.

use crate::ApplicationError;
use athena_core_control::{normalize_repo_identity, LabAction};
use athena_core_control_service::store::{
    authoring_context::publish_commit_snapshot, code_bundles::code_bundle_by_repo_commit,
    lab_access::require_lab_access, PgCoreControlStore, StoreError,
};
use athena_proto::runtime::endpoint::v1::{
    command_result, endpoint_command, PrepareExactPublicationCommand, UploadCodeBundleCommand,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::http::StatusCode;
use serde_json::{json, Value};
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const COMMIT_PUBLICATION_TIMEOUT: Duration = Duration::from_secs(300);
const CODE_BUNDLE_UPLOAD_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Debug, Default, serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct PublicationOptions {
    /// Upload or reuse a code bundle for the exact root repository commit.
    #[serde(default)]
    pub upload_code_bundle: bool,
}

impl PublicationOptions {
    pub(crate) fn from_input(input: &Value) -> Result<Self, ApplicationError> {
        serde::Deserialize::deserialize(input).map_err(|error: serde_json::Error| {
            ApplicationError::known_invalid(
                "invalid_publication",
                "upload_code_bundle",
                error.to_string(),
            )
        })
    }
}

fn error(status: StatusCode, detail: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(status, detail)
}

fn store_error(err: StoreError) -> ApplicationError {
    ApplicationError::known_from_store_error(err)
}

fn validate_commit_sha(raw: &str) -> Result<String, ApplicationError> {
    let commit = raw.trim().to_ascii_lowercase();
    if commit.len() != 40 || !commit.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "commit_sha must be an exact 40-character hexadecimal Git commit SHA",
        ));
    }
    Ok(commit)
}

async fn resolve_endpoint_for_repo(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    user_id: Uuid,
    repo_id: &str,
) -> Result<
    (
        Uuid,
        Uuid,
        athena_runtime_plane::ComputeEndpointConnectionGeneration,
    ),
    ApplicationError,
> {
    let workspace_id = sqlx::query_scalar!(
        "SELECT id FROM workspaces WHERE lab_id = $1 AND repo_url = $2",
        lab_id,
        repo_id,
    )
    .fetch_optional(store.pool())
    .await
    .map_err(StoreError::from)
    .map_err(store_error)?
    .ok_or_else(|| {
        error(
            StatusCode::NOT_FOUND,
            format!("Repository '{repo_id}' has no enrolled workspace in this lab"),
        )
    })?;
    let endpoint_id =
        crate::workspaces_control::connected_repository_endpoint_for_user_application(
            store,
            runtime,
            lab_id,
            workspace_id,
            user_id,
        )
        .await?;
    let generation = crate::endpoint_transport::current_connection_generation(runtime, endpoint_id)
        .map_err(|message| error(StatusCode::SERVICE_UNAVAILABLE, message))?;
    Ok((workspace_id, endpoint_id, generation))
}

async fn dispatch_upload_code_bundle(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    lab_id: Uuid,
    user_id: Uuid,
    repo_id: &str,
    commit_sha: &str,
    cancellation: &CancellationToken,
) -> Result<(String, i64), ApplicationError> {
    crate::tool_application::require_not_cancelled(cancellation)?;
    let (workspace_id, endpoint_id, generation) =
        resolve_endpoint_for_repo(store, runtime, lab_id, user_id, repo_id).await?;
    let command = crate::endpoint_transport::build_endpoint_command(
        Uuid::new_v4(),
        generation,
        CODE_BUNDLE_UPLOAD_TIMEOUT,
        endpoint_command::Payload::UploadCodeBundle(UploadCodeBundleCommand {
            workspace_id: workspace_id.to_string(),
            lab_id: lab_id.to_string(),
            repo_url: repo_id.to_string(),
            commit_sha: commit_sha.to_string(),
        }),
    );
    let result = crate::endpoint_transport::endpoint_command_round_trip(
        runtime,
        waiters,
        endpoint_id,
        generation,
        command,
        crate::workspaces_control::endpoint_round_trip_timeout(CODE_BUNDLE_UPLOAD_TIMEOUT),
        Some(cancellation),
    )
    .await
    .map_err(crate::workspaces_control::endpoint_mutation_round_trip_failure_error)?;
    match result.outcome {
        Some(command_result::Outcome::CodeBundleUpload(uploaded))
            if uploaded.repo_url == repo_id && uploaded.commit_sha == commit_sha =>
        {
            let size = i64::try_from(uploaded.size_bytes).map_err(|_| {
                error(
                    StatusCode::BAD_GATEWAY,
                    "Invalid registered code bundle size",
                )
            })?;
            Ok((uploaded.content_hash, size))
        }
        Some(command_result::Outcome::Failure(failure)) => {
            Err(ApplicationError::from_protocol_failure(
                failure,
                athena_core_control::FailureCertainty::Known,
            ))
        }
        _ => Err(error(
            StatusCode::BAD_GATEWAY,
            "Endpoint returned an unexpected result for code-bundle upload",
        )),
    }
}

/// Publish an exact commit into `published_snapshots` without requiring a
/// session attachment, Git push, or `published_branch_heads` update.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn publish_commit_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    lab_id: Uuid,
    user_id: Uuid,
    input: &Value,
    cancellation: &CancellationToken,
) -> Result<Value, ApplicationError> {
    crate::tool_application::require_not_cancelled(cancellation)?;
    require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        LabAction::PublishCode,
    )
    .await
    .map_err(store_error)?;
    let raw_repo = input
        .get("repo_url")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let repo_id = normalize_repo_identity(raw_repo);
    if repo_id.is_empty() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "repo_url must be a valid repository identity",
        ));
    }
    let commit_sha = validate_commit_sha(
        input
            .get("commit_sha")
            .and_then(Value::as_str)
            .unwrap_or_default(),
    )?;
    let upload_code_bundle = PublicationOptions::from_input(input)?.upload_code_bundle;

    let already_published = crate::code_resolution::resolve_published_discovery(
        store,
        lab_id,
        &repo_id,
        None,
        Some(&commit_sha),
    )
    .await
    .map_err(store_error)?
    .is_some();

    if already_published {
        let code_bundle_uploaded = if upload_code_bundle {
            ensure_published_code_bundle(
                store,
                runtime,
                waiters,
                lab_id,
                user_id,
                &repo_id,
                &commit_sha,
                cancellation,
            )
            .await?;
            true
        } else {
            code_bundle_by_repo_commit(store.pool(), lab_id, &repo_id, &commit_sha)
                .await
                .map_err(store_error)?
                .is_some()
        };
        return Ok(json!({
            "repo_url": repo_id,
            "commit_sha": commit_sha,
            "already_published": true,
            "code_bundle_uploaded": code_bundle_uploaded,
        }));
    }

    let (workspace_id, endpoint_id, generation) =
        resolve_endpoint_for_repo(store, runtime, lab_id, user_id, &repo_id).await?;
    let command = crate::endpoint_transport::build_endpoint_command(
        Uuid::new_v4(),
        generation,
        COMMIT_PUBLICATION_TIMEOUT,
        endpoint_command::Payload::PrepareExactPublication(PrepareExactPublicationCommand {
            materialization: None,
            lab_id: lab_id.to_string(),
            repo_url: repo_id.clone(),
            commit_sha: commit_sha.clone(),
            upload_code_bundle,
            workspace_id: Some(workspace_id.to_string()),
        }),
    );
    let result = crate::endpoint_transport::endpoint_command_round_trip(
        runtime,
        waiters,
        endpoint_id,
        generation,
        command,
        crate::workspaces_control::endpoint_round_trip_timeout(COMMIT_PUBLICATION_TIMEOUT),
        Some(cancellation),
    )
    .await
    .map_err(crate::workspaces_control::endpoint_mutation_round_trip_failure_error)?;
    let discovery = match result.outcome {
        Some(command_result::Outcome::Discovery(discovery)) => discovery,
        Some(command_result::Outcome::Failure(failure)) => {
            return Err(ApplicationError::from_protocol_failure(
                failure,
                athena_core_control::FailureCertainty::Known,
            ));
        }
        _ => {
            return Err(error(
                StatusCode::BAD_GATEWAY,
                "Endpoint returned an unexpected result for commit publication",
            ));
        }
    };
    let snapshot = crate::discovery::typed_discovery_snapshot(discovery.snapshot)
        .map_err(crate::discovery::discovery_refresh_error)?;
    publish_commit_snapshot(store.pool(), lab_id, &repo_id, &commit_sha, &snapshot)
        .await
        .map_err(store_error)?;
    Ok(json!({
        "repo_url": repo_id,
        "commit_sha": commit_sha,
        "already_published": false,
        "code_bundle_uploaded": upload_code_bundle,
    }))
}

/// Idempotently upload a code bundle for an already-published commit (selected
/// by `repo_url` + exactly one of `branch_name` or `commit_sha`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn upload_code_bundle_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    lab_id: Uuid,
    user_id: Uuid,
    input: &Value,
    cancellation: &CancellationToken,
) -> Result<Value, ApplicationError> {
    crate::tool_application::require_not_cancelled(cancellation)?;
    require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        LabAction::PublishCode,
    )
    .await
    .map_err(store_error)?;
    let raw_repo = input
        .get("repo_url")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let branch_name = input
        .get("branch_name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let commit_sha = input
        .get("commit_sha")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    if branch_name.is_some() == commit_sha.is_some() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "Supply repo_url plus exactly one of branch_name or commit_sha",
        ));
    }
    let resolved = crate::code_resolution::resolve_published_discovery(
        store,
        lab_id,
        raw_repo,
        branch_name,
        commit_sha,
    )
    .await
    .map_err(store_error)?
    .ok_or_else(|| {
        error(
            StatusCode::NOT_FOUND,
            "Published revision was not found; publish the commit before uploading a code bundle",
        )
    })?;

    let receipt = ensure_published_code_bundle(
        store,
        runtime,
        waiters,
        lab_id,
        user_id,
        &resolved.repo_id,
        &resolved.commit_sha,
        cancellation,
    )
    .await?;
    Ok(json!(receipt))
}

#[derive(serde::Serialize)]
pub(crate) struct CodeBundleUploadReceipt<'a> {
    status: &'static str,
    repo_url: &'a str,
    commit_sha: &'a str,
    content_hash: String,
    size_bytes: i64,
}

pub(crate) async fn ensure_published_code_bundle<'a>(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    lab_id: Uuid,
    user_id: Uuid,
    repo_url: &'a str,
    commit_sha: &'a str,
    cancellation: &CancellationToken,
) -> Result<CodeBundleUploadReceipt<'a>, ApplicationError> {
    crate::tool_application::require_not_cancelled(cancellation)?;
    let existing = code_bundle_by_repo_commit(store.pool(), lab_id, repo_url, commit_sha)
        .await
        .map_err(store_error)?;
    let (status, content_hash, size_bytes) = match existing {
        Some(bundle) => ("already_uploaded", bundle.content_hash, bundle.size_bytes),
        None => {
            let (hash, size) = dispatch_upload_code_bundle(
                store,
                runtime,
                waiters,
                lab_id,
                user_id,
                repo_url,
                commit_sha,
                cancellation,
            )
            .await?;
            ("uploaded", hash, size)
        }
    };
    Ok(CodeBundleUploadReceipt {
        status,
        repo_url,
        commit_sha,
        content_hash,
        size_bytes,
    })
}
