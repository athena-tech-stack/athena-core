//! Resolve image declarations from their canonical source, without workflow compilation.

use athena_core_control::image_specs::{ImageBuildTarget, ImageSpec};
use athena_core_control::SessionAttachmentRoute;
use athena_proto::runtime::endpoint::v1::{
    image_build_source, ImageBuildSource, ImageInspectionResult, InspectImageCommand,
    ScannerImageSource,
};

use super::*;

pub(super) struct SelectedImageSpec {
    pub repo_url: String,
    pub commit_sha: Option<String>,
    pub is_dirty: bool,
    pub spec: ImageSpec,
}

pub(super) async fn inspect_target(
    state: &ImageToolState,
    lab_id: Uuid,
    session_id: Option<Uuid>,
    user_id: Uuid,
    target: &ImageBuildTarget,
    pinned_route: Option<SessionAttachmentRoute>,
    cancellation: &CancellationToken,
) -> Result<SelectedImageSpec, ApplicationError> {
    target
        .validate()
        .map_err(|message| error(StatusCode::BAD_REQUEST, message))?;
    crate::tool_application::require_not_cancelled(cancellation)?;
    match target {
        ImageBuildTarget::PublishedBlock {
            repo_url,
            branch_name,
            commit_sha,
            block_key,
        } => {
            published_spec(
                state,
                lab_id,
                repo_url,
                branch_name.as_deref(),
                commit_sha.as_deref(),
                block_key,
            )
            .await
        }
        ImageBuildTarget::Scanner { source_id, scanner } => {
            let session_id = session_id.ok_or_else(|| {
                error(
                    StatusCode::BAD_REQUEST,
                    "An attachment scanner requires Session scope",
                )
            })?;
            let route =
                scanner_route(state, lab_id, session_id, user_id, source_id, pinned_route).await?;
            let endpoint_id = route.compute_endpoint_id.ok_or_else(|| {
                error(
                    StatusCode::CONFLICT,
                    "Scanner image inspection requires a live materialization",
                )
            })?;
            let binding_id = route.materialization_binding_id.ok_or_else(|| {
                error(
                    StatusCode::CONFLICT,
                    "Scanner image inspection requires a live materialization",
                )
            })?;
            let generation = route
                .connection_generation
                .and_then(|value| u64::try_from(value).ok())
                .and_then(|value| {
                    athena_runtime_plane::ComputeEndpointConnectionGeneration::new(value).ok()
                })
                .ok_or_else(|| {
                    error(
                        StatusCode::CONFLICT,
                        "Scanner image inspection requires a live endpoint generation",
                    )
                })?;
            let materialization = MaterializationFence {
                workspace_id: route.workspace_id.to_string(),
                authoring_context_id: route.authoring_context_id.to_string(),
                context_materialization_binding_id: binding_id.to_string(),
                branch_name: route.branch_name.clone(),
            };
            let request = endpoint_command::Payload::InspectImage(InspectImageCommand {
                source: Some(ImageBuildSource {
                    source: Some(image_build_source::Source::Scanner(ScannerImageSource {
                        materialization: Some(materialization.clone()),
                        language: scanner.clone(),
                    })),
                }),
            });
            let response = tokio::select! {
                _ = cancellation.cancelled() => return Err(crate::tool_application::interrupted_error()),
                response = crate::workspaces_control::endpoint_read_round_trip_on_generation(
                    &state.runtime, &state.waiters, endpoint_id, generation, Uuid::new_v4(), request,
                    Duration::from_secs(athena_core_control::image_specs::DEFAULT_BUILD_TIMEOUT_SECONDS),
                ) => response?,
            };
            let inspection = match response.outcome {
                Some(command_result::Outcome::ImageInspection(inspection)) => inspection,
                Some(command_result::Outcome::Failure(failure)) => {
                    return Err(ApplicationError::from_protocol_failure(
                        failure,
                        athena_core_control::FailureCertainty::Known,
                    ))
                }
                _ => {
                    return Err(error(
                        StatusCode::BAD_GATEWAY,
                        "Endpoint returned an invalid image inspection result",
                    ))
                }
            };
            let spec = validate_scanner_inspection(&inspection, &materialization, &route.repo_id)?;
            Ok(SelectedImageSpec {
                repo_url: athena_core_control::normalize_repo_identity(&inspection.repo_url),
                commit_sha: inspection.commit_sha,
                is_dirty: inspection.is_dirty,
                spec,
            })
        }
    }
}

pub(super) async fn published_spec(
    state: &ImageToolState,
    lab_id: Uuid,
    repo_url: &str,
    branch_name: Option<&str>,
    commit_sha: Option<&str>,
    block_key: &str,
) -> Result<SelectedImageSpec, ApplicationError> {
    let published = crate::code_resolution::resolve_published_discovery(
        &state.store,
        lab_id,
        repo_url,
        branch_name,
        commit_sha,
    )
    .await
    .map_err(store_error)?
    .ok_or_else(|| {
        error(
            StatusCode::NOT_FOUND,
            "The selected repository revision has no published snapshot",
        )
    })?;
    let block = published
        .snapshot
        .registry
        .block(block_key)
        .ok_or_else(|| {
            error(
                StatusCode::NOT_FOUND,
                format!("Block '{block_key}' is absent from the published snapshot"),
            )
        })?;
    let declaration = block.environment.image_spec.as_ref().ok_or_else(|| {
        error(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("Block '{block_key}' has no image_spec"),
        )
    })?;
    let spec = ImageSpec::from_discovered(declaration)
        .map_err(|message| error(StatusCode::UNPROCESSABLE_ENTITY, message))?;
    Ok(SelectedImageSpec {
        repo_url: published.repo_id,
        commit_sha: Some(published.commit_sha),
        is_dirty: false,
        spec,
    })
}

pub(super) async fn scanner_route(
    state: &ImageToolState,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    source_id: &str,
    pinned_route: Option<SessionAttachmentRoute>,
) -> Result<SessionAttachmentRoute, ApplicationError> {
    let source = session_attachments::resolve_canonical_session_source(
        state.store.pool(),
        session_id,
        user_id,
        source_id,
    )
    .await
    .map_err(store_error)?;
    let route = match pinned_route {
        Some(route) if route.attachment_id == source.attachment_id() => route,
        Some(_) => {
            return Err(error(
                StatusCode::CONFLICT,
                "Image source does not match the pinned attachment",
            ))
        }
        None => {
            let (scope, routes) =
                session_attachments::tool_attachment_snapshot(&state.store, session_id, user_id)
                    .await
                    .map_err(store_error)?;
            if scope != lab_id {
                return Err(error(StatusCode::NOT_FOUND, "Session not found"));
            }
            routes
                .into_iter()
                .find(|route| route.attachment_id == source.attachment_id())
                .ok_or_else(|| error(StatusCode::NOT_FOUND, "Attachment not found"))?
        }
    };

    Ok(route)
}

pub(super) fn spec_from_inspection(
    spec: Option<athena_proto::discovery::v1::DockerfileImageSpec>,
) -> Result<ImageSpec, ApplicationError> {
    let spec = spec.ok_or_else(|| {
        error(
            StatusCode::BAD_GATEWAY,
            "Image inspection omitted image_spec",
        )
    })?;
    let spec = crate::discovery::image_spec_from_wire(spec, "image_spec")
        .map_err(crate::discovery::discovery_refresh_error)?;
    ImageSpec::from_discovered(&spec).map_err(|message| error(StatusCode::BAD_GATEWAY, message))
}

pub(super) fn validate_scanner_inspection(
    result: &ImageInspectionResult,
    expected: &MaterializationFence,
    repo_url: &str,
) -> Result<ImageSpec, ApplicationError> {
    let matches = athena_core_control::normalize_repo_identity(&result.repo_url)
        == athena_core_control::normalize_repo_identity(repo_url)
        && result.materialization.as_ref().is_some_and(|observed| {
            observed.materialization.as_ref() == Some(expected)
                && observed.head_sha == result.commit_sha
                && observed.is_dirty == result.is_dirty
                && !observed.materialized_path.is_empty()
        });
    if !matches {
        return Err(error(
            StatusCode::BAD_GATEWAY,
            "Endpoint image inspection does not match the selected materialization",
        ));
    }
    let spec = spec_from_inspection(result.image_spec.clone())?;
    if spec.fingerprint_mode != FINGERPRINT_CONTEXT_DIGEST {
        return Err(error(
            StatusCode::BAD_GATEWAY,
            "Scanner image inspection must use context_digest",
        ));
    }
    let payload = serde_json::to_value(&spec).expect("ImageSpec serializes");
    image_spec_fingerprint(&payload, "")
        .map_err(|message| error(StatusCode::BAD_GATEWAY, message))?;
    Ok(spec)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scanner_inspection_rejects_another_surface_or_observation() {
        use athena_proto::{
            discovery::v1::{DockerfileImageSpec, ImageFingerprintMode},
            runtime::endpoint::v1::MaterializationResult,
        };
        let fence = MaterializationFence {
            workspace_id: Uuid::new_v4().to_string(),
            authoring_context_id: Uuid::new_v4().to_string(),
            context_materialization_binding_id: Uuid::new_v4().to_string(),
            branch_name: "main".to_owned(),
        };
        let result = ImageInspectionResult {
            repo_url: "github.com/example/repo".to_owned(),
            commit_sha: None,
            is_dirty: true,
            materialization: Some(MaterializationResult {
                materialization: Some(fence.clone()),
                materialized_path: "/worktree".to_owned(),
                head_sha: None,
                is_dirty: true,
            }),
            image_spec: Some(DockerfileImageSpec {
                dockerfile: Some("Dockerfile".to_owned()),
                context: Some(".".to_owned()),
                platform: Some("linux/amd64".to_owned()),
                fingerprint_mode: Some(ImageFingerprintMode::ContextDigest as i32),
                context_digest: Some("a".repeat(64)),
                ..Default::default()
            }),
        };
        assert!(validate_scanner_inspection(&result, &fence, &result.repo_url).is_ok());
        let mut changed = result.clone();
        changed
            .materialization
            .as_mut()
            .unwrap()
            .materialization
            .as_mut()
            .unwrap()
            .authoring_context_id = Uuid::new_v4().to_string();
        assert!(validate_scanner_inspection(&changed, &fence, &result.repo_url).is_err());
        let mut changed = result.clone();
        changed.is_dirty = false;
        assert!(validate_scanner_inspection(&changed, &fence, &result.repo_url).is_err());
        assert!(validate_scanner_inspection(&result, &fence, "github.com/example/other").is_err());
    }
}
