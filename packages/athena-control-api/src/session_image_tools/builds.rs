//! One application operation for live scanner and immutable block image builds.
use super::*;
use athena_core_control::{
    image_specs::{ImageBuildRequest, ImageBuildTarget, ImageSpec},
    FailureCertainty, SessionAttachmentRoute,
};
use athena_proto::runtime::endpoint::v1::{
    image_build_source, BuildImageCommand, CommandResult, EndpointCommand, ImageBuildResult,
    ImageBuildSource, ImageInspectionResult, InspectImageCommand, PublishedBlockImageSource,
    ScannerImageSource,
};
use athena_runtime_plane::ComputeEndpointConnectionGeneration;
use build_store::{complete_build_tx, CompletedImage};
use inspection::SelectedImageSpec;

mod settlement;
use settlement::validate_captured_authority;
pub(super) use settlement::{finalize_failure, recover_builds};

struct BuildEndpoint {
    id: Uuid,
    generation: ComputeEndpointConnectionGeneration,
    source: ImageBuildSource,
}

fn lease(state: &ImageToolState) -> chrono::Duration {
    chrono::Duration::seconds(i64::from(state.claim_lease_ttl_seconds))
}

fn remaining(deadline: tokio::time::Instant) -> Result<Duration, ApplicationError> {
    let duration = deadline.saturating_duration_since(tokio::time::Instant::now());
    if duration.is_zero() {
        Err(error(
            StatusCode::GATEWAY_TIMEOUT,
            "Image build invocation timed out",
        ))
    } else {
        Ok(duration)
    }
}

fn wire_spec(spec: &ImageSpec) -> athena_proto::discovery::v1::DockerfileImageSpec {
    use athena_proto::discovery::v1::{BuildArgument, DockerfileImageSpec, ImageFingerprintMode};
    DockerfileImageSpec {
        dockerfile: Some(spec.dockerfile.clone()),
        context: Some(spec.context.clone()),
        target: spec.target.clone(),
        platform: Some(spec.platform.clone()),
        build_arguments: spec
            .build_args
            .iter()
            .map(|(name, value)| BuildArgument {
                name: name.clone(),
                value: value.clone(),
            })
            .collect(),
        fingerprint_mode: Some(if spec.fingerprint_mode == "commit" {
            ImageFingerprintMode::Commit
        } else {
            ImageFingerprintMode::ContextDigest
        } as i32),
        context_digest: spec.context_digest.clone(),
    }
}

async fn claim_scanner(
    state: &ImageToolState,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    route: &SessionAttachmentRoute,
) -> Result<ClaimedMutationTarget, ApplicationError> {
    let missing = || {
        error(
            StatusCode::CONFLICT,
            "Scanner image build requires its live materialization",
        )
    };
    let geometry = PinnedBindingGeometry {
        authoring_context_id: route.authoring_context_id,
        materialization_binding_id: route.materialization_binding_id.ok_or_else(missing)?,
        compute_endpoint_id: route.compute_endpoint_id.ok_or_else(missing)?,
        connection_generation: route.connection_generation.ok_or_else(missing)?,
        target_kind: route.target_kind.clone().ok_or_else(missing)?,
        worktree_path: route.worktree_path.clone().ok_or_else(missing)?,
    };
    let claim = claim_visible_attachment_binding_mutation(
        state.store.pool(),
        state.store.authorization(),
        lab_id,
        session_id,
        user_id,
        route.attachment_id,
        route.authoring_context_id,
        geometry.materialization_binding_id,
        "image_build",
        lease(state),
    )
    .await
    .map_err(store_error)?;
    match resolve_claimed_pinned_target(state.store.pool(), claim, &geometry).await {
        Ok(target) => Ok(target),
        Err(error_value) => {
            complete_attachment_mutation_claim(state.store.pool(), claim, false)
                .await
                .map_err(store_error)?;
            Err(store_error(error_value))
        }
    }
}

fn scanner_endpoint(
    target: &ClaimedMutationTarget,
    language: &str,
) -> Result<BuildEndpoint, ApplicationError> {
    let generation = target
        .surface
        .connection_generation
        .and_then(|generation| u64::try_from(generation).ok())
        .and_then(|generation| ComputeEndpointConnectionGeneration::new(generation).ok())
        .ok_or_else(|| {
            error(
                StatusCode::CONFLICT,
                "Scanner image build requires a live endpoint generation",
            )
        })?;
    let branch_name = target.surface.branch_name.clone().ok_or_else(|| {
        error(
            StatusCode::CONFLICT,
            "Scanner image build requires its selected branch",
        )
    })?;
    Ok(BuildEndpoint {
        id: target.compute_endpoint_id,
        generation,
        source: ImageBuildSource {
            source: Some(image_build_source::Source::Scanner(ScannerImageSource {
                language: language.to_owned(),
                materialization: Some(MaterializationFence {
                    workspace_id: target.access.workspace_id.to_string(),
                    authoring_context_id: target.claim.authoring_context_id.to_string(),
                    context_materialization_binding_id: target
                        .materialization_binding_id
                        .to_string(),
                    branch_name,
                }),
            })),
        },
    })
}

async fn block_endpoint(
    state: &ImageToolState,
    lab_id: Uuid,
    user_id: Uuid,
    block_key: &str,
    selected: &SelectedImageSpec,
) -> Result<BuildEndpoint, ApplicationError> {
    let workspace_id = sqlx::query_scalar!(
        "SELECT id FROM workspaces WHERE lab_id = $1 AND repo_url = $2",
        lab_id,
        selected.repo_url,
    )
    .fetch_optional(state.store.pool())
    .await
    .map_err(StoreError::from)
    .map_err(store_error)?
    .ok_or_else(|| {
        error(
            StatusCode::NOT_FOUND,
            "Published repository has no enrolled workspace",
        )
    })?;
    let id = crate::workspaces_control::connected_repository_endpoint_for_user_application(
        &state.store,
        &state.runtime,
        lab_id,
        workspace_id,
        user_id,
    )
    .await?;
    let generation = crate::endpoint_transport::current_connection_generation(&state.runtime, id)
        .map_err(|message| error(StatusCode::SERVICE_UNAVAILABLE, message))?;
    Ok(BuildEndpoint {
        id,
        generation,
        source: ImageBuildSource {
            source: Some(image_build_source::Source::Block(
                PublishedBlockImageSource {
                    workspace_id: workspace_id.to_string(),
                    repo_url: selected.repo_url.clone(),
                    commit_sha: selected
                        .commit_sha
                        .clone()
                        .expect("published target has exact commit"),
                    block_key: block_key.to_owned(),
                    image_spec: Some(wire_spec(&selected.spec)),
                },
            )),
        },
    })
}

/// Keep source inspection request-scoped; accepted builds use durable admission.
/// Cancellation is ordered after durable admission by the shared transport.
async fn dispatch_inspection(
    state: &ImageToolState,
    endpoint: &BuildEndpoint,
    claim: Option<&ClaimedMutationTarget>,
    command_id: Uuid,
    payload: endpoint_command::Payload,
    timeout: Duration,
    cancellation: &CancellationToken,
) -> Result<CommandResult, ApplicationError> {
    crate::tool_application::require_not_cancelled(cancellation)?;
    if let Some(target) = claim {
        target
            .verify_pinned_geometry(state.store.pool())
            .await
            .map_err(store_error)?;
        renew_attachment_mutation_claim(state.store.pool(), target.claim, lease(state))
            .await
            .map_err(store_error)?;
    }
    let timeout = timeout
        .checked_add(Duration::from_secs(15))
        .ok_or_else(|| {
            error(
                StatusCode::BAD_REQUEST,
                "Image operation duration is not representable",
            )
        })?;
    let command = crate::endpoint_transport::build_endpoint_command(
        command_id,
        endpoint.generation,
        timeout,
        payload,
    );
    let stop = cancellation.child_token();
    let response = crate::endpoint_transport::endpoint_command_round_trip(
        &state.runtime,
        &state.waiters,
        endpoint.id,
        endpoint.generation,
        command,
        timeout,
        Some(&stop),
    );
    tokio::pin!(response);
    let mut heartbeat = tokio::time::interval(Duration::from_secs(
        (state.claim_lease_ttl_seconds as u64 / 3).max(1),
    ));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    heartbeat.tick().await;
    let mut renewal_failure = None;
    let result = loop {
        tokio::select! {
            result = &mut response => break result,
            _ = heartbeat.tick(), if claim.is_some() && renewal_failure.is_none() => {
                if let Err(error) = renew_attachment_mutation_claim(state.store.pool(), claim.unwrap().claim, lease(state)).await {
                    renewal_failure = Some(error);
                    stop.cancel();
                }
            }
        }
    };
    if let Some(failure) = renewal_failure {
        return Err(store_error(failure));
    }
    result.map_err(crate::workspaces_control::endpoint_read_round_trip_failure_error)
}

async fn inspect(
    state: &ImageToolState,
    endpoint: &BuildEndpoint,
    claim: Option<&ClaimedMutationTarget>,
    timeout: Duration,
    cancellation: &CancellationToken,
) -> Result<(SelectedImageSpec, ImageInspectionResult), ApplicationError> {
    let response = dispatch_inspection(
        state,
        endpoint,
        claim,
        Uuid::new_v4(),
        endpoint_command::Payload::InspectImage(InspectImageCommand {
            source: Some(endpoint.source.clone()),
        }),
        timeout,
        cancellation,
    )
    .await?;
    let result = match response.outcome {
        Some(command_result::Outcome::ImageInspection(result)) => result,
        Some(command_result::Outcome::Failure(failure)) => {
            return Err(ApplicationError::from_protocol_failure(
                failure,
                FailureCertainty::Known,
            ))
        }
        _ => {
            return Err(error(
                StatusCode::BAD_GATEWAY,
                "Endpoint returned an invalid image inspection",
            ))
        }
    };
    let spec = match endpoint.source.source.as_ref().expect("resolved source") {
        image_build_source::Source::Scanner(scanner) => {
            let target = claim.expect("live scanner has its source claim");
            inspection::validate_scanner_inspection(
                &result,
                scanner.materialization.as_ref().unwrap(),
                target.access.repo_url.as_deref().ok_or_else(|| {
                    error(
                        StatusCode::CONFLICT,
                        "Scanner attachment has no repository identity",
                    )
                })?,
            )?
        }
        image_build_source::Source::Block(block) => {
            if result.repo_url != block.repo_url
                || result.commit_sha.as_deref() != Some(&block.commit_sha)
                || result.is_dirty
                || result.materialization.is_some()
                || result.image_spec != block.image_spec
            {
                return Err(error(
                    StatusCode::CONFLICT,
                    "Isolated build inputs do not match the published block declaration",
                ));
            }
            inspection::spec_from_inspection(result.image_spec.clone())?
        }
    };
    Ok((
        SelectedImageSpec {
            repo_url: athena_core_control::normalize_repo_identity(&result.repo_url),
            commit_sha: result.commit_sha.clone(),
            is_dirty: result.is_dirty,
            spec,
        },
        result,
    ))
}

enum BuildAdmission<'a> {
    Reuse(&'a ImageVersionRow),
    Enqueue {
        endpoint_id: Uuid,
        command: &'a EndpointCommand,
    },
}

/// The build receipt, endpoint command, and source lease have one commit boundary.
/// Delivery and settlement belong to the durable journal and scheduler after it.
async fn record_build(
    state: &ImageToolState,
    build_id: Uuid,
    lab_id: Uuid,
    user_id: Uuid,
    selected: &SelectedImageSpec,
    image_uri: &str,
    claim: Option<AttachmentMutationClaim>,
    admission: BuildAdmission<'_>,
) -> Result<ImageBuildRow, ApplicationError> {
    let mut tx = state
        .store
        .pool()
        .begin()
        .await
        .map_err(StoreError::from)
        .map_err(store_error)?;
    // Command serialization precedes attachment/context/endpoint locks.
    if let BuildAdmission::Enqueue { .. } = &admission {
        crate::endpoint_command_journal::lock_enqueue_tx(&mut tx, build_id)
            .await
            .map_err(StoreError::from)
            .map_err(store_error)?;
    }
    let row = insert_build_tx(
        &mut tx, build_id, lab_id, user_id, selected, image_uri, claim,
    )
    .await?;
    let row = match admission {
        BuildAdmission::Reuse(version) => {
            if let Some(claim) = claim {
                athena_core_control_service::store::session_attachment_mutations::lock_live_attachment_mutation_claim_tx(&mut tx, claim)
                    .await.map_err(store_error)?;
                complete_attachment_mutation_claim_tx(&mut tx, claim, true)
                    .await
                    .map_err(store_error)?;
            }
            complete_build_tx(&mut tx, &row, CompletedImage::Reused(version))
                .await
                .map_err(store_error)?
        }
        BuildAdmission::Enqueue {
            endpoint_id,
            command,
        } => {
            let captured = validate_captured_authority(&mut tx, &row, endpoint_id, command).await?;
            if let Some(claim) = captured {
                // A persisted lease covers the command's entire bounded lifetime plus
                // the normal settlement window. No request-owned heartbeat is needed.
                let expires_at =
                    crate::endpoint_command_journal::command_expires_at(command) + lease(state);
                athena_core_control_service::store::session_attachment_mutations::extend_attachment_mutation_claim_until_tx(
                    &mut tx, claim, expires_at,
                ).await.map_err(store_error)?;
            }
            let ingress = crate::endpoint_command_journal::ingress(endpoint_id, command)
                .map_err(|message| error(StatusCode::INTERNAL_SERVER_ERROR, message))?;
            crate::endpoint_command_journal::enqueue_tx(&mut tx, &ingress)
                .await
                .map_err(|failure| {
                    crate::workspaces_control::endpoint_mutation_round_trip_failure_error(
                        failure.into(),
                    )
                })?;
            row
        }
    };
    tx.commit().await.map_err(|failure| {
        outcome_unknown_error(StatusCode::INTERNAL_SERVER_ERROR, failure.to_string())
    })?;
    Ok(row)
}

async fn insert_build_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    build_id: Uuid,
    lab_id: Uuid,
    user_id: Uuid,
    selected: &SelectedImageSpec,
    image_uri: &str,
    claim: Option<AttachmentMutationClaim>,
) -> Result<ImageBuildRow, ApplicationError> {
    let spec = serde_json::to_value(&selected.spec).expect("image specification serializes");
    let hash = image_spec_hash(&spec)
        .map_err(|message| error(StatusCode::UNPROCESSABLE_ENTITY, message))?;
    let (mode, fingerprint) =
        image_spec_fingerprint(&spec, selected.commit_sha.as_deref().unwrap_or(""))
            .map_err(|message| error(StatusCode::UNPROCESSABLE_ENTITY, message))?;
    build_store::insert_build_tx(
        tx,
        build_store::NewImageBuild {
            id: build_id,
            lab_id,
            user_id,
            repo_url: &selected.repo_url,
            commit_sha: selected.commit_sha.as_deref(),
            is_dirty: selected.is_dirty,
            image_spec_hash: &hash,
            fingerprint_mode: &mode,
            image_fingerprint: &fingerprint,
            platform: &selected.spec.platform,
            image_spec: &spec,
            image_uri,
            claim,
        },
    )
    .await
    .map_err(store_error)
}

fn validate_build_result(
    result: &ImageBuildResult,
    expected: &ImageInspectionResult,
    image_uri: &str,
) -> Result<(), ApplicationError> {
    if result.source.as_ref() != Some(expected)
        || result.image_uri != image_uri
        || !result
            .image_digest
            .strip_prefix("sha256:")
            .is_some_and(|hex| {
                hex.len() == 64
                    && hex
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            })
    {
        return Err(outcome_unknown_error(
            StatusCode::BAD_GATEWAY,
            "Endpoint image build result does not match the inspected source and registry target",
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn build_image_for_user(
    state: &ImageToolState,
    lab_id: Uuid,
    session_id: Option<Uuid>,
    user_id: Uuid,
    body: Value,
    pinned_route: Option<SessionAttachmentRoute>,
    cancellation: &CancellationToken,
) -> Result<(StatusCode, Json<Value>), ApplicationError> {
    athena_core_control_service::store::lab_access::require_lab_access(
        state.store.pool(),
        state.store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ManageSessionImages,
    )
    .await
    .map_err(store_error)?;
    let request: ImageBuildRequest = serde_json::from_value(body)
        .map_err(|failure| error(StatusCode::UNPROCESSABLE_ENTITY, failure.to_string()))?;
    request
        .validate()
        .map_err(|message| error(StatusCode::UNPROCESSABLE_ENTITY, message))?;
    crate::tool_application::require_not_cancelled(cancellation)?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(request.timeout_seconds);
    let build_id = Uuid::new_v4();
    let mut claimed = None;
    let operation: Result<ImageBuildRow, ApplicationError> = async {
        // Published snapshots carry their image fingerprint, so a matching build
        // can be reused without contacting a daemon or materializing a checkout.
        let (selected, endpoint, expected) = match &request.target {
            ImageBuildTarget::PublishedBlock {
                repo_url,
                branch_name,
                commit_sha,
                block_key,
            } => {
                let selected = inspection::published_spec(
                    state,
                    lab_id,
                    repo_url,
                    branch_name.as_deref(),
                    commit_sha.as_deref(),
                    block_key,
                )
                .await?;
                let spec =
                    serde_json::to_value(&selected.spec).expect("image specification serializes");
                if let Some(version) = find_image_version(
                    state,
                    lab_id,
                    &selected.repo_url,
                    &spec,
                    selected.commit_sha.as_deref().unwrap(),
                )
                .await?
                .filter(|version| version.image_uri == request.image_uri)
                {
                    let row = record_build(
                        state,
                        build_id,
                        lab_id,
                        user_id,
                        &selected,
                        &request.image_uri,
                        None,
                        BuildAdmission::Reuse(&version),
                    )
                    .await?;
                    return Ok(row);
                }
                let endpoint = block_endpoint(state, lab_id, user_id, block_key, &selected).await?;
                let (selected, expected) =
                    inspect(state, &endpoint, None, remaining(deadline)?, cancellation).await?;
                (selected, endpoint, expected)
            }
            ImageBuildTarget::Scanner { source_id, scanner } => {
                let session_id = session_id.ok_or_else(|| {
                    error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "An attachment scanner requires Session scope",
                    )
                })?;
                let route = inspection::scanner_route(
                    state,
                    lab_id,
                    session_id,
                    user_id,
                    source_id,
                    pinned_route,
                )
                .await?;
                claimed = Some(claim_scanner(state, lab_id, session_id, user_id, &route).await?);
                let endpoint = scanner_endpoint(claimed.as_ref().unwrap(), scanner)?;
                let (selected, expected) = inspect(
                    state,
                    &endpoint,
                    claimed.as_ref(),
                    remaining(deadline)?,
                    cancellation,
                )
                .await?;
                (selected, endpoint, expected)
            }
        };
        crate::tool_application::require_not_cancelled(cancellation)?;
        remaining(deadline)?;
        let spec = serde_json::to_value(&selected.spec).expect("image specification serializes");
        let cached = find_image_version(
            state,
            lab_id,
            &selected.repo_url,
            &spec,
            selected.commit_sha.as_deref().unwrap_or(""),
        )
        .await?
        .filter(|version| version.image_uri == request.image_uri);
        let command;
        let admission = if let Some(version) = &cached {
            BuildAdmission::Reuse(version)
        } else {
            let timeout = remaining(deadline)?;
            command = crate::endpoint_transport::build_endpoint_command(
                build_id,
                endpoint.generation,
                timeout
                    .checked_add(Duration::from_secs(15))
                    .ok_or_else(|| {
                        error(
                            StatusCode::BAD_REQUEST,
                            "Image operation duration is not representable",
                        )
                    })?,
                endpoint_command::Payload::BuildImage(BuildImageCommand {
                    source: Some(endpoint.source.clone()),
                    expected: Some(expected),
                    image_uri: request.image_uri.clone(),
                    timeout_seconds: timeout.as_secs().max(1),
                }),
            );
            BuildAdmission::Enqueue {
                endpoint_id: endpoint.id,
                command: &command,
            }
        };
        let row = record_build(
            state,
            build_id,
            lab_id,
            user_id,
            &selected,
            &request.image_uri,
            claimed.as_ref().map(|target| target.claim),
            admission,
        )
        .await?;
        Ok(row)
    }
    .await;
    match operation {
        Ok(build) => Ok((
            if build.status == "running" {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            },
            Json(json!({"image_build": image_build_payload(&build)})),
        )),
        Err(failure) if failure.failure.certainty == FailureCertainty::Known => {
            finalize_unfinished_image_build_failure(
                state.store.pool(),
                claimed.as_ref().map(|target| target.claim),
                build_id,
                &failure.failure.message,
            )
            .await?;
            Err(failure)
        }
        Err(failure) => {
            let Some(build) = load_image_build(state, build_id).await? else {
                return Err(failure);
            };
            // Lost transaction acknowledgements use the same durable receipt shape.
            Ok((
                if build.status == "running" {
                    StatusCode::ACCEPTED
                } else {
                    StatusCode::OK
                },
                Json(json!({"image_build": image_build_payload(&build)})),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registration_requires_the_exact_inspected_source_and_registry_receipt() {
        let expected = ImageInspectionResult {
            repo_url: "github.com/example/repo".to_owned(),
            commit_sha: Some("a".repeat(40)),
            is_dirty: false,
            image_spec: Some(wire_spec(&serde_json::from_value::<athena_core_control::image_specs::ImageSpec>(serde_json::json!({"kind":"dockerfile", "dockerfile":"Dockerfile", "context":".", "platform":"linux/amd64", "fingerprint_mode":"context_digest"})).unwrap())),
            materialization: None,
        };
        let result = ImageBuildResult {
            source: Some(expected.clone()),
            image_uri: "registry.test/team/image:latest".to_owned(),
            image_digest: format!("sha256:{}", "b".repeat(64)),
            log_summary: String::new(),
        };
        assert!(validate_build_result(&result, &expected, &result.image_uri).is_ok());
        for mismatch in 0..6 {
            let mut changed = result.clone();
            match mismatch {
                0 => changed.source = None,
                1 => changed.source.as_mut().unwrap().commit_sha = Some("c".repeat(40)),
                2 => changed.source.as_mut().unwrap().is_dirty = true,
                3 => {
                    changed
                        .source
                        .as_mut()
                        .unwrap()
                        .image_spec
                        .as_mut()
                        .unwrap()
                        .platform = Some("linux/arm64".to_owned())
                }
                4 => changed.image_uri = "registry.test/team/other:latest".to_owned(),
                5 => changed.image_digest = "sha256:invalid".to_owned(),
                _ => unreachable!(),
            }
            let failure =
                validate_build_result(&changed, &expected, &result.image_uri).unwrap_err();
            assert_eq!(failure.failure.certainty, FailureCertainty::Unknown);
        }
    }
}
