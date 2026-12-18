use super::*;
use athena_proto::runtime::endpoint::v1::CodeBundleUploadResult;

impl EndpointCommandHandler {
    pub(super) async fn prepare_exact_publication(
        &self,
        command_id: &str,
        generation: u64,
        command: athena_proto::runtime::endpoint::v1::PrepareExactPublicationCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let lab_id = parse_publication_lab_id(&command.lab_id)?;
        validate_commit_id(&command.commit_sha)?;

        let (fence, repo_url, staged) = match (command.materialization, command.workspace_id) {
            (Some(fence), None) => {
                let workspace = self.workspace(&fence.workspace_id)?;
                let workspace_lock = self.workspace_lock(&workspace.workspace_id)?;
                let _workspace_guard = workspace_lock.lock().await;
                let (materialization, _) = self.materialization(&fence, cancellation).await?;
                let repo_url = validate_publication_repo(workspace, &command.repo_url)?;
                let status = self
                    .git
                    .status(
                        &materialization.path,
                        Some(&fence.branch_name),
                        cancellation,
                    )
                    .await?;
                if status.head.as_deref() != Some(command.commit_sha.as_str()) || status.dirty {
                    return Err(EndpointApplicationError::known_conflict(
                        "publication_revision_changed",
                        "publication requires the exact clean materialization commit",
                    ));
                }
                let staged = exact_revision::stage_exact_revision(
                    &materialization.path,
                    &command.commit_sha,
                    cancellation,
                )
                .await?;
                (Some(fence), repo_url, staged)
            }
            (None, Some(workspace_id)) => {
                let (repo_url, staged) = self
                    .stage_commit_from_workspace(
                        command_id,
                        &workspace_id,
                        &command.repo_url,
                        &command.commit_sha,
                        cancellation,
                    )
                    .await?;
                (None, repo_url, staged)
            }
            (Some(_), Some(_)) | (None, None) => {
                return Err(EndpointApplicationError::known_invalid_argument(
                    "invalid_publication_source",
                    "PrepareExactPublication requires exactly one of materialization or workspace_id",
                ));
            }
        };

        // Publication stages an immutable commit tree, isolated from live authoring state.
        let builder = Arc::new(StdMutex::new(
            InspectorBuilder::new(&staged.scan_root).map_err(|error| {
                EndpointApplicationError::known_failed_precondition(
                    "discovery_inspectors_failed",
                    error.to_string(),
                )
            })?,
        ));
        let inspector_service =
            InspectorService::new(&staged.scan_root, builder).map_err(|error| {
                EndpointApplicationError::known_failed_precondition(
                    "discovery_inspectors_failed",
                    error.to_string(),
                )
            })?;
        let snapshot = self
            .scan_discovery_snapshot(
                command_id,
                generation,
                staged.scan_root.clone(),
                true,
                inspector_service,
                Vec::new(),
                Some(&repo_url),
                cancellation,
            )
            .await?;
        if command.upload_code_bundle {
            self.control_client
                .ensure_code_bundle(
                    lab_id,
                    &repo_url,
                    &staged.commit_sha,
                    &staged.content_hash,
                    staged.size_bytes,
                    &staged.archive_path,
                    cancellation,
                )
                .await
                .map_err(code_bundle_control_error)?;
        }
        Ok(command_result::Outcome::Discovery(DiscoveryResult {
            materialization: fence,
            snapshot: Some(snapshot),
        }))
    }

    pub(super) async fn upload_code_bundle(
        &self,
        command_id: &str,
        command: athena_proto::runtime::endpoint::v1::UploadCodeBundleCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let lab_id = parse_publication_lab_id(&command.lab_id)?;
        validate_commit_id(&command.commit_sha)?;
        let (repo_url, staged) = self
            .stage_commit_from_workspace(
                command_id,
                &command.workspace_id,
                &command.repo_url,
                &command.commit_sha,
                cancellation,
            )
            .await?;
        self.control_client
            .ensure_code_bundle(
                lab_id,
                &repo_url,
                &staged.commit_sha,
                &staged.content_hash,
                staged.size_bytes,
                &staged.archive_path,
                cancellation,
            )
            .await
            .map_err(code_bundle_control_error)?;
        Ok(command_result::Outcome::CodeBundleUpload(
            CodeBundleUploadResult {
                repo_url,
                commit_sha: staged.commit_sha.clone(),
                content_hash: staged.content_hash.clone(),
                size_bytes: staged.size_bytes,
            },
        ))
    }

    async fn stage_commit_from_workspace(
        &self,
        command_id: &str,
        workspace_id: &str,
        repo_url: &str,
        commit_sha: &str,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<(String, exact_revision::StagedExactRevision)> {
        let workspace = self.workspace(workspace_id)?;
        let normalized_repo = validate_publication_repo(workspace, repo_url)?;
        let root = workspace.git_dir.join("athena").join("publication-staging");
        let worktree = self
            .create_execution_worktree(
                &root,
                workspace_id,
                &normalized_repo,
                commit_sha,
                command_id,
                cancellation,
            )
            .await?;
        let staged =
            exact_revision::stage_exact_revision(worktree.path(), commit_sha, cancellation).await;
        self.remove_execution_worktree(&worktree, &CancellationToken::new())
            .await?;
        Ok((normalized_repo, staged?))
    }
}

fn parse_publication_lab_id(raw: &str) -> ApplicationResult<Uuid> {
    Uuid::parse_str(raw)
        .ok()
        .filter(|lab_id| lab_id.to_string() == raw)
        .ok_or_else(|| {
            EndpointApplicationError::known_invalid_argument(
                "invalid_lab",
                "lab_id must be one canonical UUID",
            )
        })
}

fn validate_publication_repo(
    workspace: &WorkspaceRecord,
    requested_repo_url: &str,
) -> ApplicationResult<String> {
    let repo_url = athena_core_control::normalize_repo_identity(requested_repo_url);
    let enrolled_repo = workspace.repo_url.as_deref().ok_or_else(|| {
        EndpointApplicationError::known_failed_precondition(
            "workspace_repo_missing",
            "publication workspace has no enrolled repository identity",
        )
    })?;
    if repo_url.is_empty()
        || repo_url != requested_repo_url
        || repo_url != athena_core_control::normalize_repo_identity(enrolled_repo)
    {
        return Err(EndpointApplicationError::known_failed_precondition(
            "publication_repo_mismatch",
            "publication repository does not match the enrolled workspace",
        ));
    }
    Ok(repo_url)
}

fn code_bundle_control_error(error: ControlClientError) -> EndpointApplicationError {
    let message = error.to_string();
    match error {
        ControlClientError::Credential(_) | ControlClientError::Authentication(_) => {
            EndpointApplicationError::known(
                FailureKind::Unauthenticated,
                "code_bundle_unauthenticated",
                message,
                false,
            )
        }
        ControlClientError::Http {
            failure: Some(failure),
            ..
        } => EndpointApplicationError {
            kind: failure.kind,
            code: failure.code,
            message: failure.message,
            retryable: failure.retryable,
            certainty: failure.certainty,
            grpc_code: None,
        },
        ControlClientError::Http { status, .. } => match status {
            400 | 422 => {
                EndpointApplicationError::known_invalid_argument("code_bundle_rejected", message)
            }
            401 => EndpointApplicationError::known(
                FailureKind::Unauthenticated,
                "code_bundle_unauthenticated",
                message,
                false,
            ),
            403 => {
                EndpointApplicationError::known_permission_denied("code_bundle_forbidden", message)
            }
            404 => EndpointApplicationError::known_not_found("code_bundle_not_found", message),
            409 => EndpointApplicationError::known_conflict("code_bundle_conflict", message),
            412 => EndpointApplicationError::known_failed_precondition(
                "code_bundle_precondition_failed",
                message,
            ),
            429 => EndpointApplicationError::known_resource_exhausted(
                "code_bundle_capacity_exhausted",
                message,
            ),
            500..=599 => EndpointApplicationError::outcome_unknown(
                FailureKind::Unavailable,
                "code_bundle_unavailable",
                message,
                true,
            ),
            _ => EndpointApplicationError::known_internal("code_bundle_http_failed", message),
        },
        ControlClientError::Transport(_) => EndpointApplicationError::outcome_unknown(
            FailureKind::Unavailable,
            "code_bundle_unavailable",
            message,
            true,
        ),
        ControlClientError::Cancelled => EndpointApplicationError::outcome_unknown(
            FailureKind::Unavailable,
            "code_bundle_cancelled",
            message,
            true,
        ),
        ControlClientError::Contract(_) => {
            EndpointApplicationError::known_internal("code_bundle_contract_invalid", message)
        }
    }
}
