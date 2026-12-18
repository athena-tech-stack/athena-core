use super::*;

fn git_commit_effect_failure(error: EndpointApplicationError) -> EndpointApplicationError {
    error.with_certainty(athena_core_control::FailureCertainty::Unknown)
}

impl EndpointCommandHandler {
    pub(super) async fn git_commit(
        &self,
        command_id: &str,
        command: athena_proto::runtime::endpoint::v1::GitCommitCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let fence = require_fence(command.materialization)?;
        let workspace = self.workspace(&fence.workspace_id)?;
        let lock = self.workspace_lock(&workspace.workspace_id)?;
        let _lock = lock.lock().await;
        let materialization = self
            .materialization_without_status(&fence, cancellation)
            .await?;
        if command.message.trim() != command.message
            || command.message.is_empty()
            || command.message.len() > 64 * 1024
        {
            return Err(EndpointApplicationError::known_invalid_argument(
                "invalid_commit_message",
                "commit message must be non-empty, trimmed, and at most 64 KiB",
            ));
        }
        // The trailer is the crash-recovery receipt. Replays must observe it
        // before mutable environmental preconditions such as the current Git
        // identity; this lookup is still before the mutation boundary.
        let trailer = format!("Athena-Command-Id: {command_id}");
        if let Some(commit_sha) = self
            .git
            .optional_text(
                &materialization.path,
                [
                    "log",
                    "--all",
                    "--fixed-strings",
                    "--format=%H",
                    "-1",
                    &format!("--grep={trailer}"),
                ],
                cancellation,
            )
            .await?
        {
            validate_commit_id(&commit_sha)?;
            return Ok(command_result::Outcome::GitCommit(GitCommitResult {
                commit_sha,
            }));
        }
        self.git
            .require_commit_identity(&materialization.path, cancellation)
            .await?;
        let before = self
            .git
            .status(
                &materialization.path,
                Some(&materialization.fence.branch_name),
                cancellation,
            )
            .await?;
        let mut add = vec![OsString::from("add")];
        if command.paths.is_empty() {
            add.push(OsString::from("-A"));
        } else {
            add.push(OsString::from("--"));
            for path in &command.paths {
                let _ = resolve_workspace_path(&materialization.path, path, false)?;
                add.push(OsString::from(path));
            }
        }
        let outcome = async {
            self.git
                .checked(&materialization.path, add, cancellation)
                .await?;
            let staged = self
                .git
                .run(
                    &materialization.path,
                    ["diff", "--cached", "--quiet"],
                    cancellation,
                )
                .await?;
            match staged.exit_code {
                0 => {
                    return Err(EndpointApplicationError::known_failed_precondition(
                        "nothing_to_commit",
                        "selected paths contain no changes to commit",
                    ))
                }
                1 => {}
                _ => {
                    return Err(EndpointApplicationError::known_failed_precondition(
                        "git_failed",
                        git_detail(&staged),
                    ))
                }
            }
            let message = format!("{}\n\n{trailer}", command.message);
            self.git
                .checked(
                    &materialization.path,
                    ["commit", "-m", &message],
                    cancellation,
                )
                .await?;
            let commit_sha = self
                .git
                .optional_text(&materialization.path, ["rev-parse", "HEAD"], cancellation)
                .await?
                .ok_or_else(|| {
                    EndpointApplicationError::known_internal(
                        "git_invalid_output",
                        "Git commit returned no HEAD",
                    )
                })?;
            validate_commit_id(&commit_sha)?;
            Ok(command_result::Outcome::GitCommit(GitCommitResult {
                commit_sha,
            }))
        }
        .await;

        match outcome {
            Ok(result) => Ok(result),
            Err(error) => Err(self
                .reconcile_failed_commit(&materialization, &before, error, cancellation)
                .await),
        }
    }

    pub(super) async fn reconcile_failed_commit(
        &self,
        materialization: &LocalMaterialization,
        before: &GitStatus,
        mut error: EndpointApplicationError,
        cancellation: &CancellationToken,
    ) -> EndpointApplicationError {
        // A normally exited Git command can leave staged changes without
        // creating a commit. Reconcile that state while still owning the
        // workspace lane; no rollback or lock-file deletion is needed.
        // Cancellation, signal death, lost output, and unexpected failures do
        // not prove a settled outcome and retain the existing bounded fence.
        if error.certainty == athena_core_control::FailureCertainty::Known
            && matches!(
                error.code.as_str(),
                "git_failed" | "git_start_failed" | "nothing_to_commit"
            )
            && !cancellation.is_cancelled()
        {
            if let Ok(after) = self
                .git
                .status(&materialization.path, Some(&before.branch), cancellation)
                .await
            {
                if after.head == before.head {
                    error.message.push_str(
                        "\nNo commit was created; HEAD is unchanged. Working-tree and index changes have been preserved.",
                    );
                    return error;
                }
            }
        }
        git_commit_effect_failure(error)
    }

    pub(super) async fn git_push(
        &self,
        command: athena_proto::runtime::endpoint::v1::GitPushCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let fence = require_fence(command.materialization)?;
        let workspace = self.workspace(&fence.workspace_id)?.clone();
        let lock = self.workspace_lock(&workspace.workspace_id)?;
        let _lock = lock.lock().await;
        let (materialization, _) = self.materialization(&fence, cancellation).await?;
        if command.branch_name != materialization.fence.branch_name {
            return Err(EndpointApplicationError::known_failed_precondition(
                "branch_mismatch",
                "push branch must equal the fenced authoring-context branch",
            ));
        }
        validate_commit_id(&command.commit_sha)?;
        let target = command.commit_sha;
        let target_exists = self
            .git
            .run(
                &materialization.path,
                ["cat-file", "-e", &format!("{target}^{{commit}}")],
                cancellation,
            )
            .await?;
        if !target_exists.success {
            return Err(EndpointApplicationError::known_failed_precondition(
                "head_unreachable",
                "push commit is unavailable on this endpoint",
            ));
        }
        let remote = self
            .validated_remote(&workspace, &command.remote_name, cancellation)
            .await?;
        let actual = self
            .remote_head_value(
                &materialization.path,
                &remote,
                &command.branch_name,
                cancellation,
            )
            .await?;
        if actual.as_deref() == Some(target.as_str()) {
            return Ok(command_result::Outcome::GitPush(GitPushResult {
                remote_head_sha: target,
            }));
        }
        // Athena's published pointer is not an origin observation. The endpoint
        // owns both the observed remote ref and the lease that replaces it.
        if let Some(remote_head) = actual.as_deref() {
            self.git
                .ensure_commit(&materialization.path, &remote, remote_head, cancellation)
                .await?;
            if !self
                .git
                .is_ancestor(&materialization.path, remote_head, &target, cancellation)
                .await?
            {
                return Err(EndpointApplicationError::known_conflict(
                    "non_fast_forward",
                    "origin branch is not an ancestor of the publication commit; reconcile before publishing",
                ));
            }
        }
        // An empty lease value means the ref must still be absent. Always use
        // an exact lease, including the first push of an Athena-created branch.
        let mut arguments = vec![
            OsString::from("push"),
            OsString::from("--porcelain"),
            OsString::from("--no-follow-tags"),
            OsString::from(format!(
                "--force-with-lease=refs/heads/{}:{}",
                command.branch_name,
                actual.as_deref().unwrap_or(""),
            )),
        ];
        arguments.push(OsString::from(&remote));
        arguments.push(OsString::from(format!(
            "{target}:refs/heads/{}",
            command.branch_name
        )));
        let output = self
            .git
            .run(&materialization.path, arguments, cancellation)
            .await;
        if !matches!(&output, Ok(output) if output.success) {
            // A failed transport can still have pushed. Only a fresh remote
            // observation can prove the exact target was published.
            let after = self
                .remote_head_value(
                    &materialization.path,
                    &remote,
                    &command.branch_name,
                    cancellation,
                )
                .await
                .map_err(|error| error.with_certainty(FailureCertainty::Unknown))?;
            if after.as_deref() == Some(target.as_str()) {
                return Ok(command_result::Outcome::GitPush(GitPushResult {
                    remote_head_sha: target,
                }));
            }
            let output = output.map_err(|error| error.with_certainty(FailureCertainty::Unknown))?;
            // For this single-ref push, porcelain's rejection record proves
            // Git refused the mutation. A transport exit alone does not.
            let rejected = output
                .stdout
                .split(|byte| *byte == b'\n')
                .any(|line| line.starts_with(b"!\t"));
            if !rejected {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "git_push_failed",
                    git_detail(&output),
                )
                .with_certainty(FailureCertainty::Unknown));
            }
            if after != actual {
                return Err(EndpointApplicationError::known_conflict(
                    "remote_head_changed",
                    "origin branch changed during publication; the exact push lease was rejected",
                ));
            }
            return Err(EndpointApplicationError::known_failed_precondition(
                "git_push_failed",
                git_detail(&output),
            ));
        }
        Ok(command_result::Outcome::GitPush(GitPushResult {
            remote_head_sha: target,
        }))
    }

    pub(super) async fn reconcile_materialization(
        &self,
        command: athena_proto::runtime::endpoint::v1::ReconcileMaterializationCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let fence = require_fence(command.materialization)?;
        if command.branch_name != fence.branch_name {
            return Err(EndpointApplicationError::known_failed_precondition(
                "branch_mismatch",
                "reconcile branch must equal the fenced authoring-context branch",
            ));
        }
        let mode = MaterializationReconcileMode::try_from(command.mode)
            .ok()
            .filter(|mode| *mode != MaterializationReconcileMode::Unspecified)
            .ok_or_else(|| {
                EndpointApplicationError::known_invalid_argument(
                    "invalid_reconcile_mode",
                    "reconcile mode must be fast-forward-only, rebase, or merge",
                )
            })?;
        let workspace = self.workspace(&fence.workspace_id)?.clone();
        let lock = self.workspace_lock(&workspace.workspace_id)?;
        let _lock = lock.lock().await;
        let (materialization, _) = self.materialization(&fence, cancellation).await?;
        let remote = self
            .validated_remote(&workspace, &command.remote_name, cancellation)
            .await?;
        self.git
            .validate_branch(&materialization.path, &command.branch_name, cancellation)
            .await?;
        let before = self
            .git
            .status(
                &materialization.path,
                Some(&command.branch_name),
                cancellation,
            )
            .await?;
        if before.dirty {
            return Err(EndpointApplicationError::known_failed_precondition(
                "target_dirty",
                "dirty materialization cannot be reconciled",
            ));
        }
        let before_head = before.head.ok_or_else(|| {
            EndpointApplicationError::known_internal(
                "git_invalid_output",
                "materialization has no HEAD",
            )
        })?;
        let fetch = self
            .git
            .run(
                &materialization.path,
                [
                    "fetch",
                    &remote,
                    &format!("refs/heads/{}", command.branch_name),
                ],
                cancellation,
            )
            .await?;
        if !fetch.success {
            return Err(EndpointApplicationError::known_unavailable(
                "git_fetch_failed",
                git_detail(&fetch),
            ));
        }
        let remote_head = self
            .git
            .optional_text(
                &materialization.path,
                ["rev-parse", "--verify", "FETCH_HEAD^{commit}"],
                cancellation,
            )
            .await?
            .ok_or_else(|| {
                EndpointApplicationError::known_internal(
                    "git_invalid_output",
                    "Git fetch did not produce an exact remote branch head",
                )
            })?;
        validate_commit_id(&remote_head)?;
        if let Some(expected) = command.expected_remote_head_sha.as_deref() {
            if expected.trim() != expected || expected.is_empty() {
                return Err(EndpointApplicationError::known_internal(
                    "invalid_remote_head",
                    "expected_remote_head_sha must be a non-empty trimmed commit ID",
                ));
            }
            validate_commit_id(expected)?;
            if expected != remote_head {
                return Err(EndpointApplicationError::known_conflict(
                    "cas_mismatch",
                    "remote branch changed before reconcile",
                ));
            }
        }
        if before_head != remote_head {
            let arguments = match mode {
                MaterializationReconcileMode::FastForwardOnly => {
                    // Behind can fast-forward; ahead is already up to date.
                    // Only histories with neither ancestry relation diverge.
                    let behind = self
                        .git
                        .is_ancestor(
                            &materialization.path,
                            &before_head,
                            &remote_head,
                            cancellation,
                        )
                        .await?;
                    if !behind
                        && !self
                            .git
                            .is_ancestor(
                                &materialization.path,
                                &remote_head,
                                &before_head,
                                cancellation,
                            )
                            .await?
                    {
                        return Err(EndpointApplicationError::known_conflict(
                            "non_fast_forward",
                            "fast-forward reconcile is not possible because the branches diverged",
                        ));
                    }
                    vec![
                        OsString::from("merge"),
                        OsString::from("--ff-only"),
                        OsString::from(&remote_head),
                    ]
                }
                MaterializationReconcileMode::Rebase => {
                    vec![OsString::from("rebase"), OsString::from(&remote_head)]
                }
                MaterializationReconcileMode::Merge => vec![
                    OsString::from("merge"),
                    OsString::from("--no-edit"),
                    OsString::from(&remote_head),
                ],
                MaterializationReconcileMode::Unspecified => unreachable!(),
            };
            let applied = match self
                .git
                .run(&materialization.path, arguments, cancellation)
                .await
            {
                Ok(applied) => applied,
                Err(error) => {
                    self.abort_reconcile(&materialization.path, mode).await?;
                    return Err(error);
                }
            };
            if !applied.success {
                let detail = git_detail(&applied);
                self.abort_reconcile(&materialization.path, mode).await?;
                return Err(EndpointApplicationError::known_failed_precondition(
                    "git_reconcile_failed",
                    detail,
                ));
            }
        }
        let status = self
            .git
            .status(
                &materialization.path,
                Some(&command.branch_name),
                cancellation,
            )
            .await?;
        if status.dirty {
            return Err(EndpointApplicationError::known_unavailable(
                "git_reconcile_uncertain",
                "reconcile completed with an unexpectedly dirty materialization",
            ));
        }
        let head_sha = status.head.ok_or_else(|| {
            EndpointApplicationError::known_internal(
                "git_invalid_output",
                "reconcile returned no HEAD",
            )
        })?;
        Ok(command_result::Outcome::MaterializationReconciled(
            MaterializationReconciledResult {
                materialization: Some(fence),
                remote_name: remote,
                branch_name: command.branch_name,
                mode: mode as i32,
                head_sha,
            },
        ))
    }

    pub(super) async fn abort_reconcile(
        &self,
        root: &Path,
        mode: MaterializationReconcileMode,
    ) -> ApplicationResult<()> {
        let cleanup = CancellationToken::new();
        let arguments = match mode {
            MaterializationReconcileMode::Rebase => ["rebase", "--abort"],
            MaterializationReconcileMode::Merge => ["merge", "--abort"],
            MaterializationReconcileMode::FastForwardOnly
            | MaterializationReconcileMode::Unspecified => return Ok(()),
        };
        let output = self.git.run(root, arguments, &cleanup).await?;
        if output.success {
            Ok(())
        } else {
            Err(EndpointApplicationError::known_unavailable(
                "git_reconcile_uncertain",
                format!(
                    "reconcile failed and cleanup could not restore the materialization: {}",
                    git_detail(&output)
                ),
            ))
        }
    }

    pub(super) async fn list_remote_branches(
        &self,
        workspace_id: String,
        remote_name: String,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let workspace = self.workspace(&workspace_id)?;
        let remote = self
            .validated_remote(workspace, &remote_name, cancellation)
            .await?;
        let output = self
            .git
            .run(
                &workspace.local_path,
                ["ls-remote", "--heads", &remote],
                cancellation,
            )
            .await?;
        if !output.success {
            return Err(EndpointApplicationError::known_unavailable(
                "git_remote_failed",
                git_detail(&output),
            ));
        }
        let text = String::from_utf8(output.stdout).map_err(|error| {
            EndpointApplicationError::known_internal(
                "git_invalid_output",
                format!("remote branch output is not UTF-8: {error}"),
            )
        })?;
        Ok(command_result::Outcome::RemoteBranches(
            RemoteBranchesResult {
                branches: parse_remote_branches(&text),
            },
        ))
    }

    pub(super) async fn remote_head(
        &self,
        command: GetRemoteHeadCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let workspace = self.workspace(&command.workspace_id)?;
        let remote = self
            .validated_remote(workspace, &command.remote_name, cancellation)
            .await?;
        self.git
            .validate_branch(&workspace.local_path, &command.branch_name, cancellation)
            .await?;
        let head = self
            .remote_head_value(
                &workspace.local_path,
                &remote,
                &command.branch_name,
                cancellation,
            )
            .await?;
        Ok(command_result::Outcome::RemoteHead(RemoteHeadResult {
            branch_name: command.branch_name,
            head_sha: head,
        }))
    }

    pub(super) async fn remote_head_value(
        &self,
        root: &Path,
        remote: &str,
        branch: &str,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<Option<String>> {
        let reference = format!("refs/heads/{branch}");
        let output = self
            .git
            .run(
                root,
                ["ls-remote", "--heads", remote, &reference],
                cancellation,
            )
            .await?;
        if !output.success {
            return Err(EndpointApplicationError::known_unavailable(
                "git_remote_failed",
                git_detail(&output),
            ));
        }
        let text = String::from_utf8(output.stdout).map_err(|error| {
            EndpointApplicationError::known_internal(
                "git_invalid_output",
                format!("remote head output is not UTF-8: {error}"),
            )
        })?;
        Ok(parse_remote_branches(&text)
            .into_iter()
            .find(|candidate| candidate.branch_name == branch)
            .map(|candidate| candidate.head_sha))
    }

    pub(super) async fn validated_remote(
        &self,
        workspace: &WorkspaceRecord,
        requested: &str,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<String> {
        let remote = requested.trim();
        if remote.is_empty() || remote != requested {
            return Err(EndpointApplicationError::known_invalid_argument(
                "invalid_remote",
                "remote_name must be non-empty and trimmed",
            ));
        }
        let fetch = self
            .git
            .checked(
                &workspace.local_path,
                ["remote", "get-url", "--all", remote],
                cancellation,
            )
            .await?;
        let push = self
            .git
            .checked(
                &workspace.local_path,
                ["remote", "get-url", "--push", "--all", remote],
                cancellation,
            )
            .await?;
        let fetch = remote_identities(&workspace.local_path, &fetch)?;
        let push = remote_identities(&workspace.local_path, &push)?;
        if fetch.len() != 1 || push.len() != 1 || fetch != push {
            return Err(EndpointApplicationError::known_failed_precondition(
                "repository_identity_mismatch",
                format!("remote '{remote}' must identify one repository for fetch and push"),
            ));
        }
        if let Some(expected) = workspace.repo_url.as_deref() {
            let expected = athena_core_control::normalize_repo_identity(expected);
            if fetch.first().is_none_or(|actual| *actual != expected) {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "repository_identity_mismatch",
                    format!("remote '{remote}' does not match the enrolled repository"),
                ));
            }
        }
        Ok(remote.to_owned())
    }

    pub(super) async fn inspector_runtime(
        &self,
        materialization: &LocalMaterialization,
    ) -> ApplicationResult<(Arc<StdMutex<InspectorBuilder>>, Arc<InspectorService>)> {
        let binding_id = materialization
            .fence
            .context_materialization_binding_id
            .clone();
        let mut inspectors = self.inspectors.lock().await;
        let must_replace = inspectors.get(&binding_id).is_none_or(|runtime| {
            runtime.materialization.fence != materialization.fence
                || runtime.materialization.path != materialization.path
        });
        if must_replace {
            let builder = InspectorBuilder::new(&materialization.path).map_err(|error| {
                EndpointApplicationError::known_failed_precondition(
                    "inspector_build_failed",
                    error.to_string(),
                )
            })?;
            let builder = Arc::new(StdMutex::new(builder));
            let service = InspectorService::new(&materialization.path, Arc::clone(&builder))
                .map_err(|error| {
                    EndpointApplicationError::known_unavailable(
                        "inspector_service_failed",
                        error.to_string(),
                    )
                })?;
            inspectors.insert(
                binding_id.clone(),
                InspectorRuntime {
                    materialization: materialization.clone(),
                    builder,
                    service,
                },
            );
        }
        let runtime = inspectors
            .get(&binding_id)
            .expect("configured inspector runtime inserted");
        Ok((Arc::clone(&runtime.builder), Arc::clone(&runtime.service)))
    }

    /// Caller holds the checkout operation lock and has validated the exact fence.
    /// Python scanner preparation is deliberately outside this lifecycle.
    pub(super) async fn refresh_inspectors(
        &self,
        materialization: &LocalMaterialization,
        checkout_guard: Arc<tokio::sync::OwnedMutexGuard<()>>,
    ) -> ApplicationResult<Vec<athena_proto::discovery::v1::InspectorDescriptor>> {
        let (_, service) = self.inspector_runtime(materialization).await?;
        let preparation =
            load_discovery_config(&materialization.path, &SupportedLanguageRegistry::default())
                .map_err(|error| error.to_string())
                .and_then(|config| {
                    service
                        .configure(config.inspectors_paths)
                        .map_err(|error| error.to_string())
                });
        if let Err(error) = preparation {
            service.record_failure(&error);
            return Err(EndpointApplicationError::known_failed_precondition(
                "inspector_config_failed",
                error,
            ));
        }
        let prepared_service = Arc::clone(&service);
        let prepared = tokio::task::spawn_blocking(move || {
            // Blocking filesystem work cannot be cancelled by dropping its awaiter.
            // Keep checkout exclusion until that work actually stops.
            let _checkout_guard = checkout_guard;
            prepared_service.refresh()
        })
        .await
        .map_err(|error| {
            EndpointApplicationError::known_internal("inspector_refresh_failed", error.to_string())
        })?
        .map_err(|error| {
            EndpointApplicationError::known_failed_precondition(
                "inspector_refresh_failed",
                error.to_string(),
            )
        });
        let binding_id = Uuid::parse_str(&materialization.fence.context_materialization_binding_id)
            .map_err(|_| {
                EndpointApplicationError::known_internal(
                    "inspector_source_invalid",
                    "invalid inspector binding",
                )
            })?;
        service
            .upload_prepared(&self.control_client, binding_id)
            .await;
        prepared
    }

    pub(super) async fn refresh_inspector_catalog(
        &self,
        command: athena_proto::runtime::endpoint::v1::RefreshInspectorsCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let fence = require_fence(command.materialization)?;
        let workspace_lock = self.workspace_lock(&fence.workspace_id)?;
        let guard = Arc::new(workspace_lock.lock_owned().await);
        let (materialization, _) = self.materialization(&fence, cancellation).await?;
        let refresh = self
            .refresh_inspectors(&materialization, Arc::clone(&guard))
            .await;
        // Do not publish results after an external checkout switch or relocation.
        let (current, _) = self.materialization(&fence, cancellation).await?;
        if current.path != materialization.path {
            return Err(EndpointApplicationError::known_failed_precondition(
                "stale_materialization",
                "inspector materialization changed during refresh",
            ));
        }
        let catalog = self
            .inspectors
            .lock()
            .await
            .get(&fence.context_materialization_binding_id)
            .filter(|runtime| {
                runtime.materialization.fence == fence
                    && runtime.materialization.path == current.path
            })
            .and_then(|runtime| runtime.service.observation());
        if catalog.is_none() {
            refresh?;
        }
        Ok(command_result::Outcome::InspectorCatalog(
            InspectorCatalogResult {
                materialization: Some(fence),
                materialized_path: current.path.to_string_lossy().into_owned(),
                catalog,
            },
        ))
    }

    pub(super) async fn execute_repository_tool(
        &self,
        command_id: &str,
        command: athena_proto::runtime::endpoint::v1::ExecuteRepositoryToolCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let fence = require_fence(command.materialization)?;
        let workspace = self.workspace(&fence.workspace_id)?;
        let lock = self.workspace_lock(&workspace.workspace_id)?;
        let _lock = lock.lock().await;
        let (materialization, _) = self.materialization(&fence, cancellation).await?;
        let output = repository_tools::execute(
            &materialization.path,
            &self.git,
            &workspace.git_dir,
            &workspace.workspace_id,
            command_id,
            &workspace.canonical_remote_name,
            &command.tool_name,
            command.parameters,
            cancellation,
        )
        .await?;
        Ok(command_result::Outcome::RepositoryTool(
            RepositoryToolResult {
                materialization: Some(fence),
                tool_name: command.tool_name,
                content: Some(output.content),
                metadata: output.metadata,
            },
        ))
    }

    pub(super) async fn stop_inspectors_for_binding(
        &self,
        binding_id: &str,
    ) -> ApplicationResult<()> {
        self.inspectors.lock().await.remove(binding_id);
        Ok(())
    }

    pub(super) fn workspace(&self, workspace_id: &str) -> ApplicationResult<&WorkspaceRecord> {
        self.workspaces.get(workspace_id).ok_or_else(|| {
            EndpointApplicationError::known_not_found(
                "workspace_not_found",
                format!("workspace '{workspace_id}' is not registered on this endpoint"),
            )
        })
    }

    pub(super) fn workspace_lock(&self, workspace_id: &str) -> ApplicationResult<Arc<Mutex<()>>> {
        self.workspace_locks
            .get(workspace_id)
            .cloned()
            .ok_or_else(|| {
                EndpointApplicationError::known_not_found(
                    "workspace_not_found",
                    format!("workspace '{workspace_id}' has no operation lane"),
                )
            })
    }
}

#[cfg(test)]
mod certainty_tests {
    use super::*;

    #[test]
    fn commit_effect_boundary_makes_unrecognized_failures_unknown() {
        let error = EndpointApplicationError::known_internal(
            "future_git_failure",
            "a future Git failure occurred after the commit effect boundary",
        );

        let classified = git_commit_effect_failure(error);

        assert_eq!(classified.code, "future_git_failure");
        assert_eq!(classified.kind, athena_core_control::FailureKind::Internal);
        assert_eq!(
            classified.certainty,
            athena_core_control::FailureCertainty::Unknown
        );
    }
}
