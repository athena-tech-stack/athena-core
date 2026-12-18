use super::*;

impl EndpointCommandHandler {
    pub fn new(
        endpoint_id: impl Into<String>,
        workspaces: impl IntoIterator<Item = EndpointWorkspaceRegistration>,
        control_client: ControlClient,
        shutdown: CancellationToken,
        supervisor: crate::lifecycle::ResourceSupervisor,
    ) -> ApplicationResult<Self> {
        let endpoint_id = endpoint_id.into();
        if !is_canonical_uuid(&endpoint_id) {
            return Err(EndpointApplicationError::known_invalid_argument(
                "invalid_endpoint",
                "endpoint_id must be one canonical UUID",
            ));
        }
        let mut records = BTreeMap::new();
        let mut locks = BTreeMap::new();
        for workspace in workspaces {
            if workspace.workspace_id.trim() != workspace.workspace_id
                || !is_canonical_uuid(&workspace.workspace_id)
            {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "invalid_workspace",
                    "workspace_id must be one canonical UUID",
                ));
            }
            if workspace.canonical_remote_name.trim() != workspace.canonical_remote_name
                || workspace.canonical_remote_name.is_empty()
            {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "invalid_workspace",
                    format!(
                        "workspace {} has no canonical Git remote",
                        workspace.workspace_id
                    ),
                ));
            }
            let local_path = workspace.local_path.canonicalize().map_err(|error| {
                EndpointApplicationError::known_not_found(
                    "workspace_missing",
                    format!(
                        "could not resolve workspace {}: {error}",
                        workspace.local_path.display()
                    ),
                )
            })?;
            if !local_path.is_dir() {
                return Err(EndpointApplicationError::known_not_found(
                    "workspace_missing",
                    format!("workspace is not a directory: {}", local_path.display()),
                ));
            }
            let git_dir = resolve_workspace_git_dir(&local_path)?;
            let workspace_id = workspace.workspace_id;
            if records.contains_key(&workspace_id) {
                return Err(EndpointApplicationError::known_conflict(
                    "duplicate_workspace",
                    format!("workspace {workspace_id} was registered twice"),
                ));
            }
            locks.insert(workspace_id.clone(), Arc::new(Mutex::new(())));
            records.insert(
                workspace_id.clone(),
                WorkspaceRecord {
                    workspace_id,
                    local_path,
                    git_dir,
                    repo_url: workspace.repo_url,
                    canonical_remote_name: workspace.canonical_remote_name,
                },
            );
        }
        for workspace in records.values() {
            repository_tools::recover_patch_transactions(
                &workspace.local_path,
                &workspace.git_dir,
                &workspace.workspace_id,
            )?;
        }
        Ok(Self {
            control_client,
            workspaces: records,
            workspace_locks: locks,
            materializations: RwLock::new(BTreeMap::new()),
            active_commands: Arc::new(StdMutex::new(BTreeMap::new())),
            process_sessions: super::process_sessions::ProcessSessionManager::with_journal(
                supervisor.journal().clone(),
            ),
            python_repl: super::python_repl::PythonReplSupervisor::default(),
            supervisor,
            draining: AtomicBool::new(false),
            shutdown,
            git: GitRunner::default(),
            inspectors: Mutex::new(BTreeMap::new()),
        })
    }

    pub async fn reconcile_process_sessions(&self) -> ApplicationResult<()> {
        self.process_sessions.reconcile_recovered().await
    }

    pub async fn command_result_acknowledged(&self, command_id: &str) -> ApplicationResult<()> {
        self.process_sessions
            .command_result_acknowledged(command_id)
            .await
    }

    pub async fn handle_command(
        &self,
        command: EndpointCommand,
    ) -> ApplicationResult<command_result::Outcome> {
        let EndpointCommand {
            command_id,
            deadline_unix_ms,
            target_connection_generation,
            payload,
            ..
        } = command;
        let payload = payload.ok_or_else(|| {
            EndpointApplicationError::known_invalid_argument(
                "invalid_command",
                "endpoint command omitted its typed payload",
            )
        })?;
        if !is_canonical_uuid(&command_id) {
            return Err(EndpointApplicationError::known_invalid_argument(
                "invalid_command",
                "command_id must be one canonical UUID",
            ));
        }
        match &payload {
            endpoint_command::Payload::Cancel(cancel) => {
                if !is_canonical_uuid(&cancel.target_command_id) {
                    return Err(EndpointApplicationError::known_invalid_argument(
                        "invalid_command",
                        "cancel target_command_id must be one canonical UUID",
                    ));
                }
                self.cancel_command(&cancel.target_command_id);
                return Ok(completed());
            }
            endpoint_command::Payload::Drain(drain) => {
                if drain.grace_seconds > 3_600 {
                    return Err(EndpointApplicationError::known_invalid_argument(
                        "invalid_command",
                        "drain grace_seconds must not exceed 3600",
                    ));
                }
                self.begin_drain(Duration::from_secs(u64::from(drain.grace_seconds)))
                    .await?;
                return Ok(completed());
            }
            _ if self.draining.load(Ordering::Acquire) => {
                return Err(EndpointApplicationError::known_unavailable(
                    "endpoint_draining",
                    "endpoint is draining and accepts no new commands",
                ));
            }
            _ => {}
        }

        let cancellation = CancellationToken::new();
        {
            let mut active = self
                .active_commands
                .lock()
                .expect("active command lock poisoned");
            if active.contains_key(&command_id) {
                return Err(EndpointApplicationError::known_conflict(
                    "duplicate_command",
                    format!("command {command_id} is already running"),
                ));
            }
            active.insert(command_id.clone(), cancellation.clone());
        }
        let _active = ActiveCommandGuard {
            command_id: command_id.clone(),
            active: Arc::clone(&self.active_commands),
        };
        let deadline = deadline_unix_ms;
        if deadline > 0 && deadline <= unix_time_millis() {
            return Err(EndpointApplicationError::known_failed_precondition(
                "deadline_exceeded",
                "endpoint command deadline elapsed before application",
            ));
        }
        await_command_deadline(
            self.dispatch(
                &command_id,
                target_connection_generation,
                payload,
                cancellation.clone(),
            ),
            deadline,
            cancellation,
        )
        .await
    }

    pub async fn begin_drain(&self, grace: Duration) -> ApplicationResult<()> {
        self.draining.store(true, Ordering::Release);
        let started = tokio::time::Instant::now();
        let cleanup_budget = (grace / 4).min(DRAIN_CLEANUP_TIMEOUT);
        let graceful_deadline = started + grace.saturating_sub(cleanup_budget);
        while !self
            .active_commands
            .lock()
            .expect("active command lock poisoned")
            .is_empty()
            && tokio::time::Instant::now() < graceful_deadline
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let cancellations = {
            self.active_commands
                .lock()
                .expect("active command lock poisoned")
                .values()
                .cloned()
                .collect::<Vec<_>>()
        };
        for cancellation in cancellations {
            cancellation.cancel();
        }
        self.process_sessions.terminate_all().await;
        self.python_repl.shutdown_all().await;
        let cleanup_deadline = started + grace;
        while !self
            .active_commands
            .lock()
            .expect("active command lock poisoned")
            .is_empty()
            && tokio::time::Instant::now() < cleanup_deadline
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        if !self
            .active_commands
            .lock()
            .expect("active command lock poisoned")
            .is_empty()
        {
            return Err(EndpointApplicationError::known_unavailable(
                "drain_cleanup_timeout",
                "endpoint commands did not finish cancellation cleanup before shutdown",
            ));
        }
        self.shutdown.cancel();
        self.inspectors.lock().await.clear();
        Ok(())
    }

    pub fn cancel_command(&self, command_id: &str) -> bool {
        let cancellation = self
            .active_commands
            .lock()
            .expect("active command lock poisoned")
            .get(command_id)
            .cloned();
        if let Some(cancellation) = cancellation {
            cancellation.cancel();
            true
        } else {
            false
        }
    }

    /// Resolve one server-issued physical binding without changing placement
    /// or branch selection. Process assignment owners must call this before
    /// launching user code rather than interpreting endpoint-local paths.
    pub async fn resolve_materialization(
        &self,
        fence: &MaterializationFence,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<PathBuf> {
        Ok(self.materialization(fence, cancellation).await?.0.path)
    }

    /// Produce the workspace-owned portion of the reconnect snapshot.
    ///
    /// Failed observations are represented conservatively as dirty/uncertain;
    /// they are never upgraded into portable state.
    pub async fn snapshot(
        &self,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<EndpointRuntimeSnapshot> {
        let registry = self.workspace_registry(cancellation).await?;
        let mut repositories = Vec::with_capacity(self.workspaces.len());
        for workspace in self.workspaces.values() {
            let status = self
                .git
                .status(&workspace.local_path, None, cancellation)
                .await;
            let (current_branch, last_commit_sha, is_dirty) = match status {
                Ok(status) => (Some(status.branch), status.head, status.dirty),
                Err(error) if cancellation.is_cancelled() => return Err(error),
                Err(_) => (None, None, true),
            };
            repositories.push(RepositoryObservation {
                workspace_id: workspace.workspace_id.clone(),
                local_path: workspace.local_path.display().to_string(),
                repo_url: workspace.repo_url.clone(),
                canonical_remote_name: Some(workspace.canonical_remote_name.clone()),
                current_branch,
                last_commit_sha,
                is_dirty,
            });
        }
        repositories.sort_by(|left, right| left.workspace_id.cmp(&right.workspace_id));
        let mut authoring_contexts = registry
            .workspaces
            .into_iter()
            .flat_map(|workspace| workspace.authoring_contexts)
            .collect::<Vec<_>>();
        authoring_contexts.sort_by(|left, right| {
            left.materialization
                .as_ref()
                .map(|fence| fence.context_materialization_binding_id.as_str())
                .cmp(
                    &right
                        .materialization
                        .as_ref()
                        .map(|fence| fence.context_materialization_binding_id.as_str()),
                )
        });
        Ok(EndpointRuntimeSnapshot {
            repositories,
            authoring_contexts,
            ..EndpointRuntimeSnapshot::default()
        })
    }

    pub(super) async fn dispatch(
        &self,
        command_id: &str,
        generation: u64,
        payload: endpoint_command::Payload,
        cancellation: CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        match payload {
            endpoint_command::Payload::FindManagedWorktree(command) => {
                self.find_managed_worktree(command, &cancellation).await
            }
            endpoint_command::Payload::AdoptManagedWorktree(command) => {
                self.adopt_managed_worktree(command, &cancellation).await
            }
            endpoint_command::Payload::EnsureMaterialization(command) => {
                self.ensure_materialization(command, &cancellation).await
            }
            endpoint_command::Payload::DeleteMaterialization(command) => {
                self.delete_materialization(command, &cancellation).await
            }
            endpoint_command::Payload::GetMaterializationStatus(command) => {
                self.get_materialization_status(command, &cancellation)
                    .await
            }
            endpoint_command::Payload::GetWorkspaceRegistry(_) => {
                Ok(command_result::Outcome::WorkspaceRegistry(
                    self.workspace_registry(&cancellation).await?,
                ))
            }
            endpoint_command::Payload::ListConfigs(command) => {
                let (materialization, _) = self
                    .materialization(&require_fence(command.materialization)?, &cancellation)
                    .await?;
                Ok(command_result::Outcome::ConfigList(ConfigListResult {
                    configs: list_configs(&materialization.path)?,
                }))
            }
            endpoint_command::Payload::ReadConfig(command) => {
                let (materialization, _) = self
                    .materialization(&require_fence(command.materialization)?, &cancellation)
                    .await?;
                let (document, sha256) = read_config(&materialization.path, &command.config_path)?;
                Ok(command_result::Outcome::ConfigDocument(
                    ConfigDocumentResult {
                        config_path: command.config_path,
                        sha256,
                        document: Some(encode_config_document(&document)?),
                    },
                ))
            }
            endpoint_command::Payload::InspectDiscovery(command) => {
                self.inspect_discovery(command, &cancellation).await
            }
            endpoint_command::Payload::DiscoverWorkspace(command) => {
                self.discover(command_id, generation, command, &cancellation)
                    .await
            }
            endpoint_command::Payload::PrepareExactPublication(command) => {
                self.prepare_exact_publication(command_id, generation, command, &cancellation)
                    .await
            }
            endpoint_command::Payload::UploadCodeBundle(command) => {
                self.upload_code_bundle(command_id, command, &cancellation)
                    .await
            }
            endpoint_command::Payload::InspectImage(command) => {
                self.inspect_image(command_id, command, &cancellation).await
            }
            endpoint_command::Payload::BuildImage(command) => {
                self.build_image(command_id, command, &cancellation).await
            }
            endpoint_command::Payload::GitStatus(command) => {
                let (_, status) = self
                    .materialization(&require_fence(command.materialization)?, &cancellation)
                    .await?;
                Ok(command_result::Outcome::GitStatus(git_status_result(
                    status,
                )))
            }
            endpoint_command::Payload::GitCommit(command) => {
                self.git_commit(command_id, command, &cancellation).await
            }
            endpoint_command::Payload::GitPush(command) => self
                .git_push(command, &cancellation)
                .await
                .map_err(git_mutation_failure),
            endpoint_command::Payload::ReconcileMaterialization(command) => self
                .reconcile_materialization(command, &cancellation)
                .await
                .map_err(git_mutation_failure),
            endpoint_command::Payload::ListRemoteBranches(command) => {
                self.list_remote_branches(command.workspace_id, command.remote_name, &cancellation)
                    .await
            }
            endpoint_command::Payload::GetRemoteHead(command) => {
                self.remote_head(command, &cancellation).await
            }
            endpoint_command::Payload::ReadWorkspaceFile(command) => {
                let (materialization, _) = self
                    .materialization(&require_fence(command.materialization)?, &cancellation)
                    .await?;
                let (content, sha256) = read_workspace_file(
                    &materialization.path,
                    &command.relative_path,
                    command.max_bytes,
                )?;
                Ok(command_result::Outcome::WorkspaceFile(
                    WorkspaceFileResult {
                        relative_path: command.relative_path,
                        content,
                        sha256,
                    },
                ))
            }
            endpoint_command::Payload::WriteWorkspaceFile(command) => {
                let fence = require_fence(command.materialization)?;
                let workspace = self.workspace(&fence.workspace_id)?;
                let lock = self.workspace_lock(&workspace.workspace_id)?;
                let _lock = lock.lock().await;
                let (materialization, _) = self.materialization(&fence, &cancellation).await?;
                let sha256 = write_workspace_file(
                    &materialization.path,
                    &command.relative_path,
                    &command.content,
                    command.expected_sha256.as_deref(),
                )?;
                Ok(command_result::Outcome::WorkspaceFileWritten(
                    WorkspaceFileWrittenResult {
                        relative_path: command.relative_path,
                        sha256,
                    },
                ))
            }
            endpoint_command::Payload::SearchWorkspaceFiles(command) => {
                let (materialization, _) = self
                    .materialization(&require_fence(command.materialization)?, &cancellation)
                    .await?;
                let (matches, truncated) = search_workspace_files(
                    &materialization.path,
                    &command.query,
                    &command.relative_paths,
                    command.max_matches,
                )?;
                Ok(command_result::Outcome::WorkspaceFileSearch(
                    WorkspaceFileSearchResult { matches, truncated },
                ))
            }
            endpoint_command::Payload::RefreshInspectors(command) => {
                self.refresh_inspector_catalog(command, &cancellation).await
            }
            endpoint_command::Payload::ExecuteRepositoryTool(command) => {
                self.execute_repository_tool(command_id, command, &cancellation)
                    .await
            }
            endpoint_command::Payload::StartProcessSession(command) => {
                let fence = require_fence(command.materialization.clone())?;
                let (materialization, _) = self.materialization(&fence, &cancellation).await?;
                Ok(command_result::Outcome::ProcessSession(
                    self.process_sessions
                        .start(&materialization.path, &command_id, command)
                        .await?,
                ))
            }
            endpoint_command::Payload::InteractProcessSession(command) => {
                Ok(command_result::Outcome::ProcessSession(
                    self.process_sessions
                        .interact(
                            &command.process_session_id,
                            &command_id,
                            command.chars.as_deref(),
                            command.yield_time_ms,
                            &cancellation,
                        )
                        .await?,
                ))
            }
            endpoint_command::Payload::TerminateProcessSession(command) => {
                Ok(command_result::Outcome::ProcessSession(
                    self.process_sessions
                        .terminate(&command.process_session_id, &command_id)
                        .await?,
                ))
            }
            endpoint_command::Payload::RunPythonCell(command) => {
                let fence = require_fence(command.materialization.clone())?;
                let (materialization, _) = self.materialization(&fence, &cancellation).await?;
                let output = self
                    .python_repl
                    .execute(
                        super::python_repl::PythonCellRequest {
                            owner_key: command.owner_key,
                            attachment_id: command.attachment_id,
                            binding_id: fence.context_materialization_binding_id,
                            worktree_path: materialization.path,
                            code: command.code,
                            timeout_s: command.timeout_s,
                            reset: command.reset,
                            base_url: Some(self.control_client.server_url().to_owned()),
                            lab_id: command.lab_id,
                            token: command.auth_token,
                        },
                        &cancellation,
                    )
                    .await?;
                Ok(command_result::Outcome::PythonCell(output))
            }
            endpoint_command::Payload::Cancel(_) | endpoint_command::Payload::Drain(_) => {
                Err(EndpointApplicationError::known_failed_precondition(
                    "unsupported_command",
                    "this command belongs to another endpoint application owner",
                ))
            }
        }
    }

    pub(super) async fn ensure_materialization(
        &self,
        command: athena_proto::runtime::endpoint::v1::EnsureMaterializationCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let fence = require_fence(command.materialization)?;
        validate_commit_id(&command.commit_sha)?;
        let workspace = self.workspace(&fence.workspace_id)?.clone();
        let lock = self.workspace_lock(&workspace.workspace_id)?;
        let _lock = lock.lock().await;
        self.git
            .install_authoring_exclude(&workspace.local_path, cancellation)
            .await?;

        let existing = {
            self.materializations
                .read()
                .expect("materialization lock poisoned")
                .get(&fence.context_materialization_binding_id)
                .cloned()
        };
        if let Some(existing) = existing {
            if existing.fence != fence {
                return Err(stale_fence_error());
            }
            if existing.path.exists() {
                let status = self
                    .git
                    .status(&existing.path, Some(&fence.branch_name), cancellation)
                    .await?;
                require_clean_exact_status(&status, &command.commit_sha)?;
                return Ok(command_result::Outcome::Materialization(
                    materialization_result_from_status(&existing, status),
                ));
            }
            if existing.kind == MaterializationKind::RepositoryRoot {
                return Err(EndpointApplicationError::known_not_found(
                    "workspace_missing",
                    "registered repository root is missing",
                ));
            }
            self.materializations
                .write()
                .expect("materialization lock poisoned")
                .remove(&fence.context_materialization_binding_id);
        }

        let (path, kind) =
            self.materialization_target(&workspace, &fence, command.requested_path)?;
        let mut worktree_created = false;
        let status = match kind {
            MaterializationKind::RepositoryRoot => {
                let status = self
                    .git
                    .status(&path, Some(&fence.branch_name), cancellation)
                    .await?;
                require_clean_exact_status(&status, &command.commit_sha)?;
                status
            }
            MaterializationKind::ManagedWorktree => {
                if path.exists() {
                    reject_symlink(&path)?;
                    let canonical = path.canonicalize().map_err(file_error)?;
                    if canonical != path {
                        return Err(EndpointApplicationError::known_failed_precondition(
                            "invalid_worktree",
                            "managed worktree path does not match its canonical binding path",
                        ));
                    }
                    if !self
                        .git
                        .is_registered_worktree(&workspace.local_path, &path, cancellation)
                        .await?
                    {
                        return Err(EndpointApplicationError::known_failed_precondition(
                            "invalid_worktree",
                            "managed path is not an exact registered Git worktree",
                        ));
                    }
                    let status = self
                        .git
                        .status(&path, Some(&fence.branch_name), cancellation)
                        .await?;
                    require_clean_exact_status(&status, &command.commit_sha)?;
                    status
                } else {
                    ensure_internal_parent(&workspace.local_path, &path)?;
                    self.git
                        .ensure_commit(
                            &workspace.local_path,
                            &workspace.canonical_remote_name,
                            &command.commit_sha,
                            cancellation,
                        )
                        .await?;
                    self.git
                        .create_worktree(
                            &workspace.local_path,
                            &path,
                            &fence.branch_name,
                            &command.commit_sha,
                            cancellation,
                        )
                        .await?;
                    worktree_created = true;
                    // The worktree now exists. Every later validation or I/O
                    // failure is an unknown terminal outcome for the ensure,
                    // even when its underlying code is normally definite.
                    let canonical = path
                        .canonicalize()
                        .map_err(file_error)
                        .map_err(materialization_outcome_ambiguous)?;
                    let status = self
                        .git
                        .status(&canonical, Some(&fence.branch_name), cancellation)
                        .await
                        .map_err(materialization_outcome_ambiguous)?;
                    require_clean_exact_status(&status, &command.commit_sha)
                        .map_err(materialization_outcome_ambiguous)?;
                    status
                }
            }
        };
        let path = path.canonicalize().map_err(file_error).map_err(|error| {
            if worktree_created {
                materialization_outcome_ambiguous(error)
            } else {
                error
            }
        })?;
        let materialization = LocalMaterialization {
            fence: fence.clone(),
            path,
            kind,
        };
        self.materializations
            .write()
            .expect("materialization lock poisoned")
            .insert(
                fence.context_materialization_binding_id.clone(),
                materialization.clone(),
            );
        Ok(command_result::Outcome::Materialization(
            materialization_result_from_status(&materialization, status),
        ))
    }

    pub(super) async fn get_materialization_status(
        &self,
        command: athena_proto::runtime::endpoint::v1::GetMaterializationStatusCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let fence = require_fence(command.materialization)?;
        let workspace = self.workspace(&fence.workspace_id)?.clone();
        let lock = self.workspace_lock(&workspace.workspace_id)?;
        let _lock = lock.lock().await;
        let expected_path = command.expected_path.trim();
        if expected_path.is_empty() || expected_path != command.expected_path {
            return Err(EndpointApplicationError::known_failed_precondition(
                "invalid_worktree_path",
                "materialization status requires one exact trimmed path",
            ));
        }
        let expected_target =
            self.materialization_target(&workspace, &fence, Some(command.expected_path))?;
        let existing = self
            .materializations
            .read()
            .expect("materialization lock poisoned")
            .get(&fence.context_materialization_binding_id)
            .cloned();
        if let Some(existing) = existing {
            if existing.fence != fence {
                return Err(stale_fence_error());
            }
            if existing.path != expected_target.0 || existing.kind != expected_target.1 {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "invalid_worktree_path",
                    "registered materialization does not match the exact expected path",
                ));
            }
            let (materialization, _) = self.materialization(&fence, cancellation).await?;
            let result = materialization_result(&materialization, &self.git, cancellation).await?;
            return Ok(command_result::Outcome::Materialization(result));
        }

        let (path, kind) = expected_target;
        if !path.exists() {
            return Err(EndpointApplicationError::known_not_found(
                "worktree_missing",
                "expected materialization path is missing",
            ));
        }
        reject_symlink(&path)?;
        let canonical_path = path.canonicalize().map_err(file_error)?;
        if canonical_path != path {
            return Err(EndpointApplicationError::known_failed_precondition(
                "invalid_worktree",
                "expected materialization path is not canonical",
            ));
        }
        if kind == MaterializationKind::ManagedWorktree
            && !self
                .git
                .is_registered_worktree(&workspace.local_path, &path, cancellation)
                .await?
        {
            return Err(EndpointApplicationError::known_failed_precondition(
                "invalid_worktree",
                "expected materialization is not an exact registered Git worktree",
            ));
        }
        let status = self
            .git
            .status(&path, Some(&fence.branch_name), cancellation)
            .await?;
        let materialization = LocalMaterialization {
            fence: fence.clone(),
            path,
            kind,
        };
        let replaced_root_bindings = {
            let mut materializations = self
                .materializations
                .write()
                .expect("materialization lock poisoned");
            let replaced = if kind == MaterializationKind::RepositoryRoot {
                materializations
                    .iter()
                    .filter(|(binding_id, candidate)| {
                        binding_id.as_str() != fence.context_materialization_binding_id
                            && candidate.fence.workspace_id == workspace.workspace_id
                            && candidate.kind == MaterializationKind::RepositoryRoot
                    })
                    .map(|(binding_id, _)| binding_id.clone())
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            for binding_id in &replaced {
                materializations.remove(binding_id);
            }
            materializations.insert(
                fence.context_materialization_binding_id.clone(),
                materialization.clone(),
            );
            replaced
        };
        for binding_id in replaced_root_bindings {
            self.stop_inspectors_for_binding(&binding_id).await?;
        }
        Ok(command_result::Outcome::Materialization(
            materialization_result_from_status(&materialization, status),
        ))
    }

    pub(super) async fn delete_materialization(
        &self,
        command: athena_proto::runtime::endpoint::v1::DeleteMaterializationCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let fence = require_fence(command.materialization)?;
        Uuid::parse_str(&command.retirement_operation_id).map_err(|_| {
            EndpointApplicationError::known_failed_precondition(
                "invalid_retirement",
                "cleanup requires an exact retirement operation",
            )
        })?;
        let path = lexical_absolute(Path::new(&command.expected_path))?;
        let workspace = self.workspace(&fence.workspace_id)?.clone();
        let lock = self.workspace_lock(&workspace.workspace_id)?;
        let _lock = lock.lock().await;
        if command.repository_root != (path == workspace.local_path) {
            return Err(stale_fence_error());
        }
        {
            let bindings = self
                .materializations
                .read()
                .expect("materialization lock poisoned");
            if bindings.values().any(|binding| {
                (!command.repository_root && binding.path == path && binding.fence != fence)
                    || (binding.fence.context_materialization_binding_id
                        == fence.context_materialization_binding_id
                        && (binding.path != path || binding.fence != fence))
            }) {
                return Err(stale_fence_error());
            }
        }
        // The control plane reserves this exact retired binding until the
        // command's terminal acknowledgement. Git owns physical inventory;
        // no in-memory registration or guessed binding-shaped path is required.
        let inventory = self
            .git
            .registered_worktrees(&workspace.local_path, cancellation)
            .await?;
        let registered = inventory.iter().find(|worktree| worktree.path == path);
        if !command.repository_root {
            if let Some(worktree) = registered {
                if worktree.branch.as_deref() != Some(fence.branch_name.as_str()) {
                    return Err(stale_fence_error());
                }
                if inventory.iter().any(|other| {
                    other.path != path
                        && other.branch.as_deref() == Some(fence.branch_name.as_str())
                }) {
                    return Err(EndpointApplicationError::known_failed_precondition(
                        "branch_in_use",
                        "another Git checkout uses the retired branch",
                    ));
                }
                if path.exists() {
                    reject_symlink(&path)?;
                }
                self.stop_inspectors_for_binding(&fence.context_materialization_binding_id)
                    .await?;
                // Remove the abandoned local ref before removing its checkout.
                // If interrupted between these steps, Git still reports the
                // exact worktree and a retry can finish without an orphaned ref
                // blocking recreation at the published commit. Never touch origin.
                let branch_ref = format!("refs/heads/{}", fence.branch_name);
                if let Some(head) = self
                    .git
                    .optional_text(
                        &workspace.local_path,
                        ["rev-parse", "--verify", branch_ref.as_str()],
                        cancellation,
                    )
                    .await?
                {
                    self.git
                        .checked(
                            &workspace.local_path,
                            ["update-ref", "-d", branch_ref.as_str(), head.as_str()],
                            cancellation,
                        )
                        .await?;
                }
                self.git
                    .remove_worktree(&workspace.local_path, &path, true, cancellation)
                    .await?;
            } else if path.symlink_metadata().is_ok() {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "invalid_worktree",
                    "cleanup path exists but is not an exact registered Git worktree",
                ));
            }
        }
        self.materializations
            .write()
            .expect("materialization lock poisoned")
            .remove(&fence.context_materialization_binding_id);
        self.stop_inspectors_for_binding(&fence.context_materialization_binding_id)
            .await?;
        Ok(completed())
    }

    pub(super) async fn workspace_registry(
        &self,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<WorkspaceRegistryResult> {
        let materializations = self
            .materializations
            .read()
            .expect("materialization lock poisoned")
            .values()
            .cloned()
            .collect::<Vec<_>>();
        let mut workspaces = Vec::with_capacity(self.workspaces.len());
        for workspace in self.workspaces.values() {
            let mut observations = Vec::new();
            for materialization in materializations.iter().filter(|materialization| {
                materialization.fence.workspace_id == workspace.workspace_id
            }) {
                let mut observation = match self
                    .git
                    .status(
                        &materialization.path,
                        Some(&materialization.fence.branch_name),
                        cancellation,
                    )
                    .await
                {
                    Ok(status) => AuthoringContextObservation {
                        materialization: Some(materialization.fence.clone()),
                        materialized_path: materialization.path.display().to_string(),
                        observed_head_sha: status.head,
                        is_dirty: status.dirty,
                        confidence: ObservationConfidence::Exact as i32,
                        inspector_catalog: None,
                    },
                    Err(error) if cancellation.is_cancelled() => return Err(error),
                    Err(_) => AuthoringContextObservation {
                        materialization: Some(materialization.fence.clone()),
                        materialized_path: materialization.path.display().to_string(),
                        observed_head_sha: None,
                        is_dirty: true,
                        confidence: ObservationConfidence::Uncertain as i32,
                        inspector_catalog: None,
                    },
                };
                if observation.confidence == ObservationConfidence::Exact as i32 {
                    let lock = self.workspace_lock(&workspace.workspace_id)?;
                    // A conflicting checkout operation may defer observation. Never hold up
                    // endpoint heartbeats while waiting for an image build or mutation.
                    if let Ok(guard) = lock.try_lock_owned() {
                        if self
                            .materialization(&materialization.fence, cancellation)
                            .await
                            .is_ok()
                        {
                            if let Err(error) = self
                                .refresh_inspectors(materialization, Arc::new(guard))
                                .await
                            {
                                tracing::warn!(binding = %materialization.fence.context_materialization_binding_id,
                                    %error, "inspector observation failed");
                            }
                        }
                    }
                    // Preparation can change tracked files, and a user can switch or relocate
                    // the checkout outside the daemon lock. Publish the post-preparation
                    // Git status only if it still belongs to this materialization.
                    match self
                        .materialization(&materialization.fence, cancellation)
                        .await
                    {
                        Ok((current, status)) if current.path == materialization.path => {
                            observation.observed_head_sha = status.head;
                            observation.is_dirty = status.dirty;
                            let inspectors = self.inspectors.lock().await;
                            observation.inspector_catalog = inspectors
                                .get(&materialization.fence.context_materialization_binding_id)
                                .filter(|runtime| {
                                    runtime.materialization.fence == materialization.fence
                                        && runtime.materialization.path == materialization.path
                                })
                                .and_then(|runtime| runtime.service.observation());
                        }
                        Err(error) if cancellation.is_cancelled() => return Err(error),
                        _ => {
                            observation.confidence = ObservationConfidence::Uncertain as i32;
                            observation.observed_head_sha = None;
                            observation.is_dirty = true;
                        }
                    }
                }
                observations.push(observation);
            }
            observations.sort_by(|left, right| {
                left.materialization
                    .as_ref()
                    .map(|fence| fence.context_materialization_binding_id.as_str())
                    .cmp(
                        &right
                            .materialization
                            .as_ref()
                            .map(|fence| fence.context_materialization_binding_id.as_str()),
                    )
            });
            workspaces.push(WorkspaceRegistryEntry {
                workspace_id: workspace.workspace_id.clone(),
                local_path: workspace.local_path.display().to_string(),
                repo_url: workspace.repo_url.clone(),
                authoring_contexts: observations,
            });
        }
        Ok(WorkspaceRegistryResult { workspaces })
    }

    pub(super) async fn materialization(
        &self,
        fence: &MaterializationFence,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<(LocalMaterialization, GitStatus)> {
        let materialization = self
            .materialization_without_status(fence, cancellation)
            .await?;
        let status = self
            .git
            .status(
                &materialization.path,
                Some(&fence.branch_name),
                cancellation,
            )
            .await?;
        Ok((materialization, status))
    }

    pub(super) async fn materialization_without_status(
        &self,
        fence: &MaterializationFence,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<LocalMaterialization> {
        let workspace = self.workspace(&fence.workspace_id)?;
        let materialization = self
            .materializations
            .read()
            .expect("materialization lock poisoned")
            .get(&fence.context_materialization_binding_id)
            .cloned()
            .ok_or_else(|| {
                EndpointApplicationError::known_not_found(
                    "worktree_missing",
                    "materialization binding is not present on this endpoint",
                )
            })?;
        if materialization.fence != *fence {
            return Err(stale_fence_error());
        }
        if !materialization.path.exists() {
            return Err(EndpointApplicationError::known_not_found(
                "worktree_missing",
                "materialization path is missing",
            ));
        }
        reject_symlink(&materialization.path)?;
        if materialization.kind == MaterializationKind::ManagedWorktree
            && !self
                .git
                .is_registered_worktree(&workspace.local_path, &materialization.path, cancellation)
                .await?
        {
            return Err(EndpointApplicationError::known_failed_precondition(
                "invalid_worktree",
                "materialization is not an exact registered Git worktree",
            ));
        }
        Ok(materialization)
    }

    pub(super) fn materialization_target(
        &self,
        workspace: &WorkspaceRecord,
        fence: &MaterializationFence,
        requested_path: Option<String>,
    ) -> ApplicationResult<(PathBuf, MaterializationKind)> {
        let requested = requested_path
            .as_deref()
            .map(Path::new)
            .map(lexical_absolute)
            .transpose()?;
        if requested.as_deref() == Some(workspace.local_path.as_path()) {
            return Ok((
                workspace.local_path.clone(),
                MaterializationKind::RepositoryRoot,
            ));
        }
        // The control plane owns the binding and pins its physical path. Only
        // creation without a path uses the conventional destination directory.
        let expected = match requested {
            Some(path) => path,
            None => {
                managed_materialization_path(workspace, &fence.context_materialization_binding_id)?
            }
        };
        Ok((expected, MaterializationKind::ManagedWorktree))
    }

    pub(super) async fn discover(
        &self,
        command_id: &str,
        generation: u64,
        command: athena_proto::runtime::endpoint::v1::DiscoverWorkspaceCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let fence = require_fence(command.materialization)?;
        let workspace = self.workspace(&fence.workspace_id)?;
        let workspace_lock = self.workspace_lock(&workspace.workspace_id)?;
        let workspace_guard = Arc::new(workspace_lock.lock_owned().await);
        let (materialization, _) = self.materialization(&fence, cancellation).await?;
        let (_, inspector_service) = self.inspector_runtime(&materialization).await?;
        self.refresh_inspectors(&materialization, Arc::clone(&workspace_guard))
            .await?;
        let snapshot = self
            .scan_discovery_snapshot(
                command_id,
                generation,
                materialization.path.clone(),
                false,
                inspector_service,
                command.scan_paths,
                workspace.repo_url.as_deref(),
                cancellation,
            )
            .await?;
        Ok(discovery_outcome(fence, snapshot))
    }

    pub(super) async fn scan_discovery_snapshot(
        &self,
        command_id: &str,
        generation: u64,
        scan_root: PathBuf,
        exact_commit_tree: bool,
        service: Arc<InspectorService>,
        scan_paths: Vec<String>,
        repo_url: Option<&str>,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<ProtoDiscoverySnapshot> {
        let config = load_discovery_config(&scan_root, &SupportedLanguageRegistry::default())
            .map_err(|error| discovery_error(error.into(), &[scan_root.as_path()]))?;
        let scanners = self
            .prepare_scanners(&scan_root, repo_url, &config, cancellation)
            .await?;
        let coordinator = DiscoveryCoordinator::new(
            scan_root.clone(),
            exact_commit_tree,
            crate::discovery::ScannerCommandOwner {
                supervisor: self.supervisor.clone(),
                command_id: command_id.to_owned(),
                generation,
            },
        );
        let override_paths = (!scan_paths.is_empty()).then_some(scan_paths);
        let snapshot = coordinator
            .scan_once_with_paths(config, scanners, override_paths, cancellation.child_token())
            .await
            .map_err(|error| discovery_error(error, &[scan_root.as_path()]))?;
        let mut registry = snapshot.registry;
        let block_configs = snapshot.block_configs;
        let mut issues = snapshot.issues;
        image_context::fingerprint_blocks(&scan_root, &mut registry, &mut issues, cancellation)
            .await?;
        for issue in &mut issues {
            redact_discovery_issue_paths(issue, &[scan_root.as_path()]);
        }
        // Full discovery composes this independently owned catalog; it never constructs
        // a second builder for the live checkout. Exact publication gets its own staged owner.
        service
            .configure(snapshot.config.inspectors_paths.clone())
            .map_err(|error| {
                EndpointApplicationError::known_failed_precondition(
                    "discovery_inspectors_failed",
                    error.to_string(),
                )
            })?;
        if exact_commit_tree {
            let mut allowed = snapshot.candidate_files;
            let generated = allowed
                .iter()
                .filter(|path| path.ends_with("src/index.html"))
                .filter_map(|path| path.parent().and_then(Path::parent))
                .flat_map(|package| {
                    [
                        package.join("dist/index.html"),
                        package.join("dist/three.min.js"),
                    ]
                })
                .collect::<Vec<_>>();
            allowed.extend(generated);
            service.set_allowed_files(Some(allowed));
        }
        let inspectors = service.refresh().map_err(|error| {
            EndpointApplicationError::known_failed_precondition(
                "discovery_inspectors_failed",
                error.to_string(),
            )
        })?;
        let snapshot = ProtoDiscoverySnapshot {
            block_configs,
            inspectors,
            issues,
            sdk_versions: snapshot.sdk_versions.into_iter().collect(),
            block_registry: Some(registry),
        };
        if snapshot.encoded_len() > DISCOVERY_SNAPSHOT_MAX_BYTES {
            return Err(EndpointApplicationError::known_resource_exhausted(
                "discovery_result_too_large",
                format!("combined discovery snapshot exceeds {DISCOVERY_SNAPSHOT_MAX_BYTES} bytes"),
            ));
        }
        Ok(snapshot)
    }
}

fn discovery_outcome(
    fence: MaterializationFence,
    snapshot: ProtoDiscoverySnapshot,
) -> command_result::Outcome {
    command_result::Outcome::Discovery(DiscoveryResult {
        materialization: Some(fence),
        snapshot: Some(snapshot),
    })
}

pub(super) fn git_mutation_failure(error: EndpointApplicationError) -> EndpointApplicationError {
    if matches!(
        error.code.as_str(),
        "cancelled"
            | "git_start_failed"
            | "git_timeout"
            | "git_io_failed"
            | "git_output_too_large"
            | "git_failed"
            | "git_invalid_output"
            | "git_remote_failed"
            | "git_reconcile_uncertain"
    ) {
        error.with_certainty(FailureCertainty::Unknown)
    } else {
        error
    }
}

pub(super) async fn await_command_deadline<F>(
    execution: F,
    deadline_unix_ms: u64,
    cancellation: CancellationToken,
) -> ApplicationResult<command_result::Outcome>
where
    F: std::future::Future<Output = ApplicationResult<command_result::Outcome>>,
{
    tokio::pin!(execution);
    if deadline_unix_ms == 0 {
        return execution.await;
    }
    let remaining = Duration::from_millis(deadline_unix_ms.saturating_sub(unix_time_millis()));
    tokio::select! {
        _ = tokio::time::sleep(remaining) => {
            cancellation.cancel();
            // A mutating owner may have crossed its commit point as the timer
            // fired. Wait for its cleanup and preserve the exact terminal
            // outcome; replacing a known success or ambiguity with a
            // definitive timeout would make a completed mutation replay.
            execution.await
        }
        outcome = &mut execution => outcome,
    }
}
