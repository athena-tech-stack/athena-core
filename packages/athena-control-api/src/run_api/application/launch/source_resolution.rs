use super::*;

fn store_error(error: StoreError) -> RunLaunchCompileError {
    RunLaunchCompileError::from(error)
}

pub(crate) fn preview_node_order(
    workflow_spec: &athena_core_control::workflow_model::WorkflowSpec,
    nodes: &BTreeMap<String, athena_core_control::workflow_model::executable::ExecutableNode>,
    dependencies: &BTreeMap<String, Vec<String>>,
) -> Vec<String> {
    let mut preferred: Vec<String> = workflow_spec
        .ir
        .nodes
        .iter()
        .map(|node| node.id.as_str())
        .filter(|node_id| nodes.contains_key(*node_id))
        .map(str::to_string)
        .collect();
    for node_id in nodes.keys() {
        if !preferred.contains(node_id) {
            preferred.push(node_id.clone());
        }
    }
    let mut emitted = BTreeSet::new();
    let mut order = Vec::with_capacity(nodes.len());
    while order.len() < nodes.len() {
        let mut progressed = false;
        for node_id in &preferred {
            if emitted.contains(node_id) {
                continue;
            }
            let ready = dependencies
                .get(node_id)
                .into_iter()
                .flatten()
                .filter(|dependency| nodes.contains_key(*dependency))
                .all(|dependency| emitted.contains(dependency));
            if ready {
                emitted.insert(node_id.clone());
                order.push(node_id.clone());
                progressed = true;
            }
        }
        if !progressed {
            order.extend(
                preferred
                    .iter()
                    .filter(|node_id| !emitted.contains(*node_id))
                    .cloned(),
            );
            break;
        }
    }
    order
}

async fn published_snapshot(
    state: &RunLaunchServices,
    lab_id: Uuid,
    repo_url: &str,
    commit_sha: Option<&str>,
    branch_name: Option<&str>,
) -> Result<Option<(NativeDiscoverySnapshot, String)>, RunLaunchCompileError> {
    crate::code_resolution::resolve_published_discovery(
        &state.store,
        lab_id,
        repo_url,
        branch_name,
        commit_sha,
    )
    .await
    .map_err(store_error)
    .map(|resolved| resolved.map(|resolved| (resolved.snapshot, resolved.commit_sha)))
}

async fn attachment_published_snapshot(
    state: &RunLaunchServices,
    lab_id: Uuid,
    repo_url: &str,
    branch_name: &str,
    commit_sha: &str,
) -> Result<Option<(NativeDiscoverySnapshot, String)>, RunLaunchCompileError> {
    let repo_id = athena_core_control::normalize_repo_identity(repo_url);
    let row = athena_core_control_service::query_as_checked!(
        (Value, String),
        "SELECT snapshot.discovery_payload, snapshot.commit_sha \
         FROM published_branch_heads head \
         JOIN published_snapshots snapshot \
           ON snapshot.lab_id = head.lab_id \
          AND snapshot.repo_id = head.repo_id \
          AND snapshot.commit_sha = head.commit_sha \
         WHERE head.lab_id = $1 \
           AND head.repo_id = $2 \
           AND head.branch_name = $3 \
           AND head.commit_sha = $4 \
         LIMIT 1",
        lab_id,
        repo_id.as_str(),
        branch_name,
        commit_sha
    )
    .fetch_optional(state.store.pool())
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    row.map(|(payload, commit_sha)| Ok((decode_published_snapshot(payload)?, commit_sha)))
        .transpose()
}

fn decode_published_snapshot(
    payload: Value,
) -> Result<NativeDiscoverySnapshot, RunLaunchCompileError> {
    NativeDiscoverySnapshot::from_storage_json(&payload).map_err(|error| {
        tracing::error!(%error, "published discovery snapshot failed admission");
        RunLaunchCompileError::internal("published discovery snapshot is invalid")
    })
}

async fn published_revision_is_runnable(
    state: &RunLaunchServices,
    lab_id: Uuid,
    repo_url: &str,
    commit_sha: &str,
) -> Result<bool, RunLaunchCompileError> {
    let repo_id = athena_core_control::normalize_repo_identity(repo_url);
    athena_core_control_service::store::session_attachments::published_revision_is_runnable(
        state.store.pool(),
        lab_id,
        &repo_id,
        commit_sha,
    )
    .await
    .map_err(store_error)
}

async fn require_published_revision_runnable(
    state: &RunLaunchServices,
    lab_id: Uuid,
    repo_url: &str,
    commit_sha: &str,
) -> Result<(), RunLaunchCompileError> {
    if published_revision_is_runnable(state, lab_id, repo_url, commit_sha).await? {
        return Ok(());
    }
    let repo_id = athena_core_control::normalize_repo_identity(repo_url);
    Err(RunLaunchCompileError::conflict(format!(
        "Published container source '{repo_id}@{commit_sha}' has no exact code bundle. \
             Republish the revision before creating a run."
    )))
}

pub(super) async fn exact_discovered_publication_exists(
    state: &RunLaunchServices,
    lab_id: Uuid,
    source: &ResolvedSource,
    commit_sha: &str,
) -> Result<bool, RunLaunchCompileError> {
    if source.source_kind() != "attachment" {
        return Ok(false);
    }
    let branch_name = source
        .launch_source
        .branch_name()
        .map(str::trim)
        .filter(|branch| !branch.is_empty())
        .ok_or_else(|| {
            RunLaunchCompileError::conflict("Prepared discovered source has no branch".to_string())
        })?;
    let Some((_snapshot, _)) =
        attachment_published_snapshot(state, lab_id, source.repo_url(), branch_name, commit_sha)
            .await?
    else {
        return Ok(false);
    };
    Ok(true)
}

fn payload_contains_workflow(payload: &NativeDiscoverySnapshot, workflow_key: &str) -> bool {
    payload.workflow(workflow_key).is_some()
}
pub(super) fn source_pinning(
    source_id: &str,
    decision: &SurfaceAvailabilityDecision,
) -> SourcePinning {
    let RunAvailability::Blocked { reason, message } = &decision.run else {
        return SourcePinning::Pinned;
    };
    let message = match reason {
        SurfaceBlockReason::Dirty => format!(
            "Workflow source '{source_id}' has uncommitted changes. Use Publish and Run or publish the latest changes before creating the run."
        ),
        SurfaceBlockReason::Unpublished => format!(
            "Workflow source '{source_id}' is not published at its latest commit. Use Publish and Run or publish the latest changes before creating the run."
        ),
        SurfaceBlockReason::PendingInitializationUnpublished => format!(
            "Workflow source '{source_id}' is previewing its last published snapshot because a newer unpublished head was recorded while live access is unavailable. Reconnect and publish before creating the run."
        ),
        SurfaceBlockReason::MissingPublishedSnapshot => format!(
            "Workflow source '{source_id}' has no published snapshot for the selected workflow commit. Publish the latest changes before creating the run."
        ),
        _ => format!("Workflow source '{source_id}' is unavailable for run creation. {message}"),
    };
    SourcePinning::Blocked {
        reason: reason.run_pinning_reason(),
        message,
    }
}

pub(super) fn decision_compile_sha(decision: &SurfaceAvailabilityDecision) -> Option<&str> {
    match &decision.run {
        RunAvailability::PublishedSnapshot { commit_sha, .. } => Some(commit_sha.as_str()),
        RunAvailability::Blocked { .. } => match &decision.preview {
            PreviewAvailability::PublishedSnapshot { commit_sha }
            | PreviewAvailability::Live {
                head_sha: commit_sha,
                ..
            } => Some(commit_sha.as_str()),
            PreviewAvailability::Blocked { .. } => None,
        },
    }
}

pub(super) fn published_attachment_revision(
    intent: SourceResolutionIntent,
    source_id: &str,
    decision: &SurfaceAvailabilityDecision,
    pinning: &SourcePinning,
    observed_head_sha: Option<&str>,
    snapshot_sha: &str,
) -> Result<AttachmentSourceRevision, RunLaunchCompileError> {
    // Preview describes the snapshot discovery actually returned. Its immutable
    // publication may precede the live checkout or a newer published head;
    // neither makes that advisory snapshot invalid. Launch resolves and fences
    // its own current source, independently of the preview.
    if intent != SourceResolutionIntent::Preview {
        let compile_sha = decision_compile_sha(decision).ok_or_else(|| {
            RunLaunchCompileError::invalid(format!(
                "Workflow source '{source_id}' has no commit SHA"
            ))
        })?;
        if snapshot_sha != compile_sha {
            return Err(RunLaunchCompileError::conflict(format!(
                "Workflow source '{source_id}' changed from published commit {snapshot_sha} to {compile_sha} during discovery"
            )));
        }
    }
    if intent == SourceResolutionIntent::Preview || pinning.create_allowed() {
        Ok(AttachmentSourceRevision::Published {
            commit_sha: snapshot_sha.to_string(),
        })
    } else {
        Ok(AttachmentSourceRevision::Preparing {
            observed_head_sha: observed_head_sha.unwrap_or(snapshot_sha).to_string(),
            is_dirty: decision.lifecycle == SurfaceLifecycle::Dirty,
        })
    }
}

pub(super) fn attachment_discovery_read_policy(
    intent: SourceResolutionIntent,
    decision: &SurfaceAvailabilityDecision,
    has_live_host: bool,
) -> Option<crate::discovery::AttachmentDiscoveryReadPolicy> {
    use crate::discovery::AttachmentDiscoveryReadPolicy;

    match intent {
        SourceResolutionIntent::Preview => Some(AttachmentDiscoveryReadPolicy::Projected),
        SourceResolutionIntent::Prepare
            if has_live_host
                && matches!(
                    &decision.run,
                    RunAvailability::Blocked { reason, .. }
                        if reason.run_pinning_reason().requires_publish()
                ) =>
        {
            Some(AttachmentDiscoveryReadPolicy::Fresh)
        }
        SourceResolutionIntent::Prepare | SourceResolutionIntent::Final => None,
    }
}

pub(super) fn retain_live_discovery_for_compile(
    intent: SourceResolutionIntent,
    pinning: &SourcePinning,
) -> bool {
    intent == SourceResolutionIntent::Preview || !pinning.create_allowed()
}

fn finalize_attachment_launch_source(
    source: &RunLaunchSource,
    published_commit_sha: &str,
) -> Result<RunLaunchSource, &'static str> {
    source
        .validate()
        .map_err(|_| "reserved attachment launch source is invalid")?;
    let RunLaunchSource::Attachment {
        attachment_id,
        workspace_id,
        authoring_context_id,
        repo_id,
        repo_url,
        branch_name,
        ..
    } = source
    else {
        return Err("reserved run source is not an attachment");
    };
    let finalized = RunLaunchSource::Attachment {
        attachment_id: *attachment_id,
        workspace_id: *workspace_id,
        authoring_context_id: *authoring_context_id,
        repo_id: repo_id.clone(),
        repo_url: repo_url.clone(),
        branch_name: branch_name.clone(),
        revision: AttachmentSourceRevision::Published {
            commit_sha: published_commit_sha.to_string(),
        },
    };
    finalized
        .validate()
        .map_err(|_| "finalized attachment launch source is invalid")?;
    Ok(finalized)
}

async fn resolve_attachment_source(
    state: &RunLaunchServices,
    lab_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    source_id: &str,
    workflow_key: &str,
    pinned_route: Option<&athena_core_control::SessionAttachmentRoute>,
    intent: SourceResolutionIntent,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<ResolvedSource, RunLaunchCompileError> {
    let pinned_route = pinned_route.filter(|route| route.attachment_id == attachment_id);
    let mut row = match pinned_route {
        Some(route) => {
            athena_core_control_service::store::session_attachments::resolve_attachment_run_source_for_route(
                state.store.pool(),
                lab_id,
                user_id,
                route,
            )
            .await
        }
        None => {
            athena_core_control_service::store::session_attachments::resolve_attachment_run_source(
                state.store.pool(),
                lab_id,
                user_id,
                attachment_id,
            )
            .await
        }
    }
    .map_err(store_error)?
    .ok_or_else(|| {
        RunLaunchCompileError::invalid(format!(
                "Workflow source '{source_id}' was not found. Refresh discovery and select a current workflow source."
            ),
        )
    })?;
    let root_selection_fence = RunAttachmentSelectionFence {
        attachment_id,
        selected_authoring_context_id: row.authoring_context_id,
        selection_version: row.selection_version,
    };
    root_selection_fence
        .validate()
        .map_err(|error| RunLaunchCompileError::conflict(error.to_string()))?;
    if pinned_route
        .is_some_and(|route| route.selection_version != root_selection_fence.selection_version)
    {
        return Err(RunLaunchCompileError::conflict(
            "Attachment selection changed after the model-step route was captured".to_string(),
        ));
    }

    let discovery_read_policy =
        attachment_discovery_read_policy(intent, &row.availability, row.has_live_host);
    let mut pinning = source_pinning(source_id, &row.availability);
    let mut live_payload = None;
    let mut discovered_published_payload = None;
    if let Some(read_policy) = discovery_read_policy {
        let expected_authoring_context_id = row.authoring_context_id;
        let expected_session_id = row.session_id;
        let resolved = if let Some(route) = pinned_route {
            crate::discovery::resolve_attachment_discovery_for_route_over(
                &state.store,
                &state.runtime,
                Some(&state.response_waiters),
                state.attachment_claim_lease_ttl_seconds,
                lab_id,
                expected_session_id,
                user_id,
                route,
                read_policy,
                cancellation,
            )
            .await?
        } else {
            crate::discovery::resolve_attachment_discovery_for_context_over(
                &state.store,
                &state.runtime,
                Some(&state.response_waiters),
                state.attachment_claim_lease_ttl_seconds,
                lab_id,
                expected_session_id,
                user_id,
                attachment_id,
                expected_authoring_context_id,
                read_policy,
                cancellation,
            )
            .await?
        };
        let resolved_origin = resolved.origin;
        let resolved_commit_sha = resolved.commit_sha;
        let resolved_snapshot = resolved.snapshot;
        row = resolved.run_source;
        if row.selection_version != root_selection_fence.selection_version {
            return Err(RunLaunchCompileError::conflict(
                "Attachment selection changed during discovery resolution".to_string(),
            ));
        }
        pinning = source_pinning(source_id, &row.availability);
        match resolved_origin {
            crate::discovery::AttachmentDiscoveryOrigin::LiveProjection => {
                live_payload = Some((resolved_snapshot, resolved_origin.as_str()));
            }
            crate::discovery::AttachmentDiscoveryOrigin::LiveRefresh
                if retain_live_discovery_for_compile(intent, &pinning) =>
            {
                live_payload = Some((resolved_snapshot, resolved_origin.as_str()));
            }
            crate::discovery::AttachmentDiscoveryOrigin::LiveRefresh => {
                // Preparation may discover that publication already completed.
                // Its exact immutable snapshot is resolved below.
            }
            crate::discovery::AttachmentDiscoveryOrigin::PublishedSnapshot => {
                let commit_sha = resolved_commit_sha.ok_or_else(|| {
                    RunLaunchCompileError::conflict(format!(
                        "Workflow source '{source_id}' has no published discovery commit"
                    ))
                })?;
                discovered_published_payload = Some((resolved_snapshot, commit_sha));
            }
        }
    }
    if intent == SourceResolutionIntent::Final {
        require_source_create_allowed(&pinning, "Run creation is not allowed for this source")?;
    }
    let availability = match &row.availability.run {
        RunAvailability::PublishedSnapshot {
            warning: Some(_), ..
        } => "effective_published",
        _ => row.availability.lifecycle.as_str(),
    };
    let dirty = row.availability.lifecycle == SurfaceLifecycle::Dirty;
    let branch_name = row.branch_name.clone().ok_or_else(|| {
        RunLaunchCompileError::conflict(format!(
            "Workflow source '{source_id}' has no canonical branch"
        ))
    })?;
    let repo_id = athena_core_control::normalize_repo_identity(&row.repo_url);

    if let Some((payload, compile_source_kind)) = live_payload {
        if !payload_contains_workflow(&payload, workflow_key) {
            return Err(RunLaunchCompileError::invalid(format!(
                "The selected live discovery source does not contain workflow '{workflow_key}'"
            )));
        }
        let commit_sha = row.head_sha.clone().ok_or_else(|| {
            RunLaunchCompileError::conflict(format!(
                "Workflow source '{source_id}' has no live commit SHA"
            ))
        })?;
        let launch_source = RunLaunchSource::Attachment {
            attachment_id,
            workspace_id: row.workspace_id,
            authoring_context_id: row.authoring_context_id,
            repo_id,
            repo_url: row.repo_url,
            branch_name,
            revision: AttachmentSourceRevision::Preparing {
                observed_head_sha: commit_sha,
                is_dirty: dirty,
            },
        };
        launch_source
            .validate()
            .map_err(|error| RunLaunchCompileError::conflict(error.to_string()))?;
        return Ok(ResolvedSource {
            payload,
            launch_source,
            root_selection_fence: Some(root_selection_fence),
            source_id: Some(source_id.to_string()),
            launch_session_id: Some(row.session_id),
            availability: Some(availability.to_string()),
            pinning,
            compile_source_kind: compile_source_kind.to_string(),
        });
    }

    let (payload, commit_sha) = match discovered_published_payload {
        Some(snapshot) => snapshot,
        None => {
            let compile_sha = decision_compile_sha(&row.availability).ok_or_else(|| {
                RunLaunchCompileError::invalid(format!(
                    "Workflow source '{source_id}' has no commit SHA"
                ))
            })?;
            published_snapshot(state, lab_id, &row.repo_url, Some(compile_sha), None)
                .await?
                .ok_or_else(|| {
                    RunLaunchCompileError::invalid(format!(
                        "Published snapshot for workflow '{workflow_key}' at {}@{compile_sha} was not found",
                        row.repo_url
                    ))
                })?
        }
    };
    if !payload_contains_workflow(&payload, workflow_key) {
        return Err(RunLaunchCompileError::invalid(format!(
            "The selected source does not contain workflow '{workflow_key}'"
        )));
    }
    let revision = published_attachment_revision(
        intent,
        source_id,
        &row.availability,
        &pinning,
        row.head_sha.as_deref(),
        &commit_sha,
    )?;
    let launch_source = RunLaunchSource::Attachment {
        attachment_id,
        workspace_id: row.workspace_id,
        authoring_context_id: row.authoring_context_id,
        repo_id,
        repo_url: row.repo_url,
        branch_name,
        revision,
    };
    launch_source
        .validate()
        .map_err(|error| RunLaunchCompileError::conflict(error.to_string()))?;
    Ok(ResolvedSource {
        payload,
        launch_source,
        root_selection_fence: Some(root_selection_fence),
        source_id: Some(source_id.to_string()),
        launch_session_id: Some(row.session_id),
        availability: Some(availability.to_string()),
        pinning,
        compile_source_kind: "published_snapshot".to_string(),
    })
}

/// Resolve the compile source from the request's exact workflow selector.
pub(crate) async fn resolve_source(
    state: &RunLaunchServices,
    lab_id: Uuid,
    user_id: Uuid,
    request: &LaunchRunRequest,
    intent: SourceResolutionIntent,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<ResolvedSource, RunLaunchCompileError> {
    let workflow_key = request.workflow_key.as_str();
    let (repo_url, branch_name, commit_sha) = match &request.source {
        RequestedRunSource::PublishedBranch {
            repo_url,
            branch_name,
        } => (repo_url.as_str(), Some(branch_name.as_str()), None),
        RequestedRunSource::PublishedCommit {
            repo_url,
            commit_sha,
        } => (repo_url.as_str(), None, Some(commit_sha.as_str())),
        RequestedRunSource::Attachment { .. } => ("", None, None),
    };

    if !repo_url.is_empty() {
        let snapshot = published_snapshot(state, lab_id, repo_url, commit_sha, branch_name).await?;
        let Some((payload, resolved_sha)) = snapshot else {
            return Err(RunLaunchCompileError::invalid(format!(
                    "Published workflow '{workflow_key}' for repo '{repo_url}' was not found in this lab"
                ),
            ));
        };
        if !payload_contains_workflow(&payload, workflow_key) {
            return Err(RunLaunchCompileError::invalid(format!(
                    "Published snapshot for repo '{repo_url}' at '{resolved_sha}' does not contain workflow '{workflow_key}'"
                ),
            ));
        }
        if intent != SourceResolutionIntent::Preview {
            require_published_revision_runnable(state, lab_id, repo_url, &resolved_sha).await?;
        }
        let requested_ref = match (branch_name, commit_sha) {
            (Some(branch_name), None) => PublishedRefSelector::Branch {
                branch_name: branch_name.to_string(),
            },
            (None, Some(commit_sha)) => PublishedRefSelector::Commit {
                commit_sha: commit_sha.to_string(),
            },
            _ => unreachable!("published selector shape validated above"),
        };
        let launch_source = RunLaunchSource::PublishedRef {
            repo_id: athena_core_control::normalize_repo_identity(repo_url),
            repo_url: repo_url.to_string(),
            requested_ref,
            commit_sha: resolved_sha,
        };
        launch_source
            .validate()
            .map_err(|error| RunLaunchCompileError::invalid(error.to_string()))?;
        return Ok(ResolvedSource {
            payload,
            launch_source,
            root_selection_fence: None,
            source_id: None,
            launch_session_id: None,
            availability: Some("effective_published".to_string()),
            pinning: SourcePinning::Pinned,
            compile_source_kind: "published_snapshot".to_string(),
        });
    }

    let RequestedRunSource::Attachment { source_id, .. } = &request.source else {
        unreachable!("published selectors returned above")
    };
    let attachment_id = source_id
        .strip_prefix("attachment:")
        .and_then(|id| Uuid::parse_str(id).ok())
        .ok_or_else(|| {
            RunLaunchCompileError::invalid("workflow.source_id must be attachment:<attachment_id>")
        })?;
    resolve_attachment_source(
        state,
        lab_id,
        user_id,
        attachment_id,
        source_id,
        workflow_key,
        request.provenance.attachment_route.as_ref(),
        intent,
        cancellation,
    )
    .await
}

/// Resolve final compilation from the exact immutable commit produced by the
/// reserved surface. This deliberately does not evaluate the request selector
/// again: attachment selection is mutable per-user state, while a Preparing
/// run already owns one `authoring_context_id`.
pub(super) fn resolve_staged_prepared_published_source(
    preflight: &ResolvedSource,
    published_commit_sha: &str,
    canonical_discovery: NativeDiscoverySnapshot,
    workflow_key: &str,
) -> Result<ResolvedSource, RunLaunchCompileError> {
    let published_commit_sha = published_commit_sha.trim();
    if published_commit_sha.is_empty() {
        return Err(RunLaunchCompileError::conflict(
            "Prepared source did not produce an immutable commit".to_string(),
        ));
    }
    if !matches!(preflight.launch_source, RunLaunchSource::Attachment { .. }) {
        return Err(RunLaunchCompileError::internal(
            "Only an attachment publication can provide staged discovery".to_string(),
        ));
    }
    canonical_discovery
        .validate()
        .map_err(RunLaunchCompileError::internal)?;
    if !payload_contains_workflow(&canonical_discovery, workflow_key) {
        return Err(RunLaunchCompileError::invalid(format!(
            "The prepared published source does not contain workflow '{workflow_key}'"
        )));
    }

    let mut resolved = preflight.clone();
    resolved.payload = canonical_discovery;
    resolved.launch_source =
        finalize_attachment_launch_source(&preflight.launch_source, published_commit_sha)
            .map_err(|message| RunLaunchCompileError::conflict(message.to_string()))?;
    resolved
        .launch_source
        .validate()
        .map_err(|error| RunLaunchCompileError::conflict(error.to_string()))?;
    resolved.availability = Some("effective_published".to_string());
    resolved.pinning = SourcePinning::Pinned;
    resolved.compile_source_kind = "published_snapshot".to_string();
    Ok(resolved)
}

pub(super) async fn resolve_prepared_published_source(
    state: &RunLaunchServices,
    lab_id: Uuid,
    _user_id: Uuid,
    preflight: &ResolvedSource,
    published_commit_sha: &str,
    workflow_key: &str,
) -> Result<ResolvedSource, RunLaunchCompileError> {
    let published_commit_sha = published_commit_sha.trim();
    if published_commit_sha.is_empty() {
        return Err(RunLaunchCompileError::conflict(
            "Prepared source did not produce an immutable commit".to_string(),
        ));
    }

    let repo_url = match &preflight.launch_source {
        RunLaunchSource::Attachment {
            workspace_id,
            authoring_context_id,
            repo_id,
            branch_name,
            ..
        } => {
            let context = sqlx::query!(
                r#"
            SELECT context.repo_id AS "repo_id!",
                   COALESCE(context.repo_url, workspace.repo_url, context.repo_id) AS "repo_url!",
                   context.branch_name AS "branch_name!"
            FROM authoring_contexts context
            JOIN workspaces workspace
              ON workspace.id = context.workspace_id
             AND workspace.lab_id = context.lab_id
            WHERE context.id = $1
              AND context.lab_id = $2
              AND context.workspace_id = $3
            "#,
                authoring_context_id,
                lab_id,
                workspace_id,
            )
            .fetch_optional(state.store.pool())
            .await
            .map_err(|error| store_error(StoreError::from(error)))?
            .ok_or_else(|| {
                RunLaunchCompileError::conflict(
                    "Reserved authoring source is no longer valid".to_string(),
                )
            })?;
            if context.repo_id != *repo_id || context.branch_name != *branch_name {
                return Err(RunLaunchCompileError::conflict(
                    "Reserved authoring source geometry changed before final compilation"
                        .to_string(),
                ));
            }
            context.repo_url
        }
        RunLaunchSource::PublishedRef { repo_url, .. } => repo_url.clone(),
    };

    let snapshot = if let RunLaunchSource::Attachment { branch_name, .. } = &preflight.launch_source
    {
        attachment_published_snapshot(state, lab_id, &repo_url, branch_name, published_commit_sha)
            .await?
    } else {
        published_snapshot(state, lab_id, &repo_url, Some(published_commit_sha), None).await?
    };
    let Some((payload, snapshot_sha)) = snapshot else {
        return Err(RunLaunchCompileError::conflict(format!(
            "Published snapshot for the reserved source at '{published_commit_sha}' is unavailable"
        )));
    };
    if snapshot_sha != published_commit_sha {
        return Err(RunLaunchCompileError::conflict(
            "Published snapshot does not match the prepared commit".to_string(),
        ));
    }
    require_published_revision_runnable(state, lab_id, &repo_url, &snapshot_sha).await?;
    if !payload_contains_workflow(&payload, workflow_key) {
        return Err(RunLaunchCompileError::invalid(format!(
            "The prepared published source does not contain workflow '{workflow_key}'"
        )));
    }

    let mut resolved = preflight.clone();
    resolved.payload = payload;
    resolved.launch_source = match &preflight.launch_source {
        RunLaunchSource::Attachment { .. } => {
            finalize_attachment_launch_source(&preflight.launch_source, &snapshot_sha)
                .map_err(|message| RunLaunchCompileError::conflict(message.to_string()))?
        }
        RunLaunchSource::PublishedRef {
            repo_id,
            requested_ref,
            ..
        } => RunLaunchSource::PublishedRef {
            repo_id: repo_id.clone(),
            repo_url,
            requested_ref: requested_ref.clone(),
            commit_sha: snapshot_sha,
        },
    };
    resolved
        .launch_source
        .validate()
        .map_err(|error| RunLaunchCompileError::conflict(error.to_string()))?;
    resolved.availability = Some("effective_published".to_string());
    resolved.pinning = SourcePinning::Pinned;
    resolved.compile_source_kind = "published_snapshot".to_string();
    Ok(resolved)
}

/// Resolve selectors used by the workflow's top-level nodes before compiling.
/// Nested fragments resolve at their own materialization boundary so a branch
/// selector is pinned exactly when that fragment becomes executable.
pub(crate) async fn cross_repo_resolutions(
    state: &RunLaunchServices,
    lab_id: Uuid,
    source: &ResolvedSource,
    workflow_key: &str,
) -> Result<BTreeMap<String, NativeCrossRepoResolution>, RunLaunchCompileError> {
    let selectors = cross_repo_selectors(source, workflow_key)?;
    if selectors.is_empty() {
        return Ok(BTreeMap::new());
    }
    crate::code_resolution::resolve_cross_repo_selectors(&state.store, lab_id, &selectors)
        .await
        .map_err(store_error)?
        .map_err(|message| RunLaunchCompileError::invalid(message))
}

pub(crate) async fn runnable_cross_repo_resolutions(
    state: &RunLaunchServices,
    lab_id: Uuid,
    source: &ResolvedSource,
    workflow_key: &str,
) -> Result<BTreeMap<String, NativeCrossRepoResolution>, RunLaunchCompileError> {
    let selectors = cross_repo_selectors(source, workflow_key)?;
    if selectors.is_empty() {
        return Ok(BTreeMap::new());
    }
    crate::code_resolution::resolve_runnable_cross_repo_selectors(&state.store, lab_id, &selectors)
        .await
        .map_err(store_error)?
        .map_err(|message| RunLaunchCompileError::invalid(message))
}

fn cross_repo_selectors(
    source: &ResolvedSource,
    workflow_key: &str,
) -> Result<
    BTreeMap<
        String,
        (
            athena_core_control::cross_repo::ExplicitCodeSelector,
            String,
        ),
    >,
    RunLaunchCompileError,
> {
    let workflow = source.payload.workflow(workflow_key).ok_or_else(|| {
        RunLaunchCompileError::invalid(format!(
            "Discovery snapshot does not contain workflow '{workflow_key}'"
        ))
    })?;
    Ok(
        athena_core_control::cross_repo::collect_native_code_selectors(
            &workflow.spec.ir.nodes,
            false,
        ),
    )
}

#[cfg(test)]
mod launch_source_tests {
    use super::*;

    #[test]
    fn final_publication_preserves_root_identity_and_updates_only_revision() {
        let attachment_id = Uuid::new_v4();
        let authoring_context_id = Uuid::new_v4();
        let launch = RunLaunchSource::Attachment {
            attachment_id,
            workspace_id: Uuid::new_v4(),
            authoring_context_id,
            repo_id: "github.com/acme/root".to_string(),
            repo_url: "https://github.com/acme/root.git".to_string(),
            branch_name: "main".to_string(),
            revision: AttachmentSourceRevision::Preparing {
                observed_head_sha: "old-root-sha".to_string(),
                is_dirty: true,
            },
        };

        let finalized =
            finalize_attachment_launch_source(&launch, "new-root-sha").expect("root source");
        let RunLaunchSource::Attachment {
            attachment_id: finalized_attachment_id,
            authoring_context_id: finalized_context_id,
            revision,
            ..
        } = finalized
        else {
            panic!("attachment source")
        };

        assert_eq!(finalized_attachment_id, attachment_id);
        assert_eq!(finalized_context_id, authoring_context_id);
        assert_eq!(
            revision,
            AttachmentSourceRevision::Published {
                commit_sha: "new-root-sha".to_string()
            }
        );
    }
}
