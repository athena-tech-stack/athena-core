//! Durable authoring-context / materialization writes owned by Rust core-control.
//!
//! This domain owns repository-mount topology, `authoring_contexts`, branch
//! provenance, materialization bindings, and binding-scoped observations.
//! ComputeEndpoint lifecycle release is intentionally owned by the atomic lifecycle
//! command rather than exposed as an independent mutation.

use super::*;

/// Input for one workspace binding carried by a compute_endpoint hello.
///
/// `repo_id` arrives pre-normalized by the Rust typed endpoint boundary using
/// the canonical `athena_core_control::normalize_repo_identity` function; the
/// durable store does not re-derive transport input.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct HelloWorkspaceBinding {
    pub workspace_id: Uuid,
    pub repo_id: String,
    pub branch_name: Option<String>,
    pub head_sha: Option<String>,
    pub is_dirty: bool,
    pub local_path: Option<String>,
    pub canonical_remote_name: Option<String>,
}

/// Heartbeat-time compute_endpoint status application (`apply_compute_endpoint_status` parity):
/// compute_endpoint telemetry/liveness fields plus per-binding branch state, reusing the
/// hello binding writer with supplied-field fallbacks to the existing row.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct HeartbeatBindingApply {
    pub workspace_id: Uuid,
    pub repo_url: Option<String>,
    pub canonical_remote_name: Option<String>,
    pub current_branch: Option<String>,
    pub current_branch_supplied: bool,
    pub last_commit_sha: Option<String>,
    pub last_commit_sha_supplied: bool,
    pub is_dirty: Option<bool>,
    pub is_dirty_supplied: bool,
}

#[derive(Debug, Clone, serde::Deserialize)]
pub struct HeartbeatMaterializationApply {
    pub materialization_binding_id: Uuid,
    pub authoring_context_id: Uuid,
    pub workspace_id: Uuid,
    pub branch_name: String,
    pub materialized_path: String,
    pub observed_head_sha: Option<String>,
    pub observed_is_dirty: bool,
    pub observation_confidence: String,
}

#[derive(Debug, Clone, serde::Deserialize)]
pub struct ApplyComputeEndpointHeartbeat {
    pub compute_endpoint_id: Uuid,
    pub connection_owner_id: Uuid,
    pub connection_generation: i64,
    pub connection_lease_expires_at: DateTime<Utc>,
    pub telemetry: serde_json::Value,
    pub worker_limit: Option<i32>,
    pub backends: Vec<super::compute_endpoints::ComputeEndpointBackendRegistration>,
    pub bindings: Vec<HeartbeatBindingApply>,
    pub materializations: Vec<HeartbeatMaterializationApply>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ApplyComputeEndpointHeartbeatOutcome {
    pub endpoint: super::compute_endpoints::ComputeEndpointRow,
    pub backends: Vec<super::compute_endpoints::ComputeEndpointBackendRow>,
    /// Workspaces whose authoring surface changed; liveness alone is excluded.
    pub changed_workspace_ids: Vec<Uuid>,
}

enum HelloBindingApplyOutcome {
    Applied { changed: bool },
    Deferred,
}

/// True only when this exact logical branch previously occupied this
/// endpoint's external repository root and that root has since moved away.
///
/// Ordinary preparation must not reinterpret that explicit checkout change as
/// permission to create a managed worktree in the released root's place.
pub async fn has_released_repository_root_binding(
    pool: &PgPool,
    authoring_context_id: Uuid,
    workspace_id: Uuid,
    compute_endpoint_id: Uuid,
) -> Result<bool, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT EXISTS ( \
             SELECT 1 FROM context_materialization_bindings \
             WHERE authoring_context_id = $1 AND workspace_id = $2 \
               AND compute_endpoint_id = $3 \
               AND binding_kind = 'repository_root' \
               AND binding_state = 'released' AND released_at IS NOT NULL \
         ) AS \"exists!\"",
        authoring_context_id,
        workspace_id,
        compute_endpoint_id,
    )
    .fetch_one(pool)
    .await?)
}

fn resolve_heartbeat_branch(
    current_branch_supplied: bool,
    current_branch: Option<String>,
    existing_branch: Option<String>,
) -> Option<String> {
    if current_branch_supplied {
        current_branch
    } else {
        existing_branch
    }
}

pub(crate) async fn apply_compute_endpoint_status_heartbeat(
    pool: &PgPool,
    command: ApplyComputeEndpointHeartbeat,
) -> Result<ApplyComputeEndpointHeartbeatOutcome, StoreError> {
    const MAX_TRANSACTION_ATTEMPTS: u32 = 3;

    let mut attempt = 1_u32;
    loop {
        match apply_compute_endpoint_status_heartbeat_once(pool, &command).await {
            Err(error)
                if error.is_retryable_transaction_failure()
                    && attempt < MAX_TRANSACTION_ATTEMPTS =>
            {
                tokio::time::sleep(std::time::Duration::from_millis(5 * u64::from(attempt))).await;
                attempt += 1;
            }
            result => return result,
        }
    }
}

async fn apply_compute_endpoint_status_heartbeat_once(
    pool: &PgPool,
    command: &ApplyComputeEndpointHeartbeat,
) -> Result<ApplyComputeEndpointHeartbeatOutcome, StoreError> {
    if command.connection_generation < 1 {
        return Err(StoreError::Validation(
            "connection_generation must be positive".to_string(),
        ));
    }
    if command.connection_lease_expires_at <= Utc::now() {
        return Err(StoreError::Validation(
            "connection_lease_expires_at must be in the future".to_string(),
        ));
    }
    let now = Utc::now();
    let mut changed_workspace_ids = std::collections::BTreeSet::new();
    let mut tx = pool.begin().await?;
    // Endpoint-owned transactions take the physical endpoint before any
    // endpoint-local binding. Discovery uses the same endpoint -> binding
    // order under a shared generation fence.
    let compute_endpoint = sqlx::query!(
        "SELECT compute_pool.lab_id, endpoint.enrolled_by_user_id, endpoint.kind, \
                endpoint.worker_limit, endpoint.status, endpoint.revoked_at, \
                endpoint.connection_generation, endpoint.connection_owner_id \
         FROM compute_endpoints endpoint \
         JOIN compute_pools compute_pool ON compute_pool.id = endpoint.compute_pool_id \
         WHERE endpoint.id = $1 \
         FOR UPDATE OF endpoint",
        command.compute_endpoint_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(compute_endpoint) = compute_endpoint else {
        return Err(StoreError::coded_conflict(
            super::StoreConflictKind::EndpointSessionSuperseded,
        ));
    };
    // Classify the row protected by the mutation's lock. A failed connected-owner
    // predicate alone cannot distinguish maintenance disconnect from replacement.
    // Revocation and generation changes take precedence over disconnection.
    if compute_endpoint.revoked_at.is_some()
        || compute_endpoint.connection_generation != Some(command.connection_generation)
    {
        return Err(StoreError::coded_conflict(
            StoreConflictKind::EndpointSessionSuperseded,
        ));
    }
    let endpoint_status = compute_endpoint
        .status
        .parse::<athena_core_control::ComputeEndpointStatus>()
        .ok();
    if endpoint_status == Some(athena_core_control::ComputeEndpointStatus::Disconnected)
        && compute_endpoint.connection_owner_id.is_none()
    {
        return Err(StoreError::coded_conflict(
            StoreConflictKind::EndpointSessionDisconnected,
        ));
    }
    if endpoint_status != Some(athena_core_control::ComputeEndpointStatus::Connected)
        || compute_endpoint.connection_owner_id != Some(command.connection_owner_id)
    {
        return Err(StoreError::coded_conflict(
            StoreConflictKind::EndpointSessionSuperseded,
        ));
    }
    super::compute_endpoints::validate_endpoint_capacity(
        &compute_endpoint.kind,
        command.worker_limit,
        &command.backends,
    )?;

    // Reconcile in stable workspace order so context-claim acquisition cannot
    // deadlock when one heartbeat reports several repositories.
    let mut ordered_bindings = command.bindings.iter().collect::<Vec<_>>();
    ordered_bindings.sort_unstable_by_key(|binding| binding.workspace_id);
    // Liveness writes must take workspace locks before any context upsert.
    // NO KEY UPDATE permits the foreign-key reads used by attachment admission.
    let workspace_ids = ordered_bindings
        .iter()
        .map(|binding| binding.workspace_id)
        .collect::<Vec<_>>();
    sqlx::query!(
        "SELECT id FROM workspaces WHERE id = ANY($1) ORDER BY id FOR NO KEY UPDATE",
        &workspace_ids,
    )
    .fetch_all(&mut *tx)
    .await?;
    let lab_id = compute_endpoint.lab_id;
    for binding in ordered_bindings {
        // Supplied-field fallbacks read from the exact active root binding and
        // its current-generation observation. Mounts own topology only.
        let existing = sqlx::query!(
            r#"
            SELECT context.branch_name AS "current_branch?",
                   observation.observed_head_sha AS last_commit_sha,
                   observation.observed_is_dirty AS "is_dirty?",
                   mount.local_path,
                   mount.canonical_remote_name
            FROM compute_endpoint_repository_mounts mount
            JOIN compute_endpoints endpoint
              ON endpoint.id = mount.compute_endpoint_id
            LEFT JOIN context_materialization_bindings binding
              ON binding.compute_endpoint_id = mount.compute_endpoint_id
             AND binding.workspace_id = mount.workspace_id
             AND binding.binding_kind = 'repository_root'
             AND binding.binding_state = 'active'
             AND binding.released_at IS NULL
            LEFT JOIN authoring_contexts context
              ON context.id = binding.authoring_context_id
            LEFT JOIN context_materialization_observations observation
              ON observation.materialization_binding_id = binding.id
             AND observation.authoring_context_id = binding.authoring_context_id
             AND observation.connection_generation = endpoint.connection_generation
            WHERE mount.compute_endpoint_id = $1 AND mount.workspace_id = $2
            "#,
            command.compute_endpoint_id,
            binding.workspace_id,
        )
        .fetch_optional(&mut *tx)
        .await?;
        let (existing_branch, existing_sha, existing_dirty, existing_local_path, existing_remote) =
            match existing {
                Some(row) => (
                    row.current_branch,
                    row.last_commit_sha,
                    row.is_dirty,
                    Some(row.local_path),
                    Some(row.canonical_remote_name),
                ),
                None => (None, None, None, None, None),
            };
        let resolved_branch = resolve_heartbeat_branch(
            binding.current_branch_supplied,
            binding.current_branch.clone(),
            existing_branch,
        );
        let resolved_sha = if binding.last_commit_sha_supplied {
            binding.last_commit_sha.clone()
        } else {
            existing_sha
        };
        let resolved_dirty = if binding.is_dirty_supplied {
            binding.is_dirty.ok_or_else(|| {
                StoreError::Validation(
                    "supplied repository dirty state must be a boolean".to_string(),
                )
            })?
        } else {
            existing_dirty.ok_or_else(|| {
                StoreError::Conflict(
                    "repository heartbeat omitted dirty state without a current observation"
                        .to_string(),
                )
            })?
        };
        let resolved_remote = binding
            .canonical_remote_name
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .or(existing_remote);
        let hello_binding = HelloWorkspaceBinding {
            workspace_id: binding.workspace_id,
            repo_id: binding.repo_url.clone().unwrap_or_default(),
            branch_name: resolved_branch,
            head_sha: resolved_sha,
            is_dirty: resolved_dirty,
            local_path: existing_local_path,
            canonical_remote_name: resolved_remote,
        };
        let outcome = upsert_hello_binding(
            &mut tx,
            lab_id,
            command.compute_endpoint_id,
            &hello_binding,
            now,
        )
        .await?;
        match outcome {
            HelloBindingApplyOutcome::Applied { changed } => {
                if changed {
                    changed_workspace_ids.insert(binding.workspace_id);
                }
                sqlx::query!(
                    "UPDATE workspaces SET last_seen_at = $2 WHERE id = $1",
                    binding.workspace_id,
                    now,
                )
                .execute(&mut *tx)
                .await?;
            }
            HelloBindingApplyOutcome::Deferred => {}
        }
    }

    let mut ordered_materializations = command.materializations.iter().collect::<Vec<_>>();
    ordered_materializations.sort_unstable_by_key(|observation| {
        (
            observation.workspace_id,
            observation.authoring_context_id,
            observation.materialization_binding_id,
        )
    });
    for observation in ordered_materializations {
        if observation.branch_name.trim().is_empty()
            || observation.branch_name.trim() != observation.branch_name
            || observation.materialized_path.trim().is_empty()
            || observation.materialized_path.trim() != observation.materialized_path
            || !matches!(
                observation.observation_confidence.as_str(),
                "exact" | "uncertain"
            )
        {
            return Err(StoreError::Validation(
                "materialization observation branch, path, and confidence are invalid".to_string(),
            ));
        }
        if super::session_attachment_mutations::checkout_mutation_in_progress_tx(
            &mut tx,
            observation.authoring_context_id,
            command.compute_endpoint_id,
            None,
        )
        .await?
        {
            continue;
        }
        let binding = sqlx::query!(
            "WITH previous AS MATERIALIZED ( \
                 SELECT binding.id, binding.materialized_path \
                 FROM context_materialization_bindings binding \
                 JOIN authoring_contexts context ON context.id = binding.authoring_context_id \
                 WHERE binding.id = $1 AND binding.authoring_context_id = $3 \
                   AND binding.compute_endpoint_id = $4 AND binding.workspace_id = $5 \
                   AND binding.binding_state = 'active' AND binding.released_at IS NULL \
                   AND context.retired_at IS NULL AND context.workspace_id = binding.workspace_id \
                   AND context.branch_name = $6 \
                 FOR UPDATE OF binding \
             ) \
             UPDATE context_materialization_bindings binding \
             SET materialized_path = $2 FROM previous \
             WHERE binding.id = previous.id \
             RETURNING previous.materialized_path IS DISTINCT FROM $2 AS \"path_changed!\"",
            observation.materialization_binding_id,
            observation.materialized_path,
            observation.authoring_context_id,
            command.compute_endpoint_id,
            observation.workspace_id,
            observation.branch_name,
        )
        .fetch_optional(&mut *tx)
        .await?;
        if binding.is_none() {
            // An endpoint can durably create a worktree before the API
            // finalizes its binding. If that finalization later expires or is
            // abandoned, the endpoint registry will still report the orphan
            // after reconnect. Ignore that stale local entry so it cannot
            // poison the entire endpoint handshake. A still-active binding
            // with mismatched geometry remains a hard fence violation.
            let active_binding_exists = sqlx::query_scalar!(
                "SELECT EXISTS ( \
                     SELECT 1 FROM context_materialization_bindings \
                     WHERE id = $1 AND binding_state = 'active' \
                       AND released_at IS NULL \
                 ) AS \"exists!\"",
                observation.materialization_binding_id,
            )
            .fetch_one(&mut *tx)
            .await?;
            if !active_binding_exists {
                continue;
            }
            return Err(StoreError::Conflict(
                "materialization observation failed its active AuthoringContext branch and binding fence"
                    .to_string(),
            ));
        }
        let observation_changed = sqlx::query_scalar!(
            "INSERT INTO context_materialization_observations \
                 (materialization_binding_id, authoring_context_id, connection_generation, \
                  observed_head_sha, observed_is_dirty, observation_confidence, \
                  last_seen_at, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $7, $7) \
             ON CONFLICT (materialization_binding_id) DO UPDATE SET \
               authoring_context_id = EXCLUDED.authoring_context_id, \
               connection_generation = EXCLUDED.connection_generation, \
               observed_head_sha = EXCLUDED.observed_head_sha, \
               observed_is_dirty = EXCLUDED.observed_is_dirty, \
               observation_confidence = EXCLUDED.observation_confidence, \
               last_seen_at = EXCLUDED.last_seen_at, \
               updated_at = CASE WHEN \
                   context_materialization_observations.authoring_context_id \
                       IS DISTINCT FROM EXCLUDED.authoring_context_id \
                   OR context_materialization_observations.connection_generation \
                       IS DISTINCT FROM EXCLUDED.connection_generation \
                   OR context_materialization_observations.observed_head_sha \
                       IS DISTINCT FROM EXCLUDED.observed_head_sha \
                   OR context_materialization_observations.observed_is_dirty \
                       IS DISTINCT FROM EXCLUDED.observed_is_dirty \
                   OR context_materialization_observations.observation_confidence \
                       IS DISTINCT FROM EXCLUDED.observation_confidence \
                 THEN EXCLUDED.updated_at \
                 ELSE context_materialization_observations.updated_at END \
             RETURNING updated_at = $7 AS \"changed!\"",
            observation.materialization_binding_id,
            observation.authoring_context_id,
            command.connection_generation,
            observation.observed_head_sha,
            observation.observed_is_dirty,
            observation.observation_confidence,
            now,
        )
        .fetch_one(&mut *tx)
        .await?;
        if observation_changed || binding.is_some_and(|binding| binding.path_changed) {
            changed_workspace_ids.insert(observation.workspace_id);
        }
    }

    let backends = super::compute_endpoints::reconcile_compute_endpoint_backends_tx(
        &mut tx,
        command.compute_endpoint_id,
        &command.backends,
        now,
        false,
    )
    .await?;
    let updated = sqlx::query!(
        "UPDATE compute_endpoints \
         SET telemetry_json = $3, last_heartbeat_at = $4, \
             connection_lease_expires_at = $5 \
         WHERE id = $1 AND connection_generation = $2 AND connection_owner_id = $6",
        command.compute_endpoint_id,
        command.connection_generation,
        &command.telemetry,
        now,
        command.connection_lease_expires_at,
        command.connection_owner_id,
    )
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(format!(
            "compute_endpoint {} heartbeat generation changed while locked",
            command.compute_endpoint_id
        )));
    }
    let endpoint =
        super::compute_endpoints::get_compute_endpoint_tx(&mut tx, command.compute_endpoint_id)
            .await?;
    tx.commit().await?;
    Ok(ApplyComputeEndpointHeartbeatOutcome {
        endpoint,
        backends,
        changed_workspace_ids: changed_workspace_ids.into_iter().collect(),
    })
}

/// Persist one daemon-reported repository binding: canonical authoring context,
/// branch provenance, materialization binding, and endpoint repository mount.
async fn upsert_hello_binding(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    lab_id: Uuid,
    compute_endpoint_id: Uuid,
    binding: &HelloWorkspaceBinding,
    now: DateTime<Utc>,
) -> Result<HelloBindingApplyOutcome, StoreError> {
    let normalized_branch = binding
        .branch_name
        .as_deref()
        .map(|branch| {
            athena_core_control::repo_identity::canonicalize_branch_name(
                branch,
                binding.canonical_remote_name.as_deref().or(Some("origin")),
            )
            .map_err(|error| StoreError::Validation(error.to_string()))
        })
        .transpose()?;
    let normalized_head_sha = binding
        .head_sha
        .as_deref()
        .map(str::trim)
        .filter(|sha| !sha.is_empty());
    let workspace = sqlx::query!(
        "SELECT repo_url, name FROM workspaces WHERE id = $1",
        binding.workspace_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(workspace) = workspace else {
        return Err(StoreError::NotFound {
            entity: "Workspace",
            id: binding.workspace_id,
        });
    };
    let workspace_repo_url = workspace.repo_url;
    let workspace_name = workspace.name;
    let workspace_repo_id = workspace_repo_url
        .as_deref()
        .map(athena_core_control::normalize_repo_identity)
        .unwrap_or_default();
    let reported_repo_id = athena_core_control::normalize_repo_identity(&binding.repo_id);
    if workspace_repo_id.is_empty() || reported_repo_id != workspace_repo_id {
        return Err(StoreError::Conflict(format!(
            "{}: workspace binding repository identity does not match its workspace",
            athena_core_control::REPOSITORY_IDENTITY_MISMATCH_ERROR_CODE,
        )));
    }

    // Preserve the existing local path when the hello omits one.
    let existing_binding = sqlx::query!(
        "SELECT mount.local_path, mount.canonical_remote_name, \
                binding.id AS \"materialization_binding_id?\", \
                binding.authoring_context_id AS \"authoring_context_id?\", \
                binding.materialized_path AS \"materialized_path?\", \
                context.branch_name AS \"branch_name?\", \
                context.repo_id AS \"context_repo_id?\", \
                context.display_name AS \"context_display_name?\", \
                observation.observed_head_sha AS \"observed_head_sha?\", \
                observation.observed_is_dirty AS \"observed_is_dirty?\" \
         FROM compute_endpoint_repository_mounts mount \
         JOIN compute_endpoints endpoint \
           ON endpoint.id = mount.compute_endpoint_id \
         LEFT JOIN context_materialization_bindings binding \
           ON binding.compute_endpoint_id = mount.compute_endpoint_id \
          AND binding.workspace_id = mount.workspace_id \
          AND binding.binding_kind = 'repository_root' \
          AND binding.binding_state = 'active' AND binding.released_at IS NULL \
         LEFT JOIN authoring_contexts context \
           ON context.id = binding.authoring_context_id \
          AND context.workspace_id = binding.workspace_id \
         LEFT JOIN context_materialization_observations observation \
           ON observation.materialization_binding_id = binding.id \
          AND observation.authoring_context_id = binding.authoring_context_id \
         WHERE mount.compute_endpoint_id = $1 AND mount.workspace_id = $2",
        compute_endpoint_id,
        binding.workspace_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    let existing_local_path = existing_binding
        .as_ref()
        .map(|existing| existing.local_path.clone());
    let existing_authoring_context_id = existing_binding
        .as_ref()
        .and_then(|existing| existing.authoring_context_id);
    let resolved_local_path = binding
        .local_path
        .clone()
        .filter(|path| !path.is_empty())
        .or(existing_local_path.clone())
        .unwrap_or_default();
    if resolved_local_path.trim().is_empty() {
        return Err(StoreError::Validation(
            "repository mount local path is required".to_string(),
        ));
    }
    let resolved_remote = binding
        .canonical_remote_name
        .as_deref()
        .map(str::trim)
        .filter(|remote| !remote.is_empty())
        .or_else(|| {
            existing_binding
                .as_ref()
                .map(|existing| existing.canonical_remote_name.as_str())
        })
        .unwrap_or("origin");

    // A passive report cannot recreate an explicitly retired branch. Explicit
    // attachment/branch creation may establish a fresh active context first.
    if let Some(branch) = normalized_branch.as_deref() {
        super::authoring_context_retirement::lock_branch_lifecycle_tx(
            tx,
            binding.workspace_id,
            branch,
        )
        .await?;
    }
    let retired_only = sqlx::query_scalar!(
        "SELECT (
           EXISTS(SELECT 1 FROM authoring_contexts WHERE workspace_id = $1 AND branch_name = $2 AND retired_at IS NOT NULL)
           AND NOT EXISTS(SELECT 1 FROM authoring_contexts WHERE workspace_id = $1 AND branch_name = $2 AND retired_at IS NULL)
         ) AS \"retired_only!\"",
        binding.workspace_id, normalized_branch.as_deref(),
    ).fetch_one(&mut **tx).await?;
    // Retired branches have no active root context, just like detached HEAD.
    // Still reconcile the old root under the checkout guards below.
    let active_root_branch = normalized_branch.as_deref().filter(|_| !retired_only);

    // A heartbeat that exactly restates the current root is observation, not
    // mutation. Avoid creating a mutation claim: those claims intentionally
    // invalidate discovery until the changed surface has been rediscovered.
    let binding_is_unchanged = existing_binding.as_ref().is_some_and(|existing| {
        existing.local_path == resolved_local_path
            && existing.canonical_remote_name == resolved_remote
            && match active_root_branch {
                Some(branch) => {
                    existing.materialization_binding_id.is_some()
                        && existing.materialized_path.as_deref()
                            == Some(resolved_local_path.as_str())
                        && existing.branch_name.as_deref() == Some(branch)
                        && existing.context_repo_id.as_deref() == Some(workspace_repo_id.as_str())
                        && existing.context_display_name.as_deref() == Some(workspace_name.as_str())
                        && existing.observed_head_sha.as_deref() == normalized_head_sha
                        && existing.observed_is_dirty == Some(binding.is_dirty)
                }
                None => existing.materialization_binding_id.is_none(),
            }
    });
    // Repository reports describe Git state. Only a fenced materialization
    // observation can acknowledge the binding for this connection generation.
    if binding_is_unchanged {
        if let Some(id) = existing_binding
            .as_ref()
            .and_then(|row| row.materialization_binding_id)
        {
            sqlx::query!(
                "UPDATE context_materialization_observations
                SET last_seen_at = $2 WHERE materialization_binding_id = $1",
                id,
                now
            )
            .execute(&mut **tx)
            .await?;
        }
        return Ok(HelloBindingApplyOutcome::Applied { changed: false });
    }

    let previous_root_context_ids = sqlx::query_scalar!(
        "SELECT authoring_context_id FROM context_materialization_bindings \
         WHERE compute_endpoint_id = $1 AND workspace_id = $2 \
           AND binding_kind = 'repository_root' \
           AND binding_state = 'active' AND released_at IS NULL \
         ORDER BY authoring_context_id",
        compute_endpoint_id,
        binding.workspace_id
    )
    .fetch_all(&mut **tx)
    .await?;
    // Protect both the old root and the destination slot on this endpoint,
    // including a destination reserved by preparation before binding creation.
    let mut protected_context_ids = existing_authoring_context_id
        .into_iter()
        .collect::<Vec<_>>();
    protected_context_ids.extend(previous_root_context_ids);
    let destination = sqlx::query!(
        "SELECT context.id, context.lab_id, context.repo_id, context.repo_url, context.display_name, \
                binding.binding_kind AS \"binding_kind?\" \
         FROM authoring_contexts context \
         LEFT JOIN context_materialization_bindings binding \
           ON binding.authoring_context_id = context.id AND binding.compute_endpoint_id = $3 \
          AND binding.binding_state = 'active' AND binding.released_at IS NULL \
         WHERE context.workspace_id = $1 AND context.branch_name = $2 AND context.retired_at IS NULL",
        binding.workspace_id,
        active_root_branch,
        compute_endpoint_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    // A managed worktree owns this context's observation. Repeating the root
    // report cannot replace it and must not rewrite unchanged context metadata.
    if existing_binding.as_ref().is_some_and(|existing| {
        existing.materialization_binding_id.is_none()
            && existing.local_path == resolved_local_path
            && existing.canonical_remote_name == resolved_remote
    }) && destination.as_ref().is_some_and(|context| {
        context.binding_kind.as_deref() == Some("managed_worktree")
            && context.lab_id == lab_id
            && context.repo_id == workspace_repo_id
            && context.repo_url == workspace_repo_url
            && context.display_name.as_deref() == Some(workspace_name.as_str())
    }) {
        return Ok(HelloBindingApplyOutcome::Applied { changed: false });
    }
    protected_context_ids.extend(destination.map(|context| context.id));
    protected_context_ids.sort_unstable();
    protected_context_ids.dedup();
    for context_id in protected_context_ids {
        if super::session_attachment_mutations::checkout_mutation_in_progress_tx(
            tx,
            context_id,
            compute_endpoint_id,
            None,
        )
        .await?
        {
            return Ok(HelloBindingApplyOutcome::Deferred);
        }
    }

    let mut root_materialization_binding_id: Option<Uuid> = None;
    if let Some(branch) = active_root_branch {
        if !workspace_repo_id.is_empty() {
            let context_id = sqlx::query_scalar!(
                r#"
                INSERT INTO authoring_contexts (
                    id, lab_id, workspace_id, repo_id,
                    repo_url, branch_name, display_name, created_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (workspace_id, branch_name) WHERE retired_at IS NULL DO UPDATE SET
                    lab_id = EXCLUDED.lab_id,
                    repo_id = EXCLUDED.repo_id,
                    repo_url = EXCLUDED.repo_url,
                    display_name = EXCLUDED.display_name,
                    updated_at = EXCLUDED.created_at
                WHERE authoring_contexts.lab_id = EXCLUDED.lab_id
                  AND authoring_contexts.repo_id = EXCLUDED.repo_id
                RETURNING id
                "#,
                Uuid::new_v4(),
                lab_id,
                binding.workspace_id,
                &workspace_repo_id,
                workspace_repo_url.as_deref(),
                branch,
                &workspace_name,
                now
            )
            .fetch_one(&mut **tx)
            .await?;
            sqlx::query!(
                "INSERT INTO authoring_context_verification_states \
                     (id, authoring_context_id, created_at, updated_at) \
                 VALUES ($1, $2, $3, $3) \
                 ON CONFLICT (authoring_context_id) DO NOTHING",
                Uuid::new_v4(),
                context_id,
                now
            )
            .execute(&mut **tx)
            .await?;

            // Enforce physical-path ownership explicitly under the endpoint lock
            // before mutating bindings so a collision with another workspace or
            // a managed worktree fails closed as a typed conflict instead of
            // bubbling up as an unhandled unique-index violation.
            let path_owner = sqlx::query!(
                "SELECT workspace_id, binding_kind \
                 FROM context_materialization_bindings \
                 WHERE compute_endpoint_id = $1 AND materialized_path = $2 \
                   AND binding_state = 'active' AND released_at IS NULL \
                 FOR UPDATE",
                compute_endpoint_id,
                &resolved_local_path,
            )
            .fetch_optional(&mut **tx)
            .await?;
            if let Some(owner) = path_owner {
                if owner.binding_kind != "repository_root" {
                    return Err(StoreError::Conflict(format!(
                        "physical path '{}' on compute_endpoint {} is already owned by an active {} binding",
                        resolved_local_path, compute_endpoint_id, owner.binding_kind
                    )));
                }
                if owner.workspace_id != binding.workspace_id {
                    return Err(StoreError::Conflict(format!(
                        "physical path '{}' on compute_endpoint {} is already bound to workspace {}",
                        resolved_local_path, compute_endpoint_id, owner.workspace_id
                    )));
                }
            }

            // One endpoint has one physical repository root. Moving the root to
            // another branch releases only its old root binding; managed
            // worktrees remain independent.
            sqlx::query!(
                "UPDATE context_materialization_bindings \
                 SET binding_state = 'released', released_at = $4 \
                 WHERE compute_endpoint_id = $1 AND workspace_id = $2 \
                   AND binding_kind = 'repository_root' \
                   AND authoring_context_id <> $3 \
                   AND binding_state = 'active' AND released_at IS NULL",
                compute_endpoint_id,
                binding.workspace_id,
                context_id,
                now
            )
            .execute(&mut **tx)
            .await?;

            let active_binding = athena_core_control_service::query_as_checked!(
                (Uuid, String),
                "SELECT id, binding_kind FROM context_materialization_bindings \
                 WHERE authoring_context_id = $1 AND compute_endpoint_id = $2 \
                   AND binding_state = 'active' AND released_at IS NULL \
                 ORDER BY bound_at, id LIMIT 1 FOR UPDATE",
                context_id,
                compute_endpoint_id
            )
            .fetch_optional(&mut **tx)
            .await?;
            match active_binding {
                Some((binding_id, binding_kind)) if binding_kind == "repository_root" => {
                    sqlx::query!(
                        "UPDATE context_materialization_bindings \
                         SET workspace_id = $2, materialized_path = $3 \
                         WHERE id = $1",
                        binding_id,
                        binding.workspace_id,
                        &resolved_local_path
                    )
                    .execute(&mut **tx)
                    .await?;
                    root_materialization_binding_id = Some(binding_id);
                }
                Some(_) => {
                    // The canonical context already has a managed worktree on
                    // this endpoint. Preserve it instead of silently replacing
                    // potentially dirty work with the repository root.
                }
                None => {
                    let prior_root = sqlx::query_scalar!(
                        "SELECT id FROM context_materialization_bindings \
                         WHERE authoring_context_id = $1 AND compute_endpoint_id = $2 \
                           AND binding_kind = 'repository_root' \
                         ORDER BY bound_at DESC, id DESC LIMIT 1 FOR UPDATE",
                        context_id,
                        compute_endpoint_id
                    )
                    .fetch_optional(&mut **tx)
                    .await?;
                    let binding_id = match prior_root {
                        Some(binding_id) => {
                            sqlx::query!(
                                "UPDATE context_materialization_bindings \
                                 SET workspace_id = $2, binding_state = 'active', \
                                     materialized_path = $3, released_at = NULL, bound_at = $4 \
                                 WHERE id = $1",
                                binding_id,
                                binding.workspace_id,
                                &resolved_local_path,
                                now
                            )
                            .execute(&mut **tx)
                            .await?;
                            binding_id
                        }
                        None => {
                            let binding_id = Uuid::new_v4();
                            sqlx::query!(
                                "INSERT INTO context_materialization_bindings \
                                     (id, authoring_context_id, compute_endpoint_id, workspace_id, \
                                      binding_kind, binding_state, materialized_path, bound_at) \
                                 VALUES ($1, $2, $3, $4, 'repository_root', 'active', $5, $6)",
                                binding_id,
                                context_id,
                                compute_endpoint_id,
                                binding.workspace_id,
                                &resolved_local_path,
                                now
                            )
                            .execute(&mut **tx)
                            .await?;
                            binding_id
                        }
                    };
                    root_materialization_binding_id = Some(binding_id);
                }
            }
            if let Some(materialization_binding_id) = root_materialization_binding_id {
                let same_checkout = existing_binding.as_ref().is_some_and(|existing| {
                    existing.materialization_binding_id == Some(materialization_binding_id)
                        && existing.materialized_path.as_deref()
                            == Some(resolved_local_path.as_str())
                });
                sqlx::query!(
                    "INSERT INTO context_materialization_observations
                        (materialization_binding_id, authoring_context_id, observed_head_sha,
                         observed_is_dirty, last_seen_at, created_at, updated_at)
                     VALUES ($1, $2, $3, $4, $5, $5, $5)
                     ON CONFLICT (materialization_binding_id) DO UPDATE SET
                         authoring_context_id = EXCLUDED.authoring_context_id,
                         connection_generation = CASE WHEN $6
                            THEN context_materialization_observations.connection_generation END,
                         observed_head_sha = EXCLUDED.observed_head_sha,
                         observed_is_dirty = EXCLUDED.observed_is_dirty,
                         last_seen_at = EXCLUDED.last_seen_at, updated_at = EXCLUDED.updated_at",
                    materialization_binding_id,
                    context_id,
                    normalized_head_sha,
                    binding.is_dirty,
                    now,
                    same_checkout
                )
                .execute(&mut **tx)
                .await?;
            }
        }
    } else {
        // A detached or retired repository root has no active mutable branch
        // identity. Release only that physical root binding while preserving
        // the endpoint/workspace mount and every managed worktree. Heartbeats
        // that omit `current_branch` preserve an existing active branch before
        // reaching this function and therefore do not detach its root.
        sqlx::query!(
            "UPDATE context_materialization_bindings \
             SET binding_state = 'released', released_at = $3 \
             WHERE compute_endpoint_id = $1 AND workspace_id = $2 \
               AND binding_kind = 'repository_root' \
               AND binding_state = 'active' AND released_at IS NULL",
            compute_endpoint_id,
            binding.workspace_id,
            now
        )
        .execute(&mut **tx)
        .await?;
    }

    persist_repository_mount_tx(
        tx,
        compute_endpoint_id,
        binding.workspace_id,
        &resolved_local_path,
        resolved_remote,
    )
    .await?;

    Ok(HelloBindingApplyOutcome::Applied { changed: true })
}

async fn persist_repository_mount_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    compute_endpoint_id: Uuid,
    workspace_id: Uuid,
    local_path: &str,
    remote: &str,
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        INSERT INTO compute_endpoint_repository_mounts (
            id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name
        )
        VALUES ($1, $2, $3, $4, COALESCE($5, 'origin'))
        ON CONFLICT (compute_endpoint_id, workspace_id) DO UPDATE SET
            local_path = EXCLUDED.local_path,
            canonical_remote_name = COALESCE(
                $5, compute_endpoint_repository_mounts.canonical_remote_name, 'origin'
            )
        "#,
        Uuid::new_v4(),
        compute_endpoint_id,
        workspace_id,
        local_path,
        Some(remote),
    )
    .execute(&mut **tx)
    .await?;

    Ok(())
}

#[derive(Debug, Clone)]
pub struct ComputeEndpointRepositoryMountInput {
    /// Canonical repository identity, normalized at the HTTP contract edge.
    pub repo_id: String,
    pub workspace_name: String,
    /// Present only when the caller explicitly supplied a display name.
    pub requested_name: Option<String>,
    pub local_path: Option<String>,
    pub canonical_remote_name: Option<String>,
    pub current_branch: Option<String>,
    pub last_commit_sha: Option<String>,
    pub is_dirty: bool,
}

#[derive(Debug, Clone)]
pub struct ComputeEndpointRepositoryProjection {
    pub workspace_id: Uuid,
    pub workspace_name: String,
    pub repo_url: String,
    pub local_path: Option<String>,
    pub created_workspace: bool,
}

#[derive(Debug, Clone)]
pub struct ComputeEndpointTopologyOutcome {
    pub repositories: Vec<ComputeEndpointRepositoryProjection>,
}

#[derive(Debug, Clone)]
pub struct ApplyComputeEndpointTopology {
    pub lab_id: Uuid,
    pub compute_endpoint_id: Uuid,
    pub enrolled_by_user_id: Option<Uuid>,
    pub repositories: Vec<ComputeEndpointRepositoryMountInput>,
    pub workspace_limit_per_team: Option<i64>,
}

/// Apply one compute_endpoint bootstrap's workspace topology as a single durable fact.
/// This deliberately reuses `upsert_hello_binding`, making initial sync and
/// reconnect agree on authoring context, provenance, materialization, and
/// selected-surface semantics.
pub async fn apply_compute_endpoint_topology(
    pool: &PgPool,
    command: ApplyComputeEndpointTopology,
) -> Result<ComputeEndpointTopologyOutcome, StoreError> {
    // Runner enrollment has no repository topology to materialize. Admission
    // already owns endpoint authority; an empty topology must not take locks
    // or reserve a serving connection merely to restate that fact.
    if command.repositories.is_empty() {
        return Ok(ComputeEndpointTopologyOutcome {
            repositories: Vec::new(),
        });
    }
    let mut seen = std::collections::HashSet::new();
    for binding in &command.repositories {
        if binding.repo_id.is_empty() || !seen.insert(binding.repo_id.as_str()) {
            return Err(StoreError::Validation(format!(
                "Duplicate or empty sync repository identity: '{}'",
                binding.repo_id
            )));
        }
    }

    let now = Utc::now();
    let mut transaction = super::begin_bounded_tx(pool).await?;
    let team_id: Option<Uuid> = sqlx::query_scalar!(
        "SELECT team_id FROM labs WHERE id = $1 FOR SHARE",
        command.lab_id
    )
    .fetch_optional(&mut *transaction)
    .await?;
    let Some(team_id) = team_id else {
        return Err(StoreError::NotFound {
            entity: "Lab",
            id: command.lab_id,
        });
    };
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        format!("team-workspace-admission:{team_id}")
    )
    .execute(&mut *transaction)
    .await?;
    // Lock the endpoint row before workspace/binding reconciliation so
    // concurrent enrollment retries for the same endpoint follow the canonical
    // endpoint -> workspace -> binding lock order and cannot race on paths.
    let compute_endpoint_valid: bool = sqlx::query_scalar!(
        "SELECT endpoint.id \
         FROM compute_endpoints endpoint \
         JOIN compute_pools compute_pool ON compute_pool.id = endpoint.compute_pool_id \
         WHERE endpoint.id = $1 AND compute_pool.lab_id = $2 \
           AND endpoint.enrolled_by_user_id IS NOT DISTINCT FROM $3 \
           AND endpoint.revoked_at IS NULL \
           AND ($3::uuid IS NULL OR EXISTS ( \
               SELECT 1 FROM effective_lab_members member \
               WHERE member.lab_id = compute_pool.lab_id AND member.user_id = $3 \
           )) \
         FOR UPDATE OF endpoint",
        command.compute_endpoint_id,
        command.lab_id,
        command.enrolled_by_user_id
    )
    .fetch_optional(&mut *transaction)
    .await?
    .is_some();
    if !compute_endpoint_valid {
        return Err(StoreError::NotFound {
            entity: "ComputeEndpoint",
            id: command.compute_endpoint_id,
        });
    }

    if let Some(limit) = command.workspace_limit_per_team {
        if limit < 1 {
            return Err(StoreError::Validation(
                "workspace_limit_per_team must be positive".to_string(),
            ));
        }
        let current: i64 = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"value!\" FROM workspaces workspace \
             JOIN labs lab ON lab.id = workspace.lab_id WHERE lab.team_id = $1",
            team_id
        )
        .fetch_one(&mut *transaction)
        .await?;
        let requested_repo_ids: Vec<String> = command
            .repositories
            .iter()
            .map(|repository| repository.repo_id.clone())
            .collect();
        let existing_repo_ids: Vec<String> = sqlx::query_scalar!(
            "SELECT repo_url AS \"repo_url!\" FROM workspaces \
             WHERE lab_id = $1 AND repo_url = ANY($2) AND repo_url IS NOT NULL",
            command.lab_id,
            &requested_repo_ids
        )
        .fetch_all(&mut *transaction)
        .await?;
        let existing_repo_ids: std::collections::HashSet<&str> =
            existing_repo_ids.iter().map(String::as_str).collect();
        let requested = requested_repo_ids
            .iter()
            .filter(|repo_id| !existing_repo_ids.contains(repo_id.as_str()))
            .count() as i64;
        if current.saturating_add(requested) > limit {
            return Err(StoreError::LimitExceeded {
                resource: "workspace",
                scope: "team",
                limit,
            });
        }
    }

    let repo_ids = command
        .repositories
        .iter()
        .map(|binding| binding.repo_id.clone())
        .collect::<Vec<_>>();
    sqlx::query!(
        "SELECT id FROM workspaces WHERE lab_id = $1 AND repo_url = ANY($2) \
         ORDER BY id FOR NO KEY UPDATE",
        command.lab_id,
        &repo_ids,
    )
    .fetch_all(&mut *transaction)
    .await?;
    let mut resolved = Vec::with_capacity(command.repositories.len());
    for binding in &command.repositories {
        let (workspace_id, workspace_name, created_workspace): (Uuid, String, bool) =
            athena_core_control_service::query_as_checked!(
                "INSERT INTO workspaces (id, lab_id, name, repo_url, last_seen_at, created_at) \
                 VALUES ($1, $2, $3, $4, $5, $5) \
                 ON CONFLICT (lab_id, repo_url) DO UPDATE SET \
                     name = COALESCE($6, workspaces.name), last_seen_at = EXCLUDED.last_seen_at \
                 RETURNING id, name, (xmax = 0) AS \"created_workspace!\"",
                Uuid::new_v4(),
                command.lab_id,
                &binding.workspace_name,
                &binding.repo_id,
                now,
                binding.requested_name.as_deref()
            )
            .fetch_one(&mut *transaction)
            .await?;

        resolved.push((binding, workspace_id, workspace_name, created_workspace));
    }
    // Resolve workspace writes before taking context locks. Context identity
    // order must agree with session admission and multi-attachment snapshots.
    let mut ordered = resolved.iter().enumerate().collect::<Vec<_>>();
    ordered.sort_by_key(|(_, (_, workspace_id, _, _))| *workspace_id);
    let mut outcomes = Vec::with_capacity(resolved.len());
    for (position, (binding, workspace_id, workspace_name, created_workspace)) in ordered {
        let outcome = upsert_hello_binding(
            &mut transaction,
            command.lab_id,
            command.compute_endpoint_id,
            &HelloWorkspaceBinding {
                workspace_id: *workspace_id,
                repo_id: binding.repo_id.clone(),
                branch_name: binding.current_branch.clone(),
                head_sha: binding.last_commit_sha.clone(),
                is_dirty: binding.is_dirty,
                local_path: binding.local_path.clone(),
                canonical_remote_name: binding.canonical_remote_name.clone(),
            },
            now,
        )
        .await?;
        match outcome {
            HelloBindingApplyOutcome::Applied { .. } => {}
            HelloBindingApplyOutcome::Deferred => {
                return Err(StoreError::Conflict(
                    "workspace binding has an active authoring-context mutation".to_string(),
                ));
            }
        }
        outcomes.push((
            position,
            ComputeEndpointRepositoryProjection {
                workspace_id: *workspace_id,
                workspace_name: workspace_name.clone(),
                repo_url: binding.repo_id.clone(),
                local_path: binding.local_path.clone(),
                created_workspace: *created_workspace,
            },
        ));
    }

    transaction.commit().await?;
    Ok(ComputeEndpointTopologyOutcome {
        repositories: {
            outcomes.sort_by_key(|(position, _)| *position);
            outcomes.into_iter().map(|(_, outcome)| outcome).collect()
        },
    })
}

#[path = "authoring_context_snapshot.rs"]
mod snapshot;
pub use snapshot::publish_commit_snapshot;
pub(crate) use snapshot::{
    canonical_published_snapshot_parts, compare_and_set_published_branch_head_tx,
    insert_published_snapshot_once_tx,
};
#[path = "authoring_context_session.rs"]
mod session_attachment_context;
pub use session_attachment_context::{
    create_published_branch_tx, initialize_canonical_authoring_context_remote_head,
    upsert_canonical_authoring_context,
};

#[cfg(test)]
mod tests {
    use super::resolve_heartbeat_branch;

    #[test]
    fn heartbeat_branch_omission_preserves_while_explicit_null_detaches() {
        assert_eq!(
            resolve_heartbeat_branch(false, None, Some("feature/a".to_string())),
            Some("feature/a".to_string())
        );
        assert_eq!(
            resolve_heartbeat_branch(true, None, Some("feature/a".to_string())),
            None
        );
    }
}
