//! Server-owned recovery for one demanded attachment materialization.
//!
//! Explicit attachment preparation may re-probe an exact existing binding and
//! recreate its managed worktree only when the durable observation proves it
//! was clean at the current published head. Recovery never elects placement,
//! changes attachment selection or preference, repairs a repository root, or
//! releases another endpoint's binding.

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::live_observation::{clean, require_active_claim_tx};
use crate::store::session_attachment_mutations::{
    complete_attachment_mutation_claim_tx, validate_attachment_authoring_context_id_tx,
    AttachmentMutationClaim,
};
use crate::store::{session_lifecycle, StoreError};

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct DaemonRecoveryCandidate {
    pub attachment_id: Uuid,
    pub session_id: Uuid,
    pub user_id: Uuid,
    pub lab_id: Uuid,
    pub workspace_id: Uuid,
    pub authoring_context_id: Uuid,
    pub selection_version: i32,
    pub expected_preferred_compute_endpoint_id: Option<Uuid>,
    pub authoring_compute_pool_id: Option<Uuid>,
    pub authoring_pool_version: i32,
}

#[derive(Debug, Clone)]
pub struct DaemonRecoveryProbe {
    pub attachment_id: Uuid,
    pub session_id: Uuid,
    pub user_id: Uuid,
    pub lab_id: Uuid,
    pub workspace_id: Uuid,
    pub authoring_context_id: Uuid,
    pub selection_version: i32,
    pub expected_preferred_compute_endpoint_id: Option<Uuid>,
    pub materialization_binding_id: Uuid,
    pub target_kind: String,
    pub expected_materialized_path: String,
    pub target_compute_endpoint_id: Uuid,
    pub target_connection_generation: i64,
    pub branch_name: String,
    observation_updated_at: Option<DateTime<Utc>>,
    repair_fence: Option<DaemonRecoveryRepairFence>,
}

#[derive(Debug, Clone)]
pub struct ClaimedDaemonRecovery {
    pub claim: AttachmentMutationClaim,
    pub probe: DaemonRecoveryProbe,
}

#[derive(Debug, Clone)]
struct DaemonRecoveryRepairFence {
    prior_connection_generation: i64,
    prior_head_sha: String,
    published_head_sha: String,
}

impl DaemonRecoveryProbe {
    /// Exact immutable commit that may be used to restore this already-bound
    /// managed worktree if its status probe reports `worktree_missing`.
    ///
    /// Absence means preparation is status-only and must fail closed.
    pub fn repair_head_sha(&self) -> Option<&str> {
        self.repair_fence
            .as_ref()
            .map(|fence| fence.published_head_sha.as_str())
    }
}

impl ClaimedDaemonRecovery {
    pub fn repair_head_sha(&self) -> Option<&str> {
        self.probe.repair_head_sha()
    }
}

#[derive(Debug, Clone)]
pub struct DaemonRecoveryObservation {
    pub branch_name: String,
    pub head_sha: String,
    pub is_dirty: bool,
    pub worktree_path: String,
}

#[derive(Debug, Clone)]
pub struct FinalizedDaemonRecovery {
    pub session_recipients: Vec<SessionAttachmentRecipient>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::FromRow)]
pub struct SessionAttachmentRecipient {
    pub session_id: Uuid,
    pub user_id: Uuid,
}

/// Resolve one attachment's already-selected binding on the demanded endpoint.
///
/// This lookup is intentionally exact. Endpoint activation never enumerates
/// attachments; the operation that needs the repository supplies the complete
/// private-session identity and target selected by placement policy.
#[allow(clippy::too_many_arguments)]
pub async fn resolve_daemon_recovery_candidate(
    pool: &PgPool,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    target_compute_endpoint_id: Uuid,
) -> Result<Option<DaemonRecoveryCandidate>, StoreError> {
    let mut tx = pool.begin().await?;
    let candidate = sqlx::query_as!(
        DaemonRecoveryCandidate,
        r#"
        SELECT attachment.id AS attachment_id,
               attachment.session_id,
               attachment.user_id,
               session.lab_id,
               attachment.workspace_id,
               context.id AS authoring_context_id,
               attachment.version AS selection_version,
               attachment.preferred_compute_endpoint_id
                   AS expected_preferred_compute_endpoint_id,
               state.authoring_compute_pool_id,
               COALESCE(state.authoring_pool_version, 0)
                   AS "authoring_pool_version!"
        FROM session_attachments attachment
        JOIN athena_sessions session
          ON session.id = attachment.session_id
         AND session.lab_id = $1
        LEFT JOIN session_user_states state
          ON state.session_id = attachment.session_id
         AND state.user_id = attachment.user_id
        JOIN authoring_contexts context
          ON context.id = attachment.selected_authoring_context_id
         AND context.lab_id = session.lab_id
         AND context.workspace_id = attachment.workspace_id
        JOIN effective_lab_members member
          ON member.lab_id = session.lab_id
         AND member.user_id = attachment.user_id
        JOIN compute_endpoints target_endpoint
          ON target_endpoint.id = $5
        JOIN context_materialization_bindings target_binding
          ON target_binding.authoring_context_id = context.id
         AND target_binding.compute_endpoint_id = target_endpoint.id
         AND target_binding.workspace_id = attachment.workspace_id
         AND target_binding.binding_state = 'active'
         AND target_binding.released_at IS NULL
        WHERE attachment.id = $4
          AND attachment.session_id = $2
          AND attachment.user_id = $3
          AND session.archived_at IS NULL
          AND session.archive_operation_id IS NULL
        "#,
        lab_id,
        session_id,
        user_id,
        attachment_id,
        target_compute_endpoint_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(candidate) = candidate else {
        tx.commit().await?;
        return Ok(None);
    };
    let scope = crate::store::session_authoring_placement::read_authoring_placement_scope_tx(
        &mut tx,
        candidate.lab_id,
        candidate.session_id,
        candidate.user_id,
    )
    .await?;
    if scope.selected_compute_pool_id != candidate.authoring_compute_pool_id
        || scope.version != candidate.authoring_pool_version
    {
        return Err(StoreError::Conflict(
            "daemon recovery authoring pool policy changed".to_string(),
        ));
    }
    let endpoint_is_eligible =
        crate::store::session_authoring_placement::lock_authoring_endpoint_eligibility_tx(
            &mut tx,
            candidate.lab_id,
            candidate.user_id,
            candidate.workspace_id,
            target_compute_endpoint_id,
            scope,
            None,
        )
        .await?
        .is_some();
    tx.commit().await?;
    Ok(endpoint_is_eligible.then_some(candidate))
}

fn validate_preferred_endpoint(
    preferred_compute_endpoint_id: Option<Uuid>,
    target_compute_endpoint_id: Uuid,
) -> Result<(), StoreError> {
    if preferred_compute_endpoint_id.is_some()
        && preferred_compute_endpoint_id != Some(target_compute_endpoint_id)
    {
        return Err(StoreError::Conflict(
            "daemon recovery preferred endpoint changed".to_string(),
        ));
    }
    Ok(())
}

async fn load_daemon_recovery_probe(
    pool: &PgPool,
    candidate: &DaemonRecoveryCandidate,
    claim: Option<AttachmentMutationClaim>,
    target_compute_endpoint_id: Uuid,
    target_connection_generation: i64,
) -> Result<DaemonRecoveryProbe, StoreError> {
    if target_connection_generation < 1 {
        return Err(StoreError::Validation(
            "daemon recovery requires a positive connection generation".to_string(),
        ));
    }
    if let Some(claim) = claim {
        if claim.attachment_id != candidate.attachment_id
            || claim.authoring_context_id != candidate.authoring_context_id
            || claim.session_id != candidate.session_id
            || claim.user_id != candidate.user_id
        {
            return Err(StoreError::Conflict(
                "daemon recovery claim no longer matches its candidate".to_string(),
            ));
        }
    }

    let mut tx = pool.begin().await?;
    let locked =
        session_lifecycle::lock_active_session_attachment(&mut tx, candidate.attachment_id).await?;
    if locked.session_id != candidate.session_id
        || locked.user_id != candidate.user_id
        || locked.workspace_id != candidate.workspace_id
    {
        return Err(StoreError::Conflict(
            "daemon recovery attachment geometry changed".to_string(),
        ));
    }
    validate_attachment_authoring_context_id_tx(&mut tx, locked, candidate.authoring_context_id)
        .await?;
    if let Some(claim) = claim {
        require_active_claim_tx(&mut tx, claim).await?;
        crate::store::session_attachment_mutations::lock_mutation_checkout_endpoints_tx(
            &mut tx,
            &[target_compute_endpoint_id],
        )
        .await?;
    }

    let attachment_state = athena_core_control_service::query_as_checked!(
        (Uuid, i32, Option<Uuid>),
        "SELECT selected_authoring_context_id, version, \
                preferred_compute_endpoint_id \
         FROM session_attachments \
         WHERE id = $1 AND user_id = $2 FOR UPDATE",
        candidate.attachment_id,
        candidate.user_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("daemon recovery owner demand disappeared".to_string()))?;
    if attachment_state.0 != candidate.authoring_context_id
        || attachment_state.1 != candidate.selection_version
        || attachment_state.2 != candidate.expected_preferred_compute_endpoint_id
    {
        return Err(StoreError::Conflict(
            "daemon recovery owner demand changed".to_string(),
        ));
    }

    let scope = crate::store::session_authoring_placement::lock_authoring_placement_scope_tx(
        &mut tx,
        candidate.lab_id,
        candidate.session_id,
        candidate.user_id,
    )
    .await?;
    if scope.selected_compute_pool_id != candidate.authoring_compute_pool_id
        || scope.version != candidate.authoring_pool_version
    {
        return Err(StoreError::Conflict(
            "daemon recovery authoring pool policy changed".to_string(),
        ));
    }
    let endpoint =
        crate::store::session_authoring_placement::lock_authoring_endpoint_eligibility_tx(
            &mut tx,
            candidate.lab_id,
            candidate.user_id,
            candidate.workspace_id,
            target_compute_endpoint_id,
            scope,
            Some(target_connection_generation),
        )
        .await?;
    if endpoint.is_none() {
        return Err(StoreError::Conflict(
            "daemon recovery target is no longer eligible for this session".to_string(),
        ));
    }

    let binding = athena_core_control_service::query_as_checked!(
        (
            Uuid,
            String,
            String,
            Option<i64>,
            Option<String>,
            Option<bool>,
            Option<String>,
            Option<DateTime<Utc>>,
        ),
        "SELECT binding.id, binding.binding_kind, binding.materialized_path, \
                observation.connection_generation, observation.observed_head_sha, \
                observation.observed_is_dirty, observation.observation_confidence, \
                observation.updated_at \
         FROM context_materialization_bindings binding \
         LEFT JOIN context_materialization_observations observation \
           ON observation.materialization_binding_id = binding.id \
          AND observation.authoring_context_id = binding.authoring_context_id \
         WHERE binding.authoring_context_id = $1 \
           AND binding.compute_endpoint_id = $2 AND binding.workspace_id = $3 \
           AND binding.binding_state = 'active' AND binding.released_at IS NULL \
         FOR UPDATE OF binding",
        candidate.authoring_context_id,
        target_compute_endpoint_id,
        candidate.workspace_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    let context = athena_core_control_service::query_as_checked!(
        (String, String),
        "SELECT context.branch_name, context.repo_id \
         FROM authoring_contexts context \
         WHERE context.id = $1 AND context.lab_id = $2 \
           AND context.workspace_id = $3 FOR SHARE OF context",
        candidate.authoring_context_id,
        candidate.lab_id,
        candidate.workspace_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("daemon recovery surface disappeared".to_string()))?;
    let branch_name = context.0;
    let published_head_sha = sqlx::query_scalar!(
        "SELECT commit_sha FROM published_branch_heads \
         WHERE lab_id = $1 AND repo_id = $2 AND branch_name = $3",
        candidate.lab_id,
        &context.1,
        &branch_name
    )
    .fetch_optional(&mut *tx)
    .await?;
    validate_preferred_endpoint(attachment_state.2, target_compute_endpoint_id)?;
    let binding = binding.ok_or_else(|| {
        StoreError::Conflict("daemon recovery exact binding disappeared".to_string())
    })?;
    let repair_fence = {
        let prior_connection_generation = binding.3;
        let prior_head_sha = binding.4.as_ref();
        let prior_is_dirty = binding.5;
        let prior_observation_confidence = binding.6.as_deref();
        let prior_observation_updated_at = binding.7;
        match (
            prior_connection_generation,
            prior_head_sha,
            prior_is_dirty,
            prior_observation_confidence,
            prior_observation_updated_at,
            published_head_sha.as_ref(),
        ) {
            (
                Some(prior_connection_generation),
                Some(prior_head_sha),
                Some(false),
                Some("exact"),
                Some(_),
                Some(published_head_sha),
            ) if binding.1 == "managed_worktree"
                && prior_connection_generation > 0
                && prior_head_sha == published_head_sha =>
            {
                Some(DaemonRecoveryRepairFence {
                    prior_connection_generation,
                    prior_head_sha: prior_head_sha.clone(),
                    published_head_sha: published_head_sha.clone(),
                })
            }
            _ => None,
        }
    };
    if let Some(claim) = claim {
        crate::store::session_attachment_mutations::reserve_mutation_checkout_tx(
            &mut tx,
            claim,
            target_compute_endpoint_id,
            target_connection_generation,
            Some(binding.0),
        )
        .await?;
    }
    tx.commit().await?;
    Ok(DaemonRecoveryProbe {
        attachment_id: candidate.attachment_id,
        session_id: candidate.session_id,
        user_id: candidate.user_id,
        lab_id: candidate.lab_id,
        workspace_id: candidate.workspace_id,
        authoring_context_id: candidate.authoring_context_id,
        selection_version: candidate.selection_version,
        expected_preferred_compute_endpoint_id: candidate.expected_preferred_compute_endpoint_id,
        materialization_binding_id: binding.0,
        target_kind: binding.1,
        expected_materialized_path: binding.2,
        target_compute_endpoint_id,
        target_connection_generation,
        branch_name,
        observation_updated_at: binding.7,
        repair_fence,
    })
}

/// Revalidate the exact selected binding and endpoint generation for a
/// read-only status probe. This acquires no attachment mutation claim.
pub async fn prepare_daemon_recovery_probe(
    pool: &PgPool,
    candidate: &DaemonRecoveryCandidate,
    target_compute_endpoint_id: Uuid,
    target_connection_generation: i64,
) -> Result<DaemonRecoveryProbe, StoreError> {
    load_daemon_recovery_probe(
        pool,
        candidate,
        None,
        target_compute_endpoint_id,
        target_connection_generation,
    )
    .await
}

/// Revalidate a previously missing, repairable managed worktree under its
/// exact attachment mutation claim before dispatching the ensure command.
pub async fn prepare_claimed_daemon_recovery(
    pool: &PgPool,
    candidate: &DaemonRecoveryCandidate,
    claim: AttachmentMutationClaim,
    target_compute_endpoint_id: Uuid,
    target_connection_generation: i64,
) -> Result<ClaimedDaemonRecovery, StoreError> {
    let probe = load_daemon_recovery_probe(
        pool,
        candidate,
        Some(claim),
        target_compute_endpoint_id,
        target_connection_generation,
    )
    .await?;
    Ok(ClaimedDaemonRecovery { claim, probe })
}

async fn lock_current_recovery_surface_tx(
    tx: &mut Transaction<'_, Postgres>,
    probe: &DaemonRecoveryProbe,
    claim: Option<AttachmentMutationClaim>,
) -> Result<(), StoreError> {
    let locked = session_lifecycle::lock_active_session_attachment(tx, probe.attachment_id).await?;
    if locked.session_id != probe.session_id
        || locked.user_id != probe.user_id
        || locked.workspace_id != probe.workspace_id
    {
        return Err(StoreError::Conflict(
            "daemon recovery attachment geometry changed during finalization".to_string(),
        ));
    }
    validate_attachment_authoring_context_id_tx(tx, locked, probe.authoring_context_id).await?;
    if !crate::store::action_fence::lock_live_compute_endpoint_generation_tx(
        tx,
        probe.target_compute_endpoint_id,
        probe.target_connection_generation,
    )
    .await?
    {
        return Err(StoreError::Conflict(
            "daemon recovery target generation changed".into(),
        ));
    }
    if let Some(claim) = claim {
        if claim.attachment_id != probe.attachment_id
            || claim.session_id != probe.session_id
            || claim.user_id != probe.user_id
            || claim.authoring_context_id != probe.authoring_context_id
        {
            return Err(StoreError::Conflict(
                "daemon recovery claim no longer matches its exact probe".to_string(),
            ));
        }
        crate::store::session_attachment_mutations::require_mutation_checkout_tx(
            tx,
            claim,
            probe.target_compute_endpoint_id,
            probe.target_connection_generation,
            Some(probe.materialization_binding_id),
        )
        .await?;
    } else if crate::store::session_attachment_mutations::checkout_mutation_in_progress_tx(
        tx,
        probe.authoring_context_id,
        probe.target_compute_endpoint_id,
        None,
    )
    .await?
    {
        return Err(StoreError::coded_conflict(
            crate::store::StoreConflictKind::AttachmentMutationBusy,
        ));
    }
    let attachment_state = athena_core_control_service::query_as_checked!(
        (Uuid, i32, Option<Uuid>),
        "SELECT selected_authoring_context_id, version, \
                preferred_compute_endpoint_id \
         FROM session_attachments \
         WHERE id = $1 AND user_id = $2 FOR UPDATE",
        probe.attachment_id,
        probe.user_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("daemon recovery owner demand disappeared".to_string()))?;
    if attachment_state.0 != probe.authoring_context_id
        || attachment_state.1 != probe.selection_version
        || attachment_state.2 != probe.expected_preferred_compute_endpoint_id
    {
        return Err(StoreError::Conflict(
            "daemon recovery owner demand changed during finalization".to_string(),
        ));
    }
    let endpoint_ready = sqlx::query_scalar!(
        "SELECT EXISTS( \
             SELECT 1 FROM compute_endpoints endpoint \
             JOIN compute_pools pool ON pool.id = endpoint.compute_pool_id \
             JOIN compute_endpoint_repository_mounts mount \
               ON mount.compute_endpoint_id = endpoint.id \
              AND mount.workspace_id = $3 \
             WHERE endpoint.id = $1 AND pool.lab_id = $4 \
               AND (pool.scope = 'lab' OR \
                    (pool.scope = 'personal' AND pool.owner_user_id = $5)) \
               AND endpoint.kind = 'daemon' \
               AND endpoint.status = 'connected' \
               AND endpoint.revoked_at IS NULL \
               AND endpoint.connection_generation = $2 \
               AND endpoint.connection_lease_expires_at > now()) AS \"value!\"",
        probe.target_compute_endpoint_id,
        probe.target_connection_generation,
        probe.workspace_id,
        probe.lab_id,
        probe.user_id
    )
    .fetch_one(&mut **tx)
    .await?;
    if !endpoint_ready {
        return Err(StoreError::Conflict(
            "daemon recovery target generation changed".to_string(),
        ));
    }
    let target_binding = athena_core_control_service::query_as_checked!(
        (Uuid, String, String),
        "SELECT id, binding_kind, materialized_path \
         FROM context_materialization_bindings \
         WHERE authoring_context_id = $1 AND compute_endpoint_id = $2 \
           AND workspace_id = $3 AND binding_state = 'active' \
           AND released_at IS NULL FOR UPDATE",
        probe.authoring_context_id,
        probe.target_compute_endpoint_id,
        probe.workspace_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("daemon recovery exact binding disappeared".to_string()))?;
    if probe.materialization_binding_id != target_binding.0
        || probe.target_kind != target_binding.1
        || probe.expected_materialized_path != target_binding.2
    {
        return Err(StoreError::Conflict(
            "daemon recovery binding changed during finalization".to_string(),
        ));
    }
    let observation_updated_at = sqlx::query_scalar!(
        "SELECT updated_at FROM context_materialization_observations \
         WHERE materialization_binding_id = $1 AND authoring_context_id = $2 \
         FOR UPDATE",
        probe.materialization_binding_id,
        probe.authoring_context_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    if observation_updated_at != probe.observation_updated_at {
        return Err(StoreError::Conflict(
            "daemon recovery observation changed during the status request".to_string(),
        ));
    }
    validate_preferred_endpoint(attachment_state.2, probe.target_compute_endpoint_id)?;
    Ok(())
}

#[derive(Debug)]
struct ValidatedDaemonRecoveryObservation {
    head_sha: String,
    is_dirty: bool,
    worktree_path: String,
}

fn validate_daemon_recovery_observation(
    probe: &DaemonRecoveryProbe,
    observed: DaemonRecoveryObservation,
) -> Result<ValidatedDaemonRecoveryObservation, StoreError> {
    let branch_name = clean(Some(&observed.branch_name)).ok_or_else(|| {
        StoreError::Validation("daemon recovery observation has no branch".to_string())
    })?;
    let head_sha = clean(Some(&observed.head_sha)).ok_or_else(|| {
        StoreError::Validation("daemon recovery observation has no head".to_string())
    })?;
    let worktree_path = clean(Some(&observed.worktree_path)).ok_or_else(|| {
        StoreError::Validation("daemon recovery observation has no worktree path".to_string())
    })?;
    if branch_name != probe.branch_name {
        return Err(StoreError::Conflict(
            "daemon recovery observation returned a different branch".to_string(),
        ));
    }
    if probe.expected_materialized_path != worktree_path {
        return Err(StoreError::Conflict(
            "daemon recovery observation returned a different materialized path".to_string(),
        ));
    }
    Ok(ValidatedDaemonRecoveryObservation {
        head_sha,
        is_dirty: observed.is_dirty,
        worktree_path,
    })
}

async fn daemon_recovery_recipients_tx(
    tx: &mut Transaction<'_, Postgres>,
    authoring_context_id: Uuid,
) -> Result<Vec<SessionAttachmentRecipient>, StoreError> {
    sqlx::query_as!(
        SessionAttachmentRecipient,
        "SELECT DISTINCT attachment.session_id, attachment.user_id \
         FROM session_attachments attachment \
         JOIN athena_sessions session ON session.id = attachment.session_id \
         JOIN effective_lab_members member \
           ON member.lab_id = session.lab_id \
          AND member.user_id = attachment.user_id \
         WHERE session.archived_at IS NULL \
           AND session.archive_operation_id IS NULL \
           AND attachment.selected_authoring_context_id = $1 \
         ORDER BY attachment.session_id, attachment.user_id",
        authoring_context_id
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(StoreError::from)
}

async fn complete_daemon_recovery_demand_tx(
    tx: &mut Transaction<'_, Postgres>,
    recovery: &ClaimedDaemonRecovery,
) -> Result<Vec<SessionAttachmentRecipient>, StoreError> {
    let session_recipients =
        daemon_recovery_recipients_tx(tx, recovery.probe.authoring_context_id).await?;
    super::record_attachment_preparation_outcome_tx(
        tx,
        recovery.probe.attachment_id,
        recovery.probe.user_id,
        recovery.probe.selection_version,
        None,
    )
    .await?;
    complete_attachment_mutation_claim_tx(tx, recovery.claim, true).await?;
    Ok(session_recipients)
}

/// Persist one exact read-only status observation without creating or
/// completing an attachment mutation claim.
pub async fn finalize_daemon_recovery_observation(
    pool: &PgPool,
    probe: &DaemonRecoveryProbe,
    observed: DaemonRecoveryObservation,
) -> Result<FinalizedDaemonRecovery, StoreError> {
    let observed = validate_daemon_recovery_observation(probe, observed)?;
    let mut tx = pool.begin().await?;
    lock_current_recovery_surface_tx(&mut tx, probe, None).await?;
    let binding_id = super::upsert_materialization_binding_observation_tx(
        &mut tx,
        probe.materialization_binding_id,
        probe.attachment_id,
        probe.user_id,
        probe.authoring_context_id,
        probe.target_compute_endpoint_id,
        probe.workspace_id,
        &probe.target_kind,
        &observed.worktree_path,
        Some(probe.target_connection_generation),
        &observed.head_sha,
        observed.is_dirty,
    )
    .await?;
    if probe.materialization_binding_id != binding_id {
        return Err(StoreError::Conflict(
            "daemon recovery binding changed during finalization".to_string(),
        ));
    }
    let session_recipients =
        daemon_recovery_recipients_tx(&mut tx, probe.authoring_context_id).await?;
    tx.commit().await?;
    Ok(FinalizedDaemonRecovery { session_recipients })
}

/// Persist the result of recreating a missing managed worktree.
///
/// This is intentionally separate from an ordinary status observation. It
/// revalidates the exact prior clean observation and current published branch
/// head under the same binding, attachment-selection, endpoint-generation, and
/// mutation-claim fences before accepting the daemon's ensure result.
pub async fn finalize_daemon_recovery_repair(
    pool: &PgPool,
    recovery: &ClaimedDaemonRecovery,
    observed: DaemonRecoveryObservation,
) -> Result<FinalizedDaemonRecovery, StoreError> {
    persist_daemon_recovery_repair(pool, recovery, observed).await
}

async fn validate_daemon_recovery_repair_fence_tx(
    tx: &mut Transaction<'_, Postgres>,
    recovery: &ClaimedDaemonRecovery,
) -> Result<(), StoreError> {
    let fence = recovery.probe.repair_fence.as_ref().ok_or_else(|| {
        StoreError::Conflict("daemon recovery is not eligible for worktree repair".to_string())
    })?;
    if recovery.probe.target_kind != "managed_worktree" {
        return Err(StoreError::Conflict(
            "daemon recovery cannot repair a repository root".to_string(),
        ));
    }
    let binding_id = recovery.probe.materialization_binding_id;
    let prior = athena_core_control_service::query_as_checked!(
        (Option<i64>, Option<String>, bool, String, DateTime<Utc>,),
        "SELECT observation.connection_generation, observation.observed_head_sha, \
                observation.observed_is_dirty, observation.observation_confidence, \
                observation.updated_at \
         FROM context_materialization_observations observation \
         JOIN context_materialization_bindings binding \
           ON binding.id = observation.materialization_binding_id \
          AND binding.authoring_context_id = observation.authoring_context_id \
         WHERE binding.id = $1 AND binding.authoring_context_id = $2 \
           AND binding.compute_endpoint_id = $3 AND binding.workspace_id = $4 \
           AND binding.binding_kind = 'managed_worktree' \
           AND binding.binding_state = 'active' AND binding.released_at IS NULL \
         FOR UPDATE OF observation",
        binding_id,
        recovery.probe.authoring_context_id,
        recovery.probe.target_compute_endpoint_id,
        recovery.probe.workspace_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| {
        StoreError::Conflict(
            "daemon recovery repair observation disappeared before finalization".to_string(),
        )
    })?;
    if prior.0 != Some(fence.prior_connection_generation)
        || prior.1.as_deref() != Some(fence.prior_head_sha.as_str())
        || prior.2
        || prior.3 != "exact"
        || Some(prior.4) != recovery.probe.observation_updated_at
    {
        return Err(StoreError::Conflict(
            "daemon recovery repair observation changed before finalization".to_string(),
        ));
    }
    let published_head_sha = sqlx::query_scalar!(
        "SELECT head.commit_sha \
         FROM authoring_contexts context \
         JOIN published_branch_heads head \
           ON head.lab_id = context.lab_id \
          AND head.repo_id = context.repo_id \
          AND head.branch_name = context.branch_name \
         WHERE context.id = $1 AND context.lab_id = $2 \
           AND context.workspace_id = $3 \
         FOR SHARE OF head",
        recovery.probe.authoring_context_id,
        recovery.probe.lab_id,
        recovery.probe.workspace_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| {
        StoreError::Conflict(
            "daemon recovery repair published head disappeared before finalization".to_string(),
        )
    })?;
    if published_head_sha != fence.published_head_sha {
        return Err(StoreError::Conflict(
            "daemon recovery repair published head changed before finalization".to_string(),
        ));
    }
    Ok(())
}

async fn persist_daemon_recovery_repair(
    pool: &PgPool,
    recovery: &ClaimedDaemonRecovery,
    observed: DaemonRecoveryObservation,
) -> Result<FinalizedDaemonRecovery, StoreError> {
    let observed = validate_daemon_recovery_observation(&recovery.probe, observed)?;
    let repair_head_sha = recovery.repair_head_sha().ok_or_else(|| {
        StoreError::Conflict("daemon recovery is not eligible for worktree repair".to_string())
    })?;
    if observed.is_dirty || observed.head_sha != repair_head_sha {
        return Err(StoreError::Conflict(
            "daemon recovery repair did not return the exact clean published head".to_string(),
        ));
    }
    let mut tx = pool.begin().await?;
    lock_current_recovery_surface_tx(&mut tx, &recovery.probe, Some(recovery.claim)).await?;
    validate_daemon_recovery_repair_fence_tx(&mut tx, recovery).await?;
    let binding_id = super::upsert_materialization_binding_observation_tx(
        &mut tx,
        recovery.probe.materialization_binding_id,
        recovery.probe.attachment_id,
        recovery.probe.user_id,
        recovery.probe.authoring_context_id,
        recovery.probe.target_compute_endpoint_id,
        recovery.probe.workspace_id,
        &recovery.probe.target_kind,
        &observed.worktree_path,
        Some(recovery.probe.target_connection_generation),
        &observed.head_sha,
        observed.is_dirty,
    )
    .await?;
    if recovery.probe.materialization_binding_id != binding_id {
        return Err(StoreError::Conflict(
            "daemon recovery binding changed during finalization".to_string(),
        ));
    }
    let session_recipients = complete_daemon_recovery_demand_tx(&mut tx, recovery).await?;
    tx.commit().await?;
    Ok(FinalizedDaemonRecovery { session_recipients })
}
