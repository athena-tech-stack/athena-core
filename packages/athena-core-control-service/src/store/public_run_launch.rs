use super::*;

const MAX_CHILD_RUNS_PER_PARENT_NODE: i64 = 10_000;
const MAX_CHILD_RUN_ANCESTRY_DEPTH: i64 = 64;
const MAX_IDEMPOTENCY_KEY_BYTES: usize = 255;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PreparedRunLaunchParent {
    pub run_id: Uuid,
    pub node_id: String,
    /// The first attempt that created the independent child. Replay ownership
    /// is intentionally the stable parent Run/node pair, not this attempt ID.
    pub creating_attempt_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PreparedRunLaunchDecision {
    Create {
        parent: Option<PreparedRunLaunchParent>,
    },
    Replay {
        replay: PreparedRunLaunchReplay,
    },
}

#[derive(Debug)]
struct LaunchLedgerRow {
    request_digest: Option<String>,
    run_id: Option<Uuid>,
    result: serde_json::Value,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct LaunchLedgerResult {
    run_id: Uuid,
    #[serde(default, skip_serializing_if = "is_false")]
    deleted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    root_selection_fence: Option<RunAttachmentSelectionFence>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Debug)]
struct LaunchParentRunRow {
    lab_id: Uuid,
    principal_user_id: Option<Uuid>,
}

#[derive(Debug)]
struct ObservedActionLaunchScope {
    run_id: Uuid,
    node_id: String,
}

#[derive(Debug)]
struct RecordedLaunchOwnerRow {
    lab_id: Uuid,
    principal_user_id: Option<Uuid>,
    parent_run_id: Option<Uuid>,
    parent_node_id: Option<String>,
    parent_execution_attempt_id: Option<Uuid>,
}

fn validate_idempotency_key(key: &str) -> Result<(), StoreError> {
    if key.is_empty() || key.trim() != key {
        return Err(StoreError::Validation(
            "launch idempotency_key must be non-empty and have no surrounding whitespace"
                .to_string(),
        ));
    }
    if key.len() > MAX_IDEMPOTENCY_KEY_BYTES {
        return Err(StoreError::Validation(format!(
            "launch idempotency_key must be at most {MAX_IDEMPOTENCY_KEY_BYTES} bytes"
        )));
    }
    Ok(())
}

fn validate_request_digest(digest: &str) -> Result<(), StoreError> {
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(StoreError::Validation(
            "launch request_digest must be a lowercase SHA-256 digest".to_string(),
        ));
    }
    Ok(())
}

fn validate_launch_identity(identity: &PreparedRunLaunchIdentity) -> Result<(), StoreError> {
    if identity.lab_id.is_nil() {
        return Err(StoreError::Validation(
            "launch lab_id must not be the nil UUID".to_string(),
        ));
    }
    if identity.principal_user_id.is_nil() {
        return Err(StoreError::Validation(
            "launch principal_user_id must not be the nil UUID".to_string(),
        ));
    }
    validate_idempotency_key(&identity.idempotency_key)?;
    validate_request_digest(&identity.request_digest)
}

fn human_launch_command_scope(lab_id: Uuid, principal_user_id: Uuid) -> String {
    format!("human:{lab_id}:{principal_user_id}")
}

fn mcp_repl_launch_command_scope(
    lab_id: Uuid,
    scope: &super::session_api_authority::McpReplScope,
) -> String {
    format!("mcp:{lab_id}:{}:{}", scope.grant_id, scope.session_id)
}

fn action_launch_command_scope(parent_run_id: Uuid, parent_node_id: &str) -> String {
    format!("action:{parent_run_id}:{parent_node_id}")
}

fn validate_input_lineage(inputs: &[RunInputLineageCreate]) -> Result<(), StoreError> {
    let mut paths = BTreeSet::new();
    for input in inputs {
        if input.input_path.is_empty() || input.input_path.trim() != input.input_path {
            return Err(StoreError::Validation(
                "launch input lineage paths must be non-empty and have no surrounding whitespace"
                    .to_string(),
            ));
        }
        if !paths.insert(input.input_path.as_str()) {
            return Err(StoreError::Validation(format!(
                "launch input lineage path {:?} is duplicated",
                input.input_path
            )));
        }
        let owner_count = usize::from(input.source_execution_output_id.is_some())
            + usize::from(input.artifact_id.is_some())
            + usize::from(input.upload_id.is_some());
        if owner_count != 1 {
            return Err(StoreError::Validation(format!(
                "launch input lineage {:?} must have exactly one execution-output, artifact, or upload owner",
                input.input_path
            )));
        }
    }
    Ok(())
}

pub(crate) fn validate_prepared_run_launch_command(
    lab_id: Uuid,
    principal_user_id: Uuid,
    command: &PreparedRunLaunchCommand,
) -> Result<(), StoreError> {
    validate_launch_identity(&PreparedRunLaunchIdentity {
        lab_id,
        principal_user_id,
        idempotency_key: command.idempotency_key.clone(),
        request_digest: command.request_digest.clone(),
        action_match: command.action_match.clone(),
        mcp_repl: command.mcp_repl.clone(),
    })?;
    validate_input_lineage(&command.input_lineage)
}

async fn lock_launch_identity_tx(
    tx: &mut Transaction<'_, Postgres>,
    command_scope: &str,
    idempotency_key: &str,
) -> Result<(), StoreError> {
    let scope = format!("launch_run:{command_scope}:{idempotency_key}");
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        scope,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Read only the immutable attempt ownership needed to choose the launch
/// ledger scope. Authority and liveness are deliberately revalidated after
/// the ledger lock so launch replay preserves the canonical
/// launch-ledger -> Run lock order used by deletion.
async fn observe_action_launch_scope_tx(
    tx: &mut Transaction<'_, Postgres>,
    action_match: Option<&ActionAttemptMatch>,
) -> Result<Option<ObservedActionLaunchScope>, StoreError> {
    let Some(action_match) = action_match else {
        return Ok(None);
    };
    sqlx::query_as!(
        ObservedActionLaunchScope,
        r#"
        SELECT run_id,
               node_id
        FROM execution_attempts
        WHERE id = $1
        "#,
        action_match.identity.execution_attempt_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| {
        StoreError::Forbidden("Action attempt capability is no longer current".to_string())
    })
    .map(Some)
}

async fn lock_launch_parent_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    principal_user_id: Uuid,
    action_match: Option<&ActionAttemptMatch>,
) -> Result<Option<(AttemptProjectionRow, LaunchParentRunRow)>, StoreError> {
    let Some(action_match) = action_match else {
        return Ok(None);
    };
    let Some(attempt) = action_fence::lock_current_action_attempt_tx(tx, action_match).await?
    else {
        return Err(StoreError::Forbidden(
            "Action attempt capability is no longer current".to_string(),
        ));
    };
    let parent = sqlx::query_as!(
        LaunchParentRunRow,
        r#"
        SELECT lab_id,
               principal_user_id
        FROM runs
        WHERE id = $1
        "#,
        attempt.run_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: attempt.run_id,
    })?;
    if parent.lab_id != lab_id || parent.principal_user_id != Some(principal_user_id) {
        return Err(StoreError::Forbidden(
            "Action launch authority does not match the parent Run".to_string(),
        ));
    }
    Ok(Some((attempt, parent)))
}

fn require_observed_action_scope(
    observed: Option<&ObservedActionLaunchScope>,
    parent: Option<&(AttemptProjectionRow, LaunchParentRunRow)>,
) -> Result<(), StoreError> {
    match (observed, parent) {
        (None, None) => Ok(()),
        (Some(observed), Some((attempt, _)))
            if observed.run_id == attempt.run_id && observed.node_id == attempt.node_id =>
        {
            Ok(())
        }
        (Some(_), Some(_)) => Err(StoreError::Forbidden(
            "Action launch scope changed during admission".to_string(),
        )),
        _ => Err(StoreError::Internal(
            "launch action scope and locked parent disagree".to_string(),
        )),
    }
}

async fn launch_ledger_tx(
    tx: &mut Transaction<'_, Postgres>,
    idempotency_key: &str,
    command_scope: &str,
) -> Result<Option<LaunchLedgerRow>, StoreError> {
    sqlx::query_as!(
        LaunchLedgerRow,
        r#"
        SELECT request_digest,
               run_id,
               result
        FROM core_control_idempotency_keys
        WHERE command_kind = 'launch_run'
          AND request_id = $1
          AND command_scope = $2
        FOR UPDATE
        "#,
        idempotency_key,
        command_scope,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(Into::into)
}

fn replay_launch(
    identity: &PreparedRunLaunchIdentity,
    row: LaunchLedgerRow,
) -> Result<PreparedRunLaunchReplay, StoreError> {
    if row.request_digest.as_deref() != Some(identity.request_digest.as_str()) {
        return Err(StoreError::coded_conflict(
            StoreConflictKind::IdempotencyConflict,
        ));
    }
    let result: LaunchLedgerResult = serde_json::from_value(row.result).map_err(|error| {
        StoreError::Conflict(format!(
            "launch idempotency ledger has an invalid result: {error}"
        ))
    })?;
    if result.deleted {
        return Err(StoreError::coded_conflict(
            StoreConflictKind::RunLaunchDeleted,
        ));
    }
    let run_id = row.run_id.ok_or_else(|| {
        StoreError::Conflict("live launch idempotency ledger has no Run identity".to_string())
    })?;
    if result.run_id != run_id {
        return Err(StoreError::Conflict(
            "launch idempotency ledger result does not match its Run identity".to_string(),
        ));
    }
    if let Some(fence) = result.root_selection_fence {
        fence.validate().map_err(|error| {
            StoreError::Conflict(format!(
                "launch idempotency ledger has an invalid selection fence: {error}"
            ))
        })?;
    }
    Ok(PreparedRunLaunchReplay {
        run_id,
        root_selection_fence: result.root_selection_fence,
    })
}

/// Preserve only the public launch identity before its Run row is deleted.
/// Every other Run-bound command receipt is owned by the Run FK and cascades.
pub(crate) async fn tombstone_deleted_run_launches_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<(), StoreError> {
    let rows = sqlx::query!(
        r#"
        SELECT request_id, command_scope, result
        FROM core_control_idempotency_keys
        WHERE command_kind = 'launch_run' AND run_id = $1
        ORDER BY request_id, command_scope
        FOR UPDATE
        "#,
        run_id,
    )
    .fetch_all(&mut **tx)
    .await?;
    for row in rows {
        let mut result: LaunchLedgerResult =
            serde_json::from_value(row.result).map_err(|error| {
                StoreError::Conflict(format!(
                    "launch idempotency result cannot be tombstoned: {error}"
                ))
            })?;
        if result.run_id != run_id {
            return Err(StoreError::Conflict(
                "launch idempotency result does not own the deleted Run".to_string(),
            ));
        }
        result.deleted = true;
        let encoded = serde_json::to_value(&result).map_err(|error| {
            StoreError::Internal(format!("launch tombstone serialization failed: {error}"))
        })?;
        let updated = sqlx::query!(
            r#"
            UPDATE core_control_idempotency_keys
            SET run_id = NULL, result = $4
            WHERE request_id = $1
              AND command_kind = 'launch_run'
              AND command_scope = $2
              AND run_id = $3
            "#,
            row.request_id,
            row.command_scope,
            run_id,
            encoded,
        )
        .execute(&mut **tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(StoreError::Conflict(
                "launch idempotency ownership changed during Run deletion".to_string(),
            ));
        }
    }
    Ok(())
}

/// Remove launch identities when their entire containing Lab scope is being
/// destroyed. Unlike ordinary Run deletion, no launch identity can remain
/// addressable after the Lab and principal disappear.
pub(crate) async fn delete_scoped_lab_launches_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_ids: &[Uuid],
) -> Result<(), StoreError> {
    if lab_ids.is_empty() {
        return Ok(());
    }
    let rows = sqlx::query!(
        r#"
        SELECT request_id, command_scope
        FROM core_control_idempotency_keys
        WHERE command_kind = 'launch_run'
          AND lab_id = ANY($1)
        ORDER BY request_id, command_scope
        FOR UPDATE
        "#,
        lab_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    for row in rows {
        sqlx::query!(
            r#"
            DELETE FROM core_control_idempotency_keys
            WHERE request_id = $1
              AND command_kind = 'launch_run'
              AND command_scope = $2
            "#,
            row.request_id,
            row.command_scope,
        )
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

async fn enforce_replay_owner_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    parent_attempt: Option<&AttemptProjectionRow>,
) -> Result<(), StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT parent_run_id,
               parent_node_id,
               parent_execution_attempt_id
        FROM runs
        WHERE id = $1
        FOR KEY SHARE
        "#,
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    match parent_attempt {
        None => {
            if row.parent_run_id.is_some()
                || row.parent_node_id.is_some()
                || row.parent_execution_attempt_id.is_some()
            {
                return Err(StoreError::Forbidden(
                    "launch idempotency identity belongs to an action-owned child Run".to_string(),
                ));
            }
        }
        Some(parent_attempt) => {
            if row.parent_run_id != Some(parent_attempt.run_id)
                || row.parent_node_id.as_deref() != Some(parent_attempt.node_id.as_str())
                || row.parent_execution_attempt_id.is_none()
            {
                return Err(StoreError::Forbidden(
                    "launch idempotency identity is not owned by this action Run node".to_string(),
                ));
            }
        }
    }
    Ok(())
}

async fn enforce_child_limit_tx(
    tx: &mut Transaction<'_, Postgres>,
    parent: &AttemptProjectionRow,
) -> Result<(), StoreError> {
    let count = sqlx::query_scalar!(
        r#"
        SELECT COUNT(*) AS "count!"
        FROM runs
        WHERE parent_run_id = $1
          AND parent_node_id = $2
        "#,
        parent.run_id,
        &parent.node_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    if count >= MAX_CHILD_RUNS_PER_PARENT_NODE {
        return Err(StoreError::LimitExceeded {
            resource: "child Runs",
            scope: "parent Run node",
            limit: MAX_CHILD_RUNS_PER_PARENT_NODE,
        });
    }
    Ok(())
}

async fn enforce_child_ancestry_depth_tx(
    tx: &mut Transaction<'_, Postgres>,
    parent_run_id: Uuid,
) -> Result<(), StoreError> {
    let ancestry = sqlx::query!(
        r#"
        WITH RECURSIVE ancestry AS (
            SELECT id,
                   parent_run_id,
                   0::bigint AS depth,
                   ARRAY[id]::uuid[] AS path
            FROM runs
            WHERE id = $1

            UNION ALL

            SELECT parent.id,
                   parent.parent_run_id,
                   ancestry.depth + 1,
                   ancestry.path || parent.id
            FROM ancestry
            JOIN runs parent ON parent.id = ancestry.parent_run_id
            WHERE ancestry.depth < $2::bigint
              AND NOT parent.id = ANY(ancestry.path)
        )
        SELECT COALESCE(MAX(depth), 0)::bigint AS "depth!",
               COALESCE(BOOL_OR(parent_run_id = ANY(path)), false) AS "cycle!",
               COALESCE(
                   BOOL_OR(
                       parent_run_id IS NOT NULL
                       AND NOT EXISTS (
                           SELECT 1
                           FROM runs parent
                           WHERE parent.id = ancestry.parent_run_id
                       )
                   ),
                   false
               ) AS "broken!",
               COALESCE(
                   BOOL_OR(depth >= $2::bigint AND parent_run_id IS NOT NULL),
                   false
               ) AS "truncated!"
        FROM ancestry
        "#,
        parent_run_id,
        MAX_CHILD_RUN_ANCESTRY_DEPTH,
    )
    .fetch_one(&mut **tx)
    .await?;
    if ancestry.cycle || ancestry.broken {
        return Err(StoreError::coded_conflict(
            StoreConflictKind::ChildRunAncestryInvalid,
        ));
    }
    if ancestry.truncated || ancestry.depth >= MAX_CHILD_RUN_ANCESTRY_DEPTH {
        return Err(StoreError::LimitExceeded {
            resource: "child Run ancestry depth",
            scope: "launch chain",
            limit: MAX_CHILD_RUN_ANCESTRY_DEPTH,
        });
    }
    Ok(())
}

async fn decide_launch_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &super::authorization::AuthorizationService,
    identity: &PreparedRunLaunchIdentity,
) -> Result<PreparedRunLaunchDecision, StoreError> {
    let observed_action_scope =
        observe_action_launch_scope_tx(tx, identity.action_match.as_ref()).await?;
    if let Some(scope) = identity.mcp_repl.as_ref() {
        scope.require_lab(identity.lab_id)?;
        if scope.user_id != identity.principal_user_id {
            return Err(StoreError::Forbidden(
                "MCP grant does not match launch principal".into(),
            ));
        }
        scope.lock_tx(tx).await?;
    }
    let command_scope = match (observed_action_scope.as_ref(), identity.mcp_repl.as_ref()) {
        (Some(scope), _) => action_launch_command_scope(scope.run_id, &scope.node_id),
        (None, Some(scope)) => mcp_repl_launch_command_scope(identity.lab_id, scope),
        (None, None) => human_launch_command_scope(identity.lab_id, identity.principal_user_id),
    };

    // Deletion tombstones a launch ledger before taking any Run lock. Replay
    // and first admission must retain that order; the unlocked observation
    // above chooses the scope but grants no authority.
    lock_launch_identity_tx(tx, &command_scope, &identity.idempotency_key).await?;
    if let Some(row) = launch_ledger_tx(tx, &identity.idempotency_key, &command_scope).await? {
        let parent = lock_launch_parent_tx(
            tx,
            identity.lab_id,
            identity.principal_user_id,
            identity.action_match.as_ref(),
        )
        .await?;
        require_observed_action_scope(observed_action_scope.as_ref(), parent.as_ref())?;
        let replay = replay_launch(identity, row)?;
        enforce_replay_owner_tx(
            tx,
            replay.run_id,
            parent.as_ref().map(|(attempt, _)| attempt),
        )
        .await?;
        return Ok(PreparedRunLaunchDecision::Replay { replay });
    }

    // A human replay intentionally resolves its immutable ledger before
    // consulting mutable membership rows. A first human admission takes the
    // canonical outer-scope locks before any subsequent resource lock.
    super::lab_access::lock_user_principal_tx(tx, identity.principal_user_id).await?;
    if observed_action_scope.is_none() {
        super::lab_access::require_lab_access_tx(
            tx,
            authorization,
            identity.lab_id,
            identity.principal_user_id,
            athena_core_control::LabAction::CreateRuns,
        )
        .await?;
    } else {
        super::lab_access::lock_lab_scope_tx(tx, identity.lab_id).await?;
    }

    let parent = lock_launch_parent_tx(
        tx,
        identity.lab_id,
        identity.principal_user_id,
        identity.action_match.as_ref(),
    )
    .await?;
    require_observed_action_scope(observed_action_scope.as_ref(), parent.as_ref())?;
    if let Some((attempt, _)) = parent {
        enforce_child_limit_tx(tx, &attempt).await?;
        enforce_child_ancestry_depth_tx(tx, attempt.run_id).await?;
        return Ok(PreparedRunLaunchDecision::Create {
            parent: Some(PreparedRunLaunchParent {
                run_id: attempt.run_id,
                node_id: attempt.node_id,
                creating_attempt_id: attempt.execution_attempt_id,
            }),
        });
    }
    Ok(PreparedRunLaunchDecision::Create { parent: None })
}

pub(crate) async fn admit_prepared_run_launch_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &super::authorization::AuthorizationService,
    lab_id: Uuid,
    principal_user_id: Uuid,
    command: &PreparedRunLaunchCommand,
) -> Result<PreparedRunLaunchDecision, StoreError> {
    validate_prepared_run_launch_command(lab_id, principal_user_id, command)?;
    decide_launch_tx(
        tx,
        authorization,
        &PreparedRunLaunchIdentity {
            lab_id,
            principal_user_id,
            idempotency_key: command.idempotency_key.clone(),
            request_digest: command.request_digest.clone(),
            action_match: command.action_match.clone(),
            mcp_repl: command.mcp_repl.clone(),
        },
    )
    .await
}

pub(super) async fn preflight_prepared_run_launch(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    identity: PreparedRunLaunchIdentity,
) -> Result<Option<PreparedRunLaunchReplay>, StoreError> {
    validate_launch_identity(&identity)?;
    let mut tx = pool.begin().await?;
    let decision = decide_launch_tx(&mut tx, authorization, &identity).await?;
    let replay = match decision {
        PreparedRunLaunchDecision::Replay { replay } => Some(replay),
        PreparedRunLaunchDecision::Create { .. } => None,
    };
    tx.commit().await?;
    Ok(replay)
}

async fn validate_source_output_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &super::authorization::AuthorizationService,
    child_lab_id: Uuid,
    parent: Option<&PreparedRunLaunchParent>,
    output_id: Uuid,
) -> Result<(), StoreError> {
    super::execution_inputs::authorize_output_input_tx(
        tx,
        child_lab_id,
        authorization,
        parent.map(|parent| parent.run_id),
        output_id,
    )
    .await
}

async fn validate_source_artifact_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &super::authorization::AuthorizationService,
    child_lab_id: Uuid,
    parent: Option<&PreparedRunLaunchParent>,
    input: &RunInputLineageCreate,
    artifact_id: Uuid,
) -> Result<(), StoreError> {
    let row = sqlx::query!(
        "SELECT lab_id FROM artifacts WHERE id = $1 FOR KEY SHARE",
        artifact_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Artifact",
        id: artifact_id,
    })?;
    if row.lab_id != child_lab_id {
        return Err(StoreError::Forbidden(format!(
            "launch input {:?} artifact is unavailable to this lab",
            input.input_path
        )));
    }
    let Some(parent) = parent else {
        return Ok(());
    };
    super::lab_access::require_action_run_read_access_tx(
        tx,
        authorization,
        parent.run_id,
        row.lab_id,
        super::lab_access::LabReadAction::Artifacts,
    )
    .await?;
    Ok(())
}

pub(crate) async fn validate_and_insert_run_input_lineage_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &super::authorization::AuthorizationService,
    child_run_id: Uuid,
    child_lab_id: Uuid,
    parent: Option<&PreparedRunLaunchParent>,
    inputs: &[RunInputLineageCreate],
) -> Result<(), StoreError> {
    validate_input_lineage(inputs)?;
    super::run_locking::lock_run_storage_tx(tx, child_run_id).await?;
    for input in inputs {
        if let Some(output_id) = input.source_execution_output_id {
            validate_source_output_tx(tx, authorization, child_lab_id, parent, output_id).await?;
        }
        if let Some(artifact_id) = input.artifact_id {
            validate_source_artifact_tx(
                tx,
                authorization,
                child_lab_id,
                parent,
                input,
                artifact_id,
            )
            .await?;
        }
        if let Some(upload_id) = input.upload_id {
            use super::artifacts_write::{self, ArtifactUploadOwner, ManagedArtifactUpload};
            let owner = if let Some(parent) = parent {
                ArtifactUploadOwner::Attempt(parent.creating_attempt_id)
            } else {
                let user_id = sqlx::query_scalar!(
                    "SELECT principal_user_id FROM runs WHERE id = $1",
                    child_run_id
                )
                .fetch_one(&mut **tx)
                .await?
                .ok_or_else(|| StoreError::Forbidden("Run principal is unavailable".into()))?;
                ArtifactUploadOwner::User(user_id)
            };
            let upload = artifacts_write::observe_upload_session_tx(tx, upload_id, owner)
                .await?
                .ok_or(StoreError::NotFound {
                    entity: "ArtifactUpload",
                    id: upload_id,
                })?;
            let guard = artifacts_write::lock_managed_upload_for_consumption_tx(
                tx,
                ManagedArtifactUpload { upload_id, owner },
                child_lab_id,
                &upload.expected_content_hash,
                upload.expected_size_bytes,
            )
            .await?;
            artifacts_write::consume_managed_upload_reference_tx(tx, &guard).await?;
        }
        sqlx::query!(
            r#"
            INSERT INTO run_input_lineage (
                run_id,
                input_path,
                source_execution_output_id,
                artifact_id, upload_id
            )
            VALUES ($1, $2, $3, $4, $5)
            "#,
            child_run_id,
            &input.input_path,
            input.source_execution_output_id,
            input.artifact_id,
            input.upload_id,
        )
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

async fn recorded_launch_command_scope_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    principal_user_id: Uuid,
    command: &PreparedRunLaunchCommand,
    run_id: Uuid,
) -> Result<String, StoreError> {
    let owner = sqlx::query_as!(
        RecordedLaunchOwnerRow,
        r#"
        SELECT lab_id,
               principal_user_id,
               parent_run_id,
               parent_node_id,
               parent_execution_attempt_id
        FROM runs
        WHERE id = $1
        FOR KEY SHARE
        "#,
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    if owner.lab_id != lab_id || owner.principal_user_id != Some(principal_user_id) {
        return Err(StoreError::Conflict(
            "launch ledger owner does not match its Run authority".to_string(),
        ));
    }

    match command.action_match.as_ref() {
        None => {
            if owner.parent_run_id.is_some()
                || owner.parent_node_id.is_some()
                || owner.parent_execution_attempt_id.is_some()
            {
                return Err(StoreError::Conflict(
                    "human launch ledger cannot own an action child Run".to_string(),
                ));
            }
            if let Some(scope) = command.mcp_repl.as_ref() {
                Ok(mcp_repl_launch_command_scope(lab_id, scope))
            } else {
                Ok(human_launch_command_scope(lab_id, principal_user_id))
            }
        }
        Some(action_match) => {
            let (Some(parent_run_id), Some(parent_node_id), Some(creating_attempt_id)) = (
                owner.parent_run_id,
                owner.parent_node_id,
                owner.parent_execution_attempt_id,
            ) else {
                return Err(StoreError::Conflict(
                    "action launch ledger requires complete child Run provenance".to_string(),
                ));
            };
            if creating_attempt_id != action_match.identity.execution_attempt_id {
                return Err(StoreError::Conflict(
                    "action launch ledger does not match the creating attempt".to_string(),
                ));
            }
            Ok(action_launch_command_scope(parent_run_id, &parent_node_id))
        }
    }
}

pub(crate) async fn record_prepared_run_launch_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    principal_user_id: Uuid,
    command: &PreparedRunLaunchCommand,
    run_id: Uuid,
    root_selection_fence: Option<RunAttachmentSelectionFence>,
) -> Result<(), StoreError> {
    let command_scope =
        recorded_launch_command_scope_tx(tx, lab_id, principal_user_id, command, run_id).await?;
    let result = serde_json::to_value(&LaunchLedgerResult {
        run_id,
        deleted: false,
        root_selection_fence,
    })
    .map_err(|error| {
        StoreError::Internal(format!(
            "launch idempotency result serialization failed: {error}"
        ))
    })?;
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys (
            request_id,
            command_kind,
            command_scope,
            lab_id,
            principal_user_id,
            request_digest,
            run_id,
            result,
            created_at
        )
        VALUES ($1, 'launch_run', $2, $3, $4, $5, $6, $7, $8)
        "#,
        &command.idempotency_key,
        command_scope,
        lab_id,
        principal_user_id,
        &command.request_digest,
        run_id,
        result,
        Utc::now(),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}
