use super::*;
use athena_core_control::RunLaunchSource;
use sha2::{Digest, Sha256};

pub(crate) fn uuid_from_json_value(value: &serde_json::Value) -> Option<Uuid> {
    value.as_str().and_then(|raw| Uuid::parse_str(raw).ok())
}

fn validate_launch_source(source: &RunLaunchSource) -> Result<(), StoreError> {
    source
        .validate()
        .map_err(|error| StoreError::Validation(error.to_string()))
}

fn launch_source_json(source: &RunLaunchSource) -> Result<serde_json::Value, StoreError> {
    validate_launch_source(source)?;
    serde_json::to_value(source)
        .map_err(|error| StoreError::Validation(format!("invalid launch source: {error}")))
}

pub(crate) fn parse_launch_source(value: serde_json::Value) -> Result<RunLaunchSource, StoreError> {
    let source = serde_json::from_value::<RunLaunchSource>(value).map_err(|error| {
        StoreError::Conflict(format!("persisted launch source is invalid: {error}"))
    })?;
    source.validate().map_err(|error| {
        StoreError::Conflict(format!("persisted launch source is invalid: {error}"))
    })?;
    Ok(source)
}

fn launch_source_scope(source: &RunLaunchSource) -> Result<String, StoreError> {
    let encoded = serde_json::to_vec(source)
        .map_err(|error| StoreError::Validation(format!("invalid launch source: {error}")))?;
    Ok(format!("{:x}", Sha256::digest(encoded)))
}

#[cfg(test)]
mod launch_source_scope_tests {
    use athena_core_control::PublishedRefSelector;

    use super::*;

    #[test]
    fn durable_launch_scope_keeps_the_typed_source_serialization() {
        let source = RunLaunchSource::PublishedRef {
            repo_id: "github.com/acme/repo".to_string(),
            repo_url: "https://github.com/acme/repo.git".to_string(),
            requested_ref: PublishedRefSelector::Branch {
                branch_name: "main".to_string(),
            },
            commit_sha: "abc123".to_string(),
        };
        let encoded = br#"{"kind":"published_ref","repo_id":"github.com/acme/repo","repo_url":"https://github.com/acme/repo.git","requested_ref":{"kind":"branch","branch_name":"main"},"commit_sha":"abc123"}"#;
        assert_eq!(
            launch_source_scope(&source).expect("launch source scope"),
            format!("{:x}", Sha256::digest(encoded))
        );
    }
}

pub(crate) fn validate_compiled_plan_source(
    source: &RunLaunchSource,
    compiled_plan: &ExecutableWorkflow,
) -> Result<(), StoreError> {
    source
        .require_runnable()
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    compiled_plan.validate().map_err(StoreError::Validation)?;
    let repo_id = &compiled_plan.root_code_ref.repo_url;
    let commit_sha = compiled_plan.root_code_ref.commit_sha.as_str();
    if repo_id != source.repo_id() || Some(commit_sha) != source.commit_sha() {
        return Err(StoreError::Conflict(
            "compiled plan root_code_ref does not match the immutable run source".to_string(),
        ));
    }
    Ok(())
}

/// A prepared run and its initial execution ledger are one durable command.
/// The compiled payload owns the executable node set; callers may project the
/// attempt fields, but cannot omit, add, duplicate, or reshape a static node.
fn validate_initial_ledger(
    compiled_plan: &ExecutableWorkflow,
    initial_attempts: &[InitialAttemptSpec],
) -> Result<(), StoreError> {
    let execution = &compiled_plan.execution;
    let planned_node_ids = execution.keys().cloned().collect::<BTreeSet<_>>();
    let mut attempt_node_ids = BTreeSet::new();

    for spec in initial_attempts {
        athena_core_control::validate_materialized_attempt_ancestry(
            &spec.materialized_node,
            &format!("Initial execution ledger node '{}'", spec.node_id),
        )
        .map_err(StoreError::Validation)?;
        if !attempt_node_ids.insert(spec.node_id.clone()) {
            return Err(StoreError::Validation(format!(
                "initial execution ledger contains duplicate node {}",
                spec.node_id
            )));
        }
        if spec.status != AttemptStatus::Pending
            || spec.parent_node_id.is_some()
            || spec.parent_attempt_id.is_some()
            || spec.resolution != "executed"
        {
            return Err(StoreError::Validation(format!(
                "initial execution ledger node {} has noncanonical lifecycle fields",
                spec.node_id
            )));
        }
        let executable = execution.get(&spec.node_id).ok_or_else(|| {
            StoreError::Validation(format!(
                "initial execution ledger contains node {} outside the compiled plan",
                spec.node_id
            ))
        })?;
        if &spec.materialized_node != executable {
            return Err(StoreError::Validation(format!(
                "initial execution ledger node {} does not match its compiled executable",
                spec.node_id
            )));
        }
    }

    if attempt_node_ids != planned_node_ids {
        let missing = planned_node_ids
            .difference(&attempt_node_ids)
            .cloned()
            .collect::<Vec<_>>();
        let extra = attempt_node_ids
            .difference(&planned_node_ids)
            .cloned()
            .collect::<Vec<_>>();
        return Err(StoreError::Validation(format!(
            "initial execution ledger must exactly match the compiled plan (missing: {missing:?}, extra: {extra:?})"
        )));
    }
    Ok(())
}

fn validate_prepared_run_initial_ledger(run: &PreparedRunCreate) -> Result<(), StoreError> {
    validate_launch_source(&run.launch_source)?;
    validate_compiled_plan_source(&run.launch_source, &run.compiled_plan)?;
    validate_initial_ledger(&run.compiled_plan, &run.initial_attempts)
}

pub(crate) async fn next_run_number_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
) -> Result<i32, StoreError> {
    let next_number = sqlx::query_scalar!(
        r#"
        INSERT INTO lab_run_number_allocators (lab_id, next_run_number)
        VALUES ($1, 2)
        ON CONFLICT (lab_id)
        DO UPDATE SET next_run_number = lab_run_number_allocators.next_run_number + 1
        RETURNING next_run_number - 1 AS "next_run_number!"
        "#,
        lab_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    Ok(next_number)
}

pub(crate) async fn resolve_experiment_id_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    experiment_id: Option<Uuid>,
    name: Option<&str>,
    created_by: Option<Uuid>,
    run_number: i32,
) -> Result<Uuid, StoreError> {
    if let Some(experiment_id) = experiment_id {
        let experiment_lab_id: Option<Uuid> = sqlx::query_scalar!(
            "SELECT lab_id FROM experiments WHERE id = $1",
            experiment_id
        )
        .fetch_optional(&mut **tx)
        .await?;
        let Some(experiment_lab_id) = experiment_lab_id else {
            return Err(StoreError::NotFound {
                entity: "Experiment",
                id: experiment_id,
            });
        };
        if experiment_lab_id != lab_id {
            return Err(StoreError::Conflict(
                "experiment does not belong to this lab".to_string(),
            ));
        }
        return Ok(experiment_id);
    }

    let experiment_id = Uuid::new_v4();
    let experiment_name = name
        .filter(|value| !value.trim().is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| format!("Run {run_number}"));
    sqlx::query!(
        r#"
        INSERT INTO experiments (id, lab_id, name, status, plan, created_by)
        VALUES ($1, $2, $3, 'active', $4, $5)
        "#,
        experiment_id,
        lab_id,
        experiment_name,
        serde_json::json!({}),
        created_by,
    )
    .execute(&mut **tx)
    .await?;
    Ok(experiment_id)
}

pub(crate) async fn insert_prepared_run_gate_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    created_by: Option<Uuid>,
    gate: PreparedRunGate,
) -> Result<(), StoreError> {
    super::gates::insert_profile_gate_tx(tx, run_id, created_by, gate).await
}

async fn insert_run_event_state_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query!("INSERT INTO run_event_heads (run_id) VALUES ($1)", run_id,)
        .execute(&mut **tx)
        .await?;
    sqlx::query!("INSERT INTO run_policy_state (run_id) VALUES ($1)", run_id)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub(crate) async fn update_run_status_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    current_status: RunStatus,
    new_status: RunStatus,
    failure: Option<&Failure>,
) -> Result<RunStatus, StoreError> {
    let failure = match (new_status, failure) {
        (RunStatus::Failed, Some(failure)) | (RunStatus::Killed, Some(failure)) => {
            failure.validate().map_err(|error| {
                StoreError::Validation(format!("invalid terminal Run failure: {error}"))
            })?;
            Some(failure.clone())
        }
        (RunStatus::Failed, None) => {
            return Err(StoreError::Validation(
                "a failed Run requires one canonical failure".to_string(),
            ));
        }
        (RunStatus::Killed, None) => Some(Failure::known(
            FailureKind::Internal,
            "run_killed",
            "Run was killed",
        )),
        (_, Some(_)) => {
            return Err(StoreError::Validation(format!(
                "Run status {new_status:?} cannot carry a failure"
            )));
        }
        (_, None) => None,
    };
    let event_message = run_status_transition_summary(current_status, new_status);
    if new_status == RunStatus::Paused {
        persist_pause_tx(
            tx,
            run_id,
            PauseSource::Request {
                message: event_message,
                input_schema: None,
            },
        )
        .await?;
        return Ok(new_status);
    }
    let failure_json = failure
        .as_ref()
        .map(serde_json::to_value)
        .transpose()
        .map_err(|error| StoreError::Internal(format!("failure serialization failed: {error}")))?;

    if new_status == RunStatus::Running {
        lock_running_run_principal_tx(tx, run_id).await?;
    }
    if new_status.is_terminal() {
        sqlx::query_scalar!(
            r#"SELECT id AS "id!" FROM runs WHERE id = $1 FOR UPDATE"#,
            run_id,
        )
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        })?;
        if matches!(new_status, RunStatus::Failed | RunStatus::Killed) {
            let attempts = list_cancelable_attempts_tx(tx, run_id, &[]).await?;
            let reason = failure
                .as_ref()
                .map(|failure| failure.message.as_str())
                .unwrap_or("Parent Run terminated");
            run_kill::cancel_terminal_run_attempts_tx(tx, &attempts, new_status, reason).await?;
        }
        runtime_calls::finalize_runtime_calls_for_terminal_run_tx(tx, run_id, new_status).await?;
    }

    let now = Utc::now();
    let updated_row = {
        let row = sqlx::query!(
            r#"
            UPDATE runs
            SET status = $2::text,
                pause_review_id = NULL,
                started_at = CASE
                    WHEN $2::text = 'running' AND started_at IS NULL THEN $3
                    ELSE started_at
                END,
                completed_at = CASE
                    WHEN $2::text IN ('succeeded', 'failed', 'killed') THEN $3
                    ELSE completed_at
                END,
                failure = $4,
                held_nodes = CASE
                    WHEN $2::text IN ('succeeded', 'failed', 'killed') THEN NULL
                    ELSE held_nodes
                END,
                pause_gate = CASE
                    WHEN $2::text IN ('running', 'succeeded', 'failed', 'killed') THEN NULL
                    ELSE pause_gate
                END
            WHERE id = $1
            RETURNING held_nodes, pause_gate
            "#,
            run_id,
            run_status_wire(new_status),
            now,
            failure_json,
        )
        .fetch_one(&mut **tx)
        .await?;
        row
    };

    let event = run_status_event_payload(
        new_status,
        event_message,
        updated_row.held_nodes,
        updated_row.pause_gate,
    );
    insert_event_tx(tx, run_id, "run_status", Some("run_status"), None, event).await?;
    Ok(new_status)
}

async fn lock_running_run_principal_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<(), StoreError> {
    let principal_user_id: Option<Option<Uuid>> = sqlx::query_scalar!(
        "SELECT principal_user_id AS \"principal_user_id?\" FROM runs WHERE id = $1",
        run_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    match principal_user_id {
        None => Err(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        }),
        Some(None) => Err(StoreError::Conflict(format!(
            "run {run_id} has no live runtime principal"
        ))),
        Some(Some(_)) => Ok(()),
    }
}

pub(crate) fn string_array_json(values: Vec<String>) -> serde_json::Value {
    serde_json::Value::Array(values.into_iter().map(serde_json::Value::String).collect())
}

pub(crate) fn execution_backend_array_json(values: Vec<ExecutionBackend>) -> serde_json::Value {
    serde_json::to_value(values).expect("execution backends serialize")
}

pub(crate) fn optional_execution_backend_array_json(
    values: Vec<ExecutionBackend>,
) -> Option<serde_json::Value> {
    if values.is_empty() {
        None
    } else {
        Some(execution_backend_array_json(values))
    }
}

pub(crate) fn execution_backend_array_from_json(
    value: Option<&serde_json::Value>,
) -> Result<Vec<ExecutionBackend>, StoreError> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    serde_json::from_value(value.clone()).map_err(|error| {
        StoreError::Conflict(format!("stored execution backend list is invalid: {error}"))
    })
}

pub(crate) fn nonnegative_count(count: i64) -> i64 {
    count.max(0)
}

pub(crate) fn count_to_u32(count: i64) -> u32 {
    u32::try_from(nonnegative_count(count)).unwrap_or(u32::MAX)
}

pub(crate) fn active_run_quota_status_values() -> Vec<String> {
    active_run_quota_statuses()
        .iter()
        .copied()
        .map(run_status_wire)
        .map(str::to_string)
        .collect()
}

pub(crate) async fn idempotent_replay(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_id: Uuid,
    digest: Option<&str>,
) -> Result<Option<RunStatus>, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT result, request_digest
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = 'transition_run_status'
          AND command_scope = $2
        FOR UPDATE
        "#,
        request_id,
        run_id.to_string(),
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else { return Ok(None) };
    if row.request_digest.as_deref() != digest {
        return Err(StoreError::coded_conflict(
            StoreConflictKind::IdempotencyConflict,
        ));
    }
    decode_receipt(&row.result).map(Some)
}

pub(crate) async fn record_idempotency(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_id: Uuid,
    digest: Option<&str>,
    status: RunStatus,
    created_at: DateTime<Utc>,
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys
          (request_id, command_kind, command_scope, run_id, result, created_at, request_digest)
        VALUES ($1, 'transition_run_status', $2, $3, $4, $5, $6)
        "#,
        request_id,
        run_id.to_string(),
        run_id,
        encode_receipt(&status)?,
        created_at,
        digest,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(crate) async fn idempotent_prepared_run_replay(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
) -> Result<Option<Uuid>, StoreError> {
    let row = sqlx::query_scalar!(
        r#"
        SELECT result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = 'create_prepared_run'
          AND command_scope = $2
        FOR UPDATE
        "#,
        request_id,
        command_scope,
    )
    .fetch_optional(&mut **tx)
    .await?;
    row.map(|result| decode_receipt(&result)).transpose()
}

pub(crate) async fn record_prepared_run_idempotency(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
    run_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys
          (request_id, command_kind, command_scope, run_id, result, created_at)
        VALUES ($1, 'create_prepared_run', $2, $3, $4, $5)
        "#,
        request_id,
        command_scope,
        run_id,
        encode_receipt(&run_id)?,
        Utc::now(),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn idempotent_preparing_run_replay(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
) -> Result<Option<Uuid>, StoreError> {
    let row = sqlx::query_scalar!(
        r#"
        SELECT result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = 'create_preparing_run'
          AND command_scope = $2
        FOR UPDATE
        "#,
        request_id,
        command_scope,
    )
    .fetch_optional(&mut **tx)
    .await?;
    row.map(|result| decode_receipt(&result)).transpose()
}

async fn record_preparing_run_idempotency(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
    run_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys
          (request_id, command_kind, command_scope, run_id, result, created_at)
        VALUES ($1, 'create_preparing_run', $2, $3, $4, $5)
        "#,
        request_id,
        command_scope,
        run_id,
        encode_receipt(&run_id)?,
        Utc::now(),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn idempotent_preparing_finalization_replay(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_id: Uuid,
) -> Result<bool, StoreError> {
    Ok(sqlx::query_scalar!(
        r#"
        SELECT result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = 'finalize_preparing_run'
          AND command_scope = $2
        FOR UPDATE
        "#,
        request_id,
        run_id.to_string(),
    )
    .fetch_optional(&mut **tx)
    .await?
    .is_some())
}

async fn record_preparing_finalization_idempotency(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys
          (request_id, command_kind, command_scope, run_id, result, created_at)
        VALUES ($1, 'finalize_preparing_run', $2, $3, '"running"'::jsonb, $4)
        "#,
        request_id,
        run_id.to_string(),
        run_id,
        Utc::now(),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(crate) async fn health(pool: &PgPool) -> Result<bool, StoreError> {
    let value: i64 = sqlx::query_scalar!("SELECT 1::bigint AS \"value!\"")
        .fetch_one(pool)
        .await?;
    Ok(value == 1)
}

async fn advisory_xact_lock(
    tx: &mut Transaction<'_, Postgres>,
    scope: &str,
) -> Result<(), StoreError> {
    // A stable text-derived key avoids process-local admission races while
    // keeping unrelated teams, users, and labs fully concurrent.
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        scope,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Validate the durable run source and, for a session launch, serialize
/// creation with session archival.
///
/// Authoring contexts are shared branch identities. `launch_session_id` is
/// shared provenance and `launch_transcript_id` is an optional exact private
/// wake target. Runtime authority is always the durable principal.
async fn validate_root_selection_fence_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    launch_source: &RunLaunchSource,
    principal_user_id: Uuid,
    launch_session_id: Option<Uuid>,
    root_selection_fence: Option<&RunAttachmentSelectionFence>,
) -> Result<(), StoreError> {
    let RunLaunchSource::Attachment {
        attachment_id,
        workspace_id,
        authoring_context_id,
        repo_id,
        repo_url,
        branch_name,
        ..
    } = launch_source
    else {
        if root_selection_fence.is_some() {
            return Err(StoreError::Validation(
                "published-ref runs must not include an attachment selection fence".to_string(),
            ));
        }
        return Ok(());
    };
    let session_id = launch_session_id.ok_or_else(|| {
        StoreError::Validation("attachment runs require launch_session_id".to_string())
    })?;
    let fence = root_selection_fence.ok_or_else(|| {
        StoreError::Validation(
            "attachment runs require a root attachment selection fence".to_string(),
        )
    })?;
    fence
        .validate()
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    if fence.attachment_id != *attachment_id
        || fence.selected_authoring_context_id != *authoring_context_id
    {
        return Err(StoreError::Validation(
            "root attachment selection fence does not match the launch source".to_string(),
        ));
    }

    let root_exists = sqlx::query_scalar!(
        "SELECT attachment.id \
         FROM session_attachments attachment \
         JOIN athena_sessions session ON session.id = attachment.session_id \
         JOIN workspaces workspace \
           ON workspace.id = attachment.workspace_id AND workspace.lab_id = session.lab_id \
         JOIN authoring_contexts context \
           ON context.id = $4 \
          AND context.workspace_id = attachment.workspace_id \
          AND context.lab_id = session.lab_id \
         WHERE attachment.id = $3 \
           AND attachment.session_id = $2 \
           AND attachment.user_id = $9 \
           AND attachment.workspace_id = $5 \
           AND session.lab_id = $1 \
           AND session.archived_at IS NULL \
           AND session.archive_operation_id IS NULL \
           AND context.repo_id = $6 \
           AND context.branch_name = $7 \
           AND COALESCE(context.repo_url, workspace.repo_url, context.repo_id) = $8 \
           AND attachment.selected_authoring_context_id = $4 \
           AND attachment.version = $10 \
         FOR SHARE OF attachment, session, workspace, context",
        lab_id,
        session_id,
        *attachment_id,
        *authoring_context_id,
        *workspace_id,
        repo_id,
        branch_name,
        repo_url,
        principal_user_id,
        fence.selection_version
    )
    .fetch_optional(&mut **tx)
    .await?;
    if root_exists.is_none() {
        return Err(StoreError::Conflict(
            "root attachment selection changed before run admission".to_string(),
        ));
    }
    Ok(())
}

async fn admit_run_launch_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    launch_source: &RunLaunchSource,
    principal_user_id: Uuid,
    launch_session_id: Option<Uuid>,
    launch_transcript_id: Option<Uuid>,
    root_selection_fence: Option<&RunAttachmentSelectionFence>,
) -> Result<(), StoreError> {
    validate_launch_source(launch_source)?;
    if launch_transcript_id.is_some() && launch_session_id.is_none() {
        return Err(StoreError::Validation(
            "launch_transcript_id requires launch_session_id".to_string(),
        ));
    }
    if let Some(session_id) = launch_session_id {
        let locked_session_id = sqlx::query_scalar!(
            "SELECT id FROM athena_sessions \
             WHERE id = $1 AND lab_id = $2 AND archived_at IS NULL \
               AND archive_operation_id IS NULL \
             FOR UPDATE",
            session_id,
            lab_id
        )
        .fetch_optional(&mut **tx)
        .await?;
        locked_session_id.map(|_| ()).ok_or(StoreError::NotFound {
            entity: "Session",
            id: session_id,
        })?;
        if let Some(transcript_id) = launch_transcript_id {
            let transcript_user_id = sqlx::query_scalar!(
                "SELECT transcript.user_id \
                 FROM session_transcripts transcript \
                 JOIN athena_sessions session ON session.id = transcript.session_id \
                 WHERE transcript.id = $1 AND transcript.session_id = $2 \
                   AND transcript.ended_at IS NULL \
                   AND transcript.lifecycle_generation = session.lifecycle_generation \
                 FOR SHARE OF transcript",
                transcript_id,
                session_id
            )
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "SessionTranscript",
                id: transcript_id,
            })?;
            if transcript_user_id != principal_user_id {
                return Err(StoreError::Conflict(
                    "launch transcript does not belong to the run principal".to_string(),
                ));
            }
        }
    }
    validate_root_selection_fence_tx(
        tx,
        lab_id,
        launch_source,
        principal_user_id,
        launch_session_id,
        root_selection_fence,
    )
    .await
}

async fn enforce_concurrent_run_admission_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    limit: i64,
) -> Result<(), StoreError> {
    if limit <= 0 {
        return Err(StoreError::Validation(
            "max_concurrent_runs_for_team must be positive".to_string(),
        ));
    }
    let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", lab_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Lab",
            id: lab_id,
        })?;
    advisory_xact_lock(tx, &format!("run-admission:{team_id}")).await?;

    let active_count = count_active_runs_for_quota_with(&mut **tx, team_id).await?;
    if active_count >= limit {
        return Err(StoreError::Forbidden(format!(
            "Concurrent run quota exceeded: maximum {limit} active runs"
        )));
    }
    Ok(())
}

async fn lock_human_run_admission_scope_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &super::authorization::AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<(), StoreError> {
    super::lab_access::lock_user_principal_tx(tx, user_id).await?;
    super::lab_access::require_lab_access_tx(
        tx,
        authorization,
        lab_id,
        user_id,
        athena_core_control::LabAction::CreateRuns,
    )
    .await?;
    Ok(())
}

pub(crate) async fn create_preparing_run(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    request_id: &str,
    run: PreparingRunCreate,
) -> Result<CreatePreparingRunOutcome, StoreError> {
    validate_launch_source(&run.launch_source)?;
    run.launch_source
        .require_preparing_attachment()
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    if let Some(command) = run.launch_command.as_ref() {
        public_run_launch::validate_prepared_run_launch_command(
            run.lab_id,
            run.principal_user_id,
            command,
        )?;
        if command.action_match.is_some() {
            return Err(StoreError::Validation(
                "preparing Run launch does not support action-scoped authority".to_string(),
            ));
        }
    }
    let source_scope = launch_source_scope(&run.launch_source)?;
    let command_scope = format!(
        "preparing_run:{}:{}:{}",
        run.lab_id, source_scope, run.workflow_key
    );
    let mut tx = pool.begin().await?;
    let launch_command = run.launch_command.clone();
    let replayed_run_id = if let Some(command) = launch_command.as_ref() {
        match public_run_launch::admit_prepared_run_launch_tx(
            &mut tx,
            authorization,
            run.lab_id,
            run.principal_user_id,
            command,
        )
        .await?
        {
            public_run_launch::PreparedRunLaunchDecision::Replay { replay } => {
                if replay.root_selection_fence != run.root_selection_fence {
                    return Err(StoreError::coded_conflict(
                        StoreConflictKind::IdempotencyConflict,
                    ));
                }
                Some(replay.run_id)
            }
            public_run_launch::PreparedRunLaunchDecision::Create { parent: None } => None,
            public_run_launch::PreparedRunLaunchDecision::Create { parent: Some(_) } => {
                return Err(StoreError::Validation(
                    "preparing Run launch cannot create an action-owned child".to_string(),
                ));
            }
        }
    } else {
        idempotent_preparing_run_replay(&mut tx, request_id, &command_scope).await?
    };
    if let Some(run_id) = replayed_run_id {
        let run_number = sqlx::query_scalar!("SELECT run_number FROM runs WHERE id = $1", run_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Run",
                id: run_id,
            })?;
        tx.commit().await?;
        return Ok(CreatePreparingRunOutcome {
            run_id,
            run_number,
            idempotent_replay: true,
            notification: None,
        });
    }

    if launch_command.is_none() {
        lock_human_run_admission_scope_tx(
            &mut tx,
            authorization,
            run.lab_id,
            run.principal_user_id,
        )
        .await?;
    }
    admit_run_launch_tx(
        &mut tx,
        run.lab_id,
        &run.launch_source,
        run.principal_user_id,
        run.launch_session_id,
        run.launch_transcript_id,
        run.root_selection_fence.as_ref(),
    )
    .await?;
    let wake_transcript_seed = resolve_run_wake_transcript_seed_tx(
        &mut tx,
        run.launch_session_id,
        run.launch_transcript_id,
        run.principal_user_id,
        gates_need_lazy_wake_seed(&run.gates),
        run.wake_transcript_seed.as_ref(),
    )
    .await?;
    enforce_concurrent_run_admission_tx(
        &mut tx,
        run.lab_id,
        run.admission.max_concurrent_runs_for_team,
    )
    .await?;
    advisory_xact_lock(&mut tx, &format!("run-number:{}", run.lab_id)).await?;
    let run_number = next_run_number_tx(&mut tx, run.lab_id).await?;
    let experiment_id = resolve_experiment_id_tx(
        &mut tx,
        run.lab_id,
        run.experiment_id,
        run.name.as_deref(),
        Some(run.principal_user_id),
        run_number,
    )
    .await?;
    let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", run.lab_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Lab",
            id: run.lab_id,
        })?;
    let usage = super::storage_usage::lock_team_storage_usage_tx(&mut tx, team_id).await?;
    super::storage_usage::enforce_team_storage_capacity_tx(
        &mut tx,
        &usage,
        run.admission.storage_policy,
        0,
    )
    .await?;

    let (run_authority, run_credential_id) = resolve_run_authority_tx(
        &mut tx,
        None,
        run.launch_transcript_id,
        run.authority,
        run.principal_credential_id,
    )
    .await?;
    let (authority_kind, authority_role, authority_custom_role_id) = run_authority.to_stored();
    let run_id = Uuid::new_v4();
    let launch_source = launch_source_json(&run.launch_source)?;
    sqlx::query!(
        r#"
        INSERT INTO runs (
            id, lab_id, experiment_id, principal_user_id, principal_credential_id,
            authority_kind, authority_role, authority_custom_role_id,
            launch_source, launch_session_id, launch_transcript_id, name,
            run_number, workflow_key, status
        )
        VALUES (
            $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, 'preparing'
        )
        "#,
        run_id,
        run.lab_id,
        experiment_id,
        run.principal_user_id,
        run_credential_id,
        authority_kind,
        authority_role,
        authority_custom_role_id,
        launch_source,
        run.launch_session_id,
        run.launch_transcript_id,
        run.name,
        run_number,
        run.workflow_key
    )
    .execute(&mut *tx)
    .await?;
    insert_run_wake_transcript_seed_tx(
        &mut tx,
        run_id,
        run.principal_user_id,
        wake_transcript_seed.as_ref(),
    )
    .await?;
    insert_run_event_state_tx(&mut tx, run_id).await?;
    for gate in run.gates {
        insert_prepared_run_gate_tx(&mut tx, run_id, Some(run.principal_user_id), gate).await?;
    }
    if let Some(command) = launch_command.as_ref() {
        public_run_launch::validate_and_insert_run_input_lineage_tx(
            &mut tx,
            authorization,
            run_id,
            run.lab_id,
            None,
            &command.input_lineage,
        )
        .await?;
        super::run_preparation::insert_run_preparation_tx(
            &mut tx,
            run_id,
            command,
            run.root_selection_fence,
            run.preparation_snapshot,
        )
        .await?;
        public_run_launch::record_prepared_run_launch_tx(
            &mut tx,
            run.lab_id,
            run.principal_user_id,
            command,
            run_id,
            run.root_selection_fence,
        )
        .await?;
    } else {
        record_preparing_run_idempotency(&mut tx, request_id, &command_scope, run_id).await?;
    }
    let notification =
        Some(super::run_notifications::created_after_mutation_tx(&mut tx, run_id).await?);
    tx.commit().await?;
    Ok(CreatePreparingRunOutcome {
        run_id,
        run_number,
        idempotent_replay: false,
        notification,
    })
}

pub(crate) async fn create_prepared_run(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    request_id: &str,
    run: PreparedRunCreate,
) -> Result<CreatePreparedRunOutcome, StoreError> {
    validate_prepared_run_initial_ledger(&run)?;
    if let Some(command) = run.launch_command.as_ref() {
        public_run_launch::validate_prepared_run_launch_command(
            run.lab_id,
            run.principal_user_id,
            command,
        )?;
    }
    let source_scope = launch_source_scope(&run.launch_source)?;
    let command_scope = format!(
        "prepared_run:{}:{}:{}",
        run.lab_id, source_scope, run.workflow_key
    );
    let mut tx = pool.begin().await?;
    let launch_command = run.launch_command.clone();
    let launch_parent = if let Some(command) = launch_command.as_ref() {
        match public_run_launch::admit_prepared_run_launch_tx(
            &mut tx,
            authorization,
            run.lab_id,
            run.principal_user_id,
            command,
        )
        .await?
        {
            public_run_launch::PreparedRunLaunchDecision::Replay { replay } => {
                let (execution_plan_id, run_number) =
                    prepared_run_receipt_tx(&mut tx, replay.run_id).await?;
                tx.commit().await?;
                return Ok(CreatePreparedRunOutcome {
                    run_id: replay.run_id,
                    execution_plan_id,
                    run_number,
                    idempotent_replay: true,
                    notification: None,
                });
            }
            public_run_launch::PreparedRunLaunchDecision::Create { parent } => parent,
        }
    } else {
        if let Some(run_id) =
            idempotent_prepared_run_replay(&mut tx, request_id, &command_scope).await?
        {
            let (execution_plan_id, run_number) = prepared_run_receipt_tx(&mut tx, run_id).await?;
            tx.commit().await?;
            return Ok(CreatePreparedRunOutcome {
                run_id,
                execution_plan_id,
                run_number,
                idempotent_replay: true,
                notification: None,
            });
        }
        None
    };

    if launch_command.is_none() {
        lock_human_run_admission_scope_tx(
            &mut tx,
            authorization,
            run.lab_id,
            run.principal_user_id,
        )
        .await?;
    }
    admit_run_launch_tx(
        &mut tx,
        run.lab_id,
        &run.launch_source,
        run.principal_user_id,
        run.launch_session_id,
        run.launch_transcript_id,
        run.root_selection_fence.as_ref(),
    )
    .await?;
    let wake_transcript_seed = resolve_run_wake_transcript_seed_tx(
        &mut tx,
        run.launch_session_id,
        run.launch_transcript_id,
        run.principal_user_id,
        gates_need_lazy_wake_seed(&run.gates),
        run.wake_transcript_seed.as_ref(),
    )
    .await?;
    enforce_concurrent_run_admission_tx(
        &mut tx,
        run.lab_id,
        run.admission.max_concurrent_runs_for_team,
    )
    .await?;
    advisory_xact_lock(&mut tx, &format!("run-number:{}", run.lab_id)).await?;
    let run_number = next_run_number_tx(&mut tx, run.lab_id).await?;
    let experiment_id = resolve_experiment_id_tx(
        &mut tx,
        run.lab_id,
        run.experiment_id,
        run.name.as_deref(),
        Some(run.principal_user_id),
        run_number,
    )
    .await?;
    let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", run.lab_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Lab",
            id: run.lab_id,
        })?;
    let usage = super::storage_usage::lock_team_storage_usage_tx(&mut tx, team_id).await?;
    super::storage_usage::enforce_team_storage_capacity_tx(
        &mut tx,
        &usage,
        run.admission.storage_policy,
        0,
    )
    .await?;
    let (run_authority, run_credential_id) = resolve_run_authority_tx(
        &mut tx,
        launch_parent.as_ref().map(|parent| parent.run_id),
        run.launch_transcript_id,
        run.authority,
        run.principal_credential_id,
    )
    .await?;
    let (authority_kind, authority_role, authority_custom_role_id) = run_authority.to_stored();
    let run_id = Uuid::new_v4();
    let launch_source = launch_source_json(&run.launch_source)?;
    sqlx::query!(
        r#"
            INSERT INTO runs (
                id,
                lab_id,
                experiment_id,
                principal_user_id,
                principal_credential_id,
                authority_kind,
                authority_role,
                authority_custom_role_id,
                parent_run_id,
                parent_node_id,
                parent_execution_attempt_id,
                launch_source,
                launch_session_id,
                launch_transcript_id,
                name,
                run_number,
                workflow_key,
                status
            )
            VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
                $12, $13, $14, $15, $16, $17, 'created'
            )
            "#,
        run_id,
        run.lab_id,
        experiment_id,
        run.principal_user_id,
        run_credential_id,
        authority_kind,
        authority_role,
        authority_custom_role_id,
        launch_parent.as_ref().map(|parent| parent.run_id),
        launch_parent.as_ref().map(|parent| parent.node_id.as_str()),
        launch_parent
            .as_ref()
            .map(|parent| parent.creating_attempt_id),
        launch_source,
        run.launch_session_id,
        run.launch_transcript_id,
        run.name,
        run_number,
        &run.workflow_key
    )
    .execute(&mut *tx)
    .await?;
    insert_run_wake_transcript_seed_tx(
        &mut tx,
        run_id,
        run.principal_user_id,
        wake_transcript_seed.as_ref(),
    )
    .await?;
    insert_run_event_state_tx(&mut tx, run_id).await?;
    let execution_plan_id = Uuid::new_v4();
    sqlx::query!(
        r#"
            INSERT INTO compiled_execution_plans (id, run_id, workflow_key, payload)
            VALUES ($1, $2, $3, $4)
            "#,
        execution_plan_id,
        run_id,
        run.workflow_key,
        run.compiled_plan.to_storage_json(),
    )
    .execute(&mut *tx)
    .await?;

    attempt_creation::insert_attempts_tx(
        &mut tx,
        execution_plan_id,
        run_id,
        run.initial_attempts,
        None,
    )
    .await?;
    for gate in run.gates {
        insert_prepared_run_gate_tx(&mut tx, run_id, Some(run.principal_user_id), gate).await?;
    }
    if let Some(command) = launch_command.as_ref() {
        public_run_launch::validate_and_insert_run_input_lineage_tx(
            &mut tx,
            authorization,
            run_id,
            run.lab_id,
            launch_parent.as_ref(),
            &command.input_lineage,
        )
        .await?;
        public_run_launch::record_prepared_run_launch_tx(
            &mut tx,
            run.lab_id,
            run.principal_user_id,
            command,
            run_id,
            run.root_selection_fence,
        )
        .await?;
    } else {
        record_prepared_run_idempotency(&mut tx, request_id, &command_scope, run_id).await?;
    }
    let notification =
        Some(super::run_notifications::created_after_mutation_tx(&mut tx, run_id).await?);
    tx.commit().await?;
    Ok(CreatePreparedRunOutcome {
        run_id,
        execution_plan_id,
        run_number,
        idempotent_replay: false,
        notification,
    })
}

mod preparation;
pub(crate) use preparation::*;
mod status;
pub(crate) use status::*;

async fn resolve_run_authority_tx(
    tx: &mut Transaction<'_, Postgres>,
    parent_run_id: Option<Uuid>,
    launch_transcript_id: Option<Uuid>,
    explicit_authority: athena_core_control::AgentAuthority,
    explicit_credential_id: Option<Uuid>,
) -> Result<(athena_core_control::AgentAuthority, Option<Uuid>), StoreError> {
    if let Some(parent_id) = parent_run_id {
        let row = sqlx::query!(
            "SELECT authority_kind, authority_role, authority_custom_role_id, \
                    principal_credential_id \
             FROM runs WHERE id = $1",
            parent_id,
        )
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Run",
            id: parent_id,
        })?;
        let authority = athena_core_control::AgentAuthority::from_stored(
            &row.authority_kind,
            row.authority_role.as_deref(),
            row.authority_custom_role_id,
        )
        .map_err(|_| StoreError::Internal("invalid stored parent run authority".to_string()))?;
        return Ok((authority, row.principal_credential_id));
    }
    if explicit_credential_id.is_some()
        || explicit_authority != athena_core_control::AgentAuthority::Owner
    {
        return Ok((explicit_authority, explicit_credential_id));
    }
    if let Some(transcript_id) = launch_transcript_id {
        let row = sqlx::query!(
            "SELECT authority_kind, authority_role, authority_custom_role_id, \
                    owner_credential_id \
             FROM session_transcripts WHERE id = $1",
            transcript_id,
        )
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "SessionTranscript",
            id: transcript_id,
        })?;
        let authority = athena_core_control::AgentAuthority::from_stored(
            &row.authority_kind,
            row.authority_role.as_deref(),
            row.authority_custom_role_id,
        )
        .map_err(|_| {
            StoreError::Internal("invalid stored launch transcript authority".to_string())
        })?;
        return Ok((authority, row.owner_credential_id));
    }
    Ok((athena_core_control::AgentAuthority::Owner, None))
}

async fn prepared_run_receipt_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<(Uuid, i32), StoreError> {
    let row = sqlx::query!(
        "SELECT plan.id, runs.run_number FROM runs JOIN compiled_execution_plans plan ON plan.run_id = runs.id WHERE runs.id = $1",
        run_id,
    ).fetch_optional(&mut **tx).await?.ok_or(StoreError::NotFound { entity: "Run", id: run_id })?;
    Ok((row.id, row.run_number))
}
