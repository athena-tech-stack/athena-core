use super::*;
use sha2::{Digest, Sha256};
use sqlx::Acquire;

mod output_preparation;
use output_preparation::*;

const CALLBACK_COMMAND_KIND: &str = "commit_attempt_callback";
const ADAPTIVE_UPLOAD_OUTPUT_PREFIX: &str = "__athena_adaptive_upload__/";

#[derive(Debug)]
enum OutputPreparationError {
    Validation(String),
    Store(StoreError),
}

struct LockedCallbackAttempt {
    run_id: Uuid,
    node_id: String,
    status: String,
    dispatch_id: Option<String>,
    dispatch_token: Option<String>,
    compute_endpoint_id: Option<Uuid>,
    compute_endpoint_backend_id: Option<Uuid>,
    claimed_connection_generation: Option<i64>,
    lease_expires_at: Option<DateTime<Utc>>,
    materialized_node: Option<ExecutableNode>,
    effective_cache_key: Option<String>,
    lab_id: Uuid,
}

#[derive(Debug, Clone, Copy)]
struct OutputPreparationContext<'a> {
    authorization: &'a super::authorization::AuthorizationService,
    execution_attempt_id: Uuid,
    dispatch_id: &'a str,
    lab_id: Uuid,
    run_id: Uuid,
    node_id: &'a str,
    effective_cache_key: Option<&'a str>,
}

impl From<sqlx::Error> for OutputPreparationError {
    fn from(error: sqlx::Error) -> Self {
        Self::Store(StoreError::from(error))
    }
}

fn reference_validation_error(error: StoreError) -> OutputPreparationError {
    match error {
        error @ StoreError::Database(_) => OutputPreparationError::Store(error),
        error => OutputPreparationError::Validation(error.to_string()),
    }
}

#[derive(Debug, Default)]
struct ExpansionReferences {
    artifacts: BTreeSet<Uuid>,
    outputs: BTreeSet<Uuid>,
    preparations: BTreeMap<Uuid, athena_core_control::logical_value::BlobRef>,
}

fn expansion_references(completion: &BlockCompletion) -> Result<ExpansionReferences, String> {
    use athena_core_control::{logical_value::LogicalValue, workflow_model::ValueExpression};
    fn collect(value: &LogicalValue, references: &mut ExpansionReferences) -> Result<(), String> {
        match value {
            LogicalValue::List(items) => {
                for item in items {
                    collect(item, references)?;
                }
            }
            LogicalValue::Object(fields) => {
                for field in fields {
                    collect(&field.value, references)?;
                }
            }
            LogicalValue::ArtifactRef(artifact) => {
                if artifact.content.is_some() {
                    return Err("adaptive ArtifactRef must not attach content".into());
                }
                references.artifacts.insert(
                    Uuid::parse_str(&artifact.artifact_id)
                        .map_err(|_| "adaptive artifact identity must be a UUID")?,
                );
            }
            LogicalValue::BlobRef(blob) => {
                let id = Uuid::parse_str(&blob.blob_id)
                    .map_err(|_| "adaptive blob must reference its exact output preparation")?;
                if references
                    .preparations
                    .insert(id, blob.clone())
                    .is_some_and(|previous| previous != *blob)
                {
                    return Err("adaptive output preparation has conflicting metadata".into());
                }
            }
            LogicalValue::InlineBytes(_) | LogicalValue::Encoded(_) => {
                return Err("adaptive byte-backed literal must be published first".into())
            }
            _ => {}
        }
        Ok(())
    }
    let mut references = ExpansionReferences::default();
    if let BlockCompletion::Expansion { ir } = completion {
        ir.try_visit_expressions(&mut |expression| {
            match expression {
                ValueExpression::Literal(value) => collect(value, &mut references)?,
                ValueExpression::ExecutionOutputReference(id) => {
                    references.outputs.insert(*id);
                }
                _ => {}
            }
            Ok::<(), String>(())
        })?;
    }
    Ok(references)
}

#[allow(clippy::too_many_arguments)]
async fn validate_adaptive_expansion_references_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &super::authorization::AuthorizationService,
    execution_attempt_id: Uuid,
    dispatch_id: &str,
    lab_id: Uuid,
    run_id: Uuid,
    node_id: &str,
    completion: &BlockCompletion,
) -> Result<BTreeMap<Uuid, ExecutionOutputCreate>, OutputPreparationError> {
    let references =
        expansion_references(completion).map_err(OutputPreparationError::Validation)?;
    for output_id in references.outputs {
        super::execution_inputs::authorize_output_input_tx(
            tx,
            lab_id,
            authorization,
            Some(run_id),
            output_id,
        )
        .await
        .map_err(reference_validation_error)?;
    }
    let context = OutputPreparationContext {
        authorization,
        execution_attempt_id,
        dispatch_id,
        lab_id,
        run_id,
        node_id,
        effective_cache_key: None,
    };
    for id in references.artifacts {
        authorize_output_artifact(tx, context, id).await?;
    }
    let mut prepared = BTreeMap::new();
    for (id, mut blob) in references.preparations {
        let source = admit_output_blob(tx, context, None, &mut blob).await?;
        prepared.insert(
            id,
            ExecutionOutputCreate {
                owner: ExecutionOutputOwner::Attempt(execution_attempt_id),
                lab_id,
                run_id,
                node_id: node_id.to_owned(),
                output_name: format!("{ADAPTIVE_UPLOAD_OUTPUT_PREFIX}{id}"),
                resolution_origin: "executed".into(),
                effective_cache_key: None,
                output_generation_id: Uuid::new_v4(),
                value: athena_core_control::logical_value::LogicalValue::BlobRef(blob),
                name: None,
                tags: Vec::new(),
                metadata: serde_json::json!({"_athena": {"adaptive_upload_id": id}}),
                source_execution_output_id: None,
                code_sha: None,
                blob_sources: BTreeMap::from([(String::new(), source)]),
            },
        );
    }
    Ok(prepared)
}

async fn adopt_adaptive_uploads_tx(
    tx: &mut Transaction<'_, Postgres>,
    prepared: BTreeMap<Uuid, ExecutionOutputCreate>,
) -> Result<BTreeMap<Uuid, ExecutionOutputProjectionRow>, StoreError> {
    let mut adopted = BTreeMap::new();
    for (id, output) in prepared {
        adopted.insert(
            id,
            execution_outputs::create_execution_output_tx(tx, output).await?,
        );
    }
    Ok(adopted)
}

fn expression_from_logical_value(
    value: &athena_core_control::logical_value::LogicalValue,
    adopted: &BTreeMap<Uuid, ExecutionOutputProjectionRow>,
) -> athena_core_control::workflow_model::ValueExpression {
    use athena_core_control::{
        logical_value::LogicalValue,
        workflow_model::{NamedValueExpression, ValueExpression},
    };

    match value {
        LogicalValue::BlobRef(blob) => {
            let id = Uuid::parse_str(&blob.blob_id).expect("validated preparation identity");
            ValueExpression::ExecutionOutputReference(
                adopted
                    .get(&id)
                    .expect("every prepared blob was adopted")
                    .execution_output_id,
            )
        }
        LogicalValue::List(values) => ValueExpression::List(
            values
                .iter()
                .map(|value| expression_from_logical_value(value, adopted))
                .collect(),
        ),
        LogicalValue::Object(fields) => ValueExpression::Object(
            fields
                .iter()
                .map(|field| NamedValueExpression {
                    name: field.name.clone(),
                    value: expression_from_logical_value(&field.value, adopted),
                })
                .collect(),
        ),
        _ => ValueExpression::Literal(value.clone()),
    }
}

fn canonicalize_adaptive_upload_references(
    completion: &mut BlockCompletion,
    adopted: &BTreeMap<Uuid, ExecutionOutputProjectionRow>,
) {
    use athena_core_control::workflow_model::ValueExpression;

    let BlockCompletion::Expansion { ir } = completion else {
        return;
    };
    *ir = ir.transform_expressions(&mut |expression| match expression {
        ValueExpression::Literal(value) => {
            let replacement = expression_from_logical_value(value, adopted);
            (replacement != *expression).then_some(replacement)
        }
        _ => None,
    });
}

fn callback_visible_outputs(
    mut outputs: Vec<ExecutionOutputProjectionRow>,
) -> Vec<ExecutionOutputProjectionRow> {
    outputs.retain(|output| {
        !(output
            .output_name
            .starts_with(ADAPTIVE_UPLOAD_OUTPUT_PREFIX)
            && output
                .metadata
                .pointer("/_athena/adaptive_upload_id")
                .is_some())
    });
    outputs
}

pub(super) async fn commit_attempt_callback(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    validate_output: ExecutionOutputValidator,
    request_id: &str,
    connection_owner_id: Option<Uuid>,
    mut request: AttemptCallbackCommit,
) -> Result<AttemptCallbackCommitOutcome, StoreError> {
    validate_callback_shape(&request)?;
    let execution_attempt_id = match &request.identity.owner {
        AttemptCallbackOwner::Action {
            execution_attempt_id,
            ..
        }
        | AttemptCallbackOwner::ComputeEndpoint {
            execution_attempt_id,
            ..
        } => *execution_attempt_id,
    };
    let (callback_compute_endpoint_id, callback_connection_generation) =
        match &request.identity.owner {
            AttemptCallbackOwner::Action {
                compute_endpoint_id,
                ..
            } => (*compute_endpoint_id, None),
            AttemptCallbackOwner::ComputeEndpoint {
                compute_endpoint_id,
                connection_generation,
                ..
            } => (*compute_endpoint_id, Some(*connection_generation)),
        };
    let command_scope = callback_command_scope(
        &request.identity,
        request.kind,
        request.completion.as_ref(),
        request.failure.as_ref(),
    );
    let mut tx = pool.begin().await?;
    // A committed response-loss retry is not a new callback against a stale
    // claim. Only the same request id, exact attempt capability, callback
    // kind, and payload can enter this replay path. Any new request continues
    // through current-claim admission below and is rejected after replacement
    // or terminalization clears the capability.
    if let Some(replay) = idempotent_attempt_projection_replay_if_present(
        &mut tx,
        request_id,
        CALLBACK_COMMAND_KIND,
        &command_scope,
        execution_attempt_id,
    )
    .await?
    {
        let outputs = callback_visible_outputs(
            execution_outputs::list_execution_outputs_for_attempt_tx(&mut tx, execution_attempt_id)
                .await?,
        );
        tx.commit().await?;
        return Ok(AttemptCallbackCommitOutcome {
            attempt: replay.attempt,
            outputs,
            changed: false,
            idempotent_replay: true,
            notification: None,
        });
    }

    let callback_scope = sqlx::query!(
        r#"
        SELECT execution_attempts.run_id AS "run_id!",
               runs.lab_id AS "lab_id!"
        FROM execution_attempts
        JOIN runs ON runs.id = execution_attempts.run_id
        WHERE execution_attempts.id = $1
        "#,
        execution_attempt_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    let callback_scope = callback_scope.ok_or(StoreError::NotFound {
        entity: "ExecutionAttempt",
        id: execution_attempt_id,
    })?;
    let callback_run_id = callback_scope.run_id;
    let callback_lab_id = callback_scope.lab_id;
    super::lab_access::lock_lab_scope_tx(&mut tx, callback_lab_id).await?;
    let endpoint_is_current = match connection_owner_id {
        Some(connection_owner_id) => {
            action_fence::lock_current_endpoint_session_tx(
                &mut tx,
                callback_compute_endpoint_id,
                callback_connection_generation.ok_or_else(|| {
                    StoreError::Validation("endpoint callback requires supervisor authority".into())
                })?,
                connection_owner_id,
            )
            .await?
        }
        None => {
            action_fence::lock_worker_endpoint_tx(
                &mut tx,
                callback_compute_endpoint_id,
                execution_attempt_id,
            )
            .await?
        }
    };
    if !endpoint_is_current {
        tx.commit().await?;
        return Ok(AttemptCallbackCommitOutcome {
            attempt: None,
            outputs: Vec::new(),
            changed: false,
            idempotent_replay: false,
            notification: None,
        });
    }
    let _team_id = super::run_locking::lock_run_storage_tx(&mut tx, callback_run_id).await?;
    if let Some(replay) = idempotent_attempt_projection_replay_after_run_lock(
        &mut tx,
        request_id,
        CALLBACK_COMMAND_KIND,
        &command_scope,
        execution_attempt_id,
    )
    .await?
    {
        let outputs = callback_visible_outputs(
            execution_outputs::list_execution_outputs_for_attempt_tx(&mut tx, execution_attempt_id)
                .await?,
        );
        tx.commit().await?;
        return Ok(AttemptCallbackCommitOutcome {
            attempt: replay.attempt,
            outputs,
            changed: false,
            idempotent_replay: true,
            notification: None,
        });
    }

    let row = sqlx::query!(
        r#"
        SELECT execution_attempts.run_id,
               execution_attempts.node_id,
               execution_attempts.status,
               execution_attempts.dispatch_id,
               execution_attempts.dispatch_token,
               execution_attempts.compute_endpoint_id,
               execution_attempts.compute_endpoint_backend_id,
               execution_attempts.claimed_connection_generation,
               execution_attempts.lease_expires_at,
               execution_attempts.materialized_node,
               execution_attempts.effective_cache_key,
               runs.lab_id
        FROM execution_attempts
        JOIN runs ON runs.id = execution_attempts.run_id
        WHERE execution_attempts.id = $1
        FOR UPDATE OF execution_attempts
        "#,
        execution_attempt_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    let row = LockedCallbackAttempt {
        run_id: row.run_id,
        node_id: row.node_id,
        status: row.status,
        dispatch_id: row.dispatch_id,
        dispatch_token: row.dispatch_token,
        compute_endpoint_id: row.compute_endpoint_id,
        compute_endpoint_backend_id: row.compute_endpoint_backend_id,
        claimed_connection_generation: row.claimed_connection_generation,
        lease_expires_at: row.lease_expires_at,
        materialized_node: super::attempt_support::decode_materialized_node(row.materialized_node)?,
        effective_cache_key: row.effective_cache_key,
        lab_id: row.lab_id,
    };
    if row.run_id != callback_run_id || row.lab_id != callback_lab_id {
        return Err(StoreError::Conflict(
            "Attempt changed scope during callback admission".to_string(),
        ));
    }
    let current_status = parse_attempt_status(&row.status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "attempt {execution_attempt_id} has invalid status {}",
            row.status
        ))
    })?;
    if !callback_identity_matches(
        &request.identity,
        row.run_id,
        &row.node_id,
        row.dispatch_id.as_deref(),
        row.dispatch_token.as_deref(),
        row.compute_endpoint_id,
        row.compute_endpoint_backend_id,
        row.claimed_connection_generation,
    ) {
        tx.commit().await?;
        return Ok(AttemptCallbackCommitOutcome {
            attempt: None,
            outputs: Vec::new(),
            changed: false,
            idempotent_replay: false,
            notification: None,
        });
    }
    // Durable cancellation owns the terminal result once the attempt is
    // Killing. A completion or failure reported by the same fenced runtime
    // proves that its work has stopped just as surely as an explicit killed
    // acknowledgement; its raced result and outputs must not supersede the
    // already-committed kill.
    let committed_kind = if current_status == AttemptStatus::Killing
        && matches!(
            request.kind,
            RuntimeCallbackKind::BlockComplete
                | RuntimeCallbackKind::BlockFailed
                | RuntimeCallbackKind::BlockKilled
        ) {
        RuntimeCallbackKind::BlockKilled
    } else if request.kind == RuntimeCallbackKind::BlockKilled {
        // A worker stopping does not authorize cancellation. This also settles
        // terminal evidence already in endpoint journals from a prior drain.
        // Only a supervisor's resource-loss report may request system retry.
        request.failure = Some(AttemptCallbackFailure {
            failure: athena_core_control::Failure::known(
                athena_core_control::FailureKind::Unavailable,
                "worker_terminated",
                "the worker stopped without a durable cancellation request",
            )
            .retryable(matches!(
                request.identity.owner,
                AttemptCallbackOwner::ComputeEndpoint { .. }
            )),
            traceback: String::new(),
        });
        RuntimeCallbackKind::BlockFailed
    } else {
        request.kind
    };
    if !committed_kind.accepted_statuses().contains(&current_status) {
        let attempt = get_full_attempt_tx(&mut tx, execution_attempt_id).await?;
        let outputs = callback_visible_outputs(
            execution_outputs::list_execution_outputs_for_attempt_tx(&mut tx, execution_attempt_id)
                .await?,
        );
        tx.commit().await?;
        return Ok(AttemptCallbackCommitOutcome {
            attempt: Some(attempt),
            outputs,
            changed: false,
            idempotent_replay: false,
            notification: None,
        });
    }

    // The producer owns failure classification. Infrastructure reports may use
    // the system allowance; a worker's uncaught block error uses only the opt-in
    // block allowance. Operation-level retryability does not authorize a restart.
    if committed_kind == RuntimeCallbackKind::BlockFailed {
        let reported = request.failure.as_ref().expect("validated failed callback");
        let category = match request.identity.owner {
            AttemptCallbackOwner::ComputeEndpoint { .. } => reported
                .failure
                .retryable
                .then_some(ExecutionRetryCategory::System),
            _ => Some(ExecutionRetryCategory::Block),
        };
        let attempt = get_full_attempt_tx(&mut tx, execution_attempt_id).await?;
        let status = settle_attempt_failure_tx(
            &mut tx,
            &attempt,
            category,
            &reported.diagnostic(),
            Some(serde_json::to_value(reported).expect("canonical attempt failure serializes")),
            Utc::now(),
        )
        .await?;
        record_attempt_command_idempotency(
            &mut tx,
            request_id,
            CALLBACK_COMMAND_KIND,
            &command_scope,
            row.run_id,
            status,
            Utc::now(),
        )
        .await?;
        let attempt = get_full_attempt_tx(&mut tx, execution_attempt_id).await?;
        tx.commit().await?;
        return Ok(AttemptCallbackCommitOutcome {
            attempt: Some(attempt),
            outputs: Vec::new(),
            changed: true,
            idempotent_replay: false,
            notification: None,
        });
    }

    let mut prepared_outputs = Vec::new();
    let mut output_error = None;
    let mut canonical_completion = (committed_kind == RuntimeCallbackKind::BlockComplete)
        .then(|| request.completion.clone())
        .flatten();
    let mut expansion_uploads = BTreeMap::new();
    if committed_kind == RuntimeCallbackKind::BlockComplete {
        let scope = format!("attempt {execution_attempt_id}");
        output_error =
            match materialized_leaf_declared_output_names(row.materialized_node.as_ref(), &scope) {
                Ok(declared) => request
                    .completion
                    .as_ref()
                    .filter(|completion| completion.output_names() != declared)
                    .map(|completion| {
                        format!(
                            "Block completion output names {:?} do not match declared outputs {:?}",
                            completion.output_names(),
                            declared
                        )
                    }),
                Err(error) => Some(error),
            };
        if output_error.is_none() {
            let call_closeout = runtime_calls::runtime_call_parent_completion_for_attempt_tx(
                &mut tx,
                execution_attempt_id,
            )
            .await?;
            output_error = match call_closeout.decision {
                RuntimeCallParentCompletionDecision::Complete => None,
                RuntimeCallParentCompletionDecision::RejectUnfinished => Some(
                    "Block completion rejected because a materialized runtime call is unfinished"
                        .to_string(),
                ),
                RuntimeCallParentCompletionDecision::RejectUnconsumed => Some(
                    "Block completion rejected because a materialized runtime-call result was not consumed"
                        .to_string(),
                ),
            };
        }
        if output_error.is_none() {
            if let Some(completion) = canonical_completion.as_ref() {
                match validate_adaptive_expansion_references_tx(
                    &mut tx,
                    authorization,
                    execution_attempt_id,
                    &request.identity.dispatch_id,
                    row.lab_id,
                    row.run_id,
                    &row.node_id,
                    completion,
                )
                .await
                {
                    Ok(uploads) => expansion_uploads = uploads,
                    Err(OutputPreparationError::Validation(message)) => {
                        output_error = Some(message)
                    }
                    Err(OutputPreparationError::Store(error)) => return Err(error),
                }
            }
        }
    }
    if output_error.is_none() && !expansion_uploads.is_empty() {
        let adopted = adopt_adaptive_uploads_tx(&mut tx, expansion_uploads).await?;
        canonicalize_adaptive_upload_references(
            canonical_completion
                .as_mut()
                .expect("validated adaptive uploads have a completion"),
            &adopted,
        );
    }
    if let Some(BlockCompletion::Outputs { outputs }) = canonical_completion.as_ref() {
        if output_error.is_none() {
            match prepare_outputs(
                &mut tx,
                OutputPreparationContext {
                    authorization,
                    execution_attempt_id,
                    dispatch_id: &request.identity.dispatch_id,
                    lab_id: row.lab_id,
                    run_id: row.run_id,
                    node_id: &row.node_id,
                    effective_cache_key: row.effective_cache_key.as_deref(),
                },
                outputs,
            )
            .await
            {
                Ok(outputs) => prepared_outputs = outputs,
                Err(OutputPreparationError::Validation(message)) => output_error = Some(message),
                Err(OutputPreparationError::Store(error)) => return Err(error),
            }
        }
    }

    let mut event_outputs = Vec::new();
    if output_error.is_none() && !prepared_outputs.is_empty() {
        // Canonical artifact metadata and upload identities are finalized by
        // creation. Roll back the entire output set on delivery rejection,
        // while retaining the enclosing transaction to fail the attempt.
        let mut publication = tx.begin().await?;
        for output in prepared_outputs {
            let created =
                execution_outputs::create_execution_output_tx(&mut publication, output).await?;
            if let Err(message) = validate_output(&created) {
                output_error = Some(message);
                break;
            }
            event_outputs.push(attempt_output_event(&created)?);
        }
        if output_error.is_some() {
            publication.rollback().await?;
            event_outputs.clear();
        } else {
            publication.commit().await?;
        }
    }
    let accepted_expansion = output_error.is_none()
        && matches!(
            canonical_completion.as_ref(),
            Some(BlockCompletion::Expansion { .. })
        );
    let pending_expansion = accepted_expansion.then(|| {
        canonical_completion
            .clone()
            .expect("accepted expansion has a completion")
            .into_value()
    });
    let (new_status, resolution, error_message, force_clear_dispatch) = match committed_kind {
        RuntimeCallbackKind::BlockFailed => {
            unreachable!("failed callbacks use shared retry settlement")
        }
        RuntimeCallbackKind::BlockKilled => (AttemptStatus::Killed, None, None, false),
        RuntimeCallbackKind::BlockComplete if output_error.is_some() => {
            (AttemptStatus::Failed, None, output_error, false)
        }
        RuntimeCallbackKind::BlockComplete if accepted_expansion => (
            AttemptStatus::Running,
            Some("executed".to_string()),
            None,
            true,
        ),
        RuntimeCallbackKind::BlockComplete => (
            AttemptStatus::Succeeded,
            Some("executed".to_string()),
            None,
            false,
        ),
    };
    if matches!(new_status, AttemptStatus::Failed | AttemptStatus::Killed) {
        runtime_calls::request_runtime_call_cancellation_for_parent_attempt_tx(
            &mut tx,
            execution_attempt_id,
        )
        .await?;
    }

    let transition = if committed_kind == RuntimeCallbackKind::BlockKilled {
        finalize_confirmed_attempt_cancellation(current_status)
    } else {
        transition_attempt_status(current_status, new_status)
    }
    .map_err(|error| StoreError::Conflict(error.to_string()))?;
    let clear_dispatch =
        !new_status.is_terminal() && (transition.clears_dispatch_claim || force_clear_dispatch);
    let now = Utc::now();
    sqlx::query!(
        r#"
        UPDATE execution_attempts
        SET status = $2,
            resolution = COALESCE($3, resolution),
            started_at = CASE
                WHEN $2::varchar = 'running' AND started_at IS NULL THEN $4
                ELSE started_at
            END,
            error_message = $5,
            effective_cache_key = COALESCE($6, effective_cache_key),
            pending_expansion = CASE
                WHEN $9::jsonb IS NOT NULL THEN $9::jsonb
                ELSE pending_expansion
            END,
            -- A terminal callback releases its live dispatch authority and
            -- scheduler lease, but its placement remains durable execution
            -- provenance for terminal run projections and debugging.
            dispatch_id = CASE WHEN $7 THEN NULL ELSE dispatch_id END,
            dispatch_token = CASE WHEN $7 THEN NULL ELSE dispatch_token END,
            lease_expires_at = CASE WHEN $7 THEN NULL ELSE $8::timestamptz END,
            last_observed_at = $4
        WHERE id = $1
        "#,
        execution_attempt_id,
        attempt_status_wire(new_status),
        resolution.as_deref(),
        now,
        error_message.as_deref(),
        row.effective_cache_key.as_deref(),
        clear_dispatch,
        row.lease_expires_at,
        pending_expansion
    )
    .execute(&mut *tx)
    .await?;

    if new_status.is_terminal() {
        complete_attempt_tx(&mut tx, execution_attempt_id, now).await?;
    }

    let event_name = format!("node/{}", row.node_id);
    insert_attempt_event_tx(
        &mut tx,
        row.run_id,
        execution_attempt_id,
        "attempt_status",
        Some(&event_name),
        Some(&row.node_id),
        attempt_status_event_payload(
            new_status,
            error_message.as_deref(),
            resolution.as_deref(),
            row.effective_cache_key.as_deref(),
            &event_outputs,
        ),
    )
    .await?;
    record_attempt_command_idempotency(
        &mut tx,
        request_id,
        CALLBACK_COMMAND_KIND,
        &command_scope,
        row.run_id,
        new_status,
        now,
    )
    .await?;
    let notification = if committed_kind == RuntimeCallbackKind::BlockKilled {
        finalize_run_cancellation_if_ready_tx(&mut tx, row.run_id).await?
    } else {
        None
    };
    let attempt = get_full_attempt_tx(&mut tx, execution_attempt_id).await?;
    let outputs = callback_visible_outputs(
        execution_outputs::list_execution_outputs_for_attempt_tx(&mut tx, execution_attempt_id)
            .await?,
    );
    tx.commit().await?;
    Ok(AttemptCallbackCommitOutcome {
        attempt: Some(attempt),
        outputs,
        changed: true,
        idempotent_replay: false,
        notification,
    })
}

#[cfg(test)]
mod tests;
