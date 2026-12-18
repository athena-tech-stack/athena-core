use super::*;
use athena_core_control::{
    plan_node_resolution, ResolutionAction, ResolutionFacts, ResolutionPolicy,
};

pub(super) async fn cached_output_reuse_plan(
    pool: &PgPool,
    execution_attempt_id: Uuid,
    effective_cache_key: Option<&str>,
    required_output_names: &[String],
) -> Result<CachedOutputReusePlan, StoreError> {
    let mut tx = pool.begin().await?;
    let plan = cached_output_reuse_plan_tx(
        &mut tx,
        execution_attempt_id,
        effective_cache_key,
        required_output_names,
    )
    .await?;
    tx.commit().await?;
    Ok(plan)
}

pub(super) async fn apply_cached_output_reuse(
    pool: &PgPool,
    authority: RunMutationAuthority,
    validate_output: ExecutionOutputValidator,
    request_id: &str,
    execution_attempt_id: Uuid,
    effective_cache_key: Option<&str>,
    required_output_names: &[String],
    node_inputs: &serde_json::Value,
    code_sha: Option<&str>,
    compute_pool_id: Option<Uuid>,
) -> Result<CachedOutputReuseApplyOutcome, StoreError> {
    let command_scope = attempt_id_command_scope("cached_output_reuse_apply", execution_attempt_id);
    let mut tx = authority
        .begin_for_attempt(pool, execution_attempt_id)
        .await?;
    if let Some(attempt) = idempotent_attempt_command_replay_if_present(
        &mut tx,
        request_id,
        "apply_cached_output_reuse",
        &command_scope,
        execution_attempt_id,
    )
    .await?
    {
        let plan = cached_output_reuse_plan_tx(
            &mut tx,
            execution_attempt_id,
            effective_cache_key,
            required_output_names,
        )
        .await?;
        tx.commit().await?;
        return Ok(CachedOutputReuseApplyOutcome {
            plan,
            attempt: Some(attempt),
            idempotent_replay: true,
        });
    }

    let plan = cached_output_reuse_plan_tx(
        &mut tx,
        execution_attempt_id,
        effective_cache_key,
        required_output_names,
    )
    .await?;
    if !plan.is_reusable {
        tx.commit().await?;
        return Ok(CachedOutputReuseApplyOutcome {
            plan,
            attempt: None,
            idempotent_replay: false,
        });
    }

    super::lab_access::lock_lab_scope_tx(&mut tx, plan.lab_id).await?;
    let admission = lock_run_execution_barrier_tx(&mut tx, plan.run_id).await?;
    if let Some(attempt) = idempotent_attempt_command_replay_if_present(
        &mut tx,
        request_id,
        "apply_cached_output_reuse",
        &command_scope,
        execution_attempt_id,
    )
    .await?
    {
        tx.commit().await?;
        return Ok(CachedOutputReuseApplyOutcome {
            plan,
            attempt: Some(attempt),
            idempotent_replay: true,
        });
    }

    admission.require_attempt_admitted(&plan.node_id)?;
    let _team_id = super::run_locking::lock_run_storage_tx(&mut tx, plan.run_id).await?;

    let row = sqlx::query!(
        r#"
        SELECT run_id, node_id, attempt_number, status
        FROM execution_attempts
        WHERE id = $1
        FOR UPDATE
        "#,
        execution_attempt_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    let run_id = row.run_id;
    let node_id = row.node_id;
    let db_attempt_number = row.attempt_number;
    let current_status = row.status;
    let current_status = parse_attempt_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "attempt {execution_attempt_id} has invalid status {current_status}"
        ))
    })?;
    let attempt_number = attempt_number_u32(execution_attempt_id, db_attempt_number)?;
    transition_attempt_status(current_status, AttemptStatus::Succeeded)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;

    let mut event_outputs = Vec::new();
    let mut source_outputs = plan.source_outputs.clone();
    source_outputs.sort_by(|left, right| left.output_name.cmp(&right.output_name));
    if !execution_outputs::lock_execution_output_reuse_sources_tx(&mut tx, &source_outputs, &[])
        .await?
    {
        tx.rollback().await?;
        let missing = plan_node_resolution(
            ResolutionPolicy::Cache,
            ResolutionFacts {
                effective_cache_key: plan.effective_cache_key.as_deref(),
                required_output_names,
                available_output_names: Some(&[]),
                ..Default::default()
            },
        );
        return Ok(CachedOutputReuseApplyOutcome {
            plan: CachedOutputReusePlan {
                is_reusable: false,
                source_outputs: Vec::new(),
                missing_required_output_names: missing.missing_required_output_names,
                ..plan
            },
            attempt: None,
            idempotent_replay: false,
        });
    }
    for source in source_outputs {
        let cloned = execution_outputs::clone_execution_output_tx(
            &mut tx,
            &source,
            ExecutionOutputTarget {
                owner: ExecutionOutputOwner::Attempt(execution_attempt_id),
                lab_id: plan.lab_id,
                run_id: plan.run_id,
                node_id: plan.node_id.clone(),
                output_name: source.output_name.clone(),
                resolution_origin: "cached".to_string(),
                effective_cache_key: plan.effective_cache_key.clone(),
                code_sha: code_sha.map(str::to_string),
            },
        )
        .await?;
        validate_output(&cloned).map_err(StoreError::Validation)?;
        event_outputs.push(attempt_output_event(&cloned)?);
    }

    let now = Utc::now();
    sqlx::query!(
        r#"
        UPDATE execution_attempts
        SET status = 'succeeded',
            resolution = 'cached',
            effective_cache_key = COALESCE($3, effective_cache_key),
            node_inputs = $4,
            compute_pool_id = COALESCE($5, compute_pool_id),
            last_observed_at = $2
        WHERE id = $1
        "#,
        execution_attempt_id,
        now,
        plan.effective_cache_key.clone(),
        node_inputs,
        compute_pool_id,
    )
    .execute(&mut *tx)
    .await?;

    complete_attempt_tx(&mut tx, execution_attempt_id, now).await?;

    let event_name = format!("node/{node_id}");
    insert_attempt_event_tx(
        &mut tx,
        run_id,
        execution_attempt_id,
        "attempt_status",
        Some(&event_name),
        Some(&node_id),
        attempt_status_event_payload(
            AttemptStatus::Succeeded,
            None,
            Some("cached"),
            plan.effective_cache_key.as_deref(),
            &event_outputs,
        ),
    )
    .await?;
    record_attempt_command_idempotency(
        &mut tx,
        request_id,
        "apply_cached_output_reuse",
        &command_scope,
        run_id,
        AttemptStatus::Succeeded,
        now,
    )
    .await?;
    tx.commit().await?;
    Ok(CachedOutputReuseApplyOutcome {
        plan,
        attempt: Some(AttemptTransitionOutcome {
            execution_attempt_id,
            run_id,
            node_id,
            attempt_number,
            status: AttemptStatus::Succeeded,
            idempotent_replay: false,
        }),
        idempotent_replay: false,
    })
}

pub(super) async fn apply_seeded_output_reuse(
    pool: &PgPool,
    authority: RunMutationAuthority,
    validate_output: ExecutionOutputValidator,
    request_id: &str,
    execution_attempt_id: Uuid,
    effective_cache_key: Option<&str>,
    outputs: Vec<SeededOutputReuseSource>,
    code_sha: Option<&str>,
    compute_pool_id: Option<Uuid>,
) -> Result<SeededOutputReuseApplyOutcome, StoreError> {
    let effective_cache_key = normalized_cache_key(effective_cache_key).ok_or_else(|| {
        StoreError::Validation("seeded output reuse requires effective_cache_key".to_string())
    })?;
    if outputs.is_empty() {
        return Err(StoreError::Validation(
            "seeded output reuse requires at least one output".to_string(),
        ));
    }

    let command_scope = attempt_id_command_scope("seeded_output_reuse_apply", execution_attempt_id);
    let mut tx = authority
        .begin_for_attempt(pool, execution_attempt_id)
        .await?;
    if let Some(attempt) = idempotent_attempt_command_replay_if_present(
        &mut tx,
        request_id,
        "apply_seeded_output_reuse",
        &command_scope,
        execution_attempt_id,
    )
    .await?
    {
        tx.commit().await?;
        return Ok(SeededOutputReuseApplyOutcome::Applied(attempt));
    }

    let (run_id, node_id, lab_id) = target_attempt_context(&mut tx, execution_attempt_id).await?;
    super::lab_access::lock_lab_scope_tx(&mut tx, lab_id).await?;
    let admission = lock_run_execution_barrier_tx(&mut tx, run_id).await?;
    if let Some(attempt) = idempotent_attempt_command_replay_if_present(
        &mut tx,
        request_id,
        "apply_seeded_output_reuse",
        &command_scope,
        execution_attempt_id,
    )
    .await?
    {
        tx.commit().await?;
        return Ok(SeededOutputReuseApplyOutcome::Applied(attempt));
    }
    admission.require_attempt_admitted(&node_id)?;
    let _team_id = super::run_locking::lock_run_storage_tx(&mut tx, run_id).await?;
    let row = sqlx::query!(
        r#"
        SELECT run_id, node_id, attempt_number, status
        FROM execution_attempts
        WHERE id = $1
        FOR UPDATE
        "#,
        execution_attempt_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    let locked_run_id = row.run_id;
    let locked_node_id = row.node_id;
    let db_attempt_number = row.attempt_number;
    let current_status = row.status;
    if locked_run_id != run_id || locked_node_id != node_id {
        return Err(StoreError::Conflict(format!(
            "attempt {execution_attempt_id} target changed while applying seeded reuse"
        )));
    }
    let current_status = parse_attempt_status(&current_status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "attempt {execution_attempt_id} has invalid status {current_status}"
        ))
    })?;
    let attempt_number = attempt_number_u32(execution_attempt_id, db_attempt_number)?;
    transition_attempt_status(current_status, AttemptStatus::Succeeded)
        .map_err(|err| StoreError::Conflict(err.to_string()))?;

    let mut outputs = outputs;
    outputs.sort_by(|left, right| left.output_name().cmp(right.output_name()));
    let mut seen_output_names = std::collections::BTreeSet::new();
    for output in &outputs {
        let output_name = output.output_name().trim().to_string();
        if output_name.is_empty() {
            return Err(StoreError::Validation(
                "seeded output reuse output_name cannot be empty".to_string(),
            ));
        }
        if !seen_output_names.insert(output_name.clone()) {
            return Err(StoreError::Validation(format!(
                "seeded output reuse output_name '{output_name}' is duplicated"
            )));
        }
    }

    let mut source_execution_outputs = BTreeMap::new();
    let mut explicit_artifact_ids = BTreeSet::new();
    for output in &outputs {
        match output {
            SeededOutputReuseSource::ExecutionOutput {
                execution_output_id,
                ..
            } => {
                if !source_execution_outputs.contains_key(execution_output_id) {
                    let source = match execution_outputs::get_execution_output_tx(
                        &mut tx,
                        *execution_output_id,
                    )
                    .await
                    {
                        Ok(source) => source,
                        Err(StoreError::NotFound {
                            entity: "ExecutionOutput",
                            id,
                        }) if id == *execution_output_id => {
                            return Ok(SeededOutputReuseApplyOutcome::SourceUnavailable);
                        }
                        Err(error) => return Err(error),
                    };
                    source_execution_outputs.insert(*execution_output_id, source);
                }
            }
            SeededOutputReuseSource::Artifact { artifact_id, .. } => {
                explicit_artifact_ids.insert(*artifact_id);
            }
        }
    }
    let locked_source_outputs = source_execution_outputs
        .values()
        .cloned()
        .collect::<Vec<_>>();
    let explicit_artifact_ids = explicit_artifact_ids.into_iter().collect::<Vec<_>>();
    if !execution_outputs::lock_execution_output_reuse_sources_tx(
        &mut tx,
        &locked_source_outputs,
        &explicit_artifact_ids,
    )
    .await?
    {
        return Ok(SeededOutputReuseApplyOutcome::SourceUnavailable);
    }

    let mut event_outputs = Vec::new();
    for output in outputs {
        let output_name = output.output_name().trim().to_string();

        let created = match output {
            SeededOutputReuseSource::ExecutionOutput {
                execution_output_id,
                ..
            } => {
                let source = source_execution_outputs
                    .get(&execution_output_id)
                    .expect("seeded execution output was loaded before locking");
                execution_outputs::clone_execution_output_tx(
                    &mut tx,
                    source,
                    ExecutionOutputTarget {
                        owner: ExecutionOutputOwner::Attempt(execution_attempt_id),
                        lab_id,
                        run_id,
                        node_id: node_id.clone(),
                        output_name: output_name.clone(),
                        resolution_origin: "seeded".to_string(),
                        effective_cache_key: Some(effective_cache_key.clone()),
                        code_sha: code_sha.map(str::to_string),
                    },
                )
                .await?
            }
            SeededOutputReuseSource::Artifact { artifact_id, .. } => {
                let artifact = sqlx::query!(
                    r#"
                    SELECT content_hash, format, mime_type, size_bytes, name,
                           tags, metadata, source_kind, external_uri
                    FROM artifacts
                    WHERE id = $1
                    "#,
                    artifact_id,
                )
                .fetch_one(&mut *tx)
                .await?;
                use athena_core_control::logical_value::{ArtifactRef, BlobRef, LogicalValue};
                let (value, blob_sources) = if artifact.source_kind == "managed" {
                    let content_hash = artifact.content_hash.ok_or_else(|| {
                        StoreError::Conflict("seed artifact omitted content hash".into())
                    })?;
                    let size_bytes = artifact
                        .size_bytes
                        .and_then(|size| u64::try_from(size).ok())
                        .ok_or_else(|| {
                            StoreError::Conflict("seed artifact omitted valid content size".into())
                        })?;
                    (
                        LogicalValue::BlobRef(BlobRef {
                            blob_id: format!("sha256:{content_hash}"),
                            content_digest: content_hash,
                            size_bytes,
                            media_type: artifact.mime_type,
                            codec: artifact.format,
                        }),
                        BTreeMap::from([(
                            String::new(),
                            ManagedExecutionOutputSource::Artifact { artifact_id },
                        )]),
                    )
                } else {
                    (
                        LogicalValue::ArtifactRef(ArtifactRef {
                            artifact_id: artifact_id.to_string(),
                            name: Some(artifact.name.clone()),
                            external_uri: artifact.external_uri,
                            content: None,
                        }),
                        BTreeMap::new(),
                    )
                };
                execution_outputs::create_execution_output_tx(
                    &mut tx,
                    ExecutionOutputCreate {
                        owner: ExecutionOutputOwner::Attempt(execution_attempt_id),
                        lab_id,
                        run_id,
                        node_id: node_id.clone(),
                        output_name: output_name.clone(),
                        resolution_origin: "seeded".to_string(),
                        effective_cache_key: Some(effective_cache_key.clone()),
                        // Reusing the same explicit seed is the same upstream
                        // generation even though each Run owns a fresh artifact
                        // occurrence.
                        output_generation_id: artifact_id,
                        value,
                        name: Some(artifact.name),
                        tags: artifact.tags,
                        metadata: artifact.metadata,
                        source_execution_output_id: None,
                        code_sha: code_sha.map(str::to_string),
                        blob_sources,
                    },
                )
                .await?
            }
        };

        validate_output(&created).map_err(StoreError::Validation)?;
        event_outputs.push(attempt_output_event(&created)?);
    }

    let now = Utc::now();
    sqlx::query!(
        r#"
        UPDATE execution_attempts
        SET status = 'succeeded',
            resolution = 'seeded',
            effective_cache_key = $3,
            compute_pool_id = COALESCE($4, compute_pool_id),
            last_observed_at = $2
        WHERE id = $1
        "#,
        execution_attempt_id,
        now,
        effective_cache_key.clone(),
        compute_pool_id,
    )
    .execute(&mut *tx)
    .await?;

    complete_attempt_tx(&mut tx, execution_attempt_id, now).await?;

    let event_name = format!("node/{node_id}");
    insert_attempt_event_tx(
        &mut tx,
        run_id,
        execution_attempt_id,
        "attempt_status",
        Some(&event_name),
        Some(&node_id),
        attempt_status_event_payload(
            AttemptStatus::Succeeded,
            None,
            Some("seeded"),
            Some(&effective_cache_key),
            &event_outputs,
        ),
    )
    .await?;
    record_attempt_command_idempotency(
        &mut tx,
        request_id,
        "apply_seeded_output_reuse",
        &command_scope,
        run_id,
        AttemptStatus::Succeeded,
        now,
    )
    .await?;
    tx.commit().await?;
    Ok(SeededOutputReuseApplyOutcome::Applied(
        AttemptTransitionOutcome {
            execution_attempt_id,
            run_id,
            node_id,
            attempt_number,
            status: AttemptStatus::Succeeded,
            idempotent_replay: false,
        },
    ))
}

async fn cached_output_reuse_plan_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_attempt_id: Uuid,
    effective_cache_key: Option<&str>,
    required_output_names: &[String],
) -> Result<CachedOutputReusePlan, StoreError> {
    let (run_id, node_id, lab_id) = target_attempt_context(tx, execution_attempt_id).await?;
    let effective_cache_key = normalized_cache_key(effective_cache_key);
    let source_outputs = if let Some(key) = effective_cache_key.as_deref() {
        execution_outputs::list_latest_reusable_execution_outputs_by_output_name_tx(tx, lab_id, key)
            .await?
    } else {
        Vec::new()
    };
    let available_output_names = source_outputs
        .iter()
        .map(|output| output.output_name.clone())
        .collect::<Vec<_>>();
    let decision = plan_node_resolution(
        ResolutionPolicy::Cache,
        ResolutionFacts {
            effective_cache_key: effective_cache_key.as_deref(),
            required_output_names,
            available_output_names: Some(&available_output_names),
            ..Default::default()
        },
    );
    let is_reusable = decision.action == ResolutionAction::ReuseCache;
    let required_output_names = required_output_names
        .iter()
        .filter_map(|name| {
            let normalized = name.trim();
            (!normalized.is_empty()).then_some(normalized)
        })
        .collect::<std::collections::BTreeSet<_>>();
    let source_outputs = if !is_reusable {
        Vec::new()
    } else if required_output_names.is_empty() {
        source_outputs
    } else {
        source_outputs
            .into_iter()
            .filter(|output| required_output_names.contains(output.output_name.as_str()))
            .collect()
    };
    Ok(CachedOutputReusePlan {
        execution_attempt_id,
        lab_id,
        run_id,
        node_id,
        effective_cache_key,
        is_reusable,
        missing_required_output_names: decision.missing_required_output_names,
        source_outputs,
    })
}

async fn target_attempt_context(
    tx: &mut Transaction<'_, Postgres>,
    execution_attempt_id: Uuid,
) -> Result<(Uuid, String, Uuid), StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT execution_attempts.run_id,
               execution_attempts.node_id,
               runs.lab_id
        FROM execution_attempts
        JOIN runs ON runs.id = execution_attempts.run_id
        WHERE execution_attempts.id = $1
        "#,
        execution_attempt_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    row.map(|row| (row.run_id, row.node_id, row.lab_id))
        .ok_or(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        })
}

fn normalized_cache_key(value: Option<&str>) -> Option<String> {
    value.and_then(|raw| {
        let normalized = raw.trim();
        if normalized.is_empty() {
            None
        } else {
            Some(normalized.to_string())
        }
    })
}
