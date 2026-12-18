use super::*;

pub(in crate::store) mod lists;
mod publication;
mod value;
pub(super) use lists::{
    append_output_list_page, begin_output_list, output_list_progress, read_output_list_page,
    resolve_output_value_path,
};
pub(super) use publication::{prepare_execution_output_publication, publish_execution_output};

struct ExecutionOutputDbRow {
    id: Uuid,
    owner_kind: String,
    execution_attempt_id: Option<Uuid>,
    lab_id: Uuid,
    run_id: Uuid,
    node_id: String,
    output_name: String,
    resolution_origin: String,
    effective_cache_key: Option<String>,
    output_generation_id: Uuid,
    value: serde_json::Value,
    references: serde_json::Value,
    name: Option<String>,
    tags: serde_json::Value,
    output_metadata: serde_json::Value,
    source_execution_output_id: Option<Uuid>,
    code_sha: Option<String>,
    deleted_at: Option<DateTime<Utc>>,
    deleted_reason: Option<String>,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TombstoneStorageRow {
    id: Uuid,
    lab_id: Uuid,
    run_id: Uuid,
    team_id: Uuid,
    path: Option<String>,
    content_hash: Option<String>,
}

pub(super) async fn create_execution_output(
    pool: &PgPool,
    request_id: &str,
    output: ExecutionOutputCreate,
) -> Result<ExecutionOutputCommandOutcome, StoreError> {
    let command_scope =
        execution_output_create_scope(output.run_id, &output.node_id, &output.output_name);
    let mut tx = pool.begin().await?;
    if let Some(output) = idempotent_execution_output_replay(
        &mut tx,
        request_id,
        "create_execution_output",
        &command_scope,
    )
    .await?
    {
        tx.commit().await?;
        return Ok(ExecutionOutputCommandOutcome {
            output,
            idempotent_replay: true,
        });
    }

    let run_id = output.run_id;
    let output = create_execution_output_tx(&mut tx, output).await?;
    record_execution_output_idempotency(
        &mut tx,
        request_id,
        "create_execution_output",
        &command_scope,
        run_id,
        output.execution_output_id,
    )
    .await?;
    tx.commit().await?;
    Ok(ExecutionOutputCommandOutcome {
        output,
        idempotent_replay: false,
    })
}

pub(super) async fn create_execution_output_tx(
    tx: &mut Transaction<'_, Postgres>,
    output: ExecutionOutputCreate,
) -> Result<ExecutionOutputProjectionRow, StoreError> {
    create_execution_output_with_id_tx(tx, output, Uuid::new_v4(), false).await
}

async fn create_execution_output_with_id_tx(
    tx: &mut Transaction<'_, Postgres>,
    mut output: ExecutionOutputCreate,
    execution_output_id: Uuid,
    is_list_page: bool,
) -> Result<ExecutionOutputProjectionRow, StoreError> {
    if output.output_generation_id.is_nil() {
        return Err(StoreError::Validation(
            "output_generation_id must be non-nil".into(),
        ));
    }
    output
        .value
        .validate("output")
        .map_err(StoreError::Validation)?;
    super::lab_access::lock_lab_scope_tx(tx, output.lab_id).await?;
    let _team_id = super::run_locking::lock_run_storage_tx(tx, output.run_id).await?;
    validate_execution_output_owner_tx(
        tx,
        output.owner,
        output.run_id,
        output.lab_id,
        &output.node_id,
    )
    .await?;
    let (references, uploads, value_links) =
        value::own_value(tx, execution_output_id, &mut output).await?;
    let value = serde_json::to_value(&output.value)
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    let tags = string_array_json(output.tags);
    sqlx::query!(
        r#"
        INSERT INTO execution_outputs (
            id, owner_kind, execution_attempt_id, lab_id, run_id, node_id,
            output_name, resolution_origin, effective_cache_key, output_generation_id,
            value, name, tags, output_metadata, source_execution_output_id, code_sha, is_list_page
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
        "#,
        execution_output_id,
        output.owner.kind(),
        output.owner.execution_attempt_id(),
        output.lab_id,
        output.run_id,
        &output.node_id,
        &output.output_name,
        &output.resolution_origin,
        output.effective_cache_key.as_deref(),
        output.output_generation_id,
        &value,
        output.name.as_deref(),
        &tags,
        &output.metadata,
        output.source_execution_output_id,
        output.code_sha.as_deref(),
        is_list_page,
    )
    .execute(&mut **tx)
    .await?;
    for (path, source_id) in value_links {
        sqlx::query!(
            "INSERT INTO execution_output_value_links (execution_output_id, path, source_execution_output_id) VALUES ($1, $2, $3)",
            execution_output_id, path, source_id,
        ).execute(&mut **tx).await?;
    }
    let mut visible_artifact_ids = BTreeSet::new();
    for reference in references {
        if let Some(artifact_id) = reference.artifact_id {
            visible_artifact_ids.insert(artifact_id);
        }
        sqlx::query!(
            "INSERT INTO execution_output_references (execution_output_id, path, artifact_id, content_hash) VALUES ($1, $2, $3, $4)",
            execution_output_id, &reference.path, reference.artifact_id, reference.content_hash.as_deref(),
        ).execute(&mut **tx).await?;
    }
    // Publishing references changes the destination run's artifact listing even
    // though the canonical artifacts retain their original ownership.
    for artifact_id in visible_artifact_ids {
        super::insert_event_tx(
            tx,
            output.run_id,
            "artifact_written",
            None,
            Some(&output.node_id),
            serde_json::json!({ "artifact_id": artifact_id.to_string() }),
        )
        .await?;
    }
    for upload_id in uploads {
        super::artifacts_write::link_upload_to_execution_output_tx(
            tx,
            upload_id,
            execution_output_id,
        )
        .await?;
    }
    get_execution_output_tx(tx, execution_output_id).await
}

pub(super) async fn clone_execution_output(
    pool: &PgPool,
    request_id: &str,
    source_execution_output_id: Uuid,
    mut target: ExecutionOutputTarget,
) -> Result<ExecutionOutputCommandOutcome, StoreError> {
    target.output_name = target.output_name.trim().to_string();
    if target.output_name.is_empty() {
        return Err(StoreError::Validation(
            "output_name must be non-empty".to_string(),
        ));
    }
    let command_scope = format!(
        "execution_output:clone:{source_execution_output_id}:{}:{}:{}",
        target.run_id, target.node_id, target.output_name
    );
    let mut tx = pool.begin().await?;
    if let Some(output) = idempotent_execution_output_replay(
        &mut tx,
        request_id,
        "clone_execution_output",
        &command_scope,
    )
    .await?
    {
        tx.commit().await?;
        return Ok(ExecutionOutputCommandOutcome {
            output,
            idempotent_replay: true,
        });
    }

    let source = get_execution_output_tx(&mut tx, source_execution_output_id).await?;
    let output = clone_execution_output_tx(&mut tx, &source, target.clone()).await?;
    record_execution_output_idempotency(
        &mut tx,
        request_id,
        "clone_execution_output",
        &command_scope,
        target.run_id,
        output.execution_output_id,
    )
    .await?;
    tx.commit().await?;
    Ok(ExecutionOutputCommandOutcome {
        output,
        idempotent_replay: false,
    })
}

pub(super) async fn clone_execution_output_tx(
    tx: &mut Transaction<'_, Postgres>,
    source: &ExecutionOutputProjectionRow,
    mut target: ExecutionOutputTarget,
) -> Result<ExecutionOutputProjectionRow, StoreError> {
    target.output_name = target.output_name.trim().to_string();
    if target.output_name.is_empty() {
        return Err(StoreError::Validation(
            "output_name must be non-empty".into(),
        ));
    }
    if source.lab_id != target.lab_id {
        return Err(StoreError::Forbidden(
            "Execution outputs can only be cloned within their owning lab".into(),
        ));
    }
    super::lab_access::lock_lab_scope_tx(tx, target.lab_id).await?;
    super::run_locking::lock_run_storage_tx(tx, target.run_id).await?;
    if !lock_execution_output_reuse_sources_tx(tx, std::slice::from_ref(source), &[]).await? {
        return Err(StoreError::Conflict(format!(
            "execution output {} is no longer available",
            source.execution_output_id
        )));
    }
    let blob_sources = source
        .references
        .iter()
        .filter(|reference| reference.content_hash.is_some())
        .map(|reference| {
            (
                reference.path.clone(),
                match reference.artifact_id {
                    Some(artifact_id) => ManagedExecutionOutputSource::Artifact { artifact_id },
                    None => ManagedExecutionOutputSource::ExistingManagedContent,
                },
            )
        })
        .collect();
    create_execution_output_tx(
        tx,
        ExecutionOutputCreate {
            owner: target.owner,
            lab_id: target.lab_id,
            run_id: target.run_id,
            node_id: target.node_id,
            output_name: target.output_name,
            resolution_origin: target.resolution_origin,
            effective_cache_key: target.effective_cache_key,
            output_generation_id: source.output_generation_id,
            value: source.value.clone(),
            name: source.name.clone(),
            tags: serde_json::from_value(source.tags.clone())
                .map_err(|error| StoreError::Conflict(error.to_string()))?,
            metadata: source.metadata.clone(),
            source_execution_output_id: Some(source.execution_output_id),
            code_sha: target.code_sha,
            blob_sources,
        },
    )
    .await
}

/// Lock a complete reuse source set in the same artifact-then-output UUID
/// order used by deletion. Batch reuse must establish this order before it
/// materializes any one output; otherwise output-name ordering can deadlock
/// with a source Run or artifact deletion touching the same rows.
/// Returns false only for confirmed disappearance. Changed ownership is an
/// integrity error; callers decide whether absence is optional or required.
pub(super) async fn lock_execution_output_reuse_sources_tx(
    tx: &mut Transaction<'_, Postgres>,
    source_outputs: &[ExecutionOutputProjectionRow],
    explicit_artifact_ids: &[Uuid],
) -> Result<bool, StoreError> {
    let mut artifact_ids = explicit_artifact_ids
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    for source in source_outputs {
        artifact_ids.extend(
            source
                .references
                .iter()
                .filter_map(|reference| reference.artifact_id),
        );
    }
    let artifact_ids = artifact_ids.into_iter().collect::<Vec<_>>();
    if !artifact_ids.is_empty() {
        let locked_artifact_ids = sqlx::query_scalar!(
            r#"
            SELECT id AS "id!"
            FROM artifacts
            WHERE id = ANY($1)
            ORDER BY id
            FOR KEY SHARE
            "#,
            &artifact_ids,
        )
        .fetch_all(&mut **tx)
        .await?;
        if locked_artifact_ids != artifact_ids {
            return Ok(false);
        }
    }

    let expected_outputs = source_outputs
        .iter()
        .map(|source| {
            (
                source.execution_output_id,
                (
                    &source.value,
                    serde_json::to_value(&source.references).expect("reference rows serialize"),
                ),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let output_ids = expected_outputs.keys().copied().collect::<Vec<_>>();
    if output_ids.is_empty() {
        return Ok(true);
    }
    let locked_outputs = sqlx::query!(
        r#"
        SELECT id, value, deleted_at,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('path', path, 'artifact_id', artifact_id, 'content_hash', content_hash) ORDER BY path)
                      FROM execution_output_references WHERE execution_output_id = execution_outputs.id), '[]'::jsonb) AS "references!"
        FROM execution_outputs
        WHERE id = ANY($1)
        ORDER BY id
        FOR SHARE
        "#,
        &output_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    for row in &locked_outputs {
        if row.deleted_at.is_some() {
            continue;
        }
        // JSONB normalizes numeric spelling (for example 1e-8 to 0.00000001).
        // Compare the same domain representation used when selecting sources;
        // reference ownership remains an independent integrity check.
        let value: athena_core_control::logical_value::LogicalValue =
            serde_json::from_value(row.value.clone()).map_err(|error| {
                StoreError::Conflict(format!("Invalid execution output {}: {error}", row.id))
            })?;
        if expected_outputs.get(&row.id) != Some(&(&value, row.references.clone())) {
            return Err(StoreError::Conflict(
                "An execution output selected for reuse changed its artifact ownership".to_string(),
            ));
        }
    }
    Ok(locked_outputs.len() == output_ids.len()
        && locked_outputs.iter().all(|row| row.deleted_at.is_none()))
}

async fn validate_execution_output_owner_tx(
    tx: &mut Transaction<'_, Postgres>,
    owner: ExecutionOutputOwner,
    run_id: Uuid,
    lab_id: Uuid,
    node_id: &str,
) -> Result<(), StoreError> {
    if owner == ExecutionOutputOwner::Run {
        if node_id != RUN_OUTPUT_NODE_ID {
            return Err(StoreError::Validation(format!(
                "run-owned execution outputs must use node {RUN_OUTPUT_NODE_ID}"
            )));
        }
        let owner_lab_id: Option<Uuid> = sqlx::query_scalar!(
            r#"
            SELECT lab_id FROM runs WHERE id = $1
            FOR UPDATE OF runs
            "#,
            run_id
        )
        .fetch_optional(&mut **tx)
        .await?;
        let Some(owner_lab_id) = owner_lab_id else {
            return Err(StoreError::NotFound {
                entity: "Run",
                id: run_id,
            });
        };
        if owner_lab_id != lab_id {
            return Err(StoreError::Validation(format!(
                "run-owned execution output does not belong to run {run_id} and lab {lab_id}"
            )));
        }
        return Ok(());
    }
    let ExecutionOutputOwner::Attempt(execution_attempt_id) = owner else {
        unreachable!("run output owner returned above")
    };
    let row = sqlx::query!(
        r#"
        SELECT execution_attempts.run_id, execution_attempts.node_id, runs.lab_id
        FROM execution_attempts
        JOIN runs ON runs.id = execution_attempts.run_id
        WHERE execution_attempts.id = $1
        FOR UPDATE OF execution_attempts
        "#,
        execution_attempt_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: execution_attempt_id,
        });
    };
    let owner_run_id = row.run_id;
    let owner_node_id = row.node_id;
    let owner_lab_id = row.lab_id;
    if owner_run_id != run_id || owner_lab_id != lab_id || owner_node_id != node_id {
        return Err(StoreError::Validation(format!(
            "execution output owner {execution_attempt_id} does not belong to node {node_id} in run {run_id} and lab {lab_id}"
        )));
    }
    Ok(())
}

pub(super) async fn tombstone_execution_outputs(
    pool: &PgPool,
    request_id: &str,
    mut execution_output_ids: Vec<Uuid>,
    reason: String,
) -> Result<TombstoneExecutionOutputsOutcome, StoreError> {
    execution_output_ids.sort();
    execution_output_ids.dedup();
    let command_scope = format!(
        "execution_output:tombstone:{}",
        execution_output_ids
            .iter()
            .map(Uuid::to_string)
            .collect::<Vec<_>>()
            .join(",")
    );
    let mut tx = pool.begin().await?;
    if let Some(tombstoned_count) =
        idempotent_tombstone_replay(&mut tx, request_id, &command_scope).await?
    {
        let outputs = list_execution_outputs_by_ids_tx(&mut tx, &execution_output_ids).await?;
        tx.commit().await?;
        return Ok(TombstoneExecutionOutputsOutcome {
            outputs,
            tombstoned_count,
        });
    }
    let run_ids: Vec<Uuid> = sqlx::query_scalar!(
        "SELECT DISTINCT run_id AS \"run_id!\" FROM execution_outputs WHERE id = ANY($1)",
        &execution_output_ids,
    )
    .fetch_all(&mut *tx)
    .await?;
    super::run_locking::lock_run_set_parent_first_tx(&mut tx, &run_ids).await?;
    let observed_live_rows = sqlx::query_as!(
        TombstoneStorageRow,
        "SELECT eo.id AS \"id!\", eo.lab_id AS \"lab_id!\", \
                eo.run_id AS \"run_id!\", labs.team_id AS \"team_id!\", \
                reference.path AS \"path?\", reference.content_hash \
         FROM execution_outputs eo \
         JOIN labs ON labs.id = eo.lab_id \
         LEFT JOIN execution_output_references reference ON reference.execution_output_id = eo.id \
         WHERE eo.id = ANY($1) AND eo.deleted_at IS NULL \
         ORDER BY eo.id, reference.path",
        &execution_output_ids,
    )
    .fetch_all(&mut *tx)
    .await?;
    let mut by_team = std::collections::BTreeMap::<Uuid, Vec<(Uuid, String, i64)>>::new();
    let mut managed_team_ids = Vec::new();
    for output in &observed_live_rows {
        managed_team_ids.push(output.team_id);
        if let Some(content_hash) = output.content_hash.as_ref() {
            by_team.entry(output.team_id).or_default().push((
                output.lab_id,
                content_hash.clone(),
                1,
            ));
        }
    }
    super::storage_usage::lock_team_storage_usages_tx(&mut tx, managed_team_ids).await?;
    super::storage_usage::acquire_storage_content_leases_tx(
        &mut tx,
        by_team.values().flatten().map(|(lab_id, content_hash, _)| {
            (
                super::storage_usage::StorageContentKind::ManagedArtifact,
                *lab_id,
                content_hash.clone(),
            )
        }),
    )
    .await?;
    let live_rows = sqlx::query_as!(
        TombstoneStorageRow,
        "SELECT eo.id AS \"id!\", eo.lab_id AS \"lab_id!\", \
                eo.run_id AS \"run_id!\", labs.team_id AS \"team_id!\", \
                reference.path AS \"path?\", reference.content_hash \
         FROM execution_outputs eo \
         JOIN labs ON labs.id = eo.lab_id \
         LEFT JOIN execution_output_references reference ON reference.execution_output_id = eo.id \
         WHERE eo.id = ANY($1) AND eo.deleted_at IS NULL \
         ORDER BY eo.id, reference.path \
         FOR UPDATE OF eo",
        &execution_output_ids,
    )
    .fetch_all(&mut *tx)
    .await?;
    if live_rows != observed_live_rows {
        return Err(StoreError::Conflict(
            "Execution outputs changed during tombstone".to_string(),
        ));
    }
    let live_output_ids = live_rows.iter().map(|output| output.id).collect::<Vec<_>>();
    super::runtime_call_pins::ensure_durable_sources_unpinned_tx(&mut tx, &[], &live_output_ids)
        .await?;
    for (team_id, references) in by_team {
        super::artifacts_write::release_managed_blob_references_tx(&mut tx, team_id, references)
            .await?;
    }
    let now = Utc::now();
    let result = sqlx::query!(
        r#"
        UPDATE execution_outputs
        SET deleted_at = $2,
            deleted_reason = $3
        WHERE id = ANY($1)
          AND deleted_at IS NULL
        "#,
        &execution_output_ids,
        now,
        reason,
    )
    .execute(&mut *tx)
    .await?;
    let tombstoned_count = u32::try_from(result.rows_affected()).unwrap_or(u32::MAX);
    // Tombstones release borrowed values and private pages. The root tombstone
    // remains inspectable; ordinary retained-output collection reclaims pages.
    sqlx::query!(
        "DELETE FROM execution_output_value_links WHERE execution_output_id = ANY($1)",
        &execution_output_ids
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "DELETE FROM execution_output_list_pages WHERE list_output_id = ANY($1)",
        &execution_output_ids
    )
    .execute(&mut *tx)
    .await?;
    record_tombstone_idempotency(&mut tx, request_id, &command_scope, tombstoned_count).await?;
    let outputs = list_execution_outputs_by_ids_tx(&mut tx, &execution_output_ids).await?;
    let scopes = observed_live_rows
        .iter()
        .map(|row| (row.lab_id, row.team_id))
        .collect::<std::collections::BTreeSet<_>>();
    for (lab_id, team_id) in scopes {
        super::retained_run_values::collect_unreferenced_tx(&mut tx, lab_id, team_id).await?;
    }
    tx.commit().await?;
    Ok(TombstoneExecutionOutputsOutcome {
        outputs,
        tombstoned_count,
    })
}

pub(super) async fn get_execution_output(
    pool: &PgPool,
    execution_output_id: Uuid,
) -> Result<ExecutionOutputProjectionRow, StoreError> {
    let mut tx = pool.begin().await?;
    let output = get_execution_output_tx(&mut tx, execution_output_id).await?;
    tx.commit().await?;
    Ok(output)
}

pub(super) async fn load_run_input_outputs(
    pool: &PgPool,
    lab_id: Uuid,
    execution_output_ids: &[Uuid],
) -> Result<Vec<RunInputOutputProjectionRow>, StoreError> {
    if execution_output_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query!(
        r#"
        SELECT id, value FROM execution_outputs
        WHERE id = ANY($1) AND lab_id = $2 AND deleted_at IS NULL
        ORDER BY id
        "#,
        execution_output_ids,
        lab_id,
    )
    .fetch_all(pool)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(RunInputOutputProjectionRow {
                execution_output_id: row.id,
                value: serde_json::from_value(row.value)
                    .map_err(|error| StoreError::Conflict(error.to_string()))?,
            })
        })
        .collect()
}

pub(super) async fn list_execution_outputs(
    pool: &PgPool,
    run_id: Uuid,
    node_id: Option<&str>,
    include_deleted: bool,
) -> Result<Vec<ExecutionOutputProjectionRow>, StoreError> {
    let rows = if let Some(node_id) = node_id {
        if include_deleted {
            sqlx::query_as!(
                ExecutionOutputDbRow,
                r#"
                SELECT execution_outputs.id, execution_outputs.owner_kind, execution_outputs.execution_attempt_id, execution_outputs.lab_id, execution_outputs.run_id, execution_outputs.node_id, execution_outputs.output_name, execution_outputs.resolution_origin, execution_outputs.effective_cache_key, execution_outputs.output_generation_id, execution_outputs.value, execution_outputs.name, execution_outputs.tags, execution_outputs.output_metadata, execution_outputs.source_execution_output_id, execution_outputs.code_sha, execution_outputs.deleted_at, execution_outputs.deleted_reason, execution_outputs.created_at,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('path', reference.path, 'artifact_id', reference.artifact_id, 'content_hash', reference.content_hash) ORDER BY reference.path)
                      FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id), '[]'::jsonb) AS "references!"
        FROM execution_outputs
                WHERE NOT is_list_page AND run_id = $1 AND node_id = $2
                ORDER BY created_at DESC, id DESC
                "#,
                run_id,
                node_id
            )
            .fetch_all(pool)
            .await?
        } else {
            sqlx::query_as!(
                ExecutionOutputDbRow,
                r#"
                SELECT execution_outputs.id, execution_outputs.owner_kind, execution_outputs.execution_attempt_id, execution_outputs.lab_id, execution_outputs.run_id, execution_outputs.node_id, execution_outputs.output_name, execution_outputs.resolution_origin, execution_outputs.effective_cache_key, execution_outputs.output_generation_id, execution_outputs.value, execution_outputs.name, execution_outputs.tags, execution_outputs.output_metadata, execution_outputs.source_execution_output_id, execution_outputs.code_sha, execution_outputs.deleted_at, execution_outputs.deleted_reason, execution_outputs.created_at,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('path', reference.path, 'artifact_id', reference.artifact_id, 'content_hash', reference.content_hash) ORDER BY reference.path)
                      FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id), '[]'::jsonb) AS "references!"
        FROM execution_outputs
                WHERE NOT is_list_page AND run_id = $1 AND node_id = $2 AND deleted_at IS NULL
                ORDER BY created_at DESC, id DESC
                "#,
                run_id,
                node_id
            )
            .fetch_all(pool)
            .await?
        }
    } else if include_deleted {
        sqlx::query_as!(
            ExecutionOutputDbRow,
            r#"
            SELECT execution_outputs.id, execution_outputs.owner_kind, execution_outputs.execution_attempt_id, execution_outputs.lab_id, execution_outputs.run_id, execution_outputs.node_id, execution_outputs.output_name, execution_outputs.resolution_origin, execution_outputs.effective_cache_key, execution_outputs.output_generation_id, execution_outputs.value, execution_outputs.name, execution_outputs.tags, execution_outputs.output_metadata, execution_outputs.source_execution_output_id, execution_outputs.code_sha, execution_outputs.deleted_at, execution_outputs.deleted_reason, execution_outputs.created_at,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('path', reference.path, 'artifact_id', reference.artifact_id, 'content_hash', reference.content_hash) ORDER BY reference.path)
                      FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id), '[]'::jsonb) AS "references!"
        FROM execution_outputs
            WHERE NOT is_list_page AND run_id = $1
            ORDER BY created_at DESC, id DESC
            "#,
            run_id
        )
        .fetch_all(pool)
        .await?
    } else {
        sqlx::query_as!(
            ExecutionOutputDbRow,
            r#"
            SELECT execution_outputs.id, execution_outputs.owner_kind, execution_outputs.execution_attempt_id, execution_outputs.lab_id, execution_outputs.run_id, execution_outputs.node_id, execution_outputs.output_name, execution_outputs.resolution_origin, execution_outputs.effective_cache_key, execution_outputs.output_generation_id, execution_outputs.value, execution_outputs.name, execution_outputs.tags, execution_outputs.output_metadata, execution_outputs.source_execution_output_id, execution_outputs.code_sha, execution_outputs.deleted_at, execution_outputs.deleted_reason, execution_outputs.created_at,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('path', reference.path, 'artifact_id', reference.artifact_id, 'content_hash', reference.content_hash) ORDER BY reference.path)
                      FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id), '[]'::jsonb) AS "references!"
        FROM execution_outputs
            WHERE NOT is_list_page AND run_id = $1 AND deleted_at IS NULL
            ORDER BY created_at DESC, id DESC
            "#,
            run_id
        )
        .fetch_all(pool)
        .await?
    };
    rows.into_iter()
        .map(execution_output_projection_from_db)
        .collect()
}

pub(super) async fn get_latest_execution_output(
    pool: &PgPool,
    run_id: Uuid,
    node_id: &str,
    output_name: &str,
) -> Result<Option<ExecutionOutputProjectionRow>, StoreError> {
    let row = sqlx::query_as!(
        ExecutionOutputDbRow,
        r#"
        SELECT execution_outputs.id, execution_outputs.owner_kind,
            execution_outputs.execution_attempt_id, execution_outputs.lab_id,
            execution_outputs.run_id, execution_outputs.node_id, execution_outputs.output_name,
            execution_outputs.resolution_origin, execution_outputs.effective_cache_key,
            execution_outputs.output_generation_id, execution_outputs.value,
            execution_outputs.name, execution_outputs.tags, execution_outputs.output_metadata,
            execution_outputs.source_execution_output_id, execution_outputs.code_sha,
            execution_outputs.deleted_at, execution_outputs.deleted_reason, execution_outputs.created_at,
            COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'path', reference.path, 'artifact_id', reference.artifact_id,
                    'content_hash', reference.content_hash
                ) ORDER BY reference.path)
                FROM execution_output_references reference
                WHERE reference.execution_output_id = execution_outputs.id
            ), '[]'::jsonb) AS "references!"
        FROM execution_outputs
        WHERE NOT is_list_page AND run_id = $1 AND node_id = $2
          AND deleted_at IS NULL AND trim(output_name) != '' AND output_name = $3
        ORDER BY created_at DESC, id DESC
        LIMIT 1
        "#,
        run_id,
        node_id,
        output_name,
    )
    .fetch_optional(pool)
    .await?;
    row.map(execution_output_projection_from_db).transpose()
}

pub(super) async fn get_latest_execution_output_id(
    pool: &PgPool,
    run_id: Uuid,
    node_id: &str,
    output_name: &str,
) -> Result<Option<Uuid>, StoreError> {
    sqlx::query_scalar!(
        r#"
        SELECT id FROM execution_outputs
        WHERE NOT is_list_page AND run_id = $1 AND node_id = $2
          AND deleted_at IS NULL AND trim(output_name) != '' AND output_name = $3
        ORDER BY created_at DESC, id DESC
        LIMIT 1
        "#,
        run_id,
        node_id,
        output_name,
    )
    .fetch_optional(pool)
    .await
    .map_err(Into::into)
}

pub(super) async fn list_latest_execution_outputs_by_output_name(
    pool: &PgPool,
    run_id: Uuid,
    node_id: &str,
    include_deleted: bool,
) -> Result<Vec<ExecutionOutputProjectionRow>, StoreError> {
    let rows = if include_deleted {
        sqlx::query_as!(
            ExecutionOutputDbRow,
            r#"
            SELECT latest.*
            FROM (
                SELECT DISTINCT ON (output_name) execution_outputs.id, execution_outputs.owner_kind, execution_outputs.execution_attempt_id, execution_outputs.lab_id, execution_outputs.run_id, execution_outputs.node_id, execution_outputs.output_name, execution_outputs.resolution_origin, execution_outputs.effective_cache_key, execution_outputs.output_generation_id, execution_outputs.value, execution_outputs.name, execution_outputs.tags, execution_outputs.output_metadata, execution_outputs.source_execution_output_id, execution_outputs.code_sha, execution_outputs.deleted_at, execution_outputs.deleted_reason, execution_outputs.created_at,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('path', reference.path, 'artifact_id', reference.artifact_id, 'content_hash', reference.content_hash) ORDER BY reference.path)
                      FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id), '[]'::jsonb) AS "references!"
                FROM execution_outputs
                WHERE NOT is_list_page AND run_id = $1
                  AND node_id = $2
                  AND trim(output_name) != ''
                ORDER BY output_name ASC, created_at DESC, id DESC
            ) AS latest
            ORDER BY latest.created_at DESC, latest.id DESC
            "#,
            run_id,
            node_id
        )
        .fetch_all(pool)
        .await?
    } else {
        sqlx::query_as!(
            ExecutionOutputDbRow,
            r#"
            SELECT latest.*
            FROM (
                SELECT DISTINCT ON (output_name) execution_outputs.id, execution_outputs.owner_kind, execution_outputs.execution_attempt_id, execution_outputs.lab_id, execution_outputs.run_id, execution_outputs.node_id, execution_outputs.output_name, execution_outputs.resolution_origin, execution_outputs.effective_cache_key, execution_outputs.output_generation_id, execution_outputs.value, execution_outputs.name, execution_outputs.tags, execution_outputs.output_metadata, execution_outputs.source_execution_output_id, execution_outputs.code_sha, execution_outputs.deleted_at, execution_outputs.deleted_reason, execution_outputs.created_at,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('path', reference.path, 'artifact_id', reference.artifact_id, 'content_hash', reference.content_hash) ORDER BY reference.path)
                      FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id), '[]'::jsonb) AS "references!"
                FROM execution_outputs
                WHERE NOT is_list_page AND run_id = $1
                  AND node_id = $2
                  AND deleted_at IS NULL
                  AND trim(output_name) != ''
                ORDER BY output_name ASC, created_at DESC, id DESC
            ) AS latest
            ORDER BY latest.created_at DESC, latest.id DESC
            "#,
            run_id,
            node_id
        )
        .fetch_all(pool)
        .await?
    };
    rows.into_iter()
        .map(execution_output_projection_from_db)
        .collect()
}

pub(super) async fn list_execution_outputs_for_artifact(
    pool: &PgPool,
    artifact_id: Uuid,
    include_deleted: bool,
) -> Result<Vec<ExecutionOutputProjectionRow>, StoreError> {
    let rows = if include_deleted {
        sqlx::query_as!(
            ExecutionOutputDbRow,
            r#"
            SELECT execution_outputs.id, execution_outputs.owner_kind, execution_outputs.execution_attempt_id, execution_outputs.lab_id, execution_outputs.run_id, execution_outputs.node_id, execution_outputs.output_name, execution_outputs.resolution_origin, execution_outputs.effective_cache_key, execution_outputs.output_generation_id, execution_outputs.value, execution_outputs.name, execution_outputs.tags, execution_outputs.output_metadata, execution_outputs.source_execution_output_id, execution_outputs.code_sha, execution_outputs.deleted_at, execution_outputs.deleted_reason, execution_outputs.created_at,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('path', reference.path, 'artifact_id', reference.artifact_id, 'content_hash', reference.content_hash) ORDER BY reference.path)
                      FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id), '[]'::jsonb) AS "references!"
        FROM execution_outputs
            WHERE NOT is_list_page AND EXISTS (SELECT 1 FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id AND reference.artifact_id = $1)
            ORDER BY created_at DESC, id DESC
            "#,
            artifact_id
        )
        .fetch_all(pool)
        .await?
    } else {
        sqlx::query_as!(
            ExecutionOutputDbRow,
            r#"
            SELECT execution_outputs.id, execution_outputs.owner_kind, execution_outputs.execution_attempt_id, execution_outputs.lab_id, execution_outputs.run_id, execution_outputs.node_id, execution_outputs.output_name, execution_outputs.resolution_origin, execution_outputs.effective_cache_key, execution_outputs.output_generation_id, execution_outputs.value, execution_outputs.name, execution_outputs.tags, execution_outputs.output_metadata, execution_outputs.source_execution_output_id, execution_outputs.code_sha, execution_outputs.deleted_at, execution_outputs.deleted_reason, execution_outputs.created_at,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('path', reference.path, 'artifact_id', reference.artifact_id, 'content_hash', reference.content_hash) ORDER BY reference.path)
                      FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id), '[]'::jsonb) AS "references!"
        FROM execution_outputs
            WHERE NOT is_list_page AND EXISTS (SELECT 1 FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id AND reference.artifact_id = $1)
              AND deleted_at IS NULL
            ORDER BY created_at DESC, id DESC
            "#,
            artifact_id
        )
        .fetch_all(pool)
        .await?
    };
    rows.into_iter()
        .map(execution_output_projection_from_db)
        .collect()
}

pub(super) async fn list_reusable_execution_outputs(
    pool: &PgPool,
    lab_id: Uuid,
    effective_cache_key: &str,
) -> Result<Vec<ExecutionOutputProjectionRow>, StoreError> {
    let rows = sqlx::query_as!(
        ExecutionOutputDbRow,
        r#"
        SELECT execution_outputs.id, execution_outputs.owner_kind, execution_outputs.execution_attempt_id, execution_outputs.lab_id, execution_outputs.run_id, execution_outputs.node_id, execution_outputs.output_name, execution_outputs.resolution_origin, execution_outputs.effective_cache_key, execution_outputs.output_generation_id, execution_outputs.value, execution_outputs.name, execution_outputs.tags, execution_outputs.output_metadata, execution_outputs.source_execution_output_id, execution_outputs.code_sha, execution_outputs.deleted_at, execution_outputs.deleted_reason, execution_outputs.created_at,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('path', reference.path, 'artifact_id', reference.artifact_id, 'content_hash', reference.content_hash) ORDER BY reference.path)
                      FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id), '[]'::jsonb) AS "references!"
        FROM execution_outputs
        JOIN execution_attempts
          ON execution_attempts.id = execution_outputs.execution_attempt_id
        WHERE NOT execution_outputs.is_list_page AND execution_outputs.effective_cache_key = $1
          AND execution_outputs.lab_id = $2
          AND execution_outputs.deleted_at IS NULL
          AND execution_attempts.status = 'succeeded'
        ORDER BY execution_outputs.created_at DESC, execution_outputs.id DESC
        "#,
        effective_cache_key,
        lab_id
    )
    .fetch_all(pool)
    .await?;
    rows.into_iter()
        .map(execution_output_projection_from_db)
        .collect()
}

pub(super) async fn list_latest_reusable_execution_outputs_by_output_name(
    pool: &PgPool,
    lab_id: Uuid,
    effective_cache_key: &str,
) -> Result<Vec<ExecutionOutputProjectionRow>, StoreError> {
    let mut tx = pool.begin().await?;
    let outputs = list_latest_reusable_execution_outputs_by_output_name_tx(
        &mut tx,
        lab_id,
        effective_cache_key,
    )
    .await?;
    tx.commit().await?;
    Ok(outputs)
}

pub(super) async fn list_latest_reusable_execution_outputs_by_output_name_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    effective_cache_key: &str,
) -> Result<Vec<ExecutionOutputProjectionRow>, StoreError> {
    let rows = sqlx::query_as!(
        ExecutionOutputDbRow,
        r#"
        SELECT latest.*
        FROM (
            SELECT DISTINCT ON (execution_outputs.output_name) execution_outputs.id, execution_outputs.owner_kind, execution_outputs.execution_attempt_id, execution_outputs.lab_id, execution_outputs.run_id, execution_outputs.node_id, execution_outputs.output_name, execution_outputs.resolution_origin, execution_outputs.effective_cache_key, execution_outputs.output_generation_id, execution_outputs.value, execution_outputs.name, execution_outputs.tags, execution_outputs.output_metadata, execution_outputs.source_execution_output_id, execution_outputs.code_sha, execution_outputs.deleted_at, execution_outputs.deleted_reason, execution_outputs.created_at,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('path', reference.path, 'artifact_id', reference.artifact_id, 'content_hash', reference.content_hash) ORDER BY reference.path)
                      FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id), '[]'::jsonb) AS "references!"
            FROM execution_outputs
            JOIN execution_attempts
              ON execution_attempts.id = execution_outputs.execution_attempt_id
                WHERE NOT execution_outputs.is_list_page AND execution_outputs.effective_cache_key = $1
              AND execution_outputs.lab_id = $2
              AND execution_outputs.deleted_at IS NULL
              AND execution_attempts.status = 'succeeded'
              AND trim(execution_outputs.output_name) != ''
            ORDER BY execution_outputs.output_name ASC,
                     execution_outputs.created_at DESC,
                     execution_outputs.id DESC
        ) AS latest
        ORDER BY latest.created_at DESC, latest.id DESC
        "#,
        effective_cache_key,
        lab_id
    )
    .fetch_all(&mut **tx)
    .await?;
    rows.into_iter()
        .map(execution_output_projection_from_db)
        .collect()
}

pub(super) async fn count_live_managed_execution_outputs(
    pool: &PgPool,
    lab_id: Uuid,
    content_hash: &str,
    exclude_execution_output_ids: &[Uuid],
) -> Result<i64, StoreError> {
    let count: i64 = sqlx::query_scalar!(
        r#"
        SELECT COUNT(*) AS "count!"
        FROM execution_output_references reference
        JOIN execution_outputs output ON output.id = reference.execution_output_id
        WHERE output.lab_id = $1 AND reference.content_hash = $2
          AND output.deleted_at IS NULL AND NOT (output.id = ANY($3))
        "#,
        lab_id,
        content_hash,
        exclude_execution_output_ids,
    )
    .fetch_one(pool)
    .await?;
    Ok(count)
}

pub(super) async fn count_execution_outputs_by_lab(
    pool: &PgPool,
    lab_ids: &[Uuid],
) -> Result<Vec<ExecutionOutputCountByLabRow>, StoreError> {
    if lab_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query!(
        r#"
        SELECT lab_id, COUNT(*)::bigint AS "count!"
        FROM execution_outputs
        WHERE NOT is_list_page AND lab_id = ANY($1)
        GROUP BY lab_id
        "#,
        lab_ids,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| ExecutionOutputCountByLabRow {
            lab_id: row.lab_id,
            count: row.count,
        })
        .collect())
}

fn execution_output_projection_from_db(
    row: ExecutionOutputDbRow,
) -> Result<ExecutionOutputProjectionRow, StoreError> {
    let owner = match (row.owner_kind.as_str(), row.execution_attempt_id) {
        ("attempt", Some(execution_attempt_id)) => {
            ExecutionOutputOwner::Attempt(execution_attempt_id)
        }
        ("run", None) => ExecutionOutputOwner::Run,
        _ => {
            return Err(StoreError::Conflict(format!(
                "execution output has invalid owner {}",
                row.owner_kind
            )))
        }
    };
    Ok(ExecutionOutputProjectionRow {
        execution_output_id: row.id,
        owner,
        lab_id: row.lab_id,
        run_id: row.run_id,
        node_id: row.node_id,
        output_name: row.output_name,
        resolution_origin: row.resolution_origin,
        effective_cache_key: row.effective_cache_key,
        output_generation_id: row.output_generation_id,
        value: serde_json::from_value(row.value).map_err(|error| {
            StoreError::Conflict(format!("invalid persisted output value: {error}"))
        })?,
        references: serde_json::from_value(row.references)
            .map_err(|error| StoreError::Conflict(format!("invalid output ownership: {error}")))?,
        name: row.name,
        tags: row.tags,
        metadata: row.output_metadata,
        source_execution_output_id: row.source_execution_output_id,
        code_sha: row.code_sha,
        deleted_at: row.deleted_at,
        deleted_reason: row.deleted_reason,
        created_at: row.created_at,
    })
}

pub(super) async fn get_execution_output_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_output_id: Uuid,
) -> Result<ExecutionOutputProjectionRow, StoreError> {
    let row = sqlx::query_as!(
        ExecutionOutputDbRow,
        r#"
        SELECT execution_outputs.id, execution_outputs.owner_kind, execution_outputs.execution_attempt_id, execution_outputs.lab_id, execution_outputs.run_id, execution_outputs.node_id, execution_outputs.output_name, execution_outputs.resolution_origin, execution_outputs.effective_cache_key, execution_outputs.output_generation_id, execution_outputs.value, execution_outputs.name, execution_outputs.tags, execution_outputs.output_metadata, execution_outputs.source_execution_output_id, execution_outputs.code_sha, execution_outputs.deleted_at, execution_outputs.deleted_reason, execution_outputs.created_at,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('path', reference.path, 'artifact_id', reference.artifact_id, 'content_hash', reference.content_hash) ORDER BY reference.path)
                      FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id), '[]'::jsonb) AS "references!"
        FROM execution_outputs
        WHERE id = $1
        "#,
        execution_output_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "ExecutionOutput",
            id: execution_output_id,
        });
    };
    execution_output_projection_from_db(row)
}

pub(super) async fn list_execution_outputs_for_attempt_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_attempt_id: Uuid,
) -> Result<Vec<ExecutionOutputProjectionRow>, StoreError> {
    let rows = sqlx::query_as!(
        ExecutionOutputDbRow,
        r#"
        SELECT execution_outputs.id, execution_outputs.owner_kind, execution_outputs.execution_attempt_id, execution_outputs.lab_id, execution_outputs.run_id, execution_outputs.node_id, execution_outputs.output_name, execution_outputs.resolution_origin, execution_outputs.effective_cache_key, execution_outputs.output_generation_id, execution_outputs.value, execution_outputs.name, execution_outputs.tags, execution_outputs.output_metadata, execution_outputs.source_execution_output_id, execution_outputs.code_sha, execution_outputs.deleted_at, execution_outputs.deleted_reason, execution_outputs.created_at,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('path', reference.path, 'artifact_id', reference.artifact_id, 'content_hash', reference.content_hash) ORDER BY reference.path)
                      FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id), '[]'::jsonb) AS "references!"
        FROM execution_outputs
        WHERE NOT is_list_page AND execution_attempt_id = $1
        ORDER BY created_at ASC, id ASC
        "#,
        execution_attempt_id
    )
    .fetch_all(&mut **tx)
    .await?;
    rows.into_iter()
        .map(execution_output_projection_from_db)
        .collect()
}

pub(super) async fn list_deleted_outputs_for_attempt_ids_tx(
    tx: &mut Transaction<'_, Postgres>,
    attempt_ids: &[Uuid],
) -> Result<Vec<ExecutionOutputProjectionRow>, StoreError> {
    let rows = sqlx::query_as!(
        ExecutionOutputDbRow,
        r#"
        SELECT execution_outputs.id, execution_outputs.owner_kind, execution_outputs.execution_attempt_id, execution_outputs.lab_id, execution_outputs.run_id, execution_outputs.node_id, execution_outputs.output_name, execution_outputs.resolution_origin, execution_outputs.effective_cache_key, execution_outputs.output_generation_id, execution_outputs.value, execution_outputs.name, execution_outputs.tags, execution_outputs.output_metadata, execution_outputs.source_execution_output_id, execution_outputs.code_sha, execution_outputs.deleted_at, execution_outputs.deleted_reason, execution_outputs.created_at,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('path', reference.path, 'artifact_id', reference.artifact_id, 'content_hash', reference.content_hash) ORDER BY reference.path)
                      FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id), '[]'::jsonb) AS "references!"
        FROM execution_outputs
        WHERE NOT is_list_page AND execution_attempt_id = ANY($1) AND deleted_at IS NOT NULL
        ORDER BY created_at DESC, id DESC
        "#,
        attempt_ids
    )
    .fetch_all(&mut **tx)
    .await?;
    rows.into_iter()
        .map(execution_output_projection_from_db)
        .collect()
}

async fn list_execution_outputs_by_ids_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_output_ids: &[Uuid],
) -> Result<Vec<ExecutionOutputProjectionRow>, StoreError> {
    if execution_output_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_as!(
        ExecutionOutputDbRow,
        r#"
        SELECT execution_outputs.id, execution_outputs.owner_kind, execution_outputs.execution_attempt_id, execution_outputs.lab_id, execution_outputs.run_id, execution_outputs.node_id, execution_outputs.output_name, execution_outputs.resolution_origin, execution_outputs.effective_cache_key, execution_outputs.output_generation_id, execution_outputs.value, execution_outputs.name, execution_outputs.tags, execution_outputs.output_metadata, execution_outputs.source_execution_output_id, execution_outputs.code_sha, execution_outputs.deleted_at, execution_outputs.deleted_reason, execution_outputs.created_at,
            COALESCE((SELECT jsonb_agg(jsonb_build_object('path', reference.path, 'artifact_id', reference.artifact_id, 'content_hash', reference.content_hash) ORDER BY reference.path)
                      FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id), '[]'::jsonb) AS "references!"
        FROM execution_outputs
        WHERE id = ANY($1)
        ORDER BY created_at DESC, id DESC
        "#,
        execution_output_ids
    )
    .fetch_all(&mut **tx)
    .await?;
    rows.into_iter()
        .map(execution_output_projection_from_db)
        .collect()
}

fn execution_output_create_scope(run_id: Uuid, node_id: &str, output_name: &str) -> String {
    format!("execution_output:create:{run_id}:{node_id}:{output_name}")
}

async fn idempotent_execution_output_replay(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_kind: &'static str,
    command_scope: &str,
) -> Result<Option<ExecutionOutputProjectionRow>, StoreError> {
    let raw_output_id = sqlx::query_scalar!(
        r#"
        SELECT result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = $2
          AND command_scope = $3
        FOR UPDATE
        "#,
        request_id,
        command_kind,
        command_scope,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(raw_output_id) = raw_output_id else {
        return Ok(None);
    };
    let output_id = decode_receipt(&raw_output_id)?;
    get_execution_output_tx(tx, output_id).await.map(Some)
}

async fn record_execution_output_idempotency(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_kind: &'static str,
    command_scope: &str,
    run_id: Uuid,
    execution_output_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys
          (request_id, command_kind, command_scope, run_id, result, created_at)
        VALUES ($1, $2, $3, $4, $5, $6)
        "#,
        request_id,
        command_kind,
        command_scope,
        run_id,
        encode_receipt(&execution_output_id)?,
        Utc::now(),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn idempotent_tombstone_replay(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
) -> Result<Option<u32>, StoreError> {
    let result: Option<serde_json::Value> = sqlx::query_scalar!(
        r#"
        SELECT result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = 'tombstone_execution_outputs'
          AND command_scope = $2
        FOR UPDATE
        "#,
        request_id,
        command_scope,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(raw_count) = result else {
        return Ok(None);
    };
    let tombstoned_count = decode_receipt(&raw_count)?;
    Ok(Some(tombstoned_count))
}

async fn record_tombstone_idempotency(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_scope: &str,
    tombstoned_count: u32,
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys
          (request_id, command_kind, command_scope, run_id, result, created_at)
        VALUES ($1, 'tombstone_execution_outputs', $2, $3, $4, $5)
        "#,
        request_id,
        command_scope,
        Option::<Uuid>::None,
        encode_receipt(&tombstoned_count)?,
        Utc::now(),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}
