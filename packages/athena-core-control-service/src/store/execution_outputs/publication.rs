//! Construct engine outputs atomically from admitted runtime input identities.
//! Only metadata is traversed; bulk bytes stay in managed storage.

use super::*;
use athena_core_control::{
    logical_value::{EncodedValueBody, LogicalValue, ObjectField},
    runtime_input::RuntimeInput,
};

/// Resolve immutable source metadata before application-layer size planning and
/// uploads. Publication re-locks every source before adopting the planned value.
pub(in crate::store) async fn prepare_execution_output_publication(
    pool: &PgPool,
    input: &RuntimeInput,
    lab_id: Uuid,
) -> Result<ExecutionOutputPublication, StoreError> {
    input.validate("output").map_err(StoreError::Validation)?;
    let mut ids = BTreeSet::new();
    input.collect_execution_output_ids(&mut ids);
    let mut tx = pool.begin().await?;
    if input.has_durable_references() {
        super::super::run_locking::lock_lab_storage_tx(&mut tx, lab_id).await?;
    } else {
        super::super::lab_access::lock_lab_scope_tx(&mut tx, lab_id).await?;
    }
    let mut outputs = BTreeMap::new();
    for id in ids {
        let output = get_execution_output_tx(&mut tx, id).await?;
        if output.deleted_at.is_some() || output.lab_id != lab_id {
            return Err(StoreError::Conflict(format!(
                "Execution output {id} is unavailable"
            )));
        }
        outputs.insert(id, output);
    }
    let mut blob_sources = BTreeMap::new();
    let mut value = resolve_publication_input(&outputs, input, "", &mut blob_sources)?;
    // Planning must account for authoritative artifact annotations, not just
    // caller-supplied IDs. Publication validates them again before committing.
    super::super::execution_inputs::validate_value_tx(&mut tx, lab_id, &mut value).await?;
    tx.commit().await?;
    let source_execution_output_id = match input {
        RuntimeInput::ExistingExecutionOutput(id) => Some(*id),
        _ => None,
    };
    Ok(ExecutionOutputPublication {
        value,
        blob_sources,
        source_outputs: outputs.into_values().collect(),
        source_execution_output_id,
    })
}

pub(in crate::store) async fn publish_execution_output(
    pool: &PgPool,
    authority: RunMutationAuthority,
    validate_output: ExecutionOutputValidator,
    request_id: &str,
    publication: &ExecutionOutputPublication,
    target: ExecutionOutputTarget,
) -> Result<ExecutionOutputCommandOutcome, StoreError> {
    publication
        .value
        .validate("output")
        .map_err(StoreError::Validation)?;
    let scope = execution_output_create_scope(target.run_id, &target.node_id, &target.output_name);
    let mut tx = authority.begin_for_run(pool, target.run_id).await?;
    if let Some(output) =
        idempotent_execution_output_replay(&mut tx, request_id, "create_execution_output", &scope)
            .await?
    {
        tx.commit().await?;
        return Ok(ExecutionOutputCommandOutcome {
            output,
            idempotent_replay: true,
        });
    }
    let run_id = target.run_id;
    let output =
        publish_execution_output_tx(&mut tx, validate_output, publication, target, false).await?;
    record_execution_output_idempotency(
        &mut tx,
        request_id,
        "create_execution_output",
        &scope,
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

// The caller holds the Run fence when publishing one page and its ordering row.
pub(super) async fn publish_execution_output_tx(
    tx: &mut Transaction<'_, Postgres>,
    validate_output: ExecutionOutputValidator,
    publication: &ExecutionOutputPublication,
    target: ExecutionOutputTarget,
    is_list_page: bool,
) -> Result<ExecutionOutputProjectionRow, StoreError> {
    if publication
        .source_outputs
        .iter()
        .any(|source| source.lab_id != target.lab_id)
    {
        return Err(StoreError::Forbidden(
            "Output sources must belong to the target lab".into(),
        ));
    }
    let source = publication.source_execution_output_id.and_then(|id| {
        publication
            .source_outputs
            .iter()
            .find(|output| output.execution_output_id == id)
    });
    let artifact_ids = super::super::execution_inputs::artifact_ids(&BTreeMap::from([(
        target.output_name.clone(),
        publication.value.clone(),
    )]))
    .into_iter()
    .map(|id| {
        Uuid::parse_str(&id)
            .map_err(|_| StoreError::Validation("output artifact_id must be a UUID".into()))
    })
    .collect::<Result<Vec<_>, _>>()?;
    super::super::lab_access::lock_lab_scope_tx(tx, target.lab_id).await?;
    super::super::run_locking::lock_run_storage_tx(tx, target.run_id).await?;
    if !lock_execution_output_reuse_sources_tx(tx, &publication.source_outputs, &artifact_ids)
        .await?
    {
        return Err(StoreError::Conflict(
            "An output selected for publication is unavailable".into(),
        ));
    }
    let output = create_execution_output_with_id_tx(
        tx,
        ExecutionOutputCreate {
            owner: target.owner,
            lab_id: target.lab_id,
            run_id: target.run_id,
            node_id: target.node_id,
            name: source
                .map(|source| source.name.clone())
                .unwrap_or_else(|| Some(target.output_name.clone())),
            output_name: target.output_name,
            resolution_origin: target.resolution_origin,
            effective_cache_key: target.effective_cache_key,
            output_generation_id: source
                .map(|source| source.output_generation_id)
                .unwrap_or_else(Uuid::new_v4),
            value: publication.value.clone(),
            blob_sources: publication.blob_sources.clone(),
            tags: source
                .map(|source| serde_json::from_value(source.tags.clone()))
                .transpose()
                .map_err(|error| StoreError::Conflict(error.to_string()))?
                .unwrap_or_default(),
            metadata: source
                .map(|source| source.metadata.clone())
                .unwrap_or_else(|| serde_json::json!({})),
            source_execution_output_id: publication.source_execution_output_id,
            code_sha: target.code_sha,
        },
        Uuid::new_v4(),
        is_list_page,
    )
    .await?;
    validate_output(&output).map_err(StoreError::Validation)?;
    Ok(output)
}

fn collect_blob_sources(
    value: &LogicalValue,
    path: &str,
    sources: &mut BTreeMap<String, ManagedExecutionOutputSource>,
) {
    match value {
        LogicalValue::BlobRef(_)
        | LogicalValue::Encoded(athena_core_control::logical_value::EncodedValue {
            body: EncodedValueBody::Blob(_),
            ..
        }) => {
            sources.insert(
                path.into(),
                ManagedExecutionOutputSource::ExistingManagedContent,
            );
        }
        LogicalValue::List(items) => {
            for (index, item) in items.iter().enumerate() {
                collect_blob_sources(item, &format!("{path}/{index}"), sources);
            }
        }
        LogicalValue::Object(fields) => {
            for field in fields {
                let segment = field.name.replace('~', "~0").replace('/', "~1");
                collect_blob_sources(&field.value, &format!("{path}/{segment}"), sources);
            }
        }
        _ => {}
    }
}

fn resolve_publication_input(
    outputs: &BTreeMap<Uuid, ExecutionOutputProjectionRow>,
    input: &RuntimeInput,
    path: &str,
    sources: &mut BTreeMap<String, ManagedExecutionOutputSource>,
) -> Result<LogicalValue, StoreError> {
    match input {
        RuntimeInput::NewValue(value) => {
            collect_blob_sources(value, path, sources);
            Ok(value.clone())
        }
        RuntimeInput::ExistingExecutionOutput(id) => {
            let output = outputs.get(id).expect("publication sources were collected");
            for reference in &output.references {
                if reference.content_hash.is_some() {
                    sources.insert(
                        format!("{path}{}", reference.path),
                        match reference.artifact_id {
                            Some(artifact_id) => {
                                ManagedExecutionOutputSource::Artifact { artifact_id }
                            }
                            None => ManagedExecutionOutputSource::ExistingManagedContent,
                        },
                    );
                }
            }
            Ok(output.value.clone())
        }
        RuntimeInput::List(items) => {
            let mut resolved = Vec::with_capacity(items.len());
            for (index, item) in items.iter().enumerate() {
                resolved.push(resolve_publication_input(
                    outputs,
                    item,
                    &format!("{path}/{index}"),
                    sources,
                )?);
            }
            Ok(LogicalValue::List(resolved))
        }
        RuntimeInput::Object(fields) => {
            let mut resolved = Vec::with_capacity(fields.len());
            for (name, item) in fields {
                let segment = name.replace('~', "~0").replace('/', "~1");
                resolved.push(ObjectField {
                    name: name.clone(),
                    value: resolve_publication_input(
                        outputs,
                        item,
                        &format!("{path}/{segment}"),
                        sources,
                    )?,
                });
            }
            Ok(LogicalValue::Object(resolved))
        }
    }
}
