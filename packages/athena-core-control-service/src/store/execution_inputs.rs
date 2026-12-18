//! Resolve admitted input identities to typed metadata without reading payloads.

use super::*;
use athena_core_control::{
    logical_value::{LogicalValue, ObjectField},
    runtime_input::RuntimeInput,
};

pub fn decode_inputs(
    value: &serde_json::Value,
) -> Result<BTreeMap<String, RuntimeInput>, StoreError> {
    let inputs: BTreeMap<String, RuntimeInput> = serde_json::from_value(value.clone())
        .map_err(|error| StoreError::Conflict(format!("invalid execution inputs: {error}")))?;
    for (name, input) in &inputs {
        input.validate(name).map_err(StoreError::Conflict)?;
    }
    Ok(inputs)
}

pub async fn resolve_inputs_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    inputs: &BTreeMap<String, RuntimeInput>,
) -> Result<BTreeMap<String, LogicalValue>, StoreError> {
    // Source reads share the retention fence before locking output/artifact
    // rows; collection cannot remove one half of a resolved value tree.
    if inputs.values().any(RuntimeInput::has_durable_references) {
        super::run_locking::lock_lab_storage_tx(tx, lab_id).await?;
    } else {
        super::lab_access::lock_lab_scope_tx(tx, lab_id).await?;
    }
    let mut values = BTreeMap::new();
    for (name, input) in inputs {
        let mut value = resolve_input_tx(tx, lab_id, input).await?;
        validate_value_tx(tx, lab_id, &mut value).await?;
        values.insert(name.clone(), value);
    }
    Ok(values)
}

async fn resolve_input_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    input: &RuntimeInput,
) -> Result<LogicalValue, StoreError> {
    match input {
        RuntimeInput::NewValue(value) => Ok(value.clone()),
        RuntimeInput::ExistingExecutionOutput(id) => {
            let row = sqlx::query!(
                "SELECT lab_id, value, deleted_at FROM execution_outputs WHERE id = $1 FOR SHARE",
                id,
            )
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "ExecutionOutput",
                id: *id,
            })?;
            if row.lab_id != lab_id {
                return Err(StoreError::Forbidden(
                    "Execution output is outside the input lab".into(),
                ));
            }
            if row.deleted_at.is_some() {
                return Err(StoreError::Conflict(format!(
                    "Execution output {id} was deleted"
                )));
            }
            serde_json::from_value(row.value)
                .map_err(|error| StoreError::Conflict(format!("invalid execution output: {error}")))
        }
        RuntimeInput::List(items) => {
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(Box::pin(resolve_input_tx(tx, lab_id, item)).await?);
            }
            Ok(LogicalValue::List(values))
        }
        RuntimeInput::Object(fields) => {
            let mut values = Vec::with_capacity(fields.len());
            for (name, input) in fields {
                values.push(ObjectField {
                    name: name.clone(),
                    value: Box::pin(resolve_input_tx(tx, lab_id, input)).await?,
                });
            }
            Ok(LogicalValue::Object(values))
        }
    }
}

pub(in crate::store) async fn validate_value_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    value: &mut LogicalValue,
) -> Result<(), StoreError> {
    match value {
        LogicalValue::ListRef(reference) => {
            super::execution_outputs::lists::validate_list_reference_tx(tx, lab_id, reference)
                .await?;
        }
        LogicalValue::ArtifactRef(reference) => {
            let id = Uuid::parse_str(&reference.artifact_id)
                .map_err(|_| StoreError::Conflict("input artifact_id must be a UUID".into()))?;
            let artifact = sqlx::query!(
                "SELECT lab_id, name, external_uri FROM artifacts WHERE id = $1 FOR SHARE",
                id,
            )
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Artifact",
                id,
            })?;
            if artifact.lab_id != lab_id {
                return Err(StoreError::Forbidden(
                    "Artifact is outside the input lab".into(),
                ));
            }
            if reference.content.is_some() {
                return Err(StoreError::Conflict(
                    "input ArtifactRef must identify the artifact without embedded content".into(),
                ));
            }
            reference.name = Some(artifact.name);
            reference.external_uri = artifact.external_uri;
        }
        LogicalValue::BlobRef(reference) => validate_blob_tx(tx, lab_id, reference).await?,
        LogicalValue::List(items) => {
            for item in items {
                Box::pin(validate_value_tx(tx, lab_id, item)).await?;
            }
        }
        LogicalValue::Object(fields) => {
            for field in fields {
                Box::pin(validate_value_tx(tx, lab_id, &mut field.value)).await?;
            }
        }
        LogicalValue::Encoded(encoded) => {
            if let athena_core_control::logical_value::EncodedValueBody::Blob(blob) = &encoded.body
            {
                validate_blob_tx(tx, lab_id, blob).await?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub fn artifact_ids(values: &BTreeMap<String, LogicalValue>) -> Vec<String> {
    fn visit(value: &LogicalValue, ids: &mut BTreeSet<String>) {
        match value {
            LogicalValue::ArtifactRef(reference) => {
                ids.insert(reference.artifact_id.clone());
            }
            LogicalValue::List(items) => {
                for item in items {
                    visit(item, ids);
                }
            }
            LogicalValue::Object(fields) => {
                for field in fields {
                    visit(&field.value, ids);
                }
            }
            _ => {}
        }
    }
    let mut ids = BTreeSet::new();
    for value in values.values() {
        visit(value, &mut ids);
    }
    ids.into_iter().collect()
}

async fn validate_blob_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    reference: &athena_core_control::logical_value::BlobRef,
) -> Result<(), StoreError> {
    if !athena_core_control::content_hash::is_content_hash(&reference.content_digest)
        || reference.blob_id != format!("sha256:{}", reference.content_digest)
    {
        return Err(StoreError::Conflict(
            "input blob must carry its canonical SHA-256 identity".into(),
        ));
    }
    let size = sqlx::query_scalar!(
                "SELECT size_bytes FROM managed_artifact_blobs WHERE lab_id = $1 AND content_hash = $2 FOR SHARE",
                lab_id, reference.content_digest,
            ).fetch_optional(&mut **tx).await?
                .ok_or_else(|| StoreError::Conflict("input blob has no tracked managed bytes".into()))?;
    if u64::try_from(size).ok() != Some(reference.size_bytes) {
        return Err(StoreError::Conflict(
            "input blob size does not match durable content".into(),
        ));
    }
    Ok(())
}

/// Authorize an exact output for either a Run launch or a dynamic block call.
/// Human callers already hold lab admission; actions can forward their consumed
/// calls and published outputs of independent Runs launched by their Run/node.
pub(crate) async fn authorize_output_input_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    authorization: &super::authorization::AuthorizationService,
    parent_run_id: Option<Uuid>,
    output_id: Uuid,
) -> Result<(), StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT output.lab_id, output.deleted_at, output.owner_kind,
               source_run.status AS run_status, attempt.status AS "attempt_status?",
               (output.value->>'kind' = 'list_ref'
                OR EXISTS (SELECT 1 FROM execution_output_value_links WHERE execution_output_id = output.id)
                OR EXISTS (SELECT 1 FROM execution_output_references reference
                       WHERE reference.execution_output_id = output.id
                         AND (reference.artifact_id IS NOT NULL OR reference.content_hash IS NOT NULL)))
                   AS "has_data!"
        FROM execution_outputs output
        JOIN runs source_run ON source_run.id = output.run_id
        LEFT JOIN execution_attempts attempt ON attempt.id = output.execution_attempt_id
        WHERE output.id = $1
        FOR KEY SHARE OF output
        "#,
        output_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "ExecutionOutput",
        id: output_id,
    })?;
    let complete = if row.owner_kind == "run" {
        row.run_status == "succeeded"
    } else {
        row.attempt_status.as_deref() == Some("succeeded")
    };
    if row.lab_id != lab_id || row.deleted_at.is_some() || !complete {
        return Err(StoreError::Forbidden(
            "Execution output is unavailable to this input".into(),
        ));
    }
    if let Some(run_id) = parent_run_id {
        super::lab_access::require_action_run_read_access_tx(
            tx,
            authorization,
            run_id,
            row.lab_id,
            super::lab_access::LabReadAction::Runs,
        )
        .await?;
        // A reference can contain protected artifact or blob data. Reuse must
        // exercise the same data permission as downloading that content.
        if row.has_data {
            super::lab_access::require_action_run_read_access_tx(
                tx,
                authorization,
                run_id,
                row.lab_id,
                super::lab_access::LabReadAction::Artifacts,
            )
            .await?;
        }
    }
    Ok(())
}

/// Adopt only uploads occurring in the prepared value tree. The placement
/// transaction owns both these references and the immutable worker inputs.
/// Uncommitted uploads remain reservations handled by ordinary upload cleanup.
pub(crate) async fn consume_prepared_uploads_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    attempt_id: Uuid,
    inputs: &BTreeMap<String, RuntimeInput>,
    uploads: &BTreeMap<String, Uuid>,
    sources: &BTreeMap<String, Uuid>,
) -> Result<(), StoreError> {
    use super::artifacts_write::{self, ArtifactUploadOwner, ManagedArtifactUpload};
    fn collect<'a>(
        value: &'a LogicalValue,
        path: &str,
        blobs: &mut BTreeMap<String, &'a athena_core_control::logical_value::BlobRef>,
    ) {
        match value {
            LogicalValue::BlobRef(blob) => {
                blobs.insert(path.into(), blob);
            }
            LogicalValue::List(items) => {
                for (index, item) in items.iter().enumerate() {
                    collect(item, &format!("{path}/{index}"), blobs);
                }
            }
            LogicalValue::Object(fields) => {
                for field in fields {
                    let segment = field.name.replace('~', "~0").replace('/', "~1");
                    collect(&field.value, &format!("{path}/{segment}"), blobs);
                }
            }
            _ => {}
        }
    }
    let mut blobs = BTreeMap::new();
    for (name, input) in inputs {
        if let RuntimeInput::NewValue(value) = input {
            collect(
                value,
                &format!("/{}", name.replace('~', "~0").replace('/', "~1")),
                &mut blobs,
            );
        }
    }
    for (path, output_id) in sources {
        // Resolve and lock the exact source again in the queue transaction.
        resolve_input_tx(
            tx,
            lab_id,
            &RuntimeInput::ExistingExecutionOutput(*output_id),
        )
        .await?;
        sqlx::query!(
            "INSERT INTO execution_input_lineage (execution_attempt_id, input_path, source_execution_output_id) VALUES ($1, $2, $3)",
            attempt_id, path, output_id,
        ).execute(&mut **tx).await?;
    }
    for (path, upload_id) in uploads {
        let blob = blobs.get(path).ok_or_else(|| {
            StoreError::Validation("prepared input upload has no matching BlobRef".into())
        })?;
        let guard = artifacts_write::lock_managed_upload_for_consumption_tx(
            tx,
            ManagedArtifactUpload {
                upload_id: *upload_id,
                owner: ArtifactUploadOwner::Attempt(attempt_id),
            },
            lab_id,
            &blob.content_digest,
            i64::try_from(blob.size_bytes)
                .map_err(|_| StoreError::Validation("input blob is too large".into()))?,
        )
        .await?;
        artifacts_write::consume_managed_upload_reference_tx(tx, &guard).await?;
        sqlx::query!(
            "INSERT INTO execution_input_lineage (execution_attempt_id, input_path, upload_id) VALUES ($1, $2, $3)",
            attempt_id, path, upload_id,
        ).execute(&mut **tx).await?;
    }
    Ok(())
}
