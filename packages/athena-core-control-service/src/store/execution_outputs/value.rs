//! Construct ownership for one typed output tree in its output transaction.

use super::*;
use athena_core_control::logical_value::{ArtifactRef, BlobRef, EncodedValueBody, LogicalValue};

pub(super) async fn own_value(
    tx: &mut Transaction<'_, Postgres>,
    execution_output_id: Uuid,
    output: &mut ExecutionOutputCreate,
) -> Result<
    (
        Vec<ExecutionOutputReferenceRow>,
        Vec<Uuid>,
        Vec<(String, Uuid)>,
    ),
    StoreError,
> {
    let mut ownership = Ownership {
        execution_output_id,
        value_links: Vec::new(),
        owner: output.owner,
        lab_id: output.lab_id,
        run_id: output.run_id,
        artifact_ids: BTreeMap::new(),
        uploads: BTreeSet::new(),
        references: Vec::new(),
    };
    visit(
        tx,
        &mut ownership,
        "",
        &mut output.value,
        &mut output.blob_sources,
    )
    .await?;
    if !output.blob_sources.is_empty() {
        return Err(StoreError::Validation(
            "output contains unused blob ownership sources".into(),
        ));
    }
    Ok((
        ownership.references,
        ownership.uploads.into_iter().collect(),
        ownership.value_links,
    ))
}

struct Ownership {
    execution_output_id: Uuid,
    value_links: Vec<(String, Uuid)>,
    owner: ExecutionOutputOwner,
    lab_id: Uuid,
    run_id: Uuid,
    artifact_ids: BTreeMap<Uuid, ArtifactRef>,
    uploads: BTreeSet<Uuid>,
    references: Vec<ExecutionOutputReferenceRow>,
}

async fn artifact_reference(
    tx: &mut Transaction<'_, Postgres>,
    ownership: &mut Ownership,
    source_id: Uuid,
) -> Result<ArtifactRef, StoreError> {
    if let Some(id) = ownership.artifact_ids.get(&source_id) {
        return Ok(id.clone());
    }
    let source = sqlx::query!(
        "SELECT id, name, external_uri FROM artifacts WHERE id = $1 AND lab_id = $2 FOR KEY SHARE",
        source_id,
        ownership.lab_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Artifact",
        id: source_id,
    })?;
    let id = ArtifactRef {
        artifact_id: source.id.to_string(),
        name: Some(source.name),
        external_uri: source.external_uri,
        content: None,
    };
    ownership.artifact_ids.insert(source_id, id.clone());
    Ok(id)
}

async fn visit(
    tx: &mut Transaction<'_, Postgres>,
    ownership: &mut Ownership,
    path: &str,
    value: &mut LogicalValue,
    sources: &mut BTreeMap<String, ManagedExecutionOutputSource>,
) -> Result<(), StoreError> {
    match value {
        LogicalValue::ListRef(reference) => {
            if reference.execution_output_id == ownership.execution_output_id {
                // Only the private list constructor supplies its own output ID.
                if !path.is_empty() {
                    return Err(StoreError::Validation(
                        "a list root cannot reference itself inside a value".into(),
                    ));
                }
            } else {
                super::lists::validate_list_reference_tx(tx, ownership.lab_id, reference).await?;
                ownership
                    .value_links
                    .push((path.to_owned(), reference.execution_output_id));
            }
        }
        LogicalValue::List(items) => {
            for (index, item) in items.iter_mut().enumerate() {
                Box::pin(visit(
                    tx,
                    ownership,
                    &format!("{path}/{index}"),
                    item,
                    sources,
                ))
                .await?;
            }
        }
        LogicalValue::Object(fields) => {
            for field in fields {
                let segment = field.name.replace('~', "~0").replace('/', "~1");
                Box::pin(visit(
                    tx,
                    ownership,
                    &format!("{path}/{segment}"),
                    &mut field.value,
                    sources,
                ))
                .await?;
            }
        }
        LogicalValue::ArtifactRef(reference) => {
            if reference.content.is_some() {
                return Err(StoreError::Validation(
                    "output artifact reference must not carry content".into(),
                ));
            }
            let source_id = Uuid::parse_str(&reference.artifact_id).map_err(|_| {
                StoreError::Validation("output artifact identity must be a UUID".into())
            })?;
            *reference = artifact_reference(tx, ownership, source_id).await?;
            let artifact_id =
                Uuid::parse_str(&reference.artifact_id).expect("validated artifact UUID");
            ownership.references.push(ExecutionOutputReferenceRow {
                path: path.to_owned(),
                artifact_id: Some(artifact_id),
                content_hash: None,
            });
        }
        LogicalValue::BlobRef(blob) => own_blob(tx, ownership, path, blob, sources).await?,
        LogicalValue::Encoded(encoded) => {
            if let EncodedValueBody::Blob(blob) = &encoded.body {
                own_blob(tx, ownership, path, blob, sources).await?;
            }
        }
        LogicalValue::Null
        | LogicalValue::Bool(_)
        | LogicalValue::String(_)
        | LogicalValue::Integer(_)
        | LogicalValue::Float(_)
        | LogicalValue::InlineBytes(_) => {}
    }
    Ok(())
}

async fn own_blob(
    tx: &mut Transaction<'_, Postgres>,
    ownership: &mut Ownership,
    path: &str,
    blob: &BlobRef,
    sources: &mut BTreeMap<String, ManagedExecutionOutputSource>,
) -> Result<(), StoreError> {
    use super::super::artifacts_write;
    if blob.blob_id != format!("sha256:{}", blob.content_digest) {
        return Err(StoreError::Validation(
            "stored output blob identity must be its content digest".into(),
        ));
    }
    let size = i64::try_from(blob.size_bytes)
        .map_err(|_| StoreError::Validation("output blob size is too large".into()))?;
    let source = sources
        .remove(path)
        .ok_or_else(|| StoreError::Validation(format!("output blob {path:?} omitted ownership")))?;
    let mut artifact_id = None;
    match source {
        ManagedExecutionOutputSource::Upload { upload_id } => {
            let upload_owner = match ownership.owner {
                ExecutionOutputOwner::Attempt(id) => {
                    artifacts_write::ArtifactUploadOwner::Attempt(id)
                }
                ExecutionOutputOwner::Run => {
                    artifacts_write::ArtifactUploadOwner::Run(ownership.run_id)
                }
            };
            let guard = artifacts_write::lock_managed_upload_for_consumption_tx(
                tx,
                artifacts_write::ManagedArtifactUpload {
                    upload_id,
                    owner: upload_owner,
                },
                ownership.lab_id,
                &blob.content_digest,
                size,
            )
            .await?;
            if ownership.uploads.insert(upload_id) {
                if guard.is_finalized() {
                    return Err(StoreError::Conflict(
                        "output upload was already consumed".into(),
                    ));
                }
                artifacts_write::consume_managed_upload_reference_tx(tx, &guard).await?;
            } else {
                artifacts_write::reference_existing_managed_blob_tx(
                    tx,
                    ownership.lab_id,
                    &blob.content_digest,
                    Some(size),
                )
                .await?;
            }
        }
        ManagedExecutionOutputSource::Artifact {
            artifact_id: source_id,
        } => {
            let source = sqlx::query!(
                "SELECT content_hash, size_bytes, source_kind FROM artifacts WHERE id = $1 AND lab_id = $2 FOR KEY SHARE",
                source_id, ownership.lab_id,
            ).fetch_optional(&mut **tx).await?
                .ok_or(StoreError::NotFound { entity: "Artifact", id: source_id })?;
            if source.source_kind != "managed"
                || source.content_hash.as_deref() != Some(blob.content_digest.as_str())
                || source.size_bytes != Some(size)
            {
                return Err(StoreError::Validation(
                    "output blob does not match its artifact source".into(),
                ));
            }
            artifact_id = Some(
                Uuid::parse_str(
                    &artifact_reference(tx, ownership, source_id)
                        .await?
                        .artifact_id,
                )
                .expect("validated artifact UUID"),
            );
            artifacts_write::reference_existing_managed_blob_tx(
                tx,
                ownership.lab_id,
                &blob.content_digest,
                Some(size),
            )
            .await?;
        }
        ManagedExecutionOutputSource::ExistingManagedContent => {
            artifacts_write::reference_existing_managed_blob_tx(
                tx,
                ownership.lab_id,
                &blob.content_digest,
                Some(size),
            )
            .await?;
        }
    }
    ownership.references.push(ExecutionOutputReferenceRow {
        path: path.to_owned(),
        artifact_id,
        content_hash: Some(blob.content_digest.clone()),
    });
    Ok(())
}
