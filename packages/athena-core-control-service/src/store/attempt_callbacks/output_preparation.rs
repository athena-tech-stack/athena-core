use super::*;

/// The typed tree preserves object order and has one durable receipt encoding.
fn durable_callback_completion_bytes(completion: Option<&BlockCompletion>) -> Vec<u8> {
    serde_json::to_vec(&completion).expect("canonical block completion always serializes")
}

pub(super) fn callback_command_scope(
    identity: &AttemptCallbackIdentity,
    kind: RuntimeCallbackKind,
    completion: Option<&BlockCompletion>,
    failure: Option<&AttemptCallbackFailure>,
) -> String {
    let owner = match &identity.owner {
        AttemptCallbackOwner::Action {
            execution_attempt_id,
            compute_endpoint_id,
            compute_endpoint_backend_id,

        } => format!(
            "action:{execution_attempt_id}:{compute_endpoint_id}:{compute_endpoint_backend_id}"
        ),
        AttemptCallbackOwner::ComputeEndpoint {
            execution_attempt_id,
            run_id,
            node_id,
            compute_endpoint_id,
            compute_endpoint_backend_id,
            connection_generation,
        } => format!(
            "compute_endpoint:{execution_attempt_id}:{run_id}:{node_id}:{compute_endpoint_id}:{compute_endpoint_backend_id}:{connection_generation}"
        ),
    };
    let mut hasher = Sha256::new();
    hasher.update(owner.as_bytes());
    hasher.update([0]);
    hasher.update(identity.dispatch_id.as_bytes());
    hasher.update([0]);
    hasher.update(identity.capability.expose().as_bytes());
    hasher.update([0]);
    hasher.update(durable_callback_completion_bytes(completion));
    hasher.update(serde_json::to_vec(&failure).expect("canonical attempt failure serializes"));
    format!("callback:{}:{:x}", kind.wire(), hasher.finalize())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn callback_identity_matches(
    identity: &AttemptCallbackIdentity,
    run_id: Uuid,
    node_id: &str,
    dispatch_id: Option<&str>,
    dispatch_token: Option<&str>,
    compute_endpoint_id: Option<Uuid>,
    compute_endpoint_backend_id: Option<Uuid>,
    connection_generation: Option<i64>,
) -> bool {
    if dispatch_id != Some(identity.dispatch_id.as_str())
        || dispatch_token != Some(identity.capability.expose())
    {
        return false;
    }
    match &identity.owner {
        AttemptCallbackOwner::Action {
            compute_endpoint_id: expected_compute_endpoint_id,
            compute_endpoint_backend_id: expected_compute_endpoint_backend_id,
            ..
        } => {
            compute_endpoint_id == Some(*expected_compute_endpoint_id)
                && compute_endpoint_backend_id == Some(*expected_compute_endpoint_backend_id)
        }
        AttemptCallbackOwner::ComputeEndpoint {
            execution_attempt_id: _,
            run_id: expected_run_id,
            node_id: expected_node_id,
            compute_endpoint_id: expected_compute_endpoint_id,
            compute_endpoint_backend_id: expected_compute_endpoint_backend_id,
            connection_generation: expected_connection_generation,
        } => {
            run_id == *expected_run_id
                && node_id == expected_node_id
                && compute_endpoint_id == Some(*expected_compute_endpoint_id)
                && compute_endpoint_backend_id == Some(*expected_compute_endpoint_backend_id)
                && connection_generation == Some(*expected_connection_generation)
        }
    }
}

pub(super) fn validate_callback_shape(request: &AttemptCallbackCommit) -> Result<(), StoreError> {
    let (node_id, connection_generation) = match &request.identity.owner {
        AttemptCallbackOwner::Action { .. } => (None, None),
        AttemptCallbackOwner::ComputeEndpoint {
            node_id,
            connection_generation,
            ..
        } => (Some(node_id), Some(*connection_generation)),
    };
    if node_id.is_some_and(|node_id| node_id.trim().is_empty())
        || request.identity.dispatch_id.trim().is_empty()
        || request.identity.capability.expose().trim().is_empty()
        || connection_generation.is_some_and(|generation| generation <= 0)
    {
        return Err(StoreError::Validation(
            "attempt callback identity must be non-empty".to_string(),
        ));
    }
    match request.kind {
        RuntimeCallbackKind::BlockComplete
            if request.failure.is_some() || request.completion.is_none() =>
        {
            Err(StoreError::Validation(
                "complete callback requires a completion and cannot carry an error".to_string(),
            ))
        }
        RuntimeCallbackKind::BlockFailed if request.failure.is_none() => Err(
            StoreError::Validation("failed callback requires a structured failure".to_string()),
        ),
        RuntimeCallbackKind::BlockKilled
            if request.completion.is_some() || request.failure.is_some() =>
        {
            Err(StoreError::Validation(
                "killed callbacks cannot carry results".to_string(),
            ))
        }
        RuntimeCallbackKind::BlockFailed if request.completion.is_some() => Err(
            StoreError::Validation("failed callback cannot carry a completion".to_string()),
        ),
        _ => Ok(()),
    }?;
    if let Some(failure) = &request.failure {
        failure
            .failure
            .validate()
            .map_err(|error| StoreError::Validation(error.to_string()))?;
    }
    if request.kind == RuntimeCallbackKind::BlockComplete {
        request
            .completion
            .as_ref()
            .expect("complete callback shape requires a completion")
            .validate()
            .map_err(|error| StoreError::Validation(error.to_string()))?;
    }
    Ok(())
}

pub(super) async fn prepare_outputs(
    tx: &mut Transaction<'_, Postgres>,
    context: OutputPreparationContext<'_>,
    outputs: &BTreeMap<String, athena_core_control::logical_value::LogicalValue>,
) -> Result<Vec<ExecutionOutputCreate>, OutputPreparationError> {
    let mut prepared = Vec::with_capacity(outputs.len());
    for (output_name, value) in outputs {
        let mut value = value.clone();
        let mut blob_sources = BTreeMap::new();
        admit_output_value(
            tx,
            context,
            &segment(output_name),
            "",
            &mut value,
            &mut blob_sources,
        )
        .await?;
        prepared.push(ExecutionOutputCreate {
            owner: ExecutionOutputOwner::Attempt(context.execution_attempt_id),
            lab_id: context.lab_id,
            run_id: context.run_id,
            node_id: context.node_id.to_string(),
            output_name: output_name.clone(),
            resolution_origin: "executed".to_string(),
            effective_cache_key: context.effective_cache_key.map(str::to_string),
            output_generation_id: Uuid::new_v4(),
            value,
            name: None,
            tags: Vec::new(),
            metadata: serde_json::json!({}),
            source_execution_output_id: None,
            code_sha: None,
            blob_sources,
        });
    }
    Ok(prepared)
}

fn segment(value: &str) -> String {
    value.replace('~', "~0").replace('/', "~1")
}

async fn admit_output_value(
    tx: &mut Transaction<'_, Postgres>,
    context: OutputPreparationContext<'_>,
    output_name: &str,
    path: &str,
    value: &mut athena_core_control::logical_value::LogicalValue,
    sources: &mut BTreeMap<String, ManagedExecutionOutputSource>,
) -> Result<(), OutputPreparationError> {
    use athena_core_control::logical_value::{EncodedValueBody, LogicalValue};
    match value {
        LogicalValue::ListRef(reference) => {
            super::super::lab_access::require_action_run_read_access_tx(
                tx,
                context.authorization,
                context.run_id,
                context.lab_id,
                super::super::lab_access::LabReadAction::Runs,
            )
            .await
            .map_err(reference_validation_error)?;
            super::super::lab_access::require_action_run_read_access_tx(
                tx,
                context.authorization,
                context.run_id,
                context.lab_id,
                super::super::lab_access::LabReadAction::Artifacts,
            )
            .await
            .map_err(reference_validation_error)?;
            super::super::execution_outputs::lists::validate_list_reference_tx(
                tx,
                context.lab_id,
                reference,
            )
            .await
            .map_err(reference_validation_error)?;
        }
        LogicalValue::List(items) => {
            for (index, item) in items.iter_mut().enumerate() {
                Box::pin(admit_output_value(
                    tx,
                    context,
                    output_name,
                    &format!("{path}/{index}"),
                    item,
                    sources,
                ))
                .await?;
            }
        }
        LogicalValue::Object(fields) => {
            for field in fields {
                Box::pin(admit_output_value(
                    tx,
                    context,
                    output_name,
                    &format!("{path}/{}", segment(&field.name)),
                    &mut field.value,
                    sources,
                ))
                .await?;
            }
        }
        LogicalValue::ArtifactRef(reference) => {
            if reference.content.is_some() {
                return Err(OutputPreparationError::Validation("returned ArtifactRef must not attach content; use artifact.as_data() for data delivery".into()));
            }
            let id = Uuid::parse_str(&reference.artifact_id).map_err(|_| {
                OutputPreparationError::Validation(
                    "returned artifact identity must be a UUID".into(),
                )
            })?;
            let artifact = authorize_output_artifact(tx, context, id).await?;
            reference.artifact_id = id.to_string();
            reference.name = Some(artifact.name);
            reference.external_uri = artifact.external_uri;
        }
        LogicalValue::BlobRef(blob) => {
            let source =
                admit_output_blob(tx, context, Some(&format!("{output_name}{path}")), blob).await?;
            sources.insert(path.to_owned(), source);
        }
        LogicalValue::Encoded(encoded) => {
            if let EncodedValueBody::Blob(blob) = &mut encoded.body {
                if blob.codec.as_deref() != Some(encoded.codec.as_str()) {
                    return Err(OutputPreparationError::Validation(
                        "encoded output codec must match its prepared blob".into(),
                    ));
                }
                let source =
                    admit_output_blob(tx, context, Some(&format!("{output_name}{path}")), blob)
                        .await?;
                sources.insert(path.to_owned(), source);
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

pub(super) struct OutputArtifact {
    name: String,
    external_uri: Option<String>,
    source_kind: String,
    content_hash: Option<String>,
    size_bytes: Option<i64>,
    mime_type: Option<String>,
}

pub(super) async fn authorize_output_artifact(
    tx: &mut Transaction<'_, Postgres>,
    context: OutputPreparationContext<'_>,
    artifact_id: Uuid,
) -> Result<OutputArtifact, OutputPreparationError> {
    let row = sqlx::query!(
        r#"
        SELECT name, external_uri, source_kind, content_hash, size_bytes, mime_type,
               lab_id, run_id, node_id
        FROM artifacts
        WHERE id = $1 AND lab_id = $2
        FOR KEY SHARE
        "#,
        artifact_id,
        context.lab_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| {
        OutputPreparationError::Validation(format!(
            "returned artifact {artifact_id} is not available"
        ))
    })?;
    super::super::lab_access::require_action_run_read_access_tx(
        tx,
        context.authorization,
        context.run_id,
        row.lab_id,
        super::super::lab_access::LabReadAction::Artifacts,
    )
    .await
    .map_err(reference_validation_error)?;
    Ok(OutputArtifact {
        name: row.name,
        external_uri: row.external_uri,
        source_kind: row.source_kind,
        content_hash: row.content_hash,
        size_bytes: row.size_bytes,
        mime_type: row.mime_type,
    })
}

pub(super) async fn admit_output_blob(
    tx: &mut Transaction<'_, Postgres>,
    context: OutputPreparationContext<'_>,
    expected_path: Option<&str>,
    blob: &mut athena_core_control::logical_value::BlobRef,
) -> Result<ManagedExecutionOutputSource, OutputPreparationError> {
    let path = expected_path.unwrap_or("adaptive literal");
    let id = Uuid::parse_str(&blob.blob_id).map_err(|_| {
        OutputPreparationError::Validation(format!(
            "output {path:?} must reference its exact preparation"
        ))
    })?;
    let prepared = sqlx::query!(
        r#"
        SELECT output_name, output_kind, expected_content_hash, expected_size_bytes,
               mime_type, codec, source_artifact_id
        FROM execution_output_preparations
        WHERE id = $1 AND execution_attempt_id = $2 AND dispatch_id = $3
        FOR KEY SHARE
        "#,
        id,
        context.execution_attempt_id,
        context.dispatch_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| {
        OutputPreparationError::Validation(format!(
            "output {path:?} preparation is not owned by this dispatch"
        ))
    })?;
    if prepared.output_kind != "value"
        || expected_path.is_some_and(|path| prepared.output_name != path)
        || prepared.expected_content_hash != blob.content_digest
        || u64::try_from(prepared.expected_size_bytes).ok() != Some(blob.size_bytes)
        || prepared.mime_type != blob.media_type
        || prepared.codec != blob.codec
    {
        return Err(OutputPreparationError::Validation(format!(
            "output {path:?} does not match its preparation"
        )));
    }
    let source = if let Some(artifact_id) = prepared.source_artifact_id {
        let artifact = authorize_output_artifact(tx, context, artifact_id).await?;
        if artifact.source_kind != "managed"
            || artifact.content_hash.as_deref() != Some(blob.content_digest.as_str())
            || artifact.size_bytes != Some(prepared.expected_size_bytes)
            || artifact.mime_type != blob.media_type
        {
            return Err(OutputPreparationError::Validation(format!(
                "output {path:?} does not match its source artifact"
            )));
        }
        ManagedExecutionOutputSource::Artifact { artifact_id }
    } else {
        let ready = sqlx::query_scalar!(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM artifact_uploads
                WHERE id = $1 AND owner_kind = 'attempt' AND execution_attempt_id = $2
                  AND lab_id = $3 AND status IN ('uploaded', 'reused', 'finalized')
                  AND expected_content_hash = $4 AND expected_size_bytes = $5
            ) AS "ready!"
            "#,
            id,
            context.execution_attempt_id,
            context.lab_id,
            &blob.content_digest,
            prepared.expected_size_bytes,
        )
        .fetch_one(&mut **tx)
        .await?;
        if !ready {
            return Err(OutputPreparationError::Validation(format!(
                "output {path:?} upload is not ready for publication"
            )));
        }
        ManagedExecutionOutputSource::Upload { upload_id: id }
    };
    blob.blob_id = format!("sha256:{}", blob.content_digest);
    Ok(source)
}

#[cfg(test)]
mod receipt_scope_tests {
    use super::*;
    use athena_core_control::logical_value::{LogicalValue, ObjectField};

    #[test]
    fn durable_completion_bytes_preserve_typed_object_order() {
        let completion = BlockCompletion::Outputs {
            outputs: BTreeMap::from([(
                "result".to_string(),
                LogicalValue::Object(vec![
                    ObjectField {
                        name: "z".into(),
                        value: LogicalValue::Bool(true),
                    },
                    ObjectField {
                        name: "a".into(),
                        value: LogicalValue::Null,
                    },
                ]),
            )]),
        };
        assert_eq!(durable_callback_completion_bytes(Some(&completion)),
            br#"{"kind":"outputs","outputs":{"result":{"kind":"object","value":[{"name":"z","value":{"kind":"bool","value":true}},{"name":"a","value":{"kind":"null"}}]}}}"#);
        assert_eq!(durable_callback_completion_bytes(None), b"null");
    }
}
