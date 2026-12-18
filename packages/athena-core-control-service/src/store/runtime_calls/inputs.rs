//! Admission and lineage for the canonical recursive runtime input tree.

use super::*;
use athena_core_control::{
    logical_value::{EncodedValueBody, LogicalValue},
    runtime_input::RuntimeInput,
};

pub(super) struct InputLineage {
    pub input_path: String,
    pub source_execution_output_id: Option<Uuid>,
    pub artifact_id: Option<Uuid>,
    pub upload_id: Option<Uuid>,
}

fn segment(name: &str) -> String {
    name.replace('~', "~0").replace('/', "~1")
}

pub(super) async fn admit_inputs(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &super::super::authorization::AuthorizationService,
    parent: &AttemptProjectionRow,
    call_key: &str,
    inputs: &mut [RuntimeCallInputCreate],
) -> Result<Vec<InputLineage>, StoreError> {
    let mut lineage = Vec::new();
    for input in inputs {
        admit_input(
            tx,
            authorization,
            parent,
            call_key,
            &segment(&input.input_name),
            &mut input.value,
            &mut lineage,
        )
        .await?;
    }
    Ok(lineage)
}

async fn admit_input(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &super::super::authorization::AuthorizationService,
    parent: &AttemptProjectionRow,
    call_key: &str,
    path: &str,
    input: &mut RuntimeInput,
    lineage: &mut Vec<InputLineage>,
) -> Result<(), StoreError> {
    match input {
        RuntimeInput::ExistingExecutionOutput(id) => {
            let lab_id =
                sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", parent.run_id)
                    .fetch_one(&mut **tx)
                    .await?;
            super::super::execution_inputs::authorize_output_input_tx(
                tx,
                lab_id,
                authorization,
                Some(parent.run_id),
                *id,
            )
            .await?;
            lineage.push(InputLineage {
                input_path: path.to_owned(),
                source_execution_output_id: Some(*id),
                artifact_id: None,
                upload_id: None,
            });
        }
        RuntimeInput::NewValue(value) => {
            admit_value(tx, authorization, parent, call_key, path, value, lineage).await?
        }
        RuntimeInput::List(items) => {
            for (index, item) in items.iter_mut().enumerate() {
                Box::pin(admit_input(
                    tx,
                    authorization,
                    parent,
                    call_key,
                    &format!("{path}/{index}"),
                    item,
                    lineage,
                ))
                .await?;
            }
        }
        RuntimeInput::Object(fields) => {
            for (name, item) in fields {
                Box::pin(admit_input(
                    tx,
                    authorization,
                    parent,
                    call_key,
                    &format!("{path}/{}", segment(name)),
                    item,
                    lineage,
                ))
                .await?;
            }
        }
    }
    Ok(())
}

async fn admit_value(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &super::super::authorization::AuthorizationService,
    parent: &AttemptProjectionRow,
    call_key: &str,
    path: &str,
    value: &mut LogicalValue,
    lineage: &mut Vec<InputLineage>,
) -> Result<(), StoreError> {
    match value {
        LogicalValue::ListRef(reference) => {
            let lab_id =
                sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", parent.run_id)
                    .fetch_one(&mut **tx)
                    .await?;
            super::super::execution_inputs::authorize_output_input_tx(
                tx,
                lab_id,
                authorization,
                Some(parent.run_id),
                reference.execution_output_id,
            )
            .await?;
            super::super::execution_outputs::lists::validate_list_reference_tx(
                tx, lab_id, reference,
            )
            .await?;
            lineage.push(InputLineage {
                input_path: path.to_owned(),
                source_execution_output_id: Some(reference.execution_output_id),
                artifact_id: None,
                upload_id: None,
            });
        }
        LogicalValue::ArtifactRef(reference) => {
            if reference.content.is_some() {
                return Err(StoreError::Validation(format!(
                    "{path} must identify its artifact without caller-supplied content"
                )));
            }
            let artifact_id = Uuid::parse_str(&reference.artifact_id).map_err(|_| {
                StoreError::Validation(format!("{path} artifact_id must be a UUID"))
            })?;
            let artifact = sqlx::query!(
                r#"
                SELECT artifact.id AS "artifact_id!", artifact.lab_id AS "lab_id!",
                       artifact.name AS "name!", artifact.external_uri
                FROM artifacts artifact
                WHERE artifact.id = $1
                FOR KEY SHARE OF artifact
                "#,
                artifact_id,
            )
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Artifact",
                id: artifact_id,
            })?;
            super::super::lab_access::require_action_run_read_access_tx(
                tx,
                authorization,
                parent.run_id,
                artifact.lab_id,
                super::super::lab_access::LabReadAction::Artifacts,
            )
            .await?;
            reference.artifact_id = artifact_id.to_string();
            reference.name = Some(artifact.name);
            reference.external_uri = artifact.external_uri;
            lineage.push(InputLineage {
                input_path: path.to_owned(),
                artifact_id: Some(artifact_id),
                source_execution_output_id: None,
                upload_id: None,
            });
        }
        LogicalValue::BlobRef(reference) => {
            let upload_id = Uuid::parse_str(&reference.blob_id).map_err(|_| {
                StoreError::Validation(format!("{path} must identify its finalized input upload"))
            })?;
            runtime_call_input_uploads::validate_finalized_runtime_call_input_upload_tx(
                tx,
                parent.execution_attempt_id,
                call_key,
                path,
                upload_id,
                reference,
            )
            .await?;
            // The upload id authorizes admission. Once admitted, the value
            // carries immutable content identity; the lineage row owns the pin.
            reference.blob_id = format!("sha256:{}", reference.content_digest);
            lineage.push(InputLineage {
                input_path: path.to_owned(),
                upload_id: Some(upload_id),
                source_execution_output_id: None,
                artifact_id: None,
            });
        }
        LogicalValue::List(items) => {
            for (index, item) in items.iter_mut().enumerate() {
                Box::pin(admit_value(
                    tx,
                    authorization,
                    parent,
                    call_key,
                    &format!("{path}/{index}"),
                    item,
                    lineage,
                ))
                .await?;
            }
        }
        LogicalValue::Object(fields) => {
            for field in fields {
                Box::pin(admit_value(
                    tx,
                    authorization,
                    parent,
                    call_key,
                    &format!("{path}/{}", segment(&field.name)),
                    &mut field.value,
                    lineage,
                ))
                .await?;
            }
        }
        LogicalValue::InlineBytes(_) => {}
        LogicalValue::Encoded(encoded) => {
            if !matches!(encoded.codec.as_str(), "bytes" | "json" | "pickle") {
                return Err(StoreError::Validation(format!(
                    "{path} uses an unsupported encoded-value codec"
                )));
            }
            if !matches!(&encoded.body, EncodedValueBody::InlineBytes(_)) {
                return Err(StoreError::Validation(format!(
                    "{path} must use inline encoded bytes or a finalized input upload"
                )));
            }
        }
        _ => {}
    }
    Ok(())
}
