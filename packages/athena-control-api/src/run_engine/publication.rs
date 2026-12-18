//! Plan and publish engine-composed values through managed storage ownership.

use super::values;
use super::RunEngineError;
use athena_core_control::run_events::{AttemptOutputEventPayload, DurableOutputKind};
use athena_core_control::{
    logical_value::LogicalValue, runtime_input::RuntimeInput, FailureCertainty,
};
use athena_core_control_service::store::{
    ExecutionOutputOwner, ExecutionOutputTarget, PgCoreControlStore, StoreError,
};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use uuid::Uuid;

#[path = "publication_upload.rs"]
mod upload;

#[cfg(test)]
#[path = "publication_tests.rs"]
mod tests;

pub(super) struct PublicationServices<'a> {
    pub data_plane: &'a crate::data_plane::DataPlaneState,
    pub storage_policy: athena_core_control_service::store::storage_usage::StorageAdmissionPolicy,
}

const EXECUTED: &str = "executed";

#[derive(Debug)]
pub(super) enum PublishError {
    Failure {
        message: String,
        certainty: FailureCertainty,
    },
    Infrastructure(RunEngineError),
}
impl PublishError {
    pub(super) fn known(message: impl Into<String>) -> Self {
        Self::Failure {
            message: message.into(),
            certainty: FailureCertainty::Known,
        }
    }
}
impl From<StoreError> for PublishError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::Validation(_)
            | StoreError::Forbidden(_)
            | StoreError::LimitExceeded { .. } => Self::known(error.to_string()),
            error => Self::Infrastructure(error.into()),
        }
    }
}
impl From<RunEngineError> for PublishError {
    fn from(error: RunEngineError) -> Self {
        match error {
            RunEngineError::Validation(message) => Self::known(message),
            error => Self::Infrastructure(error),
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct PublishedOutputs {
    pub outputs: Vec<AttemptOutputEventPayload>,
}
impl PublishedOutputs {
    pub(super) fn record(&mut self, output_name: &str, output_id: Uuid, kind: &str) {
        self.outputs.push(AttemptOutputEventPayload {
            output_name: output_name.into(),
            execution_output_id: output_id,
            value_kind: if kind == "artifact_ref" {
                DurableOutputKind::ArtifactRef
            } else {
                DurableOutputKind::Data
            },
        });
    }
}
fn value_kind(value: &LogicalValue) -> &'static str {
    if matches!(value, LogicalValue::ArtifactRef(_)) {
        "artifact_ref"
    } else {
        "data"
    }
}

pub(super) async fn publish_runtime_value(
    publication: &PublicationServices<'_>,
    store: &PgCoreControlStore,
    owner: ExecutionOutputOwner,
    lab_id: Uuid,
    run_id: Uuid,
    node_id: &str,
    output_name: &str,
    input: &RuntimeInput,
    effective_cache_key: Option<&str>,
    code_sha: Option<&str>,
) -> Result<(Uuid, String), PublishError> {
    let request_id = format!("run-engine:publish-value:{run_id}:{owner:?}:{node_id}:{output_name}");
    let target = ExecutionOutputTarget {
        owner,
        lab_id,
        run_id,
        node_id: node_id.into(),
        output_name: output_name.into(),
        resolution_origin: EXECUTED.into(),
        effective_cache_key: effective_cache_key.map(str::to_owned),
        code_sha: code_sha.map(str::to_owned),
    };
    let prepared = prepare_runtime_value(publication, store, &target, &request_id, input).await?;
    let output = store
        .publish_execution_output(
            crate::execution_value_delivery::validate_output_projection,
            &request_id,
            &prepared,
            target,
        )
        .await?
        .output;
    Ok((output.execution_output_id, value_kind(&output.value).into()))
}

async fn prepare_runtime_value(
    publication: &PublicationServices<'_>,
    store: &PgCoreControlStore,
    target: &ExecutionOutputTarget,
    request_id: &str,
    input: &RuntimeInput,
) -> Result<athena_core_control_service::store::ExecutionOutputPublication, PublishError> {
    let ExecutionOutputTarget {
        owner,
        lab_id,
        run_id,
        node_id,
        output_name,
        ..
    } = target;
    let (owner, lab_id, run_id) = (*owner, *lab_id, *run_id);
    let (node_id, output_name) = (node_id.as_str(), output_name.as_str());
    let mut prepared = store
        .prepare_execution_output_publication(input, lab_id)
        .await?;
    let spills = crate::execution_value_budget::InlineBudget::default()
        .plan(&mut prepared.value)
        .map_err(PublishError::known)?;
    // UUIDs have fixed wire length. Reserve both optional lineage IDs so the
    // finalized descriptor fits every output page before any upload begins.
    let descriptor = athena_proto::execution::v1::NamedExecutionOutput {
        name: output_name.into(),
        output: Some(athena_proto::execution::v1::ExecutionOutput {
            execution_output_id: Uuid::nil().to_string(),
            run_id: run_id.to_string(),
            execution_attempt_id: Some(Uuid::nil().to_string()),
            node_id: node_id.into(),
            output_name: output_name.into(),
            resolution_origin: athena_proto::execution::v1::OutputResolutionOrigin::Executed.into(),
            value: Some(crate::workflow_contract::encode_logical_value(
                &prepared.value,
            )),
            source_execution_output_id: Some(Uuid::nil().to_string()),
        }),
    };
    crate::execution_value_delivery::validate_output(&descriptor).map_err(PublishError::known)?;
    for spill in spills {
        let upload_id = upload::publish_json(
            publication,
            store,
            owner,
            lab_id,
            run_id,
            request_id,
            &spill,
        )
        .await?;
        prepared.blob_sources.insert(
            spill.path,
            athena_core_control_service::store::ManagedExecutionOutputSource::Upload { upload_id },
        );
    }
    Ok(prepared)
}

pub(super) async fn publish_list_page(
    publication: &PublicationServices<'_>,
    store: &PgCoreControlStore,
    root: &athena_core_control_service::store::ExecutionOutputProjectionRow,
    start_index: u64,
    items: Vec<RuntimeInput>,
) -> Result<(), PublishError> {
    let item_count = items.len() as u32;
    let target = ExecutionOutputTarget {
        owner: root.owner,
        lab_id: root.lab_id,
        run_id: root.run_id,
        node_id: root.node_id.clone(),
        output_name: format!("@list/{}/{start_index}", root.execution_output_id),
        resolution_origin: EXECUTED.into(),
        effective_cache_key: None,
        code_sha: root.code_sha.clone(),
    };
    let request_id = format!(
        "run-engine:list-page:{}:{start_index}",
        root.execution_output_id
    );
    let prepared = prepare_runtime_value(
        publication,
        store,
        &target,
        &request_id,
        &RuntimeInput::List(items),
    )
    .await?;
    store
        .append_output_list_page(
            crate::execution_value_delivery::validate_output_projection,
            root.execution_output_id,
            start_index,
            item_count,
            &prepared,
        )
        .await?;
    Ok(())
}

/// Publish one declared output expression (`publish_expr_output` parity): a
/// direct `output_ref` clones its source output; anything else evaluates and
/// publishes the resulting value.
pub(super) async fn publish_expr_output(
    publication: &super::publication::PublicationServices<'_>,
    store: &PgCoreControlStore,
    owner: ExecutionOutputOwner,
    lab_id: Uuid,
    run_id: Uuid,
    node_id: &str,
    output_name: &str,
    expr: &athena_core_control::workflow_model::ValueExpression,
    root_inputs: &Map<String, Value>,
    effective_cache_key: Option<&str>,
    code_sha: Option<&str>,
    max_control_value_bytes: usize,
) -> Result<(Uuid, String), PublishError> {
    let value = values::evaluate_input(
        Some(publication.data_plane),
        store,
        run_id,
        expr,
        root_inputs,
        max_control_value_bytes,
    )
    .await?;
    publish_runtime_value(
        publication,
        store,
        owner,
        lab_id,
        run_id,
        node_id,
        output_name,
        &value,
        effective_cache_key,
        code_sha,
    )
    .await
}

/// Publish a set of computed values (`publish_outputs_from_values` parity),
/// skipping any output the node already published.
pub(super) async fn publish_outputs_from_values(
    publication: &PublicationServices<'_>,
    store: &PgCoreControlStore,
    owner: ExecutionOutputOwner,
    lab_id: Uuid,
    run_id: Uuid,
    node_id: &str,
    values_by_output: &BTreeMap<String, RuntimeInput>,
    effective_cache_key: Option<&str>,
    code_sha: Option<&str>,
) -> Result<PublishedOutputs, PublishError> {
    let mut published = PublishedOutputs::default();
    for (output_name, value) in values_by_output {
        let (output_id, delivery_kind) = match store
            .get_latest_execution_output(run_id, node_id, output_name)
            .await?
        {
            Some(existing) => (
                existing.execution_output_id,
                value_kind(&existing.value).to_owned(),
            ),
            None => {
                publish_runtime_value(
                    publication,
                    store,
                    owner,
                    lab_id,
                    run_id,
                    node_id,
                    output_name,
                    value,
                    effective_cache_key,
                    code_sha,
                )
                .await?
            }
        };
        published.record(output_name, output_id, &delivery_kind);
    }
    Ok(published)
}

/// Publish a set of declared output exprs (`publish_outputs_from_exprs`
/// parity), skipping any output the node already published.
pub(super) async fn publish_outputs_from_exprs(
    publication: &super::publication::PublicationServices<'_>,
    store: &PgCoreControlStore,
    owner: ExecutionOutputOwner,
    lab_id: Uuid,
    run_id: Uuid,
    node_id: &str,
    output_exprs: &athena_core_control::workflow_model::executable::ExpressionBindings,
    root_inputs: &Map<String, Value>,
    effective_cache_key: Option<&str>,
    code_sha: Option<&str>,
    max_control_value_bytes: usize,
) -> Result<PublishedOutputs, PublishError> {
    let mut published = PublishedOutputs::default();
    for (output_name, expr) in output_exprs {
        let (output_id, delivery_kind) = match store
            .get_latest_execution_output(run_id, node_id, output_name)
            .await?
        {
            Some(existing) => (
                existing.execution_output_id,
                value_kind(&existing.value).to_owned(),
            ),
            None => {
                publish_expr_output(
                    publication,
                    store,
                    owner,
                    lab_id,
                    run_id,
                    node_id,
                    output_name,
                    expr,
                    root_inputs,
                    effective_cache_key,
                    code_sha,
                    max_control_value_bytes,
                )
                .await?
            }
        };
        published.record(output_name, output_id, &delivery_kind);
    }
    Ok(published)
}

/// Prepare only inputs of an attempt that will execute (after cache lookup).
/// The queue transaction consumes the returned uploads; reading inputs never
/// uploads or rewrites values. Existing output identities remain when no spill
/// is needed, and typed reference leaves survive every composed-value spill.
pub(super) async fn prepare_worker_inputs(
    services: &PublicationServices<'_>,
    store: &PgCoreControlStore,
    lab_id: Uuid,
    attempt: &athena_core_control_service::store::AttemptProjectionRow,
    inputs: &Map<String, Value>,
) -> Result<PreparedWorkerInputs, PublishError> {
    let mut planned = inputs.clone();
    let mut uploads = BTreeMap::new();
    let mut input_sources = BTreeMap::new();
    let mut pending = Vec::new();
    let sources = athena_core_control_service::store::execution_inputs::decode_inputs(
        &Value::Object(inputs.clone()),
    )?;
    for (name, source) in &sources {
        source.collect_execution_output_references(
            &format!("/{}", name.replace('~', "~0").replace('/', "~1")),
            &mut input_sources,
        );
    }
    let mut tx = store.begin_run_mutation(attempt.run_id).await?;
    let resolved = athena_core_control_service::store::execution_inputs::resolve_inputs_tx(
        &mut tx, lab_id, &sources,
    )
    .await?;
    tx.commit().await.map_err(StoreError::from)?;
    let mut budget = crate::execution_value_budget::InlineBudget::default();
    for (name, mut value) in resolved {
        let mut spills = budget.plan(&mut value).map_err(PublishError::known)?;
        crate::execution_value_delivery::validate_input(&name, &value)
            .map_err(PublishError::known)?;
        if !spills.is_empty() {
            let prefix = format!("/{}", name.replace('~', "~0").replace('/', "~1"));
            for spill in &mut spills {
                spill.path = format!("{prefix}{}", spill.path);
            }
            pending.extend(spills);
            planned.insert(
                name.clone(),
                serde_json::to_value(RuntimeInput::NewValue(value))
                    .expect("typed input serializes"),
            );
        }
    }
    let request_id = format!("run-engine:prepare-inputs:{}", attempt.execution_attempt_id);
    for spill in pending {
        let upload_id = upload::publish_json(
            services,
            store,
            ExecutionOutputOwner::Attempt(attempt.execution_attempt_id),
            lab_id,
            attempt.run_id,
            &request_id,
            &spill,
        )
        .await?;
        uploads.insert(spill.path, upload_id);
    }
    // A new blob owns the whole reference-free subtree it replaces. Source
    // pins are needed only for parts that still retain their original data.
    input_sources.retain(|path, _| {
        !uploads
            .keys()
            .any(|spilled| path == spilled || path.starts_with(&format!("{spilled}/")))
    });
    Ok(PreparedWorkerInputs {
        values: planned,
        uploads,
        sources: input_sources,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct PreparedWorkerInputs {
    pub values: Map<String, Value>,
    pub uploads: BTreeMap<String, Uuid>,
    pub sources: BTreeMap<String, Uuid>,
}
