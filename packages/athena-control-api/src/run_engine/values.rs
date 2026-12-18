//! Evaluate canonical workflow expressions without hydrating forwarded data.

use super::RunEngineError;
use athena_core_control::{
    logical_value::LogicalValue,
    runtime_input::RuntimeInput,
    workflow_model::{
        executable::{ExecutableExpander, ExecutableNode, ExecutableWorkflow},
        ValueExpression,
    },
};
use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use serde_json::{Map, Value};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EvalMode {
    Worker,
    Control,
}

/// Read metadata only. Admission owns access; active input lineage pins the
/// selected immutable occurrences until the consumer completes.
pub(super) async fn resolve_input(
    store: &PgCoreControlStore,
    input: &RuntimeInput,
) -> Result<LogicalValue, RunEngineError> {
    match input {
        RuntimeInput::NewValue(value) => Ok(value.clone()),
        RuntimeInput::ExistingExecutionOutput(id) => {
            let output = store.get_execution_output(*id).await?;
            if output.deleted_at.is_some() {
                return Err(RunEngineError::Validation(format!(
                    "Execution output '{id}' was deleted"
                )));
            }
            Ok(output.value)
        }
        RuntimeInput::List(items) => {
            let mut resolved = Vec::with_capacity(items.len());
            for item in items {
                resolved.push(Box::pin(resolve_input(store, item)).await?);
            }
            Ok(LogicalValue::List(resolved))
        }
        RuntimeInput::Object(fields) => {
            let mut resolved = Vec::with_capacity(fields.len());
            for (name, item) in fields {
                resolved.push(athena_core_control::logical_value::ObjectField {
                    name: name.clone(),
                    value: Box::pin(resolve_input(store, item)).await?,
                });
            }
            Ok(LogicalValue::Object(resolved))
        }
    }
}

async fn control_value(
    store: Option<&PgCoreControlStore>,
    data_plane: Option<&crate::data_plane::DataPlaneState>,
    lab_id: Uuid,
    value: &LogicalValue,
    max_bytes: usize,
) -> Result<Value, RunEngineError> {
    let mut remaining = crate::managed_blob_read::JsonByteBudget::new(max_bytes);
    control_value_bounded(store, data_plane, lab_id, value, &mut remaining).await
}

fn control_read_error(error: crate::managed_blob_read::ManagedJsonReadError) -> RunEngineError {
    match error {
        crate::managed_blob_read::ManagedJsonReadError::Transient(message) => {
            RunEngineError::TransientStorageOperation(message)
        }
        error => RunEngineError::Validation(format!("Control value is not readable: {error}")),
    }
}

fn charge_control_bytes(
    remaining: &mut crate::managed_blob_read::JsonByteBudget,
    bytes: usize,
) -> Result<(), RunEngineError> {
    remaining.charge(bytes).map_err(control_read_error)
}

async fn control_value_bounded(
    store: Option<&PgCoreControlStore>,
    data_plane: Option<&crate::data_plane::DataPlaneState>,
    lab_id: Uuid,
    value: &LogicalValue,
    remaining: &mut crate::managed_blob_read::JsonByteBudget,
) -> Result<Value, RunEngineError> {
    match value {
        LogicalValue::BlobRef(blob) if blob.codec.as_deref() == Some("json") => {
            let data_plane = data_plane.ok_or_else(|| {
                RunEngineError::Validation("Preview cannot read stored control values".into())
            })?;
            crate::managed_blob_read::read_managed_json_with_budget(
                data_plane,
                lab_id,
                &blob.content_digest,
                Some(blob.size_bytes),
                remaining,
            )
            .await
            .map_err(control_read_error)
        }
        LogicalValue::ListRef(reference) => {
            let store = store.ok_or_else(|| {
                RunEngineError::Validation("Preview cannot read stored list values".into())
            })?;
            charge_control_bytes(remaining, 2)?;
            let mut values = Vec::new();
            let mut next = 0;
            while let Some(page) = store.read_output_list_page(lab_id, reference, next).await? {
                match &page.output.value {
                    LogicalValue::List(items) => {
                        for item in items {
                            if !values.is_empty() {
                                charge_control_bytes(remaining, 1)?;
                            }
                            values.push(
                                Box::pin(control_value_bounded(
                                    Some(store),
                                    data_plane,
                                    lab_id,
                                    item,
                                    remaining,
                                ))
                                .await?,
                            );
                        }
                    }
                    LogicalValue::BlobRef(blob) if blob.codec.as_deref() == Some("json") => {
                        let data_plane = data_plane.ok_or_else(|| {
                            RunEngineError::Validation(
                                "Preview cannot read stored control values".into(),
                            )
                        })?;
                        if !values.is_empty() {
                            charge_control_bytes(remaining, 1)?;
                        }
                        // Each managed page has two array delimiters; the result
                        // already owns its delimiters, so charge only its contents.
                        let allowance = remaining.remaining().saturating_add(2);
                        let mut budget = crate::managed_blob_read::JsonByteBudget::new(allowance);
                        let value = crate::managed_blob_read::read_managed_json_with_budget(
                            data_plane,
                            lab_id,
                            &blob.content_digest,
                            Some(blob.size_bytes),
                            &mut budget,
                        )
                        .await
                        .map_err(control_read_error)?;
                        let Value::Array(items) = value else {
                            return Err(RunEngineError::Validation(
                                "Stored list page is not an array".into(),
                            ));
                        };
                        charge_control_bytes(
                            remaining,
                            allowance
                                .saturating_sub(budget.remaining())
                                .saturating_sub(2),
                        )?;
                        values.extend(items);
                    }
                    _ => {
                        return Err(RunEngineError::Validation(
                            "Invalid stored list page".into(),
                        ))
                    }
                }
                next += u64::from(page.item_count);
                if values.len() as u64 != next {
                    return Err(RunEngineError::Validation(
                        "Stored list page has the wrong item count".into(),
                    ));
                }
            }
            Ok(Value::Array(values))
        }
        LogicalValue::List(items) => {
            charge_control_bytes(remaining, 2)?;
            let mut resolved = Vec::with_capacity(items.len());
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    charge_control_bytes(remaining, 1)?;
                }
                resolved.push(
                    Box::pin(control_value_bounded(
                        store, data_plane, lab_id, item, remaining,
                    ))
                    .await?,
                );
            }
            Ok(Value::Array(resolved))
        }
        LogicalValue::Object(fields) => {
            charge_control_bytes(remaining, 2)?;
            let mut resolved = Map::new();
            for (index, field) in fields.iter().enumerate() {
                if index > 0 {
                    charge_control_bytes(remaining, 1)?;
                }
                remaining
                    .charge_json(&field.name)
                    .map_err(control_read_error)?;
                charge_control_bytes(remaining, 1)?;
                resolved.insert(
                    field.name.clone(),
                    Box::pin(control_value_bounded(
                        store,
                        data_plane,
                        lab_id,
                        &field.value,
                        remaining,
                    ))
                    .await?,
                );
            }
            Ok(Value::Object(resolved))
        }
        LogicalValue::ArtifactRef(_)
        | LogicalValue::BlobRef(_)
        | LogicalValue::InlineBytes(_)
        | LogicalValue::Encoded(_) => Err(RunEngineError::Validation(
            "Reference or opaque payload is not control-readable".into(),
        )),
        _ => {
            // Charge before cloning strings or parsing arbitrary-precision integers.
            match value {
                LogicalValue::Null => remaining.charge(4),
                LogicalValue::Bool(value) => remaining.charge_json(value),
                LogicalValue::String(value) => remaining.charge_json(value),
                LogicalValue::Integer(value) => remaining.charge(value.len()),
                LogicalValue::Float(value) => remaining.charge_json(value),
                _ => unreachable!(),
            }
            .map_err(control_read_error)?;
            value.to_exact_json().map_err(RunEngineError::Validation)
        }
    }
}

pub(super) async fn evaluate_input(
    data_plane: Option<&crate::data_plane::DataPlaneState>,
    store: &PgCoreControlStore,
    run_id: Uuid,
    expression: &ValueExpression,
    input_values: &Map<String, Value>,
    max_bytes: usize,
) -> Result<RuntimeInput, RunEngineError> {
    Ok(match expression {
        ValueExpression::Literal(value) => RuntimeInput::NewValue(value.clone()),
        ValueExpression::InputReference(name) => RuntimeInput::NewValue(
            serde_json::from_value(input_values.get(name).cloned().ok_or_else(|| {
                RunEngineError::Validation(format!("Workflow input '{name}' is not available"))
            })?)
            .map_err(|error| {
                RunEngineError::Validation(format!(
                    "Invalid typed workflow input '{name}': {error}"
                ))
            })?,
        ),
        ValueExpression::OutputReference {
            node_id,
            output_name,
        } => {
            if let Some(output_id) = store
                .get_latest_execution_output_id(run_id, node_id, output_name)
                .await?
            {
                RuntimeInput::ExistingExecutionOutput(output_id)
            } else if store
                .is_allowed_failure_terminal_attempt(run_id, node_id)
                .await?
            {
                RuntimeInput::NewValue(LogicalValue::Null)
            } else {
                return Err(RunEngineError::Validation(format!(
                    "Output '{node_id}.{output_name}' is not available"
                )));
            }
        }
        ValueExpression::ExecutionOutputReference(id) => RuntimeInput::ExistingExecutionOutput(*id),
        ValueExpression::List(items) => {
            let mut resolved = Vec::with_capacity(items.len());
            for item in items {
                resolved.push(
                    Box::pin(evaluate_input(
                        data_plane,
                        store,
                        run_id,
                        item,
                        input_values,
                        max_bytes,
                    ))
                    .await?,
                );
            }
            RuntimeInput::List(resolved)
        }
        ValueExpression::Object(fields) => {
            let mut resolved = Vec::with_capacity(fields.len());
            let mut fields = fields.iter().collect::<Vec<_>>();
            fields.sort_by(|a, b| a.name.cmp(&b.name));
            for field in fields {
                resolved.push((
                    field.name.clone(),
                    Box::pin(evaluate_input(
                        data_plane,
                        store,
                        run_id,
                        &field.value,
                        input_values,
                        max_bytes,
                    ))
                    .await?,
                ));
            }
            RuntimeInput::Object(resolved)
        }
        ValueExpression::Operation {
            operator,
            arguments,
        } => {
            let [left, right] = arguments.as_slice() else {
                return Err(RunEngineError::Validation(
                    "Comparison requires exactly two operands".into(),
                ));
            };
            let operand = async |argument: &ValueExpression| {
                let input = Box::pin(evaluate_input(
                    data_plane,
                    store,
                    run_id,
                    argument,
                    input_values,
                    max_bytes,
                ))
                .await?;
                let value = control_input(data_plane, store, run_id, &input, max_bytes).await?;
                LogicalValue::from_exact_json(&value).map_err(RunEngineError::Validation)
            };
            let left = operand(left).await?;
            let right = operand(right).await?;
            RuntimeInput::NewValue(LogicalValue::Bool(
                operator
                    .evaluate_comparison(&left, &right)
                    .map_err(RunEngineError::Validation)?,
            ))
        }
    })
}

pub(super) async fn control_input(
    data_plane: Option<&crate::data_plane::DataPlaneState>,
    store: &PgCoreControlStore,
    run_id: Uuid,
    input: &RuntimeInput,
    max_bytes: usize,
) -> Result<Value, RunEngineError> {
    // The Run's admitted input metadata may contain JSON blobs from another
    // occurrence in the same lab; object storage is addressed by lab + digest.
    let value = resolve_input(store, input).await?;
    fn contains_blob(value: &LogicalValue) -> bool {
        match value {
            LogicalValue::BlobRef(_) | LogicalValue::ListRef(_) => true,
            LogicalValue::List(items) => items.iter().any(contains_blob),
            LogicalValue::Object(fields) => fields.iter().any(|field| contains_blob(&field.value)),
            _ => false,
        }
    }
    if !contains_blob(&value) {
        return control_value(Some(store), None, Uuid::nil(), &value, max_bytes).await;
    }
    let lab_id = sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", run_id)
        .fetch_optional(store.pool())
        .await
        .map_err(StoreError::from)?
        .ok_or_else(|| {
            RunEngineError::Validation("Run is unavailable for control hydration".into())
        })?;
    control_value(Some(store), data_plane, lab_id, &value, max_bytes).await
}

/// Resolve structure for engine expansion without decoding any data leaves.
/// Read one page of the collection container, retaining typed references in
/// inline values. The cursor refers to immutable bytes for a managed JSON list.
pub(super) async fn read_map_collection_page(
    store: &PgCoreControlStore,
    data_plane: &crate::data_plane::DataPlaneState,
    lab_id: Uuid,
    value: &LogicalValue,
    next_index: u64,
    source_byte_offset: u64,
    max_control_value_bytes: usize,
) -> Result<crate::managed_json_array::ArrayPage, RunEngineError> {
    let LogicalValue::ListRef(reference) = value else {
        return read_inline_map_collection_page(
            data_plane,
            lab_id,
            value,
            next_index,
            source_byte_offset,
            max_control_value_bytes,
        )
        .await;
    };
    let Some(page) = store
        .read_output_list_page(lab_id, reference, next_index)
        .await?
    else {
        return Ok(crate::managed_json_array::ArrayPage {
            items: vec![],
            next_offset: 0,
            complete: true,
        });
    };
    let page_end = page.start_index + u64::from(page.item_count);
    let mut read = read_inline_map_collection_page(
        data_plane,
        lab_id,
        &page.output.value,
        next_index - page.start_index,
        source_byte_offset,
        max_control_value_bytes,
    )
    .await?;
    let end = next_index + read.items.len() as u64;
    if end > page_end || (read.complete && end != page_end) || read.items.is_empty() {
        return Err(RunEngineError::Validation(
            "List page does not match its declared item range".into(),
        ));
    }
    if end == page_end {
        if let Some(last) = read.items.last_mut() {
            last.next_offset = 0;
        }
        read.next_offset = 0;
    }
    read.complete = end == reference.item_count;
    Ok(read)
}

pub(super) async fn read_inline_map_collection_page(
    data_plane: &crate::data_plane::DataPlaneState,
    lab_id: Uuid,
    value: &LogicalValue,
    next_index: u64,
    source_byte_offset: u64,
    max_control_value_bytes: usize,
) -> Result<crate::managed_json_array::ArrayPage, RunEngineError> {
    const PAGE_ITEMS: usize = 64;
    match value {
        LogicalValue::BlobRef(blob) if blob.codec.as_deref() == Some("json") => {
            crate::managed_json_array::read_page(
                data_plane,
                lab_id,
                blob,
                source_byte_offset,
                PAGE_ITEMS,
                max_control_value_bytes,
            )
            .await
            .map_err(control_read_error)
        }
        LogicalValue::List(items) => {
            let start = usize::try_from(next_index).map_err(|_| {
                RunEngineError::Validation("Map item cursor is out of range".into())
            })?;
            if start > items.len() {
                return Err(RunEngineError::Validation(
                    "Map item cursor is beyond its collection".into(),
                ));
            }
            let end = (start + PAGE_ITEMS).min(items.len());
            let mut budget = crate::managed_blob_read::JsonByteBudget::new(max_control_value_bytes);
            let mut page = Vec::new();
            for item in &items[start..end] {
                match budget.charge_json(item) {
                    Ok(()) => page.push(crate::managed_json_array::ArrayItem {
                        value: item.clone(),
                        next_offset: 0,
                    }),
                    Err(_) if !page.is_empty() => break,
                    Err(error) => return Err(control_read_error(error)),
                }
            }
            let complete = start + page.len() == items.len();
            Ok(crate::managed_json_array::ArrayPage {
                items: page,
                next_offset: 0,
                complete,
            })
        }
        _ => Err(RunEngineError::Validation(
            "Map collection must evaluate to a list".into(),
        )),
    }
}

pub(super) async fn evaluate_expr(
    data_plane: Option<&crate::data_plane::DataPlaneState>,
    store: &PgCoreControlStore,
    run_id: Uuid,
    expr: &ValueExpression,
    input_values: &Map<String, Value>,
    mode: EvalMode,
    max_control_value_bytes: usize,
) -> Result<Value, RunEngineError> {
    let input = evaluate_input(
        data_plane,
        store,
        run_id,
        expr,
        input_values,
        max_control_value_bytes,
    )
    .await?;
    match mode {
        EvalMode::Worker => serde_json::to_value(input)
            .map_err(|error| RunEngineError::Validation(error.to_string())),
        EvalMode::Control => {
            control_input(data_plane, store, run_id, &input, max_control_value_bytes).await
        }
    }
}

fn value_expr_depends_on_output(expression: &ValueExpression) -> bool {
    let mut depends_on_output = false;
    expression.visit(&mut |expression| {
        depends_on_output |= matches!(
            expression,
            ValueExpression::OutputReference { .. } | ValueExpression::ExecutionOutputReference(_)
        );
    });
    depends_on_output
}

/// Input plan shared by preview, leaves, and expanders. Cache identity keeps
/// reference identities; expansion separately evaluates control predicates.
fn resolution_input_expressions(node: &ExecutableNode) -> Vec<(String, ValueExpression)> {
    let mut expressions = node
        .input_exprs
        .iter()
        .map(|(name, expr)| (name.clone(), expr.clone()))
        .collect::<Vec<_>>();
    let control = match node.expander() {
        Some(ExecutableExpander::Branch { condition, .. }) => {
            Some(("__condition__", condition.clone()))
        }
        Some(ExecutableExpander::Map { collection, .. }) => {
            Some(("__collection__", collection.clone()))
        }
        Some(ExecutableExpander::Loop { state, .. }) => Some((
            "__state__",
            ValueExpression::Object(
                athena_core_control::workflow_model::executable::named_expressions(state),
            ),
        )),
        _ => None,
    };
    if let Some((name, expression)) = control {
        expressions.push((name.into(), expression));
    }
    expressions
}

pub(super) async fn evaluate_resolution_inputs(
    data_plane: Option<&crate::data_plane::DataPlaneState>,
    store: &PgCoreControlStore,
    run_id: Uuid,
    compiled_plan: &ExecutableWorkflow,
    node: &ExecutableNode,
    max_control_value_bytes: usize,
) -> Result<Map<String, Value>, RunEngineError> {
    let root_inputs = &compiled_plan.input_values;
    let mut evaluated = Map::new();
    for (name, expr) in resolution_input_expressions(node) {
        let value = evaluate_expr(
            data_plane,
            store,
            run_id,
            &expr,
            root_inputs,
            EvalMode::Worker,
            max_control_value_bytes,
        )
        .await?;
        evaluated.insert(name, value);
    }
    Ok(evaluated)
}

/// Evaluate the exact resolution inputs only when every value is knowable
/// before a run exists. Output-dependent worker and control expressions defer
/// together; preview must never hash an incomplete input set.
pub(super) async fn evaluate_preview_resolution_inputs(
    store: &PgCoreControlStore,
    compiled_plan: &ExecutableWorkflow,
    node: &ExecutableNode,
) -> Result<Option<Map<String, Value>>, RunEngineError> {
    for (_, expr) in resolution_input_expressions(node) {
        if value_expr_depends_on_output(&expr) {
            return Ok(None);
        }
    }
    // No expression can take the run-relative output-ref branch.
    evaluate_resolution_inputs(
        None,
        store,
        Uuid::nil(),
        compiled_plan,
        node,
        10 * 1024 * 1024,
    )
    .await
    .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::workflow_model::ExpressionOperator;

    #[tokio::test]
    async fn control_budget_counts_inline_values_keys_escaping_and_containers() {
        let expected = serde_json::json!({"a\"": ["é", 123, true, null], "b": {}});
        let value = LogicalValue::from_exact_json(&expected).unwrap();
        let bytes = serde_json::to_vec(&expected).unwrap().len();
        assert_eq!(
            control_value(None, None, Uuid::nil(), &value, bytes)
                .await
                .unwrap(),
            expected
        );
        assert!(
            matches!(control_value(None, None, Uuid::nil(), &value, bytes - 1).await,
            Err(RunEngineError::Validation(message)) if message.contains("byte budget"))
        );
        let large_inline = LogicalValue::String("x".repeat(1024));
        assert!(control_value(None, None, Uuid::nil(), &large_inline, 32)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn control_budget_is_cumulative_across_blob_and_inline_children() {
        use crate::managed_blob_read::tests::storage;
        use std::sync::atomic::Ordering;
        let blob = LogicalValue::BlobRef(athena_core_control::logical_value::BlobRef {
            blob_id: format!("sha256:{}", "ab".repeat(32)),
            content_digest: "ab".repeat(32),
            size_bytes: 6,
            media_type: None,
            codec: Some("json".into()),
        });
        let reply = "HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\n\"abcd\"";
        let value = LogicalValue::List(vec![blob.clone(), blob.clone()]);
        let server = storage(vec![(reply, false), (reply, false)]).await;
        assert!(
            control_value(None, Some(&server.state), Uuid::nil(), &value, 14)
                .await
                .is_err()
        );
        assert_eq!(
            server.requests.load(Ordering::SeqCst),
            1,
            "reject second blob before download"
        );

        let server = storage(vec![(reply, false), (reply, false)]).await;
        assert_eq!(
            control_value(None, Some(&server.state), Uuid::nil(), &value, 15)
                .await
                .unwrap(),
            serde_json::json!(["abcd", "abcd"])
        );
        assert_eq!(server.requests.load(Ordering::SeqCst), 2);

        let server = storage(vec![]).await;
        let mixed = LogicalValue::List(vec![LogicalValue::String("abcd".into()), blob]);
        assert!(
            control_value(None, Some(&server.state), Uuid::nil(), &mixed, 14)
                .await
                .is_err()
        );
        assert_eq!(server.requests.load(Ordering::SeqCst), 0);
    }
    use athena_core_control::{
        logical_value::{ArtifactRef, BlobRef},
        workflow_compile_native::project_logical_value,
        workflow_model::{executable_test_support as xt, NamedValueExpression},
    };
    use serde_json::json;
    use std::collections::BTreeMap;

    fn store() -> PgCoreControlStore {
        PgCoreControlStore::new(
            sqlx::postgres::PgPoolOptions::new()
                .connect_lazy("postgresql://unused@127.0.0.1/unused")
                .unwrap(),
        )
    }
    fn literal(value: Value) -> ValueExpression {
        ValueExpression::Literal(LogicalValue::from_exact_json(&value).unwrap())
    }
    fn artifact() -> LogicalValue {
        LogicalValue::ArtifactRef(ArtifactRef {
            artifact_id: Uuid::new_v4().to_string(),
            name: None,
            external_uri: None,
            content: None,
        })
    }

    fn json_blob(size_bytes: u64) -> LogicalValue {
        LogicalValue::BlobRef(BlobRef {
            blob_id: format!("sha256:{}", "ab".repeat(32)),
            content_digest: "ab".repeat(32),
            size_bytes,
            media_type: Some("application/json".into()),
            codec: Some("json".into()),
        })
    }

    #[tokio::test]
    async fn map_collection_preserves_structured_items_without_reading_blobs() {
        use crate::managed_blob_read::tests::storage;
        use std::sync::atomic::Ordering;

        let server = storage(vec![]).await;
        let items = vec![
            json_blob(u64::MAX),
            artifact(),
            LogicalValue::from_exact_json(&json!({"x": 3})).unwrap(),
            LogicalValue::List(vec![json_blob(u64::MAX)]),
        ];
        assert_eq!(
            read_inline_map_collection_page(
                &server.state,
                Uuid::nil(),
                &LogicalValue::List(items.clone()),
                0,
                0,
                4096
            )
            .await
            .unwrap()
            .items
            .into_iter()
            .map(|item| item.value)
            .collect::<Vec<_>>(),
            items
        );
        assert!(read_inline_map_collection_page(
            &server.state,
            Uuid::nil(),
            &LogicalValue::List(vec![]),
            0,
            0,
            1
        )
        .await
        .unwrap()
        .items
        .is_empty());
        assert_eq!(server.requests.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn map_collection_rejects_nonlists_and_unsupported_codecs() {
        use crate::managed_blob_read::tests::storage;
        use std::sync::atomic::Ordering;

        for body in ["{}", "null", "1", "{"] {
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            let server = storage(vec![(&response, false)]).await;
            assert!(matches!(
                read_inline_map_collection_page(
                    &server.state,
                    Uuid::nil(),
                    &json_blob(body.len() as u64),
                    0,
                    0,
                    1024
                )
                .await,
                Err(RunEngineError::Validation(_))
            ));
        }
        let server = storage(vec![]).await;
        let LogicalValue::BlobRef(mut blob) = json_blob(1) else {
            unreachable!()
        };
        blob.codec = Some("pickle".into());
        for value in [LogicalValue::BlobRef(blob), artifact(), LogicalValue::Null] {
            assert!(matches!(
                read_inline_map_collection_page(&server.state, Uuid::nil(), &value, 0, 0, 1024).await,
                Err(RunEngineError::Validation(message)) if message.contains("must evaluate to a list")
            ));
        }
        assert_eq!(server.requests.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn map_collection_preserves_transient_storage_errors_without_retrying() {
        use crate::managed_blob_read::tests::storage;
        use std::sync::atomic::Ordering;

        let server = storage(vec![(
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n",
            false,
        )])
        .await;
        assert!(matches!(
            read_inline_map_collection_page(&server.state, Uuid::nil(), &json_blob(2), 0, 0, 1024)
                .await,
            Err(RunEngineError::TransientStorageOperation(_))
        ));
        assert_eq!(server.requests.load(Ordering::SeqCst), 1);
    }

    async fn control(
        expr: &ValueExpression,
        inputs: &Map<String, Value>,
    ) -> Result<Value, RunEngineError> {
        evaluate_expr(
            None,
            &store(),
            Uuid::nil(),
            expr,
            inputs,
            EvalMode::Control,
            1024,
        )
        .await
    }

    #[tokio::test]
    async fn nested_forwarding_keeps_output_identity_and_never_queries_or_downloads() {
        let id = Uuid::new_v4();
        let expr = ValueExpression::Object(vec![NamedValueExpression {
            name: "items".into(),
            value: ValueExpression::List(vec![
                ValueExpression::ExecutionOutputReference(id),
                literal(json!("literal")),
                ValueExpression::ExecutionOutputReference(id),
            ]),
        }]);
        let result = evaluate_input(None, &store(), Uuid::nil(), &expr, &Map::new(), 1024)
            .await
            .unwrap();
        assert_eq!(
            result,
            RuntimeInput::Object(vec![(
                "items".into(),
                RuntimeInput::List(vec![
                    RuntimeInput::ExistingExecutionOutput(id),
                    RuntimeInput::NewValue(LogicalValue::String("literal".into())),
                    RuntimeInput::ExistingExecutionOutput(id),
                ])
            )])
        );
    }

    #[tokio::test]
    async fn metadata_resolution_preserves_nested_artifact_and_blob_leaves() {
        let blob = LogicalValue::BlobRef(BlobRef {
            blob_id: format!("sha256:{}", "ab".repeat(32)),
            content_digest: "ab".repeat(32),
            size_bytes: 27,
            media_type: None,
            codec: Some("pickle".into()),
        });
        let value = LogicalValue::List(vec![artifact(), blob, LogicalValue::List(vec![])]);
        let expr = ValueExpression::Literal(value.clone());
        assert_eq!(
            resolve_input(
                &store(),
                &evaluate_input(None, &store(), Uuid::nil(), &expr, &Map::new(), 1024)
                    .await
                    .unwrap()
            )
            .await
            .unwrap(),
            value
        );
    }

    #[tokio::test]
    async fn literal_dictionaries_are_not_reference_protocols() {
        let value = json!({"__artifact_ref__": true, "__data_ref__": true,
            "execution_output_id": "literal", "items": [1, false]});
        assert_eq!(
            control(&literal(value.clone()), &Map::new()).await.unwrap(),
            value
        );
    }

    #[tokio::test]
    async fn input_reference_reads_typed_input_and_rejects_missing_input() {
        let expr = ValueExpression::InputReference("seed".into());
        let inputs = Map::from_iter([(
            "seed".into(),
            project_logical_value(&LogicalValue::integer("123").unwrap()).unwrap(),
        )]);
        assert_eq!(control(&expr, &inputs).await.unwrap(), json!(123));
        assert!(
            matches!(control(&expr, &Map::new()).await, Err(RunEngineError::Validation(message)) if message.contains("seed"))
        );
    }

    #[test]
    fn malformed_stored_expressions_are_rejected_at_load() {
        let node = xt::leaf("target").to_storage_json();
        for expr in [
            json!({"not_an_expression": 7}),
            json!({"type":"literal","value":7}),
        ] {
            let mut invalid = node.clone();
            invalid["input_exprs"]["bad"] = expr;
            assert!(ExecutableNode::from_storage_json(invalid).is_err());
        }
    }

    #[tokio::test]
    async fn comparisons_use_control_values() {
        for (operator, left, right, expected) in [
            (
                ExpressionOperator::LessThan,
                json!(9007199254740992_u64),
                json!(9007199254740993_u64),
                true,
            ),
            (
                ExpressionOperator::GreaterThan,
                json!(9007199254740993_u64),
                json!(9007199254740992.0),
                true,
            ),
            (
                ExpressionOperator::Equal,
                json!({"items": [1, 0]}),
                json!({"items": [1.0, -0.0]}),
                true,
            ),
            (ExpressionOperator::Equal, json!(2), json!(2), true),
            (ExpressionOperator::NotEqual, json!(2), json!(3), true),
            (ExpressionOperator::LessThan, json!("a"), json!("b"), true),
            (
                ExpressionOperator::LessThanOrEqual,
                json!(2),
                json!(2),
                true,
            ),
            (ExpressionOperator::GreaterThan, json!(3), json!(2), true),
            (
                ExpressionOperator::GreaterThanOrEqual,
                json!(2),
                json!(3),
                false,
            ),
        ] {
            let expr = ValueExpression::Operation {
                operator,
                arguments: vec![literal(left), literal(right)],
            };
            assert_eq!(control(&expr, &Map::new()).await.unwrap(), json!(expected));
        }
    }

    #[tokio::test]
    async fn references_cannot_be_used_as_control_values() {
        for value in [
            artifact(),
            LogicalValue::BlobRef(BlobRef {
                blob_id: "sha256:test".into(),
                content_digest: "test".into(),
                size_bytes: 1,
                media_type: None,
                codec: Some("pickle".into()),
            }),
        ] {
            assert!(matches!(
                control_value(None, None, Uuid::nil(), &value, 1024).await,
                Err(RunEngineError::Validation(_))
            ));
        }
        let json_blob = LogicalValue::BlobRef(BlobRef {
            blob_id: "sha256:test".into(),
            content_digest: "test".into(),
            size_bytes: 1,
            media_type: None,
            codec: Some("json".into()),
        });
        assert!(
            matches!(control_value(None, None, Uuid::nil(), &json_blob, 1024).await,
            Err(RunEngineError::Validation(message)) if message.contains("Preview"))
        );
    }

    #[tokio::test]
    async fn preview_and_runtime_cache_inputs_match_for_each_expander() {
        let mut plan = xt::workflow(BTreeMap::new());
        plan.input_values.insert(
            "value".into(),
            project_logical_value(&LogicalValue::integer("7").unwrap()).unwrap(),
        );
        let input = ValueExpression::InputReference("value".into());
        for (kind, cache_name) in [
            (
                ExecutableExpander::Branch {
                    condition: input.clone(),
                    then_ir: xt::empty_ir(),
                    else_ir: None,
                },
                "__condition__",
            ),
            (
                ExecutableExpander::Map {
                    collection: ValueExpression::List(vec![ValueExpression::InputReference(
                        "value".into(),
                    )]),
                    item_arg: "item".into(),
                    body_ir: xt::empty_ir(),
                    max_items: Some(2),
                    min_success_ratio: None,
                },
                "__collection__",
            ),
            (
                ExecutableExpander::Loop {
                    state: BTreeMap::from_iter([("counter".into(), input.clone())]),
                    continue_condition: literal(json!(false)),
                    body_ir: xt::empty_ir(),
                    next_state: vec![],
                    max_iterations: Some(2),
                },
                "__state__",
            ),
        ] {
            let mut node = xt::expander("target", kind);
            node.input_exprs.insert("ordinary".into(), input.clone());
            let store = store();
            let preview = evaluate_preview_resolution_inputs(&store, &plan, &node)
                .await
                .unwrap()
                .unwrap();
            let runtime =
                evaluate_resolution_inputs(None, &store, Uuid::new_v4(), &plan, &node, 1024)
                    .await
                    .unwrap();
            assert_eq!(preview, runtime);
            assert!(preview.contains_key(cache_name));
            assert_eq!(
                serde_json::from_value::<RuntimeInput>(preview["ordinary"].clone()).unwrap(),
                RuntimeInput::NewValue(LogicalValue::integer("7").unwrap())
            );
            assert!(athena_core_control::materialized_effective_cache_key(
                &node,
                Some(&Value::Object(preview)),
                &[],
                &[],
                &[]
            )
            .is_ok());
        }
    }

    #[tokio::test]
    async fn preview_defers_all_output_dependent_inputs_and_preserves_validation_errors() {
        let plan = xt::workflow(BTreeMap::new());
        for expr in [
            ValueExpression::OutputReference {
                node_id: "source".into(),
                output_name: "result".into(),
            },
            ValueExpression::ExecutionOutputReference(Uuid::new_v4()),
        ] {
            let mut node = xt::leaf("target");
            node.input_exprs
                .insert("items".into(), ValueExpression::List(vec![expr]));
            assert!(evaluate_preview_resolution_inputs(&store(), &plan, &node)
                .await
                .unwrap()
                .is_none());
        }
        let mut node = xt::leaf("target");
        node.input_exprs.insert(
            "missing".into(),
            ValueExpression::InputReference("missing".into()),
        );
        assert!(matches!(
            evaluate_preview_resolution_inputs(&store(), &plan, &node).await,
            Err(RunEngineError::Validation(_))
        ));
    }
}
