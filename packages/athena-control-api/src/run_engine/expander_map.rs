//! Map-expansion arm for engine-side workflow expanders.

use super::*;
use athena_core_control::workflow_model::executable::ExecutableNode;

#[allow(clippy::too_many_arguments)]
pub(super) async fn expand_map(
    publication: &super::publication::PublicationServices<'_>,
    store: &PgCoreControlStore,
    run_id: Uuid,
    lab_id: Uuid,
    execution_policies: &athena_core_control::launch_policy::ExecutionPolicies,
    config_overrides: &athena_core_control::ConfigOverrides,
    attempt: &AttemptProjectionRow,
    materialized_node: &ExecutableNode,
    code_ref: &CodeRef,
    _code_sha: Option<&str>,
    root_inputs: &Map<String, Value>,
    effective_cache_key: &str,
    safety: ExpansionSafetyLimits,
) -> Result<bool, RunEngineError> {
    let (next_index, source_byte_offset) = match attempt.expansion_state.as_ref() {
        Some(AttemptExpansionState::Map {
            next_index,
            source_byte_offset,
            generation_complete: false,
        }) => (*next_index, *source_byte_offset),
        None => (0, 0),
        _ => return Err(StoreError::Conflict("Map generation is already complete".into()).into()),
    };
    let Some(ExecutableExpander::Map {
        collection: collection_expr,
        ..
    }) = materialized_node.expander()
    else {
        return fail_attempt(
            store,
            run_id,
            attempt,
            format!("Map node '{}' is missing collection", attempt.node_id),
        )
        .await
        .map(|_| true);
    };
    let collection_input = if attempt.expansion_state.is_some() {
        let inputs = attempt.node_inputs.as_ref().ok_or_else(|| {
            StoreError::Conflict("Map generation is missing its admitted collection input".into())
        })?;
        athena_core_control_service::store::execution_inputs::decode_inputs(inputs)?
            .remove("__collection__")
            .ok_or_else(|| {
                StoreError::Conflict(
                    "Map generation is missing its admitted collection input".into(),
                )
            })?
    } else {
        match values::evaluate_input(
            Some(publication.data_plane),
            store,
            run_id,
            &collection_expr,
            root_inputs,
            safety.max_control_value_bytes,
        )
        .await
        {
            Ok(input) => input,
            Err(RunEngineError::Validation(message)) => {
                return fail_attempt(store, run_id, attempt, message)
                    .await
                    .map(|_| true);
            }
            Err(error) => return Err(error),
        }
    };
    let collection = match async {
        let value = values::resolve_input(store, &collection_input).await?;
        values::read_map_collection_page(
            store,
            publication.data_plane,
            lab_id,
            &value,
            next_index,
            source_byte_offset,
            safety.max_control_value_bytes,
        )
        .await
    }
    .await
    {
        Ok(items) => items,
        Err(error @ (RunEngineError::Store(_) | RunEngineError::TransientStorageOperation(_))) => {
            return Err(error)
        }
        Err(RunEngineError::Validation(message)) => {
            return fail_attempt(store, run_id, attempt, message)
                .await
                .map(|_| true);
        }
    };
    let fragment_spec = match materialized_map_fragment_spec(Some(materialized_node)) {
        Ok(spec) => spec,
        Err(message) => {
            return fail_attempt(store, run_id, attempt, message)
                .await
                .map(|_| true);
        }
    };
    if let Some(max_items) = fragment_spec
        .max_items
        .filter(|limit| next_index.saturating_add(collection.items.len() as u64) > *limit)
    {
        return fail_attempt(
            store,
            run_id,
            attempt,
            format!(
                "Map node '{}' received {} items, exceeding max_items ({})",
                attempt.node_id,
                next_index.saturating_add(collection.items.len() as u64),
                max_items
            ),
        )
        .await
        .map(|_| true);
    }

    let snapshot = match snapshot_for_code_ref(store, lab_id, code_ref).await? {
        Ok(snapshot) => snapshot,
        Err(message) => {
            return fail_attempt(store, run_id, attempt, message)
                .await
                .map(|_| true);
        }
    };
    let cross_repo =
        match fragment_cross_repo_resolutions(store, lab_id, &fragment_spec.workflow_spec).await? {
            Ok(cross_repo) => cross_repo,
            Err(message) => {
                return fail_attempt(store, run_id, attempt, message)
                    .await
                    .map(|_| true);
            }
        };
    let expansion_ancestry = match athena_core_control::materialized_expansion_ancestry(
        materialized_node,
        &format!("Expander node '{}'", attempt.node_id),
    ) {
        Ok(ancestry) => ancestry,
        Err(message) => {
            return fail_attempt(store, run_id, attempt, message)
                .await
                .map(|_| true);
        }
    };
    let mut item_states: Vec<AttemptMapExpansionItem> = Vec::new();
    let mut all_child_specs: Vec<InitialAttemptSpec> = Vec::new();
    let mut batch_bytes = 0usize;
    let mut last_offset = source_byte_offset;
    for (offset, item) in collection.items.iter().enumerate() {
        let index = next_index + offset as u64;
        let bindings = vec![NamedValueExpression {
            name: fragment_spec.item_arg.clone(),
            value: ValueExpression::Literal(item.value.clone()),
        }];
        let fragment = match materialize_workflow_fragment(&NativeFragmentMaterializeRequest {
            discovery_snapshot: &snapshot,
            workflow_spec: &fragment_spec.workflow_spec,
            node_id_prefix: &format!("{}[{index}]", attempt.node_id),
            input_bindings: &bindings,
            execution_policies,
            config_overrides,
            code_ref,
            cross_repo: &cross_repo,
            expansion_ancestry: &expansion_ancestry,
            validation_mode: WorkflowValidationMode::InlineBoundary,
        }) {
            Ok(fragment) => fragment,
            Err(message) => {
                return fail_attempt(store, run_id, attempt, message)
                    .await
                    .map(|_| true);
            }
        };
        let (child_specs, child_ids) = child_specs_and_ids(attempt, &fragment)?;
        let outputs = expression_bindings(&fragment.rewritten_outputs);
        let item_state = AttemptMapExpansionItem {
            index,
            child_node_ids: child_ids,
            outputs,
        };
        let bytes = serde_json::to_vec(&item_state)
            .map_err(|error| StoreError::Internal(error.to_string()))?
            .len()
            + child_specs
                .iter()
                .map(|child| {
                    serde_json::to_vec(&child.materialized_node)
                        .expect("materialized node serializes")
                        .len()
                })
                .sum::<usize>();
        if bytes > safety.max_state_bytes {
            return fail_attempt(
                store,
                run_id,
                attempt,
                "One map item exceeds the expansion byte budget".into(),
            )
            .await
            .map(|_| true);
        }
        if !item_states.is_empty()
            && (batch_bytes + bytes > safety.max_state_bytes
                || all_child_specs.len() + child_specs.len() > 128)
        {
            break;
        }
        batch_bytes += bytes;
        last_offset = item.next_offset;
        all_child_specs.extend(child_specs);
        item_states.push(item_state);
    }

    let generation_complete = collection.complete && item_states.len() == collection.items.len();
    if generation_complete {
        last_offset = collection.next_offset;
    }
    let new_index = next_index + item_states.len() as u64;
    let request_id = super::super::engine_request_id(
        "map-generation",
        attempt.execution_attempt_id,
        format!("{next_index}:{source_byte_offset}:{new_index}:{last_offset}"),
    );
    let outcome = store
        .apply_map_expansion_batch(
            &request_id,
            athena_core_control_service::store::AttemptExpansionApply {
                run_id,
                execution_attempt_id: attempt.execution_attempt_id,
                child_attempts: all_child_specs,
                expansion_state: AttemptExpansionState::Map {
                    next_index: new_index,
                    source_byte_offset: last_offset,
                    generation_complete,
                },
                effective_cache_key: Some(effective_cache_key.to_string()),
                running_message: "Expanded map items".into(),
                admission: athena_core_control_service::store::ExpansionAdmission {
                    max_state_bytes: safety.max_state_bytes,
                },
            },
            athena_core_control_service::store::MapExpansionBatch {
                expected_next_index: next_index,
                expected_source_byte_offset: source_byte_offset,
                collection_input,
                items: item_states,
            },
        )
        .await?;
    Ok(!outcome.idempotent_replay)
}

/// Publish at most one bounded result page per tick. Completed pages themselves
/// carry the publication cursor, including after another scheduler takes over.
#[allow(clippy::too_many_arguments)]
pub(super) async fn collect_map_output_page(
    publication: &super::publication::PublicationServices<'_>,
    store: &PgCoreControlStore,
    run_id: Uuid,
    lab_id: Uuid,
    attempt: &AttemptProjectionRow,
    materialized_node: &ExecutableNode,
    root_inputs: &Map<String, Value>,
    item_count: u64,
    code_sha: Option<&str>,
    safety: ExpansionSafetyLimits,
) -> Result<Option<PublishedOutputs>, PublishError> {
    use athena_core_control_service::store::ExecutionOutputTarget;
    use prost::Message;
    let spec =
        materialized_map_fragment_spec(Some(materialized_node)).map_err(PublishError::known)?;
    let owner = ExecutionOutputOwner::Attempt(attempt.execution_attempt_id);
    let mut published = PublishedOutputs::default();
    for output in spec.workflow_spec.ir.outputs {
        let request_id = format!(
            "run-engine:publish-value:{run_id}:{owner:?}:{}:{}",
            attempt.node_id, output.name
        );
        let root = store
            .begin_output_list(
                crate::execution_value_delivery::validate_output_projection,
                &request_id,
                ExecutionOutputTarget {
                    owner,
                    lab_id,
                    run_id,
                    node_id: attempt.node_id.clone(),
                    output_name: output.name.clone(),
                    resolution_origin: "executed".into(),
                    effective_cache_key: attempt.effective_cache_key.clone(),
                    code_sha: code_sha.map(str::to_owned),
                },
                item_count,
            )
            .await?
            .output;
        if matches!(&root.value, athena_core_control::logical_value::LogicalValue::ListRef(reference)
            if reference.execution_output_id == root.execution_output_id)
        {
            let start = store.output_list_progress(root.execution_output_id).await?;
            if start < item_count {
                let rows = store
                    .list_map_expansion_items(
                        attempt.execution_attempt_id,
                        start.checked_sub(1),
                        64,
                    )
                    .await?;
                let mut items = Vec::new();
                let mut bytes = 0usize;
                let allow_partial = spec.min_success_ratio.is_some_and(|ratio| ratio < 1.0);
                for row in rows {
                    if row.index != start + items.len() as u64 {
                        return Err(PublishError::known("Map output items are not contiguous"));
                    }
                    let input = if allow_partial
                        && store
                            .map_item_has_unhandled_failure(run_id, &row.child_node_ids)
                            .await?
                    {
                        athena_core_control::runtime_input::RuntimeInput::NewValue(
                            athena_core_control::logical_value::LogicalValue::Null,
                        )
                    } else {
                        let expr = row.outputs.get(&output.name).ok_or_else(|| {
                            PublishError::known("Map item omitted a declared output")
                        })?;
                        values::evaluate_input(
                            Some(publication.data_plane),
                            store,
                            run_id,
                            expr,
                            root_inputs,
                            safety.max_control_value_bytes,
                        )
                        .await?
                    };
                    let prepared = store
                        .prepare_execution_output_publication(&input, lab_id)
                        .await?;
                    let size = crate::workflow_contract::encode_logical_value(&prepared.value)
                        .encoded_len();
                    if !items.is_empty()
                        && bytes.saturating_add(size)
                            > athena_proto::transport::EXECUTION_MAX_MESSAGE_BYTES / 2
                    {
                        break;
                    }
                    bytes = bytes.saturating_add(size);
                    items.push(input);
                }
                if items.is_empty() {
                    return Err(PublishError::known(
                        "Map output generation is missing its next item",
                    ));
                }
                publication::publish_list_page(publication, store, &root, start, items).await?;
                return Ok(None);
            }
        }
        // An already published pre-upgrade list keeps its existing identity.
        published.record(&output.name, root.execution_output_id, "data");
    }
    Ok(Some(published))
}
