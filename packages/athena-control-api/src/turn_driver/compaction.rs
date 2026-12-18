//! Context-pressure accounting and bounded compaction admission.

use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CompactionAdmission {
    NotRequired,
    Installed,
    RetryLater,
    Interrupted,
    PolicyDenied(String),
}

pub(super) fn estimated_context_tokens(
    inputs: &worker_pb::TurnContextInputs,
    visible_tool_revisions: &std::collections::BTreeMap<String, String>,
) -> i64 {
    let mut bytes = session_context_static_bytes(visible_tool_revisions);
    for item in &inputs.transcript_items {
        bytes = bytes
            .saturating_add(item.role.len())
            .saturating_add(item.kind.len())
            .saturating_add(
                item.payload
                    .as_ref()
                    .map_or(0, |value| value.utf8_json.len()),
            );
    }
    for value in inputs
        .latest_summary
        .iter()
        .chain(inputs.provider_state.iter())
    {
        bytes = bytes.saturating_add(value.utf8_json.len());
    }
    estimated_session_context_tokens(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::activated_session_tool_records;

    fn catalog_skill(skill_id: &str) -> Value {
        let catalog: Value = serde_json::from_str(athena_core_control::SESSION_SKILL_CATALOG_JSON)
            .expect("canonical skill catalog");
        catalog["skills"]
            .as_array()
            .expect("skill records")
            .iter()
            .find(|skill| skill["skill_id"] == skill_id)
            .cloned()
            .expect("requested skill")
    }

    fn worker_tool_result(payload: Value) -> worker_pb::TurnContextTranscriptItem {
        super::super::worker_context_transcript_item(
            athena_core_control_service::store::session_turns::TurnContextTranscriptItem {
                seq: 3,
                kind: "tool_result".to_string(),
                payload,
                role: "user".to_string(),
                turn_id: "tool-result-turn".to_string(),
            },
        )
        .expect("worker transcript item")
    }

    fn raw_json_object(value: &str) -> worker_pb::JsonObject {
        worker_pb::JsonObject {
            utf8_json: value.as_bytes().to_vec(),
        }
    }

    #[test]
    fn ordinary_large_tool_results_are_bounded_at_the_worker_boundary() {
        let full_content = format!("begin\n{}🙂{}\nend", "x".repeat(20_000), "y".repeat(20_000));
        let item = worker_tool_result(json!({
            "tool_index": 0,
            "tool_use_id": "read-large-page",
            "name": "read",
            "content": full_content,
            "is_error": false,
            "request_payload": {"input": {"path": "large.txt"}},
            "response_payload": {"content": full_content},
            "status": "completed",
        }));
        let projected = json_object_to_value(item.payload.as_ref().expect("worker payload"))
            .expect("model-context payload");
        let content = projected["content"].as_str().expect("string content");

        assert!(content.len() <= super::super::MODEL_TOOL_RESULT_BYTE_LIMIT);
        assert!(content.contains("Tool result truncated for model context"));
        assert!(content.starts_with("begin"));
        assert!(content.ends_with("end"));
        assert!(projected.get("request_payload").is_none());
        assert!(projected.get("response_payload").is_none());
    }

    #[test]
    fn large_tool_search_results_preserve_canonical_activations_at_the_worker_boundary() {
        let query = format!("pause resume cancel run {}", "x".repeat(16_000));
        let response = json!({
            "query": query,
            "activated_tools": athena_core_control::search_deferred_session_tools(&query, 1),
            "activation_scope": "agent",
            "activation_effect": "next_model_sample",
        });
        athena_core_control::validate_session_tool_output("tool_search", &response)
            .expect("valid tool-search output");
        let expected_activations = activated_session_tool_records([&response]);
        assert!(!expected_activations.is_empty());
        let content = athena_core_control::canonical_json_string(&response)
            .expect("canonical tool-search result");
        assert!(content.len() > super::super::MODEL_TOOL_RESULT_BYTE_LIMIT);

        let item = worker_tool_result(json!({
            "tool_use_id": "search-run-tools",
            "name": "tool_search",
            "content": content,
            "is_error": false,
            "request_payload": {"input": {"query": query, "limit": 1}},
            "response_payload": response,
            "status": "completed",
        }));
        let projected = json_object_to_value(item.payload.as_ref().expect("worker payload"))
            .expect("model-context payload");
        let projected_content = projected["content"].as_str().expect("string content");
        let decoded: Value =
            serde_json::from_str(projected_content).expect("tool-search JSON stays valid");

        assert_eq!(projected_content, content);
        assert_eq!(decoded, response);
        assert_eq!(
            activated_session_tool_records([&decoded]),
            expected_activations
        );
        assert!(projected.get("request_payload").is_none());
        assert!(projected.get("response_payload").is_none());
    }

    #[test]
    fn largest_skill_results_stay_whole_without_false_context_pressure() {
        for skill_id in [
            "athena:python-sdk-reference",
            "athena:inspector-authoring",
            "athena:inspector-visualization",
        ] {
            let skill = catalog_skill(skill_id);
            let content = athena_core_control::canonical_json_string(&skill)
                .expect("canonical loaded-skill result");
            assert!(content.len() > 12_000, "test requires a large skill");
            let durable = json!({
                "tool_index": 0,
                "tool_use_id": format!("load-{skill_id}"),
                "name": "athena_skill",
                "content": content,
                "is_error": false,
                "dispatch_kind": "session",
                "compute_endpoint_id": "session_server",
                "request_payload": {
                    "input": {"action": "load", "skill_id": skill_id},
                },
                "response_payload": skill,
                "status": "completed",
            });

            let item = worker_tool_result(durable);
            let projected = json_object_to_value(item.payload.as_ref().expect("worker payload"))
                .expect("model-context payload");
            assert_eq!(projected["content"], content);
            assert!(projected.get("request_payload").is_none());
            assert!(projected.get("response_payload").is_none());

            let inputs = worker_pb::TurnContextInputs {
                transcript_items: vec![item],
                context_generation: 1,
                ..Default::default()
            };
            assert!(
                estimated_context_tokens(
                    &inputs,
                    &visible_session_tool_revisions(std::iter::empty()),
                ) < 90_000,
                "one loaded skill must not trigger the ordinary compaction threshold"
            );
        }
    }

    #[test]
    fn pressure_estimate_adds_dynamic_context_and_exact_deferred_tool_costs() {
        let stable_revisions = visible_session_tool_revisions(std::iter::empty());
        let transcript_payload = raw_json_object(r#"{"content":"hello🙂"}"#);
        let latest_summary = raw_json_object(r#"{"summary":"prior"}"#);
        let provider_state = raw_json_object(r#"{"opaque":"state"}"#);
        let inputs = worker_pb::TurnContextInputs {
            transcript_items: vec![worker_pb::TurnContextTranscriptItem {
                role: "user".to_string(),
                kind: "user_message".to_string(),
                payload: Some(transcript_payload.clone()),
                ..Default::default()
            }],
            latest_summary: Some(latest_summary.clone()),
            provider_state: Some(provider_state.clone()),
            ..Default::default()
        };
        let dynamic_bytes = "user".len()
            + "user_message".len()
            + transcript_payload.utf8_json.len()
            + latest_summary.utf8_json.len()
            + provider_state.utf8_json.len();
        assert_eq!(
            estimated_context_tokens(&inputs, &stable_revisions),
            estimated_session_context_tokens(
                session_context_static_bytes(&stable_revisions) + dynamic_bytes
            )
        );

        let deferred = athena_core_control::session_tool_catalog_records()
            .into_iter()
            .find(|tool| tool.exposure == athena_core_control::ToolExposure::Deferred)
            .expect("deferred tool");
        let activation = json!({
            "active_tools": [{
                "tool_id": deferred.tool_id,
                "name": deferred.name,
                "revision": deferred.revision,
            }],
        });
        let active_revisions = visible_session_tool_revisions([&activation]);
        assert_eq!(
            estimated_context_tokens(&inputs, &active_revisions),
            estimated_session_context_tokens(
                session_context_static_bytes(&active_revisions) + dynamic_bytes
            )
        );
        assert!(
            estimated_context_tokens(&inputs, &active_revisions)
                > estimated_context_tokens(&inputs, &stable_revisions)
        );
    }
}

pub(super) async fn context_pressure_tokens(
    pool: &PgPool,
    transcript_id: Uuid,
    inputs: &worker_pb::TurnContextInputs,
    visible_tool_revisions: &std::collections::BTreeMap<String, String>,
) -> Result<i64, StoreError> {
    let provider_observed: i64 = sqlx::query_scalar!(
        "SELECT COALESCE((SELECT active_context_tokens FROM session_turns \
          WHERE transcript_id = $1 AND context_generation = $2 \
          ORDER BY turn_index DESC LIMIT 1), 0) AS \"value!\"",
        transcript_id,
        inputs.context_generation
    )
    .fetch_one(pool)
    .await?;
    Ok(estimated_context_tokens(inputs, visible_tool_revisions).max(provider_observed))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn maybe_compact_before_turn(
    pool: &PgPool,
    gateway: &RuntimeWorkerGateway,
    edition: &EditionExtension,
    claim: &runtime_claims::TranscriptDriverClaim,
    facts: &SessionFacts,
    transcript_id: Uuid,
    directive_id: Uuid,
    model_access: &model_access::ResolvedModelAccess,
    model_policy: &turns::ModelContextPolicy,
    forced: bool,
    driver_stop: &tokio_util::sync::CancellationToken,
) -> Result<CompactionAdmission, StoreError> {
    if driver_stop.is_cancelled() {
        return Err(supervisor::driver_stopped_error());
    }
    let resolved_step = read_resolved_agent_step(
        pool,
        facts.session_id,
        transcript_id,
        model_access.model_route_id,
    )
    .await?;
    let pressure = context_pressure_tokens(
        pool,
        transcript_id,
        &resolved_step.context_inputs,
        &resolved_step.visible_tool_revisions,
    )
    .await?;
    if !forced && pressure < model_policy.auto_compact_input_tokens {
        return Ok(CompactionAdmission::NotRequired);
    }
    let max_input_tokens = u32::try_from(model_policy.auto_compact_input_tokens).map_err(|_| {
        StoreError::Conflict("compaction input policy exceeds worker protocol range".to_string())
    })?;
    let mut spec = worker_pb::CompactionSpec {
        inference_target: Some(inference_target_from_access(
            model_access,
            resolved_step.thinking.as_ref(),
        )?),
        context_inputs: Some(resolved_step.context_inputs),
        max_output_tokens: match resolved_step.thinking {
            Some(athena_core_control::inference::ThinkingChoice::BudgetTokens(tokens)) => {
                (tokens + COMPACTION_MAX_OUTPUT_TOKENS).min(64_000)
            }
            _ => COMPACTION_MAX_OUTPUT_TOKENS,
        },
        max_input_tokens,
        additional_history_units_to_defer: 0,
    };
    let adapter = crate::runtime::inference_adapter_from_storage(&model_access.adapter)
        .map_err(StoreError::Validation)?;
    if !gateway.has_connected_worker_for_adapter(adapter).await {
        return Ok(CompactionAdmission::RetryLater);
    }
    // Context-limit responses revise the checkpoint boundary and are not
    // transient retries of the same provider request. Keep their sequence
    // independent so every smaller whole-unit plan can be tried, while an
    // identical boundary still receives only the ordinary bounded retry set.
    let mut dispatch_sequence = 0_u64;
    let mut boundary_attempt = 0_u32;
    let result = loop {
        dispatch_sequence = dispatch_sequence.checked_add(1).ok_or_else(|| {
            StoreError::Conflict("compaction dispatch sequence overflowed".to_string())
        })?;
        boundary_attempt += 1;
        if driver_stop.is_cancelled() {
            return Err(supervisor::driver_stopped_error());
        }
        if !queue::runtime_assignment_allowed(pool, claim, transcript_id, directive_id).await? {
            return Ok(CompactionAdmission::Interrupted);
        }
        // The worker chooses the precise checkpoint boundary. Reserve its
        // bounded input estimate here rather than duplicating that projection.
        let Some(admission) = inference_admission::admit(
            pool,
            gateway,
            claim,
            directive_id,
            model_access.model_route_id,
            inference_admission::reserved_input_tokens(pressure.min(i64::from(max_input_tokens))),
            driver_stop,
        )
        .await?
        else {
            return Ok(CompactionAdmission::Interrupted);
        };
        if let Some(message) = model_access::recheck_resolved_model_access_policy(
            pool,
            edition,
            facts.team_id,
            model_access,
        )
        .await?
        {
            return Ok(CompactionAdmission::PolicyDenied(message));
        }
        let assigned = match gateway
            .dispatch_compaction(
                format!("compact:{transcript_id}:{directive_id}:{dispatch_sequence}"),
                spec.clone(),
            )
            .await
        {
            Ok(assigned) => assigned,
            Err(_) => return Ok(CompactionAdmission::RetryLater),
        };
        let observed = observe_provider_task(
            pool,
            gateway,
            claim,
            runtime_claims::ProviderActivity::Compacting,
            assigned,
            driver_stop,
        )
        .await?;
        admission.observe(pool, &observed).await;
        match observed {
            AwaitTaskOutcome::DriverStopped => return Err(supervisor::driver_stopped_error()),
            AwaitTaskOutcome::Interrupted { .. } => return Ok(CompactionAdmission::Interrupted),
            AwaitTaskOutcome::Finished(TaskOutcome::Compaction(result)) => break result,
            AwaitTaskOutcome::Finished(TaskOutcome::Failed(error))
                if super::worker_failure(&error)
                    .is_some_and(|failure| failure.code == "provider_context_limit") =>
            {
                spec.additional_history_units_to_defer = spec
                    .additional_history_units_to_defer
                    .checked_add(1)
                    .ok_or_else(|| {
                        StoreError::Conflict(
                            "compaction context-deferral count overflowed".to_string(),
                        )
                    })?;
                boundary_attempt = 0;
            }
            AwaitTaskOutcome::Finished(TaskOutcome::Failed(error))
                if super::worker_failure(&error).is_some_and(|failure| failure.retryable)
                    && boundary_attempt < MAX_PROVIDER_ATTEMPTS => {}
            AwaitTaskOutcome::Finished(TaskOutcome::Cancelled | TaskOutcome::Lost)
                if boundary_attempt < MAX_PROVIDER_ATTEMPTS => {}
            AwaitTaskOutcome::Finished(TaskOutcome::Failed(error)) => {
                return Err(StoreError::Conflict(format!(
                    "required compaction failed: {}",
                    super::worker_failure(&error)
                        .map(|failure| failure.message.as_str())
                        .unwrap_or("worker returned an invalid failure")
                )))
            }
            AwaitTaskOutcome::Finished(TaskOutcome::Cancelled | TaskOutcome::Lost) => {
                return Err(StoreError::Conflict(
                    "required compaction worker was lost after three attempts".to_string(),
                ))
            }
            AwaitTaskOutcome::Finished(_) => {
                return Err(StoreError::Conflict(
                    "worker returned the wrong result type for compaction".to_string(),
                ))
            }
        }
        tokio::select! {
            _ = driver_stop.cancelled() => return Err(supervisor::driver_stopped_error()),
            _ = tokio::time::sleep(provider_retry_delay(boundary_attempt)) => {}
        }
    };
    if !result.compacted {
        return Err(StoreError::Validation(
            "required compaction could not find a safe checkpoint boundary".to_string(),
        ));
    }
    let covers_through_seq = i32::try_from(result.covers_through_seq).map_err(|_| {
        StoreError::Validation("compaction cutoff exceeds durable sequence range".to_string())
    })?;
    let source_message_count = i32::try_from(result.source_message_count).map_err(|_| {
        StoreError::Validation("compaction source count exceeds durable range".to_string())
    })?;
    let tail_message_count = i32::try_from(result.tail_message_count).map_err(|_| {
        StoreError::Validation("compaction tail count exceeds durable range".to_string())
    })?;
    let preserved_recent_message_count = i32::try_from(result.preserved_recent_message_count)
        .map_err(|_| {
            StoreError::Validation(
                "compaction preserved-message count exceeds durable range".to_string(),
            )
        })?;
    let loaded_skills = Value::Array(Vec::new());
    // Activation belongs to the sampled Rust snapshot, independent of the
    // worker's chosen text boundary. Retain even activations in its raw tail.
    let active_tools = Value::Array(
        selected_tool_records(&resolved_step.visible_tool_revisions)
            .filter(|record| record.exposure == athena_core_control::ToolExposure::Deferred)
            .map(|record| {
                json!({
                    "tool_id": record.tool_id,
                    "name": record.name,
                    "revision": record.revision,
                })
            })
            .collect(),
    );
    let usage = result.usage.as_ref().ok_or_else(|| {
        StoreError::Validation("compaction result omitted provider usage".to_string())
    })?;
    let usage_pricing_status = match model_access.connection_scope.as_str() {
        "installation" => turns::CompactionPricing::Pending,
        "team" => turns::CompactionPricing::External,
        other => {
            return Err(StoreError::Validation(format!(
                "model route has invalid connection scope {other:?}"
            )))
        }
    };
    let checkpoint_usage = Some(turns::CompactionUsage {
        model_id: model_access.model_id,
        model_route_id: model_access.model_route_id,
        inference_connection_id: model_access.connection_id,
        pricing_status: usage_pricing_status,
        input_tokens: usage_i64(usage.input_tokens, "input tokens")?,
        output_tokens: usage_i64(usage.output_tokens, "output tokens")?,
        cache_read_tokens: usage_i64(usage.cache_read_tokens, "cache-read tokens")?,
        cache_write_tokens: usage_i64(usage.cache_write_tokens, "cache-write tokens")?,
        reasoning_output_tokens: usage_i64(
            usage.reasoning_output_tokens,
            "reasoning-output tokens",
        )?,
    });
    let installed = turns::persist_compaction_checkpoint(
        pool,
        claim,
        turns::PersistCompactionCheckpoint {
            session_id: facts.session_id,
            transcript_id,
            model_route_id: model_access.model_route_id,
            directive_id: Some(directive_id),
            summary_text: &result.summary_text,
            loaded_skills: &loaded_skills,
            active_tools: &active_tools,
            covers_through_seq,
            source_message_count,
            tail_message_count,
            preserved_recent_message_count,
            strategy: &result.strategy,
            usage: checkpoint_usage,
        },
    )
    .await?;
    if !installed {
        return Err(StoreError::Conflict(
            "required compaction checkpoint was not installed".to_string(),
        ));
    }
    if let Ok(payload) = session_compaction_notice_stream_payload() {
        gateway
            .publish_active_session_payload(transcript_id, payload)
            .await;
    }
    if let Err(error) =
        usage::record_compaction_usage(pool, edition, transcript_id, covers_through_seq).await
    {
        tracing::warn!(
            %transcript_id,
            covers_through_seq,
            error = %error,
            "compaction usage deferred to recovery"
        );
    }
    Ok(CompactionAdmission::Installed)
}
