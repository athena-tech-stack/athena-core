use super::*;

/// The session facts the loop resolves once per directive.
#[derive(Debug)]
pub(super) struct SessionFacts {
    pub(super) session_id: Uuid,
    pub(super) transcript_id: Uuid,
    pub(super) model_route_id: Uuid,
    pub(super) user_id: Uuid,
    pub(super) lab_id: Uuid,
    pub(super) team_id: Uuid,
    pub(super) has_lab_access: bool,
    pub(super) approval_mode: String,
}

#[derive(sqlx::FromRow)]
struct SessionFactsRow {
    id: Uuid,
    transcript_id: Uuid,
    model_route_id: Uuid,
    user_id: Uuid,
    lab_id: Uuid,
    team_id: Uuid,
    has_lab_access: bool,
}

#[derive(Default)]
pub(super) struct SampleFocus<'a> {
    pub run_ids: Vec<Uuid>,
    pub attachments: &'a [Value],
}

pub(super) fn sample_focus(inputs: &turns::TurnContextInputs) -> SampleFocus<'_> {
    let ingress = inputs
        .transcript_items
        .iter()
        .rev()
        .find(|item| matches!(item.kind.as_str(), "user_message" | "run_wake"))
        .map(|item| (item.kind.as_str(), &item.payload))
        .or_else(|| {
            inputs
                .compacted_ingress
                .as_ref()
                .map(|(kind, payload)| (kind.as_str(), payload))
        });
    let mut focus = SampleFocus::default();
    match ingress {
        Some(("run_wake", payload)) => {
            focus.run_ids.extend(
                payload["run_id"]
                    .as_str()
                    .and_then(|id| id.parse::<Uuid>().ok()),
            );
        }
        Some(("user_message", payload)) => {
            focus.attachments = payload["attachments"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default();
            let runs = focus
                .attachments
                .iter()
                .filter(|a| matches!(a["type"].as_str(), Some("run" | "run_node" | "artifact")))
                .filter_map(|a| a["runId"].as_str()?.parse::<Uuid>().ok());
            for id in runs {
                if !focus.run_ids.contains(&id) {
                    focus.run_ids.push(id);
                }
            }
        }
        _ => {}
    }
    focus
}

pub(super) async fn build_session_runtime_context(
    store: &PgCoreControlStore,
    facts: &SessionFacts,
    requested_focus_ids: &[Uuid],
) -> Result<Value, StoreError> {
    let compute =
        crate::compute::compute_summary_for_user(store, facts.lab_id, facts.user_id).await?;
    let runs = athena_core_control_service::store::run_context::run_context_summaries(
        store.pool(),
        facts.lab_id,
        facts.session_id,
        requested_focus_ids,
    )
    .await?;
    let runs = runs
        .into_iter()
        .map(|run| {
            let display_name = run
                .name
                .filter(|name| !name.trim().is_empty())
                .unwrap_or_else(|| format!("Run {}", run.run_number));
            json!({
                "run_id": run.id,
                "name": display_name,
                "status": athena_core_control::run_status_wire(run.status),
                "workspace_name": run.workspace_name,
                "branch_name": run.launch_source.branch_name(),
                "node_count": run.node_count,
                "failure": run.failure,
            })
        })
        .collect::<Vec<_>>();
    let grant = store
        .resolve_agent_grant(facts.lab_id, facts.transcript_id)
        .await?;
    let authority = grant.named_role().map_or("Restricted", |role| role.name());
    let mut tx = store.pool().begin().await?;
    let path =
        athena_core_control_service::store::agent_tree::lineage_tx(&mut tx, facts.transcript_id)
            .await?;
    path.require_active()?;
    let family =
        athena_core_control_service::store::agent_tree::family_tx(&mut tx, facts.transcript_id)
            .await?;
    tx.commit().await?;
    Ok(json!({
        "compute": compute,
        "runs": runs,
        "authority": authority,
        "memory_namespaces": path.memory_namespaces(),
        "agent_family": family,
    }))
}

pub(super) async fn session_facts(
    pool: &PgPool,
    transcript_id: Uuid,
) -> Result<Option<SessionFacts>, StoreError> {
    let mut tx = pool.begin().await?;
    let row = sqlx::query_as!(
        SessionFactsRow,
        r#"
        SELECT s.id AS "id!", t.id AS "transcript_id!",
               t.model_route_id AS "model_route_id!",
               t.user_id AS "user_id!", s.lab_id AS "lab_id!",
               l.team_id AS "team_id!",
               EXISTS (SELECT 1 FROM effective_lab_members lm
                       WHERE lm.lab_id = s.lab_id AND lm.user_id = t.user_id) AS "has_lab_access!"
        FROM session_transcripts t
        JOIN athena_sessions s ON s.id = t.session_id
        JOIN labs l ON l.id = s.lab_id
        WHERE t.id = $1 AND t.ended_at IS NULL AND s.archived_at IS NULL
          AND s.archive_operation_id IS NULL
          AND t.lifecycle_generation = s.lifecycle_generation
        "#,
        transcript_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else { return Ok(None) };
    let mode = athena_core_control_service::store::agent_tree::lineage_tx(&mut tx, transcript_id)
        .await?
        .approval_mode()?;
    tx.commit().await?;
    Ok(Some(SessionFacts {
        session_id: row.id,
        transcript_id: row.transcript_id,
        model_route_id: row.model_route_id,
        user_id: row.user_id,
        lab_id: row.lab_id,
        team_id: row.team_id,
        has_lab_access: row.has_lab_access,
        approval_mode: mode.as_str().to_owned(),
    }))
}

/// Persist the model turn's assistant text blocks as transcript items — one
/// `assistant_text` item per text block with `{text, stream_key, stream_id}`.
/// Tool-use blocks are handled by the call/tool-result path.
pub(super) fn assistant_text_payloads(
    directive_id: Uuid,
    stream_occurrence_id: Uuid,
    content_blocks: &[worker_pb::ModelContentBlock],
) -> Result<Vec<Value>, StoreError> {
    let mut payloads = Vec::new();
    let mut text_index = 0usize;
    for block in content_blocks {
        let Some(worker_pb::model_content_block::Kind::Text(block)) = block.kind.as_ref() else {
            continue;
        };
        let stream_key = if block.stream_key.is_empty() {
            format!("text:{text_index}")
        } else if block.stream_key.trim().is_empty() {
            return Err(StoreError::Validation(
                "assistant text stream key is invalid".to_string(),
            ));
        } else {
            block.stream_key.clone()
        };
        let stream_id = assistant_text_stream_id(directive_id, stream_occurrence_id, &stream_key);
        let text = (!block.text.is_empty())
            .then_some(block.text.as_str())
            .ok_or_else(|| StoreError::Validation("assistant text block is empty".to_string()))?;
        let payload = json!({
            "text": text,
            "stream_key": stream_key,
            "stream_id": stream_id,
        });
        payloads.push(payload);
        text_index += 1;
    }
    Ok(payloads)
}

pub(super) const MAX_PROVIDER_ATTEMPTS: u32 = 3;
pub(super) fn provider_retry_delay(failed_attempt: u32) -> std::time::Duration {
    if failed_attempt <= 1 {
        std::time::Duration::from_secs(30)
    } else {
        std::time::Duration::from_secs(60)
    }
}
/// Compaction is a bounded summarization operation rather than an agent-turn
/// output budget. Anthropic requires this transport field on every request.
pub(super) const COMPACTION_MAX_OUTPUT_TOKENS: u32 = 16_384;
pub(super) const INTERNAL_SESSION_FAILURE_NOTICE: &str =
    "The session could not complete this turn. This message was not completed.";

pub(super) fn worker_failure(
    error: &worker_pb::ErrorInfo,
) -> Option<&athena_proto::common::v1::Failure> {
    error.failure.as_ref()
}

pub(super) fn model_failure_category(error: &worker_pb::ErrorInfo) -> &'static str {
    let Some(failure) = worker_failure(error) else {
        return "unknown";
    };
    match failure.code.as_str() {
        "provider_auth" => "provider_auth",
        "provider_timeout" => "provider_timeout",
        "provider_protocol" => "provider_protocol",
        "provider_malformed_tool_call" => "provider_malformed_tool_call",
        "provider_incomplete_stream" => "provider_incomplete_stream",
        "provider_context_limit" => "provider_context_limit",
        "provider_error" if failure.retryable => "provider_unavailable",
        "provider_error" => "provider_error",
        "context_compile_error" => "context_compile",
        "worker_internal" => "worker_internal",
        "cancelled" => "cancelled",
        _ => "unknown",
    }
}

pub(super) fn model_failure_notice(
    error: &worker_pb::ErrorInfo,
) -> (&'static str, athena_core_control::Failure) {
    use athena_core_control::{Failure, FailureKind};

    let internal = || {
        Failure::known(
            FailureKind::Internal,
            "session_failure",
            INTERNAL_SESSION_FAILURE_NOTICE,
        )
    };
    let Some(mut failure) = worker_failure(error)
        .cloned()
        .and_then(|f| crate::application_error::decode_protocol_failure(f).ok())
    else {
        return ("error", internal());
    };
    // Worker diagnostics may contain provider payloads. Only share allowlisted
    // codes and locally authored messages with either transcript.
    let notice = match model_failure_category(error) {
        "provider_auth" => {
            "The model provider rejected this turn's credentials. Check the provider connection before trying again."
        }
        "provider_timeout" => "The model provider did not respond in time. This message was not completed.",
        "provider_malformed_tool_call" => "The model returned a malformed tool call. Athena did not execute that call. Try asking for a simpler tool call.",
        "provider_protocol" => "The model provider returned an invalid response. This message was not completed.",
        "provider_incomplete_stream" => "The model provider stopped streaming before the response was complete.",
        "provider_context_limit" => "The model provider rejected the request because it exceeded the context limit.",
        "provider_unavailable" => {
            "The model provider is temporarily unavailable. This message was not completed."
        }
        "provider_error" => {
            "The model provider could not complete this turn. This message was not completed."
        }
        "context_compile" => {
            "The session could not prepare this turn. This message was not completed."
        }
        _ => return ("error", internal()),
    };
    let status = if failure.code == "provider_timeout" {
        "idle"
    } else {
        "error"
    };
    failure.message = notice.to_owned();
    (status, failure)
}

pub(super) async fn terminalize_directive_with_notice(
    pool: &PgPool,
    store: &PgCoreControlStore,
    gateway: &RuntimeWorkerGateway,
    claim: &runtime_claims::TranscriptDriverClaim,
    directive_id: Uuid,
    transcript_status: &str,
    notice: queue::DirectiveNotice<'_>,
) -> Result<(), StoreError> {
    let notice = queue::terminalize_with_notice(
        pool,
        claim,
        directive_id,
        "dropped",
        transcript_status,
        notice,
    )
    .await?;
    let Some(notice) = notice else {
        return Ok(());
    };
    publish_notice(pool, store, gateway, notice).await;
    Ok(())
}

pub(super) async fn publish_notice(
    pool: &PgPool,
    store: &PgCoreControlStore,
    gateway: &RuntimeWorkerGateway,
    notice: queue::TerminalNotice,
) {
    if let Ok(Some(entry)) =
        crate::session_api::projected_entry_by_id(pool, notice.transcript_id, notice.item_id).await
    {
        gateway
            .publish_active_session_payload(notice.transcript_id, entry.payload)
            .await;
    }
    publish_transcript_state(store, gateway, notice.transcript_id).await;
}
