//! Browser transcript lifecycle adapters over the canonical Session application owner.

use crate::ApplicationError;

use super::*;
use athena_core_control_service::store::{
    session_api_authority::{self, SessionApiPrincipal},
    session_lifecycle, StoreError,
};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CreateTranscriptBody {
    idempotency_key: String,
    model_route_id: Option<Uuid>,
    thinking: Option<athena_core_control::inference::ThinkingChoice>,
    approval_mode: Option<String>,
    memory_namespaces: Option<Vec<String>>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TranscriptLifecycleBody {
    operation_id: Uuid,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PatchTranscriptModelBody {
    idempotency_key: String,
    model_route_id: Option<Uuid>,
    thinking: Option<athena_core_control::inference::ThinkingChoice>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SetTranscriptApprovalModeBody {
    idempotency_key: String,
    approval_mode: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SetTranscriptMemoryNamespacesBody {
    idempotency_key: String,
    #[serde(deserialize_with = "serde::Deserialize::deserialize")]
    memory_namespaces: Option<Vec<String>>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SetTranscriptTitleBody {
    title: Option<String>,
}

fn browser_approval_mode(
    value: &str,
) -> Result<crate::session_api::AgentApprovalMode, ApplicationError> {
    match value {
        "ask" => Ok(crate::session_api::AgentApprovalMode::Ask),
        "edits" => Ok(crate::session_api::AgentApprovalMode::Edits),
        "skip" => Ok(crate::session_api::AgentApprovalMode::Skip),
        _ => Err(detail(
            StatusCode::UNPROCESSABLE_ENTITY,
            "approval_mode must be 'ask', 'edits', or 'skip'",
        )),
    }
}

/// Resumes a transcript through the canonical Agent application owner.
pub(super) async fn resume_session_transcript(
    State(state): State<SessionsReadState>,
    crate::ApiPath((lab_id, session_id, transcript_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<TranscriptLifecycleBody>,
) -> Result<Json<ProtoJson<pb::AgentSummary>>, ApplicationError> {
    let caller = browser_agent_caller(&state, &headers).await?;
    require_agent_path_geometry(&state, lab_id, session_id, transcript_id).await?;
    state
        .application
        .resume_agent(
            &caller,
            crate::session_api::ResumeAgentCommand {
                agent_id: transcript_id,
                idempotency_key: body.operation_id.to_string(),
            },
        )
        .await?;
    Ok(Json(
        transcript_summary_payload(&state.store, session_id, transcript_id, Some(true)).await?,
    ))
}

/// Creates a fresh transcript at the next ordinal and returns its canonical
/// projection with 201.
pub(super) async fn create_session_transcript(
    State(state): State<SessionsReadState>,
    crate::ApiPath((lab_id, session_id)): crate::ApiPath<(Uuid, Uuid)>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<CreateTranscriptBody>,
) -> Result<(StatusCode, Json<ProtoJson<pb::AgentSummary>>), ApplicationError> {
    let caller = browser_agent_caller(&state, &headers).await?;
    require_session_path_geometry(&state, lab_id, session_id).await?;
    let approval_mode = body
        .approval_mode
        .as_deref()
        .map(browser_approval_mode)
        .transpose()?;
    let agent = state
        .application
        .create_agent(
            &caller,
            crate::session_api::CreateAgentCommand {
                thinking: body.thinking,
                session_id,
                model_selection: body
                    .model_route_id
                    .map(crate::session_api::AgentModelSelection::ExactRoute),
                approval_mode,
                authority: None,
                memory_namespaces: body.memory_namespaces,
                title: None,
                controller_visible: false,
                idempotency_key: body.idempotency_key,
            },
        )
        .await?;
    let summary =
        transcript_summary_payload(&state.store, session_id, agent.id, Some(true)).await?;
    Ok((StatusCode::CREATED, Json(summary)))
}

/// Clears a transcript by closing it and atomically opening a fresh transcript,
/// then returns the canonical mutation state pointing at the new transcript.
pub(super) async fn clear_session_transcript(
    State(state): State<SessionsReadState>,
    crate::ApiPath((lab_id, session_id, transcript_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<TranscriptLifecycleBody>,
) -> Result<Json<ProtoJson<pb::SessionMutationStateResponse>>, ApplicationError> {
    let user_id = authenticate_private_mutation_user(&state, &headers).await?;
    let outcome = session_lifecycle::clear_session_transcript(
        state.store.pool(),
        state.store.authorization(),
        body.operation_id,
        lab_id,
        session_id,
        transcript_id,
        user_id,
    )
    .await
    .map_err(session_mutation_store_error)?;
    let new_transcript_id = outcome.transcript.id;
    let session_row = reload_session_row(&state, session_id, user_id).await?;
    let session_summary = summary_payload(&state.store, &session_row, user_id, Some(true)).await?;
    let transcript_summary =
        transcript_summary_payload(&state.store, session_id, new_transcript_id, Some(true)).await?;

    if !outcome.idempotent_replay {
        match athena_runtime_plane::session_cleared_stream_payload(pb::SessionClearResponse {
            open_agent_id: new_transcript_id.to_string(),
            archived_entry_count: outcome
                .archived_entry_count
                .try_into()
                .map_err(|_| ApplicationError::known_internal("invalid archived entry count"))?,
            cleared_pending_directive_count: outcome
                .cleared_pending_directive_count
                .try_into()
                .map_err(|_| ApplicationError::known_internal("invalid cleared directive count"))?,
        }) {
            Ok(payload) => {
                state
                    .gateway
                    .publish_session_payload(transcript_id, payload)
                    .await
            }
            Err(error) => tracing::error!(
                %transcript_id,
                %error,
                "canonical transcript-clear stream payload was rejected"
            ),
        }
        for descendant_id in &outcome.closed_descendant_ids {
            match athena_runtime_plane::session_stream_payload_from_value(serde_json::json!({
                "deleted": {"agentId": descendant_id.to_string()},
            })) {
                Ok(payload) => {
                    state
                        .gateway
                        .publish_session_payload(*descendant_id, payload)
                        .await
                }
                Err(error) => tracing::error!(
                    agent_id = %descendant_id,
                    %error,
                    "canonical descendant-close stream payload was rejected"
                ),
            }
        }
        publish_session_state(&state.store, &state.gateway, session_id, new_transcript_id).await;
    }

    Ok(Json(mutation_state(
        "cleared",
        session_summary,
        transcript_summary,
    )))
}

/// Closes a quiescent transcript through the canonical Agent application owner.
pub(super) async fn close_session_transcript(
    State(state): State<SessionsReadState>,
    crate::ApiPath((lab_id, session_id, transcript_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<TranscriptLifecycleBody>,
) -> Result<Json<ProtoJson<pb::SessionMutationStateResponse>>, ApplicationError> {
    let caller = browser_agent_caller(&state, &headers).await?;
    require_agent_path_geometry(&state, lab_id, session_id, transcript_id).await?;
    let crate::run_api::RunCaller::Human { user_id } = caller else {
        unreachable!("browser auth is human-only")
    };
    state
        .application
        .close_agent(
            &caller,
            crate::session_api::CloseAgentCommand {
                agent_id: transcript_id,
                idempotency_key: body.operation_id.to_string(),
            },
        )
        .await?;
    let session_row = reload_session_row(&state, session_id, user_id).await?;
    let session_summary = summary_payload(&state.store, &session_row, user_id, Some(true)).await?;
    let transcript_summary =
        transcript_summary_payload(&state.store, session_id, transcript_id, Some(true)).await?;

    Ok(Json(mutation_state(
        "closed",
        session_summary,
        transcript_summary,
    )))
}

/// Lists every open transcript plus the 50 most recent closed transcripts,
/// merged and ordered by (ordinal, id).
///
/// This retained browser read is intentionally a private transcript-runtime
/// projection: it adds lifecycle status, queue counts, and active turn state
/// and has an "all open + recent closed" window. It is not an alternate Agent
/// resource listing or mutation owner; public Agent discovery remains the
/// page-token `ListAgents` application/Proto path.
pub(super) async fn list_session_transcripts(
    State(state): State<SessionsReadState>,
    crate::ApiPath((lab_id, session_id)): crate::ApiPath<(Uuid, Uuid)>,
    headers: HeaderMap,
) -> Result<crate::openapi::OpenApiJson<Vec<ProtoJson<pb::AgentSummary>>>, ApplicationError> {
    let principal =
        crate::auth::authenticate_api_caller(state.store.pool(), &state.auth, &headers).await?;
    let user_id = crate::auth::authorize_api_lab_action(
        &state.store,
        &principal,
        lab_id,
        athena_core_control::LabAction::ViewSessions,
    )
    .await?;
    let _session = visible_session_row(&state, lab_id, session_id, user_id).await?;
    let open = sqlx::query!(
        "SELECT id, ordinal \
         FROM session_transcripts \
         WHERE session_id = $1 AND user_id = $2 AND ended_at IS NULL AND visible \
         ORDER BY ordinal ASC, id ASC",
        session_id,
        user_id
    )
    .fetch_all(state.store.pool())
    .await
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let closed = sqlx::query!(
        "SELECT id, ordinal \
         FROM session_transcripts \
         WHERE session_id = $1 AND user_id = $2 AND ended_at IS NOT NULL AND visible \
         ORDER BY ordinal DESC, id DESC LIMIT 50",
        session_id,
        user_id
    )
    .fetch_all(state.store.pool())
    .await
    .map_err(|error| detail(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let mut transcripts = open
        .into_iter()
        .map(|row| (row.ordinal, row.id))
        .chain(closed.into_iter().map(|row| (row.ordinal, row.id)))
        .collect::<Vec<_>>();
    transcripts.sort_by_key(|(ordinal, id)| (*ordinal, id.to_string()));

    let can_interact = caller_can_use_sessions(&state.store, lab_id, user_id).await?;
    let mut summaries = Vec::with_capacity(transcripts.len());
    for (_, transcript_id) in transcripts {
        summaries.push(
            transcript_summary_payload(&state.store, session_id, transcript_id, Some(can_interact))
                .await?,
        );
    }
    Ok(crate::openapi::OpenApiJson(summaries))
}

/// Hydrates one exact Agent without making it discoverable through the default
/// transcript collection. The canonical application owner keeps ordinary
/// Agents owner-private and admits read-only lab observers only for Agents with
/// controller provenance. The retained browser path contributes only its
/// redundant geometry and browser-specific runtime summary projection.
pub(super) async fn get_session_transcript(
    State(state): State<SessionsReadState>,
    crate::ApiPath((lab_id, session_id, transcript_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    headers: HeaderMap,
) -> Result<crate::openapi::OpenApiJson<ProtoJson<pb::AgentSummary>>, ApplicationError> {
    let caller = browser_agent_caller(&state, &headers).await?;
    let crate::run_api::RunCaller::Human { user_id } = caller else {
        unreachable!("browser auth is human-only")
    };
    require_agent_path_geometry(&state, lab_id, session_id, transcript_id).await?;
    let authorized = session_api_authority::authorize_agent_historical_read(
        state.store.pool(),
        state.store.authorization(),
        &SessionApiPrincipal::Human { user_id },
        transcript_id,
    )
    .await
    .map_err(session_mutation_store_error)?;
    if authorized.session_id != session_id {
        return Err(detail(StatusCode::NOT_FOUND, "Agent not found"));
    }
    let can_interact = authorized.owner_user_id == user_id
        && caller_can_use_sessions(&state.store, lab_id, user_id).await?;
    Ok(crate::openapi::OpenApiJson(
        transcript_summary_payload(&state.store, session_id, transcript_id, Some(can_interact))
            .await?,
    ))
}

pub(super) async fn patch_session_transcript_model(
    State(state): State<SessionsReadState>,
    crate::ApiPath((lab_id, session_id, transcript_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<PatchTranscriptModelBody>,
) -> Result<Json<ProtoJson<pb::SessionMutationStateResponse>>, ApplicationError> {
    let caller = browser_agent_caller(&state, &headers).await?;
    require_agent_path_geometry(&state, lab_id, session_id, transcript_id).await?;
    let crate::run_api::RunCaller::Human { user_id } = caller else {
        unreachable!("browser auth is human-only")
    };
    state
        .application
        .set_agent_model(
            &caller,
            crate::session_api::SetAgentModelCommand {
                thinking: body.thinking,
                agent_id: transcript_id,
                model_selection: body
                    .model_route_id
                    .map(crate::session_api::AgentModelSelection::ExactRoute),
                idempotency_key: body.idempotency_key,
            },
        )
        .await?;
    let session_row = reload_session_row(&state, session_id, user_id).await?;
    let session_summary = summary_payload(&state.store, &session_row, user_id, Some(true)).await?;
    let transcript_summary =
        transcript_summary_payload(&state.store, session_id, transcript_id, Some(true)).await?;
    Ok(Json(mutation_state(
        "updated",
        session_summary,
        transcript_summary,
    )))
}

pub(super) async fn set_session_transcript_approval_mode(
    State(state): State<SessionsReadState>,
    crate::ApiPath((lab_id, session_id, transcript_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<SetTranscriptApprovalModeBody>,
) -> Result<Json<ProtoJson<pb::SessionMutationStateResponse>>, ApplicationError> {
    let caller = browser_agent_caller(&state, &headers).await?;
    require_agent_path_geometry(&state, lab_id, session_id, transcript_id).await?;
    let crate::run_api::RunCaller::Human { user_id } = caller else {
        unreachable!("browser auth is human-only")
    };
    let approval_mode = browser_approval_mode(&body.approval_mode)?;
    state
        .application
        .set_agent_approval_mode(
            &caller,
            crate::session_api::SetAgentApprovalModeCommand {
                agent_id: transcript_id,
                approval_mode,
                idempotency_key: body.idempotency_key,
            },
        )
        .await?;
    let session_row = reload_session_row(&state, session_id, user_id).await?;
    let session_summary = summary_payload(&state.store, &session_row, user_id, Some(true)).await?;
    let transcript_summary =
        transcript_summary_payload(&state.store, session_id, transcript_id, Some(true)).await?;
    Ok(Json(mutation_state(
        "updated",
        session_summary,
        transcript_summary,
    )))
}

pub(super) async fn set_session_transcript_memory_namespaces(
    State(state): State<SessionsReadState>,
    crate::ApiPath((lab_id, session_id, transcript_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<SetTranscriptMemoryNamespacesBody>,
) -> Result<Json<ProtoJson<pb::SessionMutationStateResponse>>, ApplicationError> {
    let caller = browser_agent_caller(&state, &headers).await?;
    require_agent_path_geometry(&state, lab_id, session_id, transcript_id).await?;
    let crate::run_api::RunCaller::Human { user_id } = caller else {
        unreachable!("browser auth is human-only")
    };
    state
        .application
        .set_agent_memory_namespaces(
            &caller,
            crate::session_api::SetAgentMemoryNamespacesCommand {
                agent_id: transcript_id,
                memory_namespaces: body.memory_namespaces,
                idempotency_key: body.idempotency_key,
            },
        )
        .await?;
    let session_row = reload_session_row(&state, session_id, user_id).await?;
    let session_summary = summary_payload(&state.store, &session_row, user_id, Some(true)).await?;
    let transcript_summary =
        transcript_summary_payload(&state.store, session_id, transcript_id, Some(true)).await?;
    Ok(Json(mutation_state(
        "updated",
        session_summary,
        transcript_summary,
    )))
}

pub(super) async fn set_session_transcript_title(
    State(state): State<SessionsReadState>,
    crate::ApiPath((lab_id, session_id, transcript_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<SetTranscriptTitleBody>,
) -> Result<Json<ProtoJson<pb::SessionMutationStateResponse>>, ApplicationError> {
    let caller = browser_agent_caller(&state, &headers).await?;
    state
        .application
        .rename_agent(
            &caller,
            crate::session_api::RenameAgentCommand {
                lab_id,
                session_id,
                agent_id: transcript_id,
                title: body.title,
            },
        )
        .await?;
    let crate::run_api::RunCaller::Human { user_id } = caller else {
        unreachable!("browser auth is human-only")
    };
    // Keep current authority locked while hydrating the browser response.
    let mut tx = crate::session_api::begin_session_projection(state.store.pool()).await?;
    session_api_authority::authorize_agent_mutation_tx(
        &mut tx,
        state.store.authorization(),
        &SessionApiPrincipal::Human { user_id },
        transcript_id,
    )
    .await
    .map_err(session_mutation_store_error)?;
    let session_row = reload_session_row_from_connection(&mut tx, session_id, user_id).await?;
    let snapshot = session_live::session_snapshot_tx(&mut tx, session_id, user_id)
        .await
        .map_err(session_mutation_store_error)?;
    let session_summary = session_snapshot_payload(&session_row, snapshot, Some(true))?;
    let snapshot = session_live::agent_snapshot_tx(&mut tx, session_id, transcript_id)
        .await
        .map_err(session_mutation_store_error)?
        .ok_or_else(|| detail(StatusCode::NOT_FOUND, "Agent not found"))?;
    let transcript_summary = transcript_snapshot_payload(snapshot, Some(true))?;
    tx.commit()
        .await
        .map_err(StoreError::from)
        .map_err(session_mutation_store_error)?;
    let mut broadcast_session = session_summary.0.clone();
    broadcast_session.can_use_session = None;
    let mut broadcast_agent = transcript_summary.0.clone();
    broadcast_agent.can_interact = None;
    broadcast_agent.delegated_requests.clear();
    broadcast_agent.children.clear();
    if let Ok(payload) =
        athena_runtime_plane::session_state_stream_payload(broadcast_session, broadcast_agent)
    {
        state
            .gateway
            .publish_session_payload(transcript_id, payload)
            .await;
    }
    Ok(Json(mutation_state(
        "updated",
        session_summary,
        transcript_summary,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn browser_agent_create_decodes_canonical_model_and_idempotency_fields() {
        let idempotency_key = Uuid::new_v4().to_string();
        let model_route_id = Uuid::new_v4().to_string();
        let decoded = serde_json::from_value::<CreateTranscriptBody>(serde_json::json!({
            "idempotency_key": idempotency_key,
            "model_route_id": model_route_id,
            "approval_mode": "ask"
        }));
        assert!(decoded.is_ok());
    }

    #[test]
    fn browser_agent_configuration_requires_one_durable_idempotency_key() {
        assert!(
            serde_json::from_value::<PatchTranscriptModelBody>(serde_json::json!({
                "model_route_id": Uuid::new_v4()
            }))
            .is_err()
        );
        assert!(
            serde_json::from_value::<SetTranscriptApprovalModeBody>(serde_json::json!({
                "approval_mode": "skip"
            }))
            .is_err()
        );
    }
}
