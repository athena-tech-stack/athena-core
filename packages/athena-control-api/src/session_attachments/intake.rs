use crate::ApplicationError;

use super::*;

// The intake: guard, ingest in-crate, then return the durable command receipt.
// PostgreSQL notifies every scheduler after the pending directive commits and
// remains the durable work queue; live state continues over the Agent watch.
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct IntakeState {
    store: PgCoreControlStore,
    auth: AuthConfig,
    application: crate::session_api::SessionApplication,
}

pub fn intake_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    application: crate::session_api::SessionApplication,
) -> Router {
    let state = IntakeState {
        store,
        auth,
        application,
    };
    Router::new()
        .route(
            "/api/labs/:lab_id/sessions/:session_id/agents/:agent_id/messages",
            axum::routing::post(post_session_message),
        )
        .route(
            "/api/labs/:lab_id/sessions/:session_id/agents/:agent_id/stop",
            axum::routing::post(post_transcript_stop),
        )
        .with_state(state)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BrowserAgentMessageBody {
    idempotency_key: String,
    content: String,
    #[serde(default)]
    attachments:
        Vec<athena_proto::json::ProtoJson<athena_proto::session::v1::MessageAttachmentInput>>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BrowserAgentStopBody {
    idempotency_key: String,
    #[serde(default)]
    reason: Option<String>,
}

async fn browser_agent_path_matches(
    pool: &sqlx::PgPool,
    lab_id: Uuid,
    session_id: Uuid,
    transcript_id: Uuid,
) -> Result<bool, ApplicationError> {
    sqlx::query_scalar!(
        "SELECT EXISTS( \
             SELECT 1 FROM session_transcripts transcript \
             JOIN athena_sessions session ON session.id = transcript.session_id \
             WHERE transcript.id = $1 AND transcript.session_id = $2 \
               AND session.lab_id = $3 \
         ) AS \"value!\"",
        transcript_id,
        session_id,
        lab_id,
    )
    .fetch_one(pool)
    .await
    .map_err(|error| app_error(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))
}

/// Interrupt (stop) a transcript: queue an interrupt directive whose commit
/// signals the scheduler and which the driver terminalizes. 202-accepted; the
/// resulting state flows over the Agent watch.
async fn post_transcript_stop(
    State(state): State<IntakeState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id, transcript_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<BrowserAgentStopBody>,
) -> Result<(StatusCode, Json<Value>), ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &state.auth, &headers).await?;
    if !browser_agent_path_matches(state.store.pool(), lab_id, session_id, transcript_id).await? {
        return Err(app_error(
            StatusCode::NOT_FOUND,
            "Agent not found".to_string(),
        ));
    }
    let outcome = state
        .application
        .interrupt_agent(
            &crate::run_api::RunCaller::Human {
                user_id: user.user_id,
            },
            crate::session_api::InterruptAgentCommand {
                agent_id: transcript_id,
                reason: body.reason,
                idempotency_key: body.idempotency_key,
            },
        )
        .await?;

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "directive_id": outcome.directive_id,
            "event_id": outcome.event_id,
            "accepted_at": outcome.accepted_at,
            "had_active_work": outcome.had_active_work,
            "agent_status": outcome.agent_status,
        })),
    ))
}
async fn post_session_message(
    State(state): State<IntakeState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id, transcript_id)): crate::ApiPath<(Uuid, Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<BrowserAgentMessageBody>,
) -> Result<(StatusCode, Json<Value>), ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &state.auth, &headers).await?;
    let pool = state.store.pool();
    if !browser_agent_path_matches(pool, lab_id, session_id, transcript_id).await? {
        return Err(app_error(
            StatusCode::NOT_FOUND,
            "Agent not found".to_string(),
        ));
    }
    let receipt = state
        .application
        .send_message(
            &crate::run_api::RunCaller::Human {
                user_id: user.user_id,
            },
            crate::session_api::SendMessageCommand {
                agent_id: transcript_id,
                text: body.content,
                attachments: body
                    .attachments
                    .iter()
                    .map(|attachment| {
                        athena_core_control_service::store::message_attachments::input_to_native(
                            &attachment.0,
                        )
                        .map_err(|error| {
                            ApplicationError::known_invalid(
                                "invalid_attachment",
                                "attachments",
                                error,
                            )
                        })
                    })
                    .collect::<Result<_, _>>()?,
                idempotency_key: body.idempotency_key,
            },
        )
        .await?;

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "id": receipt.id,
            "agent_id": receipt.agent_id,
            "accepted_at": receipt.accepted_at,
        })),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn browser_message_requires_durable_idempotency_key() {
        assert!(
            serde_json::from_value::<BrowserAgentMessageBody>(serde_json::json!({
                "content": "hello",
                "attachments": []
            }))
            .is_err()
        );
    }
}
