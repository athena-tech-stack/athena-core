//! Browser adapters for permission-request and user-input-request responses.

use super::*;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PermissionResponseBody {
    idempotency_key: String,
    approved: bool,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct UserInputResponseBody {
    idempotency_key: String,
    answers: athena_core_control::SessionQuestionAnswers,
}

pub(super) async fn respond_to_permission_request(
    State(state): State<SessionsReadState>,
    crate::ApiPath((lab_id, session_id, transcript_id, request_id)): crate::ApiPath<(
        Uuid,
        Uuid,
        Uuid,
        String,
    )>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<PermissionResponseBody>,
) -> Result<Json<ProtoJson<pb::SessionMutationStateResponse>>, ApplicationError> {
    respond_manual(
        &state,
        &headers,
        lab_id,
        session_id,
        transcript_id,
        request_id,
        if body.approved {
            crate::session_api::AgentRequestResponse::Approve
        } else {
            crate::session_api::AgentRequestResponse::Reject
        },
        body.idempotency_key,
    )
    .await
}

pub(super) async fn respond_to_user_input_request(
    State(state): State<SessionsReadState>,
    crate::ApiPath((lab_id, session_id, transcript_id, request_id)): crate::ApiPath<(
        Uuid,
        Uuid,
        Uuid,
        String,
    )>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<UserInputResponseBody>,
) -> Result<Json<ProtoJson<pb::SessionMutationStateResponse>>, ApplicationError> {
    respond_manual(
        &state,
        &headers,
        lab_id,
        session_id,
        transcript_id,
        request_id,
        crate::session_api::AgentRequestResponse::Answers(
            body.answers
                .into_iter()
                .map(|(question_id, answer)| {
                    let answer = match answer {
                        athena_core_control::SessionQuestionAnswerValue::Single(value) => {
                            crate::session_api::AnswerValue::Single(value)
                        }
                        athena_core_control::SessionQuestionAnswerValue::Multiple(values) => {
                            crate::session_api::AnswerValue::Multiple(values)
                        }
                    };
                    (question_id, answer)
                })
                .collect(),
        ),
        body.idempotency_key,
    )
    .await
}

/// Shared core for the two respond routes: look up the pending request + its
/// cause directive, ingest the manual response (which transitions the pending
/// request and transactionally signals the durable scheduler), and return
/// {status:"sent", session, transcript}.
#[allow(clippy::too_many_arguments)]
async fn respond_manual(
    state: &SessionsReadState,
    headers: &HeaderMap,
    lab_id: Uuid,
    session_id: Uuid,
    transcript_id: Uuid,
    request_id: String,
    response: crate::session_api::AgentRequestResponse,
    idempotency_key: String,
) -> Result<Json<ProtoJson<pb::SessionMutationStateResponse>>, ApplicationError> {
    let caller = browser_agent_caller(state, headers).await?;
    require_agent_path_geometry(state, lab_id, session_id, transcript_id).await?;
    let crate::run_api::RunCaller::Human { user_id } = caller else {
        unreachable!("browser auth is human-only")
    };
    state
        .application
        .respond_to_agent_request(
            &caller,
            crate::session_api::RespondToAgentRequestCommand {
                agent_id: transcript_id,
                request_id,
                response,
                idempotency_key,
            },
        )
        .await?;

    let session_row = reload_session_row(state, session_id, user_id).await?;
    let session_summary = summary_payload(&state.store, &session_row, user_id, Some(true)).await?;
    let transcript_summary =
        transcript_summary_payload(&state.store, session_id, transcript_id, Some(true)).await?;

    Ok(Json(mutation_state(
        "sent",
        session_summary,
        transcript_summary,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn browser_manual_responses_require_durable_idempotency_key() {
        assert!(
            serde_json::from_value::<PermissionResponseBody>(serde_json::json!({
                "approved": true
            }))
            .is_err()
        );
        assert!(
            serde_json::from_value::<UserInputResponseBody>(serde_json::json!({
                "answers": {"question": "answer"}
            }))
            .is_err()
        );
    }
}
