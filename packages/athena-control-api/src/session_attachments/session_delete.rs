use super::*;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DeleteSessionBody {
    operation_id: Uuid,
}

pub(super) async fn delete_session(
    State(CommandsHttpState {
        auth,
        commands: state,
        worker_gateway,
    }): State<CommandsHttpState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id)): crate::ApiPath<(Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<DeleteSessionBody>,
) -> Result<Json<Value>, ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &auth, &headers).await?;
    crate::session_api::archive_session_for_caller(
        &state.store,
        &state.runtime,
        &worker_gateway,
        &crate::run_api::RunCaller::Human {
            user_id: user.user_id,
        },
        lab_id,
        session_id,
        body.operation_id,
    )
    .await
    .map(Json)
}
