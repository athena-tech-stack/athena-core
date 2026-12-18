use crate::ApplicationError;

use super::*;
use athena_core_control_service::store::session_authoring_placement::SetSessionAuthoringPool;

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SetSessionAuthoringPoolBody {
    // The outer option distinguishes an omitted field from an explicit null.
    // Omitting a policy value must not silently clear an exact-pool selection.
    #[serde(
        default,
        rename = "authoring_compute_pool_id",
        deserialize_with = "deserialize_present_nullable_pool"
    )]
    selected_pool_id: Option<Option<Uuid>>,
    expected_version: i32,
}

fn deserialize_present_nullable_pool<'de, D>(
    deserializer: D,
) -> Result<Option<Option<Uuid>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    <Option<Uuid> as serde::Deserialize>::deserialize(deserializer).map(Some)
}

pub(super) async fn set_authoring_pool(
    State(state): State<SessionsReadState>,
    crate::ApiPath((lab_id, session_id)): crate::ApiPath<(Uuid, Uuid)>,
    headers: HeaderMap,
    crate::ApiJson(body): crate::ApiJson<SetSessionAuthoringPoolBody>,
) -> Result<Json<ProtoJson<pb::SessionSummary>>, ApplicationError> {
    let user_id = admit_for_shared_mutation(&state, &headers, lab_id).await?;
    let selected_pool_id = body.selected_pool_id.ok_or_else(|| {
        detail(
            StatusCode::UNPROCESSABLE_ENTITY,
            "authoring_compute_pool_id is required",
        )
    })?;
    crate::session_api::set_authoring_pool_for_user(
        &state.store,
        &state.runtime_state,
        &state.response_waiters,
        SetSessionAuthoringPool {
            lab_id,
            session_id,
            user_id,
            selected_compute_pool_id: selected_pool_id,
            expected_version: body.expected_version,
        },
    )
    .await?;

    let session = reload_session_row(&state, session_id, user_id).await?;
    let payload = summary_payload(&state.store, &session, user_id, Some(true)).await?;
    Ok(Json(payload))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn policy_body_distinguishes_explicit_automatic_from_omission() {
        let automatic: SetSessionAuthoringPoolBody = serde_json::from_value(serde_json::json!({
            "authoring_compute_pool_id": null,
            "expected_version": 3,
        }))
        .expect("explicit automatic policy");
        assert_eq!(automatic.selected_pool_id, Some(None));

        let omitted: SetSessionAuthoringPoolBody = serde_json::from_value(serde_json::json!({
            "expected_version": 3,
        }))
        .expect("structural parse keeps required-field admission explicit");
        assert_eq!(omitted.selected_pool_id, None);
    }
}
