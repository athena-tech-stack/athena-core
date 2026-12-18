//! Thin MCP adapter over browser compute-identity commands.
use super::{decode, ToolApplication};
use crate::ApplicationError;
use serde_json::Value;
use uuid::Uuid;

pub(super) async fn execute(
    app: &ToolApplication,
    user_id: Uuid,
    input: &Value,
) -> Result<Value, ApplicationError> {
    let lab_id = decode(&input["lab_id"])?;
    match input["action"].as_str() {
        Some("list") => {
            crate::compute::list_identities_for_user(
                &app.store,
                lab_id,
                user_id,
                input["active_only"].as_bool().unwrap_or(false),
            )
            .await
        }
        Some("create") => {
            let mut body = input.as_object().expect("validated input").clone();
            body.remove("action");
            body.remove("lab_id");
            crate::compute::create_identity_for_user(
                &app.store,
                lab_id,
                user_id,
                decode(&Value::Object(body))?,
            )
            .await
        }
        Some("rotate_token") => {
            crate::compute::rotate_identity_token_for_user(
                &app.store,
                lab_id,
                user_id,
                decode(&input["compute_identity_id"])?,
            )
            .await
        }
        Some("revoke") => {
            crate::compute::revoke_identity_for_user(
                &app.store,
                &app.runtime,
                lab_id,
                user_id,
                decode(&input["compute_identity_id"])?,
            )
            .await
        }
        _ => Err(ApplicationError::known_invalid(
            "invalid_action",
            "action",
            "Unknown compute identity action",
        )),
    }
}
