//! Lab tools use the same authorized operations as browser lab management.

use super::ToolApplication;
use crate::ApplicationError;
use serde_json::{json, Value};
use uuid::Uuid;

pub(super) async fn execute(
    app: &ToolApplication,
    user_id: Uuid,
    input: &Value,
    upload_expiry: std::time::Duration,
) -> Result<Value, ApplicationError> {
    match input["action"].as_str() {
        Some("list") => crate::labs_read::list_labs_for_user(
            &app.store,
            &app.runtime,
            user_id,
            input
                .get("team_id")
                .map(super::decode::<Uuid>)
                .transpose()?,
        )
        .await
        .map(|labs| json!({"total": labs.len(), "labs": labs})),
        Some("get") => Ok(
            json!({"lab": crate::labs_read::get_lab_for_user(&app.store, &app.runtime,
            super::decode(&input["lab_id"])?, user_id).await?}),
        ),
        Some("create") => Ok(
            json!({"lab": crate::labs_write::create_for_user(&app.store, &app.runtime, &app.edition,
            user_id, super::decode(&input["team_id"])?, input).await?}),
        ),
        Some("update") => {
            let mut patch = input.as_object().expect("validated tool input").clone();
            patch.remove("action");
            patch.remove("lab_id");
            Ok(
                json!({"lab": crate::labs_write::update_for_user(&app.store, &app.runtime, user_id,
                super::decode(&input["lab_id"])?, super::decode(&Value::Object(patch))?).await?}),
            )
        }
        Some("delete") => {
            let id = super::decode::<Uuid>(&input["lab_id"])?;
            crate::labs_write::delete_for_user(
                &app.store,
                &app.runtime,
                user_id,
                id,
                upload_expiry,
            )
            .await?;
            Ok(json!({"lab_id":id,"deleted":true}))
        }
        _ => Err(ApplicationError::known_invalid(
            "invalid_lab_action",
            "action",
            "Unknown lab action",
        )),
    }
}
