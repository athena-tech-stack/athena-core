//! Shared managed/MCP adapter; the attached-inspector application owns reads.

use serde_json::{json, Value};
use uuid::Uuid;

use super::{decode, project, ToolApplication};
use crate::{overlay_inspectors, tool_inspection, ApplicationError};

pub(super) async fn execute(
    app: &ToolApplication,
    user_id: Uuid,
    session_id: Uuid,
    input: &Value,
) -> Result<Value, ApplicationError> {
    match input["action"].as_str() {
        Some("list") => {
            let offset = input["offset"].as_i64().unwrap_or(0);
            let mut page = overlay_inspectors::list_for_session(
                &app.store,
                session_id,
                user_id,
                input["source_id"].as_str(),
                input["limit"].as_i64().unwrap_or(50),
                offset,
            )
            .await?;
            // The existing collection cursor advances only through returned
            // rows; use the shared response byte budget as well as row bounds.
            loop {
                let value = project(&page)?;
                if tool_inspection::fits(&value) {
                    return Ok(value);
                }
                if page.inspectors.len() <= 1 {
                    return Err(ApplicationError::known_internal(
                        "inspector summary exceeds the response budget",
                    ));
                }
                page.inspectors.pop();
                page.next_offset = Some(offset.saturating_add(page.inspectors.len() as i64));
            }
        }
        Some("inspect") => {
            let inspector_id = decode(&input["inspector_id"])?;
            let document = overlay_inspectors::inspect_for_session(
                &app.store,
                session_id,
                user_id,
                inspector_id,
            )
            .await?;
            tool_inspection::inspect_document(
                "athena_inspector",
                "inspector",
                json!({"inspector_id": inspector_id}),
                &project(document)?,
                input,
            )
        }
        _ => Err(ApplicationError::known_invalid(
            "invalid_inspector_action",
            "action",
            "action must be list or inspect",
        )),
    }
}
