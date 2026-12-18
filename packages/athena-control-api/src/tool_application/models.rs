//! Model-facing decoding for the canonical team model/connection operations.

use athena_core_control::FailureKind;
use serde_json::{json, Value};
use uuid::Uuid;

use super::decode;
use crate::{models_catalog as catalog, ApplicationError};

pub(crate) async fn execute(
    application: &catalog::ModelCatalogApplication,
    user_id: Uuid,
    tool_name: &str,
    input: &Value,
) -> Result<Value, ApplicationError> {
    if tool_name == "athena_model_connection" && input.get("lab_id").is_some() {
        let lab_id = decode(&input["lab_id"])?;
        let principal =
            athena_core_control_service::store::session_api_authority::SessionApiPrincipal::Human {
                user_id,
            };
        return match input["action"].as_str() {
            Some("register") => {
                let receipt = catalog::lab::register(
                    application,
                    principal,
                    Some(lab_id),
                    input["idempotency_key"].as_str().unwrap_or_default(),
                    decode(&input["endpoint"])?,
                )
                .await?;
                Ok(json!(receipt))
            }
            Some("disable") => {
                let connection_id = decode(&input["connection_id"])?;
                catalog::lab::disable(application, principal, Some(lab_id), connection_id).await?;
                Ok(json!({"connection_id": connection_id, "disabled": true}))
            }
            _ => Err(ApplicationError::known_invalid(
                "invalid_action",
                "action",
                "unknown lab connection operation",
            )),
        };
    }
    let team_id = decode(&input["team_id"])?;
    match (tool_name, input["action"].as_str()) {
        ("athena_model", Some("list")) => {
            catalog::list_models_for_user(application, user_id, team_id,
                decode(&json!({"include_unavailable": input["include_unavailable"].as_bool().unwrap_or(true)}))?).await
        }
        ("athena_model", Some("create")) => {
            catalog::create_model_for_user(application, user_id, team_id, decode(&input["model"])?).await
        }
        ("athena_model", Some("update")) => {
            catalog::update_model_for_user(application, user_id, team_id,
                decode(&input["model_id"])?, decode(&input["model"])?).await
        }
        ("athena_model", Some("disable")) => {
            let model_id: Uuid = decode(&input["model_id"])?;
            catalog::disable_model_for_user(application, user_id, team_id, model_id).await?;
            Ok(json!({"model_id": model_id, "disabled": true}))
        }
        ("athena_model_connection", Some("list")) => {
            catalog::list_connections_for_user(application, user_id, team_id).await
        }
        ("athena_model_connection", Some("create")) => {
            catalog::create_connection_for_user(application, user_id, team_id, decode(&input["connection"])?).await
        }
        ("athena_model_connection", Some("set_routes")) => {
            catalog::update_connection_routes_for_user(application, user_id, team_id,
                decode(&input["connection_id"])?, decode(&json!({"routes": input["routes"]}))?).await
        }
        ("athena_model_connection", Some("disable")) => {
            let connection_id: Uuid = decode(&input["connection_id"])?;
            catalog::disable_connection_for_user(application, user_id, team_id, connection_id).await?;
            Ok(json!({"connection_id": connection_id, "disabled": true}))
        }
        _ => Err(ApplicationError::known(FailureKind::InvalidArgument,
            "unknown_tool_operation", "Unknown model catalog operation")),
    }
}
