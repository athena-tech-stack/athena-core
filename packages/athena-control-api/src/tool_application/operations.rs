//! Adapters from canonical session-tool JSON to authenticated Rust application
//! operations owned by the corresponding control-plane modules.

use crate::ApplicationError;

use athena_core_control_service::store::run_profiles::RunProfileRow;
use athena_core_control_service::store::PgCoreControlStore;
use axum::http::StatusCode;
use chrono::SecondsFormat;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::config::WebSearchConfig;

fn error(status: StatusCode, detail: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(status, detail)
}

fn profile_summary(row: &RunProfileRow) -> Value {
    json!({
        "id": row.id,
        "name": row.name,
        "created_at": row.created_at.to_rfc3339_opts(SecondsFormat::AutoSi, false),
    })
}

fn profile_detail(row: &RunProfileRow) -> Result<Value, ApplicationError> {
    let yaml = crate::json_yaml::json_value_to_yaml(&json!({
        "profiles": [{
            "name": row.name,
            "config": row.document["config"],
            "execution": row.document["execution"],
            "gate_policy": row.document["gate_policy"],
        }]
    }))
    .map_err(|error_value| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to project Run Profile YAML: {error_value}"),
        )
    })?;
    Ok(json!({
        "id": row.id,
        "lab_id": row.lab_id,
        "name": row.name,
        "document": athena_proto::json::to_value(&crate::run_api::encode_profile_spec(&row.document)?)
            .map_err(|error| ApplicationError::known_internal(error.to_string()))?,
        "yaml": yaml,
        "created_at": row.created_at.to_rfc3339_opts(SecondsFormat::AutoSi, false),
    }))
}

async fn execute_session_profile_tool_for_user(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    user_id: Uuid,
    input: &Value,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<Value, ApplicationError> {
    let application = crate::run_api::RunProfileApplication::new(store.clone());
    let caller = crate::run_api::RunCaller::Human { user_id };
    let action = input
        .get("action")
        .and_then(Value::as_str)
        .ok_or_else(|| error(StatusCode::UNPROCESSABLE_ENTITY, "action must be a string"))?;
    match action {
        "list" => {
            let profiles = application.list_profiles(&caller, lab_id).await?;
            Ok(json!({
                "profiles": profiles.iter().map(profile_summary).collect::<Vec<_>>()
            }))
        }
        "get" => {
            let profile_id = input
                .get("profile_id")
                .and_then(Value::as_str)
                .and_then(|value| Uuid::parse_str(value.trim()).ok())
                .ok_or_else(|| {
                    error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "profile_id must be a UUID",
                    )
                })?;
            let profile = application
                .get_profile_in_lab(&caller, lab_id, profile_id)
                .await?;
            profile_detail(&profile)
        }
        "create" => {
            let name = input
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let document = input.get("document").ok_or_else(|| {
                error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "document must be an object",
                )
            })?;
            let spec = crate::run_api::decode_profile_json(document)?;
            crate::tool_application::require_not_cancelled(cancellation)?;
            let profile = application
                .create_profile(&caller, lab_id, name, spec)
                .await?;
            profile_detail(&profile).map_err(|error| {
                error.with_certainty(athena_core_control::FailureCertainty::Unknown)
            })
        }
        "delete" => {
            let profile_id = input
                .get("profile_id")
                .and_then(Value::as_str)
                .and_then(|value| Uuid::parse_str(value.trim()).ok())
                .ok_or_else(|| {
                    error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "profile_id must be a UUID",
                    )
                })?;
            crate::tool_application::require_not_cancelled(cancellation)?;
            application
                .delete_profile_in_lab(&caller, lab_id, profile_id)
                .await?;
            Ok(json!({"deleted": true, "profile_id": profile_id}))
        }
        _ => Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("unsupported run-profile action: {action}"),
        )),
    }
}

async fn resolve_run_uuid_in_lab(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    run_id: Uuid,
) -> Result<Uuid, ApplicationError> {
    store
        .resolve_run_id_in_lab(lab_id, run_id)
        .await
        .map_err(ApplicationError::known_from_store_error)?
        .ok_or_else(|| {
            error(
                StatusCode::NOT_FOUND,
                format!("Run '{run_id}' was not found in this lab."),
            )
        })
}

async fn resolve_run_id(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    input: &Value,
) -> Result<Uuid, ApplicationError> {
    let run_id = input
        .get("run_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let run_number = input.get("run_number").and_then(Value::as_i64);
    if run_id.is_some() == run_number.is_some() {
        return Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Provide exactly one of run_id or run_number.",
        ));
    }
    if let Some(run_id) = run_id {
        let run_id = Uuid::parse_str(run_id)
            .map_err(|_| error(StatusCode::UNPROCESSABLE_ENTITY, "run_id must be a UUID"))?;
        return resolve_run_uuid_in_lab(store, lab_id, run_id).await;
    }
    let run_number = i32::try_from(run_number.unwrap_or_default()).map_err(|_| {
        error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "run_number must be positive",
        )
    })?;
    if run_number < 1 {
        return Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "run_number must be positive",
        ));
    }
    store
        .resolve_run_number_in_lab(lab_id, run_number)
        .await
        .map_err(ApplicationError::known_from_store_error)?
        .ok_or_else(|| {
            error(
                StatusCode::NOT_FOUND,
                format!("Run number {run_number} was not found in this lab."),
            )
        })
}

async fn resolve_run_ids(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    input: &Value,
) -> Result<Vec<Uuid>, ApplicationError> {
    let mut ids = Vec::new();
    for raw in input
        .get("run_ids")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let raw = raw.as_str().unwrap_or_default().trim();
        let id = Uuid::parse_str(raw).map_err(|_| {
            error(
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("Invalid run id '{raw}'"),
            )
        })?;
        if !ids.contains(&id) {
            ids.push(resolve_run_uuid_in_lab(store, lab_id, id).await?);
        }
    }
    for raw_number in input
        .get("run_numbers")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let id = resolve_run_id(
            store,
            lab_id,
            &json!({"run_number": raw_number.as_i64().unwrap_or_default()}),
        )
        .await?;
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
    if ids.is_empty() {
        return Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Provide at least one of run_ids or run_numbers.",
        ));
    }
    Ok(ids)
}

fn bounded_i64(input: &Value, field: &str, default: i64, min: i64, max: i64) -> i64 {
    input
        .get(field)
        .and_then(Value::as_i64)
        .unwrap_or(default)
        .clamp(min, max)
}

fn nonempty(input: &Value, field: &str) -> Option<String> {
    input
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn canonical_control_operation(
    tool_name: &str,
    mut input: Value,
) -> Result<(&str, Value), ApplicationError> {
    let operation_name = match tool_name {
        "athena_note" => match input.get("action").and_then(Value::as_str) {
            Some("list") => "note.list",
            Some("get") => "note.get",
            Some("save") => "note.save",
            Some("delete") => "note.delete",
            Some("history") => "note.history",
            Some("namespaces") => "note.namespaces",
            _ => {
                return Err(error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "unsupported athena_note action",
                ))
            }
        },
        "athena_compute" => match input.get("action").and_then(Value::as_str) {
            Some("summary") => "compute.summary",
            Some("daemons") => "compute.daemons",
            _ => {
                return Err(error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "unsupported athena_compute action",
                ))
            }
        },
        "athena_credential" => match input.get("action").and_then(Value::as_str) {
            Some("list") => "credential.list",
            Some("get") => "credential.get",
            Some("create") => "credential.create",
            Some("update") => "credential.update",
            Some("delete") => "credential.delete",
            _ => {
                return Err(error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "unsupported athena_credential action",
                ))
            }
        },
        "athena_run_get" => match input.get("action").and_then(Value::as_str) {
            Some("list") => "run.list",
            Some("inspect") => "run.inspect",
            _ => {
                return Err(error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "unsupported athena_run_get action",
                ))
            }
        },
        "athena_run_plan" => match input.get("action").and_then(Value::as_str) {
            Some("preview") => "run.preview",
            Some("create") => "run.create",
            Some("prepare_and_start") => "run.prepare_and_start",
            _ => {
                return Err(error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "unsupported athena_run_plan action",
                ))
            }
        },
        "athena_run_control" => match input.get("action").and_then(Value::as_str) {
            Some("start") => "run.start",
            Some("pause") => "run.pause",
            Some("resume") => "run.resume",
            Some("kill") => "run.kill",
            Some("delete") => "run.delete",
            _ => {
                return Err(error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "unsupported athena_run_control action",
                ))
            }
        },
        "athena_image_build" => match input.get("action").and_then(Value::as_str) {
            Some("start") => "image_build.start",
            Some("get") => "image_build.get",
            Some("cancel") => "image_build.cancel",
            _ => {
                return Err(error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "unsupported athena_image_build action",
                ))
            }
        },
        "athena_node_control" => match input.get("action").and_then(Value::as_str) {
            Some("release") => "run.release_nodes",
            Some("kill") => "run.kill_nodes",
            _ => {
                return Err(error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "unsupported athena_node_control action",
                ))
            }
        },
        "athena_artifact" => match input.get("action").and_then(Value::as_str) {
            Some("search") => "artifact.search",
            Some("get") => "artifact.get",
            Some("lineage") => "artifact.lineage",
            Some("delete") => "artifact.delete",
            _ => {
                return Err(error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "unsupported athena_artifact action",
                ))
            }
        },
        "athena_observe" => match input.get("action").and_then(Value::as_str) {
            Some("events") => "observe.events",
            Some("list_series") => "observe.list_series",
            Some("read_points") => "observe.read_points",
            _ => {
                return Err(error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "unsupported athena_observe action",
                ))
            }
        },
        "athena_gate_get" => match input.get("action").and_then(Value::as_str) {
            Some("list") => "gate.list",
            Some("inspect") => "gate.inspect",
            Some("firings") => "gate.firings",
            _ => {
                return Err(error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "unsupported athena_gate_get action",
                ))
            }
        },
        "athena_gate_control" => match input.get("action").and_then(Value::as_str) {
            Some("set_budget") => "gate.set_budget",
            Some("retire") => "gate.retire",
            _ => {
                return Err(error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "unsupported athena_gate_control action",
                ))
            }
        },
        _ => return Ok((tool_name, input)),
    };
    input
        .as_object_mut()
        .expect("validated session-tool input is an object")
        .remove("action");
    Ok((operation_name, input))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_control_tool_for_user(
    launch_services: &crate::run_api::launch::RunLaunchServices,
    data_plane: &crate::data_plane::DataPlaneState,
    event_cursor_secret: &str,
    web_search: &WebSearchConfig,
    urls: &athena_core_control::references::ReferenceUrls,
    command_id: Uuid,
    lab_id: Uuid,
    session_id: Option<Uuid>,
    transcript_id: Option<Uuid>,
    principal: &super::ToolPrincipal,
    tool_name: &str,
    input: Value,
    attachment_route: Option<athena_core_control::SessionAttachmentRoute>,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<Value, ApplicationError> {
    let user_id = principal.lab_scoped_actor_user_id();
    let store = &launch_services.store;
    let runtime = &launch_services.runtime;
    let waiters = &launch_services.response_waiters;
    let (tool_name, input) = canonical_control_operation(tool_name, input)?;
    match tool_name {
        "note.list" | "note.get" | "note.save" | "note.delete" | "note.history"
        | "note.namespaces" => {
            crate::notes::execute_agent_for_transcript(
                store,
                runtime,
                urls,
                lab_id,
                user_id,
                transcript_id,
                tool_name.strip_prefix("note.").expect("note operation"),
                input,
            )
            .await
        }
        "compute.summary" => {
            let document = crate::compute::compute_inspection_for_user(store, lab_id, user_id)
                .await
                .map_err(ApplicationError::known_from_store_error)?;
            crate::tool_inspection::inspect_document(
                "athena_compute",
                "summary",
                json!({"lab_id": lab_id}),
                &document,
                &input,
            )
        }

        "athena_run_profile" => {
            execute_session_profile_tool_for_user(store, lab_id, user_id, &input, cancellation)
                .await
        }

        "credential.list" | "credential.get" | "credential.create" | "credential.update"
        | "credential.delete" => {
            crate::credentials::execute_credential_tool_for_user(
                store,
                launch_services.credential_cipher.as_deref(),
                lab_id,
                user_id,
                tool_name
                    .strip_prefix("credential.")
                    .expect("credential operation"),
                &input,
            )
            .await
        }

        "athena_list_model_routes" => {
            crate::models_catalog::list_session_model_routes_for_user(
                store,
                launch_services.credential_cipher.as_deref(),
                launch_services.inference.as_ref(),
                lab_id,
                user_id,
            )
            .await
        }

        "run.list" | "run.inspect" | "run.start" | "run.pause" | "run.resume" | "run.kill"
        | "run.delete" | "run.kill_nodes" | "run.release_nodes" => {
            let run_caller = run_tool_caller(principal, lab_id, session_id)?;
            crate::runs_browser::execute_session_run_tool_for_user(
                command_id,
                store,
                runtime,
                lab_id,
                session_id,
                user_id,
                &run_caller,
                tool_name.strip_prefix("run.").expect("run operation"),
                &input,
                cancellation,
            )
            .await
        }

        "athena_get_discovery" => {
            crate::discovery::session_discovery_for_user(
                store,
                runtime,
                waiters,
                launch_services.attachment_claim_lease_ttl_seconds,
                lab_id,
                session_id,
                user_id,
                attachment_route.as_ref(),
                &input,
                cancellation,
            )
            .await
        }
        "athena_publish_commit" => {
            crate::code_publication::publish_commit_for_user(
                store,
                runtime,
                waiters,
                lab_id,
                user_id,
                &input,
                cancellation,
            )
            .await
        }
        "athena_code_bundle" => {
            crate::code_publication::upload_code_bundle_for_user(
                store,
                runtime,
                waiters,
                lab_id,
                user_id,
                &input,
                cancellation,
            )
            .await
        }
        "compute.daemons" => {
            let session_id = required_session(session_id)?;
            let selection = crate::tool_inspection::ArrayInspection::new(&input)?;
            let (document, total) = crate::session_attachments::session_daemon_page_for_user(
                store,
                runtime,
                lab_id,
                session_id,
                user_id,
                selection.offset,
                Some(selection.limit),
            )
            .await?;
            selection.inspect(
                "athena_compute",
                "daemons",
                json!({"lab_id": lab_id, "session_id": session_id,
                    "authoring_compute_pool_id": document.authoring_compute_pool_id,
                    "authoring_pool_version": document.authoring_pool_version}),
                document.compute_endpoints,
                total,
            )
        }

        "athena_web" => {
            if attachment_route.is_some() {
                return Err(error(
                    StatusCode::CONFLICT,
                    "athena_web does not accept an attachment route.",
                ));
            }
            let action = input
                .get("action")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let parameters = match action {
                "search" => {
                    let query = nonempty(&input, "query").ok_or_else(|| {
                        error(StatusCode::UNPROCESSABLE_ENTITY, "query is required")
                    })?;
                    json!({
                        "query": query,
                        "num_results": bounded_i64(&input, "num_results", 5, 1, 10),
                        "search_type": "auto",
                        "content_mode": "highlights",
                        "max_characters": 4_000,
                        "include_domains": [],
                        "exclude_domains": [],
                    })
                }
                "open" => {
                    let url = nonempty(&input, "url").ok_or_else(|| {
                        error(StatusCode::UNPROCESSABLE_ENTITY, "url is required")
                    })?;
                    json!({
                        "url": url,
                        "content_mode": "text",
                        "max_characters": 20_000,
                    })
                }
                _ => {
                    return Err(error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "action must be search or open",
                    ))
                }
            };
            let body = json!({
                "tool_name": if action == "search" { "search" } else { "fetch" },
                "parameters": parameters,
            });
            let application =
                crate::session_web_tools::web_tool_application(store.clone(), web_search.clone());
            crate::session_web_tools::execute_web_tool_for_user(
                &application,
                lab_id,
                required_session(session_id)?,
                user_id,
                body,
            )
            .await
        }

        "run.preview" | "run.create" | "run.prepare_and_start" => {
            crate::runs_browser::create::execute_run_launch_tool(
                launch_services,
                command_id,
                lab_id,
                session_id,
                transcript_id,
                principal,
                tool_name
                    .strip_prefix("run.")
                    .expect("run launch operation"),
                &input,
                attachment_route,
                cancellation,
            )
            .await
        }

        "athena_list_image_specs"
        | "image_build.start"
        | "image_build.get"
        | "image_build.cancel" => {
            crate::session_image_tools::execute_session_image_tool_for_user(
                store,
                runtime,
                waiters,
                launch_services.attachment_claim_lease_ttl_seconds,
                lab_id,
                session_id,
                user_id,
                tool_name,
                input,
                attachment_route,
                cancellation,
            )
            .await
        }

        "artifact.search" => {
            let has_single = nonempty(&input, "run_id").is_some()
                || input
                    .get("run_number")
                    .is_some_and(|value| !value.is_null());
            let has_multi = input
                .get("run_ids")
                .and_then(Value::as_array)
                .is_some_and(|values| !values.is_empty())
                || input
                    .get("run_numbers")
                    .and_then(Value::as_array)
                    .is_some_and(|values| !values.is_empty());
            if has_single && has_multi {
                return Err(error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "Provide either single-run fields or multi-run fields, not both.",
                ));
            }
            let run_ids = if has_single {
                vec![resolve_run_id(store, lab_id, &input).await?]
            } else if has_multi {
                resolve_run_ids(store, lab_id, &input).await?
            } else {
                Vec::new()
            };
            crate::artifacts_read::execute_session_artifact_tool_for_user(
                store,
                user_id,
                lab_id,
                launch_services.credential_cipher.clone(),
                "search",
                &input,
                run_ids,
            )
            .await
        }
        "artifact.delete" => {
            let artifact_id = nonempty(&input, "artifact_id")
                .and_then(|value| Uuid::parse_str(&value).ok())
                .ok_or_else(|| {
                    error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "artifact_id must be a UUID",
                    )
                })?;
            crate::tool_application::require_not_cancelled(cancellation)?;
            let result = crate::artifacts_write::delete_artifact_in_lab_for_user(
                store,
                data_plane,
                user_id,
                lab_id,
                artifact_id,
            )
            .await?;
            Ok(serde_json::to_value(result).expect("artifact delete response is serializable"))
        }
        "artifact.get" | "artifact.lineage" => {
            crate::artifacts_read::execute_session_artifact_tool_for_user(
                store,
                user_id,
                lab_id,
                launch_services.credential_cipher.clone(),
                tool_name
                    .strip_prefix("artifact.")
                    .expect("matched artifact operation"),
                &input,
                Vec::new(),
            )
            .await
        }

        "observe.events" | "observe.list_series" => {
            let run_ids = resolve_run_ids(store, lab_id, &input).await?;
            crate::events::execute_session_event_tool_for_user(
                store,
                event_cursor_secret,
                user_id,
                tool_name
                    .strip_prefix("observe.")
                    .expect("observe operation"),
                &input,
                run_ids,
            )
            .await
        }
        "observe.read_points" => {
            let series = input
                .get("series")
                .and_then(Value::as_object)
                .ok_or_else(|| error(StatusCode::UNPROCESSABLE_ENTITY, "series is required"))?;
            let run_id = resolve_run_id(store, lab_id, &Value::Object(series.clone())).await?;
            crate::events::execute_session_event_tool_for_user(
                store,
                event_cursor_secret,
                user_id,
                "read_points",
                &input,
                vec![run_id],
            )
            .await
        }

        "gate.list" | "gate.inspect" | "gate.firings" | "athena_create_gate"
        | "gate.set_budget" | "gate.retire" => {
            let run_id = resolve_run_id(store, lab_id, &input).await?;
            let gate_principal = gate_tool_principal(principal, lab_id, session_id)?;
            crate::gates::execute_session_gate_tool(
                store,
                launch_services.credential_cipher.clone(),
                launch_services.inference.clone(),
                command_id,
                &gate_principal,
                run_id,
                tool_name,
                &input,
                cancellation,
            )
            .await
        }
        _ => Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("unknown session control tool '{tool_name}'"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool_application::execution::{ResourceToolRequest, ToolScope};
    use athena_core_control::ToolSurface;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn session_run_plan_uses_the_listed_credential_for_preview_and_create() {
        let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
            println!("skipped: ATHENA_TEST_DATABASE_URL not set");
            return;
        };
        let pool = fixture.store.pool();
        let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", fixture.lab_id)
            .fetch_one(pool)
            .await
            .expect("resolve fixture team");
        let unique = Uuid::new_v4().simple().to_string();
        let model_key = format!("wake-{unique}");
        let connection_name = format!("Wake connection {unique}");
        let secret_name = format!("ATHENA_INFERENCE_SECRET_WAKE_{}", unique.to_uppercase());
        let model_id = Uuid::new_v4();
        let connection_id = Uuid::new_v4();
        let route_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO models \
             (id, scope, team_id, model_key, name, label, provenance, \
              context_window_tokens, auto_compact_input_tokens, is_active, sort_order) \
             VALUES ($1, 'team', $2, $3, $3, $3, 'test', 100000, 90000, true, 0)",
            model_id,
            team_id,
            model_key,
        )
        .execute(pool)
        .await
        .expect("seed model");
        sqlx::query!(
            "INSERT INTO inference_connections \
             (id, scope, team_id, name, endpoint_url, auth_mode, auth_header_name, \
              secret_source, secret_env_var, is_active) \
             VALUES ($1, 'team', $2, $3, 'https://inference.test/v1', \
                     'api_key_header', 'x-api-key', 'environment', $4, true)",
            connection_id,
            team_id,
            connection_name,
            secret_name,
        )
        .execute(pool)
        .await
        .expect("seed environment-backed connection");
        sqlx::query!(
            "INSERT INTO model_routes \
             (id, model_id, inference_connection_id, adapter, is_active, sort_order) \
             VALUES ($1, $2, $3, 'openai_responses', true, 0)",
            route_id,
            model_id,
            connection_id,
        )
        .execute(pool)
        .await
        .expect("seed model route");
        let session_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, \
              total_turns, total_cost_microusd, created_at, last_activity) \
             VALUES ($1, $2, $3, 'Wake launch test', 0, 0, 0, 0, now(), now())",
            session_id,
            fixture.lab_id,
            fixture.user_id,
        )
        .execute(pool)
        .await
        .expect("seed launch session");

        let secrets = std::sync::Arc::new(
            std::collections::HashMap::from([(secret_name, "test-credential".to_string())]).into(),
        );
        let application = crate::tool_application::execution::test_application_with_inference(
            pool.clone(),
            4,
            secrets,
        )
        .expect("configured tool application");
        let execute = |tool_name: &str, input: Value| {
            let application = application.clone();
            let tool_name = tool_name.to_string();
            async move {
                let invocation_meta =
                    athena_core_control::validate_and_classify_session_tool(&tool_name, &input)
                        .expect("valid session tool input");
                application
                    .execute_resource(ResourceToolRequest {
                        command_id: Uuid::new_v4(),
                        principal: crate::tool_application::ToolPrincipal::Human {
                            grant: None,
                            user_id: fixture.user_id,
                        },
                        scope: ToolScope::Session {
                            lab_id: fixture.lab_id,
                            session_id,
                        },
                        transcript_id: None,
                        surface: ToolSurface::SessionAgent,
                        tool_name,
                        tool_input: input,
                        invocation_meta,
                        attachment_route: None,
                        attachment_snapshot: vec![],
                        cancellation: CancellationToken::new(),
                    })
                    .await
            }
        };
        let routes = execute("athena_list_model_routes", json!({}))
            .await
            .expect("list configured model routes");
        assert!(routes["routes"].as_array().is_some_and(|routes| routes
            .iter()
            .any(
                |route| route["model_key"] == model_key && route["connection"] == connection_name
            )));

        let mut launch = json!({
            "workflow": {
                "repo_url": "https://example.test/execution.git",
                "commit_sha": "a".repeat(40),
                "workflow_key": "workflows/test.py:test"
            },
            "run_profile": {
                "source": "inline",
                "document": {"gate_policy": {"gates": [{
                    "name": "wake_failure",
                    "predicate": {"type": "run_status", "status": "failed"},
                    "actions": [{"action": "wake", "action_params": {
                        "context": "Inspect the failure.",
                        "agent_mode": "new_once",
                        "model_selector": {
                            "model_key": model_key,
                            "connection": connection_name
                        }
                    }}]
                }]}}
            }
        });
        launch["run_profile"]["document"] = athena_proto::json::to_value(
            &crate::run_api::encode_profile_spec(&launch["run_profile"]["document"]).unwrap(),
        )
        .unwrap();
        let mut preview_input = launch.clone();
        preview_input["action"] = json!("preview");
        preview_input["path"] = json!("/readiness");
        let preview = execute("athena_run_plan", preview_input)
            .await
            .expect("preview with configured wake route");
        assert_eq!(preview["data"], json!({"issues": []}));

        let mut create_input = launch;
        create_input["action"] = json!("create");
        let created = execute("athena_run_plan", create_input)
            .await
            .expect("create with the same configured wake route");
        let run_id = Uuid::parse_str(created["run_id"].as_str().expect("created run id"))
            .expect("valid created run id");
        let pinned_route_id = sqlx::query_scalar!(
            "SELECT target.model_route_id FROM gate_wake_targets target \
             JOIN gates gate ON gate.id = target.gate_id WHERE gate.run_id = $1",
            run_id,
        )
        .fetch_one(pool)
        .await
        .expect("persisted lazy wake route");
        assert_eq!(pinned_route_id, Some(route_id));
    }

    #[test]
    fn consolidated_actions_lower_to_private_operations() {
        let cases = [
            ("athena_note", "list", "note.list"),
            ("athena_note", "get", "note.get"),
            ("athena_note", "save", "note.save"),
            ("athena_note", "delete", "note.delete"),
            ("athena_note", "history", "note.history"),
            ("athena_note", "namespaces", "note.namespaces"),
            ("athena_compute", "summary", "compute.summary"),
            ("athena_compute", "daemons", "compute.daemons"),
            ("athena_credential", "list", "credential.list"),
            ("athena_credential", "get", "credential.get"),
            ("athena_credential", "create", "credential.create"),
            ("athena_credential", "update", "credential.update"),
            ("athena_credential", "delete", "credential.delete"),
            ("athena_run_get", "list", "run.list"),
            ("athena_run_get", "inspect", "run.inspect"),
            ("athena_run_plan", "preview", "run.preview"),
            ("athena_run_plan", "create", "run.create"),
            (
                "athena_run_plan",
                "prepare_and_start",
                "run.prepare_and_start",
            ),
            ("athena_run_control", "start", "run.start"),
            ("athena_run_control", "pause", "run.pause"),
            ("athena_run_control", "resume", "run.resume"),
            ("athena_run_control", "kill", "run.kill"),
            ("athena_run_control", "delete", "run.delete"),
            ("athena_image_build", "start", "image_build.start"),
            ("athena_image_build", "get", "image_build.get"),
            ("athena_image_build", "cancel", "image_build.cancel"),
            ("athena_node_control", "release", "run.release_nodes"),
            ("athena_node_control", "kill", "run.kill_nodes"),
            ("athena_artifact", "search", "artifact.search"),
            ("athena_artifact", "get", "artifact.get"),
            ("athena_artifact", "lineage", "artifact.lineage"),
            ("athena_artifact", "delete", "artifact.delete"),
            ("athena_observe", "events", "observe.events"),
            ("athena_observe", "list_series", "observe.list_series"),
            ("athena_observe", "read_points", "observe.read_points"),
            ("athena_gate_get", "list", "gate.list"),
            ("athena_gate_get", "inspect", "gate.inspect"),
            ("athena_gate_get", "firings", "gate.firings"),
            ("athena_gate_control", "set_budget", "gate.set_budget"),
            ("athena_gate_control", "retire", "gate.retire"),
        ];
        for (tool_name, action, expected) in cases {
            let (operation, lowered) =
                canonical_control_operation(tool_name, json!({"action": action, "sentinel": true}))
                    .expect("canonical action");
            assert_eq!(operation, expected);
            assert_eq!(lowered, json!({"sentinel": true}));
        }

        let mut implemented =
            std::collections::BTreeMap::<&str, std::collections::BTreeSet<&str>>::new();
        for (tool_name, action, _) in cases {
            implemented.entry(tool_name).or_default().insert(action);
        }
        for record in athena_core_control::session_tool_catalog_records()
            .into_iter()
            .filter(|record| implemented.contains_key(record.name.as_str()))
        {
            let catalog_actions = record.input_schema["properties"]["action"]["enum"]
                .as_array()
                .expect("consolidated action enum")
                .iter()
                .map(|action| action.as_str().expect("action name"))
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(
                catalog_actions,
                implemented[record.name.as_str()],
                "{} action lowering drifted from the catalog",
                record.name
            );
        }
    }

    #[test]
    fn consolidated_actions_fail_closed_on_an_unknown_action() {
        assert!(canonical_control_operation("athena_note", json!({})).is_err());
        assert!(canonical_control_operation("athena_note", json!({"action": "graph"})).is_err());
        assert!(
            canonical_control_operation("athena_run_control", json!({"action": "restart"}),)
                .is_err()
        );
        assert!(
            canonical_control_operation("athena_gate_get", json!({"action": "delete"})).is_err()
        );
        assert!(canonical_control_operation("athena_image_build", json!({})).is_err());
        assert!(
            canonical_control_operation("athena_image_build", json!({"action": "build"})).is_err()
        );
    }

    #[test]
    fn image_build_start_lowers_to_the_shared_build_request() {
        for source in [
            json!({"source_id": format!("attachment:{}", Uuid::new_v4()), "scanner": "python"}),
            json!({"repo_url": "github.com/example/repo", "branch_name": "main", "block_key": "train"}),
        ] {
            let mut input = source;
            input["action"] = json!("start");
            input["image_uri"] = json!("registry.test/team/image:latest");
            athena_core_control::validate_and_classify_session_tool("athena_image_build", &input)
                .unwrap();
            let (operation, body) =
                canonical_control_operation("athena_image_build", input).unwrap();
            assert_eq!(operation, "image_build.start");
            let request: athena_core_control::image_specs::ImageBuildRequest =
                serde_json::from_value(body).unwrap();
            request.validate().unwrap();
        }
    }
}

fn required_session(session_id: Option<Uuid>) -> Result<Uuid, ApplicationError> {
    session_id.ok_or_else(|| {
        ApplicationError::known_invalid(
            "missing_tool_scope",
            "session_id",
            "This operation requires a Session",
        )
    })
}

fn gate_tool_principal(
    principal: &super::ToolPrincipal,
    lab_id: Uuid,
    session_id: Option<Uuid>,
) -> Result<
    athena_core_control_service::store::session_api_authority::SessionApiPrincipal,
    ApplicationError,
> {
    use athena_core_control_service::store::session_api_authority::SessionApiPrincipal;
    Ok(match principal {
        super::ToolPrincipal::Human { user_id, .. } => {
            SessionApiPrincipal::Human { user_id: *user_id }
        }
        super::ToolPrincipal::Agent { user_id, agent_id } => SessionApiPrincipal::ManagedAgent {
            agent_id: *agent_id,
            owner_user_id: *user_id,
            lab_id,
            session_id: required_session(session_id)?,
        },
        super::ToolPrincipal::LabCredential(credential) => {
            SessionApiPrincipal::ApiCredential(credential.clone())
        }
    })
}

fn run_tool_caller(
    principal: &super::ToolPrincipal,
    lab_id: Uuid,
    session_id: Option<Uuid>,
) -> Result<crate::run_api::RunCaller, ApplicationError> {
    Ok(match principal {
        super::ToolPrincipal::Human { user_id, .. } => {
            crate::run_api::RunCaller::Human { user_id: *user_id }
        }
        super::ToolPrincipal::Agent { user_id, agent_id } => {
            crate::run_api::RunCaller::ManagedAgent(Box::new(crate::auth::ManagedAgentCaller {
                agent_id: *agent_id,
                owner_user_id: *user_id,
                lab_id,
                session_id: required_session(session_id)?,
            }))
        }
        super::ToolPrincipal::LabCredential(credential) => {
            crate::run_api::RunCaller::ApiCredential(credential.clone())
        }
    })
}
