//! Stateless MCP transport. Identity is authenticated per HTTP request; tool
//! policy and resource ownership stay in ToolApplication and its services.

mod oauth;

use crate::{
    auth::authenticate_lab_mcp_credential,
    config::CoreConfig,
    tool_application::{ExternalToolCaller, ToolApplication},
};
use athena_core_control::{
    tool_catalog_records, tool_discovery_lab_action, tool_supports_lab_credential, ToolSurface,
};
use athena_core_control_service::store::rbac::AuthenticatedApiCredential;
use axum::{
    extract::{Request, State},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    Router,
};
use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
        ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
    },
    service::RequestContext,
    transport::streamable_http_server::{
        session::never::NeverSessionManager, StreamableHttpServerConfig, StreamableHttpService,
    },
    ErrorData, RoleServer, ServerHandler,
};
use serde_json::{json, Value};
use std::sync::{Arc, OnceLock};
use uuid::Uuid;

const INSTRUCTIONS: &str = "You are an external Athena client acting as the signed-in user. Load athena:external-documentation and athena:operating-guide with athena_skill before operating Athena, and load the shared authoring skills for code or inspectors. Direct tools act on explicit resources; Agent tools delegate to Athena's managed agent. Local files are not automatically the selected remote attachment. Stopping an Agent does not stop independently owned processes.";
const LAB_MCP_INSTRUCTIONS: &str = "You are an external Athena client connected to a Lab-scoped MCP endpoint. Load athena:operating-guide with athena_skill before operating Athena (and load the shared authoring skills when working on code or inspectors). Available tools are filtered by the Lab Role bound to this connection, and all calls are strictly scoped to this lab without access to human-private sessions, attachments, or Agents.";

#[derive(Clone)]
struct Principal {
    user_id: Uuid,
    grant_id: Uuid,
    resource: String,
}

pub(crate) fn routes(application: ToolApplication, config: &CoreConfig) -> Router {
    let oauth = oauth::OAuthState::new(application.store.pool().clone(), config);
    let origin = url::Url::parse(&config.public_server_url).expect("validated public URL");
    let host = origin[url::Position::BeforeHost..url::Position::AfterPort].to_owned();
    let transport_config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_allowed_hosts([host.clone()])
        .with_allowed_origins(config.cors_origins.clone())
        .enforce_origin_validation();
    let user_app = application.clone();
    let service = StreamableHttpService::new(
        move || {
            Ok(AthenaMcp {
                application: user_app.clone(),
            })
        },
        Arc::new(NeverSessionManager::default()),
        transport_config.clone(),
    );
    let lab_app = application.clone();
    let lab_service = StreamableHttpService::new(
        move || {
            Ok(LabScopedMcp {
                application: lab_app.clone(),
            })
        },
        Arc::new(NeverSessionManager::default()),
        transport_config,
    );
    let user_mcp_router = Router::new()
        .route("/mcp", axum::routing::post_service(service))
        .route_layer(middleware::from_fn_with_state(oauth.clone(), authenticate));
    let lab_mcp_router = Router::new()
        .route(
            "/mcp/labs/:lab_id",
            axum::routing::post_service(lab_service),
        )
        .route_layer(middleware::from_fn_with_state(
            application.store.pool().clone(),
            authenticate_lab_mcp,
        ));
    user_mcp_router
        .merge(lab_mcp_router)
        .merge(oauth::routes(oauth))
}

async fn authenticate(
    State(state): State<oauth::OAuthState>,
    mut request: Request,
    next: Next,
) -> Response {
    match state.authenticate(request.headers()).await {
        Ok(principal) => {
            request.extensions_mut().insert(principal);
            next.run(request).await
        }
        Err(error) => error.into_response(),
    }
}

async fn authenticate_lab_mcp(
    State(pool): State<sqlx::PgPool>,
    crate::ApiPath(lab_id): crate::ApiPath<Uuid>,
    mut request: Request,
    next: Next,
) -> Response {
    match authenticate_lab_mcp_credential(&pool, request.headers(), lab_id).await {
        Ok(credential) => {
            if credential.effective_lab_role.is_none() {
                return crate::ApplicationError::known_forbidden(
                    "Lab MCP credential has no resolved lab role",
                )
                .into_response();
            }
            request.extensions_mut().insert(credential);
            next.run(request).await
        }
        Err(error) => error.into_response(),
    }
}

#[derive(Clone)]
struct AthenaMcp {
    application: ToolApplication,
}

#[derive(Clone)]
struct LabScopedMcp {
    application: ToolApplication,
}

fn catalog() -> &'static [Tool] {
    static TOOLS: OnceLock<Vec<Tool>> = OnceLock::new();
    TOOLS.get_or_init(|| {
        tool_catalog_records(ToolSurface::Mcp)
            .into_iter()
            .map(|record| {
                let description =
                    description_with_input_schema(&record.description, &record.input_schema);
                let mut tool = Tool::new(
                    record.name,
                    description,
                    record
                        .input_schema
                        .as_object()
                        .expect("canonical input schema")
                        .clone(),
                );
                if !record
                    .output_schema
                    .get("type")
                    .and_then(Value::as_str)
                    .is_some_and(|kind| kind != "object")
                {
                    let mut schema = record
                        .output_schema
                        .as_object()
                        .expect("canonical output schema")
                        .clone();
                    schema.insert("type".into(), json!("object"));
                    tool.output_schema = Some(Arc::new(schema));
                }
                tool
            })
            .collect()
    })
}

// Temporary MCP-only workaround for https://github.com/openai/codex/issues/42283.
// Derive the text from the exact advertised schema, including external selectors.
// Remove when the supported Codex version preserves the input contract; tracked in
// knowledge-base/issues/codex-mcp-schema-projection.md.
fn description_with_input_schema(description: &str, input_schema: &Value) -> String {
    format!(
        "{description}\n\nInput contract (JSON Schema):\n\
         Use this complete input schema when a generated tool signature omits fields or constraints.\n\
         ```json\n{input_schema}\n```"
    )
}

impl ServerHandler for AthenaMcp {
    fn get_tool(&self, name: &str) -> Option<Tool> {
        catalog().iter().find(|tool| tool.name == name).cloned()
    }

    fn get_info(&self) -> ServerConfig {
        let mut identity = Implementation::from_build_env();
        identity.name = "athenalabs".to_owned();
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(identity)
            .with_instructions(INSTRUCTIONS)
    }

    async fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        if request.and_then(|request| request.cursor).is_some() {
            return Err(ErrorData::invalid_params(
                "The tool catalog has no further pages",
                None,
            ));
        }
        Ok(ListToolsResult {
            tools: catalog().to_vec(),
            ..Default::default()
        })
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let user = context
            .extensions
            .get::<axum::http::request::Parts>()
            .and_then(|parts| parts.extensions.get::<Principal>())
            .ok_or_else(|| {
                ErrorData::internal_error("Missing authenticated request principal", None)
            })?;
        let result = self
            .application
            .execute_external(
                ExternalToolCaller::Human {
                    user_id: user.user_id,
                    grant: Some(crate::auth::mcp_repl::McpGrant {
                        grant_id: user.grant_id,
                        resource: user.resource.clone(),
                    }),
                },
                request.name.to_string(),
                Value::Object(request.arguments.unwrap_or_default()),
                context.ct,
            )
            .await;
        Ok(tool_result(&request.name, result).into())
    }
}

impl ServerHandler for LabScopedMcp {
    fn get_tool(&self, name: &str) -> Option<Tool> {
        if !tool_supports_lab_credential(name) {
            return None;
        }
        tool_discovery_lab_action(name)?;
        catalog().iter().find(|tool| tool.name == name).cloned()
    }

    fn get_info(&self) -> ServerConfig {
        let mut identity = Implementation::from_build_env();
        identity.name = "athenalabs-lab".to_owned();
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(identity)
            .with_instructions(LAB_MCP_INSTRUCTIONS)
    }

    async fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        if request.and_then(|request| request.cursor).is_some() {
            return Err(ErrorData::invalid_params(
                "The tool catalog has no further pages",
                None,
            ));
        }
        let role = context
            .extensions
            .get::<axum::http::request::Parts>()
            .and_then(|parts| parts.extensions.get::<AuthenticatedApiCredential>())
            .and_then(|credential| credential.effective_lab_role.as_ref())
            .ok_or_else(|| {
                ErrorData::internal_error("Missing authenticated lab MCP principal", None)
            })?;
        let tools = catalog()
            .iter()
            .filter(|tool| {
                tool_supports_lab_credential(tool.name.as_ref())
                    && tool_discovery_lab_action(tool.name.as_ref())
                        .is_some_and(|action| role.grants(action))
            })
            .cloned()
            .collect();
        Ok(ListToolsResult {
            tools,
            ..Default::default()
        })
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let principal = context
            .extensions
            .get::<axum::http::request::Parts>()
            .and_then(|parts| parts.extensions.get::<AuthenticatedApiCredential>())
            .ok_or_else(|| {
                ErrorData::internal_error("Missing authenticated lab MCP principal", None)
            })?;
        let result = self
            .application
            .execute_external(
                ExternalToolCaller::LabCredential(Box::new(principal.clone())),
                request.name.to_string(),
                Value::Object(request.arguments.unwrap_or_default()),
                context.ct,
            )
            .await;
        Ok(tool_result(&request.name, result).into())
    }
}

fn tool_result(tool_name: &str, result: Result<Value, crate::ApplicationError>) -> CallToolResult {
    match result {
        Ok(output) if crate::tool_application::execution::output_is_error(tool_name, &output) => {
            CallToolResult::structured_error(output)
        }
        Ok(output) if output.is_object() => CallToolResult::structured(output),
        Ok(output) => CallToolResult::success(vec![ContentBlock::text(
            output
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| output.to_string()),
        )]),
        Err(error) => {
            error.report_terminal_failure();
            CallToolResult::error(vec![ContentBlock::text(
                serde_json::to_string(&error).expect("application failure"),
            )])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_descriptions_preserve_every_advertised_input_schema() {
        let canonical = tool_catalog_records(ToolSurface::Mcp);
        let internal_before = tool_catalog_records(ToolSurface::SessionAgent);
        // Exercise the serialized MCP representation, not only the text helper.
        let advertised = serde_json::to_value(catalog()).unwrap();
        let tools = advertised.as_array().unwrap();
        assert!(!tools.is_empty());
        assert_eq!(tools.len(), canonical.len());
        for record in &canonical {
            let tool = tools
                .iter()
                .find(|tool| tool["name"] == record.name)
                .unwrap();
            let description = tool["description"].as_str().unwrap();
            assert!(description.starts_with(&format!("{}\n\n", record.description)));
            let (_, schema_text) = description.rsplit_once("```json\n").unwrap();
            let embedded: Value =
                serde_json::from_str(schema_text.strip_suffix("\n```").unwrap()).unwrap();
            assert_eq!(embedded, record.input_schema, "{}", record.name);
            assert_eq!(tool["inputSchema"], embedded, "{}", record.name);
        }
        // Export must not decorate the shared catalog or internal agent records.
        assert_eq!(
            serde_json::to_value(tool_catalog_records(ToolSurface::Mcp)).unwrap(),
            serde_json::to_value(canonical).unwrap()
        );
        assert_eq!(
            serde_json::to_value(tool_catalog_records(ToolSurface::SessionAgent)).unwrap(),
            serde_json::to_value(internal_before).unwrap()
        );
    }

    #[test]
    fn failures_preserve_canonical_json_without_structured_content() {
        let error = crate::ApplicationError::known_invalid(
            "invalid_workflow",
            "workflow",
            "Choose a workflow",
        );
        let expected = serde_json::to_value(&error).unwrap();
        let response = serde_json::to_value(tool_result("exec_command", Err(error))).unwrap();
        assert_eq!(response["isError"], true);
        assert!(response.get("structuredContent").is_none());
        let failure: Value =
            serde_json::from_str(response["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(failure, expected);
    }

    #[test]
    fn python_errors_keep_structured_output() {
        let output = json!({"stdout": "before", "error": "ZeroDivisionError"});
        let response =
            serde_json::to_value(tool_result("athena_python", Ok(output.clone()))).unwrap();
        assert_eq!(response["isError"], true);
        assert_eq!(response["structuredContent"], output);
    }

    #[test]
    fn successful_objects_keep_their_structured_output() {
        let output = json!({"labs": [], "total": 0});
        let response = serde_json::to_value(tool_result("athena_lab", Ok(output.clone()))).unwrap();
        assert_ne!(response["isError"], true);
        assert_eq!(response["structuredContent"], output);
    }

    #[test]
    fn ambiguous_process_errors_keep_the_saved_handle_and_failure_on_the_wire() {
        let process_id = Uuid::new_v4();
        let error = crate::ApplicationError::outcome_unknown(
            athena_core_control::FailureKind::Unavailable,
            "start_response_lost",
            "The endpoint response was lost",
        )
        .with_process_session_id(process_id);
        let expected_failure = serde_json::to_value(&error.failure).unwrap();
        let response = serde_json::to_value(tool_result("exec_command", Err(error))).unwrap();
        assert_eq!(response["isError"], true);
        assert!(response.get("structuredContent").is_none());
        let error: Value =
            serde_json::from_str(response["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(error["failure"], expected_failure);
        assert_eq!(error["process_session_id"], process_id.to_string());
    }
}
