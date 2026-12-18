//! Resource tool projections use the same configured URL builder as athena_link.
//! Each path below belongs to an explicit resource response contract; arbitrary
//! nested IDs, tool results, and private transcript content are never traversed.

use super::{execution::ToolScope, ToolApplication};
use crate::ApplicationError;
use athena_core_control::references::{ReferenceTarget, ReferenceType, ReferenceUrls};
use serde_json::Value;
use uuid::Uuid;

fn resource(
    value: &mut Value,
    urls: &ReferenceUrls,
    lab: Uuid,
    kind: ReferenceType,
    id_field: &str,
) -> Result<(), ApplicationError> {
    if let Some(id) = value
        .get(id_field)
        .and_then(Value::as_str)
        .and_then(|id| Uuid::parse_str(id).ok())
    {
        value["url"] = Value::String(
            urls.resource(lab, ReferenceTarget { kind, id })
                .map_err(ApplicationError::known_internal)?,
        );
    }
    Ok(())
}
fn collection(
    value: &mut Value,
    key: &str,
    urls: &ReferenceUrls,
    lab: Uuid,
    kind: ReferenceType,
) -> Result<(), ApplicationError> {
    if let Some(values) = value.get_mut(key).and_then(Value::as_array_mut) {
        for item in values {
            resource(item, urls, lab, kind, "id")?;
        }
    }
    Ok(())
}

impl ToolApplication {
    pub(super) async fn project_reference_urls(
        &self,
        tool: &str,
        action: Option<&str>,
        scope: ToolScope,
        explicit_lab: Option<Uuid>,
        explicit_session: Option<Uuid>,
        user: Uuid,
        output: &mut Value,
    ) -> Result<(), ApplicationError> {
        let kind = match tool {
            "athena_note" => ReferenceType::Note,
            "athena_run_get" | "athena_run_plan" => ReferenceType::Run,
            "athena_artifact" => ReferenceType::Artifact,
            "athena_gate_get" | "athena_create_gate" => ReferenceType::Gate,
            "athena_session" if matches!(action, Some("list" | "get" | "create" | "prepare")) => {
                ReferenceType::Session
            }
            "athena_agent_get" if matches!(action, Some("list" | "get")) => ReferenceType::Agent,
            "athena_agent_control" if action == Some("create") => ReferenceType::Agent,
            _ => return Ok(()),
        };
        let lab = match scope.lab().ok().or(explicit_lab) {
            Some(lab) => lab,
            None => {
                let session = if kind == ReferenceType::Session && action != Some("list") {
                    output.get("id")
                } else {
                    output.get("session_id")
                }
                .and_then(Value::as_str)
                .and_then(|id| Uuid::parse_str(id).ok())
                .or(explicit_session)
                .ok_or_else(|| {
                    ApplicationError::known_internal(
                        "resource link projection requires its authorized Session",
                    )
                })?;
                self.sessions.session_lab_for_user(user, session).await?
            }
        };
        let urls = &self.references.urls;
        match kind {
            ReferenceType::Note => {
                if let Some(note) = output.get_mut("note") {
                    resource(note, urls, lab, kind, "id")?;
                }
                collection(output, "notes", urls, lab, kind)?;
            }
            ReferenceType::Run => {
                resource(output, urls, lab, kind, "run_id")?;
                collection(output, "runs", urls, lab, kind)?;
            }
            ReferenceType::Artifact => {
                resource(output, urls, lab, kind, "id")?;
                resource(output, urls, lab, kind, "artifact_id")?;
                for key in ["artifacts", "inputs", "outputs"] {
                    collection(output, key, urls, lab, kind)?;
                }
            }
            ReferenceType::Gate => {
                resource(output, urls, lab, kind, "id")?;
                collection(output, "gates", urls, lab, kind)?;
            }
            // Inspector identities need an explicit view before they have a URL.
            ReferenceType::Inspector => {}
            ReferenceType::Session => {
                resource(output, urls, lab, kind, "id")?;
                collection(output, "sessions", urls, lab, kind)?;
            }
            ReferenceType::Agent => {
                resource(output, urls, lab, kind, "id")?;
                collection(output, "agents", urls, lab, kind)?;
            }
        }
        Ok(())
    }
}
