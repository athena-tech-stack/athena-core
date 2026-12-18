use super::*;
use crate::run_api::{LaunchRunRequest, RequestedRunSource};

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct AttachmentRootWorkflowSelector {
    workflow_key: String,
    source_id: String,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct PublishedBranchRootWorkflowSelector {
    workflow_key: String,
    repo_url: String,
    branch_name: String,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct PublishedCommitRootWorkflowSelector {
    workflow_key: String,
    repo_url: String,
    commit_sha: String,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
enum RootWorkflowSelector {
    Attachment(AttachmentRootWorkflowSelector),
    PublishedBranch(PublishedBranchRootWorkflowSelector),
    PublishedCommit(PublishedCommitRootWorkflowSelector),
}

fn canonical_selector_text(value: String, field: &str) -> Result<String, String> {
    if value.is_empty() || value.trim() != value || value.contains('\0') {
        return Err(format!(
            "workflow.{field} must be a non-empty normalized string"
        ));
    }
    Ok(value)
}

fn canonical_workflow_key(value: String) -> Result<String, String> {
    let workflow_key = canonical_selector_text(value, "workflow_key")?;
    athena_core_control::workflow_model::validate_discovery_key(
        &workflow_key,
        "workflow.workflow_key",
    )?;
    Ok(workflow_key)
}

/// Parse the three exact root-selector variants before any store access.
fn decode_root_workflow_selector(body: &Value) -> Result<(String, RequestedRunSource), String> {
    let workflow = body
        .get("workflow")
        .cloned()
        .ok_or_else(|| "workflow is required".to_string())?;
    let selector: RootWorkflowSelector = serde_json::from_value(workflow).map_err(|_| {
        "workflow must match one canonical attachment, published-branch, or published-commit selector"
            .to_string()
    })?;
    match selector {
        RootWorkflowSelector::Attachment(selector) => {
            let workflow_key = canonical_workflow_key(selector.workflow_key)?;
            let source_id = canonical_selector_text(selector.source_id, "source_id")?;
            let _attachment_id = source_id
                .strip_prefix("attachment:")
                .and_then(|id| Uuid::parse_str(id).ok())
                .ok_or_else(|| {
                    "workflow.source_id must be attachment:<attachment_id>".to_string()
                })?;
            Ok((
                workflow_key,
                RequestedRunSource::Attachment {
                    source_id,
                    selection_version: None,
                },
            ))
        }
        RootWorkflowSelector::PublishedBranch(selector) => Ok((
            canonical_workflow_key(selector.workflow_key)?,
            RequestedRunSource::PublishedBranch {
                repo_url: canonical_selector_text(selector.repo_url, "repo_url")?,
                branch_name: canonical_selector_text(selector.branch_name, "branch_name")?,
            },
        )),
        RootWorkflowSelector::PublishedCommit(selector) => Ok((
            canonical_workflow_key(selector.workflow_key)?,
            RequestedRunSource::PublishedCommit {
                repo_url: canonical_selector_text(selector.repo_url, "repo_url")?,
                commit_sha: canonical_selector_text(selector.commit_sha, "commit_sha")?,
            },
        )),
    }
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
#[schemars(example = "launch_request_example")]
pub(crate) struct BrowserLaunchRequestBody {
    /// Select a workflow from an attachment, a published branch, or an exact published commit.
    #[schemars(with = "RootWorkflowSelector")]
    pub(crate) workflow: Value,
    /// Named RuntimeInput values in ProtoJSON form, for example `{"count":{"newValue":{"integerDecimal":"26"}}}`.
    #[serde(default)]
    #[schemars(
        with = "BTreeMap<String, Value>",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) inputs: Option<Value>,
    /// Omit for the default profile, use null for no profile, or select
    /// `{"source":"saved","profile_id":"<uuid>"}` or `{"source":"inline","document":{...}}`.
    #[serde(default)]
    #[schemars(
        with = "Option<serde_json::Map<String, Value>>",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) run_profile: Option<Value>,
    /// Optional display name for the run.
    #[serde(default)]
    #[schemars(with = "Option<String>", skip_serializing_if = "Option::is_none")]
    pub(crate) name: Option<Value>,
    /// Stable key for retries of the same launch intent. Required when creating a run; preview does not create one.
    #[serde(default)]
    #[schemars(with = "String", skip_serializing_if = "Option::is_none")]
    pub(crate) idempotency_key: Option<Value>,
    /// Optional exact Agent UUID used as private launch provenance and the default wake target.
    #[serde(default)]
    #[schemars(with = "Uuid", skip_serializing_if = "Option::is_none")]
    pub(crate) launch_transcript_id: Option<Value>,
}

fn launch_request_example() -> Value {
    json!({
        "workflow": {
            "workflow_key": "workflows/train.py:run",
            "repo_url": "https://github.com/example/workflows.git",
            "branch_name": "main"
        },
        "idempotency_key": "train-launch-1"
    })
}

pub(crate) struct BrowserCreateRunRequestBody;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BrowserPrepareRunRequestBody {
    #[serde(flatten)]
    pub publication: crate::code_publication::PublicationOptions,
    #[serde(flatten)]
    _launch: BrowserLaunchRequestBody,
}

impl schemars::JsonSchema for BrowserCreateRunRequestBody {
    fn schema_name() -> String {
        "BrowserCreateRunRequestBody".to_string()
    }

    fn json_schema(generator: &mut schemars::gen::SchemaGenerator) -> schemars::schema::Schema {
        let mut schema = BrowserLaunchRequestBody::json_schema(generator).into_object();
        schema
            .object()
            .required
            .insert("idempotency_key".to_string());
        schema.into()
    }
}

impl schemars::JsonSchema for BrowserPrepareRunRequestBody {
    fn schema_name() -> String {
        "BrowserPrepareRunRequestBody".to_string()
    }

    fn json_schema(generator: &mut schemars::gen::SchemaGenerator) -> schemars::schema::Schema {
        let mut schema = BrowserCreateRunRequestBody::json_schema(generator).into_object();
        let mut options =
            crate::code_publication::PublicationOptions::json_schema(generator).into_object();
        schema
            .object()
            .properties
            .append(&mut options.object().properties);
        schema.into()
    }
}

impl BrowserLaunchRequestBody {
    pub(crate) fn from_json_value(body: &Value) -> Result<Self, ApplicationError> {
        serde_json::from_value(body.clone()).map_err(|error| {
            ApplicationError::known_invalid(
                "invalid_launch",
                "launch",
                format!("invalid run launch request: {error}"),
            )
        })
    }
}

pub(crate) fn decode_launch_request(
    body: &Value,
    inputs: BTreeMap<String, RuntimeInput>,
    requested_lab_id: Option<Uuid>,
    provenance: LaunchProvenance,
    fallback_key: Option<String>,
) -> Result<LaunchRunRequest, ApplicationError> {
    let invalid = |message| ApplicationError::known_invalid("invalid_launch", "launch", message);
    let (workflow_key, source) = decode_root_workflow_selector(body).map_err(invalid)?;
    let profile = launch::profiles::request_selection(body.get("run_profile")).map_err(invalid)?;
    let name = match body.get("name") {
        None | Some(Value::Null) => None,
        Some(Value::String(value)) => {
            let value = value.trim();
            (!value.is_empty()).then(|| value.to_string())
        }
        Some(_) => return Err(invalid("name must be a string or null".to_string())),
    };
    let idempotency_key = match body.get("idempotency_key") {
        None => fallback_key.unwrap_or_default(),
        Some(Value::String(value)) => value.clone(),
        Some(_) => return Err(invalid("idempotency_key must be a string".to_string())),
    };
    Ok(LaunchRunRequest {
        requested_lab_id,
        workflow_key,
        source,
        inputs,
        profile,
        idempotency_key,
        name,
        provenance,
    })
}

pub(crate) fn browser_provenance(body: &Value) -> Result<LaunchProvenance, ApplicationError> {
    let transcript_id = body
        .get("launch_transcript_id")
        .map(|value| {
            value
                .as_str()
                .and_then(|raw| Uuid::parse_str(raw).ok())
                .ok_or_else(|| {
                    ApplicationError::known_invalid(
                        "invalid_launch",
                        "launch_transcript_id",
                        "launch_transcript_id must be a UUID",
                    )
                })
        })
        .transpose()?;
    Ok(LaunchProvenance {
        transcript_id,
        ..Default::default()
    })
}
