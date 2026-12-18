use super::{ApplicationError, LaunchRunRequest, RequestedRunSource};
use serde_json::{Map, Value};

pub(crate) fn launch_request_digest(
    request: &LaunchRunRequest,
    upload_code_bundle: bool,
) -> Result<String, ApplicationError> {
    let source = match &request.source {
        RequestedRunSource::Attachment { source_id, .. } => serde_json::json!({
            "kind": "attachment",
            "source_id": source_id,
        }),
        RequestedRunSource::PublishedBranch {
            repo_url,
            branch_name,
        } => serde_json::json!({
            "kind": "published_branch",
            "repo_id": athena_core_control::normalize_repo_identity(repo_url),
            "branch_name": branch_name,
        }),
        RequestedRunSource::PublishedCommit {
            repo_url,
            commit_sha,
        } => serde_json::json!({
            "kind": "published_commit",
            "repo_id": athena_core_control::normalize_repo_identity(repo_url),
            "commit_sha": commit_sha,
        }),
    };
    let profile = super::profiles::launch_profile_identity(&request.profile).map_err(|error| {
        ApplicationError::known_invalid("invalid_run_profile", "run_profile", error)
    })?;
    let mut payload: Map<String, Value> = [
        (
            "version".to_string(),
            Value::String("run-launch-v2".to_string()),
        ),
        ("mode".to_string(), Value::String("start".to_string())),
        (
            "workflow_key".to_string(),
            Value::String(request.workflow_key.clone()),
        ),
        ("source".to_string(), source),
        (
            "inputs".to_string(),
            Value::Object(
                request
                    .inputs
                    .iter()
                    .map(|(name, input)| {
                        Ok((
                            name.clone(),
                            crate::run_api::application::run_input_digest(input)?,
                        ))
                    })
                    .collect::<Result<Map<_, _>, ApplicationError>>()?,
            ),
        ),
        ("profile".to_string(), profile),
        ("name".to_string(), serde_json::json!(request.name)),
        (
            "launch_session_id".to_string(),
            serde_json::json!(request.provenance.session_id),
        ),
        (
            "launch_transcript_id".to_string(),
            serde_json::json!(request.provenance.transcript_id),
        ),
    ]
    .into_iter()
    .collect();
    if upload_code_bundle {
        payload.insert("upload_code_bundle".into(), Value::Bool(true));
    }
    crate::run_launch_identity::digest(Value::Object(payload))
}

pub(super) fn prepared_launch_command(
    request: &LaunchRunRequest,
    authority: &super::LaunchAuthority,
    upload_code_bundle: bool,
) -> Result<athena_core_control_service::store::PreparedRunLaunchCommand, ApplicationError> {
    super::super::validate_idempotency_key(&request.idempotency_key)?;
    Ok(
        athena_core_control_service::store::PreparedRunLaunchCommand {
            idempotency_key: request.idempotency_key.clone(),
            request_digest: launch_request_digest(request, upload_code_bundle)?,
            action_match: authority.action_match.clone(),
            mcp_repl: authority.mcp_repl.clone(),
            input_lineage: Vec::new(),
        },
    )
}
