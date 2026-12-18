//! Repository tools share the same application operations as Repo gRPC.
use super::{decode, project};
use crate::{
    run_api::RunCaller,
    session_api::{
        CreateRepoBranchCommand, GetRepoCommand, RepoApplication, RetireRepoBranchCommand,
    },
    ApplicationError,
};
use serde_json::Value;
use uuid::Uuid;

pub(crate) async fn execute(
    application: &RepoApplication,
    user_id: Uuid,
    tool_name: &str,
    input: &Value,
) -> Result<Value, ApplicationError> {
    let caller = RunCaller::Human { user_id };
    match (tool_name, input["action"].as_str()) {
        ("athena_repo", Some("get")) => project(
            application
                .get_repo(
                    &caller,
                    GetRepoCommand {
                        requested_lab_id: Some(decode(&input["lab_id"])?),
                        canonical_ref: decode(&input["canonical_ref"])?,
                    },
                )
                .await?,
        ),
        ("athena_repo", Some("branches")) => project(
            application
                .list_repo_branches(
                    &caller,
                    GetRepoCommand {
                        requested_lab_id: Some(decode(&input["lab_id"])?),
                        canonical_ref: decode(&input["canonical_ref"])?,
                    },
                    decode(&input["source"])?,
                )
                .await?,
        ),
        ("athena_repo", Some("retire_branch")) => {
            let selection = crate::tool_inspection::ArrayInspection::new(input)?;
            let receipt = application
                .retire_repo_branch(
                    &caller,
                    RetireRepoBranchCommand {
                        requested_lab_id: Some(decode(&input["lab_id"])?),
                        canonical_ref: decode(&input["canonical_ref"])?,
                        branch_name: decode(&input["branch_name"])?,
                        idempotency_key: decode(&input["idempotency_key"])?,
                    },
                )
                .await?;
            let (status, rows) = application
                .repo_retirement_status(&receipt, selection.offset, selection.limit)
                .await?;
            let total = (status.cleanup.pending + status.cleanup.completed) as usize;
            selection.inspect("athena_repo", "retirement", project(status)?, rows, total)
        }
        ("athena_repo", Some("attachments")) => project(
            application
                .list_repo_attachments(
                    &caller,
                    GetRepoCommand {
                        requested_lab_id: Some(decode(&input["lab_id"])?),
                        canonical_ref: decode(&input["canonical_ref"])?,
                    },
                    &decode::<String>(&input["branch_name"])?,
                    input["limit"].as_i64().unwrap_or(50),
                    input.get("after").map(decode).transpose()?,
                )
                .await?,
        ),
        ("athena_repo", Some("create_branch")) => project(
            application
                .create_repo_branch(
                    &caller,
                    CreateRepoBranchCommand {
                        requested_lab_id: Some(decode(&input["lab_id"])?),
                        canonical_ref: decode(&input["canonical_ref"])?,
                        name: decode(&input["name"])?,
                        from_commit: input["from_commit"].as_str().unwrap_or_default().to_owned(),
                        from_branch: input["from_branch"].as_str().map(str::to_owned),
                        idempotency_key: decode(&input["idempotency_key"])?,
                    },
                )
                .await?,
        ),
        _ => Err(ApplicationError::known_invalid(
            "unknown_tool_operation",
            "action",
            "Unknown Session or Agent operation",
        )),
    }
}
