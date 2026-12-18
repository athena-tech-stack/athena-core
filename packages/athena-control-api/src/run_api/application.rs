use std::collections::{BTreeMap, BTreeSet, HashMap};

use athena_core_control::{
    logical_value::{EncodedValueBody, LogicalValue},
    RunStatus,
};
use athena_core_control_service::store::lab_access::{require_action_read_access, LabReadAction};
use athena_core_control_service::store::{
    ActionAttemptMatch, EventProjectionRow, PgCoreControlStore, RunApiMetricProjectionRow,
    RunApiOutputPageRow, RunApiSnapshotRow, StoreError,
};
use athena_runtime_plane_service::state::{RuntimePlaneState, WatchSubscription};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::data_plane::DataPlaneState;
use crate::events::query::{
    query_run_events, read_run_event_watch_batch, start_run_event_watch, RunEventQuery,
    RunEventQueryDirection, RunEventQueryError, RunEventWatch, RunEventWatchBatch,
    RunEventWatchQuery, RunEventWatchStart,
};

use super::mutations::{
    unresolved_launch_error, unresolved_launch_store_error, HeldNodeReleaseSource,
    RunMutationApplication,
};
use crate::ApplicationError;

mod input_uploads;
pub(crate) mod launch;
mod output_reads;
#[cfg(test)]
mod tests;

#[cfg(test)]
use athena_core_control_service::store::PreparedRunLaunchCommand;
#[cfg(test)]
use launch::launch_request_digest;

const MAX_RUN_IDS: usize = 1_000;
const MAX_EVENT_PAGE_SIZE: usize = 1_000;
const MAX_EVENT_WATCH_RUN_IDS: usize = 10;

#[derive(Debug, Clone)]
pub(crate) enum RunCaller {
    McpRepl(athena_core_control_service::store::session_api_authority::McpReplScope),
    Human { user_id: Uuid },
    ApiCredential(Box<athena_core_control_service::store::rbac::AuthenticatedApiCredential>),
    Action { action_match: ActionAttemptMatch },
    ManagedAgent(Box<crate::auth::ManagedAgentCaller>),
}

impl RunCaller {
    pub(crate) fn require_lab(&self, lab_id: Uuid) -> Result<(), ApplicationError> {
        if let Self::McpRepl(scope) = self {
            scope
                .require_lab(lab_id)
                .map_err(ApplicationError::known_from_store_error)?;
        }
        Ok(())
    }

    pub(crate) fn from_authenticated_principal(
        principal: crate::auth::AuthenticatedPrincipal,
    ) -> Self {
        match principal {
            crate::auth::AuthenticatedPrincipal::HumanUser(user) => Self::Human {
                user_id: user.user_id,
            },
            crate::auth::AuthenticatedPrincipal::ApiCredential(cred) => {
                Self::ApiCredential(Box::new(cred))
            }
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct LaunchAuthority {
    pub lab_id: Uuid,
    pub principal_user_id: Uuid,
    pub principal_credential_id: Option<Uuid>,
    pub authority: athena_core_control::AgentAuthority,
    pub action_match: Option<ActionAttemptMatch>,
    pub mcp_repl: Option<athena_core_control_service::store::session_api_authority::McpReplScope>,
    pub managed_agent_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RequestedRunSource {
    Attachment {
        source_id: String,
        selection_version: Option<u64>,
    },
    PublishedBranch {
        repo_url: String,
        branch_name: String,
    },
    PublishedCommit {
        repo_url: String,
        commit_sha: String,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum RunProfileSelection {
    Default,
    None,
    Saved {
        profile_id: Uuid,
        overrides: Option<Map<String, Value>>,
    },
    Inline {
        spec: Map<String, Value>,
    },
}

pub(crate) use athena_core_control::runtime_input::RuntimeInput;

pub(crate) fn new_run_input_value(
    value: LogicalValue,
    field: &str,
) -> Result<RuntimeInput, ApplicationError> {
    fn normalize(value: LogicalValue, field: &str) -> Result<LogicalValue, ApplicationError> {
        match value {
            LogicalValue::InlineBytes(_) | LogicalValue::ListRef(_) => Ok(value),
            LogicalValue::Encoded(encoded) => {
                if !matches!(encoded.codec.as_str(), "bytes" | "json" | "pickle") {
                    return Err(ApplicationError::known_invalid(
                        "unsupported_run_input_value",
                        field,
                        format!("{field} uses an unsupported encoded-value codec"),
                    ));
                }
                if !matches!(&encoded.body, EncodedValueBody::InlineBytes(_)) {
                    return Err(ApplicationError::known_invalid(
                        "unsupported_run_input_value",
                        field,
                        format!("{field} must use inline encoded bytes or a staged BlobRef"),
                    ));
                }
                Ok(LogicalValue::Encoded(encoded))
            }
            LogicalValue::BlobRef(reference) => {
                Uuid::parse_str(&reference.blob_id).map_err(|_| {
                    ApplicationError::known_invalid(
                        "invalid_upload",
                        field,
                        "New Run input blobs must identify a staged upload UUID",
                    )
                })?;
                Ok(LogicalValue::BlobRef(reference))
            }
            LogicalValue::ArtifactRef(mut reference) => {
                reference.artifact_id = Uuid::parse_str(&reference.artifact_id)
                    .map_err(|_| {
                        ApplicationError::known_invalid(
                            "invalid_uuid",
                            field,
                            format!("{field}.artifact_id must be a UUID"),
                        )
                    })?
                    .to_string();
                if reference.content.is_some() {
                    return Err(ApplicationError::known_invalid(
                        "unsupported_run_input_value",
                        field,
                        format!(
                            "{field} must reference the artifact by identity; caller-provided artifact content is not accepted"
                        ),
                    ));
                }
                Ok(LogicalValue::ArtifactRef(reference))
            }
            LogicalValue::List(items) => items
                .into_iter()
                .enumerate()
                .map(|(index, item)| normalize(item, &format!("{field}[{index}]")))
                .collect::<Result<Vec<_>, _>>()
                .map(LogicalValue::List),
            LogicalValue::Object(fields) => fields
                .into_iter()
                .map(|mut item| {
                    item.value = normalize(item.value, &format!("{field}.{}", item.name))?;
                    Ok(item)
                })
                .collect::<Result<Vec<_>, ApplicationError>>()
                .map(LogicalValue::Object),
            LogicalValue::Null
            | LogicalValue::Bool(_)
            | LogicalValue::String(_)
            | LogicalValue::Integer(_)
            | LogicalValue::Float(_) => Ok(value),
        }
    }

    let value = normalize(value, field)?;
    value.validate(field).map_err(|message| {
        ApplicationError::known_invalid("invalid_run_input_value", field, message)
    })?;
    Ok(RuntimeInput::NewValue(value))
}

pub(crate) fn run_input_digest(input: &RuntimeInput) -> Result<Value, ApplicationError> {
    fn logical_digest(value: &LogicalValue) -> Result<Value, ApplicationError> {
        match value {
            LogicalValue::ArtifactRef(reference) => Ok(serde_json::json!({
                "kind": "new_value",
                "value": {
                    "kind": "artifact_ref",
                    "artifact_id": reference.artifact_id,
                    "name": reference.name,
                    "external_uri": reference.external_uri,
                },
            })),
            LogicalValue::List(values) => Ok(serde_json::json!({
                "kind": "list",
                "items": values
                    .iter()
                    .map(logical_digest)
                    .collect::<Result<Vec<_>, _>>()?,
            })),
            LogicalValue::Object(values) => Ok(serde_json::json!({
                "kind": "object",
                "fields": values
                    .iter()
                    .map(|field| Ok(serde_json::json!({
                        "name": field.name,
                        "value": logical_digest(&field.value)?,
                    })))
                    .collect::<Result<Vec<_>, ApplicationError>>()?,
            })),
            LogicalValue::Null
            | LogicalValue::Bool(_)
            | LogicalValue::String(_)
            | LogicalValue::Integer(_)
            | LogicalValue::Float(_) => Ok(serde_json::json!({
                "kind": "new_value",
                "value": value.to_exact_json().map_err(ApplicationError::known_internal)?,
            })),
            LogicalValue::InlineBytes(_) | LogicalValue::Encoded(_) | LogicalValue::ListRef(_) => {
                Ok(serde_json::json!({
                    "kind": "new_value",
                    "value": serde_json::to_value(value)
                        .map_err(|error| ApplicationError::known_internal(error.to_string()))?,
                }))
            }
            LogicalValue::BlobRef(reference) => Ok(serde_json::json!({
                "kind": "blob_ref", "content_digest": reference.content_digest,
                "size_bytes": reference.size_bytes, "codec": reference.codec,
                "media_type": reference.media_type,
            })),
        }
    }

    match input {
        RuntimeInput::NewValue(value) => logical_digest(value),
        RuntimeInput::ExistingExecutionOutput(output_id) => Ok(serde_json::json!({
            "kind": "execution_output",
            "execution_output_id": output_id,
        })),
        RuntimeInput::List(values) => Ok(serde_json::json!({
            "kind": "list",
            "items": values
                .iter()
                .map(run_input_digest)
                .collect::<Result<Vec<_>, _>>()?,
        })),
        RuntimeInput::Object(values) => Ok(serde_json::json!({
            "kind": "object",
            "fields": values
                .iter()
                .map(|(name, value)| Ok(serde_json::json!({
                    "name": name,
                    "value": run_input_digest(value)?,
                })))
                .collect::<Result<Vec<_>, ApplicationError>>()?,
        })),
    }
}
/// Load same-lab output metadata for compilation; admission checks ownership and
/// completion. Payload bytes remain in blob storage.
pub(crate) async fn load_run_input_output_values(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    output_ids: &BTreeSet<Uuid>,
) -> Result<HashMap<Uuid, LogicalValue>, ApplicationError> {
    let requested = output_ids.iter().copied().collect::<Vec<_>>();
    let rows = athena_core_control_service::store::load_run_input_outputs(
        store.pool(),
        lab_id,
        &requested,
    )
    .await
    .map_err(ApplicationError::known_from_store_error)?;
    let outputs = rows
        .into_iter()
        .map(|row| (row.execution_output_id, row.value))
        .collect::<HashMap<_, _>>();
    if let Some(missing) = requested.iter().find(|id| !outputs.contains_key(id)) {
        return Err(ApplicationError::known_not_found(
            "ExecutionOutput",
            *missing,
        ));
    }
    Ok(outputs)
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct LaunchRunRequest {
    /// Human callers provide a lab; action callers must omit it so authority
    /// can only be derived from the current attempt capability.
    pub requested_lab_id: Option<Uuid>,
    pub workflow_key: String,
    pub source: RequestedRunSource,
    pub inputs: BTreeMap<String, RuntimeInput>,
    pub profile: RunProfileSelection,
    pub idempotency_key: String,
    pub name: Option<String>,
    pub provenance: LaunchProvenance,
}

/// Provenance supplied by an authorized adapter, separate from source identity.
/// A public request cannot claim a Session or a durable attachment route.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct LaunchProvenance {
    pub session_id: Option<Uuid>,
    pub transcript_id: Option<Uuid>,
    pub attachment_route: Option<athena_core_control::SessionAttachmentRoute>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EventOrder {
    Asc,
    Desc,
}

#[derive(Debug, Clone)]
pub(crate) struct EventQuery {
    pub run_ids: Vec<Uuid>,
    pub event_types: Vec<String>,
    pub event_name: Option<String>,
    pub node_id: Option<String>,
    pub order: EventOrder,
    pub limit: usize,
    pub page_token: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct EventPage {
    pub events: Vec<EventProjectionRow>,
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct EventWatchQuery {
    pub run_ids: Vec<Uuid>,
    pub event_types: Vec<String>,
    pub event_name: Option<String>,
    pub node_id: Option<String>,
    pub start: EventWatchStart,
}

#[derive(Debug, Clone)]
pub(crate) enum EventWatchStart {
    Latest,
    Beginning,
    Resume(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AuthorizedRunDataOutput {
    pub execution_output_id: Uuid,
    pub lab_id: Uuid,
    pub content_hash: String,
}

#[derive(Clone)]
pub(crate) struct RunApplication {
    pub(crate) store: PgCoreControlStore,
    pub(crate) runtime: RuntimePlaneState,
    pub(super) launch_services: launch::RunLaunchServices,
    pub(crate) data_plane: DataPlaneState,
    pub(super) reference_urls: athena_core_control::references::ReferenceUrls,
    pub(super) event_cursor_secret: String,
}

pub(super) fn apply_caller_launch_provenance(
    caller: &RunCaller,
    provenance: &mut LaunchProvenance,
) -> Result<(), ApplicationError> {
    match caller {
        RunCaller::McpRepl(scope) => {
            if let Some(requested_session_id) = provenance.session_id {
                if requested_session_id != scope.session_id {
                    return Err(ApplicationError::known_forbidden(
                        "MCP Python kernel may only launch Runs for its bound Session",
                    ));
                }
            } else {
                provenance.session_id = Some(scope.session_id);
            }
        }
        RunCaller::ManagedAgent(agent) => {
            if let Some(requested_session_id) = provenance.session_id {
                if requested_session_id != agent.session_id {
                    return Err(ApplicationError::known_forbidden(
                        "Managed agent may only launch Runs for its bound Session",
                    ));
                }
            } else {
                provenance.session_id = Some(agent.session_id);
            }
            if let Some(requested_transcript_id) = provenance.transcript_id {
                if requested_transcript_id != agent.agent_id {
                    return Err(ApplicationError::known_forbidden(
                        "Managed agent may only launch Runs with its own Agent provenance",
                    ));
                }
            } else {
                provenance.transcript_id = Some(agent.agent_id);
            }
        }
        RunCaller::Human { .. } | RunCaller::ApiCredential(_) | RunCaller::Action { .. } => {}
    }
    Ok(())
}

impl RunApplication {
    pub(crate) fn new(
        launch_services: launch::RunLaunchServices,
        data_plane: DataPlaneState,
        reference_urls: athena_core_control::references::ReferenceUrls,
        event_cursor_secret: String,
    ) -> Self {
        Self {
            store: launch_services.store.clone(),
            runtime: launch_services.runtime.clone(),
            launch_services,
            data_plane,
            reference_urls,
            event_cursor_secret,
        }
    }

    pub(crate) async fn launch_run(
        &self,
        caller: &RunCaller,
        mut request: LaunchRunRequest,
    ) -> Result<RunApiSnapshotRow, ApplicationError> {
        apply_caller_launch_provenance(caller, &mut request.provenance)?;
        let authority =
            launch::launch_authority(&self.store, caller, request.requested_lab_id).await?;
        let run_id = launch::preparation::create_launch(
            &self.launch_services,
            &authority,
            &request,
            launch::compiler::RunLaunchAdmissionMode::Start,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await?;
        self.ensure_launched(run_id).await
    }

    /// Complete the ordinary durable `Created -> Running` command for both a
    /// fresh launch and an idempotent replay. This closes the crash window
    /// where Run creation committed but the caller lost the response before
    /// start was requested.
    async fn ensure_launched(&self, run_id: Uuid) -> Result<RunApiSnapshotRow, ApplicationError> {
        let mut status = self
            .store
            .get_run_status(run_id)
            .await
            .map_err(unresolved_launch_store_error)?;
        if status == RunStatus::Created {
            let request_id = format!("run-api:launch-start:{run_id}");
            match self
                .store
                .transition_run_status(
                    &request_id,
                    run_id,
                    RunStatus::Created,
                    RunStatus::Running,
                    None,
                )
                .await
            {
                Ok(outcome) => {
                    crate::run_notifications::publish_run_notification(
                        &self.runtime,
                        outcome.notification.as_ref(),
                    );
                }
                Err(error @ StoreError::Conflict(_)) => {
                    // Another request may have completed the same transition
                    // between the status read and the command. Accept only an
                    // observed post-start state; a still-unstarted Run keeps
                    // the original conflict.
                    status = self
                        .store
                        .get_run_status(run_id)
                        .await
                        .map_err(unresolved_launch_store_error)?;
                    if matches!(status, RunStatus::Preparing | RunStatus::Created) {
                        return Err(unresolved_launch_store_error(error));
                    }
                }
                Err(error) => return Err(unresolved_launch_store_error(error)),
            }
            status = self
                .store
                .get_run_status(run_id)
                .await
                .map_err(unresolved_launch_store_error)?;
        }
        if matches!(status, RunStatus::Preparing | RunStatus::Created) {
            return Err(unresolved_launch_error(
                ApplicationError::known_failed_precondition(
                    "run_not_started",
                    format!("Run {run_id} was admitted but could not be started"),
                ),
            ));
        }
        if status == RunStatus::Running {
            crate::run_engine::wake_scheduler(&self.runtime);
        }
        self.store
            .get_run_api_snapshot(run_id)
            .await
            .map_err(unresolved_launch_store_error)
    }

    pub(crate) async fn authorize_run_reads(
        &self,
        caller: &RunCaller,
        run_ids: &[Uuid],
        action: LabReadAction,
    ) -> Result<BTreeSet<Uuid>, ApplicationError> {
        validate_run_ids(run_ids)?;
        if run_ids.is_empty() {
            return Ok(BTreeSet::new());
        }
        let rows = sqlx::query!(
            r#"
            SELECT id, lab_id
            FROM runs
            WHERE id = ANY($1)
            "#,
            run_ids,
        )
        .fetch_all(self.store.pool())
        .await
        .map_err(StoreError::from)
        .map_err(ApplicationError::known_from_store_error)?;
        let lab_ids = rows.iter().map(|row| row.lab_id).collect::<BTreeSet<_>>();

        // Watch refreshes reuse the authenticated caller across batches.
        if let RunCaller::McpRepl(scope) = caller {
            scope
                .verify(self.store.pool())
                .await
                .map_err(ApplicationError::known_from_store_error)?;
        }
        match caller {
            RunCaller::Human { user_id }
            | RunCaller::McpRepl(
                athena_core_control_service::store::session_api_authority::McpReplScope {
                    user_id,
                    ..
                },
            ) => {
                for lab_id in &lab_ids {
                    caller.require_lab(*lab_id)?;
                    athena_core_control_service::store::lab_access::require_lab_access(
                        self.store.pool(),
                        self.store.authorization(),
                        *lab_id,
                        *user_id,
                        action.lab_action(),
                    )
                    .await
                    .map_err(ApplicationError::known_from_store_error)?;
                }
            }
            RunCaller::ApiCredential(cred) => {
                for lab_id in &lab_ids {
                    crate::auth::enforce_credential_lab_action(
                        &self.store,
                        cred,
                        Some(*lab_id),
                        action.lab_action(),
                    )
                    .await?;
                }
            }
            RunCaller::Action { action_match } => {
                let authority = self
                    .store
                    .inspect_action_read_authority(action_match)
                    .await
                    .map_err(ApplicationError::known_from_store_error)?;
                let authority = authority.ok_or_else(|| {
                    ApplicationError::known_forbidden(
                        "Action attempt capability is no longer current",
                    )
                })?;
                for lab_id in &lab_ids {
                    require_action_read_access(
                        self.store.pool(),
                        self.store.authorization(),
                        &authority,
                        *lab_id,
                        action,
                    )
                    .await
                    .map_err(ApplicationError::known_from_store_error)?;
                }
            }
            RunCaller::ManagedAgent(agent) => {
                for lab_id in &lab_ids {
                    crate::auth::enforce_managed_agent_lab_action(
                        &self.store,
                        agent,
                        Some(*lab_id),
                        action.lab_action(),
                    )
                    .await?;
                }
            }
        }

        Ok(lab_ids)
    }

    pub(crate) async fn get_snapshot(
        &self,
        caller: &RunCaller,
        run_id: Uuid,
    ) -> Result<RunApiSnapshotRow, ApplicationError> {
        self.authorize_run_reads(caller, &[run_id], LabReadAction::Runs)
            .await?;
        self.store
            .get_run_api_snapshot(run_id)
            .await
            .map_err(ApplicationError::known_from_store_error)
    }

    pub(crate) async fn get_snapshots(
        &self,
        caller: &RunCaller,
        run_ids: &[Uuid],
    ) -> Result<Vec<RunApiSnapshotRow>, ApplicationError> {
        self.authorize_run_reads(caller, run_ids, LabReadAction::Runs)
            .await?;
        self.store
            .get_run_api_snapshots(run_ids)
            .await
            .map_err(ApplicationError::known_from_store_error)
    }

    pub(crate) async fn read_outputs(
        &self,
        caller: &RunCaller,
        run_id: Uuid,
        selection: athena_core_control_service::store::RunOutputSelection,
    ) -> Result<RunApiOutputPageRow, ApplicationError> {
        self.authorize_run_reads(caller, &[run_id], LabReadAction::Runs)
            .await?;
        self.store
            .get_run_api_outputs(run_id, selection)
            .await
            .map_err(ApplicationError::known_from_store_error)
    }

    pub(crate) async fn get_metric(
        &self,
        caller: &RunCaller,
        run_id: Uuid,
        metric_name: &str,
    ) -> Result<RunApiMetricProjectionRow, ApplicationError> {
        self.authorize_run_reads(caller, &[run_id], LabReadAction::Events)
            .await?;
        self.store
            .get_run_api_metric(run_id, metric_name)
            .await
            .map_err(ApplicationError::known_from_store_error)
    }

    pub(crate) async fn kill_run(
        &self,
        caller: &RunCaller,
        run_id: Uuid,
        idempotency_key: &str,
    ) -> Result<RunApiSnapshotRow, ApplicationError> {
        RunMutationApplication::new(self.store.clone(), self.runtime.clone())
            .kill_run(caller, run_id, idempotency_key)
            .await
    }

    pub(crate) async fn pause_run(
        &self,
        caller: &RunCaller,
        run_id: Uuid,
        idempotency_key: &str,
        reason: Option<String>,
    ) -> Result<RunApiSnapshotRow, ApplicationError> {
        RunMutationApplication::new(self.store.clone(), self.runtime.clone())
            .pause_run(caller, run_id, idempotency_key, reason)
            .await
    }

    pub(crate) async fn resume_run(
        &self,
        caller: &RunCaller,
        run_id: Uuid,
        idempotency_key: &str,
        decision: athena_core_control_service::store::ReviewDecision<String>,
    ) -> Result<RunApiSnapshotRow, ApplicationError> {
        RunMutationApplication::new(self.store.clone(), self.runtime.clone())
            .resume_run(caller, run_id, idempotency_key, decision)
            .await
    }

    pub(crate) async fn kill_nodes(
        &self,
        caller: &RunCaller,
        run_id: Uuid,
        node_ids: Vec<String>,
        idempotency_key: &str,
    ) -> Result<RunApiSnapshotRow, ApplicationError> {
        RunMutationApplication::new(self.store.clone(), self.runtime.clone())
            .kill_nodes(caller, run_id, node_ids, idempotency_key)
            .await
    }

    pub(crate) async fn release_held_nodes(
        &self,
        caller: &RunCaller,
        run_id: Uuid,
        node_ids: Vec<String>,
        idempotency_key: &str,
        decision: athena_core_control_service::store::ReviewDecision<
            std::collections::BTreeMap<String, String>,
        >,
    ) -> Result<RunApiSnapshotRow, ApplicationError> {
        RunMutationApplication::new(self.store.clone(), self.runtime.clone())
            .release_held_nodes(
                caller,
                run_id,
                node_ids,
                idempotency_key,
                HeldNodeReleaseSource::Agent,
                decision,
            )
            .await
    }

    pub(crate) async fn query_events(
        &self,
        caller: &RunCaller,
        query: EventQuery,
    ) -> Result<EventPage, ApplicationError> {
        validate_event_query(&query)?;
        self.authorize_run_reads(caller, &query.run_ids, LabReadAction::Events)
            .await?;
        let page = query_run_events(
            &self.store,
            &self.event_cursor_secret,
            RunEventQuery {
                run_ids: query.run_ids,
                event_types: query.event_types,
                event_name: query.event_name,
                node_id: query.node_id,
                node_id_exact: false,
                metric_steps: Default::default(),
                direction: match query.order {
                    EventOrder::Asc => RunEventQueryDirection::Forward,
                    EventOrder::Desc => RunEventQueryDirection::Backward,
                },
                limit: query.limit,
                cursor: query.page_token,
            },
        )
        .await
        .map_err(run_event_query_error)?;
        Ok(EventPage {
            events: page.events,
            next_page_token: page.next_cursor,
        })
    }

    pub(crate) async fn start_event_watch(
        &self,
        caller: &RunCaller,
        query: EventWatchQuery,
    ) -> Result<(RunEventWatch, String, WatchSubscription), ApplicationError> {
        validate_event_watch_query(&query)?;
        self.authorize_run_reads(caller, &query.run_ids, LabReadAction::Events)
            .await?;
        // Subscribe before capturing journal bounds so a commit during the read
        // is visible either in those bounds or in the stream's pending hints.
        let subscription = self
            .runtime
            .control_wakeups
            .run_events
            .subscribe(&query.run_ids);
        let (watch, checkpoint) = start_run_event_watch(
            &self.store,
            &self.event_cursor_secret,
            RunEventWatchQuery {
                run_ids: query.run_ids,
                event_types: query.event_types,
                event_name: query.event_name,
                node_id: query.node_id,
                start: match query.start {
                    EventWatchStart::Latest => RunEventWatchStart::Latest,
                    EventWatchStart::Beginning => RunEventWatchStart::Beginning,
                    EventWatchStart::Resume(token) => RunEventWatchStart::Resume(token),
                },
            },
        )
        .await
        .map_err(run_event_watch_error)?;
        Ok((watch, checkpoint, subscription))
    }

    pub(crate) async fn read_event_watch_batch(
        &self,
        caller: &RunCaller,
        run_ids: &[Uuid],
        watch: &mut RunEventWatch,
    ) -> Result<RunEventWatchBatch, ApplicationError> {
        self.authorize_run_reads(caller, run_ids, LabReadAction::Events)
            .await?;
        read_run_event_watch_batch(&self.store, &self.event_cursor_secret, watch)
            .await
            .map_err(run_event_watch_error)
    }
}

pub(super) fn run_event_query_error(error: RunEventQueryError) -> ApplicationError {
    match error {
        RunEventQueryError::InvalidCursor => ApplicationError::known_invalid(
            "invalid_page_token",
            "page_token",
            "page_token is invalid",
        ),
        RunEventQueryError::CursorScopeMismatch => ApplicationError::known_failed_precondition(
            "page_token_scope_mismatch",
            "page_token does not match this query",
        ),
        RunEventQueryError::InvalidCursorState => ApplicationError::known_failed_precondition(
            "event_cursor_state_invalid",
            "page_token state is no longer valid",
        ),
        RunEventQueryError::RetentionGap => ApplicationError::known_failed_precondition(
            "event_retention_gap",
            "page_token is older than the retained Run history",
        ),
        RunEventQueryError::Store(error) => ApplicationError::known_from_store_error(error),
    }
}

fn run_event_watch_error(error: RunEventQueryError) -> ApplicationError {
    match error {
        RunEventQueryError::InvalidCursor => ApplicationError::known_invalid(
            "invalid_resume_token",
            "resume_token",
            "resume_token is invalid",
        ),
        RunEventQueryError::CursorScopeMismatch => ApplicationError::known_failed_precondition(
            "resume_token_scope_mismatch",
            "resume_token does not match this watch",
        ),
        RunEventQueryError::InvalidCursorState => ApplicationError::known_failed_precondition(
            "event_cursor_state_invalid",
            "resume_token state is no longer valid",
        ),
        RunEventQueryError::RetentionGap => ApplicationError::known_failed_precondition(
            "event_retention_gap",
            "resume_token is older than the retained Run history",
        ),
        RunEventQueryError::Store(error) => ApplicationError::known_from_store_error(error),
    }
}

fn validate_run_ids(run_ids: &[Uuid]) -> Result<(), ApplicationError> {
    if run_ids.len() > MAX_RUN_IDS {
        return Err(ApplicationError::known_resource_exhausted(
            "run_id_limit_exceeded",
            format!("At most {MAX_RUN_IDS} Run IDs may be requested"),
        ));
    }
    if run_ids.iter().any(Uuid::is_nil) {
        return Err(ApplicationError::known_invalid(
            "invalid_uuid",
            "run_ids",
            "run_ids must not contain the nil UUID",
        ));
    }
    if run_ids.iter().copied().collect::<BTreeSet<_>>().len() != run_ids.len() {
        return Err(ApplicationError::known_invalid(
            "duplicate_run_id",
            "run_ids",
            "run_ids must be unique",
        ));
    }
    Ok(())
}

pub(super) fn validate_idempotency_key(key: &str) -> Result<(), ApplicationError> {
    if key.is_empty() || key.trim() != key || key.len() > 255 || key.contains('\0') {
        return Err(ApplicationError::known_invalid(
            "invalid_idempotency_key",
            "idempotency_key",
            "idempotency_key must be non-empty, trimmed, NUL-free, and at most 255 bytes",
        ));
    }
    Ok(())
}

pub(super) fn validate_node_ids(node_ids: &[String]) -> Result<(), ApplicationError> {
    if node_ids.is_empty() {
        return Err(ApplicationError::known_invalid(
            "required",
            "node_ids",
            "node_ids must contain at least one node ID",
        ));
    }
    let mut seen = BTreeSet::new();
    for node_id in node_ids {
        if node_id.is_empty() || node_id.trim() != node_id || node_id.len() > 255 {
            return Err(ApplicationError::known_invalid(
                "invalid_node_id",
                "node_ids",
                "node IDs must be non-empty, trimmed, and at most 255 bytes",
            ));
        }
        if !seen.insert(node_id) {
            return Err(ApplicationError::known_invalid(
                "duplicate_node_id",
                "node_ids",
                format!("node ID '{node_id}' is duplicated"),
            ));
        }
    }
    Ok(())
}

fn validate_event_query(query: &EventQuery) -> Result<(), ApplicationError> {
    validate_event_filters(
        &query.run_ids,
        &query.event_types,
        query.event_name.as_ref(),
        query.node_id.as_ref(),
    )?;
    if query.limit == 0 || query.limit > MAX_EVENT_PAGE_SIZE {
        return Err(ApplicationError::known_invalid(
            "invalid_limit",
            "limit",
            format!("limit must be between 1 and {MAX_EVENT_PAGE_SIZE}"),
        ));
    }
    Ok(())
}

fn validate_event_watch_query(query: &EventWatchQuery) -> Result<(), ApplicationError> {
    validate_event_filters(
        &query.run_ids,
        &query.event_types,
        query.event_name.as_ref(),
        query.node_id.as_ref(),
    )?;
    if query.run_ids.len() > MAX_EVENT_WATCH_RUN_IDS {
        return Err(ApplicationError::known_resource_exhausted(
            "watch_run_id_limit_exceeded",
            format!("WatchRunEvents accepts between 1 and {MAX_EVENT_WATCH_RUN_IDS} Run IDs"),
        ));
    }
    Ok(())
}

fn validate_event_filters(
    run_ids: &[Uuid],
    event_types: &[String],
    event_name: Option<&String>,
    node_id: Option<&String>,
) -> Result<(), ApplicationError> {
    validate_run_ids(run_ids)?;
    if run_ids.is_empty() {
        return Err(ApplicationError::known_invalid(
            "required",
            "run_ids",
            "run_ids must contain at least one Run ID",
        ));
    }
    for value in event_types.iter().chain(event_name).chain(node_id) {
        if value.is_empty() || value.trim() != value {
            return Err(ApplicationError::known_invalid(
                "invalid_filter",
                "event_filter",
                "event filters must be non-empty and trimmed",
            ));
        }
    }
    Ok(())
}
