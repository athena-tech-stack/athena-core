//! The native run-creation family: preview, create, and prepare-and-start —
//! source resolution over both selector kinds (published refs and attachment
//! discovery sources), the commit gate, the parity-proven compiler, and the
//! Rust persist. Attachment-sourced creates join the P4 arc.

use crate::ApplicationError;
use athena_core_control::workflow_model::executable::ExecutableWorkflow;

use athena_core_control::cross_repo::{CodeRef, NativeCrossRepoResolution};
use athena_core_control::logical_value::{LogicalValue, ObjectField};
use athena_core_control::workflow_compile_native::{
    compile_native_workflow_snapshot, NativeCompileError, NativeCompileRequest,
};
use athena_core_control::workflow_graph_native::workflow_graph_projection;
use athena_core_control::workflow_model::{WorkflowNode, WorkflowNodeKind};
use athena_core_control::{
    discovery_model::NativeDiscoverySnapshot, AttachmentSourceRevision, PublishedRefSelector,
    RunAttachmentSelectionFence, RunLaunchSource,
};
use athena_core_control_service::store::session_attachments::surface_availability::{
    PreviewAvailability, RunAvailability, RunPinningReason, SurfaceAvailabilityDecision,
    SurfaceBlockReason, SurfaceLifecycle,
};
use athena_core_control_service::store::{
    GateWakeTargetMode, PgCoreControlStore, PreparedRunAdmission, PreparedRunCreate,
    PreparedRunGate, PreparedRunLaunchCommand, PreparedRunLaunchIdentity, PreparedRunLaunchReplay,
    PreparedRunWakeTarget, PreparingRunCreate, PreparingRunFinalization, RunInputLineageCreate,
    RunPreparationClaim, RunPreparationClaimOutcome, RunPreparationIdentity, RunPreparationPhase,
    RunWakeTranscriptSeed, SessionControllerProvenance, StoreError,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::edition::EditionExtension;
use crate::run_api::launch::compiler::RunLaunchCompileError;
use crate::run_api::launch::profiles::{
    lower_run_profile_document, project_run_profile_wake_modes, resolve_run_profile,
    ResolvedRunProfile, RunProfileWakeTarget, RunProfileWakeTargetMode,
};
use crate::run_api::{load_run_input_output_values, RuntimeInput};

use super::{
    LaunchAuthority, LaunchRunRequest, RequestedRunSource, RunCaller, RunProfileSelection,
};

#[derive(Clone)]
pub struct RunLaunchServices {
    pub store: PgCoreControlStore,
    pub runtime: RuntimePlaneState,
    pub edition: EditionExtension,
    pub credential_cipher: Option<Arc<athena_core_control_service::crypto::CredentialCipher>>,
    pub inference: Arc<crate::config::InferenceConfig>,
    pub response_waiters: crate::endpoint_transport::EndpointResponseWaiters,
    pub attachment_claim_lease_ttl_seconds: i32,
    pub expansion_safety: crate::config::ExpansionSafetyLimits,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SourceResolutionIntent {
    Preview,
    Prepare,
    Final,
}

pub(crate) mod compiler;
mod identity;
pub(crate) mod profiles;
pub(crate) mod readiness;
#[cfg(test)]
pub(crate) use identity::launch_request_digest;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum SourcePinning {
    Pinned,
    Blocked {
        reason: RunPinningReason,
        message: String,
    },
}

impl SourcePinning {
    pub(crate) fn create_allowed(&self) -> bool {
        matches!(self, Self::Pinned)
    }

    pub(crate) fn requires_publish(&self) -> bool {
        matches!(
            self,
            Self::Blocked { reason, .. } if reason.requires_publish()
        )
    }

    pub(crate) fn message(&self) -> Option<&str> {
        match self {
            Self::Pinned => None,
            Self::Blocked { message, .. } => Some(message),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum SourcePreparationPlan {
    AlreadyPublished,
    Attachment { commit_first: bool },
}

fn source_preparation_plan(
    pinning: &SourcePinning,
    source_kind: &str,
    is_dirty: bool,
) -> Result<SourcePreparationPlan, String> {
    if pinning.create_allowed() {
        return Ok(SourcePreparationPlan::AlreadyPublished);
    }
    if !pinning.requires_publish() {
        return Err(pinning
            .message()
            .unwrap_or("Run source cannot be prepared right now")
            .to_string());
    }
    match source_kind {
        "attachment" => Ok(SourcePreparationPlan::Attachment {
            commit_first: is_dirty,
        }),
        _ => Err("Only canonical discovered sources can require publication".to_string()),
    }
}

pub(crate) fn require_source_create_allowed(
    pinning: &SourcePinning,
    fallback_message: &'static str,
) -> Result<(), RunLaunchCompileError> {
    if pinning.create_allowed() {
        return Ok(());
    }
    Err(RunLaunchCompileError::conflict(
        pinning.message().unwrap_or(fallback_message).to_string(),
    ))
}

fn store_error(error: StoreError) -> ApplicationError {
    ApplicationError::known_from_store_error(error)
}

/// One resolved compile source: an admitted native discovery snapshot plus
/// its immutable launch provenance.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ResolvedSource {
    pub(crate) payload: NativeDiscoverySnapshot,
    pub(crate) launch_source: RunLaunchSource,
    pub(crate) root_selection_fence: Option<RunAttachmentSelectionFence>,
    pub(crate) source_id: Option<String>,
    pub(crate) launch_session_id: Option<Uuid>,
    pub(crate) availability: Option<String>,
    pub(crate) pinning: SourcePinning,
    pub(crate) compile_source_kind: String,
}

impl ResolvedSource {
    pub(crate) fn source_kind(&self) -> &'static str {
        match &self.launch_source {
            RunLaunchSource::PublishedRef { .. } => "published_ref",
            RunLaunchSource::Attachment { .. } => "attachment",
        }
    }

    pub(crate) fn repo_url(&self) -> &str {
        self.launch_source.repo_url()
    }

    pub(crate) fn revision_sha(&self) -> &str {
        match &self.launch_source {
            RunLaunchSource::PublishedRef { commit_sha, .. }
            | RunLaunchSource::Attachment {
                revision: AttachmentSourceRevision::Published { commit_sha },
                ..
            } => commit_sha,
            RunLaunchSource::Attachment {
                revision:
                    AttachmentSourceRevision::Preparing {
                        observed_head_sha, ..
                    },
                ..
            } => observed_head_sha,
        }
    }
}

pub(crate) mod source_resolution;
use source_resolution::*;

pub(crate) struct CompiledPayload {
    pub(crate) payload: ExecutableWorkflow,
    pub(crate) input_lineage: Vec<RunInputLineageCreate>,
}

pub(crate) async fn compiled_payload(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    principal_user_id: Uuid,
    source: &ResolvedSource,
    inputs: &BTreeMap<String, RuntimeInput>,
    workflow_key: &str,
    cross_repo: &BTreeMap<String, NativeCrossRepoResolution>,
    profile: &ResolvedRunProfile,
) -> Result<CompiledPayload, RunLaunchCompileError> {
    let launch_inputs = launch_inputs(store, lab_id, inputs)
        .await
        .map_err(|message| RunLaunchCompileError::unprocessable(message.to_string()))?;
    let input_values = launch_inputs.values;
    let input_lineage = launch_inputs.input_lineage;
    let gates = profile
        .document
        .pointer("/gate_policy/gates")
        .and_then(Value::as_array)
        .cloned()
        .expect("resolved Run Profiles always have gate_policy.gates");
    let code_ref = CodeRef::try_new(source.repo_url(), source.revision_sha())
        .map_err(RunLaunchCompileError::invalid)?;
    let mut payload = compile_native_workflow_snapshot(
        &NativeCompileRequest {
            discovery_snapshot: &source.payload,
            workflow_key,
            code_ref: &code_ref,
            input_values: &input_values,
            config_overrides: profile.config_overrides.as_ref(),
            launch_policy: profile.launch_policy.as_ref(),
            gates,
            cross_repo,
        },
        &athena_core_control::workflow_compile_native::project_logical_value,
    )
    .map_err(|error| match error {
        NativeCompileError::CrossRepoNeeded { node_id } => RunLaunchCompileError::unprocessable(
            format!(
                "node '{node_id}' references a code selector that could not be resolved to an immutable published snapshot"
            ),
        ),
        NativeCompileError::Validation(message) => RunLaunchCompileError::invalid(message),
    })?;
    // Admit every configured destination, including policies for future children.
    let defaults = &payload.execution_policies.defaults.pool_ref;
    let mut pools = std::collections::BTreeSet::from([(
        defaults.scope.as_str().to_string(),
        defaults.name.clone(),
    )]);
    for entry in &payload.execution_policies.overrides {
        if let Some(pool) = entry.overlay.get("pool_ref") {
            let pool: athena_core_control::launch_policy::ComputePoolRef =
                serde_json::from_value(pool.clone())
                    .map_err(|error| RunLaunchCompileError::invalid(error.to_string()))?;
            pools.insert((pool.scope.as_str().to_string(), pool.name));
        }
    }
    for (scope, name) in pools {
        athena_core_control_service::store::compute_pools::resolve_compute_pool_by_ref(
            store.pool(),
            lab_id,
            &scope,
            &name,
            principal_user_id,
        )
        .await
        .map_err(|error| match error {
            StoreError::Validation(_) | StoreError::NotFound { .. } => {
                RunLaunchCompileError::invalid(error.to_string())
            }
            _ => RunLaunchCompileError::internal(error.to_string()),
        })?;
    }
    let launch_snapshot = &mut payload.launch_snapshot;
    let normalized_gates = launch_snapshot.remove("gates").ok_or_else(|| {
        RunLaunchCompileError::internal("compiler payload is missing normalized Run Profile gates")
    })?;
    let mut document = profile.document.clone();
    document["gate_policy"]["gates"] = normalized_gates;
    project_run_profile_wake_modes(&mut document, &profile.wake_targets)
        .map_err(RunLaunchCompileError::internal)?;
    launch_snapshot.insert("run_profile".to_string(), document);
    launch_snapshot.insert(
        "run_profile_selection".to_string(),
        json!(profile.selection_mode.as_str()),
    );
    let workflow = source.payload.workflow(workflow_key).ok_or_else(|| {
        RunLaunchCompileError::internal("compiled workflow is absent from its admitted source")
    })?;
    let resolve_code_ref = |node: &WorkflowNode| match &node.kind {
        WorkflowNodeKind::Call(call) => call
            .code_selector
            .as_ref()
            .and_then(|selector| cross_repo.get(&selector.lookup_key()))
            .map(|resolution| resolution.code_ref.clone()),
        WorkflowNodeKind::Branch(_) | WorkflowNodeKind::Map(_) | WorkflowNodeKind::Loop(_) => None,
    };
    let workflow_graph = workflow_graph_projection(
        &workflow.spec,
        Some(&code_ref),
        &resolve_code_ref,
        &crate::discovery::browser_value_projection,
    )
    .map_err(|error| {
        tracing::error!(%error, "admitted workflow failed browser graph projection");
        RunLaunchCompileError::internal("compiled workflow graph projection failed")
    })?;
    payload.workflow_graph = Some(workflow_graph);
    Ok(CompiledPayload {
        payload,
        input_lineage,
    })
}

#[derive(Debug, Default, PartialEq)]
struct LaunchInputs {
    values: Vec<ObjectField>,
    input_lineage: Vec<RunInputLineageCreate>,
}

impl LaunchInputs {
    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

async fn launch_inputs(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    inputs: &BTreeMap<String, RuntimeInput>,
) -> Result<LaunchInputs, String> {
    let mut output_ids = BTreeSet::new();
    for value in inputs.values() {
        value.collect_execution_output_ids(&mut output_ids);
    }
    super::input_uploads::validate_input_upload_metadata(store, lab_id, inputs)
        .await
        .map_err(|error| error.failure.message)?;
    let outputs = load_run_input_output_values(store, lab_id, &output_ids)
        .await
        .map_err(|error| error.failure.message)?;
    launch_inputs_with_outputs(inputs, &outputs)
}

fn pointer_segment(value: &str) -> String {
    value.replace('~', "~0").replace('/', "~1")
}

fn launch_inputs_with_outputs(
    inputs: &BTreeMap<String, RuntimeInput>,
    outputs: &HashMap<Uuid, LogicalValue>,
) -> Result<LaunchInputs, String> {
    let mut resolved = LaunchInputs::default();
    for (name, value) in inputs {
        let value = resolve_launch_input(
            value,
            outputs,
            &format!("/{}", pointer_segment(name)),
            &mut resolved.input_lineage,
        )?;
        resolved.values.push(ObjectField {
            name: name.clone(),
            value,
        });
    }
    resolved
        .input_lineage
        .sort_by(|left, right| left.input_path.cmp(&right.input_path));
    Ok(resolved)
}

fn collect_new_value_lineage(
    value: &mut LogicalValue,
    path: &str,
    lineage: &mut Vec<RunInputLineageCreate>,
) -> Result<(), String> {
    match value {
        LogicalValue::ListRef(reference) => {
            lineage.push(RunInputLineageCreate {
                upload_id: None,
                input_path: path.to_owned(),
                source_execution_output_id: Some(reference.execution_output_id),
                artifact_id: None,
            });
        }
        LogicalValue::ArtifactRef(reference) => {
            let artifact_id =
                Uuid::parse_str(&reference.artifact_id).map_err(|error| error.to_string())?;
            lineage.push(RunInputLineageCreate {
                upload_id: None,
                input_path: path.to_string(),
                source_execution_output_id: None,
                artifact_id: Some(artifact_id),
            });
        }
        LogicalValue::List(items) => {
            for (index, value) in items.iter_mut().enumerate() {
                collect_new_value_lineage(value, &format!("{path}/{index}"), lineage)?;
            }
        }
        LogicalValue::Object(fields) => {
            for field in fields {
                collect_new_value_lineage(
                    &mut field.value,
                    &format!("{path}/{}", pointer_segment(&field.name)),
                    lineage,
                )?;
            }
        }
        LogicalValue::BlobRef(reference) => {
            let upload_id =
                Uuid::parse_str(&reference.blob_id).map_err(|error| error.to_string())?;
            lineage.push(RunInputLineageCreate {
                input_path: path.to_owned(),
                source_execution_output_id: None,
                artifact_id: None,
                upload_id: Some(upload_id),
            });
            reference.blob_id = format!("sha256:{}", reference.content_digest);
        }
        LogicalValue::InlineBytes(_) => {}
        LogicalValue::Encoded(encoded)
            if matches!(
                &encoded.body,
                athena_core_control::logical_value::EncodedValueBody::InlineBytes(_)
            ) => {}
        LogicalValue::Encoded(_) => {
            return Err(
                "blob-backed encoded Run inputs require an execution output reference".to_string(),
            )
        }
        _ => {}
    }
    Ok(())
}

fn resolve_launch_input(
    value: &RuntimeInput,
    outputs: &HashMap<Uuid, LogicalValue>,
    path: &str,
    lineage: &mut Vec<RunInputLineageCreate>,
) -> Result<LogicalValue, String> {
    match value {
        RuntimeInput::NewValue(value) => {
            let mut value = value.clone();
            collect_new_value_lineage(&mut value, path, lineage)?;
            Ok(value)
        }
        RuntimeInput::ExistingExecutionOutput(output_id) => {
            let output = outputs
                .get(output_id)
                .ok_or_else(|| format!("execution output '{output_id}' was not loaded"))?;
            lineage.push(RunInputLineageCreate {
                upload_id: None,
                input_path: path.to_string(),
                source_execution_output_id: Some(*output_id),
                artifact_id: None,
            });
            Ok(output.clone())
        }
        RuntimeInput::List(items) => items
            .iter()
            .enumerate()
            .map(|(index, value)| {
                resolve_launch_input(value, outputs, &format!("{path}/{index}"), lineage)
            })
            .collect::<Result<Vec<_>, _>>()
            .map(LogicalValue::List),
        RuntimeInput::Object(fields) => {
            let fields = fields
                .iter()
                .map(|(name, value)| {
                    Ok(ObjectField {
                        name: name.clone(),
                        value: resolve_launch_input(
                            value,
                            outputs,
                            &format!("{path}/{}", pointer_segment(name)),
                            lineage,
                        )?,
                    })
                })
                .collect::<Result<Vec<_>, String>>()?;
            LogicalValue::object(fields)
        }
    }
}

pub(crate) fn compiled_launch_gates(
    payload: &ExecutableWorkflow,
    private_targets: &[RunProfileWakeTarget],
) -> Result<Vec<PreparedRunGate>, RunLaunchCompileError> {
    let gates = payload
        .launch_snapshot
        .get("run_profile")
        .and_then(|profile| profile.pointer("/gate_policy/gates"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    gates
        .into_iter()
        .enumerate()
        .map(|(index, gate)| {
            let context = format!("Run Profile gate #{}", index + 1);
            let object = gate.as_object().ok_or_else(|| {
                RunLaunchCompileError::invalid(format!("{context} must be an object"))
            })?;
            let name = object
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    RunLaunchCompileError::invalid(format!("{context} name is required"))
                })?
                .to_string();
            let predicate = object.get("predicate").cloned().ok_or_else(|| {
                RunLaunchCompileError::invalid(format!(
                    "Run Profile gate '{name}' predicate is required"
                ))
            })?;
            let predicate =
                athena_core_control::GatePredicate::from_value(predicate).map_err(|message| {
                    RunLaunchCompileError::invalid(format!("Run Profile gate '{name}': {message}"))
                })?;
            let mut action_values = object
                .get("actions")
                .and_then(Value::as_array)
                .cloned()
                .ok_or_else(|| {
                    RunLaunchCompileError::invalid(format!(
                        "Run Profile gate '{name}' actions must be an array"
                    ))
                })?;
            for action in &mut action_values {
                if action.get("action").and_then(Value::as_str) != Some("wake") {
                    continue;
                }
                if let Some(params) = action
                    .get_mut("action_params")
                    .and_then(Value::as_object_mut)
                {
                    params.remove("agent_id");
                    params.remove("agent_mode");
                }
            }
            let actions =
                athena_core_control::normalize_gate_actions(&action_values).map_err(|error| {
                    RunLaunchCompileError::invalid(format!("Run Profile gate '{name}': {error}"))
                })?;
            let budget = match object.get("budget") {
                None => Some(1),
                Some(Value::Null) => None,
                Some(value) => Some(value.as_i64().ok_or_else(|| {
                    RunLaunchCompileError::invalid(format!(
                        "Run Profile gate '{name}' budget must be null or a non-negative integer"
                    ))
                })?),
            };
            let budget = athena_core_control::normalize_gate_budget(budget).map_err(|error| {
                RunLaunchCompileError::invalid(format!("Run Profile gate '{name}': {error}"))
            })?;
            let wake_targets = private_targets
                .iter()
                .filter(|target| target.gate_index == index)
                .map(|target| {
                    let action = actions.get(target.action_index).ok_or_else(|| {
                        RunLaunchCompileError::internal(format!(
                            "private wake target references missing action {} on gate '{name}'",
                            target.action_index
                        ))
                    })?;
                    if action.kind() != athena_core_control::GateActionKind::Wake {
                        return Err(RunLaunchCompileError::internal(format!(
                            "private wake target references non-wake action {} on gate '{name}'",
                            target.action_index
                        )));
                    }
                    Ok(PreparedRunWakeTarget {
                        action_index: target.action_index,
                        mode: match target.mode {
                            RunProfileWakeTargetMode::Exact => GateWakeTargetMode::Exact,
                            RunProfileWakeTargetMode::NewOnce => GateWakeTargetMode::NewOnce,
                            RunProfileWakeTargetMode::NewEach => GateWakeTargetMode::NewEach,
                        },
                        transcript_id: target.transcript_id,
                        model_route_id: target.model_route_id,
                    })
                })
                .collect::<Result<Vec<_>, RunLaunchCompileError>>()?;
            Ok(PreparedRunGate {
                name,
                description: object
                    .get("description")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_string),
                predicate,
                actions,
                budget,
                input_schema: object
                    .get("input_schema")
                    .filter(|value| !value.is_null())
                    .cloned(),
                wake_targets,
            })
        })
        .collect()
}

pub(crate) mod preparation;
#[cfg(test)]
mod tests;

/// Both direct Session tools and the SDK launch under the Agent's live
/// grant. The resulting Run carries a role ceiling and no family relationship.
pub(crate) async fn managed_launch_authority(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    session_id: Uuid,
    agent_id: Uuid,
    user_id: Uuid,
) -> Result<LaunchAuthority, ApplicationError> {
    let grant = store
        .authorize_agent_action(lab_id, agent_id, athena_core_control::LabAction::CreateRuns)
        .await
        .map_err(ApplicationError::known_from_store_error)?;
    if (grant.session_id, grant.user_id) != (session_id, user_id) {
        return Err(ApplicationError::known_forbidden(
            "Agent identity does not match its Session",
        ));
    }
    let ceiling = grant.named_role().ok_or_else(|| {
        ApplicationError::known_forbidden(
            "Run authority cannot represent this intersection of Agent roles",
        )
    })?;
    Ok(LaunchAuthority {
        lab_id,
        principal_user_id: grant.user_id,
        principal_credential_id: grant.credential_id,
        authority: athena_core_control::AgentAuthority::LabRole {
            role: ceiling.role_ref(),
        },
        action_match: None,
        mcp_repl: None,
        managed_agent_id: Some(agent_id),
    })
}

pub(crate) async fn launch_authority(
    store: &PgCoreControlStore,
    caller: &RunCaller,
    requested_lab_id: Option<Uuid>,
) -> Result<LaunchAuthority, ApplicationError> {
    match caller {
        RunCaller::Human { user_id }
        | RunCaller::McpRepl(
            athena_core_control_service::store::session_api_authority::McpReplScope {
                user_id, ..
            },
        ) => {
            let requested_lab_id = match caller {
                RunCaller::McpRepl(scope) => Some(requested_lab_id.unwrap_or(scope.lab_id)),
                _ => requested_lab_id,
            };
            let lab_id = requested_lab_id.ok_or_else(|| {
                ApplicationError::known_invalid(
                    "required",
                    "lab_id",
                    "lab_id is required for user-scoped launch",
                )
            })?;
            caller.require_lab(lab_id)?;
            athena_core_control_service::store::lab_access::require_lab_access(
                store.pool(),
                store.authorization(),
                lab_id,
                *user_id,
                athena_core_control::LabAction::CreateRuns,
            )
            .await
            .map_err(ApplicationError::known_from_store_error)?;
            Ok(LaunchAuthority {
                lab_id,
                principal_user_id: *user_id,
                principal_credential_id: None,
                authority: athena_core_control::AgentAuthority::Owner,
                action_match: None,
                mcp_repl: match caller {
                    RunCaller::McpRepl(scope) => Some(scope.clone()),
                    _ => None,
                },
                managed_agent_id: None,
            })
        }
        RunCaller::ApiCredential(cred) => {
            let lab_id = requested_lab_id.or(cred.lab_id).ok_or_else(|| {
                ApplicationError::known_invalid(
                    "required",
                    "lab_id",
                    "lab_id is required for API key launch",
                )
            })?;
            let mut conn = store.pool().acquire().await.map_err(|error| {
                ApplicationError::known_unavailable("db_unavailable", error.to_string())
            })?;
            let effective =
                athena_core_control_service::store::rbac::resolve_credential_effective_lab_role_tx(
                    &mut conn, lab_id, cred,
                )
                .await
                .map_err(ApplicationError::known_from_store_error)?;
            let principal_ref = match cred.kind {
                athena_core_control::ApiCredentialKind::LabApiKey => {
                    athena_core_control::PrincipalRef::LabCredential(cred.id)
                }
                athena_core_control::ApiCredentialKind::TeamApiKey => {
                    athena_core_control::PrincipalRef::TeamCredential(cred.id)
                }
                athena_core_control::ApiCredentialKind::LabMcp => {
                    return Err(ApplicationError::known_forbidden(
                        "MCP tokens cannot call this API",
                    ));
                }
            };
            athena_core_control_service::store::authorization::authorize_lab_principal_action(
                &mut conn,
                store.authorization(),
                principal_ref,
                lab_id,
                cred.team_id,
                &effective,
                athena_core_control::LabAction::CreateRuns,
            )
            .await
            .map_err(ApplicationError::known_from_store_error)?;
            Ok(LaunchAuthority {
                lab_id,
                principal_user_id: cred.created_by_user_id,
                principal_credential_id: Some(cred.id),
                authority: athena_core_control::AgentAuthority::LabRole {
                    role: effective.role_ref(),
                },
                action_match: None,
                mcp_repl: None,
                managed_agent_id: None,
            })
        }
        RunCaller::ManagedAgent(agent) => {
            if requested_lab_id.is_some_and(|lab_id| lab_id != agent.lab_id) {
                return Err(ApplicationError::known_forbidden(
                    "Managed agent cannot access a different lab",
                ));
            }
            managed_launch_authority(
                store,
                agent.lab_id,
                agent.session_id,
                agent.agent_id,
                agent.owner_user_id,
            )
            .await
        }
        RunCaller::Action { action_match } => {
            if requested_lab_id.is_some() {
                return Err(ApplicationError::known_invalid(
                    "action_lab_is_derived",
                    "lab_id",
                    "action-scoped launch must omit lab_id",
                ));
            }
            let outcome = store
                .match_action_attempt(action_match.clone())
                .await
                .map_err(ApplicationError::known_from_store_error)?;
            let attempt = outcome.attempt.ok_or_else(|| {
                ApplicationError::known_forbidden("Action attempt capability is no longer current")
            })?;
            let row = sqlx::query!(
                r#"
                    SELECT lab_id,
                           principal_user_id AS "principal_user_id?",
                           principal_credential_id,
                           authority_kind,
                           authority_role,
                           authority_custom_role_id
                    FROM runs
                    WHERE id = $1
                    "#,
                attempt.run_id,
            )
            .fetch_optional(store.pool())
            .await
            .map_err(StoreError::from)
            .map_err(ApplicationError::known_from_store_error)?
            .ok_or_else(|| ApplicationError::known_not_found("Run", attempt.run_id))?;
            let principal_user_id = row.principal_user_id.ok_or_else(|| {
                ApplicationError::known_forbidden(
                    "Parent Run no longer has an active launch principal",
                )
            })?;
            let run_authority = athena_core_control::AgentAuthority::from_stored(
                &row.authority_kind,
                row.authority_role.as_deref(),
                row.authority_custom_role_id,
            )
            .map_err(|_| ApplicationError::known_internal("Parent Run has invalid authority"))?;
            let mut conn = store.pool().acquire().await.map_err(|error| {
                ApplicationError::known_unavailable("db_unavailable", error.to_string())
            })?;
            athena_core_control_service::store::authorization::authorize_run_authority_action_tx(
                &mut conn,
                row.lab_id,
                run_authority,
                athena_core_control::LabAction::CreateRuns,
            )
            .await
            .map_err(ApplicationError::known_from_store_error)?;
            Ok(LaunchAuthority {
                lab_id: row.lab_id,
                principal_user_id,
                principal_credential_id: row.principal_credential_id,
                authority: run_authority,
                action_match: Some(action_match.clone()),
                mcp_repl: None,
                managed_agent_id: None,
            })
        }
    }
}

fn validate_request(request: &LaunchRunRequest) -> Result<(), ApplicationError> {
    let invalid = |message| ApplicationError::known_invalid("invalid_launch", "launch", message);
    crate::execution_value_budget::validate(request.inputs.values()).map_err(invalid)?;
    athena_core_control::workflow_model::validate_discovery_key(
        &request.workflow_key,
        "workflow_key",
    )
    .map_err(invalid)?;
    if request.requested_lab_id == Some(Uuid::nil()) {
        return Err(invalid("lab_id must not be the nil UUID".to_string()));
    }
    let canonical_text =
        |value: &str| !value.is_empty() && value.trim() == value && !value.contains('\0');
    match &request.source {
        RequestedRunSource::PublishedBranch {
            repo_url,
            branch_name,
        } if !canonical_text(repo_url) || !canonical_text(branch_name) => {
            return Err(invalid(
                "published branch source must have non-empty normalized fields".to_string(),
            ))
        }
        RequestedRunSource::PublishedCommit {
            repo_url,
            commit_sha,
        } if !canonical_text(repo_url) || !canonical_text(commit_sha) => {
            return Err(invalid(
                "published commit source must have non-empty normalized fields".to_string(),
            ))
        }
        _ => {}
    }
    if let RequestedRunSource::Attachment {
        source_id,
        selection_version,
    } = &request.source
    {
        if source_id
            .strip_prefix("attachment:")
            .and_then(|id| Uuid::parse_str(id).ok())
            .is_none()
        {
            return Err(invalid(
                "source_id must be attachment:<attachment_id>".to_string(),
            ));
        }
        if selection_version.is_some_and(|version| version == 0 || i32::try_from(version).is_err())
        {
            return Err(invalid(
                "attachment selection_version must be a positive i32".to_string(),
            ));
        }
    }
    Ok(())
}
