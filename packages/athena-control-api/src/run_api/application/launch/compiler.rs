//! Transport-neutral compiler for one immutable Run launch.
//!
//! Browser REST and public Protobuf adapters authorize and decode their own
//! requests, then enter this owner. The compiler returns native launch facts
//! and native errors; neither adapter calls or reparses the other.

use athena_core_control::workflow_model::executable::ExecutableWorkflow;
use athena_core_control_service::store::{
    lab_access::lab_team_id, PreparedRunAdmission, PreparedRunGate, RunWakeTranscriptSeed,
    StoreError,
};
use uuid::Uuid;

use crate::run_api::launch::preparation::{
    launch_context_for_run, validate_profile_wake_context, wake_transcript_seed_for_run_admission,
};
use crate::run_api::launch::readiness::{ReadinessIssue, RequireRunnableError};
use crate::run_api::launch::source_resolution::{resolve_source, runnable_cross_repo_resolutions};
use crate::run_api::launch::{
    compiled_launch_gates, compiled_payload, require_source_create_allowed, RunLaunchServices,
    SourceResolutionIntent,
};
use crate::run_api::{ApplicationError, LaunchRunRequest};

#[derive(Debug)]
pub(crate) struct RunLaunchCompileError {
    pub application: ApplicationError,
    pub readiness_issues: Vec<ReadinessIssue>,
}

impl RunLaunchCompileError {
    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        Self::from_application(ApplicationError::known_invalid(
            "invalid_launch",
            "launch",
            message,
        ))
    }

    pub(crate) fn unprocessable(message: impl Into<String>) -> Self {
        Self::invalid(message)
    }

    pub(crate) fn conflict(message: impl Into<String>) -> Self {
        Self::from_application(ApplicationError::known_conflict("launch_conflict", message))
    }

    pub(crate) fn internal(message: impl Into<String>) -> Self {
        Self::from_application(ApplicationError::known_internal(message))
    }

    pub(crate) fn readiness(message: impl Into<String>, issues: Vec<ReadinessIssue>) -> Self {
        Self {
            application: ApplicationError::known_failed_precondition("run_not_ready", message),
            readiness_issues: issues,
        }
    }

    pub(crate) fn from_application(application: ApplicationError) -> Self {
        Self {
            application,
            readiness_issues: Vec::new(),
        }
    }

    pub(crate) fn into_application_error(self) -> ApplicationError {
        self.application
            .with_readiness_issues(self.readiness_issues)
    }
}

impl From<RunLaunchCompileError> for ApplicationError {
    fn from(error: RunLaunchCompileError) -> Self {
        error.into_application_error()
    }
}

impl From<StoreError> for RunLaunchCompileError {
    fn from(error: StoreError) -> Self {
        Self::from_application(ApplicationError::known_from_store_error(error))
    }
}

impl From<RequireRunnableError> for RunLaunchCompileError {
    fn from(error: RequireRunnableError) -> Self {
        match error {
            RequireRunnableError::Store(error) => Self::from(error),
            RequireRunnableError::Blocked(issues) => {
                Self::readiness("Run is not ready to start", issues)
            }
        }
    }
}

impl From<crate::discovery::AttachmentDiscoveryError> for RunLaunchCompileError {
    fn from(error: crate::discovery::AttachmentDiscoveryError) -> Self {
        Self::from_application(error.application)
    }
}

pub(crate) struct CompiledRunLaunch {
    pub launch_source: athena_core_control::RunLaunchSource,
    pub root_selection_fence: Option<athena_core_control::RunAttachmentSelectionFence>,
    pub workflow_key: String,
    pub launch_session_id: Option<Uuid>,
    pub launch_transcript_id: Option<Uuid>,
    pub admission: PreparedRunAdmission,
    pub compiled_plan: ExecutableWorkflow,
    pub input_lineage: Vec<athena_core_control_service::store::RunInputLineageCreate>,
    pub gates: Vec<PreparedRunGate>,
    pub wake_transcript_seed: Option<RunWakeTranscriptSeed>,
    pub initial_attempts: Vec<athena_core_control_service::store::InitialAttemptSpec>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunLaunchAdmissionMode {
    /// Compile and persist a Created Run; explicit Start owns readiness.
    CreateOnly,
    /// Compile for an operation that immediately launches execution.
    Start,
}

/// Validate an explicit attachment `selection_version` against the resolved
/// root attachment fence. Shared by both direct `compile_run_launch` and
/// `prepare_and_start_launch`.
pub(crate) fn validate_expected_selection_version(
    request: &LaunchRunRequest,
    source: &crate::run_api::launch::ResolvedSource,
) -> Result<(), RunLaunchCompileError> {
    if let super::RequestedRunSource::Attachment {
        selection_version: Some(expected),
        ..
    } = &request.source
    {
        let expected = *expected;
        let expected = i32::try_from(expected).map_err(|_| {
            RunLaunchCompileError::invalid("attachment selection_version must fit a positive i32")
        })?;
        let actual = source
            .root_selection_fence
            .as_ref()
            .ok_or_else(|| {
                RunLaunchCompileError::invalid(
                    "selection_version is only valid for an attachment source",
                )
            })?
            .selection_version;
        if expected <= 0 || expected != actual {
            return Err(RunLaunchCompileError::conflict(
                "Attachment selection changed before Run launch",
            ));
        }
    }
    Ok(())
}

/// Compile one already-authorized, immutable launch. An expected attachment
/// selection version adds the public Proto request fence; browser attachment
/// launches are already fenced by their canonical source selector.
pub(crate) async fn compile_run_launch(
    state: &RunLaunchServices,
    lab_id: Uuid,
    principal_user_id: Uuid,
    caller_managed_agent_id: Option<Uuid>,
    request: &LaunchRunRequest,
    admission_mode: RunLaunchAdmissionMode,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<CompiledRunLaunch, RunLaunchCompileError> {
    let source = resolve_source(
        state,
        lab_id,
        principal_user_id,
        request,
        SourceResolutionIntent::Final,
        cancellation,
    )
    .await?;
    require_source_create_allowed(
        &source.pinning,
        "Run creation is not allowed for this source",
    )?;
    validate_expected_selection_version(request, &source)?;

    let workflow_key = &request.workflow_key;
    let launch_context =
        launch_context_for_run(state, lab_id, &source, request, principal_user_id).await?;
    let mut profile = crate::run_api::launch::profiles::resolve_run_profile(
        &state.store,
        lab_id,
        &request.profile,
        launch_context.session_id,
        launch_context.transcript_id,
        &source.payload,
        &workflow_key,
    )
    .await
    .map_err(RunLaunchCompileError::invalid)?;
    validate_profile_wake_context(
        state,
        lab_id,
        principal_user_id,
        caller_managed_agent_id,
        launch_context,
        &profile,
    )
    .await?;
    let cross_repo = runnable_cross_repo_resolutions(state, lab_id, &source, &workflow_key).await?;
    let compiled = compiled_payload(
        &state.store,
        lab_id,
        principal_user_id,
        &source,
        &request.inputs,
        &workflow_key,
        &cross_repo,
        &profile,
    )
    .await?;
    let compiled_plan = compiled.payload;
    if admission_mode == RunLaunchAdmissionMode::Start {
        crate::run_api::launch::readiness::require_runnable(&state.store, lab_id, &compiled_plan)
            .await?;
    }
    let initial_attempts = crate::run_engine::initial_attempt_specs_from_payload(&compiled_plan)
        .map_err(RunLaunchCompileError::unprocessable)?;
    let team_id = lab_team_id(state.store.pool(), lab_id).await?;
    let limits = crate::edition::resolve_run_creation_limits(
        state.store.pool(),
        &state.edition,
        Some(team_id),
    )
    .await
    .map_err(RunLaunchCompileError::from)?;
    let wake_transcript_seed =
        wake_transcript_seed_for_run_admission(state, Some(team_id), launch_context, &mut profile)
            .await?;
    let gates = compiled_launch_gates(&compiled_plan, &profile.wake_targets)?;

    Ok(CompiledRunLaunch {
        launch_source: source.launch_source,
        root_selection_fence: source.root_selection_fence,
        workflow_key: workflow_key.clone(),
        launch_session_id: launch_context.session_id,
        launch_transcript_id: launch_context.transcript_id,
        admission: PreparedRunAdmission {
            max_concurrent_runs_for_team: limits.max_concurrent_runs,
            storage_policy: limits.storage_policy,
        },
        compiled_plan,
        input_lineage: compiled.input_lineage,
        gates,
        wake_transcript_seed,
        initial_attempts,
    })
}
