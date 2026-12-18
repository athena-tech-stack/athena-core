use crate::ApplicationError;
use athena_core_control::workflow_model::executable::ExecutableWorkflow;

use super::*;

use crate::run_api::{unresolved_launch_error, unresolved_launch_store_error};
use crate::tool_application::require_not_cancelled;

#[cfg(test)]
#[path = "preparation/preparation_failure_tests.rs"]
mod preparation_failure_tests;

#[path = "preparation/preparation_lease.rs"]
mod preparation_lease;
use preparation_lease::*;

#[path = "preparation/lifecycle.rs"]
mod lifecycle;
pub(crate) use lifecycle::ensure_prepared_run_started;

#[path = "preparation/preparing_snapshot.rs"]
mod preparing_snapshot;
use preparing_snapshot::*;

#[path = "preparation/launch_context.rs"]
mod launch_context;
pub(crate) use launch_context::{
    launch_context_for_run, validate_profile_wake_context, wake_transcript_seed_for_run_admission,
    RunLaunchContext,
};

#[cfg(test)]
mod admission_seed_tests {
    use super::*;

    fn test_state(pool: sqlx::PgPool) -> RunLaunchServices {
        RunLaunchServices {
            store: PgCoreControlStore::new(pool),
            runtime: RuntimePlaneState::default(),
            edition: crate::edition::core_edition(),
            credential_cipher: None,
            inference: Arc::default(),
            response_waiters: crate::endpoint_transport::new_response_waiters(),
            attachment_claim_lease_ttl_seconds: 60,
            expansion_safety: crate::config::ExpansionSafetyLimits::default(),
        }
    }

    fn lazy_target(
        gate_index: usize,
        model_selector: Option<athena_core_control::WakeModelSelector>,
    ) -> RunProfileWakeTarget {
        RunProfileWakeTarget {
            gate_index,
            action_index: 0,
            mode: crate::run_api::launch::profiles::RunProfileWakeTargetMode::NewOnce,
            transcript_id: None,
            model_selector,
            authority: None,
            model_route_id: None,
        }
    }

    fn profile(wake_targets: Vec<RunProfileWakeTarget>) -> ResolvedRunProfile {
        ResolvedRunProfile {
            document: serde_json::json!({}),
            selection_mode: crate::run_api::launch::profiles::RunProfileSelectionMode::Inline,
            wake_targets,
            config_overrides: None,
            launch_policy: None,
            warnings: Vec::new(),
        }
    }

    #[tokio::test]
    async fn initial_sessionless_wake_skips_model_selection_before_database_work() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://athena:athena@127.0.0.1:1/unreachable")
            .expect("lazy unreachable pool");
        let state = test_state(pool);
        let mut profile = profile(vec![lazy_target(0, None)]);

        let seed = wake_transcript_seed_for_run_admission(
            &state,
            None,
            RunLaunchContext {
                session_id: None,
                transcript_id: None,
            },
            &mut profile,
        )
        .await
        .expect("sessionless admission must return before model or database lookup");
        assert_eq!(seed, None);
    }

    #[tokio::test]
    async fn session_backed_admission_pins_default_and_per_gate_selected_routes() {
        let Ok(database_url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
            println!("skipped: ATHENA_TEST_DATABASE_URL not set");
            return;
        };
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(&database_url)
            .await
            .expect("connect lazy wake admission test database");
        let state = test_state(pool.clone());
        let team_id = Uuid::new_v4();
        let unique = Uuid::new_v4().simple().to_string();
        sqlx::query!(
            "INSERT INTO teams (id, name, slug) VALUES ($1, $2, $3)",
            team_id,
            format!("Wake admission {unique}"),
            format!("wake-admission-{unique}"),
        )
        .execute(&pool)
        .await
        .expect("seed lazy wake admission team");

        let model_a_id = Uuid::new_v4();
        let model_b_id = Uuid::new_v4();
        let unavailable_model_id = Uuid::new_v4();
        let model_a_key = format!("wake-model-a-{unique}");
        let model_b_key = format!("wake-model-b-{unique}");
        let unavailable_model_key = format!("wake-model-unavailable-{unique}");
        let model_a_bootstrap_key = format!("wake-model-a-{unique}");
        sqlx::query!(
            "INSERT INTO models \
                 (id, scope, team_id, model_key, name, label, provenance, \
                  context_window_tokens, auto_compact_input_tokens, is_active, sort_order, \
                  bootstrap_key) \
             VALUES ($1, 'installation', NULL, $5, $5, $5, 'test', \
                     100000, 90000, true, 0, $8), \
                    ($2, 'team', $4, $6, $6, $6, 'test', \
                     100000, 90000, true, 1, NULL), \
                    ($3, 'team', $4, $7, $7, $7, 'test', \
                     100000, 90000, true, 2, NULL)",
            model_a_id,
            model_b_id,
            unavailable_model_id,
            team_id,
            &model_a_key,
            &model_b_key,
            &unavailable_model_key,
            &model_a_bootstrap_key,
        )
        .execute(&pool)
        .await
        .expect("seed lazy wake admission models");

        let connection_a_id = Uuid::new_v4();
        let connection_b_id = Uuid::new_v4();
        let unavailable_connection_id = Uuid::new_v4();
        let connection_a_name = format!("Wake A {unique}");
        let connection_b_name = format!("Wake B {unique}");
        let unavailable_connection_name = format!("Wake unavailable {unique}");
        let missing_secret = format!("ATHENA_WAKE_TEST_{}", unique.to_uppercase());
        let connection_a_bootstrap_key = format!("wake-connection-a-{unique}");
        sqlx::query!(
            "INSERT INTO inference_connections \
                 (id, scope, team_id, name, endpoint_url, auth_mode, auth_header_name, \
                  secret_source, secret_env_var, is_active, bootstrap_key) \
             VALUES ($1, 'installation', NULL, $5, 'https://inference.test/v1', 'none', NULL, \
                     'none', NULL, true, $9), \
                    ($2, 'team', $4, $6, 'https://inference.test/v1', 'none', NULL, \
                     'none', NULL, true, NULL), \
                    ($3, 'team', $4, $7, 'https://inference.test/v1', 'api_key_header', \
                     'x-api-key', 'environment', $8, true, NULL)",
            connection_a_id,
            connection_b_id,
            unavailable_connection_id,
            team_id,
            &connection_a_name,
            &connection_b_name,
            &unavailable_connection_name,
            &missing_secret,
            &connection_a_bootstrap_key,
        )
        .execute(&pool)
        .await
        .expect("seed lazy wake admission connections");

        let route_a_id = Uuid::new_v4();
        let route_b_id = Uuid::new_v4();
        let unavailable_route_id = Uuid::new_v4();
        let route_a_bootstrap_key = format!("wake-route-a-{unique}");
        sqlx::query!(
            "INSERT INTO model_routes \
                 (id, model_id, inference_connection_id, adapter, is_active, \
                  sort_order, bootstrap_key) \
             VALUES ($1, $4, $7, 'openai_responses', true, -1000000, $10), \
                    ($2, $5, $8, 'openai_responses', true, -999999, NULL), \
                    ($3, $6, $9, 'openai_responses', true, -999998, NULL)",
            route_a_id,
            route_b_id,
            unavailable_route_id,
            model_a_id,
            model_b_id,
            unavailable_model_id,
            connection_a_id,
            connection_b_id,
            unavailable_connection_id,
            &route_a_bootstrap_key,
        )
        .execute(&pool)
        .await
        .expect("seed lazy wake admission routes");
        sqlx::query!(
            "INSERT INTO model_route_pricing \
                 (id, model_route_id, input_rate_per_m, output_rate_per_m, \
                  cache_read_rate_per_m, cache_write_rate_per_m) \
             VALUES ($1, $2, 1, 1, 0, 0)",
            Uuid::new_v4(),
            route_a_id,
        )
        .execute(&pool)
        .await
        .expect("seed installation route pricing");

        let expected_default_route_id =
            match crate::turn_driver::model_access::select_constructible_session_model(
                &pool,
                None,
                &Default::default(),
                team_id,
            )
            .await
            .expect("select canonical default route")
            {
                crate::turn_driver::model_access::ConstructibleSessionModelScan::Selected(
                    selection,
                ) => selection.model_route_id,
                other => panic!("expected one constructible default route, got {other:?}"),
            };
        let selector =
            |model_key: &str, connection: Option<&str>| athena_core_control::WakeModelSelector {
                model_key: model_key.to_string(),
                connection: connection.map(str::to_string),
            };
        let mut selected_profile = profile(vec![
            lazy_target(0, None),
            lazy_target(1, Some(selector(&model_a_key, None))),
            lazy_target(2, Some(selector(&model_b_key, Some(&connection_b_name)))),
        ]);
        let seed = wake_transcript_seed_for_run_admission(
            &state,
            Some(team_id),
            RunLaunchContext {
                session_id: Some(Uuid::new_v4()),
                transcript_id: None,
            },
            &mut selected_profile,
        )
        .await
        .expect("admit session-backed lazy wake targets")
        .expect("session-backed lazy wakes retain construction context");
        assert_eq!(seed.controller, None);
        assert_eq!(
            selected_profile
                .wake_targets
                .iter()
                .map(|target| target.model_route_id)
                .collect::<Vec<_>>(),
            vec![
                Some(expected_default_route_id),
                Some(route_a_id),
                Some(route_b_id),
            ],
        );

        let mut unavailable_profile = profile(vec![lazy_target(
            0,
            Some(selector(
                &unavailable_model_key,
                Some(&unavailable_connection_name),
            )),
        )]);
        let error = wake_transcript_seed_for_run_admission(
            &state,
            Some(team_id),
            RunLaunchContext {
                session_id: Some(Uuid::new_v4()),
                transcript_id: None,
            },
            &mut unavailable_profile,
        )
        .await
        .expect_err("unconfigured selected route must reject Run admission");
        assert_eq!(
            error.application.failure.kind,
            athena_core_control::FailureKind::InvalidArgument,
        );
        assert_eq!(
            error.application.failure.message,
            format!(
                "Model {unavailable_model_key:?} is not configured for lazy wake transcript creation."
            ),
        );
        assert_eq!(unavailable_profile.wake_targets[0].model_route_id, None);

        let mut configured_state = state.clone();
        configured_state.inference = Arc::new(
            std::collections::HashMap::from([(missing_secret, "test-credential".to_string())])
                .into(),
        );
        let mut configured_profile = profile(vec![lazy_target(
            0,
            Some(selector(
                &unavailable_model_key,
                Some(&unavailable_connection_name),
            )),
        )]);
        wake_transcript_seed_for_run_admission(
            &configured_state,
            Some(team_id),
            RunLaunchContext {
                session_id: Some(Uuid::new_v4()),
                transcript_id: None,
            },
            &mut configured_profile,
        )
        .await
        .expect("configured environment credential admits the exact lazy wake route");
        assert_eq!(
            configured_profile.wake_targets[0].model_route_id,
            Some(unavailable_route_id),
        );
    }
}

pub(crate) async fn preview_launch(
    state: &RunLaunchServices,
    authority: &LaunchAuthority,
    request: &LaunchRunRequest,
    cancellation: &CancellationToken,
) -> Result<RunLaunchPreview, ApplicationError> {
    validate_request(request)?;
    let (lab_id, user_id) = (authority.lab_id, authority.principal_user_id);
    let inputs = &request.inputs;
    let profile_selection = &request.profile;
    let source = resolve_source(
        &state,
        lab_id,
        user_id,
        request,
        SourceResolutionIntent::Preview,
        cancellation,
    )
    .await?;
    let launch_context = launch_context_for_run(state, lab_id, &source, request, user_id).await?;
    let workflow_key = &request.workflow_key;
    let mut profile = resolve_run_profile(
        &state.store,
        lab_id,
        profile_selection,
        launch_context.session_id,
        launch_context.transcript_id,
        &source.payload,
        &workflow_key,
    )
    .await
    .map_err(|message| {
        ApplicationError::known(
            athena_core_control::FailureKind::InvalidArgument,
            "invalid_launch",
            message,
        )
    })?;
    validate_profile_wake_context(
        state,
        lab_id,
        user_id,
        authority.managed_agent_id,
        launch_context,
        &profile,
    )
    .await?;
    let team_id =
        athena_core_control_service::store::lab_access::lab_team_id(state.store.pool(), lab_id)
            .await
            .map_err(store_error)?;
    wake_transcript_seed_for_run_admission(state, Some(team_id), launch_context, &mut profile)
        .await?;
    let cross_repo = cross_repo_resolutions(&state, lab_id, &source, &workflow_key).await?;
    let payload = compiled_payload(
        &state.store,
        lab_id,
        user_id,
        &source,
        &inputs,
        &workflow_key,
        &cross_repo,
        &profile,
    )
    .await?
    .payload;
    let issues = readiness::collect_readiness_issues(&state.store, lab_id, &payload)
        .await
        .map_err(store_error)?;
    Ok(RunLaunchPreview {
        source,
        payload,
        issues,
        warnings: profile.warnings,
    })
}

pub(crate) struct RunLaunchPreview {
    pub(crate) source: ResolvedSource,
    pub(crate) payload: ExecutableWorkflow,
    pub(crate) issues: Vec<readiness::ReadinessIssue>,
    pub(crate) warnings: Vec<String>,
}

pub(super) async fn persist_created_run(
    state: &RunLaunchServices,
    authority: &LaunchAuthority,
    team_id: Option<Uuid>,
    source: &ResolvedSource,
    request: &LaunchRunRequest,
    workflow_key: &str,
    payload: ExecutableWorkflow,
    profile: &ResolvedRunProfile,
    launch_command: PreparedRunLaunchCommand,
) -> Result<Uuid, ApplicationError> {
    let (lab_id, user_id) = (authority.lab_id, authority.principal_user_id);
    // Keep this defense-in-depth even though ordinary create admission now
    // happens immediately after source resolution.
    require_source_create_allowed(
        &source.pinning,
        "Run creation is not allowed for this source",
    )?;
    let limits =
        crate::edition::resolve_run_creation_limits(state.store.pool(), &state.edition, team_id)
            .await
            .map_err(ApplicationError::known_from_store_error)?;
    let launch_context = launch_context_for_run(state, lab_id, source, request, user_id).await?;
    let mut profile = profile.clone();
    let wake_transcript_seed =
        wake_transcript_seed_for_run_admission(state, team_id, launch_context, &mut profile)
            .await?;
    let wake_authorities =
        crate::run_api::launch::profiles::lazy_wake_authorities(&profile.wake_targets);
    state
        .store
        .validate_wake_authorities(
            lab_id,
            user_id,
            authority.authority,
            authority.principal_credential_id,
            &wake_authorities,
        )
        .await
        .map_err(ApplicationError::known_from_store_error)?;
    let gates = compiled_launch_gates(&payload, &profile.wake_targets)?;
    // Initial attempts are part of the atomic run-creation invariant: every
    // executable node gets the pending attempt row consumed by the run-engine
    // tick plan. Build the specs before persistence so invalid input cannot
    // leave a partial run.
    let initial_attempts = crate::run_engine::initial_attempt_specs_from_payload(&payload)
        .map_err(|message| {
            ApplicationError::known(
                athena_core_control::FailureKind::InvalidArgument,
                "invalid_launch",
                message,
            )
        })?;
    let request_id = format!("browser:create:{}", Uuid::new_v4());
    let outcome =
        crate::run_api::RunMutationApplication::new(state.store.clone(), state.runtime.clone())
            .create_prepared_run(
                &request_id,
                PreparedRunCreate {
                    lab_id,
                    experiment_id: None,
                    principal_user_id: user_id,
                    principal_credential_id: authority.principal_credential_id,
                    authority: authority.authority,
                    launch_source: source.launch_source.clone(),
                    root_selection_fence: source.root_selection_fence,
                    name: request.name.clone(),
                    workflow_key: workflow_key.to_string(),
                    launch_session_id: launch_context.session_id,
                    launch_transcript_id: launch_context.transcript_id,
                    wake_transcript_seed,
                    admission: PreparedRunAdmission {
                        max_concurrent_runs_for_team: limits.max_concurrent_runs,
                        storage_policy: limits.storage_policy,
                    },
                    compiled_plan: payload,
                    gates,
                    initial_attempts,
                    launch_command: Some(launch_command),
                },
            )
            .await?;
    Ok(outcome.run_id)
}

async fn preflight_launch(
    state: &RunLaunchServices,
    lab_id: Uuid,
    user_id: Uuid,
    command: &PreparedRunLaunchCommand,
) -> Result<Option<PreparedRunLaunchReplay>, ApplicationError> {
    state
        .store
        .preflight_prepared_run_launch(PreparedRunLaunchIdentity {
            lab_id,
            principal_user_id: user_id,
            idempotency_key: command.idempotency_key.clone(),
            request_digest: command.request_digest.clone(),
            action_match: command.action_match.clone(),
            mcp_repl: command.mcp_repl.clone(),
        })
        .await
        .map_err(crate::run_api::launch_admission_error)
}

async fn fail_preparing_run_and_publish(
    state: &RunLaunchServices,
    claim: RunPreparationClaim,
    failure: athena_core_control::Failure,
) -> Result<bool, ApplicationError> {
    use athena_core_control::lifecycle::RunStatus;
    use athena_core_control_service::store::RunLiveNotification;

    let run_id = claim.run_id;
    let request_id = format!("browser:prepare-failed:{run_id}");
    let first = state
        .store
        .fail_owned_preparing_run(&request_id, claim, failure.clone())
        .await;
    let (outcome, recovered) = match first {
        Ok(outcome) => (Some(outcome), false),
        Err(error)
            if error.conflict_kind()
                == Some(athena_core_control_service::store::StoreConflictKind::RunPreparationLeaseLost) =>
        {
            return Ok(false);
        }
        Err(_) => match state
            .store
            .fail_owned_preparing_run(&request_id, claim, failure)
            .await
        {
            Ok(outcome) => (Some(outcome), true),
            Err(error)
                if error.conflict_kind()
                    == Some(athena_core_control_service::store::StoreConflictKind::RunPreparationLeaseLost) =>
            {
                return Ok(false);
            }
            Err(error) => {
                let status = state
                    .store
                    .get_run_status(run_id)
                    .await
                    .map_err(unresolved_launch_store_error)?;
                match status {
                    RunStatus::Failed => (None, true),
                    // Never overwrite a finalization that may have committed.
                    RunStatus::Running => {
                        return Err(unresolved_launch_error(ApplicationError::known_conflict(
                            "conflict",
                            "Run preparation completed while failure recovery was resolving."
                                .to_string(),
                        )));
                    }
                    RunStatus::Preparing => return Err(unresolved_launch_store_error(error)),
                    other => {
                        let error = ApplicationError::known_conflict(
                            "conflict",
                            format!("Run preparation failure found terminal status {other:?}"),
                        );
                        return Err(if other == RunStatus::Killed {
                            error
                        } else {
                            unresolved_launch_error(error)
                        });
                    }
                }
            }
        },
    };

    if let Some(notification) = outcome.and_then(|outcome| outcome.notification) {
        crate::run_notifications::publish_run_notification(&state.runtime, Some(&notification));
        return Ok(true);
    }
    if recovered {
        // The committing call's response may have been lost. Rebuild exactly
        // the store-owned status projection before fanout. Failed preparing
        // runs intentionally have no compiled execution plan, so this must
        // not use the ordinary run-detail projection.
        let projection = athena_core_control_service::store::load_run_live_status_projection(
            state.store.pool(),
            run_id,
        )
        .await
        .map_err(unresolved_launch_store_error)?;
        let notification = RunLiveNotification::Status { run: projection };
        crate::run_notifications::publish_run_notification(&state.runtime, Some(&notification));
    }
    Ok(true)
}

async fn fail_interrupted_preparation(
    state: &RunLaunchServices,
    claim: RunPreparationClaim,
    publication: Option<&crate::session_attachments::PreparedAttachmentPublication>,
) -> Result<(), ApplicationError> {
    if let Some(publication) = publication {
        let application = crate::session_attachments::attachment_repo_application(
            state.store.clone(),
            state.runtime.clone(),
            state.response_waiters.clone(),
        );
        crate::session_attachments::abandon_prepared_attachment_publication(
            &application,
            publication,
        )
        .await;
    }
    let interruption = crate::tool_application::interrupted_error();
    let _ = fail_preparing_run_and_publish(state, claim, interruption.failure).await?;
    Ok(())
}

pub(crate) async fn create_launch(
    state: &RunLaunchServices,
    authority: &LaunchAuthority,
    request: &LaunchRunRequest,
    admission_mode: compiler::RunLaunchAdmissionMode,
    cancellation: &CancellationToken,
) -> Result<Uuid, ApplicationError> {
    validate_request(request)?;
    let (lab_id, user_id) = (authority.lab_id, authority.principal_user_id);
    let mut launch_command = super::identity::prepared_launch_command(request, authority, false)?;
    if let Some(replay) = preflight_launch(state, lab_id, user_id, &launch_command).await? {
        return Ok(replay.run_id);
    }
    let compiled = crate::run_api::launch::compiler::compile_run_launch(
        state,
        lab_id,
        user_id,
        authority.managed_agent_id,
        request,
        admission_mode,
        cancellation,
    )
    .await?;
    require_not_cancelled(cancellation)?;
    launch_command.input_lineage = compiled.input_lineage;
    let request_id = launch_command.idempotency_key.clone();
    let outcome =
        crate::run_api::RunMutationApplication::new(state.store.clone(), state.runtime.clone())
            .create_prepared_run(
                &request_id,
                PreparedRunCreate {
                    lab_id,
                    experiment_id: None,
                    principal_user_id: user_id,
                    principal_credential_id: authority.principal_credential_id,
                    authority: authority.authority,
                    launch_source: compiled.launch_source,
                    root_selection_fence: compiled.root_selection_fence,
                    name: request.name.clone(),
                    workflow_key: compiled.workflow_key,
                    launch_session_id: compiled.launch_session_id,
                    launch_transcript_id: compiled.launch_transcript_id,
                    wake_transcript_seed: compiled.wake_transcript_seed,
                    admission: compiled.admission,
                    compiled_plan: compiled.compiled_plan,
                    gates: compiled.gates,
                    initial_attempts: compiled.initial_attempts,
                    launch_command: Some(launch_command),
                },
            )
            .await?;
    let run_id = outcome.run_id;
    Ok(run_id)
}

pub(crate) async fn prepare_and_start_launch(
    state: &RunLaunchServices,
    authority: &LaunchAuthority,
    request: &LaunchRunRequest,
    upload_code_bundle: bool,
    cancellation: &CancellationToken,
) -> Result<Uuid, ApplicationError> {
    validate_request(request)?;
    require_not_cancelled(cancellation)?;
    let (lab_id, user_id) = (authority.lab_id, authority.principal_user_id);
    let requested_inputs = &request.inputs;
    let mut launch_command =
        super::identity::prepared_launch_command(request, authority, upload_code_bundle)?;
    let team_id = Some(
        athena_core_control_service::store::lab_access::lab_team_id(state.store.pool(), lab_id)
            .await
            .map_err(store_error)?,
    );
    let replay_run_id =
        if let Some(replay) = preflight_launch(state, lab_id, user_id, &launch_command).await? {
            let status = state
                .store
                .get_run_status(replay.run_id)
                .await
                .map_err(unresolved_launch_store_error)?;
            if status != athena_core_control::lifecycle::RunStatus::Preparing {
                ensure_prepared_run_started(state, replay.run_id).await?;
                return Ok(replay.run_id);
            }
            Some(replay.run_id)
        } else {
            None
        };

    // Once the public launch ledger identifies a Preparing Run, the durable
    // preparation claim below is the sole replay owner. In particular, replay
    // must not reread mutable discovery, profiles, transcript lifecycle, model
    // access/defaults, readiness, or edition limits before taking over.
    let run_id = if let Some(run_id) = replay_run_id {
        run_id
    } else {
        let profile_selection = &request.profile;
        // Initial preflight is the only phase allowed to inspect mutable live
        // discovery. It proves the exact request compiles and has no
        // deterministic execution blocker before either a Run reservation or
        // Git mutation is durable. Transient code transport availability
        // remains placement-owned.
        let preflight_source = resolve_source(
            state,
            lab_id,
            user_id,
            request,
            SourceResolutionIntent::Prepare,
            cancellation,
        )
        .await?;
        compiler::validate_expected_selection_version(request, &preflight_source)?;
        let launch_context =
            launch_context_for_run(state, lab_id, &preflight_source, request, user_id).await?;
        let workflow_key = request.workflow_key.clone();
        let mut profile = resolve_run_profile(
            &state.store,
            lab_id,
            profile_selection,
            launch_context.session_id,
            launch_context.transcript_id,
            &preflight_source.payload,
            &workflow_key,
        )
        .await
        .map_err(|message| {
            ApplicationError::known(
                athena_core_control::FailureKind::InvalidArgument,
                "invalid_launch",
                message,
            )
        })?;
        validate_profile_wake_context(
            state,
            lab_id,
            user_id,
            authority.managed_agent_id,
            launch_context,
            &profile,
        )
        .await?;
        let source_preparation = source_preparation_plan(
            &preflight_source.pinning,
            preflight_source.source_kind(),
            preflight_source.launch_source.is_dirty(),
        )
        .map_err(|message| {
            ApplicationError::known(
                athena_core_control::FailureKind::Conflict,
                "launch_conflict",
                message,
            )
        })?;
        let preflight_cross_repo =
            runnable_cross_repo_resolutions(state, lab_id, &preflight_source, &workflow_key)
                .await?;
        let preflight_compilation = compiled_payload(
            &state.store,
            lab_id,
            user_id,
            &preflight_source,
            &requested_inputs,
            &workflow_key,
            &preflight_cross_repo,
            &profile,
        )
        .await?;
        launch_command.input_lineage = preflight_compilation.input_lineage;
        let preflight_payload = preflight_compilation.payload;
        // Validate the launch ledger and gates before source mutation as well
        // as during finalization. This keeps deterministic request errors out
        // of the post-publish phase.
        compiled_launch_gates(&preflight_payload, &profile.wake_targets)?;
        crate::run_engine::initial_attempt_specs_from_payload(&preflight_payload).map_err(
            |message| {
                ApplicationError::known(
                    athena_core_control::FailureKind::InvalidArgument,
                    "invalid_launch",
                    message,
                )
            },
        )?;
        readiness::require_runnable(&state.store, lab_id, &preflight_payload)
            .await
            .map_err(compiler::RunLaunchCompileError::from)?;

        if source_preparation == SourcePreparationPlan::AlreadyPublished {
            if upload_code_bundle {
                crate::code_publication::ensure_published_code_bundle(
                    &state.store,
                    &state.runtime,
                    &state.response_waiters,
                    lab_id,
                    user_id,
                    preflight_source.launch_source.repo_id(),
                    preflight_source.revision_sha(),
                    cancellation,
                )
                .await?;
            }
            require_not_cancelled(cancellation)?;
            let run_id = persist_created_run(
                state,
                authority,
                team_id,
                &preflight_source,
                request,
                &workflow_key,
                preflight_payload,
                &profile,
                launch_command,
            )
            .await?;
            ensure_prepared_run_started(state, run_id).await?;
            return Ok(run_id);
        }

        let limits = crate::edition::resolve_run_creation_limits(
            state.store.pool(),
            &state.edition,
            team_id,
        )
        .await
        .map_err(ApplicationError::known_from_store_error)?;
        let wake_transcript_seed =
            wake_transcript_seed_for_run_admission(state, team_id, launch_context, &mut profile)
                .await?;
        let wake_authorities =
            crate::run_api::launch::profiles::lazy_wake_authorities(&profile.wake_targets);
        state
            .store
            .validate_wake_authorities(
                lab_id,
                user_id,
                authority.authority,
                authority.principal_credential_id,
                &wake_authorities,
            )
            .await
            .map_err(ApplicationError::known_from_store_error)?;
        let reservation_gates = compiled_launch_gates(&preflight_payload, &profile.wake_targets)?;
        let reserve_request_id = format!("browser:prepare:{}", launch_command.idempotency_key);
        let reservation = PreparingRunCreate {
            lab_id,
            experiment_id: None,
            principal_user_id: user_id,
            principal_credential_id: authority.principal_credential_id,
            authority: authority.authority,
            launch_source: preflight_source.launch_source.clone(),
            root_selection_fence: preflight_source.root_selection_fence,
            name: request.name.clone(),
            workflow_key: workflow_key.clone(),
            launch_session_id: launch_context.session_id,
            launch_transcript_id: launch_context.transcript_id,
            wake_transcript_seed,
            admission: PreparedRunAdmission {
                max_concurrent_runs_for_team: limits.max_concurrent_runs,
                storage_policy: limits.storage_policy,
            },
            gates: reservation_gates,
            preparation_snapshot: serde_json::to_value(PreparingAdmissionSnapshot {
                version: PREPARING_ADMISSION_SNAPSHOT_VERSION,
                inputs: requested_inputs.clone(),
                source: preflight_source.clone(),
                launch_context,
                workflow_key: workflow_key.clone(),
                profile: profile.clone(),
                source_preparation,
                upload_code_bundle,
                preflight_payload: preflight_payload.clone(),
                input_lineage: launch_command.input_lineage.clone(),
                cross_repo_resolutions: snapshot_cross_repo_resolutions(&preflight_cross_repo),
                expansion_safety: state.expansion_safety.into(),
            })
            .expect("native preparation snapshot is serializable"),
            launch_command: Some(launch_command.clone()),
        };
        require_not_cancelled(cancellation)?;
        let first_reservation = state
            .store
            .create_preparing_run(&reserve_request_id, reservation.clone())
            .await;
        let (reserved, recovered_reservation) = match first_reservation {
            Ok(reserved) => (reserved, false),
            Err(_) => {
                // Resolve an ambiguous commit using the same semantic command
                // and idempotency key. This never creates a second reservation.
                let reserved = state
                    .store
                    .create_preparing_run(&reserve_request_id, reservation)
                    .await
                    .map_err(crate::run_api::launch_admission_error)?;
                (reserved, true)
            }
        };
        if let Some(notification) = reserved.notification.as_ref() {
            crate::run_notifications::publish_run_notification(&state.runtime, Some(notification));
        } else if recovered_reservation {
            let projection = athena_core_control_service::store::load_run_live_status_projection(
                state.store.pool(),
                reserved.run_id,
            )
            .await
            .map_err(unresolved_launch_store_error)?;
            let notification = athena_core_control_service::store::RunLiveNotification::Created {
                run: projection,
            };
            crate::run_notifications::publish_run_notification(&state.runtime, Some(&notification));
        }
        reserved.run_id
    };

    let preparation_identity = RunPreparationIdentity {
        run_id,
        idempotency_key: launch_command.idempotency_key.clone(),
        request_digest: launch_command.request_digest.clone(),
    };

    loop {
        let (preparation_claim, mut preparation_phase, mut durable_commit_sha, snapshot) =
            match wait_for_run_preparation_role(state, &preparation_identity, cancellation).await? {
                RunPreparationRole::Owner {
                    claim,
                    phase,
                    commit_sha,
                    preparation_snapshot,
                } => (
                    claim,
                    phase,
                    commit_sha,
                    decode_preparing_snapshot(preparation_snapshot)?,
                ),
                RunPreparationRole::Terminal => {
                    ensure_prepared_run_started(state, run_id).await?;
                    return Ok(run_id);
                }
            };
        let inputs = snapshot.inputs;
        let preflight_source = snapshot.source;
        let workflow_key = snapshot.workflow_key;
        let profile = snapshot.profile;
        let source_preparation = snapshot.source_preparation;
        let preflight_payload = snapshot.preflight_payload;
        launch_command.input_lineage = snapshot.input_lineage;
        let admitted_cross_repo = restore_cross_repo_resolutions(snapshot.cross_repo_resolutions)?;
        snapshot.expansion_safety.into_runtime()?;
        let preparation_heartbeat =
            RunPreparationHeartbeat::start(state.store.clone(), preparation_claim);

        let mut prepared_attachment_publication = None;
        let prepared = async {
            require_not_cancelled(cancellation)?;
            let published_commit_sha = match preflight_source.source_kind() {
                "published_ref" => preflight_source.revision_sha().to_string(),
                "attachment" => {
                    let waiters = &state.response_waiters;
                    let attachment_id =
                        preflight_source
                            .launch_source
                            .attachment_id()
                            .ok_or_else(|| {
                                ApplicationError::known(athena_core_control::FailureKind::Internal, "internal", "Attachment source lost its canonical attachment id"
                                        .to_string(),
                                )
                            })?;
                    let session_id = preflight_source.launch_session_id.ok_or_else(|| {
                        ApplicationError::known(athena_core_control::FailureKind::Internal, "internal", "Attachment source lost its canonical session id".to_string(),
                        )
                    })?;
                    let authoring_context_id = preflight_source
                        .launch_source
                        .authoring_context_id()
                        .ok_or_else(|| {
                            ApplicationError::known(athena_core_control::FailureKind::Internal, "internal", "Attachment source lost its canonical authoring context"
                                    .to_string(),
                            )
                        })?;
                    let application = crate::session_attachments::attachment_repo_application(
                        state.store.clone(),
                        state.runtime.clone(),
                        waiters.clone(),
                    );
                    if preparation_phase == RunPreparationPhase::Reserved
                        && matches!(
                            source_preparation,
                            SourcePreparationPlan::Attachment { commit_first: true }
                        )
                    {
                        require_not_cancelled(cancellation)?;
                        state
                            .store
                            .advance_run_preparation(
                                preparation_claim,
                                RunPreparationPhase::Committing,
                                None,
                                RUN_PREPARATION_LEASE_SECONDS,
                            )
                            .await
                            .map_err(store_error)?;
                        preparation_phase = RunPreparationPhase::Committing;
                    }

                    let expected_commit_sha = match preparation_phase {
                        RunPreparationPhase::Committing => {
                            if !state
                                .store
                                .renew_run_preparation(
                                    preparation_claim,
                                    RUN_PREPARATION_LEASE_SECONDS,
                                )
                                .await
                                .map_err(store_error)?
                            {
                                return Err(store_error(StoreError::coded_conflict(
                                    athena_core_control_service::store::StoreConflictKind::RunPreparationLeaseLost,
                                )));
                            }
                            let outcome =
                                crate::session_attachments::commit_attachment_for_preparing_run(
                                &application,
                                lab_id,
                                session_id,
                                user_id,
                                attachment_id,
                                authoring_context_id,
                                preparation_claim,
                                None,
                                request.provenance.attachment_route.as_ref(),
                                cancellation,
                            )
                            .await?;
                            require_not_cancelled(cancellation)?;
                            outcome.head_sha
                        }
                        RunPreparationPhase::Reserved => {
                            preflight_source.revision_sha().to_string()
                        }
                        RunPreparationPhase::Publishing | RunPreparationPhase::Finalizing => {
                            durable_commit_sha.clone().ok_or_else(|| {
                                ApplicationError::known(athena_core_control::FailureKind::Conflict, "launch_conflict", "Run preparation lost its durable commit checkpoint"
                                        .to_string(),
                                )
                            })?
                        }
                        RunPreparationPhase::Completed | RunPreparationPhase::Failed => {
                            return Err(ApplicationError::known(athena_core_control::FailureKind::Conflict, "launch_conflict", "Run preparation became terminal while it was owned".to_string(),
                            ));
                        }
                    };
                    if matches!(
                        preparation_phase,
                        RunPreparationPhase::Reserved | RunPreparationPhase::Committing
                    ) {
                        require_not_cancelled(cancellation)?;
                        state
                            .store
                            .advance_run_preparation(
                                preparation_claim,
                                RunPreparationPhase::Publishing,
                                Some(expected_commit_sha.clone()),
                                RUN_PREPARATION_LEASE_SECONDS,
                            )
                            .await
                            .map_err(store_error)?;
                        preparation_phase = RunPreparationPhase::Publishing;
                        durable_commit_sha = Some(expected_commit_sha.clone());
                    }
                    if exact_discovered_publication_exists(
                        state,
                        lab_id,
                        &preflight_source,
                        &expected_commit_sha,
                    )
                    .await?
                    {
                        if snapshot.upload_code_bundle {
                            crate::code_publication::ensure_published_code_bundle(
                                &state.store,
                                &state.runtime,
                                &state.response_waiters,
                                lab_id,
                                user_id,
                                preflight_source.launch_source.repo_id(),
                                &expected_commit_sha,
                                cancellation,
                            )
                            .await?;
                        }
                        require_not_cancelled(cancellation)?;
                        expected_commit_sha
                    } else {
                        require_not_cancelled(cancellation)?;
                        if !state
                            .store
                            .renew_run_preparation(
                                preparation_claim,
                                RUN_PREPARATION_LEASE_SECONDS,
                            )
                            .await
                            .map_err(store_error)?
                        {
                            return Err(store_error(StoreError::coded_conflict(
                                athena_core_control_service::store::StoreConflictKind::RunPreparationLeaseLost,
                            )));
                        }
                        let publication =
                            crate::session_attachments::publish_attachment_for_preparing_run(
                                &application,
                                lab_id,
                                session_id,
                                user_id,
                                attachment_id,
                                authoring_context_id,
                                preparation_claim,
                                &expected_commit_sha,
                                snapshot.upload_code_bundle,
                                request.provenance.attachment_route.as_ref(),
                                cancellation,
                            )
                            .await?;
                        let head_sha = publication.head_sha.clone();
                        prepared_attachment_publication = Some(publication);
                        require_not_cancelled(cancellation)?;
                        head_sha
                    }
                }
                _ => {
                    return Err(ApplicationError::known(athena_core_control::FailureKind::Conflict, "launch_conflict", "Publish-and-Run requires a canonical source kind".to_string(),
                    ));
                }
            };

            // Publication returns the exact root commit owned by the reserved
            // authoring context. Final compilation combines that immutable
            // root snapshot only with the exact external refs/snapshots and
            // expansion limits admitted in the durable preparation snapshot.
            let final_source = if let Some(canonical_discovery) = prepared_attachment_publication
                .as_ref()
                .and_then(|publication| publication.canonical_discovery())
            {
                resolve_staged_prepared_published_source(
                    &preflight_source,
                    &published_commit_sha,
                    canonical_discovery.clone(),
                    &workflow_key,
                )?
            } else {
                resolve_prepared_published_source(
                    &state,
                    lab_id,
                    user_id,
                    &preflight_source,
                    &published_commit_sha,
                    &workflow_key,
                )
                .await?
            };
            require_source_create_allowed(
                &final_source.pinning,
                "Published source is not ready for immutable compilation",
            )?;
            let final_profile = lower_run_profile_document(
                profile.document.clone(),
                profile.selection_mode,
                profile.wake_targets.clone(),
                &final_source.payload,
                &workflow_key,
            )
            .map_err(|message| ApplicationError::known(athena_core_control::FailureKind::InvalidArgument, "invalid_launch", message))?;
            let final_compilation = compiled_payload(
                &state.store,
                lab_id,
                user_id,
                &final_source,
                &inputs,
                &workflow_key,
                &admitted_cross_repo,
                &final_profile,
            )
            .await?;
            if final_compilation.input_lineage != launch_command.input_lineage {
                return Err(ApplicationError::known(athena_core_control::FailureKind::Conflict, "launch_conflict", "Run inputs changed during Publish-and-Run preparation".to_string(),
                ));
            }
            let payload = final_compilation.payload;
            readiness::require_runnable(&state.store, lab_id, &payload)
                .await
                .map_err(|error| {
                    compiler::RunLaunchCompileError::from(error).into_application_error()
                })?;
            // The effective profile gates were installed atomically with the
            // preparing reservation. Recompile them here only as a deterministic
            // equality check against the immutable final source.
            let final_gates = compiled_launch_gates(&payload, &final_profile.wake_targets)?;
            let expected_gates = compiled_launch_gates(&preflight_payload, &profile.wake_targets)?;
            if final_gates != expected_gates {
                return Err(ApplicationError::known(athena_core_control::FailureKind::Conflict, "launch_conflict", "Run Profile gates changed during Publish-and-Run preparation".to_string(),
                ));
            }
            let initial_attempts = crate::run_engine::initial_attempt_specs_from_payload(
                &payload,
            )
            .map_err(|message| ApplicationError::known(athena_core_control::FailureKind::InvalidArgument, "invalid_launch", message))?;
            require_not_cancelled(cancellation)?;
            Ok::<_, ApplicationError>((final_source, payload, initial_attempts))
        }
        .await;

        let (final_source, payload, initial_attempts) = match prepared {
            Ok(prepared) => prepared,
            Err(response) if response.failure.code == "session_tool_interrupted" => {
                fail_interrupted_preparation(
                    state,
                    preparation_claim,
                    prepared_attachment_publication.as_ref(),
                )
                .await?;
                preparation_heartbeat.stop().await;
                return Err(response);
            }
            Err(response) => {
                let response = unresolved_launch_error(response);
                if let Some(publication) = prepared_attachment_publication.as_ref() {
                    let waiters = &state.response_waiters;
                    let application = crate::session_attachments::attachment_repo_application(
                        state.store.clone(),
                        state.runtime.clone(),
                        waiters.clone(),
                    );
                    crate::session_attachments::abandon_prepared_attachment_publication(
                        &application,
                        publication,
                    )
                    .await;
                }
                let failure = response.failure.clone();
                let failed =
                    fail_preparing_run_and_publish(state, preparation_claim, failure).await?;
                preparation_heartbeat.stop().await;
                if failed {
                    return Err(response);
                }
                continue;
            }
        };

        if cancellation.is_cancelled() {
            fail_interrupted_preparation(
                state,
                preparation_claim,
                prepared_attachment_publication.as_ref(),
            )
            .await?;
            preparation_heartbeat.stop().await;
            return Err(crate::tool_application::interrupted_error());
        }

        if let Err(error) = state
            .store
            .advance_run_preparation(
                preparation_claim,
                RunPreparationPhase::Finalizing,
                None,
                RUN_PREPARATION_LEASE_SECONDS,
            )
            .await
        {
            if let Some(publication) = prepared_attachment_publication.as_ref() {
                let application = crate::session_attachments::attachment_repo_application(
                    state.store.clone(),
                    state.runtime.clone(),
                    state.response_waiters.clone(),
                );
                crate::session_attachments::abandon_prepared_attachment_publication(
                    &application,
                    publication,
                )
                .await;
            }
            if error.conflict_kind()
                == Some(
                    athena_core_control_service::store::StoreConflictKind::RunPreparationLeaseLost,
                )
            {
                preparation_heartbeat.stop().await;
                continue;
            }
            let response = unresolved_launch_store_error(error);
            let failure = response.failure.clone();
            let failed = fail_preparing_run_and_publish(state, preparation_claim, failure).await?;
            preparation_heartbeat.stop().await;
            if failed {
                return Err(response);
            }
            continue;
        }

        if cancellation.is_cancelled() {
            fail_interrupted_preparation(
                state,
                preparation_claim,
                prepared_attachment_publication.as_ref(),
            )
            .await?;
            preparation_heartbeat.stop().await;
            return Err(crate::tool_application::interrupted_error());
        }

        let finalization = PreparingRunFinalization {
            launch_source: final_source.launch_source,
            root_selection_fence: preflight_source.root_selection_fence,
            workflow_key: workflow_key.clone(),
            compiled_plan: payload,
            initial_attempts,
        };
        let finalize_request_id = format!("browser:prepare-finalize:{run_id}");
        let publication_application = prepared_attachment_publication.as_ref().map(|_| {
            crate::session_attachments::attachment_repo_application(
                state.store.clone(),
                state.runtime.clone(),
                state.response_waiters.clone(),
            )
        });
        let finalize_once = |finalization: PreparingRunFinalization| async {
            match (
                publication_application.as_ref(),
                prepared_attachment_publication.as_ref(),
            ) {
                (Some(application), Some(publication)) => {
                    crate::session_attachments::finalize_prepared_attachment_run(
                        application,
                        publication,
                        &finalize_request_id,
                        preparation_claim,
                        finalization,
                    )
                    .await
                }
                _ => state
                    .store
                    .finalize_and_start_owned_preparing_run(
                        &finalize_request_id,
                        preparation_claim,
                        finalization,
                    )
                    .await
                    .map_err(store_error),
            }
        };
        let first_finalize = finalize_once(finalization.clone()).await;
        let (finalized, recovered_finalize) = match first_finalize {
            Ok(finalized) => (Some(finalized), false),
            Err(_) => match finalize_once(finalization).await {
                Ok(finalized) => (Some(finalized), true),
                Err(response) => {
                    match state
                        .store
                        .get_run_status(run_id)
                        .await
                        .map_err(unresolved_launch_store_error)?
                    {
                        athena_core_control::lifecycle::RunStatus::Running => {
                            if let (Some(application), Some(publication)) = (
                                publication_application.as_ref(),
                                prepared_attachment_publication.as_ref(),
                            ) {
                                crate::session_attachments::schedule_prepared_attachment_discovery(
                                    application,
                                    publication,
                                );
                            }
                            (None, true)
                        }
                        athena_core_control::lifecycle::RunStatus::Preparing => {
                            let response = unresolved_launch_error(response);
                            if let (Some(application), Some(publication)) = (
                                publication_application.as_ref(),
                                prepared_attachment_publication.as_ref(),
                            ) {
                                crate::session_attachments::abandon_prepared_attachment_publication(
                                    application,
                                    publication,
                                )
                                .await;
                            }
                            let failure = response.failure.clone();
                            let failed =
                                fail_preparing_run_and_publish(state, preparation_claim, failure)
                                    .await?;
                            preparation_heartbeat.stop().await;
                            if failed {
                                return Err(response);
                            }
                            continue;
                        }
                        athena_core_control::lifecycle::RunStatus::Failed => {
                            preparation_heartbeat.stop().await;
                            return Ok(run_id);
                        }
                        status => {
                            preparation_heartbeat.stop().await;
                            let error = ApplicationError::known_conflict(
                                "conflict",
                                format!("Run finalization recovery found status {status:?}"),
                            );
                            return Err(
                                if status == athena_core_control::lifecycle::RunStatus::Killed {
                                    error
                                } else {
                                    unresolved_launch_error(error)
                                },
                            );
                        }
                    }
                }
            },
        };
        preparation_heartbeat.stop().await;

        if let Some(notification) = finalized
            .as_ref()
            .and_then(|finalized| finalized.notification.as_ref())
        {
            crate::run_notifications::publish_run_notification(&state.runtime, Some(notification));
        } else if recovered_finalize {
            let live_projection =
                athena_core_control_service::store::load_run_live_status_projection(
                    state.store.pool(),
                    run_id,
                )
                .await
                .map_err(unresolved_launch_store_error)?;
            let notification = athena_core_control_service::store::RunLiveNotification::Status {
                run: live_projection,
            };
            crate::run_notifications::publish_run_notification(&state.runtime, Some(&notification));
        }
        crate::run_engine::wake_scheduler(&state.runtime);
        return Ok(run_id);
    }
}
