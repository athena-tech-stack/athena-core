//! One bounded engine pass. The store selects actionable attempts in keyset
//! pages, and each attempt reads only its own dependency and fragment context.
//! Runtime-call reconciliation advances independently through a bounded page.
//! Durable rows own progress; disposable cursors only avoid starving later work.
//! A pass continues immediately after a mutation or when another page remains.

use super::RunEngineError;
use athena_core_control::workflow_model::executable::ExecutableWorkflow;
use athena_core_control::{
    classify_materialized_run_attempt_tick, classify_run_loop, materialized_nodes_pruned_by_seeds,
    plan_node_resolution, AttemptStatus, ResolutionAction, ResolutionFacts, ResolutionPolicy,
    RunAttemptTickAction, RunLoopAction,
};
use athena_core_control_service::store::{
    AttemptProjectionRow, AttemptStatusUpdate, PgCoreControlStore, StoreConflictKind, StoreError,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use std::collections::BTreeSet;
use uuid::Uuid;

use super::{completion, expander, leaf, runtime_calls};

/// Only immutable plan data and disposable scan positions live in the loop.
/// Restarting a coordinator rereads durable work from the beginning.
#[derive(Default)]
pub(super) struct RunTickState {
    compiled_plan: Option<ExecutableWorkflow>,
    seed_pruned: BTreeSet<String>,
    attempt_cursor: Option<Uuid>,
    completion_scan: athena_core_control_service::store::TerminalPayloadScan,
    runtime_call_cursor: Option<athena_core_control_service::store::RuntimeCallReconcileCursor>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum TickOutcome {
    RunGone,
    Terminal { lab_id: Uuid },
    Waiting { lab_id: Uuid },
    Progress,
}

pub(super) async fn tick_run(
    data_plane: &crate::data_plane::DataPlaneState,
    store: &athena_core_control_service::store::RunSchedulerStore,
    runtime: &RuntimePlaneState,
    limits: &dyn crate::edition::DeploymentLimitsProvider,
    config: crate::config::RunEngineConfig,
    run_id: Uuid,
    state: &mut RunTickState,
) -> Result<TickOutcome, RunEngineError> {
    let Some(projection) = store.find_run_execution_state(run_id).await? else {
        return Ok(TickOutcome::RunGone);
    };
    let lab_id = projection.lab_id;

    let action = classify_run_loop(projection.status, projection.status.is_terminal());
    // Admission waits for policy evaluation. Already-admitted cancellation
    // must keep draining even when the journal contains an unevaluable event.
    if action == RunLoopAction::TickPayloadRun && !run_policy_is_caught_up(store, run_id).await? {
        return Ok(TickOutcome::Waiting { lab_id });
    }

    match action {
        RunLoopAction::Stop => {
            let (progress, notification) = store.advance_run_cancellation(run_id).await?;
            crate::run_notifications::publish_run_notification(runtime, notification.as_ref());
            Ok(if progress {
                TickOutcome::Progress
            } else {
                TickOutcome::Terminal { lab_id }
            })
        }
        RunLoopAction::TickCancellation => {
            let (progress, notification) = store.advance_run_cancellation(run_id).await?;
            crate::run_notifications::publish_run_notification(runtime, notification.as_ref());
            Ok(if progress {
                TickOutcome::Progress
            } else {
                TickOutcome::Waiting { lab_id }
            })
        }
        RunLoopAction::Wait => Ok(TickOutcome::Waiting { lab_id }),
        RunLoopAction::TickPayloadRun => {
            let principal_user_id = projection.principal_user_id;
            // Compiled plans are immutable for the lifetime of a Run. The
            // coordinator owns this value; fresh authority/state is read above
            // on every tick, including after pause and reconnect.
            if state.compiled_plan.is_none() {
                let plan = store.get_run_provenance(run_id).await?.compiled_plan;
                state.seed_pruned = materialized_nodes_pruned_by_seeds(&plan.execution);
                state.compiled_plan = Some(plan);
            }
            let compiled_plan = state.compiled_plan.as_ref().expect("loaded compiled plan");
            let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", lab_id)
                .fetch_one(store.pool())
                .await?;
            let storage_policy = limits
                .team_limits(store.pool(), team_id)
                .await?
                .storage_policy;
            let publication = super::publication::PublicationServices {
                data_plane,
                storage_policy,
            };
            tick_payload_run(
                &publication,
                store,
                runtime,
                run_id,
                lab_id,
                principal_user_id,
                compiled_plan,
                &state.seed_pruned,
                &mut state.attempt_cursor,
                &mut state.runtime_call_cursor,
                &mut state.completion_scan,
                config.expansion_safety,
            )
            .await
        }
    }
}

async fn run_policy_is_caught_up(
    store: &PgCoreControlStore,
    run_id: Uuid,
) -> Result<bool, StoreError> {
    sqlx::query_scalar!(
        r#"
        SELECT policy.applied_sequence = head.available_sequence AS "caught_up!"
        FROM run_policy_state policy
        JOIN run_event_heads head ON head.run_id = policy.run_id
        WHERE policy.run_id = $1
        "#,
        run_id,
    )
    .fetch_optional(store.pool())
    .await?
    .ok_or_else(|| {
        StoreError::Conflict(format!(
            "run {run_id} is missing its policy evaluation state"
        ))
    })
}

async fn tick_payload_run(
    publication: &super::publication::PublicationServices<'_>,
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    run_id: Uuid,
    lab_id: Uuid,
    principal_user_id: Uuid,
    compiled_plan: &ExecutableWorkflow,
    seed_pruned: &BTreeSet<String>,
    attempt_cursor: &mut Option<Uuid>,
    runtime_call_cursor: &mut Option<
        athena_core_control_service::store::RuntimeCallReconcileCursor,
    >,
    completion_scan: &mut athena_core_control_service::store::TerminalPayloadScan,
    expansion_safety: crate::config::ExpansionSafetyLimits,
) -> Result<TickOutcome, RunEngineError> {
    let mut progress = runtime_calls::tick_runtime_calls(
        store,
        run_id,
        lab_id,
        &compiled_plan.execution_policies,
        &compiled_plan.config_overrides,
        runtime_call_cursor,
        expansion_safety,
    )
    .await?;
    let page = store
        .list_run_tick_attempts(run_id, *attempt_cursor, 64)
        .await?;
    for attempt in &page.attempts {
        if skip_seed_pruned_attempt(store, run_id, seed_pruned, attempt).await? {
            progress = true;
            continue;
        }
        // Dependency failure propagation is part of these same per-attempt
        // decisions. There is no second full-run propagation pass.
        let outcome = match classify_materialized_run_attempt_tick(
            attempt.materialized_node.as_ref(),
            attempt.status,
            attempt.pending_expansion.as_ref(),
            attempt.expansion_state.as_ref(),
        ) {
            RunAttemptTickAction::TickExpander => {
                expander::tick_expander_attempt(
                    publication,
                    store,
                    run_id,
                    lab_id,
                    principal_user_id,
                    compiled_plan,
                    attempt,
                    expansion_safety,
                )
                .await
            }
            RunAttemptTickAction::TickLeaf => {
                leaf::tick_leaf_attempt(
                    publication,
                    store,
                    run_id,
                    lab_id,
                    principal_user_id,
                    compiled_plan,
                    attempt,
                    expansion_safety,
                )
                .await
            }
            RunAttemptTickAction::Skip => Ok(false),
        };
        progress |= match outcome {
            Ok(progress) => progress,
            // A held node waits independently. Do not stop this page and
            // starve unrelated nodes behind it, or mistake the wait for a
            // cache miss and queue worker execution instead.
            Err(RunEngineError::Store(error))
                if error.conflict_kind() == Some(StoreConflictKind::NodeHeld) =>
            {
                false
            }
            Err(error) => return Err(error),
        };
    }
    *attempt_cursor = page.next_cursor;
    if completion::finalize_terminal_payload_run(
        publication,
        store,
        runtime,
        run_id,
        lab_id,
        compiled_plan,
        expansion_safety.max_control_value_bytes,
        completion_scan,
    )
    .await?
    {
        // A failed completion may leave another bounded cancellation batch.
        // The next tick drains terminal intent before ending the coordinator.
        return Ok(TickOutcome::Progress);
    }
    if progress
        || attempt_cursor.is_some()
        || runtime_call_cursor.is_some()
        || completion_scan.has_more()
    {
        // A waiting prefix must not starve work on later pages. Continue the
        // bounded scan before parking for the next event or durable poll.
        Ok(TickOutcome::Progress)
    } else {
        Ok(TickOutcome::Waiting { lab_id })
    }
}

async fn skip_seed_pruned_attempt(
    store: &PgCoreControlStore,
    run_id: Uuid,
    pruned: &BTreeSet<String>,
    attempt: &AttemptProjectionRow,
) -> Result<bool, StoreError> {
    if !attempt.status.is_pre_execution() || !pruned.contains(&attempt.node_id) {
        return Ok(false);
    }
    let policy = ResolutionPolicy::for_node(attempt.materialized_node.as_ref())
        .map_err(StoreError::Validation)?;
    let plan = plan_node_resolution(
        policy,
        ResolutionFacts {
            seed_pruned: true,
            ..Default::default()
        },
    );
    debug_assert_eq!(plan.action, ResolutionAction::Skip);
    let request_id = super::engine_request_id(
        "seed-prune",
        attempt.execution_attempt_id,
        super::attempt_phase(attempt),
    );
    let update = AttemptStatusUpdate {
        error_message: Some("Skipped: dead code upstream of seeded node".to_string()),
        resolution: plan.resolution().map(str::to_string),
        effective_cache_key: None,
        outputs: Vec::new(),
        workspace_id: None,
        compute_endpoint_id: None,
        compute_pool_id: None,
        clear_dispatch_claim: false,
    };
    store
        .transition_attempt_status(
            &request_id,
            run_id,
            &attempt.node_id,
            attempt.attempt_number,
            attempt.status,
            AttemptStatus::Skipped,
            update,
        )
        .await?;
    Ok(true)
}

#[cfg(test)]
mod read_boundary_tests {
    use super::*;

    #[tokio::test]
    async fn held_cache_hit_waits_without_queueing_or_starving_an_independent_node() {
        let Some(source) = crate::run_engine::test_support::fixture(false).await else {
            return;
        };
        let cache_key = super::super::dispatch::effective_cache_key(
            &source.store,
            source.run_id,
            &source.plan.execution["producer"],
            &serde_json::Map::new(),
            &[],
        )
        .await
        .unwrap();
        source.complete_producer(Some(&cache_key)).await;
        let target = source.sibling().await;
        let held = target.attempt("producer").await;
        // A second materialized occurrence of the same leaf has identical
        // cache inputs. Order it after the held occurrence in the tick page.
        let independent_id = Uuid::from_u128(held.execution_attempt_id.as_u128() + 1);
        sqlx::query!(
            "INSERT INTO execution_attempts (id, execution_plan_id, run_id, node_id, attempt_number, \
             status, resolution, materialized_node, execution_backend, queue_timeout_s, priority, \
             system_retry_count, system_retry_limit, runner_reconnect_grace_s, placement_failures) \
             SELECT $2, a.execution_plan_id, a.run_id, 'parallel/producer', 1, \
             'pending', '', a.materialized_node, a.execution_backend, a.queue_timeout_s, a.priority, \
             0, a.system_retry_limit, a.runner_reconnect_grace_s, '[]'::jsonb \
             FROM execution_attempts a WHERE a.id = $1",
            held.execution_attempt_id,
            independent_id,
        )
        .execute(target.store.pool())
        .await
        .unwrap();
        sqlx::query!(
            "UPDATE runs SET held_nodes = $2 WHERE id = $1",
            target.run_id,
            serde_json::json!({"producer": {}}),
        )
        .execute(target.store.pool())
        .await
        .unwrap();
        let outcome = tick_run(
            &crate::data_plane::DataPlaneState::default(),
            &target.scheduler_store().await,
            &RuntimePlaneState::default(),
            crate::edition::core_edition().limits.as_ref(),
            crate::config::RunEngineConfig {
                max_concurrent_ticks: 1,
                poll_interval: std::time::Duration::from_millis(20),
                lease_ttl: std::time::Duration::from_secs(15),
                idle_recheck: std::time::Duration::from_millis(50),
                expansion_safety: Default::default(),
            },
            target.run_id,
            &mut RunTickState::default(),
        )
        .await
        .unwrap();
        assert_eq!(outcome, TickOutcome::Progress);
        assert_eq!(
            target.attempt("producer").await.status,
            AttemptStatus::Pending
        );
        assert_eq!(
            target.attempt("parallel/producer").await.status,
            AttemptStatus::Succeeded
        );
        assert!(target
            .store
            .list_execution_outputs(target.run_id, Some("producer"), false)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            target
                .store
                .list_execution_outputs(target.run_id, Some("parallel/producer"), false)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn terminal_cancellation_drains_without_waiting_for_policy() {
        let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
            return;
        };
        sqlx::query!(
            "INSERT INTO execution_attempts (id, execution_plan_id, run_id, node_id, attempt_number, \
             status, resolution, materialized_node, execution_backend, queue_timeout_s, priority, \
             system_retry_count, system_retry_limit, runner_reconnect_grace_s, placement_failures) \
             SELECT gen_random_uuid(), a.execution_plan_id, a.run_id, 'queued/' || item, 1, \
             'pending', '', a.materialized_node, a.execution_backend, a.queue_timeout_s, a.priority, \
             0, a.system_retry_limit, a.runner_reconnect_grace_s, '[]'::jsonb \
             FROM execution_attempts a CROSS JOIN generate_series(1, 257) item \
             WHERE a.run_id = $1 AND a.node_id = 'producer'", fixture.run_id,
        ).execute(fixture.store.pool()).await.unwrap();
        // Simulate a restart after terminal intent committed, before cleanup.
        let failure = serde_json::to_value(athena_core_control::Failure::known(
            athena_core_control::FailureKind::Internal,
            "run_failed",
            "Interrupted orchestration",
        ))
        .unwrap();
        sqlx::query!(
            "UPDATE runs SET status = 'failed', failure = $2 WHERE id = $1",
            fixture.run_id,
            failure
        )
        .execute(fixture.store.pool())
        .await
        .unwrap();
        sqlx::query!(
            "UPDATE run_policy_state SET applied_sequence = 0 WHERE run_id = $1",
            fixture.run_id
        )
        .execute(fixture.store.pool())
        .await
        .unwrap();
        assert!(!run_policy_is_caught_up(&fixture.store, fixture.run_id)
            .await
            .unwrap());
        let config = crate::config::RunEngineConfig {
            max_concurrent_ticks: 1,
            poll_interval: std::time::Duration::from_millis(20),
            lease_ttl: std::time::Duration::from_secs(15),
            idle_recheck: std::time::Duration::from_millis(50),
            expansion_safety: Default::default(),
        };
        let owner = fixture.scheduler_store().await;
        for pass in 0..4 {
            let outcome = tick_run(
                &crate::data_plane::DataPlaneState::default(),
                &owner,
                &RuntimePlaneState::default(),
                crate::edition::core_edition().limits.as_ref(),
                config,
                fixture.run_id,
                &mut RunTickState::default(),
            )
            .await
            .unwrap();
            assert_eq!(
                outcome,
                if pass < 3 {
                    TickOutcome::Progress
                } else {
                    TickOutcome::Terminal {
                        lab_id: fixture.lab_id,
                    }
                }
            );
            let pending = sqlx::query_scalar!(
                "SELECT count(*) FROM execution_attempts WHERE run_id = $1 AND status = 'pending'",
                fixture.run_id,
            )
            .fetch_one(fixture.store.pool())
            .await
            .unwrap()
            .unwrap();
            assert_eq!(pending, [130, 2, 0, 0][pass]);
        }
        // Terminal runs are not evaluated again. Restore the deliberately
        // rewound fixture cursor without asking the evaluator to replay it.
        sqlx::query!(
            "UPDATE run_policy_state policy SET applied_sequence = head.available_sequence \
             FROM run_event_heads head WHERE policy.run_id = $1 AND head.run_id = policy.run_id",
            fixture.run_id,
        )
        .execute(fixture.store.pool())
        .await
        .unwrap();
        fixture
            .store
            .delete_run(&Uuid::new_v4().to_string(), fixture.run_id)
            .await
            .unwrap();
        let after_deletion = tick_run(
            &crate::data_plane::DataPlaneState::default(),
            &owner,
            &RuntimePlaneState::default(),
            crate::edition::core_edition().limits.as_ref(),
            config,
            fixture.run_id,
            &mut RunTickState::default(),
        )
        .await
        .unwrap();
        assert_eq!(after_deletion, TickOutcome::RunGone);
    }

    #[tokio::test]
    async fn attempts_are_read_after_the_policy_boundary() {
        let Some(fixture) = crate::run_engine::test_support::fixture(false).await else {
            return;
        };
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&std::env::var("ATHENA_TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let reader_pid = sqlx::query_scalar!("SELECT pg_backend_pid()")
            .fetch_one(&pool)
            .await
            .unwrap()
            .unwrap();
        let reader_store = PgCoreControlStore::new(pool.clone());
        let mut barrier = fixture.store.pool().begin().await.unwrap();
        sqlx::query!("LOCK TABLE run_policy_state IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *barrier)
            .await
            .unwrap();
        let run_id = fixture.run_id;
        let tick = tokio::spawn(async move {
            tick_run(
                &crate::data_plane::DataPlaneState::default(),
                &super::super::test_support::scheduler_store(&reader_store, run_id).await,
                &RuntimePlaneState::default(),
                crate::edition::core_edition().limits.as_ref(),
                crate::config::RunEngineConfig {
                    max_concurrent_ticks: 1,
                    poll_interval: std::time::Duration::from_millis(20),
                    lease_ttl: std::time::Duration::from_secs(15),
                    idle_recheck: std::time::Duration::from_millis(50),
                    expansion_safety: Default::default(),
                },
                run_id,
                &mut RunTickState::default(),
            )
            .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let waiting = sqlx::query_scalar!(r#"SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock' AND query LIKE '%policy.applied_sequence = head.available_sequence%') AS "waiting!""#, reader_pid)
                    .fetch_one(fixture.store.pool()).await.unwrap();
                if waiting { break; }
                tokio::task::yield_now().await;
            }
        }).await.expect("tick reached policy catch-up after reading run metadata");
        // Completion arrives after the run metadata read. Reusing a pre-policy
        // attempt snapshot would try to schedule this already-completed leaf.
        fixture.complete_producer(None).await;
        barrier.commit().await.unwrap();
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), tick)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(outcome, TickOutcome::Progress);
        assert_eq!(
            fixture.store.get_run_status(run_id).await.unwrap(),
            athena_core_control::RunStatus::Succeeded
        );
        pool.close().await;
    }
}
