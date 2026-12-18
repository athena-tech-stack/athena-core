use super::*;

const DEADLINE_RECONCILIATION_BATCH_SIZE: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttemptDeadlineReason {
    QueueTimeout,
    StartupGraceExpired,
    RunnerReconnectGraceExpired,
    CancellationConfirmationExpired,
    ExecutionWallClockExceeded,
}

struct AttemptDeadlineCandidateRow {
    reason: AttemptDeadlineReason,
    attempt: AttemptProjectionRow,
}

pub(super) async fn sweep_attempt_deadlines(
    pool: &PgPool,
    lab_id: Uuid,
    now: DateTime<Utc>,
    startup_grace_seconds: i32,
) -> Result<AttemptDeadlineSweepOutcome, StoreError> {
    validate_startup_grace_seconds(startup_grace_seconds)?;
    // Discovery is deliberately lock-free. Each bounded run group below
    // acquires the canonical run -> attempt order and rechecks the deadline.
    let mut candidates =
        list_attempt_reconciliation_source_rows(pool, Some(lab_id), now, startup_grace_seconds)
            .await?
            .into_iter()
            .filter(|candidate| candidate.facts.reason(now, startup_grace_seconds).is_some())
            .collect::<Vec<_>>();
    candidates.sort_by_key(|candidate| (candidate.created_at, candidate.execution_attempt_id));
    candidates.truncate(DEADLINE_RECONCILIATION_BATCH_SIZE);
    let mut outcome = AttemptDeadlineSweepOutcome {
        lab_id,
        checked_count: u32::try_from(candidates.len()).map_err(|_| {
            StoreError::Conflict("deadline candidate count exceeds response range".to_string())
        })?,
        progress_count: 0,
        failed_count: 0,
        requeued_count: 0,
        unconfirmed_cancellation_count: 0,
        killing_count: 0,
        affected_run_ids: Vec::new(),
        notifications: Vec::new(),
    };
    let mut candidates_by_run = BTreeMap::<Uuid, Vec<Uuid>>::new();
    for candidate in candidates {
        candidates_by_run
            .entry(candidate.run_id)
            .or_default()
            .push(candidate.execution_attempt_id);
    }

    for (run_id, attempt_ids) in candidates_by_run {
        let mut tx = pool.begin().await?;
        let locked =
            lock_due_attempts_for_run_tx(&mut tx, run_id, &attempt_ids, now, startup_grace_seconds)
                .await?;
        for candidate in locked {
            apply_deadline_candidate_tx(&mut tx, &mut outcome, candidate, now).await?;
        }
        tx.commit().await?;
    }
    outcome.affected_run_ids.sort();
    Ok(outcome)
}

async fn apply_deadline_candidate_tx(
    tx: &mut Transaction<'_, Postgres>,
    outcome: &mut AttemptDeadlineSweepOutcome,
    candidate: AttemptDeadlineCandidateRow,
    now: DateTime<Utc>,
) -> Result<(), StoreError> {
    match candidate.reason {
        AttemptDeadlineReason::QueueTimeout => {
            fail_attempt_with_error_tx(
                tx,
                &candidate.attempt,
                "Placement queue timeout expired",
                now,
            )
            .await?;
            outcome.failed_count += 1;
            record_deadline_progress(outcome, candidate.attempt.run_id);
        }
        AttemptDeadlineReason::StartupGraceExpired => {
            if settle_attempt_failure_tx(
                tx,
                &candidate.attempt,
                Some(ExecutionRetryCategory::System),
                "Startup grace expired",
                None,
                now,
            )
            .await?
                == AttemptStatus::PendingPlacement
            {
                outcome.requeued_count += 1;
            } else {
                outcome.failed_count += 1;
            }
            record_deadline_progress(outcome, candidate.attempt.run_id);
        }
        AttemptDeadlineReason::CancellationConfirmationExpired => {
            if let Some(notification) =
                terminalize_unconfirmed_cancellation_tx(tx, &candidate.attempt, now).await?
            {
                outcome.notifications.push(notification);
            }
            outcome.unconfirmed_cancellation_count += 1;
            record_deadline_progress(outcome, candidate.attempt.run_id);
        }
        AttemptDeadlineReason::RunnerReconnectGraceExpired => {
            if settle_attempt_failure_tx(
                tx,
                &candidate.attempt,
                Some(ExecutionRetryCategory::System),
                "Runner reconnect grace expired",
                None,
                now,
            )
            .await?
                == AttemptStatus::PendingPlacement
            {
                outcome.requeued_count += 1;
            } else {
                outcome.failed_count += 1;
            }
            record_deadline_progress(outcome, candidate.attempt.run_id);
        }
        AttemptDeadlineReason::ExecutionWallClockExceeded => {
            mark_attempts_kill_state_tx(
                tx,
                &[candidate.attempt.clone()],
                AttemptStatus::Killing,
                Some("Execution wall-clock budget exceeded"),
                now,
            )
            .await?;
            outcome.killing_count += 1;
            record_deadline_progress(outcome, candidate.attempt.run_id);
        }
    }
    Ok(())
}

pub(super) async fn list_labs_due_for_attempt_reconciliation(
    pool: &PgPool,
    now: DateTime<Utc>,
    startup_grace_seconds: i32,
) -> Result<Vec<Uuid>, StoreError> {
    validate_startup_grace_seconds(startup_grace_seconds)?;
    let rows =
        list_attempt_reconciliation_source_rows(pool, None, now, startup_grace_seconds).await?;
    let lab_ids: BTreeSet<Uuid> = rows
        .into_iter()
        .filter_map(|candidate| {
            candidate
                .facts
                .reason(now, startup_grace_seconds)
                .map(|_| candidate.lab_id)
        })
        .collect();
    Ok(lab_ids.into_iter().collect())
}

/// Discovery carries only scalar deadline facts; mutation loads the full attempt
/// after taking the run and attempt locks and rechecks this same policy.
struct DeadlineCandidate {
    execution_attempt_id: Uuid,
    run_id: Uuid,
    lab_id: Uuid,
    created_at: Option<DateTime<Utc>>,
    facts: DeadlineFacts,
}

struct DeadlineCandidateDbRow {
    id: Uuid,
    run_id: Uuid,
    lab_id: Uuid,
    created_at: Option<DateTime<Utc>>,
    status: String,
    queue_expires_at: Option<DateTime<Utc>>,
    claimed_at: Option<DateTime<Utc>>,
    lease_expires_at: Option<DateTime<Utc>>,
    last_observed_at: Option<DateTime<Utc>>,
    started_at: Option<DateTime<Utc>>,
    max_execution_s: Option<i32>,
    runner_reconnect_grace_s: i32,
}

async fn list_attempt_reconciliation_source_rows(
    pool: &PgPool,
    lab_id: Option<Uuid>,
    now: DateTime<Utc>,
    startup_grace_seconds: i32,
) -> Result<Vec<DeadlineCandidate>, StoreError> {
    let rows = sqlx::query_as!(
        DeadlineCandidateDbRow,
        r#"
        SELECT ea.id, ea.run_id, r.lab_id, ea.created_at, ea.status,
               ea.queue_expires_at, ea.claimed_at, ea.lease_expires_at,
               ea.last_observed_at, ea.started_at, ea.max_execution_s,
               ea.runner_reconnect_grace_s
        FROM execution_attempts ea
        JOIN runs r ON r.id = ea.run_id
        WHERE (
                (r.status IN ('running', 'paused')
                 AND (
                    (r.status = 'running' AND ea.status = 'pending_placement')
                    OR (
                        ea.status IN ('dispatched', 'running', 'killing')
                        AND ea.dispatch_id IS NOT NULL
                    )
                 ))
                OR (
                    r.status IN ('killing', 'failed', 'killed')
                    AND ea.status = 'killing'
                    AND ea.dispatch_id IS NOT NULL
                )
              )
          AND ($1::uuid IS NULL OR r.lab_id = $1)
          AND (
              (ea.status = 'pending_placement' AND ea.queue_expires_at <= $2)
              OR (ea.status = 'dispatched'
                  AND ea.claimed_at <= $2 - make_interval(secs => GREATEST($3::int, 0)))
              OR (ea.status = 'killing'
                  AND COALESCE(ea.lease_expires_at, ea.last_observed_at)
                      <= $2 - make_interval(secs => GREATEST(ea.runner_reconnect_grace_s, 0)))
              OR (ea.status IN ('dispatched', 'running')
                  AND ea.lease_expires_at <= $2 - make_interval(secs => GREATEST(ea.runner_reconnect_grace_s, 0)))
              OR (ea.status = 'running' AND ea.max_execution_s IS NOT NULL
                  AND ea.started_at <= $2 - make_interval(secs => GREATEST(ea.max_execution_s, 0)))
          )
        ORDER BY ea.created_at ASC, ea.id ASC
        LIMIT $4
        "#,
        lab_id,
        now,
        startup_grace_seconds,
        DEADLINE_RECONCILIATION_BATCH_SIZE as i64,
    )
    .fetch_all(pool)
    .await?;

    rows.into_iter()
        .map(|row| {
            let status = parse_attempt_status(&row.status).ok_or_else(|| {
                StoreError::Conflict(format!(
                    "attempt {} has invalid status {}",
                    row.id, row.status
                ))
            })?;
            Ok(DeadlineCandidate {
                execution_attempt_id: row.id,
                run_id: row.run_id,
                lab_id: row.lab_id,
                created_at: row.created_at,
                facts: DeadlineFacts {
                    status,
                    queue_expires_at: row.queue_expires_at,
                    claimed_at: row.claimed_at,
                    lease_expires_at: row.lease_expires_at,
                    last_observed_at: row.last_observed_at,
                    started_at: row.started_at,
                    max_execution_seconds: row.max_execution_s,
                    runner_reconnect_grace_seconds: row.runner_reconnect_grace_s,
                },
            })
        })
        .collect()
}

async fn lock_due_attempts_for_run_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    attempt_ids: &[Uuid],
    now: DateTime<Utc>,
    startup_grace_seconds: i32,
) -> Result<Vec<AttemptDeadlineCandidateRow>, StoreError> {
    let run_status = sqlx::query_scalar!(
        "SELECT status FROM runs WHERE id = $1 FOR UPDATE SKIP LOCKED",
        run_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    if !matches!(
        run_status.as_deref(),
        Some("running" | "paused" | "killing" | "failed" | "killed")
    ) {
        return Ok(Vec::new());
    }
    let run_allows_only_killing = !matches!(run_status.as_deref(), Some("running" | "paused"));

    let rows = sqlx::query_as!(
        attempt_support::AttemptProjectionDbRow,
        r#"
        SELECT ea.id, ea.execution_plan_id, ea.run_id, ea.node_id, ea.parent_node_id, ea.parent_attempt_id,
        ea.runtime_call_id, ea.attempt_number, ea.status, ea.resolution, ea.materialized_node,
        ea.error_message, ea.started_at, ea.completed_at, ea.created_at, ea.dispatch_id,
        ea.dispatch_token, ea.claimed_connection_generation, ea.execution_backend, ea.workspace_id,
        ea.compute_pool_id, ea.compute_endpoint_id, ea.compute_endpoint_backend_id,
        ea.effective_cache_key, ea.pending_expansion, ea.expansion_state, ea.node_inputs,
        ea.placement_failures, ea.enqueued_at, ea.queue_expires_at, ea.queue_timeout_s, ea.priority,
        ea.claimed_at, ea.lease_expires_at, ea.system_retry_count, ea.block_retry_count, ea.system_retry_limit, ea.block_retry_limit,
        ea.backend_handle, ea.resource_allocation, ea.last_observed_at, ea.node_config,
        ea.node_environment, ea.code_bundle_ref, ea.input_artifact_ids, ea.placement_backends,
        ea.max_execution_s, ea.runner_reconnect_grace_s, ea.unschedulable_timeout_s,
        ea.kill_requested_at, ea.kill_error, NULL::uuid AS source_run_id
        FROM execution_attempts ea
        WHERE ea.run_id = $1
          AND ea.id = ANY($2)
          AND (
              ea.status = 'pending_placement'
              OR (
                  ea.status IN ('dispatched', 'running', 'killing')
                  AND ea.dispatch_id IS NOT NULL
              )
          )
        ORDER BY ea.created_at ASC, ea.id ASC
        FOR UPDATE OF ea SKIP LOCKED
        "#,
        run_id,
        attempt_ids
    )
    .fetch_all(&mut **tx)
    .await?;

    rows.into_iter()
        .filter_map(|row| {
            let attempt = match attempt_support::attempt_projection_from_db(row) {
                Ok(attempt) => attempt,
                Err(err) => return Some(Err(err)),
            };
            if run_allows_only_killing && attempt.status != AttemptStatus::Killing {
                return None;
            }
            // Pausing stops admission, not supervision of workers already
            // admitted. Preserve the paused queue's existing timeout policy.
            if run_status.as_deref() == Some("paused")
                && attempt.status == AttemptStatus::PendingPlacement
            {
                return None;
            }
            attempt_deadline_reason(&attempt, now, startup_grace_seconds)
                .map(|reason| Ok(AttemptDeadlineCandidateRow { reason, attempt }))
        })
        .collect()
}

fn record_deadline_progress(outcome: &mut AttemptDeadlineSweepOutcome, run_id: Uuid) {
    outcome.progress_count += 1;
    if !outcome.affected_run_ids.contains(&run_id) {
        outcome.affected_run_ids.push(run_id);
    }
}

fn validate_startup_grace_seconds(startup_grace_seconds: i32) -> Result<(), StoreError> {
    if startup_grace_seconds < 0 {
        return Err(StoreError::Conflict(
            "startup_grace_seconds cannot be negative".to_string(),
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct DeadlineFacts {
    status: AttemptStatus,
    queue_expires_at: Option<DateTime<Utc>>,
    claimed_at: Option<DateTime<Utc>>,
    lease_expires_at: Option<DateTime<Utc>>,
    last_observed_at: Option<DateTime<Utc>>,
    started_at: Option<DateTime<Utc>>,
    max_execution_seconds: Option<i32>,
    runner_reconnect_grace_seconds: i32,
}

impl From<&AttemptProjectionRow> for DeadlineFacts {
    fn from(attempt: &AttemptProjectionRow) -> Self {
        Self {
            status: attempt.status,
            queue_expires_at: attempt.queue_expires_at,
            claimed_at: attempt.claimed_at,
            lease_expires_at: attempt.lease_expires_at,
            last_observed_at: attempt.last_observed_at,
            started_at: attempt.started_at,
            max_execution_seconds: attempt.max_execution_seconds,
            runner_reconnect_grace_seconds: attempt.runner_reconnect_grace_seconds.unwrap_or(0),
        }
    }
}

fn attempt_deadline_reason(
    attempt: &AttemptProjectionRow,
    now: DateTime<Utc>,
    startup_grace_seconds: i32,
) -> Option<AttemptDeadlineReason> {
    DeadlineFacts::from(attempt).reason(now, startup_grace_seconds)
}

impl DeadlineFacts {
    fn reason(
        self,
        now: DateTime<Utc>,
        startup_grace_seconds: i32,
    ) -> Option<AttemptDeadlineReason> {
        if self.status == AttemptStatus::PendingPlacement {
            if self
                .queue_expires_at
                .is_some_and(|deadline| deadline <= now)
            {
                return Some(AttemptDeadlineReason::QueueTimeout);
            }
            return None;
        }

        if self.status == AttemptStatus::Dispatched
            && self.claimed_at.is_some_and(|claimed_at| {
                claimed_at + nonnegative_duration(startup_grace_seconds) <= now
            })
        {
            return Some(AttemptDeadlineReason::StartupGraceExpired);
        }

        if self.status == AttemptStatus::Killing
            && self
                .lease_expires_at
                .or(self.last_observed_at)
                .map(|anchor| anchor + nonnegative_duration(self.runner_reconnect_grace_seconds))
                .is_some_and(|deadline| deadline <= now)
        {
            return Some(AttemptDeadlineReason::CancellationConfirmationExpired);
        }

        if matches!(
            self.status,
            AttemptStatus::Dispatched | AttemptStatus::Running
        ) && self.lease_expires_at.is_some_and(|lease_expires_at| {
            lease_expires_at + nonnegative_duration(self.runner_reconnect_grace_seconds) <= now
        }) {
            return Some(AttemptDeadlineReason::RunnerReconnectGraceExpired);
        }

        if self.status == AttemptStatus::Running
            && self.started_at.is_some_and(|started_at| {
                self.max_execution_seconds.is_some_and(|max_seconds| {
                    started_at + nonnegative_duration(max_seconds) <= now
                })
            })
        {
            return Some(AttemptDeadlineReason::ExecutionWallClockExceeded);
        }

        None
    }
}

pub(super) fn reconnect_grace_duration(attempt: &AttemptProjectionRow) -> Duration {
    nonnegative_duration(attempt.runner_reconnect_grace_seconds.unwrap_or(0))
}

fn nonnegative_duration(seconds: i32) -> Duration {
    Duration::seconds(i64::from(seconds.max(0)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_attempt(status: AttemptStatus) -> AttemptProjectionRow {
        AttemptProjectionRow::minimal(
            Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap(),
            Uuid::parse_str("22222222-2222-3333-4444-555555555555").unwrap(),
            "node-a".to_string(),
            1,
            status,
            None,
        )
    }

    #[test]
    fn classifies_attempt_deadline_reasons_in_rust_core() {
        let now = DateTime::<Utc>::from_timestamp(100, 0).unwrap();

        let mut queued = test_attempt(AttemptStatus::PendingPlacement);
        queued.queue_expires_at = Some(DateTime::<Utc>::from_timestamp(99, 0).unwrap());
        assert_eq!(
            attempt_deadline_reason(&queued, now, 30),
            Some(AttemptDeadlineReason::QueueTimeout)
        );

        let mut starting = test_attempt(AttemptStatus::Dispatched);
        starting.claimed_at = Some(DateTime::<Utc>::from_timestamp(69, 0).unwrap());
        starting.lease_expires_at = Some(DateTime::<Utc>::from_timestamp(0, 0).unwrap());
        starting.runner_reconnect_grace_seconds = Some(60);
        assert_eq!(
            attempt_deadline_reason(&starting, now, 30),
            Some(AttemptDeadlineReason::StartupGraceExpired)
        );

        let mut disconnected = test_attempt(AttemptStatus::Running);
        disconnected.lease_expires_at = Some(DateTime::<Utc>::from_timestamp(39, 0).unwrap());
        disconnected.runner_reconnect_grace_seconds = Some(60);
        assert_eq!(
            attempt_deadline_reason(&disconnected, now, 30),
            Some(AttemptDeadlineReason::RunnerReconnectGraceExpired)
        );

        let mut over_budget = test_attempt(AttemptStatus::Running);
        over_budget.started_at = Some(DateTime::<Utc>::from_timestamp(39, 0).unwrap());
        over_budget.max_execution_seconds = Some(60);
        assert_eq!(
            attempt_deadline_reason(&over_budget, now, 30),
            Some(AttemptDeadlineReason::ExecutionWallClockExceeded)
        );

        let mut unconfirmed_kill = test_attempt(AttemptStatus::Killing);
        unconfirmed_kill.last_observed_at = Some(DateTime::<Utc>::from_timestamp(39, 0).unwrap());
        unconfirmed_kill.runner_reconnect_grace_seconds = Some(60);
        assert_eq!(
            attempt_deadline_reason(&unconfirmed_kill, now, 30),
            Some(AttemptDeadlineReason::CancellationConfirmationExpired)
        );
    }
    #[test]
    fn deadline_boundaries_preserve_precedence_and_cancel_anchor() {
        let now = DateTime::<Utc>::from_timestamp(100, 0).unwrap();
        let mut attempt = test_attempt(AttemptStatus::Running);
        attempt.lease_expires_at = Some(now);
        attempt.runner_reconnect_grace_seconds = Some(0);
        attempt.started_at = Some(now);
        attempt.max_execution_seconds = Some(0);
        assert_eq!(
            attempt_deadline_reason(&attempt, now, 30),
            Some(AttemptDeadlineReason::RunnerReconnectGraceExpired)
        );
        assert_eq!(
            attempt_deadline_reason(&attempt, now - Duration::milliseconds(1), 30),
            None
        );

        attempt.status = AttemptStatus::Killing;
        attempt.last_observed_at = Some(now - Duration::seconds(100));
        attempt.lease_expires_at = Some(now + Duration::seconds(1));
        assert_eq!(
            attempt_deadline_reason(&attempt, now, 30),
            None,
            "the live lease takes precedence over last observation"
        );
        attempt.lease_expires_at = None;
        assert_eq!(
            attempt_deadline_reason(&attempt, now, 30),
            Some(AttemptDeadlineReason::CancellationConfirmationExpired)
        );
        attempt.last_observed_at = None;
        assert_eq!(attempt_deadline_reason(&attempt, now, 30), None);
    }
}
