//! The sole durable run-scheduling boundary. Claims are short renewable leases;
//! waiting Runs keep a due time, not a resident task on every API replica.
//!
//! Mutations lock Lab -> policy -> Run -> schedule before other domain rows. Claim/renew/release
//! touch only the schedule, so takeover cannot race a fenced transaction and
//! never holds a connection across application or storage I/O.

use super::*;
use std::time::Duration as StdDuration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunSchedulerClaim {
    pub run_id: Uuid,
    pub owner_process_id: Uuid,
    pub generation: i64,
}

/// Scheduler code receives this bound store. All its mutation transactions
/// carry the claim, including calls through the ordinary domain store methods.
#[derive(Debug, Clone)]
pub struct RunSchedulerStore(PgCoreControlStore);

impl std::ops::Deref for RunSchedulerStore {
    type Target = PgCoreControlStore;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) enum RunMutationAuthority {
    /// User commands, worker callbacks and policy evaluation retain their own
    /// domain authorization. This is not an alternate run scheduler.
    #[default]
    Command,
    Scheduler(RunSchedulerClaim),
}

impl RunMutationAuthority {
    pub(crate) async fn begin_for_run(
        self,
        pool: &PgPool,
        run_id: Uuid,
    ) -> Result<Transaction<'static, Postgres>, StoreError> {
        if let Self::Scheduler(claim) = self {
            if claim.run_id != run_id {
                return Err(StoreError::RunSchedulerLeaseLost);
            }
        }
        self.begin(pool).await
    }

    pub(crate) async fn begin_for_attempt(
        self,
        pool: &PgPool,
        attempt_id: Uuid,
    ) -> Result<Transaction<'static, Postgres>, StoreError> {
        if matches!(self, Self::Scheduler(_)) {
            let run_id = sqlx::query_scalar!(
                "SELECT run_id FROM execution_attempts WHERE id = $1",
                attempt_id
            )
            .fetch_optional(pool)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "ExecutionAttempt",
                id: attempt_id,
            })?;
            return self.begin_for_run(pool, run_id).await;
        }
        self.begin(pool).await
    }

    pub(crate) async fn begin_for_runtime_call(
        self,
        pool: &PgPool,
        call_id: Uuid,
    ) -> Result<Transaction<'static, Postgres>, StoreError> {
        if matches!(self, Self::Scheduler(_)) {
            let run_id =
                sqlx::query_scalar!("SELECT run_id FROM runtime_calls WHERE id = $1", call_id)
                    .fetch_optional(pool)
                    .await?
                    .ok_or(StoreError::NotFound {
                        entity: "RuntimeCall",
                        id: call_id,
                    })?;
            return self.begin_for_run(pool, run_id).await;
        }
        self.begin(pool).await
    }

    pub(crate) async fn begin_for_output(
        self,
        pool: &PgPool,
        output_id: Uuid,
    ) -> Result<Transaction<'static, Postgres>, StoreError> {
        if matches!(self, Self::Scheduler(_)) {
            let run_id = sqlx::query_scalar!(
                "SELECT run_id FROM execution_outputs WHERE id = $1",
                output_id
            )
            .fetch_optional(pool)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "ExecutionOutput",
                id: output_id,
            })?;
            return self.begin_for_run(pool, run_id).await;
        }
        self.begin(pool).await
    }

    async fn begin(self, pool: &PgPool) -> Result<Transaction<'static, Postgres>, StoreError> {
        let mut tx = pool.begin().await?;
        if let Self::Scheduler(claim) = self {
            // A suspended/lost client must not retain the fencing row lock
            // forever. No scheduler transaction spans external I/O; PostgreSQL
            // bounds both a blocked statement and a client paused mid-command.
            sqlx::query!(
                "SELECT set_config('statement_timeout', '5000', true) AS statement_timeout, \
                        set_config('idle_in_transaction_session_timeout', '5000', true) AS idle_timeout"
            )
            .fetch_one(&mut *tx)
            .await?;
            // Keep the existing outer-scope and policy lock order. Publication
            // later takes the Lab fence, and policy evaluation/deletion takes
            // the policy row before the Run. Taking either after the Run here
            // could deadlock a scheduler against those ordinary commands.
            sqlx::query_scalar!(
                "SELECT labs.id FROM labs JOIN runs ON runs.lab_id = labs.id \
                 WHERE runs.id = $1 FOR KEY SHARE OF labs",
                claim.run_id,
            )
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(StoreError::RunSchedulerLeaseLost)?;
            sqlx::query_scalar!(
                "SELECT run_id FROM run_policy_state WHERE run_id = $1 FOR UPDATE",
                claim.run_id,
            )
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(StoreError::RunSchedulerLeaseLost)?;
            sqlx::query_scalar!("SELECT id FROM runs WHERE id = $1 FOR UPDATE", claim.run_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or(StoreError::RunSchedulerLeaseLost)?;
            lock_schedule_claim_tx(&mut tx, claim).await?;
        }
        Ok(tx)
    }
}

fn duration_ms(duration: StdDuration) -> Result<i64, StoreError> {
    i64::try_from(duration.as_millis())
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| {
            StoreError::Validation("scheduler duration must be positive milliseconds".into())
        })
}

impl PgCoreControlStore {
    pub fn for_run_scheduler(&self, claim: RunSchedulerClaim) -> RunSchedulerStore {
        let mut store = self.clone();
        store.run_mutation_authority = RunMutationAuthority::Scheduler(claim);
        RunSchedulerStore(store)
    }

    /// Use for application-owned publication transactions as well as domain
    /// commands. A scheduler-bound store always checks the same durable fence.
    pub async fn begin_run_mutation(
        &self,
        run_id: Uuid,
    ) -> Result<Transaction<'static, Postgres>, StoreError> {
        self.run_mutation_authority
            .begin_for_run(&self.pool, run_id)
            .await
    }

    /// One bounded indexed query per replica, independent of active-run count.
    /// Claims are only requested for the caller's available scheduling capacity.
    pub async fn claim_due_runs(
        &self,
        owner_process_id: Uuid,
        limit: i64,
        lease_ttl: StdDuration,
    ) -> Result<Vec<RunSchedulerClaim>, StoreError> {
        if !(1..=256).contains(&limit) {
            return Err(StoreError::Validation(
                "run claim batch must be between 1 and 256".into(),
            ));
        }
        let ttl_ms = duration_ms(lease_ttl)?;
        let rows = sqlx::query_as!(
            RunSchedulerClaim,
            r#"
            WITH due AS MATERIALIZED (
                SELECT run_id FROM run_schedules
                WHERE available_at <= statement_timestamp()
                ORDER BY available_at, run_id
                LIMIT $2
                FOR UPDATE SKIP LOCKED
            )
            UPDATE run_schedules schedule
            SET owner_process_id = $1,
                generation = schedule.generation + 1,
                lease_expires_at = clock_timestamp() + $3 * INTERVAL '1 millisecond'
            FROM due WHERE schedule.run_id = due.run_id
            RETURNING schedule.run_id, schedule.owner_process_id AS "owner_process_id!",
                      schedule.generation
            "#,
            owner_process_id,
            limit,
            ttl_ms as f64,
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    /// Renew and capture the wake generation before observing domain state.
    /// Completion may acknowledge only that observed generation.
    pub async fn renew_run_schedule(
        &self,
        claim: RunSchedulerClaim,
        lease_ttl: StdDuration,
    ) -> Result<i64, StoreError> {
        let ttl_ms = duration_ms(lease_ttl)?;
        let mut tx = self.pool.begin().await?;
        let observed = lock_schedule_claim_tx(&mut tx, claim).await?;
        let renewed = sqlx::query!(
            r#"UPDATE run_schedules
               SET lease_expires_at = clock_timestamp() + $4 * INTERVAL '1 millisecond'
               WHERE run_id = $1 AND owner_process_id = $2 AND generation = $3
                 AND lease_expires_at > clock_timestamp()"#,
            claim.run_id,
            claim.owner_process_id,
            claim.generation,
            ttl_ms as f64,
        )
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if renewed == 0 {
            return Err(StoreError::RunSchedulerLeaseLost);
        }
        tx.commit().await?;
        Ok(observed)
    }

    /// Park (None) or schedule a timed recheck. A concurrent wake wins over
    /// either choice, including a terminal acknowledgement.
    pub async fn finish_run_schedule(
        &self,
        claim: RunSchedulerClaim,
        observed_wake_generation: i64,
        retry_after: Option<StdDuration>,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        finish_run_schedule_tx(&mut tx, claim, observed_wake_generation, retry_after, 0).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Infrastructure retries keep bounded exponential backoff across owner
    /// changes. Claim release and the retry deadline commit together.
    pub async fn defer_run_schedule(
        &self,
        claim: RunSchedulerClaim,
        observed_wake_generation: i64,
        base: StdDuration,
        maximum: StdDuration,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        lock_schedule_claim_tx(&mut tx, claim).await?;
        let errors = sqlx::query_scalar!(
            r#"UPDATE run_schedules SET consecutive_errors = LEAST(consecutive_errors + 1, 31)
               WHERE run_id = $1 AND owner_process_id = $2 AND generation = $3
                 AND lease_expires_at > clock_timestamp()
               RETURNING consecutive_errors"#,
            claim.run_id,
            claim.owner_process_id,
            claim.generation,
        )
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::RunSchedulerLeaseLost)?;
        let delay = super::transient_retry_delay(base, maximum, errors as u32, claim.run_id);
        finish_run_schedule_tx(
            &mut tx,
            claim,
            observed_wake_generation,
            Some(delay),
            errors,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Graceful shutdown/retry makes the claim immediately available. A dead
    /// process needs no cleanup: its persisted due work is claimable at expiry.
    pub async fn release_run_schedule(&self, claim: RunSchedulerClaim) -> Result<(), StoreError> {
        self.finish_run_schedule(claim, -1, None).await
    }
}

async fn finish_run_schedule_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: RunSchedulerClaim,
    observed_wake_generation: i64,
    retry_after: Option<StdDuration>,
    consecutive_errors: i32,
) -> Result<(), StoreError> {
    let retry_ms = retry_after
        .map(duration_ms)
        .transpose()?
        .map(|ms| ms as f64);
    lock_schedule_claim_tx(tx, claim).await?;
    let updated = sqlx::query!(
        r#"
            UPDATE run_schedules
            SET owner_process_id = NULL, lease_expires_at = NULL,
                consecutive_errors = $6,
                next_tick_at = CASE
                    WHEN wake_generation <> $4 THEN clock_timestamp()
                    WHEN $5::double precision IS NULL THEN NULL
                    ELSE clock_timestamp() + $5 * INTERVAL '1 millisecond'
                END
            WHERE run_id = $1 AND owner_process_id = $2 AND generation = $3
              AND lease_expires_at > clock_timestamp()
            "#,
        claim.run_id,
        claim.owner_process_id,
        claim.generation,
        observed_wake_generation,
        retry_ms,
        consecutive_errors,
    )
    .execute(&mut **tx)
    .await?
    .rows_affected();
    if updated == 0 {
        return Err(StoreError::RunSchedulerLeaseLost);
    }
    Ok(())
}

/// Check expiry after the row lock is acquired, including when an operation
/// waited behind an unchanged locked tuple. An UPDATE predicate alone could
/// otherwise use a pre-wait clock observation and resurrect an expired lease.
async fn lock_schedule_claim_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: RunSchedulerClaim,
) -> Result<i64, StoreError> {
    sqlx::query_scalar!(
        r#"WITH owned AS MATERIALIZED (
               SELECT wake_generation, lease_expires_at FROM run_schedules
               WHERE run_id = $1 AND owner_process_id = $2 AND generation = $3
               FOR UPDATE
           )
           SELECT wake_generation AS "wake_generation!" FROM owned
           WHERE lease_expires_at > clock_timestamp()"#,
        claim.run_id,
        claim.owner_process_id,
        claim.generation,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::RunSchedulerLeaseLost)
}
