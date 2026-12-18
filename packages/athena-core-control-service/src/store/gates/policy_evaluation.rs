//! Durable gate-policy batch claiming, evaluation, and failure disposition.

use super::policy_failure::{settle_poisoned_policy_run, PolicyEvaluationError};
use super::*;

pub(crate) async fn next_policy_evaluation_at(
    pool: &PgPool,
) -> Result<Option<DateTime<Utc>>, StoreError> {
    // Only claims skip locked rows. Deadline reads must still see committed
    // work while another transaction holds a lock without consuming it.
    Ok(sqlx::query_scalar!(
        r#"
        SELECT COALESCE(policy.retry_after, NOW()) AS "ready_at!"
        FROM run_policy_state policy
        JOIN run_event_heads head ON head.run_id = policy.run_id
        WHERE head.policy_pending AND policy.applied_sequence < head.available_sequence
        ORDER BY policy.retry_after NULLS FIRST, head.updated_at, policy.run_id
        LIMIT 1
        "#
    )
    .fetch_optional(pool)
    .await?)
}

pub(crate) async fn evaluate_next_policy_batch(
    pool: &PgPool,
    batch_size: i64,
) -> Result<Option<PolicyEvaluationBatchOutcome>, StoreError> {
    let mut tx = pool.begin().await?;
    let state = sqlx::query!(
        r#"
        SELECT
            policy.run_id,
            policy.applied_sequence,
            policy.retry_count,
            head.available_sequence
        FROM run_policy_state policy
        JOIN run_event_heads head ON head.run_id = policy.run_id
        WHERE head.policy_pending
          AND policy.applied_sequence < head.available_sequence
          AND (policy.retry_after IS NULL OR policy.retry_after <= NOW())
        ORDER BY policy.retry_after NULLS FIRST, head.updated_at, policy.run_id
        FOR UPDATE OF policy SKIP LOCKED
        LIMIT 1
        "#
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(state) = state else {
        tx.rollback().await?;
        return Ok(None);
    };
    let run_id = state.run_id;
    let applied_sequence = state.applied_sequence;
    let retry_count = state.retry_count;
    let available_sequence = state.available_sequence;
    match evaluate_claimed_policy_batch_tx(
        &mut tx,
        run_id,
        applied_sequence,
        available_sequence,
        batch_size,
    )
    .await
    {
        Ok(outcome) => {
            tx.commit().await?;
            Ok(Some(outcome))
        }
        Err(error) => {
            tx.rollback().await?;
            if is_transient_infrastructure_error(&error.error) {
                record_policy_failure(pool, run_id, applied_sequence, retry_count, &error.error)
                    .await?;
            } else {
                settle_poisoned_policy_run(pool, run_id, applied_sequence, &error).await?;
            }
            Err(error.error)
        }
    }
}

async fn evaluate_claimed_policy_batch_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    applied_sequence: i64,
    available_sequence: i64,
    batch_size: i64,
) -> Result<PolicyEvaluationBatchOutcome, PolicyEvaluationError> {
    // The caller already owns the policy row. Run deletion uses
    // policy -> Run -> cascading Gate deletion, so take the same Run fence
    // before evaluation can lock any matching Gate.
    sqlx::query_scalar!("SELECT id FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        })?;
    let events = sqlx::query!(
        r#"
        SELECT
            id,
            run_id,
            run_sequence,
            execution_attempt_id,
            event_type,
            event_name,
            node_id,
            payload,
            created_at
        FROM events
        WHERE run_id = $1
          AND run_sequence > $2
          AND run_sequence <= $3
        ORDER BY run_sequence
        LIMIT $4
        "#,
        run_id,
        applied_sequence,
        available_sequence,
        batch_size.clamp(1, 512),
    )
    .fetch_all(&mut **tx)
    .await?;
    if events.is_empty() {
        return Err(StoreError::Conflict(format!(
            "run {} event journal has a gap after sequence {}",
            run_id, applied_sequence
        ))
        .into());
    }
    let from_sequence = events.first().expect("non-empty batch").run_sequence;
    let through_sequence = events.last().expect("non-empty batch").run_sequence;
    let mut evaluations = Vec::with_capacity(events.len());
    for row in events {
        let event = event_projection_row_from_tuple((
            row.id,
            row.run_id,
            row.run_sequence,
            row.execution_attempt_id,
            row.event_type,
            row.event_name,
            row.node_id,
            row.payload,
            row.created_at,
        ));
        let trigger_event_id = event.id;
        evaluations.push(
            evaluate_gate_event_tx(&mut *tx, event)
                .await
                .map_err(|error| error.at_event(trigger_event_id, Vec::new()))?,
        );
    }
    sqlx::query!(
        r#"
        UPDATE run_policy_state
        SET applied_sequence = $2,
            retry_count = 0,
            retry_after = NULL,
            last_error = NULL,
            last_error_at = NULL,
            last_applied_at = NOW(),
            updated_at = NOW()
        WHERE run_id = $1
        "#,
        run_id,
        through_sequence,
    )
    .execute(&mut **tx)
    .await?;
    // Enqueue itself creates a policy event. Wake the pool at commit only
    // once dispatch can cross the policy barrier, including after a resume.
    sqlx::query!(
        r#"
        WITH advanced AS (
            UPDATE run_event_heads
            SET policy_pending = (available_sequence > $2),
                updated_at = NOW()
            WHERE run_id = $1
            RETURNING run_id, policy_pending
        ), ready_pools AS (
            SELECT DISTINCT a.compute_pool_id
            FROM advanced
            JOIN runs r ON r.id = advanced.run_id
            JOIN execution_attempts a ON a.run_id = r.id
            WHERE NOT advanced.policy_pending AND r.status = 'running'
              AND a.status = 'pending_placement' AND a.compute_pool_id IS NOT NULL
        )
        SELECT pg_notify('athena_pool_work', compute_pool_id::text) FROM ready_pools
        "#,
        run_id,
        through_sequence,
    )
    .execute(&mut **tx)
    .await?;
    Ok(PolicyEvaluationBatchOutcome {
        run_id,
        from_sequence,
        through_sequence,
        evaluations,
    })
}

async fn record_policy_failure(
    pool: &PgPool,
    run_id: Uuid,
    applied_sequence: i64,
    previous_retry_count: i32,
    error: &StoreError,
) -> Result<(), StoreError> {
    let consecutive_errors = u32::try_from(previous_retry_count.max(0))
        .unwrap_or(u32::MAX)
        .saturating_add(1);
    let delay = super::super::transient_retry_delay(
        std::time::Duration::from_millis(250),
        std::time::Duration::from_secs(30),
        consecutive_errors,
        run_id,
    );
    let delay_ms = i64::try_from(delay.as_millis()).unwrap_or(30_000);
    let retry_after = Utc::now() + Duration::milliseconds(delay_ms);
    let message = error.to_string().chars().take(2_000).collect::<String>();
    sqlx::query!(
        r#"
        UPDATE run_policy_state
        SET retry_count = retry_count + 1,
            retry_after = $3,
            last_error = $4,
            last_error_at = NOW(),
            updated_at = NOW()
        WHERE run_id = $1
          AND applied_sequence = $2
        "#,
        run_id,
        applied_sequence,
        retry_after,
        message,
    )
    .execute(pool)
    .await?;
    Ok(())
}
