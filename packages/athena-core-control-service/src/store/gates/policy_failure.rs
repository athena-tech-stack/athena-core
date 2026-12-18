use super::*;

// Transaction-local attribution. The original store error remains intact for
// retry classification and callers; only its journal projection uses Failure.
#[derive(Debug)]
pub(super) struct PolicyEvaluationError {
    pub(super) error: StoreError,
    pub(super) trigger_event_id: Option<i64>,
    pub(super) gate_ids: Vec<Uuid>,
}

impl From<StoreError> for PolicyEvaluationError {
    fn from(error: StoreError) -> Self {
        Self {
            error,
            trigger_event_id: None,
            gate_ids: Vec::new(),
        }
    }
}

impl From<sqlx::Error> for PolicyEvaluationError {
    fn from(error: sqlx::Error) -> Self {
        StoreError::from(error).into()
    }
}

impl PolicyEvaluationError {
    pub(super) fn at_event(mut self, event_id: i64, gate_ids: Vec<Uuid>) -> Self {
        if self.trigger_event_id.is_none() {
            self.trigger_event_id = Some(event_id);
            self.gate_ids = gate_ids;
        }
        self
    }
}

pub(super) async fn settle_poisoned_policy_run(
    pool: &PgPool,
    run_id: Uuid,
    applied_sequence: i64,
    error: &PolicyEvaluationError,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let current_applied_sequence = sqlx::query_scalar!(
        "SELECT applied_sequence FROM run_policy_state \
         WHERE run_id = $1 FOR UPDATE",
        run_id,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("Run policy state is missing".to_string()))?;
    if current_applied_sequence != applied_sequence {
        tx.rollback().await?;
        return Ok(());
    }
    let status = sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        })?;
    let status = parse_run_status(&status)
        .ok_or_else(|| StoreError::Conflict(format!("run {run_id} has invalid status")))?;
    let trigger_event_id = if let Some(trigger_event_id) = error.trigger_event_id {
        trigger_event_id
    } else {
        // A shared batch failure is anchored to the next pending
        // journal item. Event-specific failures carry their exact ID above.
        let trigger_event_id = sqlx::query_scalar!(
            "SELECT id FROM events \
         WHERE run_id = $1 AND run_sequence > $2 \
         ORDER BY run_sequence LIMIT 1",
            run_id,
            applied_sequence,
        )
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| {
            StoreError::Conflict(format!(
            "run {run_id} policy failure has no trigger event after sequence {applied_sequence}"
        ))
        })?;
        trigger_event_id
    };
    let failure = Failure::known(
        FailureKind::Internal,
        "gate_evaluation_failed",
        error.error.to_string(),
    );
    insert_event_tx(
        &mut tx,
        run_id,
        "gate",
        None,
        None,
        serde_json::json!({
            "change": "error",
            "gate_ids": error.gate_ids,
            "trigger_event_id": trigger_event_id.to_string(),
            "failure": failure,
        }),
    )
    .await?;
    match status {
        RunStatus::Preparing | RunStatus::Created | RunStatus::Running | RunStatus::Paused => {
            transition_run_status(status, RunStatus::Failed)
                .map_err(|transition| StoreError::Conflict(transition.to_string()))?;
            update_run_status_tx(&mut tx, run_id, status, RunStatus::Failed, Some(&failure))
                .await?;
        }
        // A durable kill already owns terminalization. Policy evaluation does
        // not know whether physical cancellation completed, so it must settle
        // its poisoned event without stealing the cancellation reconciler's
        // specialized Killing -> Killed/Failed transition.
        RunStatus::Killing | RunStatus::Succeeded | RunStatus::Failed | RunStatus::Killed => {}
    }
    let available_sequence = sqlx::query_scalar!(
        "SELECT available_sequence FROM run_event_heads WHERE run_id = $1 FOR UPDATE",
        run_id,
    )
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query!(
        r#"
        UPDATE run_policy_state
        SET applied_sequence = $2,
            retry_count = 0,
            retry_after = NULL,
            last_error = $3,
            last_error_at = now(),
            last_applied_at = now(),
            updated_at = now()
        WHERE run_id = $1
        "#,
        run_id,
        available_sequence,
        failure.message,
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "UPDATE run_event_heads SET policy_pending = FALSE, updated_at = now() WHERE run_id = $1",
        run_id,
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attribution_preserves_the_original_error_and_infrastructure_retry() {
        let gate_id = Uuid::new_v4();
        let error = PolicyEvaluationError::from(sqlx::Error::PoolTimedOut)
            .at_event(42, vec![gate_id])
            .at_event(41, Vec::new());
        assert!(is_transient_infrastructure_error(&error.error));
        assert_eq!(error.gate_ids, vec![gate_id]);
        assert_eq!(error.trigger_event_id, Some(42));
        assert!(matches!(
            error.error,
            StoreError::Database(sqlx::Error::PoolTimedOut)
        ));
    }
}
