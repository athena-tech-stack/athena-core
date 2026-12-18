//! One admission interface for every outbound inference attempt. PostgreSQL
//! coordinates replicas; the existing driver still owns waiting, Stop, retries,
//! and execution. A request is registered only when its context is prepared.

use super::*;
use crate::session_fanout::InferenceAdmissionChange;
use athena_core_control_service::store::inference_admission::{
    self as store, Admission, AdmissionRequest,
};

pub(super) struct Receipt {
    id: Option<Uuid>,
    estimated_tokens: i64,
}

impl Receipt {
    pub(super) async fn observe(&self, pool: &PgPool, outcome: &AwaitTaskOutcome) {
        let usage = match outcome {
            AwaitTaskOutcome::Finished(TaskOutcome::ModelTurn(result)) => result.usage.as_ref(),
            AwaitTaskOutcome::Finished(TaskOutcome::Compaction(result)) => result.usage.as_ref(),
            _ => None,
        };
        let Some(usage) = usage else { return };
        let observed = usage
            .input_tokens
            .saturating_add(usage.cache_read_tokens)
            .saturating_add(usage.cache_write_tokens);
        tracing::info!(admission_id = ?self.id, estimated_tokens = self.estimated_tokens, observed_input_tokens = observed, "inference admission usage observed");
        if let Some(id) = self.id {
            match i64::try_from(observed) {
                Ok(tokens) => {
                    if let Err(error) = store::observe(pool, id, tokens).await {
                        // Calibration is observational. A logging failure must not
                        // discard a successful model response or trigger a replay.
                        tracing::warn!(%error, admission_id = %id, "inference admission observation could not be recorded");
                    }
                }
                Err(_) => {
                    tracing::warn!(admission_id = %id, "inference observation exceeds accounting range")
                }
            }
        }
    }
}

/// Reserve the full-context input estimate directly, with a minimum of one token.
pub(super) fn reserved_input_tokens(estimated_input: i64) -> i64 {
    estimated_input.max(1)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn admit(
    pool: &PgPool,
    gateway: &RuntimeWorkerGateway,
    claim: &runtime_claims::TranscriptDriverClaim,
    directive_id: Uuid,
    route_id: Uuid,
    estimated_tokens: i64,
    driver_stop: &tokio_util::sync::CancellationToken,
) -> Result<Option<Receipt>, StoreError> {
    let request = AdmissionRequest {
        id: Uuid::new_v4(),
        claim,
        directive_id,
        route_id,
        estimated_tokens,
    };
    let mut changes = gateway
        .session_fanout()
        .map(|fanout| fanout.subscribe_inference_admission_changes());
    let result = wait(pool, &request, &mut changes, driver_stop).await;
    if !matches!(result, Ok(Some(_))) {
        // Ownership fencing also makes this row ineligible if cleanup cannot
        // reach PostgreSQL. Never delete an already admitted receipt.
        if let Err(error) = store::cancel_waiting(pool, request.id).await {
            tracing::warn!(%error, admission_id = %request.id, "inference waiter cleanup deferred to ownership expiry");
        }
    }
    result
}

async fn wait(
    pool: &PgPool,
    request: &AdmissionRequest<'_>,
    changes: &mut Option<tokio::sync::broadcast::Receiver<InferenceAdmissionChange>>,
    driver_stop: &tokio_util::sync::CancellationToken,
) -> Result<Option<Receipt>, StoreError> {
    loop {
        if driver_stop.is_cancelled() {
            return Err(supervisor::driver_stopped_error());
        }
        let (admission, reconciled) = match store::try_admit(pool, request).await {
            Ok(admission) => (admission, false),
            Err(StoreError::Database(error)) => {
                // COMMIT may have succeeded before its acknowledgement was lost.
                // The stable request ID makes one repeat an idempotent status
                // reconciliation rather than a second reservation.
                tracing::warn!(%error, admission_id = %request.id, "reconciling ambiguous inference admission commit");
                (store::try_admit(pool, request).await?, true)
            }
            Err(error) => return Err(error),
        };
        match admission {
            Admission::UpstreamManaged => {
                return Ok(Some(Receipt {
                    id: None,
                    estimated_tokens: request.estimated_tokens,
                }))
            }
            Admission::Admitted {
                queued_at,
                admitted_at,
            } => {
                return finish_admission(pool, request, driver_stop, Some((queued_at, admitted_at)))
                    .await
            }
            Admission::Interrupted => return Ok(None),
            Admission::RouteChanged => return Err(StoreError::TurnModelSnapshotChanged),
            Admission::AlreadyAdmitted if reconciled => {
                return finish_admission(pool, request, driver_stop, None).await
            }
            Admission::AlreadyAdmitted => {
                return Err(StoreError::Conflict(
                    "inference admission receipt was already consumed".into(),
                ))
            }
            Admission::Waiting { pool_key, ready_at } => {
                let changes = changes.as_mut().ok_or_else(|| {
                    StoreError::Internal(
                        "inference admission waiting requires session notification fanout".into(),
                    )
                })?;
                // Subscribe before the first durable read. Notifications,
                // reconnect/lag signals, and quota/ownership deadlines all
                // lead back through the same fenced admission transaction.
                let millis = (ready_at - chrono::Utc::now()).num_milliseconds();
                let deadline =
                    tokio::time::sleep(std::time::Duration::from_millis(millis.max(0) as u64));
                tokio::pin!(deadline);
                loop {
                    tokio::select! {
                        biased;
                        _ = driver_stop.cancelled() => return Err(supervisor::driver_stopped_error()),
                        _ = &mut deadline => break,
                        changed = changes.recv() => match changed {
                            Ok(InferenceAdmissionChange::Pool(key)) if key == pool_key => break,
                            Ok(InferenceAdmissionChange::Resync) => break,
                            Ok(_) => {},
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => break,
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => return Err(StoreError::Internal(
                                "inference admission notification stream closed".into()
                            )),
                        },
                    }
                }
            }
        }
    }
}

async fn finish_admission(
    pool: &PgPool,
    request: &AdmissionRequest<'_>,
    driver_stop: &tokio_util::sync::CancellationToken,
    timing: Option<(chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>)>,
) -> Result<Option<Receipt>, StoreError> {
    if driver_stop.is_cancelled() {
        return Err(supervisor::driver_stopped_error());
    }
    if !queue::runtime_assignment_allowed(
        pool,
        request.claim,
        request.claim.transcript_id,
        request.directive_id,
    )
    .await?
    {
        return Ok(None);
    }
    let current_route = sqlx::query_scalar!(
        "SELECT model_route_id FROM session_transcripts WHERE id = $1",
        request.claim.transcript_id
    )
    .fetch_one(pool)
    .await?;
    if current_route != request.route_id {
        return Err(StoreError::TurnModelSnapshotChanged);
    }
    tracing::info!(
        admission_id = %request.id,
        estimated_tokens = request.estimated_tokens,
        wait_ms = timing.map(|(queued_at, admitted_at)| (admitted_at - queued_at).num_milliseconds()),
        reconciled = timing.is_none(),
        "inference request admitted"
    );
    Ok(Some(Receipt {
        id: Some(request.id),
        estimated_tokens: request.estimated_tokens,
    }))
}
