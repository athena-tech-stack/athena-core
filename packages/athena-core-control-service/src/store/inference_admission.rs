//! Pool-serialized inference admission. The driver keeps ownership of work;
//! only queue metadata, finish tags, and recent reservations are stored here.

use athena_core_control::inference_admission::{Decision, Limits, Request, Reservation, Scheduler};
use chrono::{DateTime, Utc};
use sqlx::{types::Json, PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::{session_lifecycle, session_runtime_claims, StoreError};
use session_runtime_claims::TranscriptDriverClaim;

pub const NOTIFY_CHANNEL: &str = "athena_inference_admission";

pub struct AdmissionRequest<'a> {
    pub id: Uuid,
    pub claim: &'a TranscriptDriverClaim,
    pub directive_id: Uuid,
    pub route_id: Uuid,
    pub estimated_tokens: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Admission {
    /// Team-owned connections can delegate admission to their upstream. Every
    /// installation route is required to name a pool in the bootstrap manifest.
    UpstreamManaged,
    Admitted {
        queued_at: DateTime<Utc>,
        admitted_at: DateTime<Utc>,
    },
    Waiting {
        pool_key: String,
        ready_at: DateTime<Utc>,
    },
    Interrupted,
    RouteChanged,
    AlreadyAdmitted,
}

#[derive(sqlx::FromRow)]
struct PoolRow {
    requests_per_minute: Option<i64>,
    tokens_per_minute: Option<i64>,
    scheduler: Json<Scheduler>,
    is_active: bool,
}

#[derive(sqlx::FromRow)]
struct WaitingRow {
    id: Uuid,
    user_id: Uuid,
    estimated_tokens: i64,
    lease_expires_at: DateTime<Utc>,
}

#[derive(sqlx::FromRow)]
struct ReservationRow {
    admitted_at: DateTime<Utc>,
    estimated_tokens: i64,
}

async fn persist_scheduler(
    tx: &mut Transaction<'_, Postgres>,
    key: &str,
    state: &Scheduler,
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE inference_quota_pools SET scheduler = $2 WHERE key = $1",
        key,
        Json(state) as _,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Lock order is the existing session -> transcript lifecycle order, then the
/// pool. Other drivers' ownership is read without locking their transcripts.
/// A successful receipt can only be consumed once, even if callers retry after
/// a lost database reply. No transaction remains open while waiting or sending.
pub async fn try_admit(
    pool: &PgPool,
    request: &AdmissionRequest<'_>,
) -> Result<Admission, StoreError> {
    if request.estimated_tokens <= 0 {
        return Err(StoreError::Validation(
            "inference reservation must be positive".into(),
        ));
    }
    let mut tx = pool.begin().await?;
    session_lifecycle::lock_active_transcript(&mut tx, request.claim.transcript_id).await?;
    session_runtime_claims::require_transcript_claim_tx(
        &mut tx,
        request.claim,
        request.claim.transcript_id,
    )
    .await?;
    let facts = sqlx::query!(
        "SELECT transcript.user_id, transcript.model_route_id, route.quota_pool_key, connection.scope, \
                (source.status = 'processing' AND source.kind <> 'interrupt' AND NOT EXISTS ( \
                    SELECT 1 FROM session_directives interrupt \
                    WHERE interrupt.transcript_id = transcript.id AND interrupt.kind = 'interrupt' \
                      AND interrupt.status IN ('pending', 'processing') \
                )) AS \"allowed!\" \
         FROM session_transcripts transcript \
         JOIN model_routes route ON route.id = transcript.model_route_id \
         JOIN inference_connections connection ON connection.id = route.inference_connection_id \
         JOIN session_directives source ON source.id = $2 AND source.transcript_id = transcript.id \
         WHERE transcript.id = $1",
        request.claim.transcript_id, request.directive_id,
    ).fetch_one(&mut *tx).await?;
    if facts.model_route_id != request.route_id {
        tx.rollback().await?;
        return Ok(Admission::RouteChanged);
    }
    if !facts.allowed {
        tx.rollback().await?;
        return Ok(Admission::Interrupted);
    }
    let Some(key) = facts.quota_pool_key else {
        if facts.scope == "installation" {
            return Err(StoreError::Conflict(
                "installation inference route has no quota pool".into(),
            ));
        }
        tx.commit().await?;
        return Ok(Admission::UpstreamManaged);
    };
    let row = sqlx::query_as!(
        PoolRow,
        "SELECT requests_per_minute, tokens_per_minute, scheduler AS \"scheduler: Json<Scheduler>\", is_active \
         FROM inference_quota_pools WHERE key = $1 FOR UPDATE",
        &key,
    )
    .fetch_one(&mut *tx)
    .await?;
    let (Some(rpm), Some(tpm)) = (row.requests_per_minute, row.tokens_per_minute) else {
        return Err(StoreError::Conflict(format!(
            "inference quota pool {key:?} requires verified RPM/TPM configuration"
        )));
    };
    if !row.is_active {
        return Err(StoreError::Conflict(format!(
            "inference quota pool {key:?} is unavailable"
        )));
    }
    if request.estimated_tokens > tpm {
        return Err(StoreError::Conflict(format!(
            "inference request reserves {} tokens but pool {key:?} permits {tpm} tokens per minute",
            request.estimated_tokens
        )));
    }
    // Read the database clock after obtaining the pool lock. Transaction-start
    // timestamps would permit stale reservations after lock contention.
    let now = sqlx::query_scalar!("SELECT clock_timestamp() AS \"now!\"")
        .fetch_one(&mut *tx)
        .await?;
    // Never let ownership cleanup erase an unexpired admission receipt.
    sqlx::query!(
        "DELETE FROM inference_admission_requests request \
         WHERE request.pool_key = $1 \
           AND (request.admitted_at IS NULL OR request.admitted_at <= $2::timestamptz - interval '60 seconds') \
           AND NOT EXISTS ( \
             SELECT 1 FROM session_transcript_runtime_claims claim \
             JOIN session_transcripts transcript ON transcript.id = claim.transcript_id \
             JOIN athena_sessions session ON session.id = transcript.session_id \
             JOIN session_directives directive ON directive.id = request.directive_id \
             WHERE claim.transcript_id = request.transcript_id AND claim.claim_token = request.claim_token \
               AND claim.lease_expires_at > $2 AND transcript.ended_at IS NULL \
               AND session.archived_at IS NULL AND session.archive_operation_id IS NULL \
               AND transcript.lifecycle_generation = claim.lifecycle_generation \
               AND session.lifecycle_generation = claim.lifecycle_generation \
               AND transcript.model_route_id = request.route_id AND directive.status = 'processing' \
               AND NOT EXISTS (SELECT 1 FROM session_directives interrupt \
                 WHERE interrupt.transcript_id = transcript.id AND interrupt.kind = 'interrupt' \
                   AND interrupt.status IN ('pending', 'processing')) \
           )",
        &key, now,
    ).execute(&mut *tx).await?;
    sqlx::query!(
        "INSERT INTO inference_admission_requests \
         (id, pool_key, transcript_id, directive_id, claim_token, route_id, user_id, estimated_tokens) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT (id) DO NOTHING",
        request.id, &key, request.claim.transcript_id, request.directive_id,
        request.claim.claim_token, request.route_id, facts.user_id, request.estimated_tokens,
    ).execute(&mut *tx).await?;
    let own = sqlx::query!(
        "SELECT pool_key, transcript_id, directive_id, claim_token, route_id, estimated_tokens, queued_at, admitted_at \
         FROM inference_admission_requests WHERE id = $1",
        request.id,
    ).fetch_one(&mut *tx).await?;
    if own.pool_key != key
        || own.transcript_id != request.claim.transcript_id
        || own.directive_id != request.directive_id
        || own.claim_token != request.claim.claim_token
        || own.route_id != request.route_id
        || own.estimated_tokens != request.estimated_tokens
    {
        return Err(StoreError::Conflict(
            "inference admission identity was reused with different inputs".into(),
        ));
    }
    if own.admitted_at.is_some() {
        tx.commit().await?;
        return Ok(Admission::AlreadyAdmitted);
    }
    let waiting = sqlx::query_as!(
        WaitingRow,
        "SELECT request.id, request.user_id, request.estimated_tokens, claim.lease_expires_at \
         FROM inference_admission_requests request \
         JOIN session_transcript_runtime_claims claim ON claim.transcript_id = request.transcript_id \
           AND claim.claim_token = request.claim_token \
         WHERE request.pool_key = $1 AND request.admitted_at IS NULL ORDER BY request.queued_at, request.id",
        &key,
    )
    .fetch_all(&mut *tx)
    .await?;
    // A crashed selected owner may emit no wake. The earliest live ownership
    // expiry is a real scheduling event and bounds every wait in this pool.
    let ownership_deadline = waiting
        .iter()
        .map(|row| row.lease_expires_at)
        .min()
        .ok_or_else(|| StoreError::TranscriptRuntimeClaimLost)?;
    let waiting: Vec<_> = waiting
        .into_iter()
        .map(|row| Request {
            id: row.id,
            user_id: row.user_id,
            tokens: row.estimated_tokens,
        })
        .collect();
    let reservations = sqlx::query_as!(
        ReservationRow,
        "SELECT admitted_at AS \"admitted_at!\", estimated_tokens FROM inference_admission_requests \
         WHERE pool_key = $1 AND admitted_at > $2::timestamptz - interval '60 seconds' ORDER BY admitted_at",
        &key,
        now,
    )
    .fetch_all(&mut *tx)
    .await?;
    let reservations: Vec<_> = reservations
        .into_iter()
        .map(|row| Reservation {
            // Round receipts up to the scheduler's millisecond resolution so
            // expiration never releases quota a fraction early.
            admitted_at_ms: row.admitted_at.timestamp_millis()
                + i64::from(row.admitted_at.timestamp_subsec_micros() % 1000 != 0),
            tokens: row.estimated_tokens,
        })
        .collect();
    let mut scheduler = row.scheduler.0;
    let decision = scheduler.select(
        now.timestamp_millis(),
        Limits {
            requests_per_minute: rpm,
            tokens_per_minute: tpm,
        },
        &waiting,
        &reservations,
    );
    let result = match decision {
        Decision::Selected {
            request_id,
            ready_at_ms,
        } if request_id == request.id && ready_at_ms <= now.timestamp_millis() => {
            let selected = *waiting
                .iter()
                .find(|item| item.id == request.id)
                .expect("selected own request");
            scheduler.admitted(selected);
            let admitted_at = sqlx::query_scalar!(
                "UPDATE inference_admission_requests SET admitted_at = clock_timestamp() \
                 WHERE id = $1 RETURNING admitted_at AS \"admitted_at!\"",
                request.id,
            )
            .fetch_one(&mut *tx)
            .await?;
            Admission::Admitted {
                queued_at: own.queued_at,
                admitted_at,
            }
        }
        Decision::Selected { ready_at_ms, .. } => Admission::Waiting {
            pool_key: key.clone(),
            ready_at: if ready_at_ms > now.timestamp_millis() {
                DateTime::from_timestamp_millis(ready_at_ms)
                    .ok_or_else(|| {
                        StoreError::Internal("inference admission deadline overflowed".into())
                    })?
                    .min(ownership_deadline)
            } else {
                // Another request owns the selection and can run now. Its
                // admission/cancellation will notify this waiter; do not spin.
                ownership_deadline
            },
        },
        Decision::InvalidCost { request_id } if request_id == request.id => {
            return Err(StoreError::Conflict(
                "inference request exceeds the configured quota pool".into(),
            ));
        }
        Decision::InvalidCost { .. } | Decision::Empty => Admission::Waiting {
            pool_key: key.clone(),
            ready_at: ownership_deadline,
        },
    };
    persist_scheduler(&mut tx, &key, &scheduler).await?;
    tx.commit().await?;
    Ok(result)
}

/// Only pending work is cancelled. A sent/ambiguous attempt consumes its full
/// reservation until expiry, independently of transcript deletion or Stop.
pub async fn cancel_waiting(pool: &PgPool, request_id: Uuid) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let key = sqlx::query_scalar!(
        "SELECT pool_key FROM inference_admission_requests WHERE id = $1",
        request_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(key) = key {
        sqlx::query!(
            "SELECT key FROM inference_quota_pools WHERE key = $1 FOR UPDATE",
            key
        )
        .fetch_one(&mut *tx)
        .await?;
    }
    sqlx::query!(
        "DELETE FROM inference_admission_requests WHERE id = $1 AND admitted_at IS NULL",
        request_id
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Observation calibrates the estimator; it never refunds a provider's
/// request-time quota reservation based on a different billing metric.
pub async fn observe(
    pool: &PgPool,
    request_id: Uuid,
    actual_tokens: i64,
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE inference_admission_requests SET observed_tokens = $2 WHERE id = $1 AND admitted_at IS NOT NULL",
        request_id, actual_tokens,
    ).execute(pool).await?;
    Ok(())
}
