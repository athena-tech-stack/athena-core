//! Durable, cross-replica ownership for active transcript drivers.
//!
//! Claims are deliberately short-leased and acquired under a team-scoped
//! transaction advisory lock. The advisory lock is released at commit; an
//! active driver therefore never pins a PostgreSQL connection.

use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::StoreError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptRuntimeCandidate {
    pub transcript_id: Uuid,
    pub team_id: Uuid,
    pub lifecycle_generation: i64,
    pub adapter: String,
    pub requires_inference_worker: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptDriverClaim {
    pub transcript_id: Uuid,
    pub team_id: Uuid,
    pub lifecycle_generation: i64,
    pub claim_token: Uuid,
    pub owner_process_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TranscriptClaimOutcome {
    Claimed(TranscriptDriverClaim),
    TeamAtCapacity,
    AlreadyClaimed,
    NotRunnable,
}

#[derive(sqlx::FromRow)]
struct CandidateRow {
    transcript_id: Uuid,
    team_id: Uuid,
    lifecycle_generation: i64,
    adapter: String,
    requires_inference_worker: bool,
}

// One static eligibility relation for discovery and locked claim revalidation.
// A processing directive is recoverable unless its latest turn is parked at a
// human boundary. Interrupts and actionable pending responses can cross that
// boundary; an unstarted processing directive (no turn yet) remains recoverable.
macro_rules! runnable_transcripts_query {
    ($row:ty, $selection:literal $(, $arg:expr)* $(,)?) => {
        sqlx::query_as!(
            $row,
            "WITH runnable_transcripts AS ( \
                 SELECT transcript.id AS transcript_id, lab.team_id, \
                        transcript.lifecycle_generation, route.adapter, \
                        session.last_activity, transcript.ordinal, \
                        NOT EXISTS ( \
                            SELECT 1 FROM session_directives interrupt \
                            WHERE interrupt.transcript_id = transcript.id \
                              AND interrupt.kind = 'interrupt' \
                              AND interrupt.status IN ('pending', 'processing') \
                        ) AS requires_inference_worker \
                 FROM session_transcripts transcript \
                 JOIN model_routes route ON route.id = transcript.model_route_id \
                 JOIN athena_sessions session ON session.id = transcript.session_id \
                 JOIN labs lab ON lab.id = session.lab_id \
                 WHERE transcript.ended_at IS NULL \
                   AND session.archived_at IS NULL \
                   AND session.archive_operation_id IS NULL \
                   AND transcript.lifecycle_generation = session.lifecycle_generation \
                   AND EXISTS ( \
                       SELECT 1 FROM session_directives directive \
                       LEFT JOIN LATERAL ( \
                           SELECT turn.phase FROM session_turns turn \
                           WHERE turn.transcript_id = transcript.id \
                             AND turn.source_directive_id = directive.id \
                           ORDER BY turn.turn_index DESC LIMIT 1 \
                       ) latest_turn ON true \
                       WHERE directive.transcript_id = transcript.id \
                         AND directive.status IN ('pending', 'processing') AND ( \
                           (directive.status = 'processing' AND ( \
                               directive.kind = 'interrupt' OR \
                               COALESCE(latest_turn.phase NOT IN ( \
                                   'waiting_approval', 'waiting_session_question' \
                               ), true) \
                           )) OR (directive.status = 'pending' AND ( \
                               directive.kind = 'interrupt' OR \
                               (transcript.status = 'waiting' AND directive.kind IN ( \
                                   'session_response', 'permission_response' \
                               )) OR (transcript.status <> 'waiting' AND ( \
                                   directive.kind IN ('user_message', 'session_response', 'permission_response', 'system_event') \
                               )) \
                           )) \
                       ) \
                   ) \
             ) " + $selection,
            $($arg),*
        )
    };
}

#[derive(Debug)]
struct RunnableRow {
    runnable: bool,
}

/// Return at most one runnable transcript per team, ordered by team so callers
/// can page through a complete fair round. Live claims are excluded; expired
/// rows remain eligible and are reclaimed by `try_claim_transcript`.
pub async fn fair_runnable_candidates(
    pool: &PgPool,
    after_team_id: Option<Uuid>,
    through_team_id: Option<Uuid>,
    available_adapters: &[String],
    excluded_team_ids: &[Uuid],
    excluded_transcript_ids: &[Uuid],
    limit: i64,
) -> Result<Vec<TranscriptRuntimeCandidate>, StoreError> {
    let rows = runnable_transcripts_query!(
        CandidateRow,
        ", ranked AS ( \
             SELECT candidate.transcript_id, candidate.team_id, \
                    candidate.lifecycle_generation, candidate.adapter, \
                    candidate.requires_inference_worker, \
                    row_number() OVER ( \
                        PARTITION BY candidate.team_id \
                        ORDER BY candidate.last_activity ASC, candidate.ordinal ASC, candidate.transcript_id ASC \
                    ) AS team_position \
             FROM runnable_transcripts candidate \
             WHERE NOT EXISTS ( \
                 SELECT 1 FROM session_transcript_runtime_claims claim \
                 WHERE claim.transcript_id = candidate.transcript_id AND claim.lease_expires_at > now() \
             ) \
               AND ($1::uuid IS NULL OR candidate.team_id > $1) \
               AND ($2::uuid IS NULL OR candidate.team_id <= $2) \
               AND (candidate.adapter = ANY($3::text[]) OR NOT candidate.requires_inference_worker) \
               AND NOT (candidate.team_id = ANY($4::uuid[])) \
               AND NOT (candidate.transcript_id = ANY($5::uuid[])) \
         ) \
         SELECT transcript_id, team_id, lifecycle_generation, adapter, \
                requires_inference_worker AS \"requires_inference_worker!\" \
         FROM ranked WHERE team_position = 1 \
         ORDER BY team_id ASC LIMIT $6",
        after_team_id,
        through_team_id,
        available_adapters,
        excluded_team_ids,
        excluded_transcript_ids,
        limit,
    )
        .fetch_all(pool)
        .await?;
    Ok(rows
        .into_iter()
        .map(|row| TranscriptRuntimeCandidate {
            transcript_id: row.transcript_id,
            team_id: row.team_id,
            lifecycle_generation: row.lifecycle_generation,
            adapter: row.adapter,
            requires_inference_worker: row.requires_inference_worker,
        })
        .collect())
}

async fn advisory_team_lock(
    tx: &mut Transaction<'_, Postgres>,
    team_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        format!("agent-transcript:{team_id}")
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Atomically validate and claim one transcript against the team's shared
/// cross-replica active-agent limit.
pub async fn try_claim_transcript(
    pool: &PgPool,
    candidate: &TranscriptRuntimeCandidate,
    owner_process_id: Uuid,
    team_limit: i64,
    lease_ttl: std::time::Duration,
) -> Result<TranscriptClaimOutcome, StoreError> {
    if team_limit < 1 {
        return Err(StoreError::Internal(
            "active transcript team limit must be positive".to_string(),
        ));
    }
    let lease_seconds = i64::try_from(lease_ttl.as_secs()).map_err(|_| {
        StoreError::Internal("transcript claim lease exceeds supported range".to_string())
    })?;
    if lease_seconds < 1 {
        return Err(StoreError::Internal(
            "transcript claim lease must be at least one second".to_string(),
        ));
    }

    let mut tx = pool.begin().await?;
    advisory_team_lock(&mut tx, candidate.team_id).await?;
    if let Err(error) =
        super::session_lifecycle::lock_active_transcript(&mut tx, candidate.transcript_id).await
    {
        match error {
            StoreError::NotFound { .. } => {
                tx.rollback().await?;
                return Ok(TranscriptClaimOutcome::NotRunnable);
            }
            error => return Err(error),
        }
    }

    let runnable = runnable_transcripts_query!(
        RunnableRow,
        "SELECT EXISTS ( \
             SELECT 1 FROM runnable_transcripts \
             WHERE transcript_id = $1 AND team_id = $2 AND lifecycle_generation = $3 \
         ) AS \"runnable!\"",
        candidate.transcript_id,
        candidate.team_id,
        candidate.lifecycle_generation,
    )
    .fetch_one(&mut *tx)
    .await?;
    if !runnable.runnable {
        tx.rollback().await?;
        return Ok(TranscriptClaimOutcome::NotRunnable);
    }

    // The canonical session -> transcript locks are already held. Clean only
    // this transcript's expired child claim: deleting another transcript's
    // row without its lifecycle lock would bypass that driver's transaction
    // fence. Other expired claims do not count toward capacity and are
    // removed when their own transcript is reclaimed.
    sqlx::query!(
        "DELETE FROM session_transcript_runtime_claims \
         WHERE transcript_id = $1 AND team_id = $2 AND lease_expires_at <= now()",
        candidate.transcript_id,
        candidate.team_id
    )
    .execute(&mut *tx)
    .await?;

    let already_claimed = sqlx::query_scalar!(
        "SELECT EXISTS ( \
             SELECT 1 FROM session_transcript_runtime_claims \
             WHERE transcript_id = $1 AND lease_expires_at > now() \
         ) AS \"value!\"",
        candidate.transcript_id
    )
    .fetch_one(&mut *tx)
    .await?;
    if already_claimed {
        tx.rollback().await?;
        return Ok(TranscriptClaimOutcome::AlreadyClaimed);
    }

    let active_count = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"value!\" FROM session_transcript_runtime_claims \
         WHERE team_id = $1 AND lease_expires_at > now()",
        candidate.team_id
    )
    .fetch_one(&mut *tx)
    .await?;
    if active_count >= team_limit {
        tx.rollback().await?;
        return Ok(TranscriptClaimOutcome::TeamAtCapacity);
    }

    let claim = TranscriptDriverClaim {
        transcript_id: candidate.transcript_id,
        team_id: candidate.team_id,
        lifecycle_generation: candidate.lifecycle_generation,
        claim_token: Uuid::new_v4(),
        owner_process_id,
    };
    sqlx::query!(
        "INSERT INTO session_transcript_runtime_claims \
             (transcript_id, team_id, lifecycle_generation, claim_token, owner_process_id, \
              lease_expires_at, claimed_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, now() + make_interval(secs => $6), now(), now())",
        claim.transcript_id,
        claim.team_id,
        claim.lifecycle_generation,
        claim.claim_token,
        claim.owner_process_id,
        lease_seconds as f64
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(TranscriptClaimOutcome::Claimed(claim))
}

#[derive(Debug, Clone, Copy)]
pub enum ProviderActivity {
    Model,
    Compacting,
}

/// A replaced or expired driver must never publish or clear its successor's work.
pub async fn set_provider_activity(
    pool: &PgPool,
    claim: &TranscriptDriverClaim,
    activity: Option<ProviderActivity>,
) -> Result<(), StoreError> {
    let value = activity.map(|kind| match kind {
        ProviderActivity::Model => "model",
        ProviderActivity::Compacting => "compacting",
    });
    let updated = sqlx::query!(
        "UPDATE session_transcript_runtime_claims
         SET provider_activity = $4
         WHERE transcript_id = $1 AND claim_token = $2 AND lifecycle_generation = $3
           AND lease_expires_at > now() AND owner_process_id = $5 AND team_id = $6",
        claim.transcript_id,
        claim.claim_token,
        claim.lifecycle_generation,
        value,
        claim.owner_process_id,
        claim.team_id,
    )
    .execute(pool)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::TranscriptRuntimeClaimLost);
    }
    Ok(())
}

pub async fn renew_transcript_claim(
    pool: &PgPool,
    claim: &TranscriptDriverClaim,
    lease_ttl: std::time::Duration,
) -> Result<bool, StoreError> {
    let lease_seconds = i64::try_from(lease_ttl.as_secs()).map_err(|_| {
        StoreError::Internal("transcript claim lease exceeds supported range".to_string())
    })?;
    if lease_seconds < 1 {
        return Err(StoreError::Internal(
            "transcript claim lease must be at least one second".to_string(),
        ));
    }
    let result = sqlx::query!(
        "UPDATE session_transcript_runtime_claims claim \
         SET lease_expires_at = now() + make_interval(secs => $6), updated_at = now() \
         FROM session_transcripts transcript \
         JOIN athena_sessions session ON session.id = transcript.session_id \
         WHERE claim.transcript_id = $1 AND claim.team_id = $2 \
           AND claim.lifecycle_generation = $3 AND claim.claim_token = $4 \
           AND claim.owner_process_id = $5 AND claim.lease_expires_at > now() \
           AND transcript.id = claim.transcript_id \
           AND transcript.lifecycle_generation = claim.lifecycle_generation \
           AND transcript.lifecycle_generation = session.lifecycle_generation \
           AND transcript.ended_at IS NULL \
           AND session.archived_at IS NULL AND session.archive_operation_id IS NULL",
        claim.transcript_id,
        claim.team_id,
        claim.lifecycle_generation,
        claim.claim_token,
        claim.owner_process_id,
        lease_seconds as f64
    )
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

pub async fn release_transcript_claim(
    pool: &PgPool,
    claim: &TranscriptDriverClaim,
) -> Result<bool, StoreError> {
    let result = sqlx::query!(
        "DELETE FROM session_transcript_runtime_claims \
         WHERE transcript_id = $1 AND team_id = $2 AND lifecycle_generation = $3 \
           AND claim_token = $4 AND owner_process_id = $5",
        claim.transcript_id,
        claim.team_id,
        claim.lifecycle_generation,
        claim.claim_token,
        claim.owner_process_id
    )
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

pub async fn validate_transcript_claim(
    pool: &PgPool,
    claim: &TranscriptDriverClaim,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    let valid = validate_transcript_claim_tx(&mut tx, claim).await?;
    tx.commit().await?;
    Ok(valid)
}

/// Validate a driver claim in the same transaction as a driver-owned durable
/// mutation. Callers should acquire the active session/transcript lifecycle
/// lock first, preserving the canonical session-child lock order.
pub async fn validate_transcript_claim_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: &TranscriptDriverClaim,
) -> Result<bool, StoreError> {
    sqlx::query_scalar!(
        "SELECT EXISTS ( \
             SELECT 1 FROM session_transcript_runtime_claims runtime_claim \
             JOIN session_transcripts transcript ON transcript.id = runtime_claim.transcript_id \
             JOIN athena_sessions session ON session.id = transcript.session_id \
             WHERE runtime_claim.transcript_id = $1 AND runtime_claim.team_id = $2 \
               AND runtime_claim.lifecycle_generation = $3 \
               AND runtime_claim.claim_token = $4 AND runtime_claim.owner_process_id = $5 \
               AND runtime_claim.lease_expires_at > now() \
               AND transcript.lifecycle_generation = runtime_claim.lifecycle_generation \
               AND transcript.lifecycle_generation = session.lifecycle_generation \
               AND transcript.ended_at IS NULL \
               AND session.archived_at IS NULL AND session.archive_operation_id IS NULL \
         ) AS \"value!\"",
        claim.transcript_id,
        claim.team_id,
        claim.lifecycle_generation,
        claim.claim_token,
        claim.owner_process_id
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(StoreError::from)
}

/// Require the exact live driver claim before a driver-owned mutation.
///
/// Callers must acquire the active session/transcript lifecycle lock before
/// invoking this helper. Claim acquisition takes that same transcript lock,
/// so the validation and the remainder of the mutation transaction are
/// serialized against lease expiry and cross-replica reclaim.
pub async fn require_transcript_claim_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: &TranscriptDriverClaim,
    transcript_id: Uuid,
) -> Result<(), StoreError> {
    if claim.transcript_id != transcript_id || !validate_transcript_claim_tx(tx, claim).await? {
        return Err(StoreError::TranscriptRuntimeClaimLost);
    }
    Ok(())
}

/// Archive advances the lifecycle generation under the session lock, then
/// removes any prior-generation ownership proof in that same transaction.
pub async fn invalidate_session_claims_tx(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
) -> Result<u64, StoreError> {
    let result = sqlx::query!(
        "DELETE FROM session_transcript_runtime_claims claim \
         USING session_transcripts transcript \
         WHERE claim.transcript_id = transcript.id AND transcript.session_id = $1",
        session_id
    )
    .execute(&mut **tx)
    .await?;
    Ok(result.rows_affected())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claim_identity_is_fully_fenced() {
        let claim = TranscriptDriverClaim {
            transcript_id: Uuid::new_v4(),
            team_id: Uuid::new_v4(),
            lifecycle_generation: 7,
            claim_token: Uuid::new_v4(),
            owner_process_id: Uuid::new_v4(),
        };
        let cloned = claim.clone();
        assert_eq!(claim, cloned);
    }
}
