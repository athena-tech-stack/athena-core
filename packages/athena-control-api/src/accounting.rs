//! Core durable usage accounting. Money is `rust_decimal` end
//! to end; session totals, ledger entries, and edition-owned platform-budget
//! consumption share this canonical accounting path.

use athena_core_control_service::store::session_turns::{
    self as transcripts, CompactionPricing, CompactionUsage,
};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sqlx::{PgConnection, PgPool};
use thiserror::Error;
use uuid::Uuid;

use crate::edition::EditionExtension;

#[derive(Debug, Error)]
pub enum TurnUsageError {
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error("platform budget consumption failed: {0}")]
    Budget(String),
    #[error(transparent)]
    Transcript(#[from] athena_core_control_service::store::StoreError),
    #[error("usage value is outside the durable accounting range: {0}")]
    OutOfRange(&'static str),
    #[error("no current pricing exists for model route {0}")]
    MissingPricing(Uuid),
}

/// The durable accounting identity and amount offered to an edition for settlement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsageCharge {
    pub usage_id: Uuid,
    pub team_id: Uuid,
    pub cost_usd: Decimal,
    pub model_route_id: Uuid,
}

/// Hold the accounting fence inside the commercial transaction. The edition
/// does not read or mutate Core's ledger representation. Credit grants and a
/// commercial receipt must be written before this transaction releases it.
pub async fn lock_usage_charge(
    connection: &mut PgConnection,
    charge: &UsageCharge,
) -> Result<(), sqlx::Error> {
    let row = sqlx::query!(
        "SELECT team_id, cost_usd, model_route_id FROM usage_ledger WHERE id = $1 FOR UPDATE",
        charge.usage_id
    )
    .fetch_one(connection)
    .await?;
    if row.team_id != Some(charge.team_id)
        || row.cost_usd != Some(charge.cost_usd)
        || row.model_route_id != charge.model_route_id
    {
        return Err(sqlx::Error::Protocol(
            "charge does not match durable usage".to_string(),
        ));
    }
    Ok(())
}

/// A provider operation captured outside a model turn. The transcript outbox
/// supplies these same typed route and token facts after checkpoint recovery.
pub struct UsageRecord<'a> {
    pub session_id: Uuid,
    pub user_id: Uuid,
    pub lab_id: Uuid,
    pub provider: CompactionUsage,
    pub num_turns: i64,
    pub kind: &'a str,
    pub identity: &'a str,
}

/// Raw provider cost for a turn from per-million-token rates — the pure
/// arithmetic of `resolve_model_usage_cost`:
///   regular input + cache read + cache write + output, each at its own rate.
pub fn compute_cost_usd(
    input_tokens: i64,
    output_tokens: i64,
    cache_read_tokens: i64,
    cache_write_tokens: i64,
    input_rate_per_m: Decimal,
    output_rate_per_m: Decimal,
    cache_read_rate_per_m: Decimal,
    cache_write_rate_per_m: Decimal,
) -> Decimal {
    let million = Decimal::from(1_000_000);
    let input_cost = (Decimal::from(input_tokens) / million) * input_rate_per_m;
    let output_cost = (Decimal::from(output_tokens) / million) * output_rate_per_m;
    let cache_read_cost = (Decimal::from(cache_read_tokens) / million) * cache_read_rate_per_m;
    let cache_write_cost = (Decimal::from(cache_write_tokens) / million) * cache_write_rate_per_m;
    input_cost + output_cost + cache_read_cost + cache_write_cost
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ResolvedUsageCost {
    pub raw_cost_usd: Decimal,
    pub multiplier: Decimal,
    pub effective_cost_usd: Decimal,
}

/// Resolve the route's one current base-rate and deployment markup snapshot,
/// then price the supplied usage from that single snapshot. `None` means the
/// canonical pricing contract is unavailable; callers retain their durable
/// usage outbox and retry.
pub async fn resolve_model_usage_cost(
    pool: &PgPool,
    edition: &EditionExtension,
    model_route_id: Uuid,
    input_tokens: i64,
    output_tokens: i64,
    cache_read_tokens: i64,
    cache_write_tokens: i64,
) -> Result<Option<ResolvedUsageCost>, String> {
    let Some(pricing) = edition.limits.usage_pricing(pool, model_route_id).await? else {
        return Ok(None);
    };
    let raw_cost_usd = compute_cost_usd(
        input_tokens,
        output_tokens,
        cache_read_tokens,
        cache_write_tokens,
        pricing.input_rate_per_m,
        pricing.output_rate_per_m,
        pricing.cache_read_rate_per_m,
        pricing.cache_write_rate_per_m,
    );
    Ok(Some(ResolvedUsageCost {
        raw_cost_usd,
        multiplier: pricing.multiplier,
        effective_cost_usd: raw_cost_usd * pricing.multiplier,
    }))
}

/// Micro-USD (integer) for the session's `total_cost_microusd` accumulator —
/// truncating fractional micro-units toward zero.
pub fn cost_to_microusd(cost_usd: Decimal) -> Result<i64, TurnUsageError> {
    let micro = (cost_usd * Decimal::from(1_000_000)).trunc();
    micro
        .try_into()
        .map_err(|_| TurnUsageError::OutOfRange("total_cost_microusd"))
}

/// Record one provider operation that is not represented by a `session_turn`.
/// The deterministic identity makes the session-total and ledger transaction
/// exactly once; hosted budget consumption is a separately retryable outbox.
///
/// A no-op only when the provider reported no tokens. Missing pricing fails
/// closed so the durable compaction outbox remains retryable instead of being
/// silently marked as free. The session total accumulates the raw cost; the
/// ledger records the effective cost — equal in core, which has no usage
/// multiplier (the hosted multiplier rides the edition seam under P6).
pub async fn record_llm_usage(
    pool: &PgPool,
    edition: &EditionExtension,
    record: UsageRecord<'_>,
) -> Result<(), TurnUsageError> {
    let UsageRecord {
        session_id,
        user_id,
        lab_id,
        provider,
        num_turns,
        kind: usage_kind,
        identity: usage_identity,
    } = record;
    let CompactionUsage {
        model_id,
        model_route_id,
        inference_connection_id,
        pricing_status: usage_pricing_status,
        input_tokens,
        output_tokens,
        cache_read_tokens,
        cache_write_tokens,
        reasoning_output_tokens,
    } = provider;
    if input_tokens < 0
        || output_tokens < 0
        || cache_read_tokens < 0
        || cache_write_tokens < 0
        || reasoning_output_tokens < 0
        || num_turns < 0
    {
        return Err(TurnUsageError::OutOfRange("negative token or turn count"));
    }
    if input_tokens == 0
        && output_tokens == 0
        && cache_read_tokens == 0
        && cache_write_tokens == 0
        && reasoning_output_tokens == 0
    {
        return Ok(());
    }
    let (raw_cost, multiplier, effective_cost) = match usage_pricing_status {
        CompactionPricing::Pending => {
            let Some(cost) = resolve_model_usage_cost(
                pool,
                edition,
                model_route_id,
                input_tokens,
                output_tokens,
                cache_read_tokens,
                cache_write_tokens,
            )
            .await
            .map_err(TurnUsageError::Budget)?
            else {
                return Err(TurnUsageError::MissingPricing(model_route_id));
            };
            (
                Some(cost.raw_cost_usd),
                cost.multiplier,
                Some(cost.effective_cost_usd),
            )
        }
        CompactionPricing::External => (None, Decimal::ONE, None),
    };

    // The metering team: the session's lab team.
    let team_id: Option<Uuid> =
        sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", lab_id)
            .fetch_optional(pool)
            .await?;

    let budget_required = effective_cost.is_some_and(|cost| cost > Decimal::ZERO)
        && usage_pricing_status == CompactionPricing::Pending
        && team_id.is_some();
    let candidate_id = Uuid::new_v4();
    let mut transaction = pool.begin().await?;
    sqlx::query_scalar!(
        "SELECT id FROM athena_sessions WHERE id = $1 FOR UPDATE",
        session_id
    )
    .fetch_one(&mut *transaction)
    .await?;
    let turn_source = if usage_kind == "session_compaction" {
        "compaction"
    } else {
        "interactive"
    };
    let inserted_id: Option<Uuid> = sqlx::query_scalar!("INSERT INTO usage_ledger \
             (id, usage_identity, user_id, team_id, lab_id, session_id, input_tokens, \
              output_tokens, cache_read_tokens, cache_write_tokens, reasoning_output_tokens, \
              num_turns, cost_usd, model_id, model_route_id, inference_connection_id, \
              reported, metering_period, usage_details, \
              usage_budget_status, turn_source, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, false, $17, $18, $19, $20, now()) \
         ON CONFLICT (usage_identity) DO NOTHING RETURNING id", candidate_id, usage_identity, user_id, team_id, lab_id, session_id.to_string(), input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, reasoning_output_tokens, num_turns, effective_cost, model_id, model_route_id, inference_connection_id, Utc::now().format("%Y-%m").to_string(), serde_json::json!({
        "kind": usage_kind,
        "usage_identity": usage_identity,
        "model_id": model_id,
        "model_route_id": model_route_id,
        "inference_connection_id": inference_connection_id,
        "raw_cost_usd": raw_cost,
        "cost_multiplier": multiplier,
    }), if budget_required {
        "pending"
    } else {
        "not_required"
    }, turn_source)
    .fetch_optional(&mut *transaction)
    .await?;
    let entry_id = if let Some(entry_id) = inserted_id {
        sqlx::query!(
            "UPDATE athena_sessions SET input_tokens = input_tokens + $2, \
                 output_tokens = output_tokens + $3, total_turns = total_turns + $4, \
                 total_cost_microusd = total_cost_microusd + $5, \
                 cache_read_tokens = cache_read_tokens + $6, \
                 cache_write_tokens = cache_write_tokens + $7, \
                 reasoning_output_tokens = reasoning_output_tokens + $8 WHERE id = $1",
            session_id,
            input_tokens,
            output_tokens,
            num_turns,
            cost_to_microusd(raw_cost.unwrap_or(Decimal::ZERO))?,
            cache_read_tokens,
            cache_write_tokens,
            reasoning_output_tokens
        )
        .execute(&mut *transaction)
        .await?;
        entry_id
    } else {
        sqlx::query_scalar!(
            "SELECT id FROM usage_ledger WHERE usage_identity = $1",
            usage_identity
        )
        .fetch_one(&mut *transaction)
        .await?
    };
    transaction.commit().await?;
    consume_auxiliary_budget(pool, edition, entry_id).await
}

/// Meter an installed checkpoint through the transcript-owned read/ack boundary.
pub async fn record_compaction_usage(
    pool: &PgPool,
    edition: &EditionExtension,
    transcript_id: Uuid,
    covers_through_seq: i32,
) -> Result<(), TurnUsageError> {
    let Some(outbox) =
        transcripts::load_compaction_usage(pool, transcript_id, covers_through_seq).await?
    else {
        return Ok(());
    };
    record_llm_usage(
        pool,
        edition,
        UsageRecord {
            session_id: outbox.session_id,
            user_id: outbox.user_id,
            lab_id: outbox.lab_id,
            provider: outbox.usage,
            num_turns: 0,
            kind: "session_compaction",
            identity: &format!("session_compaction:{transcript_id}:{covers_through_seq}"),
        },
    )
    .await?;
    transcripts::acknowledge_compaction_usage(pool, outbox.item_id).await?;
    Ok(())
}

async fn consume_auxiliary_budget(
    pool: &PgPool,
    edition: &EditionExtension,
    usage_id: Uuid,
) -> Result<(), TurnUsageError> {
    let claim: Option<(Uuid, Decimal, Uuid)> = athena_core_control_service::query_as_checked!(
         "UPDATE usage_ledger ledger SET usage_budget_status = 'processing', \
             usage_budget_claimed_at = now() \
         WHERE ledger.id = $1 AND ledger.usage_identity IS NOT NULL \
           AND ledger.cost_usd IS NOT NULL \
           AND (ledger.usage_budget_status = 'pending' OR (ledger.usage_budget_status = 'processing' \
                AND ledger.usage_budget_claimed_at < now() - interval '5 minutes')) \
         RETURNING ledger.team_id, ledger.cost_usd, ledger.model_route_id",
        usage_id
    )
    .fetch_optional(pool)
    .await?;
    let Some((team_id, cost_usd, model_route_id)) = claim else {
        return Ok(());
    };
    match edition
        .limits
        .consume_platform_budget(
            pool,
            &UsageCharge {
                usage_id,
                team_id,
                cost_usd,
                model_route_id,
            },
        )
        .await
    {
        Ok(()) => (),
        Err(error) => {
            sqlx::query!(
                "UPDATE usage_ledger SET usage_budget_status = 'pending', \
                     usage_budget_claimed_at = NULL WHERE id = $1",
                usage_id
            )
            .execute(pool)
            .await?;
            return Err(TurnUsageError::Budget(error));
        }
    };
    sqlx::query!(
        "UPDATE usage_ledger SET usage_budget_status = 'completed', usage_budget_consumed_at = now() \
         WHERE id = $1 AND usage_budget_status = 'processing'",
        usage_id
    )
    .execute(pool)
    .await?;
    Ok(())
}

#[derive(sqlx::FromRow)]
struct TurnUsageRow {
    id: Uuid,
    session_id: Uuid,
    model_id: Uuid,
    model_route_id: Uuid,
    inference_connection_id: Uuid,
    input_tokens: i64,
    output_tokens: i64,
    cache_read_tokens: i64,
    cache_write_tokens: i64,
    reasoning_output_tokens: i64,
    usage_kind: String,
    usage_pricing_status: String,
    raw_cost_usd: Option<Decimal>,
    effective_cost_usd: Option<Decimal>,
    usage_metered_at: Option<DateTime<Utc>>,
}

async fn load_turn_usage(pool: &PgPool, turn_id: Uuid) -> Result<TurnUsageRow, sqlx::Error> {
    athena_core_control_service::query_as_checked!(
        "SELECT id, session_id, model_id, model_route_id, inference_connection_id, \
                turn.input_tokens, turn.output_tokens, turn.cache_read_tokens, \
                cache_write_tokens, reasoning_output_tokens, \
                usage_kind, usage_pricing_status, raw_cost_usd, effective_cost_usd, \
                usage_metered_at \
         FROM session_turns turn WHERE id = $1",
        turn_id
    )
    .fetch_one(pool)
    .await
}

async fn finish_without_charge(pool: &PgPool, turn_id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query!(
        "UPDATE session_turns SET usage_metered_at = COALESCE(usage_metered_at, now()), \
             budget_status = 'not_required' WHERE id = $1",
        turn_id
    )
    .execute(pool)
    .await?;
    Ok(())
}

async fn meter_turn_ledger(pool: &PgPool, turn_id: Uuid) -> Result<(), TurnUsageError> {
    // Usage accounting remains authoritative after archival, but it must use
    // the same session -> turn lock order as archival to avoid a deadlock.
    let session_id: Uuid = sqlx::query_scalar!(
        "SELECT session_id FROM session_turns WHERE id = $1",
        turn_id
    )
    .fetch_one(pool)
    .await?;
    let mut tx = pool.begin().await?;
    sqlx::query_scalar!(
        "SELECT id FROM athena_sessions WHERE id = $1 FOR UPDATE",
        session_id
    )
    .fetch_one(&mut *tx)
    .await?;
    let turn: TurnUsageRow = athena_core_control_service::query_as_checked!(
        "SELECT id, session_id, model_id, model_route_id, inference_connection_id, \
                turn.input_tokens, turn.output_tokens, turn.cache_read_tokens, \
                cache_write_tokens, reasoning_output_tokens, \
                usage_kind, usage_pricing_status, raw_cost_usd, effective_cost_usd, \
                usage_metered_at \
         FROM session_turns turn WHERE id = $1 AND session_id = $2 FOR UPDATE",
        turn_id,
        session_id
    )
    .fetch_one(&mut *tx)
    .await?;
    if turn.usage_metered_at.is_some() {
        tx.commit().await?;
        return Ok(());
    }
    let (raw_cost, effective_cost) = match turn.usage_pricing_status.as_str() {
        "priced" => (
            turn.raw_cost_usd.ok_or_else(|| {
                sqlx::Error::Protocol("priced session turn has no durable raw cost".to_string())
            })?,
            turn.effective_cost_usd.ok_or_else(|| {
                sqlx::Error::Protocol(
                    "priced session turn has no durable effective cost".to_string(),
                )
            })?,
        ),
        "external" => (Decimal::ZERO, Decimal::ZERO),
        other => {
            return Err(sqlx::Error::Protocol(format!(
                "session turn cannot be metered with pricing status {other:?}"
            ))
            .into())
        }
    };
    let (user_id, lab_id, turn_source): (Uuid, Uuid, String) =
        athena_core_control_service::query_as_checked!(
            "SELECT transcript.user_id, session.lab_id, \
                CASE \
                    WHEN directive.source_gate_firing_id IS NOT NULL \
                      OR directive.kind = 'system_event' THEN 'gate_wake' \
                    ELSE 'interactive' \
                END AS turn_source \
         FROM session_turns turn \
         JOIN session_transcripts transcript ON transcript.id = turn.transcript_id \
         JOIN athena_sessions session ON session.id = turn.session_id \
         LEFT JOIN session_directives directive ON directive.id = turn.source_directive_id \
         WHERE turn.id = $1 AND transcript.session_id = session.id",
            turn.id
        )
        .fetch_one(&mut *tx)
        .await?;
    let team_id: Option<Uuid> =
        sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", lab_id)
            .fetch_optional(&mut *tx)
            .await?;
    sqlx::query!(
        "UPDATE athena_sessions SET input_tokens = input_tokens + $2, \
             output_tokens = output_tokens + $3, total_turns = total_turns + 1, \
             total_cost_microusd = total_cost_microusd + $4, \
             cache_read_tokens = cache_read_tokens + $5, \
             cache_write_tokens = cache_write_tokens + $6, \
             reasoning_output_tokens = reasoning_output_tokens + $7 WHERE id = $1",
        turn.session_id,
        turn.input_tokens,
        turn.output_tokens,
        cost_to_microusd(raw_cost)?,
        turn.cache_read_tokens,
        turn.cache_write_tokens,
        turn.reasoning_output_tokens
    )
    .execute(&mut *tx)
    .await?;

    let usage_id = Uuid::new_v4();
    let usage_id: Uuid = sqlx::query_scalar!("INSERT INTO usage_ledger \
             (id, turn_id, user_id, team_id, lab_id, session_id, input_tokens, output_tokens, \
              cache_read_tokens, cache_write_tokens, reasoning_output_tokens, num_turns, cost_usd, \
              model_id, model_route_id, inference_connection_id, reported, \
              metering_period, usage_details, turn_source, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 1, $12, $13, $14, $15, false, $16, $17, $18, now()) \
         ON CONFLICT (turn_id) DO UPDATE SET turn_id = EXCLUDED.turn_id RETURNING id", usage_id, turn.id, user_id, team_id, lab_id, turn.session_id.to_string(), turn.input_tokens, turn.output_tokens, turn.cache_read_tokens, turn.cache_write_tokens, turn.reasoning_output_tokens, if turn.usage_pricing_status == "priced" { Some(effective_cost) } else { None }, turn.model_id, turn.model_route_id, turn.inference_connection_id, Utc::now().format("%Y-%m").to_string(), serde_json::json!({
             "kind": &turn.usage_kind,
             "turn_id": turn.id,
             "model_id": turn.model_id,
             "model_route_id": turn.model_route_id,
             "inference_connection_id": turn.inference_connection_id,
             "raw_cost_usd": turn.raw_cost_usd,
         }), turn_source)
    .fetch_one(&mut *tx)
    .await?;
    let budget_required = turn.usage_pricing_status == "priced"
        && effective_cost > Decimal::ZERO
        && team_id.is_some();
    sqlx::query!(
        "UPDATE session_turns SET usage_ledger_id = $2, usage_metered_at = now(), \
             budget_status = $3 WHERE id = $1",
        turn.id,
        usage_id,
        if budget_required {
            "pending"
        } else {
            "not_required"
        }
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

async fn consume_turn_budget(
    pool: &PgPool,
    edition: &EditionExtension,
    turn_id: Uuid,
) -> Result<(), TurnUsageError> {
    let claim: Option<(Uuid, Uuid, Decimal)> = athena_core_control_service::query_as_checked!(
        "UPDATE session_turns SET budget_status = 'processing', budget_claimed_at = now() \
         WHERE id = $1 AND usage_metered_at IS NOT NULL AND usage_ledger_id IS NOT NULL \
           AND usage_pricing_status = 'priced' \
           AND effective_cost_usd IS NOT NULL \
           AND (budget_status = 'pending' OR (budget_status = 'processing' \
                AND budget_claimed_at < now() - interval '5 minutes')) \
         RETURNING usage_ledger_id, model_route_id, effective_cost_usd",
        turn_id
    )
    .fetch_optional(pool)
    .await?;
    let Some((usage_id, model_route_id, cost_usd)) = claim else {
        return Ok(());
    };
    let team_id: Uuid = sqlx::query_scalar!(
        "SELECT team_id AS \"team_id!\" FROM usage_ledger WHERE id = $1 AND team_id IS NOT NULL",
        usage_id
    )
    .fetch_one(pool)
    .await?;
    let settlement = edition
        .limits
        .consume_platform_budget(
            pool,
            &UsageCharge {
                usage_id,
                team_id,
                cost_usd,
                model_route_id,
            },
        )
        .await;
    match settlement {
        Ok(()) => (),
        Err(error) => {
            sqlx::query!(
                "UPDATE session_turns SET budget_status = 'pending', budget_claimed_at = NULL \
                 WHERE id = $1 AND budget_status = 'processing'",
                turn_id
            )
            .execute(pool)
            .await?;
            return Err(TurnUsageError::Budget(error));
        }
    };
    sqlx::query!(
        "UPDATE session_turns SET budget_status = 'completed', budget_consumed_at = now() \
         WHERE id = $1 AND budget_status = 'processing'",
        turn_id
    )
    .execute(pool)
    .await?;
    Ok(())
}

/// Meter one durable provider turn exactly once and finish any retryable
/// deployment-budget side effect. This is safe to call from the request path,
/// startup recovery, or multiple replicas concurrently.
pub async fn record_turn_usage(
    pool: &PgPool,
    edition: &EditionExtension,
    turn_id: Uuid,
) -> Result<(), TurnUsageError> {
    let mut turn = load_turn_usage(pool, turn_id).await?;
    if turn.usage_metered_at.is_none() {
        if turn.input_tokens == 0
            && turn.output_tokens == 0
            && turn.cache_read_tokens == 0
            && turn.cache_write_tokens == 0
            && turn.reasoning_output_tokens == 0
        {
            finish_without_charge(pool, turn_id).await?;
        } else {
            if turn.usage_pricing_status == "pending" {
                match resolve_model_usage_cost(
                    pool,
                    edition,
                    turn.model_route_id,
                    turn.input_tokens,
                    turn.output_tokens,
                    turn.cache_read_tokens,
                    turn.cache_write_tokens,
                )
                .await
                {
                    Ok(Some(cost)) => {
                        sqlx::query!(
                            "UPDATE session_turns SET usage_pricing_status = 'priced', \
                                 raw_cost_usd = $2, usage_cost_multiplier = $3, \
                                 effective_cost_usd = $4 \
                             WHERE id = $1 AND usage_pricing_status = 'pending'",
                            turn_id,
                            cost.raw_cost_usd,
                            cost.multiplier,
                            cost.effective_cost_usd
                        )
                        .execute(pool)
                        .await?;
                    }
                    Ok(None) => return Err(TurnUsageError::MissingPricing(turn.model_route_id)),
                    Err(error) => return Err(TurnUsageError::Budget(error)),
                }
                turn = load_turn_usage(pool, turn_id).await?;
            }
            if turn.usage_pricing_status == "unpriced" {
                return Err(TurnUsageError::MissingPricing(turn.model_route_id));
            } else {
                meter_turn_ledger(pool, turn_id).await?;
            }
        }
    }
    consume_turn_budget(pool, edition, turn_id).await
}

/// Retry the bounded set of usage outbox rows left by crashes or transient
/// pricing/billing failures. Individual failures do not prevent later rows.
pub async fn reconcile_pending_turn_usage(
    pool: &PgPool,
    edition: &EditionExtension,
    limit: i64,
) -> Result<(usize, usize), sqlx::Error> {
    let limit = limit.clamp(1, 1_000);
    let turn_ids: Vec<Uuid> = sqlx::query_scalar!(
        "SELECT id FROM session_turns \
         WHERE usage_metered_at IS NULL OR budget_status = 'pending' \
            OR (budget_status = 'processing' AND budget_claimed_at < now() - interval '5 minutes') \
         ORDER BY created_at ASC LIMIT $1",
        limit
    )
    .fetch_all(pool)
    .await?;
    let mut remaining = limit.saturating_sub(turn_ids.len() as i64);
    let mut completed = 0;
    let mut failed = 0;
    for turn_id in turn_ids {
        match record_turn_usage(pool, edition, turn_id).await {
            Ok(()) => completed += 1,
            Err(error) => {
                failed += 1;
                tracing::warn!(%turn_id, error = %error, "turn usage recovery failed");
            }
        }
    }
    if remaining > 0 {
        let checkpoints = transcripts::pending_compaction_usage(pool, remaining).await?;
        remaining = remaining.saturating_sub(checkpoints.len() as i64);
        for (transcript_id, covers_through_seq) in checkpoints {
            match record_compaction_usage(pool, edition, transcript_id, covers_through_seq).await {
                Ok(()) => completed += 1,
                Err(error) => {
                    failed += 1;
                    tracing::warn!(
                        %transcript_id,
                        covers_through_seq,
                        error = %error,
                        "compaction usage recovery failed"
                    );
                }
            }
        }
    }
    if remaining == 0 {
        return Ok((completed, failed));
    }
    let usage_ids: Vec<Uuid> = sqlx::query_scalar!(
        "SELECT id FROM usage_ledger WHERE usage_identity IS NOT NULL \
           AND (usage_budget_status = 'pending' OR (usage_budget_status = 'processing' \
                AND usage_budget_claimed_at < now() - interval '5 minutes')) \
         ORDER BY created_at ASC LIMIT $1",
        remaining
    )
    .fetch_all(pool)
    .await?;
    for usage_id in usage_ids {
        match consume_auxiliary_budget(pool, edition, usage_id).await {
            Ok(()) => completed += 1,
            Err(error) => {
                failed += 1;
                tracing::warn!(%usage_id, error = %error, "auxiliary usage recovery failed");
            }
        }
    }
    Ok((completed, failed))
}

pub fn spawn_usage_recovery(
    pool: PgPool,
    edition: EditionExtension,
    shutdown: tokio_util::sync::CancellationToken,
    interval: std::time::Duration,
) -> tokio::task::JoinHandle<()> {
    let interval_seconds = interval.as_secs();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(interval_seconds));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = ticker.tick() => {}
                _ = shutdown.cancelled() => return,
            }
            if let Err(error) = reconcile_pending_turn_usage(&pool, &edition, 250).await {
                tracing::warn!(error = %error, "turn usage recovery sweep failed");
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cost_is_the_sum_of_per_million_rates() {
        // 1M input @ $3/M + 0.5M output @ $15/M = 3.00 + 7.50 = 10.50.
        let cost = compute_cost_usd(
            1_000_000,
            500_000,
            0,
            0,
            Decimal::from(3),
            Decimal::from(15),
            Decimal::ZERO,
            Decimal::ZERO,
        );
        assert_eq!(cost, Decimal::new(1050, 2));
    }

    #[test]
    fn zero_tokens_cost_zero() {
        assert_eq!(
            compute_cost_usd(
                0,
                0,
                0,
                0,
                Decimal::from(3),
                Decimal::from(15),
                Decimal::ZERO,
                Decimal::ZERO,
            ),
            Decimal::ZERO
        );
    }

    #[test]
    fn cache_tokens_use_their_distinct_rates() {
        let cost = compute_cost_usd(
            100,
            200,
            1_000_000,
            2_000_000,
            Decimal::ZERO,
            Decimal::ZERO,
            Decimal::new(3, 1),
            Decimal::new(375, 2),
        );
        assert_eq!(cost, Decimal::new(780, 2));
    }

    #[test]
    fn microusd_truncates_toward_zero_like_python_int() {
        // $10.505 -> 10_505_000 micro-USD.
        assert_eq!(
            cost_to_microusd(Decimal::new(10505, 3)).unwrap(),
            10_505_000
        );
        // A sub-micro remainder truncates, not rounds.
        assert_eq!(cost_to_microusd(Decimal::new(19, 7)).unwrap(), 1);
    }
}
