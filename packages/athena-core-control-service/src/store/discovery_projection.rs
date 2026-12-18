//! Binding-local mutable discovery and cross-replica refresh coordination.
//!
//! An authoring context identifies one canonical workspace branch. Mutable
//! discovery belongs to an exact materialization binding and daemon
//! generation, so observations from two hosts can never overwrite each other.

use athena_core_control::discovery_model::NativeDiscoverySnapshot;
use serde_json::Value;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::store::StoreError;

pub const DISCOVERY_DIRTY_REFRESH_INTERVAL_SECONDS: i64 = 5;
pub const DISCOVERY_REFRESH_CLAIM_TTL_SECONDS: i64 = 45;

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct DiscoveryRefreshTarget {
    pub materialization_binding_id: Uuid,
    pub authoring_context_id: Uuid,
    pub lab_id: Uuid,
    pub workspace_id: Uuid,
    pub binding_kind: String,
    pub compute_endpoint_id: Uuid,
    pub connection_generation: i64,
    pub branch_name: String,
    pub head_sha: Option<String>,
    pub is_dirty: bool,
    pub materialized_path: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveryRefreshClaim {
    pub claim_token: Uuid,
    pub target: DiscoveryRefreshTarget,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LiveDiscoveryProjection {
    pub snapshot: NativeDiscoverySnapshot,
    pub refresh_due: bool,
}

/// A retained build observation, not an assertion that its endpoint is live
/// or that a browser is currently displaying a successful build.
#[derive(Debug, Clone, serde::Serialize)]
pub struct InspectorBuildObservation {
    pub observed_at: chrono::DateTime<chrono::Utc>,
    pub materialization_binding_id: Uuid,
    pub authoring_context_id: Uuid,
    pub connection_generation: i64,
    pub sequence: u64,
    pub catalog_error: Option<String>,
    pub inspector: Option<athena_core_control::discovery_model::InspectorDescriptor>,
}

/// Read an already-authorized exact presentation binding without discovery,
/// refresh claims, endpoint admission, or a build request.
pub async fn read_retained_inspector_build(
    pool: &PgPool,
    materialization_binding_id: Uuid,
    authoring_context_id: Uuid,
    package_name: &str,
) -> Result<Option<InspectorBuildObservation>, StoreError> {
    let retained = super::inspector_projection::read_inspector_catalog(
        pool,
        materialization_binding_id,
        authoring_context_id,
    )
    .await?;
    let Some(retained) = retained else {
        return Ok(None);
    };
    Ok(Some(InspectorBuildObservation {
        observed_at: retained.observed_at,
        materialization_binding_id,
        authoring_context_id,
        connection_generation: retained.generation,
        sequence: retained.catalog.sequence,
        catalog_error: retained.catalog.error,
        inspector: retained
            .catalog
            .inspectors
            .into_iter()
            .find(|inspector| inspector.name == package_name),
    }))
}

pub struct DiscoveryProjectionWrite<'a> {
    pub materialization_binding_id: Uuid,
    pub authoring_context_id: Uuid,
    pub compute_endpoint_id: Uuid,
    pub connection_generation: i64,
    pub observed_head_sha: Option<&'a str>,
    pub observed_is_dirty: bool,
    pub snapshot: &'a NativeDiscoverySnapshot,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DiscoveryProjectionObservation {
    pub branch_name: String,
    pub head_sha: Option<String>,
    pub is_dirty: bool,
    pub snapshot: NativeDiscoverySnapshot,
}

fn clean(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

/// Resolve one exact connected materialization. The endpoint is explicit
/// because the same canonical branch may be materialized on several hosts.
pub async fn resolve_refresh_target(
    pool: &PgPool,
    authoring_context_id: Uuid,
    compute_endpoint_id: Uuid,
) -> Result<Option<DiscoveryRefreshTarget>, StoreError> {
    let row = sqlx::query_as!(
        DiscoveryRefreshTarget,
        r#"
        SELECT binding.id AS materialization_binding_id,
               context.id AS authoring_context_id,
               context.lab_id,
               context.workspace_id,
               binding.binding_kind,
               endpoint.id AS compute_endpoint_id,
               endpoint.connection_generation AS "connection_generation!",
               context.branch_name,
               observation.observed_head_sha AS head_sha,
               COALESCE(observation.observed_is_dirty, false) AS "is_dirty!",
               binding.materialized_path
        FROM authoring_contexts context
        JOIN context_materialization_bindings binding
          ON binding.authoring_context_id = context.id
         AND binding.workspace_id = context.workspace_id
         AND binding.compute_endpoint_id = $2
         AND binding.binding_state = 'active'
         AND binding.released_at IS NULL
        JOIN compute_endpoints endpoint
          ON endpoint.id = binding.compute_endpoint_id
         AND endpoint.kind = 'daemon'
         AND endpoint.status = 'connected'
         AND endpoint.connection_generation IS NOT NULL
         AND endpoint.connection_lease_expires_at > now()
         AND endpoint.revoked_at IS NULL
        JOIN compute_pools pool
          ON pool.id = endpoint.compute_pool_id
         AND pool.lab_id = context.lab_id
        LEFT JOIN context_materialization_observations observation
          ON observation.materialization_binding_id = binding.id
         AND observation.authoring_context_id = context.id
        WHERE context.id = $1
        ORDER BY binding.bound_at DESC, binding.id DESC
        LIMIT 1
        "#,
        authoring_context_id,
        compute_endpoint_id
    )
    .fetch_optional(pool)
    .await?;
    if row
        .as_ref()
        .is_some_and(|target| target.connection_generation < 1)
    {
        return Err(StoreError::Validation(
            "discovery refresh target has an invalid connection generation".to_string(),
        ));
    }
    Ok(row)
}

/// Read a projection only when it still describes the exact active binding,
/// daemon generation, and latest binding-local Git observation.
pub async fn load_live_discovery_projection(
    pool: &PgPool,
    materialization_binding_id: Uuid,
) -> Result<Option<LiveDiscoveryProjection>, StoreError> {
    let row = athena_core_control_service::query_as_checked!(
        (Value, bool),
        r#"
        SELECT live.payload,
               (
                   live.observed_is_dirty
                   AND live.updated_at <=
                       now() - ($2::bigint * interval '1 second')
               ) AS refresh_due
        FROM live_discovery_payloads live
        JOIN context_materialization_bindings binding
          ON binding.id = live.materialization_binding_id
         AND binding.authoring_context_id = live.authoring_context_id
         AND binding.compute_endpoint_id = live.compute_endpoint_id
         AND binding.binding_state = 'active'
         AND binding.released_at IS NULL
        JOIN compute_endpoints endpoint
          ON endpoint.id = live.compute_endpoint_id
         AND endpoint.connection_generation = live.connection_generation
         AND endpoint.status = 'connected'
         AND endpoint.connection_lease_expires_at > now()
         AND endpoint.revoked_at IS NULL
        JOIN context_materialization_observations observation
          ON observation.materialization_binding_id = binding.id
         AND observation.authoring_context_id = binding.authoring_context_id
         AND observation.connection_generation = endpoint.connection_generation
        WHERE live.materialization_binding_id = $1
          AND live.observed_head_sha
                IS NOT DISTINCT FROM observation.observed_head_sha
          AND live.observed_is_dirty = observation.observed_is_dirty
          AND NOT EXISTS (
              SELECT 1
              FROM session_attachment_mutation_claims mutation
              JOIN attachment_mutation_checkouts checkout ON checkout.claim_id = mutation.id
              WHERE checkout.materialization_binding_id = live.materialization_binding_id
                AND checkout.created_at >= live.updated_at
          )
        LIMIT 1
        "#,
        materialization_binding_id,
        DISCOVERY_DIRTY_REFRESH_INTERVAL_SECONDS
    )
    .fetch_optional(pool)
    .await?;
    row.map(|(payload, refresh_due)| {
        Ok(LiveDiscoveryProjection {
            snapshot: NativeDiscoverySnapshot::from_storage_json(&payload)
                .map_err(StoreError::Validation)?,
            refresh_due,
        })
    })
    .transpose()
}

/// Acquire one short refresh claim for an exact binding generation.
pub async fn try_claim_refresh(
    pool: &PgPool,
    target: DiscoveryRefreshTarget,
) -> Result<Option<DiscoveryRefreshClaim>, StoreError> {
    let claim_token = Uuid::new_v4();
    let mut tx = pool.begin().await?;
    if !super::action_fence::lock_live_compute_endpoint_generation_tx(
        &mut tx,
        target.compute_endpoint_id,
        target.connection_generation,
    )
    .await?
    {
        return Ok(None);
    }
    super::session_attachment_mutations::lock_mutation_checkout_endpoints_tx(
        &mut tx,
        &[target.compute_endpoint_id],
    )
    .await?;
    super::authoring_context_retirement::lock_active_context_tx(
        &mut tx,
        target.authoring_context_id,
    )
    .await?;
    let acquired = sqlx::query_scalar!(
        r#"
        INSERT INTO authoring_context_discovery_refresh_claims (
            materialization_binding_id, authoring_context_id,
            compute_endpoint_id, connection_generation,
            claim_token, expires_at, created_at
        )
        SELECT $1, $2, $3, $4, $5,
               now() + ($6::bigint * interval '1 second'), clock_timestamp()
        WHERE NOT EXISTS (
            SELECT 1
            FROM session_attachment_mutation_claims mutation
              JOIN attachment_mutation_checkouts checkout ON checkout.claim_id = mutation.id
            WHERE checkout.authoring_context_id = $2
              AND checkout.compute_endpoint_id = $3
              AND mutation.status = 'active'
              AND mutation.lease_expires_at > now()
        )
        ON CONFLICT (materialization_binding_id) DO UPDATE SET
            authoring_context_id = EXCLUDED.authoring_context_id,
            compute_endpoint_id = EXCLUDED.compute_endpoint_id,
            connection_generation = EXCLUDED.connection_generation,
            claim_token = EXCLUDED.claim_token,
            expires_at = EXCLUDED.expires_at,
            created_at = EXCLUDED.created_at
        WHERE (
               authoring_context_discovery_refresh_claims.expires_at <= now()
            OR authoring_context_discovery_refresh_claims.authoring_context_id
                 <> EXCLUDED.authoring_context_id
            OR authoring_context_discovery_refresh_claims.compute_endpoint_id
                 <> EXCLUDED.compute_endpoint_id
            OR authoring_context_discovery_refresh_claims.connection_generation
                 <> EXCLUDED.connection_generation
        )
        AND NOT EXISTS (
            SELECT 1
            FROM session_attachment_mutation_claims mutation
              JOIN attachment_mutation_checkouts checkout ON checkout.claim_id = mutation.id
            WHERE checkout.authoring_context_id = EXCLUDED.authoring_context_id
              AND checkout.compute_endpoint_id = EXCLUDED.compute_endpoint_id
              AND mutation.status = 'active'
              AND mutation.lease_expires_at > now()
        )
        RETURNING claim_token
        "#,
        target.materialization_binding_id,
        target.authoring_context_id,
        target.compute_endpoint_id,
        target.connection_generation,
        claim_token,
        DISCOVERY_REFRESH_CLAIM_TTL_SECONDS
    )
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(acquired.map(|claim_token| DiscoveryRefreshClaim {
        claim_token,
        target,
    }))
}

/// Extend one exact live refresh lease while its endpoint observation is in
/// flight. A lost/expired claim is never resurrected, and an active mutation
/// always wins over discovery.
pub async fn renew_refresh_claim(
    pool: &PgPool,
    claim: &DiscoveryRefreshClaim,
) -> Result<bool, StoreError> {
    let renewed = sqlx::query_scalar!(
        r#"
        UPDATE authoring_context_discovery_refresh_claims refresh
        SET expires_at = now() + ($6::bigint * interval '1 second')
        WHERE refresh.materialization_binding_id = $1
          AND refresh.authoring_context_id = $2
          AND refresh.compute_endpoint_id = $3
          AND refresh.connection_generation = $4
          AND refresh.claim_token = $5
          AND refresh.expires_at > now()
          AND NOT EXISTS (
              SELECT 1
              FROM session_attachment_mutation_claims mutation
              JOIN attachment_mutation_checkouts checkout ON checkout.claim_id = mutation.id
              WHERE checkout.authoring_context_id = refresh.authoring_context_id
                AND checkout.compute_endpoint_id = refresh.compute_endpoint_id
                AND mutation.status = 'active'
                AND mutation.lease_expires_at > now()
          )
        RETURNING true AS "renewed!"
        "#,
        claim.target.materialization_binding_id,
        claim.target.authoring_context_id,
        claim.target.compute_endpoint_id,
        claim.target.connection_generation,
        claim.claim_token,
        DISCOVERY_REFRESH_CLAIM_TTL_SECONDS
    )
    .fetch_optional(pool)
    .await?;
    Ok(renewed.unwrap_or(false))
}

pub async fn release_refresh_claim(
    pool: &PgPool,
    claim: &DiscoveryRefreshClaim,
) -> Result<(), StoreError> {
    sqlx::query!(
        "DELETE FROM authoring_context_discovery_refresh_claims \
         WHERE materialization_binding_id = $1 AND claim_token = $2",
        claim.target.materialization_binding_id,
        claim.claim_token
    )
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn upsert_live_discovery_projection_tx(
    tx: &mut Transaction<'_, Postgres>,
    write: DiscoveryProjectionWrite<'_>,
) -> Result<(), StoreError> {
    // Live inspector state has exactly one independent writer. Full discovery only
    // composes it for callers; never retain a competing copy in the block payload.
    let mut snapshot = write.snapshot.clone();
    snapshot.inspectors.clear();
    let payload = snapshot.to_storage_json().map_err(StoreError::Validation)?;
    sqlx::query!(
        r#"
        INSERT INTO live_discovery_payloads (
            materialization_binding_id, authoring_context_id,
            compute_endpoint_id, connection_generation,
            observed_head_sha, observed_is_dirty, payload, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, now())
        ON CONFLICT (materialization_binding_id) DO UPDATE SET
            authoring_context_id = EXCLUDED.authoring_context_id,
            compute_endpoint_id = EXCLUDED.compute_endpoint_id,
            connection_generation = EXCLUDED.connection_generation,
            observed_head_sha = EXCLUDED.observed_head_sha,
            observed_is_dirty = EXCLUDED.observed_is_dirty,
            payload = EXCLUDED.payload,
            updated_at = EXCLUDED.updated_at
        "#,
        write.materialization_binding_id,
        write.authoring_context_id,
        write.compute_endpoint_id,
        write.connection_generation,
        write.observed_head_sha,
        write.observed_is_dirty,
        payload
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Persist discovery only while the claim and exact placement geometry remain
/// current. An explicit mutation makes the result stale and harmless.
pub async fn persist_claimed_projection(
    pool: &PgPool,
    claim: &DiscoveryRefreshClaim,
    observation: &DiscoveryProjectionObservation,
) -> Result<bool, StoreError> {
    let observed_branch_name = clean(Some(observation.branch_name.clone()))
        .ok_or_else(|| StoreError::Conflict("discovery observation has no branch".to_string()))?;
    if observed_branch_name != claim.target.branch_name {
        return Err(StoreError::Conflict(
            "discovery observation branch does not match its claimed context".to_string(),
        ));
    }
    let observed_head_sha = clean(observation.head_sha.clone());
    observation
        .snapshot
        .validate()
        .map_err(StoreError::Validation)?;

    let mut tx = pool.begin().await?;
    // Fence the generation and checkout admission before locking the binding.
    // The shared endpoint row alone does not exclude a new checkout reservation.
    if !super::action_fence::lock_live_compute_endpoint_generation_tx(
        &mut tx,
        claim.target.compute_endpoint_id,
        claim.target.connection_generation,
    )
    .await?
    {
        tx.commit().await?;
        return Ok(false);
    }
    super::session_attachment_mutations::lock_mutation_checkout_endpoints_tx(
        &mut tx,
        &[claim.target.compute_endpoint_id],
    )
    .await?;
    let current = athena_core_control_service::query_as_checked!(
        (String, Uuid, Uuid, String),
        r#"
        SELECT context.branch_name, context.lab_id,
               context.workspace_id, binding.materialized_path
        FROM authoring_context_discovery_refresh_claims refresh
        JOIN context_materialization_bindings binding
          ON binding.id = refresh.materialization_binding_id
         AND binding.authoring_context_id = refresh.authoring_context_id
         AND binding.compute_endpoint_id = refresh.compute_endpoint_id
         AND binding.binding_state = 'active'
         AND binding.released_at IS NULL
        JOIN compute_endpoints endpoint
          ON endpoint.id = refresh.compute_endpoint_id
         AND endpoint.connection_generation = refresh.connection_generation
         AND endpoint.status = 'connected'
         AND endpoint.connection_lease_expires_at > now()
         AND endpoint.revoked_at IS NULL
        JOIN authoring_contexts context
          ON context.id = refresh.authoring_context_id
         AND context.workspace_id = binding.workspace_id
        WHERE refresh.materialization_binding_id = $1
          AND refresh.authoring_context_id = $2
          AND refresh.compute_endpoint_id = $3
          AND refresh.connection_generation = $4
          AND refresh.claim_token = $5
          AND refresh.expires_at > now()
          AND NOT EXISTS (
              SELECT 1
              FROM session_attachment_mutation_claims mutation
              JOIN attachment_mutation_checkouts checkout ON checkout.claim_id = mutation.id
              WHERE checkout.authoring_context_id = refresh.authoring_context_id
                AND checkout.compute_endpoint_id = refresh.compute_endpoint_id
                AND ((mutation.status = 'active' AND mutation.lease_expires_at > now())
                     OR checkout.created_at >= refresh.created_at)
          )
          AND NOT EXISTS (
              SELECT 1
              FROM live_discovery_payloads live
              WHERE live.materialization_binding_id = refresh.materialization_binding_id
                AND live.updated_at > refresh.created_at
          )
        FOR UPDATE OF refresh, binding
        FOR KEY SHARE OF context
        "#,
        claim.target.materialization_binding_id,
        claim.target.authoring_context_id,
        claim.target.compute_endpoint_id,
        claim.target.connection_generation,
        claim.claim_token
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some((branch_name, lab_id, workspace_id, materialized_path)) = current else {
        tx.commit().await?;
        return Ok(false);
    };
    if branch_name != claim.target.branch_name
        || lab_id != claim.target.lab_id
        || workspace_id != claim.target.workspace_id
        || materialized_path != claim.target.materialized_path
    {
        tx.commit().await?;
        return Ok(false);
    }

    sqlx::query!(
        r#"
        INSERT INTO context_materialization_observations (
            materialization_binding_id, authoring_context_id,
            connection_generation, observed_head_sha, observed_is_dirty,
            last_discovered_sha, last_seen_at, created_at, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $4, now(), now(), now())
        ON CONFLICT (materialization_binding_id) DO UPDATE SET
            authoring_context_id = EXCLUDED.authoring_context_id,
            connection_generation = EXCLUDED.connection_generation,
            observed_head_sha = EXCLUDED.observed_head_sha,
            observed_is_dirty = EXCLUDED.observed_is_dirty,
            last_discovered_sha = EXCLUDED.last_discovered_sha,
            last_seen_at = EXCLUDED.last_seen_at,
            updated_at = EXCLUDED.updated_at
        "#,
        claim.target.materialization_binding_id,
        claim.target.authoring_context_id,
        claim.target.connection_generation,
        observed_head_sha.as_deref(),
        observation.is_dirty
    )
    .execute(&mut *tx)
    .await?;
    upsert_live_discovery_projection_tx(
        &mut tx,
        DiscoveryProjectionWrite {
            materialization_binding_id: claim.target.materialization_binding_id,
            authoring_context_id: claim.target.authoring_context_id,
            compute_endpoint_id: claim.target.compute_endpoint_id,
            connection_generation: claim.target.connection_generation,
            observed_head_sha: observed_head_sha.as_deref(),
            observed_is_dirty: observation.is_dirty,
            snapshot: &observation.snapshot,
        },
    )
    .await?;
    sqlx::query!(
        "DELETE FROM authoring_context_discovery_refresh_claims \
         WHERE materialization_binding_id = $1 AND claim_token = $2",
        claim.target.materialization_binding_id,
        claim.claim_token
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}
