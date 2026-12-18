//! Resource reservations owned by an attachment operation's existing lease.
//!
//! A checkout is the context's materialization slot on one endpoint. The slot
//! exists before its binding does, so preparation and adoption use the same
//! exclusion as ordinary edits. The captured binding and connection generation
//! fence execution; they do not split the exclusion identity on reconnect.

use super::{lock_live_attachment_mutation_claim_tx, AttachmentMutationClaim};
use crate::store::{StoreConflictKind, StoreError};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

/// Fence endpoint generations, then serialize short checkout admission decisions.
/// Action authority already holds an endpoint SHARE lock before locking its Run;
/// strengthening that row lock here would deadlock with another action reader
/// waiting on the same Run. Use a separate transaction advisory lock, as other
/// admission boundaries do. Durable exclusion still belongs to checkout claims.
/// Multi-endpoint placement acquires all row fences before advisory locks, in
/// UUID order, and never upgrades either lock after acquiring downstream rows.
pub async fn lock_mutation_checkout_endpoints_tx(
    tx: &mut Transaction<'_, Postgres>,
    endpoint_ids: &[Uuid],
) -> Result<(), StoreError> {
    let endpoints = sqlx::query!(
        "SELECT id FROM compute_endpoints WHERE id = ANY($1) ORDER BY id FOR SHARE",
        endpoint_ids,
    )
    .fetch_all(&mut **tx)
    .await?;
    for endpoint in endpoints {
        sqlx::query!(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            format!("checkout-admission:{}", endpoint.id),
        )
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// Also used by passive observations: inspection and the following write happen
/// under the same short transaction lock as checkout reservation admission.
pub async fn checkout_mutation_in_progress_tx(
    tx: &mut Transaction<'_, Postgres>,
    context_id: Uuid,
    endpoint_id: Uuid,
    except_claim_id: Option<Uuid>,
) -> Result<bool, StoreError> {
    lock_mutation_checkout_endpoints_tx(tx, &[endpoint_id]).await?;
    Ok(sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM attachment_mutation_checkouts checkout \
         JOIN session_attachment_mutation_claims claim ON claim.id = checkout.claim_id \
         WHERE checkout.authoring_context_id = $1 AND checkout.compute_endpoint_id = $2 \
           AND claim.status = 'active' AND claim.lease_expires_at > now() \
           AND ($3::uuid IS NULL OR claim.id <> $3)) AS \"busy!\"",
        context_id,
        endpoint_id,
        except_claim_id,
    )
    .fetch_one(&mut **tx)
    .await?)
}

/// Reserve an existing checkout or its not-yet-materialized destination before
/// dispatch. Repeating the exact reservation is idempotent; changing its target
/// or endpoint generation is not. Adoption may reserve more than one endpoint.
pub async fn reserve_mutation_checkout_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: AttachmentMutationClaim,
    endpoint_id: Uuid,
    connection_generation: i64,
    binding_id: Option<Uuid>,
) -> Result<(), StoreError> {
    lock_live_attachment_mutation_claim_tx(tx, claim).await?;
    if checkout_mutation_in_progress_tx(tx, claim.authoring_context_id, endpoint_id, Some(claim.id))
        .await?
    {
        return Err(StoreError::coded_conflict(
            StoreConflictKind::AttachmentMutationBusy,
        ));
    }
    let valid = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM compute_endpoints endpoint \
         JOIN authoring_contexts context ON context.id = $2 \
         WHERE endpoint.id = $1 AND context.id = $2 \
           AND endpoint.connection_generation = $3 \
           AND ($4::uuid IS NULL OR EXISTS (SELECT 1 FROM context_materialization_bindings binding \
                WHERE binding.id = $4 AND binding.authoring_context_id = context.id \
                  AND binding.compute_endpoint_id = endpoint.id \
                  AND binding.binding_state = 'active' AND binding.released_at IS NULL))) AS \"valid!\"",
        endpoint_id,
        claim.authoring_context_id,
        connection_generation,
        binding_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    if !valid {
        return Err(StoreError::Conflict(
            "mutation checkout or endpoint generation changed".into(),
        ));
    }
    let reserved = sqlx::query!(
        "INSERT INTO attachment_mutation_checkouts \
             (claim_id, authoring_context_id, compute_endpoint_id, connection_generation, materialization_binding_id) \
         VALUES ($1, $2, $3, $4, $5) \
         ON CONFLICT (claim_id, authoring_context_id, compute_endpoint_id) DO UPDATE SET \
             materialization_binding_id = COALESCE(attachment_mutation_checkouts.materialization_binding_id, EXCLUDED.materialization_binding_id) \
         WHERE attachment_mutation_checkouts.connection_generation = EXCLUDED.connection_generation \
           AND (attachment_mutation_checkouts.materialization_binding_id IS NULL \
                OR attachment_mutation_checkouts.materialization_binding_id IS NOT DISTINCT FROM EXCLUDED.materialization_binding_id)",
        claim.id,
        claim.authoring_context_id,
        endpoint_id,
        connection_generation,
        binding_id,
    )
    .execute(&mut **tx)
    .await?;
    if reserved.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "mutation checkout reservation changed".into(),
        ));
    }
    Ok(())
}

/// Publication is the only durable exclusion at the logical branch. A workspace
/// is unique per lab/repository and a context per workspace/branch, so context ID
/// identifies exactly the same branch as published_branch_heads' unique key.
pub async fn reserve_mutation_publication_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: AttachmentMutationClaim,
) -> Result<(), StoreError> {
    lock_live_attachment_mutation_claim_tx(tx, claim).await?;
    sqlx::query!(
        "UPDATE session_attachment_mutation_claims SET status = 'expired', completed_at = now() \
         WHERE id IN (SELECT id FROM session_attachment_mutation_claims \
             WHERE authoring_context_id = $1 AND reserves_publication \
               AND status = 'active' AND lease_expires_at <= now() \
             FOR UPDATE SKIP LOCKED)",
        claim.authoring_context_id,
    )
    .execute(&mut **tx)
    .await?;
    let busy = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM session_attachment_mutation_claims \
         WHERE authoring_context_id = $1 AND reserves_publication \
           AND status = 'active' AND id <> $2) AS \"busy!\"",
        claim.authoring_context_id,
        claim.id,
    )
    .fetch_one(&mut **tx)
    .await?;
    if busy {
        return Err(StoreError::coded_conflict(
            StoreConflictKind::AttachmentMutationBusy,
        ));
    }
    sqlx::query!(
        "UPDATE session_attachment_mutation_claims SET reserves_publication = true WHERE id = $1",
        claim.id,
    )
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        if error
            .as_database_error()
            .and_then(|error| error.constraint())
            == Some("uq_session_attachment_mutation_claims_active_publication")
        {
            StoreError::coded_conflict(StoreConflictKind::AttachmentMutationBusy)
        } else {
            StoreError::Database(error)
        }
    })?;
    Ok(())
}

/// Settlement proves the reservation made before dispatch. It must never acquire
/// a replacement resource from a late endpoint result.
pub async fn require_mutation_checkout_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: AttachmentMutationClaim,
    endpoint_id: Uuid,
    connection_generation: i64,
    binding_id: Option<Uuid>,
) -> Result<(), StoreError> {
    lock_live_attachment_mutation_claim_tx(tx, claim).await?;
    let reserved = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM attachment_mutation_checkouts \
         WHERE claim_id = $1 AND authoring_context_id = $2 \
           AND compute_endpoint_id = $3 AND connection_generation = $4 \
           AND ($5::uuid IS NULL OR materialization_binding_id = $5)) AS \"reserved!\"",
        claim.id,
        claim.authoring_context_id,
        endpoint_id,
        connection_generation,
        binding_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    if !reserved {
        return Err(StoreError::Conflict(
            "operation does not own the dispatched checkout".into(),
        ));
    }
    Ok(())
}
