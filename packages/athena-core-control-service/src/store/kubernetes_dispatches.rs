//! Durable Kubernetes ownership survives supervisor replacement and attempt retries.
use athena_core_control::{
    kubernetes::{
        dispatch_job_name, KubernetesInstallationConfig, KubernetesPlacement,
        KubernetesWorkerConfiguration,
    },
    BackendHandle,
};
use athena_proto::runtime::endpoint::v1::AttemptAssignment;
use chrono::{DateTime, Utc};
use prost::Message;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::{AttemptDispatchClaim, StoreError, SupervisorFence};

/// Transfer supervision without rotating dispatch capabilities or changing
/// worker/startup timestamps. Lock Runs before attempts, as worker writes do.
pub(crate) async fn adopt_supervision_tx(
    tx: &mut Transaction<'_, Postgres>,
    endpoint_id: Uuid,
    generation: i64,
) -> Result<(), StoreError> {
    sqlx::query!(
        "SELECT run.id FROM runs run WHERE EXISTS (SELECT 1 FROM execution_attempts attempt \
          WHERE attempt.run_id = run.id AND attempt.compute_endpoint_id = $1 \
            AND attempt.execution_backend = 'kubernetes' AND attempt.status IN ('dispatched','running','killing')) \
         ORDER BY run.id FOR UPDATE", endpoint_id,
    ).fetch_all(&mut **tx).await?;
    sqlx::query!(
        "UPDATE execution_attempts SET claimed_connection_generation = $2 \
         WHERE compute_endpoint_id = $1 AND execution_backend = 'kubernetes' \
           AND status IN ('dispatched','running','killing')",
        endpoint_id,
        generation,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub struct KubernetesDispatch {
    pub dispatch_id: String,
    pub execution_attempt_id: Uuid,
    pub compute_endpoint_backend_id: Uuid,
    pub cluster: String,
    pub namespace: String,
    pub job_name: String,
    pub job_uid: Option<String>,
    pub workers: KubernetesWorkerConfiguration,
    pub placement: KubernetesPlacement,
    pub launch_assignment: Option<AttemptAssignment>,
    pub cleanup_requested_at: Option<DateTime<Utc>>,
}

struct DispatchRow {
    dispatch_id: String,
    execution_attempt_id: Uuid,
    compute_endpoint_backend_id: Uuid,
    cluster: String,
    namespace: String,
    job_name: String,
    job_uid: Option<String>,
    worker_configuration: serde_json::Value,
    placement: serde_json::Value,
    launch_assignment: Option<Vec<u8>>,
    cleanup_requested_at: Option<DateTime<Utc>>,
}

impl TryFrom<DispatchRow> for KubernetesDispatch {
    type Error = StoreError;
    fn try_from(row: DispatchRow) -> Result<Self, Self::Error> {
        Ok(Self {
            dispatch_id: row.dispatch_id,
            execution_attempt_id: row.execution_attempt_id,
            compute_endpoint_backend_id: row.compute_endpoint_backend_id,
            cluster: row.cluster,
            namespace: row.namespace,
            job_name: row.job_name,
            job_uid: row.job_uid,
            workers: decode_worker_configuration(row.worker_configuration)?,
            placement: serde_json::from_value(row.placement).map_err(|error| {
                StoreError::Internal(format!("invalid durable placement: {error}"))
            })?,
            launch_assignment: row
                .launch_assignment
                .map(|bytes| AttemptAssignment::decode(bytes.as_slice()))
                .transpose()
                .map_err(|error| {
                    StoreError::Internal(format!("invalid durable launch assignment: {error}"))
                })?,
            cleanup_requested_at: row.cleanup_requested_at,
        })
    }
}

/// Atomic with dispatch claim, before an assignment can leave the server.
pub(crate) async fn create_intent_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_attempt_id: Uuid,
    claim: &AttemptDispatchClaim,
) -> Result<(), StoreError> {
    let endpoint_id = claim
        .compute_endpoint_id
        .ok_or_else(|| StoreError::Validation("Kubernetes dispatch requires an endpoint".into()))?;
    let config = sqlx::query_scalar!(
        "SELECT kubernetes_config FROM compute_endpoints WHERE id = $1",
        endpoint_id
    )
    .fetch_one(&mut **tx)
    .await?
    .ok_or_else(|| {
        StoreError::Validation(
            "Kubernetes runner must enroll its installation configuration".into(),
        )
    })?;
    let config: KubernetesInstallationConfig = serde_json::from_value(config).map_err(|error| {
        StoreError::Internal(format!("invalid Kubernetes installation: {error}"))
    })?;
    config.validate().map_err(StoreError::Validation)?;
    let materialized = sqlx::query_scalar!(
        "SELECT materialized_node FROM execution_attempts WHERE id = $1",
        execution_attempt_id
    )
    .fetch_one(&mut **tx)
    .await?;
    let materialized = super::attempt_support::decode_materialized_node(materialized)?;
    let names = super::action_tasks::action_secret_names(materialized.as_ref())?;
    let workers = serde_json::to_value(config.workers.for_dispatch(&names))
        .map_err(|error| StoreError::Internal(error.to_string()))?;
    let allocation = sqlx::query_scalar!(
        "SELECT resource_allocation FROM execution_attempts WHERE id = $1",
        execution_attempt_id
    )
    .fetch_one(&mut **tx)
    .await?
    .map(athena_core_control::ResourceAllocation::from_value)
    .transpose()
    .map_err(StoreError::Internal)?;
    let placement = match allocation
        .as_ref()
        .and_then(|allocation| allocation.kubernetes_profile())
    {
        Some(name) => config
            .accelerator_placements
            .get(name)
            .cloned()
            .ok_or_else(|| {
                StoreError::Validation(format!(
                    "Kubernetes profile {name} has no enrolled placement"
                ))
            })?,
        None => config.workers.default_placement(),
    };
    let placement =
        serde_json::to_value(placement).map_err(|error| StoreError::Internal(error.to_string()))?;
    sqlx::query!(
        "INSERT INTO kubernetes_dispatches \
            (dispatch_id, execution_attempt_id, compute_endpoint_id, compute_endpoint_backend_id, cluster, namespace, job_name, worker_configuration, placement) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        claim.dispatch_id, execution_attempt_id, endpoint_id, claim.compute_endpoint_backend_id,
        config.cluster, config.namespace, dispatch_job_name(&claim.dispatch_id), workers, placement,
    ).execute(&mut **tx).await?;
    Ok(())
}

/// The immutable launch payload is persisted before delivery. Signed download
/// URLs are refreshed on delivery, rather than saved as durable intent.
pub async fn persist_assignment(
    pool: &PgPool,
    supervisor: SupervisorFence,
    assignment: &AttemptAssignment,
) -> Result<(), StoreError> {
    let fence = assignment
        .attempt
        .as_ref()
        .ok_or_else(|| StoreError::Validation("assignment omitted its dispatch".into()))?;
    let mut durable = assignment.clone();
    if let Some(bundle) = durable.code_bundle.as_mut() {
        bundle.download_url.clear();
    }
    let payload = durable.encode_to_vec();
    let mut tx = pool.begin().await?;
    supervisor.lock(&mut tx).await?;
    let row = sqlx::query!(
        "SELECT execution_attempt_id, compute_endpoint_backend_id, launch_assignment FROM kubernetes_dispatches \
         WHERE dispatch_id = $1 AND compute_endpoint_id = $2 FOR UPDATE",
        fence.dispatch_id, supervisor.compute_endpoint_id,
    ).fetch_optional(&mut *tx).await?
        .ok_or_else(|| StoreError::Conflict("Kubernetes dispatch has no durable launch intent".into()))?;
    if row.execution_attempt_id.to_string() != fence.execution_attempt_id
        || row.compute_endpoint_backend_id.to_string() != fence.compute_endpoint_backend_id
    {
        return Err(StoreError::Conflict(
            "Kubernetes assignment changed dispatch ownership".into(),
        ));
    }
    if let Some(previous) = row.launch_assignment {
        if previous != payload {
            return Err(StoreError::Conflict(
                "Kubernetes dispatch already has a different launch assignment".into(),
            ));
        }
    } else {
        sqlx::query!(
            "UPDATE kubernetes_dispatches SET launch_assignment = $2 WHERE dispatch_id = $1",
            fence.dispatch_id,
            payload
        )
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// The current supervisor may report a retired dispatch's resource: that Job
/// still needs exact-UID cleanup, even when the attempt has moved to a retry.
pub async fn record_resource(
    pool: &PgPool,
    supervisor: SupervisorFence,
    dispatch_id: &str,
    handle: &BackendHandle,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    supervisor.lock(&mut tx).await?;
    record_resource_tx(&mut tx, supervisor.compute_endpoint_id, dispatch_id, handle).await?;
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn record_resource_tx(
    tx: &mut Transaction<'_, Postgres>,
    endpoint_id: Uuid,
    dispatch_id: &str,
    handle: &BackendHandle,
) -> Result<(), StoreError> {
    handle
        .validate()
        .map_err(|error| StoreError::Validation(error.into()))?;
    let BackendHandle::KubernetesJob {
        cluster,
        namespace,
        name,
        uid,
    } = handle
    else {
        return Err(StoreError::Validation(
            "Kubernetes dispatch requires a Job identity".into(),
        ));
    };
    let row = sqlx::query!(
        "SELECT cluster, namespace, job_name, job_uid, cleanup_completed_at FROM kubernetes_dispatches \
         WHERE dispatch_id = $1 AND compute_endpoint_id = $2 FOR UPDATE",
        dispatch_id,
        endpoint_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("Kubernetes resource has no launch intent".into()))?;
    if row.cluster != *cluster
        || row.namespace != *namespace
        || row.job_name != *name
        || (row.job_uid.as_ref().is_some_and(|previous| previous != uid)
            && row.cleanup_completed_at.is_none())
    {
        return Err(StoreError::Conflict(
            "Kubernetes Job does not match its immutable dispatch target".into(),
        ));
    }
    // An in-flight old create may land after exact cleanup was confirmed. The
    // retired dispatch remains cleanup-only; observing its new UID reopens that
    // obligation without changing or resurrecting any execution authority.
    sqlx::query!("UPDATE kubernetes_dispatches SET job_uid = $2, cleanup_completed_at = CASE WHEN job_uid IS DISTINCT FROM $2 THEN NULL ELSE cleanup_completed_at END WHERE dispatch_id = $1", dispatch_id, uid)
        .execute(&mut **tx).await?;
    Ok(())
}

/// Materialize cancellation/retirement cleanup before authorizing deletion.
pub async fn reconcile(
    pool: &PgPool,
    supervisor: SupervisorFence,
) -> Result<Vec<KubernetesDispatch>, StoreError> {
    reconcile_page(pool, supervisor, None, 128).await
}

/// Keyset pagination bounds both database work and transport frames. Reaching
/// the end resets the next pass; new rows are picked up on that pass.
pub async fn reconcile_page(
    pool: &PgPool,
    supervisor: SupervisorFence,
    after: Option<&str>,
    limit: i64,
) -> Result<Vec<KubernetesDispatch>, StoreError> {
    let mut tx = pool.begin().await?;
    supervisor.lock(&mut tx).await?;
    sqlx::query!(
        "UPDATE kubernetes_dispatches dispatch SET cleanup_requested_at = now() \
         WHERE dispatch.compute_endpoint_id = $1 AND dispatch.cleanup_requested_at IS NULL \
           AND NOT EXISTS (SELECT 1 FROM execution_attempts attempt JOIN runs run ON run.id = attempt.run_id \
                           WHERE attempt.id = dispatch.execution_attempt_id AND attempt.dispatch_id = dispatch.dispatch_id \
                             AND attempt.status IN ('dispatched', 'running') \
                             AND run.status IN ('running', 'paused'))", supervisor.compute_endpoint_id,
    ).execute(&mut *tx).await?;
    let rows = sqlx::query_as!(DispatchRow,
        "SELECT dispatch_id, execution_attempt_id, compute_endpoint_backend_id, cluster, namespace, job_name, job_uid, \
                worker_configuration, placement, launch_assignment, cleanup_requested_at \
         FROM kubernetes_dispatches WHERE compute_endpoint_id = $1 AND cleanup_completed_at IS NULL \
           AND ($2::text IS NULL OR dispatch_id > $2) ORDER BY dispatch_id LIMIT $3",
        supervisor.compute_endpoint_id, after, limit.clamp(1, 128),
    ).fetch_all(&mut *tx).await?;
    let result = rows
        .into_iter()
        .map(KubernetesDispatch::try_from)
        .collect::<Result<Vec<_>, _>>()?;
    tx.commit().await?;
    Ok(result)
}

/// Acknowledge an exact UID is absent. No UID is valid only when no Job has
/// ever been observed. API errors must never be translated into this report.
pub async fn cleanup_authorized(
    pool: &PgPool,
    supervisor: SupervisorFence,
    dispatch_id: &str,
    job_uid: Option<&str>,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    supervisor.lock(&mut tx).await?;
    let authorized = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM kubernetes_dispatches \
         WHERE dispatch_id = $1 AND compute_endpoint_id = $2 AND cleanup_requested_at IS NOT NULL \
           AND job_uid IS NOT DISTINCT FROM $3) AS \"authorized!\"",
        dispatch_id,
        supervisor.compute_endpoint_id,
        job_uid,
    )
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(authorized)
}

pub async fn confirm_cleanup(
    pool: &PgPool,
    supervisor: SupervisorFence,
    dispatch_id: &str,
    job_uid: Option<&str>,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    supervisor.lock(&mut tx).await?;
    let updated = sqlx::query!(
        "UPDATE kubernetes_dispatches SET cleanup_completed_at = COALESCE(cleanup_completed_at, now()), launch_assignment = NULL \
         WHERE dispatch_id = $1 AND compute_endpoint_id = $2 AND cleanup_requested_at IS NOT NULL AND job_uid IS NOT DISTINCT FROM $3",
        dispatch_id, supervisor.compute_endpoint_id, job_uid,
    ).execute(&mut *tx).await?.rows_affected();
    tx.commit().await?;
    Ok(updated == 1)
}

pub(crate) async fn worker_configuration_tx(
    tx: &mut Transaction<'_, Postgres>,
    dispatch_id: &str,
) -> Result<KubernetesWorkerConfiguration, StoreError> {
    let workers = sqlx::query_scalar!(
        "SELECT worker_configuration FROM kubernetes_dispatches WHERE dispatch_id = $1",
        dispatch_id
    )
    .fetch_one(&mut **tx)
    .await?;
    decode_worker_configuration(workers)
}

fn decode_worker_configuration(
    value: serde_json::Value,
) -> Result<KubernetesWorkerConfiguration, StoreError> {
    let workers: KubernetesWorkerConfiguration =
        serde_json::from_value(value).map_err(|error| {
            StoreError::Internal(format!("invalid Kubernetes worker configuration: {error}"))
        })?;
    workers.validate().map_err(StoreError::Internal)?;
    Ok(workers)
}

/// Only the still-current dispatch may recover a launch that crashed before
/// its wire assignment was persisted. Never read retry state for an old Job.
pub async fn launch_bundle(
    pool: &PgPool,
    dispatch_id: &str,
) -> Result<Option<serde_json::Value>, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT attempt.code_bundle_ref FROM execution_attempts attempt \
         JOIN kubernetes_dispatches dispatch ON dispatch.execution_attempt_id = attempt.id AND dispatch.dispatch_id = attempt.dispatch_id \
         WHERE dispatch.dispatch_id = $1 AND dispatch.cleanup_requested_at IS NULL",
        dispatch_id,
    ).fetch_optional(pool).await?.flatten())
}

/// Graceful process shutdown releases supervision after detaching from Jobs.
/// A transport disconnect alone does not have this authority or meaning.
pub async fn release_supervisor(
    pool: &PgPool,
    supervisor: SupervisorFence,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    supervisor.lock(&mut tx).await?;
    sqlx::query!(
        "UPDATE compute_endpoints SET connection_lease_expires_at = clock_timestamp() \
         WHERE id = $1 AND kubernetes_config IS NOT NULL",
        supervisor.compute_endpoint_id,
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Callers hold the affected endpoints exclusively, fencing dispatch and
/// resource reports while removing the authority that can finish cleanup.
pub(super) async fn require_cleanup_complete_tx(
    tx: &mut Transaction<'_, Postgres>,
    endpoint_ids: &[Uuid],
) -> Result<(), StoreError> {
    let pending = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM kubernetes_dispatches WHERE compute_endpoint_id = ANY($1) \
         AND cleanup_completed_at IS NULL) AS \"pending!\"",
        endpoint_ids,
    )
    .fetch_one(&mut **tx)
    .await?;
    if pending {
        return Err(StoreError::Conflict("Kubernetes Job cleanup is still pending. Reconnect the runner and finish cleanup before removing its authority.".into()));
    }
    Ok(())
}

pub(super) async fn prepare_lab_deletion_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
) -> Result<(), StoreError> {
    let endpoints = sqlx::query_scalar!(
        "SELECT endpoint.id FROM compute_endpoints endpoint JOIN compute_pools pool ON pool.id = endpoint.compute_pool_id \
         WHERE pool.lab_id = $1 ORDER BY endpoint.id FOR UPDATE OF endpoint", lab_id,
    ).fetch_all(&mut **tx).await?;
    require_cleanup_complete_tx(tx, &endpoints).await?;
    // Run deletion preserves resource history. Deleting the entire Lab may
    // retire that history only after all physical cleanup is acknowledged.
    sqlx::query!("DELETE FROM kubernetes_dispatches WHERE compute_endpoint_id = ANY($1) AND cleanup_completed_at IS NOT NULL", &endpoints)
        .execute(&mut **tx).await?;
    Ok(())
}
