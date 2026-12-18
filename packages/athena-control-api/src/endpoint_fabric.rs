//! Durable typed endpoint command outbox.
//! Generated protobuf bytes are persisted before delivery. Any API replica may
//! enqueue a command; only the replica holding the generation-fenced gRPC
//! stream delivers it. Results remain on-row for application projection.

use std::collections::{BTreeSet, HashMap};

#[cfg(test)]
use athena_proto::endpoint_command_payload_digest;
#[cfg(test)]
use athena_proto::runtime::endpoint::v1::{EndpointCommand, MaterializationFence};
use athena_runtime_plane::{ComputeEndpointConnectionGeneration, EndpointRegistration};
use athena_runtime_plane_service::state::{
    DirtyBatch, EndpointCommandIngress, EndpointCommandPersistenceAck, RuntimePlaneState,
};
use chrono::Utc;
#[cfg(test)]
use prost::Message;
use sqlx::PgPool;
use tokio::sync::mpsc;
use tracing::warn;
use uuid::Uuid;

pub(crate) use crate::endpoint_command_journal::cleanup_endpoint_fabric;
use crate::endpoint_command_journal::{
    deliver_request_results, delivery::deliver_commands, persist_one_command,
};
use crate::endpoint_transport::{EndpointGateway, EndpointResponseWaiters};
#[cfg(test)]
use crate::session_attachments::settlement::project_completed_materialization;
use crate::session_attachments::settlement::project_completed_materializations;

use crate::control_notifications::{next_work, reconcile_interval};

pub(crate) fn spawn_endpoint_fabric(
    pool: PgPool,
    runtime: RuntimePlaneState,
    gateway: EndpointGateway,
    response_waiters: EndpointResponseWaiters,
) -> Vec<tokio::task::JoinHandle<()>> {
    let (sender, receiver) = mpsc::channel(10_000);
    if let Ok(mut ingress) = runtime.endpoint_command_ingress.lock() {
        *ingress = Some(sender);
    }

    let shutdown = runtime.shutdown.clone();
    let process_id = runtime.process_id;
    vec![
        tokio::spawn(persist_commands(pool.clone(), receiver, shutdown.clone())),
        tokio::spawn(deliver_commands(
            pool.clone(),
            gateway,
            process_id,
            shutdown.clone(),
        )),
        tokio::spawn(project_endpoint_registry(
            pool.clone(),
            runtime.clone(),
            shutdown.clone(),
        )),
        tokio::spawn(project_materialization_results(
            pool.clone(),
            runtime.clone(),
            shutdown.clone(),
        )),
        tokio::spawn(deliver_request_results(
            pool,
            runtime,
            response_waiters,
            shutdown,
        )),
    ]
}

async fn persist_commands(
    pool: PgPool,
    mut receiver: mpsc::Receiver<EndpointCommandIngress>,
    shutdown: tokio_util::sync::CancellationToken,
) {
    loop {
        let ingress = tokio::select! {
            ingress = receiver.recv() => ingress,
            _ = shutdown.cancelled() => {
                receiver.close();
                receiver.recv().await
            }
        };
        let Some(ingress) = ingress else {
            return;
        };
        let persistence = persist_one_command(&pool, &ingress).await;
        if let Some(persisted) = ingress.persisted {
            let _ = persisted.send(persistence);
        } else if !matches!(persistence, EndpointCommandPersistenceAck::Persisted) {
            warn!(
                outcome = ?persistence,
                command_id = %ingress.command_id,
                compute_endpoint_id = %ingress.compute_endpoint_id,
                "endpoint command persistence failed"
            );
        }
    }
}

async fn project_materialization_results(
    pool: PgPool,
    runtime: RuntimePlaneState,
    shutdown: tokio_util::sync::CancellationToken,
) {
    let mut reconcile = reconcile_interval();
    while let Some(batch) = next_work(
        &runtime.control_wakeups.materializations,
        &mut reconcile,
        &shutdown,
    )
    .await
    {
        let ids = match &batch {
            DirtyBatch::All => None,
            DirtyBatch::Ids(ids) => Some(ids.as_slice()),
        };
        if let Err(error) = project_completed_materializations(&pool, ids, &shutdown).await {
            warn!(%error, "durable materialization result projection failed");
        }
    }
}

async fn project_endpoint_registry(
    pool: PgPool,
    runtime: RuntimePlaneState,
    shutdown: tokio_util::sync::CancellationToken,
) {
    let mut reconcile = reconcile_interval();
    while let Some(batch) = next_work(
        &runtime.control_wakeups.endpoint_registry,
        &mut reconcile,
        &shutdown,
    )
    .await
    {
        let ids = match &batch {
            DirtyBatch::All => None,
            DirtyBatch::Ids(ids) => Some(ids.as_slice()),
        };
        if let Err(error) = reconcile_endpoint_registry(&pool, &runtime, ids).await {
            warn!(%error, "distributed sync endpoint registry refresh failed");
        }
    }
}

struct RegistryRow {
    id: Uuid,
    lab_id: Uuid,
    connection_generation: i64,
}

async fn reconcile_endpoint_registry(
    pool: &PgPool,
    runtime: &RuntimePlaneState,
    changed_ids: Option<&[Uuid]>,
) -> Result<(), sqlx::Error> {
    let projection_started_at = Utc::now();
    let rows = match changed_ids {
        Some(ids) => sqlx::query_as!(RegistryRow,
        "SELECT endpoint.id, compute_pool.lab_id, \
                endpoint.connection_generation AS \"connection_generation!\" \
         FROM compute_endpoints endpoint \
         JOIN compute_pools compute_pool ON compute_pool.id = endpoint.compute_pool_id \
         WHERE endpoint.id = ANY($1) AND endpoint.kind = 'daemon' AND endpoint.status = 'connected' \
           AND endpoint.connection_generation IS NOT NULL \
           AND endpoint.connection_lease_expires_at > now() \
           AND endpoint.revoked_at IS NULL",
        ids
    )
    .fetch_all(pool)
    .await?,
        None => sqlx::query_as!(RegistryRow,
        "SELECT endpoint.id, compute_pool.lab_id, \
                endpoint.connection_generation AS \"connection_generation!\" \
         FROM compute_endpoints endpoint \
         JOIN compute_pools compute_pool ON compute_pool.id = endpoint.compute_pool_id \
         WHERE endpoint.kind = 'daemon' AND endpoint.status = 'connected' \
           AND endpoint.connection_generation IS NOT NULL \
           AND endpoint.connection_lease_expires_at > now() \
           AND endpoint.revoked_at IS NULL"
    )
    .fetch_all(pool)
    .await?,
    };

    let mut registrations = HashMap::<Uuid, EndpointRegistration>::new();
    for row in rows {
        let generation = u64::try_from(row.connection_generation)
            .ok()
            .and_then(|value| ComputeEndpointConnectionGeneration::new(value).ok())
            .ok_or_else(|| {
                sqlx::Error::Protocol(
                    format!("compute endpoint {} has an invalid generation", row.id).into(),
                )
            })?;
        registrations.insert(
            row.id,
            EndpointRegistration {
                compute_endpoint_id: row.id,
                lab_id: row.lab_id,
                connection_generation: generation,
                workspace_ids: BTreeSet::new(),
            },
        );
    }
    if !registrations.is_empty() {
        let endpoint_ids = registrations.keys().copied().collect::<Vec<_>>();
        let bindings = sqlx::query!(
            "SELECT compute_endpoint_id, workspace_id \
             FROM compute_endpoint_repository_mounts \
             WHERE compute_endpoint_id = ANY($1)",
            &endpoint_ids
        )
        .fetch_all(pool)
        .await?;
        for binding in bindings {
            if let Some(registration) = registrations.get_mut(&binding.compute_endpoint_id) {
                registration.workspace_ids.insert(binding.workspace_id);
            }
        }
    }
    for error in runtime.endpoints.reconcile(
        registrations.into_values().collect(),
        projection_started_at,
        changed_ids,
    ) {
        warn!(%error, "sync endpoint registry projection rejected");
    }
    Ok(())
}

#[cfg(test)]
mod tests;
