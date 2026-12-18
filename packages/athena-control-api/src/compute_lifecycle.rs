//! Post-commit projections shared by durable compute-endpoint disconnect paths.

use athena_core_control_service::store::{ComputeEndpointLifecycleOutcome, PgCoreControlStore};
use athena_runtime_plane_service::state::RuntimePlaneState;

pub(crate) async fn publish_compute_endpoint_disconnect(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    outcome: &ComputeEndpointLifecycleOutcome,
) {
    crate::workspace_notifications::publish_workspace_status_updates(
        store,
        runtime,
        outcome.lab_id,
        &outcome.workspace_ids,
    )
    .await;
    crate::compute_notifications::publish_compute_status(
        runtime,
        outcome.lab_id,
        outcome.compute_pool_id,
        Some(outcome.compute_endpoint_id),
    );
    crate::run_engine::wake_scheduler(runtime);
}

#[cfg(test)]
mod tests {
    use super::*;

    use sqlx::postgres::PgPoolOptions;
    use uuid::Uuid;

    #[tokio::test]
    async fn disconnect_projection_publishes_compute_status_and_wakes_lab() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgresql://unused:unused@127.0.0.1/unused")
            .expect("lazy pool");
        let store = PgCoreControlStore::new(pool);
        let runtime = RuntimePlaneState::default();
        let endpoint_id = Uuid::new_v4();
        let pool_id = Uuid::new_v4();
        let lab_id = Uuid::new_v4();
        let subscriber_id = Uuid::new_v4();
        {
            runtime
                .live_events
                .subscribe(
                    crate::live_fanout::LAB_NOTIFICATION_SCOPE,
                    [lab_id],
                    subscriber_id,
                )
                .unwrap();
        }
        let outcome = ComputeEndpointLifecycleOutcome {
            compute_endpoint_id: endpoint_id,
            compute_pool_id: pool_id,
            lab_id,
            connection_generation: 1,
            workspace_ids: Vec::new(),
        };

        publish_compute_endpoint_disconnect(&store, &runtime, &outcome).await;

        let event = runtime
            .live_events
            .next(crate::live_fanout::LAB_NOTIFICATION_SCOPE, subscriber_id)
            .envelope
            .expect("compute status notification");
        assert_eq!(event.key, lab_id);
        assert_eq!(
            event.payload["computeStatus"]["computePoolId"],
            pool_id.to_string()
        );
        assert_eq!(
            event.payload["computeStatus"]["computeEndpointId"],
            endpoint_id.to_string()
        );
        tokio::time::timeout(
            std::time::Duration::from_millis(50),
            runtime.run_coordinator_wake.notified(),
        )
        .await
        .expect("scheduler hint was published");
    }
}
