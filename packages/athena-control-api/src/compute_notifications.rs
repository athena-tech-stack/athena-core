//! Canonical post-commit fanout for compute-capacity changes.
//!
//! Endpoint transitions identify the process that changed. Pool-wide changes
//! may omit an endpoint identity. Both paths share this generated projection.

use crate::live_fanout::LiveNotification;
use athena_proto::notification::v1 as notification_pb;
use athena_runtime_plane_service::state::RuntimePlaneState;
use uuid::Uuid;

pub(crate) fn publish_compute_status(
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    compute_pool_id: Uuid,
    compute_endpoint_id: Option<Uuid>,
) {
    crate::live_fanout::publish_lab_notification(
        runtime,
        lab_id,
        LiveNotification::ComputeStatus(notification_pb::ComputeStatus {
            compute_pool_id: compute_pool_id.to_string(),
            compute_endpoint_id: compute_endpoint_id.map(|id| id.to_string()),
        }),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publishes_endpoint_and_pool_wide_compute_invalidations() {
        let runtime = RuntimePlaneState::default();
        let lab_id = Uuid::new_v4();
        let pool_id = Uuid::new_v4();
        let endpoint_id = Uuid::new_v4();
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

        publish_compute_status(&runtime, lab_id, pool_id, Some(endpoint_id));
        publish_compute_status(&runtime, lab_id, pool_id, None);

        let next = || {
            runtime
                .live_events
                .next(crate::live_fanout::LAB_NOTIFICATION_SCOPE, subscriber_id)
        };
        let endpoint_event = next().envelope.expect("endpoint compute notification");
        assert_eq!(endpoint_event.key, lab_id);
        assert_eq!(
            endpoint_event.payload["computeStatus"]["computePoolId"],
            pool_id.to_string()
        );
        assert_eq!(
            endpoint_event.payload["computeStatus"]["computeEndpointId"],
            endpoint_id.to_string()
        );

        let pool_event = next().envelope.expect("pool-wide compute notification");
        assert_eq!(pool_event.key, lab_id);
        assert_eq!(
            pool_event.payload["computeStatus"]["computePoolId"],
            pool_id.to_string()
        );
        assert!(pool_event.payload["computeStatus"]["computeEndpointId"].is_null());
    }
}
