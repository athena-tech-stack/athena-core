//! Canonical post-commit projection for run lifecycle notifications.
//!
//! Store commands return typed committed facts. This module is the only place
//! that maps those facts into the generated live wire union and selects the
//! lab topic. Routes and background loops only hand outcomes to this owner.

use crate::live_fanout::LiveNotification;
use athena_core_control_service::store::RunLiveNotification;
use athena_proto::notification::v1::RunInvalidation;
use athena_runtime_plane_service::state::RuntimePlaneState;
use uuid::Uuid;

pub(crate) fn project_run_notification(
    notification: &RunLiveNotification,
) -> (Uuid, LiveNotification) {
    match notification {
        RunLiveNotification::Created { run } => (
            run.lab_id,
            LiveNotification::RunCreated(RunInvalidation {
                run_id: run.run_id.to_string(),
            }),
        ),
        RunLiveNotification::Status { run } => (
            run.lab_id,
            LiveNotification::RunStatus(RunInvalidation {
                run_id: run.run_id.to_string(),
            }),
        ),
        RunLiveNotification::Deleted { lab_id, run_id } => (
            *lab_id,
            LiveNotification::RunDeleted(RunInvalidation {
                run_id: run_id.to_string(),
            }),
        ),
    }
}

pub(crate) fn publish_run_notification(
    runtime: &RuntimePlaneState,
    notification: Option<&RunLiveNotification>,
) {
    if let Some(notification) = notification {
        let (lab_id, notification) = project_run_notification(notification);
        crate::live_fanout::publish_lab_notification(runtime, lab_id, notification);
    }
}

pub(crate) fn publish_run_notifications<'a>(
    runtime: &RuntimePlaneState,
    notifications: impl IntoIterator<Item = &'a RunLiveNotification>,
) {
    for notification in notifications {
        publish_run_notification(runtime, Some(notification));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::{project_run_status, RunStatus};
    use athena_core_control_service::store::RunLiveStatusProjection;

    fn run_projection(status: RunStatus) -> RunLiveStatusProjection {
        RunLiveStatusProjection {
            lab_id: Uuid::new_v4(),
            run_id: Uuid::new_v4(),
            status,
            held_nodes: None,
            pause_gate: None,
            projection: project_run_status(status, false, false, &[]),
        }
    }

    #[test]
    fn projects_only_the_identity_needed_to_invalidate_canonical_reads() {
        let run = run_projection(RunStatus::Running);
        for (source, key) in [
            (
                RunLiveNotification::Created { run: run.clone() },
                "runCreated",
            ),
            (
                RunLiveNotification::Status { run: run.clone() },
                "runStatus",
            ),
            (
                RunLiveNotification::Deleted {
                    lab_id: run.lab_id,
                    run_id: run.run_id,
                },
                "runDeleted",
            ),
        ] {
            let (lab, notification) = project_run_notification(&source);
            assert_eq!(lab, run.lab_id);
            assert_eq!(
                crate::live_fanout::notification_value(&notification),
                serde_json::json!({key: {"runId": run.run_id}})
            );
            let runtime = RuntimePlaneState::default();
            let watched = runtime
                .control_wakeups
                .run_snapshots
                .subscribe(&[run.run_id]);
            let unrelated = runtime
                .control_wakeups
                .run_snapshots
                .subscribe(&[Uuid::new_v4()]);
            publish_run_notification(&runtime, Some(&source));
            assert_eq!(
                watched.wake.take(),
                Some(athena_runtime_plane_service::state::DirtyBatch::Ids(vec![
                    run.run_id
                ]))
            );
            assert!(unrelated.wake.take().is_none());
        }
    }

    #[test]
    fn publishes_once_to_the_owning_lab_and_skips_empty_outcomes() {
        let runtime = RuntimePlaneState::default();
        let run = run_projection(RunStatus::Running);
        let owning_subscriber = Uuid::new_v4();
        let other_subscriber = Uuid::new_v4();
        {
            let subscribe = |keys, id| {
                runtime
                    .live_events
                    .subscribe(crate::live_fanout::LAB_NOTIFICATION_SCOPE, keys, id)
                    .unwrap()
            };
            subscribe([run.lab_id], owning_subscriber);
            subscribe([Uuid::new_v4()], other_subscriber);
        }

        publish_run_notification(
            &runtime,
            Some(&RunLiveNotification::Status { run: run.clone() }),
        );
        publish_run_notification(&runtime, None);

        let next = |id| {
            runtime
                .live_events
                .next(crate::live_fanout::LAB_NOTIFICATION_SCOPE, id)
        };
        let delivered = next(owning_subscriber)
            .envelope
            .expect("owning lab notification");
        assert_eq!(delivered.key, run.lab_id);
        assert_eq!(
            delivered.payload["runStatus"]["runId"],
            run.run_id.to_string()
        );
        assert!(next(owning_subscriber).envelope.is_none());
        assert!(next(other_subscriber).envelope.is_none());
    }
}
