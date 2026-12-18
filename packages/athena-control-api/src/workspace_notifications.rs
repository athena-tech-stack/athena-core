//! Canonical post-commit fanout for workspace connection-state changes.
//!
//! Daemon lifecycle transitions invalidate lab views and deliver caller-specific
//! status snapshots through each authorized member's notification stream.

use crate::live_fanout::LiveNotification;
use athena_core_control_service::store::PgCoreControlStore;
use athena_proto::notification::v1 as notification_pb;
use athena_runtime_plane_service::state::RuntimePlaneState;
use uuid::Uuid;

pub(crate) async fn publish_workspace_status_updates(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    workspace_ids: &[Uuid],
) {
    let mut workspace_ids = workspace_ids.to_vec();
    workspace_ids.sort_unstable();
    workspace_ids.dedup();

    for workspace_id in workspace_ids {
        let exists = sqlx::query_scalar!(
            "SELECT EXISTS(SELECT 1 FROM workspaces WHERE id = $1 AND lab_id = $2) AS \"exists!\"",
            workspace_id,
            lab_id,
        )
        .fetch_one(store.pool())
        .await;
        match exists {
            Ok(true) => {}
            Ok(false) => continue,
            Err(error) => {
                tracing::warn!(
                    %error,
                    %lab_id,
                    %workspace_id,
                    "workspace status fanout could not verify the workspace"
                );
                continue;
            }
        }

        crate::live_fanout::publish_lab_notification(
            runtime,
            lab_id,
            LiveNotification::WorkspaceStatusInvalidated(
                notification_pb::WorkspaceStatusInvalidated {
                    lab_id: lab_id.to_string(),
                    workspace_id: workspace_id.to_string(),
                },
            ),
        );

        let member_ids = sqlx::query_scalar!(
            "SELECT user_id AS \"user_id!\" FROM effective_lab_members WHERE lab_id = $1 ORDER BY user_id",
            lab_id
        )
        .fetch_all(store.pool())
        .await
        .unwrap_or_default();
        for user_id in member_ids {
            let Ok(notification) = crate::workspaces_read::workspace_status_for_user(
                store,
                runtime,
                workspace_id,
                user_id,
            )
            .await
            else {
                continue;
            };
            crate::live_fanout::publish_user_notification(runtime, user_id, notification);
        }
    }
}

#[cfg(test)]
mod tests;
