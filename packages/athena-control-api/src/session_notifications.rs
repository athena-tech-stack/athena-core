//! Canonical post-commit fanout for shared and caller-private session collection changes.

use crate::live_fanout::LiveNotification;
use athena_proto::notification::v1 as notification_pb;
use athena_runtime_plane_service::state::RuntimePlaneState;
use uuid::Uuid;

pub(crate) fn publish_session_collection_invalidated(
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    session_id: Uuid,
) {
    crate::live_fanout::publish_lab_notification(
        runtime,
        lab_id,
        LiveNotification::SessionCollectionInvalidated(
            notification_pb::SessionCollectionInvalidated {
                lab_id: lab_id.to_string(),
                session_id: session_id.to_string(),
            },
        ),
    );
}

pub(crate) fn publish_user_session_collection_invalidated(
    runtime: &RuntimePlaneState,
    user_id: Uuid,
    lab_id: Uuid,
    session_id: Uuid,
) {
    crate::live_fanout::publish_user_notification(
        runtime,
        user_id,
        LiveNotification::SessionCollectionInvalidated(
            notification_pb::SessionCollectionInvalidated {
                lab_id: lab_id.to_string(),
                session_id: session_id.to_string(),
            },
        ),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_attachment_invalidation_is_published_only_to_its_owner() {
        let runtime = RuntimePlaneState::default();
        let user_id = Uuid::new_v4();
        let lab_id = Uuid::new_v4();
        let session_id = Uuid::new_v4();
        let user_subscriber_id = Uuid::new_v4();
        let lab_subscriber_id = Uuid::new_v4();
        {
            runtime
                .live_events
                .subscribe(
                    crate::live_fanout::USER_NOTIFICATION_SCOPE,
                    [user_id],
                    user_subscriber_id,
                )
                .unwrap();
            runtime
                .live_events
                .subscribe(
                    crate::live_fanout::LAB_NOTIFICATION_SCOPE,
                    [lab_id],
                    lab_subscriber_id,
                )
                .unwrap();
        }

        publish_user_session_collection_invalidated(&runtime, user_id, lab_id, session_id);
        let user_event = runtime
            .live_events
            .next(
                crate::live_fanout::USER_NOTIFICATION_SCOPE,
                user_subscriber_id,
            )
            .envelope
            .expect("owner notification");
        assert_eq!(user_event.key, user_id);
        assert_eq!(
            user_event.payload["sessionCollectionInvalidated"]["labId"],
            lab_id.to_string()
        );
        assert_eq!(
            user_event.payload["sessionCollectionInvalidated"]["sessionId"],
            session_id.to_string()
        );
        assert!(runtime
            .live_events
            .next(
                crate::live_fanout::LAB_NOTIFICATION_SCOPE,
                lab_subscriber_id
            )
            .envelope
            .is_none());
    }
}
