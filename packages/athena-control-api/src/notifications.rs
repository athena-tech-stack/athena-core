//! Authorized ephemeral notifications over the existing bounded live fanout.
//! Every subscription acknowledges admission before snapshot reconciliation.
//! Overflow terminates the watch so reconnect repairs missed invalidations.

use crate::{
    auth::AuthConfig,
    run_api::grpc_support::{application_status, authenticate_human_caller},
    stream_connection_guard::StreamConnectionGuard,
    ApplicationError,
};
use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use athena_proto::notification::v1 as pb;
use athena_runtime_plane::LiveEventNext;
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::http::StatusCode;
use futures_util::Stream;
use std::{pin::Pin, time::Duration};
use tonic::{Request, Response, Status};
use uuid::Uuid;

const HEARTBEAT: Duration = Duration::from_secs(30);
const MAX_DURATION: Duration = Duration::from_secs(4 * 60 * 60);

#[derive(Clone)]
pub struct NotificationGrpcAdapter {
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
    auth: AuthConfig,
    interactive_connection_capacity: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NotificationTarget {
    Lab { lab_id: Uuid, team_id: Uuid },
    User { user_id: Uuid, team_id: Uuid },
}

impl NotificationTarget {
    fn scope(self) -> &'static str {
        match self {
            Self::Lab { .. } => crate::live_fanout::LAB_NOTIFICATION_SCOPE,
            Self::User { .. } => crate::live_fanout::USER_NOTIFICATION_SCOPE,
        }
    }

    fn key(self) -> Uuid {
        match self {
            Self::Lab { lab_id, .. } => lab_id,
            Self::User { user_id, .. } => user_id,
        }
    }

    fn team_id(self) -> Uuid {
        match self {
            Self::Lab { team_id, .. } | Self::User { team_id, .. } => team_id,
        }
    }

    fn resource_key(self) -> String {
        match self {
            Self::Lab { lab_id, .. } => format!("lab:{lab_id}"),
            Self::User { .. } => "user:notifications".to_string(),
        }
    }
}

pub fn grpc_service(
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
    auth: AuthConfig,
    interactive_connection_capacity: u32,
) -> pb::notification_service_server::NotificationServiceServer<NotificationGrpcAdapter> {
    pb::notification_service_server::NotificationServiceServer::new(NotificationGrpcAdapter {
        store,
        runtime,
        auth,
        interactive_connection_capacity,
    })
}

fn detail(status: StatusCode, message: impl Into<String>) -> Status {
    application_status(ApplicationError::known_from_status(status, message))
}

fn store_error_response(error: StoreError) -> Status {
    application_status(ApplicationError::known_from_store_error(error))
}

async fn user_notification_team_id(
    pool: &sqlx::PgPool,
    user_id: Uuid,
) -> Result<Option<Uuid>, sqlx::Error> {
    sqlx::query_scalar!(
        "SELECT COALESCE( \
             (SELECT u.selected_team_id FROM users u \
              WHERE u.id = $1 AND EXISTS ( \
                  SELECT 1 FROM team_members tm \
                  WHERE tm.team_id = u.selected_team_id AND tm.user_id = u.id)), \
             (SELECT tm.team_id FROM team_members tm \
              WHERE tm.user_id = $1 ORDER BY tm.created_at, tm.team_id LIMIT 1))",
        user_id
    )
    .fetch_one(pool)
    .await
}

async fn resolve_target(
    state: &NotificationGrpcAdapter,
    user_id: Uuid,
    raw_lab_id: Option<&str>,
) -> Result<NotificationTarget, Status> {
    if let Some(raw_lab_id) = raw_lab_id {
        let lab_id = Uuid::parse_str(raw_lab_id)
            .map_err(|_| detail(StatusCode::BAD_REQUEST, "lab_id must be a UUID"))?;
        let team_id = athena_core_control_service::store::lab_access::require_lab_access(
            state.store.pool(),
            state.store.authorization(),
            lab_id,
            user_id,
            athena_core_control::LabAction::View,
        )
        .await
        .map_err(store_error_response)?
        .ok_or_else(|| detail(StatusCode::NOT_FOUND, "Lab not found"))?;
        return Ok(NotificationTarget::Lab { lab_id, team_id });
    }

    let team_id = user_notification_team_id(state.store.pool(), user_id)
        .await
        .map_err(|error| store_error_response(StoreError::from(error)))?
        .ok_or_else(|| detail(StatusCode::NOT_FOUND, "Team not found"))?;
    Ok(NotificationTarget::User { user_id, team_id })
}

fn subscribe(state: &NotificationGrpcAdapter, target: NotificationTarget) -> Result<Uuid, Status> {
    let subscriber_id = Uuid::new_v4();
    state
        .runtime
        .live_events
        .subscribe(target.scope(), [target.key()], subscriber_id)
        .map_err(|_| {
            detail(
                StatusCode::SERVICE_UNAVAILABLE,
                "Notification stream unavailable",
            )
        })?;
    Ok(subscriber_id)
}

fn next_notification(
    state: &NotificationGrpcAdapter,
    scope: &str,
    subscriber_id: Uuid,
) -> LiveEventNext {
    state.runtime.live_events.next(scope, subscriber_id)
}

fn notification_requirement(
    target: NotificationTarget,
    notification: &crate::live_fanout::LiveNotification,
) -> Result<(Uuid, athena_core_control::LabAction), StoreError> {
    use crate::live_fanout::LiveNotification;
    use athena_core_control::LabAction;

    let (payload_lab_id, action) = match notification {
        LiveNotification::WorkspaceStatus(value) => {
            (Some(value.lab_id.as_str()), LabAction::ViewWorkspaces)
        }
        LiveNotification::WorkspaceStatusInvalidated(value) => {
            (Some(value.lab_id.as_str()), LabAction::ViewWorkspaces)
        }
        LiveNotification::SessionCollectionInvalidated(value) => {
            (Some(value.lab_id.as_str()), LabAction::ViewSessions)
        }
        LiveNotification::DiscoveryProjectionUpdated(value) => {
            (Some(value.lab_id.as_str()), LabAction::ViewWorkspaces)
        }
        LiveNotification::NotesInvalidated(value) => {
            (Some(value.lab_id.as_str()), LabAction::ViewNotes)
        }
        LiveNotification::ComputeStatus(_) => (None, LabAction::ViewCompute),
        LiveNotification::RunCreated(_)
        | LiveNotification::RunStatus(_)
        | LiveNotification::RunDeleted(_) => (None, LabAction::ViewRuns),
    };
    let payload_lab_id = payload_lab_id
        .map(Uuid::parse_str)
        .transpose()
        .map_err(|_| StoreError::Internal("invalid notification lab id".to_string()))?;
    let lab_id = match (target, payload_lab_id) {
        (NotificationTarget::Lab { lab_id, .. }, Some(payload_lab_id))
            if lab_id != payload_lab_id =>
        {
            return Err(StoreError::Internal(
                "notification lab does not match its fanout topic".to_string(),
            ));
        }
        (NotificationTarget::Lab { lab_id, .. }, _) => lab_id,
        (NotificationTarget::User { .. }, Some(lab_id)) => lab_id,
        (NotificationTarget::User { .. }, None) => {
            return Err(StoreError::Internal(
                "user notification is missing its lab identity".to_string(),
            ));
        }
    };
    Ok((lab_id, action))
}

async fn notification_is_allowed(
    state: &NotificationGrpcAdapter,
    target: NotificationTarget,
    user_id: Uuid,
    notification: &crate::live_fanout::LiveNotification,
) -> Result<bool, StoreError> {
    let (lab_id, resource_action) = notification_requirement(target, notification)?;
    for action in [athena_core_control::LabAction::View, resource_action] {
        match athena_core_control_service::store::lab_access::require_lab_access(
            state.store.pool(),
            state.store.authorization(),
            lab_id,
            user_id,
            action,
        )
        .await
        {
            Ok(_) => {}
            Err(StoreError::Forbidden(_)) => return Ok(false),
            Err(error) => return Err(error),
        }
    }
    Ok(true)
}

#[tonic::async_trait]
impl pb::notification_service_server::NotificationService for NotificationGrpcAdapter {
    type WatchNotificationsStream =
        Pin<Box<dyn Stream<Item = Result<pb::WatchNotificationsResponse, Status>> + Send>>;

    async fn watch_notifications(
        &self,
        request: Request<pb::WatchNotificationsRequest>,
    ) -> Result<Response<Self::WatchNotificationsStream>, Status> {
        let user_id = authenticate_human_caller(self.store.pool(), &self.auth, &request).await?;
        let target = resolve_target(self, user_id, request.get_ref().lab_id.as_deref()).await?;
        let admission = crate::interactive_guard::acquire_connection(
            self.store.pool(),
            self.runtime.process_id,
            target.team_id(),
            user_id,
            "notification_watch",
            &target.resource_key(),
            self.interactive_connection_capacity,
        )
        .await
        .map_err(|error| store_error_response(StoreError::from(error)))?;
        let lease_id = admission.lease_id.ok_or_else(|| {
            application_status(ApplicationError::known_unavailable(
                "interactive_capacity_full",
                "Interactive connection capacity is temporarily full",
            ))
        })?;
        let mut guard =
            StreamConnectionGuard::new(self.store.clone(), self.runtime.clone(), lease_id);
        let subscriber_id = subscribe(self, target)?;
        guard.bind_event(target.scope(), subscriber_id);
        let now = tokio::time::Instant::now();
        let pump = NotificationPump {
            state: self.clone(),
            target,
            user_id,
            scope: target.scope(),
            subscriber_id,
            started: now,
            last_emit: now,
            connected: false,
            done: false,
            guard,
        };
        Ok(Response::new(Box::pin(futures_util::stream::unfold(
            pump, pump_next,
        ))))
    }
}

struct NotificationPump {
    state: NotificationGrpcAdapter,
    target: NotificationTarget,
    user_id: Uuid,
    scope: &'static str,
    subscriber_id: Uuid,
    started: tokio::time::Instant,
    last_emit: tokio::time::Instant,
    connected: bool,
    done: bool,
    guard: StreamConnectionGuard,
}

impl NotificationPump {
    fn unavailable(
        &mut self,
        code: &str,
        message: &str,
    ) -> Result<pb::WatchNotificationsResponse, Status> {
        self.done = true;
        Err(application_status(ApplicationError::known_unavailable(
            code, message,
        )))
    }
}

async fn pump_next(
    mut pump: NotificationPump,
) -> Option<(
    Result<pb::WatchNotificationsResponse, Status>,
    NotificationPump,
)> {
    if pump.done {
        pump.guard.close().await;
        return None;
    }
    loop {
        if pump.guard.lease_lost().is_cancelled() {
            return Some((
                pump.unavailable("stream_lease_unavailable", "Stream lease unavailable"),
                pump,
            ));
        }
        if pump.started.elapsed() >= MAX_DURATION {
            return Some((
                pump.unavailable(
                    "notification_watch_lifetime_exceeded",
                    "Notification watch reached its maximum stream lifetime",
                ),
                pump,
            ));
        }
        if !pump.connected {
            pump.connected = true;
            return Some((Ok(pb::WatchNotificationsResponse::default()), pump));
        }
        let next = next_notification(&pump.state, pump.scope, pump.subscriber_id);
        if next.dropped_count > 0 {
            return Some((
                pump.unavailable(
                    "notification_watch_lagged",
                    "Notification queue overflowed; refresh authorized snapshots",
                ),
                pump,
            ));
        }
        if !next.active {
            return Some((
                pump.unavailable(
                    "notification_subscription_unavailable",
                    "Notification subscription unavailable",
                ),
                pump,
            ));
        }
        if let Some(envelope) = next.envelope {
            let notification = match crate::live_fanout::decode_notification(envelope.payload) {
                Ok(notification) => notification,
                Err(error) => {
                    tracing::error!(%error, "invalid live notification payload");
                    return Some((
                        pump.unavailable(
                            "notification_payload_invalid",
                            "Notification payload unavailable",
                        ),
                        pump,
                    ));
                }
            };
            match notification_is_allowed(&pump.state, pump.target, pump.user_id, &notification)
                .await
            {
                Ok(true) => {}
                Ok(false) => continue,
                Err(error) => {
                    tracing::error!(%error, "notification authorization failed");
                    return Some((
                        pump.unavailable(
                            "stream_authorization_unavailable",
                            "Notification authorization unavailable",
                        ),
                        pump,
                    ));
                }
            }
            pump.last_emit = tokio::time::Instant::now();
            return Some((
                Ok(pb::WatchNotificationsResponse {
                    notification: Some(pb::LiveNotification {
                        notification: Some(notification),
                    }),
                }),
                pump,
            ));
        }
        if pump.last_emit.elapsed() >= HEARTBEAT {
            pump.last_emit = tokio::time::Instant::now();
            return Some((Ok(pb::WatchNotificationsResponse::default()), pump));
        }
        let lease_lost = pump.guard.lease_lost();
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(next.idle_sleep_ms.max(1))) => {}
            _ = lease_lost.cancelled() => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use sqlx::postgres::PgPoolOptions;

    fn lazy_store() -> PgCoreControlStore {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://athena:athena@127.0.0.1/athena")
            .expect("lazy pool");
        PgCoreControlStore::new(pool)
    }

    #[tokio::test]
    async fn notification_watch_requires_human_auth() {
        use pb::notification_service_server::NotificationService;
        let service = NotificationGrpcAdapter {
            store: lazy_store(),
            runtime: RuntimePlaneState::default(),
            auth: AuthConfig::default(),
            interactive_connection_capacity: 10,
        };
        let error = service
            .watch_notifications(Request::new(pb::WatchNotificationsRequest::default()))
            .await
            .err()
            .expect("authentication failure");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
    }

    #[tokio::test]
    async fn notification_watch_preserves_admission_overflow_and_cancellation() {
        use futures_util::StreamExt;
        use pb::notification_service_server::NotificationService;
        let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
            eprintln!("skipped: ATHENA_TEST_DATABASE_URL not set");
            return;
        };
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .unwrap();
        let user_id = Uuid::new_v4();
        crate::test_support::seed_user_with_personal_team(
            &pool,
            user_id,
            format!("notification-watch-{user_id}@test.local"),
        )
        .await;
        let auth = AuthConfig::default();
        let (token, _) = crate::auth_routes::issue_browser_session(&pool, &auth, user_id)
            .await
            .unwrap();
        let mut runtime = RuntimePlaneState::default();
        runtime.live_events = athena_runtime_plane_service::state::LiveEventRegistry::new(1);
        let service = NotificationGrpcAdapter {
            store: PgCoreControlStore::new(pool),
            runtime: runtime.clone(),
            auth,
            interactive_connection_capacity: 1,
        };
        let request = || {
            let mut request = Request::new(pb::WatchNotificationsRequest::default());
            request
                .metadata_mut()
                .insert("authorization", format!("Bearer {token}").parse().unwrap());
            request
        };
        let mut stream = service
            .watch_notifications(request())
            .await
            .unwrap()
            .into_inner();
        assert!(stream.next().await.unwrap().unwrap().notification.is_none());
        let full = service.watch_notifications(request()).await.err().unwrap();
        assert_eq!(full.code(), tonic::Code::Unavailable);
        // Overflow must terminate, even when the remaining envelope would be authorized.
        for _ in 0..2 {
            runtime.live_events.publish(
                crate::live_fanout::USER_NOTIFICATION_SCOPE,
                user_id,
                json!({}),
            );
        }
        let error = stream.next().await.unwrap().unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert!(error.message().contains("overflowed"));
        assert!(stream.next().await.is_none());

        // A second edge replica sees the same capacity ledger. Dropping an unread
        // response must free that slot without polling the stream to completion.
        let second_edge = NotificationGrpcAdapter {
            runtime: RuntimePlaneState::default(),
            ..service.clone()
        };
        drop(second_edge.watch_notifications(request()).await.unwrap());
        let response = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match service.watch_notifications(request()).await {
                    Ok(response) => break response,
                    Err(error) if error.code() == tonic::Code::Unavailable => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(error) => panic!("unexpected admission error: {error}"),
                }
            }
        })
        .await
        .expect("cancelled stream releases its lease");
        let mut stream = response.into_inner();
        assert!(stream.next().await.unwrap().unwrap().notification.is_none());
        drop(stream);
    }

    #[test]
    fn notes_notifications_require_note_access_in_the_target_lab() {
        let lab_id = Uuid::new_v4();
        let notification = crate::live_fanout::decode_notification(json!({"notesInvalidated": {"lab_id": lab_id.to_string(), "note_id": Uuid::new_v4().to_string(),}})).unwrap();
        let target = NotificationTarget::Lab {
            lab_id,
            team_id: Uuid::new_v4(),
        };
        assert_eq!(
            notification_requirement(target, &notification).unwrap(),
            (lab_id, athena_core_control::LabAction::ViewNotes)
        );
        let other = NotificationTarget::Lab {
            lab_id: Uuid::new_v4(),
            team_id: Uuid::new_v4(),
        };
        assert!(notification_requirement(other, &notification).is_err());
    }

    #[test]
    fn session_notifications_require_session_access_in_the_payload_lab() {
        let lab_id = Uuid::new_v4();
        let payload = json!({"sessionCollectionInvalidated": {
            "lab_id": lab_id.to_string(),
            "session_id": Uuid::new_v4().to_string(),
        }});
        let notification =
            crate::live_fanout::decode_notification(payload).expect("canonical notification");
        assert_eq!(
            notification_requirement(
                NotificationTarget::User {
                    user_id: Uuid::new_v4(),
                    team_id: Uuid::new_v4(),
                },
                &notification,
            )
            .expect("notification requirement"),
            (lab_id, athena_core_control::LabAction::ViewSessions)
        );
    }

    #[test]
    fn lab_and_user_targets_use_distinct_existing_fanout_topics() {
        let lab_id = Uuid::new_v4();
        let user_id = Uuid::new_v4();
        let team_id = Uuid::new_v4();
        let lab = NotificationTarget::Lab { lab_id, team_id };
        let user = NotificationTarget::User { user_id, team_id };

        assert_eq!(lab.scope(), crate::live_fanout::LAB_NOTIFICATION_SCOPE);
        assert_eq!(lab.key(), lab_id);
        assert_eq!(user.scope(), crate::live_fanout::USER_NOTIFICATION_SCOPE);
        assert_eq!(user.key(), user_id);
        assert_ne!(lab.scope(), user.scope());
    }

    #[tokio::test]
    async fn existing_fanout_keeps_lab_and_private_user_notifications_isolated() {
        let runtime = RuntimePlaneState::default();
        let state = NotificationGrpcAdapter {
            store: lazy_store(),
            runtime: runtime.clone(),
            auth: AuthConfig::default(),
            interactive_connection_capacity: 10,
        };
        let team_id = Uuid::new_v4();
        let lab = NotificationTarget::Lab {
            lab_id: Uuid::new_v4(),
            team_id,
        };
        let user = NotificationTarget::User {
            user_id: Uuid::new_v4(),
            team_id,
        };
        let lab_subscriber = subscribe(&state, lab).expect("lab subscription");
        let user_subscriber = subscribe(&state, user).expect("user subscription");

        crate::live_fanout::publish_live_event(
            &runtime,
            lab.scope(),
            lab.key(),
            json!({"sessionCollectionInvalidated": {
                "lab_id": lab.key().to_string(),
                "session_id": Uuid::new_v4().to_string(),
            }}),
        );

        assert!(next_notification(&state, lab.scope(), lab_subscriber)
            .envelope
            .is_some());
        assert!(next_notification(&state, user.scope(), user_subscriber)
            .envelope
            .is_none());
    }
}
