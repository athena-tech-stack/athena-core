use super::*;
use crate::{auth::AuthConfig, notifications, workspaces_read};
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use tower::ServiceExt;

#[tokio::test]
async fn workspace_status_uses_authorized_snapshot_and_notification_watch() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        eprintln!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .unwrap();
    let user_id = Uuid::new_v4();
    let outsider_id = Uuid::new_v4();
    for id in [user_id, outsider_id] {
        crate::test_support::seed_user_with_personal_team(
            &pool,
            id,
            format!("workspace-watch-{id}@test.local"),
        )
        .await;
    }
    let team_id = sqlx::query_scalar!("SELECT personal_team_id FROM users WHERE id = $1", user_id,)
        .fetch_one(&pool)
        .await
        .unwrap();
    let lab_id = Uuid::new_v4();
    let workspace_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'workspace notifications', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("workspace-watch-{lab_id}"),
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role, created_at) \
         VALUES ($1, $2, $3, 'viewer', now())",
        Uuid::new_v4(),
        lab_id,
        user_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name) VALUES ($1, $2, 'workspace')",
        workspace_id,
        lab_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let store = PgCoreControlStore::new(pool.clone());
    let runtime = RuntimePlaneState::default();
    let auth = AuthConfig::default();
    let (token, _) = crate::auth_routes::issue_browser_session(&pool, &auth, user_id)
        .await
        .unwrap();
    let (outsider_token, _) = crate::auth_routes::issue_browser_session(&pool, &auth, outsider_id)
        .await
        .unwrap();
    let snapshot_routes = workspaces_read::routes(store.clone(), runtime.clone(), auth.clone());
    let request = |token: &str| {
        Request::builder()
            .uri(format!("/api/v1/workspaces/{workspace_id}"))
            .header("authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap()
    };
    let snapshot = snapshot_routes
        .clone()
        .oneshot(request(&token))
        .await
        .unwrap();
    assert_eq!(snapshot.status(), StatusCode::OK);
    let snapshot: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(snapshot.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(snapshot["status"], "disconnected");
    let denied = snapshot_routes
        .oneshot(request(&outsider_token))
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    assert!(workspaces_read::workspace_status_for_user(
        &store,
        &runtime,
        workspace_id,
        outsider_id
    )
    .await
    .is_err());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let shutdown = tokio_util::sync::CancellationToken::new();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(notifications::grpc_service(
                store.clone(),
                runtime.clone(),
                auth,
                100,
            ))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                shutdown.clone().cancelled_owned(),
            ),
    );
    let mut client =
        notification_pb::notification_service_client::NotificationServiceClient::connect(format!(
            "http://{address}"
        ))
        .await
        .unwrap();
    let mut request = tonic::Request::new(notification_pb::WatchNotificationsRequest::default());
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    let mut stream = client
        .watch_notifications(request)
        .await
        .unwrap()
        .into_inner();
    assert!(stream
        .message()
        .await
        .unwrap()
        .unwrap()
        .notification
        .is_none());
    let outsider_subscriber = Uuid::new_v4();
    runtime
        .live_events
        .subscribe(
            crate::live_fanout::USER_NOTIFICATION_SCOPE,
            [outsider_id],
            outsider_subscriber,
        )
        .unwrap();
    publish_workspace_status_updates(&store, &runtime, lab_id, &[workspace_id]).await;
    let frame = tokio::time::timeout(std::time::Duration::from_secs(5), stream.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let notification = frame.notification.unwrap().notification.unwrap();
    let LiveNotification::WorkspaceStatus(status) = notification else {
        panic!("expected workspace status");
    };
    assert_eq!(status.lab_id, lab_id.to_string());
    assert_eq!(status.workspace_id, workspace_id.to_string());
    assert_eq!(
        status.status,
        notification_pb::WorkspaceConnectionStatus::Disconnected as i32
    );
    assert!(status.connected_daemons.is_empty());
    assert!(runtime
        .live_events
        .next(
            crate::live_fanout::USER_NOTIFICATION_SCOPE,
            outsider_subscriber
        )
        .envelope
        .is_none());
    drop(stream);
    drop(client);
    shutdown.cancel();
    tokio::time::timeout(std::time::Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
