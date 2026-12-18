//! Cross-replica relay for ephemeral browser live events.
//!
//! Domain rows remain the replay source of truth. This bounded-retention log
//! only ensures that an event produced on one Rust edge reaches subscribers on
//! another edge without requiring sticky routing.

use std::time::Duration;

pub(crate) use athena_proto::notification::v1::live_notification::Notification as LiveNotification;
use athena_proto::{json as proto_json, notification::v1 as pb};

use athena_runtime_plane_service::state::{LiveEventIngress, RuntimePlaneState};
use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::PgPool;
use tokio::sync::mpsc;
use tracing::warn;
use uuid::Uuid;

const PERSIST_RETRY: Duration = Duration::from_millis(100);
const PERSIST_DEADLINE: Duration = Duration::from_secs(5);
const READ_BATCH: i64 = 1_000;
pub(crate) const LAB_NOTIFICATION_SCOPE: &str = "lab-notifications";
pub(crate) const USER_NOTIFICATION_SCOPE: &str = "user-notifications";

pub(crate) fn notification_value(notification: &LiveNotification) -> Value {
    proto_json::to_value(&pb::LiveNotification {
        notification: Some(notification.clone()),
    })
    .expect("generated notification serializes")
}

pub(crate) fn decode_notification(value: Value) -> Result<LiveNotification, String> {
    let message: pb::LiveNotification = proto_json::from_value(value).map_err(|e| e.to_string())?;
    let notification = message
        .notification
        .ok_or("notification variant is required")?;
    let id = |value: &str| {
        Uuid::parse_str(value)
            .map(|_| ())
            .map_err(|e| e.to_string())
    };
    match &notification {
        LiveNotification::WorkspaceStatus(value) => {
            id(&value.lab_id)?;
            id(&value.workspace_id)?;
            if !matches!(pb::WorkspaceConnectionStatus::try_from(value.status), Ok(status) if status != pb::WorkspaceConnectionStatus::Unspecified)
            {
                return Err("workspace connection status is required".into());
            }
            if value.readiness.is_none() {
                return Err("workspace readiness is required".into());
            }
            for host in &value.connected_daemons {
                id(&host.compute_endpoint_id)?;
                id(&host.compute_pool_id)?;
            }
        }
        LiveNotification::WorkspaceStatusInvalidated(value) => {
            id(&value.lab_id)?;
            id(&value.workspace_id)?;
        }
        LiveNotification::SessionCollectionInvalidated(value) => {
            id(&value.lab_id)?;
            id(&value.session_id)?;
        }
        LiveNotification::DiscoveryProjectionUpdated(value) => {
            id(&value.lab_id)?;
            id(value
                .source_id
                .strip_prefix("attachment:")
                .ok_or("discovery source must be an attachment")?)?;
        }
        LiveNotification::NotesInvalidated(value) => {
            id(&value.lab_id)?;
            id(&value.note_id)?;
        }
        LiveNotification::ComputeStatus(value) => {
            id(&value.compute_pool_id)?;
            if let Some(endpoint) = &value.compute_endpoint_id {
                id(endpoint)?;
            }
        }
        LiveNotification::RunCreated(value)
        | LiveNotification::RunStatus(value)
        | LiveNotification::RunDeleted(value) => id(&value.run_id)?,
    }
    Ok(notification)
}

pub(crate) fn publish_lab_notification(
    runtime: &RuntimePlaneState,
    lab_id: Uuid,
    notification: LiveNotification,
) {
    publish_live_event(
        runtime,
        LAB_NOTIFICATION_SCOPE,
        lab_id,
        notification_value(&notification),
    );
}

pub(crate) fn publish_user_notification(
    runtime: &RuntimePlaneState,
    user_id: Uuid,
    notification: LiveNotification,
) {
    publish_live_event(
        runtime,
        USER_NOTIFICATION_SCOPE,
        user_id,
        notification_value(&notification),
    );
}

pub(crate) async fn start_live_event_fanout(
    pool: PgPool,
    runtime: RuntimePlaneState,
) -> Result<Vec<tokio::task::JoinHandle<()>>, sqlx::Error> {
    // Establish the cursor before the public edge starts accepting
    // subscriptions. Historical rows are not replayed from this transport.
    let cursor: i64 = sqlx::query_scalar!(
        "SELECT COALESCE(MAX(sequence_id), 0)::bigint AS \"value!\" FROM live_event_transport"
    )
    .fetch_one(&pool)
    .await?;
    let (sender, receiver) = mpsc::channel(10_000);
    if let Ok(mut ingress) = runtime.live_event_ingress.lock() {
        *ingress = Some(sender);
    }
    let shutdown = runtime.shutdown.clone();
    Ok(vec![
        tokio::spawn(persist_events(
            pool.clone(),
            runtime.process_id,
            receiver,
            shutdown.clone(),
        )),
        tokio::spawn(consume_events(pool, runtime, cursor, shutdown)),
    ])
}

/// Publish locally first, then durably relay to other replicas. Local delivery
/// remains available in storage-less tests and internal-adapter mode.
pub(crate) fn publish_live_event(
    runtime: &RuntimePlaneState,
    topic: &str,
    key: Uuid,
    payload: Value,
) {
    publish_local(runtime, topic, key, payload.clone());
    let ingress = runtime
        .live_event_ingress
        .lock()
        .ok()
        .and_then(|ingress| ingress.clone());
    if let Some(ingress) = ingress {
        if ingress
            .try_send(LiveEventIngress {
                topic: topic.to_string(),
                key,
                payload,
            })
            .is_err()
        {
            warn!(topic, %key, "live-event relay ingress is full");
        }
    }
}

fn publish_local(runtime: &RuntimePlaneState, topic: &str, key: Uuid, payload: Value) {
    if topic == LAB_NOTIFICATION_SCOPE {
        match decode_notification(payload.clone()) {
            Ok(
                LiveNotification::RunCreated(run)
                | LiveNotification::RunStatus(run)
                | LiveNotification::RunDeleted(run),
            ) => {
                // The canonical decoder has already validated the Run ID.
                runtime
                    .control_wakeups
                    .run_snapshots
                    .mark(Uuid::parse_str(&run.run_id).expect("validated Run notification"));
            }
            Ok(_) => {}
            Err(error) => warn!(%error, "invalid lab notification"),
        }
    }
    runtime.live_events.publish(topic, key, payload);
}

async fn persist_events(
    pool: PgPool,
    origin_id: Uuid,
    mut receiver: mpsc::Receiver<LiveEventIngress>,
    shutdown: tokio_util::sync::CancellationToken,
) {
    loop {
        let event = tokio::select! {
            event = receiver.recv() => event,
            _ = shutdown.cancelled() => {
                receiver.close();
                receiver.recv().await
            }
        };
        let Some(event) = event else {
            return;
        };
        let deadline = tokio::time::Instant::now() + PERSIST_DEADLINE;
        loop {
            let result = persist_event(&pool, origin_id, &event).await;
            match result {
                Ok(_) => break,
                Err(error) if tokio::time::Instant::now() < deadline => {
                    warn!(%error, topic = event.topic, key = %event.key,
                        "live-event persistence failed; retrying");
                    tokio::time::sleep(PERSIST_RETRY).await;
                }
                Err(error) => {
                    warn!(%error, topic = event.topic, key = %event.key,
                        "live-event persistence deadline exceeded");
                    break;
                }
            }
        }
    }
}

async fn persist_event(
    pool: &PgPool,
    origin_id: Uuid,
    event: &LiveEventIngress,
) -> Result<(), sqlx::Error> {
    let mut transaction = pool.begin().await?;
    // Cursor advancement requires allocation and commit to have the same order.
    sqlx::query!("SELECT pg_advisory_xact_lock(hashtextextended('athena-live-event-order', 0))")
        .execute(&mut *transaction)
        .await?;
    sqlx::query!(
        "INSERT INTO live_event_transport (origin_id, topic, event_key, payload) \
                 VALUES ($1, $2, $3, $4)",
        origin_id,
        &event.topic,
        event.key,
        &event.payload
    )
    .execute(&mut *transaction)
    .await?;
    transaction.commit().await
}

async fn consume_events(
    pool: PgPool,
    runtime: RuntimePlaneState,
    mut cursor: i64,
    shutdown: tokio_util::sync::CancellationToken,
) {
    let mut reconcile = crate::control_notifications::reconcile_interval();
    while crate::control_notifications::next_work(
        &runtime.control_wakeups.live_events,
        &mut reconcile,
        &shutdown,
    )
    .await
    .is_some()
    {
        loop {
            if shutdown.is_cancelled() {
                return;
            }
            match sqlx::query!(
                "SELECT sequence_id, origin_id, topic, event_key, payload \
                 FROM live_event_transport WHERE sequence_id > $1 \
                 ORDER BY sequence_id LIMIT $2",
                cursor,
                READ_BATCH,
            )
            .fetch_all(&pool)
            .await
            {
                Ok(rows) => {
                    let row_count = rows.len();
                    for row in rows {
                        cursor = cursor.max(row.sequence_id);
                        if row.origin_id != runtime.process_id {
                            publish_local(&runtime, &row.topic, row.event_key, row.payload);
                        }
                    }
                    if row_count < READ_BATCH as usize {
                        break;
                    }
                }
                Err(error) => {
                    warn!(%error, "live-event relay read failed");
                    break;
                }
            }
        }
    }
}

pub(crate) async fn cleanup_live_event_transport(
    pool: &PgPool,
    cutoff: DateTime<Utc>,
) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query!(
        "DELETE FROM live_event_transport WHERE created_at < $1",
        cutoff
    )
    .execute(pool)
    .await?
    .rows_affected())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use sqlx::postgres::PgPoolOptions;

    #[tokio::test]
    async fn concurrent_appends_cannot_commit_out_of_cursor_order() {
        let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
            println!("skipped: ATHENA_TEST_DATABASE_URL not set");
            return;
        };
        let pool = PgPoolOptions::new()
            .max_connections(3)
            .connect(&url)
            .await
            .unwrap();
        let origin = Uuid::new_v4();
        let event = LiveEventIngress {
            topic: "ordering-test".into(),
            key: Uuid::new_v4(),
            payload: json!({}),
        };
        let mut first = pool.begin().await.unwrap();
        sqlx::query!(
            "SELECT pg_advisory_xact_lock(hashtextextended('athena-live-event-order', 0))"
        )
        .execute(&mut *first)
        .await
        .unwrap();
        let first_sequence = sqlx::query_scalar!(
            "INSERT INTO live_event_transport (origin_id, topic, event_key, payload) VALUES ($1, $2, $3, $4) RETURNING sequence_id",
            origin, event.topic, event.key, event.payload,
        ).fetch_one(&mut *first).await.unwrap();
        let second = persist_event(&pool, origin, &event);
        tokio::pin!(second);
        assert!(tokio::time::timeout(Duration::from_millis(75), &mut second)
            .await
            .is_err());
        first.commit().await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), second)
            .await
            .unwrap()
            .unwrap();
        let sequences = sqlx::query_scalar!(
            "SELECT sequence_id FROM live_event_transport WHERE origin_id = $1 ORDER BY sequence_id", origin,
        ).fetch_all(&pool).await.unwrap();
        assert_eq!(sequences.len(), 2);
        assert_eq!(sequences[0], first_sequence);
        assert!(sequences[1] > first_sequence);
    }

    #[tokio::test]
    async fn event_published_on_one_runtime_reaches_another() {
        let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
            println!("skipped: ATHENA_TEST_DATABASE_URL not set");
            return;
        };
        let pool = PgPoolOptions::new()
            .max_connections(6)
            .connect(&url)
            .await
            .expect("test database");
        let runtime_a = RuntimePlaneState::default();
        let runtime_b = RuntimePlaneState::default();
        let mut tasks_a = start_live_event_fanout(pool.clone(), runtime_a.clone())
            .await
            .expect("fanout A");
        let mut tasks_b = start_live_event_fanout(pool.clone(), runtime_b.clone())
            .await
            .expect("fanout B");
        tasks_a.push(
            crate::session_fanout::SessionStreamFanout::new(pool.clone(), runtime_a.clone())
                .start_listener()
                .await
                .unwrap(),
        );
        tasks_b.push(
            crate::session_fanout::SessionStreamFanout::new(pool.clone(), runtime_b.clone())
                .start_listener()
                .await
                .unwrap(),
        );
        let key = Uuid::new_v4();
        let subscriber_id = Uuid::new_v4();
        {
            runtime_b
                .live_events
                .subscribe("test-live", [key], subscriber_id)
                .unwrap();
        }

        for value in [42, 43, 44] {
            publish_live_event(&runtime_a, "test-live", key, json!({"value": value}));
            let envelope = tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    let next = runtime_b.live_events.next("test-live", subscriber_id);
                    if let Some(envelope) = next.envelope {
                        return envelope;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("cross-replica event");
            assert_eq!(envelope.key, key);
            assert_eq!(envelope.payload["value"], value);
        }
        runtime_a.shutdown.cancel();
        runtime_b.shutdown.cancel();
        for task in tasks_a.into_iter().chain(tasks_b) {
            task.await.unwrap();
        }
    }
}
