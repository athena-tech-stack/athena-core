use std::{future::Future, time::Duration};

use athena_core_control_service::store::{
    session_directives as directives, PgCoreControlStore, StoreError,
};
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{json, Value};
use tokio::{sync::broadcast, time::Instant};
use uuid::Uuid;

use crate::session_fanout::SessionStreamFanout;

const SLEEP_RECONCILE_INTERVAL: Duration = Duration::from_secs(2);

pub(super) fn current_time() -> Value {
    project_current_time(Utc::now())
}

fn project_current_time(now: DateTime<Utc>) -> Value {
    json!({
        "current_time": now.to_rfc3339_opts(SecondsFormat::Millis, true),
    })
}

pub(super) async fn sleep(
    store: &PgCoreControlStore,
    fanout: &SessionStreamFanout,
    transcript_id: Uuid,
    input: &Value,
) -> Result<Value, String> {
    let duration_ms = input
        .get("duration_ms")
        .and_then(Value::as_u64)
        .ok_or_else(|| "sleep requires an integer duration_ms".to_string())?;
    let started = Instant::now();
    let interrupted = wait_for_input_or_deadline(
        transcript_id,
        Duration::from_millis(duration_ms),
        fanout.subscribe_receipt_changes(),
        || pending_model_visible_input(store, transcript_id),
    )
    .await
    .map_err(|error| error.to_string())?;
    let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    Ok(json!({
        "status": if interrupted {
            "interrupted_by_new_input"
        } else {
            "completed"
        },
        "elapsed_ms": elapsed_ms,
    }))
}

async fn pending_model_visible_input(
    store: &PgCoreControlStore,
    transcript_id: Uuid,
) -> Result<bool, StoreError> {
    let pending = directives::pending_directive_candidates(store.pool(), transcript_id).await?;
    Ok(pending
        .iter()
        .any(|directive| model_visible_during_tool_turn(&directive.kind)))
}

fn model_visible_during_tool_turn(kind: &str) -> bool {
    matches!(kind, "user_message" | "system_event")
}

async fn wait_for_input_or_deadline<F, Fut, E>(
    transcript_id: Uuid,
    duration: Duration,
    mut receipt_changes: broadcast::Receiver<Uuid>,
    mut has_pending_input: F,
) -> Result<bool, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<bool, E>>,
{
    // Subscribe before the durable read. A commit before the subscription is
    // visible to the read; a later commit wakes this receiver.
    if has_pending_input().await? {
        return Ok(true);
    }

    let deadline = tokio::time::sleep(duration);
    tokio::pin!(deadline);
    let mut reconcile = tokio::time::interval(SLEEP_RECONCILE_INTERVAL);
    reconcile.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    reconcile.tick().await;
    let mut receipt_changes_open = true;

    loop {
        tokio::select! {
            _ = &mut deadline => return Ok(false),
            _ = reconcile.tick() => {
                if has_pending_input().await? {
                    return Ok(true);
                }
            }
            notification = receipt_changes.recv(), if receipt_changes_open => {
                match notification {
                    Ok(changed_transcript_id) if changed_transcript_id != transcript_id => {}
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {
                        if has_pending_input().await? {
                            return Ok(true);
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        // The durable reconciliation clock remains authoritative.
                        receipt_changes_open = false;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{convert::Infallible, sync::Arc};

    use chrono::TimeZone;
    use tokio::sync::{broadcast, Notify};

    use super::*;

    #[test]
    fn current_time_is_projected_as_utc_rfc3339() {
        let now = Utc
            .with_ymd_and_hms(2026, 8, 21, 14, 32, 18)
            .single()
            .expect("fixed UTC time")
            + chrono::Duration::milliseconds(417);
        assert_eq!(
            project_current_time(now),
            json!({"current_time": "2026-08-21T14:32:18.417Z"})
        );
    }

    #[test]
    fn only_post_tool_model_input_interrupts_sleep() {
        assert!(model_visible_during_tool_turn("user_message"));
        assert!(model_visible_during_tool_turn("system_event"));
        assert!(!model_visible_during_tool_turn("interrupt"));
        assert!(!model_visible_during_tool_turn("permission_response"));
    }

    #[tokio::test]
    async fn sleep_completes_after_its_duration() {
        let (_sender, receiver) = broadcast::channel(4);
        let interrupted = wait_for_input_or_deadline(
            Uuid::new_v4(),
            Duration::from_millis(5),
            receiver,
            || async { Ok::<_, Infallible>(false) },
        )
        .await
        .expect("infallible pending-input check");
        assert!(!interrupted);
    }

    #[tokio::test]
    async fn sleep_returns_immediately_for_input_already_pending() {
        let (_sender, receiver) = broadcast::channel(4);
        let interrupted = wait_for_input_or_deadline(
            Uuid::new_v4(),
            Duration::from_secs(5),
            receiver,
            || async { Ok::<_, Infallible>(true) },
        )
        .await
        .expect("infallible pending-input check");
        assert!(interrupted);
    }

    #[tokio::test]
    async fn matching_input_notification_interrupts_sleep() {
        let transcript_id = Uuid::new_v4();
        let (sender, receiver) = broadcast::channel(4);
        let pending = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let initial_read_complete = Arc::new(Notify::new());
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let pending_for_wait = pending.clone();
        let read_notice = initial_read_complete.clone();
        let reads_for_wait = reads.clone();
        let waiting = tokio::spawn(async move {
            wait_for_input_or_deadline(transcript_id, Duration::from_secs(5), receiver, move || {
                let pending = pending_for_wait.clone();
                let read_notice = read_notice.clone();
                let reads = reads_for_wait.clone();
                async move {
                    if reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                        read_notice.notify_one();
                    }
                    Ok::<_, Infallible>(pending.load(std::sync::atomic::Ordering::SeqCst))
                }
            })
            .await
        });

        initial_read_complete.notified().await;
        pending.store(true, std::sync::atomic::Ordering::SeqCst);
        sender.send(transcript_id).expect("receipt-change receiver");

        let interrupted = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("sleep should wake promptly")
            .expect("sleep task joins")
            .expect("infallible pending-input check");
        assert!(interrupted);
        assert!(reads.load(std::sync::atomic::Ordering::SeqCst) >= 2);
    }
}
