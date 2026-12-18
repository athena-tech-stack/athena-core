//! Cross-replica transport for durable session signals.
//!
//! PostgreSQL allocates a monotonic sequence per transcript, persists the
//! payload, and emits a small `LISTEN/NOTIFY` wake. Every replica folds the
//! durable row into its local bounded `SessionStreamHub`; reconnecting
//! listeners catch up active transcripts from the log before resuming live
//! delivery. `control_notifications` owns the shared listener and dispatches
//! session signals here alongside endpoint and live-event work hints.

use std::collections::HashMap;
use std::sync::Arc;

use athena_core_control_service::store::session_stream;
use athena_runtime_plane::{
    session_stream_payload_from_value, SessionStreamBuffer, SessionStreamPayload,
    SessionStreamSubscription,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::sync::{broadcast, Mutex};
use tracing::warn;
use uuid::Uuid;

pub(crate) const SESSION_STREAM_NOTIFY_CHANNEL: &str = "athena_session_stream_events";
const SESSION_DIRECTIVES_PENDING_NOTIFY_CHANNEL: &str = "athena_session_directives_pending";
const SESSION_RECEIPT_CHANGE_NOTIFY_CHANNEL: &str = "athena_session_receipt_changes";
pub(crate) const NOTIFY_CHANNELS: [&str; 4] = [
    SESSION_STREAM_NOTIFY_CHANNEL,
    SESSION_DIRECTIVES_PENDING_NOTIFY_CHANNEL,
    SESSION_RECEIPT_CHANGE_NOTIFY_CHANNEL,
    athena_core_control_service::store::inference_admission::NOTIFY_CHANNEL,
];
const RECEIPT_CHANGE_BROADCAST_CAPACITY: usize = 4_096;

#[derive(Debug, thiserror::Error)]
pub enum SessionFanoutError {
    #[error("session stream payload is invalid: {0}")]
    InvalidPayload(String),
    #[error("session stream database operation failed: {0}")]
    Database(#[from] sqlx::Error),
    #[error("session stream store operation failed: {0}")]
    Store(#[from] athena_core_control_service::store::StoreError),
    #[error("session stream notification encoding failed: {0}")]
    NotificationEncoding(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionStreamStart {
    Latest,
    Resume(u64),
    Invalid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CatchUpOutcome {
    Complete,
    ResyncRequired,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FanoutNotification {
    transcript_id: Uuid,
    sequence: i64,
    origin_instance_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InferenceAdmissionChange {
    Pool(String),
    /// LISTEN was re-established; callers must reconcile their durable state.
    Resync,
}

struct SessionStreamFanoutInner {
    pool: PgPool,
    runtime_state: RuntimePlaneState,
    instance_id: Uuid,
    delivered_sequences: Mutex<HashMap<Uuid, i64>>,
    transcript_locks: Mutex<HashMap<Uuid, Arc<Mutex<()>>>>,
    receipt_changes: broadcast::Sender<Uuid>,
    inference_admission_changes: broadcast::Sender<InferenceAdmissionChange>,
}

#[derive(Clone)]
pub struct SessionStreamFanout {
    inner: Arc<SessionStreamFanoutInner>,
}

impl SessionStreamFanout {
    pub fn new(pool: PgPool, runtime_state: RuntimePlaneState) -> Self {
        let (receipt_changes, _) = broadcast::channel(RECEIPT_CHANGE_BROADCAST_CAPACITY);
        let (inference_admission_changes, _) =
            broadcast::channel(RECEIPT_CHANGE_BROADCAST_CAPACITY);
        Self {
            inner: Arc::new(SessionStreamFanoutInner {
                pool,
                runtime_state,
                instance_id: Uuid::new_v4(),
                delivered_sequences: Mutex::new(HashMap::new()),
                transcript_locks: Mutex::new(HashMap::new()),
                receipt_changes,
                inference_admission_changes,
            }),
        }
    }

    pub fn instance_id(&self) -> Uuid {
        self.inner.instance_id
    }

    /// Subscribe to transaction-coupled causal-turn changes without reserving
    /// another PostgreSQL connection. Waiters always pair this lossy wake
    /// signal with an authoritative durable read.
    pub fn subscribe_receipt_changes(&self) -> broadcast::Receiver<Uuid> {
        self.inner.receipt_changes.subscribe()
    }

    pub(crate) fn subscribe_inference_admission_changes(
        &self,
    ) -> broadcast::Receiver<InferenceAdmissionChange> {
        self.inner.inference_admission_changes.subscribe()
    }

    /// Bring one newly-active local hub through the current durable head.
    /// Callers create the hub first; notifications racing this read then land
    /// in its replay buffer, while older rows are folded here in sequence.
    pub async fn catch_up_transcript(&self, transcript_id: Uuid) -> Result<(), SessionFanoutError> {
        let head = session_stream::head(&self.inner.pool, transcript_id).await?;
        if head > 0 {
            self.deliver_through(transcript_id, head).await?;
        }
        Ok(())
    }

    /// Atomically activate, durably catch up, and subscribe one transcript.
    /// The per-transcript fanout lock prevents a notification from landing
    /// between the durable-head read and subscription registration.
    pub async fn subscribe_durable(
        &self,
        transcript_id: Uuid,
        subscriber_id: Uuid,
        start: SessionStreamStart,
    ) -> Result<SessionStreamSubscription, SessionFanoutError> {
        let transcript_lock = self.transcript_lock(transcript_id).await;
        let _guard = transcript_lock.lock().await;
        let head = session_stream::head(&self.inner.pool, transcript_id).await?;
        let head_event_id = u64::try_from(head).map_err(|_| {
            SessionFanoutError::InvalidPayload("stream head is outside the cursor range".into())
        })?;
        let resume_event_id = match start {
            SessionStreamStart::Latest => Some(head_event_id),
            SessionStreamStart::Resume(position) if position <= head_event_id => Some(position),
            SessionStreamStart::Resume(_) | SessionStreamStart::Invalid => None,
        };
        let created_hub = self
            .inner
            .runtime_state
            .session_streams
            .ensure_hub(transcript_id, resume_event_id.unwrap_or(head_event_id))
            .map_err(|error| SessionFanoutError::InvalidPayload(error.into()))?;
        if created_hub {
            self.inner.delivered_sequences.lock().await.insert(
                transcript_id,
                i64::try_from(resume_event_id.unwrap_or(head_event_id)).map_err(|_| {
                    SessionFanoutError::InvalidPayload(
                        "stream cursor is outside the durable sequence range".into(),
                    )
                })?,
            );
        }
        if self.deliver_through_locked(transcript_id, head).await? == CatchUpOutcome::ResyncRequired
        {
            let replay = SessionStreamBuffer::new_at(0, head_event_id)
                .connect(transcript_id, Some(u64::MAX));
            return Ok(SessionStreamSubscription {
                subscriber_id,
                resync_required: replay.resync_required,
                replay: replay.replay,
                connected: replay.connected,
            });
        }
        let cursor = resume_event_id.or(Some(u64::MAX));
        self.inner
            .runtime_state
            .session_streams
            .subscribe(transcript_id, subscriber_id, cursor)
            .map_err(|error| SessionFanoutError::InvalidPayload(error.into()))
    }

    /// Persist and fan out one validated payload. The head-row upsert is the
    /// per-transcript serialization point, so concurrent replicas cannot
    /// reorder events for one browser stream.
    pub async fn publish(
        &self,
        transcript_id: Uuid,
        payload: SessionStreamPayload,
    ) -> Result<(), SessionFanoutError> {
        self.publish_with_admission(transcript_id, payload, false)
            .await
            .map(|_| ())
    }

    /// Publish only while the transcript belongs to the session's current,
    /// unfenced lifecycle generation. The shared session lock serializes this
    /// admission with the archive fence update: a payload commits before that
    /// fence or is ignored after it, never after archival from stale runtime
    /// work.
    pub async fn publish_active(
        &self,
        transcript_id: Uuid,
        payload: SessionStreamPayload,
    ) -> Result<bool, SessionFanoutError> {
        self.publish_with_admission(transcript_id, payload, true)
            .await
    }

    async fn publish_with_admission(
        &self,
        transcript_id: Uuid,
        payload: SessionStreamPayload,
        require_active_generation: bool,
    ) -> Result<bool, SessionFanoutError> {
        let payload_value = athena_runtime_plane::session_stream_payload_value(&payload);
        let mut transaction = self.inner.pool.begin().await?;
        if require_active_generation {
            let admitted = sqlx::query_scalar!(
                "SELECT transcript.lifecycle_generation AS \"lifecycle_generation!\" \
                 FROM session_transcripts transcript \
                 JOIN athena_sessions session ON session.id = transcript.session_id \
                 WHERE transcript.id = $1 AND transcript.ended_at IS NULL \
                   AND session.archived_at IS NULL AND session.archive_operation_id IS NULL \
                   AND transcript.lifecycle_generation = session.lifecycle_generation \
                 FOR SHARE OF session",
                transcript_id,
            )
            .fetch_optional(&mut *transaction)
            .await?;
            if admitted.is_none() {
                transaction.rollback().await?;
                return Ok(false);
            }
        }
        let sequence: i64 = sqlx::query_scalar!(
            "INSERT INTO session_stream_heads (transcript_id, next_sequence, updated_at) \
             VALUES ($1, 1, now()) \
             ON CONFLICT (transcript_id) DO UPDATE \
             SET next_sequence = session_stream_heads.next_sequence + 1, updated_at = now() \
             RETURNING next_sequence",
            transcript_id
        )
        .fetch_one(&mut *transaction)
        .await?;
        sqlx::query!(
            "INSERT INTO session_stream_events \
             (transcript_id, sequence, origin_instance_id, payload) \
             VALUES ($1, $2, $3, $4)",
            transcript_id,
            sequence,
            self.inner.instance_id,
            &payload_value
        )
        .execute(&mut *transaction)
        .await?;
        let notification = serde_json::to_string(&FanoutNotification {
            transcript_id,
            sequence,
            origin_instance_id: self.inner.instance_id,
        })?;
        sqlx::query!(
            "SELECT pg_notify($1, $2)",
            SESSION_STREAM_NOTIFY_CHANNEL,
            notification
        )
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;

        // Do not wait for this process to receive its own notification. The
        // sequence dedupe makes the later notification a no-op.
        self.deliver_through(transcript_id, sequence).await?;
        Ok(true)
    }

    /// Establish LISTEN before returning so callers can safely expose the edge
    /// listener immediately afterward without a startup fanout race.
    pub async fn start_listener(&self) -> Result<tokio::task::JoinHandle<()>, SessionFanoutError> {
        Ok(crate::control_notifications::start(
            self.inner.pool.clone(),
            self.inner.runtime_state.clone(),
            self.clone(),
        )
        .await?)
    }

    pub(crate) async fn reconcile_notifications(&self) {
        if let Err(error) = self.catch_up_active_transcripts().await {
            warn!(%error, "session stream fanout catch-up failed");
        }
        let _ = self
            .inner
            .inference_admission_changes
            .send(InferenceAdmissionChange::Resync);
    }

    pub(crate) async fn handle_notification(&self, channel: &str, payload: &str) {
        if channel == SESSION_DIRECTIVES_PENDING_NOTIFY_CHANNEL {
            crate::turn_driver::notify_transcript_scheduler(&self.inner.runtime_state);
            return;
        }
        if channel == athena_core_control_service::store::inference_admission::NOTIFY_CHANNEL {
            let _ = self
                .inner
                .inference_admission_changes
                .send(InferenceAdmissionChange::Pool(payload.to_owned()));
            return;
        }
        if channel == SESSION_RECEIPT_CHANGE_NOTIFY_CHANNEL {
            match Uuid::parse_str(payload) {
                Ok(transcript_id) => {
                    let _ = self.inner.receipt_changes.send(transcript_id);
                }
                Err(error) => {
                    warn!(
                        error = %error,
                        "ignored malformed Session receipt-change notification"
                    );
                }
            }
            return;
        }
        let decoded = match serde_json::from_str::<FanoutNotification>(payload) {
            Ok(decoded) => decoded,
            Err(error) => {
                warn!(error = %error, "ignored malformed session stream notification");
                return;
            }
        };
        if let Err(error) = self
            .deliver_through(decoded.transcript_id, decoded.sequence)
            .await
        {
            warn!(
                error = %error,
                transcript_id = %decoded.transcript_id,
                sequence = decoded.sequence,
                origin_instance_id = %decoded.origin_instance_id,
                "session stream fanout delivery failed"
            );
        }
    }

    async fn catch_up_active_transcripts(&self) -> Result<(), sqlx::Error> {
        let transcript_ids = self
            .inner
            .runtime_state
            .session_streams
            .active_transcripts();
        for transcript_id in transcript_ids {
            if let Err(error) = self.catch_up_transcript(transcript_id).await {
                warn!(
                    error = %error,
                    %transcript_id,
                    "active session stream catch-up failed"
                );
            }
        }
        Ok(())
    }

    async fn transcript_lock(&self, transcript_id: Uuid) -> Arc<Mutex<()>> {
        self.inner
            .transcript_locks
            .lock()
            .await
            .entry(transcript_id)
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    async fn deliver_through(
        &self,
        transcript_id: Uuid,
        target_sequence: i64,
    ) -> Result<(), SessionFanoutError> {
        let transcript_lock = self.transcript_lock(transcript_id).await;
        let _guard = transcript_lock.lock().await;
        self.deliver_through_locked(transcript_id, target_sequence)
            .await
            .map(|_| ())
    }

    async fn deliver_through_locked(
        &self,
        transcript_id: Uuid,
        target_sequence: i64,
    ) -> Result<CatchUpOutcome, SessionFanoutError> {
        // A process with no local hub has nothing to deliver. First subscribe
        // creates the hub while holding this same transcript lock and catches
        // up from the durable head, so skipping here cannot lose an event and
        // avoids retaining every transcript ever observed by LISTEN/NOTIFY.
        let has_local_hub = self
            .inner
            .runtime_state
            .session_streams
            .contains(transcript_id);
        if !has_local_hub {
            return Ok(CatchUpOutcome::Complete);
        }
        let last_sequence = self
            .inner
            .delivered_sequences
            .lock()
            .await
            .get(&transcript_id)
            .copied()
            .unwrap_or(0);
        if target_sequence <= last_sequence {
            return Ok(CatchUpOutcome::Complete);
        }
        let replay_limit = i64::try_from(self.inner.runtime_state.session_streams.replay_limit())
            .unwrap_or(i64::MAX);
        if target_sequence - last_sequence > replay_limit {
            self.publish_resync(transcript_id, target_sequence);
            self.inner
                .delivered_sequences
                .lock()
                .await
                .insert(transcript_id, target_sequence);
            return Ok(CatchUpOutcome::ResyncRequired);
        }
        let rows = session_stream::events_between(
            &self.inner.pool,
            transcript_id,
            last_sequence,
            target_sequence,
        )
        .await?;

        let parsed_rows: Vec<(i64, Result<SessionStreamPayload, String>)> = rows
            .into_iter()
            .map(|row| (row.sequence, session_stream_payload_from_value(row.payload)))
            .collect();
        let complete = parsed_rows.len()
            == usize::try_from(target_sequence - last_sequence).unwrap_or(0)
            && parsed_rows
                .iter()
                .enumerate()
                .all(|(offset, (sequence, payload))| {
                    *sequence == last_sequence + i64::try_from(offset).unwrap_or(i64::MAX) + 1
                        && payload.is_ok()
                });
        if !complete {
            // Retention or a sequence gap left the replay incomplete. Never
            // replay a partial suffix as though it were complete.
            self.publish_resync(transcript_id, target_sequence);
            self.inner
                .delivered_sequences
                .lock()
                .await
                .insert(transcript_id, target_sequence);
            return Ok(CatchUpOutcome::ResyncRequired);
        }
        for (sequence, payload) in parsed_rows {
            let payload = payload.expect("complete durable stream rows were parsed");
            self.publish_local(transcript_id, sequence, payload);
            self.inner
                .delivered_sequences
                .lock()
                .await
                .insert(transcript_id, sequence);
        }
        Ok(CatchUpOutcome::Complete)
    }

    fn publish_local(&self, transcript_id: Uuid, sequence: i64, payload: SessionStreamPayload) {
        let event_id = u64::try_from(sequence).expect("durable stream sequences are positive");
        self.inner
            .runtime_state
            .session_streams
            .publish(transcript_id, event_id, payload);
    }

    fn publish_resync(&self, transcript_id: Uuid, target_sequence: i64) {
        let event_id =
            u64::try_from(target_sequence).expect("durable stream sequences are non-negative");
        self.inner
            .runtime_state
            .session_streams
            .resync_to(transcript_id, event_id);
    }
}

/// Bound the durable transport log independently of transcript truth. The
/// browser can always rebuild canonical state after a `resync_required` frame.
pub async fn cleanup_session_stream_events(
    pool: &PgPool,
    cutoff: chrono::DateTime<chrono::Utc>,
    max_events_per_transcript: i64,
) -> Result<u64, sqlx::Error> {
    let result = sqlx::query!("WITH ranked AS ( \
             SELECT transcript_id, sequence, created_at, \
                    row_number() OVER (PARTITION BY transcript_id ORDER BY sequence DESC) AS age_rank \
             FROM session_stream_events \
         ) \
         DELETE FROM session_stream_events AS event \
         USING ranked \
         WHERE event.transcript_id = ranked.transcript_id \
           AND event.sequence = ranked.sequence \
           AND (ranked.created_at < $1 OR ranked.age_rank > $2)", cutoff, max_events_per_transcript.max(1))
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}
