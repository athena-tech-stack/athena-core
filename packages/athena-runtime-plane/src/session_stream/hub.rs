use std::collections::{BTreeMap, VecDeque};

use serde_json::json;
use uuid::Uuid;

use super::payloads::{
    is_terminal_session_stream_payload, session_stream_payload_from_value, SessionStreamEnvelope,
    SessionStreamPayload,
};
use super::SESSION_STREAM_IDLE_SLEEP_MS;

#[derive(Debug, Clone, PartialEq)]
pub struct ConnectReplay {
    pub resync_required: Option<SessionStreamEnvelope>,
    pub replay: Vec<SessionStreamEnvelope>,
    pub connected: SessionStreamEnvelope,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SessionStreamSubscription {
    pub subscriber_id: Uuid,
    pub resync_required: Option<SessionStreamEnvelope>,
    pub replay: Vec<SessionStreamEnvelope>,
    pub connected: SessionStreamEnvelope,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SessionStreamNext {
    pub subscriber_id: Uuid,
    pub envelope: Option<SessionStreamEnvelope>,
    pub overflowed: bool,
    pub active: bool,
    pub terminal: bool,
    pub idle_sleep_ms: u64,
}

#[derive(Debug)]
pub struct SessionStreamBuffer {
    head_event_id: u64,
    replay_limit: usize,
    replay: VecDeque<SessionStreamEnvelope>,
}

impl SessionStreamBuffer {
    pub fn new(replay_limit: usize) -> Self {
        Self::new_at(replay_limit, 0)
    }

    pub fn new_at(replay_limit: usize, head_event_id: u64) -> Self {
        Self {
            head_event_id,
            replay_limit,
            replay: VecDeque::with_capacity(replay_limit),
        }
    }

    pub fn publish(
        &mut self,
        event_id: u64,
        payload: SessionStreamPayload,
    ) -> SessionStreamEnvelope {
        assert_eq!(
            event_id,
            self.head_event_id
                .checked_add(1)
                .expect("session stream sequence exhausted"),
            "session stream events must be published in durable sequence order",
        );
        self.head_event_id = event_id;
        let envelope = SessionStreamEnvelope { event_id, payload };
        if self.replay_limit > 0 {
            self.replay.push_back(envelope.clone());
            while self.replay.len() > self.replay_limit {
                self.replay.pop_front();
            }
        }
        envelope
    }

    pub fn connect(&self, transcript_id: Uuid, last_event_id: Option<u64>) -> ConnectReplay {
        // A cursorless subscriber starts at the current durable head. Durable
        // history is reconstructed by the typed Agent snapshot, never by
        // replaying this bounded presentation buffer from its origin.
        let cursor = last_event_id.unwrap_or(self.head_event_id);
        let replay: Vec<_> = self
            .replay
            .iter()
            .filter(|envelope| envelope.event_id > cursor)
            .cloned()
            .collect();
        let stale_cursor = cursor > self.head_event_id
            || (cursor < self.head_event_id
                && (replay.first().map(|envelope| envelope.event_id) != cursor.checked_add(1)
                    || replay.last().map(|envelope| envelope.event_id)
                        != Some(self.head_event_id)
                    || replay
                        .windows(2)
                        .any(|pair| pair[1].event_id != pair[0].event_id + 1)));
        let replay = if stale_cursor { Vec::new() } else { replay };
        let resync_required = stale_cursor.then(|| {
            self.control_envelope(
                session_stream_payload_from_value(json!({
                    "resyncRequired": {"agentId": transcript_id},
                }))
                .expect("resync payload is canonical"),
            )
        });
        let connected = self.control_envelope(
            session_stream_payload_from_value(json!({
                "connected": {"agentId": transcript_id},
            }))
            .expect("connected payload is canonical"),
        );
        ConnectReplay {
            resync_required,
            replay,
            connected,
        }
    }

    pub fn close(&self, transcript_id: Uuid) -> SessionStreamEnvelope {
        self.control_envelope(
            session_stream_payload_from_value(json!({
                "deleted": {"agentId": transcript_id},
            }))
            .expect("deleted payload is canonical"),
        )
    }

    pub fn resync_required(&self, transcript_id: Uuid) -> SessionStreamEnvelope {
        self.control_envelope(
            session_stream_payload_from_value(json!({
                "resyncRequired": {"agentId": transcript_id},
            }))
            .expect("resync payload is canonical"),
        )
    }

    pub fn advance_to(&mut self, event_id: u64) {
        assert!(
            event_id >= self.head_event_id,
            "session stream durable head cannot move backward",
        );
        self.head_event_id = event_id;
        self.replay.clear();
    }

    pub fn head_event_id(&self) -> u64 {
        self.head_event_id
    }

    fn control_envelope(&self, payload: SessionStreamPayload) -> SessionStreamEnvelope {
        SessionStreamEnvelope {
            event_id: self.head_event_id,
            payload,
        }
    }
}

#[derive(Debug)]
pub struct SubscriberQueue {
    capacity: usize,
    queue: VecDeque<SessionStreamEnvelope>,
    overflowed: bool,
}

impl SubscriberQueue {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            queue: VecDeque::with_capacity(capacity),
            overflowed: false,
        }
    }

    pub fn push(&mut self, envelope: SessionStreamEnvelope) {
        if self.overflowed {
            return;
        }
        if self.queue.len() >= self.capacity {
            self.overflowed = true;
            return;
        }
        self.queue.push_back(envelope);
    }

    pub fn push_terminal(&mut self, envelope: SessionStreamEnvelope) {
        self.overflowed = false;
        while self.queue.len() >= self.capacity && self.capacity > 0 {
            self.queue.pop_front();
        }
        if self.capacity > 0 {
            self.queue.push_back(envelope);
        }
    }

    pub fn overflowed(&self) -> bool {
        self.overflowed
    }

    pub fn pop(&mut self) -> Option<SessionStreamEnvelope> {
        self.queue.pop_front()
    }

    pub fn drain(&mut self) -> Vec<SessionStreamEnvelope> {
        self.queue.drain(..).collect()
    }
}

#[derive(Debug)]
pub struct SessionStreamHub {
    buffer: SessionStreamBuffer,
    subscriber_capacity: usize,
    subscribers: BTreeMap<Uuid, SubscriberQueue>,
    closed: bool,
}

impl SessionStreamHub {
    pub fn new(replay_limit: usize, subscriber_capacity: usize) -> Self {
        Self::new_at(replay_limit, subscriber_capacity, 0)
    }

    pub fn new_at(replay_limit: usize, subscriber_capacity: usize, head_event_id: u64) -> Self {
        Self {
            buffer: SessionStreamBuffer::new_at(replay_limit, head_event_id),
            subscriber_capacity,
            subscribers: BTreeMap::new(),
            closed: false,
        }
    }

    pub fn publish(
        &mut self,
        event_id: u64,
        payload: SessionStreamPayload,
    ) -> SessionStreamEnvelope {
        let terminal = is_terminal_session_stream_payload(&payload);
        self.closed = terminal;
        let envelope = self.buffer.publish(event_id, payload);
        for subscriber in self.subscribers.values_mut() {
            if terminal {
                subscriber.push_terminal(envelope.clone());
            } else {
                subscriber.push(envelope.clone());
            }
        }
        envelope
    }

    pub fn subscribe(
        &mut self,
        transcript_id: Uuid,
        subscriber_id: Uuid,
        last_event_id: Option<u64>,
    ) -> SessionStreamSubscription {
        let replay = self.buffer.connect(transcript_id, last_event_id);
        self.subscribers.insert(
            subscriber_id,
            SubscriberQueue::new(self.subscriber_capacity),
        );
        SessionStreamSubscription {
            subscriber_id,
            resync_required: replay.resync_required,
            replay: replay.replay,
            connected: replay.connected,
        }
    }

    pub fn connect_replay(
        &mut self,
        transcript_id: Uuid,
        last_event_id: Option<u64>,
    ) -> ConnectReplay {
        self.buffer.connect(transcript_id, last_event_id)
    }

    pub fn resync_required(&mut self, transcript_id: Uuid) -> SessionStreamEnvelope {
        self.buffer.resync_required(transcript_id)
    }

    pub fn resync_to(&mut self, transcript_id: Uuid, head_event_id: u64) -> SessionStreamEnvelope {
        self.buffer.advance_to(head_event_id);
        let envelope = self.buffer.resync_required(transcript_id);
        self.closed = true;
        for subscriber in self.subscribers.values_mut() {
            subscriber.push_terminal(envelope.clone());
        }
        envelope
    }

    pub fn head_event_id(&self) -> u64 {
        self.buffer.head_event_id()
    }

    pub fn next(&mut self, transcript_id: Uuid, subscriber_id: Uuid) -> SessionStreamNext {
        let Some(subscriber) = self.subscribers.get_mut(&subscriber_id) else {
            return SessionStreamNext {
                subscriber_id,
                envelope: None,
                overflowed: false,
                active: false,
                terminal: false,
                idle_sleep_ms: 0,
            };
        };
        if subscriber.overflowed() {
            return SessionStreamNext {
                subscriber_id,
                envelope: Some(self.buffer.resync_required(transcript_id)),
                overflowed: true,
                active: true,
                terminal: true,
                idle_sleep_ms: 0,
            };
        }
        let envelope = subscriber.pop();
        let terminal = envelope
            .as_ref()
            .is_some_and(|envelope| is_terminal_session_stream_payload(&envelope.payload));
        let idle_sleep_ms = if envelope.is_none() {
            SESSION_STREAM_IDLE_SLEEP_MS
        } else {
            0
        };
        SessionStreamNext {
            subscriber_id,
            envelope,
            overflowed: false,
            active: true,
            terminal,
            idle_sleep_ms,
        }
    }

    pub fn close(&mut self, transcript_id: Uuid) -> SessionStreamEnvelope {
        let envelope = self.buffer.close(transcript_id);
        self.closed = true;
        for subscriber in self.subscribers.values_mut() {
            subscriber.push_terminal(envelope.clone());
        }
        envelope
    }

    pub fn unsubscribe(&mut self, subscriber_id: Uuid) -> bool {
        self.subscribers.remove(&subscriber_id).is_some()
    }

    pub fn is_drained_after_close(&self) -> bool {
        self.closed && self.subscribers.is_empty()
    }

    pub fn subscriber_count(&self) -> usize {
        self.subscribers.len()
    }
}
