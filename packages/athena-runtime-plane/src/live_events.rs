use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

pub const LIVE_EVENT_IDLE_SLEEP_MS: u64 = 50;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveEventEnvelope {
    pub key: Uuid,
    pub payload: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveEventSubscription {
    pub subscriber_id: Uuid,
    pub keys: Vec<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveEventNext {
    pub subscriber_id: Uuid,
    pub envelope: Option<LiveEventEnvelope>,
    pub dropped_count: u64,
    pub active: bool,
    pub idle_sleep_ms: u64,
}

#[derive(Debug)]
struct LiveEventSubscriber {
    keys: BTreeSet<Uuid>,
    queue: VecDeque<LiveEventEnvelope>,
    dropped_count: u64,
}

impl LiveEventSubscriber {
    fn new(keys: BTreeSet<Uuid>, capacity: usize) -> Self {
        Self {
            keys,
            queue: VecDeque::with_capacity(capacity),
            dropped_count: 0,
        }
    }

    fn push(&mut self, envelope: LiveEventEnvelope, capacity: usize) {
        if capacity == 0 || self.queue.len() >= capacity {
            self.dropped_count += 1;
            return;
        }
        self.queue.push_back(envelope);
    }

    fn next(&mut self) -> (Option<LiveEventEnvelope>, u64) {
        let dropped_count = std::mem::take(&mut self.dropped_count);
        (self.queue.pop_front(), dropped_count)
    }
}

#[derive(Debug)]
pub struct LiveEventHub {
    subscriber_capacity: usize,
    subscribers: BTreeMap<Uuid, LiveEventSubscriber>,
    topic_subscribers: BTreeMap<Uuid, BTreeSet<Uuid>>,
}

impl LiveEventHub {
    pub fn new(subscriber_capacity: usize) -> Self {
        Self {
            subscriber_capacity,
            subscribers: BTreeMap::new(),
            topic_subscribers: BTreeMap::new(),
        }
    }

    pub fn publish(&mut self, key: Uuid, payload: Value) -> LiveEventEnvelope {
        let envelope = LiveEventEnvelope { key, payload };
        let subscriber_ids = self
            .topic_subscribers
            .get(&key)
            .cloned()
            .unwrap_or_default();
        for subscriber_id in subscriber_ids {
            if let Some(subscriber) = self.subscribers.get_mut(&subscriber_id) {
                subscriber.push(envelope.clone(), self.subscriber_capacity);
            }
        }
        envelope
    }

    pub fn subscribe(
        &mut self,
        keys: impl IntoIterator<Item = Uuid>,
        subscriber_id: Uuid,
    ) -> LiveEventSubscription {
        if let Some(previous) = self.subscribers.remove(&subscriber_id) {
            for key in previous.keys {
                self.remove_topic_subscriber(key, subscriber_id);
            }
        }

        let keys = keys.into_iter().collect::<BTreeSet<_>>();
        for key in &keys {
            self.topic_subscribers
                .entry(*key)
                .or_default()
                .insert(subscriber_id);
        }
        let subscription = LiveEventSubscription {
            subscriber_id,
            keys: keys.iter().copied().collect(),
        };
        self.subscribers.insert(
            subscriber_id,
            LiveEventSubscriber::new(keys, self.subscriber_capacity),
        );
        subscription
    }

    pub fn next(&mut self, subscriber_id: Uuid) -> LiveEventNext {
        let Some(subscriber) = self.subscribers.get_mut(&subscriber_id) else {
            return LiveEventNext {
                subscriber_id,
                envelope: None,
                dropped_count: 0,
                active: false,
                idle_sleep_ms: 0,
            };
        };
        let (envelope, dropped_count) = subscriber.next();
        let idle_sleep_ms = if envelope.is_none() {
            LIVE_EVENT_IDLE_SLEEP_MS
        } else {
            0
        };
        LiveEventNext {
            subscriber_id,
            envelope,
            dropped_count,
            active: true,
            idle_sleep_ms,
        }
    }

    pub fn unsubscribe(&mut self, subscriber_id: Uuid) -> bool {
        let Some(subscriber) = self.subscribers.remove(&subscriber_id) else {
            return false;
        };
        for key in subscriber.keys {
            self.remove_topic_subscriber(key, subscriber_id);
        }
        true
    }

    pub fn subscriber_count_for_key(&self, key: Uuid) -> usize {
        self.topic_subscribers
            .get(&key)
            .map(BTreeSet::len)
            .unwrap_or_default()
    }

    fn remove_topic_subscriber(&mut self, key: Uuid, subscriber_id: Uuid) {
        if let Some(subscribers) = self.topic_subscribers.get_mut(&key) {
            subscribers.remove(&subscriber_id);
            if subscribers.is_empty() {
                self.topic_subscribers.remove(&key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn id(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }

    #[test]
    fn hub_fans_out_events_to_subscribed_keys() {
        let mut hub = LiveEventHub::new(10);
        let subscription = hub.subscribe([id(1), id(2)], id(10));

        hub.publish(id(3), json!({"type": "ignored"}));
        let published = hub.publish(id(2), json!({"type": "delivered"}));
        let next = hub.next(subscription.subscriber_id);

        assert_eq!(next.envelope, Some(published));
        assert_eq!(next.dropped_count, 0);
        assert!(next.active);
        assert_eq!(next.idle_sleep_ms, 0);
    }

    #[test]
    fn hub_isolates_subscribers_by_key() {
        let mut hub = LiveEventHub::new(10);
        let first = hub.subscribe([id(1)], id(10));
        let second = hub.subscribe([id(2)], id(20));

        let published = hub.publish(id(1), json!({"type": "first"}));

        assert_eq!(hub.next(first.subscriber_id).envelope, Some(published));
        let empty = hub.next(second.subscriber_id);
        assert_eq!(empty.envelope, None);
        assert_eq!(empty.idle_sleep_ms, LIVE_EVENT_IDLE_SLEEP_MS);
    }

    #[test]
    fn hub_reports_rust_owned_backpressure_drops() {
        let mut hub = LiveEventHub::new(1);
        let subscription = hub.subscribe([id(1)], id(10));

        let first = hub.publish(id(1), json!({"seq": 1}));
        hub.publish(id(1), json!({"seq": 2}));

        let next = hub.next(subscription.subscriber_id);
        assert_eq!(next.envelope, Some(first));
        assert_eq!(next.dropped_count, 1);
        assert_eq!(next.idle_sleep_ms, 0);
    }

    #[test]
    fn unsubscribe_removes_topic_membership() {
        let mut hub = LiveEventHub::new(10);
        let subscription = hub.subscribe([id(1), id(2)], id(10));

        assert_eq!(hub.subscriber_count_for_key(id(1)), 1);
        assert!(hub.unsubscribe(subscription.subscriber_id));
        assert_eq!(hub.subscriber_count_for_key(id(1)), 0);
        assert_eq!(hub.subscriber_count_for_key(id(2)), 0);
        let inactive = hub.next(subscription.subscriber_id);
        assert!(!inactive.active);
        assert_eq!(inactive.idle_sleep_ms, 0);
    }
}
