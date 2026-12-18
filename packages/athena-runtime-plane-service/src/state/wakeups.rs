//! Bounded, coalescing hints over durable work. A full reconcile recovers overflow.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use uuid::Uuid;

const MAX_DIRTY_IDS: usize = 1_024;

#[derive(Debug, PartialEq, Eq)]
pub enum DirtyBatch {
    All,
    Ids(Vec<Uuid>),
}

#[derive(Debug, Default)]
struct Pending {
    all: bool,
    ids: BTreeSet<Uuid>,
}

#[derive(Debug, Clone, Default)]
pub struct DirtyWake {
    pending: Arc<Mutex<Pending>>,
    notify: Arc<Notify>,
}

impl DirtyWake {
    pub fn mark(&self, id: Uuid) {
        let mut pending = self.pending.lock().expect("dirty wake poisoned");
        if !pending.all {
            pending.ids.insert(id);
            if pending.ids.len() > MAX_DIRTY_IDS {
                pending.ids.clear();
                pending.all = true;
            }
        }
        self.notify.notify_one();
    }

    pub fn reconcile(&self) {
        let mut pending = self.pending.lock().expect("dirty wake poisoned");
        pending.ids.clear();
        pending.all = true;
        self.notify.notify_one();
    }

    pub fn take(&self) -> Option<DirtyBatch> {
        let mut pending = self.pending.lock().expect("dirty wake poisoned");
        if std::mem::take(&mut pending.all) {
            Some(DirtyBatch::All)
        } else if pending.ids.is_empty() {
            None
        } else {
            Some(DirtyBatch::Ids(
                std::mem::take(&mut pending.ids).into_iter().collect(),
            ))
        }
    }

    /// One consumer owns each signal. Notify retains a permit when a change
    /// races the consumer's durable read or its transition back to sleep.
    pub async fn notified(&self) {
        self.notify.notified().await;
    }
}

/// Competing workers share one retained permit while all are busy.
#[derive(Debug, Clone, Default)]
pub struct WorkSignal(Arc<Notify>);

impl WorkSignal {
    pub async fn notified(&self) {
        self.0.notified().await;
    }

    pub fn wake(&self) {
        self.0.notify_one();
    }
}

/// Each stream has one bounded dirty set; unrelated keys never wake it.
#[derive(Debug, Clone, Default)]
pub struct KeyedWakeups {
    subscribers: Arc<Mutex<BTreeMap<Uuid, BTreeMap<Uuid, DirtyWake>>>>,
}

impl KeyedWakeups {
    pub fn subscribe(&self, keys: &[Uuid]) -> WatchSubscription {
        let id = Uuid::new_v4();
        let wake = DirtyWake::default();
        let keys = keys.iter().copied().collect::<BTreeSet<_>>();
        let mut subscribers = self.subscribers.lock().expect("Keyed wakeups poisoned");
        for key in &keys {
            subscribers
                .entry(*key)
                .or_default()
                .insert(id, wake.clone());
        }
        WatchSubscription {
            registry: self.clone(),
            id,
            keys,
            wake,
        }
    }

    pub fn mark(&self, key: Uuid) {
        let subscribers = self.subscribers.lock().expect("Keyed wakeups poisoned");
        if let Some(watches) = subscribers.get(&key) {
            for wake in watches.values() {
                wake.mark(key);
            }
        }
    }

    pub fn reconcile(&self) {
        let subscribers = self.subscribers.lock().expect("Keyed wakeups poisoned");
        let mut seen = BTreeSet::new();
        for (id, wake) in subscribers.values().flat_map(|watches| watches.iter()) {
            if seen.insert(*id) {
                wake.reconcile();
            }
        }
    }
}

#[derive(Debug)]
pub struct WatchSubscription {
    registry: KeyedWakeups,
    id: Uuid,
    keys: BTreeSet<Uuid>,
    pub wake: DirtyWake,
}

impl Drop for WatchSubscription {
    fn drop(&mut self) {
        let mut subscribers = self
            .registry
            .subscribers
            .lock()
            .expect("Keyed wakeups poisoned");
        for key in &self.keys {
            if let Some(watches) = subscribers.get_mut(key) {
                watches.remove(&self.id);
                if watches.is_empty() {
                    subscribers.remove(key);
                }
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ControlWakeups {
    pub pool_work: KeyedWakeups,
    pub endpoint_commands: DirtyWake,
    pub endpoint_results: DirtyWake,
    pub endpoint_registry: DirtyWake,
    pub materializations: DirtyWake,
    pub live_events: DirtyWake,
    pub policy_evaluation: WorkSignal,
    pub gate_deliveries: WorkSignal,
    pub webhook_deliveries: WorkSignal,
    pub run_events: KeyedWakeups,
    pub run_snapshots: KeyedWakeups,
}

impl ControlWakeups {
    pub fn reconcile(&self) {
        self.pool_work.reconcile();
        self.endpoint_commands.reconcile();
        self.endpoint_results.reconcile();
        self.endpoint_registry.reconcile();
        self.materializations.reconcile();
        self.live_events.reconcile();
        self.policy_evaluation.wake();
        self.gate_deliveries.wake();
        self.webhook_deliveries.wake();
        self.run_events.reconcile();
        self.run_snapshots.reconcile();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn run_wakes_are_scoped_coalesced_and_retained_during_reads() {
        let registry = KeyedWakeups::default();
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        let one = registry.subscribe(&[first]);
        let both = registry.subscribe(&[first, second]);
        registry.mark(second);
        assert!(one.wake.take().is_none());
        assert_eq!(both.wake.take(), Some(DirtyBatch::Ids(vec![second])));
        registry.mark(first);
        registry.mark(first);
        assert_eq!(one.wake.take(), Some(DirtyBatch::Ids(vec![first])));
        assert_eq!(both.wake.take(), Some(DirtyBatch::Ids(vec![first])));
        // A new commit after taking the dirty set survives the authoritative read.
        registry.mark(first);
        one.wake.notified().await;
        assert_eq!(one.wake.take(), Some(DirtyBatch::Ids(vec![first])));
        registry.reconcile();
        assert_eq!(one.wake.take(), Some(DirtyBatch::All));
        assert_eq!(both.wake.take(), Some(DirtyBatch::All));
        drop(one);
        drop(both);
        assert!(registry.subscribers.lock().unwrap().is_empty());
    }

    #[test]
    fn work_signal_wakes_one_waiter() {
        use std::{future::Future, task::Context};

        let signal = WorkSignal::default();
        let mut workers = (0..4)
            .map(|_| Box::pin(signal.notified()))
            .collect::<Vec<_>>();
        let mut context = Context::from_waker(std::task::Waker::noop());
        for worker in &mut workers {
            assert!(worker.as_mut().poll(&mut context).is_pending());
        }
        signal.wake();
        let completed = workers
            .iter_mut()
            .filter_map(|worker| worker.as_mut().poll(&mut context).is_ready().then_some(()))
            .count();
        assert_eq!(completed, 1);
    }

    #[test]
    fn work_signal_coalesces_and_retains_a_wake_before_waiting() {
        use std::{future::Future, task::Context};

        let signal = WorkSignal::default();
        let mut context = Context::from_waker(std::task::Waker::noop());
        signal.wake();
        signal.wake();
        assert!(Box::pin(signal.notified())
            .as_mut()
            .poll(&mut context)
            .is_ready());
        assert!(Box::pin(signal.notified())
            .as_mut()
            .poll(&mut context)
            .is_pending());
        // The next hint races the durable read, before the worker waits again.
        signal.wake();
        assert!(Box::pin(signal.notified())
            .as_mut()
            .poll(&mut context)
            .is_ready());
        assert!(Box::pin(signal.notified())
            .as_mut()
            .poll(&mut context)
            .is_pending());
    }

    #[tokio::test]
    async fn hints_coalesce_and_a_change_during_a_read_stays_pending() {
        let wake = DirtyWake::default();
        let id = Uuid::new_v4();
        wake.mark(id);
        wake.mark(id);
        wake.notified().await;
        assert_eq!(wake.take(), Some(DirtyBatch::Ids(vec![id])));
        wake.mark(id);
        tokio::time::timeout(Duration::from_secs(1), wake.notified())
            .await
            .unwrap();
        assert_eq!(wake.take(), Some(DirtyBatch::Ids(vec![id])));
        assert!(wake.take().is_none());
    }

    #[test]
    fn overflow_and_reconnect_request_one_full_reconcile() {
        let wake = DirtyWake::default();
        for _ in 0..=MAX_DIRTY_IDS {
            wake.mark(Uuid::new_v4());
        }
        assert_eq!(wake.take(), Some(DirtyBatch::All));
        assert!(wake.take().is_none());
        wake.mark(Uuid::new_v4());
        wake.reconcile();
        assert_eq!(wake.take(), Some(DirtyBatch::All));
        assert!(wake.take().is_none());
    }
}
