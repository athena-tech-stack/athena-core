//! Concrete process-local registries. Durable leases and stream authorization
//! remain with their application owners; these operations own local retirement.

use super::*;
use athena_runtime_plane::{
    EndpointRegistration, EndpointSnapshot, LiveEventNext, SessionStreamNext, SessionStreamPayload,
    SessionStreamSubscription,
};
use chrono::{DateTime, Utc};

#[derive(Debug, Clone, Default)]
pub struct EndpointProjection(Arc<Mutex<EndpointRegistry>>);

impl EndpointProjection {
    /// Read a coherent projection without exposing mutable registry storage.
    pub fn snapshot(&self) -> Result<EndpointRegistry, &'static str> {
        self.0
            .lock()
            .map(|registry| registry.clone())
            .map_err(|_| "endpoint registry poisoned")
    }

    pub fn register(
        &self,
        registration: EndpointRegistration,
        at: DateTime<Utc>,
    ) -> Result<Option<EndpointSnapshot>, String> {
        self.0
            .lock()
            .map_err(|_| "endpoint registry poisoned".to_owned())?
            .register(registration, at)
            .map_err(|error| error.to_string())
    }

    pub fn unregister_connection(
        &self,
        id: Uuid,
        generation: &ComputeEndpointConnectionGeneration,
        at: DateTime<Utc>,
    ) -> Option<EndpointSnapshot> {
        self.0
            .lock()
            .ok()?
            .unregister_connection(id, generation, at)
    }

    pub fn reconcile(
        &self,
        registrations: Vec<EndpointRegistration>,
        observed_at: DateTime<Utc>,
        changed_ids: Option<&[Uuid]>,
    ) -> Vec<String> {
        let Ok(mut registry) = self.0.lock() else {
            return vec!["endpoint registry poisoned".into()];
        };
        let active: std::collections::HashSet<_> = registrations
            .iter()
            .map(|entry| entry.compute_endpoint_id)
            .collect();
        let existing = changed_ids
            .map(|ids| ids.to_vec())
            .unwrap_or_else(|| registry.connected_compute_endpoint_ids_all());
        let mut errors = Vec::new();
        for registration in registrations {
            if let Err(error) = registry.register(registration, observed_at) {
                errors.push(error.to_string());
            }
        }
        for id in existing {
            if !active.contains(&id) {
                registry.unregister_if_observed_before(id, observed_at);
            }
        }
        errors
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalEndpointTransportSnapshot {
    pub transport_session_id: Uuid,
    pub connection_generation: ComputeEndpointConnectionGeneration,
}

impl From<&LocalComputeEndpointConnection> for LocalEndpointTransportSnapshot {
    fn from(value: &LocalComputeEndpointConnection) -> Self {
        Self {
            transport_session_id: value.connection_id,
            connection_generation: value.connection_generation,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct LocalEndpointConnections(Arc<Mutex<HashMap<Uuid, LocalComputeEndpointConnection>>>);

impl LocalEndpointConnections {
    pub fn adopt(
        &self,
        id: Uuid,
        connection: LocalComputeEndpointConnection,
    ) -> Result<(), &'static str> {
        let mut entries = self
            .0
            .lock()
            .map_err(|_| "endpoint connection registry poisoned")?;
        if let Some(previous) = entries.insert(id, connection) {
            previous.cancellation.cancel();
        }
        Ok(())
    }

    pub fn snapshot(&self) -> Result<HashMap<Uuid, LocalEndpointTransportSnapshot>, &'static str> {
        Ok(self
            .0
            .lock()
            .map_err(|_| "endpoint connection registry poisoned")?
            .iter()
            .map(|(id, entry)| (*id, entry.into()))
            .collect())
    }

    pub fn get(&self, id: Uuid) -> Result<Option<LocalEndpointTransportSnapshot>, &'static str> {
        Ok(self
            .0
            .lock()
            .map_err(|_| "endpoint connection registry poisoned")?
            .get(&id)
            .map(Into::into))
    }

    pub fn contains_exact(
        &self,
        id: Uuid,
        session_id: Uuid,
        generation: ComputeEndpointConnectionGeneration,
    ) -> bool {
        self.get(id).ok().flatten()
            == Some(LocalEndpointTransportSnapshot {
                transport_session_id: session_id,
                connection_generation: generation,
            })
    }

    pub fn retire_exact(
        &self,
        id: Uuid,
        session_id: Uuid,
        generation: ComputeEndpointConnectionGeneration,
    ) -> bool {
        let Ok(mut entries) = self.0.lock() else {
            return false;
        };
        if entries.get(&id).is_some_and(|entry| {
            entry.connection_id == session_id && entry.connection_generation == generation
        }) {
            entries
                .remove(&id)
                .expect("checked connection")
                .cancellation
                .cancel();
            return true;
        }
        false
    }

    pub fn retire_generation(&self, id: Uuid, generation: ComputeEndpointConnectionGeneration) {
        let Ok(mut entries) = self.0.lock() else {
            return;
        };
        if entries
            .get(&id)
            .is_some_and(|entry| entry.connection_generation == generation)
        {
            entries
                .remove(&id)
                .expect("checked connection")
                .cancellation
                .cancel();
        }
    }

    /// A lease-expiry observation must not retire a transport reconnected in
    /// the same process generation while the durable expiry was in flight.
    pub fn retire_expired(
        &self,
        id: Uuid,
        before: Option<LocalEndpointTransportSnapshot>,
        generation: ComputeEndpointConnectionGeneration,
    ) -> bool {
        let Ok(mut entries) = self.0.lock() else {
            return false;
        };
        if let Some(current) = entries
            .get(&id)
            .filter(|entry| entry.connection_generation == generation)
        {
            if before != Some(current.into()) {
                return false;
            }
            entries
                .remove(&id)
                .expect("checked connection")
                .cancellation
                .cancel();
        }
        true
    }
}

#[derive(Debug, Clone)]
pub struct LiveEventRegistry {
    hubs: Arc<Mutex<BTreeMap<String, LiveEventHub>>>,
    capacity: usize,
}

impl LiveEventRegistry {
    pub fn new(capacity: usize) -> Self {
        Self {
            hubs: Arc::default(),
            capacity,
        }
    }

    pub fn subscribe(
        &self,
        scope: &str,
        keys: impl IntoIterator<Item = Uuid>,
        subscriber_id: Uuid,
    ) -> Result<(), &'static str> {
        self.hubs
            .lock()
            .map_err(|_| "live event registry poisoned")?
            .entry(scope.to_owned())
            .or_insert_with(|| LiveEventHub::new(self.capacity))
            .subscribe(keys, subscriber_id);
        Ok(())
    }

    pub fn publish(&self, scope: &str, key: Uuid, payload: serde_json::Value) {
        if let Ok(mut hubs) = self.hubs.lock() {
            hubs.entry(scope.to_owned())
                .or_insert_with(|| LiveEventHub::new(self.capacity))
                .publish(key, payload);
        }
    }

    pub fn next(&self, scope: &str, subscriber_id: Uuid) -> LiveEventNext {
        self.hubs
            .lock()
            .ok()
            .and_then(|mut hubs| hubs.get_mut(scope).map(|hub| hub.next(subscriber_id)))
            .unwrap_or(LiveEventNext {
                subscriber_id,
                envelope: None,
                dropped_count: 0,
                active: false,
                idle_sleep_ms: 0,
            })
    }

    pub fn unsubscribe(&self, scope: &str, subscriber_id: Uuid) {
        if let Ok(mut hubs) = self.hubs.lock() {
            if let Some(hub) = hubs.get_mut(scope) {
                hub.unsubscribe(subscriber_id);
            }
        }
    }

    pub fn drain(&self, scope: &str, subscriber_id: Uuid) -> Vec<LiveEventNext> {
        let Ok(mut hubs) = self.hubs.lock() else {
            return vec![LiveEventNext {
                subscriber_id,
                envelope: None,
                dropped_count: 0,
                active: false,
                idle_sleep_ms: 0,
            }];
        };
        let Some(hub) = hubs.get_mut(scope) else {
            return vec![LiveEventNext {
                subscriber_id,
                envelope: None,
                dropped_count: 0,
                active: false,
                idle_sleep_ms: 0,
            }];
        };
        let mut events = Vec::new();
        loop {
            let next = hub.next(subscriber_id);
            let last = next.envelope.is_none() || !next.active;
            events.push(next);
            if last {
                return events;
            }
        }
    }

    pub fn subscriber_count(&self, scope: &str, key: Uuid) -> usize {
        self.hubs
            .lock()
            .ok()
            .and_then(|hubs| hubs.get(scope).map(|hub| hub.subscriber_count_for_key(key)))
            .unwrap_or_default()
    }
}

#[derive(Debug, Clone)]
pub struct SessionStreamRegistry {
    hubs: Arc<Mutex<BTreeMap<Uuid, SessionStreamHub>>>,
    replay_limit: usize,
    subscriber_capacity: usize,
}

impl SessionStreamRegistry {
    pub fn replay_limit(&self) -> usize {
        self.replay_limit
    }

    pub fn new(replay_limit: usize, subscriber_capacity: usize) -> Self {
        Self {
            hubs: Arc::default(),
            replay_limit,
            subscriber_capacity,
        }
    }

    pub fn ensure_hub(&self, id: Uuid, head: u64) -> Result<bool, &'static str> {
        let mut hubs = self
            .hubs
            .lock()
            .map_err(|_| "session stream registry poisoned")?;
        if let std::collections::btree_map::Entry::Vacant(entry) = hubs.entry(id) {
            entry.insert(SessionStreamHub::new_at(
                self.replay_limit,
                self.subscriber_capacity,
                head,
            ));
            return Ok(true);
        }
        Ok(false)
    }

    pub fn subscribe(
        &self,
        id: Uuid,
        subscriber_id: Uuid,
        cursor: Option<u64>,
    ) -> Result<SessionStreamSubscription, &'static str> {
        self.hubs
            .lock()
            .map_err(|_| "session stream registry poisoned")?
            .get_mut(&id)
            .map(|hub| hub.subscribe(id, subscriber_id, cursor))
            .ok_or("session stream hub unavailable")
    }

    pub fn next(&self, id: Uuid, subscriber_id: Uuid) -> Option<SessionStreamNext> {
        self.hubs
            .lock()
            .ok()?
            .get_mut(&id)
            .map(|hub| hub.next(id, subscriber_id))
    }

    pub fn unsubscribe(&self, id: Uuid, subscriber_id: Uuid) {
        let Ok(mut hubs) = self.hubs.lock() else {
            return;
        };
        let remove = hubs.get_mut(&id).is_some_and(|hub| {
            hub.unsubscribe(subscriber_id);
            hub.is_drained_after_close()
        });
        if remove {
            hubs.remove(&id);
        }
    }

    pub fn active_transcripts(&self) -> Vec<Uuid> {
        self.hubs
            .lock()
            .map(|hubs| hubs.keys().copied().collect())
            .unwrap_or_default()
    }

    pub fn contains(&self, id: Uuid) -> bool {
        self.hubs.lock().is_ok_and(|hubs| hubs.contains_key(&id))
    }

    pub fn publish(&self, id: Uuid, sequence: u64, payload: SessionStreamPayload) {
        if let Ok(mut hubs) = self.hubs.lock() {
            let remove = hubs.get_mut(&id).is_some_and(|hub| {
                hub.publish(sequence, payload);
                hub.is_drained_after_close()
            });
            if remove {
                hubs.remove(&id);
            }
        }
    }

    pub fn resync_to(&self, id: Uuid, sequence: u64) {
        if let Ok(mut hubs) = self.hubs.lock() {
            let remove = hubs.get_mut(&id).is_some_and(|hub| {
                hub.resync_to(id, sequence);
                hub.is_drained_after_close()
            });
            if remove {
                hubs.remove(&id);
            }
        }
    }

    pub fn subscriber_count(&self, id: Uuid) -> usize {
        self.hubs
            .lock()
            .ok()
            .and_then(|hubs| hubs.get(&id).map(SessionStreamHub::subscriber_count))
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn connection(generation: u64) -> LocalComputeEndpointConnection {
        LocalComputeEndpointConnection {
            connection_id: Uuid::new_v4(),
            connection_generation: ComputeEndpointConnectionGeneration::new(generation).unwrap(),
            cancellation: CancellationToken::new(),
        }
    }

    #[test]
    fn exact_retirement_cannot_remove_a_replacement_transport() {
        let registry = LocalEndpointConnections::default();
        let endpoint = Uuid::new_v4();
        let original = connection(7);
        let replacement = connection(7);
        registry.adopt(endpoint, original.clone()).unwrap();
        registry.adopt(endpoint, replacement.clone()).unwrap();
        assert!(original.cancellation.is_cancelled());
        assert!(!registry.retire_exact(
            endpoint,
            original.connection_id,
            original.connection_generation
        ));
        assert!(!replacement.cancellation.is_cancelled());
        assert!(registry.contains_exact(
            endpoint,
            replacement.connection_id,
            replacement.connection_generation
        ));
        assert!(registry.retire_exact(
            endpoint,
            replacement.connection_id,
            replacement.connection_generation
        ));
        assert!(replacement.cancellation.is_cancelled());
        assert!(!registry.retire_exact(
            endpoint,
            replacement.connection_id,
            replacement.connection_generation
        ));
    }

    #[test]
    fn expiry_preserves_reconnects_in_the_same_generation() {
        let registry = LocalEndpointConnections::default();
        let endpoint = Uuid::new_v4();
        let original = connection(7);
        registry.adopt(endpoint, original.clone()).unwrap();
        let before = registry.get(endpoint).unwrap();
        let replacement = connection(7);
        registry.adopt(endpoint, replacement.clone()).unwrap();
        assert!(!registry.retire_expired(endpoint, before, original.connection_generation));
        assert!(!registry.retire_expired(endpoint, None, original.connection_generation));
        assert!(!replacement.cancellation.is_cancelled());
        assert!(registry.retire_expired(
            endpoint,
            registry.get(endpoint).unwrap(),
            replacement.connection_generation
        ));
        assert!(replacement.cancellation.is_cancelled());
    }

    #[test]
    fn expiry_of_an_old_generation_preserves_the_new_generation() {
        let registry = LocalEndpointConnections::default();
        let endpoint = Uuid::new_v4();
        let original = connection(7);
        let replacement = connection(8);
        registry.adopt(endpoint, replacement.clone()).unwrap();
        assert!(registry.retire_expired(
            endpoint,
            Some((&original).into()),
            original.connection_generation
        ));
        registry.retire_generation(endpoint, original.connection_generation);
        assert!(!replacement.cancellation.is_cancelled());
        assert_eq!(registry.get(endpoint).unwrap(), Some((&replacement).into()));
        registry.retire_generation(endpoint, replacement.connection_generation);
        assert!(replacement.cancellation.is_cancelled());
    }

    #[test]
    fn projection_tombstones_reject_stale_refreshes_without_adopting_sockets() {
        let runtime = RuntimePlaneState::default();
        let registration = EndpointRegistration {
            compute_endpoint_id: Uuid::new_v4(),
            lab_id: Uuid::new_v4(),
            connection_generation: ComputeEndpointConnectionGeneration::new(7).unwrap(),
            workspace_ids: Default::default(),
        };
        let original = Utc::now();
        let retired = original + chrono::Duration::seconds(1);
        runtime
            .endpoints
            .register(registration.clone(), original)
            .unwrap();
        runtime.endpoints.unregister_connection(
            registration.compute_endpoint_id,
            &registration.connection_generation,
            retired,
        );
        assert!(!runtime
            .endpoints
            .reconcile(vec![registration.clone()], original, None)
            .is_empty());
        assert!(runtime
            .endpoints
            .snapshot()
            .unwrap()
            .connection_generation(registration.compute_endpoint_id)
            .is_none());
        runtime
            .endpoints
            .register(registration.clone(), retired + chrono::Duration::seconds(1))
            .unwrap();
        runtime.endpoints.reconcile(Vec::new(), retired, None);
        assert!(runtime
            .endpoints
            .snapshot()
            .unwrap()
            .connection_generation(registration.compute_endpoint_id)
            .is_some());
        assert!(runtime
            .local_compute_endpoint_connections
            .snapshot()
            .unwrap()
            .is_empty());
    }

    #[test]
    fn session_retirement_waits_for_all_subscribers_and_old_drop_is_idempotent() {
        let registry = SessionStreamRegistry::new(4, 4);
        let transcript = Uuid::new_v4();
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        registry.ensure_hub(transcript, 0).unwrap();
        registry.subscribe(transcript, first, None).unwrap();
        registry.subscribe(transcript, second, None).unwrap();
        registry.resync_to(transcript, 1);
        registry.unsubscribe(transcript, first);
        registry.unsubscribe(transcript, first);
        assert!(registry.contains(transcript));
        assert_eq!(registry.subscriber_count(transcript), 1);
        registry.unsubscribe(transcript, second);
        assert!(!registry.contains(transcript));
        registry.ensure_hub(transcript, 1).unwrap();
        registry.subscribe(transcript, second, None).unwrap();
        registry.unsubscribe(transcript, first);
        assert_eq!(registry.subscriber_count(transcript), 1);
        registry.unsubscribe(transcript, second);
        assert!(registry.contains(transcript), "open replay hub is retained");
    }

    #[test]
    fn live_subscriptions_keep_principal_and_scope_separate() {
        let registry = LiveEventRegistry::new(4);
        let owner = Uuid::new_v4();
        let peer = Uuid::new_v4();
        let subscriber = Uuid::new_v4();
        registry.subscribe("private", [owner], subscriber).unwrap();
        registry.subscribe("lab", [owner], subscriber).unwrap();
        registry.publish("private", peer, serde_json::json!("peer"));
        registry.publish("private", owner, serde_json::json!("owner"));
        assert_eq!(
            registry
                .next("private", subscriber)
                .envelope
                .unwrap()
                .payload,
            "owner"
        );
        assert!(registry.next("private", subscriber).envelope.is_none());
        assert!(registry.next("lab", subscriber).envelope.is_none());
        registry.unsubscribe("private", subscriber);
        registry.unsubscribe("private", subscriber);
        assert!(!registry.next("private", subscriber).active);
        assert!(registry.next("lab", subscriber).active);
    }
}
