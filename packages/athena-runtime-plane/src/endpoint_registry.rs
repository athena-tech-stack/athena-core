//! Process-local projection of generation-fenced Rust endpoint connections.
//!
//! Durable connection ownership remains in Postgres. This registry exists only
//! to answer low-latency UI/routing questions on one control-plane replica and
//! is refreshed from durable endpoint leases by the typed endpoint fabric.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fmt,
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::RuntimePlaneError;

/// Monotonic generation fencing one compute endpoint connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ComputeEndpointConnectionGeneration(u64);

impl ComputeEndpointConnectionGeneration {
    pub fn new(value: u64) -> Result<Self, &'static str> {
        if value == 0 {
            return Err("compute endpoint connection generation must be positive");
        }
        Ok(Self(value))
    }

    pub fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for ComputeEndpointConnectionGeneration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointRegistration {
    pub compute_endpoint_id: Uuid,
    pub lab_id: Uuid,
    pub connection_generation: ComputeEndpointConnectionGeneration,
    pub workspace_ids: BTreeSet<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointSnapshot {
    pub compute_endpoint_id: Uuid,
    pub lab_id: Uuid,
    pub connection_generation: ComputeEndpointConnectionGeneration,
    pub workspace_ids: BTreeSet<Uuid>,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy)]
struct EndpointObservation {
    connection_generation: ComputeEndpointConnectionGeneration,
    observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default)]
pub struct EndpointRegistry {
    connected_endpoints: HashSet<Uuid>,
    endpoint_labs: HashMap<Uuid, Uuid>,
    endpoint_observations: HashMap<Uuid, EndpointObservation>,
    endpoint_workspaces: HashMap<Uuid, BTreeSet<Uuid>>,
    workspace_endpoints: HashMap<Uuid, BTreeSet<Uuid>>,
}

impl EndpointRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(
        &mut self,
        registration: EndpointRegistration,
        observed_at: DateTime<Utc>,
    ) -> Result<Option<EndpointSnapshot>, RuntimePlaneError> {
        let endpoint_id = registration.compute_endpoint_id;
        let old = self.snapshot(endpoint_id);
        if self
            .endpoint_labs
            .get(&endpoint_id)
            .is_some_and(|lab_id| *lab_id != registration.lab_id)
        {
            return Err(RuntimePlaneError::EndpointIdentityConflict);
        }
        if let Some(current) = self.endpoint_observations.get(&endpoint_id) {
            if registration.connection_generation < current.connection_generation {
                return Err(RuntimePlaneError::StaleEndpointConnectionGeneration {
                    current: current.connection_generation.get(),
                    attempted: registration.connection_generation.get(),
                });
            }
            if registration.connection_generation == current.connection_generation
                && observed_at < current.observed_at
            {
                return Err(RuntimePlaneError::StaleEndpointObservation {
                    generation: registration.connection_generation.get(),
                });
            }
        }

        let old_bindings = self
            .endpoint_workspaces
            .get(&endpoint_id)
            .cloned()
            .unwrap_or_default();
        for workspace_id in old_bindings.difference(&registration.workspace_ids) {
            self.unbind_endpoint_from_workspace(endpoint_id, *workspace_id);
        }

        self.connected_endpoints.insert(endpoint_id);
        self.endpoint_labs.insert(endpoint_id, registration.lab_id);
        self.endpoint_observations.insert(
            endpoint_id,
            EndpointObservation {
                connection_generation: registration.connection_generation,
                observed_at,
            },
        );
        self.endpoint_workspaces
            .insert(endpoint_id, registration.workspace_ids.clone());

        for workspace_id in registration.workspace_ids {
            self.workspace_endpoints
                .entry(workspace_id)
                .or_default()
                .insert(endpoint_id);
        }
        Ok(old)
    }

    pub fn unregister(
        &mut self,
        compute_endpoint_id: Uuid,
        observed_at: DateTime<Utc>,
    ) -> Option<EndpointSnapshot> {
        let old = self.snapshot(compute_endpoint_id)?;
        self.connected_endpoints.remove(&compute_endpoint_id);
        self.endpoint_labs.remove(&compute_endpoint_id);
        self.endpoint_observations.insert(
            compute_endpoint_id,
            EndpointObservation {
                connection_generation: old.connection_generation,
                observed_at,
            },
        );
        let workspace_ids = self
            .endpoint_workspaces
            .remove(&compute_endpoint_id)
            .unwrap_or_default();
        for workspace_id in workspace_ids {
            self.unbind_endpoint_from_workspace(compute_endpoint_id, workspace_id);
        }
        Some(old)
    }

    pub fn unregister_connection(
        &mut self,
        compute_endpoint_id: Uuid,
        connection_generation: &ComputeEndpointConnectionGeneration,
        observed_at: DateTime<Utc>,
    ) -> Option<EndpointSnapshot> {
        (self.connection_generation(compute_endpoint_id) == Some(connection_generation))
            .then(|| self.unregister(compute_endpoint_id, observed_at))
            .flatten()
    }

    pub fn unregister_if_observed_before(
        &mut self,
        compute_endpoint_id: Uuid,
        cutoff: DateTime<Utc>,
    ) -> Option<EndpointSnapshot> {
        self.endpoint_observations
            .get(&compute_endpoint_id)
            .is_some_and(|observation| observation.observed_at < cutoff)
            .then(|| self.unregister(compute_endpoint_id, cutoff))
            .flatten()
    }

    pub fn connection_generation(
        &self,
        compute_endpoint_id: Uuid,
    ) -> Option<&ComputeEndpointConnectionGeneration> {
        if !self.connected_endpoints.contains(&compute_endpoint_id) {
            return None;
        }
        self.endpoint_observations
            .get(&compute_endpoint_id)
            .map(|observation| &observation.connection_generation)
    }

    pub fn workspace_ids(&self, compute_endpoint_id: Uuid) -> BTreeSet<Uuid> {
        self.endpoint_workspaces
            .get(&compute_endpoint_id)
            .cloned()
            .unwrap_or_default()
    }

    pub fn connected_compute_endpoints_for_workspace(&self, workspace_id: Uuid) -> Vec<Uuid> {
        self.workspace_endpoints
            .get(&workspace_id)
            .into_iter()
            .flat_map(|endpoint_ids| endpoint_ids.iter().copied())
            .collect()
    }

    pub fn connected_compute_endpoints_for_lab(&self, lab_id: Uuid) -> Vec<Uuid> {
        let mut endpoint_ids = self
            .connected_endpoints
            .iter()
            .copied()
            .filter(|endpoint_id| self.endpoint_labs.get(endpoint_id) == Some(&lab_id))
            .collect::<Vec<_>>();
        endpoint_ids.sort_unstable();
        endpoint_ids
    }

    pub fn connected_compute_endpoint_ids_all(&self) -> Vec<Uuid> {
        let mut endpoint_ids = self.connected_endpoints.iter().copied().collect::<Vec<_>>();
        endpoint_ids.sort_unstable();
        endpoint_ids
    }

    pub fn snapshot(&self, compute_endpoint_id: Uuid) -> Option<EndpointSnapshot> {
        if !self.connected_endpoints.contains(&compute_endpoint_id) {
            return None;
        }
        Some(EndpointSnapshot {
            compute_endpoint_id,
            lab_id: *self.endpoint_labs.get(&compute_endpoint_id)?,
            connection_generation: self
                .endpoint_observations
                .get(&compute_endpoint_id)?
                .connection_generation,
            workspace_ids: self.workspace_ids(compute_endpoint_id),
            observed_at: self
                .endpoint_observations
                .get(&compute_endpoint_id)?
                .observed_at,
        })
    }

    fn unbind_endpoint_from_workspace(&mut self, compute_endpoint_id: Uuid, workspace_id: Uuid) {
        if let Some(endpoint_ids) = self.workspace_endpoints.get_mut(&workspace_id) {
            endpoint_ids.remove(&compute_endpoint_id);
            if endpoint_ids.is_empty() {
                self.workspace_endpoints.remove(&workspace_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(value: u128) -> Uuid {
        Uuid::from_u128(value)
    }

    fn registration(generation: u64, lab_id: Uuid) -> EndpointRegistration {
        EndpointRegistration {
            compute_endpoint_id: id(1),
            lab_id,
            connection_generation: ComputeEndpointConnectionGeneration::new(generation).unwrap(),
            workspace_ids: BTreeSet::from([id(2)]),
        }
    }

    #[test]
    fn replacement_updates_generation_without_leaking_workspace_indexes() {
        let mut registry = EndpointRegistry::new();
        let now = Utc::now();
        registry.register(registration(1, id(3)), now).unwrap();
        let mut replacement = registration(2, id(3));
        replacement.workspace_ids = BTreeSet::from([id(4)]);
        registry.register(replacement, now).unwrap();

        assert!(registry
            .connected_compute_endpoints_for_workspace(id(2))
            .is_empty());
        assert_eq!(
            registry.connected_compute_endpoints_for_workspace(id(4)),
            vec![id(1)]
        );
        assert_eq!(
            registry.connection_generation(id(1)).copied(),
            Some(ComputeEndpointConnectionGeneration::new(2).unwrap())
        );
    }

    #[test]
    fn stale_generation_cannot_unregister_replacement() {
        let mut registry = EndpointRegistry::new();
        registry
            .register(registration(2, id(3)), Utc::now())
            .unwrap();
        let stale = ComputeEndpointConnectionGeneration::new(1).unwrap();

        assert!(registry
            .unregister_connection(id(1), &stale, Utc::now())
            .is_none());
        assert!(registry.snapshot(id(1)).is_some());
    }

    #[test]
    fn stale_registration_cannot_replace_generation_or_workspace_indexes() {
        let mut registry = EndpointRegistry::new();
        let first_observation = Utc::now();
        let mut current = registration(2, id(3));
        current.workspace_ids = BTreeSet::from([id(4)]);
        registry.register(current, first_observation).unwrap();

        let error = registry
            .register(registration(1, id(3)), first_observation)
            .unwrap_err();

        assert_eq!(
            error,
            RuntimePlaneError::StaleEndpointConnectionGeneration {
                current: 2,
                attempted: 1,
            }
        );
        assert!(registry
            .connected_compute_endpoints_for_workspace(id(2))
            .is_empty());
        assert_eq!(
            registry.connected_compute_endpoints_for_workspace(id(4)),
            vec![id(1)]
        );
        assert_eq!(
            registry.snapshot(id(1)).unwrap().connection_generation,
            ComputeEndpointConnectionGeneration::new(2).unwrap()
        );
    }

    #[test]
    fn old_projection_cannot_remove_a_newer_observation() {
        let mut registry = EndpointRegistry::new();
        let projection_started_at = Utc::now();
        let newer_observation = projection_started_at + chrono::Duration::milliseconds(1);
        registry
            .register(registration(1, id(3)), newer_observation)
            .unwrap();

        assert!(registry
            .unregister_if_observed_before(id(1), projection_started_at)
            .is_none());
        assert!(registry.snapshot(id(1)).is_some());
    }

    #[test]
    fn projection_can_remove_an_entry_it_observed_before_starting() {
        let mut registry = EndpointRegistry::new();
        let old_observation = Utc::now();
        let projection_started_at = old_observation + chrono::Duration::milliseconds(1);
        registry
            .register(registration(1, id(3)), old_observation)
            .unwrap();

        assert!(registry
            .unregister_if_observed_before(id(1), projection_started_at)
            .is_some());
        assert!(registry.snapshot(id(1)).is_none());
    }

    #[test]
    fn stale_same_generation_observation_cannot_resurrect_disconnect() {
        let mut registry = EndpointRegistry::new();
        let connected_at = Utc::now();
        let disconnected_at = connected_at + chrono::Duration::milliseconds(1);
        registry
            .register(registration(1, id(3)), connected_at)
            .unwrap();
        registry.unregister(id(1), disconnected_at).unwrap();

        assert_eq!(
            registry
                .register(registration(1, id(3)), connected_at)
                .unwrap_err(),
            RuntimePlaneError::StaleEndpointObservation { generation: 1 }
        );
        assert!(registry.snapshot(id(1)).is_none());
        assert!(registry.connection_generation(id(1)).is_none());

        let renewed_at = disconnected_at + chrono::Duration::milliseconds(1);
        registry
            .register(registration(1, id(3)), renewed_at)
            .unwrap();
        assert!(registry.snapshot(id(1)).is_some());
    }

    #[test]
    fn endpoint_identity_cannot_move_between_labs_in_memory() {
        let mut registry = EndpointRegistry::new();
        registry
            .register(registration(1, id(3)), Utc::now())
            .unwrap();

        assert_eq!(
            registry
                .register(registration(2, id(9)), Utc::now())
                .unwrap_err(),
            RuntimePlaneError::EndpointIdentityConflict
        );
    }
}
