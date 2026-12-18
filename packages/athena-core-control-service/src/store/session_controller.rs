//! Durable provenance for Session and Agent resources created by one exact
//! controller node.
//!
//! Controller provenance is not public identity and never replaces principal,
//! lab, Session, or Agent authorization. The pair intentionally survives Run
//! retention, so its Run ID is not a foreign key to the mutable Run row.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::StoreError;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionControllerProvenance {
    run_id: Uuid,
    node_id: String,
}

/// Private controller provenance retained only for a future lazy wake.
/// The wake action owns its Agent's approval policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunWakeTranscriptSeed {
    pub controller: Option<SessionControllerProvenance>,
}

impl SessionControllerProvenance {
    pub fn new(run_id: Uuid, node_id: impl Into<String>) -> Result<Self, StoreError> {
        let node_id = node_id.into();
        let node_id = node_id.trim();
        if node_id.is_empty() || node_id.chars().count() > 255 {
            return Err(StoreError::Validation(
                "controller node id must contain 1 to 255 characters".to_string(),
            ));
        }
        Ok(Self {
            run_id,
            node_id: node_id.to_string(),
        })
    }

    pub fn run_id(&self) -> Uuid {
        self.run_id
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub(crate) fn normalized(&self) -> Result<Self, StoreError> {
        Self::new(self.run_id, self.node_id.clone())
    }

    pub(crate) fn from_columns(
        run_id: Option<Uuid>,
        node_id: Option<String>,
    ) -> Result<Option<Self>, StoreError> {
        match (run_id, node_id) {
            (None, None) => Ok(None),
            (Some(run_id), Some(node_id)) => Self::new(run_id, node_id).map(Some),
            _ => Err(StoreError::Internal(
                "persisted controller provenance is incomplete".to_string(),
            )),
        }
    }
}
