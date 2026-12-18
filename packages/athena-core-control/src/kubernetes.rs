//! Installation configuration and immutable Kubernetes dispatch targets.
//!
//! Secret values never enter this model. The installation chooses a source;
//! each dispatch captures only the references requested by its block.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

mod workers;
pub use workers::*;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct KubernetesToleration {
    #[serde(default)]
    pub key: String,
    #[serde(default = "equal_operator")]
    pub operator: String,
    #[serde(default)]
    pub value: String,
    #[serde(default)]
    pub effect: String,
    pub toleration_seconds: Option<i64>,
}

fn equal_operator() -> String {
    "Equal".into()
}

/// Physical placement captured at dispatch, independent of subsequent settings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KubernetesPlacement {
    pub resource_name: Option<String>,
    #[serde(default)]
    pub node_selector: BTreeMap<String, String>,
    #[serde(default)]
    pub tolerations: Vec<KubernetesToleration>,
}

impl KubernetesPlacement {
    pub fn validate(&self) -> Result<(), String> {
        if self
            .resource_name
            .as_ref()
            .is_some_and(|name| !name.contains('/') || name.trim() != name)
        {
            return Err("accelerator resource_name must be a Kubernetes extended resource".into());
        }
        if self
            .node_selector
            .iter()
            .any(|(key, value)| key.trim().is_empty() || value.trim().is_empty())
        {
            return Err("node selectors must have nonempty keys and values".into());
        }
        for toleration in &self.tolerations {
            if !matches!(toleration.operator.as_str(), "Equal" | "Exists")
                || !matches!(
                    toleration.effect.as_str(),
                    "" | "NoSchedule" | "PreferNoSchedule" | "NoExecute"
                )
                || (toleration.key.is_empty() && toleration.operator != "Exists")
                || (toleration.operator == "Exists" && !toleration.value.is_empty())
                || toleration
                    .toleration_seconds
                    .is_some_and(|seconds| seconds < 0 || toleration.effect != "NoExecute")
            {
                return Err("invalid Kubernetes toleration".into());
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KubernetesInstallationConfig {
    /// API server URL and observed namespace UID pin one cluster/namespace.
    pub cluster: String,
    pub namespace: String,
    pub namespace_uid: String,
    #[serde(default)]
    pub workers: KubernetesWorkerConfiguration,
    #[serde(default)]
    pub accelerator_placements: BTreeMap<String, KubernetesPlacement>,
}

impl KubernetesInstallationConfig {
    pub fn validate(&self) -> Result<(), String> {
        let url = url::Url::parse(&self.cluster)
            .map_err(|_| "Kubernetes cluster must be an API server URL".to_string())?;
        if !matches!(url.scheme(), "https" | "http")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err("Kubernetes cluster must be an API server URL without credentials".into());
        }
        if !dns_label(&self.namespace) {
            return Err("Kubernetes namespace must be a DNS label".into());
        }
        if uuid::Uuid::parse_str(&self.namespace_uid).is_err() {
            return Err("Kubernetes namespace_uid must be the observed namespace UUID".into());
        }
        for placement in self.accelerator_placements.values() {
            placement.validate()?;
            if placement.resource_name.is_none() {
                return Err("accelerator placement requires resource_name".into());
            }
        }
        self.workers.validate()
    }
}

pub fn dispatch_job_name(dispatch_id: &str) -> String {
    format!(
        "athena-{}",
        dispatch_id.replace('-', "").to_ascii_lowercase()
    )
}

/// One collision-free environment namespace for injected block secrets.
/// The worker receives this name through the task handoff, not a second naming rule.
pub fn block_secret_environment_name(name: &str) -> String {
    use sha2::{Digest, Sha256};
    format!("ATHENA_BLOCK_SECRET_{:x}", Sha256::digest(name.as_bytes()))
}

fn dns_label(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 63
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value.as_bytes()[value.len() - 1].is_ascii_alphanumeric()
        && value
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
}
