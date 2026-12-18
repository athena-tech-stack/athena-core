//! Kubernetes worker configuration. Persist sources and delivery locations, never
//! resolved Secret or ConfigMap contents. The same schema is used at enrollment
//! and after filtering it to the secrets declared by a dispatched block.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::{dns_label, KubernetesPlacement, KubernetesToleration};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KubernetesKeyReference {
    pub name: String,
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct KubernetesEnvironmentSource {
    pub config_map_key_ref: KubernetesKeyReference,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct KubernetesEnvironmentVariable {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_from: Option<KubernetesEnvironmentSource>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct KubernetesBlockSecret {
    pub name: String,
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount_path: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KubernetesSecretDelivery {
    Environment(String),
    File(String),
}

impl KubernetesBlockSecret {
    /// The worker handoff points at the same native source as the Pod template.
    /// File-only delivery does not copy the mounted value into an environment.
    pub fn context_delivery(&self, logical_name: &str) -> KubernetesSecretDelivery {
        if let Some(name) = &self.as_env {
            KubernetesSecretDelivery::Environment(name.clone())
        } else if let Some(path) = &self.mount_path {
            KubernetesSecretDelivery::File(path.clone())
        } else {
            KubernetesSecretDelivery::Environment(super::block_secret_environment_name(
                logical_name,
            ))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct KubernetesConfigFile {
    pub name: String,
    pub key: String,
    pub mount_path: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct KubernetesWorkerConfiguration {
    #[serde(default)]
    pub env: Vec<KubernetesEnvironmentVariable>,
    #[serde(default)]
    pub block_secrets: BTreeMap<String, KubernetesBlockSecret>,
    #[serde(default)]
    pub config_files: Vec<KubernetesConfigFile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_account_name: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub image_pull_secrets: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub node_selector: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tolerations: Vec<KubernetesToleration>,
}

impl KubernetesWorkerConfiguration {
    pub fn validate(&self) -> Result<(), String> {
        if let Some(service_account) = &self.service_account_name {
            if !is_dns_subdomain(service_account) {
                return Err("worker serviceAccountName must be a valid Kubernetes name".into());
            }
        }
        let mut pull_secrets = BTreeSet::new();
        for secret in &self.image_pull_secrets {
            if !is_dns_subdomain(secret) {
                return Err("worker imagePullSecrets must contain valid Kubernetes names".into());
            }
            if !pull_secrets.insert(secret.as_str()) {
                return Err(format!("duplicate worker imagePullSecret {secret}"));
            }
        }
        self.default_placement().validate()?;
        let mut environment = BTreeSet::new();
        for item in &self.env {
            validate_environment_name(&item.name)?;
            if !environment.insert(item.name.as_str()) {
                return Err(format!(
                    "duplicate worker environment destination {}",
                    item.name
                ));
            }
            match (&item.value, &item.value_from) {
                (Some(value), None) if !value.contains('\0') => {}
                (None, Some(source)) => {
                    validate_reference(
                        &source.config_map_key_ref.name,
                        &source.config_map_key_ref.key,
                    )?;
                }
                _ => {
                    return Err(format!(
                        "worker environment {} requires exactly one value or ConfigMap source",
                        item.name
                    ))
                }
            }
        }
        let mut paths = Vec::new();
        for (logical_name, secret) in &self.block_secrets {
            if logical_name.is_empty() || logical_name.chars().any(char::is_control) {
                return Err(
                    "block secret names must be nonempty and contain no control characters".into(),
                );
            }
            validate_reference(&secret.name, &secret.key)?;
            if let Some(name) = &secret.as_env {
                validate_environment_name(name)?;
                if !environment.insert(name) {
                    return Err(format!("conflicting secret environment destination {name}"));
                }
            }
            if let Some(path) = &secret.mount_path {
                validate_mount_path(path)?;
                paths.push(path.as_str());
            }
        }
        for file in &self.config_files {
            validate_reference(&file.name, &file.key)?;
            validate_mount_path(&file.mount_path)?;
            paths.push(file.mount_path.as_str());
        }
        for (index, path) in paths.iter().enumerate() {
            for other in &paths[..index] {
                if overlaps(path, other) {
                    return Err(format!(
                        "conflicting worker file destinations {path} and {other}"
                    ));
                }
            }
        }
        Ok(())
    }

    /// Default placement for worker Jobs that do not select a GPU profile.
    pub fn default_placement(&self) -> KubernetesPlacement {
        KubernetesPlacement {
            resource_name: None,
            node_selector: self.node_selector.clone(),
            tolerations: self.tolerations.clone(),
        }
    }

    /// Configuration selection, not secret resolution. Ordinary defaults remain
    /// separate from the immutable authored environment in the dispatch payload.
    /// Placement is snapshotted separately on `kubernetes_dispatches.placement`.
    pub fn for_dispatch(&self, declared_secrets: &[String]) -> Self {
        Self {
            env: self.env.clone(),
            block_secrets: self
                .block_secrets
                .iter()
                .filter(|(name, _)| declared_secrets.contains(name))
                .map(|(name, source)| (name.clone(), source.clone()))
                .collect(),
            config_files: self.config_files.clone(),
            service_account_name: self.service_account_name.clone(),
            image_pull_secrets: self.image_pull_secrets.clone(),
            node_selector: BTreeMap::new(),
            tolerations: Vec::new(),
        }
    }

    /// Authored values may override ordinary defaults, but never credentials or
    /// runtime-owned variables. Validate before any Job creation.
    pub fn validate_authored_environment<'a>(
        &self,
        names: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), String> {
        self.validate()?;
        for name in names {
            validate_environment_name(name)?;
            if self
                .block_secrets
                .values()
                .any(|secret| secret.as_env.as_deref() == Some(name))
            {
                return Err(format!(
                    "authored environment conflicts with secret destination {name}"
                ));
            }
        }
        Ok(())
    }
}

fn is_dns_subdomain(name: &str) -> bool {
    !name.is_empty() && name.len() <= 253 && name.split('.').all(dns_label)
}

fn validate_reference(name: &str, key: &str) -> Result<(), String> {
    if !is_dns_subdomain(name)
        || key.is_empty()
        || key.len() > 253
        || !key
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
    {
        return Err("invalid Kubernetes Secret or ConfigMap name/key reference".into());
    }
    Ok(())
}

pub fn validate_environment_name(name: &str) -> Result<(), String> {
    if name.is_empty()
        || name.starts_with("ATHENA_")
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
        || name.as_bytes()[0].is_ascii_digit()
    {
        return Err(format!(
            "worker environment destination {name:?} is invalid or reserved"
        ));
    }
    Ok(())
}

fn overlaps(left: &str, right: &str) -> bool {
    left == right
        || left
            .strip_prefix(right)
            .is_some_and(|suffix| suffix.starts_with('/'))
        || right
            .strip_prefix(left)
            .is_some_and(|suffix| suffix.starts_with('/'))
}

fn validate_mount_path(path: &str) -> Result<(), String> {
    if !path.starts_with('/')
        || path == "/"
        || path.chars().any(char::is_control)
        || path[1..]
            .split('/')
            .any(|part| matches!(part, "" | "." | ".."))
        || [
            "/athena",
            "/etc/athena",
            "/home/athena",
            "/tmp",
            "/proc",
            "/sys",
            "/dev",
            "/run",
            "/var/run",
            "/bin",
            "/sbin",
            "/usr",
            "/lib",
            "/lib64",
            "/etc/ld.so.preload",
        ]
        .iter()
        .any(|reserved| overlaps(path, reserved))
    {
        return Err(format!(
            "worker mount destination {path:?} is invalid or overlaps a runtime path"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
