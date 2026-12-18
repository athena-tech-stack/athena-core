//! One runner-owned schema. Helm renders this document; it does not interpret
//! accelerator placement or carry credentials and workload secret values.
use crate::runner_capabilities::{
    CapabilityError, KubernetesAcceleratorProfiles, RawAcceleratorProfile,
};
use athena_core_control::kubernetes::{
    KubernetesInstallationConfig, KubernetesPlacement, KubernetesWorkerConfiguration,
};
use serde::Deserialize;
use std::{collections::BTreeMap, path::Path};
use uuid::Uuid;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Configuration {
    version: u32,
    server_url: String,
    installation_id: Uuid,
    name: String,
    namespace: String,
    worker_limit: Option<u32>,
    #[serde(default)]
    accelerator_profiles: Vec<RawAcceleratorProfile>,
    #[serde(default)]
    workers: KubernetesWorkerConfiguration,
}

#[derive(Debug)]
pub(crate) struct KubernetesRunnerConfig {
    pub server_url: String,
    pub installation_id: Uuid,
    pub name: String,
    pub namespace: String,
    pub worker_limit: Option<u32>,
    pub profiles: KubernetesAcceleratorProfiles,
    workers: KubernetesWorkerConfiguration,
}

impl KubernetesRunnerConfig {
    pub fn load(path: &Path) -> Result<Self, CapabilityError> {
        let bytes = std::fs::read(path)
            .map_err(|error| CapabilityError::Configuration(error.to_string()))?;
        Self::parse(&bytes)
    }

    fn parse(bytes: &[u8]) -> Result<Self, CapabilityError> {
        let config: Configuration = serde_yaml::from_slice(bytes)
            .map_err(|error| CapabilityError::Configuration(error.to_string()))?;
        if config.version != 1
            || config.installation_id.is_nil()
            || config.name.trim().is_empty()
            || config.worker_limit == Some(0)
        {
            return Err(CapabilityError::Configuration("runner config requires version 1, a stable installation UUID, a name, and a positive worker_limit when supplied".into()));
        }
        let server = url::Url::parse(&config.server_url).map_err(|_| {
            CapabilityError::Configuration("server_url must be an HTTP(S) URL".into())
        })?;
        if !matches!(server.scheme(), "http" | "https")
            || server.host_str().is_none()
            || !server.username().is_empty()
            || server.password().is_some()
        {
            return Err(CapabilityError::Configuration(
                "server_url must be an HTTP(S) URL without credentials".into(),
            ));
        }
        let result = Self {
            server_url: config.server_url,
            installation_id: config.installation_id,
            name: config.name,
            namespace: config.namespace,
            worker_limit: config.worker_limit,
            profiles: KubernetesAcceleratorProfiles::from_config(config.accelerator_profiles)?,
            workers: config.workers,
        };
        // Validate references/placement before any enrollment or launch. Real
        // target identity is observed separately from the Kubernetes API.
        result.installation(
            "https://validation.invalid".into(),
            Uuid::new_v4().to_string(),
        )?;
        Ok(result)
    }

    pub fn installation(
        &self,
        cluster: String,
        namespace_uid: String,
    ) -> Result<KubernetesInstallationConfig, CapabilityError> {
        let accelerator_placements = self
            .profiles
            .profiles
            .iter()
            .map(|profile| {
                let tolerations = profile
                    .tolerations
                    .iter()
                    .cloned()
                    .map(serde_json::from_value)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|error| CapabilityError::Configuration(error.to_string()))?;
                Ok((
                    profile.name.clone(),
                    KubernetesPlacement {
                        resource_name: Some(profile.resource_name.clone()),
                        node_selector: profile.node_selector.clone(),
                        tolerations,
                    },
                ))
            })
            .collect::<Result<BTreeMap<_, _>, CapabilityError>>()?;
        let result = KubernetesInstallationConfig {
            cluster,
            namespace: self.namespace.clone(),
            namespace_uid,
            workers: self.workers.clone(),
            accelerator_placements,
        };
        result.validate().map_err(CapabilityError::Configuration)?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_worker_configuration_is_validated_and_old_top_level_fields_are_rejected() {
        let base = "version: 1\nserver_url: https://core.example\ninstallation_id: 00000000-0000-4000-8000-000000000001\nname: compute\nnamespace: workers\n";
        let valid = format!("{base}workers:\n  env:\n    - name: REGION\n      value: east\n  blockSecrets:\n    PASSWORD:\n      name: database\n      key: password\n      asEnv: DB_PASSWORD\n      mountPath: /etc/app/password\n  configFiles:\n    - name: application\n      key: settings\n      mountPath: /etc/app/settings\n  serviceAccountName: prod-worker\n  imagePullSecrets:\n    - regcred\n  nodeSelector:\n    workload: cpu-spot\n  tolerations:\n    - key: spot\n      operator: Exists\n      effect: NoSchedule\n");
        let config = KubernetesRunnerConfig::parse(valid.as_bytes()).unwrap();
        assert_eq!(config.workers.env.len(), 1);
        assert_eq!(config.workers.block_secrets.len(), 1);
        assert_eq!(config.workers.config_files.len(), 1);
        assert_eq!(
            config.workers.service_account_name.as_deref(),
            Some("prod-worker")
        );
        assert_eq!(config.workers.image_pull_secrets, vec!["regcred"]);
        assert_eq!(
            config
                .workers
                .node_selector
                .get("workload")
                .map(String::as_str),
            Some("cpu-spot")
        );
        assert_eq!(config.workers.tolerations.len(), 1);
        for old in ["blockSecrets: {}", "block_secrets: {}"] {
            assert!(KubernetesRunnerConfig::parse(format!("{base}{old}\n").as_bytes()).is_err());
        }
        assert!(KubernetesRunnerConfig::parse(
            valid
                .replace("name: REGION", "name: DB_PASSWORD")
                .as_bytes()
        )
        .is_err());
        assert!(KubernetesRunnerConfig::parse(
            valid
                .replace("/etc/app/settings", "/athena/workspace/settings")
                .as_bytes()
        )
        .is_err());
    }

    #[test]
    fn placement_changes_preserve_installation_identity() {
        let base = "version: 1\nserver_url: https://core.example\ninstallation_id: 00000000-0000-4000-8000-000000000001\nname: compute\nnamespace: workers\n";
        let cpu = KubernetesRunnerConfig::parse(base.as_bytes()).unwrap();
        assert!(cpu.profiles.profiles.is_empty());
        let gpu = KubernetesRunnerConfig::parse(format!("{base}accelerator_profiles:\n  - name: l4\n    accelerator_class: nvidia-l4\n    gpu_memory: 24Gi\n    resource_name: nvidia.com/gpu\n    node_selector:\n      cloud.google.com/gke-accelerator: nvidia-l4\n").as_bytes()).unwrap();
        assert_eq!(cpu.installation_id, gpu.installation_id);
        assert_eq!(
            gpu.profiles.profiles[0].gpu_memory_bytes,
            24 * 1024 * 1024 * 1024
        );
        assert!(KubernetesRunnerConfig::parse(
            format!("{base}capabilities_file: old.yaml\n").as_bytes()
        )
        .is_err());
    }
}
