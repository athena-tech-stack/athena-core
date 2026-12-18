use athena_core_control::discovery_model::ExecutionBackend;
use athena_core_control::resources::{DockerGpuCapability, KubernetesAcceleratorProfile};
use athena_core_control::RunnerCapabilities;
use athena_proto::runtime::endpoint::v1::ResourceInventory;
use tonic::Status;

/// Decode the wire union, then delegate resource invariants to the core owner.
pub(super) fn validate_resource_inventory(
    backend: ExecutionBackend,
    resources: Option<&ResourceInventory>,
) -> Result<RunnerCapabilities, Status> {
    let resources = resources.ok_or_else(|| {
        Status::failed_precondition("every backend must advertise an explicit resource inventory")
    })?;
    let capabilities = match backend {
        ExecutionBackend::Process => {
            if resources.cpu_millis != 0
                || resources.memory_bytes != 0
                || !resources.gpus.is_empty()
                || !resources.accelerator_profiles.is_empty()
            {
                return Err(Status::failed_precondition(
                    "process execution cannot advertise isolated resources",
                ));
            }
            RunnerCapabilities::Process
        }
        ExecutionBackend::Docker => {
            if !resources.accelerator_profiles.is_empty() {
                return Err(Status::failed_precondition(
                    "Docker inventory cannot advertise Kubernetes accelerator profiles",
                ));
            }
            RunnerCapabilities::Docker {
                cpu_millicores: resources.cpu_millis,
                memory_bytes: resources.memory_bytes,
                gpus: resources
                    .gpus
                    .iter()
                    .map(|gpu| DockerGpuCapability {
                        id: gpu.device_id.clone(),
                        accelerator_class: gpu.accelerator_class.clone(),
                        memory_bytes: gpu.memory_bytes,
                    })
                    .collect(),
            }
        }
        ExecutionBackend::Kubernetes => {
            if resources.cpu_millis != 0
                || resources.memory_bytes != 0
                || !resources.gpus.is_empty()
            {
                return Err(Status::failed_precondition(
                    "Kubernetes inventory advertises accelerator profiles, not host capacity",
                ));
            }
            RunnerCapabilities::Kubernetes {
                accelerator_profiles: resources
                    .accelerator_profiles
                    .iter()
                    .map(|profile| KubernetesAcceleratorProfile {
                        name: profile.name.clone(),
                        accelerator_class: profile.accelerator_class.clone(),
                        gpu_memory_bytes: profile.gpu_memory_bytes,
                        default: profile.default,
                    })
                    .collect(),
            }
        }
    };
    capabilities
        .validate()
        .map_err(Status::failed_precondition)?;
    Ok(capabilities)
}

#[cfg(test)]
mod tests {
    use athena_proto::runtime::endpoint::v1::AcceleratorProfile;

    use super::*;

    fn profile(name: &str, accelerator_class: &str, default: bool) -> AcceleratorProfile {
        AcceleratorProfile {
            name: name.to_owned(),
            accelerator_class: accelerator_class.to_owned(),
            gpu_memory_bytes: 20 * 1024 * 1024 * 1024,
            default,
        }
    }

    #[test]
    fn wire_inventory_rejects_missing_and_cross_backend_fields() {
        for backend in [
            ExecutionBackend::Process,
            ExecutionBackend::Docker,
            ExecutionBackend::Kubernetes,
        ] {
            assert!(validate_resource_inventory(backend, None).is_err());
        }
        assert!(validate_resource_inventory(
            ExecutionBackend::Process,
            Some(&ResourceInventory::default())
        )
        .is_ok());
        for backend in [ExecutionBackend::Process, ExecutionBackend::Kubernetes] {
            assert!(validate_resource_inventory(
                backend,
                Some(&ResourceInventory {
                    cpu_millis: 1,
                    ..Default::default()
                })
            )
            .is_err());
        }
        assert!(validate_resource_inventory(
            ExecutionBackend::Docker,
            Some(&ResourceInventory {
                cpu_millis: 1,
                memory_bytes: 1,
                accelerator_profiles: vec![profile("l4", "nvidia-l4", true)],
                ..Default::default()
            })
        )
        .is_err());
        assert!(validate_resource_inventory(
            ExecutionBackend::Docker,
            Some(&ResourceInventory::default())
        )
        .is_err());
    }

    #[test]
    fn kubernetes_inventory_accepts_one_canonical_profile() {
        let inventory = ResourceInventory {
            accelerator_profiles: vec![profile("l4", "nvidia-l4", true)],
            ..ResourceInventory::default()
        };

        validate_resource_inventory(ExecutionBackend::Kubernetes, Some(&inventory))
            .expect("canonical Kubernetes inventory");
    }

    #[test]
    fn kubernetes_inventory_rejects_ambiguous_profiles() {
        let duplicate_class = ResourceInventory {
            accelerator_profiles: vec![
                profile("l4-primary", "nvidia-l4", false),
                profile("l4-secondary", "nvidia-l4", false),
            ],
            ..ResourceInventory::default()
        };
        assert!(
            validate_resource_inventory(ExecutionBackend::Kubernetes, Some(&duplicate_class))
                .is_err()
        );

        let multiple_defaults = ResourceInventory {
            accelerator_profiles: vec![
                profile("l4", "nvidia-l4", true),
                profile("a100", "nvidia-a100", true),
            ],
            ..ResourceInventory::default()
        };
        assert!(validate_resource_inventory(
            ExecutionBackend::Kubernetes,
            Some(&multiple_defaults)
        )
        .is_err());
    }
}
