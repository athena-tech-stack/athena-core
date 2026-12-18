//! Backend-neutral resource request parsing and first-party runner matching.
//!
//! This module deliberately owns a closed `process`/`docker`/`kubernetes`
//! switch. Docker has an Athena-owned inventory lease; Kubernetes has a
//! profile-eligibility check and retains final node/device scheduling.

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeSet;

use crate::discovery_model::ExecutionBackend;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceRequest {
    pub cpu_millicores: Option<u64>,
    pub memory_bytes: Option<u64>,
    pub shared_memory_bytes: Option<u64>,
    pub ephemeral_storage_bytes: Option<u64>,
    pub gpu: u32,
    pub gpu_memory_bytes: Option<u64>,
    pub accelerator_class: Option<String>,
}

/// Validate source-level resource declarations without translating the
/// discovery domain through a JSON object. Lowering to scheduler units remains
/// owned by this module and uses the same quantity parsers as attempt matching.
pub fn validate_authored_resource_request(
    cpu: Option<&str>,
    memory: Option<&str>,
    shared_memory: Option<&str>,
    ephemeral_storage: Option<&str>,
    gpu: u32,
    gpu_memory: Option<&str>,
    accelerator_class: Option<&str>,
) -> Result<(), String> {
    if let Some(cpu) = cpu {
        parse_cpu_millicores(cpu)?;
    }
    if let Some(memory) = memory {
        parse_binary_bytes(memory).map_err(|_| {
            "resources.memory must be a positive binary-memory quantity".to_string()
        })?;
    }
    if let Some(shared_memory) = shared_memory {
        parse_binary_bytes(shared_memory).map_err(|_| {
            "resources.shared_memory must be a positive binary-memory quantity".to_string()
        })?;
    }
    if let Some(ephemeral_storage) = ephemeral_storage {
        parse_binary_bytes(ephemeral_storage).map_err(|_| {
            "resources.ephemeral_storage must be a positive binary-memory quantity".to_string()
        })?;
    }
    if let Some(gpu_memory) = gpu_memory {
        parse_binary_bytes(gpu_memory).map_err(|_| {
            "resources.gpu_memory must be a positive binary-memory quantity".to_string()
        })?;
    }
    if let Some(accelerator_class) = accelerator_class {
        normalize_class(accelerator_class)?;
    }
    if gpu == 0 && (gpu_memory.is_some() || accelerator_class.is_some()) {
        return Err(
            "resources.gpu_memory and resources.accelerator_class require resources.gpu > 0"
                .to_string(),
        );
    }
    if gpu_memory.is_some() && accelerator_class.is_none() {
        return Err("resources.gpu_memory requires resources.accelerator_class".to_string());
    }
    Ok(())
}

/// Lower an already admitted source-level resource declaration into the
/// scheduler request without routing the typed discovery model through JSON.
pub fn resource_request_from_authored(
    cpu: Option<&str>,
    memory: Option<&str>,
    shared_memory: Option<&str>,
    ephemeral_storage: Option<&str>,
    gpu: u32,
    gpu_memory: Option<&str>,
    accelerator_class: Option<&str>,
) -> Result<ResourceRequest, String> {
    validate_authored_resource_request(
        cpu,
        memory,
        shared_memory,
        ephemeral_storage,
        gpu,
        gpu_memory,
        accelerator_class,
    )?;
    Ok(ResourceRequest {
        cpu_millicores: cpu.map(parse_cpu_millicores).transpose()?,
        memory_bytes: memory.map(parse_binary_bytes).transpose().map_err(|_| {
            "resources.memory must be a positive binary-memory quantity".to_string()
        })?,
        shared_memory_bytes: shared_memory
            .map(parse_binary_bytes)
            .transpose()
            .map_err(|_| {
                "resources.shared_memory must be a positive binary-memory quantity".to_string()
            })?,
        ephemeral_storage_bytes: ephemeral_storage
            .map(parse_binary_bytes)
            .transpose()
            .map_err(|_| {
                "resources.ephemeral_storage must be a positive binary-memory quantity".to_string()
            })?,
        gpu,
        gpu_memory_bytes: gpu_memory
            .map(parse_binary_bytes)
            .transpose()
            .map_err(|_| {
                "resources.gpu_memory must be a positive binary-memory quantity".to_string()
            })?,
        accelerator_class: accelerator_class.map(normalize_class).transpose()?,
    })
}

impl ResourceRequest {
    pub fn is_empty(&self) -> bool {
        self.cpu_millicores.is_none()
            && self.memory_bytes.is_none()
            && self.shared_memory_bytes.is_none()
            && self.ephemeral_storage_bytes.is_none()
            && self.gpu == 0
            && self.gpu_memory_bytes.is_none()
            && self.accelerator_class.is_none()
    }
}

/// Durable scheduler-owned resource lease selected atomically with dispatch.
/// JSON exists only as its persistence projection; consumers use this type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceAllocation {
    version: u8,
    backend: ExecutionBackend,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cpu_millicores: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    memory_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    shared_memory_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ephemeral_storage_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "is_zero")]
    gpu: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    docker_gpu_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kubernetes_profile: Option<String>,
}

fn is_zero(value: &u32) -> bool {
    *value == 0
}

impl ResourceAllocation {
    pub fn from_value(value: Value) -> Result<Self, String> {
        let allocation: Self = serde_json::from_value(value)
            .map_err(|error| format!("invalid resource allocation: {error}"))?;
        allocation.validate()?;
        Ok(allocation)
    }

    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).expect("ResourceAllocation is JSON-serializable")
    }

    pub fn backend(&self) -> ExecutionBackend {
        self.backend
    }

    pub fn cpu_millicores(&self) -> Option<u64> {
        self.cpu_millicores
    }

    pub fn memory_bytes(&self) -> Option<u64> {
        self.memory_bytes
    }

    pub fn shared_memory_bytes(&self) -> Option<u64> {
        self.shared_memory_bytes
    }

    pub fn ephemeral_storage_bytes(&self) -> Option<u64> {
        self.ephemeral_storage_bytes
    }

    pub fn gpu(&self) -> u32 {
        self.gpu
    }

    pub fn docker_gpu_ids(&self) -> &[String] {
        &self.docker_gpu_ids
    }

    pub fn kubernetes_profile(&self) -> Option<&str> {
        self.kubernetes_profile.as_deref()
    }

    fn validate(&self) -> Result<(), String> {
        if self.version != 1 {
            return Err("resource allocation.version must be 1".to_owned());
        }
        match self.backend {
            ExecutionBackend::Process => {
                return Err("process resource allocations must be absent".to_owned());
            }
            ExecutionBackend::Docker => {
                if self.kubernetes_profile.is_some() {
                    return Err(
                        "docker resource allocation cannot select a Kubernetes profile".to_owned(),
                    );
                }
                if self.docker_gpu_ids.len() != self.gpu as usize {
                    return Err(
                        "docker resource allocation must name every allocated GPU".to_owned()
                    );
                }
            }
            ExecutionBackend::Kubernetes => {
                if !self.docker_gpu_ids.is_empty() {
                    return Err(
                        "Kubernetes resource allocation cannot select Docker GPU IDs".to_owned(),
                    );
                }
                if (self.gpu > 0) != self.kubernetes_profile.is_some() {
                    return Err(
                        "Kubernetes GPU allocation must select one accelerator profile".to_owned(),
                    );
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DockerGpuCapability {
    pub id: String,
    pub accelerator_class: String,
    pub memory_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KubernetesAcceleratorProfile {
    pub name: String,
    pub accelerator_class: String,
    pub gpu_memory_bytes: u64,
    pub default: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunnerCapabilities {
    Docker {
        cpu_millicores: u64,
        memory_bytes: u64,
        gpus: Vec<DockerGpuCapability>,
    },
    Kubernetes {
        accelerator_profiles: Vec<KubernetesAcceleratorProfile>,
    },
    Process,
}

impl RunnerCapabilities {
    pub fn backend(&self) -> ExecutionBackend {
        match self {
            Self::Docker { .. } => ExecutionBackend::Docker,
            Self::Kubernetes { .. } => ExecutionBackend::Kubernetes,
            Self::Process => ExecutionBackend::Process,
        }
    }

    /// Validate backend resource facts independently of their wire representation.
    /// Identifiers retain their exact spelling; admission must never rebind a device
    /// or profile by normalizing its identity.
    pub fn validate(&self) -> Result<(), String> {
        match self {
            Self::Process => Ok(()),
            Self::Docker {
                cpu_millicores,
                memory_bytes,
                gpus,
            } => {
                if *cpu_millicores == 0 || *memory_bytes == 0 {
                    return Err(
                        "Docker inventory requires positive CPU and memory capacity".to_owned()
                    );
                }
                let mut ids = BTreeSet::new();
                for gpu in gpus {
                    if gpu.id.trim().is_empty()
                        || gpu.memory_bytes == 0
                        || !valid_accelerator_class(&gpu.accelerator_class)
                        || !ids.insert(gpu.id.as_str())
                    {
                        return Err("Docker GPUs require unique IDs, positive memory, and normalized classes".to_owned());
                    }
                }
                Ok(())
            }
            Self::Kubernetes {
                accelerator_profiles,
            } => {
                let mut names = BTreeSet::new();
                let mut classes = BTreeSet::new();
                let mut defaults = 0;
                for profile in accelerator_profiles {
                    if profile.name.trim().is_empty()
                        || !valid_accelerator_class(&profile.accelerator_class)
                        || profile.gpu_memory_bytes == 0
                        || !names.insert(profile.name.as_str())
                        || !classes.insert(profile.accelerator_class.as_str())
                    {
                        return Err("Kubernetes profiles require unique names/classes and positive GPU memory".to_owned());
                    }
                    defaults += usize::from(profile.default);
                }
                if defaults > 1 {
                    return Err(
                        "Kubernetes inventory may have at most one default accelerator profile"
                            .to_owned(),
                    );
                }
                Ok(())
            }
        }
    }

    /// Return the canonical versioned capability document advertised by an
    /// endpoint. This is the public projection of the validated matcher input;
    /// persistence remains an implementation detail.
    pub fn to_advertised_value(&self) -> Value {
        match self {
            Self::Docker {
                cpu_millicores,
                memory_bytes,
                gpus,
            } => serde_json::json!({
                "version": 1,
                "kind": "docker",
                "cpu_millicores": cpu_millicores,
                "memory_bytes": memory_bytes,
                "gpus": gpus,
            }),
            Self::Kubernetes {
                accelerator_profiles,
            } => serde_json::json!({
                "version": 1,
                "kind": "kubernetes",
                "accelerator_profiles": accelerator_profiles,
            }),
            Self::Process => serde_json::json!({
                "version": 1,
                "kind": "process",
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ResourceMatchDecision {
    Matched {
        resource_allocation: Option<ResourceAllocation>,
    },
    Ineligible {
        reason: String,
    },
}

pub fn resource_request_from_environment(environment: &Value) -> Result<ResourceRequest, String> {
    let resources = environment
        .as_object()
        .and_then(|environment| environment.get("resources"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let cpu_millicores = optional_quantity(&resources, "cpu", parse_cpu_millicores)?;
    let memory_bytes = optional_quantity(&resources, "memory", parse_binary_bytes)?;
    let shared_memory_bytes = optional_quantity(&resources, "shared_memory", parse_binary_bytes)?;
    let ephemeral_storage_bytes =
        optional_quantity(&resources, "ephemeral_storage", parse_binary_bytes)?;
    let gpu = match resources.get("gpu") {
        None | Some(Value::Null) => 0,
        Some(Value::Number(number)) => number
            .as_u64()
            .and_then(|value| u32::try_from(value).ok())
            .ok_or_else(|| "resources.gpu must be an unsigned 32-bit integer".to_owned())?,
        Some(_) => return Err("resources.gpu must be an unsigned 32-bit integer".to_owned()),
    };
    let gpu_memory_bytes = optional_quantity(&resources, "gpu_memory", parse_binary_bytes)?;
    let accelerator_class = optional_class(&resources, "accelerator_class")?;
    if gpu == 0 && (gpu_memory_bytes.is_some() || accelerator_class.is_some()) {
        return Err(
            "resources.gpu_memory and resources.accelerator_class require resources.gpu > 0"
                .to_owned(),
        );
    }
    if gpu_memory_bytes.is_some() && accelerator_class.is_none() {
        return Err("resources.gpu_memory requires resources.accelerator_class".to_owned());
    }
    Ok(ResourceRequest {
        cpu_millicores,
        memory_bytes,
        shared_memory_bytes,
        ephemeral_storage_bytes,
        gpu,
        gpu_memory_bytes,
        accelerator_class,
    })
}

pub fn match_attempt_resources(
    request: &ResourceRequest,
    backend: ExecutionBackend,
    capabilities: &RunnerCapabilities,
    active_allocations: &[Option<ResourceAllocation>],
) -> ResourceMatchDecision {
    match backend {
        ExecutionBackend::Process => ResourceMatchDecision::Matched {
            resource_allocation: None,
        },
        ExecutionBackend::Docker => {
            match_docker_resources(request, capabilities, active_allocations)
        }
        ExecutionBackend::Kubernetes => match_kubernetes_resources(request, capabilities),
    }
}

fn match_docker_resources(
    request: &ResourceRequest,
    capabilities: &RunnerCapabilities,
    active_allocations: &[Option<ResourceAllocation>],
) -> ResourceMatchDecision {
    let RunnerCapabilities::Docker {
        cpu_millicores,
        memory_bytes,
        gpus,
    } = capabilities
    else {
        return ineligible("docker_capabilities_unavailable");
    };
    if request.ephemeral_storage_bytes.is_some() {
        return ineligible("docker_ephemeral_storage_unsupported");
    }
    // An active resource-free Docker attempt has no allocation record. Until
    // it leaves the runner, a resource-bearing claim cannot safely share that
    // host because its CPU and memory use are intentionally unbounded.
    if !request.is_empty() && active_allocations.iter().any(Option::is_none) {
        return ineligible("docker_active_allocation_unknown");
    }
    let active_cpu = active_allocations
        .iter()
        .flatten()
        .filter_map(ResourceAllocation::cpu_millicores)
        .sum::<u64>();
    let active_memory = active_allocations
        .iter()
        .flatten()
        .filter_map(ResourceAllocation::memory_bytes)
        .sum::<u64>();
    if request
        .cpu_millicores
        .is_some_and(|required| required > cpu_millicores.saturating_sub(active_cpu))
    {
        return ineligible("docker_cpu_capacity_exhausted");
    }
    if request
        .memory_bytes
        .is_some_and(|required| required > memory_bytes.saturating_sub(active_memory))
    {
        return ineligible("docker_memory_capacity_exhausted");
    }
    let in_use = active_allocations
        .iter()
        .flatten()
        .flat_map(|allocation| allocation.docker_gpu_ids())
        .map(ToOwned::to_owned)
        .collect::<BTreeSet<_>>();
    let mut candidates = gpus
        .iter()
        .filter(|gpu| !in_use.contains(&gpu.id))
        .filter(|gpu| {
            request
                .accelerator_class
                .as_deref()
                .is_none_or(|class| gpu.accelerator_class == class)
        })
        .filter(|gpu| {
            request
                .gpu_memory_bytes
                .is_none_or(|memory| gpu.memory_bytes >= memory)
        })
        .map(|gpu| gpu.id.clone())
        .collect::<Vec<_>>();
    candidates.sort();
    if candidates.len() < request.gpu as usize {
        return ineligible("docker_gpu_capacity_exhausted");
    }
    candidates.truncate(request.gpu as usize);
    ResourceMatchDecision::Matched {
        resource_allocation: allocation(
            ExecutionBackend::Docker,
            request,
            (!candidates.is_empty()).then_some(candidates),
            None,
        ),
    }
}

fn match_kubernetes_resources(
    request: &ResourceRequest,
    capabilities: &RunnerCapabilities,
) -> ResourceMatchDecision {
    let RunnerCapabilities::Kubernetes {
        accelerator_profiles,
    } = capabilities
    else {
        return ineligible("kubernetes_capabilities_unavailable");
    };
    if request.gpu == 0 {
        return ResourceMatchDecision::Matched {
            resource_allocation: allocation(ExecutionBackend::Kubernetes, request, None, None),
        };
    }
    let profile = if let Some(class) = request.accelerator_class.as_deref() {
        accelerator_profiles
            .iter()
            .find(|profile| profile.accelerator_class == class)
    } else {
        accelerator_profiles.iter().find(|profile| profile.default)
    };
    let Some(profile) = profile else {
        return ineligible("kubernetes_accelerator_profile_unsupported");
    };
    if request
        .gpu_memory_bytes
        .is_some_and(|required| required > profile.gpu_memory_bytes)
    {
        return ineligible("kubernetes_gpu_memory_unsupported");
    }
    ResourceMatchDecision::Matched {
        resource_allocation: allocation(
            ExecutionBackend::Kubernetes,
            request,
            None,
            Some(profile.name.clone()),
        ),
    }
}

fn allocation(
    backend: ExecutionBackend,
    request: &ResourceRequest,
    docker_gpu_ids: Option<Vec<String>>,
    kubernetes_profile: Option<String>,
) -> Option<ResourceAllocation> {
    if request.is_empty() && kubernetes_profile.is_none() {
        return None;
    }
    Some(ResourceAllocation {
        version: 1,
        backend,
        cpu_millicores: request.cpu_millicores,
        memory_bytes: request.memory_bytes,
        shared_memory_bytes: request.shared_memory_bytes,
        ephemeral_storage_bytes: request.ephemeral_storage_bytes,
        gpu: request.gpu,
        docker_gpu_ids: docker_gpu_ids.unwrap_or_default(),
        kubernetes_profile,
    })
}

fn optional_quantity(
    object: &Map<String, Value>,
    field: &str,
    parse: fn(&str) -> Result<u64, String>,
) -> Result<Option<u64>, String> {
    match object.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => parse(value).map(Some),
        Some(_) => Err(format!("resources.{field} must be a string or null")),
    }
}

fn optional_class(object: &Map<String, Value>, field: &str) -> Result<Option<String>, String> {
    match object.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => normalize_class(value).map(Some),
        Some(_) => Err(format!("resources.{field} must be a string or null")),
    }
}

pub fn normalize_accelerator_class(value: &str) -> Result<String, String> {
    normalize_class(value)
}

pub fn parse_binary_quantity(value: &str) -> Result<u64, String> {
    parse_binary_bytes(value)
}

fn valid_accelerator_class(value: &str) -> bool {
    !value.is_empty()
        && value.split('-').all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        })
}

fn normalize_class(value: &str) -> Result<String, String> {
    let value = value.trim();
    if !valid_accelerator_class(value) {
        return Err("accelerator class must be a lower-case slug".to_owned());
    }
    Ok(value.to_owned())
}

fn parse_cpu_millicores(value: &str) -> Result<u64, String> {
    let value = value.trim();
    if let Some(millicores) = value.strip_suffix('m') {
        let result = millicores
            .parse::<u64>()
            .ok()
            .filter(|value| *value > 0)
            .ok_or_else(|| "resources.cpu must be a positive CPU quantity".to_owned())?;
        return Ok(result);
    }
    let pattern = Regex::new(r"^(0|[1-9][0-9]*)(?:\.([0-9]{1,3}))?$").expect("valid CPU pattern");
    let captures = pattern
        .captures(value)
        .ok_or_else(|| "resources.cpu must be a positive CPU quantity".to_owned())?;
    let whole = captures
        .get(1)
        .expect("whole CPU capture")
        .as_str()
        .parse::<u64>()
        .map_err(|_| "resources.cpu is too large".to_owned())?;
    let fraction = captures.get(2).map(|value| value.as_str()).unwrap_or("");
    let fraction = if fraction.is_empty() {
        0
    } else {
        format!("{fraction:0<3}")
            .parse::<u64>()
            .map_err(|_| "resources.cpu is invalid".to_owned())?
    };
    whole
        .checked_mul(1000)
        .and_then(|value| value.checked_add(fraction))
        .filter(|value| *value > 0)
        .ok_or_else(|| "resources.cpu must be a positive CPU quantity".to_owned())
}

fn parse_binary_bytes(value: &str) -> Result<u64, String> {
    let value = value.trim();
    let pattern = Regex::new(r"^([1-9][0-9]*)(Ki|Mi|Gi|Ti|Pi)$").expect("valid memory pattern");
    let captures = pattern
        .captures(value)
        .ok_or_else(|| "resource memory must use a positive Ki/Mi/Gi/Ti/Pi quantity".to_owned())?;
    let amount = captures
        .get(1)
        .expect("amount capture")
        .as_str()
        .parse::<u64>()
        .map_err(|_| "resource memory is too large".to_owned())?;
    let exponent = match captures.get(2).expect("unit capture").as_str() {
        "Ki" => 1,
        "Mi" => 2,
        "Gi" => 3,
        "Ti" => 4,
        "Pi" => 5,
        _ => unreachable!(),
    };
    amount
        .checked_mul(1024_u64.pow(exponent))
        .ok_or_else(|| "resource memory is too large".to_owned())
}

fn ineligible(reason: impl Into<String>) -> ResourceMatchDecision {
    ResourceMatchDecision::Ineligible {
        reason: reason.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn persisted_allocation(value: Value) -> ResourceAllocation {
        ResourceAllocation::from_value(value).expect("canonical resource allocation")
    }

    fn docker_capabilities() -> RunnerCapabilities {
        RunnerCapabilities::Docker {
            cpu_millicores: 4000,
            memory_bytes: 8 * 1024 * 1024 * 1024,
            gpus: ["GPU-b", "GPU-a"]
                .into_iter()
                .map(|id| DockerGpuCapability {
                    id: id.to_owned(),
                    accelerator_class: "nvidia-l4".to_owned(),
                    memory_bytes: 24 * 1024 * 1024 * 1024,
                })
                .collect(),
        }
    }

    fn kubernetes_capabilities() -> RunnerCapabilities {
        RunnerCapabilities::Kubernetes {
            accelerator_profiles: vec![KubernetesAcceleratorProfile {
                name: "l4".to_owned(),
                accelerator_class: "nvidia-l4".to_owned(),
                gpu_memory_bytes: 20 * 1024 * 1024 * 1024,
                default: true,
            }],
        }
    }

    #[test]
    fn typed_capabilities_reject_invalid_capacity_and_gpu_identity() {
        docker_capabilities().validate().unwrap();
        RunnerCapabilities::Process.validate().unwrap();
        for case in 0..7 {
            let mut capabilities = docker_capabilities();
            let RunnerCapabilities::Docker {
                cpu_millicores,
                memory_bytes,
                gpus,
            } = &mut capabilities
            else {
                unreachable!()
            };
            match case {
                0 => *cpu_millicores = 0,
                1 => *memory_bytes = 0,
                2 => gpus[0].memory_bytes = 0,
                3 => gpus[0].id = " ".to_owned(),
                4 => gpus[1].id = gpus[0].id.clone(),
                5 => gpus[0].accelerator_class = "NVIDIA-l4".to_owned(),
                6 => gpus[0].accelerator_class = " nvidia-l4 ".to_owned(),
                _ => unreachable!(),
            }
            assert!(capabilities.validate().is_err(), "case {case}");
        }
    }

    #[test]
    fn typed_profiles_reject_ambiguous_or_invalid_inventory() {
        kubernetes_capabilities().validate().unwrap();
        RunnerCapabilities::Kubernetes {
            accelerator_profiles: vec![],
        }
        .validate()
        .unwrap();
        for case in 0..6 {
            let mut capabilities = kubernetes_capabilities();
            let RunnerCapabilities::Kubernetes {
                accelerator_profiles: profiles,
            } = &mut capabilities
            else {
                unreachable!()
            };
            let mut second = profiles[0].clone();
            second.name = "a100".to_owned();
            second.accelerator_class = "nvidia-a100".to_owned();
            second.default = false;
            match case {
                0 => profiles[0].name = " ".to_owned(),
                1 => profiles[0].gpu_memory_bytes = 0,
                2 => profiles[0].accelerator_class = "nvidia--l4".to_owned(),
                3 => second.name = profiles[0].name.clone(),
                4 => second.accelerator_class = profiles[0].accelerator_class.clone(),
                5 => second.default = true,
                _ => unreachable!(),
            }
            profiles.push(second);
            assert!(capabilities.validate().is_err(), "case {case}");
        }
    }

    #[test]
    fn validation_preserves_exact_identifiers_and_persistence_shape() {
        let capabilities = RunnerCapabilities::Docker {
            cpu_millicores: 1,
            memory_bytes: 1,
            gpus: vec![DockerGpuCapability {
                id: " GPU-a ".to_owned(),
                accelerator_class: "nvidia-l4".to_owned(),
                memory_bytes: 1,
            }],
        };
        capabilities.validate().unwrap();
        let persisted = serde_json::to_value(&capabilities).unwrap();
        assert_eq!(
            persisted,
            json!({"Docker": {"cpu_millicores": 1, "memory_bytes": 1,
            "gpus": [{"id": " GPU-a ", "accelerator_class": "nvidia-l4", "memory_bytes": 1}]}})
        );
        assert_eq!(
            serde_json::from_value::<RunnerCapabilities>(persisted).unwrap(),
            capabilities
        );
    }

    #[test]
    fn advertised_capabilities_preserve_the_public_contract() {
        assert_eq!(
            docker_capabilities().to_advertised_value(),
            json!({
                "version": 1, "kind": "docker", "cpu_millicores": 4000,
                "memory_bytes": 8 * 1024 * 1024 * 1024_u64,
                "gpus": [
                    {"id": "GPU-b", "accelerator_class": "nvidia-l4", "memory_bytes": 24 * 1024 * 1024 * 1024_u64},
                    {"id": "GPU-a", "accelerator_class": "nvidia-l4", "memory_bytes": 24 * 1024 * 1024 * 1024_u64}
                ]
            })
        );
        assert_eq!(
            kubernetes_capabilities().to_advertised_value(),
            json!({
                "version": 1, "kind": "kubernetes", "accelerator_profiles": [{
                    "name": "l4", "accelerator_class": "nvidia-l4",
                    "gpu_memory_bytes": 20 * 1024 * 1024 * 1024_u64, "default": true
                }]
            })
        );
        assert_eq!(
            RunnerCapabilities::Process.to_advertised_value(),
            json!({"version": 1, "kind": "process"})
        );
    }

    #[test]
    fn resource_allocation_has_one_versioned_backend_contract() {
        let value = json!({
            "version": 1,
            "backend": "docker",
            "cpu_millicores": 1_000,
            "gpu": 1,
            "docker_gpu_ids": ["GPU-a"]
        });
        let allocation = ResourceAllocation::from_value(value.clone()).expect("allocation");
        assert_eq!(allocation.to_value(), value);

        for invalid in [
            json!({"version": 2, "backend": "docker"}),
            json!({
                "version": 1,
                "backend": "docker",
                "gpu": 1,
                "docker_gpu_ids": []
            }),
            json!({
                "version": 1,
                "backend": "kubernetes",
                "docker_gpu_ids": ["GPU-a"]
            }),
            json!({"version": 1, "backend": "docker", "legacy_gpu": "GPU-a"}),
        ] {
            assert!(ResourceAllocation::from_value(invalid).is_err());
        }
    }

    #[test]
    fn parses_portable_resources_and_rejects_ambiguous_gpu_memory() {
        let request = resource_request_from_environment(&json!({
            "resources": {
                "cpu": "0.5",
                "memory": "4Gi",
                "shared_memory": "8Gi",
                "ephemeral_storage": "16Gi",
                "gpu": 2,
                "gpu_memory": "16Gi",
                "accelerator_class": "nvidia-l4"
            }
        }))
        .unwrap();
        assert_eq!(request.cpu_millicores, Some(500));
        assert_eq!(request.memory_bytes, Some(4 * 1024 * 1024 * 1024));
        assert_eq!(request.shared_memory_bytes, Some(8 * 1024 * 1024 * 1024));
        assert_eq!(
            request.ephemeral_storage_bytes,
            Some(16 * 1024 * 1024 * 1024)
        );
        assert_eq!(request.gpu_memory_bytes, Some(16 * 1024 * 1024 * 1024));
        assert!(resource_request_from_environment(&json!({
            "resources": {"gpu": 1, "gpu_memory": "16Gi"}
        }))
        .is_err());
    }

    #[test]
    fn shared_memory_is_independent_from_the_memory_reservation() {
        let standalone = resource_request_from_environment(&json!({
            "resources": {"shared_memory": "8Gi"}
        }))
        .unwrap();
        assert_eq!(standalone.memory_bytes, None);
        assert_eq!(standalone.shared_memory_bytes, Some(8 * 1024 * 1024 * 1024));

        let larger_than_memory = resource_request_from_environment(&json!({
            "resources": {"memory": "4Gi", "shared_memory": "8Gi"}
        }))
        .unwrap();
        assert_eq!(
            larger_than_memory.memory_bytes,
            Some(4 * 1024 * 1024 * 1024)
        );
        assert_eq!(
            larger_than_memory.shared_memory_bytes,
            Some(8 * 1024 * 1024 * 1024)
        );
    }

    #[test]
    fn docker_matches_shared_memory_but_not_ephemeral_storage() {
        let shared_memory = resource_request_from_environment(&json!({
            "resources": {"shared_memory": "8Gi"}
        }))
        .unwrap();
        assert_eq!(
            match_attempt_resources(
                &shared_memory,
                ExecutionBackend::Docker,
                &docker_capabilities(),
                &[]
            ),
            ResourceMatchDecision::Matched {
                resource_allocation: Some(persisted_allocation(json!({
                    "version": 1,
                    "backend": "docker",
                    "shared_memory_bytes": 8 * 1024 * 1024 * 1024_u64,
                })))
            }
        );

        let ephemeral_storage = resource_request_from_environment(&json!({
            "resources": {"ephemeral_storage": "16Gi"}
        }))
        .unwrap();
        assert_eq!(
            match_attempt_resources(
                &ephemeral_storage,
                ExecutionBackend::Docker,
                &docker_capabilities(),
                &[],
            ),
            ineligible("docker_ephemeral_storage_unsupported")
        );
    }

    #[test]
    fn docker_selects_distinct_sorted_gpu_ids_and_reserves_capacity() {
        let request = resource_request_from_environment(&json!({
            "resources": {"gpu": 1, "gpu_memory": "16Gi", "accelerator_class": "nvidia-l4"}
        }))
        .unwrap();
        let matched = match_attempt_resources(
            &request,
            ExecutionBackend::Docker,
            &docker_capabilities(),
            &[],
        );
        assert_eq!(
            matched,
            ResourceMatchDecision::Matched {
                resource_allocation: Some(persisted_allocation(json!({
                    "version": 1,
                    "backend": "docker",
                    "gpu": 1,
                    "docker_gpu_ids": ["GPU-a"]
                })))
            }
        );
        let unavailable = match_attempt_resources(
            &request,
            ExecutionBackend::Docker,
            &docker_capabilities(),
            &[Some(persisted_allocation(json!({
                "version": 1,
                "backend": "docker",
                "gpu": 2,
                "docker_gpu_ids": ["GPU-a", "GPU-b"]
            })))],
        );
        assert_eq!(unavailable, ineligible("docker_gpu_capacity_exhausted"));
    }

    #[test]
    fn docker_accounts_for_cpu_memory_and_unknown_active_allocations() {
        let request = resource_request_from_environment(&json!({
            "resources": {"cpu": "1500m", "memory": "4Gi"}
        }))
        .unwrap();
        let active = Some(persisted_allocation(json!({
            "version": 1,
            "backend": "docker",
            "cpu_millicores": 3000,
            "memory_bytes": 4 * 1024 * 1024 * 1024_u64
        })));
        assert_eq!(
            match_attempt_resources(
                &request,
                ExecutionBackend::Docker,
                &docker_capabilities(),
                &[active]
            ),
            ineligible("docker_cpu_capacity_exhausted")
        );
        assert_eq!(
            match_attempt_resources(
                &request,
                ExecutionBackend::Docker,
                &docker_capabilities(),
                &[None]
            ),
            ineligible("docker_active_allocation_unknown")
        );

        // Resource-free work is deliberately not reservation-managed. Its
        // author owns any isolation requirements, so it remains eligible
        // alongside allocated Docker work.
        let resource_free = ResourceRequest::default();
        assert!(matches!(
            match_attempt_resources(
                &resource_free,
                ExecutionBackend::Docker,
                &docker_capabilities(),
                &[Some(persisted_allocation(json!({
                    "version": 1,
                    "backend": "docker",
                    "cpu_millicores": 3000
                })))],
            ),
            ResourceMatchDecision::Matched {
                resource_allocation: None
            }
        ));
    }

    #[test]
    fn docker_shared_memory_does_not_consume_reservable_ram() {
        let full_memory_envelope = resource_request_from_environment(&json!({
            "resources": {"memory": "8Gi"}
        }))
        .unwrap();
        let active_shared_memory = Some(persisted_allocation(json!({
            "version": 1,
            "backend": "docker",
            "shared_memory_bytes": 32 * 1024 * 1024 * 1024_u64
        })));

        assert_eq!(
            match_attempt_resources(
                &full_memory_envelope,
                ExecutionBackend::Docker,
                &docker_capabilities(),
                &[active_shared_memory],
            ),
            ResourceMatchDecision::Matched {
                resource_allocation: Some(persisted_allocation(json!({
                    "version": 1,
                    "backend": "docker",
                    "memory_bytes": 8 * 1024 * 1024 * 1024_u64,
                })))
            }
        );
    }

    #[test]
    fn kubernetes_matches_profiles_without_claiming_cluster_capacity() {
        let capabilities = kubernetes_capabilities();
        let request = resource_request_from_environment(&json!({
            "resources": {
                "cpu": "1500m",
                "memory": "4Gi",
                "shared_memory": "32Gi",
                "ephemeral_storage": "64Gi",
                "gpu": 4,
                "gpu_memory": "16Gi",
                "accelerator_class": "nvidia-l4"
            }
        }))
        .unwrap();
        assert_eq!(
            match_attempt_resources(&request, ExecutionBackend::Kubernetes, &capabilities, &[]),
            ResourceMatchDecision::Matched {
                resource_allocation: Some(persisted_allocation(json!({
                    "version": 1,
                    "backend": "kubernetes",
                    "cpu_millicores": 1_500,
                    "memory_bytes": 4 * 1024 * 1024 * 1024_u64,
                    "shared_memory_bytes": 32 * 1024 * 1024 * 1024_u64,
                    "ephemeral_storage_bytes": 64 * 1024 * 1024 * 1024_u64,
                    "gpu": 4,
                    "kubernetes_profile": "l4",
                })))
            }
        );
    }

    #[test]
    fn kubernetes_rejects_unsupported_class_and_gpu_memory() {
        let capabilities = kubernetes_capabilities();

        let unsupported_class = resource_request_from_environment(&json!({
            "resources": {
                "gpu": 1,
                "gpu_memory": "16Gi",
                "accelerator_class": "nvidia-a100"
            }
        }))
        .unwrap();
        assert_eq!(
            match_attempt_resources(
                &unsupported_class,
                ExecutionBackend::Kubernetes,
                &capabilities,
                &[],
            ),
            ineligible("kubernetes_accelerator_profile_unsupported")
        );

        let unsupported_memory = resource_request_from_environment(&json!({
            "resources": {
                "gpu": 1,
                "gpu_memory": "24Gi",
                "accelerator_class": "nvidia-l4"
            }
        }))
        .unwrap();
        assert_eq!(
            match_attempt_resources(
                &unsupported_memory,
                ExecutionBackend::Kubernetes,
                &capabilities,
                &[],
            ),
            ineligible("kubernetes_gpu_memory_unsupported")
        );
    }

    #[test]
    fn kubernetes_requires_a_default_for_untyped_gpu_requests() {
        let request = resource_request_from_environment(&json!({"resources": {"gpu": 1}})).unwrap();
        let capabilities = RunnerCapabilities::Kubernetes {
            accelerator_profiles: vec![],
        };
        assert_eq!(
            match_attempt_resources(&request, ExecutionBackend::Kubernetes, &capabilities, &[]),
            ineligible("kubernetes_accelerator_profile_unsupported")
        );
    }

    #[test]
    fn process_accepts_resource_bearing_work_without_an_allocation() {
        let request =
            resource_request_from_environment(&json!({"resources": {"cpu": "500m"}})).unwrap();
        assert_eq!(
            match_attempt_resources(
                &request,
                ExecutionBackend::Process,
                &RunnerCapabilities::Process,
                &[]
            ),
            ResourceMatchDecision::Matched {
                resource_allocation: None
            }
        );
    }
}
