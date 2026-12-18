//! Runner-owned capability discovery and exact accelerator allocation.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    time::Duration,
};

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::process::Command;

#[derive(Debug, thiserror::Error)]
pub enum CapabilityError {
    #[error("runner capability command failed: {0}")]
    Command(String),
    #[error("runner capability configuration is invalid: {0}")]
    Configuration(String),
    #[error("allocated accelerator is unavailable: {0}")]
    DeviceUnavailable(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GpuDevice {
    pub device_id: String,
    pub accelerator_class: String,
    pub memory_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DockerCapabilities {
    pub cpu_millis: u64,
    pub memory_bytes: u64,
    pub gpus: Vec<GpuDevice>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DockerDiscovery {
    pub host: String,
    pub capabilities: DockerCapabilities,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KubernetesAcceleratorProfile {
    pub name: String,
    pub accelerator_class: String,
    pub gpu_memory_bytes: u64,
    pub resource_name: String,
    pub node_selector: BTreeMap<String, String>,
    pub tolerations: Vec<Value>,
    pub default: bool,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct KubernetesAcceleratorProfiles {
    pub profiles: Vec<KubernetesAcceleratorProfile>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawAcceleratorProfile {
    name: String,
    accelerator_class: String,
    gpu_memory: String,
    resource_name: String,
    #[serde(default)]
    node_selector: BTreeMap<String, String>,
    #[serde(default)]
    tolerations: Vec<Value>,
    #[serde(default)]
    default: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DockerAllocation {
    pub gpu_count: u32,
    pub device_ids: Vec<String>,
}

impl KubernetesAcceleratorProfiles {
    pub(crate) fn from_config(
        configured: Vec<RawAcceleratorProfile>,
    ) -> Result<Self, CapabilityError> {
        let mut names = BTreeSet::new();
        let mut classes = BTreeSet::new();
        let mut default_count = 0_u32;
        let mut profiles = Vec::with_capacity(configured.len());
        for raw in configured {
            let name = nonempty(raw.name, "accelerator profile name")?;
            let accelerator_class = athena_core_control::resources::normalize_accelerator_class(
                &nonempty(raw.accelerator_class, "accelerator class")?,
            )
            .map_err(CapabilityError::Configuration)?;
            if !names.insert(name.clone()) {
                return Err(CapabilityError::Configuration(
                    "accelerator profile names must be unique".to_owned(),
                ));
            }
            if !classes.insert(accelerator_class.clone()) {
                return Err(CapabilityError::Configuration(
                    "accelerator classes must be unique".to_owned(),
                ));
            }
            let resource_name = nonempty(raw.resource_name, "resource_name")?;
            if !resource_name.contains('/') {
                return Err(CapabilityError::Configuration(
                    "resource_name must be a Kubernetes extended resource".to_owned(),
                ));
            }
            if raw
                .node_selector
                .iter()
                .any(|(key, value)| key.trim().is_empty() || value.trim().is_empty())
                || raw.tolerations.iter().any(|value| !value.is_object())
            {
                return Err(CapabilityError::Configuration(
                    "node selectors and tolerations must be non-empty objects".to_owned(),
                ));
            }
            default_count += u32::from(raw.default);
            profiles.push(KubernetesAcceleratorProfile {
                name,
                accelerator_class,
                gpu_memory_bytes: athena_core_control::resources::parse_binary_quantity(
                    &raw.gpu_memory,
                )
                .map_err(CapabilityError::Configuration)?,
                resource_name,
                node_selector: raw.node_selector,
                tolerations: raw.tolerations,
                default: raw.default,
            });
        }
        if default_count > 1 {
            return Err(CapabilityError::Configuration(
                "at most one accelerator profile may be default".to_owned(),
            ));
        }
        Ok(Self { profiles })
    }
}

pub async fn discover_docker_capabilities() -> Result<DockerDiscovery, CapabilityError> {
    discover_docker_capabilities_with_programs(Path::new("docker"), Path::new("nvidia-smi")).await
}

pub(crate) async fn resolve_docker_host(docker_program: &Path) -> Result<String, CapabilityError> {
    let context = run_command(
        docker_program,
        &[
            "context",
            "inspect",
            "--format",
            "{{json .Endpoints.docker.Host}}",
        ],
        Duration::from_secs(10),
    )
    .await
    .map_err(|_| docker_locality_error())?;
    let host: String = serde_json::from_slice(&context).map_err(|_| docker_locality_error())?;
    local_docker_host(&host)
}

async fn discover_docker_capabilities_with_programs(
    docker_program: &Path,
    nvidia_smi_program: &Path,
) -> Result<DockerDiscovery, CapabilityError> {
    let host = resolve_docker_host(docker_program).await?;
    let info = run_command(
        docker_program,
        &["--host", &host, "info", "--format", "{{json .}}"],
        Duration::from_secs(10),
    )
    .await?;
    let info: Value = serde_json::from_slice(&info)
        .map_err(|error| CapabilityError::Configuration(error.to_string()))?;
    let cpu_millis = info
        .get("NCPU")
        .and_then(Value::as_u64)
        .and_then(|cpu| cpu.checked_mul(1000))
        .filter(|cpu| *cpu > 0)
        .ok_or_else(|| {
            CapabilityError::Configuration("Docker reported invalid CPU capacity".to_owned())
        })?;
    let memory_bytes = info
        .get("MemTotal")
        .and_then(Value::as_u64)
        .filter(|memory| *memory > 0)
        .ok_or_else(|| {
            CapabilityError::Configuration("Docker reported invalid memory capacity".to_owned())
        })?;
    let gpu_output = run_command(
        nvidia_smi_program,
        &[
            "--query-gpu=uuid,name,memory.total",
            "--format=csv,noheader,nounits",
        ],
        Duration::from_secs(10),
    )
    .await
    .unwrap_or_default();
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .trim(csv::Trim::All)
        .from_reader(gpu_output.as_slice());
    let mut gpus = Vec::new();
    let mut ids = BTreeSet::new();
    for row in reader.records() {
        let row = row.map_err(|error| CapabilityError::Configuration(error.to_string()))?;
        if row.len() != 3 {
            return Err(CapabilityError::Configuration(
                "nvidia-smi returned an invalid row".to_owned(),
            ));
        }
        let device_id = nonempty(row[0].to_owned(), "GPU UUID")?;
        if !ids.insert(device_id.clone()) {
            return Err(CapabilityError::Configuration(
                "nvidia-smi returned duplicate GPU UUIDs".to_owned(),
            ));
        }
        let name = nonempty(row[1].to_owned(), "GPU name")?;
        let memory_mib = row[2].parse::<u64>().map_err(|_| {
            CapabilityError::Configuration("nvidia-smi returned invalid GPU memory".to_owned())
        })?;
        let memory_bytes = memory_mib
            .checked_mul(1024 * 1024)
            .filter(|value| *value > 0)
            .ok_or_else(|| CapabilityError::Configuration("GPU memory overflowed".to_owned()))?;
        gpus.push(GpuDevice {
            device_id,
            accelerator_class: nvidia_accelerator_class(&name)?,
            memory_bytes,
        });
    }
    Ok(DockerDiscovery {
        host,
        capabilities: DockerCapabilities {
            cpu_millis,
            memory_bytes,
            gpus,
        },
    })
}

fn local_docker_host(value: &str) -> Result<String, CapabilityError> {
    let parsed = url::Url::parse(value).map_err(|_| docker_locality_error())?;
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(docker_locality_error());
    }
    let local = match parsed.scheme() {
        "unix" => {
            value.starts_with("unix://")
                && parsed.host().is_none()
                && parsed.port().is_none()
                && !parsed.path().is_empty()
                && parsed.path() != "/"
                && Path::new(parsed.path()).is_absolute()
        }
        "tcp" => {
            matches!(parsed.path(), "" | "/")
                && parsed.port().is_some()
                && parsed
                    .host_str()
                    .map(|host| host.trim_start_matches('[').trim_end_matches(']'))
                    .and_then(|host| host.parse::<std::net::IpAddr>().ok())
                    .is_some_and(|host| host.is_loopback())
        }
        _ => false,
    };
    if !local {
        return Err(docker_locality_error());
    }
    Ok(value.to_owned())
}

fn docker_locality_error() -> CapabilityError {
    CapabilityError::Configuration(
        "Docker runners require the current Docker CLI environment/context to resolve to a local Unix socket or loopback TCP endpoint"
            .to_owned(),
    )
}

pub async fn verify_docker_allocation(
    allocation: &DockerAllocation,
) -> Result<(), CapabilityError> {
    if allocation.gpu_count as usize != allocation.device_ids.len()
        || allocation.device_ids.iter().any(|id| id.trim().is_empty())
        || allocation.device_ids.iter().collect::<BTreeSet<_>>().len()
            != allocation.device_ids.len()
    {
        return Err(CapabilityError::Configuration(
            "Docker allocation does not carry one unique UUID per GPU".to_owned(),
        ));
    }
    if allocation.device_ids.is_empty() {
        return Ok(());
    }
    let inventory = run_command(
        Path::new("nvidia-smi"),
        &["--query-gpu=uuid", "--format=csv,noheader"],
        Duration::from_secs(10),
    )
    .await
    .map_err(|error| CapabilityError::DeviceUnavailable(error.to_string()))?;
    let inventory_text = String::from_utf8_lossy(&inventory);
    let inventory = inventory_text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<BTreeSet<_>>();
    let missing = allocation
        .device_ids
        .iter()
        .filter(|id| !inventory.contains(id.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        return Err(CapabilityError::DeviceUnavailable(missing.join(", ")));
    }
    Ok(())
}

async fn run_command(
    program: &Path,
    arguments: &[&str],
    timeout: Duration,
) -> Result<Vec<u8>, CapabilityError> {
    let mut command = Command::new(program);
    command
        .args(arguments)
        .env_clear()
        .envs(crate::process_environment::host_tool_environment());
    let output = tokio::time::timeout(timeout, command.output())
        .await
        .map_err(|_| CapabilityError::Command(format!("{} timed out", program.display())))?
        .map_err(|error| CapabilityError::Command(error.to_string()))?;
    if !output.status.success() {
        return Err(CapabilityError::Command(format!(
            "{} failed: {}",
            program.display(),
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(output.stdout)
}

fn nvidia_accelerator_class(name: &str) -> Result<String, CapabilityError> {
    let invalid = Regex::new(r"[^a-z0-9]+").expect("static normalization regex");
    let normalized = invalid
        .replace_all(&name.to_ascii_lowercase(), "-")
        .trim_matches('-')
        .to_owned();
    if normalized.is_empty() {
        return Err(CapabilityError::Configuration(
            "GPU name cannot form an accelerator class".to_owned(),
        ));
    }
    Ok(if normalized.starts_with("nvidia-") {
        normalized
    } else {
        format!("nvidia-{normalized}")
    })
}

fn nonempty(value: String, owner: &str) -> Result<String, CapabilityError> {
    let value = value.trim();
    if value.is_empty() {
        return Err(CapabilityError::Configuration(format!(
            "{owner} must be non-empty"
        )));
    }
    Ok(value.to_owned())
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn accepts_only_provably_local_docker_hosts() {
        for host in [
            "unix:///var/run/docker.sock",
            "unix:///Users/person/.docker/run/docker.sock",
            "unix:///run/user/501/docker.sock",
            "tcp://127.0.0.1:2375",
            "tcp://[::1]:2375",
        ] {
            assert_eq!(
                local_docker_host(host)
                    .unwrap_or_else(|error| panic!("expected local Docker host {host}: {error}")),
                host
            );
        }

        for host in [
            "tcp://127.0.0.1",
            "tcp://[::1]",
            "tcp://0.0.0.0:2375",
            "tcp://[::]:2375",
            "tcp://192.168.1.20:2375",
            "tcp://docker.internal:2375",
            "ssh://runner@example.com",
            "npipe:////./pipe/docker_engine",
            "http://127.0.0.1:2375",
            "https://docker.example.com",
            "unix://localhost/var/run/docker.sock",
            "unix:/var/run/docker.sock",
            "unix://relative.sock",
            "unix:///var/run/docker.sock?query=1",
            "unix:///var/run/docker.sock#fragment",
            "unix:///",
            "not a Docker host",
        ] {
            let error = local_docker_host(host).expect_err("nonlocal Docker host");
            assert!(matches!(error, CapabilityError::Configuration(_)));
            assert!(!error.to_string().contains(host));
        }
    }

    #[tokio::test]
    async fn discovery_pins_info_to_the_resolved_local_engine() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let docker = directory.path().join("docker");
        let nvidia_smi = directory.path().join("nvidia-smi");
        let calls = directory.path().join("docker.calls");
        let script = format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nif [ \"$1\" = context ]; then\n  printf '%s\\n' '\"tcp://127.0.0.1:2375\"'\nelif [ \"$1\" = --host ] && [ \"$2\" = tcp://127.0.0.1:2375 ] && [ \"$3\" = info ]; then\n  printf '%s\\n' '{{\"NCPU\":4,\"MemTotal\":8589934592}}'\nelse\n  exit 64\nfi\n",
            calls.display()
        );
        std::fs::write(&docker, script).expect("fake Docker CLI");
        std::fs::write(&nvidia_smi, "#!/bin/sh\nexit 0\n").expect("fake nvidia-smi");
        for program in [&docker, &nvidia_smi] {
            std::fs::set_permissions(program, std::fs::Permissions::from_mode(0o700))
                .expect("executable fake program");
        }

        let discovery = discover_docker_capabilities_with_programs(&docker, &nvidia_smi)
            .await
            .expect("Docker discovery");
        assert_eq!(discovery.host, "tcp://127.0.0.1:2375");
        assert_eq!(discovery.capabilities.cpu_millis, 4_000);
        assert_eq!(discovery.capabilities.memory_bytes, 8_589_934_592);
        assert_eq!(
            std::fs::read_to_string(calls).expect("Docker calls"),
            "context inspect --format {{json .Endpoints.docker.Host}}\n--host tcp://127.0.0.1:2375 info --format {{json .}}\n"
        );
    }

    #[tokio::test]
    async fn remote_context_is_rejected_before_capability_discovery() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let docker = directory.path().join("docker");
        let nvidia_smi = directory.path().join("nvidia-smi");
        let unexpected = directory.path().join("unexpected-call");
        let script = format!(
            "#!/bin/sh\nif [ \"$1\" = context ]; then\n  printf '%s\\n' '\"ssh://runner@example.com\"'\nelse\n  touch '{}'\n  exit 64\nfi\n",
            unexpected.display()
        );
        std::fs::write(&docker, script).expect("fake Docker CLI");
        std::fs::write(
            &nvidia_smi,
            format!("#!/bin/sh\ntouch '{}'\n", unexpected.display()),
        )
        .expect("fake nvidia-smi");
        for program in [&docker, &nvidia_smi] {
            std::fs::set_permissions(program, std::fs::Permissions::from_mode(0o700))
                .expect("executable fake program");
        }

        let error = discover_docker_capabilities_with_programs(&docker, &nvidia_smi)
            .await
            .expect_err("remote context rejection");
        assert!(matches!(error, CapabilityError::Configuration(_)));
        assert!(!error.to_string().contains("ssh://"));
        assert!(!unexpected.exists());
    }
}
