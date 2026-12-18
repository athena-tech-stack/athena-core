use crate::discovery_model::ExecutionBackend;
use serde::{Deserialize, Serialize};

/// Backend-owned physical identity reported after creation. The enclosing
/// dispatch supplies the endpoint and generation; this is not execution start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BackendHandle {
    Process {
        pid: u32,
        process_start_id: String,
        process_group_id: i32,
    },
    DockerContainer {
        docker_host: String,
        container_id: String,
    },
    KubernetesJob {
        cluster: String,
        namespace: String,
        name: String,
        uid: String,
    },
}

impl BackendHandle {
    pub fn backend(&self) -> ExecutionBackend {
        match self {
            Self::Process { .. } => ExecutionBackend::Process,
            Self::DockerContainer { .. } => ExecutionBackend::Docker,
            Self::KubernetesJob { .. } => ExecutionBackend::Kubernetes,
        }
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        let nonempty = |value: &str| !value.is_empty() && value.trim() == value;
        let valid = match self {
            Self::Process {
                pid,
                process_start_id,
                process_group_id,
            } => *pid > 0 && *process_group_id > 0 && nonempty(process_start_id),
            Self::DockerContainer {
                docker_host,
                container_id,
            } => nonempty(docker_host) && nonempty(container_id),
            Self::KubernetesJob {
                cluster,
                namespace,
                name,
                uid,
            } => {
                let cluster =
                    url::Url::parse(cluster).map_err(|_| "resource cluster must be an API URL")?;
                matches!(cluster.scheme(), "http" | "https")
                    && cluster.host_str().is_some()
                    && cluster.username().is_empty()
                    && cluster.password().is_none()
                    && cluster.query().is_none()
                    && cluster.fragment().is_none()
                    && nonempty(namespace)
                    && nonempty(name)
                    && nonempty(uid)
            }
        };
        if valid {
            Ok(())
        } else {
            Err("resource identity is incomplete or invalid")
        }
    }
}
