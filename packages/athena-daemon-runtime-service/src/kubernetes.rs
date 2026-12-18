//! Kubernetes addressing belongs to the cleanup identity. Credentials are
//! loaded separately for each operation and never enter the endpoint journal.

use std::{io::Write, path::Path, process::Stdio, time::Duration};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::process::Command;

use crate::lifecycle::{LifecycleError, OWNERSHIP_LABEL};

/// Validate the named Job before accepting status or using it for cleanup.
/// UID may be discovered on first observation; later observations must pin it.
pub(crate) fn validate_job_identity<'a>(
    job: &'a Value,
    namespace: &str,
    name: &str,
    expected_uid: Option<&str>,
    resource_id: &str,
) -> Result<&'a str, LifecycleError> {
    if job["kind"] != "Job"
        || job["metadata"]["namespace"] != namespace
        || job["metadata"]["name"] != name
    {
        return Err(LifecycleError::StaleIdentity(
            "Kubernetes observation did not identify the requested Job".into(),
        ));
    }
    let uid = job["metadata"]["uid"]
        .as_str()
        .filter(|uid| !uid.is_empty())
        .ok_or_else(|| LifecycleError::StaleIdentity("Kubernetes Job omitted UID".into()))?;
    if expected_uid.is_some_and(|expected| expected != uid) {
        return Err(LifecycleError::StaleIdentity(format!(
            "Kubernetes job {namespace}/{name} UID changed"
        )));
    }
    if resource_id.is_empty()
        || job["metadata"]["labels"][OWNERSHIP_LABEL].as_str() != Some(resource_id)
    {
        return Err(LifecycleError::StaleIdentity(format!(
            "Kubernetes job {namespace}/{name} ownership label changed"
        )));
    }
    Ok(uid)
}

/// Resolved API authority and trust configuration, independent of a mutable
/// kubeconfig context/cluster name. CA bytes are public trust material.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct KubernetesTarget {
    pub server: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub certificate_authority_data: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_server_name: Option<String>,
    #[serde(default)]
    pub insecure_skip_tls_verify: bool,
}

impl KubernetesTarget {
    pub(crate) async fn namespace_uid(&self, namespace: &str) -> Result<String, LifecycleError> {
        let pinned = self.prepare(Path::new("kubectl")).await?;
        let output = tokio::time::timeout(
            Duration::from_secs(15),
            pinned
                .command(Path::new("kubectl"))
                .args([
                    "get",
                    "namespace",
                    namespace,
                    "-o",
                    "jsonpath={.metadata.uid}",
                    "--request-timeout=10s",
                ])
                .stdin(Stdio::null())
                .output(),
        )
        .await
        .map_err(|_| {
            LifecycleError::Command("Kubernetes namespace identity read timed out".into())
        })??;
        let uid = String::from_utf8(output.stdout).unwrap_or_default();
        if !output.status.success() || uuid::Uuid::parse_str(uid.trim()).is_err() {
            return Err(LifecycleError::Command(
                "Kubernetes namespace identity is unavailable".into(),
            ));
        }
        Ok(uid.trim().to_owned())
    }

    pub(crate) async fn resolve(program: &Path) -> Result<Self, LifecycleError> {
        let config = current_config(program).await?;
        let target: Self = serde_json::from_value(config["clusters"][0]["cluster"].clone())
            .map_err(|_| {
                LifecycleError::Command(
                    "Kubernetes configuration omitted its cluster authority".into(),
                )
            })?;
        target.validate()?;
        Ok(target)
    }

    pub(crate) fn validate(&self) -> Result<(), LifecycleError> {
        let server = url::Url::parse(&self.server).map_err(|_| {
            LifecycleError::StaleIdentity("Kubernetes target has an invalid server URL".into())
        })?;
        if !matches!(server.scheme(), "http" | "https")
            || server.host_str().is_none()
            || !server.username().is_empty()
            || server.password().is_some()
            || server.query().is_some()
            || server.fragment().is_some()
        {
            return Err(LifecycleError::StaleIdentity(
                "Kubernetes target must contain only an API authority and path".into(),
            ));
        }
        Ok(())
    }

    pub(crate) async fn prepare(
        &self,
        program: &Path,
    ) -> Result<PinnedKubernetesConfig, LifecycleError> {
        self.validate()?;
        let config = current_config(program).await?;
        // A different current context may supply renewed credentials, but can
        // never replace the retained resource's API address or trust settings.
        let user = config["users"]
            .as_array()
            .and_then(|users| users.first())
            .map(|user| user["user"].clone())
            .unwrap_or_else(|| json!({}));
        let mut cluster = serde_json::to_value(self).expect("Kubernetes target serialization");
        // Proxy authentication is transport configuration, never resource
        // identity. It stays in this private ephemeral credential file only.
        if let Some(proxy) = config["clusters"][0]["cluster"].get("proxy-url") {
            cluster["proxy-url"] = proxy.clone();
        }
        let pinned = json!({
            "apiVersion": "v1", "kind": "Config",
            "clusters": [{"name": "target", "cluster": cluster}],
            "users": [{"name": "credentials", "user": user}],
            "contexts": [{"name": "target", "context": {"cluster": "target", "user": "credentials"}}],
            "current-context": "target",
        });
        let mut file = tempfile::NamedTempFile::new()?;
        // NamedTempFile is created with 0600; no credentials are journaled.
        file.write_all(&serde_json::to_vec(&pinned).expect("pinned kubeconfig serialization"))?;
        Ok(PinnedKubernetesConfig(file))
    }
}

pub(crate) struct PinnedKubernetesConfig(tempfile::NamedTempFile);

impl PinnedKubernetesConfig {
    pub(crate) fn command(&self, program: &Path) -> Command {
        let mut command = Command::new(program);
        command
            .args(["--kubeconfig".as_ref(), self.0.path().as_os_str()])
            .env_clear()
            .envs(crate::process_environment::host_tool_environment())
            .env("KUBECONFIG", self.0.path())
            .kill_on_drop(true);
        command
    }

    pub(crate) fn arguments(&self, program: &Path, arguments: &[&str]) -> Vec<String> {
        [
            program.to_string_lossy().into_owned(),
            "--kubeconfig".to_owned(),
            self.0.path().to_string_lossy().into_owned(),
        ]
        .into_iter()
        .chain(arguments.iter().map(|arg| (*arg).to_owned()))
        .collect()
    }
}

async fn current_config(program: &Path) -> Result<Value, LifecycleError> {
    let output = tokio::time::timeout(
        Duration::from_secs(10),
        Command::new(program)
            .args([
                "config",
                "view",
                "--raw",
                "--flatten",
                "--minify",
                "-o",
                "json",
            ])
            .env_clear()
            .envs(crate::process_environment::host_tool_environment())
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .map_err(|_| {
        LifecycleError::Command("Kubernetes credential configuration timed out".into())
    })??;
    if !output.status.success() {
        // Raw configuration may contain secrets. Never include its output or
        // diagnostics in public errors, even when a credential helper fails.
        return Err(LifecycleError::Command(
            "Kubernetes credential configuration is unavailable".into(),
        ));
    }
    serde_json::from_slice(&output.stdout).map_err(|_| {
        LifecycleError::Command("Kubernetes credential configuration is invalid".into())
    })
}

#[cfg(test)]
mod identity_tests {
    use super::*;

    #[test]
    fn job_observation_requires_exact_address_owner_and_nonempty_uid() {
        let job = json!({
            "kind": "Job", "metadata": {
                "namespace": "compute", "name": "attempt", "uid": "job-uid",
                "labels": { OWNERSHIP_LABEL: "dispatch-a" },
            },
        });
        assert_eq!(
            validate_job_identity(&job, "compute", "attempt", None, "dispatch-a").unwrap(),
            "job-uid"
        );
        assert!(
            validate_job_identity(&job, "compute", "attempt", Some("job-uid"), "dispatch-a")
                .is_ok()
        );
        assert!(validate_job_identity(
            &job,
            "compute",
            "attempt",
            Some("replacement"),
            "dispatch-a"
        )
        .is_err());
        for (path, value) in [
            ("/kind", json!("Pod")),
            ("/metadata/namespace", json!("other")),
            ("/metadata/name", json!("other")),
            ("/metadata/uid", json!("")),
            ("/metadata/uid", Value::Null),
            ("/metadata/labels", json!({})),
            (
                "/metadata/labels",
                json!({OWNERSHIP_LABEL: "another-dispatch"}),
            ),
        ] {
            let mut invalid = job.clone();
            *invalid.pointer_mut(path).unwrap() = value;
            assert!(
                validate_job_identity(&invalid, "compute", "attempt", None, "dispatch-a").is_err(),
                "accepted {path}"
            );
        }
    }
}
