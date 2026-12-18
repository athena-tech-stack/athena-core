use std::{io, path::PathBuf};

use super::{cleanup_docker, LifecycleError, ResourceSupervisor};
use crate::journal::{ManagedResourceIdentity, ManagedResourceKind, ResourceOwner};

impl ResourceSupervisor {
    pub(crate) fn docker_dispatch_root(
        &self,
        dispatch_id: &str,
    ) -> Result<PathBuf, LifecycleError> {
        uuid::Uuid::parse_str(dispatch_id).map_err(|error| {
            LifecycleError::StaleIdentity(format!("invalid dispatch ID: {error}"))
        })?;
        Ok(self
            .journal
            .state_dir()
            .join("attempts")
            .join(format!("dispatch-{dispatch_id}")))
    }

    // Both pending-launch recovery and registered-resource teardown use this
    // sequence. Their caller retires the journal only after it completes.
    pub(super) async fn cleanup_docker_execution(
        &self,
        host: &str,
        selector: &str,
        ownership_label: &str,
        owner: &ResourceOwner,
    ) -> Result<(), LifecycleError> {
        cleanup_docker(&self.docker_program, host, selector, ownership_label).await?;
        if let Some(attempt) = owner.attempt() {
            remove_attempt_directory(&self.docker_dispatch_root(&attempt.dispatch_id)?).await?;
        }
        Ok(())
    }

    /// Called only during fresh-process reconciliation, before admission opens.
    /// Outstanding Docker owners must be reaped before orphan files can be swept.
    pub(crate) async fn sweep_docker_attempt_workspaces(&self) -> Result<(), LifecycleError> {
        let recovered = self.journal.recover().await?;
        let pending = recovered.pending_launches.iter().any(|launch| {
            launch.intent.resource_kind == ManagedResourceKind::Docker
                && launch.intent.owner.attempt().is_some()
        });
        let running = recovered.resources.iter().any(|resource| {
            matches!(resource.identity, ManagedResourceIdentity::Docker { .. })
                && resource.owner.attempt().is_some()
        });
        if pending || running {
            return Err(LifecycleError::StaleIdentity(
                "Docker attempt cleanup is still outstanding; workspace sweep deferred".into(),
            ));
        }
        remove_attempt_directory(&self.journal.state_dir().join("attempts")).await
    }
}

async fn remove_attempt_directory(path: &std::path::Path) -> Result<(), LifecycleError> {
    match tokio::fs::remove_dir_all(path).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io::Error::new(
            error.kind(),
            format!(
                "could not remove Docker attempt workspace {}: {error}",
                path.display()
            ),
        )
        .into()),
    }
}

#[cfg(test)]
mod tests;
