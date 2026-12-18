use super::*;

pub(super) const WORKSPACE: &str = "/athena/workspace";

async fn ensure_image(
    owner: &ScannerCommandOwner,
    host: &str,
    image: &str,
    scanner: &ScannerConfig,
    deadline: tokio::time::Instant,
    cancellation: &CancellationToken,
) -> Result<(), ScannerRunError> {
    let ensure = async {
        let mut inspect = owner.supervisor.docker_command(host);
        inspect.args(["image", "inspect", "--format", "{{.Id}}"]);
        if let Some(spec) = &scanner.image_spec {
            inspect.args(["--platform", &spec.platform]);
        }
        let inspected = inspect.arg(image).output().await?;
        if inspected.status.success() {
            return Ok::<_, io::Error>(None);
        }
        let mut pull = owner.supervisor.docker_command(host);
        pull.arg("pull");
        if let Some(spec) = &scanner.image_spec {
            pull.args(["--platform", &spec.platform]);
        }
        let pulled = pull.arg(image).output().await?;
        Ok((!pulled.status.success())
            .then(|| String::from_utf8_lossy(&pulled.stderr).trim().to_owned()))
    };
    tokio::select! {
        _ = cancellation.cancelled() => Err(ScannerRunError::new(ScannerRunErrorCode::Cancelled, &scanner.language, "scanner startup was cancelled")),
        _ = tokio::time::sleep_until(deadline) => Err(ScannerRunError::new(ScannerRunErrorCode::StartupTimeout, &scanner.language,
            format!("scanner startup timed out after {}s while preparing image", scanner.startup_timeout.as_secs_f64()))),
        result = ensure => match result {
            Ok(None) => Ok(()),
            Ok(Some(detail)) => Err(ScannerRunError::new(ScannerRunErrorCode::EnvironmentUnavailable, &scanner.language, format!("could not pull scanner image '{image}': {detail}"))),
            Err(error) => Err(ScannerRunError::new(ScannerRunErrorCode::EnvironmentUnavailable, &scanner.language, format!("could not prepare scanner image '{image}': {error}"))),
        }
    }
}

/// The durable launch remains pending until physical cleanup is verified.
/// Dropping this handle never discards the journal obligation.
pub(super) struct ScannerContainer {
    supervisor: crate::lifecycle::ResourceSupervisor,
    intent: crate::journal::LaunchIntent,
}

impl ScannerContainer {
    pub(super) async fn prepare(
        owner: &ScannerCommandOwner,
        image: &str,
        scanner: &ScannerConfig,
        deadline: tokio::time::Instant,
        cancellation: &CancellationToken,
    ) -> Result<Self, ScannerRunError> {
        let failure = |error: crate::lifecycle::LifecycleError| {
            ScannerRunError::new(
                ScannerRunErrorCode::EnvironmentUnavailable,
                &scanner.language,
                error.to_string(),
            )
        };
        let host = tokio::select! {
            _ = cancellation.cancelled() => return Err(ScannerRunError::new(ScannerRunErrorCode::Cancelled, &scanner.language, "scanner startup was cancelled")),
            _ = tokio::time::sleep_until(deadline) => return Err(ScannerRunError::new(ScannerRunErrorCode::StartupTimeout, &scanner.language, "scanner startup timed out resolving Docker engine")),
            host = owner.supervisor.scanner_docker_host() => host.map_err(failure)?,
        };
        ensure_image(owner, &host, image, scanner, deadline, cancellation).await?;
        // This commit precedes the Docker CLI spawn; even an ambiguous launch is recoverable.
        let intent = owner
            .supervisor
            .begin_scanner_launch(&owner.command_id, owner.generation, host)
            .await
            .map_err(failure)?;
        Ok(Self {
            supervisor: owner.supervisor.clone(),
            intent,
        })
    }

    pub(super) fn command(
        &self,
        image: &str,
        scanner: &ScannerConfig,
        root: &Path,
        invocation: &ScannerInvocation,
    ) -> Command {
        let mut command = self.supervisor.docker_command(
            self.intent
                .docker_host
                .as_deref()
                .expect("journaled Docker engine"),
        );
        command.args([
            "run",
            "--rm",
            "--init",
            "--interactive",
            "--name",
            self.intent
                .resource_name
                .as_deref()
                .expect("journaled container name"),
            "--label",
            &format!("dev.athena/resource-id={}", self.intent.resource_id),
            "--volume",
            &format!("{}:{WORKSPACE}", root.display()),
            "--workdir",
            WORKSPACE,
            "--env",
            "PYTHONDONTWRITEBYTECODE=1",
            "--entrypoint",
            &invocation.command[0],
        ]);
        if let Some(spec) = &scanner.image_spec {
            command.args(["--platform", &spec.platform]);
        }
        command.arg(image).args(&invocation.command[1..]);
        command
    }

    pub(super) async fn cleanup(&self) -> Result<(), crate::lifecycle::LifecycleError> {
        self.supervisor
            .cleanup_pending_launch(&crate::journal::PendingLaunch {
                intent: self.intent.clone(),
                resource: None,
            })
            .await
    }
}
