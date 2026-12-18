use super::*;
use crate::discovery::{DiscoveryConfig, PreparedScanner};

impl EndpointCommandHandler {
    pub(super) async fn inspect_discovery(
        &self,
        command: athena_proto::runtime::endpoint::v1::InspectDiscoveryCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let fence = require_fence(command.materialization)?;
        let workspace_lock = self.workspace_lock(&fence.workspace_id)?;
        let _guard = workspace_lock.lock().await;
        let (materialization, _) = self.materialization(&fence, cancellation).await?;
        let staged = if let Some(commit_sha) = &command.commit_sha {
            validate_commit_id(commit_sha)?;
            Some(
                exact_revision::stage_exact_revision(
                    &materialization.path,
                    commit_sha,
                    cancellation,
                )
                .await?,
            )
        } else {
            None
        };
        let root = staged
            .as_ref()
            .map_or(materialization.path.as_path(), |staged| {
                staged.scan_root.as_path()
            });
        let config = load_discovery_config(root, &SupportedLanguageRegistry::default())
            .map_err(|error| discovery_error(error.into(), &[root]))?;
        let timeout = config
            .execution_timeout()
            .map_err(|error| discovery_error(error.into(), &[root]))?;
        Ok(command_result::Outcome::DiscoveryInspection(
            athena_proto::runtime::endpoint::v1::DiscoveryInspectionResult {
                materialization: Some(fence),
                commit_sha: command.commit_sha,
                timeout_seconds: timeout.as_secs(),
            },
        ))
    }

    pub(super) async fn prepare_scanners(
        &self,
        root: &Path,
        repo_url: Option<&str>,
        config: &DiscoveryConfig,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<Vec<PreparedScanner>> {
        let preparations = config.scanners.iter().map(|scanner| async move {
            let startup_deadline = tokio::time::Instant::now() + scanner.startup_timeout;
            let prepare = async {
                let image = if let Some(spec) = &scanner.image_spec {
                    let repo_url = repo_url.ok_or_else(|| EndpointApplicationError::known_failed_precondition(
                        "scanner_repository_missing", "scanner image_spec requires an enrolled repository"))?;
                    let spec = image_context::fingerprint(root, spec.clone(), cancellation).await?;
                    let resolved = self.control_client.resolve_scanner_image(&athena_core_control::image_specs::ResolveImageRequest {
                        repo_url: repo_url.to_owned(), image_spec: spec,
                    }).await.map_err(|error| EndpointApplicationError::known_unavailable("scanner_image_resolution_failed", error.to_string()))?;
                    Some(resolved.image.ok_or_else(|| EndpointApplicationError::known_failed_precondition(
                        "scanner_image_build_required", format!("scanner '{}' image_spec has no registered build; build the attachment scanner image first", scanner.language)))?)
                } else { scanner.image.clone() };
                Ok(PreparedScanner { config: scanner.clone(), image, startup_deadline })
            };
            tokio::select! {
                _ = cancellation.cancelled() => Err(EndpointApplicationError::known_unavailable("cancelled", "scanner startup was cancelled")),
                _ = tokio::time::sleep_until(startup_deadline) => Err(EndpointApplicationError::known_unavailable("scanner_startup_timeout",
                    format!("scanner '{}' startup timed out after {}s", scanner.language, scanner.startup_timeout.as_secs()))),
                result = prepare => result,
            }
        });
        futures_util::future::join_all(preparations)
            .await
            .into_iter()
            .collect()
    }
}
