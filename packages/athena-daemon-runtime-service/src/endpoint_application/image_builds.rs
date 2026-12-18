//! One endpoint build owner for live scanner declarations and published blocks.
use crate::process_environment::host_tool_environment;
use athena_core_control::image_specs::ImageSpec;
use athena_proto::runtime::endpoint::v1::{
    image_build_source, BuildImageCommand, ImageBuildResult, ImageBuildSource,
    ImageInspectionResult, InspectImageCommand,
};

use super::image_context::{spec_from_wire, spec_to_wire};
use super::*;

impl EndpointCommandHandler {
    /// Fresh-process recovery only, before accepting endpoint commands.
    pub(crate) async fn recover_image_worktrees(&self) -> ApplicationResult<()> {
        for workspace in self.workspaces.values() {
            let root = workspace.git_dir.join("athena").join("image-builds");
            if root.exists() {
                self.sweep_execution_worktrees(&root).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn inspect_image(
        &self,
        command_id: &str,
        command: InspectImageCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        self.image_operation(command_id, command.source, None, cancellation)
            .await
    }

    pub(super) async fn build_image(
        &self,
        command_id: &str,
        command: BuildImageCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let deadline = build_deadline(command.timeout_seconds)?;
        if command.image_uri.trim().is_empty()
            || command.image_uri.starts_with('-')
            || command.image_uri.contains(char::is_whitespace)
            || command.image_uri.contains('\0')
        {
            return Err(invalid_image(
                "image_uri must be one non-empty registry image reference",
            ));
        }
        if command.expected.is_none() {
            return Err(invalid_image("build requires its inspected image inputs"));
        }
        let cancellation = cancellation.child_token();
        let operation = self.image_operation(
            command_id,
            command.source.clone(),
            Some(&command),
            &cancellation,
        );
        tokio::pin!(operation);
        tokio::select! {
            outcome = &mut operation => outcome,
            _ = tokio::time::sleep_until(deadline) => {
                cancellation.cancel();
                // Finish process/worktree cleanup; never drop an active mutation.
                operation.await.map_err(|error| {
                    if error.code == "cancelled" {
                        EndpointApplicationError::known_failed_precondition("image_build_timeout",
                            format!("image build timed out after {}s", command.timeout_seconds))
                    } else { error }
                })
            }
        }
    }

    async fn image_operation(
        &self,
        command_id: &str,
        source: Option<ImageBuildSource>,
        build: Option<&BuildImageCommand>,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let source = source
            .and_then(|source| source.source)
            .ok_or_else(|| invalid_image("image source is required"))?;
        match &source {
            image_build_source::Source::Scanner(scanner) => {
                let fence = require_fence(scanner.materialization.clone())?;
                let lock = self.workspace_lock(&fence.workspace_id)?;
                let _guard = tokio::select! {
                    guard = lock.lock() => guard,
                    _ = cancellation.cancelled() => return Err(image_cancelled()),
                };
                let (materialization, _) = self.materialization(&fence, cancellation).await?;
                self.image_operation_at(&materialization.path, &source, build, cancellation)
                    .await
            }
            image_build_source::Source::Block(block) => {
                if block.block_key.trim().is_empty() {
                    return Err(invalid_image("block_key is required"));
                }
                let workspace = self.workspace(&block.workspace_id)?;
                let root = workspace.git_dir.join("athena").join("image-builds");
                let worktree = self
                    .create_execution_worktree(
                        &root,
                        &block.workspace_id,
                        &block.repo_url,
                        &block.commit_sha,
                        command_id,
                        cancellation,
                    )
                    .await?;
                // Publication scans the canonical archive tree (including Git
                // export attributes), not host checkout metadata. Build those
                // same source bytes so the registered fingerprint is identical.
                let staged = exact_revision::stage_exact_revision(
                    worktree.path(),
                    &block.commit_sha,
                    cancellation,
                )
                .await;
                self.remove_execution_worktree(&worktree, &CancellationToken::new())
                    .await?;
                let staged = staged?;
                self.image_operation_at(&staged.scan_root, &source, build, cancellation)
                    .await
            }
        }
    }

    async fn image_inspection_at(
        &self,
        root: &Path,
        source: &image_build_source::Source,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<ImageInspectionResult> {
        let (repo_url, commit_sha, is_dirty, materialization, spec) = match source {
            image_build_source::Source::Scanner(scanner) => {
                let fence = require_fence(scanner.materialization.clone())?;
                let (materialization, _) = self.materialization(&fence, cancellation).await?;
                if materialization.path != root {
                    return Err(image_inputs_changed());
                }
                let before =
                    materialization_result(&materialization, &self.git, cancellation).await?;
                let config = load_discovery_config(root, &SupportedLanguageRegistry::default())
                    .map_err(|error| invalid_image(error.to_string()))?;
                let scanner_config = config
                    .scanners
                    .iter()
                    .find(|configured| configured.language == scanner.language)
                    .ok_or_else(|| {
                        invalid_image(format!("scanner '{}' is not configured", scanner.language))
                    })?;
                let spec = scanner_config.image_spec.clone().ok_or_else(|| {
                    invalid_image(format!(
                        "scanner '{}' has no image_spec to build",
                        scanner.language
                    ))
                })?;
                let repo_url = self
                    .workspace(&fence.workspace_id)?
                    .repo_url
                    .clone()
                    .ok_or_else(|| {
                        invalid_image("scanner build requires an enrolled repository")
                    })?;
                (
                    repo_url,
                    before.head_sha.clone(),
                    before.is_dirty,
                    Some(before),
                    spec,
                )
            }
            image_build_source::Source::Block(block) => {
                let spec = spec_from_wire(
                    block
                        .image_spec
                        .as_ref()
                        .ok_or_else(|| invalid_image("published block has no image_spec"))?,
                )?;
                (
                    block.repo_url.clone(),
                    Some(block.commit_sha.clone()),
                    false,
                    None,
                    spec,
                )
            }
        };
        // Validate paths even when the fingerprint mode is commit.
        let dockerfile = resolve_workspace_path(root, &spec.dockerfile, true)?;
        let context = resolve_workspace_path(root, &spec.context, true)?;
        if !dockerfile.is_file() || !context.is_dir() {
            return Err(invalid_image(
                "image_spec requires an existing Dockerfile and context directory",
            ));
        }
        let spec = image_context::fingerprint(root, spec, cancellation).await?;
        Ok(ImageInspectionResult {
            repo_url,
            commit_sha,
            is_dirty,
            image_spec: Some(spec_to_wire(&spec)),
            materialization,
        })
    }

    async fn image_operation_at(
        &self,
        root: &Path,
        source: &image_build_source::Source,
        build: Option<&BuildImageCommand>,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let before = self.image_inspection_at(root, source, cancellation).await?;
        let Some(build) = build else {
            return Ok(command_result::Outcome::ImageInspection(before));
        };
        if build.expected.as_ref() != Some(&before) {
            return Err(image_inputs_changed());
        }
        let spec = spec_from_wire(
            before
                .image_spec
                .as_ref()
                .expect("inspection contains spec"),
        )?;
        let timeout = Duration::from_secs(build.timeout_seconds);
        let buildx = repository_tools::run_process(
            root,
            &[
                "docker".to_owned(),
                "buildx".to_owned(),
                "version".to_owned(),
            ],
            host_tool_environment(),
            timeout,
            cancellation,
        )
        .await
        .map_err(|error| {
            if error.code == "repository_command_start_failed" {
                EndpointApplicationError::known_failed_precondition(
                    "image_builder_unavailable",
                    "Image builds require Docker with the Buildx plugin on this endpoint",
                )
            } else {
                error
            }
        })?;
        if buildx.exit_code != 0 {
            return Err(EndpointApplicationError::known_failed_precondition(
                "image_builder_unavailable",
                format!(
                    "Image builds require Docker with the Buildx plugin on this endpoint: {}",
                    log_tail(&buildx.summary())
                ),
            ));
        }
        // Each invocation owns its metadata outside the source tree. Buildx
        // publishes the build result directly and returns that result's digest;
        // a concurrent build retagging image_uri cannot change this receipt.
        let metadata_directory = tempfile::Builder::new()
            .prefix("athena-image-build-")
            .tempdir()
            .map_err(|error| {
                EndpointApplicationError::known_unavailable(
                    "image_build_metadata_failed",
                    format!("Could not allocate build metadata: {error}"),
                )
            })?;
        let metadata_path = metadata_directory.path().join("result.json");
        let built = repository_tools::run_process(
            root,
            &docker_build_command(&build.image_uri, &spec, &metadata_path),
            host_tool_environment(),
            timeout,
            cancellation,
        )
        .await?;
        if built.exit_code != 0 {
            return Err(EndpointApplicationError::known_failed_precondition(
                "image_build_failed",
                log_tail(&built.summary()),
            ));
        }
        if self.image_inspection_at(root, source, cancellation).await? != before {
            return Err(image_inputs_changed());
        }
        let metadata = tokio::fs::read(&metadata_path).await.map_err(|error| {
            invalid_build_metadata(format!(
                "Buildx did not return readable build metadata: {error}"
            ))
        })?;
        let digest = build_digest(&metadata)?;
        Ok(command_result::Outcome::ImageBuild(ImageBuildResult {
            source: Some(before),
            image_uri: build.image_uri.clone(),
            image_digest: digest,
            log_summary: log_tail(&built.summary()),
        }))
    }
}

fn build_deadline(seconds: u64) -> ApplicationResult<tokio::time::Instant> {
    if seconds == 0 {
        return Err(invalid_image("timeout_seconds must be positive"));
    }
    tokio::time::Instant::now()
        .checked_add(Duration::from_secs(seconds))
        .ok_or_else(|| invalid_image("timeout_seconds is too large"))
}

fn docker_build_command(image_uri: &str, spec: &ImageSpec, metadata_path: &Path) -> Vec<String> {
    let mut command = vec![
        "docker".to_owned(),
        "buildx".to_owned(),
        "build".to_owned(),
        "--push".to_owned(),
        "--metadata-file".to_owned(),
        metadata_path.to_string_lossy().into_owned(),
        "--platform".to_owned(),
        spec.platform.clone(),
        "-f".to_owned(),
        spec.dockerfile.clone(),
        "-t".to_owned(),
        image_uri.to_owned(),
    ];
    if let Some(target) = &spec.target {
        command.extend(["--target".to_owned(), target.clone()]);
    }
    for (name, value) in &spec.build_args {
        command.extend(["--build-arg".to_owned(), format!("{name}={value}")]);
    }
    command.extend(["--".to_owned(), spec.context.clone()]);
    command
}

fn build_digest(metadata: &[u8]) -> ApplicationResult<String> {
    #[derive(serde::Deserialize)]
    struct BuildMetadata {
        #[serde(rename = "containerimage.digest")]
        digest: String,
    }
    let metadata: BuildMetadata = serde_json::from_slice(metadata).map_err(|error| {
        invalid_build_metadata(format!("Buildx did not return an image digest: {error}"))
    })?;
    if !metadata.digest.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    }) {
        return Err(invalid_build_metadata(
            "Buildx returned an invalid image digest",
        ));
    }
    Ok(metadata.digest)
}

fn invalid_build_metadata(message: impl Into<String>) -> EndpointApplicationError {
    EndpointApplicationError::known_unavailable("image_build_metadata_invalid", message)
        .with_certainty(FailureCertainty::Unknown)
}

fn log_tail(text: &str) -> String {
    text.chars()
        .rev()
        .take(16_000)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect()
}

fn invalid_image(message: impl Into<String>) -> EndpointApplicationError {
    EndpointApplicationError::known_invalid_argument("invalid_image_build", message)
}

fn image_inputs_changed() -> EndpointApplicationError {
    EndpointApplicationError::known_failed_precondition(
        "image_inputs_changed",
        "image source or build inputs changed; inspect and build again",
    )
}

fn image_cancelled() -> EndpointApplicationError {
    EndpointApplicationError::known_failed_precondition(
        "cancelled",
        "image operation was cancelled",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_budget_accepts_long_operations_and_rejects_invalid_durations() {
        assert!(build_deadline(3_600).is_ok());
        assert!(build_deadline(0).is_err());
        assert!(build_deadline(u64::MAX).is_err());
    }

    #[test]
    fn build_receipt_requires_the_image_digest_from_buildx_metadata() {
        let digest = format!("sha256:{}", "a".repeat(64));
        let metadata = serde_json::json!({
            "containerimage.digest": digest,
            "containerimage.config.digest": format!("sha256:{}", "b".repeat(64)),
            "buildx.build.ref": "builder/node/build-id",
        });
        assert_eq!(
            build_digest(&serde_json::to_vec(&metadata).unwrap()).unwrap(),
            digest
        );
        for invalid in [
            serde_json::json!({"containerimage.config.digest": digest}),
            serde_json::json!({"containerimage.digest": "sha256:short"}),
            serde_json::json!({"containerimage.digest": "sha256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}),
            serde_json::json!({"containerimage.digest": null}),
        ] {
            let error = build_digest(&serde_json::to_vec(&invalid).unwrap()).unwrap_err();
            assert_eq!(error.code, "image_build_metadata_invalid");
            assert_eq!(error.certainty, FailureCertainty::Unknown);
        }
        assert!(build_digest(b"tag: digest: sha256:abcd size: 100").is_err());
    }
}
