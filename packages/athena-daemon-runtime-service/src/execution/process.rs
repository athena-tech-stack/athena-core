use super::*;
use crate::lifecycle::{LifecycleError, ProcessExit};

impl RustEndpointApplication {
    pub(super) async fn launch_process(
        &self,
        assignment: AttemptAssignment,
    ) -> ApplicationResult<()> {
        super::validation::require_worker_endpoint(&self.config.server_endpoint)?;
        let attempt = assignment
            .attempt
            .clone()
            .expect("validated assignment has attempt");
        let process = match assignment
            .launch
            .as_ref()
            .and_then(|launch| launch.backend.as_ref())
        {
            Some(attempt_launch::Backend::Process(process)) => process,
            _ => unreachable!("validated process launch"),
        };
        let commands = self.commands.as_ref().ok_or_else(|| {
            EndpointApplicationError::known_failed_precondition(
                "workspace_runtime_unavailable",
                "process execution requires a workspace endpoint",
            )
        })?;
        let cancellation = self.cancellation_for(&assignment).await?;
        let workspace_id = assignment.workspace_id.as_deref().ok_or_else(|| {
            EndpointApplicationError::known_invalid_argument(
                "invalid_assignment",
                "process assignment omitted its workspace",
            )
        })?;
        let code_ref = assignment.code_ref.as_ref().ok_or_else(|| {
            EndpointApplicationError::known_invalid_argument(
                "invalid_assignment",
                "process assignment omitted its exact code ref",
            )
        })?;
        let execution_worktree = commands
            .create_execution_worktree(
                &self.config.state_dir.join("execution"),
                workspace_id,
                &code_ref.repo_url,
                &code_ref.commit_sha,
                &attempt.dispatch_id,
                &cancellation,
            )
            .await?;
        let working_directory = execution_worktree.path().to_owned();
        if let Err(error) = self
            .set_execution_worktree(&attempt.dispatch_id, execution_worktree.clone())
            .await
        {
            if let Err(cleanup) = commands
                .remove_execution_worktree(&execution_worktree, &CancellationToken::new())
                .await
            {
                return Err(EndpointApplicationError::known_unavailable(
                    "execution_worktree_cleanup_failed",
                    format!("{error}; cleanup failed: {cleanup}"),
                ));
            }
            return Err(error);
        }
        if cancellation.is_cancelled() {
            return Err(EndpointApplicationError::known_failed_precondition(
                "attempt_cancelled",
                "attempt was cancelled before process launch",
            ));
        }

        let mut environment = crate::process_environment::user_code_process_environment();
        environment.extend(super::worker_environment::worker_environment(
            &self.config.server_endpoint,
            &self.config.compute_endpoint_id,
            &self.config.endpoint_version,
            &working_directory.to_string_lossy(),
            &assignment,
        ));
        let language = assignment
            .executable
            .as_ref()
            .map(|executable| executable.language.as_str())
            .unwrap_or_default();
        let (executable, arguments) = worker_command(language, &process.executable_prefix)?;
        let resource = self
            .supervisor
            .spawn_process(
                attempt_identity(&self.config, &assignment),
                ProcessLaunch {
                    executable: PathBuf::from(executable),
                    arguments,
                    working_directory,
                    environment,
                },
            )
            .await
            .map_err(|error| {
                EndpointApplicationError::known_unavailable(
                    "process_launch_failed",
                    format!("could not launch Block worker: {error}"),
                )
            })?;
        if let Err(error) = self
            .set_active_resource(&attempt.dispatch_id, resource.clone())
            .await
        {
            if let Err(cleanup) = self.cleanup_owned_resource(&resource).await {
                warn!(
                    resource_id = %resource.resource_id,
                    %cleanup,
                    "process cleanup failed after its assignment became stale"
                );
            }
            return Err(error);
        }

        let supervisor = self.supervisor.clone();
        let resource_id = resource.resource_id.clone();
        let secrets = super::worker_environment::diagnostic_secrets(&assignment);
        if let Err(error) = self.emit_resource_created(&assignment, &resource).await {
            if let Err(cleanup) = self.cleanup_owned_resource(&resource).await {
                warn!(
                    resource_id = %resource.resource_id,
                    %cleanup,
                    "process cleanup failed after resource report persistence failed"
                );
            }
            return Err(error);
        }

        let application = self.clone();
        tokio::spawn(async move {
            let status = supervisor.wait_process_exit(&resource_id, &secrets).await;
            let failure = worker_exit_error(
                status,
                "before finishing the attempt",
                &resource_id,
                &secrets,
            );
            if let Err(error) = application
                .finish_dispatch(
                    &attempt.dispatch_id,
                    attempt_event::Event::Failed(
                        crate::failure_projection::attempt_application_failure(failure),
                    ),
                )
                .await
            {
                warn!(
                    dispatch_id = %attempt.dispatch_id,
                    %error,
                    "process exit could not be durably finalized"
                );
                return;
            }
            application.schedule_teardown(attempt.dispatch_id, Duration::ZERO);
        });
        Ok(())
    }
}

pub(super) fn worker_exit_error(
    status: Result<ProcessExit, LifecycleError>,
    phase: &str,
    resource_id: &str,
    secrets: &[String],
) -> EndpointApplicationError {
    let mut diagnostics = crate::attempt_diagnostics::AttemptDiagnostics::new(
        format!("process {resource_id}"),
        secrets,
    );
    let error = match status {
        Ok(status) => {
            diagnostics.record("stderr", &status.stderr, secrets);
            if let Some(error) = status.collection_error {
                diagnostics.unavailable(&error, secrets);
            }
            worker_loss(
                "worker_exited",
                format!("Python worker exited {phase}: {}", status.status),
            )
        }
        Err(error) => EndpointApplicationError::known_unavailable(
            "worker_supervision_failed",
            error.to_string(),
        ),
    };
    diagnostics.project(error, secrets)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt;

    #[test]
    fn unreported_process_exit_is_retryable_regardless_of_exit_code_or_signal() {
        for raw_status in [0, 1 << 8, 7 << 8, 9] {
            let error = worker_exit_error(
                Ok(ProcessExit {
                    status: std::process::ExitStatus::from_raw(raw_status),
                    stderr: String::new(),
                    collection_error: None,
                }),
                "before finishing the attempt",
                "resource",
                &[],
            );
            let failure = crate::failure_projection::decode_failure(
                attempt_application_failure(error).failure.unwrap(),
            )
            .unwrap();
            assert_eq!(failure.code, "worker_exited");
            assert_eq!(failure.kind, FailureKind::Unavailable);
            assert!(failure.retryable);
            assert_eq!(
                failure.certainty,
                athena_core_control::FailureCertainty::Unknown
            );
        }
    }

    #[test]
    fn stderr_collection_failure_does_not_erase_observed_exit_or_collected_logs() {
        let error = worker_exit_error(
            Ok(ProcessExit {
                status: std::process::ExitStatus::from_raw(7 << 8),
                stderr: "partial worker error".into(),
                collection_error: Some("stderr read failed".into()),
            }),
            "before completion",
            "resource",
            &[],
        );
        assert_eq!(error.code, "worker_exited");
        for expected in ["7", "partial worker error", "stderr read failed"] {
            assert!(error.message.contains(expected));
        }
    }
}
