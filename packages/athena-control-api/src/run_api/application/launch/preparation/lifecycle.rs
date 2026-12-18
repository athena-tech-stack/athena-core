use super::*;

pub(crate) async fn ensure_prepared_run_started(
    state: &RunLaunchServices,
    run_id: Uuid,
) -> Result<(), ApplicationError> {
    use athena_core_control::lifecycle::RunStatus;

    let status = state
        .store
        .get_run_status(run_id)
        .await
        .map_err(unresolved_launch_store_error)?;
    if status == RunStatus::Created {
        let request_id = format!("browser:prepare-start:{run_id}");
        match state
            .store
            .transition_run_status(
                &request_id,
                run_id,
                RunStatus::Created,
                RunStatus::Running,
                None,
            )
            .await
        {
            Ok(outcome) => crate::run_notifications::publish_run_notification(
                &state.runtime,
                outcome.notification.as_ref(),
            ),
            Err(StoreError::Conflict(_))
                if state
                    .store
                    .get_run_status(run_id)
                    .await
                    .map_err(unresolved_launch_store_error)?
                    == RunStatus::Running => {}
            Err(error) => return Err(unresolved_launch_store_error(error)),
        }
    }
    if state
        .store
        .get_run_status(run_id)
        .await
        .map_err(unresolved_launch_store_error)?
        == RunStatus::Running
    {
        crate::run_engine::wake_scheduler(&state.runtime);
    }
    Ok(())
}
