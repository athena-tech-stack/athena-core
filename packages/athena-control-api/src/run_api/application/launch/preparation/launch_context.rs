use super::*;

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RunLaunchContext {
    pub(crate) session_id: Option<Uuid>,
    pub(crate) transcript_id: Option<Uuid>,
}

fn merge_launch_session(
    source_session_id: Option<Uuid>,
    pinned_session_id: Option<Uuid>,
) -> Result<Option<Uuid>, RunLaunchCompileError> {
    match (source_session_id, pinned_session_id) {
        (Some(source_session_id), Some(pinned_session_id))
            if source_session_id != pinned_session_id =>
        {
            Err(RunLaunchCompileError::invalid(
                "workflow source does not belong to the launch Session",
            ))
        }
        (source_session_id, pinned_session_id) => Ok(source_session_id.or(pinned_session_id)),
    }
}

async fn active_transcript_session(
    state: &RunLaunchServices,
    lab_id: Uuid,
    user_id: Uuid,
    transcript_id: Uuid,
) -> Result<Uuid, RunLaunchCompileError> {
    sqlx::query_scalar!(
        r#"
        SELECT transcript.session_id
        FROM session_transcripts transcript
        JOIN athena_sessions session
          ON session.id = transcript.session_id
         AND session.lab_id = $3
         AND session.archived_at IS NULL
         AND session.archive_operation_id IS NULL
        WHERE transcript.id = $1
          AND transcript.user_id = $2
          AND transcript.ended_at IS NULL
          AND transcript.lifecycle_generation = session.lifecycle_generation
        "#,
        transcript_id,
        user_id,
        lab_id
    )
    .fetch_optional(state.store.pool())
    .await
    .map_err(StoreError::from)
    .map_err(RunLaunchCompileError::from)?
    .ok_or_else(|| {
        RunLaunchCompileError::from_application(crate::run_api::ApplicationError::known_not_found(
            "WakeTranscript",
            transcript_id,
        ))
    })
}

pub(crate) async fn launch_context_for_run(
    state: &RunLaunchServices,
    lab_id: Uuid,
    source: &ResolvedSource,
    request: &LaunchRunRequest,
    user_id: Uuid,
) -> Result<RunLaunchContext, RunLaunchCompileError> {
    let session_id = merge_launch_session(source.launch_session_id, request.provenance.session_id)?;
    let requested = request.provenance.transcript_id;
    let Some(transcript_id) = requested else {
        return Ok(RunLaunchContext {
            session_id,
            transcript_id: None,
        });
    };
    let transcript_session_id =
        active_transcript_session(state, lab_id, user_id, transcript_id).await?;
    if session_id.is_some_and(|session_id| session_id != transcript_session_id) {
        return Err(RunLaunchCompileError::invalid(
            "launch transcript does not belong to the source session".to_string(),
        ));
    }
    Ok(RunLaunchContext {
        session_id: Some(transcript_session_id),
        transcript_id: Some(transcript_id),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authorized_tool_scope_supplies_optional_session_provenance() {
        let session_id = Uuid::new_v4();
        assert_eq!(merge_launch_session(None, None).unwrap(), None);
        assert_eq!(
            merge_launch_session(None, Some(session_id)).unwrap(),
            Some(session_id)
        );
        assert_eq!(
            merge_launch_session(Some(session_id), Some(session_id)).unwrap(),
            Some(session_id)
        );
        assert!(merge_launch_session(Some(session_id), Some(Uuid::new_v4())).is_err());
    }
}

/// Capture the private construction state needed to lazily construct a future
/// transcript. For an exact launch transcript this is a preflight assertion:
/// final admission rereads the same fields from the transactionally locked
/// transcript and rejects a mismatch. A session-only launch uses the same
/// access-aware selector as ordinary transcript creation. Definitive
/// catalog/access absence is a client-visible admission error; indeterminate
/// access remains a server error and therefore cannot be durably cached as a
/// denial.
pub(crate) async fn wake_transcript_seed_for_run_admission(
    state: &RunLaunchServices,
    team_id: Option<Uuid>,
    launch_context: RunLaunchContext,
    profile: &mut ResolvedRunProfile,
) -> Result<Option<RunWakeTranscriptSeed>, RunLaunchCompileError> {
    let needs_lazy_transcript = profile.wake_targets.iter().any(|target| {
        matches!(
            target.mode,
            crate::run_api::launch::profiles::RunProfileWakeTargetMode::NewOnce
                | crate::run_api::launch::profiles::RunProfileWakeTargetMode::NewEach
        )
    });
    if !needs_lazy_transcript {
        return Ok(None);
    }
    if launch_context.session_id.is_none() {
        return Ok(None);
    }
    let team_id = team_id
        .ok_or_else(|| RunLaunchCompileError::internal("session-scoped run has no owning team"))?;
    for target in profile.wake_targets.iter_mut().filter(|target| {
        matches!(
            target.mode,
            crate::run_api::launch::profiles::RunProfileWakeTargetMode::NewOnce
                | crate::run_api::launch::profiles::RunProfileWakeTargetMode::NewEach
        )
    }) {
        let selected = match target.model_selector.as_ref() {
            Some(selector) => {
                match crate::turn_driver::model_access::select_constructible_session_model_by_selector(
                    state.store.pool(),
                    state.credential_cipher.as_deref(),
                    &state.inference,
                    team_id,
                    &selector.model_key,
                    selector.connection.as_deref(),
                )
                .await
                .map_err(StoreError::from)
                .map_err(RunLaunchCompileError::from)?
                {
                    crate::turn_driver::model_access::ConstructibleSessionModelSelectorScan::Selected(selection) => selection,
                    crate::turn_driver::model_access::ConstructibleSessionModelSelectorScan::NoMatchingRoute => {
                        let connection = selector
                            .connection
                            .as_deref()
                            .map(|name| format!("connection {name:?}"))
                            .unwrap_or_else(|| "the platform connection".to_string());
                        return Err(RunLaunchCompileError::unprocessable(format!(
                            "Model {:?} is not exposed by {connection}.",
                            selector.model_key
                        )));
                    }
                    crate::turn_driver::model_access::ConstructibleSessionModelSelectorScan::RouteUnavailable => {
                        return Err(RunLaunchCompileError::unprocessable(format!(
                            "Model {:?} is not configured for lazy wake transcript creation.",
                            selector.model_key
                        )));
                    }
                }
            }
            None => match crate::turn_driver::model_access::select_constructible_session_model(
                state.store.pool(),
                state.credential_cipher.as_deref(),
                &state.inference,
                team_id,
            )
            .await
            .map_err(StoreError::from)
            .map_err(RunLaunchCompileError::from)?
            {
                crate::turn_driver::model_access::ConstructibleSessionModelScan::Selected(selection) => selection,
                crate::turn_driver::model_access::ConstructibleSessionModelScan::NoActiveCandidates => {
                    return Err(RunLaunchCompileError::unprocessable(
                        "No active models are available for lazy wake transcript creation."
                            .to_string(),
                    ));
                }
                crate::turn_driver::model_access::ConstructibleSessionModelScan::NoConstructibleCandidates => {
                    return Err(RunLaunchCompileError::unprocessable(
                        "No configured model is available for lazy wake transcript creation."
                            .to_string(),
                    ));
                }
            },
        };
        target.model_route_id = Some(selected.model_route_id);
    }
    if let Some(transcript_id) = launch_context.transcript_id {
        let transcript = sqlx::query!(
            "SELECT controller_run_id, controller_node_id \
             FROM session_transcripts \
             WHERE id = $1 AND session_id = $2",
            transcript_id,
            launch_context
                .session_id
                .expect("lazy wake seed requires a launch session"),
        )
        .fetch_optional(state.store.pool())
        .await
        .map_err(StoreError::from)
        .map_err(RunLaunchCompileError::from)?
        .ok_or_else(|| {
            RunLaunchCompileError::from_application(
                crate::run_api::ApplicationError::known_not_found("WakeTranscript", transcript_id),
            )
        })?;
        let controller = match (transcript.controller_run_id, transcript.controller_node_id) {
            (None, None) => None,
            (Some(run_id), Some(node_id)) => Some(
                SessionControllerProvenance::new(run_id, node_id).map_err(|error| {
                    RunLaunchCompileError::internal(format!(
                        "Launch transcript controller provenance is invalid: {error}"
                    ))
                })?,
            ),
            _ => {
                return Err(RunLaunchCompileError::internal(
                    "Launch transcript controller provenance is incomplete",
                ));
            }
        };
        return Ok(Some(RunWakeTranscriptSeed { controller }));
    }
    Ok(Some(RunWakeTranscriptSeed { controller: None }))
}

pub(crate) async fn validate_profile_wake_context(
    state: &RunLaunchServices,
    lab_id: Uuid,
    user_id: Uuid,
    caller_managed_agent_id: Option<Uuid>,
    launch_context: RunLaunchContext,
    profile: &ResolvedRunProfile,
) -> Result<(), RunLaunchCompileError> {
    if caller_managed_agent_id.is_some()
        && profile.wake_targets.iter().any(|target| {
            matches!(
                target.mode,
                crate::run_api::launch::profiles::RunProfileWakeTargetMode::NewOnce
                    | crate::run_api::launch::profiles::RunProfileWakeTargetMode::NewEach
            )
        })
    {
        return Err(RunLaunchCompileError::from_application(
            crate::run_api::ApplicationError::known_from_store_error(
                athena_core_control_service::store::StoreError::Forbidden(
                    "Managed Agents cannot create lazy wake targets; use an exact agent_id within your Agent tree"
                        .into(),
                ),
            ),
        ));
    }
    let exact_targets = profile
        .wake_targets
        .iter()
        .filter(|target| {
            target.mode == crate::run_api::launch::profiles::RunProfileWakeTargetMode::Exact
        })
        .collect::<Vec<_>>();
    if exact_targets.is_empty() {
        return Ok(());
    }
    for target in exact_targets {
        let transcript_id = target.transcript_id.ok_or_else(|| {
            RunLaunchCompileError::internal("exact wake target is missing transcript identity")
        })?;
        let target_session_id =
            active_transcript_session(state, lab_id, user_id, transcript_id).await?;
        if launch_context
            .session_id
            .is_some_and(|launch_session_id| target_session_id != launch_session_id)
        {
            return Err(RunLaunchCompileError::invalid(format!(
                "wake target at gate {}, action {} does not belong to the launch session",
                target.gate_index, target.action_index
            )));
        }
        if let Some(caller_agent_id) = caller_managed_agent_id {
            state
                .store
                .require_managed_agent_wake_target(caller_agent_id, transcript_id)
                .await
                .map_err(|error| {
                    RunLaunchCompileError::from_application(
                        crate::run_api::ApplicationError::known_from_store_error(error),
                    )
                })?;
        }
    }
    Ok(())
}
