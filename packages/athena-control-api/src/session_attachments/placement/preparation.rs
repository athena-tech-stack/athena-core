use super::*;

pub(in crate::session_attachments) async fn prepare_session(
    State(CommandsHttpState {
        auth,
        commands: state,
        ..
    }): State<CommandsHttpState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id)): crate::ApiPath<(Uuid, Uuid)>,
    crate::ApiJson(_body): crate::ApiJson<PrepareSessionBody>,
) -> Result<Json<Value>, ApplicationError> {
    let user = authenticate_human_user(state.store.pool(), &auth, &headers).await?;
    prepare_session_attachments_with_state(&state, lab_id, session_id, user.user_id).await
}

pub(crate) async fn prepare_session_attachments_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<Json<Value>, ApplicationError> {
    prepare_session_attachments_with_state(
        &CommandsState {
            store: store.clone(),
            runtime: runtime.clone(),
            waiters: waiters.clone(),
        },
        lab_id,
        session_id,
        user_id,
    )
    .await
}

async fn current_attachment_payload(
    state: &CommandsState,
    attachment_id: Uuid,
    user_id: Uuid,
) -> Result<Json<Value>, ApplicationError> {
    let payload = store::attachment_projection_payload(state.store.pool(), attachment_id, user_id)
        .await
        .map_err(store_error)?
        .ok_or_else(|| {
            app_error(
                StatusCode::NOT_FOUND,
                "Session attachment not found".to_string(),
            )
        })?;
    Ok(Json(payload))
}

async fn prepare_session_attachment_with_state(
    state: &CommandsState,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
) -> Result<Json<Value>, ApplicationError> {
    let attachment = store::get_session_attachment_for_session(
        state.store.pool(),
        session_id,
        user_id,
        attachment_id,
    )
    .await
    .map_err(store_error)?
    .ok_or_else(|| {
        app_error(
            StatusCode::NOT_FOUND,
            "Session attachment not found".to_owned(),
        )
    })?;
    prepare_session_attachment_for_principal_with_state(
        state,
        &SessionApiPrincipal::Human { user_id },
        lab_id,
        session_id,
        user_id,
        attachment_id,
        attachment.version.into(),
    )
    .await
}

async fn prepare_session_attachment_for_principal_with_state(
    state: &CommandsState,
    principal: &SessionApiPrincipal,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    selection_fence: AttachmentSelectionFence<'_>,
) -> Result<Json<Value>, ApplicationError> {
    if state.runtime.shutdown.is_cancelled() {
        return Err(ApplicationError::known_unavailable(
            "process_stopping",
            "Process is shutting down",
        ));
    }
    let selection = store::resolve_attachment_selection(
        state.store.pool(),
        lab_id,
        session_id,
        user_id,
        attachment_id,
    )
    .await
    .map_err(store_error)?
    .ok_or_else(|| {
        app_error(
            StatusCode::NOT_FOUND,
            "Session attachment not found".to_string(),
        )
    })?;
    if !selection_fence.matches(&selection) {
        return Err(ApplicationError::known_conflict(
            athena_core_control_service::store::StoreConflictKind::AttachmentSelectionChanged
                .code(),
            "Attachment selection changed before preparation",
        ));
    }
    use athena_core_control_service::store::session_authoring_placement::{
        self as authoring, AuthoringPlacementTarget, AuthoringPlacementTargetKind,
    };
    let connected =
        connected_authoring_endpoint_generations(&state.runtime, lab_id, selection.workspace_id)?;
    let options = authoring::authoring_placement_options(
        state.store.pool(),
        lab_id,
        session_id,
        user_id,
        selection.workspace_id,
        selection.selected_authoring_context_id,
        selection.preferred_compute_endpoint_id,
        &connected,
    )
    .await
    .map_err(store_error)?;
    // Without an eligible destination there is nothing to recover or relocate.
    // Keep the current unavailable projection instead of recording a portability
    // failure for a move that cannot be attempted yet.
    if options.eligible.is_empty() {
        return current_attachment_payload(state, attachment_id, user_id).await;
    }
    let authoring_placement_scope = options.scope;
    let mut target = options.existing_target.clone().filter(|target| {
        selection.preferred_compute_endpoint_id.is_none()
            || target.kind == AuthoringPlacementTargetKind::PreferredBinding
    });
    let mut adoption = None;
    if target.is_none() {
        // Continuity probes only the preferred checkout; an unrelated existing
        // binding cannot hide it. With no preference, any registered checkout
        // for the selected context is a candidate.
        let sources = store::managed_worktree_adoption_sources(
            state.store.pool(),
            selection.selected_authoring_context_id,
            selection.workspace_id,
            selection.preferred_compute_endpoint_id,
        )
        .await
        .map_err(store_error)?;
        if let Some((endpoint_id, source)) =
            probe_adoption_sources(options.adoption_endpoint_ids.clone(), |endpoint| {
                find_adoption_source(state, lab_id, &selection, endpoint, &sources)
            })
            .await?
        {
            target = Some(AuthoringPlacementTarget {
                endpoint: options
                    .eligible
                    .iter()
                    .find(|endpoint| endpoint.compute_endpoint_id == endpoint_id)
                    .expect("probed eligible endpoint")
                    .clone(),
                kind: AuthoringPlacementTargetKind::NewEndpoint,
            });
            adoption = Some(source);
        }
        if target.is_none() && selection.preferred_compute_endpoint_id.is_some() {
            let cancellation = state.runtime.shutdown.child_token();
            let fence = PlacementSelectionFence::Snapshot {
                principal,
                selection: selection_fence,
                authoring_placement_scope,
            };
            let claim = athena_core_control_service::store::session_attachment_mutations::claim_public_attachment_selection_mutation(
                state.store.pool(), state.store.authorization(), principal, session_id,
                attachment_id,
                selection_fence, "attachment_placement",
                chrono::Duration::seconds(ATTACHMENT_DAEMON_MUTATION_LEASE_SECONDS),
            ).await.map_err(store_error)?;
            if cancellation.is_cancelled() {
                let error = crate::tool_application::interrupted_error();
                fail_preparation_claim(state, claim, &error).await?;
                return Err(error);
            }
            refresh_placement_source(
                state,
                lab_id,
                claim,
                store::AttachmentPlacementPolicy::Automatic,
                fence,
                &cancellation,
            )
            .await?;
            let relocation = async {
                store::admit_attachment_relocation(
                    state.store.pool(),
                    claim,
                    selection.selection_version,
                    authoring_placement_scope,
                )
                .await
                .map_err(store_error)?;
                if let Some(existing) = options.existing_target {
                    return Ok(Some(existing));
                }
                let mut tx = state
                    .store
                    .pool()
                    .begin()
                    .await
                    .map_err(|error| store_error(error.into()))?;
                let endpoint = authoring::choose_new_authoring_endpoint_tx(
                    &mut tx,
                    selection.selected_authoring_context_id,
                    options.scope,
                    &options.eligible,
                )
                .await
                .map_err(store_error)?;
                tx.commit()
                    .await
                    .map_err(|error| store_error(error.into()))?;
                Ok::<_, ApplicationError>(endpoint.map(|endpoint| AuthoringPlacementTarget {
                    endpoint,
                    kind: AuthoringPlacementTargetKind::NewEndpoint,
                }))
            }
            .await;
            let target = match relocation {
                Ok(Some(target)) => target,
                outcome => {
                    return match outcome {
                        Ok(None) => {
                            athena_core_control_service::store::session_attachment_mutations::abandon_attachment_mutation_claim(state.store.pool(), claim).await.map_err(store_error)?;
                            current_attachment_payload(state, attachment_id, user_id).await
                        }
                        Err(error) => {
                            fail_preparation_claim(state, claim, &error).await?;
                            Err(error)
                        }
                        Ok(Some(_)) => unreachable!(),
                    };
                }
            };
            return execute_claimed_placement(
                state,
                lab_id,
                claim,
                target.endpoint.compute_endpoint_id,
                store::AttachmentPlacementPolicy::Automatic,
                fence,
                &cancellation,
                None,
            )
            .await;
        }
        if target.is_none() {
            let mut tx = state
                .store
                .pool()
                .begin()
                .await
                .map_err(|error| store_error(error.into()))?;
            target = authoring::choose_new_authoring_endpoint_tx(
                &mut tx,
                selection.selected_authoring_context_id,
                options.scope,
                &options.eligible,
            )
            .await
            .map_err(store_error)?
            .map(|endpoint| AuthoringPlacementTarget {
                endpoint,
                kind: AuthoringPlacementTargetKind::NewEndpoint,
            });
            tx.commit()
                .await
                .map_err(|error| store_error(error.into()))?;
        }
    }
    let Some(target) = target else {
        return current_attachment_payload(state, attachment_id, user_id).await;
    };
    if adoption.is_none() {
        let initialization = crate::sessions_read::initialize_missing_session_attachment(
            &state.store,
            &state.runtime,
            &state.waiters,
            lab_id,
            session_id,
            user_id,
            attachment_id,
            principal,
            selection_fence,
        )
        .await?;
        match initialization {
            crate::sessions_read::AttachmentInitializationOutcome::Initialized
            | crate::sessions_read::AttachmentInitializationOutcome::PendingNoCompute
            | crate::sessions_read::AttachmentInitializationOutcome::ReleasedRootUnavailable => {
                return current_attachment_payload(state, attachment_id, user_id).await;
            }
            crate::sessions_read::AttachmentInitializationOutcome::AlreadyMaterialized
            | crate::sessions_read::AttachmentInitializationOutcome::PreferredBindingUnavailable => {
            }
        }
    }
    // Recovery refreshes the same selected checkout. Adoption finalization has
    // already transferred every matching preference to its current owner.
    if matches!(
        (selection.preferred_compute_endpoint_id, target.kind),
        (Some(_), AuthoringPlacementTargetKind::PreferredBinding)
            | (None, AuthoringPlacementTargetKind::ExistingBinding)
    ) {
        match crate::daemon_recovery::recover_session_attachment_materialization(
            &state.store,
            &state.runtime,
            &state.waiters,
            lab_id,
            session_id,
            user_id,
            attachment_id,
            target.endpoint.compute_endpoint_id,
            target.endpoint.connection_generation,
            principal,
            selection_fence,
        )
        .await?
        {
            crate::daemon_recovery::DaemonRecoveryOutcome::Prepared => {
                return current_attachment_payload(state, attachment_id, user_id).await;
            }
            crate::daemon_recovery::DaemonRecoveryOutcome::Unavailable => {
                return Err(app_error(
                    StatusCode::CONFLICT,
                    "Session attachment repository materialization is unavailable".to_string(),
                ));
            }
            crate::daemon_recovery::DaemonRecoveryOutcome::NotApplicable => {}
        }
    }
    let cancellation = state.runtime.shutdown.child_token();
    place_attachment_for_user(
        state,
        lab_id,
        session_id,
        attachment_id,
        user_id,
        target.endpoint.compute_endpoint_id,
        store::AttachmentPlacementPolicy::Automatic,
        PlacementSelectionFence::Snapshot {
            principal,
            selection: selection_fence,
            authoring_placement_scope,
        },
        &cancellation,
        adoption,
    )
    .await
}

pub(crate) async fn prepare_session_attachment_for_principal(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    principal: &SessionApiPrincipal,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    expected_selection_version: i32,
) -> Result<(), ApplicationError> {
    let state = CommandsState {
        store: store.clone(),
        runtime: runtime.clone(),
        waiters: waiters.clone(),
    };
    prepare_session_attachment_for_principal_with_state(
        &state,
        principal,
        lab_id,
        session_id,
        user_id,
        attachment_id,
        expected_selection_version.into(),
    )
    .await
    .map(|_| ())
}

pub(crate) async fn prepare_session_attachment_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
) -> Result<Json<Value>, ApplicationError> {
    let state = CommandsState {
        store: store.clone(),
        runtime: runtime.clone(),
        waiters: waiters.clone(),
    };
    prepare_session_attachment_with_state(&state, lab_id, session_id, user_id, attachment_id).await
}

fn surface_has_live_binding(
    runtime: &RuntimePlaneState,
    surface: &store::AttachmentRuntimeSurface,
) -> Result<bool, ApplicationError> {
    if surface.materialization_binding_id.is_none() || surface.worktree_path.is_none() {
        return Ok(false);
    }
    let registry = runtime
        .endpoints
        .snapshot()
        .map_err(|_| ApplicationError::known_internal("Endpoint registry poisoned"))?;
    Ok(surface
        .host_compute_endpoint_id
        .and_then(|id| registry.snapshot(id))
        .is_some_and(|endpoint| {
            i64::try_from(endpoint.connection_generation.get()).ok()
                == surface.connection_generation
        }))
}

/// Prepare the selected checkout after the tool has been authorized.
pub(crate) async fn prepare_hostless_tool_route(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    agent_id: Option<Uuid>,
    route: &athena_core_control::SessionAttachmentRoute,
) -> Result<(), ApplicationError> {
    let state = CommandsState {
        store: store.clone(),
        runtime: runtime.clone(),
        waiters: waiters.clone(),
    };
    let selection = AttachmentSelectionFence::Sampled { agent_id, route };
    let mut tx = store
        .pool()
        .begin()
        .await
        .map_err(StoreError::from)
        .map_err(store_error)?;
    let principal = SessionApiPrincipal::Human { user_id };
    athena_core_control_service::store::session_api_authority::authorize_session_attachment_mutation_tx(
        &mut tx, store.authorization(), &principal, session_id,
    ).await.map_err(store_error)?;
    selection
        .authorize_sampled_selection(
            &mut tx,
            store.authorization(),
            lab_id,
            session_id,
            user_id,
            route.attachment_id,
            None,
        )
        .await
        .map_err(store_error)?;
    tx.commit()
        .await
        .map_err(StoreError::from)
        .map_err(store_error)?;
    let _ = prepare_session_attachment_for_principal_with_state(
        &state,
        &principal,
        lab_id,
        session_id,
        user_id,
        route.attachment_id,
        selection,
    )
    .await?;
    let live =
        store::resolve_attachment_runtime_surface(store.pool(), route.attachment_id, user_id)
            .await
            .map_err(store_error)?;
    match live {
        Some(surface) if surface_has_live_binding(runtime, &surface)? => Ok(()),
        _ => Err(ApplicationError::known_unavailable(
            "attachment_endpoint_unavailable",
            "The selected checkout has no connected endpoint.",
        )),
    }
}

async fn prepare_session_attachments_with_state(
    state: &CommandsState,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<Json<Value>, ApplicationError> {
    athena_core_control_service::store::lab_access::require_lab_access(
        state.store.pool(),
        state.store.authorization(),
        lab_id,
        user_id,
        athena_core_control::LabAction::ManageAttachments,
    )
    .await
    .map_err(store_error)?;
    if store::visible_session(state.store.pool(), lab_id, session_id, user_id, false)
        .await
        .map_err(store_error)?
        .is_none()
    {
        return Err(app_error(
            StatusCode::NOT_FOUND,
            "Session not found".to_string(),
        ));
    }

    let attachments = store::list_session_attachments(state.store.pool(), session_id, user_id)
        .await
        .map_err(store_error)?;
    let mut payloads = Vec::with_capacity(attachments.len());
    for attachment in attachments {
        match prepare_session_attachment_with_state(
            state,
            lab_id,
            session_id,
            user_id,
            attachment.id,
        )
        .await
        {
            Ok(Json(payload)) => payloads.push(payload),
            Err(error) => {
                tracing::warn!(
                    session_id = %session_id,
                    attachment_id = %attachment.id,
                    %user_id,
                    status = %error.status(),
                    "prepared attachment demand remains pending"
                );
                payloads.push(
                    current_attachment_payload(state, attachment.id, user_id)
                        .await?
                        .0,
                );
            }
        }
    }
    Ok(Json(Value::Array(payloads)))
}
