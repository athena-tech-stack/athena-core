use super::*;

pub(crate) fn validate_hello(hello: &Hello) -> Result<(), Status> {
    parse_uuid(&hello.compute_endpoint_id, "compute_endpoint_id")?;
    if hello.machine_id.trim().is_empty() {
        return Err(Status::invalid_argument("Hello machine_id is required"));
    }
    if hello.connection_generation == 0 {
        return Err(Status::failed_precondition(
            "Hello connection_generation must be positive",
        ));
    }
    EndpointRole::try_from(hello.role)
        .ok()
        .filter(|role| matches!(role, EndpointRole::Sync | EndpointRole::Runner))
        .ok_or_else(|| Status::failed_precondition("Hello endpoint role is unsupported"))?;
    if hello.protocol_revision != CURRENT_ENDPOINT_PROTOCOL_REVISION as i32 {
        return Err(Status::failed_precondition(format!(
            "only {} is supported",
            CURRENT_ENDPOINT_PROTOCOL_REVISION.as_str_name()
        )));
    }
    for repository in &hello.repositories {
        parse_uuid(&repository.workspace_id, "repository workspace_id")?;
        if repository.local_path.trim().is_empty() {
            return Err(Status::invalid_argument(
                "repository observation local_path is required",
            ));
        }
    }
    for observation in &hello.authoring_contexts {
        validate_authoring_context_observation(observation)?;
    }
    Ok(())
}

pub(crate) fn validate_command_result(result: &CommandResult) -> Result<(), Status> {
    if result.outcome.is_none() {
        return Err(Status::invalid_argument(
            "CommandResult outcome is required",
        ));
    }
    if let Some(command_result::Outcome::Failure(failure)) = result.outcome.as_ref() {
        crate::application_error::decode_protocol_failure(failure.clone())
            .map_err(Status::invalid_argument)?;
    }
    Ok(())
}

pub(crate) fn validate_role_capabilities(
    role: EndpointRole,
    hello: &Hello,
    kubernetes_available: bool,
) -> Result<(), Status> {
    match role {
        EndpointRole::Sync => {
            if let Some(backend) = hello.backend.as_ref() {
                if ExecutionBackend::try_from(backend.backend) != Ok(ExecutionBackend::Process) {
                    return Err(Status::failed_precondition(
                        "sync endpoints may advertise only process execution",
                    ));
                }
            }
        }
        EndpointRole::Runner => {
            if !hello.repositories.is_empty() || !hello.authoring_contexts.is_empty() {
                return Err(Status::failed_precondition(
                    "runner endpoints cannot advertise authoring state",
                ));
            }
            let Some(capability) = hello.backend.as_ref() else {
                return Err(Status::failed_precondition(
                    "runner endpoints must advertise exactly one docker or kubernetes backend",
                ));
            };
            let backend = ExecutionBackend::try_from(capability.backend);
            if !matches!(
                backend,
                Ok(ExecutionBackend::Docker | ExecutionBackend::Kubernetes)
            ) {
                return Err(Status::failed_precondition(
                    "runner endpoints require a single Docker or Kubernetes backend",
                ));
            }
            if !kubernetes_available && backend == Ok(ExecutionBackend::Kubernetes) {
                return Err(Status::failed_precondition(
                    "Kubernetes execution is unavailable because the control plane has no materializer image configured",
                ));
            }
        }
        EndpointRole::Unspecified => {
            return Err(Status::failed_precondition("endpoint role is required"))
        }
    }
    Ok(())
}

pub(super) fn validate_reconcile_snapshot(snapshot: &ReconcileSnapshot) -> Result<(), Status> {
    parse_uuid(&snapshot.snapshot_id, "snapshot_id")?;
    let mut attempt_dispatches = std::collections::BTreeSet::new();
    for attempt in &snapshot.active_attempts {
        let attempt_id = parse_uuid(&attempt.execution_attempt_id, "execution_attempt_id")?;
        let dispatch_id = parse_uuid(&attempt.dispatch_id, "dispatch_id")?;
        parse_uuid(
            &attempt.compute_endpoint_backend_id,
            "compute_endpoint_backend_id",
        )?;
        // Unacknowledged state from an older dispatch must be reconciled even
        // when the same attempt has since been dispatched again.
        if !attempt_dispatches.insert((attempt_id, dispatch_id)) {
            return Err(Status::invalid_argument(
                "reconcile snapshot contains duplicate attempt dispatches",
            ));
        }
    }
    let mut command_ids = std::collections::BTreeSet::new();
    for command in &snapshot.commands {
        parse_uuid(&command.command_id, "command_id")?;
        if command.payload_digest.len() != 32 {
            return Err(Status::invalid_argument(
                "reconcile command payload_digest must be a SHA-256 digest",
            ));
        }
        if !command_ids.insert(command.command_id.as_str()) {
            return Err(Status::invalid_argument(
                "reconcile snapshot contains duplicate commands",
            ));
        }
        if let Some(result_id) = command.result_id.as_deref() {
            parse_uuid(result_id, "result_id")?;
        }
        if athena_proto::runtime::endpoint::v1::LocalCommandPhase::try_from(command.phase)
            .ok()
            .filter(|phase| {
                !matches!(
                    phase,
                    athena_proto::runtime::endpoint::v1::LocalCommandPhase::Unspecified
                )
            })
            .is_none()
        {
            return Err(Status::invalid_argument(
                "reconcile command phase is required",
            ));
        }
    }
    let mut event_ids = std::collections::BTreeSet::new();
    for event_id in &snapshot.unacked_attempt_event_ids {
        parse_uuid(event_id, "event_id")?;
        if !event_ids.insert(event_id.as_str()) {
            return Err(Status::invalid_argument(
                "reconcile snapshot contains duplicate attempt events",
            ));
        }
    }
    Ok(())
}

pub(super) fn validate_authoring_context_observation(
    observation: &athena_proto::runtime::endpoint::v1::AuthoringContextObservation,
) -> Result<(), Status> {
    let materialization = observation.materialization.as_ref().ok_or_else(|| {
        Status::invalid_argument("authoring-context observation requires its materialization fence")
    })?;
    parse_uuid(&materialization.workspace_id, "workspace_id")?;
    parse_uuid(
        &materialization.authoring_context_id,
        "authoring_context_id",
    )?;
    parse_uuid(
        &materialization.context_materialization_binding_id,
        "context_materialization_binding_id",
    )?;
    if materialization.branch_name.trim().is_empty()
        || materialization.branch_name.trim() != materialization.branch_name
        || observation.materialized_path.trim().is_empty()
    {
        return Err(Status::invalid_argument(
            "authoring-context observation requires branch and local path",
        ));
    }
    if !matches!(
        athena_proto::runtime::endpoint::v1::ObservationConfidence::try_from(
            observation.confidence
        ),
        Ok(
            athena_proto::runtime::endpoint::v1::ObservationConfidence::Exact
                | athena_proto::runtime::endpoint::v1::ObservationConfidence::Uncertain
        )
    ) {
        return Err(Status::invalid_argument(
            "authoring-context observation confidence is required",
        ));
    }
    Ok(())
}

pub(super) fn validate_backend_capabilities(
    hello: &Hello,
    persisted: &[athena_core_control_service::store::compute_endpoints::ComputeEndpointBackendRow],
) -> Result<Vec<ComputeEndpointBackendRegistration>, Status> {
    let mut ids = std::collections::BTreeSet::new();
    let mut registrations = Vec::with_capacity(usize::from(hello.backend.is_some()));
    for capability in hello.backend.iter() {
        let id = parse_uuid(
            &capability.compute_endpoint_backend_id,
            "compute_endpoint_backend_id",
        )?;
        if !ids.insert(id) {
            return Err(Status::invalid_argument(
                "Hello contains a duplicate backend ID",
            ));
        }
        let backend = match ExecutionBackend::try_from(capability.backend) {
            Ok(ExecutionBackend::Process) => {
                athena_core_control::discovery_model::ExecutionBackend::Process
            }
            Ok(ExecutionBackend::Docker) => {
                athena_core_control::discovery_model::ExecutionBackend::Docker
            }
            Ok(ExecutionBackend::Kubernetes) => {
                athena_core_control::discovery_model::ExecutionBackend::Kubernetes
            }
            _ => {
                return Err(Status::failed_precondition(
                    "Hello contains an unsupported execution backend",
                ))
            }
        };
        let persisted = persisted
            .iter()
            .find(|row| row.id == id && row.backend == backend)
            .ok_or_else(|| {
                Status::failed_precondition(format!(
                    "backend {id} does not belong to this endpoint"
                ))
            })?;
        let lane_limit = capability
            .lane_limit
            .map(i32::try_from)
            .transpose()
            .map_err(|_| Status::invalid_argument("backend lane limit exceeds i32"))?;
        if lane_limit.is_some_and(|limit| limit < 1) {
            return Err(Status::invalid_argument(
                "backend lane limit must be positive",
            ));
        }
        if lane_limit != persisted.lane_limit {
            return Err(Status::failed_precondition(
                "Hello backend lane limit does not match enrollment",
            ));
        }
        validate_resource_inventory(backend, capability.resources.as_ref())?;
        registrations.push(ComputeEndpointBackendRegistration {
            backend,
            lane_limit,
        });
    }
    if ids.len() != persisted.len() {
        return Err(Status::failed_precondition(
            "Hello must advertise the endpoint's exact enrolled backend set",
        ));
    }
    Ok(registrations)
}

pub(super) fn canonical_backend_capabilities(
    hello: &Hello,
    persisted: &[ComputeEndpointBackendRow],
) -> Result<Vec<(Uuid, athena_core_control::RunnerCapabilities)>, Status> {
    let mut declarations = Vec::with_capacity(persisted.len());
    for row in persisted {
        let capability = hello
            .backend
            .iter()
            .find(|capability| capability.compute_endpoint_backend_id == row.id.to_string())
            .ok_or_else(|| {
                Status::failed_precondition(format!(
                    "backend {} was not advertised by the admitted endpoint session",
                    row.id
                ))
            })?;
        let capabilities = runner_capabilities(row, capability)?;
        // Process execution has no isolatable hardware inventory; the
        // canonical matcher synthesizes that fixed capability from the
        // backend kind. Only Docker/Kubernetes publish generation-scoped
        // inventory documents.
        if !matches!(
            capabilities,
            athena_core_control::RunnerCapabilities::Process
        ) {
            declarations.push((row.id, capabilities));
        }
    }
    Ok(declarations)
}

pub(super) fn repository_heartbeat_binding(
    repository: &athena_proto::runtime::endpoint::v1::RepositoryObservation,
) -> Result<HeartbeatBindingApply, Status> {
    Ok(HeartbeatBindingApply {
        workspace_id: parse_uuid(&repository.workspace_id, "workspace_id")?,
        repo_url: repository.repo_url.clone(),
        canonical_remote_name: repository.canonical_remote_name.clone(),
        current_branch: repository.current_branch.clone(),
        current_branch_supplied: true,
        last_commit_sha: repository.last_commit_sha.clone(),
        last_commit_sha_supplied: true,
        is_dirty: Some(repository.is_dirty),
        is_dirty_supplied: true,
    })
}

pub(crate) fn heartbeat_workspace_ids(
    bindings: &[HeartbeatBindingApply],
    materializations: &[HeartbeatMaterializationApply],
) -> Vec<Uuid> {
    let mut workspace_ids = bindings
        .iter()
        .map(|binding| binding.workspace_id)
        .chain(
            materializations
                .iter()
                .map(|materialization| materialization.workspace_id),
        )
        .collect::<Vec<_>>();
    workspace_ids.sort_unstable();
    workspace_ids.dedup();
    workspace_ids
}

pub(crate) fn materialization_heartbeat_observation(
    observation: &athena_proto::runtime::endpoint::v1::AuthoringContextObservation,
) -> Result<HeartbeatMaterializationApply, Status> {
    validate_authoring_context_observation(observation)?;
    let materialization = observation
        .materialization
        .as_ref()
        .expect("validated materialization fence");
    let confidence = match athena_proto::runtime::endpoint::v1::ObservationConfidence::try_from(
        observation.confidence,
    ) {
        Ok(athena_proto::runtime::endpoint::v1::ObservationConfidence::Exact) => "exact",
        Ok(athena_proto::runtime::endpoint::v1::ObservationConfidence::Uncertain) => "uncertain",
        _ => unreachable!("validated observation confidence"),
    };
    Ok(HeartbeatMaterializationApply {
        materialization_binding_id: parse_uuid(
            &materialization.context_materialization_binding_id,
            "context_materialization_binding_id",
        )?,
        authoring_context_id: parse_uuid(
            &materialization.authoring_context_id,
            "authoring_context_id",
        )?,
        workspace_id: parse_uuid(&materialization.workspace_id, "workspace_id")?,
        branch_name: materialization.branch_name.clone(),
        materialized_path: observation.materialized_path.clone(),
        observed_head_sha: observation.observed_head_sha.clone(),
        observed_is_dirty: observation.is_dirty,
        observation_confidence: confidence.to_owned(),
    })
}

pub(super) fn validate_session_fence(
    identity: &EndpointSessionIdentity,
    fence: &SessionFence,
) -> Result<(), Status> {
    if parse_uuid(&fence.compute_endpoint_id, "compute_endpoint_id")?
        != identity.compute_endpoint_id
        || fence.connection_generation != identity.connection_generation
        || parse_uuid(&fence.transport_session_id, "transport_session_id")?
            != identity.transport_session_id
    {
        return Err(Status::aborted(
            "endpoint frame failed its transport-session fence",
        ));
    }
    Ok(())
}

pub(super) async fn verify_post_hello(
    authority: &dyn EndpointSessionAuthority,
    identity: &EndpointSessionIdentity,
    fence: Option<&SessionFence>,
    context: &str,
) -> Result<(), Status> {
    authority
        .verify(identity, required_fence(fence, context)?)
        .await
}

pub(super) fn required_fence<'a>(
    fence: Option<&'a SessionFence>,
    context: &str,
) -> Result<&'a SessionFence, Status> {
    fence.ok_or_else(|| Status::invalid_argument(format!("{context} requires its session fence")))
}

pub(super) fn parse_uuid(raw: &str, field: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(raw.trim())
        .map_err(|_| Status::invalid_argument(format!("{field} must be a UUID")))
}

pub(super) fn validate_endpoint_command(
    command: &EndpointCommand,
) -> Result<(), EndpointIngressError> {
    Uuid::parse_str(command.command_id.trim()).map_err(|_| {
        EndpointIngressError::InvalidCommand("command_id must be a UUID".to_owned())
    })?;
    if command.target_connection_generation == 0 {
        return Err(EndpointIngressError::InvalidCommand(
            "target_connection_generation must be positive".to_owned(),
        ));
    }
    if command.payload_digest.len() != 32 {
        return Err(EndpointIngressError::InvalidCommand(
            "payload_digest must be a 32-byte SHA-256 digest".to_owned(),
        ));
    }
    if command.payload.is_none() {
        return Err(EndpointIngressError::InvalidCommand(
            "typed payload is required".to_owned(),
        ));
    }
    if command.payload_digest.as_slice() != endpoint_command_payload_digest(command).as_slice() {
        return Err(EndpointIngressError::InvalidCommand(
            "payload_digest does not match the typed payload".to_owned(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_proto::runtime::endpoint::v1::ActiveAttempt;

    fn snapshot() -> ReconcileSnapshot {
        ReconcileSnapshot {
            snapshot_id: Uuid::new_v4().to_string(),
            active_attempts: vec![ActiveAttempt {
                execution_attempt_id: Uuid::new_v4().to_string(),
                dispatch_id: Uuid::new_v4().to_string(),
                compute_endpoint_backend_id: Uuid::new_v4().to_string(),
            }],
            ..Default::default()
        }
    }

    #[test]
    fn reconcile_snapshot_accepts_distinct_dispatches_of_one_attempt() {
        let mut snapshot = snapshot();
        let mut prior = snapshot.active_attempts[0].clone();
        prior.dispatch_id = Uuid::new_v4().to_string();
        snapshot.active_attempts.push(prior);
        validate_reconcile_snapshot(&snapshot).expect("both dispatches need reconciliation");
    }

    #[test]
    fn reconcile_snapshot_rejects_duplicate_dispatch_identity_even_with_another_backend() {
        for different_backend in [false, true] {
            let mut snapshot = snapshot();
            let mut duplicate = snapshot.active_attempts[0].clone();
            if different_backend {
                duplicate.compute_endpoint_backend_id = Uuid::new_v4().to_string();
            }
            snapshot.active_attempts.push(duplicate);
            assert_eq!(
                validate_reconcile_snapshot(&snapshot).unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        }
    }

    #[test]
    fn reconcile_snapshot_compares_uuid_identity_instead_of_spelling() {
        let mut snapshot = snapshot();
        let mut duplicate = snapshot.active_attempts[0].clone();
        duplicate.execution_attempt_id = Uuid::parse_str(&duplicate.execution_attempt_id)
            .unwrap()
            .simple()
            .to_string();
        duplicate.dispatch_id = Uuid::parse_str(&duplicate.dispatch_id)
            .unwrap()
            .simple()
            .to_string();
        snapshot.active_attempts.push(duplicate);
        assert_eq!(
            validate_reconcile_snapshot(&snapshot).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}
