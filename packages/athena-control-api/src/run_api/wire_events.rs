//! Typed projection of the validated durable Run-event journal.

use athena_core_control::run_events::{
    ArtifactWrittenEventPayload, AttemptStatusEventPayload, DurableOutputKind,
    GateActionOutcomeStatus, GateCreatedEventPayload, GateEventPayload, GateFiredEventPayload,
    NodeReleaseSource, OutputResolutionOrigin, PlacementQueueDepthEventPayload,
    PublicRunEventGateAction, PublicWakeAgentMode, RunEventGateSource, RunEventLogLevel,
    RunEventStatus, RunStatusEventPayload, ValidatedRunEventPayload,
};
use athena_core_control::{discovery_model::ExecutionBackend, AttemptStatus, GateActionKind};
use athena_proto::{execution::v1 as execution_pb, run::v1 as run_pb};
use serde_json::Value;

use super::wire::timestamp;
use super::ApplicationError;

pub(super) fn decode_event_type_filters(
    filters: Vec<i32>,
) -> Result<Vec<String>, ApplicationError> {
    filters
        .into_iter()
        .enumerate()
        .map(|(index, value)| {
            let event_type = run_pb::RunEventType::try_from(value)
                .ok()
                .and_then(event_type_name)
                .ok_or_else(|| {
                    ApplicationError::known_invalid(
                        "invalid_enum",
                        format!("event_types[{index}]"),
                        format!("event_types[{index}] contains an unspecified or unknown value"),
                    )
                })?;
            Ok(event_type.to_string())
        })
        .collect()
}

pub(super) fn event_payload(
    event_type: &str,
    payload: &Value,
) -> Result<run_pb::run_event::Payload, ApplicationError> {
    use run_pb::run_event::Payload;

    let payload = ValidatedRunEventPayload::parse(event_type, payload).map_err(projection_error)?;
    Ok(match payload {
        ValidatedRunEventPayload::Metric(metric) => Payload::Metric(run_pb::MetricEvent {
            value: metric.value,
            step: metric.step,
        }),
        ValidatedRunEventPayload::Progress(progress) => Payload::Progress(run_pb::ProgressEvent {
            current: progress.current,
            total: progress.total,
            message: progress.message,
        }),
        ValidatedRunEventPayload::ArtifactWritten(artifact) => {
            Payload::ArtifactWritten(artifact_written_event(artifact))
        }
        ValidatedRunEventPayload::AttemptStatus(status) => {
            Payload::AttemptStatus(attempt_status_event(status))
        }
        ValidatedRunEventPayload::RunStatus(status) => Payload::RunStatus(run_status_event(status)),
        ValidatedRunEventPayload::Log(log) => Payload::Log(run_pb::LogEvent {
            message: log.message,
            level: log_level(log.level.unwrap_or(RunEventLogLevel::Info)) as i32,
            source: log.source,
            traceback: log.traceback,
        }),
        ValidatedRunEventPayload::Gate(gate) => Payload::Gate(gate_event(gate)),
        ValidatedRunEventPayload::PlacementQueueDepth(placement) => {
            Payload::PlacementQueueDepth(placement_queue_depth_event(placement))
        }
        ValidatedRunEventPayload::NodesHeld(held) => Payload::NodesHeld(run_pb::NodesHeldEvent {
            node_ids: held.node_ids,
            gate_id: held.gate_id,
            gate_firing_id: held.gate_firing_id,
            gate_name: held.gate_name,
        }),
        ValidatedRunEventPayload::NodesReleased(released) => {
            Payload::NodesReleased(run_pb::NodesReleasedEvent {
                node_ids: released.node_ids,
                released_by_user_id: released.released_by,
                source: node_release_source(released.source).to_owned(),
            })
        }
    })
}

fn artifact_written_event(payload: ArtifactWrittenEventPayload) -> run_pb::ArtifactWrittenEvent {
    run_pb::ArtifactWrittenEvent {
        artifact_id: payload.artifact_id,
        tags: payload.tags.unwrap_or_default(),
    }
}

fn attempt_status_event(payload: AttemptStatusEventPayload) -> run_pb::AttemptStatusEvent {
    let outputs = payload
        .outputs
        .into_iter()
        .map(|output| run_pb::AttemptOutput {
            value_kind: output_kind(output.value_kind) as i32,
            output_name: output.output_name,
            execution_output_id: output.execution_output_id.to_string(),
        })
        .collect();
    run_pb::AttemptStatusEvent {
        status: attempt_status(payload.status) as i32,
        message: payload.message,
        resolution_origin: payload
            .resolution
            .map(output_resolution_origin)
            .map(|origin| origin as i32),
        effective_cache_key: payload.effective_cache_key,
        outputs,
    }
}

fn run_status_event(payload: RunStatusEventPayload) -> run_pb::RunStatusEvent {
    let held_node_ids = payload
        .held_nodes
        .map(|held| held.into_keys().collect())
        .unwrap_or_default();
    let pause_gate = payload.pause_gate.map(|gate| run_pb::PauseGateRef {
        gate_id: gate.gate_id,
        gate_firing_id: gate.gate_firing_id,
    });
    run_pb::RunStatusEvent {
        status: run_status(payload.status) as i32,
        message: payload.message,
        is_terminal: payload.is_terminal.unwrap_or(false),
        held_node_ids,
        pause_gate,
        pause_review_id: payload.pause_review_id,
        pause_input_schema_json: payload.pause_input_schema.map(|schema| schema.to_string()),
        capabilities: Some(run_pb::RunCapabilities {
            can_start: payload.lifecycle.capabilities.can_start,
            can_pause: payload.lifecycle.capabilities.can_pause,
            can_resume: payload.lifecycle.capabilities.can_resume,
            can_kill: payload.lifecycle.capabilities.can_kill,
        }),
    }
}

fn gate_event(payload: GateEventPayload) -> run_pb::GateEvent {
    use run_pb::gate_event::Change;
    let change = match payload {
        GateEventPayload::Created(gate) => Change::Created(gate_created_event(gate)),
        GateEventPayload::Fired(gate) => Change::Fired(gate_fired_event(gate)),
        GateEventPayload::BudgetSet(gate) => Change::BudgetSet(run_pb::GateBudgetSetEvent {
            gate_id: gate.gate_id,
            gate_name: gate.gate_name,
            budget_before: Some(gate_budget(gate.budget_before)),
            budget_after: Some(gate_budget(gate.budget_after)),
            active_from_sequence: gate.active_from_sequence.0,
        }),
        GateEventPayload::Retired(gate) => Change::Retired(run_pb::GateRetiredEvent {
            gate_id: gate.gate_id,
            gate_name: gate.gate_name,
            effective_through_sequence: gate.effective_through_sequence.0,
            retired_from_sequence: gate.retired_from_sequence.0,
        }),
        GateEventPayload::Error(error) => Change::Error(run_pb::GateErrorEvent {
            trigger_event_id: error.trigger_event_id.0,
            gate_ids: error
                .gate_ids
                .into_iter()
                .map(|id| id.to_string())
                .collect(),
            failure: Some(crate::application_error::encode_protocol_failure(
                error.failure,
            )),
        }),
        GateEventPayload::Resolved(resolved) => Change::Resolved(run_pb::GateResolvedEvent {
            gate_id: resolved.gate_id,
            gate_name: resolved.gate_name,
            gate_firing_id: resolved.gate_firing_id,
            payload_json: resolved
                .resolution_payload
                .and_then(|value| serde_json::to_string(&value).ok())
                .unwrap_or_default(),
        }),
    };
    run_pb::GateEvent {
        change: Some(change),
    }
}

fn gate_fired_event(payload: GateFiredEventPayload) -> run_pb::GateFiredEvent {
    run_pb::GateFiredEvent {
        gate_id: payload.gate_id,
        gate_firing_id: payload.gate_firing_id,
        gate_name: payload.gate_name,
        trigger_event_id: payload.trigger_event_id.0,
        trigger_run_sequence: payload.trigger_run_sequence.0,
        budget_before: Some(gate_budget(payload.budget_before)),
        budget_after: Some(gate_budget(payload.budget_after)),
        actions: payload
            .actions
            .into_iter()
            .map(|action| run_pb::GateActionResult {
                action: gate_action_kind(action.action) as i32,
                status: gate_action_status(action.status) as i32,
                target_count: action.result.target_count,
                outcome: action.result.outcome,
                delivery: action.result.delivery,
                reason: action.result.reason,
                node_ids: action.result.node_ids.unwrap_or_default(),
                agent_id: action.result.agent_id.map(|id| id.to_string()),
            })
            .collect(),
    }
}

fn placement_queue_depth_event(
    payload: PlacementQueueDepthEventPayload,
) -> run_pb::PlacementQueueDepthEvent {
    run_pb::PlacementQueueDepthEvent {
        compute_pool_id: payload.compute_pool_id,
        attempt_id: payload.attempt_id,
        resource_class: payload.resource_class,
        backends: payload
            .backends
            .into_iter()
            .map(|backend| execution_backend(backend) as i32)
            .collect(),
        queue_depth: payload.queue_depth,
        pool_depth: payload.pool_depth,
        depth_by_backend: payload
            .depth_by_backend
            .into_iter()
            .map(|(backend, depth)| run_pb::BackendDepth {
                backend: execution_backend(backend) as i32,
                depth,
            })
            .collect(),
        enqueued_at: payload.enqueued_at.map(timestamp),
        queue_expires_at: payload.queue_expires_at.map(timestamp),
    }
}

fn gate_created_event(payload: GateCreatedEventPayload) -> run_pb::GateCreatedEvent {
    run_pb::GateCreatedEvent {
        gate_id: payload.gate_id,
        gate_name: payload.gate_name,
        source: gate_source(payload.source) as i32,
        budget: Some(gate_budget(payload.budget)),
        actions: payload
            .actions
            .into_iter()
            .map(gate_created_action)
            .collect(),
    }
}

fn gate_created_action(action: PublicRunEventGateAction) -> run_pb::GateAction {
    use athena_core_control::node_target::NodeTarget;
    use athena_proto::workflow::v1::BlockRef;
    let action = match action {
        PublicRunEventGateAction::Start { action_params } => {
            run_pb::gate_action::Action::Start(run_pb::StartGateAction {
                runs: super::wire_profile::encode_gate_run_targets(
                    action_params
                        .run_ids
                        .map(|ids| ids.into_iter().map(|id| id.to_string()).collect()),
                ),
            })
        }
        PublicRunEventGateAction::Resume { action_params } => {
            run_pb::gate_action::Action::Resume(run_pb::ResumeGateAction {
                runs: super::wire_profile::encode_gate_run_targets(
                    action_params
                        .run_ids
                        .map(|ids| ids.into_iter().map(|id| id.to_string()).collect()),
                ),
            })
        }
        PublicRunEventGateAction::Pause { action_params } => {
            run_pb::gate_action::Action::Pause(run_pb::PauseGateAction {
                runs: super::wire_profile::encode_gate_run_targets(
                    action_params
                        .run_ids
                        .map(|ids| ids.into_iter().map(|id| id.to_string()).collect()),
                ),
            })
        }
        PublicRunEventGateAction::Hold { action_params } => {
            run_pb::gate_action::Action::Hold(run_pb::HoldGateAction {
                runs: super::wire_profile::encode_gate_run_targets(
                    action_params
                        .run_ids
                        .map(|ids| ids.into_iter().map(|id| id.to_string()).collect()),
                ),
                target: Some(match action_params.target {
                    NodeTarget::Node(pattern) => {
                        run_pb::hold_gate_action::Target::Node(pattern.as_str().to_string())
                    }
                    NodeTarget::Block(block) => run_pb::hold_gate_action::Target::Block(BlockRef {
                        repo_url: block.repo_url,
                        block_key: block.block_key,
                    }),
                }),
            })
        }
        PublicRunEventGateAction::Kill { action_params } => {
            run_pb::gate_action::Action::Kill(run_pb::KillGateAction {
                runs: super::wire_profile::encode_gate_run_targets(
                    action_params
                        .run_ids
                        .map(|ids| ids.into_iter().map(|id| id.to_string()).collect()),
                ),
                target: Some(match action_params.target {
                    Some(NodeTarget::Node(pattern)) => {
                        run_pb::kill_gate_action::Target::Node(pattern.as_str().to_string())
                    }
                    Some(NodeTarget::Block(block)) => {
                        run_pb::kill_gate_action::Target::Block(BlockRef {
                            repo_url: block.repo_url,
                            block_key: block.block_key,
                        })
                    }
                    None => run_pb::kill_gate_action::Target::Run(run_pb::KillRun {}),
                }),
            })
        }
        PublicRunEventGateAction::Wake { action_params } => {
            run_pb::gate_action::Action::Wake(run_pb::WakeGateAction {
                context: action_params.context,
                approval_mode: action_params
                    .approval_mode
                    .map(super::wire::encode_agent_approval_mode),
                authority: action_params
                    .authority
                    .map(super::wire::encode_agent_authority),
                target: Some(match (action_params.agent_mode, action_params.agent_id) {
                    (PublicWakeAgentMode::Exact, Some(agent_id)) => {
                        run_pb::wake_gate_action::Target::AgentId(agent_id.to_string())
                    }
                    (mode, _) => {
                        run_pb::wake_gate_action::Target::AgentMode(wake_agent_mode(mode) as i32)
                    }
                }),
                model_selector: action_params.model_selector.map(|selector| {
                    run_pb::WakeModelSelector {
                        model_key: selector.model_key,
                        connection_name: selector.connection,
                    }
                }),
                memory_namespaces: action_params
                    .memory_namespaces
                    .map(|names| athena_proto::common::v1::MemoryNamespaces { names }),
            })
        }
        PublicRunEventGateAction::Webhook { action_params } => {
            run_pb::gate_action::Action::Webhook(run_pb::WebhookGateAction {
                url: action_params.url,
                secret_ref: action_params.secret_ref,
            })
        }
    };
    run_pb::GateAction {
        action: Some(action),
    }
}

fn gate_budget(value: Option<u64>) -> run_pb::GateBudget {
    let budget = match value {
        Some(remaining) => run_pb::gate_budget::Budget::Remaining(remaining),
        None => run_pb::gate_budget::Budget::Unlimited(run_pb::UnlimitedGateBudget {}),
    };
    run_pb::GateBudget {
        budget: Some(budget),
    }
}

pub(super) fn event_type_name(event_type: run_pb::RunEventType) -> Option<&'static str> {
    match event_type {
        run_pb::RunEventType::Metric => Some("metric"),
        run_pb::RunEventType::Progress => Some("progress"),
        run_pb::RunEventType::ArtifactWritten => Some("artifact_written"),
        run_pb::RunEventType::AttemptStatus => Some("attempt_status"),
        run_pb::RunEventType::RunStatus => Some("run_status"),
        run_pb::RunEventType::Log => Some("log"),
        run_pb::RunEventType::Gate => Some("gate"),
        run_pb::RunEventType::PlacementQueueDepth => Some("placement_queue_depth"),
        run_pb::RunEventType::NodesHeld => Some("nodes_held"),
        run_pb::RunEventType::NodesReleased => Some("nodes_released"),
        run_pb::RunEventType::Unspecified => None,
    }
}

fn attempt_status(value: AttemptStatus) -> execution_pb::AttemptStatus {
    match value {
        AttemptStatus::Pending => execution_pb::AttemptStatus::Pending,
        AttemptStatus::PendingPlacement => execution_pb::AttemptStatus::PendingPlacement,
        AttemptStatus::ContextPending => execution_pb::AttemptStatus::ContextPending,
        AttemptStatus::Dispatched => execution_pb::AttemptStatus::Dispatched,
        AttemptStatus::Running => execution_pb::AttemptStatus::Running,
        AttemptStatus::Killing => execution_pb::AttemptStatus::Killing,
        AttemptStatus::Succeeded => execution_pb::AttemptStatus::Succeeded,
        AttemptStatus::Failed => execution_pb::AttemptStatus::Failed,
        AttemptStatus::Skipped => execution_pb::AttemptStatus::Skipped,
        AttemptStatus::Killed => execution_pb::AttemptStatus::Killed,
    }
}

fn run_status(value: RunEventStatus) -> run_pb::RunStatus {
    match value {
        RunEventStatus::Created => run_pb::RunStatus::Created,
        RunEventStatus::Running => run_pb::RunStatus::Running,
        RunEventStatus::Paused => run_pb::RunStatus::Paused,
        RunEventStatus::Killing => run_pb::RunStatus::Killing,
        RunEventStatus::Succeeded => run_pb::RunStatus::Succeeded,
        RunEventStatus::Failed => run_pb::RunStatus::Failed,
        RunEventStatus::Killed => run_pb::RunStatus::Killed,
    }
}

fn output_resolution_origin(value: OutputResolutionOrigin) -> execution_pb::OutputResolutionOrigin {
    match value {
        OutputResolutionOrigin::Executed => execution_pb::OutputResolutionOrigin::Executed,
        OutputResolutionOrigin::Cached => execution_pb::OutputResolutionOrigin::Cached,
        OutputResolutionOrigin::Seeded => execution_pb::OutputResolutionOrigin::Seeded,
    }
}

fn output_kind(value: DurableOutputKind) -> run_pb::OutputValueKind {
    match value {
        DurableOutputKind::Data => run_pb::OutputValueKind::Blob,
        DurableOutputKind::ArtifactRef => run_pb::OutputValueKind::Artifact,
    }
}

fn log_level(value: RunEventLogLevel) -> run_pb::LogLevel {
    match value {
        RunEventLogLevel::Debug => run_pb::LogLevel::Debug,
        RunEventLogLevel::Info => run_pb::LogLevel::Info,
        RunEventLogLevel::Warning => run_pb::LogLevel::Warning,
        RunEventLogLevel::Error => run_pb::LogLevel::Error,
    }
}

fn gate_action_kind(value: GateActionKind) -> run_pb::GateActionKind {
    match value {
        GateActionKind::Start => run_pb::GateActionKind::Start,
        GateActionKind::Resume => run_pb::GateActionKind::Resume,
        GateActionKind::Pause => run_pb::GateActionKind::Pause,
        GateActionKind::Hold => run_pb::GateActionKind::Hold,
        GateActionKind::Kill => run_pb::GateActionKind::Kill,
        GateActionKind::Wake => run_pb::GateActionKind::Wake,
        GateActionKind::Webhook => run_pb::GateActionKind::Webhook,
    }
}

fn gate_action_status(value: GateActionOutcomeStatus) -> run_pb::GateActionStatus {
    match value {
        GateActionOutcomeStatus::Pending => run_pb::GateActionStatus::Pending,
        GateActionOutcomeStatus::Succeeded => run_pb::GateActionStatus::Succeeded,
        GateActionOutcomeStatus::Skipped => run_pb::GateActionStatus::Skipped,
        GateActionOutcomeStatus::Failed => run_pb::GateActionStatus::Failed,
    }
}

fn execution_backend(value: ExecutionBackend) -> execution_pb::ExecutionBackend {
    match value {
        ExecutionBackend::Process => execution_pb::ExecutionBackend::Process,
        ExecutionBackend::Docker => execution_pb::ExecutionBackend::Docker,
        ExecutionBackend::Kubernetes => execution_pb::ExecutionBackend::Kubernetes,
    }
}

fn gate_source(value: RunEventGateSource) -> run_pb::GateSource {
    match value {
        RunEventGateSource::Profile => run_pb::GateSource::Profile,
        RunEventGateSource::Runtime => run_pb::GateSource::Runtime,
    }
}

fn wake_agent_mode(value: PublicWakeAgentMode) -> run_pb::WakeAgentMode {
    match value {
        PublicWakeAgentMode::Exact => run_pb::WakeAgentMode::Exact,
        PublicWakeAgentMode::NewOnce => run_pb::WakeAgentMode::NewOnce,
        PublicWakeAgentMode::NewEach => run_pb::WakeAgentMode::NewEach,
    }
}

fn node_release_source(value: NodeReleaseSource) -> &'static str {
    value.as_str()
}

fn projection_error(message: impl Into<String>) -> ApplicationError {
    ApplicationError::known_internal(format!("Run event projection failed: {}", message.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_gate_actions_keep_reason_and_targets_in_event_reads() {
        let payload = serde_json::json!({
            "change": "fired",
            "gate_id": "gate", "gate_firing_id": "firing", "gate_name": "Stop training",
            "trigger_event_id": "1", "trigger_run_sequence": "1",
            "budget_before": 2, "budget_after": 1,
            "actions": [{"action": "kill", "status": "failed", "result": {
                "reason": "Unknown nodes: [\"sensor-a\"]", "node_ids": ["sensor-a"]
            }}]
        });
        let ValidatedRunEventPayload::Gate(GateEventPayload::Fired(fired)) =
            ValidatedRunEventPayload::parse("gate", &payload).unwrap()
        else {
            panic!("gate event")
        };
        let encoded = gate_fired_event(fired);
        assert_eq!(
            encoded.actions[0].status,
            run_pb::GateActionStatus::Failed as i32
        );
        assert_eq!(
            encoded.actions[0].reason.as_deref(),
            Some("Unknown nodes: [\"sensor-a\"]")
        );
        assert_eq!(encoded.actions[0].node_ids, ["sensor-a"]);
    }

    #[test]
    fn gate_events_preserve_target_and_delivered_agent_ids() {
        let agent_id = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
        let created: GateCreatedEventPayload = serde_json::from_value(serde_json::json!({
            "gate_id": "gate", "gate_name": "Review", "source": "runtime", "budget": 1,
            "actions": [{"action": "wake", "action_params": {
                "context": "Inspect", "agent_mode": "exact", "agent_id": agent_id
            }}]
        }))
        .unwrap();
        let encoded = gate_created_event(created);
        let Some(run_pb::gate_action::Action::Wake(wake)) = &encoded.actions[0].action else {
            panic!("wake action");
        };
        assert_eq!(
            wake.target,
            Some(run_pb::wake_gate_action::Target::AgentId(
                agent_id.to_string()
            ))
        );

        let fired: GateFiredEventPayload = serde_json::from_value(serde_json::json!({
            "gate_id": "gate", "gate_firing_id": "firing", "gate_name": "Review",
            "trigger_event_id": "1", "trigger_run_sequence": "1",
            "budget_before": 1, "budget_after": 0,
            "actions": [{"action": "wake", "status": "succeeded", "result": {
                "delivery": "enqueued", "agent_id": agent_id
            }}]
        }))
        .unwrap();
        assert_eq!(
            gate_fired_event(fired).actions[0].agent_id.as_deref(),
            Some(agent_id)
        );
    }

    fn lifecycle() -> Value {
        serde_json::json!({
            "display_status": "running",
            "display_label": "Running",
            "display_tone": "active",
            "capabilities": {
                "can_start": false,
                "can_pause": true,
                "can_resume": false,
                "can_kill": true
            },
            "blocked_reason": null
        })
    }

    #[test]
    fn every_payload_accepted_by_the_canonical_owner_projects_to_proto() {
        let cases = [
            (
                "metric",
                serde_json::json!({
                    "value": 0.5
                }),
            ),
            ("progress", serde_json::json!({"current": 1, "total": 4})),
            (
                "artifact_written",
                serde_json::json!({"artifact_id": "artifact-1", "tags": []}),
            ),
            (
                "attempt_status",
                serde_json::json!({
                    "status": "succeeded", "resolution": "executed",
                    "outputs": [{
                        "output_name": "result",
                        "execution_output_id": "11111111-2222-3333-8444-555555555555",
                        "value_kind": "data"
                    }]
                }),
            ),
            (
                "run_status",
                serde_json::json!({
                    "status": "running", "is_terminal": false, "lifecycle": lifecycle()
                }),
            ),
            (
                "log",
                serde_json::json!({"message": "started", "level": "info", "source": "trainer"}),
            ),
            (
                "gate",
                serde_json::json!({"change": "fired",
                    "gate_id": "gate-1", "gate_firing_id": "firing-1", "gate_name": "review",
                    "trigger_event_id": "41", "trigger_run_sequence": "9",
                    "budget_before": 1, "budget_after": 0,
                    "actions": [{"action": "pause", "status": "succeeded", "result": {"outcome": "paused"}}]
                }),
            ),
            (
                "gate",
                serde_json::json!({"change": "error", "gate_ids": [], "trigger_event_id": "41",
                "failure": {"kind": "internal", "code": "gate_evaluation_failed", "message": "Invalid gate graph", "retryable": false, "certainty": "known"}}),
            ),
            (
                "placement_queue_depth",
                serde_json::json!({
                    "compute_pool_id": "pool-1", "attempt_id": "attempt-1", "node_id": "train",
                    "resource_class": "gpu", "backends": ["docker"], "queue_depth": 2,
                    "pool_depth": 5, "depth_by_backend": {"docker": 2},
                    "enqueued_at": "2026-07-30T12:00:00Z", "queue_expires_at": null
                }),
            ),
            (
                "gate",
                serde_json::json!({"change": "created",
                    "gate_id": "gate-1", "gate_name": "review", "source": "runtime", "budget": 1,
                    "actions": [{"action": "wake", "action_params": {"context": "Inspect", "agent_mode": "exact"}}]
                }),
            ),
            (
                "gate",
                serde_json::json!({"change": "budget_set",
                    "gate_id": "gate-1", "gate_name": "review", "budget_before": null,
                    "budget_after": 1, "active_from_sequence": "42"
                }),
            ),
            (
                "gate",
                serde_json::json!({"change": "retired",
                    "gate_id": "gate-1", "gate_name": "review",
                    "effective_through_sequence": "42", "retired_from_sequence": "43"
                }),
            ),
            (
                "nodes_held",
                serde_json::json!({
                    "node_ids": ["node-1"], "gate_id": "gate-1",
                    "gate_firing_id": "firing-1", "gate_name": "review"
                }),
            ),
            (
                "nodes_released",
                serde_json::json!({"node_ids": ["node-1"], "source": "agent"}),
            ),
        ];

        for (event_type, payload) in cases {
            ValidatedRunEventPayload::parse(event_type, &payload)
                .unwrap_or_else(|error| panic!("fixture must validate: {event_type}: {error}"));
            event_payload(event_type, &payload)
                .unwrap_or_else(|error| panic!("fixture must project: {event_type}: {error:?}"));
        }
    }

    #[test]
    fn custom_event_payloads_have_no_wire_escape_hatch() {
        let error = event_payload(
            "custom_runtime_probe",
            &serde_json::json!({"anything": "json"}),
        )
        .expect_err("custom events must not project into the public Run API");

        assert!(error
            .failure
            .message
            .contains("unsupported durable run event type \"custom_runtime_probe\""));
    }
}
