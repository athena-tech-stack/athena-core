//! Native gate state projected into the shared Protobuf contract.

use athena_core_control::{
    gate_predicate_display, gate_predicate_summary, GateActionDefinition, GateActionKind,
    GatePredicateDisplayNode, GatePredicateDisplayReference,
};
use athena_core_control_service::store::{
    GateFiringHistoryActionRow, GateFiringHistoryPage, GateFiringHistoryRow, GateProjectionRow,
    GateWakeTargetMode,
};
use athena_proto::{run::v1 as pb, workflow::v1 as workflow};
use serde_json::Value;

use crate::{
    run_api::{encode_gate_action, encode_gate_predicate, encode_run_event, proto_timestamp},
    ApplicationError,
};

pub(crate) fn gate_response(gate: GateProjectionRow) -> Result<pb::Gate, ApplicationError> {
    let predicate_summary = gate_predicate_summary(&gate.predicate);
    let predicate_display = display_node(gate_predicate_display(&gate.predicate));
    let actions = gate
        .actions
        .iter()
        .map(|action| {
            let mut value = action.to_value();
            if matches!(action, GateActionDefinition::Wake { .. }) {
                let params = value["action_params"].as_object_mut().ok_or_else(|| {
                    ApplicationError::known_internal("stored gate wake has no action parameters")
                })?;
                match gate.wake_target_mode.as_ref().ok_or_else(|| {
                    ApplicationError::known_internal("stored gate wake has no target mode")
                })? {
                    GateWakeTargetMode::Exact => {
                        if let Some(id) = gate.wake_target_agent_id {
                            params.insert("agent_id".into(), id.to_string().into());
                        } else {
                            params.insert("agent_mode".into(), "exact".into());
                        }
                    }
                    GateWakeTargetMode::NewOnce => {
                        params.insert("agent_mode".into(), "new_once".into());
                    }
                    GateWakeTargetMode::NewEach => {
                        params.insert("agent_mode".into(), "new_each".into());
                    }
                }
            }
            encode_gate_action(&value, "Gate.actions")
        })
        .collect::<Result<Vec<_>, _>>()?;
    let source = match gate.source.as_str() {
        "profile" => pb::GateSource::Profile,
        "runtime" => pb::GateSource::Runtime,
        other => {
            return Err(ApplicationError::known_internal(format!(
                "invalid gate source {other:?}"
            )))
        }
    };
    Ok(pb::Gate {
        id: gate.gate_id.to_string(),
        run_id: gate.run_id.to_string(),
        definition: Some(pb::GateDefinition {
            name: gate.name,
            description: gate.description,
            predicate: Some(encode_gate_predicate(
                &gate.predicate.to_value(),
                "Gate.predicate",
            )?),
            actions,
            budget: Some(budget(gate.budget)?),
            input_schema_json: gate
                .input_schema
                .map(|schema| serde_json::to_string(&schema))
                .transpose()
                .map_err(|error| {
                    ApplicationError::known_internal(format!(
                        "failed to serialize gate input_schema: {error}"
                    ))
                })?,
        }),
        source: source as i32,
        active_from_sequence: sequence(gate.active_from_sequence)?,
        retired_from_sequence: gate.retired_from_sequence.map(sequence).transpose()?,
        created_at: Some(proto_timestamp(gate.created_at)),
        updated_at: Some(proto_timestamp(gate.updated_at)),
        created_by: gate.created_by.map(|id| id.to_string()),
        predicate_summary,
        predicate_display: Some(predicate_display),
        resolved_wake_agent_id: gate.wake_target_agent_id.map(|id| id.to_string()),
    })
}

fn display_node(node: GatePredicateDisplayNode) -> pb::GatePredicateDisplayNode {
    pb::GatePredicateDisplayNode {
        label: node.label,
        detail: node.detail,
        reference: node.reference.map(|reference| match reference {
            GatePredicateDisplayReference::Block(block) => {
                pb::gate_predicate_display_node::Reference::Block(workflow::BlockRef {
                    repo_url: block.repo_url,
                    block_key: block.block_key,
                })
            }
            GatePredicateDisplayReference::GateId(id) => {
                pb::gate_predicate_display_node::Reference::GateId(id)
            }
        }),
        children: node.children.into_iter().map(display_node).collect(),
    }
}

pub(crate) fn gate_list_response(
    gates: Vec<GateProjectionRow>,
) -> Result<pb::GateList, ApplicationError> {
    Ok(pb::GateList {
        total: gates.len() as u64,
        has_more: false,
        gates: gates
            .into_iter()
            .map(gate_response)
            .collect::<Result<Vec<_>, _>>()?,
    })
}

pub(crate) fn gate_firing_list_response(
    page: GateFiringHistoryPage,
) -> Result<pb::GateFiringList, ApplicationError> {
    Ok(pb::GateFiringList {
        firings: page
            .firings
            .into_iter()
            .map(firing)
            .collect::<Result<Vec<_>, _>>()?,
        has_more: page.has_more,
        next_before_sequence: page.next_before_sequence.map(sequence).transpose()?,
    })
}

fn firing(row: GateFiringHistoryRow) -> Result<pb::GateFiring, ApplicationError> {
    Ok(pb::GateFiring {
        firing_id: row.firing_id.to_string(),
        gate_id: row.gate_id.to_string(),
        trigger_event: Some(encode_run_event(row.trigger_event)?),
        budget_before: Some(budget(row.budget_before)?),
        budget_after: Some(budget(row.budget_after)?),
        fired_at: Some(proto_timestamp(row.fired_at)),
        decisions: row
            .decisions
            .into_iter()
            .map(|decision| pb::GateFiringDecision {
                run_id: decision.run_id.map(|id| id.to_string()),
                node_ids: decision.node_ids,
                input_json: decision.input.map(|input| input.to_string()),
                resolved_at: Some(proto_timestamp(decision.resolved_at)),
            })
            .collect(),
        resolved_at: row.resolved_at.map(proto_timestamp),
        has_open_reviews: row.has_open_reviews,
        actions: row
            .actions
            .into_iter()
            .map(firing_action)
            .collect::<Result<Vec<_>, _>>()?,
    })
}

fn firing_action(
    row: GateFiringHistoryActionRow,
) -> Result<pb::GateFiringAction, ApplicationError> {
    Ok(pb::GateFiringAction {
        action_index: u32::try_from(row.action_index)
            .map_err(|_| ApplicationError::known_internal("gate action index overflows"))?,
        result: Some(action_result(row.action, &row.status, row.result, true)?),
        run_results: row
            .run_results
            .into_iter()
            .map(|target| {
                Ok(pb::GateRunActionResult {
                    run_id: target.run_id.to_string(),
                    result: Some(action_result(
                        row.action,
                        &target.status,
                        target.result,
                        false,
                    )?),
                })
            })
            .collect::<Result<Vec<_>, ApplicationError>>()?,
    })
}

fn action_result(
    action: GateActionKind,
    status: &str,
    result: Value,
    allow_wake_destination: bool,
) -> Result<pb::GateActionResult, ApplicationError> {
    let action_kind = match action {
        GateActionKind::Start => pb::GateActionKind::Start,
        GateActionKind::Resume => pb::GateActionKind::Resume,
        GateActionKind::Pause => pb::GateActionKind::Pause,
        GateActionKind::Hold => pb::GateActionKind::Hold,
        GateActionKind::Kill => pb::GateActionKind::Kill,
        GateActionKind::Wake => pb::GateActionKind::Wake,
        GateActionKind::Webhook => pb::GateActionKind::Webhook,
    };
    let status = match status {
        "pending" => pb::GateActionStatus::Pending,
        "succeeded" => pb::GateActionStatus::Succeeded,
        "skipped" => pb::GateActionStatus::Skipped,
        "failed" => pb::GateActionStatus::Failed,
        other => {
            return Err(ApplicationError::known_internal(format!(
                "invalid gate action status {other:?}"
            )))
        }
    };
    let result = result
        .as_object()
        .ok_or_else(|| ApplicationError::known_internal("stored gate result must be an object"))?;
    // Stored delivery diagnostics may contain private routing state. Only the
    // public result fields enter the shared message; per-Run controls never
    // acquire Agent visibility through a nested result.
    let fields = if action == GateActionKind::Wake {
        if allow_wake_destination {
            &["delivery", "reason", "agent_id"][..]
        } else {
            &["delivery", "reason"][..]
        }
    } else {
        &["target_count", "outcome", "delivery", "reason", "node_ids"][..]
    };
    let public = fields
        .iter()
        .filter_map(|key| {
            result
                .get(*key)
                .map(|value| (key.to_string(), value.clone()))
        })
        .collect();
    let body: athena_core_control::run_events::GateActionResultBody =
        serde_json::from_value(Value::Object(public)).map_err(|error| {
            ApplicationError::known_internal(format!("invalid stored gate result: {error}"))
        })?;
    Ok(pb::GateActionResult {
        action: action_kind as i32,
        status: status as i32,
        outcome: body.outcome,
        delivery: body.delivery,
        reason: body.reason,
        node_ids: body.node_ids.unwrap_or_default(),
        agent_id: body.agent_id.map(|id| id.to_string()),
        target_count: body.target_count,
    })
}

pub(super) fn budget(value: Option<i64>) -> Result<pb::GateBudget, ApplicationError> {
    Ok(pb::GateBudget {
        budget: Some(match value {
            Some(value) => pb::gate_budget::Budget::Remaining(sequence(value)?),
            None => pb::gate_budget::Budget::Unlimited(pb::UnlimitedGateBudget {}),
        }),
    })
}

fn sequence(value: i64) -> Result<u64, ApplicationError> {
    u64::try_from(value)
        .map_err(|_| ApplicationError::known_internal("negative gate sequence or budget"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::{normalize_gate_actions, GatePredicate};
    use athena_core_control_service::store::EventProjectionRow;
    use chrono::{DateTime, Utc};
    use serde_json::json;
    use uuid::Uuid;

    fn projection(budget: Option<i64>, retired_from_sequence: Option<i64>) -> GateProjectionRow {
        let created_at = DateTime::parse_from_rfc3339("2026-06-26T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        GateProjectionRow {
            gate_id: Uuid::parse_str("22222222-2222-3333-4444-555555555555").unwrap(),
            run_id: Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap(),
            created_by: Some(Uuid::parse_str("99999999-2222-3333-4444-555555555555").unwrap()),
            name: "review".to_string(),
            description: None,
            predicate: GatePredicate::from_value(json!({
                "type": "attempt_status",
                "status": "failed",
                "node": "train"
            }))
            .unwrap(),
            actions: normalize_gate_actions(&[json!({
                "action": "hold",
                "action_params": {"node": "train"}
            })])
            .unwrap(),
            wake_target_mode: None,
            wake_target_agent_id: None,
            budget,
            input_schema: None,
            source: "runtime".to_string(),
            active_from_sequence: 4,
            retired_from_sequence,
            created_at,
            updated_at: created_at,
        }
    }

    #[test]
    fn gate_projection_carries_budget_lifecycle_and_server_display() {
        for remaining in [None, Some(0), Some(1)] {
            let row = projection(remaining, Some(9));
            let projected = gate_response(row.clone()).unwrap();
            assert_eq!(projected.id, row.gate_id.to_string());
            assert_eq!(projected.retired_from_sequence, Some(9));
            assert_eq!(
                projected.definition.as_ref().unwrap().budget,
                Some(budget(remaining).unwrap())
            );
            let display = projected.predicate_display.as_ref().unwrap();
            assert_eq!(display.label, "train");
            assert_eq!(display.detail.as_deref(), Some("failed"));
            let json = athena_proto::json::to_value(&projected).unwrap();
            assert_eq!(
                athena_proto::json::from_value::<pb::Gate>(json).unwrap(),
                projected
            );
        }
    }

    #[test]
    fn wake_projection_preserves_lazy_mode_and_resolved_destination_separately() {
        let agent_id = Uuid::new_v4();
        for (mode, target) in [
            (GateWakeTargetMode::Exact, Some(agent_id)),
            (GateWakeTargetMode::Exact, None),
            (GateWakeTargetMode::NewOnce, None),
            (GateWakeTargetMode::NewOnce, Some(agent_id)),
            (GateWakeTargetMode::NewEach, None),
        ] {
            let mut row = projection(Some(1), None);
            row.actions = normalize_gate_actions(&[
                json!({"action":"wake", "action_params":{"context":"inspect"}}),
            ])
            .unwrap();
            row.wake_target_mode = Some(mode.clone());
            row.wake_target_agent_id = target;
            let projected = gate_response(row).unwrap();
            assert_eq!(
                projected.resolved_wake_agent_id,
                target.map(|id| id.to_string())
            );
            let Some(pb::gate_action::Action::Wake(wake)) =
                projected.definition.unwrap().actions[0].action.clone()
            else {
                panic!("expected wake")
            };
            assert_eq!(wake.context, "inspect");
            match (mode, target) {
                (GateWakeTargetMode::Exact, Some(id)) => assert_eq!(
                    wake.target,
                    Some(pb::wake_gate_action::Target::AgentId(id.to_string()))
                ),
                (GateWakeTargetMode::Exact, None) => assert_eq!(
                    wake.target,
                    Some(pb::wake_gate_action::Target::AgentMode(
                        pb::WakeAgentMode::Exact as i32
                    ))
                ),
                (GateWakeTargetMode::NewOnce, _) => assert_eq!(
                    wake.target,
                    Some(pb::wake_gate_action::Target::AgentMode(
                        pb::WakeAgentMode::NewOnce as i32
                    ))
                ),
                (GateWakeTargetMode::NewEach, _) => assert_eq!(
                    wake.target,
                    Some(pb::wake_gate_action::Target::AgentMode(
                        pb::WakeAgentMode::NewEach as i32
                    ))
                ),
            }
        }
        let mut corrupt = projection(Some(1), None);
        corrupt.actions = normalize_gate_actions(&[
            json!({"action":"wake", "action_params":{"context":"inspect"}}),
        ])
        .unwrap();
        assert!(gate_response(corrupt).is_err());
    }

    #[test]
    fn firing_projection_keeps_exact_cursors_and_only_public_delivery_fields() {
        let created_at = Utc::now();
        let agent_id = Uuid::new_v4();
        let sequence = 9_007_199_254_740_993_i64;
        let page = GateFiringHistoryPage {
            firings: vec![GateFiringHistoryRow {
                firing_id: Uuid::new_v4(),
                gate_id: Uuid::new_v4(),
                trigger_event: EventProjectionRow {
                    id: 41,
                    run_id: Uuid::new_v4(),
                    run_sequence: sequence,
                    execution_attempt_id: None,
                    event_type: "run_status".into(),
                    event_name: Some("run_status".into()),
                    node_id: None,
                    payload: json!({"status":"failed", "is_terminal":true, "lifecycle": {
                        "display_status":"failed", "display_label":"Failed", "display_tone":"error",
                        "capabilities":{"can_start":false,"can_pause":false,"can_resume":false,"can_kill":false}
                    }}),
                    created_at,
                },
                budget_before: Some(1),
                budget_after: Some(0),
                fired_at: created_at,
                decisions: Vec::new(),
                resolved_at: None,
                has_open_reviews: false,
                actions: vec![GateFiringHistoryActionRow {
                    run_results: vec![],
                    action_index: 0,
                    action: GateActionKind::Wake,
                    status: "succeeded".into(),
                    result: json!({
                        "delivery":"enqueued", "agent_id":agent_id,
                        "live_routes":[{"private":true}], "session_id":"private-session",
                    }),
                }],
            }],
            has_more: true,
            next_before_sequence: Some(sequence),
        };
        let projected = gate_firing_list_response(page).unwrap();
        let wire = athena_proto::json::to_value(&projected).unwrap();
        assert_eq!(wire["nextBeforeSequence"], sequence.to_string());
        assert_eq!(
            wire["firings"][0]["triggerEvent"]["runSequence"],
            sequence.to_string()
        );
        let result = projected.firings[0].actions[0].result.as_ref().unwrap();
        assert_eq!(
            result.agent_id.as_deref(),
            Some(agent_id.to_string().as_str())
        );
        assert_eq!(result.delivery.as_deref(), Some("enqueued"));
        assert!(!wire.to_string().contains("private"));
        let control = action_result(
            GateActionKind::Hold,
            "succeeded",
            json!({"node_ids":["train"], "agent_id":agent_id}),
            false,
        )
        .unwrap();
        assert_eq!(control.node_ids, vec!["train"]);
        assert_eq!(control.agent_id, None);
        assert!(action_result(
            GateActionKind::Hold,
            "succeeded",
            json!({"node_ids":"train"}),
            false
        )
        .is_err());
    }
}
