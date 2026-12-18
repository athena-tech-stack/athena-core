//! Canonical wire projections shared by every HTTP and durable transcript adapter.
//!
//! These helpers own semantic presentation decisions. Transport adapters may wrap
//! the returned values in route-specific envelopes, but must not reinterpret them.

use serde::Serialize;
use serde_json::{json, Value};

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct EventDisplayProjection {
    pub category: String,
    pub severity: &'static str,
    pub summary: String,
    pub detail: Option<String>,
    pub payload: Value,
}

pub fn event_display_projection(
    event_type: &str,
    event_name: Option<&str>,
    payload: &Value,
) -> EventDisplayProjection {
    let payload_object = payload.as_object();
    let category = if event_type == "artifact_written" {
        "artifact".to_string()
    } else {
        event_type.to_string()
    };
    let mut severity = event_display_severity(event_type, payload);
    let mut detail = None;
    let mut display_payload = json!({});

    let gate = (event_type == "gate")
        .then(|| crate::run_events::ValidatedRunEventPayload::parse(event_type, payload).ok())
        .flatten();
    let summary = if let Some(crate::run_events::ValidatedRunEventPayload::Gate(gate)) = gate {
        use crate::run_events::GateEventPayload;
        match gate {
            GateEventPayload::Created(gate) => format!("{} created", gate.gate_name),
            GateEventPayload::BudgetSet(gate) => format!("{} budget set", gate.gate_name),
            GateEventPayload::Retired(gate) => format!("{} retired", gate.gate_name),
            GateEventPayload::Resolved(gate) => format!("{} resolved", gate.gate_name),
            GateEventPayload::Error(error) => {
                severity = "error";
                error.failure.message
            }
            GateEventPayload::Fired(fired) => {
                let failures = fired
                    .actions
                    .iter()
                    .filter(|action| {
                        action.status == crate::run_events::GateActionOutcomeStatus::Failed
                    })
                    .map(|action| match &action.result.reason {
                        Some(reason) => format!("{} failed: {reason}", action.action.as_str()),
                        None => format!("{} failed", action.action.as_str()),
                    })
                    .collect::<Vec<_>>();
                if failures.is_empty() {
                    severity = "warning";
                    fired.gate_name
                } else {
                    severity = "error";
                    format!("{} — {}", fired.gate_name, failures.join("; "))
                }
            }
        }
    } else if event_type == "log"
        && payload_object
            .and_then(|payload| payload.get("message"))
            .is_some()
    {
        let level = payload_object
            .and_then(|payload| payload.get("level"))
            .and_then(Value::as_str)
            .unwrap_or("info")
            .to_uppercase();
        let message = payload_object
            .and_then(|payload| payload.get("message"))
            .map(json_value_text)
            .unwrap_or_default();
        if level == "ERROR" {
            detail = payload_object
                .and_then(|payload| payload.get("traceback"))
                .map(json_value_text)
                .filter(|value| !value.is_empty());
        }
        format!("[{level}] {message}")
    } else if event_type == "metric"
        && payload_object
            .and_then(|payload| payload.get("value"))
            .is_some()
    {
        let name = event_name.unwrap_or("metric");
        let value = payload_object
            .and_then(|payload| payload.get("value"))
            .cloned()
            .unwrap_or(Value::Null);
        display_payload = json!({"name": name, "value": value.clone()});
        format!("{name}: {}", json_value_text(&value))
    } else if event_type == "placement_queue_depth" {
        let queue_depth = payload_object
            .and_then(|payload| payload.get("queue_depth"))
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let resource_class = payload_object
            .and_then(|payload| payload.get("resource_class"))
            .map(json_value_text)
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "work".to_string());
        let resource_label = resource_class.to_ascii_uppercase();
        let task_label = if queue_depth == 1 { "task" } else { "tasks" };
        format!("Placement queue: {queue_depth} queued {resource_label} {task_label}")
    } else if event_type == "run_resumed" {
        if payload_object
            .and_then(|payload| payload.get("source"))
            .and_then(Value::as_str)
            == Some("agent")
        {
            "Run resumed by agent".to_string()
        } else {
            "Run resumed".to_string()
        }
    } else if payload_object
        .and_then(|payload| payload.get("status"))
        .is_some()
    {
        let name = event_name.unwrap_or("status");
        let status = payload_object
            .and_then(|payload| payload.get("status"))
            .map(json_value_text)
            .unwrap_or_default();
        format!("{name}: {status}")
    } else if payload_object
        .and_then(|payload| payload.get("artifact_id"))
        .is_some()
    {
        let prefix = event_name
            .map(|name| format!("{name}: "))
            .unwrap_or_default();
        let artifact_id = payload_object
            .and_then(|payload| payload.get("artifact_id"))
            .map(json_value_text)
            .unwrap_or_default();
        let preview: String = artifact_id.chars().take(8).collect();
        display_payload = json!({"artifact_id": artifact_id});
        format!("{prefix}Artifact {preview}...")
    } else if payload_object
        .and_then(|payload| payload.get("current"))
        .is_some()
        && payload_object
            .and_then(|payload| payload.get("total"))
            .is_some()
    {
        let current = payload_object
            .and_then(|payload| payload.get("current"))
            .map(json_value_text)
            .unwrap_or_default();
        let total = payload_object
            .and_then(|payload| payload.get("total"))
            .map(json_value_text)
            .unwrap_or_default();
        format!("Progress: {current}/{total}")
    } else if let Some(event_name) = event_name {
        event_name.to_string()
    } else {
        serde_json::to_string(payload).unwrap_or_else(|_| "{}".to_string())
    };

    EventDisplayProjection {
        category,
        severity,
        summary,
        detail,
        payload: display_payload,
    }
}

fn event_display_severity(event_type: &str, payload: &Value) -> &'static str {
    let payload_object = payload.as_object();
    if event_type == "log" {
        match payload_object
            .and_then(|payload| payload.get("level"))
            .and_then(Value::as_str)
            .unwrap_or("info")
            .to_lowercase()
            .as_str()
        {
            "debug" => return "debug",
            "warning" => return "warning",
            "error" => return "error",
            _ => {}
        }
    }
    if matches!(event_type, "attempt_status" | "run_status") {
        match payload_object
            .and_then(|payload| payload.get("status"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_lowercase()
            .as_str()
        {
            "failed" => return "error",
            "succeeded" => return "success",
            "paused" | "killing" | "killed" => return "warning",
            _ => {}
        }
    }
    if event_type == "nodes_held" {
        return "warning";
    }
    "info"
}

fn json_value_text(value: &Value) -> String {
    match value {
        Value::Null => "None".to_string(),
        Value::String(value) => value.clone(),
        Value::Bool(value) => value.to_string(),
        Value::Number(value) => value.to_string(),
        value => serde_json::to_string(value).unwrap_or_default(),
    }
}

pub fn gate_action_label(action: &str) -> String {
    action.replace('_', " ")
}

pub fn workspace_status_label(status: &str) -> String {
    match status {
        "connected" => "Connected".to_string(),
        "reconnecting" => "Reconnecting".to_string(),
        "disconnected" => "Disconnected".to_string(),
        other => {
            let spaced = other.replace('_', " ");
            let mut chars = spaced.chars();
            match chars.next() {
                Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
                None => spaced,
            }
        }
    }
}

pub struct ToolResultProjectionInputs<'a> {
    pub tool_index: i32,
    pub tool_use_id: Option<&'a str>,
    pub tool_name: &'a str,
    pub tool_input: &'a Value,
    pub invocation_meta: &'a Value,
    pub routing_facts: &'a Value,
    pub output: &'a Value,
    pub is_error: bool,
    pub status: &'a str,
}

/// Public dispatch label derived from the intrinsic executor policy. Concrete
/// attachment/compute-endpoint selection remains in routing_facts.
pub fn tool_dispatch_kind(invocation_meta: &Value) -> Option<&'static str> {
    match invocation_meta
        .get("executor_surface")
        .and_then(Value::as_str)
    {
        Some("session_server") => Some("session"),
        Some("daemon") => Some("daemon"),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ToolResultProjection {
    pub result_block: Value,
    pub item_payload: Value,
}

pub fn tool_result_projection(inputs: ToolResultProjectionInputs<'_>) -> ToolResultProjection {
    let routing_facts = crate::ToolRoutingFacts::from_value(inputs.routing_facts)
        .expect("durable tool result routing facts must remain canonical");
    let compute_endpoint_id = routing_facts
        .compute_endpoint_id()
        .expect("durable tool result target must remain unambiguous");
    let model_tool_format = inputs
        .routing_facts
        .get("model_tool_format")
        .and_then(Value::as_str)
        .unwrap_or("function");
    let content = match inputs.output {
        Value::String(content) => content.clone(),
        output => crate::canonical_json_string(output)
            .expect("session tool JSON values must serialize canonically"),
    };
    let mut result_block = json!({
        "type": "tool_result",
        "tool_use_id": inputs.tool_use_id,
        "name": inputs.tool_name,
        "content": content.clone(),
        "is_error": inputs.is_error,
        "status": inputs.status,
    });
    let response_payload = match inputs.output {
        Value::Object(_) => inputs.output.clone(),
        output => json!({"value": output}),
    };
    let mut item_payload = json!({
        "tool_index": inputs.tool_index,
        "tool_use_id": inputs.tool_use_id,
        "name": inputs.tool_name,
        "content": content,
        "is_error": inputs.is_error,
        "dispatch_kind": tool_dispatch_kind(inputs.invocation_meta),
        "compute_endpoint_id": compute_endpoint_id,
        "request_payload": {"input": inputs.tool_input},
        "response_payload": response_payload,
        "status": inputs.status,
    });
    if model_tool_format != "function" {
        result_block["model_tool_format"] = Value::String(model_tool_format.to_string());
        item_payload["model_tool_format"] = Value::String(model_tool_format.to_string());
    }
    ToolResultProjection {
        result_block,
        item_payload,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_gate_actions_are_visible_in_the_canonical_event_summary() {
        let payload = json!({
            "change": "fired",
            "gate_id": "gate", "gate_firing_id": "firing", "gate_name": "Stop training",
            "trigger_event_id": "1", "trigger_run_sequence": "1",
            "budget_before": 2, "budget_after": 1,
            "actions": [
                {"action": "kill", "status": "failed", "result": {
                    "reason": "Unknown nodes: [\"sensor-a\"]", "node_ids": ["sensor-a"]
                }},
                {"action": "wake", "status": "succeeded", "result": {"delivery": "queued"}}
            ]
        });
        let display = event_display_projection("gate", Some("Stop training"), &payload);
        assert_eq!(
            display.summary,
            "Stop training — kill failed: Unknown nodes: [\"sensor-a\"]"
        );
        assert_eq!(display.severity, "error");
    }

    #[test]
    fn placement_queue_summary_counts_queued_tasks() {
        assert_eq!(
            event_display_projection(
                "placement_queue_depth",
                None,
                &json!({"queue_depth": 1, "resource_class": "cpu"}),
            )
            .summary,
            "Placement queue: 1 queued CPU task"
        );
        assert_eq!(
            event_display_projection(
                "placement_queue_depth",
                None,
                &json!({"queue_depth": 2, "resource_class": "gpu"}),
            )
            .summary,
            "Placement queue: 2 queued GPU tasks"
        );
    }

    #[test]
    fn resumed_event_summary_is_canonical_for_every_adapter() {
        assert_eq!(
            event_display_projection("run_resumed", None, &json!({"source": "agent"})).summary,
            "Run resumed by agent"
        );
        assert_eq!(
            event_display_projection("run_resumed", None, &json!({})).summary,
            "Run resumed"
        );
    }

    #[test]
    fn tool_result_projection_normalizes_structured_json() {
        let compute_endpoint_id = uuid::Uuid::new_v4();
        let attachment_id = uuid::Uuid::new_v4();
        let routing_facts = crate::ToolRoutingFacts {
            actor: crate::ToolActorRoute {
                session_id: uuid::Uuid::new_v4(),
                transcript_id: uuid::Uuid::new_v4(),
                user_id: uuid::Uuid::new_v4(),
            },
            target_attachment_id: Some(attachment_id),
            attachment_snapshot: vec![crate::SessionAttachmentRoute {
                attachment_id,
                workspace_id: uuid::Uuid::new_v4(),
                selection_version: 1,
                authoring_context_id: uuid::Uuid::new_v4(),
                repo_id: "github.com/athena/repo".to_string(),
                branch_name: "main".to_string(),
                published_head_sha: Some("a".repeat(40)),
                materialization_binding_id: Some(uuid::Uuid::new_v4()),
                compute_endpoint_id: Some(compute_endpoint_id),
                connection_generation: Some(1),
                target_kind: Some("managed_worktree".to_string()),
                worktree_path: Some("/tmp/worktree".to_string()),
            }],
            routing_error: None,
            input_error: None,
            model_tool_format: "custom".to_string(),
        }
        .into_value();
        let projection = tool_result_projection(ToolResultProjectionInputs {
            tool_index: 2,
            tool_use_id: Some("tool-2"),
            tool_name: "read",
            tool_input: &json!({"path": "README.md"}),
            invocation_meta: &json!({"executor_surface": "session_server"}),
            routing_facts: &routing_facts,
            output: &json!([1, 2]),
            is_error: false,
            status: "completed",
        });
        assert_eq!(
            projection.item_payload["response_payload"],
            json!({"value": [1, 2]})
        );
        assert_eq!(projection.result_block["content"], "[1,2]");
        assert_eq!(projection.item_payload["content"], "[1,2]");
        assert_eq!(projection.result_block["model_tool_format"], "custom");
        assert_eq!(
            projection.item_payload["compute_endpoint_id"],
            compute_endpoint_id.to_string()
        );

        let object = json!({"z": 1, "a": 2});
        let projection = tool_result_projection(ToolResultProjectionInputs {
            tool_index: 3,
            tool_use_id: Some("tool-3"),
            tool_name: "read",
            tool_input: &json!({}),
            invocation_meta: &json!({"executor_surface": "session_server"}),
            routing_facts: &routing_facts,
            output: &object,
            is_error: false,
            status: "completed",
        });
        assert_eq!(projection.result_block["content"], r#"{"a":2,"z":1}"#);
        assert_eq!(projection.item_payload["response_payload"], object);
    }

    #[test]
    fn tool_result_projection_keeps_string_content_unquoted_and_typed() {
        let compute_endpoint_id = uuid::Uuid::new_v4();
        let attachment_id = uuid::Uuid::new_v4();
        let routing_facts = crate::ToolRoutingFacts {
            actor: crate::ToolActorRoute {
                session_id: uuid::Uuid::new_v4(),
                transcript_id: uuid::Uuid::new_v4(),
                user_id: uuid::Uuid::new_v4(),
            },
            target_attachment_id: Some(attachment_id),
            attachment_snapshot: vec![crate::SessionAttachmentRoute {
                attachment_id,
                workspace_id: uuid::Uuid::new_v4(),
                selection_version: 1,
                authoring_context_id: uuid::Uuid::new_v4(),
                repo_id: "github.com/athena/repo".to_string(),
                branch_name: "main".to_string(),
                published_head_sha: Some("a".repeat(40)),
                materialization_binding_id: Some(uuid::Uuid::new_v4()),
                compute_endpoint_id: Some(compute_endpoint_id),
                connection_generation: Some(1),
                target_kind: Some("managed_worktree".to_string()),
                worktree_path: Some("/tmp/worktree".to_string()),
            }],
            routing_error: None,
            input_error: None,
            model_tool_format: "function".to_string(),
        }
        .into_value();
        let output = json!("Applied patch to files:\nupdate src/lib.rs");
        let projection = tool_result_projection(ToolResultProjectionInputs {
            tool_index: 0,
            tool_use_id: Some("tool-1"),
            tool_name: "apply_patch",
            tool_input: &json!({"patch": "*** Begin Patch\n*** End Patch"}),
            invocation_meta: &json!({"executor_surface": "daemon"}),
            routing_facts: &routing_facts,
            output: &output,
            is_error: false,
            status: "completed",
        });

        assert_eq!(
            projection.result_block["content"],
            "Applied patch to files:\nupdate src/lib.rs"
        );
        assert_eq!(
            projection.item_payload["response_payload"],
            json!({"value": "Applied patch to files:\nupdate src/lib.rs"})
        );
    }
}
