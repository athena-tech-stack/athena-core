//! Model-visible facts sampled for one private Agent. Only these values participate in diffs.

use super::*;
use athena_core_control_service::store::session_context_updates::{
    prepare_sample_context, PrepareContext, PreparedContext, SampleBindings, SampleReceipt,
};
use serde_json::Map;

type Facts = Map<String, Value>;

fn rows(value: &Value) -> impl Iterator<Item = &Value> {
    value.as_array().into_iter().flatten()
}

fn selected(row: &Value, keys: &[&str]) -> Value {
    Value::Object(
        keys.iter()
            .filter_map(|&key| {
                row.get(key)
                    .filter(|v| !v.is_null())
                    .map(|v| (key.to_owned(), v.clone()))
            })
            .collect(),
    )
}

#[derive(serde::Deserialize)]
struct ComputeContextSnapshot {
    #[serde(default)]
    waiting_runs_total: u64,
    #[serde(default)]
    pools: Vec<ComputePoolSnapshot>,
}

#[derive(serde::Deserialize)]
struct ComputePoolSnapshot {
    #[serde(default)]
    id: Option<Value>,
    #[serde(default)]
    scope: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    endpoints: Vec<ComputeEndpointSnapshot>,
    slots: ComputeSlotsSnapshot,
}

#[derive(serde::Deserialize)]
struct ComputeEndpointSnapshot {
    status: String,
    #[serde(default)]
    limit: Option<i64>,
    #[serde(default)]
    backends: Vec<ComputeBackendSnapshot>,
}

#[derive(serde::Deserialize)]
struct ComputeBackendSnapshot {
    status: String,
    #[serde(default)]
    limit: Option<i64>,
}

#[derive(serde::Deserialize)]
struct ComputeSlotsSnapshot {
    // No #[serde(default)]: a renamed or omitted key must fail closed instead
    // of silently degrading to "unbounded". Explicit JSON null decodes to None.
    limit: Option<u64>,
    claim_budget: Option<u64>,
    active_count: u64,
}

fn endpoint_is_live(status: &str, limit: Option<i64>) -> bool {
    status == "live" && limit != Some(0)
}

fn decode_compute_snapshot(compute: &Value) -> Result<ComputeContextSnapshot, StoreError> {
    if compute.is_null() || compute.as_object().is_some_and(Map::is_empty) {
        return Ok(ComputeContextSnapshot {
            waiting_runs_total: 0,
            pools: Vec::new(),
        });
    }
    serde_json::from_value(compute.clone()).map_err(|error| {
        StoreError::Internal(format!("invalid compute context projection: {error}"))
    })
}

fn compute_facts(compute: &ComputeContextSnapshot) -> Value {
    let mut live_pools = 0;
    let mut live_endpoints = 0;
    for pool in &compute.pools {
        let count = pool
            .endpoints
            .iter()
            .filter(|ep| {
                endpoint_is_live(&ep.status, ep.limit)
                    && ep
                        .backends
                        .iter()
                        .any(|b| endpoint_is_live(&b.status, b.limit))
            })
            .count();
        live_pools += usize::from(count > 0);
        live_endpoints += count;
    }
    let capacity = |extract: fn(&ComputeSlotsSnapshot) -> Option<u64>| {
        let total = compute
            .pools
            .iter()
            .map(|pool| extract(&pool.slots))
            .sum::<Option<u64>>();
        total.map_or_else(|| json!("unbounded"), |n| json!(n))
    };
    json!({
        "live_pools": live_pools, "live_endpoints": live_endpoints,
        "waiting_attempts": compute.waiting_runs_total,
        "active_attempts": compute.pools.iter().map(|p| p.slots.active_count).sum::<u64>(),
        "available_slots": capacity(|slots| slots.claim_budget),
        "limit": capacity(|slots| slots.limit),
    })
}

pub(super) fn visible_facts(
    inputs: &turns::TurnContextInputs,
    runtime: &Value,
    source: &SampleFocus<'_>,
) -> Result<Facts, StoreError> {
    let settings = &inputs.session_user_settings;
    let mut facts = Facts::new();
    facts.insert("permissions".into(), json!(inputs.approval_mode));
    if let Some(authority) = runtime.get("authority").and_then(Value::as_str) {
        if !authority.trim().is_empty() {
            facts.insert("authority".into(), json!(authority));
        }
    }
    if let Some(namespaces) = runtime.get("memory_namespaces").and_then(Value::as_array) {
        facts.insert("memory_namespaces".into(), Value::Array(namespaces.clone()));
    }
    if let Some(family) = runtime.get("agent_family").and_then(Value::as_array) {
        if !family.is_empty() {
            facts.insert("agent_family".into(), Value::Array(family.clone()));
        }
    }
    facts.insert("session_id".into(), json!(inputs.actor.session_id));
    facts.insert("agent_id".into(), json!(inputs.actor.transcript_id));
    facts.insert("user_id".into(), json!(inputs.actor.user_id));
    if let Some(name) = inputs
        .actor
        .display_name
        .as_deref()
        .filter(|name| !name.trim().is_empty())
    {
        facts.insert("user_display_name".into(), json!(name));
    }
    if !inputs.session_title.is_empty() {
        facts.insert("session_title".into(), json!(inputs.session_title));
    }
    facts.insert(
        "eligible_authoring_endpoints".into(),
        json!(inputs.connected_compute_endpoint_count),
    );
    let compute = decode_compute_snapshot(&runtime["compute"])?;
    let pool_id = json!(settings.authoring_compute_pool_id);
    let mut pool = compute
        .pools
        .iter()
        .find(|p| !pool_id.is_null() && p.id.as_ref() == Some(&pool_id))
        .map(|p| {
            let mut obj = Map::new();
            if let Some(scope) = &p.scope {
                obj.insert("scope".into(), json!(scope));
            }
            if let Some(name) = &p.name {
                obj.insert("name".into(), json!(name));
            }
            Value::Object(obj)
        })
        .unwrap_or_else(|| json!({}));
    if pool_id.is_null() {
        pool["selection"] = json!("any visible pool");
    } else {
        pool["id"] = pool_id;
    }
    pool["version"] = json!(settings.authoring_pool_version);
    facts.insert("authoring_pool".into(), pool);

    let mut blockers = Vec::new();
    if inputs.connected_compute_endpoint_count == 0 {
        blockers.push("No eligible authoring endpoints connected; daemon-dependent repo, discovery, and attachment lifecycle actions are blocked.".to_owned());
    }
    let capacity = compute_facts(&compute);
    if capacity["live_endpoints"] == 0 && capacity["waiting_attempts"].as_u64().unwrap_or(0) > 0 {
        blockers.push("No live execution endpoint; runs may stay pending until an eligible endpoint connects.".to_owned());
    }
    facts.insert("compute".into(), capacity);
    let mut workspaces = Vec::new();
    let mut attachments = Vec::new();
    for a in &inputs.attachment_payloads {
        let id = a["attachment_id"]
            .as_str()
            .ok_or_else(|| StoreError::Internal("attachment context missing id".into()))?;
        let workspace = a["workspace_name"]
            .as_str()
            .or(a["workspace_id"].as_str())
            .unwrap_or("workspace");
        if !workspaces.iter().any(|name| name == workspace) {
            workspaces.push(workspace.to_owned());
        }
        let mut fields = selected(
            a,
            &[
                "repo_url",
                "branch_name",
                "head_sha",
                "workspace_sync_root",
                "worktree_path",
                "host_compute_endpoint_id",
                "state",
                "host_connected",
            ],
        );
        fields["workspace"] = json!(workspace);
        fields["attachment_id"] = json!(id);
        attachments.push(fields);
        for (key, action) in [
            ("run_block_reason", "run"),
            ("publish_block_reason", "publish"),
        ] {
            if let Some(reason) = a[key].as_str().filter(|s| !s.trim().is_empty()) {
                blockers.push(format!("{workspace}: {action} blocked - {reason}"));
            }
        }
    }
    facts.insert("attachments".into(), Value::Array(attachments));
    for p in &inputs.process_session_payloads {
        let id = p["process_session_id"]
            .as_str()
            .ok_or_else(|| StoreError::Internal("process context missing id".into()))?;
        facts.insert(
            format!("process/{id}"),
            selected(p, &["attachment_id", "state", "tty"]),
        );
    }
    let mut runs = Vec::new();
    for run in rows(&runtime["runs"]).take(3) {
        let id = run["run_id"]
            .as_str()
            .ok_or_else(|| StoreError::Internal("run context missing id".into()))?;
        let mut fields = selected(run, &["name", "status", "workspace_name", "branch_name"]);
        if let Some(message) = run["failure"]["message"].as_str() {
            let message = message.split_whitespace().collect::<Vec<_>>().join(" ");
            let clipped = if message.chars().count() > 120 {
                format!(
                    "{}...",
                    message.chars().take(117).collect::<String>().trim_end()
                )
            } else {
                message
            };
            fields["error"] = json!(clipped);
        }
        fields["run_id"] = json!(id);
        runs.push(fields);
    }
    facts.insert("runs".into(), Value::Array(runs));
    let resolved_focus = rows(&runtime["runs"])
        .next()
        .and_then(|run| run["run_id"].as_str()?.parse::<Uuid>().ok())
        .filter(|id| source.run_ids.contains(id));
    let focus = if let Some(id) = resolved_focus.or_else(|| source.run_ids.first().copied()) {
        let id = id.to_string();
        let run = rows(&runtime["runs"]).find(|r| r["run_id"] == id);
        let attachment = source.attachments.iter().find(|a| a["runId"] == id);
        let name = run
            .and_then(|r| r["name"].as_str())
            .or_else(|| attachment.and_then(|a| a["runName"].as_str()));
        json!({"run_id":id, "name":name, "workspace":run.and_then(|r| r["workspace_name"].as_str())})
    } else if let Some(workflow) = source
        .attachments
        .iter()
        .filter(|a| matches!(a["type"].as_str(), Some("workflow" | "node")))
        .find_map(|a| {
            a["workflowName"]
                .as_str()
                .filter(|name| !name.trim().is_empty())
        })
    {
        json!({"workflow":workflow})
    } else {
        json!({"workspaces":workspaces})
    };
    facts.insert("focus".into(), focus);
    blockers.truncate(8);
    facts.insert("blockers".into(), json!(blockers));
    Ok(facts)
}

pub(super) async fn prepare(
    pool: &PgPool,
    claim: &runtime_claims::TranscriptDriverClaim,
    directive_id: Uuid,
    step: &mut ResolvedAgentStep,
    facts: &Facts,
) -> Result<Option<SampleReceipt>, StoreError> {
    let inputs = &mut step.context_inputs;
    let history_through_seq = match inputs.transcript_items.last() {
        Some(item) => item.seq,
        None => inputs
            .latest_summary
            .as_ref()
            .map(json_object_to_value)
            .transpose()
            .map_err(StoreError::Internal)?
            .and_then(|summary| summary["covers_through_seq"].as_i64())
            .unwrap_or(0),
    };
    let sample = PrepareContext {
        session_id: step.actor.session_id,
        transcript_id: step.actor.transcript_id,
        directive_id,
        generation: inputs.context_generation,
        facts,
        bindings: SampleBindings {
            history_through_seq,
            approval_mode: step.approval_mode.clone(),
            thinking: step.thinking.clone(),
            attachments: step.attachments.clone(),
            visible_tool_revisions: step.visible_tool_revisions.clone(),
        },
    };
    match prepare_sample_context(pool, claim, sample).await? {
        PreparedContext::Fresh { receipt, item } => {
            if let Some(item) = item {
                inputs
                    .transcript_items
                    .push(worker_context_transcript_item(item)?);
            }
            Ok(Some(receipt))
        }
        PreparedContext::Replay {
            bindings,
            context_seq,
        } => {
            inputs
                .transcript_items
                .retain(|item| item.seq <= bindings.history_through_seq || item.seq == context_seq);
            step.approval_mode = bindings.approval_mode;
            step.thinking = bindings.thinking;
            step.attachments = bindings.attachments;
            step.visible_tool_revisions = bindings.visible_tool_revisions;
            inputs.selected_tools = selected_tool_records(&step.visible_tool_revisions)
                .map(|r| worker_pb::SelectedTool {
                    tool_id: r.tool_id,
                    revision: r.revision,
                })
                .collect();
            Ok(None)
        }
    }
}
