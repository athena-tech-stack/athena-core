//! Typed compute-action pause/hold coordination.

use super::*;
use std::time::Duration;

const ACTION_STATUS_POLL_INTERVAL: Duration = Duration::from_secs(1);

fn should_wait_for_run(
    run_id: Uuid,
    node_id: &str,
    persisted_status: &str,
    held_nodes: Option<Value>,
) -> ActionApplicationResult<bool> {
    let node_held = match held_nodes {
        None | Some(Value::Null) => false,
        Some(Value::Object(nodes)) => nodes.contains_key(node_id),
        Some(_) => {
            return Err(internal_error(format!(
                "Run {run_id} has invalid held_nodes state"
            )));
        }
    };
    Ok(persisted_status == "paused" || node_held)
}

pub(super) async fn get_task_readiness(
    state: &ComputeActionRouteState,
    identity: ActionAttemptIdentity,
) -> ActionApplicationResult<(Uuid, String, Option<Duration>)> {
    let attempt = athena_core_control_service::store::action_fence::inspect_action_attempt(
        state.store.pool(),
        &startable_action_match(identity),
    )
    .await
    .map_err(known_store_error)?
    .ok_or_else(|| conflict_error("Action attempt capability is no longer current"))?;
    let row = athena_core_control_service::query_as_checked!(
        (String, Option<Value>),
        "SELECT status, held_nodes FROM runs WHERE id = $1",
        attempt.run_id
    )
    .fetch_optional(state.store.pool())
    .await
    .map_err(StoreError::from)
    .map_err(known_store_error)?
    .ok_or_else(|| not_found_error("Run not found".to_string()))?;
    let wait_for = should_wait_for_run(attempt.run_id, &attempt.node_id, &row.0, row.1)?
        .then_some(ACTION_STATUS_POLL_INTERVAL);
    Ok((attempt.run_id, attempt.node_id, wait_for))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pause_and_node_hold_are_cooperative_waits() {
        let run_id = Uuid::new_v4();
        assert!(should_wait_for_run(run_id, "node", "paused", None).unwrap());
        assert!(should_wait_for_run(
            run_id,
            "node",
            "running",
            Some(json!({"node": {"reason": "gate"}})),
        )
        .unwrap());
        assert!(!should_wait_for_run(run_id, "node", "running", None).unwrap());
    }
}
