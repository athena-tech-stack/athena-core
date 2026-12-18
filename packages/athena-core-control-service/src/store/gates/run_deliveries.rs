//! Durable control delivery. A firing owns its budget; each destination owns
//! its control transaction. No transaction locks both source and target Runs.

use super::*;

pub(super) async fn validate_targets_tx(
    tx: &mut Transaction<'_, Postgres>,
    source_run_id: Uuid,
    created_by: Option<Uuid>,
    actions: &[GateActionDefinition],
) -> Result<(), StoreError> {
    let ids = actions
        .iter()
        .filter_map(|action| action.run_ids())
        .flatten()
        .copied()
        .collect::<Vec<_>>();
    if ids.is_empty() {
        return Ok(());
    }
    let source = sqlx::query!(
        "SELECT lab_id, principal_user_id FROM runs WHERE id = $1",
        source_run_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    if ids.iter().any(|id| *id != source_run_id)
        && (created_by.is_none() || created_by != source.principal_user_id)
    {
        return Err(StoreError::Forbidden(
            "Cross-run gates must be created by the source Run's launch principal".into(),
        ));
    }
    let targets = sqlx::query!(
        "SELECT id FROM runs WHERE id = ANY($1) AND lab_id = $2",
        &ids,
        source.lab_id,
    )
    .fetch_all(&mut **tx)
    .await?;
    if ids
        .iter()
        .any(|id| !targets.iter().any(|target| target.id == *id))
    {
        return Err(StoreError::Validation(
            "Gate targets must be existing Runs in the source Run's lab".into(),
        ));
    }
    Ok(())
}

fn skipped(reason: &str) -> GateActionEffect {
    GateActionEffect {
        status: "skipped".into(),
        result: serde_json::json!({"reason": reason}),
        live_routes: Vec::new(),
        notification: None,
    }
}

async fn apply_target_tx(
    tx: &mut Transaction<'_, Postgres>,
    gate: &GateProjectionRow,
    firing_id: Uuid,
    action_index: usize,
    action: &GateActionDefinition,
    run_id: Uuid,
    trigger: &EventProjectionRow,
) -> Result<GateActionEffect, StoreError> {
    let nodes = if action.target().is_some() {
        node_targets::list_materialized_node_identities_tx(tx, run_id).await?
    } else {
        Vec::new()
    };
    let node_ids = action.target().map(|target| {
        nodes
            .iter()
            .filter(|node| node.matches(target))
            .map(|node| node.node_id.clone())
            .collect::<Vec<_>>()
    });
    let mut effect = apply_gate_action_tx(
        tx,
        gate,
        firing_id,
        action_index,
        action,
        run_id,
        node_ids.as_deref(),
        trigger,
        Utc::now(),
    )
    .await?;
    if let Some(ids) = node_ids {
        effect
            .result
            .as_object_mut()
            .expect("gate action result object")
            .entry("node_ids")
            .or_insert_with(|| serde_json::json!(ids));
    }
    Ok(effect)
}

pub(super) async fn enqueue_action_tx(
    tx: &mut Transaction<'_, Postgres>,
    gate: &GateProjectionRow,
    firing_id: Uuid,
    action_index: usize,
    action: &GateActionDefinition,
    trigger: &EventProjectionRow,
) -> Result<GateActionEffect, StoreError> {
    let source = [gate.run_id];
    let targets = action.run_ids().unwrap_or(&source);
    let index = action_index as i32;
    let mut notification = None;
    let mut live_routes = Vec::new();
    for run_id in targets {
        let effect = if *run_id == gate.run_id {
            // Preserve the local execution barrier: this control commits with
            // the source policy cursor, before another node can be dispatched.
            apply_target_tx(tx, gate, firing_id, action_index, action, *run_id, trigger).await?
        } else {
            GateActionEffect {
                status: "pending".into(),
                result: serde_json::json!({}),
                live_routes: Vec::new(),
                notification: None,
            }
        };
        sqlx::query!(
            "INSERT INTO gate_run_action_deliveries (gate_firing_id, action_index, run_id, status, result) \
             VALUES ($1, $2, $3, $4, $5)",
            firing_id, index, run_id, effect.status, effect.result,
        ).execute(&mut **tx).await?;
        if effect.notification.is_some() {
            notification = effect.notification;
        }
        live_routes.extend(effect.live_routes);
    }
    let (status, result) = aggregate_action_tx(tx, firing_id, index).await?;
    Ok(GateActionEffect {
        status,
        result,
        notification,
        live_routes,
    })
}

async fn aggregate_action_tx(
    tx: &mut Transaction<'_, Postgres>,
    firing_id: Uuid,
    index: i32,
) -> Result<(String, serde_json::Value), StoreError> {
    // Serialize aggregation before reading siblings. A separate statement
    // after this lock sees the previous delivery's committed result.
    sqlx::query_scalar!(
        "SELECT action_index FROM gate_firing_actions \
         WHERE gate_firing_id = $1 AND action_index = $2 FOR UPDATE",
        firing_id,
        index,
    )
    .fetch_one(&mut **tx)
    .await?;
    let row = sqlx::query!(
        "SELECT CASE WHEN bool_or(status = 'pending') THEN 'pending' \
             WHEN bool_or(status = 'failed') THEN 'failed' \
             WHEN bool_or(status = 'succeeded') THEN 'succeeded' ELSE 'skipped' END AS \"status!\", \
             COUNT(*) AS \"target_count!\" \
         FROM gate_run_action_deliveries WHERE gate_firing_id = $1 AND action_index = $2",
        firing_id, index,
    ).fetch_one(&mut **tx).await?;
    Ok((
        row.status,
        serde_json::json!({"target_count": row.target_count}),
    ))
}

pub(crate) async fn next_gate_run_delivery_at(
    pool: &PgPool,
) -> Result<Option<DateTime<Utc>>, StoreError> {
    Ok(sqlx::query_scalar!(
        r#"
        SELECT COALESCE(retry_after, NOW()) AS "ready_at!"
        FROM gate_run_action_deliveries
        WHERE status = 'pending'
        ORDER BY retry_after NULLS FIRST, created_at, gate_firing_id, action_index, run_id
        LIMIT 1
        "#
    )
    .fetch_optional(pool)
    .await?)
}

pub(crate) async fn deliver_next_gate_run_action(
    store: &PgCoreControlStore,
) -> Result<Option<GateRunDeliveryOutcome>, StoreError> {
    let mut tx = begin_bounded_tx(&store.pool).await?;
    let delivery = sqlx::query!(
        "SELECT gate_firing_id, action_index, run_id, retry_count \
         FROM gate_run_action_deliveries \
         WHERE status = 'pending' AND (retry_after IS NULL OR retry_after <= NOW()) \
         ORDER BY retry_after NULLS FIRST, created_at, gate_firing_id, action_index, run_id \
         FOR UPDATE SKIP LOCKED LIMIT 1",
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(delivery) = delivery else {
        tx.rollback().await?;
        return Ok(None);
    };
    let firing_id = delivery.gate_firing_id;
    let index = delivery.action_index;
    let run_id = delivery.run_id;
    let result = deliver_claimed_tx(&mut tx, store, firing_id, index, run_id).await;
    match result {
        Ok(Some(effect)) => {
            settle_delivery_tx(&mut tx, firing_id, index, run_id, &effect).await?;
            tx.commit().await?;
            Ok(Some(GateRunDeliveryOutcome {
                run_id,
                notification: effect.notification,
            }))
        }
        Ok(None) => {
            sqlx::query!(
                "UPDATE gate_run_action_deliveries SET retry_after = NOW() + INTERVAL '250 milliseconds' \
                 WHERE gate_firing_id = $1 AND action_index = $2 AND run_id = $3", firing_id, index, run_id,
            ).execute(&mut *tx).await?;
            tx.commit().await?;
            Ok(None)
        }
        Err(error) => {
            tx.rollback().await?;
            // Roll back the entire destination mutation before recording a
            // retry or permanent failure. Other destinations remain settled.
            let retry_count = delivery.retry_count.saturating_add(1);
            let delay = transient_retry_delay(
                std::time::Duration::from_millis(250),
                std::time::Duration::from_secs(30),
                retry_count as u32,
                run_id,
            );
            let retry_after = Utc::now()
                + chrono::Duration::from_std(delay)
                    .map_err(|error| StoreError::Internal(error.to_string()))?;
            let mut tx = begin_bounded_tx(&store.pool).await?;
            let pending = sqlx::query_scalar!(
                "SELECT status FROM gate_run_action_deliveries \
                 WHERE gate_firing_id = $1 AND action_index = $2 AND run_id = $3 FOR UPDATE",
                firing_id,
                index,
                run_id,
            )
            .fetch_optional(&mut *tx)
            .await?;
            if pending.as_deref() == Some("pending") {
                if is_transient_infrastructure_error(&error) {
                    sqlx::query!(
                        "UPDATE gate_run_action_deliveries SET retry_count = $4, retry_after = $5, updated_at = NOW() \
                         WHERE gate_firing_id = $1 AND action_index = $2 AND run_id = $3",
                        firing_id, index, run_id, retry_count, retry_after,
                    ).execute(&mut *tx).await?;
                } else {
                    let effect = GateActionEffect {
                        status: "failed".into(),
                        result: serde_json::json!({"reason": "control_delivery_failed"}),
                        notification: None,
                        live_routes: Vec::new(),
                    };
                    settle_delivery_tx(&mut tx, firing_id, index, run_id, &effect).await?;
                }
            }
            tx.commit().await?;
            Err(error)
        }
    }
}

async fn deliver_claimed_tx(
    tx: &mut Transaction<'_, Postgres>,
    store: &PgCoreControlStore,
    firing_id: Uuid,
    index: i32,
    run_id: Uuid,
) -> Result<Option<GateActionEffect>, StoreError> {
    // Never wait on a policy fence while owning a delivery. Deletion takes
    // policy -> Run -> gates; skipping a busy fence avoids the inverse wait.
    let policy = sqlx::query_scalar!(
        "SELECT run_id FROM run_policy_state WHERE run_id = $1 FOR UPDATE SKIP LOCKED",
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    if policy.is_none() {
        let exists = sqlx::query_scalar!("SELECT id FROM runs WHERE id = $1", run_id)
            .fetch_optional(&mut **tx)
            .await?;
        return Ok(if exists.is_some() {
            None
        } else {
            Some(skipped("target_run_unavailable"))
        });
    }
    let target = sqlx::query!("SELECT lab_id FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut **tx)
        .await?;
    let Some(target) = target else {
        return Ok(Some(skipped("target_run_unavailable")));
    };
    let firing = sqlx::query!(
        "SELECT gate_id, trigger_event_id FROM gate_firings WHERE id = $1",
        firing_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    let gate = get_gate_tx(tx, firing.gate_id).await?;
    let source = sqlx::query!(
        "SELECT lab_id, principal_user_id FROM runs WHERE id = $1",
        gate.run_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(source) = source else {
        return Ok(Some(skipped("source_run_unavailable")));
    };
    if source.lab_id != target.lab_id {
        return Ok(Some(skipped("target_lab_mismatch")));
    }
    let Some(principal) = source.principal_user_id else {
        return Ok(Some(skipped("launch_principal_unavailable")));
    };
    match super::super::authorization::authorize_lab_action_after_resource_lock_tx(
        &mut **tx,
        store.authorization(),
        source.lab_id,
        principal,
        athena_core_control::authorization::LabAction::ManageRuns,
    )
    .await
    {
        Ok(_) => {}
        Err(StoreError::Forbidden(_)) => {
            return Ok(Some(skipped("launch_principal_not_authorized")))
        }
        Err(error) => return Err(error),
    }
    let action = gate
        .actions
        .get(index as usize)
        .ok_or_else(|| StoreError::Internal("gate delivery action index is invalid".into()))?;
    let trigger = get_event_row_tx(tx, firing.trigger_event_id).await?;
    apply_target_tx(
        tx,
        &gate,
        firing_id,
        index as usize,
        action,
        run_id,
        &trigger,
    )
    .await
    .map(Some)
}

async fn settle_delivery_tx(
    tx: &mut Transaction<'_, Postgres>,
    firing_id: Uuid,
    index: i32,
    run_id: Uuid,
    effect: &GateActionEffect,
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE gate_run_action_deliveries SET status = $4, result = $5, retry_after = NULL, updated_at = NOW() \
         WHERE gate_firing_id = $1 AND action_index = $2 AND run_id = $3",
        firing_id, index, run_id, effect.status, effect.result,
    ).execute(&mut **tx).await?;
    let (status, result) = aggregate_action_tx(tx, firing_id, index).await?;
    sqlx::query!(
        "UPDATE gate_firing_actions SET status = $3, result = $4, updated_at = NOW() \
         WHERE gate_firing_id = $1 AND action_index = $2",
        firing_id,
        index,
        status,
        result,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}
