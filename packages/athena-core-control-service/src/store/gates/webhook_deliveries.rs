use super::super::*;

pub(in crate::store) async fn settle_webhook_delivery(
    pool: &PgPool,
    gate_firing_id: Uuid,
    action_index: usize,
    claim_token: Uuid,
    status: &str,
    result: serde_json::Value,
) -> Result<bool, StoreError> {
    let action_index = i32::try_from(action_index).map_err(|_| {
        StoreError::Validation("gate action index exceeds integer range".to_string())
    })?;
    let updated = sqlx::query!(
        r#"
        UPDATE gate_firing_actions
        SET status = $3, result = $4, updated_at = NOW(),
            webhook_claim_token = NULL, webhook_lease_until = NULL
        WHERE gate_firing_id = $1 AND action_index = $2
          AND action = 'webhook' AND status = 'pending' AND webhook_claim_token = $5
        "#,
        gate_firing_id,
        action_index,
        status,
        result,
        claim_token,
    )
    .execute(pool)
    .await?;
    Ok(updated.rows_affected() == 1)
}

pub(in crate::store) async fn claim_next_pending_webhook_delivery(
    pool: &PgPool,
) -> Result<Option<GateWebhookDispatch>, StoreError> {
    let mut tx = pool.begin().await?;
    let claimed = sqlx::query!(
        r#"
        SELECT
            action.gate_firing_id,
            action.action_index,
            action.result,
            firing.gate_id,
            gate.run_id,
            gate.name AS gate_name,
            gate.input_schema,
            run.lab_id,
            event.id AS event_id,
            event.run_sequence AS event_run_sequence,
            event.execution_attempt_id,
            event.event_type,
            event.event_name,
            event.node_id,
            event.payload AS event_payload,
            event.created_at AS event_created_at
        FROM gate_firing_actions action
        JOIN gate_firings firing ON firing.id = action.gate_firing_id
        JOIN gates gate ON gate.id = firing.gate_id
        JOIN runs run ON run.id = gate.run_id
        JOIN events event
          ON event.id = firing.trigger_event_id
         AND event.run_sequence = firing.trigger_run_sequence
        WHERE action.action = 'webhook'
          AND action.status = 'pending'
          AND (action.webhook_lease_until IS NULL OR action.webhook_lease_until <= NOW())
        ORDER BY action.webhook_lease_until NULLS FIRST, action.gate_firing_id, action.action_index
        FOR UPDATE OF action SKIP LOCKED
        LIMIT 1
        "#
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = claimed else {
        tx.commit().await?;
        return Ok(None);
    };
    let claim_token = Uuid::new_v4();
    sqlx::query!(
        r#"
        UPDATE gate_firing_actions
        SET webhook_claim_token = $3, webhook_lease_until = NOW() + INTERVAL '30 seconds', updated_at = NOW()
        WHERE gate_firing_id = $1 AND action_index = $2
        "#,
        row.gate_firing_id,
        row.action_index,
        claim_token,
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    let url = row
        .result
        .get("url")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let secret_ref = row
        .result
        .get("secret_ref")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let trigger_event = serde_json::json!({
        "id": row.event_id,
        "run_id": row.run_id.to_string(),
        "run_sequence": row.event_run_sequence,
        "execution_attempt_id": row.execution_attempt_id.map(|id| id.to_string()),
        "event_type": row.event_type,
        "event_name": row.event_name,
        "node_id": row.node_id,
        "payload": row.event_payload,
        "created_at": row.event_created_at.to_rfc3339(),
    });
    Ok(Some(GateWebhookDispatch {
        claim_token,
        gate_firing_id: row.gate_firing_id,
        action_index: usize::try_from(row.action_index).unwrap_or(0),
        lab_id: row.lab_id,
        run_id: row.run_id,
        gate_id: row.gate_id,
        gate_name: row.gate_name,
        url,
        secret_ref,
        trigger_event,
        input_schema: row.input_schema,
    }))
}

pub(in crate::store) async fn next_pending_webhook_delivery_at(
    pool: &PgPool,
) -> Result<Option<DateTime<Utc>>, StoreError> {
    Ok(sqlx::query_scalar!(
        r#"
        SELECT COALESCE(webhook_lease_until, NOW()) AS "ready_at!"
        FROM gate_firing_actions
        WHERE action = 'webhook' AND status = 'pending'
        ORDER BY COALESCE(webhook_lease_until, NOW()) ASC
        LIMIT 1
        "#
    )
    .fetch_optional(pool)
    .await?)
}
