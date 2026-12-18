use super::*;

#[derive(Debug)]
struct GateCommandLedgerRow {
    request_digest: Option<String>,
    result: serde_json::Value,
}

pub(super) fn validate_gate_command_identity(
    request_id: &str,
    request_digest: Option<&str>,
) -> Result<(), StoreError> {
    if request_id.is_empty()
        || request_id.trim() != request_id
        || request_id.len() > 255
        || request_id.as_bytes().contains(&0)
    {
        return Err(StoreError::Validation(
            "gate idempotency key must be non-empty, trimmed, NUL-free, and at most 255 bytes"
                .to_string(),
        ));
    }
    if request_digest.is_some_and(|digest| {
        digest.len() != 64
            || !digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    }) {
        return Err(StoreError::Validation(
            "gate request digest must be a lowercase SHA-256 digest".to_string(),
        ));
    }
    Ok(())
}

pub(super) async fn command_gate_replay_tx(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_kind: &str,
    command_scope: &str,
    request_digest: Option<&str>,
) -> Result<Option<Uuid>, StoreError> {
    let lock_key = format!("internal-gate-command:{command_kind}:{command_scope}:{request_id}");
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        lock_key,
    )
    .execute(&mut **tx)
    .await?;
    let row = sqlx::query_as!(
        GateCommandLedgerRow,
        r#"
        SELECT request_digest, result
        FROM core_control_idempotency_keys
        WHERE request_id = $1
          AND command_kind = $2
          AND command_scope = $3
        FOR UPDATE
        "#,
        request_id,
        command_kind,
        command_scope,
    )
    .fetch_optional(&mut **tx)
    .await?;
    row.map(|row| {
        if request_digest.is_some_and(|digest| row.request_digest.as_deref() != Some(digest)) {
            return Err(StoreError::Conflict(format!(
                "{command_kind} idempotency key was already used for a different normalized request"
            )));
        }
        decode_receipt(&row.result)
    })
    .transpose()
}

pub(super) fn gate_command_identity(
    request_id: &str,
    command_kind: &'static str,
    command_scope: &str,
    caller: &session_api_authority::SessionApiPrincipal,
    semantic_request: serde_json::Value,
) -> Result<ExternalCommandIdentity, StoreError> {
    ExternalCommandIdentity::for_caller(
        caller,
        request_id,
        command_kind,
        command_scope.to_string(),
        semantic_request,
    )
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GateProjectionReceipt {
    gate: GateProjectionRow,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetireGateReceipt {
    run_id: Uuid,
    gate_id: Uuid,
    retired: bool,
    retired_from_sequence: Option<i64>,
}

fn encode_external_gate_projection_receipt(
    command_kind: &str,
    gate: &GateProjectionRow,
) -> Result<serde_json::Value, StoreError> {
    serde_json::to_value(&GateProjectionReceipt { gate: gate.clone() }).map_err(|error| {
        StoreError::Internal(format!(
            "{command_kind} receipt serialization failed: {error}"
        ))
    })
}

pub(super) fn replayed_external_gate_projection(
    command_kind: &str,
    receipt: ExternalCommandReceipt,
    expected_run_id: Option<Uuid>,
    expected_gate_id: Option<Uuid>,
) -> Result<GateProjectionRow, StoreError> {
    let decoded: GateProjectionReceipt =
        serde_json::from_value(receipt.result).map_err(|error| {
            StoreError::Conflict(format!("invalid {command_kind} receipt: {error}"))
        })?;
    if receipt.run_id != Some(decoded.gate.run_id)
        || expected_run_id.is_some_and(|run_id| decoded.gate.run_id != run_id)
        || expected_gate_id.is_some_and(|gate_id| decoded.gate.gate_id != gate_id)
    {
        return Err(StoreError::Conflict(format!(
            "invalid {command_kind} receipt identity"
        )));
    }
    Ok(decoded.gate)
}

fn encode_external_retire_gate_receipt(
    run_id: Uuid,
    outcome: &RetireGateOutcome,
) -> Result<serde_json::Value, StoreError> {
    serde_json::to_value(&RetireGateReceipt {
        run_id,
        gate_id: outcome.gate_id,
        retired: outcome.retired,
        retired_from_sequence: outcome.retired_from_sequence,
    })
    .map_err(|error| {
        StoreError::Internal(format!("retire_gate receipt serialization failed: {error}"))
    })
}

pub(super) fn replayed_external_retire_gate(
    receipt: ExternalCommandReceipt,
    expected_run_id: Option<Uuid>,
    expected_gate_id: Uuid,
) -> Result<RetireGateOutcome, StoreError> {
    let decoded: RetireGateReceipt = serde_json::from_value(receipt.result)
        .map_err(|error| StoreError::Conflict(format!("invalid retire_gate receipt: {error}")))?;
    if receipt.run_id != Some(decoded.run_id)
        || expected_run_id.is_some_and(|run_id| decoded.run_id != run_id)
        || decoded.gate_id != expected_gate_id
    {
        return Err(StoreError::Conflict(
            "invalid retire_gate receipt identity".to_string(),
        ));
    }
    Ok(RetireGateOutcome {
        gate_id: decoded.gate_id,
        retired: decoded.retired,
        retired_from_sequence: decoded.retired_from_sequence,
        idempotent_replay: true,
    })
}

pub(super) async fn record_gate_command_tx(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    command_kind: &str,
    command_scope: &str,
    request_digest: Option<&str>,
    run_id: Uuid,
    gate_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query!(
        r#"
        INSERT INTO core_control_idempotency_keys (
            request_id,
            command_kind,
            command_scope,
            request_digest,
            run_id,
            result,
            created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, NOW())
        "#,
        request_id,
        command_kind,
        command_scope,
        request_digest,
        run_id,
        encode_receipt(&gate_id)?,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(super) async fn record_external_gate_command_tx(
    tx: &mut Transaction<'_, Postgres>,
    identity: &ExternalCommandIdentity,
    gate: &GateProjectionRow,
) -> Result<(), StoreError> {
    record_external_command_receipt_tx(
        tx,
        identity,
        Some(gate.run_id),
        encode_external_gate_projection_receipt(identity.command_kind, gate)?,
    )
    .await
}

pub(super) async fn record_external_retire_gate_tx(
    tx: &mut Transaction<'_, Postgres>,
    identity: &ExternalCommandIdentity,
    run_id: Uuid,
    outcome: &RetireGateOutcome,
) -> Result<(), StoreError> {
    record_external_command_receipt_tx(
        tx,
        identity,
        Some(run_id),
        encode_external_retire_gate_receipt(run_id, outcome)?,
    )
    .await
}

pub(in crate::store) async fn preflight_create_gate(
    pool: &PgPool,
    request_id: &str,
    request_digest: &str,
    run_id: Uuid,
    caller: Option<&session_api_authority::SessionApiPrincipal>,
) -> Result<Option<GateProjectionRow>, StoreError> {
    validate_gate_command_identity(request_id, Some(request_digest))?;
    let mut tx = pool.begin().await?;
    let command_scope = run_id.to_string();
    if let Some(caller) = caller {
        let identity = gate_command_identity(
            request_id,
            "create_gate",
            &command_scope,
            caller,
            serde_json::json!({
                "run_id": run_id,
                "request_digest": request_digest,
            }),
        )?;
        let gate = external_command_replay_tx(&mut tx, &identity)
            .await?
            .map(|receipt| {
                replayed_external_gate_projection("create_gate", receipt, Some(run_id), None)
            })
            .transpose()?;
        tx.commit().await?;
        return Ok(gate);
    }
    let gate_id = command_gate_replay_tx(
        &mut tx,
        request_id,
        "create_gate",
        &command_scope,
        Some(request_digest),
    )
    .await?;
    let gate = match gate_id {
        Some(gate_id) => Some(get_gate_tx(&mut tx, gate_id).await?),
        None => None,
    };
    tx.commit().await?;
    Ok(gate)
}

pub(in crate::store) async fn preflight_set_gate_budget(
    pool: &PgPool,
    request_id: &str,
    expected_run_id: Uuid,
    gate_id: Uuid,
    budget: Option<i64>,
    caller: &session_api_authority::SessionApiPrincipal,
) -> Result<Option<GateProjectionRow>, StoreError> {
    let budget =
        normalize_gate_budget(budget).map_err(|error| StoreError::Validation(error.to_string()))?;
    let identity = gate_command_identity(
        request_id,
        "set_gate_budget",
        &gate_id.to_string(),
        caller,
        serde_json::json!({
            "gate_id": gate_id,
            "budget": budget,
        }),
    )?;
    let mut tx = pool.begin().await?;
    let gate = external_command_replay_tx(&mut tx, &identity)
        .await?
        .map(|receipt| {
            replayed_external_gate_projection(
                "set_gate_budget",
                receipt,
                Some(expected_run_id),
                Some(gate_id),
            )
        })
        .transpose()?;
    tx.commit().await?;
    Ok(gate)
}

pub(in crate::store) async fn preflight_retire_gate(
    pool: &PgPool,
    request_id: &str,
    expected_run_id: Uuid,
    gate_id: Uuid,
    caller: &session_api_authority::SessionApiPrincipal,
) -> Result<Option<RetireGateOutcome>, StoreError> {
    let identity = gate_command_identity(
        request_id,
        "retire_gate",
        &gate_id.to_string(),
        caller,
        serde_json::json!({"gate_id": gate_id}),
    )?;
    let mut tx = pool.begin().await?;
    let outcome = external_command_replay_tx(&mut tx, &identity)
        .await?
        .map(|receipt| replayed_external_retire_gate(receipt, Some(expected_run_id), gate_id))
        .transpose()?;
    tx.commit().await?;
    Ok(outcome)
}
