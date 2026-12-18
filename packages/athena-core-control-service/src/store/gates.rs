use super::*;

mod command_idempotency;
mod history;
pub(super) use history::list_gate_firings;
mod policy_evaluation;
pub(super) use policy_evaluation::{evaluate_next_policy_batch, next_policy_evaluation_at};
mod policy_failure;
use policy_failure::PolicyEvaluationError;
mod run_deliveries;
pub(super) use run_deliveries::{deliver_next_gate_run_action, next_gate_run_delivery_at};
mod webhook_deliveries;
pub(super) use webhook_deliveries::{
    claim_next_pending_webhook_delivery, next_pending_webhook_delivery_at, settle_webhook_delivery,
};

use command_idempotency::{
    command_gate_replay_tx, gate_command_identity, record_external_gate_command_tx,
    record_external_retire_gate_tx, record_gate_command_tx, replayed_external_gate_projection,
    replayed_external_retire_gate, validate_gate_command_identity,
};
pub(super) use command_idempotency::{
    preflight_create_gate, preflight_retire_gate, preflight_set_gate_budget,
};

pub(super) async fn get_run_gate_identity(
    pool: &PgPool,
    run_id: Uuid,
) -> Result<RunGateIdentity, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT runs.lab_id, runs.principal_user_id AS "principal_user_id?",
               runs.launch_session_id
        FROM runs
        JOIN compiled_execution_plans ON compiled_execution_plans.run_id = runs.id
        WHERE runs.id = $1
        "#,
        run_id,
    )
    .fetch_optional(pool)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    Ok(RunGateIdentity {
        lab_id: row.lab_id,
        principal_user_id: row.principal_user_id.ok_or_else(|| {
            StoreError::Conflict(format!("run {run_id} has no live runtime principal"))
        })?,
        launch_session_id: row.launch_session_id,
    })
}

async fn insert_gate_definition_tx(
    tx: &mut Transaction<'_, Postgres>,
    gate_id: Uuid,
    run_id: Uuid,
    created_by: Option<Uuid>,
    name: &str,
    description: Option<&str>,
    predicate: &GatePredicate,
    actions: &[GateActionDefinition],
    budget: Option<i64>,
    input_schema: Option<&serde_json::Value>,
    source: &str,
    effective_from_sequence: i64,
    wake_targets: &[PreparedRunWakeTarget],
    caller_managed_agent_id: Option<Uuid>,
) -> Result<(), StoreError> {
    if let Some(schema) = input_schema {
        let has_hitl_action = actions
            .iter()
            .any(|action| matches!(action.kind(), GateActionKind::Pause | GateActionKind::Hold));
        if !has_hitl_action {
            return Err(StoreError::Validation(
                "input_schema is only supported on gates with a pause or hold action".to_string(),
            ));
        }
        athena_core_control::validate_input_schema_definition(schema)
            .map_err(|error| StoreError::Validation(error.to_string()))?;
    }
    run_deliveries::validate_targets_tx(tx, run_id, created_by, actions).await?;
    let predicate_json = predicate.to_value();
    let actions_json = actions_json(actions);
    sqlx::query!(
        r#"
        INSERT INTO gates (
            id,
            run_id,
            created_by,
            name,
            description,
            source,
            predicate,
            actions,
            budget,
            input_schema,
            active_from_sequence
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
        "#,
        gate_id,
        run_id,
        created_by,
        name,
        description,
        source,
        predicate_json,
        actions_json,
        budget,
        input_schema,
        effective_from_sequence,
    )
    .execute(&mut **tx)
    .await?;
    insert_wake_targets_tx(
        tx,
        run_id,
        gate_id,
        actions,
        wake_targets,
        caller_managed_agent_id,
    )
    .await
}

pub(crate) async fn insert_profile_gate_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    created_by: Option<Uuid>,
    gate: PreparedRunGate,
) -> Result<(), StoreError> {
    let budget = normalize_gate_budget(gate.budget)
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    let actions = athena_core_control::canonicalize_gate_actions(gate.actions)
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    if actions
        .iter()
        .any(|action| action.wake_agent_id().is_some() || action.wake_agent_mode().is_some())
    {
        return Err(StoreError::Internal(
            "profile wake routing must be extracted before store admission".to_string(),
        ));
    }
    insert_gate_definition_tx(
        tx,
        Uuid::new_v4(),
        run_id,
        created_by,
        &gate.name,
        gate.description.as_deref(),
        &gate.predicate,
        &actions,
        budget,
        gate.input_schema.as_ref(),
        athena_core_control::GATE_SOURCE_PROFILE,
        1,
        &gate.wake_targets,
        None,
    )
    .await
}

async fn ensure_runtime_lazy_wake_seed_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    wake_targets: &[PreparedRunWakeTarget],
    supplied_seed: Option<&RunWakeTranscriptSeed>,
) -> Result<(), StoreError> {
    let needs_lazy_seed = wake_targets.iter().any(|target| {
        matches!(
            target.mode,
            GateWakeTargetMode::NewOnce | GateWakeTargetMode::NewEach
        )
    });
    if !needs_lazy_seed {
        if supplied_seed.is_some() {
            return Err(StoreError::Validation(
                "wake_transcript_seed requires a new_once or new_each wake target".to_string(),
            ));
        }
        return Ok(());
    }
    let run = sqlx::query!(
        r#"
        SELECT principal_user_id AS "principal_user_id?",
               launch_session_id AS "launch_session_id?"
        FROM runs
        WHERE id = $1
        "#,
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    let principal_user_id = run.principal_user_id.ok_or_else(|| {
        StoreError::Conflict(format!(
            "run {run_id} has no runtime principal for a lazy wake target"
        ))
    })?;
    if run.launch_session_id.is_none() {
        if supplied_seed.is_some() {
            return Err(StoreError::Validation(
                "wake_transcript_seed requires launch_session_id".to_string(),
            ));
        }
        return Ok(());
    }
    let supplied_seed = supplied_seed
        .map(super::normalize_wake_transcript_seed)
        .transpose()?;

    let existing_principal_user_id = sqlx::query_scalar!(
        r#"
        SELECT principal_user_id
        FROM run_wake_transcript_seeds
        WHERE run_id = $1
        "#,
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    if let Some(existing_principal_user_id) = existing_principal_user_id {
        if existing_principal_user_id != principal_user_id {
            return Err(StoreError::Internal(format!(
                "run {run_id} wake transcript seed principal does not match the run principal"
            )));
        }
        return Ok(());
    }

    let supplied_seed = supplied_seed.as_ref().ok_or_else(|| {
        StoreError::Validation(
            "new_once and new_each wake targets require transcript construction context"
                .to_string(),
        )
    })?;
    super::insert_run_wake_transcript_seed_tx(tx, run_id, principal_user_id, Some(supplied_seed))
        .await
}

pub(super) async fn authorize_gate_action_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &super::authorization::AuthorizationService,
    principal: &session_api_authority::SessionApiPrincipal,
    lab_id: Uuid,
    action: athena_core_control::LabAction,
) -> Result<Uuid, StoreError> {
    if let session_api_authority::SessionApiPrincipal::ApiCredential(credential) = principal {
        let (current, _) = super::rbac::authorize_credential_lab_action_tx(
            tx,
            authorization,
            credential.id,
            lab_id,
            action,
        )
        .await?;
        return Ok(current.created_by_user_id);
    }
    Ok(
        session_api_authority::authorize_lab_tx(tx, authorization, principal, lab_id, action)
            .await?
            .principal_user_id,
    )
}

async fn authorize_gate_mutation_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &super::authorization::AuthorizationService,
    audit: &GateMutationAudit,
) -> Result<(), StoreError> {
    let principal_user_id = authorize_gate_action_tx(
        tx,
        authorization,
        &audit.principal,
        audit.lab_id,
        athena_core_control::LabAction::ManageGates,
    )
    .await?;
    if principal_user_id != audit.user_id {
        return Err(StoreError::Forbidden(
            "Gate attribution does not match the caller".into(),
        ));
    }
    Ok(())
}

async fn insert_gate_mutation_audit_tx(
    tx: &mut Transaction<'_, Postgres>,
    audit: &GateMutationAudit,
    gate_id: Uuid,
) -> Result<(), StoreError> {
    let details = serde_json::to_string(&audit.details)
        .map_err(|error| StoreError::Internal(format!("gate audit encoding failed: {error}")))?;
    sqlx::query!(
        r#"
        INSERT INTO audit_logs
          (id, user_id, action, resource_type, resource_id, lab_id, details, created_at)
        VALUES
          ($1, $2, $3, 'gate', $4, $5, $6, NOW())
        "#,
        Uuid::new_v4(),
        audit.user_id,
        audit.action,
        gate_id.to_string(),
        audit.lab_id,
        details,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(super) async fn create_gate(
    store: &PgCoreControlStore,
    request_id: &str,
    request_digest: Option<&str>,
    gate: GateCreate,
    mutation_audit: Option<&GateMutationAudit>,
) -> Result<GateCommandOutcome, StoreError> {
    validate_gate_command_identity(request_id, request_digest)?;
    let command_scope = gate.run_id.to_string();
    let caller_identity = mutation_audit
        .map(|audit| {
            let request_digest = request_digest.ok_or_else(|| {
                StoreError::Validation(
                    "external gate creation requires a normalized request digest".to_string(),
                )
            })?;
            gate_command_identity(
                request_id,
                "create_gate",
                &command_scope,
                &audit.principal,
                serde_json::json!({
                    "run_id": gate.run_id,
                    "request_digest": request_digest,
                }),
            )
        })
        .transpose()?;
    let mut tx = store.pool().begin().await?;
    if let (Some(audit), Some(identity)) = (mutation_audit, caller_identity.as_ref()) {
        let receipt = external_command_replay_tx(&mut tx, identity).await?;
        authorize_gate_mutation_tx(&mut tx, store.authorization(), audit).await?;
        if let Some(receipt) = receipt {
            let gate =
                replayed_external_gate_projection("create_gate", receipt, Some(gate.run_id), None)?;
            tx.commit().await?;
            return Ok(GateCommandOutcome {
                gate,
                idempotent_replay: true,
            });
        }
    }
    let authorized_lab_id = if let Some(audit) = mutation_audit {
        let lab_id = sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", gate.run_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Run",
                id: gate.run_id,
            })?;
        if audit.lab_id != lab_id {
            return Err(StoreError::Forbidden(
                "Gate caller is outside the Run lab".into(),
            ));
        }
        Some(lab_id)
    } else {
        None
    };
    // Preserve the store-wide runs -> idempotency lock order. The Run row
    // serializes concurrent first submissions before either can observe a
    // missing ledger row; exact replay remains valid after terminalization.
    let run = sqlx::query!(
        "SELECT status, lab_id FROM runs WHERE id = $1 FOR UPDATE",
        gate.run_id,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: gate.run_id,
    })?;
    if authorized_lab_id.is_some_and(|lab_id| lab_id != run.lab_id) {
        return Err(StoreError::Conflict(
            "Run ownership changed during gate creation".to_string(),
        ));
    }
    if caller_identity.is_none() {
        if let Some(gate_id) = command_gate_replay_tx(
            &mut tx,
            request_id,
            "create_gate",
            &command_scope,
            request_digest,
        )
        .await?
        {
            let gate = get_gate_tx(&mut tx, gate_id).await?;
            tx.commit().await?;
            return Ok(GateCommandOutcome {
                gate,
                idempotent_replay: true,
            });
        }
    }
    let status = parse_run_status(&run.status).ok_or_else(|| {
        StoreError::Conflict(format!(
            "run {} has invalid status {}",
            gate.run_id, run.status
        ))
    })?;
    if status.is_terminal() {
        return Err(StoreError::Conflict(format!(
            "cannot mutate gates for terminal run {}",
            gate.run_id
        )));
    }
    let budget = normalize_gate_budget(gate.budget)
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    let (actions, mut wake_targets) = sanitize_gate_actions(gate.actions)?;
    let lazy_target = wake_targets.iter_mut().find(|target| {
        matches!(
            target.mode,
            GateWakeTargetMode::NewOnce | GateWakeTargetMode::NewEach
        )
    });
    match (lazy_target, gate.lazy_wake_model_route_id) {
        (Some(target), model_route_id) => target.model_route_id = model_route_id,
        (None, Some(_)) => {
            return Err(StoreError::Validation(
                "lazy_wake_model_route_id requires a new_once or new_each wake target".to_string(),
            ));
        }
        (None, None) => {}
    }
    ensure_runtime_lazy_wake_seed_tx(
        &mut tx,
        gate.run_id,
        &wake_targets,
        gate.wake_transcript_seed.as_ref(),
    )
    .await?;
    let gate_id = Uuid::new_v4();
    validate_runtime_gate_graph_tx(
        &mut tx,
        gate.run_id,
        gate_id,
        &gate.name,
        &gate.predicate,
        &actions,
        budget,
    )
    .await?;
    let audit_sequence = run_available_sequence_tx(&mut tx, gate.run_id).await? + 1;
    let effective_from_sequence = audit_sequence + 1;
    insert_gate_definition_tx(
        &mut tx,
        gate_id,
        gate.run_id,
        gate.created_by,
        &gate.name,
        gate.description.as_deref(),
        &gate.predicate,
        &actions,
        budget,
        gate.input_schema.as_ref(),
        athena_core_control::GATE_SOURCE_RUNTIME,
        effective_from_sequence,
        &wake_targets,
        mutation_audit.and_then(|audit| audit.principal.managed_agent_id()),
    )
    .await?;
    let public_actions = public_gate_actions_json(&actions, &wake_targets)?;
    insert_event_tx(
        &mut tx,
        gate.run_id,
        "gate",
        Some(&gate.name),
        None,
        serde_json::json!({
            "change": "created",
            "gate_id": gate_id.to_string(),
            "gate_name": gate.name,
            "source": athena_core_control::GATE_SOURCE_RUNTIME,
            "budget": budget,
            "actions": public_actions,
        }),
    )
    .await?;
    let gate = get_gate_tx(&mut tx, gate_id).await?;
    if let Some(identity) = caller_identity.as_ref() {
        record_external_gate_command_tx(&mut tx, identity, &gate).await?;
    } else {
        record_gate_command_tx(
            &mut tx,
            request_id,
            "create_gate",
            &command_scope,
            request_digest,
            gate.run_id,
            gate_id,
        )
        .await?;
    }
    if let Some(audit) = mutation_audit {
        insert_gate_mutation_audit_tx(&mut tx, audit, gate_id).await?;
    }
    tx.commit().await?;
    Ok(GateCommandOutcome {
        gate,
        idempotent_replay: false,
    })
}

pub(super) async fn set_gate_budget(
    store: &PgCoreControlStore,
    request_id: &str,
    gate_id: Uuid,
    budget: Option<i64>,
    mutation_audit: Option<&GateMutationAudit>,
) -> Result<GateCommandOutcome, StoreError> {
    let command_scope = gate_id.to_string();
    let budget =
        normalize_gate_budget(budget).map_err(|error| StoreError::Validation(error.to_string()))?;
    let internal_request_digest = mutation_audit
        .is_none()
        .then(|| {
            canonical_request_digest(&serde_json::json!({
                "gate_id": gate_id,
                "budget": budget,
            }))
        })
        .transpose()?;
    validate_gate_command_identity(request_id, internal_request_digest.as_deref())?;
    let caller_identity = mutation_audit
        .map(|audit| {
            gate_command_identity(
                request_id,
                "set_gate_budget",
                &command_scope,
                &audit.principal,
                serde_json::json!({
                    "gate_id": gate_id,
                    "budget": budget,
                }),
            )
        })
        .transpose()?;
    let mut tx = store.pool().begin().await?;
    if let (Some(audit), Some(identity)) = (mutation_audit, caller_identity.as_ref()) {
        let receipt = external_command_replay_tx(&mut tx, identity).await?;
        authorize_gate_mutation_tx(&mut tx, store.authorization(), audit).await?;
        if let Some(receipt) = receipt {
            let gate =
                replayed_external_gate_projection("set_gate_budget", receipt, None, Some(gate_id))?;
            tx.commit().await?;
            return Ok(GateCommandOutcome {
                gate,
                idempotent_replay: true,
            });
        }
    } else if let Some(replayed_gate_id) = command_gate_replay_tx(
        &mut tx,
        request_id,
        "set_gate_budget",
        &command_scope,
        internal_request_digest.as_deref(),
    )
    .await?
    {
        let gate = get_gate_tx(&mut tx, replayed_gate_id).await?;
        tx.commit().await?;
        return Ok(GateCommandOutcome {
            gate,
            idempotent_replay: true,
        });
    }

    let run_id = sqlx::query_scalar!("SELECT run_id FROM gates WHERE id = $1", gate_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Gate",
            id: gate_id,
        })?;
    let lab_id = sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", run_id)
        .fetch_one(&mut *tx)
        .await?;
    if let Some(audit) = mutation_audit {
        if audit.lab_id != lab_id {
            return Err(StoreError::Forbidden(
                "Gate caller is outside the Run lab".into(),
            ));
        }
    }
    let applied_sequence = lock_run_policy_cursor_tx(&mut tx, run_id).await?;
    ensure_mutable_run_tx(&mut tx, run_id).await?;
    let existing = get_gate_tx_for_update(&mut tx, gate_id).await?;
    if existing.run_id != run_id {
        return Err(StoreError::Conflict(
            "Gate ownership changed during budget mutation".to_string(),
        ));
    }
    if let Some(caller_agent_id) =
        mutation_audit.and_then(|audit| audit.principal.managed_agent_id())
    {
        match existing.wake_target_mode {
            Some(GateWakeTargetMode::NewOnce | GateWakeTargetMode::NewEach) => {
                return Err(StoreError::Forbidden(
                    "Managed Agents cannot mutate lazy wake gates".into(),
                ));
            }
            Some(GateWakeTargetMode::Exact) | None => {
                if let Some(target_agent_id) = existing.wake_target_agent_id {
                    require_managed_agent_wake_target_tx(&mut tx, caller_agent_id, target_agent_id)
                        .await?;
                }
            }
        }
    }
    if existing.retired_from_sequence.is_some() {
        return Err(StoreError::Conflict(format!("gate {gate_id} is retired")));
    }
    if budget == existing.budget {
        if let Some(identity) = caller_identity.as_ref() {
            record_external_gate_command_tx(&mut tx, identity, &existing).await?;
        } else {
            record_gate_command_tx(
                &mut tx,
                request_id,
                "set_gate_budget",
                &command_scope,
                internal_request_digest.as_deref(),
                existing.run_id,
                gate_id,
            )
            .await?;
        }
        if let Some(audit) = mutation_audit {
            insert_gate_mutation_audit_tx(&mut tx, audit, gate_id).await?;
        }
        tx.commit().await?;
        return Ok(GateCommandOutcome {
            gate: existing,
            idempotent_replay: false,
        });
    }
    let producer_sequence = run_available_sequence_tx(&mut tx, existing.run_id).await?;
    if budget != Some(0) && applied_sequence != producer_sequence {
        return Err(StoreError::Conflict(format!(
            "run {} is waiting for policy evaluation",
            existing.run_id
        )));
    }
    let audit_sequence = producer_sequence + 1;
    let next_sequence = audit_sequence + 1;
    let reenabled = existing.budget == Some(0) && budget != Some(0);
    let active_from_sequence = if reenabled {
        next_sequence
    } else {
        existing.active_from_sequence
    };
    sqlx::query!(
        r#"
        UPDATE gates
        SET budget = $2,
            active_from_sequence = $3,
            updated_at = NOW()
        WHERE id = $1
        "#,
        gate_id,
        budget,
        active_from_sequence,
    )
    .execute(&mut *tx)
    .await?;
    insert_event_tx(
        &mut tx,
        existing.run_id,
        "gate",
        Some(&existing.name),
        None,
        serde_json::json!({
            "change": "budget_set",
            "gate_id": gate_id.to_string(),
            "gate_name": existing.name,
            "budget_before": existing.budget,
            "budget_after": budget,
            "active_from_sequence": active_from_sequence.to_string(),
        }),
    )
    .await?;
    let gate = get_gate_tx(&mut tx, gate_id).await?;
    if let Some(identity) = caller_identity.as_ref() {
        record_external_gate_command_tx(&mut tx, identity, &gate).await?;
    } else {
        record_gate_command_tx(
            &mut tx,
            request_id,
            "set_gate_budget",
            &command_scope,
            internal_request_digest.as_deref(),
            existing.run_id,
            gate_id,
        )
        .await?;
    }
    if let Some(audit) = mutation_audit {
        insert_gate_mutation_audit_tx(&mut tx, audit, gate_id).await?;
    }
    tx.commit().await?;
    Ok(GateCommandOutcome {
        gate,
        idempotent_replay: false,
    })
}

pub(super) async fn retire_gate(
    store: &PgCoreControlStore,
    request_id: &str,
    gate_id: Uuid,
    mutation_audit: Option<&GateMutationAudit>,
) -> Result<RetireGateOutcome, StoreError> {
    let command_scope = gate_id.to_string();
    let internal_request_digest = mutation_audit
        .is_none()
        .then(|| canonical_request_digest(&serde_json::json!({"gate_id": gate_id})))
        .transpose()?;
    validate_gate_command_identity(request_id, internal_request_digest.as_deref())?;
    let caller_identity = mutation_audit
        .map(|audit| {
            gate_command_identity(
                request_id,
                "retire_gate",
                &command_scope,
                &audit.principal,
                serde_json::json!({"gate_id": gate_id}),
            )
        })
        .transpose()?;
    let mut tx = store.pool().begin().await?;
    if let (Some(audit), Some(identity)) = (mutation_audit, caller_identity.as_ref()) {
        let receipt = external_command_replay_tx(&mut tx, identity).await?;
        authorize_gate_mutation_tx(&mut tx, store.authorization(), audit).await?;
        if let Some(receipt) = receipt {
            let outcome = replayed_external_retire_gate(receipt, None, gate_id)?;
            tx.commit().await?;
            return Ok(outcome);
        }
    } else if command_gate_replay_tx(
        &mut tx,
        request_id,
        "retire_gate",
        &command_scope,
        internal_request_digest.as_deref(),
    )
    .await?
    .is_some()
    {
        let gate = get_gate_tx(&mut tx, gate_id).await?;
        tx.commit().await?;
        return Ok(RetireGateOutcome {
            gate_id,
            retired: gate.retired_from_sequence.is_some(),
            retired_from_sequence: gate.retired_from_sequence,
            idempotent_replay: true,
        });
    }
    let run_id = sqlx::query_scalar!("SELECT run_id FROM gates WHERE id = $1", gate_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Gate",
            id: gate_id,
        })?;
    let lab_id = sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", run_id)
        .fetch_one(&mut *tx)
        .await?;
    if let Some(audit) = mutation_audit {
        if audit.lab_id != lab_id {
            return Err(StoreError::Forbidden(
                "Gate caller is outside the Run lab".into(),
            ));
        }
    }
    let applied_sequence = lock_run_policy_cursor_tx(&mut tx, run_id).await?;
    ensure_mutable_run_tx(&mut tx, run_id).await?;
    let gate = get_gate_tx_for_update(&mut tx, gate_id).await?;
    if gate.run_id != run_id {
        return Err(StoreError::Conflict(
            "Gate ownership changed during retirement".to_string(),
        ));
    }
    if let Some(caller_agent_id) =
        mutation_audit.and_then(|audit| audit.principal.managed_agent_id())
    {
        match gate.wake_target_mode {
            Some(GateWakeTargetMode::NewOnce | GateWakeTargetMode::NewEach) => {
                return Err(StoreError::Forbidden(
                    "Managed Agents cannot mutate lazy wake gates".into(),
                ));
            }
            Some(GateWakeTargetMode::Exact) | None => {
                if let Some(target_agent_id) = gate.wake_target_agent_id {
                    require_managed_agent_wake_target_tx(&mut tx, caller_agent_id, target_agent_id)
                        .await?;
                }
            }
        }
    }
    if let Some(retired_from_sequence) = gate.retired_from_sequence {
        let outcome = RetireGateOutcome {
            gate_id,
            retired: true,
            retired_from_sequence: Some(retired_from_sequence),
            idempotent_replay: false,
        };
        if let Some(identity) = caller_identity.as_ref() {
            record_external_retire_gate_tx(&mut tx, identity, gate.run_id, &outcome).await?;
        } else {
            record_gate_command_tx(
                &mut tx,
                request_id,
                "retire_gate",
                &command_scope,
                internal_request_digest.as_deref(),
                gate.run_id,
                gate_id,
            )
            .await?;
        }
        if let Some(audit) = mutation_audit {
            insert_gate_mutation_audit_tx(&mut tx, audit, gate_id).await?;
        }
        tx.commit().await?;
        return Ok(outcome);
    }
    let producer_sequence = run_available_sequence_tx(&mut tx, gate.run_id).await?;
    if applied_sequence != producer_sequence {
        return Err(StoreError::Conflict(format!(
            "run {} is waiting for policy evaluation",
            gate.run_id
        )));
    }
    // `gate.retired` is the command's audit fact at S. The immutable
    // definition applies through S and is inactive from S + 1.
    let audit_sequence = producer_sequence + 1;
    let retired_from_sequence = audit_sequence + 1;
    sqlx::query!(
        r#"
        UPDATE gates
        SET retired_from_sequence = $2,
            retired_at = NOW(),
            updated_at = NOW()
        WHERE id = $1
        "#,
        gate_id,
        retired_from_sequence,
    )
    .execute(&mut *tx)
    .await?;
    insert_event_tx(
        &mut tx,
        gate.run_id,
        "gate",
        Some(&gate.name),
        None,
        serde_json::json!({
            "change": "retired",
            "gate_id": gate_id.to_string(),
            "gate_name": gate.name,
            "effective_through_sequence": audit_sequence.to_string(),
            "retired_from_sequence": retired_from_sequence.to_string(),
        }),
    )
    .await?;
    let outcome = RetireGateOutcome {
        gate_id,
        retired: true,
        retired_from_sequence: Some(retired_from_sequence),
        idempotent_replay: false,
    };
    if let Some(identity) = caller_identity.as_ref() {
        record_external_retire_gate_tx(&mut tx, identity, gate.run_id, &outcome).await?;
    } else {
        record_gate_command_tx(
            &mut tx,
            request_id,
            "retire_gate",
            &command_scope,
            internal_request_digest.as_deref(),
            gate.run_id,
            gate_id,
        )
        .await?;
    }
    if let Some(audit) = mutation_audit {
        insert_gate_mutation_audit_tx(&mut tx, audit, gate_id).await?;
    }
    tx.commit().await?;
    Ok(outcome)
}

async fn active_gates_for_event_tx(
    tx: &mut Transaction<'_, Postgres>,
    event: &EventProjectionRow,
) -> Result<Vec<GateProjectionRow>, PolicyEvaluationError> {
    let run_id = event.run_id;
    let run_sequence = event.run_sequence;
    let rows = sqlx::query_as!(
        GateDbRow,
        r#"
        SELECT
            gate.id,
            gate.run_id,
            gate.created_by,
            gate.name,
            gate.description,
            gate.source,
            gate.budget,
            gate.input_schema,
            gate.active_from_sequence,
            gate.retired_from_sequence,
            gate.predicate,
            gate.actions,
            target.mode AS "wake_target_mode?",
            target.transcript_id AS "wake_target_agent_id?",
            gate.created_at,
            gate.updated_at
        FROM gates gate
        LEFT JOIN LATERAL (
            SELECT mode, transcript_id
            FROM gate_wake_targets
            WHERE gate_id = gate.id
            ORDER BY action_index
            LIMIT 1
        ) target ON true
        WHERE gate.run_id = $1
          AND gate.active_from_sequence <= $2
          AND (gate.retired_from_sequence IS NULL OR $2 < gate.retired_from_sequence)
          AND (gate.budget IS NULL OR gate.budget > 0)
        ORDER BY gate.created_at, gate.id
        "#,
        run_id,
        run_sequence,
    )
    .fetch_all(&mut **tx)
    .await?;
    rows.into_iter()
        .map(|row| {
            let gate_id = row.id;
            gate_projection_from_db(row).map_err(|error| {
                PolicyEvaluationError::from(error).at_event(event.id, vec![gate_id])
            })
        })
        .collect()
}

async fn metric_history_for_event_tx(
    tx: &mut Transaction<'_, Postgres>,
    event: &EventProjectionRow,
) -> Result<HashMap<String, Vec<f64>>, StoreError> {
    if event.event_type != "metric" {
        return Ok(HashMap::new());
    }
    let (Some(execution_attempt_id), Some(metric_name)) =
        (event.execution_attempt_id, event.event_name.as_deref())
    else {
        return Ok(HashMap::new());
    };
    let rows = sqlx::query!(
        r#"
        SELECT value AS "value!"
        FROM (
            SELECT
                COALESCE(payload -> 'value', 'null'::jsonb) AS value,
                run_sequence
            FROM events
            WHERE run_id = $1
              AND execution_attempt_id = $2
              AND event_type = 'metric'
              AND event_name = $3
              AND run_sequence <= $4
            ORDER BY run_sequence DESC
            LIMIT 1000
        ) recent
        ORDER BY run_sequence ASC
        "#,
        event.run_id,
        execution_attempt_id,
        metric_name,
        event.run_sequence,
    )
    .fetch_all(&mut **tx)
    .await?;
    let values = rows
        .into_iter()
        .filter_map(|row| row.value.as_f64())
        .collect::<Vec<_>>();
    Ok(HashMap::from([(metric_name.to_string(), values)]))
}

async fn existing_firing_tx(
    tx: &mut Transaction<'_, Postgres>,
    gate: &GateProjectionRow,
    trigger_event_id: i64,
) -> Result<Option<GateFireOutcome>, StoreError> {
    let firing = sqlx::query!(
        "SELECT id, budget_after FROM gate_firings \
         WHERE gate_id = $1 AND trigger_event_id = $2",
        gate.gate_id,
        trigger_event_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(firing) = firing else {
        return Ok(None);
    };
    let rows = sqlx::query!(
        "SELECT action_index, action, status, result \
         FROM gate_firing_actions WHERE gate_firing_id = $1 ORDER BY action_index",
        firing.id,
    )
    .fetch_all(&mut **tx)
    .await?;
    let actions = rows
        .into_iter()
        .map(|row| {
            let action =
                serde_json::from_value::<GateActionKind>(serde_json::Value::String(row.action))
                    .map_err(|error| {
                        StoreError::Internal(format!("invalid stored gate firing action: {error}"))
                    })?;
            Ok(GateFiringActionOutcome {
                action_index: usize::try_from(row.action_index).map_err(|_| {
                    StoreError::Internal("negative gate firing action index".to_string())
                })?,
                action,
                status: row.status,
                result: row.result,
                live_routes: Vec::new(),
            })
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    let created_event_id = sqlx::query_scalar!(
        "SELECT id FROM events \
         WHERE run_id = $1 AND event_type = 'gate' AND payload->>'change' = 'fired' \
           AND payload ->> 'gate_firing_id' = $2 \
         ORDER BY run_sequence LIMIT 1",
        gate.run_id,
        firing.id.to_string(),
    )
    .fetch_optional(&mut **tx)
    .await?;
    let mut gate = gate.clone();
    gate.budget = firing.budget_after;
    Ok(Some(GateFireOutcome {
        gate,
        fired: true,
        idempotent_replay: true,
        created_event_id,
        gate_firing_id: Some(firing.id),
        actions,
        notification: None,
    }))
}

async fn fire_gate_tx(
    tx: &mut Transaction<'_, Postgres>,
    mut gate: GateProjectionRow,
    trigger: &EventProjectionRow,
) -> Result<GateFireOutcome, StoreError> {
    if let Some(outcome) = existing_firing_tx(tx, &gate, trigger.id).await? {
        return Ok(outcome);
    }
    let budget_before = sqlx::query_scalar!(
        "SELECT budget FROM gates WHERE id = $1 FOR UPDATE",
        gate.gate_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Gate",
        id: gate.gate_id,
    })?;
    if budget_before == Some(0) {
        gate.budget = budget_before;
        return Ok(GateFireOutcome {
            gate,
            fired: false,
            idempotent_replay: false,
            created_event_id: None,
            gate_firing_id: None,
            actions: Vec::new(),
            notification: None,
        });
    }
    let budget_after = budget_before.map(|budget| budget - 1);
    sqlx::query!(
        "UPDATE gates SET budget = $2, updated_at = NOW() WHERE id = $1",
        gate.gate_id,
        budget_after,
    )
    .execute(&mut **tx)
    .await?;
    let gate_firing_id = Uuid::new_v4();
    sqlx::query!(
        r#"
        INSERT INTO gate_firings (
            id,
            gate_id,
            trigger_event_id,
            trigger_run_sequence,
            budget_before,
            budget_after
        )
        VALUES ($1, $2, $3, $4, $5, $6)
        "#,
        gate_firing_id,
        gate.gate_id,
        trigger.id,
        trigger.run_sequence,
        budget_before,
        budget_after,
    )
    .execute(&mut **tx)
    .await?;

    let mut outcomes = Vec::with_capacity(gate.actions.len());
    let mut notification = None;
    for (action_index, action) in gate.actions.iter().enumerate() {
        let action_index_db = i32::try_from(action_index)
            .map_err(|_| StoreError::Validation("too many gate actions".to_string()))?;
        let action_kind = action.kind();
        sqlx::query!(
            r#"
            INSERT INTO gate_firing_actions (
                gate_firing_id, action_index, action, status, result
            )
            VALUES ($1, $2, $3, 'pending', '{}'::jsonb)
            "#,
            gate_firing_id,
            action_index_db,
            action_kind.as_str(),
        )
        .execute(&mut **tx)
        .await?;
        let effect = if action.kind().is_control() {
            run_deliveries::enqueue_action_tx(
                tx,
                &gate,
                gate_firing_id,
                action_index,
                action,
                trigger,
            )
            .await?
        } else {
            apply_gate_action_tx(
                tx,
                &gate,
                gate_firing_id,
                action_index,
                action,
                gate.run_id,
                None,
                trigger,
                Utc::now(),
            )
            .await?
        };
        sqlx::query!(
            r#"
            UPDATE gate_firing_actions
            SET status = $3, result = $4, updated_at = NOW()
            WHERE gate_firing_id = $1 AND action_index = $2
            "#,
            gate_firing_id,
            action_index_db,
            effect.status,
            effect.result,
        )
        .execute(&mut **tx)
        .await?;
        if effect.notification.is_some() {
            notification = effect.notification.clone();
        }
        outcomes.push(GateFiringActionOutcome {
            action_index,
            action: action_kind,
            status: effect.status,
            result: effect.result,
            live_routes: effect.live_routes,
        });
    }
    let projected_actions = outcomes
        .iter()
        .map(|outcome| {
            serde_json::json!({
                "action": outcome.action.as_str(),
                "status": outcome.status,
                "result": outcome.result,
            })
        })
        .collect::<Vec<_>>();
    let created_event_id = insert_event_tx(
        tx,
        gate.run_id,
        "gate",
        Some(&gate.name),
        None,
        serde_json::json!({
            "change": "fired",
            "gate_id": gate.gate_id.to_string(),
            "gate_firing_id": gate_firing_id.to_string(),
            "gate_name": gate.name,
            "trigger_event_id": trigger.id.to_string(),
            "trigger_run_sequence": trigger.run_sequence.to_string(),
            "budget_before": budget_before,
            "budget_after": budget_after,
            "actions": projected_actions,
        }),
    )
    .await?;
    gate.budget = budget_after;
    Ok(GateFireOutcome {
        gate,
        fired: true,
        idempotent_replay: false,
        created_event_id: Some(created_event_id),
        gate_firing_id: Some(gate_firing_id),
        actions: outcomes,
        notification,
    })
}

async fn evaluate_gate_event_tx(
    tx: &mut Transaction<'_, Postgres>,
    event: EventProjectionRow,
) -> Result<GateEvaluationOutcome, PolicyEvaluationError> {
    if !event_can_evaluate_gates(&event.event_type) {
        return Ok(GateEvaluationOutcome {
            run_id: event.run_id,
            trigger_event_id: event.id,
            trigger_run_sequence: event.run_sequence,
            evaluated: false,
            idempotent_replay: false,
            fired_gates: Vec::new(),
            skipped_reason: Some("event_type_is_not_gate_relevant".to_string()),
        });
    }
    let gates = active_gates_for_event_tx(tx, &event).await?;
    if gates.is_empty() {
        return Ok(GateEvaluationOutcome {
            run_id: event.run_id,
            trigger_event_id: event.id,
            trigger_run_sequence: event.run_sequence,
            evaluated: true,
            idempotent_replay: false,
            fired_gates: Vec::new(),
            skipped_reason: Some("no_active_gates".to_string()),
        });
    }
    let candidates = gates
        .iter()
        .enumerate()
        .map(|(created_order, gate)| GateEvaluationCandidate {
            gate_id: gate.gate_id.to_string(),
            name: gate.name.clone(),
            predicate: gate.predicate.clone(),
            budget: gate.budget,
            actions: gate.actions.clone(),
            created_order: created_order as i64,
        })
        .collect::<Vec<_>>();
    let evaluation_event = GateEvaluationEvent {
        id: event.id,
        run_id: event.run_id.to_string(),
        node_id: event.node_id.clone(),
        block: node_targets::event_block_ref_tx(tx, &event).await?,
        event_type: event.event_type.clone(),
        event_name: event.event_name.clone(),
        payload: event.payload.clone(),
    };
    let needs_metric_history = event.event_name.as_deref().is_some_and(|metric_name| {
        event.event_type == "metric"
            && gates.iter().any(|gate| {
                gate_predicate_requires_metric_history(
                    &gate.predicate,
                    metric_name,
                    event.node_id.as_deref(),
                    evaluation_event
                        .block
                        .as_ref()
                        .map(|block| (block.repo_url.as_str(), block.block_key.as_str())),
                )
            })
    });
    let metric_history = if needs_metric_history {
        metric_history_for_event_tx(tx, &event).await?
    } else {
        HashMap::new()
    };
    let matched = gates_to_fire_for_event(&candidates, &evaluation_event, &metric_history)
        .map_err(|error| {
            let athena_core_control::GateEvaluationError::Cycle(ref ids) = error;
            let gate_ids = gates
                .iter()
                .filter(|gate| ids.contains(&gate.gate_id.to_string()))
                .map(|gate| gate.gate_id)
                .collect();
            PolicyEvaluationError::from(StoreError::Validation(format!(
                "invalid gate graph: {error:?}"
            )))
            .at_event(event.id, gate_ids)
        })?;
    let gates_by_id = gates
        .into_iter()
        .map(|gate| (gate.gate_id.to_string(), gate))
        .collect::<HashMap<_, _>>();
    let mut fired_gates = Vec::new();
    for candidate in matched {
        let gate = gates_by_id
            .get(&candidate.gate_id)
            .cloned()
            .ok_or_else(|| {
                StoreError::Internal(format!(
                    "matched gate {} was absent from projection",
                    candidate.gate_id
                ))
            })?;
        let gate_id = gate.gate_id;
        let fire = fire_gate_tx(tx, gate, &event).await.map_err(|error| {
            PolicyEvaluationError::from(error).at_event(event.id, vec![gate_id])
        })?;
        if !fire.fired {
            continue;
        }
        fired_gates.push(GateEvaluationFireOutcome {
            gate: fire.gate,
            created_event_id: fire.created_event_id,
            gate_firing_id: fire
                .gate_firing_id
                .expect("a fired gate always has a firing id"),
            actions: fire.actions,
            notification: fire.notification,
        });
    }
    Ok(GateEvaluationOutcome {
        run_id: event.run_id,
        trigger_event_id: event.id,
        trigger_run_sequence: event.run_sequence,
        evaluated: true,
        idempotent_replay: false,
        fired_gates,
        skipped_reason: None,
    })
}

pub(super) async fn get_gate(
    pool: &PgPool,
    gate_id: Uuid,
) -> Result<GateProjectionRow, StoreError> {
    let mut tx = pool.begin().await?;
    let gate = get_gate_tx(&mut tx, gate_id).await?;
    tx.commit().await?;
    Ok(gate)
}

pub(super) async fn list_gates(
    pool: &PgPool,
    run_id: Uuid,
    filter: GateListFilter,
) -> Result<Vec<GateProjectionRow>, StoreError> {
    let mut tx = pool.begin().await?;
    let gates = list_gates_for_run_filtered_tx(&mut tx, run_id, filter).await?;
    tx.commit().await?;
    Ok(gates)
}
