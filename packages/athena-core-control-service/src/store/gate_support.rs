use super::*;

#[derive(Debug)]
pub(crate) struct GateDbRow {
    pub(crate) id: Uuid,
    pub(crate) run_id: Uuid,
    pub(crate) created_by: Option<Uuid>,
    pub(crate) name: String,
    pub(crate) description: Option<String>,
    pub(crate) source: String,
    pub(crate) budget: Option<i64>,
    pub(crate) input_schema: Option<serde_json::Value>,
    pub(crate) active_from_sequence: i64,
    pub(crate) retired_from_sequence: Option<i64>,
    pub(crate) predicate: serde_json::Value,
    pub(crate) actions: serde_json::Value,
    pub(crate) wake_target_mode: Option<String>,
    pub(crate) wake_target_agent_id: Option<Uuid>,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
}

pub(crate) fn actions_from_json(
    gate_id: Uuid,
    value: serde_json::Value,
) -> Result<Vec<GateActionDefinition>, StoreError> {
    athena_core_control::gates::decode_stored_gate_actions(value).map_err(|error| {
        StoreError::Internal(format!(
            "gate {gate_id} has invalid stored actions: {error}"
        ))
    })
}

pub(crate) fn gate_projection_from_db(row: GateDbRow) -> Result<GateProjectionRow, StoreError> {
    let gate_id = row.id;
    let predicate = GatePredicate::from_value(row.predicate).map_err(|error| {
        StoreError::Internal(format!(
            "gate {gate_id} has an invalid stored predicate: {error}"
        ))
    })?;
    let actions = actions_from_json(gate_id, row.actions)?;
    let wake_target_mode = row
        .wake_target_mode
        .map(|mode| {
            mode.parse::<GateWakeTargetMode>().map_err(|_| {
                StoreError::Internal(format!(
                    "gate {gate_id} has invalid wake target mode {mode}"
                ))
            })
        })
        .transpose()?;
    Ok(GateProjectionRow {
        gate_id,
        run_id: row.run_id,
        created_by: row.created_by,
        name: row.name,
        description: row.description,
        predicate,
        actions,
        wake_target_mode,
        wake_target_agent_id: row.wake_target_agent_id,
        budget: row.budget,
        input_schema: row.input_schema,
        source: row.source,
        active_from_sequence: row.active_from_sequence,
        retired_from_sequence: row.retired_from_sequence,
        created_at: row.created_at,
        updated_at: row.updated_at,
    })
}

pub(crate) async fn get_gate_tx(
    tx: &mut Transaction<'_, Postgres>,
    gate_id: Uuid,
) -> Result<GateProjectionRow, StoreError> {
    let row = sqlx::query_as!(
        GateDbRow,
        r#"
        SELECT
            gate.id, gate.run_id, gate.created_by, gate.name, gate.description,
            gate.source, gate.budget, gate.input_schema, gate.active_from_sequence,
            gate.retired_from_sequence, gate.predicate, gate.actions,
            target.mode AS "wake_target_mode?",
            target.transcript_id AS "wake_target_agent_id?",
            gate.created_at, gate.updated_at
        FROM gates gate
        LEFT JOIN LATERAL (
            SELECT mode, transcript_id
            FROM gate_wake_targets
            WHERE gate_id = gate.id
            ORDER BY action_index
            LIMIT 1
        ) target ON true
        WHERE gate.id = $1
        "#,
        gate_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "Gate",
            id: gate_id,
        });
    };
    gate_projection_from_db(row)
}

pub(crate) async fn get_gate_tx_for_update(
    tx: &mut Transaction<'_, Postgres>,
    gate_id: Uuid,
) -> Result<GateProjectionRow, StoreError> {
    let row = sqlx::query_as!(
        GateDbRow,
        r#"
        SELECT
            gate.id, gate.run_id, gate.created_by, gate.name, gate.description,
            gate.source, gate.budget, gate.input_schema, gate.active_from_sequence,
            gate.retired_from_sequence, gate.predicate, gate.actions,
            target.mode AS "wake_target_mode?",
            target.transcript_id AS "wake_target_agent_id?",
            gate.created_at, gate.updated_at
        FROM gates gate
        LEFT JOIN LATERAL (
            SELECT mode, transcript_id
            FROM gate_wake_targets
            WHERE gate_id = gate.id
            ORDER BY action_index
            LIMIT 1
        ) target ON true
        WHERE gate.id = $1
        FOR UPDATE OF gate
        "#,
        gate_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::NotFound {
            entity: "Gate",
            id: gate_id,
        });
    };
    gate_projection_from_db(row)
}

pub(crate) async fn list_gates_for_run_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<Vec<GateProjectionRow>, StoreError> {
    list_gates_for_run_filtered_tx(tx, run_id, GateListFilter::All).await
}

pub(crate) async fn list_gates_for_run_filtered_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    filter: GateListFilter,
) -> Result<Vec<GateProjectionRow>, StoreError> {
    let (exclude_retired, require_positive_budget) = match filter {
        GateListFilter::All => (false, false),
        GateListFilter::NonRetired => (true, false),
        GateListFilter::ActiveOnly => (true, true),
    };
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
          AND (NOT $2 OR gate.retired_from_sequence IS NULL)
          AND (NOT $3 OR gate.budget IS NULL OR gate.budget > 0)
        ORDER BY gate.created_at, gate.id
        "#,
        run_id,
        exclude_retired,
        require_positive_budget,
    )
    .fetch_all(&mut **tx)
    .await?;
    rows.into_iter()
        .map(gate_projection_from_db)
        .collect::<Result<Vec<_>, _>>()
}

pub(crate) async fn ensure_mutable_run_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<(), StoreError> {
    let status = sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1 FOR UPDATE", run_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        })?;
    let status = parse_run_status(&status)
        .ok_or_else(|| StoreError::Conflict(format!("run {run_id} has invalid status {status}")))?;
    if status.is_terminal() {
        return Err(StoreError::Conflict(format!(
            "cannot mutate gates for terminal run {run_id}"
        )));
    }
    Ok(())
}

pub(crate) async fn run_available_sequence_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<i64, StoreError> {
    sqlx::query_scalar!(
        "SELECT available_sequence FROM run_event_heads WHERE run_id = $1 FOR UPDATE",
        run_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })
}

/// Lock the consumer cursor before any gate/run rows. Gate evaluation uses
/// this same order, preventing policy mutation from inverting its locks.
pub(crate) async fn lock_run_policy_cursor_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<i64, StoreError> {
    sqlx::query_scalar!(
        "SELECT applied_sequence FROM run_policy_state WHERE run_id = $1 FOR UPDATE",
        run_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })
}

/// Canonicalize action order and extract routing parameters into the single
/// durable action-target record. Public reads project that record separately.
pub(crate) fn sanitize_gate_actions(
    actions: Vec<GateActionDefinition>,
) -> Result<(Vec<GateActionDefinition>, Vec<PreparedRunWakeTarget>), StoreError> {
    let mut actions = athena_core_control::canonicalize_gate_actions(actions)
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    let mut targets = Vec::new();
    for (action_index, action) in actions.iter_mut().enumerate() {
        if let GateActionDefinition::Wake { action_params } = action {
            let transcript_id = action_params.agent_id.take();
            let agent_mode = action_params.agent_mode.take();
            let mode = match (transcript_id, agent_mode) {
                (Some(_), None) => GateWakeTargetMode::Exact,
                (None, Some(WakeAgentMode::NewOnce)) => GateWakeTargetMode::NewOnce,
                (None, Some(WakeAgentMode::NewEach)) => GateWakeTargetMode::NewEach,
                (Some(_), Some(_)) => {
                    return Err(StoreError::Validation(
                        "wake agent_id and agent_mode are mutually exclusive".to_string(),
                    ))
                }
                (None, None) => {
                    return Err(StoreError::Validation(
                        "wake requires agent_id or agent_mode".to_string(),
                    ))
                }
            };
            targets.push(PreparedRunWakeTarget {
                action_index,
                mode,
                transcript_id,
                model_route_id: None,
            });
        }
    }
    Ok((actions, targets))
}

pub(crate) fn actions_json(actions: &[GateActionDefinition]) -> serde_json::Value {
    serde_json::Value::Array(actions.iter().map(GateActionDefinition::to_value).collect())
}

/// Project persisted gate actions and their targets into the durable public
/// event shape. Target identity does not grant access to the Agent's content.
pub(crate) fn public_gate_actions_json(
    actions: &[GateActionDefinition],
    wake_targets: &[PreparedRunWakeTarget],
) -> Result<serde_json::Value, StoreError> {
    let mut projected = actions
        .iter()
        .map(GateActionDefinition::to_value)
        .collect::<Vec<_>>();
    let targets = wake_targets
        .iter()
        .map(|target| (target.action_index, target))
        .collect::<BTreeMap<_, _>>();
    if targets.len() != wake_targets.len() {
        return Err(StoreError::Validation(
            "wake target action indexes must be unique".to_string(),
        ));
    }
    for (index, action) in actions.iter().enumerate() {
        let target = targets.get(&index);
        if action.kind() != GateActionKind::Wake {
            if target.is_some() {
                return Err(StoreError::Validation(format!(
                    "wake target action index {index} does not identify a wake action"
                )));
            }
            continue;
        }
        let target = target.ok_or_else(|| {
            StoreError::Validation(format!("wake action index {index} has no routing target"))
        })?;
        let params = projected[index]
            .get_mut("action_params")
            .and_then(serde_json::Value::as_object_mut)
            .ok_or_else(|| {
                StoreError::Internal(format!(
                    "wake action index {index} has no canonical action_params"
                ))
            })?;
        params.insert(
            "agent_id".to_string(),
            serde_json::json!(target.transcript_id),
        );
        params.insert(
            "agent_mode".to_string(),
            serde_json::Value::String(target.mode.as_str().to_string()),
        );
    }
    if targets.keys().any(|index| *index >= actions.len()) {
        return Err(StoreError::Validation(
            "wake target action index is out of range".to_string(),
        ));
    }
    Ok(serde_json::Value::Array(projected))
}

pub(crate) async fn require_managed_agent_wake_target_tx(
    tx: &mut Transaction<'_, Postgres>,
    caller_agent_id: Uuid,
    target_agent_id: Uuid,
) -> Result<(), StoreError> {
    let actor = super::agent_tree::lineage_tx(tx, caller_agent_id).await?;
    let recipient = super::agent_tree::lineage_tx(tx, target_agent_id).await?;
    if !actor
        .relationship_to(&recipient)
        .permits(athena_core_control::agent_tree::AgentOperation::Wake)
    {
        return Err(StoreError::Forbidden(
            "Agent cannot target an unrelated Agent for a gate wake".into(),
        ));
    }
    Ok(())
}

pub(crate) async fn validate_exact_wake_target_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    transcript_id: Uuid,
    caller_managed_agent_id: Option<Uuid>,
) -> Result<(), StoreError> {
    let valid = sqlx::query_scalar!(
        r#"
        SELECT EXISTS (
            SELECT 1
            FROM runs run
            JOIN session_transcripts transcript
              ON transcript.id = $2
             AND transcript.user_id = run.principal_user_id
            JOIN athena_sessions session
              ON session.id = transcript.session_id
             AND session.lab_id = run.lab_id
             AND transcript.lifecycle_generation = session.lifecycle_generation
             AND transcript.ended_at IS NULL
            WHERE run.id = $1
              AND (
                run.launch_session_id IS NULL
                OR transcript.session_id = run.launch_session_id
              )
              AND session.archived_at IS NULL
              AND session.archive_operation_id IS NULL
        ) AS "value!"
        "#,
        run_id,
        transcript_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    if !valid {
        return Err(StoreError::Validation(format!(
            "wake transcript {transcript_id} is not an active transcript available to the run principal"
        )));
    }
    if let Some(caller_agent_id) = caller_managed_agent_id {
        require_managed_agent_wake_target_tx(tx, caller_agent_id, transcript_id).await?;
    }
    Ok(())
}

pub(crate) async fn insert_wake_targets_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    gate_id: Uuid,
    actions: &[GateActionDefinition],
    wake_targets: &[PreparedRunWakeTarget],
    caller_managed_agent_id: Option<Uuid>,
) -> Result<(), StoreError> {
    let targets = wake_targets
        .iter()
        .map(|target| (target.action_index, target))
        .collect::<BTreeMap<_, _>>();
    if targets.len() != wake_targets.len() {
        return Err(StoreError::Validation(
            "wake target action indexes must be unique".to_string(),
        ));
    }
    let has_lazy_target = wake_targets.iter().any(|target| {
        matches!(
            target.mode,
            GateWakeTargetMode::NewOnce | GateWakeTargetMode::NewEach
        )
    });
    if has_lazy_target && caller_managed_agent_id.is_some() {
        return Err(StoreError::Forbidden(
            "Managed Agents cannot create lazy wake targets; use an exact agent_id within your Agent tree"
                .into(),
        ));
    }
    let launch_session_id = if has_lazy_target {
        sqlx::query_scalar!("SELECT launch_session_id FROM runs WHERE id = $1", run_id)
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Run",
                id: run_id,
            })?
    } else {
        None
    };
    for target in wake_targets {
        match (&target.mode, target.transcript_id, target.model_route_id) {
            (GateWakeTargetMode::Exact, Some(transcript_id), None) => {
                validate_exact_wake_target_tx(tx, run_id, transcript_id, caller_managed_agent_id)
                    .await?;
            }
            (GateWakeTargetMode::Exact, None, _) => {
                return Err(StoreError::Validation(
                    "exact wake target requires agent_id".to_string(),
                ));
            }
            (GateWakeTargetMode::Exact, Some(_), Some(_)) => {
                return Err(StoreError::Validation(
                    "exact wake target cannot declare a model route".to_string(),
                ));
            }
            (GateWakeTargetMode::NewOnce | GateWakeTargetMode::NewEach, Some(_), _) => {
                return Err(StoreError::Validation(
                    "new wake target cannot declare transcript_id".to_string(),
                ));
            }
            (GateWakeTargetMode::NewOnce | GateWakeTargetMode::NewEach, None, model_route_id)
                if model_route_id.is_some() == launch_session_id.is_some() => {}
            (GateWakeTargetMode::NewOnce | GateWakeTargetMode::NewEach, None, _) => {
                return Err(StoreError::Validation(
                    "session-backed lazy wake targets require one exact model route".to_string(),
                ));
            }
        }
    }
    for (action_index, action) in actions.iter().enumerate() {
        if action.kind() != GateActionKind::Wake {
            if targets.contains_key(&action_index) {
                return Err(StoreError::Validation(format!(
                    "wake target action index {action_index} does not identify a wake action"
                )));
            }
            continue;
        }
        let target = targets.get(&action_index).ok_or_else(|| {
            StoreError::Validation(format!(
                "wake action index {action_index} has no routing target"
            ))
        })?;
        if let GateActionDefinition::Wake { action_params } = action {
            if (target.mode != GateWakeTargetMode::Exact) != action_params.approval_mode.is_some() {
                return Err(StoreError::Validation(
                    "lazy wakes require a resolved approval_mode; exact wakes cannot declare one"
                        .into(),
                ));
            }
        }
        let action_index_db = i32::try_from(action_index)
            .map_err(|_| StoreError::Validation("too many gate actions".to_string()))?;
        let mode = target.mode.as_str();
        sqlx::query!(
            r#"
            INSERT INTO gate_wake_targets (
                gate_id,
                action_index,
                mode,
                transcript_id,
                target_resolved,
                model_route_id
            )
            VALUES ($1, $2, $3, $4, $5, $6)
            "#,
            gate_id,
            action_index_db,
            mode,
            target.transcript_id,
            matches!(&target.mode, GateWakeTargetMode::Exact),
            target.model_route_id,
        )
        .execute(&mut **tx)
        .await?;
    }
    for target in wake_targets {
        if target.action_index >= actions.len() {
            return Err(StoreError::Validation(format!(
                "wake target action index {} is out of range",
                target.action_index
            )));
        }
    }
    Ok(())
}

pub(crate) fn collect_gate_refs(predicate: &GatePredicate) -> Result<Vec<Uuid>, StoreError> {
    fn visit(value: &serde_json::Value, refs: &mut BTreeSet<Uuid>) -> Result<(), StoreError> {
        let Some(object) = value.as_object() else {
            return Ok(());
        };
        if object.get("type").and_then(serde_json::Value::as_str) == Some("gate_ref") {
            let raw = object
                .get("gate_id")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| StoreError::Validation("gate_ref requires gate_id".to_string()))?;
            let gate_id = Uuid::parse_str(raw).map_err(|_| {
                StoreError::Validation("gate_ref gate_id must be a UUID".to_string())
            })?;
            refs.insert(gate_id);
        }
        if let Some(predicates) = object
            .get("predicates")
            .and_then(serde_json::Value::as_array)
        {
            for child in predicates {
                visit(child, refs)?;
            }
        }
        if let Some(when) = object.get("when") {
            visit(when, refs)?;
        }
        Ok(())
    }

    let mut refs = BTreeSet::new();
    visit(&predicate.to_value(), &mut refs)?;
    Ok(refs.into_iter().collect())
}

pub(crate) async fn validate_runtime_gate_graph_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    proposed_gate_id: Uuid,
    proposed_name: &str,
    proposed_predicate: &GatePredicate,
    proposed_actions: &[GateActionDefinition],
    proposed_budget: Option<i64>,
) -> Result<(), StoreError> {
    let refs = collect_gate_refs(proposed_predicate)?;
    if refs.iter().any(|gate_id| *gate_id == proposed_gate_id) {
        return Err(StoreError::Validation(
            "gate_ref graph contains a self reference".to_string(),
        ));
    }
    if !refs.is_empty() {
        let count = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"count!\" FROM gates \
             WHERE run_id = $1 AND id = ANY($2) AND retired_from_sequence IS NULL",
            run_id,
            &refs,
        )
        .fetch_one(&mut **tx)
        .await?;
        if count != refs.len() as i64 {
            return Err(StoreError::Validation(
                "gate_ref must reference active gates in the same run".to_string(),
            ));
        }
    }

    let mut candidates = list_gates_for_run_tx(tx, run_id)
        .await?
        .into_iter()
        .filter(|gate| gate.retired_from_sequence.is_none() && gate.gate_id != proposed_gate_id)
        .enumerate()
        .map(|(created_order, gate)| GateEvaluationCandidate {
            gate_id: gate.gate_id.to_string(),
            name: gate.name,
            predicate: gate.predicate,
            budget: gate.budget,
            actions: gate.actions,
            created_order: created_order as i64,
        })
        .collect::<Vec<_>>();
    candidates.push(GateEvaluationCandidate {
        gate_id: proposed_gate_id.to_string(),
        name: proposed_name.to_string(),
        predicate: proposed_predicate.clone(),
        budget: proposed_budget,
        actions: proposed_actions.to_vec(),
        created_order: i64::MAX,
    });
    let dummy = GateEvaluationEvent {
        id: 0,
        run_id: run_id.to_string(),
        node_id: None,
        block: None,
        event_type: "irrelevant".to_string(),
        event_name: None,
        payload: serde_json::json!({}),
    };
    gates_to_fire_for_event(&candidates, &dummy, &HashMap::new())
        .map_err(|error| StoreError::Validation(format!("invalid gate_ref graph: {error:?}")))?;
    Ok(())
}

pub(crate) struct GateActionEffect {
    pub(crate) status: String,
    pub(crate) result: serde_json::Value,
    pub(crate) live_routes: Vec<AttemptRouteRow>,
    pub(crate) notification: Option<RunLiveNotification>,
}

#[derive(Debug, sqlx::FromRow)]
struct ReleaseHeldNodesLedgerRow {
    request_digest: Option<String>,
    result: serde_json::Value,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct ReleaseHeldNodesReplay {
    released_node_ids: Vec<String>,
    held_nodes: Option<serde_json::Value>,
}

fn semantic_skip(reason: impl Into<String>) -> GateActionEffect {
    GateActionEffect {
        status: "skipped".to_string(),
        result: serde_json::json!({"reason": reason.into()}),
        live_routes: Vec::new(),
        notification: None,
    }
}

pub(crate) async fn apply_gate_action_tx(
    tx: &mut Transaction<'_, Postgres>,
    gate: &GateProjectionRow,
    gate_firing_id: Uuid,
    action_index: usize,
    action: &GateActionDefinition,
    target_run_id: Uuid,
    selected_node_ids: Option<&[String]>,
    trigger: &EventProjectionRow,
    now: DateTime<Utc>,
) -> Result<GateActionEffect, StoreError> {
    if selected_node_ids.is_some_and(|ids| ids.is_empty()) {
        return Ok(semantic_skip("target matches no materialized nodes"));
    }
    match action {
        GateActionDefinition::Start { .. } | GateActionDefinition::Resume { .. } => {
            let expected = if action.kind() == GateActionKind::Start {
                RunStatus::Created
            } else {
                RunStatus::Paused
            };
            let row = sqlx::query!(
                "SELECT status, pause_review_id FROM runs WHERE id = $1 FOR UPDATE",
                target_run_id
            )
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Run",
                id: target_run_id,
            })?;
            let status = row.status;
            if parse_run_status(&status) != Some(expected) {
                return Ok(semantic_skip(format!(
                    "run is {status}; {} requires {}",
                    action.kind().as_str(),
                    run_status_wire(expected)
                )));
            }
            let outcome = if expected == RunStatus::Paused {
                let review_id = row.pause_review_id.ok_or_else(|| {
                    StoreError::Conflict(format!("Paused Run {target_run_id} has no review ID"))
                })?;
                let decision = ReviewDecision {
                    expected: review_id.to_string(),
                    input: None,
                };
                match run_lifecycle::resume_run_without_idempotency_tx(tx, target_run_id, decision)
                    .await
                {
                    Err(StoreError::Validation(reason)) => return Ok(semantic_skip(reason)),
                    result => result?,
                }
            } else {
                run_lifecycle::transition_run_status_without_idempotency_tx(
                    tx,
                    target_run_id,
                    RunStatus::Created,
                    RunStatus::Running,
                    None,
                )
                .await?
            };
            Ok(GateActionEffect {
                status: "succeeded".into(),
                result: serde_json::json!({"outcome": gate_action_result_wire(action.kind())}),
                live_routes: Vec::new(),
                notification: outcome.notification,
            })
        }
        GateActionDefinition::Pause { .. } => {
            let status = sqlx::query_scalar!(
                "SELECT status FROM runs WHERE id = $1 FOR UPDATE",
                target_run_id
            )
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Run",
                id: target_run_id,
            })?;
            if status != "running" {
                return Ok(semantic_skip(format!(
                    "run is {status}; pause requires running"
                )));
            }
            run_lifecycle::persist_pause_tx(
                tx,
                target_run_id,
                run_lifecycle::PauseSource::Gate {
                    gate,
                    firing_id: gate_firing_id,
                    paused_at: now,
                },
            )
            .await?;
            Ok(GateActionEffect {
                status: "succeeded".to_string(),
                result: serde_json::json!({"outcome": "paused"}),
                live_routes: Vec::new(),
                notification: Some(
                    super::run_notifications::status_after_mutation_tx(tx, target_run_id).await?,
                ),
            })
        }
        GateActionDefinition::Hold { .. } => {
            let node_ids = selected_node_ids.expect("hold has a target");
            let status = sqlx::query_scalar!(
                "SELECT status FROM runs WHERE id = $1 FOR UPDATE",
                target_run_id
            )
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Run",
                id: target_run_id,
            })?;
            if parse_run_status(&status).is_some_and(RunStatus::is_terminal) {
                return Ok(semantic_skip("run is terminal"));
            }
            let held_nodes: Option<serde_json::Value> =
                sqlx::query_scalar!("SELECT held_nodes FROM runs WHERE id = $1", target_run_id)
                    .fetch_one(&mut **tx)
                    .await?;
            let mut held = match held_nodes {
                Some(serde_json::Value::Object(map)) => map,
                Some(serde_json::Value::Null) | None => serde_json::Map::new(),
                Some(_) => {
                    return Err(StoreError::Conflict(format!(
                        "run {} has invalid held_nodes",
                        target_run_id
                    )))
                }
            };
            let node_ids = node_ids
                .iter()
                .filter(|id| !held.contains_key(*id))
                .cloned()
                .collect::<Vec<_>>();
            if node_ids.is_empty() {
                return Ok(semantic_skip("target nodes are already held"));
            }
            let hold = serde_json::json!({
                "review_id": gate_firing_id,
                "gate_id": gate.gate_id.to_string(),
                "gate_firing_id": gate_firing_id.to_string(),
                "gate_name": gate.name,
                "held_at": now.to_rfc3339(),
            });
            for node_id in &node_ids {
                held.insert(node_id.clone(), hold.clone());
            }
            sqlx::query!(
                "UPDATE runs SET held_nodes = $2 WHERE id = $1",
                target_run_id,
                serde_json::Value::Object(held),
            )
            .execute(&mut **tx)
            .await?;
            insert_event_tx(
                tx,
                target_run_id,
                "nodes_held",
                Some("nodes_held"),
                None,
                serde_json::json!({
                    "node_ids": node_ids,
                    "gate_id": gate.gate_id.to_string(),
                    "gate_firing_id": gate_firing_id.to_string(),
                    "gate_name": gate.name,
                }),
            )
            .await?;
            Ok(GateActionEffect {
                status: "succeeded".to_string(),
                result: serde_json::json!({
                    "outcome": "nodes_held",
                    "node_ids": node_ids,
                }),
                live_routes: Vec::new(),
                notification: None,
            })
        }
        GateActionDefinition::Kill { .. } => {
            let status = sqlx::query_scalar!(
                "SELECT status FROM runs WHERE id = $1 FOR UPDATE",
                target_run_id
            )
            .fetch_optional(&mut **tx)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Run",
                id: target_run_id,
            })?;
            if parse_run_status(&status).is_some_and(RunStatus::is_terminal) {
                return Ok(semantic_skip("run is terminal"));
            }
            let (live_routes, notification) = match selected_node_ids {
                Some(node_ids) => {
                    let outcome = apply_node_kill_tx(
                        tx,
                        target_run_id,
                        node_ids,
                        now,
                        "Node kill requested by gate",
                    )
                    .await?;
                    match outcome {
                        run_kill::NodeKillResult::Applied(outcome) => (outcome.live_routes, None),
                        run_kill::NodeKillResult::Rejected(rejection) => {
                            return Ok(GateActionEffect {
                                status: "failed".to_string(),
                                result: serde_json::json!({
                                    "reason": rejection.to_string(),
                                    "node_ids": node_ids,
                                }),
                                live_routes: Vec::new(),
                                notification: None,
                            });
                        }
                    }
                }
                None => {
                    let outcome =
                        apply_run_kill_tx(tx, target_run_id, now, "Run kill requested by gate")
                            .await?;
                    (outcome.live_routes, outcome.notification)
                }
            };
            Ok(GateActionEffect {
                status: "succeeded".to_string(),
                result: serde_json::json!({
                    "outcome": gate_action_result_wire(GateActionKind::Kill),
                    "node_ids": selected_node_ids,
                }),
                live_routes,
                notification,
            })
        }
        GateActionDefinition::Wake { action_params } => {
            let outcome = deliver_gate_wake_tx(
                tx,
                gate_firing_id,
                gate.gate_id,
                action_index,
                target_run_id,
                action_params,
                trigger,
            )
            .await?;
            Ok(GateActionEffect {
                status: outcome.status,
                result: outcome.result,
                live_routes: Vec::new(),
                notification: None,
            })
        }
        GateActionDefinition::Webhook { action_params } => Ok(GateActionEffect {
            status: "pending".to_string(),
            result: serde_json::json!({
                "url": action_params.url,
                "secret_ref": action_params.secret_ref,
            }),
            live_routes: Vec::new(),
            notification: None,
        }),
    }
}

#[derive(Debug, Ord, PartialOrd, Eq, PartialEq, serde::Deserialize)]
pub(crate) struct ReviewGate {
    gate_id: Uuid,
    gate_firing_id: Uuid,
}

impl ReviewGate {
    pub(crate) fn from_json(value: &serde_json::Value) -> Result<Self, StoreError> {
        serde_json::from_value(value.clone()).map_err(|error| {
            StoreError::Conflict(format!("invalid active gate reference: {error}"))
        })
    }
}

pub(crate) fn validate_review_input(
    schema: Option<&serde_json::Value>,
    input: Option<&serde_json::Value>,
) -> Result<(), StoreError> {
    if input.is_some_and(|value| !value.is_object()) {
        return Err(StoreError::Validation(
            "resolution input must be a JSON object".into(),
        ));
    }
    if let Some(schema) = schema {
        let payload = input.ok_or_else(|| {
            StoreError::Validation(
                "resolution input is required by the active review schema".into(),
            )
        })?;
        athena_core_control::validate_payload_against_input_schema(schema, payload)
            .map_err(|error| StoreError::Validation(error.to_string()))?;
    }
    Ok(())
}

pub(crate) async fn resolve_gate_targets_tx(
    tx: &mut Transaction<'_, Postgres>,
    reference: &ReviewGate,
    run_id: Uuid,
    node_ids: &[String],
    input: Option<&serde_json::Value>,
) -> Result<(), StoreError> {
    let gate = sqlx::query!(
        "SELECT g.name, g.input_schema FROM gates g JOIN gate_firings f ON f.gate_id = g.id
         WHERE g.id = $1 AND f.id = $2",
        reference.gate_id,
        reference.gate_firing_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("active review references a missing gate firing".into()))?;
    validate_review_input(gate.input_schema.as_ref(), input)?;
    sqlx::query!(
        "INSERT INTO gate_firing_decisions (gate_firing_id, target_run_id, node_ids, input, decided_at)
         VALUES ($1, $2, $3, $4, now())", reference.gate_firing_id, run_id, node_ids, input,
    ).execute(&mut **tx).await?;
    insert_event_tx(
        tx,
        run_id,
        "gate",
        Some(&gate.name),
        None,
        serde_json::json!({
            "change": "resolved", "gate_id": reference.gate_id, "gate_name": gate.name,
            "gate_firing_id": reference.gate_firing_id, "resolution_payload": input,
        }),
    )
    .await?;
    Ok(())
}

pub(crate) async fn release_held_nodes(
    pool: &PgPool,
    request_id: &str,
    run_id: Uuid,
    node_ids: Vec<String>,
    released_by: Option<Uuid>,
    source: String,
    input: Option<serde_json::Value>,
) -> Result<ReleaseHeldNodesOutcome, StoreError> {
    let node_ids = normalized_node_ids(node_ids)?;
    let mut tx = pool.begin().await?;
    let outcome = release_held_nodes_tx(
        &mut tx,
        request_id,
        run_id,
        node_ids,
        released_by,
        source,
        input,
    )
    .await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(crate) async fn release_held_nodes_tx(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_id: Uuid,
    node_ids: Vec<String>,
    released_by: Option<Uuid>,
    source: String,
    input: Option<serde_json::Value>,
) -> Result<ReleaseHeldNodesOutcome, StoreError> {
    let canonical_node_ids = canonical_normalized_node_ids(&node_ids)
        .map_err(|error| StoreError::Internal(error.to_string()))?;
    let digest = match &input {
        Some(payload) => idempotency::canonical_request_digest(
            &serde_json::json!({"node_ids": node_ids, "input": payload}),
        )?,
        None => canonical_node_ids.digest,
    };
    let command_scope = run_id.to_string();
    // Preserve the store-wide runs -> idempotency lock order. A missing
    // idempotency row locks nothing, so the run fence must serialize two
    // concurrent first submissions before either decides the key is absent.
    let held_nodes = get_run_held_nodes_for_update_tx(tx, run_id).await?;
    if let Some(replay) =
        release_held_nodes_replay_tx(tx, request_id, run_id, &node_ids, &digest).await?
    {
        return Ok(replay);
    }

    let outcome = apply_release_held_nodes_with_locked_run_tx(
        tx,
        run_id,
        node_ids,
        released_by,
        source,
        held_nodes,
        input,
    )
    .await?;
    let replay_outcome = ReleaseHeldNodesReplay {
        released_node_ids: outcome.released_node_ids.clone(),
        held_nodes: outcome.held_nodes.clone(),
    };
    let replay_json = serde_json::to_value(&replay_outcome)
        .map_err(|error| StoreError::Internal(error.to_string()))?;
    sqlx::query!(
        "INSERT INTO core_control_idempotency_keys \
           (request_id, command_kind, command_scope, request_digest, run_id, result, created_at) \
         VALUES ($1, 'release_held_nodes', $2, $3, $4, $5, NOW())",
        request_id,
        command_scope,
        digest,
        run_id,
        replay_json,
    )
    .execute(&mut **tx)
    .await?;
    Ok(outcome)
}

pub(crate) async fn release_held_nodes_without_idempotency_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    node_ids: Vec<String>,
    released_by: Option<Uuid>,
    source: String,
    decision: ReviewDecision<BTreeMap<String, String>>,
) -> Result<ReleaseHeldNodesOutcome, StoreError> {
    let held_nodes = get_run_held_nodes_for_update_tx(tx, run_id).await?;
    if decision.expected.len() != node_ids.len()
        || node_ids.iter().any(|node| {
            let active = held_nodes
                .as_ref()
                .and_then(|held| held[node]["review_id"].as_str());
            active.is_none() || active != decision.expected.get(node).map(String::as_str)
        })
    {
        return Err(StoreError::Conflict(
            "A hold has changed. Refresh the Run before releasing nodes.".into(),
        ));
    }
    apply_release_held_nodes_with_locked_run_tx(
        tx,
        run_id,
        node_ids,
        released_by,
        source,
        held_nodes,
        decision.input,
    )
    .await
}

async fn apply_release_held_nodes_with_locked_run_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    node_ids: Vec<String>,
    released_by: Option<Uuid>,
    source: String,
    held_nodes: Option<serde_json::Value>,
    input: Option<serde_json::Value>,
) -> Result<ReleaseHeldNodesOutcome, StoreError> {
    let mut held = match held_nodes {
        Some(serde_json::Value::Object(map)) if !map.is_empty() => map,
        _ => {
            return Err(StoreError::Conflict(format!(
                "run {run_id} has no held nodes"
            )))
        }
    };
    validate_review_input(None, input.as_ref())?;
    let mut releases = BTreeMap::<ReviewGate, Vec<String>>::new();
    for node_id in &node_ids {
        let entry = held.remove(node_id).ok_or_else(|| {
            StoreError::Conflict(format!("node '{node_id}' is not held in run {run_id}"))
        })?;
        if entry.get("gate_id").is_some() || entry.get("gate_firing_id").is_some() {
            releases
                .entry(ReviewGate::from_json(&entry)?)
                .or_default()
                .push(node_id.clone());
        }
    }
    for (gate, nodes) in releases {
        resolve_gate_targets_tx(tx, &gate, run_id, &nodes, input.as_ref()).await?;
    }
    let updated_held_nodes = (!held.is_empty()).then_some(serde_json::Value::Object(held));
    sqlx::query!(
        "UPDATE runs SET held_nodes = $2 WHERE id = $1",
        run_id,
        updated_held_nodes.clone(),
    )
    .execute(&mut **tx)
    .await?;

    insert_event_tx(
        tx,
        run_id,
        "nodes_released",
        Some("nodes_released"),
        None,
        serde_json::json!({
            "node_ids": node_ids,
            "released_by": released_by.map(|id| id.to_string()),
            "source": source,
        }),
    )
    .await?;
    Ok(ReleaseHeldNodesOutcome {
        run_id,
        released_node_ids: node_ids,
        held_nodes: updated_held_nodes,
        idempotent_replay: false,
    })
}

pub(crate) async fn release_held_nodes_replay_tx(
    tx: &mut Transaction<'_, Postgres>,
    request_id: &str,
    run_id: Uuid,
    node_ids: &[String],
    digest: &str,
) -> Result<Option<ReleaseHeldNodesOutcome>, StoreError> {
    let replay = sqlx::query_as!(
        ReleaseHeldNodesLedgerRow,
        "SELECT request_digest, result FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'release_held_nodes' \
           AND command_scope = $2",
        request_id,
        run_id.to_string(),
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(replay) = replay else {
        return Ok(None);
    };
    if replay.request_digest.as_deref() != Some(digest) {
        return Err(StoreError::Conflict(
            "release_held_nodes idempotency key was already used for a different normalized node set or decision"
                .to_string(),
        ));
    }
    let replay_outcome: ReleaseHeldNodesReplay =
        serde_json::from_value(replay.result).map_err(|error| {
            StoreError::Internal(format!("invalid release-held-nodes replay: {error}"))
        })?;
    if replay_outcome.released_node_ids != node_ids {
        return Err(StoreError::Internal(
            "release-held-nodes replay does not match its request digest".to_string(),
        ));
    }
    Ok(Some(ReleaseHeldNodesOutcome {
        run_id,
        released_node_ids: replay_outcome.released_node_ids,
        held_nodes: replay_outcome.held_nodes,
        idempotent_replay: true,
    }))
}
