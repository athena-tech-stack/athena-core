//! Private gate-wake delivery.
//!
//! A wake is durable session work, not a second agent scheduler. The policy
//! evaluator calls this helper inside the firing transaction so target
//! admission, any fresh transcript, the private session event, and the pending
//! system directive commit together.

use serde_json::{json, Value};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::{
    session_lifecycle, EventProjectionRow, GateWakeTargetMode, SessionControllerProvenance,
    StoreError,
};

const WAKE_ACTION_SUCCEEDED: &str = "succeeded";
const WAKE_ACTION_SKIPPED: &str = "skipped";

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct GateWakeDeliveryOutcome {
    pub status: String,
    /// Public delivery outcome, including the Agent ID for a delivered wake.
    pub result: Value,
}

impl GateWakeDeliveryOutcome {
    fn succeeded(agent_id: Uuid) -> Self {
        Self {
            status: WAKE_ACTION_SUCCEEDED.to_string(),
            result: json!({ "delivery": "enqueued", "agent_id": agent_id }),
        }
    }

    fn skipped(reason: &'static str) -> Self {
        Self {
            status: WAKE_ACTION_SKIPPED.to_string(),
            result: json!({ "reason": reason }),
        }
    }
}

struct RunWakeProvenance {
    principal_user_id: Option<Uuid>,
    launch_session_id: Option<Uuid>,
}

struct LockedWakeTranscriptSeed {
    controller: Option<SessionControllerProvenance>,
}

struct LockedWakeTarget {
    mode: GateWakeTargetMode,
    transcript_id: Option<Uuid>,
    target_resolved: bool,
    model_route_id: Option<Uuid>,
}

enum NewTranscriptOutcome {
    Created(Uuid),
    ModelUnavailable,
    AuthorityUnavailable,
}

/// Deliver one wake action through the canonical private transcript queue.
///
/// Semantic target failures are terminal for this firing and return
/// `status = "skipped"`. Database and invariant failures remain errors so the
/// evaluator can roll back and retry the complete firing transaction.
pub(crate) async fn deliver_gate_wake_tx(
    tx: &mut Transaction<'_, Postgres>,
    gate_firing_id: Uuid,
    gate_id: Uuid,
    action_index: usize,
    run_id: Uuid,
    action: &athena_core_control::WakeGateActionParams,
    trigger: &EventProjectionRow,
) -> Result<GateWakeDeliveryOutcome, StoreError> {
    let context = action.context.as_str();
    if context.trim().is_empty() {
        return Err(StoreError::Validation(
            "wake context must be a non-empty string".to_string(),
        ));
    }
    let action_index = i32::try_from(action_index).map_err(|_| {
        StoreError::Validation("wake action index exceeds integer range".to_string())
    })?;

    // The firing row is the idempotency and serialization boundary. Locking it
    // prevents two evaluator recoveries from both observing no directive before
    // the unique source_gate_firing_id insert.
    let run = sqlx::query!(
        r#"
        SELECT run.principal_user_id AS "principal_user_id?",
               run.launch_session_id AS "launch_session_id?"
        FROM gate_firings firing
        JOIN gates gate ON gate.id = firing.gate_id
        JOIN runs run ON run.id = gate.run_id
        WHERE firing.id = $1
          AND firing.gate_id = $2
          AND gate.run_id = $3
        FOR UPDATE OF firing
        "#,
        gate_firing_id,
        gate_id,
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .map(|row| RunWakeProvenance {
        principal_user_id: row.principal_user_id,
        launch_session_id: row.launch_session_id,
    })
    .ok_or(StoreError::NotFound {
        entity: "GateFiring",
        id: gate_firing_id,
    })?;

    if let Some(agent_id) = sqlx::query_scalar!(
        r#"
        SELECT transcript_id
        FROM session_directives
        WHERE source_gate_firing_id = $1
        "#,
        gate_firing_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    {
        return Ok(GateWakeDeliveryOutcome::succeeded(agent_id));
    }

    let Some(principal_user_id) = run.principal_user_id else {
        return Ok(GateWakeDeliveryOutcome::skipped("principal_unavailable"));
    };
    let Some(session_id) = run.launch_session_id else {
        return Ok(GateWakeDeliveryOutcome::skipped(
            "launch_session_unavailable",
        ));
    };

    match session_lifecycle::lock_active_session(tx, session_id).await {
        Ok(_) => {}
        Err(StoreError::NotFound { .. }) => {
            return Ok(GateWakeDeliveryOutcome::skipped(
                "launch_session_unavailable",
            ));
        }
        Err(error) => return Err(error),
    }
    let target = sqlx::query!(
        r#"
        SELECT mode,
               transcript_id AS "transcript_id?",
               target_resolved,
               model_route_id AS "model_route_id?"
        FROM gate_wake_targets
        WHERE gate_id = $1 AND action_index = $2
        FOR UPDATE
        "#,
        gate_id,
        action_index,
    )
    .fetch_optional(&mut **tx)
    .await?
    .map(|row| -> Result<LockedWakeTarget, StoreError> {
        let mode = row.mode.parse::<GateWakeTargetMode>().map_err(|_| {
            StoreError::Internal(format!(
                "persisted wake target mode is invalid: {}",
                row.mode
            ))
        })?;
        Ok(LockedWakeTarget {
            mode,
            transcript_id: row.transcript_id,
            target_resolved: row.target_resolved,
            model_route_id: row.model_route_id,
        })
    })
    .transpose()?;
    let Some(target) = target else {
        return Ok(GateWakeDeliveryOutcome::skipped("wake_target_missing"));
    };
    // Admission resolves the lazy creation policy onto the immutable action.
    // Recovery never inherits policy from another Agent or supplies defaults.
    let approval_mode = match (target.mode, action.approval_mode) {
        (GateWakeTargetMode::Exact, None) => None,
        (GateWakeTargetMode::NewOnce | GateWakeTargetMode::NewEach, Some(mode)) => Some(mode),
        _ => {
            return Err(StoreError::Internal(
                "wake target has inconsistent approval policy".into(),
            ))
        }
    };

    let transcript_id = match target.mode {
        GateWakeTargetMode::Exact => {
            if !target.target_resolved {
                return Err(StoreError::Internal(
                    "exact wake target is not marked resolved".to_string(),
                ));
            }
            let Some(transcript_id) = target.transcript_id else {
                return Ok(GateWakeDeliveryOutcome::skipped("transcript_unavailable"));
            };
            if !lock_private_active_transcript(tx, session_id, transcript_id, principal_user_id)
                .await?
            {
                return Ok(GateWakeDeliveryOutcome::skipped("transcript_unavailable"));
            }
            transcript_id
        }
        GateWakeTargetMode::NewOnce => {
            if target.target_resolved {
                let Some(transcript_id) = target.transcript_id else {
                    return Ok(GateWakeDeliveryOutcome::skipped("transcript_unavailable"));
                };
                if !lock_private_active_transcript(tx, session_id, transcript_id, principal_user_id)
                    .await?
                {
                    return Ok(GateWakeDeliveryOutcome::skipped("transcript_unavailable"));
                }
                transcript_id
            } else {
                if target.transcript_id.is_some() {
                    return Err(StoreError::Internal(
                        "unresolved new_once wake target names a transcript".to_string(),
                    ));
                }
                let seed = lock_wake_transcript_seed(tx, run_id, principal_user_id).await?;
                let transcript_id = match create_new_transcript(
                    tx,
                    run_id,
                    session_id,
                    principal_user_id,
                    target.model_route_id,
                    approval_mode.expect("lazy policy was validated"),
                    action.authority,
                    action.memory_namespaces.as_deref(),
                    &action.context,
                    seed.as_ref(),
                )
                .await?
                {
                    NewTranscriptOutcome::Created(transcript_id) => transcript_id,
                    NewTranscriptOutcome::ModelUnavailable => {
                        return Ok(GateWakeDeliveryOutcome::skipped("model_unavailable"));
                    }
                    NewTranscriptOutcome::AuthorityUnavailable => {
                        return Ok(GateWakeDeliveryOutcome::skipped("authority_unavailable"));
                    }
                };
                let resolved = sqlx::query!(
                    r#"
                    UPDATE gate_wake_targets
                    SET transcript_id = $3,
                        target_resolved = true
                    WHERE gate_id = $1
                      AND action_index = $2
                      AND mode = 'new_once'
                      AND NOT target_resolved
                      AND transcript_id IS NULL
                    "#,
                    gate_id,
                    action_index,
                    transcript_id,
                )
                .execute(&mut **tx)
                .await?;
                if resolved.rows_affected() != 1 {
                    return Err(StoreError::Conflict(
                        "new_once wake target was concurrently resolved".to_string(),
                    ));
                }
                transcript_id
            }
        }
        GateWakeTargetMode::NewEach => {
            if target.target_resolved || target.transcript_id.is_some() {
                return Err(StoreError::Internal(
                    "new_each wake target unexpectedly has resolved state".to_string(),
                ));
            }
            let seed = lock_wake_transcript_seed(tx, run_id, principal_user_id).await?;
            match create_new_transcript(
                tx,
                run_id,
                session_id,
                principal_user_id,
                target.model_route_id,
                approval_mode.expect("lazy policy was validated"),
                action.authority,
                action.memory_namespaces.as_deref(),
                &action.context,
                seed.as_ref(),
            )
            .await?
            {
                NewTranscriptOutcome::Created(transcript_id) => transcript_id,
                NewTranscriptOutcome::ModelUnavailable => {
                    return Ok(GateWakeDeliveryOutcome::skipped("model_unavailable"));
                }
                NewTranscriptOutcome::AuthorityUnavailable => {
                    return Ok(GateWakeDeliveryOutcome::skipped("authority_unavailable"));
                }
            }
        }
    };

    enqueue_run_wake(
        tx,
        session_id,
        transcript_id,
        gate_firing_id,
        gate_id,
        action_index,
        run_id,
        context,
        trigger,
    )
    .await?;
    Ok(GateWakeDeliveryOutcome::succeeded(transcript_id))
}

async fn lock_private_active_transcript(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    transcript_id: Uuid,
    principal_user_id: Uuid,
) -> Result<bool, StoreError> {
    match session_lifecycle::lock_user_active_transcript_for_session(
        tx,
        session_id,
        transcript_id,
        principal_user_id,
    )
    .await
    {
        Ok(_) => Ok(true),
        Err(StoreError::NotFound { .. }) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Lock private construction provenance only for a lazy wake.
/// The owner predicate prevents a stale/mismatched private row from being
/// consumed, while the key-share lock serializes principal deletion against
/// transcript construction.
async fn lock_wake_transcript_seed(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    principal_user_id: Uuid,
) -> Result<Option<LockedWakeTranscriptSeed>, StoreError> {
    Ok(sqlx::query!(
        r#"
        SELECT controller_run_id, controller_node_id
        FROM run_wake_transcript_seeds
        WHERE run_id = $1
          AND principal_user_id = $2
        FOR KEY SHARE
        "#,
        run_id,
        principal_user_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .map(|row| -> Result<LockedWakeTranscriptSeed, StoreError> {
        Ok(LockedWakeTranscriptSeed {
            controller: SessionControllerProvenance::from_columns(
                row.controller_run_id,
                row.controller_node_id,
            )?,
        })
    })
    .transpose()?)
}

/// Create one fresh transcript from the action's immutable approval policy,
/// pinned model, and private controller provenance. No transcript is resolved or
/// retained before the distinct firing that reaches this function.
#[allow(clippy::too_many_arguments)]
async fn create_new_transcript(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    session_id: Uuid,
    principal_user_id: Uuid,
    model_route_id: Option<Uuid>,
    approval_mode: athena_core_control::AgentApprovalMode,
    requested_authority: Option<athena_core_control::AgentAuthority>,
    memory_namespaces: Option<&[String]>,
    wake_context: &str,
    seed: Option<&LockedWakeTranscriptSeed>,
) -> Result<NewTranscriptOutcome, StoreError> {
    let (Some(model_route_id), Some(seed)) = (model_route_id, seed) else {
        return Ok(NewTranscriptOutcome::ModelUnavailable);
    };
    let approval_mode = approval_mode.as_str();
    let controller_run_id = seed
        .controller
        .as_ref()
        .map(SessionControllerProvenance::run_id);
    let controller_node_id = seed
        .controller
        .as_ref()
        .map(SessionControllerProvenance::node_id);
    let visible = seed.controller.is_none();

    let run_authority = sqlx::query!(
        "SELECT authority_kind, authority_role, authority_custom_role_id, \
                principal_credential_id \
         FROM runs WHERE id = $1",
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;

    let (authority_kind, authority_role, authority_custom_role_id) =
        if let Some(requested) = requested_authority {
            let lab_id = sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", run_id)
                .fetch_optional(&mut **tx)
                .await?
                .ok_or(StoreError::NotFound {
                    entity: "Run",
                    id: run_id,
                })?;
            let run_auth = athena_core_control::AgentAuthority::from_stored(
                &run_authority.authority_kind,
                run_authority.authority_role.as_deref(),
                run_authority.authority_custom_role_id,
            )
            .map_err(|error| StoreError::Internal(error.to_string()))?;
            let ceiling = super::rbac::CallerAuthorityCeiling::RunAction {
                run_authority: run_auth,
                principal_credential_id: run_authority.principal_credential_id,
            };
            match super::rbac::resolve_and_authorize_agent_authority_tx(
                tx,
                lab_id,
                principal_user_id,
                &ceiling,
                Some(requested),
            )
            .await
            {
                Ok((resolved, _, _)) => {
                    let (kind, role, custom_id) = resolved.to_stored();
                    (kind.to_string(), role.map(str::to_string), custom_id)
                }
                Err(StoreError::Forbidden(_) | StoreError::NotFound { .. }) => {
                    return Ok(NewTranscriptOutcome::AuthorityUnavailable);
                }
                Err(error) => return Err(error),
            }
        } else {
            (
                run_authority.authority_kind,
                run_authority.authority_role,
                run_authority.authority_custom_role_id,
            )
        };

    let next_ordinal: i32 = sqlx::query_scalar!(
        r#"
        SELECT COALESCE(MAX(ordinal), 0) + 1 AS "next_ordinal!"
        FROM session_transcripts
        WHERE session_id = $1 AND user_id = $2
        "#,
        session_id,
        principal_user_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    let transcript_id = Uuid::new_v4();
    let inserted = sqlx::query!(
        r#"
        INSERT INTO session_transcripts
             (id, session_id, user_id, controller_run_id, controller_node_id,
             visible, lifecycle_generation, ordinal,
             model_route_id, approval_mode, memory_namespaces,
             authority_kind, authority_role, authority_custom_role_id, owner_credential_id,
             starter_preview, status, pending_directive_count)
        SELECT $1, session.id, $2, $3, $4, $5, session.lifecycle_generation, $6,
               route.id, $7, $14, $10, $11, $12, $13, 'Empty agent', 'idle', 0
        FROM athena_sessions session
        JOIN labs lab ON lab.id = session.lab_id
        JOIN model_routes route ON route.id = $8 AND route.is_active
        JOIN models model ON model.id = route.model_id AND model.is_active
        JOIN inference_connections connection
          ON connection.id = route.inference_connection_id AND connection.is_active
        WHERE session.id = $9
          AND session.archived_at IS NULL
          AND session.archive_operation_id IS NULL
          AND (model.scope = 'installation'
               OR (model.scope = 'team' AND model.team_id = lab.team_id))
          AND (connection.scope = 'installation'
               OR (connection.scope = 'team' AND connection.team_id = lab.team_id))
        "#,
        transcript_id,
        principal_user_id,
        controller_run_id,
        controller_node_id,
        visible,
        next_ordinal,
        approval_mode,
        model_route_id,
        session_id,
        authority_kind,
        authority_role,
        authority_custom_role_id,
        run_authority.principal_credential_id,
        memory_namespaces,
    )
    .execute(&mut **tx)
    .await?;
    if inserted.rows_affected() == 0 {
        return Ok(NewTranscriptOutcome::ModelUnavailable);
    }
    if let Some(preview) = super::session_ingress::compact_starter_preview(wake_context) {
        sqlx::query!(
            "UPDATE session_transcripts SET starter_preview = $2 WHERE id = $1",
            transcript_id,
            &preview,
        )
        .execute(&mut **tx)
        .await?;
    }

    sqlx::query!(
        r#"
        INSERT INTO session_user_states
            (id, session_id, user_id, created_at, updated_at, last_activity)
        VALUES ($1, $2, $3, now(), now(), now())
        ON CONFLICT (session_id, user_id) DO UPDATE
            SET updated_at = now(), last_activity = now()
        "#,
        Uuid::new_v4(),
        session_id,
        principal_user_id,
    )
    .execute(&mut **tx)
    .await?;
    Ok(NewTranscriptOutcome::Created(transcript_id))
}

#[allow(clippy::too_many_arguments)]
async fn enqueue_run_wake(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    transcript_id: Uuid,
    gate_firing_id: Uuid,
    gate_id: Uuid,
    action_index: i32,
    run_id: Uuid,
    context: &str,
    trigger: &EventProjectionRow,
) -> Result<(), StoreError> {
    let event_id = Uuid::new_v4();
    let directive_id = Uuid::new_v4();
    let next_seq: i32 = sqlx::query_scalar!(
        r#"
        SELECT COALESCE(MAX(seq), 0) + 1 AS "next_seq!"
        FROM session_events
        WHERE transcript_id = $1
        "#,
        transcript_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    let event_payload = json!({
        "run_id": run_id.to_string(),
        "gate_id": gate_id.to_string(),
        "gate_firing_id": gate_firing_id.to_string(),
        "action_index": action_index,
        "context": context,
        // `content` is the canonical generic user-role projection consumed by
        // the runtime worker; `summary` supports queue/transcript previews.
        "content": context,
        "summary": context,
        "trigger_event": {
            "id": trigger.id.to_string(),
            "run_sequence": trigger.run_sequence.to_string(),
            "run_id": trigger.run_id.to_string(),
            "execution_attempt_id": trigger.execution_attempt_id.map(|id| id.to_string()),
            "event_type": trigger.event_type.clone(),
            "event_name": trigger.event_name.clone(),
            "node_id": trigger.node_id.clone(),
            "payload": trigger.payload.clone(),
            "created_at": trigger.created_at.to_rfc3339(),
        },
    });
    sqlx::query!(
        r#"
        INSERT INTO session_events
            (id, transcript_id, seq, kind, payload)
        VALUES ($1, $2, $3, 'run_wake', $4)
        "#,
        event_id,
        transcript_id,
        next_seq,
        event_payload.clone(),
    )
    .execute(&mut **tx)
    .await?;

    let directive_payload = json!({
        "events": [{
            "event_id": event_id.to_string(),
            "kind": "run_wake",
            "payload": event_payload,
            "directive_id": Value::Null,
        }],
        "_routing": {
            "cause_event_ids": [event_id.to_string()],
            "parent_directive_id": Value::Null,
            "root_directive_id": directive_id.to_string(),
        },
    });
    let coalescing_key = format!("run:{run_id}:gate_firing:{gate_firing_id}");
    sqlx::query!(
        r#"
        INSERT INTO session_directives
            (id, transcript_id, kind, status, coalescing_key, source_run_id,
             source_gate_firing_id, payload)
        VALUES ($1, $2, 'system_event', 'pending', $3, $4, $5, $6)
        "#,
        directive_id,
        transcript_id,
        coalescing_key,
        run_id,
        gate_firing_id,
        directive_payload,
    )
    .execute(&mut **tx)
    .await?;
    sqlx::query!(
        "UPDATE athena_sessions SET last_activity = now() WHERE id = $1",
        session_id,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

impl super::PgCoreControlStore {
    /// Validate that every explicit lazy-wake authority requested at Run launch
    /// or runtime gate creation exists in the lab and does not exceed the Run's
    /// authority ceiling.
    pub async fn validate_wake_authorities(
        &self,
        lab_id: Uuid,
        principal_user_id: Uuid,
        run_authority: athena_core_control::AgentAuthority,
        principal_credential_id: Option<Uuid>,
        authorities: &[athena_core_control::AgentAuthority],
    ) -> Result<(), StoreError> {
        if authorities.is_empty() {
            return Ok(());
        }
        let ceiling = super::rbac::CallerAuthorityCeiling::RunAction {
            run_authority,
            principal_credential_id,
        };
        let mut tx = self.pool().begin().await?;
        for &requested in authorities {
            super::rbac::resolve_and_authorize_agent_authority_tx(
                &mut tx,
                lab_id,
                principal_user_id,
                &ceiling,
                Some(requested),
            )
            .await?;
        }
        tx.rollback().await?;
        Ok(())
    }

    /// Validate explicit lazy-wake authorities against an existing Run's
    /// persisted authority ceiling (used at runtime gate creation).
    pub async fn validate_wake_authorities_for_run(
        &self,
        lab_id: Uuid,
        run_id: Uuid,
        principal_user_id: Uuid,
        authorities: &[athena_core_control::AgentAuthority],
    ) -> Result<(), StoreError> {
        if authorities.is_empty() {
            return Ok(());
        }
        let run_authority = sqlx::query!(
            "SELECT authority_kind, authority_role, authority_custom_role_id, \
                    principal_credential_id \
             FROM runs WHERE id = $1",
            run_id,
        )
        .fetch_optional(self.pool())
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        })?;
        let run_auth = athena_core_control::AgentAuthority::from_stored(
            &run_authority.authority_kind,
            run_authority.authority_role.as_deref(),
            run_authority.authority_custom_role_id,
        )
        .map_err(|error| StoreError::Internal(error.to_string()))?;
        self.validate_wake_authorities(
            lab_id,
            principal_user_id,
            run_auth,
            run_authority.principal_credential_id,
            authorities,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn firing_result_identifies_destination_agent() {
        let agent_id = Uuid::new_v4();
        let outcome = GateWakeDeliveryOutcome::succeeded(agent_id);
        assert_eq!(outcome.status, "succeeded");
        assert_eq!(
            outcome.result,
            json!({"delivery": "enqueued", "agent_id": agent_id})
        );
        assert!(outcome.result.get("transcript_id").is_none());
    }

    #[test]
    fn semantic_skip_is_structured() {
        let outcome = GateWakeDeliveryOutcome::skipped("transcript_unavailable");
        assert_eq!(outcome.status, "skipped");
        assert_eq!(outcome.result, json!({"reason": "transcript_unavailable"}));
    }
}
