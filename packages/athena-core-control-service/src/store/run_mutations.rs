//! Transactional authorization for externally initiated Run mutations.
//!
//! The mutation transaction holds the caller's membership, credential grant
//! or action-attempt authority through the write and its receipt.

use super::*;

use session_api_authority::SessionApiPrincipal;

#[derive(Debug)]
pub struct AuthorizedRunKillOutcome {
    pub mutation: RunKillOutcome,
    pub snapshot: RunApiSnapshotRow,
}

#[derive(Debug)]
pub struct AuthorizedReleaseHeldNodesOutcome {
    pub mutation: ReleaseHeldNodesOutcome,
    pub snapshot: RunApiSnapshotRow,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthorizedRunKillReceipt {
    status: RunStatus,
    local_attempt_count: u32,
    unstarted_attempt_count: u32,
    backend_attempt_count: u32,
    snapshot: RunApiSnapshotRow,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthorizedReleaseHeldNodesReceipt {
    released_node_ids: Vec<String>,
    held_nodes: Option<serde_json::Value>,
    snapshot: RunApiSnapshotRow,
}

#[derive(Debug)]
struct LockedRunAuthority {
    lab_id: Uuid,
}

fn run_command_identity(
    principal: &SessionApiPrincipal,
    request_id: &str,
    command_kind: &'static str,
    run_id: Uuid,
    semantic_request: serde_json::Value,
) -> Result<ExternalCommandIdentity, StoreError> {
    ExternalCommandIdentity::for_caller(
        principal,
        request_id,
        command_kind,
        run_id.to_string(),
        semantic_request,
    )
}

fn replayed_transition(raw: &serde_json::Value) -> Result<RunTransitionOutcome, StoreError> {
    let status = decode_receipt(raw)?;
    Ok(RunTransitionOutcome {
        status,
        idempotent_replay: true,
        notification: None,
    })
}

fn replayed_run_snapshot(
    result: &serde_json::Value,
    run_id: Uuid,
) -> Result<(RunTransitionOutcome, RunApiSnapshotRow), StoreError> {
    let snapshot: RunApiSnapshotRow = decode_receipt(result)?;
    if snapshot.run_id != run_id {
        return Err(StoreError::Conflict("Run receipt target mismatch".into()));
    }
    Ok((
        RunTransitionOutcome {
            status: snapshot.status,
            idempotent_replay: true,
            notification: None,
        },
        snapshot,
    ))
}

fn encode_authorized_run_kill(
    mutation: &RunKillOutcome,
    snapshot: &RunApiSnapshotRow,
) -> Result<serde_json::Value, StoreError> {
    serde_json::to_value(&AuthorizedRunKillReceipt {
        status: mutation.status,
        local_attempt_count: mutation.local_attempt_count,
        unstarted_attempt_count: mutation.unstarted_attempt_count,
        backend_attempt_count: mutation.backend_attempt_count,
        snapshot: snapshot.clone(),
    })
    .map_err(|error| {
        StoreError::Internal(format!("Run kill receipt serialization failed: {error}"))
    })
}

fn replayed_run_kill(raw: &serde_json::Value) -> Result<AuthorizedRunKillOutcome, StoreError> {
    let receipt: AuthorizedRunKillReceipt = serde_json::from_value(raw.clone())
        .map_err(|error| StoreError::Conflict(format!("invalid Run kill receipt: {error}")))?;
    Ok(AuthorizedRunKillOutcome {
        mutation: RunKillOutcome {
            status: receipt.status,
            live_routes: Vec::new(),
            local_attempt_count: receipt.local_attempt_count,
            unstarted_attempt_count: receipt.unstarted_attempt_count,
            backend_attempt_count: receipt.backend_attempt_count,
            idempotent_replay: true,
            notification: None,
        },
        snapshot: receipt.snapshot,
    })
}

fn encode_release_outcome(
    outcome: &ReleaseHeldNodesOutcome,
    snapshot: &RunApiSnapshotRow,
) -> Result<serde_json::Value, StoreError> {
    serde_json::to_value(&AuthorizedReleaseHeldNodesReceipt {
        released_node_ids: outcome.released_node_ids.clone(),
        held_nodes: outcome.held_nodes.clone(),
        snapshot: snapshot.clone(),
    })
    .map_err(|error| StoreError::Internal(format!("release receipt serialization failed: {error}")))
}

fn replayed_release(
    run_id: Uuid,
    raw: &serde_json::Value,
) -> Result<AuthorizedReleaseHeldNodesOutcome, StoreError> {
    let receipt: AuthorizedReleaseHeldNodesReceipt = serde_json::from_value(raw.clone())
        .map_err(|error| StoreError::Conflict(format!("invalid release receipt: {error}")))?;
    Ok(AuthorizedReleaseHeldNodesOutcome {
        mutation: ReleaseHeldNodesOutcome {
            run_id,
            released_node_ids: receipt.released_node_ids,
            held_nodes: receipt.held_nodes,
            idempotent_replay: true,
        },
        snapshot: receipt.snapshot,
    })
}

impl PgCoreControlStore {
    pub async fn fail_authorized_active_run(
        &self,
        principal: &SessionApiPrincipal,
        request_id: &str,
        run_id: Uuid,
        failure: Failure,
    ) -> Result<(RunTransitionOutcome, RunApiSnapshotRow), StoreError> {
        let request = serde_json::json!({"run_id": run_id, "failure": failure});
        let identity = run_command_identity(
            principal,
            request_id,
            "authorized_fail_run",
            run_id,
            request,
        )?;
        let mut tx = self.pool.begin().await?;
        let authority = authorize_run_mutation_tx(
            &mut tx,
            self.authorization(),
            principal,
            run_id,
            athena_core_control::LabAction::ManageRuns,
        )
        .await?;
        if let Some(receipt) = external_command_replay_tx(&mut tx, &identity).await? {
            let replay = replayed_run_snapshot(&receipt.result, run_id)?;
            tx.commit().await?;
            return Ok(replay);
        }
        let outcome =
            run_lifecycle::fail_active_run_without_idempotency_tx(&mut tx, run_id, &failure)
                .await?;
        let snapshot = run_api_projections::get_run_api_snapshot_tx(&mut tx, run_id).await?;
        record_external_command_receipt_tx(
            &mut tx,
            &identity,
            Some(run_id),
            encode_receipt(&snapshot)?,
        )
        .await?;
        insert_principal_audit_tx(&mut tx, principal, authority.lab_id, "run.fail", run_id).await?;
        tx.commit().await?;
        Ok((outcome, snapshot))
    }

    pub async fn transition_authorized_run_status(
        &self,
        user_id: Uuid,
        request_id: &str,
        run_id: Uuid,
        expected_status: RunStatus,
        new_status: RunStatus,
        audit_action: &'static str,
    ) -> Result<RunTransitionOutcome, StoreError> {
        let principal = SessionApiPrincipal::Human { user_id };
        let identity = run_command_identity(
            &principal,
            request_id,
            "authorized_transition_run_status",
            run_id,
            serde_json::json!({
                "run_id": run_id,
                "expected_status": run_status_wire(expected_status),
                "new_status": run_status_wire(new_status),
                "audit_action": audit_action,
            }),
        )?;
        let mut tx = self.pool.begin().await?;
        if let Some(receipt) = external_command_replay_tx(&mut tx, &identity).await? {
            tx.commit().await?;
            return replayed_transition(&receipt.result);
        }
        let authority = authorize_run_mutation_tx(
            &mut tx,
            self.authorization(),
            &principal,
            run_id,
            athena_core_control::LabAction::ManageRuns,
        )
        .await?;
        // A concurrent first submission can only have committed while this
        // command was waiting for the Run lock.
        if let Some(receipt) = external_command_replay_tx(&mut tx, &identity).await? {
            tx.commit().await?;
            return replayed_transition(&receipt.result);
        }
        let outcome = run_lifecycle::transition_run_status_without_idempotency_tx(
            &mut tx,
            run_id,
            expected_status,
            new_status,
            None,
        )
        .await?;
        record_external_command_receipt_tx(
            &mut tx,
            &identity,
            Some(run_id),
            encode_receipt(&outcome.status)?,
        )
        .await?;
        insert_run_human_audit_tx(&mut tx, user_id, authority.lab_id, audit_action, run_id).await?;
        tx.commit().await?;
        Ok(outcome)
    }

    pub async fn request_authorized_run_kill(
        &self,
        principal: &SessionApiPrincipal,
        request_id: &str,
        run_id: Uuid,
    ) -> Result<AuthorizedRunKillOutcome, StoreError> {
        let identity = run_command_identity(
            principal,
            request_id,
            "authorized_run_kill",
            run_id,
            serde_json::json!({"run_id": run_id}),
        )?;
        let mut tx = self.pool.begin().await?;
        idempotency::lock_external_identity_tx(&mut tx, &identity).await?;
        if matches!(principal, SessionApiPrincipal::Human { .. }) {
            if let Some(receipt) = external_command_replay_tx(&mut tx, &identity).await? {
                tx.commit().await?;
                return replayed_run_kill(&receipt.result);
            }
        }
        let authority = authorize_run_mutation_tx(
            &mut tx,
            self.authorization(),
            principal,
            run_id,
            athena_core_control::LabAction::ManageRuns,
        )
        .await?;
        if let Some(receipt) = external_command_replay_tx(&mut tx, &identity).await? {
            tx.commit().await?;
            return replayed_run_kill(&receipt.result);
        }
        let mutation =
            run_kill::apply_run_kill_tx(&mut tx, run_id, Utc::now(), "Run kill requested").await?;
        let snapshot = run_api_projections::get_run_api_snapshot_tx(&mut tx, run_id).await?;
        record_external_command_receipt_tx(
            &mut tx,
            &identity,
            Some(run_id),
            encode_authorized_run_kill(&mutation, &snapshot)?,
        )
        .await?;
        insert_principal_audit_tx(&mut tx, principal, authority.lab_id, "run.kill", run_id).await?;
        tx.commit().await?;
        Ok(AuthorizedRunKillOutcome { mutation, snapshot })
    }

    pub async fn request_authorized_node_kill(
        &self,
        principal: &SessionApiPrincipal,
        request_id: &str,
        run_id: Uuid,
        node_ids: Vec<String>,
    ) -> Result<RunApiSnapshotRow, StoreError> {
        let node_ids = run_kill::normalized_node_ids(node_ids)?;
        let identity = run_command_identity(
            principal,
            request_id,
            "authorized_node_kill",
            run_id,
            serde_json::json!({
                "run_id": run_id,
                "node_ids": node_ids,
            }),
        )?;
        let mut tx = self.pool.begin().await?;
        idempotency::lock_external_identity_tx(&mut tx, &identity).await?;
        if matches!(principal, SessionApiPrincipal::Human { .. }) {
            if let Some(receipt) = external_command_replay_tx(&mut tx, &identity).await? {
                tx.commit().await?;
                return decode_receipt(&receipt.result);
            }
        }
        let authority = authorize_run_mutation_tx(
            &mut tx,
            self.authorization(),
            principal,
            run_id,
            athena_core_control::LabAction::ManageRuns,
        )
        .await?;
        if let Some(receipt) = external_command_replay_tx(&mut tx, &identity).await? {
            tx.commit().await?;
            return decode_receipt(&receipt.result);
        }
        run_kill::apply_node_kill_tx(
            &mut tx,
            run_id,
            &node_ids,
            Utc::now(),
            "Node kill requested",
        )
        .await?
        .into_outcome()?;
        let snapshot = run_api_projections::get_run_api_snapshot_tx(&mut tx, run_id).await?;
        record_external_command_receipt_tx(
            &mut tx,
            &identity,
            Some(run_id),
            encode_receipt(&snapshot)?,
        )
        .await?;
        insert_principal_audit_tx(
            &mut tx,
            principal,
            authority.lab_id,
            "run.kill_nodes",
            run_id,
        )
        .await?;
        tx.commit().await?;
        Ok(snapshot)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn release_authorized_held_nodes(
        &self,
        principal: &SessionApiPrincipal,
        request_id: &str,
        run_id: Uuid,
        node_ids: Vec<String>,
        released_by: Option<Uuid>,
        source: String,
        decision: ReviewDecision<BTreeMap<String, String>>,
    ) -> Result<AuthorizedReleaseHeldNodesOutcome, StoreError> {
        let node_ids = run_kill::normalized_node_ids(node_ids)?;
        let mut request = serde_json::json!({
            "run_id": run_id,
            "node_ids": node_ids,
            "released_by": released_by,
            "source": source,
        });
        if !decision.expected.is_empty() {
            request["expected_review_ids"] = serde_json::json!(decision.expected);
        }
        if let Some(payload) = decision.input.as_ref() {
            request["input"] = payload.clone();
        }
        let mut tx = self.pool.begin().await?;
        let identity = run_command_identity(
            principal,
            request_id,
            "authorized_release_held_nodes",
            run_id,
            request,
        )?;
        idempotency::lock_external_identity_tx(&mut tx, &identity).await?;
        if matches!(principal, SessionApiPrincipal::Human { .. }) {
            if let Some(receipt) = external_command_replay_tx(&mut tx, &identity).await? {
                tx.commit().await?;
                return replayed_release(run_id, &receipt.result);
            }
        }
        let authority = authorize_run_mutation_tx(
            &mut tx,
            self.authorization(),
            principal,
            run_id,
            athena_core_control::LabAction::ManageRuns,
        )
        .await?;
        if let Some(receipt) = external_command_replay_tx(&mut tx, &identity).await? {
            tx.commit().await?;
            return replayed_release(run_id, &receipt.result);
        }
        let mutation = gate_support::release_held_nodes_without_idempotency_tx(
            &mut tx,
            run_id,
            node_ids,
            released_by,
            source,
            decision,
        )
        .await?;
        let snapshot = run_api_projections::get_run_api_snapshot_tx(&mut tx, run_id).await?;
        record_external_command_receipt_tx(
            &mut tx,
            &identity,
            Some(run_id),
            encode_release_outcome(&mutation, &snapshot)?,
        )
        .await?;
        insert_principal_audit_tx(
            &mut tx,
            principal,
            authority.lab_id,
            "run.release_nodes",
            run_id,
        )
        .await?;
        tx.commit().await?;
        Ok(AuthorizedReleaseHeldNodesOutcome { mutation, snapshot })
    }

    pub async fn pause_authorized_run(
        &self,
        principal: &SessionApiPrincipal,
        request_id: &str,
        run_id: Uuid,
        reason: Option<String>,
    ) -> Result<(RunTransitionOutcome, RunApiSnapshotRow), StoreError> {
        let mut request = serde_json::json!({ "run_id": run_id });
        if let Some(reason_text) = reason.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            request["reason"] = serde_json::Value::String(reason_text.to_string());
        }
        let identity = run_command_identity(
            principal,
            request_id,
            "authorized_pause_run",
            run_id,
            request,
        )?;
        let mut tx = self.pool.begin().await?;
        let authority = authorize_run_mutation_tx(
            &mut tx,
            self.authorization(),
            principal,
            run_id,
            athena_core_control::LabAction::ManageRuns,
        )
        .await?;
        if let Some(receipt) = external_command_replay_tx(&mut tx, &identity).await? {
            let replay = replayed_run_snapshot(&receipt.result, run_id)?;
            tx.commit().await?;
            return Ok(replay);
        }
        let outcome =
            run_lifecycle::pause_run_without_idempotency_tx(&mut tx, run_id, reason.as_deref())
                .await?;
        let snapshot = run_api_projections::get_run_api_snapshot_tx(&mut tx, run_id).await?;
        record_external_command_receipt_tx(
            &mut tx,
            &identity,
            Some(run_id),
            encode_receipt(&snapshot)?,
        )
        .await?;
        insert_principal_audit_tx(&mut tx, principal, authority.lab_id, "run.pause", run_id)
            .await?;
        tx.commit().await?;
        Ok((outcome, snapshot))
    }

    pub async fn resume_authorized_run(
        &self,
        principal: &SessionApiPrincipal,
        request_id: &str,
        run_id: Uuid,
        decision: ReviewDecision<String>,
    ) -> Result<(RunTransitionOutcome, RunApiSnapshotRow), StoreError> {
        let identity = run_command_identity(
            principal,
            request_id,
            "authorized_resume_run",
            run_id,
            serde_json::json!({ "run_id": run_id, "input": decision.input, "expected_review_id": decision.expected }),
        )?;
        let mut tx = self.pool.begin().await?;
        let authority = authorize_run_mutation_tx(
            &mut tx,
            self.authorization(),
            principal,
            run_id,
            athena_core_control::LabAction::ManageRuns,
        )
        .await?;
        if let Some(receipt) = external_command_replay_tx(&mut tx, &identity).await? {
            let replay = replayed_run_snapshot(&receipt.result, run_id)?;
            tx.commit().await?;
            return Ok(replay);
        }
        let outcome =
            run_lifecycle::resume_run_without_idempotency_tx(&mut tx, run_id, decision).await?;
        let snapshot = run_api_projections::get_run_api_snapshot_tx(&mut tx, run_id).await?;
        record_external_command_receipt_tx(
            &mut tx,
            &identity,
            Some(run_id),
            encode_receipt(&snapshot)?,
        )
        .await?;
        insert_principal_audit_tx(&mut tx, principal, authority.lab_id, "run.resume", run_id)
            .await?;
        tx.commit().await?;
        Ok((outcome, snapshot))
    }
}

async fn authorize_run_mutation_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &super::authorization::AuthorizationService,
    principal: &SessionApiPrincipal,
    run_id: Uuid,
    human_action: athena_core_control::LabAction,
) -> Result<LockedRunAuthority, StoreError> {
    match principal {
        SessionApiPrincipal::Human { .. }
        | SessionApiPrincipal::ApiCredential(_)
        | SessionApiPrincipal::McpRepl(_)
        | SessionApiPrincipal::ManagedAgent { .. } => {
            if let SessionApiPrincipal::Human { user_id } = principal {
                super::lab_access::lock_user_principal_tx(tx, *user_id).await?;
            }
            // Resolve the immutable lab identity without taking the Run lock,
            // then hold membership/lab authority before the Run. Lab deletion
            // uses the same membership/lab -> Run order.
            let lab_id = sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", run_id)
                .fetch_optional(&mut **tx)
                .await?
                .ok_or(StoreError::NotFound {
                    entity: "Run",
                    id: run_id,
                })?;
            session_api_authority::authorize_lab_tx(
                tx,
                authorization,
                principal,
                lab_id,
                human_action,
            )
            .await?;
            let run = lock_run_authority_tx(tx, run_id).await?;
            if run.lab_id != lab_id {
                return Err(StoreError::Conflict(
                    "Run changed labs during authorization".to_string(),
                ));
            }
            Ok(run)
        }
        SessionApiPrincipal::Action { action_match } => {
            // Preserve the repository-wide parent Run -> action attempt ->
            // target Run lock order. The action fence remains held until the
            // mutation and its idempotency ledger commit.
            let attempt = action_fence::lock_current_action_attempt_tx(tx, action_match)
                .await?
                .ok_or_else(|| {
                    StoreError::Forbidden(
                        "Action attempt capability is no longer current".to_string(),
                    )
                })?;
            let target = lock_run_authority_tx(tx, run_id).await?;
            super::lab_access::require_action_lab_access_tx(
                tx,
                authorization,
                attempt.run_id,
                target.lab_id,
                human_action,
            )
            .await?;
            Ok(target)
        }
    }
}

async fn insert_principal_audit_tx(
    tx: &mut Transaction<'_, Postgres>,
    principal: &SessionApiPrincipal,
    lab_id: Uuid,
    action: &'static str,
    run_id: Uuid,
) -> Result<(), StoreError> {
    match principal {
        SessionApiPrincipal::Human { user_id } => {
            insert_run_human_audit_tx(tx, *user_id, lab_id, action, run_id).await?
        }
        SessionApiPrincipal::ApiCredential(credential) => {
            super::rbac::record_access_audit_tx(
                tx,
                credential.created_by_user_id,
                action,
                "run",
                run_id,
                Some(lab_id),
                serde_json::json!({"credential_id": credential.id}),
            )
            .await?;
        }
        SessionApiPrincipal::McpRepl(scope) => {
            insert_run_human_audit_tx(tx, scope.user_id, lab_id, action, run_id).await?
        }
        SessionApiPrincipal::ManagedAgent { owner_user_id, .. } => {
            insert_run_human_audit_tx(tx, *owner_user_id, lab_id, action, run_id).await?
        }
        SessionApiPrincipal::Action { .. } => {}
    }
    Ok(())
}

async fn insert_run_human_audit_tx(
    tx: &mut Transaction<'_, Postgres>,
    user_id: Uuid,
    lab_id: Uuid,
    action: &'static str,
    run_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query!(
        "INSERT INTO audit_logs \
           (id, user_id, lab_id, action, resource_type, resource_id, created_at) \
         VALUES ($1, $2, $3, $4, 'run', $5, now())",
        Uuid::new_v4(),
        user_id,
        lab_id,
        action,
        run_id.to_string(),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn lock_run_authority_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<LockedRunAuthority, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT lab_id
        FROM runs
        WHERE id = $1
        FOR UPDATE
        "#,
        run_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Run",
        id: run_id,
    })?;
    Ok(LockedRunAuthority { lab_id: row.lab_id })
}
