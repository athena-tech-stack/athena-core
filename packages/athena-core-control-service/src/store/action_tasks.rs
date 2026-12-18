//! Atomic action-process task handoff.
//!
//! One transaction proves the exact current dispatch capability, validates
//! every durable input reference, resolves only lab-scoped secrets, and makes
//! the idempotent `dispatched -> running` transition. Plaintext secrets leave
//! this module only in the returned handoff and are never persisted.

use super::*;
use crate::crypto::CredentialCipher;

pub async fn claim_action_task(
    pool: &PgPool,
    cipher: Option<&CredentialCipher>,
    claim: ActionTaskClaim,
) -> Result<ActionTaskClaimOutcome, StoreError> {
    if claim.lease_ttl_seconds <= 0 {
        return Err(StoreError::Validation(
            "action task lease must be positive".to_string(),
        ));
    }

    let action_match = ActionAttemptMatch {
        identity: claim.identity,
        accepted_statuses: vec![AttemptStatus::Dispatched, AttemptStatus::Running],
    };
    let mut tx = pool.begin().await?;
    let Some(attempt) =
        action_fence::lock_current_action_attempt_tx(&mut tx, &action_match).await?
    else {
        tx.commit().await?;
        return Ok(ActionTaskClaimOutcome {
            attempt: None,
            inputs: BTreeMap::new(),
            secrets: BTreeMap::new(),
            secret_environment: BTreeMap::new(),
            secret_files: BTreeMap::new(),
            started: false,
            idempotent_replay: false,
        });
    };

    let lab_id: Option<Uuid> =
        sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", attempt.run_id,)
            .fetch_optional(&mut *tx)
            .await?;
    let lab_id = lab_id.ok_or(StoreError::NotFound {
        entity: "Run",
        id: attempt.run_id,
    })?;

    validate_action_task_projection(&attempt)?;
    let inputs =
        execution_inputs::decode_inputs(attempt.node_inputs.as_ref().expect("validated inputs"))?;
    let inputs = execution_inputs::resolve_inputs_tx(&mut tx, lab_id, &inputs).await?;

    let mut secret_names = action_secret_names(attempt.materialized_node.as_ref())?;
    let sources = if attempt.execution_backend == Some(ExecutionBackend::Kubernetes) {
        super::kubernetes_dispatches::worker_configuration_tx(
            &mut tx,
            &action_match.identity.dispatch_id,
        )
        .await?
        .block_secrets
    } else {
        BTreeMap::new()
    };
    if sources.keys().any(|name| !secret_names.contains(name)) {
        return Err(StoreError::Internal(
            "durable dispatch contains an undeclared secret source".into(),
        ));
    }
    let mut secret_environment = BTreeMap::new();
    let mut secret_files = BTreeMap::new();
    for (name, source) in &sources {
        match source.context_delivery(name) {
            athena_core_control::kubernetes::KubernetesSecretDelivery::Environment(variable) => {
                secret_environment.insert(name.clone(), variable);
            }
            athena_core_control::kubernetes::KubernetesSecretDelivery::File(path) => {
                secret_files.insert(name.clone(), path);
            }
        }
    }
    // Kubernetes owns configured sources. Never decrypt or deliver a competing
    // server value, including when the referenced Secret is missing.
    secret_names.retain(|name| !sources.contains_key(name));
    let secrets = if secret_names.is_empty() {
        BTreeMap::new()
    } else {
        let cipher = cipher.ok_or_else(|| {
            StoreError::Internal("Server credential encryption is not configured".to_string())
        })?;
        credentials::resolve_secret_values_tx(&mut tx, cipher, lab_id, &secret_names)
            .await
            .map_err(|error| match error {
                StoreError::Validation(_) => {
                    StoreError::Internal("Failed to resolve action secrets".to_string())
                }
                other => other,
            })?
            .into_iter()
            .filter_map(|(name, value)| value.map(|value| (name, value)))
            .collect()
    };

    let started = attempt.status == AttemptStatus::Dispatched;
    let now = Utc::now();
    let lease_expires_at = now + Duration::seconds(i64::from(claim.lease_ttl_seconds));
    if started {
        sqlx::query!(
            r#"
        UPDATE execution_attempts
        SET status = 'running',
            error_message = NULL,
            started_at = COALESCE(started_at, $2),
            lease_expires_at = $3,
            last_observed_at = $2
        WHERE id = $1
        "#,
            attempt.execution_attempt_id,
            now,
            Some(lease_expires_at),
        )
        .execute(&mut *tx)
        .await?;
    }

    if started {
        let event_name = format!("node/{}", attempt.node_id);
        insert_attempt_event_tx(
            &mut tx,
            attempt.run_id,
            attempt.execution_attempt_id,
            "attempt_status",
            Some(&event_name),
            Some(&attempt.node_id),
            attempt_status_event_payload(
                AttemptStatus::Running,
                None,
                None,
                attempt.effective_cache_key.as_deref(),
                &[],
            ),
        )
        .await?;
    }

    let attempt = get_full_attempt_tx(&mut tx, attempt.execution_attempt_id).await?;
    tx.commit().await?;
    Ok(ActionTaskClaimOutcome {
        attempt: Some(attempt),
        inputs,
        secrets,
        secret_environment,
        secret_files,
        started,
        idempotent_replay: !started,
    })
}

fn validate_action_task_projection(attempt: &AttemptProjectionRow) -> Result<(), StoreError> {
    let materialized = attempt.materialized_node.as_ref().ok_or_else(|| {
        StoreError::Conflict("Action task is missing materialized node state".to_string())
    })?;
    if athena_core_control::materialized_executable_spec(Some(materialized)).is_none() {
        return Err(StoreError::Conflict(
            "Action task has no executable materialized entrypoint".to_string(),
        ));
    }
    for (name, value) in [
        ("config", attempt.node_config.as_ref()),
        ("inputs", attempt.node_inputs.as_ref()),
        ("environment", attempt.node_environment.as_ref()),
    ] {
        if value.is_none_or(|value| !value.is_object()) {
            return Err(StoreError::Conflict(format!(
                "Action task materialized {name} must be an object"
            )));
        }
    }
    if attempt.claimed_connection_generation.is_none() {
        return Err(StoreError::Conflict(
            "Action task is missing its compute_endpoint dispatch owner".to_string(),
        ));
    }
    if attempt.compute_endpoint_id.is_some() && attempt.compute_endpoint_backend_id.is_none() {
        return Err(StoreError::Conflict(
            "Compute action task is missing its endpoint backend".to_string(),
        ));
    }
    Ok(())
}

pub(crate) fn action_secret_names(
    materialized_node: Option<&ExecutableNode>,
) -> Result<Vec<String>, StoreError> {
    let leaf = materialized_node
        .and_then(ExecutableNode::leaf)
        .ok_or_else(|| StoreError::Conflict("Action task has no executable leaf".into()))?;
    Ok(leaf.secrets.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capability_debug_never_exposes_the_bearer_value() {
        let capability = ActionAttemptCapability::new("super-secret-token").expect("capability");
        let rendered = format!("{capability:?}");
        assert!(!rendered.contains("super-secret-token"));
        assert!(rendered.contains("REDACTED"));
    }

    #[test]
    fn task_handoff_debug_never_exposes_plaintext_secrets() {
        let outcome = ActionTaskClaimOutcome {
            secret_environment: BTreeMap::new(),
            secret_files: BTreeMap::new(),
            attempt: None,
            inputs: BTreeMap::new(),
            secrets: BTreeMap::from([(
                "API_KEY".to_string(),
                "plaintext-secret-value".to_string(),
            )]),
            started: true,
            idempotent_replay: false,
        };
        let rendered = format!("{outcome:?}");
        assert!(rendered.contains("API_KEY"));
        assert!(!rendered.contains("plaintext-secret-value"));
    }
}
