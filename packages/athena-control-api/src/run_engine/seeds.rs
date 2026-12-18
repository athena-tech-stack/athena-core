//! Seed-source resolution and seeded-output reuse.
//!
//! A node with public `resolution_policy.mode: "seed"` succeeds without executing
//! by adopting outputs from a proven source:
//!
//!   * `from_run: <run_id>` — the same node's latest execution outputs in a
//!     prior run of the same lab AND the same repo (provenance is proven from
//!     the source run's materialized attempts / compiled plan);
//!   * `artifacts: {output_name: artifact_id}` — explicit artifacts whose
//!     run/node provenance traces back to the same repo.
//!
//! Every required output must be present and live; the effective cache key is
//! the source outputs' persisted key (`from_run`) or the deterministic
//! explicit-seed key. The durable adoption is one store command
//! (`apply_seeded_output_reuse`); this module owns only resolution and
//! validation, and every failure is a recoverable per-attempt validation
//! message.

use athena_core_control::compute_explicit_seeded_effective_cache_key;
use athena_core_control::workflow_model::executable::ExecutableWorkflow;
use athena_core_control_service::store::{PgCoreControlStore, SeededOutputReuseSource, StoreError};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

pub(super) struct ResolvedSeedSource {
    pub outputs: Vec<SeededOutputReuseSource>,
    pub effective_cache_key: String,
}

pub(super) enum SeedResolution {
    Resolved(Box<ResolvedSeedSource>),
    /// A recoverable validation problem — fail the attempt with this message.
    Invalid(String),
}

/// Resolve a seed source from a node's canonical resolution-policy payload.
pub(super) async fn resolve_seed_source(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    target_node_id: &str,
    target_code_ref: &athena_core_control::cross_repo::CodeRef,
    resolution: &athena_core_control::launch_policy::RunResolutionPolicy,
    required_output_names: &[String],
) -> Result<SeedResolution, StoreError> {
    let target_repo_id = &target_code_ref.repo_url;
    if let Some(source_run_id) = resolution.from_run {
        return resolve_from_run(
            store,
            lab_id,
            target_node_id,
            target_repo_id,
            source_run_id,
            required_output_names,
        )
        .await;
    }
    let raw_artifacts = &resolution.artifacts;
    resolve_explicit_artifacts(
        store,
        lab_id,
        target_node_id,
        &target_repo_id,
        raw_artifacts,
        required_output_names,
    )
    .await
}

async fn resolve_from_run(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    target_node_id: &str,
    target_repo_id: &str,
    source_run_id: Uuid,
    required_output_names: &[String],
) -> Result<SeedResolution, StoreError> {
    let source_run = match store.get_run_provenance(source_run_id).await {
        Ok(projection) => projection,
        Err(StoreError::NotFound { .. }) => {
            return Ok(SeedResolution::Invalid(format!(
                "Node '{target_node_id}' cannot seed from run '{source_run_id}': run not found."
            )));
        }
        Err(error) => return Err(error),
    };
    if source_run.lab_id != lab_id {
        return Ok(SeedResolution::Invalid(format!(
            "Node '{target_node_id}' cannot seed from run '{source_run_id}': source run \
             belongs to a different lab."
        )));
    }
    let source_repo_id = source_repo_id_for_run_node(
        store,
        source_run_id,
        &source_run.compiled_plan,
        target_node_id,
    )
    .await?;
    if source_repo_id != target_repo_id {
        return Ok(SeedResolution::Invalid(format!(
            "Node '{target_node_id}' cannot seed from run '{source_run_id}': source repo \
             '{source_repo_id}' does not match target repo '{target_repo_id}'."
        )));
    }

    let outputs = store
        .list_latest_execution_outputs_by_output_name(source_run_id, target_node_id, true)
        .await?;
    if outputs.is_empty() {
        return Ok(SeedResolution::Invalid(format!(
            "Node '{target_node_id}' cannot seed from run '{source_run_id}': the source \
             node produced no execution outputs."
        )));
    }
    let available: BTreeSet<&str> = outputs
        .iter()
        .map(|output| output.output_name.as_str())
        .collect();
    let missing: Vec<&String> = required_output_names
        .iter()
        .filter(|name| !available.contains(name.as_str()))
        .collect();
    if !missing.is_empty() {
        return Ok(SeedResolution::Invalid(format!(
            "Node '{target_node_id}' cannot seed from run '{source_run_id}': missing \
             required output(s): {}.",
            missing
                .iter()
                .map(|name| name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    let names_to_check: BTreeSet<&str> = if required_output_names.is_empty() {
        available.clone()
    } else {
        required_output_names.iter().map(String::as_str).collect()
    };
    let deleted: Vec<&str> = outputs
        .iter()
        .filter(|output| {
            names_to_check.contains(output.output_name.as_str()) && output.deleted_at.is_some()
        })
        .map(|output| output.output_name.as_str())
        .collect();
    if !deleted.is_empty() {
        return Ok(SeedResolution::Invalid(format!(
            "Node '{target_node_id}' cannot seed from run '{source_run_id}': source \
             execution output(s) were deleted: {}.",
            deleted.join(", ")
        )));
    }

    // The source outputs' persisted cache identity must be single-valued.
    let cache_keys: BTreeSet<&str> = outputs
        .iter()
        .filter_map(|output| output.effective_cache_key.as_deref())
        .filter(|key| !key.is_empty())
        .collect();
    let effective_cache_key = match cache_keys.len() {
        1 => cache_keys.iter().next().expect("one key").to_string(),
        0 => {
            return Ok(SeedResolution::Invalid(format!(
                "Node '{target_node_id}' cannot seed from run '{source_run_id}': source \
                 execution outputs are missing persisted effective_cache_key values."
            )));
        }
        _ => {
            return Ok(SeedResolution::Invalid(format!(
                "Node '{target_node_id}' cannot seed from run '{source_run_id}': source \
                 execution outputs have conflicting effective_cache_key values."
            )));
        }
    };

    let mut sources: Vec<SeededOutputReuseSource> = outputs
        .iter()
        .map(|output| SeededOutputReuseSource::ExecutionOutput {
            output_name: output.output_name.clone(),
            execution_output_id: output.execution_output_id,
        })
        .collect();
    sources.sort_by(|a, b| a.output_name().cmp(b.output_name()));
    Ok(SeedResolution::Resolved(Box::new(ResolvedSeedSource {
        outputs: sources,
        effective_cache_key,
    })))
}

async fn resolve_explicit_artifacts(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    target_node_id: &str,
    target_repo_id: &str,
    raw_artifacts: &BTreeMap<String, Uuid>,
    required_output_names: &[String],
) -> Result<SeedResolution, StoreError> {
    let ids_by_name = raw_artifacts;
    let raw_by_name = raw_artifacts
        .iter()
        .map(|(name, id)| (name.clone(), id.to_string()))
        .collect::<BTreeMap<_, _>>();
    if ids_by_name.is_empty() {
        return Ok(SeedResolution::Invalid(format!(
            "Node '{target_node_id}' seed resolution did not resolve any artifacts."
        )));
    }
    let missing_required: Vec<&String> = required_output_names
        .iter()
        .filter(|name| !ids_by_name.contains_key(name.as_str()))
        .collect();
    if !missing_required.is_empty() {
        return Ok(SeedResolution::Invalid(format!(
            "Node '{target_node_id}' cannot seed from explicit artifacts: missing required \
             output(s): {}.",
            missing_required
                .iter()
                .map(|name| name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }

    let wanted: Vec<Uuid> = ids_by_name.values().copied().collect();
    let rows = sqlx::query!(
        r#"
        SELECT id, lab_id, run_id, node_id
        FROM artifacts WHERE id = ANY($1)
        "#,
        &wanted,
    )
    .fetch_all(store.pool())
    .await
    .map_err(StoreError::from)?;
    let by_id: BTreeMap<Uuid, _> = rows.into_iter().map(|row| (row.id, row)).collect();

    let mut sources: Vec<SeededOutputReuseSource> = Vec::new();
    let mut source_repo_ids: BTreeSet<String> = BTreeSet::new();
    let mut run_repo_cache: BTreeMap<Uuid, Option<(Uuid, ExecutableWorkflow)>> = BTreeMap::new();
    for (output_name, artifact_id) in ids_by_name {
        let Some(artifact) = by_id.get(artifact_id) else {
            return Ok(SeedResolution::Invalid(format!(
                "Node '{target_node_id}' seed artifacts not found for output(s): {output_name}."
            )));
        };
        if artifact.lab_id != lab_id {
            return Ok(SeedResolution::Invalid(format!(
                "Node '{target_node_id}' cannot seed from artifact '{artifact_id}': artifact \
                 belongs to a different lab."
            )));
        }
        // Repo provenance: the artifact must trace to a run node in this repo.
        let (Some(artifact_run_id), Some(artifact_node_id)) = (
            artifact.run_id,
            artifact
                .node_id
                .as_deref()
                .map(str::trim)
                .filter(|node| !node.is_empty()),
        ) else {
            return Ok(SeedResolution::Invalid(format!(
                "Node '{target_node_id}' cannot seed from artifact '{artifact_id}': repo \
                 provenance could not be proven."
            )));
        };
        let cached = match run_repo_cache.get(&artifact_run_id) {
            Some(cached) => cached.clone(),
            None => {
                let loaded = match store.get_run_provenance(artifact_run_id).await {
                    Ok(projection) => Some((projection.lab_id, projection.compiled_plan)),
                    Err(StoreError::NotFound { .. }) => None,
                    Err(error) => return Err(error),
                };
                run_repo_cache.insert(artifact_run_id, loaded.clone());
                loaded
            }
        };
        let Some((source_lab_id, compiled_plan)) = cached else {
            return Ok(SeedResolution::Invalid(format!(
                "Node '{target_node_id}' cannot seed from artifact '{artifact_id}': repo \
                 provenance could not be proven."
            )));
        };
        if source_lab_id != lab_id {
            return Ok(SeedResolution::Invalid(format!(
                "Node '{target_node_id}' cannot seed from artifact '{artifact_id}': source \
                 run belongs to a different lab."
            )));
        }
        source_repo_ids.insert(
            source_repo_id_for_run_node(store, artifact_run_id, &compiled_plan, artifact_node_id)
                .await?,
        );

        sources.push(SeededOutputReuseSource::Artifact {
            output_name: output_name.clone(),
            artifact_id: artifact.id,
        });
    }
    if source_repo_ids.len() != 1 {
        return Ok(SeedResolution::Invalid(format!(
            "Node '{target_node_id}' cannot seed from explicit artifacts spanning multiple repos."
        )));
    }
    let source_repo_id = source_repo_ids.iter().next().expect("one repo");
    if source_repo_id != target_repo_id {
        return Ok(SeedResolution::Invalid(format!(
            "Node '{target_node_id}' cannot seed from repo '{source_repo_id}': target repo \
             is '{target_repo_id}'."
        )));
    }
    Ok(SeedResolution::Resolved(Box::new(ResolvedSeedSource {
        outputs: sources,
        effective_cache_key: compute_explicit_seeded_effective_cache_key(
            target_node_id,
            &raw_by_name.into_iter().collect(),
        ),
    })))
}

/// The repo identity a source run executed `node_id` from: its materialized
/// attempt's code ref, else the compiled plan's executable, else the plan's
/// root code ref (`_repo_id_for_run_node` parity).
async fn source_repo_id_for_run_node(
    store: &PgCoreControlStore,
    source_run_id: Uuid,
    compiled_plan: &ExecutableWorkflow,
    source_node_id: &str,
) -> Result<String, StoreError> {
    let attempts = store
        .get_run_attempts_by_node_ids(source_run_id, &[source_node_id.to_string()])
        .await?;
    let source_attempt = attempts
        .iter()
        .filter(|attempt| attempt.node_id == source_node_id)
        .max_by_key(|attempt| attempt.attempt_number);
    if let Some(node) = source_attempt.and_then(|attempt| attempt.materialized_node.as_ref()) {
        return Ok(node.code_ref.repo_url.clone());
    }
    if let Some(node) = compiled_plan.execution.get(source_node_id) {
        return Ok(node.code_ref.repo_url.clone());
    }
    Ok(compiled_plan.root_code_ref.repo_url.clone())
}

/// Resolve and durably apply seeded reuse for one attempt. Resolution failures
/// fail the attempt recoverably; adoption itself is one store command.
#[allow(clippy::too_many_arguments)]
pub(super) async fn apply_seeded_reuse_for_attempt(
    store: &PgCoreControlStore,
    run_id: Uuid,
    lab_id: Uuid,
    attempt: &athena_core_control_service::store::AttemptProjectionRow,
    compute_pool_id: Option<Uuid>,
    required_output_names: &[String],
    code_sha: Option<&str>,
) -> Result<bool, StoreError> {
    let Some(materialized_node) = attempt.materialized_node.as_ref() else {
        return fail_seeded(
            store,
            run_id,
            attempt,
            compute_pool_id,
            format!(
                "Node '{}' is missing materialized state for seeded reuse",
                attempt.node_id
            ),
        )
        .await;
    };
    let resolution = &materialized_node.policy.resolution_policy;
    let code_ref = &materialized_node.code_ref;
    let resolved = match resolve_seed_source(
        store,
        lab_id,
        &attempt.node_id,
        &code_ref,
        &resolution,
        required_output_names,
    )
    .await?
    {
        SeedResolution::Resolved(resolved) => resolved,
        SeedResolution::Invalid(message) => {
            return fail_seeded(store, run_id, attempt, compute_pool_id, message).await;
        }
    };
    adopt_resolved_seed(store, attempt, compute_pool_id, code_sha, *resolved).await
}

async fn adopt_resolved_seed(
    store: &PgCoreControlStore,
    attempt: &athena_core_control_service::store::AttemptProjectionRow,
    compute_pool_id: Option<Uuid>,
    code_sha: Option<&str>,
    resolved: ResolvedSeedSource,
) -> Result<bool, StoreError> {
    let run_id = attempt.run_id;
    let request_id = super::engine_request_id(
        "seeded-reuse",
        attempt.execution_attempt_id,
        format!(
            "{}:{}:{:?}:{code_sha:?}:{compute_pool_id:?}",
            super::attempt_phase(attempt),
            resolved.effective_cache_key,
            resolved.outputs,
        ),
    );
    match store
        .apply_seeded_output_reuse(
            crate::execution_value_delivery::validate_output_projection,
            &request_id,
            attempt.execution_attempt_id,
            Some(resolved.effective_cache_key.as_str()),
            resolved.outputs,
            code_sha,
            compute_pool_id,
        )
        .await
    {
        Ok(athena_core_control_service::store::SeededOutputReuseApplyOutcome::Applied(_)) => {
            Ok(true)
        }
        Ok(
            athena_core_control_service::store::SeededOutputReuseApplyOutcome::SourceUnavailable,
        ) => {
            fail_seeded(
                store,
                run_id,
                attempt,
                compute_pool_id,
                format!(
                    "Node '{}' lost its required seed source before it could be adopted",
                    attempt.node_id
                ),
            )
            .await
        }
        Err(StoreError::Validation(message)) => {
            fail_seeded(store, run_id, attempt, compute_pool_id, message).await
        }
        Err(error) => Err(error),
    }
}

async fn fail_seeded(
    store: &PgCoreControlStore,
    run_id: Uuid,
    attempt: &athena_core_control_service::store::AttemptProjectionRow,
    compute_pool_id: Option<Uuid>,
    message: String,
) -> Result<bool, StoreError> {
    use athena_core_control::AttemptStatus;
    use athena_core_control_service::store::AttemptStatusUpdate;
    let request_id = super::engine_request_id(
        "seeded-fail",
        attempt.execution_attempt_id,
        format!(
            "{}:{compute_pool_id:?}:{message}",
            super::attempt_phase(attempt)
        ),
    );
    let update = AttemptStatusUpdate {
        error_message: Some(message),
        resolution: None,
        effective_cache_key: None,
        outputs: Vec::new(),
        workspace_id: None,
        compute_endpoint_id: None,
        compute_pool_id,
        clear_dispatch_claim: false,
    };
    match store
        .transition_attempt_status(
            &request_id,
            run_id,
            &attempt.node_id,
            attempt.attempt_number,
            attempt.status,
            AttemptStatus::Failed,
            update,
        )
        .await
    {
        Ok(_) | Err(StoreError::Conflict(_)) => Ok(true),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn deleting_the_selected_output_before_adoption_fails_the_seeded_attempt() {
        let Some(mut source) = super::super::test_support::fixture(false).await else {
            return;
        };
        let output = source.complete_producer(Some("seed-cache")).await;
        let seed_policy = athena_core_control::launch_policy::RunResolutionPolicy {
            mode: athena_core_control::ResolutionPolicy::Seed,
            from_run: Some(source.run_id),
            artifacts: BTreeMap::new(),
        };
        source
            .plan
            .execution
            .get_mut("producer")
            .unwrap()
            .policy
            .resolution_policy = seed_policy;
        let target = source.sibling().await;
        let attempt = target.attempt("producer").await;
        let node = attempt.materialized_node.as_ref().unwrap();
        let SeedResolution::Resolved(resolved) = resolve_seed_source(
            &target.store,
            target.lab_id,
            &attempt.node_id,
            &node.code_ref,
            &node.policy.resolution_policy,
            &["result".into()],
        )
        .await
        .unwrap() else {
            panic!("expected the source output to be available");
        };
        source
            .store
            .tombstone_execution_outputs(
                &Uuid::new_v4().to_string(),
                vec![output],
                "delete selected seed".into(),
            )
            .await
            .unwrap();
        let scheduler = target.scheduler_store().await;
        assert!(
            adopt_resolved_seed(&scheduler, &attempt, Some(target.pool_id), None, *resolved)
                .await
                .unwrap()
        );
        let failed = target.attempt("producer").await;
        assert_eq!(failed.status, athena_core_control::AttemptStatus::Failed);
        assert!(failed
            .error_message
            .unwrap()
            .contains("lost its required seed source"));
    }
}
