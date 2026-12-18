//! One generation-fenced inspector catalog per exact materialization.

use athena_core_control::discovery_model::InspectorCatalog;
use sqlx::PgPool;
use uuid::Uuid;

use super::StoreError;

pub struct InspectorProjectionWrite<'a> {
    pub binding_id: Uuid,
    pub authoring_context_id: Uuid,
    pub workspace_id: Uuid,
    pub endpoint_id: Uuid,
    pub generation: i64,
    pub branch_name: &'a str,
    pub materialized_path: &'a str,
    pub catalog: &'a InspectorCatalog,
}

/// Heartbeat and explicit refresh use this same writer. The locks fence retirement,
/// relocation and reconnect; the sequence prevents delayed replies overwriting newer state.
pub async fn persist_inspector_catalog(
    pool: &PgPool,
    write: InspectorProjectionWrite<'_>,
) -> Result<bool, StoreError> {
    write.catalog.validate().map_err(StoreError::Validation)?;
    let sequence = write.catalog.sequence as i64;
    let mut tx = pool.begin().await?;
    // Heartbeats and reconnects take the endpoint first. A joined locking
    // SELECT cannot establish that order: PostgreSQL may lock the binding
    // before waiting for the endpoint and deadlock with a heartbeat.
    if !super::action_fence::lock_live_compute_endpoint_generation_tx(
        &mut tx,
        write.endpoint_id,
        write.generation,
    )
    .await?
    {
        return Ok(false);
    }
    let context = sqlx::query_scalar!(
        "SELECT id FROM authoring_contexts WHERE id = $1 \
         AND workspace_id = $2 AND branch_name = $3 AND retired_at IS NULL FOR SHARE",
        write.authoring_context_id,
        write.workspace_id,
        write.branch_name,
    )
    .fetch_optional(&mut *tx)
    .await?;
    if context.is_none() {
        return Ok(false);
    }
    // The binding exists before its first catalog. Lock it before reading either
    // the prior payload or bundle references used to retain a successful build.
    let Some(lab_id) = sqlx::query_scalar!(
        r#"SELECT workspace.lab_id
           FROM context_materialization_bindings binding
           JOIN workspaces workspace ON workspace.id = binding.workspace_id
           WHERE binding.id = $1 AND binding.authoring_context_id = $2
             AND binding.workspace_id = $3 AND binding.compute_endpoint_id = $4
             AND binding.materialized_path = $5
             AND binding.binding_state = 'active' AND binding.released_at IS NULL
           FOR UPDATE OF binding"#,
        write.binding_id,
        write.authoring_context_id,
        write.workspace_id,
        write.endpoint_id,
        write.materialized_path,
    )
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(false);
    };
    let mut catalog = write.catalog.clone();
    if catalog.error.is_some() && catalog.inspectors.is_empty() {
        if let Some(payload) = sqlx::query_scalar!("SELECT payload FROM live_inspector_catalogs WHERE materialization_binding_id = $1 AND authoring_context_id = $2", write.binding_id, write.authoring_context_id).fetch_optional(&mut *tx).await? {
            let prior: InspectorCatalog = serde_json::from_value(payload).map_err(|error| StoreError::Validation(error.to_string()))?;
            catalog.inspectors = prior.inspectors;
            for inspector in &mut catalog.inspectors {
                inspector.build_status = Some(athena_core_control::discovery_model::InspectorBuildStatus::Failed);
                inspector.build_error = catalog.error.clone();
            }
        }
    }
    let previous = sqlx::query!("SELECT package_name, revision FROM inspector_bundle_references WHERE binding_id = $1 AND is_current", write.binding_id).fetch_all(&mut *tx).await?;
    for inspector in &mut catalog.inspectors {
        if inspector.bundle_revision.is_none() {
            inspector.bundle_revision = previous
                .iter()
                .find(|row| row.package_name == inspector.name)
                .map(|row| row.revision.clone());
        }
    }
    let payload = serde_json::to_value(&catalog)
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    let result = sqlx::query!(
        r#"
        INSERT INTO live_inspector_catalogs (
            materialization_binding_id, authoring_context_id, compute_endpoint_id,
            connection_generation, observation_sequence, payload
        )
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (materialization_binding_id) DO UPDATE SET
            authoring_context_id = EXCLUDED.authoring_context_id,
            compute_endpoint_id = EXCLUDED.compute_endpoint_id,
            connection_generation = EXCLUDED.connection_generation,
            observation_sequence = EXCLUDED.observation_sequence,
            payload = EXCLUDED.payload,
            updated_at = now()
        WHERE live_inspector_catalogs.connection_generation < EXCLUDED.connection_generation
           OR (live_inspector_catalogs.connection_generation = EXCLUDED.connection_generation
               AND live_inspector_catalogs.observation_sequence < EXCLUDED.observation_sequence)
        "#,
        write.binding_id,
        write.authoring_context_id,
        write.endpoint_id,
        write.generation,
        sequence,
        payload,
    )
    .execute(&mut *tx)
    .await?;
    if result.rows_affected() != 0 {
        super::inspector_bundles::replace_references_tx(
            &mut tx,
            write.binding_id,
            lab_id,
            &catalog,
        )
        .await?;
    }
    tx.commit().await?;
    Ok(result.rows_affected() != 0)
}

#[derive(Debug)]
pub struct RetainedInspectorCatalog {
    pub catalog: InspectorCatalog,
    pub generation: i64,
    pub is_current: bool,
    pub observed_at: chrono::DateTime<chrono::Utc>,
}

/// Authorization is caller-owned. Retained state also supports explicit offline presentation;
/// callers must compare generation and endpoint availability before advertising it as current.
pub async fn read_inspector_catalog(
    pool: &PgPool,
    binding_id: Uuid,
    authoring_context_id: Uuid,
) -> Result<Option<RetainedInspectorCatalog>, StoreError> {
    let row = sqlx::query!(
        r#"SELECT catalog.payload, catalog.connection_generation, catalog.updated_at,
           EXISTS (
               SELECT 1 FROM context_materialization_bindings binding
               JOIN compute_endpoints endpoint ON endpoint.id = binding.compute_endpoint_id
               WHERE binding.id = catalog.materialization_binding_id
                 AND binding.authoring_context_id = catalog.authoring_context_id
                 AND binding.compute_endpoint_id = catalog.compute_endpoint_id
                 AND binding.binding_state = 'active' AND binding.released_at IS NULL
                 AND endpoint.connection_generation = catalog.connection_generation
                 AND endpoint.status = 'connected' AND endpoint.revoked_at IS NULL
                 AND endpoint.connection_lease_expires_at > now()
           ) AS "is_current!"
           FROM live_inspector_catalogs catalog
           WHERE materialization_binding_id = $1 AND authoring_context_id = $2"#,
        binding_id,
        authoring_context_id,
    )
    .fetch_optional(pool)
    .await?;
    row.map(|row| {
        let catalog: InspectorCatalog = serde_json::from_value(row.payload)
            .map_err(|error| StoreError::Validation(error.to_string()))?;
        catalog.validate().map_err(StoreError::Validation)?;
        Ok(RetainedInspectorCatalog {
            catalog,
            generation: row.connection_generation,
            is_current: row.is_current,
            observed_at: row.updated_at,
        })
    })
    .transpose()
}
