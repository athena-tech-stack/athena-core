//! Topology-only synced repository and endpoint-mount reads.
//!
//! This projection intentionally has no per-user selected branch, preferred
//! endpoint, publication state, or effective authoring surface. Those are
//! attachment-actor concerns.

use sqlx::PgPool;
use std::collections::HashMap;
use uuid::Uuid;

use super::StoreError;

#[derive(Debug, Clone)]
pub struct WorkspaceMountTopology {
    pub compute_endpoint_id: Uuid,
    pub compute_pool_id: Uuid,
    pub workspace_id: Uuid,
    pub authoring_context_id: Option<Uuid>,
    pub compute_endpoint_name: String,
    pub machine_id: String,
    pub local_path: String,
    pub observed_branch: Option<String>,
    pub observed_head_sha: Option<String>,
    pub observed_is_dirty: bool,
    pub compute_endpoint_status: String,
    pub connection_generation: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct WorkspaceRepoTopology {
    pub workspace_id: Uuid,
    pub workspace_name: String,
    pub repo_url: Option<String>,
    pub workspace_last_seen_at: Option<chrono::DateTime<chrono::Utc>>,
    pub workspace_created_at: chrono::DateTime<chrono::Utc>,
    pub mounts: Vec<WorkspaceMountTopology>,
}

#[derive(sqlx::FromRow)]
struct WorkspaceMountRow {
    workspace_id: Uuid,
    compute_endpoint_id: Uuid,
    compute_pool_id: Uuid,
    authoring_context_id: Option<Uuid>,
    local_path: String,
    observed_branch: Option<String>,
    observed_head_sha: Option<String>,
    observed_is_dirty: bool,
    name: String,
    machine_id: String,
    status: String,
}

pub async fn list_workspace_repo_topology(
    pool: &PgPool,
    lab_id: Uuid,
    actor_user_id: Uuid,
    connected_compute_endpoint_generations: &HashMap<(Uuid, Uuid), i64>,
) -> Result<Vec<WorkspaceRepoTopology>, StoreError> {
    let workspaces = athena_core_control_service::query_as_checked!(
        "SELECT id, name, repo_url, last_seen_at, created_at FROM workspaces \
         WHERE lab_id = $1 ORDER BY created_at, id",
        lab_id
    )
    .fetch_all(pool)
    .await?;
    let workspace_ids = workspaces
        .iter()
        .map(|(workspace_id, _, _, _, _)| *workspace_id)
        .collect::<Vec<_>>();
    if workspace_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_as!(
        WorkspaceMountRow,
        "SELECT mount.workspace_id, mount.compute_endpoint_id, endpoint.compute_pool_id, \
                binding.authoring_context_id AS \"authoring_context_id?\", mount.local_path, \
                context.branch_name AS \"observed_branch?\", \
                observation.observed_head_sha AS \"observed_head_sha?\", \
                COALESCE(observation.observed_is_dirty, false) AS \"observed_is_dirty!\", \
                endpoint.name, endpoint.machine_id, endpoint.status \
         FROM compute_endpoint_repository_mounts mount \
         JOIN compute_endpoints endpoint ON endpoint.id = mount.compute_endpoint_id \
         JOIN compute_pools pool ON pool.id = endpoint.compute_pool_id \
         LEFT JOIN context_materialization_bindings binding \
           ON binding.compute_endpoint_id = mount.compute_endpoint_id \
          AND binding.workspace_id = mount.workspace_id \
          AND binding.binding_kind = 'repository_root' \
          AND binding.binding_state = 'active' AND binding.released_at IS NULL \
          AND NOT EXISTS (SELECT 1 FROM authoring_contexts retired \
              WHERE retired.id = binding.authoring_context_id AND retired.retired_at IS NOT NULL) \
         LEFT JOIN authoring_contexts context \
           ON context.id = binding.authoring_context_id \
         LEFT JOIN context_materialization_observations observation \
           ON observation.materialization_binding_id = binding.id \
          AND observation.authoring_context_id = binding.authoring_context_id \
          AND observation.connection_generation = endpoint.connection_generation \
         WHERE mount.workspace_id = ANY($1) AND pool.lab_id = $2 \
           AND endpoint.kind = 'daemon' AND endpoint.revoked_at IS NULL \
           AND pool.retired_at IS NULL \
           AND (pool.scope = 'lab' OR \
                (pool.scope = 'personal' AND pool.owner_user_id = $3)) \
         ORDER BY mount.workspace_id, mount.created_at, mount.compute_endpoint_id",
        &workspace_ids,
        lab_id,
        actor_user_id
    )
    .fetch_all(pool)
    .await?;
    let mut mounts_by_workspace: HashMap<Uuid, Vec<WorkspaceMountTopology>> = HashMap::new();
    for row in rows {
        mounts_by_workspace
            .entry(row.workspace_id)
            .or_default()
            .push(WorkspaceMountTopology {
                compute_endpoint_id: row.compute_endpoint_id,
                compute_pool_id: row.compute_pool_id,
                workspace_id: row.workspace_id,
                authoring_context_id: row.authoring_context_id,
                compute_endpoint_name: row.name,
                machine_id: row.machine_id,
                local_path: row.local_path,
                observed_branch: row.observed_branch,
                observed_head_sha: row.observed_head_sha,
                observed_is_dirty: row.observed_is_dirty,
                compute_endpoint_status: row.status,
                connection_generation: connected_compute_endpoint_generations
                    .get(&(row.workspace_id, row.compute_endpoint_id))
                    .copied(),
            });
    }
    Ok(workspaces
        .into_iter()
        .map(
            |(
                workspace_id,
                workspace_name,
                repo_url,
                workspace_last_seen_at,
                workspace_created_at,
            )| WorkspaceRepoTopology {
                workspace_id,
                workspace_name,
                repo_url,
                workspace_last_seen_at,
                workspace_created_at,
                mounts: mounts_by_workspace
                    .remove(&workspace_id)
                    .unwrap_or_default(),
            },
        )
        .collect())
}
