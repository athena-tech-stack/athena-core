//! Narrow identity reads from admitted roots and frozen materialized attempts.

use super::*;
use athena_core_control::node_target::{BlockRef, NodeTarget};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterializedNodeIdentity {
    pub node_id: String,
    pub block: Option<BlockRef>,
}

impl MaterializedNodeIdentity {
    pub fn matches(&self, target: &NodeTarget) -> bool {
        target.matches(
            &self.node_id,
            self.block
                .as_ref()
                .map(|block| (block.repo_url.as_str(), block.block_key.as_str())),
        )
    }
}

struct NodeIdentityDbRow {
    node_id: String,
    role: Option<String>,
    repo_url: Option<String>,
    block_key: Option<String>,
}

fn identity_from_row(row: NodeIdentityDbRow) -> Result<MaterializedNodeIdentity, StoreError> {
    let block = match row.role.as_deref() {
        Some("leaf") => Some(
            serde_json::from_value(serde_json::json!({
                "repo_url": row.repo_url, "block_key": row.block_key,
            }))
            .map_err(|error| {
                StoreError::Internal(format!(
                    "node {} has invalid frozen block identity: {error}",
                    row.node_id
                ))
            })?,
        ),
        Some("expander") => None,
        _ => {
            return Err(StoreError::Internal(format!(
                "node {} has no frozen executable role",
                row.node_id
            )))
        }
    };
    Ok(MaterializedNodeIdentity {
        node_id: row.node_id,
        block,
    })
}

pub(super) async fn list_materialized_node_identities_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> Result<Vec<MaterializedNodeIdentity>, StoreError> {
    let rows = sqlx::query_as!(
        NodeIdentityDbRow,
        r#"
        WITH nodes AS (
            SELECT root.key AS node_id, root.value AS node
            FROM compiled_execution_plans plan
            CROSS JOIN LATERAL jsonb_each(plan.payload -> 'execution') root
            WHERE plan.run_id = $1
            UNION ALL
            SELECT node_id, materialized_node AS node
            FROM execution_attempts
            WHERE run_id = $1 AND materialized_node IS NOT NULL
        )
        SELECT DISTINCT node_id AS "node_id!",
            node #>> '{kind,role}' AS role,
            node #>> '{code_ref,repo_url}' AS repo_url,
            node #>> '{kind,spec,block_key}' AS block_key
        FROM nodes ORDER BY "node_id!"
        "#,
        run_id
    )
    .fetch_all(&mut **tx)
    .await?;
    let mut identities = BTreeMap::new();
    for row in rows {
        let identity = identity_from_row(row)?;
        if let Some(previous) = identities.insert(identity.node_id.clone(), identity.clone()) {
            if previous != identity {
                return Err(StoreError::Internal(format!(
                    "node {} has conflicting frozen identities",
                    identity.node_id
                )));
            }
        }
    }
    Ok(identities.into_values().collect())
}

pub(super) async fn event_block_ref_tx(
    tx: &mut Transaction<'_, Postgres>,
    event: &EventProjectionRow,
) -> Result<Option<BlockRef>, StoreError> {
    let Some(attempt_id) = event.execution_attempt_id else {
        return Ok(None);
    };
    let row = sqlx::query_as!(
        NodeIdentityDbRow,
        r#"
        SELECT node_id,
            materialized_node #>> '{kind,role}' AS role,
            materialized_node #>> '{code_ref,repo_url}' AS repo_url,
            materialized_node #>> '{kind,spec,block_key}' AS block_key
        FROM execution_attempts WHERE id = $1 AND run_id = $2
        "#,
        attempt_id,
        event.run_id
    )
    .fetch_one(&mut **tx)
    .await?;
    let identity = identity_from_row(row)?;
    if event.node_id.as_deref() != Some(identity.node_id.as_str()) {
        return Err(StoreError::Internal(format!(
            "event {} does not identify its frozen attempt node",
            event.id
        )));
    }
    Ok(identity.block)
}

impl PgCoreControlStore {
    /// Resolve an authored target against frozen node identities in admitted Runs.
    pub async fn resolve_node_target(
        &self,
        run_ids: &[Uuid],
        target: &NodeTarget,
    ) -> Result<Vec<(Uuid, String)>, StoreError> {
        let mut tx = self.pool().begin().await?;
        let mut selected = Vec::new();
        for run_id in run_ids {
            selected.extend(
                list_materialized_node_identities_tx(&mut tx, *run_id)
                    .await?
                    .into_iter()
                    .filter(|node| node.matches(target))
                    .map(|node| (*run_id, node.node_id)),
            );
        }
        tx.commit().await?;
        Ok(selected)
    }
}
