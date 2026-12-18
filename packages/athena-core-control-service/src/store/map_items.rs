//! Ordered, bounded metadata reads for one map generation.
use super::*;
use athena_core_control::AttemptMapExpansionItem;

#[derive(sqlx::FromRow)]
struct MapItemRow {
    item_index: i64,
    child_node_ids: Vec<String>,
    outputs: serde_json::Value,
}
impl TryFrom<MapItemRow> for AttemptMapExpansionItem {
    type Error = StoreError;
    fn try_from(row: MapItemRow) -> Result<Self, Self::Error> {
        Ok(Self {
            index: u64::try_from(row.item_index)
                .map_err(|_| StoreError::Conflict("Negative map item index".into()))?,
            child_node_ids: row.child_node_ids,
            outputs:
                athena_core_control::workflow_model::executable::stored_expressions::from_value(
                    row.outputs,
                )
                .map_err(|error| StoreError::Conflict(error.to_string()))?,
        })
    }
}

pub(super) async fn list_map_expansion_items(
    pool: &PgPool,
    parent_attempt_id: Uuid,
    after_index: Option<u64>,
    limit: i64,
) -> Result<Vec<AttemptMapExpansionItem>, StoreError> {
    if !(1..=128).contains(&limit) {
        return Err(StoreError::Validation(
            "Map item page size must be between 1 and 128".into(),
        ));
    }
    let after = after_index
        .map(i64::try_from)
        .transpose()
        .map_err(|_| StoreError::Validation("Map item index is out of range".into()))?
        .unwrap_or(-1);
    sqlx::query_as!(MapItemRow,
        "SELECT item_index, child_node_ids, outputs FROM execution_map_items WHERE parent_attempt_id = $1 AND item_index > $2 ORDER BY item_index LIMIT $3",
        parent_attempt_id, after, limit,
    ).fetch_all(pool).await?.into_iter().map(TryInto::try_into).collect()
}

pub(super) async fn map_expansion_item_for_child<'e>(
    executor: impl sqlx::Executor<'e, Database = Postgres>,
    parent_attempt_id: Uuid,
    node_id: &str,
) -> Result<AttemptMapExpansionItem, StoreError> {
    sqlx::query_as!(MapItemRow,
        "SELECT item_index, child_node_ids, outputs FROM execution_map_items WHERE parent_attempt_id = $1 AND child_node_ids @> ARRAY[$2]::text[] LIMIT 1",
        parent_attempt_id, node_id,
    ).fetch_optional(executor).await?.ok_or_else(|| StoreError::Conflict(format!("Map {parent_attempt_id} has no item for child {node_id}")))?.try_into()
}
