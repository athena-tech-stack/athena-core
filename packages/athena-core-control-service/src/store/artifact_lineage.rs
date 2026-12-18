use chrono::{DateTime, Utc};
use sqlx::PgPool;
use uuid::Uuid;

use super::StoreError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactLineageNode {
    pub id: Uuid,
    pub name: String,
    pub format: Option<String>,
    pub source_kind: String,
    pub run_id: Option<Uuid>,
    pub node_id: Option<String>,
    pub created_at: DateTime<Utc>,
}

/// Availability of the producing attempt's input lineage. Consumer outputs
/// remain independently discoverable even after producer history is deleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactLineageAvailability {
    Available,
    NoProducer,
    ProducerHistoryDeleted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactLineage {
    pub artifact_id: Uuid,
    pub artifact_name: String,
    pub availability: ArtifactLineageAvailability,
    pub lab_id: Uuid,
    pub inputs: Vec<ArtifactLineageNode>,
    pub outputs: Vec<ArtifactLineageNode>,
}

#[derive(Debug)]
struct ArtifactLineageRootRow {
    lab_id: Uuid,
    name: String,
    producer_attempt_id: Option<Uuid>,
    producer_exists: bool,
}

pub async fn get_artifact_lineage(
    pool: &PgPool,
    artifact_id: Uuid,
) -> Result<Option<ArtifactLineage>, StoreError> {
    let Some(root) = sqlx::query_as!(
        ArtifactLineageRootRow,
        r#"SELECT lab_id, name, producer_attempt_id,
                  EXISTS (SELECT 1 FROM execution_attempts WHERE id = artifacts.producer_attempt_id)
                    AS "producer_exists!"
           FROM artifacts WHERE id = $1"#,
        artifact_id,
    )
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };

    let inputs = sqlx::query_as!(
        ArtifactLineageNode,
        r#"
        SELECT input.id, input.name, input.format, input.source_kind, input.run_id, input.node_id, input.created_at
        FROM artifacts output
        JOIN execution_attempts producer ON producer.id = output.producer_attempt_id
        JOIN artifacts input ON producer.input_artifact_ids ? input.id::text
        WHERE output.id = $1 AND input.lab_id = $2 AND input.id <> output.id
        ORDER BY input.created_at, input.id
        "#,
        artifact_id,
        root.lab_id,
    )
    .fetch_all(pool)
    .await?;
    let outputs = sqlx::query_as!(
        ArtifactLineageNode,
        r#"
        SELECT output.id, output.name, output.format, output.source_kind, output.run_id, output.node_id, output.created_at
        FROM execution_attempts consumer
        JOIN artifacts output ON output.producer_attempt_id = consumer.id
        WHERE consumer.input_artifact_ids ? $1::uuid::text AND output.lab_id = $2 AND output.id <> $1
        ORDER BY output.created_at, output.id
        "#,
        artifact_id,
        root.lab_id,
    )
    .fetch_all(pool)
    .await?;

    Ok(Some(ArtifactLineage {
        artifact_id,
        artifact_name: root.name,
        availability: match root.producer_attempt_id {
            None => ArtifactLineageAvailability::NoProducer,
            Some(_) if root.producer_exists => ArtifactLineageAvailability::Available,
            Some(_) => ArtifactLineageAvailability::ProducerHistoryDeleted,
        },
        lab_id: root.lab_id,
        inputs,
        outputs,
    }))
}
