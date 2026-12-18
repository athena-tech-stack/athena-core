use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::super::StoreError;

pub(super) async fn find_registered_artifact_id_tx(
    tx: &mut Transaction<'_, Postgres>,
    content_hash: Option<&str>,
    producer_attempt_id: Option<Uuid>,
    external_uri: Option<&str>,
    provider_connection_id: Option<Uuid>,
) -> Result<Option<Uuid>, StoreError> {
    let Some(attempt_id) = producer_attempt_id else {
        return Ok(None);
    };
    sqlx::query_scalar!(
        r#"
        SELECT id FROM artifacts
        WHERE producer_attempt_id = $1
          AND ((content_hash IS NOT NULL AND content_hash = $2)
               OR (content_hash IS NULL AND external_uri = $3 AND provider_connection_id = $4))
        "#,
        attempt_id,
        content_hash,
        external_uri,
        provider_connection_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(StoreError::from)
}
