//! Durable sequence projection for the private Agent presentation stream.
//!
//! The sequence is the sole replay coordinate across replicas and process
//! restarts. Payload semantics remain owned by the control API/runtime plane.

use serde_json::Value;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::StoreError;

#[derive(Debug, Clone, PartialEq)]
pub struct SessionStreamEventRow {
    pub sequence: i64,
    pub payload: Value,
}

pub async fn head_tx(
    tx: &mut Transaction<'_, Postgres>,
    transcript_id: Uuid,
) -> Result<i64, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT COALESCE(( \
             SELECT next_sequence FROM session_stream_heads WHERE transcript_id = $1 \
         ), 0)::bigint AS \"value!\"",
        transcript_id,
    )
    .fetch_one(&mut **tx)
    .await?)
}

pub async fn head(pool: &PgPool, transcript_id: Uuid) -> Result<i64, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT COALESCE(( \
             SELECT next_sequence FROM session_stream_heads WHERE transcript_id = $1 \
         ), 0)::bigint AS \"value!\"",
        transcript_id,
    )
    .fetch_one(pool)
    .await?)
}

pub async fn events_between(
    pool: &PgPool,
    transcript_id: Uuid,
    after_sequence: i64,
    through_sequence: i64,
) -> Result<Vec<SessionStreamEventRow>, StoreError> {
    Ok(sqlx::query_as!(
        SessionStreamEventRow,
        "SELECT sequence, payload FROM session_stream_events \
         WHERE transcript_id = $1 AND sequence > $2 AND sequence <= $3 \
         ORDER BY sequence ASC",
        transcript_id,
        after_sequence,
        through_sequence,
    )
    .fetch_all(pool)
    .await?)
}
