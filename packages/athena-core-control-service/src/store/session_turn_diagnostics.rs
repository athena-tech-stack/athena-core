//! Content-free provider observations, committed atomically with their turn.

use chrono::{DateTime, Utc};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use super::StoreError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewTurnDiagnostics {
    pub request_model_key: String,
    pub request_started_at: DateTime<Utc>,
    pub system_prefix_sha256: String,
    pub tool_schema_sha256: String,
    pub tool_count: i32,
    pub usage_reported: bool,
    pub cache_read_tokens_reported: bool,
    pub cache_write_tokens_reported: bool,
    pub provider_request_id: Option<String>,
    pub provider_response_id: Option<String>,
    pub response_model_key: Option<String>,
}

impl NewTurnDiagnostics {
    pub fn validate(&self) -> Result<(), StoreError> {
        let valid_hash = |value: &str| {
            value.len() == 64
                && value
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        };
        if self.request_model_key.trim().is_empty()
            || self.request_model_key.chars().count() > 255
            || self.request_started_at.timestamp_millis() <= 0
            || !valid_hash(&self.system_prefix_sha256)
            || !valid_hash(&self.tool_schema_sha256)
            || self.tool_count < 0
            || (!self.usage_reported
                && (self.cache_read_tokens_reported || self.cache_write_tokens_reported))
            || [
                &self.provider_request_id,
                &self.provider_response_id,
                &self.response_model_key,
            ]
            .into_iter()
            .flatten()
            .any(|value| value.chars().count() > 256)
        {
            return Err(StoreError::Validation(
                "invalid model-turn diagnostics".to_string(),
            ));
        }
        Ok(())
    }
}

pub(super) async fn insert(
    tx: &mut Transaction<'_, Postgres>,
    turn_id: Uuid,
    value: Option<&NewTurnDiagnostics>,
) -> Result<(), StoreError> {
    let Some(value) = value else { return Ok(()) };
    sqlx::query!(
        "INSERT INTO session_turn_diagnostics \
         (turn_id, request_model_key, request_started_at, system_prefix_sha256, \
          tool_schema_sha256, tool_count, usage_reported, cache_read_tokens_reported, \
          cache_write_tokens_reported, provider_request_id, provider_response_id, response_model_key) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
        turn_id,
        value.request_model_key,
        value.request_started_at,
        value.system_prefix_sha256,
        value.tool_schema_sha256,
        value.tool_count,
        value.usage_reported,
        value.cache_read_tokens_reported,
        value.cache_write_tokens_reported,
        value.provider_request_id.as_deref(),
        value.provider_response_id.as_deref(),
        value.response_model_key.as_deref(),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}
