//! Atomic re-encryption of durable credential values.

use sqlx::PgPool;
use uuid::Uuid;

use crate::crypto::{CredentialCipher, CredentialCryptoError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CredentialRotationSummary {
    pub credential_values: usize,
    pub provider_connection_values: usize,
    pub rotated_values: usize,
}

impl CredentialRotationSummary {
    pub fn total_values(self) -> usize {
        self.credential_values + self.provider_connection_values
    }

    pub fn already_current_values(self) -> usize {
        self.total_values() - self.rotated_values
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CredentialRotationError {
    #[error("ATHENA_CREDENTIAL_KEY_PREVIOUS must be configured before rotating credential values")]
    PreviousKeyMissing,
    #[error("failed to rotate {relation} row {id}: {source}")]
    CredentialValue {
        relation: &'static str,
        id: Uuid,
        #[source]
        source: CredentialCryptoError,
    },
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

/// Lock and inspect every durable encrypted value, then rewrite all values
/// still encrypted with the previous key. Any decrypt or write failure rolls
/// back every rewrite from this invocation.
pub async fn rotate_credential_values(
    pool: &PgPool,
    cipher: &CredentialCipher,
) -> Result<CredentialRotationSummary, CredentialRotationError> {
    if !cipher.has_previous_key() {
        return Err(CredentialRotationError::PreviousKeyMissing);
    }

    let mut tx = pool.begin().await?;
    let credential_rows = athena_core_control_service::query_as_checked!(
        (Uuid, String),
        "SELECT id, encrypted_value FROM credentials ORDER BY id FOR UPDATE"
    )
    .fetch_all(&mut *tx)
    .await?;
    let provider_rows = athena_core_control_service::query_as_checked!(
        (Uuid, Option<String>),
        "SELECT id, encrypted_value \
         FROM provider_connection_secret_versions \
         ORDER BY id FOR UPDATE"
    )
    .fetch_all(&mut *tx)
    .await?;

    let mut rotated_values = 0;
    for (id, encrypted_value) in &credential_rows {
        let replacement = cipher
            .reencrypt_if_previous(encrypted_value)
            .map_err(|source| CredentialRotationError::CredentialValue {
                relation: "credentials",
                id: *id,
                source,
            })?;
        if let Some(replacement) = replacement {
            sqlx::query!(
                "UPDATE credentials \
                 SET encrypted_value = $2, updated_at = now() \
                 WHERE id = $1",
                id,
                replacement
            )
            .execute(&mut *tx)
            .await?;
            rotated_values += 1;
        }
    }

    let mut provider_connection_values = 0;
    for (id, encrypted_value) in &provider_rows {
        let Some(encrypted_value) = encrypted_value else {
            continue;
        };
        provider_connection_values += 1;
        let replacement = cipher
            .reencrypt_if_previous(encrypted_value)
            .map_err(|source| CredentialRotationError::CredentialValue {
                relation: "provider_connection_secret_versions",
                id: *id,
                source,
            })?;
        if let Some(replacement) = replacement {
            sqlx::query!(
                "UPDATE provider_connection_secret_versions \
                 SET encrypted_value = $2 \
                 WHERE id = $1",
                id,
                replacement
            )
            .execute(&mut *tx)
            .await?;
            rotated_values += 1;
        }
    }

    tx.commit().await?;
    Ok(CredentialRotationSummary {
        credential_values: credential_rows.len(),
        provider_connection_values,
        rotated_values,
    })
}
