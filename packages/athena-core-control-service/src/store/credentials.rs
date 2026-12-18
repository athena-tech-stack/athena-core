//! Durable lab credentials and provider connections.
//!
//! Each mutation owns its encrypted values and audit rows in one transaction.
//! `crate::crypto::CredentialCipher` is the sole credential encryption API.

use athena_core_control::LabAction;
use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::crypto::CredentialCipher;

use super::{authorization, StoreError};

async fn require_editor_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &authorization::AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
) -> Result<(), StoreError> {
    authorization::authorize_lab_action_tx(
        tx,
        authorization,
        lab_id,
        user_id,
        LabAction::ManageCredentials,
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct SecretCredentialRow {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub name: String,
    pub is_active: bool,
    pub description: Option<String>,
    pub last_accessed_at: Option<DateTime<Utc>>,
    pub created_by: Option<Uuid>,
    pub created_at: Option<DateTime<Utc>>,
    pub updated_at: Option<DateTime<Utc>>,
}

type SecretRowTuple = (
    Uuid,
    Uuid,
    String,
    bool,
    Option<String>,
    Option<DateTime<Utc>>,
    Option<Uuid>,
    Option<DateTime<Utc>>,
    Option<DateTime<Utc>>,
);

fn row_from_tuple(row: SecretRowTuple) -> SecretCredentialRow {
    let (
        id,
        lab_id,
        name,
        is_active,
        description,
        last_accessed_at,
        created_by,
        created_at,
        updated_at,
    ) = row;
    SecretCredentialRow {
        id,
        lab_id,
        name,
        is_active,
        description,
        last_accessed_at,
        created_by,
        created_at,
        updated_at,
    }
}

pub async fn list_secret_credentials(
    pool: &PgPool,
    lab_id: Uuid,
    active_only: bool,
) -> Result<Vec<SecretCredentialRow>, StoreError> {
    let rows = sqlx::query!(
        "SELECT id, lab_id, name, is_active, description, last_accessed_at, \
                created_by, created_at, updated_at \
         FROM credentials \
         WHERE lab_id = $1 AND ($2 = false OR is_active = true) \
         ORDER BY name",
        lab_id,
        active_only,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            row_from_tuple((
                row.id,
                row.lab_id,
                row.name,
                row.is_active,
                row.description,
                row.last_accessed_at,
                row.created_by,
                Some(row.created_at),
                Some(row.updated_at),
            ))
        })
        .collect())
}

/// Create a secret: encrypt, insert, audit — one transaction. A duplicate
/// name maps to `Conflict` (Python raised ValueError → 409).
pub async fn create_secret_credential(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    cipher: &CredentialCipher,
    lab_id: Uuid,
    name: &str,
    value: &str,
    description: Option<&str>,
    created_by: Uuid,
) -> Result<SecretCredentialRow, StoreError> {
    let encrypted = cipher.encrypt(value);
    let mut tx = pool.begin().await?;
    require_editor_tx(&mut tx, authorization, lab_id, created_by).await?;
    let inserted = sqlx::query!(
        "INSERT INTO credentials \
             (id, lab_id, name, is_active, description, encrypted_value, \
              created_by, created_at, updated_at) \
         VALUES ($1, $2, $3, true, $4, $5, $6, now(), now()) \
         RETURNING id, lab_id, name, is_active, description, last_accessed_at, \
                   created_by, created_at, updated_at",
        Uuid::new_v4(),
        lab_id,
        name,
        description,
        &encrypted,
        created_by,
    )
    .fetch_one(&mut *tx)
    .await;
    let row = match inserted {
        Ok(row) => row,
        Err(sqlx::Error::Database(db)) if db.is_unique_violation() => {
            return Err(StoreError::Conflict(format!(
                "Credential with name '{name}' already exists in this lab"
            )));
        }
        Err(err) => return Err(err.into()),
    };
    insert_audit(
        &mut tx,
        created_by,
        "credential.create",
        "credential",
        &row.id.to_string(),
        lab_id,
        Some(serde_json::json!({"type": "secret", "name": name})),
    )
    .await?;
    tx.commit().await?;
    Ok(row_from_tuple((
        row.id,
        row.lab_id,
        row.name,
        row.is_active,
        row.description,
        row.last_accessed_at,
        row.created_by,
        Some(row.created_at),
        Some(row.updated_at),
    )))
}

/// Delete a secret by id within the lab; audits the deletion. Returns false
/// if no row matched (the route 404s).
pub async fn delete_secret_credential(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    lab_id: Uuid,
    credential_id: Uuid,
    deleted_by: Uuid,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    require_editor_tx(&mut tx, authorization, lab_id, deleted_by).await?;
    let deleted = sqlx::query_scalar!(
        "DELETE FROM credentials WHERE id = $1 AND lab_id = $2 RETURNING name",
        credential_id,
        lab_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    if deleted.is_none() {
        return Ok(false);
    }
    // Delete audit rows intentionally carry no detail payload.
    insert_audit(
        &mut tx,
        deleted_by,
        "credential.delete",
        "credential",
        &credential_id.to_string(),
        lab_id,
        None,
    )
    .await?;
    tx.commit().await?;
    Ok(true)
}

/// Batch-resolve secrets by name for a lab, stamping `last_accessed_at` for
/// each active match. Unknown names map to null.
pub async fn resolve_secret_values(
    pool: &PgPool,
    cipher: &CredentialCipher,
    lab_id: Uuid,
    names: &[String],
) -> Result<Vec<(String, Option<String>)>, StoreError> {
    let mut tx = pool.begin().await?;
    let resolved = resolve_secret_values_tx(&mut tx, cipher, lab_id, names).await?;
    tx.commit().await?;
    Ok(resolved)
}

/// Resolve active lab secrets inside a caller-owned transaction. Plaintext is
/// returned only to the immediate runtime handoff; it is never persisted or
/// included in diagnostic output.
pub async fn resolve_secret_values_tx(
    tx: &mut Transaction<'_, Postgres>,
    cipher: &CredentialCipher,
    lab_id: Uuid,
    names: &[String],
) -> Result<Vec<(String, Option<String>)>, StoreError> {
    let mut resolved = Vec::with_capacity(names.len());
    for name in names {
        let row = sqlx::query!(
            "SELECT id, encrypted_value FROM credentials \
             WHERE lab_id = $1 AND name = $2 AND is_active = true",
            lab_id,
            name,
        )
        .fetch_optional(&mut **tx)
        .await?;
        match row {
            None => resolved.push((name.clone(), None)),
            Some(row) => {
                let value = cipher
                    .decrypt(&row.encrypted_value)
                    .map_err(|_| StoreError::CredentialDecryption)?;
                sqlx::query!(
                    "UPDATE credentials SET last_accessed_at = now() WHERE id = $1",
                    row.id,
                )
                .execute(&mut **tx)
                .await?;
                resolved.push((name.clone(), Some(value)));
            }
        }
    }
    Ok(resolved)
}

async fn insert_audit(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    user_id: Uuid,
    action: &str,
    resource_type: &str,
    resource_id: &str,
    lab_id: Uuid,
    details: Option<serde_json::Value>,
) -> Result<(), StoreError> {
    sqlx::query!(
        "INSERT INTO audit_logs \
             (id, user_id, action, resource_type, resource_id, lab_id, details, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, now())",
        Uuid::new_v4(),
        user_id,
        action,
        resource_type,
        resource_id,
        lab_id,
        details.map(|value| value.to_string()),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Provider connections (slice 2): connections + rotating secret versions.
// ---------------------------------------------------------------------------

pub const SUPPORTED_PROVIDER_TYPES: [&str; 3] = ["gcs", "s3", "shared_fs"];

fn provider_requires_secret(provider_type: &str) -> bool {
    matches!(provider_type, "gcs" | "s3")
}

/// Normalize a POSIX path prefix, rejecting relative paths.
fn normalize_path_prefix(prefix: &str) -> Result<String, StoreError> {
    let normalized = athena_core_control::posix_normpath(prefix.trim());
    if normalized.is_empty() || normalized == "." || !normalized.starts_with('/') {
        return Err(StoreError::Validation(
            "shared_fs allowed_prefixes must be absolute paths".to_string(),
        ));
    }
    Ok(normalized)
}

/// Validate provider configuration and normalize shared_fs allowed_prefixes.
/// Validation errors map to HTTP 409 at the route.
pub fn normalize_provider_config(
    provider_type: &str,
    config: Option<serde_json::Value>,
) -> Result<serde_json::Value, StoreError> {
    let provider_type = provider_type.trim();
    if !SUPPORTED_PROVIDER_TYPES.contains(&provider_type) {
        return Err(StoreError::Validation(format!(
            "Unsupported provider type '{provider_type}'. Supported values: gcs, s3, shared_fs"
        )));
    }
    let config = config.unwrap_or_else(|| serde_json::json!({}));
    let serde_json::Value::Object(mut object) = config else {
        return Err(StoreError::Validation(
            "Provider config must be a JSON object".to_string(),
        ));
    };
    if provider_type == "shared_fs" {
        let prefixes = object.get("allowed_prefixes").and_then(|v| v.as_array());
        let Some(prefixes) = prefixes.filter(|list| !list.is_empty()) else {
            return Err(StoreError::Validation(
                "shared_fs provider connections require config.allowed_prefixes".to_string(),
            ));
        };
        let normalized: Result<Vec<serde_json::Value>, StoreError> = prefixes
            .iter()
            .map(|prefix| {
                let text = match prefix {
                    serde_json::Value::String(text) => text.clone(),
                    other => other.to_string(),
                };
                normalize_path_prefix(&text).map(serde_json::Value::String)
            })
            .collect();
        object.insert(
            "allowed_prefixes".to_string(),
            serde_json::Value::Array(normalized?),
        );
    }
    Ok(serde_json::Value::Object(object))
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ProviderConnectionRow {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub name: String,
    pub provider_type: String,
    pub is_active: bool,
    pub description: Option<String>,
    pub config_json: Option<serde_json::Value>,
    pub created_by: Option<Uuid>,
    pub created_at: Option<DateTime<Utc>>,
    pub updated_at: Option<DateTime<Utc>>,
}

pub enum CredentialRow {
    Secret(SecretCredentialRow),
    Provider(ProviderConnectionRow),
}

/// Resolve one lab-scoped identity without loading the lab's entire inventory.
/// Provider connections retain the mutation API's shared-id precedence.
pub async fn get_credential(
    pool: &PgPool,
    lab_id: Uuid,
    credential_id: Uuid,
) -> Result<Option<CredentialRow>, StoreError> {
    if let Some(row) = sqlx::query_as!(
        ProviderDbRow,
        "SELECT id, lab_id, name, provider_type, is_active, description, \
                config_json, created_by, created_at, updated_at \
         FROM provider_connections WHERE id = $1 AND lab_id = $2",
        credential_id,
        lab_id,
    )
    .fetch_optional(pool)
    .await?
    {
        return Ok(Some(CredentialRow::Provider(provider_from_db(row))));
    }
    Ok(sqlx::query!(
        "SELECT id, lab_id, name, is_active, description, last_accessed_at, \
                created_by, created_at, updated_at \
         FROM credentials WHERE id = $1 AND lab_id = $2",
        credential_id,
        lab_id,
    )
    .fetch_optional(pool)
    .await?
    .map(|row| {
        CredentialRow::Secret(row_from_tuple((
            row.id,
            row.lab_id,
            row.name,
            row.is_active,
            row.description,
            row.last_accessed_at,
            row.created_by,
            Some(row.created_at),
            Some(row.updated_at),
        )))
    }))
}

struct ProviderDbRow {
    id: Uuid,
    lab_id: Uuid,
    name: String,
    provider_type: String,
    is_active: bool,
    description: Option<String>,
    config_json: Option<serde_json::Value>,
    created_by: Option<Uuid>,
    created_at: Option<DateTime<Utc>>,
    updated_at: Option<DateTime<Utc>>,
}

fn provider_from_db(row: ProviderDbRow) -> ProviderConnectionRow {
    ProviderConnectionRow {
        id: row.id,
        lab_id: row.lab_id,
        name: row.name,
        provider_type: row.provider_type,
        is_active: row.is_active,
        description: row.description,
        config_json: row.config_json,
        created_by: row.created_by,
        created_at: row.created_at,
        updated_at: row.updated_at,
    }
}

fn provider_from_tuple(
    row: (
        Uuid,
        Uuid,
        String,
        String,
        bool,
        Option<String>,
        Option<serde_json::Value>,
        Option<Uuid>,
        Option<DateTime<Utc>>,
        Option<DateTime<Utc>>,
    ),
) -> ProviderConnectionRow {
    provider_from_db(ProviderDbRow {
        id: row.0,
        lab_id: row.1,
        name: row.2,
        provider_type: row.3,
        is_active: row.4,
        description: row.5,
        config_json: row.6,
        created_by: row.7,
        created_at: row.8,
        updated_at: row.9,
    })
}

/// Create a provider connection with its initial active secret version —
/// dup-name check, type/payload validation, config normalization, and both
/// inserts plus the audit row in ONE transaction (Python flushed these on
/// one session).
pub async fn create_provider_connection(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    cipher: &CredentialCipher,
    lab_id: Uuid,
    name: &str,
    provider_type: &str,
    value: Option<&str>,
    config: Option<serde_json::Value>,
    description: Option<&str>,
    created_by: Uuid,
) -> Result<ProviderConnectionRow, StoreError> {
    let provider_type = provider_type.trim().to_string();
    if !SUPPORTED_PROVIDER_TYPES.contains(&provider_type.as_str()) {
        return Err(StoreError::Validation(format!(
            "Unsupported provider type '{provider_type}'. Supported values: gcs, s3, shared_fs"
        )));
    }
    if provider_requires_secret(&provider_type) && value.map(str::trim).unwrap_or("").is_empty() {
        return Err(StoreError::Validation(format!(
            "{provider_type} provider connections require a non-empty value"
        )));
    }
    let normalized_config = normalize_provider_config(&provider_type, config)?;

    let mut tx = pool.begin().await?;
    require_editor_tx(&mut tx, authorization, lab_id, created_by).await?;
    let connection_id = Uuid::new_v4();
    let inserted = sqlx::query!(
        "INSERT INTO provider_connections \
             (id, lab_id, name, provider_type, is_active, description, config_json, \
              created_by, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, true, $5, $6, $7, now(), now())",
        connection_id,
        lab_id,
        name,
        &provider_type,
        description,
        &normalized_config,
        created_by,
    )
    .execute(&mut *tx)
    .await;
    match inserted {
        Ok(_) => {}
        Err(sqlx::Error::Database(db)) if db.is_unique_violation() => {
            return Err(StoreError::Conflict(format!(
                "Provider connection '{name}' already exists in lab"
            )));
        }
        Err(error) => return Err(error.into()),
    }
    let version_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO provider_connection_secret_versions \
             (id, provider_connection_id, encrypted_value, is_active, created_by, created_at) \
         VALUES ($1, $2, $3, true, $4, now())",
        version_id,
        connection_id,
        value.map(|v| cipher.encrypt(v)),
        created_by,
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "UPDATE provider_connections SET active_secret_version_id = $2 WHERE id = $1",
        connection_id,
        version_id,
    )
    .execute(&mut *tx)
    .await?;
    insert_audit(
        &mut tx,
        created_by,
        "provider_connection.create",
        "provider_connection",
        &connection_id.to_string(),
        lab_id,
        Some(serde_json::json!({
            "type": "provider_connection",
            "provider_type": provider_type,
            "name": name,
        })),
    )
    .await?;
    let row = sqlx::query!(
        "SELECT id, lab_id, name, provider_type, is_active, description, \
                config_json, created_by, created_at, updated_at \
         FROM provider_connections WHERE id = $1",
        connection_id,
    )
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(provider_from_tuple((
        row.id,
        row.lab_id,
        row.name,
        row.provider_type,
        row.is_active,
        row.description,
        row.config_json,
        row.created_by,
        Some(row.created_at),
        Some(row.updated_at),
    )))
}

pub async fn list_provider_connections(
    pool: &PgPool,
    lab_id: Uuid,
    provider_type: Option<&str>,
    active_only: bool,
) -> Result<Vec<ProviderConnectionRow>, StoreError> {
    let rows = sqlx::query!(
        "SELECT id, lab_id, name, provider_type, is_active, description, \
                config_json, created_by, created_at, updated_at \
         FROM provider_connections \
         WHERE lab_id = $1 \
           AND ($2::text IS NULL OR provider_type = $2) \
           AND ($3 = false OR is_active = true) \
         ORDER BY name",
        lab_id,
        provider_type,
        active_only,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            provider_from_tuple((
                row.id,
                row.lab_id,
                row.name,
                row.provider_type,
                row.is_active,
                row.description,
                row.config_json,
                row.created_by,
                Some(row.created_at),
                Some(row.updated_at),
            ))
        })
        .collect())
}

/// Resolve the active secret payload for a lab-owned connection
/// (execution-time). Provider ids never authorize access across labs.
pub async fn resolve_lab_provider_active_payload(
    pool: &PgPool,
    cipher: &CredentialCipher,
    lab_id: Uuid,
    connection_id: Uuid,
) -> Result<Option<(ProviderConnectionRow, Option<String>)>, StoreError> {
    let row = sqlx::query_as!(
        ProviderDbRow,
        "SELECT id, lab_id, name, provider_type, is_active, description, \
                config_json, created_by, created_at, updated_at \
         FROM provider_connections \
         WHERE id = $1 AND lab_id = $2 AND is_active = true",
        connection_id,
        lab_id
    )
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let connection = provider_from_db(row);
    let encrypted = sqlx::query_scalar!(
        "SELECT v.encrypted_value FROM provider_connection_secret_versions v \
         JOIN provider_connections c ON c.active_secret_version_id = v.id \
         WHERE c.id = $1 AND c.lab_id = $2 AND v.is_active = true",
        connection_id,
        lab_id
    )
    .fetch_optional(pool)
    .await?;
    let payload = match encrypted.flatten() {
        Some(ciphertext) => Some(
            cipher
                .decrypt(&ciphertext)
                .map_err(|_| StoreError::CredentialDecryption)?,
        ),
        None => None,
    };
    Ok(Some((connection, payload)))
}

/// Patch a secret credential: rename (dup → Conflict), nullable description,
/// re-encrypt on new value, is_active. Returns None when the row is absent.
/// Description None preserves it; Some(None) clears it.
pub async fn update_secret_credential(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    cipher: &CredentialCipher,
    lab_id: Uuid,
    credential_id: Uuid,
    name: Option<&str>,
    description: Option<Option<&str>>,
    value: Option<&str>,
    is_active: Option<bool>,
    updated_by: Uuid,
) -> Result<Option<SecretCredentialRow>, StoreError> {
    let encrypted = value.map(|v| cipher.encrypt(v));
    let mut tx = pool.begin().await?;
    require_editor_tx(&mut tx, authorization, lab_id, updated_by).await?;
    let updated = sqlx::query!(
        "UPDATE credentials SET \
             name = COALESCE($3, name), \
             description = CASE WHEN $7 THEN $4 ELSE description END, \
             encrypted_value = COALESCE($5, encrypted_value), \
             is_active = COALESCE($6, is_active), \
             updated_at = now() \
         WHERE id = $1 AND lab_id = $2 \
         RETURNING id, lab_id, name, is_active, description, last_accessed_at, \
                   created_by, created_at, updated_at",
        credential_id,
        lab_id,
        name,
        description.flatten(),
        encrypted,
        is_active,
        description.is_some(),
    )
    .fetch_optional(&mut *tx)
    .await;
    match updated {
        Ok(Some(row)) => {
            insert_audit(
                &mut tx,
                updated_by,
                "credential.update",
                "credential",
                &credential_id.to_string(),
                lab_id,
                None,
            )
            .await?;
            tx.commit().await?;
            Ok(Some(row_from_tuple((
                row.id,
                row.lab_id,
                row.name,
                row.is_active,
                row.description,
                row.last_accessed_at,
                row.created_by,
                Some(row.created_at),
                Some(row.updated_at),
            ))))
        }
        Ok(None) => {
            tx.rollback().await?;
            Ok(None)
        }
        Err(sqlx::Error::Database(db)) if db.is_unique_violation() => {
            Err(StoreError::Conflict(format!(
                "Credential with name '{}' already exists in this lab",
                name.unwrap_or("")
            )))
        }
        Err(err) => Err(err.into()),
    }
}

/// Patch a provider connection; a new value ROTATES the secret version
/// (revoke the old active, insert + repoint) in one transaction.
/// Description None preserves it; Some(None) clears it.
pub async fn update_provider_connection(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    cipher: &CredentialCipher,
    lab_id: Uuid,
    connection_id: Uuid,
    name: Option<&str>,
    description: Option<Option<&str>>,
    value: Option<&str>,
    is_active: Option<bool>,
    config: Option<serde_json::Value>,
    updated_by: Uuid,
) -> Result<Option<ProviderConnectionRow>, StoreError> {
    let mut tx = pool.begin().await?;
    require_editor_tx(&mut tx, authorization, lab_id, updated_by).await?;
    let current = sqlx::query!(
        "SELECT provider_type, active_secret_version_id FROM provider_connections \
         WHERE id = $1 AND lab_id = $2 FOR UPDATE",
        connection_id,
        lab_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(current) = current else {
        return Ok(None);
    };
    let provider_type = current.provider_type;
    let active_version_id = current.active_secret_version_id;
    if let Some(value) = value {
        if provider_requires_secret(&provider_type) && value.trim().is_empty() {
            return Err(StoreError::Validation(format!(
                "{provider_type} provider connections require a non-empty value"
            )));
        }
    }
    let normalized_config = match config {
        Some(config) => Some(normalize_provider_config(&provider_type, Some(config))?),
        None => None,
    };
    let updated = sqlx::query!(
        "UPDATE provider_connections SET \
             name = COALESCE($3, name), \
             description = CASE WHEN $7 THEN $4 ELSE description END, \
             is_active = COALESCE($5, is_active), \
             config_json = COALESCE($6, config_json), \
             updated_at = now() \
         WHERE id = $1 AND lab_id = $2",
        connection_id,
        lab_id,
        name,
        description.flatten(),
        is_active,
        normalized_config,
        description.is_some(),
    )
    .execute(&mut *tx)
    .await;
    match updated {
        Ok(_) => {}
        Err(sqlx::Error::Database(db)) if db.is_unique_violation() => {
            return Err(StoreError::Conflict(format!(
                "Provider connection '{}' already exists in lab",
                name.unwrap_or("")
            )));
        }
        Err(error) => return Err(error.into()),
    }
    if let Some(value) = value {
        if let Some(previous) = active_version_id {
            sqlx::query!(
                "UPDATE provider_connection_secret_versions \
                 SET is_active = false, revoked_at = now() WHERE id = $1",
                previous,
            )
            .execute(&mut *tx)
            .await?;
        }
        let version_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO provider_connection_secret_versions \
                 (id, provider_connection_id, encrypted_value, is_active, created_by, created_at) \
             VALUES ($1, $2, $3, true, $4, now())",
            version_id,
            connection_id,
            cipher.encrypt(value),
            updated_by,
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query!(
            "UPDATE provider_connections SET active_secret_version_id = $2 WHERE id = $1",
            connection_id,
            version_id,
        )
        .execute(&mut *tx)
        .await?;
    }
    insert_audit(
        &mut tx,
        updated_by,
        "provider_connection.update",
        "provider_connection",
        &connection_id.to_string(),
        lab_id,
        None,
    )
    .await?;
    let row = sqlx::query!(
        "SELECT id, lab_id, name, provider_type, is_active, description, \
                config_json, created_by, created_at, updated_at \
         FROM provider_connections WHERE id = $1",
        connection_id,
    )
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(provider_from_tuple((
        row.id,
        row.lab_id,
        row.name,
        row.provider_type,
        row.is_active,
        row.description,
        row.config_json,
        row.created_by,
        Some(row.created_at),
        Some(row.updated_at),
    ))))
}

/// Delete a provider connection and commit its audit record in the same transaction.
pub async fn delete_provider_connection(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    lab_id: Uuid,
    connection_id: Uuid,
    deleted_by: Uuid,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    require_editor_tx(&mut tx, authorization, lab_id, deleted_by).await?;
    let deleted = sqlx::query!(
        "DELETE FROM provider_connections WHERE id = $1 AND lab_id = $2",
        connection_id,
        lab_id,
    )
    .execute(&mut *tx)
    .await?;
    if deleted.rows_affected() == 0 {
        return Ok(false);
    }
    insert_audit(
        &mut tx,
        deleted_by,
        "provider_connection.delete",
        "provider_connection",
        &connection_id.to_string(),
        lab_id,
        None,
    )
    .await?;
    tx.commit().await?;
    Ok(true)
}
