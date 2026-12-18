//! Canonical lab credential operations shared by HTTP and both agent surfaces.

use athena_core_control::LabAction;
use athena_core_control_service::{
    crypto::CredentialCipher,
    store::{credentials as creds, PgCoreControlStore},
};
use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;

use super::{credential_error, detail, dispatched_credential_error, require_cipher};
use crate::ApplicationError;

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ListQuery {
    credential_type: Option<String>,
    provider_type: Option<String>,
    #[serde(default)]
    active_only: bool,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct CreateSecretBody {
    name: String,
    value: String,
    description: Option<String>,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct CreateProviderBody {
    name: String,
    provider_type: String,
    value: Option<String>,
    #[serde(default)]
    config: serde_json::Map<String, Value>,
    description: Option<String>,
}

/// Omission preserves a field. Only description accepts null, which clears it.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct CredentialPatch {
    #[serde(default, deserialize_with = "present")]
    name: Option<String>,
    #[serde(default, deserialize_with = "present")]
    description: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    value: Option<String>,
    #[serde(default, deserialize_with = "present")]
    is_active: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    config: Option<serde_json::Map<String, Value>>,
}

fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[derive(serde::Deserialize)]
#[serde(tag = "credential_type", rename_all = "snake_case")]
pub(super) enum CreateCredential {
    Secret(CreateSecretBody),
    Provider(CreateProviderBody),
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(super) struct CredentialList {
    credentials: Vec<CredentialJson>,
    total: usize,
}

#[derive(serde::Serialize)]
pub(super) struct CredentialDeleted {
    credential_id: Uuid,
    deleted: bool,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(super) struct CredentialJson {
    id: Uuid,
    lab_id: Uuid,
    name: String,
    credential_type: &'static str,
    provider_type: Option<String>,
    is_active: bool,
    description: Option<String>,
    config: Option<Value>,
    last_accessed_at: Option<DateTime<Utc>>,
    created_by: Option<Uuid>,
    created_at: Option<DateTime<Utc>>,
    updated_at: Option<DateTime<Utc>>,
}

fn secret_json(row: creds::SecretCredentialRow) -> CredentialJson {
    CredentialJson {
        id: row.id,
        lab_id: row.lab_id,
        name: row.name,
        credential_type: "secret",
        provider_type: None,
        is_active: row.is_active,
        description: row.description,
        config: None,
        last_accessed_at: row.last_accessed_at,
        created_by: row.created_by,
        created_at: row.created_at,
        updated_at: row.updated_at,
    }
}

fn provider_json(row: creds::ProviderConnectionRow) -> CredentialJson {
    CredentialJson {
        id: row.id,
        lab_id: row.lab_id,
        name: row.name,
        credential_type: "provider",
        provider_type: Some(row.provider_type),
        is_active: row.is_active,
        description: row.description,
        config: row.config_json,
        last_accessed_at: None,
        created_by: row.created_by,
        created_at: row.created_at,
        updated_at: row.updated_at,
    }
}

pub(super) struct CredentialApplication<'a> {
    pub store: &'a PgCoreControlStore,
    pub cipher: Option<&'a CredentialCipher>,
}

impl CredentialApplication<'_> {
    pub async fn authorize(
        &self,
        lab_id: Uuid,
        user_id: Uuid,
        action: LabAction,
    ) -> Result<(), ApplicationError> {
        athena_core_control_service::store::lab_access::require_lab_access(
            self.store.pool(),
            self.store.authorization(),
            lab_id,
            user_id,
            action,
        )
        .await
        .map_err(credential_error)?;
        Ok(())
    }

    pub async fn list(
        &self,
        lab_id: Uuid,
        user_id: Uuid,
        query: ListQuery,
    ) -> Result<CredentialList, ApplicationError> {
        self.authorize(lab_id, user_id, LabAction::ViewCredentials)
            .await?;
        let kind = query.credential_type.as_deref();
        if !matches!(kind, None | Some("secret" | "provider"))
            || query.provider_type.as_deref().is_some_and(|provider| {
                kind != Some("provider") || !creds::SUPPORTED_PROVIDER_TYPES.contains(&provider)
            })
        {
            return Err(detail(
                StatusCode::UNPROCESSABLE_ENTITY,
                "Invalid credential filters",
            ));
        }
        let mut credentials = Vec::new();
        if kind.is_none() || kind == Some("secret") {
            credentials.extend(
                creds::list_secret_credentials(self.store.pool(), lab_id, query.active_only)
                    .await
                    .map_err(credential_error)?
                    .into_iter()
                    .map(secret_json),
            );
        }
        if kind.is_none() || kind == Some("provider") {
            credentials.extend(
                creds::list_provider_connections(
                    self.store.pool(),
                    lab_id,
                    query.provider_type.as_deref(),
                    query.active_only,
                )
                .await
                .map_err(credential_error)?
                .into_iter()
                .map(provider_json),
            );
        }
        Ok(CredentialList {
            total: credentials.len(),
            credentials,
        })
    }

    async fn find(
        &self,
        lab_id: Uuid,
        credential_id: Uuid,
    ) -> Result<creds::CredentialRow, ApplicationError> {
        creds::get_credential(self.store.pool(), lab_id, credential_id)
            .await
            .map_err(credential_error)?
            .ok_or_else(|| detail(StatusCode::NOT_FOUND, "Credential not found"))
    }

    pub async fn get(
        &self,
        lab_id: Uuid,
        user_id: Uuid,
        credential_id: Uuid,
    ) -> Result<CredentialJson, ApplicationError> {
        self.authorize(lab_id, user_id, LabAction::ViewCredentials)
            .await?;
        Ok(match self.find(lab_id, credential_id).await? {
            creds::CredentialRow::Secret(row) => secret_json(row),
            creds::CredentialRow::Provider(row) => provider_json(row),
        })
    }

    pub async fn create(
        &self,
        lab_id: Uuid,
        user_id: Uuid,
        command: CreateCredential,
    ) -> Result<CredentialJson, ApplicationError> {
        self.authorize(lab_id, user_id, LabAction::ManageCredentials)
            .await?;
        let cipher = require_cipher(self.cipher)?;
        match command {
            CreateCredential::Secret(body) => {
                if body.name.is_empty() || body.value.is_empty() {
                    return Err(detail(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "name and value are required",
                    ));
                }
                creds::create_secret_credential(
                    self.store.pool(),
                    self.store.authorization(),
                    cipher,
                    lab_id,
                    &body.name,
                    &body.value,
                    body.description.as_deref(),
                    user_id,
                )
                .await
                .map(secret_json)
                .map_err(dispatched_credential_error)
            }
            CreateCredential::Provider(body) => {
                if body.name.is_empty() {
                    return Err(detail(StatusCode::UNPROCESSABLE_ENTITY, "name is required"));
                }
                creds::create_provider_connection(
                    self.store.pool(),
                    self.store.authorization(),
                    cipher,
                    lab_id,
                    &body.name,
                    &body.provider_type,
                    body.value.as_deref(),
                    Some(Value::Object(body.config)),
                    body.description.as_deref(),
                    user_id,
                )
                .await
                .map(provider_json)
                .map_err(dispatched_credential_error)
            }
        }
    }

    pub async fn update(
        &self,
        lab_id: Uuid,
        user_id: Uuid,
        credential_id: Uuid,
        patch: CredentialPatch,
    ) -> Result<CredentialJson, ApplicationError> {
        self.authorize(lab_id, user_id, LabAction::ManageCredentials)
            .await?;
        if patch.name.is_none()
            && patch.description.is_none()
            && patch.value.is_none()
            && patch.is_active.is_none()
            && patch.config.is_none()
        {
            return Err(detail(
                StatusCode::UNPROCESSABLE_ENTITY,
                "At least one update field is required",
            ));
        }
        if patch.name.as_deref() == Some("") || patch.value.as_deref() == Some("") {
            return Err(detail(
                StatusCode::UNPROCESSABLE_ENTITY,
                "name and value must be non-empty when supplied",
            ));
        }
        let current = self.find(lab_id, credential_id).await?;
        let cipher = require_cipher(self.cipher)?;
        let description = patch.description.as_ref().map(|value| value.as_deref());
        let updated = match current {
            creds::CredentialRow::Secret(_) => {
                if patch.config.is_some() {
                    return Err(detail(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "config only applies to provider connections",
                    ));
                }
                creds::update_secret_credential(
                    self.store.pool(),
                    self.store.authorization(),
                    cipher,
                    lab_id,
                    credential_id,
                    patch.name.as_deref(),
                    description,
                    patch.value.as_deref(),
                    patch.is_active,
                    user_id,
                )
                .await
                .map(|row| row.map(secret_json))
            }
            creds::CredentialRow::Provider(_) => creds::update_provider_connection(
                self.store.pool(),
                self.store.authorization(),
                cipher,
                lab_id,
                credential_id,
                patch.name.as_deref(),
                description,
                patch.value.as_deref(),
                patch.is_active,
                patch.config.map(Value::Object),
                user_id,
            )
            .await
            .map(|row| row.map(provider_json)),
        }
        .map_err(dispatched_credential_error)?;
        updated.ok_or_else(|| detail(StatusCode::NOT_FOUND, "Credential not found"))
    }

    pub async fn delete(
        &self,
        lab_id: Uuid,
        user_id: Uuid,
        credential_id: Uuid,
    ) -> Result<CredentialDeleted, ApplicationError> {
        self.authorize(lab_id, user_id, LabAction::ManageCredentials)
            .await?;
        // Keep the existing provider-first identity precedence and store-owned
        // deletion, referential constraints, and transactional audit behavior.
        let deleted = if creds::delete_provider_connection(
            self.store.pool(),
            self.store.authorization(),
            lab_id,
            credential_id,
            user_id,
        )
        .await
        .map_err(dispatched_credential_error)?
        {
            true
        } else {
            creds::delete_secret_credential(
                self.store.pool(),
                self.store.authorization(),
                lab_id,
                credential_id,
                user_id,
            )
            .await
            .map_err(dispatched_credential_error)?
        };
        if !deleted {
            return Err(detail(StatusCode::NOT_FOUND, "Credential not found"));
        }
        Ok(CredentialDeleted {
            credential_id,
            deleted,
        })
    }
}

/// Malformed credential fields can contain supplied values. Keep decoder
/// diagnostics out of every public error channel.
pub(super) fn decode<T: serde::de::DeserializeOwned>(input: Value) -> Result<T, ApplicationError> {
    serde_json::from_value(input).map_err(|_| {
        detail(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Invalid credential fields: check required fields, types, and allowed properties",
        )
    })
}
