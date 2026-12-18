//! Exact inference-route resolution for Agent creation and model egress.
//!
//! Agents persist a `model_route_id`; they never persist a provider/model pair
//! or a moving default. This module resolves that durable identity to one
//! immutable, non-secret execution target and obtains its credential only for
//! the model sample that is about to leave the process.

use crate::config::validate_inference_auth_header_name;
use athena_core_control_service::crypto::CredentialCipher;
use reqwest::header::HeaderValue;
use sqlx::PgPool;
#[cfg(test)]
use std::collections::HashMap;
use uuid::Uuid;

use crate::edition::{EditionExtension, ModelAccessCheck};

fn model_access_denial(check: ModelAccessCheck) -> Result<Option<String>, sqlx::Error> {
    if check.indeterminate {
        Err(sqlx::Error::Protocol(check.reason))
    } else if check.allowed {
        Ok(None)
    } else {
        Ok(Some(check.reason))
    }
}

/// Credentials become HTTP header values in the runtime worker. Validate that
/// transport contract before a route is advertised as constructible.
pub(crate) fn validate_inference_credential_header_value(raw: &str) -> Result<(), String> {
    HeaderValue::from_bytes(raw.as_bytes())
        .map(|_| ())
        .map_err(|_| {
            "inference connection credential must be a valid HTTP header value".to_string()
        })
}

/// Validate the durable name used to look up an installation credential.
/// Keep this to the portable environment-variable identifier grammar so a
/// manifest or database row cannot name a value the deployment cannot
/// reliably address.
pub fn validate_inference_secret_env_var(raw: &str) -> Result<(), String> {
    let mut characters = raw.bytes();
    let valid_start = characters
        .next()
        .is_some_and(|byte| byte == b'_' || byte.is_ascii_alphabetic());
    if raw != raw.trim()
        || raw.len() > 255
        || !valid_start
        || !characters.all(|byte| byte == b'_' || byte.is_ascii_alphanumeric())
    {
        return Err(
            "inference connection secret_env_var must be a valid environment variable name"
                .to_string(),
        );
    }
    Ok(())
}

/// One route resolved at the model-sample boundary. Secrets are deliberately
/// absent from durable Agent and turn identity and live only in this value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedModelAccess {
    pub model_route_id: Uuid,
    pub model_id: Uuid,
    pub model_key: String,
    pub connection_id: Uuid,
    pub adapter: String,
    pub endpoint_url: String,
    pub auth_mode: String,
    pub auth_header_name: Option<String>,
    pub credential: Option<String>,
    pub connection_scope: String,
    pub context_window_tokens: i64,
    /// Effective route threshold, capped by the input budget for managed routes.
    pub auto_compact_input_tokens: i64,
}

/// The exact outcome of resolving one route for model egress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelAccessResolution {
    Ready(ResolvedModelAccess),
    PolicyDenied { message: String },
    RouteUnavailable,
}

/// One safe, non-secret explanation for why an otherwise catalog-visible
/// route is not configured for execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ModelRouteUnavailable {
    CredentialMissing,
    ConnectionInvalid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ModelRouteAvailability {
    Available,
    Unavailable(ModelRouteUnavailable),
}

/// The already-loaded, secret-bearing-at-rest route configuration needed to
/// evaluate readiness or resolve one model call. Catalog reads construct this input from their
/// batch projection so availability checks do not repeat route lookups.
#[derive(Debug, Clone)]
pub(crate) struct ModelRouteAccessInput {
    pub model_route_id: Uuid,
    pub model_id: Uuid,
    pub model_key: String,
    pub connection_id: Uuid,
    pub adapter: String,
    pub endpoint_url: String,
    pub auth_mode: String,
    pub auth_header_name: Option<String>,
    pub secret_source: String,
    pub secret_env_var: Option<String>,
    pub encrypted_credential: Option<String>,
    pub connection_scope: String,
    pub context_window_tokens: i64,
    pub auto_compact_input_tokens: i64,
}

/// One active route that can be pinned while constructing a new Agent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConstructibleSessionModel {
    pub model_route_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConstructibleSessionModelScan {
    Selected(ConstructibleSessionModel),
    NoActiveCandidates,
    NoConstructibleCandidates,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConstructibleSessionModelSelectorScan {
    Selected(ConstructibleSessionModel),
    NoMatchingRoute,
    RouteUnavailable,
}

/// Non-secret ordering facts used to project the exact route that omitted-
/// model Agent creation would select. Catalog consumers supply their canonical
/// readiness result rather than reinterpreting connection configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EffectiveDefaultRouteCandidate {
    pub model_route_id: Uuid,
    pub route_sort_order: i32,
    pub model_sort_order: i32,
    pub constructible: bool,
}

fn constructible_route_order_key(
    configured_default_route_id: Option<Uuid>,
    candidate: &EffectiveDefaultRouteCandidate,
) -> (bool, i32, i32, Uuid) {
    (
        Some(candidate.model_route_id) != configured_default_route_id,
        candidate.route_sort_order,
        candidate.model_sort_order,
        candidate.model_route_id,
    )
}

pub(crate) fn effective_default_route_id(
    configured_default_route_id: Option<Uuid>,
    candidates: impl IntoIterator<Item = EffectiveDefaultRouteCandidate>,
) -> Option<Uuid> {
    candidates
        .into_iter()
        .filter(|candidate| candidate.constructible)
        .min_by_key(|candidate| {
            constructible_route_order_key(configured_default_route_id, candidate)
        })
        .map(|candidate| candidate.model_route_id)
}

pub(crate) async fn configured_default_route_id(
    pool: &PgPool,
) -> Result<Option<Uuid>, sqlx::Error> {
    Ok(sqlx::query_scalar!(
        "SELECT default_model_route_id FROM inference_catalog_settings WHERE singleton = true"
    )
    .fetch_optional(pool)
    .await?
    .flatten())
}

type RouteRow = (
    Uuid,
    Uuid,
    String,
    Uuid,
    String,
    String,
    String,
    Option<String>,
    String,
    Option<String>,
    Option<String>,
    String,
    i64,
    i64,
    Option<String>,
    Option<i64>,
);

#[derive(Debug, sqlx::FromRow)]
struct ConstructibleRouteRow {
    model_route_id: Uuid,
    model_id: Uuid,
    model_key: String,
    connection_id: Uuid,
    adapter: String,
    endpoint_url: String,
    auth_mode: String,
    auth_header_name: Option<String>,
    secret_source: String,
    secret_env_var: Option<String>,
    encrypted_credential: Option<String>,
    connection_scope: String,
    context_window_tokens: i64,
    auto_compact_input_tokens: i64,
    route_sort_order: i32,
    model_sort_order: i32,
}

impl ConstructibleRouteRow {
    fn access_input(&self) -> ModelRouteAccessInput {
        ModelRouteAccessInput {
            model_route_id: self.model_route_id,
            model_id: self.model_id,
            model_key: self.model_key.clone(),
            connection_id: self.connection_id,
            adapter: self.adapter.clone(),
            endpoint_url: self.endpoint_url.clone(),
            auth_mode: self.auth_mode.clone(),
            auth_header_name: self.auth_header_name.clone(),
            secret_source: self.secret_source.clone(),
            secret_env_var: self.secret_env_var.clone(),
            encrypted_credential: self.encrypted_credential.clone(),
            connection_scope: self.connection_scope.clone(),
            context_window_tokens: self.context_window_tokens,
            auto_compact_input_tokens: self.auto_compact_input_tokens,
        }
    }

    fn ordering(&self, constructible: bool) -> EffectiveDefaultRouteCandidate {
        EffectiveDefaultRouteCandidate {
            model_route_id: self.model_route_id,
            route_sort_order: self.route_sort_order,
            model_sort_order: self.model_sort_order,
            constructible,
        }
    }
}

async fn route_for_scope(
    pool: &PgPool,
    team_id: Uuid,
    lab_id: Option<Uuid>,
    model_route_id: Uuid,
) -> Result<Option<RouteRow>, sqlx::Error> {
    athena_core_control_service::query_as_checked!(
        RouteRow,
        "SELECT route.id, model.id, model.model_key, connection.id, route.adapter, \
                connection.endpoint_url, connection.auth_mode, \
                connection.auth_header_name, connection.secret_source, \
                connection.secret_env_var, connection.encrypted_credential, \
                connection.scope, model.context_window_tokens, \
                model.auto_compact_input_tokens, quota.key, quota.tokens_per_minute \
         FROM model_routes route \
         JOIN models model ON model.id = route.model_id \
         JOIN inference_connections connection \
           ON connection.id = route.inference_connection_id \
         LEFT JOIN inference_quota_pools quota \
           ON quota.key = route.quota_pool_key AND quota.is_active \
         WHERE route.id = $1 \
           AND route.is_active AND model.is_active AND model.is_manifest_present \
           AND connection.is_active \
           AND (model.scope = 'installation' \
                OR (model.scope = 'team' AND model.team_id = $2) OR model.lab_id = $3) \
           AND (connection.scope = 'installation' \
                OR (connection.scope = 'team' AND connection.team_id = $2) OR connection.lab_id = $3)",
        model_route_id,
        team_id,
        lab_id,
    )
    .fetch_optional(pool)
    .await
}

async fn constructible_routes_for_team(
    pool: &PgPool,
    team_id: Uuid,
) -> Result<Vec<ConstructibleRouteRow>, sqlx::Error> {
    athena_core_control_service::query_as_checked!(
        ConstructibleRouteRow,
        r#"SELECT
             route.id AS model_route_id,
             model.id AS model_id,
             model.model_key,
             connection.id AS connection_id,
             route.adapter,
             connection.endpoint_url,
             connection.auth_mode,
             connection.auth_header_name,
             connection.secret_source,
             connection.secret_env_var,
             connection.encrypted_credential,
             connection.scope AS connection_scope,
             model.context_window_tokens,
             model.auto_compact_input_tokens,
             route.sort_order AS route_sort_order,
             model.sort_order AS model_sort_order
           FROM model_routes route
           JOIN models model ON model.id = route.model_id
           JOIN inference_connections connection
             ON connection.id = route.inference_connection_id
           WHERE route.is_active AND model.is_active AND model.is_manifest_present
             AND connection.is_active
             AND (model.scope = 'installation'
                  OR (model.scope = 'team' AND model.team_id = $1))
             AND (connection.scope = 'installation'
                  OR (connection.scope = 'team' AND connection.team_id = $1))"#,
        team_id,
    )
    .fetch_all(pool)
    .await
}

fn route_access_input(row: RouteRow) -> ModelRouteAccessInput {
    ModelRouteAccessInput {
        model_route_id: row.0,
        model_id: row.1,
        model_key: row.2,
        connection_id: row.3,
        adapter: row.4,
        endpoint_url: row.5,
        auth_mode: row.6,
        auth_header_name: row.7,
        secret_source: row.8,
        secret_env_var: row.9,
        encrypted_credential: row.10,
        connection_scope: row.11,
        context_window_tokens: row.12,
        auto_compact_input_tokens: row.13,
    }
}

fn resolve_credential(
    cipher: Option<&CredentialCipher>,
    inference: &crate::config::InferenceConfig,
    secret_source: &str,
    secret_env_var: Option<&str>,
    encrypted_credential: Option<&str>,
) -> Result<Option<String>, sqlx::Error> {
    match secret_source {
        "none" => Ok(None),
        "environment" => Ok(secret_env_var
            .and_then(|name| inference.secrets.get(name))
            .cloned()),
        "encrypted" => {
            let cipher = cipher.ok_or_else(|| {
                sqlx::Error::Protocol(
                    "credential encryption is not configured for an inference connection"
                        .to_string(),
                )
            })?;
            let encrypted = encrypted_credential.ok_or_else(|| {
                sqlx::Error::Protocol(
                    "encrypted inference connection has no credential".to_string(),
                )
            })?;
            cipher
                .decrypt(encrypted)
                .map(Some)
                .map_err(|error| sqlx::Error::Protocol(error.to_string()))
        }
        other => Err(sqlx::Error::Protocol(format!(
            "inference connection has unsupported secret source {other:?}"
        ))),
    }
}

fn resolved_access(
    input: ModelRouteAccessInput,
    credential: Option<String>,
) -> ResolvedModelAccess {
    ResolvedModelAccess {
        model_route_id: input.model_route_id,
        model_id: input.model_id,
        model_key: input.model_key,
        connection_id: input.connection_id,
        adapter: input.adapter,
        endpoint_url: input.endpoint_url,
        auth_mode: input.auth_mode,
        auth_header_name: input.auth_header_name,
        credential,
        connection_scope: input.connection_scope,
        context_window_tokens: input.context_window_tokens,
        auto_compact_input_tokens: input.auto_compact_input_tokens,
    }
}

/// Resolve the managed route's compaction policy without rewriting the shared
/// model. Both normal-turn checks and compaction requests use this threshold.
fn cap_managed_compaction(
    access: &mut ResolvedModelAccess,
    pool_key: Option<&str>,
    tokens_per_minute: Option<i64>,
) -> Result<(), sqlx::Error> {
    if access.connection_scope != "installation" {
        return Ok(());
    }
    let pool_key = pool_key.ok_or_else(|| {
        sqlx::Error::Protocol(format!(
            "installation inference route {} has no active quota pool",
            access.model_route_id
        ))
    })?;
    let input_budget = tokens_per_minute
        .filter(|limit| *limit > 0)
        .ok_or_else(|| {
            sqlx::Error::Protocol(format!(
                "inference quota pool {pool_key:?} requires positive TPM configuration"
            ))
        })?;
    let configured = access.auto_compact_input_tokens;
    let effective = configured.min(input_budget);
    if effective < configured {
        tracing::info!(
            event = "inference_compaction_threshold_capped",
            model_route_id = %access.model_route_id,
            model_key = %access.model_key,
            quota_pool = pool_key,
            configured_input_tokens = configured,
            effective_input_tokens = effective,
            input_budget_tokens = input_budget,
            "managed route compaction threshold capped by its input budget"
        );
        access.auto_compact_input_tokens = effective;
    }
    Ok(())
}

fn connection_shape_is_valid(input: &ModelRouteAccessInput) -> bool {
    let auth_shape_is_valid = match input.auth_mode.as_str() {
        "none" | "bearer" => input
            .auth_header_name
            .as_deref()
            .is_none_or(|value| value.trim().is_empty()),
        "api_key_header" => input
            .auth_header_name
            .as_deref()
            .is_some_and(|value| validate_inference_auth_header_name(value).is_ok()),
        _ => false,
    };
    auth_shape_is_valid
        && match input.secret_source.as_str() {
            "none" => input.auth_mode == "none",
            "environment" => {
                input.auth_mode != "none"
                    && input
                        .secret_env_var
                        .as_deref()
                        .is_some_and(|name| validate_inference_secret_env_var(name).is_ok())
            }
            "encrypted" => input.auth_mode != "none" && input.encrypted_credential.is_some(),
            _ => false,
        }
}

enum EvaluatedRouteConfiguration {
    Ready(ResolvedModelAccess),
    Unavailable(ModelRouteUnavailable),
}

/// Resolve only durable route configuration and its credential. Commercial
/// admission is deliberately absent: catalogs and Agent identity remain stable
/// while the runtime checks current policy immediately before model egress.
fn evaluate_route_configuration(
    cipher: Option<&CredentialCipher>,
    inference: &crate::config::InferenceConfig,
    input: ModelRouteAccessInput,
) -> Result<EvaluatedRouteConfiguration, sqlx::Error> {
    if inference.validate_endpoint(&input.endpoint_url).is_err()
        || !connection_shape_is_valid(&input)
    {
        return Ok(EvaluatedRouteConfiguration::Unavailable(
            ModelRouteUnavailable::ConnectionInvalid,
        ));
    }
    let credential = resolve_credential(
        cipher,
        inference,
        &input.secret_source,
        input.secret_env_var.as_deref(),
        input.encrypted_credential.as_deref(),
    )?;
    // Every authenticated worker request receives a concrete credential.
    if input.auth_mode != "none" && credential.is_none() {
        return Ok(EvaluatedRouteConfiguration::Unavailable(
            ModelRouteUnavailable::CredentialMissing,
        ));
    }
    if let Some(value) = credential.as_deref() {
        if value.trim().is_empty() {
            return Ok(EvaluatedRouteConfiguration::Unavailable(
                ModelRouteUnavailable::CredentialMissing,
            ));
        }
        if validate_inference_credential_header_value(value).is_err() {
            return Ok(EvaluatedRouteConfiguration::Unavailable(
                ModelRouteUnavailable::ConnectionInvalid,
            ));
        }
    }
    Ok(EvaluatedRouteConfiguration::Ready(resolved_access(
        input, credential,
    )))
}

/// Assess preloaded route configuration without returning its credential.
pub(crate) fn preloaded_model_route_availability(
    cipher: Option<&CredentialCipher>,
    inference: &crate::config::InferenceConfig,
    input: ModelRouteAccessInput,
) -> Result<ModelRouteAvailability, sqlx::Error> {
    Ok(
        match evaluate_route_configuration(cipher, inference, input)? {
            EvaluatedRouteConfiguration::Ready(_) => ModelRouteAvailability::Available,
            EvaluatedRouteConfiguration::Unavailable(reason) => {
                ModelRouteAvailability::Unavailable(reason)
            }
        },
    )
}

/// Check one active, team-effective route without applying runtime admission.
pub(crate) async fn model_route_is_constructible(
    pool: &PgPool,
    cipher: Option<&CredentialCipher>,
    inference: &crate::config::InferenceConfig,
    team_id: Uuid,
    lab_id: Option<Uuid>,
    model_route_id: Uuid,
) -> Result<bool, sqlx::Error> {
    let Some(row) = route_for_scope(pool, team_id, lab_id, model_route_id).await? else {
        return Ok(false);
    };
    Ok(matches!(
        preloaded_model_route_availability(cipher, inference, route_access_input(row))?,
        ModelRouteAvailability::Available
    ))
}

/// Resolve an exact route for one model sample. This is the runtime admission
/// boundary. Policy denials preserve their user-safe reason; route or
/// configuration failures remain distinct from commercial admission.
pub async fn resolve_model_access(
    pool: &PgPool,
    cipher: Option<&CredentialCipher>,
    inference: &crate::config::InferenceConfig,
    edition: &EditionExtension,
    team_id: Uuid,
    lab_id: Uuid,
    model_route_id: Uuid,
) -> Result<ModelAccessResolution, sqlx::Error> {
    if let Some(message) =
        model_access_denial(edition.limits.check_agent_access(pool, team_id).await)?
    {
        return Ok(ModelAccessResolution::PolicyDenied { message });
    }
    let Some(row) = route_for_scope(pool, team_id, Some(lab_id), model_route_id).await? else {
        return Ok(ModelAccessResolution::RouteUnavailable);
    };
    let quota_pool_key = row.14.clone();
    let quota_tokens_per_minute = row.15;
    let input = route_access_input(row);
    if input.connection_scope == "installation" {
        if let Some(message) = model_access_denial(
            edition
                .limits
                .check_installation_route_access(pool, team_id, input.model_route_id)
                .await,
        )? {
            return Ok(ModelAccessResolution::PolicyDenied { message });
        }
    }
    Ok(
        match evaluate_route_configuration(cipher, inference, input)? {
            EvaluatedRouteConfiguration::Ready(mut access) => {
                cap_managed_compaction(
                    &mut access,
                    quota_pool_key.as_deref(),
                    quota_tokens_per_minute,
                )?;
                ModelAccessResolution::Ready(access)
            }
            EvaluatedRouteConfiguration::Unavailable(_) => ModelAccessResolution::RouteUnavailable,
        },
    )
}

/// Re-check the commercial policy for an already-resolved route immediately
/// before one provider egress. Credentials remain pinned to the directive's
/// exact route snapshot, while mutable account and credit state is evaluated
/// for every model or compaction attempt.
pub(crate) async fn recheck_resolved_model_access_policy(
    pool: &PgPool,
    edition: &EditionExtension,
    team_id: Uuid,
    access: &ResolvedModelAccess,
) -> Result<Option<String>, sqlx::Error> {
    if let Some(message) =
        model_access_denial(edition.limits.check_agent_access(pool, team_id).await)?
    {
        return Ok(Some(message));
    }
    if access.connection_scope == "installation" {
        return model_access_denial(
            edition
                .limits
                .check_installation_route_access(pool, team_id, access.model_route_id)
                .await,
        );
    }
    Ok(None)
}

#[cfg(test)]
pub async fn resolve_test_model_access(
    pool: &PgPool,
    team_id: Uuid,
    model_route_id: Uuid,
    credential: &str,
) -> Result<ResolvedModelAccess, sqlx::Error> {
    let row = route_for_scope(pool, team_id, None, model_route_id)
        .await?
        .ok_or(sqlx::Error::RowNotFound)?;
    let quota_pool_key = row.14.clone();
    let quota_tokens_per_minute = row.15;
    let input = route_access_input(row);
    let credential = (input.auth_mode != "none").then(|| credential.to_string());
    let mut access = resolved_access(input, credential);
    cap_managed_compaction(
        &mut access,
        quota_pool_key.as_deref(),
        quota_tokens_per_minute,
    )?;
    Ok(access)
}

/// Select the lab-effective default once for a new Agent. The configured
/// installation default is tried first, followed by the deterministic route
/// ordering. Turn execution uses the route already pinned on the Agent.
pub async fn select_constructible_session_model(
    pool: &PgPool,
    cipher: Option<&CredentialCipher>,
    inference: &crate::config::InferenceConfig,
    team_id: Uuid,
) -> Result<ConstructibleSessionModelScan, sqlx::Error> {
    let mut candidates = constructible_routes_for_team(pool, team_id).await?;
    if candidates.is_empty() {
        return Ok(ConstructibleSessionModelScan::NoActiveCandidates);
    }
    let configured_default_route_id = configured_default_route_id(pool).await?;
    candidates.sort_by_key(|candidate| {
        constructible_route_order_key(configured_default_route_id, &candidate.ordering(false))
    });
    for candidate in candidates {
        if matches!(
            evaluate_route_configuration(cipher, inference, candidate.access_input())?,
            EvaluatedRouteConfiguration::Ready(_)
        ) {
            return Ok(ConstructibleSessionModelScan::Selected(
                ConstructibleSessionModel {
                    model_route_id: candidate.model_route_id,
                },
            ));
        }
    }
    Ok(ConstructibleSessionModelScan::NoConstructibleCandidates)
}

/// Resolve one authored model/connection selector to the single exact route
/// used by Agent creation and lazy wake admission. An omitted connection names
/// the installation-managed route; a present name selects a team connection.
pub async fn select_constructible_session_model_by_selector(
    pool: &PgPool,
    cipher: Option<&CredentialCipher>,
    inference: &crate::config::InferenceConfig,
    team_id: Uuid,
    model_key: &str,
    connection_name: Option<&str>,
) -> Result<ConstructibleSessionModelSelectorScan, sqlx::Error> {
    let route_ids = match connection_name {
        Some(connection_name) => {
            sqlx::query_scalar!(
                r#"SELECT route.id AS "route_id!"
               FROM model_routes route
               JOIN models model ON model.id = route.model_id
               JOIN inference_connections connection
                 ON connection.id = route.inference_connection_id
               WHERE model.model_key = $2
                 AND model.is_active = true
                 AND model.is_manifest_present = true
                 AND (model.scope = 'installation'
                      OR (model.scope = 'team' AND model.team_id = $1))
                 AND connection.scope = 'team'
                 AND connection.team_id = $1
                 AND lower(connection.name) = lower($3)
                 AND connection.is_active = true
                 AND route.is_active = true
               ORDER BY route.sort_order, route.id
               LIMIT 2"#,
                team_id,
                model_key,
                connection_name,
            )
            .fetch_all(pool)
            .await?
        }
        None => {
            sqlx::query_scalar!(
                r#"SELECT route.id AS "route_id!"
               FROM model_routes route
               JOIN models model ON model.id = route.model_id
               JOIN inference_connections connection
                 ON connection.id = route.inference_connection_id
               WHERE model.model_key = $1
                 AND model.scope = 'installation'
                 AND model.is_active = true
                 AND model.is_manifest_present = true
                 AND connection.scope = 'installation'
                 AND connection.is_active = true
                 AND route.is_active = true
               ORDER BY route.sort_order, route.id
               LIMIT 2"#,
                model_key,
            )
            .fetch_all(pool)
            .await?
        }
    };
    let [model_route_id] = route_ids.as_slice() else {
        if route_ids.is_empty() {
            return Ok(ConstructibleSessionModelSelectorScan::NoMatchingRoute);
        }
        return Err(sqlx::Error::Protocol(
            "model selector resolved to multiple active routes".to_string(),
        ));
    };
    if !model_route_is_constructible(pool, cipher, inference, team_id, None, *model_route_id)
        .await?
    {
        return Ok(ConstructibleSessionModelSelectorScan::RouteUnavailable);
    }
    Ok(ConstructibleSessionModelSelectorScan::Selected(
        ConstructibleSessionModel {
            model_route_id: *model_route_id,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn team_access_input() -> ModelRouteAccessInput {
        ModelRouteAccessInput {
            model_route_id: Uuid::new_v4(),
            model_id: Uuid::new_v4(),
            model_key: "test-model".to_string(),
            connection_id: Uuid::new_v4(),
            adapter: "openai_chat_completions".to_string(),
            endpoint_url: "https://inference.example.test/v1".to_string(),
            auth_mode: "api_key_header".to_string(),
            auth_header_name: Some("x-api-key".to_string()),
            secret_source: "environment".to_string(),
            secret_env_var: Some("MODEL_CREDENTIAL".to_string()),
            encrypted_credential: None,
            connection_scope: "team".to_string(),
            context_window_tokens: 100_000,
            auto_compact_input_tokens: 90_000,
        }
    }

    #[test]
    fn runtime_admission_preserves_indeterminate_failures() {
        assert!(model_access_denial(ModelAccessCheck {
            allowed: false,
            indeterminate: true,
            reason: "billing state unavailable".to_string(),
        })
        .is_err());
        assert_eq!(
            model_access_denial(ModelAccessCheck {
                allowed: false,
                indeterminate: false,
                reason: "billing policy denied access".to_string(),
            })
            .unwrap()
            .as_deref(),
            Some("billing policy denied access")
        );
        assert!(model_access_denial(ModelAccessCheck {
            allowed: true,
            indeterminate: false,
            reason: String::new(),
        })
        .unwrap()
        .is_none());
    }

    #[test]
    fn inference_secret_env_var_validator_requires_a_portable_identifier() {
        for name in [
            "MODEL_CREDENTIAL",
            "_MODEL_CREDENTIAL",
            "model_credential_2",
        ] {
            assert!(
                validate_inference_secret_env_var(name).is_ok(),
                "environment variable name should be accepted: {name:?}"
            );
        }
        for name in [
            "",
            " MODEL_CREDENTIAL",
            "MODEL CREDENTIAL",
            "2MODEL",
            "MODEL-KEY",
        ] {
            assert!(
                validate_inference_secret_env_var(name).is_err(),
                "environment variable name should be rejected: {name:?}"
            );
        }
        assert!(validate_inference_secret_env_var(&"A".repeat(256)).is_err());
    }

    #[test]
    fn effective_default_uses_omitted_agent_ordering_and_skips_unavailable_routes() {
        let configured = Uuid::parse_str("00000000-0000-0000-0000-000000000003").unwrap();
        let first = Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
        let second = Uuid::parse_str("00000000-0000-0000-0000-000000000002").unwrap();
        let candidate = |model_route_id, route_sort_order, model_sort_order, constructible| {
            EffectiveDefaultRouteCandidate {
                model_route_id,
                route_sort_order,
                model_sort_order,
                constructible,
            }
        };

        assert_eq!(
            effective_default_route_id(
                Some(configured),
                [
                    candidate(first, 0, 10, true),
                    candidate(second, 0, 5, true),
                    candidate(configured, 100, 100, true),
                ],
            ),
            Some(configured),
            "a constructible configured default wins regardless of sort order",
        );
        assert_eq!(
            effective_default_route_id(
                Some(configured),
                [
                    candidate(first, 0, 10, true),
                    candidate(second, 0, 5, true),
                    candidate(configured, 100, 100, false),
                ],
            ),
            Some(second),
            "route sort, model sort, and route id break fallback ties",
        );
        assert_eq!(
            effective_default_route_id(
                Some(configured),
                [
                    candidate(first, 0, 0, false),
                    candidate(configured, 0, 0, false),
                ],
            ),
            None,
        );
    }

    #[test]
    fn saved_http_route_is_unavailable_under_https_only_configuration() {
        let mut route = team_access_input();
        route.endpoint_url = "http://sampler.example.test/v1".into();
        assert!(matches!(
            evaluate_route_configuration(None, &crate::config::InferenceConfig::default(), route)
                .unwrap(),
            EvaluatedRouteConfiguration::Unavailable(ModelRouteUnavailable::ConnectionInvalid)
        ));
    }

    #[test]
    fn route_readiness_rejects_runtime_invalid_auth_material() {
        let valid_secrets =
            HashMap::from([("MODEL_CREDENTIAL".to_string(), "valid-secret".to_string())]).into();

        let mut invalid_header = team_access_input();
        invalid_header.auth_header_name = Some("not a header".to_string());
        assert!(matches!(
            evaluate_route_configuration(None, &valid_secrets, invalid_header)
                .expect("readiness evaluation"),
            EvaluatedRouteConfiguration::Unavailable(ModelRouteUnavailable::ConnectionInvalid)
        ));

        let mut invalid_secret_name = team_access_input();
        invalid_secret_name.secret_env_var = Some(" MODEL_CREDENTIAL".to_string());
        assert!(matches!(
            evaluate_route_configuration(None, &valid_secrets, invalid_secret_name)
                .expect("readiness evaluation"),
            EvaluatedRouteConfiguration::Unavailable(ModelRouteUnavailable::ConnectionInvalid)
        ));

        let invalid_secrets = HashMap::from([(
            "MODEL_CREDENTIAL".to_string(),
            "secret\r\nx-injected: true".to_string(),
        )])
        .into();
        assert!(matches!(
            evaluate_route_configuration(None, &invalid_secrets, team_access_input())
                .expect("readiness evaluation"),
            EvaluatedRouteConfiguration::Unavailable(ModelRouteUnavailable::ConnectionInvalid)
        ));

        assert!(matches!(
            evaluate_route_configuration(None, &valid_secrets, team_access_input())
                .expect("readiness evaluation"),
            EvaluatedRouteConfiguration::Ready(_)
        ));
    }
}
