//! Installation inference catalog reconciliation.
//!
//! The deployment manifest owns installation models, connections, immutable
//! route mappings, ordering, and the default route. Reconciliation preserves
//! stable row IDs, seeds pricing only for new routes, preserves operator-owned
//! model availability and pricing, and retires executable routes and
//! connections removed from the manifest.

use rust_decimal::Decimal;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Transaction};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
};
use tracing::{info, warn};
use uuid::Uuid;

use crate::inference_auth::InferenceConnectionAuthMode;

#[cfg(test)]
const SAMPLE_MANIFEST: &str = include_str!("../config/inference-models.yaml");
const EMPTY_MANIFEST: &str =
    "version: 1\nconnections: []\nmodels: []\nquota_pools: []\nroutes: []\npricing: []\ndefault_route: null\n";
/// Shared advisory lock serializing startup catalog and edition billing reconciliation.
pub const RECONCILE_LOCK: &str = "athena:inference-catalog-reconcile:v1";

type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    connections: Vec<ConnectionManifest>,
    models: Vec<ModelManifest>,
    quota_pools: Vec<QuotaPoolManifest>,
    routes: Vec<RouteManifest>,
    pricing: Vec<PricingManifest>,
    default_route: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConnectionManifest {
    key: String,
    name: String,
    endpoint_url: String,
    auth_mode: InferenceConnectionAuthMode,
    auth_header_name: Option<String>,
    secret_env_var: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelManifest {
    key: String,
    name: String,
    label: String,
    description: Option<String>,
    context_window_tokens: i64,
    auto_compact_input_tokens: i64,
    sort_order: i32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RouteManifest {
    key: String,
    model: String,
    connection: String,
    quota_pool: String,
    adapter: String,
    #[serde(default, with = "serde_yaml::with::singleton_map_recursive")]
    thinking_options: Vec<athena_core_control::inference::ThinkingChoice>,
    sort_order: i32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct QuotaPoolManifest {
    key: String,
    // Null means operator confirmation is outstanding. Such a pool cannot
    // admit inference; absent limits never become an unlimited local default.
    requests_per_minute: Option<i64>,
    tokens_per_minute: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct PricingManifest {
    route: String,
    input_rate_per_m: Decimal,
    output_rate_per_m: Decimal,
    cache_read_rate_per_m: Decimal,
    cache_write_rate_per_m: Decimal,
}

fn read_manifest(
    inference: &crate::config::InferenceConfig,
    path: Option<&Path>,
) -> Result<(Manifest, String), BoxError> {
    let raw = match path {
        Some(path) => std::fs::read_to_string(path)?,
        None => EMPTY_MANIFEST.to_string(),
    };
    let manifest: Manifest = serde_yaml::from_str(&raw)?;
    validate_manifest(inference, &manifest)?;
    let digest = hex::encode(Sha256::digest(raw.as_bytes()));
    Ok((manifest, digest))
}

fn missing_bootstrap_credential_count(
    manifest: &Manifest,
    secrets: &HashMap<String, String>,
) -> usize {
    manifest
        .connections
        .iter()
        .filter(|connection| connection.auth_mode != InferenceConnectionAuthMode::None)
        .filter(|connection| {
            connection
                .secret_env_var
                .as_ref()
                .and_then(|name| secrets.get(name))
                .is_none_or(|credential| {
                    credential.trim().is_empty()
                        || crate::turn_driver::model_access::validate_inference_credential_header_value(
                            credential,
                        )
                        .is_err()
                })
        })
        .count()
}

/// Warn without exposing provider names, secret identifiers, or values. A
/// credentialless deployment may intentionally serve sync-only workflows, so
/// this remains advisory rather than a readiness failure.
pub fn warn_missing_bootstrap_credentials(
    path: Option<&Path>,
    inference: &crate::config::InferenceConfig,
) -> Result<(), BoxError> {
    let (manifest, _) = read_manifest(inference, path)?;
    let missing_connection_count =
        missing_bootstrap_credential_count(&manifest, &inference.secrets);
    if missing_connection_count > 0 {
        warn!(
            missing_connection_count,
            "authenticated bootstrap inference connections lack usable startup credentials; matching active model routes will be unavailable"
        );
    }
    Ok(())
}

fn unique<'a>(
    kind: &str,
    values: impl Iterator<Item = &'a str>,
) -> Result<HashSet<&'a str>, BoxError> {
    let mut seen = HashSet::new();
    for value in values {
        if value.trim().is_empty() {
            return Err(format!("inference bootstrap {kind} key must not be blank").into());
        }
        if !seen.insert(value) {
            return Err(format!("duplicate inference bootstrap {kind} key {value:?}").into());
        }
    }
    Ok(seen)
}

fn validate_manifest(
    inference: &crate::config::InferenceConfig,
    manifest: &Manifest,
) -> Result<(), BoxError> {
    if manifest.version != 1 {
        return Err(format!(
            "unsupported inference bootstrap version {}",
            manifest.version
        )
        .into());
    }
    let connection_keys = unique(
        "connection",
        manifest.connections.iter().map(|item| item.key.as_str()),
    )?;
    let model_keys = unique(
        "model",
        manifest.models.iter().map(|item| item.key.as_str()),
    )?;
    let route_keys = unique(
        "route",
        manifest.routes.iter().map(|item| item.key.as_str()),
    )?;
    let quota_pool_keys = unique(
        "quota pool",
        manifest.quota_pools.iter().map(|item| item.key.as_str()),
    )?;
    for pool in &manifest.quota_pools {
        match (pool.requests_per_minute, pool.tokens_per_minute) {
            (Some(rpm), Some(tpm)) if rpm > 0 && tpm > 0 => {}
            _ => {
                return Err(format!(
                    "quota pool {:?} must declare positive RPM and TPM together",
                    pool.key
                )
                .into())
            }
        }
    }
    for connection in &manifest.connections {
        inference
            .validate_endpoint(&connection.endpoint_url)
            .map_err(|error| {
                format!(
                    "connection {:?} endpoint_url is invalid: {error}",
                    connection.key
                )
            })?;
        let secret_env_var_is_valid = connection.secret_env_var.as_deref().is_some_and(|value| {
            crate::turn_driver::model_access::validate_inference_secret_env_var(value).is_ok()
        });
        match connection.auth_mode {
            InferenceConnectionAuthMode::None
                if connection.auth_header_name.is_none() && connection.secret_env_var.is_none() => {
            }
            InferenceConnectionAuthMode::Bearer
                if connection.auth_header_name.is_none() && secret_env_var_is_valid => {}
            InferenceConnectionAuthMode::ApiKeyHeader
                if connection.auth_header_name.as_deref().is_some_and(|value| {
                    crate::config::validate_inference_auth_header_name(value).is_ok()
                }) && secret_env_var_is_valid => {}
            _ => {
                return Err(format!(
                    "connection {:?} has an invalid auth/secret shape",
                    connection.key
                )
                .into())
            }
        }
    }
    for model in &manifest.models {
        athena_core_control::model_context_policy::validate_model_context_policy(
            model.context_window_tokens,
            model.auto_compact_input_tokens,
        )
        .map_err(|error| format!("model {:?}: {error}", model.key))?;
    }
    for route in &manifest.routes {
        if !quota_pool_keys.contains(route.quota_pool.as_str()) {
            return Err(format!("route {:?} references an unknown quota pool", route.key).into());
        }
        if !model_keys.contains(route.model.as_str())
            || !connection_keys.contains(route.connection.as_str())
        {
            return Err(format!(
                "route {:?} references an unknown model or connection",
                route.key
            )
            .into());
        }
        athena_core_control::inference::validate_thinking_options(
            &route.adapter,
            &route.thinking_options,
        )
        .map_err(|error| format!("route {:?}: {error}", route.key))?;
        if crate::runtime::inference_adapter_from_storage(&route.adapter).is_err() {
            return Err(format!(
                "route {:?} has unsupported adapter {:?}",
                route.key, route.adapter
            )
            .into());
        }
    }
    let mut routed_models = HashSet::new();
    for route in &manifest.routes {
        if !routed_models.insert(route.model.as_str()) {
            return Err(format!(
                "inference bootstrap model {:?} is exposed by multiple installation routes",
                route.model
            )
            .into());
        }
    }
    match (manifest.default_route.as_deref(), route_keys.is_empty()) {
        (None, true) => {}
        (Some(default), false) if route_keys.contains(default) => {}
        (None, false) => return Err("inference bootstrap default_route is required".into()),
        _ => return Err("inference bootstrap default_route is unknown".into()),
    }
    let mut pricing_keys = HashSet::new();
    for pricing in &manifest.pricing {
        if !route_keys.contains(pricing.route.as_str()) {
            return Err(format!("pricing references unknown route {:?}", pricing.route).into());
        }
        if !pricing_keys.insert(pricing.route.as_str()) {
            return Err(format!("duplicate pricing for route {:?}", pricing.route).into());
        }
        if [
            pricing.input_rate_per_m,
            pricing.output_rate_per_m,
            pricing.cache_read_rate_per_m,
            pricing.cache_write_rate_per_m,
        ]
        .iter()
        .any(|rate| {
            rate.is_sign_negative()
                || rate.scale() > 6
                || *rate > rust_decimal::Decimal::new(9_999_999_999, 6)
        }) {
            return Err(format!(
                "pricing for route {:?} does not fit NUMERIC(10,6) nonnegative rates",
                pricing.route
            )
            .into());
        }
    }
    for route in &manifest.routes {
        if !manifest
            .pricing
            .iter()
            .any(|pricing| pricing.route == route.key)
        {
            return Err(format!("installation route {:?} has no Athena pricing", route.key).into());
        }
    }
    Ok(())
}

/// Reconcile the durable installation catalog with the configured manifest.
///
/// Bootstrap keys preserve IDs for unchanged identities. A route key may not
/// be repointed to a different model, connection, adapter, or billing provider;
/// deployments must introduce a new key for a new executable identity.
pub async fn reconcile(
    inference: &crate::config::InferenceConfig,
    pool: &PgPool,
    manifest_path: Option<&Path>,
) -> Result<(), BoxError> {
    let (manifest, digest) = read_manifest(inference, manifest_path)?;
    let configured_route_keys: Vec<String> = manifest
        .routes
        .iter()
        .map(|route| route.key.clone())
        .collect();
    let mut tx = pool.begin().await?;
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        RECONCILE_LOCK
    )
    .execute(&mut *tx)
    .await?;

    let quota_pool_keys: Vec<_> = manifest
        .quota_pools
        .iter()
        .map(|item| item.key.clone())
        .collect();
    for quota_pool in &manifest.quota_pools {
        // Preserve scheduling position and recent request receipts on every
        // reconciliation, including rolling deployments and limit updates.
        sqlx::query!(
            "INSERT INTO inference_quota_pools (key, requests_per_minute, tokens_per_minute) \
             VALUES ($1,$2,$3) ON CONFLICT (key) DO UPDATE SET \
             requests_per_minute = EXCLUDED.requests_per_minute, \
             tokens_per_minute = EXCLUDED.tokens_per_minute, is_active = true",
            &quota_pool.key,
            quota_pool.requests_per_minute,
            quota_pool.tokens_per_minute,
        )
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query!(
        "UPDATE inference_quota_pools SET is_active = false WHERE NOT (key = ANY($1))",
        &quota_pool_keys
    )
    .execute(&mut *tx)
    .await?;

    let mut connection_ids = HashMap::new();
    for connection in manifest.connections {
        let id = installation_connection(&mut tx, &connection).await?;
        connection_ids.insert(connection.key, id);
    }
    let mut model_ids = HashMap::new();
    for model in manifest.models {
        let id = installation_model(&mut tx, &model).await?;
        model_ids.insert(model.key, id);
    }
    // Retire removed manifest routes before inserting their replacements. This
    // permits a new immutable route key for an existing model/connection pair
    // without violating the one-active-route-per-pair constraint.
    sqlx::query!(
        "UPDATE model_routes SET is_active = false, updated_at = now() \
         WHERE is_active AND bootstrap_key IS NOT NULL \
           AND NOT (bootstrap_key = ANY($1))",
        &configured_route_keys,
    )
    .execute(&mut *tx)
    .await?;
    let mut route_ids = HashMap::new();
    for route in manifest.routes {
        let model_id = *model_ids
            .get(&route.model)
            .ok_or("validated model reference disappeared")?;
        let connection_id = *connection_ids
            .get(&route.connection)
            .ok_or("validated connection reference disappeared")?;
        let id = installation_route(&mut tx, &route, model_id, connection_id).await?;
        route_ids.insert(route.key, id);
    }
    for pricing in manifest.pricing {
        let route_id = *route_ids
            .get(&pricing.route)
            .ok_or("validated route reference disappeared")?;
        seed_pricing(&mut tx, route_id, &pricing).await?;
    }
    let configured_model_ids: Vec<Uuid> = model_ids.values().copied().collect();
    let configured_connection_ids: Vec<Uuid> = connection_ids.values().copied().collect();
    let configured_route_ids: Vec<Uuid> = route_ids.values().copied().collect();

    // Preserve durable rows for transcript, wake, and usage history while
    // retiring installation identities that left the current manifest.
    // Team routes remain active when they target a configured installation
    // model through a team-owned connection.
    sqlx::query!(
        "UPDATE model_routes route SET is_active = false, updated_at = now() \
         WHERE route.is_active = true \
           AND NOT (route.id = ANY($1)) \
           AND ( \
             EXISTS ( \
               SELECT 1 FROM inference_connections connection \
               WHERE connection.id = route.inference_connection_id \
                 AND connection.scope = 'installation' \
             ) \
             OR EXISTS ( \
               SELECT 1 FROM models model \
               WHERE model.id = route.model_id \
                 AND model.scope = 'installation' \
                 AND NOT (model.id = ANY($2)) \
             ) \
           )",
        &configured_route_ids,
        &configured_model_ids,
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "UPDATE models SET is_manifest_present = false, updated_at = now() \
         WHERE scope = 'installation' AND is_manifest_present = true \
           AND NOT (id = ANY($1))",
        &configured_model_ids,
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query!(
        "UPDATE inference_connections SET is_active = false, updated_at = now() \
         WHERE scope = 'installation' AND is_active = true \
           AND NOT (id = ANY($1))",
        &configured_connection_ids,
    )
    .execute(&mut *tx)
    .await?;
    let default_route_id = manifest
        .default_route
        .as_ref()
        .map(|key| {
            route_ids
                .get(key)
                .copied()
                .ok_or("validated default route disappeared")
        })
        .transpose()?;
    sqlx::query!(
        "UPDATE inference_catalog_settings \
         SET default_model_route_id = $1, manifest_digest = $2, \
             reconciled_at = now(), updated_at = now() \
         WHERE singleton = true",
        default_route_id,
        digest,
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    info!(
        ?default_route_id,
        "reconciled inference catalog from deployment manifest"
    );
    Ok(())
}

async fn installation_connection(
    tx: &mut Transaction<'_, Postgres>,
    item: &ConnectionManifest,
) -> Result<Uuid, sqlx::Error> {
    if let Some(id) = sqlx::query_scalar!(
        "SELECT id FROM inference_connections \
         WHERE scope = 'installation' AND bootstrap_key = $1",
        &item.key,
    )
    .fetch_optional(&mut **tx)
    .await?
    {
        sqlx::query!(
            "UPDATE inference_connections \
             SET name = $2, endpoint_url = $3, auth_mode = $4, \
                 auth_header_name = $5, secret_source = $6, secret_env_var = $7, \
                 encrypted_credential = NULL, is_active = true, updated_at = now() \
             WHERE id = $1",
            id,
            item.name,
            item.endpoint_url,
            item.auth_mode.as_str(),
            item.auth_header_name,
            match item.auth_mode {
                InferenceConnectionAuthMode::None => "none",
                InferenceConnectionAuthMode::Bearer | InferenceConnectionAuthMode::ApiKeyHeader =>
                    "environment",
            },
            item.secret_env_var,
        )
        .execute(&mut **tx)
        .await?;
        return Ok(id);
    }
    let id = Uuid::new_v4();
    let secret_source = match item.auth_mode {
        InferenceConnectionAuthMode::None => "none",
        InferenceConnectionAuthMode::Bearer | InferenceConnectionAuthMode::ApiKeyHeader => {
            "environment"
        }
    };
    sqlx::query!(
        "INSERT INTO inference_connections \
         (id, scope, team_id, bootstrap_key, name, endpoint_url, auth_mode, \
          auth_header_name, secret_source, secret_env_var, is_active, created_at, updated_at) \
         VALUES ($1, 'installation', NULL, $2, $3, $4, $5, $6, $7, $8, true, now(), now())",
        id,
        item.key,
        item.name,
        item.endpoint_url,
        item.auth_mode.as_str(),
        item.auth_header_name,
        secret_source,
        item.secret_env_var,
    )
    .execute(&mut **tx)
    .await?;
    Ok(id)
}

async fn installation_model(
    tx: &mut Transaction<'_, Postgres>,
    item: &ModelManifest,
) -> Result<Uuid, sqlx::Error> {
    if let Some(id) = sqlx::query_scalar!(
        "SELECT id FROM models WHERE scope = 'installation' AND bootstrap_key = $1",
        item.key,
    )
    .fetch_optional(&mut **tx)
    .await?
    {
        sqlx::query!(
            "UPDATE models \
             SET model_key = $2, name = $3, label = $4, description = $5, \
                 context_window_tokens = $6, auto_compact_input_tokens = $7, \
                 provenance = 'bootstrap', is_manifest_present = true, \
                 sort_order = $8, updated_at = now() \
             WHERE id = $1",
            id,
            item.key,
            item.name,
            item.label,
            item.description,
            item.context_window_tokens,
            item.auto_compact_input_tokens,
            item.sort_order,
        )
        .execute(&mut **tx)
        .await?;
        return Ok(id);
    }
    let id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO models \
         (id, scope, team_id, bootstrap_key, model_key, name, label, description, \
          context_window_tokens, auto_compact_input_tokens, provenance, is_active, \
          is_manifest_present, \
          sort_order, created_at, updated_at) \
         VALUES ($1, 'installation', NULL, $2, $2, $3, $4, $5, $6, $7, \
                 'bootstrap', true, true, $8, now(), now())",
        id,
        item.key,
        item.name,
        item.label,
        item.description,
        item.context_window_tokens,
        item.auto_compact_input_tokens,
        item.sort_order,
    )
    .execute(&mut **tx)
    .await?;
    Ok(id)
}

async fn installation_route(
    tx: &mut Transaction<'_, Postgres>,
    item: &RouteManifest,
    model_id: Uuid,
    connection_id: Uuid,
) -> Result<Uuid, sqlx::Error> {
    let options = serde_json::to_value(&item.thinking_options)
        .map_err(|e| sqlx::Error::Protocol(e.to_string()))?;
    if let Some(existing) = athena_core_control_service::query_as_checked!(
        (Uuid, Uuid, Uuid, String),
        "SELECT id, model_id, inference_connection_id, adapter \
         FROM model_routes WHERE bootstrap_key = $1",
        &item.key,
    )
    .fetch_optional(&mut **tx)
    .await?
    {
        let configured = (model_id, connection_id, item.adapter.as_str());
        let durable = (existing.1, existing.2, existing.3.as_str());
        if durable != configured {
            return Err(sqlx::Error::Protocol(format!(
                "bootstrap route {:?} conflicts with its migrated immutable mapping",
                item.key
            )));
        }
        sqlx::query!(
            "UPDATE model_routes SET is_active = true, sort_order = $2, quota_pool_key = $3, thinking_options = $4, updated_at = now() \
             WHERE id = $1",
            existing.0,
            item.sort_order,
            item.quota_pool,
            options,
        )
        .execute(&mut **tx)
        .await?;
        return Ok(existing.0);
    }
    let id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO model_routes \
         (id, model_id, inference_connection_id, bootstrap_key, adapter, \
          is_active, sort_order, quota_pool_key, thinking_options, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, true, $6, $7, $8, now(), now())",
        id,
        model_id,
        connection_id,
        item.key,
        item.adapter,
        item.sort_order,
        item.quota_pool,
        options,
    )
    .execute(&mut **tx)
    .await?;
    Ok(id)
}

async fn seed_pricing(
    tx: &mut Transaction<'_, Postgres>,
    route_id: Uuid,
    item: &PricingManifest,
) -> Result<(), sqlx::Error> {
    sqlx::query!(
        "INSERT INTO model_route_pricing \
         (id, model_route_id, input_rate_per_m, output_rate_per_m, \
          cache_read_rate_per_m, cache_write_rate_per_m, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, now(), now()) \
         ON CONFLICT (model_route_id) DO NOTHING",
        Uuid::new_v4(),
        route_id,
        item.input_rate_per_m,
        item.output_rate_per_m,
        item.cache_read_rate_per_m,
        item.cache_write_rate_per_m,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn verify_catalog(pool: &PgPool) -> Result<(), BoxError> {
    let invalid_pricing: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM model_routes route \
         JOIN inference_connections connection ON connection.id = route.inference_connection_id \
         WHERE (route.is_active AND connection.scope = 'installation' \
                AND NOT EXISTS (SELECT 1 FROM model_route_pricing pricing \
                                WHERE pricing.model_route_id = route.id)) \
            OR (connection.scope = 'team' \
                AND EXISTS (SELECT 1 FROM model_route_pricing pricing \
                            WHERE pricing.model_route_id = route.id))"
    )
    .fetch_one(pool)
    .await?;
    if invalid_pricing > 0 {
        return Err(format!(
            "{invalid_pricing} model routes disagree with connection-owned pricing"
        )
        .into());
    }
    let default_valid: bool = sqlx::query_scalar!(
        "SELECT EXISTS( \
           SELECT 1 FROM inference_catalog_settings settings \
           WHERE settings.singleton AND settings.reconciled_at IS NOT NULL \
             AND (settings.default_model_route_id IS NULL OR EXISTS ( \
               SELECT 1 FROM model_routes route \
               WHERE route.id = settings.default_model_route_id \
             )) \
         ) AS \"exists!\""
    )
    .fetch_one(pool)
    .await?;
    if !default_valid {
        return Err(
            "inference catalog has not been reconciled or its default route is missing".into(),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_model_context_policy_uses_domain_invariants() {
        let mut manifest: Manifest = serde_yaml::from_str(SAMPLE_MANIFEST).unwrap();
        for (window, compact) in [(0, 1), (1, 0), (10, 10), (10, 11)] {
            manifest.models[0].context_window_tokens = window;
            manifest.models[0].auto_compact_input_tokens = compact;
            assert!(
                validate_manifest(&crate::config::InferenceConfig::default(), &manifest)
                    .unwrap_err()
                    .to_string()
                    .contains("context policy")
            );
        }
        manifest.models[0].context_window_tokens = 10;
        manifest.models[0].auto_compact_input_tokens = 9;
        validate_manifest(&crate::config::InferenceConfig::default(), &manifest).unwrap();
    }

    #[test]
    fn bundled_manifest_is_valid() {
        let manifest: Manifest = serde_yaml::from_str(SAMPLE_MANIFEST).unwrap();
        validate_manifest(&crate::config::InferenceConfig::default(), &manifest).unwrap();
    }

    #[test]
    fn bootstrap_requires_explicit_pool_mapping_and_valid_paired_limits() {
        let mut manifest: Manifest = serde_yaml::from_str(SAMPLE_MANIFEST).unwrap();
        manifest.routes[0].quota_pool = "unknown".into();
        assert!(
            validate_manifest(&crate::config::InferenceConfig::default(), &manifest)
                .unwrap_err()
                .to_string()
                .contains("unknown quota pool")
        );
        manifest.routes[0].quota_pool = manifest.quota_pools[0].key.clone();
        for pair in [
            (None, None),
            (Some(0), Some(1)),
            (Some(1), None),
            (None, Some(1)),
            (Some(1), Some(-1)),
        ] {
            manifest.quota_pools[0].requests_per_minute = pair.0;
            manifest.quota_pools[0].tokens_per_minute = pair.1;
            assert!(
                validate_manifest(&crate::config::InferenceConfig::default(), &manifest)
                    .unwrap_err()
                    .to_string()
                    .contains("positive RPM and TPM together")
            );
        }
    }

    #[test]
    fn bootstrap_allows_an_empty_managed_catalog() {
        let manifest: Manifest = serde_yaml::from_str(EMPTY_MANIFEST).unwrap();
        validate_manifest(&crate::config::InferenceConfig::default(), &manifest).unwrap();
    }

    #[test]
    fn bootstrap_credential_warning_counts_only_unusable_authenticated_connections() {
        let manifest: Manifest = serde_yaml::from_str(SAMPLE_MANIFEST).unwrap();
        assert_eq!(
            missing_bootstrap_credential_count(&manifest, &Default::default()),
            3
        );
        let mut configured = HashMap::from([
            (
                "ATHENA_INFERENCE_SECRET_ANTHROPIC".to_string(),
                "configured".to_string(),
            ),
            (
                "ATHENA_INFERENCE_SECRET_OPENAI".to_string(),
                "configured".to_string(),
            ),
            (
                "ATHENA_INFERENCE_SECRET_GOOGLE".to_string(),
                "configured".to_string(),
            ),
        ]);
        assert_eq!(
            missing_bootstrap_credential_count(&manifest, &configured),
            0
        );
        configured.insert(
            "ATHENA_INFERENCE_SECRET_ANTHROPIC".to_string(),
            "secret\r\nx-injected: true".to_string(),
        );
        assert_eq!(
            missing_bootstrap_credential_count(&manifest, &configured),
            1
        );
    }

    #[test]
    fn bootstrap_rejects_runtime_invalid_auth_header_names() {
        let mut manifest: Manifest = serde_yaml::from_str(SAMPLE_MANIFEST).unwrap();
        let connection = manifest
            .connections
            .iter_mut()
            .find(|connection| connection.auth_mode == InferenceConnectionAuthMode::ApiKeyHeader)
            .expect("header-auth connection");
        connection.auth_header_name = Some("not a header".to_string());

        let error = validate_manifest(&crate::config::InferenceConfig::default(), &manifest)
            .unwrap_err()
            .to_string();
        assert!(error.contains("invalid auth/secret shape"));
    }

    #[test]
    fn bootstrap_rejects_unaddressable_secret_environment_names() {
        let mut manifest: Manifest = serde_yaml::from_str(SAMPLE_MANIFEST).unwrap();
        manifest.connections[0].secret_env_var = Some(" ATHENA_INFERENCE_SECRET_TEST".to_string());

        let error = validate_manifest(&crate::config::InferenceConfig::default(), &manifest)
            .unwrap_err()
            .to_string();
        assert!(error.contains("invalid auth/secret shape"));
    }

    #[test]
    fn bootstrap_requires_one_price_each() {
        let manifest: Manifest = serde_yaml::from_str(SAMPLE_MANIFEST).unwrap();
        let route_key = manifest.routes[0].key.clone();

        let mut duplicate: Manifest = serde_yaml::from_str(SAMPLE_MANIFEST).unwrap();
        let pricing = duplicate
            .pricing
            .iter()
            .find(|pricing| pricing.route == route_key)
            .expect("pricing")
            .clone();
        duplicate.pricing.push(pricing);
        let error = validate_manifest(&crate::config::InferenceConfig::default(), &duplicate)
            .unwrap_err()
            .to_string();
        assert!(error.contains("duplicate pricing for route"));
    }

    #[test]
    fn bootstrap_rejects_commercial_route_fields() {
        let source = SAMPLE_MANIFEST.replacen(
            "    adapter:",
            "    billing_provider: anthropic\n    adapter:",
            1,
        );
        assert!(serde_yaml::from_str::<Manifest>(&source)
            .unwrap_err()
            .to_string()
            .contains("unknown field"));
    }

    #[test]
    fn bootstrap_requires_current_pricing_for_every_installation_route() {
        let mut manifest: Manifest = serde_yaml::from_str(SAMPLE_MANIFEST).unwrap();
        let route_key = manifest.routes[0].key.clone();
        manifest
            .pricing
            .retain(|pricing| pricing.route != route_key);

        let error = validate_manifest(&crate::config::InferenceConfig::default(), &manifest)
            .unwrap_err()
            .to_string();
        assert!(error.contains("has no Athena pricing"));
    }

    #[test]
    fn bootstrap_rejects_multiple_routes_for_one_model_selector() {
        let mut manifest: Manifest = serde_yaml::from_str(SAMPLE_MANIFEST).unwrap();
        manifest.routes[1].model = manifest.routes[0].model.clone();

        let error = validate_manifest(&crate::config::InferenceConfig::default(), &manifest)
            .unwrap_err()
            .to_string();
        assert!(error.contains("exposed by multiple installation routes"));
    }
}
