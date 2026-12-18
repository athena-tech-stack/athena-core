//! Deployment edition boundary. Shared Core owns neutral provider contracts
//! and consumes resolved values; each composition root supplies the policy
//! implementation without edition conditionals in shared code.

use std::{collections::HashMap, sync::Arc};

use athena_core_control_service::store::storage_usage::StorageAdmissionPolicy;
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

const UNLIMITED_LIMIT_VALUE: &str = "unlimited";

const CORE_MAX_TEAM_SEATS_ENV: &str = "ATHENA_CORE_MAX_TEAM_SEATS";
const CORE_MAX_CONCURRENT_RUNS_ENV: &str = "ATHENA_CORE_MAX_CONCURRENT_RUNS";
const CORE_MAX_CONCURRENT_ATTEMPTS_PER_RUN_ENV: &str =
    "ATHENA_CORE_MAX_CONCURRENT_ATTEMPTS_PER_RUN";
const CORE_MAX_ACTIVE_AGENT_TRANSCRIPTS_ENV: &str = "ATHENA_CORE_MAX_ACTIVE_AGENT_TRANSCRIPTS";
const CORE_MAX_LABS_PER_TEAM_ENV: &str = "ATHENA_CORE_MAX_LABS_PER_TEAM";
const CORE_WORKSPACE_LIMIT_PER_TEAM_ENV: &str = "ATHENA_CORE_WORKSPACE_LIMIT_PER_TEAM";
const CORE_LIVE_DAEMON_ENDPOINT_LIMIT_PER_TEAM_ENV: &str =
    "ATHENA_CORE_LIVE_DAEMON_ENDPOINT_LIMIT_PER_TEAM";
const CORE_LIVE_RUNNER_ENDPOINT_LIMIT_PER_TEAM_ENV: &str =
    "ATHENA_CORE_LIVE_RUNNER_ENDPOINT_LIMIT_PER_TEAM";
const CORE_STORAGE_QUOTA_BYTES_ENV: &str = "ATHENA_CORE_STORAGE_QUOTA_BYTES";

/// The complete Core-only deployment-limit environment contract. Hosted uses
/// this same list to reject Core policy inputs rather than interpreting them.
pub const CORE_DEPLOYMENT_LIMIT_ENV_NAMES: [&str; 9] = [
    CORE_MAX_TEAM_SEATS_ENV,
    CORE_MAX_CONCURRENT_RUNS_ENV,
    CORE_MAX_CONCURRENT_ATTEMPTS_PER_RUN_ENV,
    CORE_MAX_ACTIVE_AGENT_TRANSCRIPTS_ENV,
    CORE_MAX_LABS_PER_TEAM_ENV,
    CORE_WORKSPACE_LIMIT_PER_TEAM_ENV,
    CORE_LIVE_DAEMON_ENDPOINT_LIMIT_PER_TEAM_ENV,
    CORE_LIVE_RUNNER_ENDPOINT_LIMIT_PER_TEAM_ENV,
    CORE_STORAGE_QUOTA_BYTES_ENV,
];

/// Fully resolved, edition-neutral limits for one team. Shared consumers enforce
/// these values without knowing how an edition selected them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedTeamLimits {
    pub max_seats: Option<i64>,
    pub max_concurrent_runs: i64,
    pub max_concurrent_attempts_per_run: i64,
    pub max_active_agent_transcripts: i64,
    pub max_labs_per_team: i64,
    pub workspace_limit_per_team: Option<i64>,
    pub live_daemon_endpoint_limit_per_team: Option<i64>,
    pub live_runner_endpoint_limit_per_team: Option<i64>,
    pub storage_policy: StorageAdmissionPolicy,
}

impl ResolvedTeamLimits {
    pub fn core_defaults() -> Self {
        use crate::config::defaults::value;
        let seats: String = value(CORE_MAX_TEAM_SEATS_ENV);
        Self {
            max_seats: (seats != UNLIMITED_LIMIT_VALUE)
                .then(|| seats.parse().expect("embedded seat limit must be valid")),
            max_concurrent_runs: value(CORE_MAX_CONCURRENT_RUNS_ENV),
            max_concurrent_attempts_per_run: value(CORE_MAX_CONCURRENT_ATTEMPTS_PER_RUN_ENV),
            max_active_agent_transcripts: value(CORE_MAX_ACTIVE_AGENT_TRANSCRIPTS_ENV),
            max_labs_per_team: value(CORE_MAX_LABS_PER_TEAM_ENV),
            workspace_limit_per_team: Some(value(CORE_WORKSPACE_LIMIT_PER_TEAM_ENV)),
            live_daemon_endpoint_limit_per_team: Some(value(
                CORE_LIVE_DAEMON_ENDPOINT_LIMIT_PER_TEAM_ENV,
            )),
            live_runner_endpoint_limit_per_team: Some(value(
                CORE_LIVE_RUNNER_ENDPOINT_LIMIT_PER_TEAM_ENV,
            )),
            storage_policy: StorageAdmissionPolicy::hard_cap(value(CORE_STORAGE_QUOTA_BYTES_ENV))
                .expect("embedded Core storage limit must be valid"),
        }
    }
}

/// Parse the Core edition's deployment policy at its composition root.
/// Development may omit values and use the compiled defaults; production
/// requires every Core-only setting to be explicit.
pub fn parse_core_deployment_limits(
    get: &dyn Fn(&str) -> Option<String>,
    environment: crate::config::Environment,
) -> Result<ResolvedTeamLimits, crate::config::ConfigError> {
    let lookup = |name: &str| get(name).map(|raw| raw.trim().to_string());
    let requires_explicit_limits = environment != crate::config::Environment::Development;
    if requires_explicit_limits {
        let missing = CORE_DEPLOYMENT_LIMIT_ENV_NAMES
            .iter()
            .filter(|name| lookup(name).is_none())
            .copied()
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            return Err(crate::config::ConfigError::InvalidConfiguration(format!(
                "{} Core configuration requires explicit deployment limits; missing: {}",
                environment.as_str(),
                missing.join(", ")
            )));
        }
    }

    let positive = |name: &str| -> Result<Option<i64>, crate::config::ConfigError> {
        lookup(name)
            .map(|raw| {
                raw.parse::<i64>()
                    .ok()
                    .filter(|value| *value > 0)
                    .ok_or_else(|| {
                        crate::config::ConfigError::InvalidConfiguration(format!(
                            "{name} must be a positive integer"
                        ))
                    })
            })
            .transpose()
    };
    let mut limits = ResolvedTeamLimits::core_defaults();
    if let Some(raw) = lookup(CORE_MAX_TEAM_SEATS_ENV) {
        limits.max_seats = if raw == UNLIMITED_LIMIT_VALUE {
            None
        } else {
            Some(raw.parse::<i64>().ok().filter(|value| *value > 0).ok_or_else(
                || {
                    crate::config::ConfigError::InvalidConfiguration(format!(
                        "{CORE_MAX_TEAM_SEATS_ENV} must be '{UNLIMITED_LIMIT_VALUE}' or a positive integer"
                    ))
                },
            )?)
        };
    }
    if let Some(value) = positive(CORE_MAX_CONCURRENT_RUNS_ENV)? {
        limits.max_concurrent_runs = value;
    }
    if let Some(value) = positive(CORE_MAX_CONCURRENT_ATTEMPTS_PER_RUN_ENV)? {
        limits.max_concurrent_attempts_per_run = value;
    }
    if let Some(value) = positive(CORE_MAX_ACTIVE_AGENT_TRANSCRIPTS_ENV)? {
        limits.max_active_agent_transcripts = value;
    }
    if let Some(value) = positive(CORE_MAX_LABS_PER_TEAM_ENV)? {
        limits.max_labs_per_team = value;
    }
    if let Some(value) = positive(CORE_WORKSPACE_LIMIT_PER_TEAM_ENV)? {
        limits.workspace_limit_per_team = Some(value);
    }
    if let Some(value) = positive(CORE_LIVE_DAEMON_ENDPOINT_LIMIT_PER_TEAM_ENV)? {
        limits.live_daemon_endpoint_limit_per_team = Some(value);
    }
    if let Some(value) = positive(CORE_LIVE_RUNNER_ENDPOINT_LIMIT_PER_TEAM_ENV)? {
        limits.live_runner_endpoint_limit_per_team = Some(value);
    }
    if let Some(raw) = lookup(CORE_STORAGE_QUOTA_BYTES_ENV) {
        let storage_quota_bytes = raw
            .parse::<i64>()
            .ok()
            .filter(|value| *value >= 0)
            .ok_or_else(|| {
                crate::config::ConfigError::InvalidConfiguration(format!(
                    "{CORE_STORAGE_QUOTA_BYTES_ENV} must be a non-negative integer"
                ))
            })?;
        limits.storage_policy = StorageAdmissionPolicy::hard_cap(storage_quota_bytes)
            .map_err(|error| crate::config::ConfigError::InvalidConfiguration(error.to_string()))?;
    }
    Ok(limits)
}

/// One registration admission decision.
#[derive(Debug, Clone)]
pub struct RegistrationDecision {
    pub allowed: bool,
    pub reason: String,
}

/// One access decision from the model-access guard.
#[derive(Debug, Clone)]
pub struct ModelAccessCheck {
    pub allowed: bool,
    /// False means a definitive policy denial. True means the backing state
    /// could not be read and callers must fail/retry rather than cache denial.
    pub indeterminate: bool,
    /// User-safe explanation for a definitive denial; diagnostic context for
    /// an indeterminate check.
    pub reason: String,
}

/// The single current pricing snapshot for one managed model route. Editions
/// own the deployment multiplier, but the base rates and multiplier must come
/// from one database statement so a usage record cannot mix pricing versions.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct UsagePricing {
    pub input_rate_per_m: rust_decimal::Decimal,
    pub output_rate_per_m: rust_decimal::Decimal,
    pub cache_read_rate_per_m: rust_decimal::Decimal,
    pub cache_write_rate_per_m: rust_decimal::Decimal,
    pub multiplier: rust_decimal::Decimal,
}

#[tonic::async_trait]
pub trait DeploymentLimitsProvider: Send + Sync {
    /// Reconcile and validate edition-owned durable policy after the shared
    /// catalog is ready and before serving or launching background work.
    async fn prepare_startup_policy(&self, _pool: &PgPool) -> Result<(), String> {
        Ok(())
    }

    /// Fully resolved limits for contexts that do not yet have a team. Core
    /// uses its startup configuration; Hosted returns its free-team defaults.
    async fn default_team_limits(
        &self,
        _pool: &PgPool,
    ) -> Result<ResolvedTeamLimits, athena_core_control_service::store::StoreError>;

    /// Fully resolved limits for one team. Core deliberately applies the same
    /// deployment configuration to every team. Editions with durable policy
    /// override this method and keep that policy entirely behind this boundary.
    async fn team_limits(
        &self,
        pool: &PgPool,
        _team_id: Uuid,
    ) -> Result<ResolvedTeamLimits, athena_core_control_service::store::StoreError> {
        self.default_team_limits(pool).await
    }

    /// Resolve one route's complete current pricing snapshot. Core has no
    /// markup; hosted overrides this with the rate-linked durable multiplier.
    async fn usage_pricing(
        &self,
        pool: &PgPool,
        model_route_id: Uuid,
    ) -> Result<Option<UsagePricing>, String> {
        athena_core_control_service::query_as_checked!(
            (
                rust_decimal::Decimal,
                rust_decimal::Decimal,
                rust_decimal::Decimal,
                rust_decimal::Decimal
            ),
            "SELECT input_rate_per_m, output_rate_per_m, cache_read_rate_per_m, \
                    cache_write_rate_per_m FROM model_route_pricing \
             WHERE model_route_id = $1",
            model_route_id
        )
        .fetch_optional(pool)
        .await
        .map(|pricing| {
            pricing.map(
                |(
                    input_rate_per_m,
                    output_rate_per_m,
                    cache_read_rate_per_m,
                    cache_write_rate_per_m,
                )| {
                    UsagePricing {
                        input_rate_per_m,
                        output_rate_per_m,
                        cache_read_rate_per_m,
                        cache_write_rate_per_m,
                        multiplier: rust_decimal::Decimal::ONE,
                    }
                },
            )
        })
        .map_err(|error| error.to_string())
    }

    /// Consume deployment-managed platform budget for a metered cost.
    /// Core has no credit ledger: the consumption is a no-op and the
    /// source resolution stays as reported.
    async fn consume_platform_budget(
        &self,
        _pool: &PgPool,
        _charge: &crate::accounting::UsageCharge,
    ) -> Result<(), String> {
        Ok(())
    }

    /// Whether uninvited public self-registration is currently open. Core
    /// always allows self-registration; hosted reads the live platform setting.
    async fn is_registration_open(
        &self,
        _pool: &PgPool,
    ) -> Result<bool, athena_core_control_service::store::StoreError> {
        Ok(true)
    }

    /// Registration admission on the caller's held database connection. Core
    /// accepts every well-formed registration; hosted owns invite and waitlist
    /// policy through its provider override. Callers choose the transaction
    /// boundary, so policy checks never perform a nested pool checkout.
    async fn check_registration(
        &self,
        _connection: &mut PgConnection,
        _email: &str,
    ) -> Result<RegistrationDecision, athena_core_control_service::store::StoreError> {
        Ok(RegistrationDecision {
            allowed: true,
            reason: String::new(),
        })
    }

    /// Guardrails common to external and managed model access. The core default
    /// enforces the configured seat cap, counting members and live invites.
    async fn check_agent_access(&self, pool: &PgPool, team_id: Uuid) -> ModelAccessCheck {
        let limits = match self.team_limits(pool, team_id).await {
            Ok(limits) => limits,
            Err(error) => {
                return ModelAccessCheck {
                    allowed: false,
                    indeterminate: true,
                    reason: format!("Team limits unavailable: {error}"),
                };
            }
        };
        if let Some(max_seats) = limits.max_seats {
            let occupied = sqlx::query_scalar!(
                "SELECT ((SELECT count(*) FROM team_members WHERE team_id = $1) + \
                        (SELECT count(*) FROM team_invites \
                         WHERE team_id = $1 AND status = 'pending' AND expires_at > now())) AS \"value!\"",
                team_id
            )
            .fetch_one(pool)
            .await;
            let Ok(occupied) = occupied else {
                return ModelAccessCheck {
                    allowed: false,
                    indeterminate: true,
                    reason: "Team seat state unavailable.".to_string(),
                };
            };
            if occupied > max_seats {
                return ModelAccessCheck {
                    allowed: false,
                    indeterminate: false,
                    reason: format!(
                        "Team exceeds the deployment seat limit ({max_seats}). Remove members or pending invites to restore agent access."
                    ),
                };
            }
        }
        ModelAccessCheck {
            allowed: true,
            indeterminate: false,
            reason: String::new(),
        }
    }

    /// Deployment billing admission for one exact installation route. The
    /// caller applies `check_agent_access` first; team routes never call
    /// this hook because their bill is outside Athena.
    async fn check_installation_route_access(
        &self,
        _pool: &PgPool,
        _team_id: Uuid,
        _model_route_id: Uuid,
    ) -> ModelAccessCheck {
        ModelAccessCheck {
            allowed: true,
            indeterminate: false,
            reason: String::new(),
        }
    }
}

/// Deployment-owned lifecycle work attached to core team mutations. Core owns
/// the team transaction; an edition may add rows to that same transaction and
/// may reconcile external seat state only after the core commit is durable.
#[tonic::async_trait]
pub trait DeploymentTeamHooks: Send + Sync {
    async fn initialize_team(
        &self,
        _connection: &mut PgConnection,
        _team_id: Uuid,
    ) -> Result<(), String> {
        Ok(())
    }

    async fn initialize_team_entitlements(
        &self,
        _connection: &mut PgConnection,
        _team_id: Uuid,
    ) -> Result<(), String> {
        Ok(())
    }

    async fn reconcile_team_entitlements(
        &self,
        _pool: &PgPool,
        _team_id: Uuid,
    ) -> Result<bool, String> {
        Ok(false)
    }
}

pub struct CoreDeploymentTeamHooks;

#[tonic::async_trait]
impl DeploymentTeamHooks for CoreDeploymentTeamHooks {}

/// Core edition: one deployment-configured limit set for every team.
pub struct CoreDeploymentLimits {
    limits: ResolvedTeamLimits,
}

#[tonic::async_trait]
impl DeploymentLimitsProvider for CoreDeploymentLimits {
    async fn default_team_limits(
        &self,
        _pool: &PgPool,
    ) -> Result<ResolvedTeamLimits, athena_core_control_service::store::StoreError> {
        Ok(self.limits)
    }
}

/// The composition-root bundle threaded through router state. Editions
/// construct this once at their binary entry point.
#[derive(Clone)]
pub struct EditionExtension {
    pub team_creation_enabled: bool,
    pub limits: Arc<dyn DeploymentLimitsProvider>,
    pub team_access: Arc<dyn athena_core_control_service::store::authorization::TeamAccessPolicy>,
    pub team_hooks: Arc<dyn DeploymentTeamHooks>,
    /// Extra routes the edition mounts beside Core's routes. Core mounts none.
    pub extra_routes: Option<axum::Router>,
    /// Edition-owned clocks started by the shared runner only after every
    /// startup gate succeeds. Returning handles lets the runner stop them
    /// before it closes the shared database pool.
    pub start_runtime_tasks: Option<
        Arc<
            dyn Fn(PgPool, tokio_util::sync::CancellationToken) -> Vec<tokio::task::JoinHandle<()>>
                + Send
                + Sync,
        >,
    >,
}

#[derive(Debug, Clone, Copy)]
pub struct CoreEditionConfig {
    pub team_creation_enabled: bool,
    pub limits: ResolvedTeamLimits,
}

impl Default for CoreEditionConfig {
    fn default() -> Self {
        Self {
            team_creation_enabled: crate::config::defaults::value("ATHENA_TEAM_CREATION_ENABLED"),
            limits: ResolvedTeamLimits::core_defaults(),
        }
    }
}

impl CoreEditionConfig {
    pub fn from_values(
        values: &HashMap<String, String>,
        environment: crate::config::Environment,
    ) -> Result<Self, crate::config::ConfigError> {
        Ok(Self {
            team_creation_enabled: values
                .get("ATHENA_TEAM_CREATION_ENABLED")
                .map(|value| crate::config::parse_bool("ATHENA_TEAM_CREATION_ENABLED", value))
                .transpose()?
                .unwrap_or_else(|| crate::config::defaults::value("ATHENA_TEAM_CREATION_ENABLED")),
            limits: parse_core_deployment_limits(&|name| values.get(name).cloned(), environment)?,
        })
    }
}

pub fn core_edition() -> EditionExtension {
    core_edition_with_config(CoreEditionConfig::default())
}

pub fn core_edition_with_config(config: CoreEditionConfig) -> EditionExtension {
    EditionExtension {
        team_creation_enabled: config.team_creation_enabled,
        limits: Arc::new(CoreDeploymentLimits {
            limits: config.limits,
        }),
        team_access: Arc::new(
            athena_core_control_service::store::authorization::UnrestrictedTeamAccess,
        ),
        team_hooks: Arc::new(CoreDeploymentTeamHooks),
        extra_routes: None,
        start_runtime_tasks: None,
    }
}

/// Run-creation limits resolved once at admission and persisted with the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunCreationLimits {
    pub max_concurrent_runs: i64,
    pub storage_policy: StorageAdmissionPolicy,
}

pub fn run_creation_limits(
    limits: ResolvedTeamLimits,
) -> Result<RunCreationLimits, athena_core_control_service::store::StoreError> {
    if limits.max_concurrent_runs <= 0 {
        return Err(athena_core_control_service::store::StoreError::Internal(
            "Run limits must be positive".to_string(),
        ));
    }
    Ok(RunCreationLimits {
        max_concurrent_runs: limits.max_concurrent_runs,
        storage_policy: limits.storage_policy,
    })
}

pub async fn resolve_run_creation_limits(
    pool: &PgPool,
    edition: &EditionExtension,
    team_id: Option<Uuid>,
) -> Result<RunCreationLimits, athena_core_control_service::store::StoreError> {
    let limits = match team_id {
        Some(team_id) => edition.limits.team_limits(pool, team_id).await?,
        None => edition.limits.default_team_limits(pool).await?,
    };
    run_creation_limits(limits)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn complete_core_limit_values(
        max_team_seats: &str,
    ) -> std::collections::HashMap<String, String> {
        std::collections::HashMap::from([
            (
                CORE_MAX_TEAM_SEATS_ENV.to_string(),
                max_team_seats.to_string(),
            ),
            (CORE_MAX_CONCURRENT_RUNS_ENV.to_string(), "11".to_string()),
            (
                CORE_MAX_CONCURRENT_ATTEMPTS_PER_RUN_ENV.to_string(),
                "12345".to_string(),
            ),
            (
                CORE_MAX_ACTIVE_AGENT_TRANSCRIPTS_ENV.to_string(),
                "12".to_string(),
            ),
            (CORE_MAX_LABS_PER_TEAM_ENV.to_string(), "13".to_string()),
            (
                CORE_WORKSPACE_LIMIT_PER_TEAM_ENV.to_string(),
                "14".to_string(),
            ),
            (
                CORE_LIVE_DAEMON_ENDPOINT_LIMIT_PER_TEAM_ENV.to_string(),
                "15".to_string(),
            ),
            (
                CORE_LIVE_RUNNER_ENDPOINT_LIMIT_PER_TEAM_ENV.to_string(),
                "16".to_string(),
            ),
            (CORE_STORAGE_QUOTA_BYTES_ENV.to_string(), "0".to_string()),
        ])
    }

    #[test]
    fn core_team_creation_policy_defaults_and_explicit_values_reach_composition() {
        assert!(core_edition().team_creation_enabled);
        for environment in [
            crate::config::Environment::Development,
            crate::config::Environment::Production,
        ] {
            let mut values = complete_core_limit_values("unlimited");
            let config = CoreEditionConfig::from_values(&values, environment).unwrap();
            assert!(core_edition_with_config(config).team_creation_enabled);
            for enabled in [false, true] {
                values.insert(
                    "ATHENA_TEAM_CREATION_ENABLED".to_string(),
                    enabled.to_string(),
                );
                let config = CoreEditionConfig::from_values(&values, environment).unwrap();
                assert_eq!(
                    core_edition_with_config(config).team_creation_enabled,
                    enabled
                );
            }
            for invalid in ["", "sometimes"] {
                values.insert(
                    "ATHENA_TEAM_CREATION_ENABLED".to_string(),
                    invalid.to_string(),
                );
                assert!(CoreEditionConfig::from_values(&values, environment).is_err());
            }
        }
    }

    #[test]
    fn development_core_limits_use_compiled_defaults() {
        let parsed =
            parse_core_deployment_limits(&|_| None, crate::config::Environment::Development)
                .unwrap();
        assert_eq!(parsed, ResolvedTeamLimits::core_defaults());
    }

    #[test]
    fn production_core_limits_report_every_missing_setting() {
        let environment = crate::config::Environment::Production;
        let error = parse_core_deployment_limits(&|_| None, environment)
            .expect_err("production requires explicit Core limits")
            .to_string();
        assert!(
            error.contains(environment.as_str()),
            "missing environment in: {error}"
        );
        for name in CORE_DEPLOYMENT_LIMIT_ENV_NAMES {
            assert!(error.contains(name), "missing {name} in: {error}");
        }
    }

    #[test]
    fn explicit_core_limits_accept_unlimited_seats_and_zero_storage() {
        let values = complete_core_limit_values(UNLIMITED_LIMIT_VALUE);
        let parsed = parse_core_deployment_limits(
            &|name| values.get(name).cloned(),
            crate::config::Environment::Production,
        )
        .unwrap();

        assert_eq!(parsed.max_seats, None);
        assert_eq!(parsed.max_concurrent_runs, 11);
        assert_eq!(parsed.max_concurrent_attempts_per_run, 12_345);
        assert_eq!(parsed.max_active_agent_transcripts, 12);
        assert_eq!(parsed.max_labs_per_team, 13);
        assert_eq!(parsed.workspace_limit_per_team, Some(14));
        assert_eq!(parsed.live_daemon_endpoint_limit_per_team, Some(15));
        assert_eq!(parsed.live_runner_endpoint_limit_per_team, Some(16));
        assert_eq!(parsed.storage_policy.limit_bytes(), 0);
    }

    #[test]
    fn explicit_core_limits_accept_positive_seats_and_reject_invalid_ranges() {
        let mut values = complete_core_limit_values("7");
        let parsed = parse_core_deployment_limits(
            &|name| values.get(name).cloned(),
            crate::config::Environment::Production,
        )
        .unwrap();
        assert_eq!(parsed.max_seats, Some(7));

        for (name, raw, expected) in [
            (CORE_MAX_TEAM_SEATS_ENV, "0", "unlimited"),
            (CORE_MAX_CONCURRENT_RUNS_ENV, "0", "positive integer"),
            (
                CORE_MAX_CONCURRENT_ATTEMPTS_PER_RUN_ENV,
                "0",
                "positive integer",
            ),
            (CORE_STORAGE_QUOTA_BYTES_ENV, "-1", "non-negative integer"),
        ] {
            values.insert(name.to_string(), raw.to_string());
            let error = parse_core_deployment_limits(
                &|name| values.get(name).cloned(),
                crate::config::Environment::Production,
            )
            .expect_err("invalid Core limit must fail")
            .to_string();
            assert!(error.contains(name), "unexpected error: {error}");
            assert!(error.contains(expected), "unexpected error: {error}");
            values = complete_core_limit_values("7");
        }
    }

    #[tokio::test]
    async fn core_startup_policy_validation_is_a_noop() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql://athena:athena@127.0.0.1/athena")
            .unwrap();
        core_edition()
            .limits
            .prepare_startup_policy(&pool)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn core_applies_one_resolved_limit_set_to_every_team() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql://athena:athena@127.0.0.1/athena")
            .unwrap();
        let edition = core_edition();
        let first = edition
            .limits
            .team_limits(&pool, Uuid::new_v4())
            .await
            .unwrap();
        let second = edition
            .limits
            .team_limits(&pool, Uuid::new_v4())
            .await
            .unwrap();
        assert_eq!(first, ResolvedTeamLimits::core_defaults());
        assert_eq!(second, first);
    }

    #[test]
    fn run_creation_projects_the_resolved_limits_without_reinterpreting_them() {
        let limits = ResolvedTeamLimits {
            max_concurrent_runs: 12,
            storage_policy: StorageAdmissionPolicy::metered_overage(50).unwrap(),
            ..ResolvedTeamLimits::core_defaults()
        };
        assert_eq!(
            run_creation_limits(limits).unwrap(),
            RunCreationLimits {
                max_concurrent_runs: 12,
                storage_policy: StorageAdmissionPolicy::metered_overage(50).unwrap(),
            }
        );
    }
}
