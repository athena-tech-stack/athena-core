use std::{
    collections::{HashMap, HashSet},
    env,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use athena_core_control_service::crypto::CredentialCipher;
use athena_data_plane::{BlobStoreConfig, StoreRole};

pub mod defaults;
mod inference;
pub(crate) use inference::validate_inference_auth_header_name;
pub use inference::{InferenceConfig, InferenceEndpointPolicy};
mod validation;

pub(crate) use athena_core_control::normalize_email_address;
use validation::{canonical_http_url, is_same_site, HttpUrlShape};

const ENV_FILE_SELECTOR: &str = "ATHENA_ENV_FILE";

/// Load the explicitly selected dotenv before any subsystem reads process
/// configuration. Existing environment variables win, and the same selector
/// is used by serving and one-shot commands.
pub fn load_selected_env_file() -> Result<(), ConfigError> {
    let Some(configured) = process_env_text(ENV_FILE_SELECTOR) else {
        return Ok(());
    };
    let configured = PathBuf::from(configured);
    let path = if configured.is_absolute() {
        configured
    } else {
        project_root_from_cwd()?.join(configured)
    };
    if !path.is_file() {
        return Err(ConfigError::InvalidConfiguration(format!(
            "{ENV_FILE_SELECTOR} points to a missing file: {}",
            path.display()
        )));
    }
    dotenvy::from_path(&path).map_err(|error| {
        ConfigError::InvalidConfiguration(format!(
            "could not load {ENV_FILE_SELECTOR} {}: {error}",
            path.display()
        ))
    })?;
    Ok(())
}

fn project_root_from_cwd() -> Result<PathBuf, ConfigError> {
    let cwd = env::current_dir().map_err(|error| {
        ConfigError::InvalidConfiguration(format!("could not resolve current directory: {error}"))
    })?;
    Ok(cwd
        .ancestors()
        .find(|candidate| {
            candidate.join(".git").is_dir()
                || (candidate.join("Makefile").is_file() && candidate.join("packages").is_dir())
        })
        .map(Path::to_path_buf)
        .unwrap_or(cwd))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Environment {
    Development,
    Production,
}

impl Environment {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Development => "development",
            Self::Production => "production",
        }
    }

    pub fn is_production(self) -> bool {
        self == Self::Production
    }
}

#[derive(Clone)]
pub struct EmailConfig {
    pub resend_api_key: Option<String>,
    pub from: String,
}

#[derive(Clone)]
pub struct LoggingConfig {
    pub environment: Environment,
    pub filter_directive: String,
}

/// Byte budgets for individual control values and durable expansion state.
/// Work volume is governed by live dispatch admission, never lifetime counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpansionSafetyLimits {
    pub max_control_value_bytes: usize,
    pub max_state_bytes: usize,
}

impl ExpansionSafetyLimits {
    fn from_values(values: &HashMap<String, String>) -> Result<Self, ConfigError> {
        Ok(Self {
            max_control_value_bytes: positive_usize(
                values,
                "ATHENA_EXPANSION_MAX_CONTROL_VALUE_BYTES",
            )?,
            max_state_bytes: positive_usize(values, "ATHENA_EXPANSION_MAX_STATE_BYTES")?,
        })
    }
}

impl Default for ExpansionSafetyLimits {
    fn default() -> Self {
        Self {
            max_control_value_bytes: defaults::value("ATHENA_EXPANSION_MAX_CONTROL_VALUE_BYTES"),
            max_state_bytes: defaults::value("ATHENA_EXPANSION_MAX_STATE_BYTES"),
        }
    }
}

/// Immutable run-engine process configuration. Runtime coordination retains
/// only mechanics; semantic expansion policy is carried explicitly here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunEngineConfig {
    pub max_concurrent_ticks: usize,
    pub poll_interval: Duration,
    pub lease_ttl: Duration,
    pub idle_recheck: Duration,
    pub expansion_safety: ExpansionSafetyLimits,
}

/// Exact platform images used by endpoint execution machinery. These are
/// deployment inputs, never user-authored block or Run configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlatformExecutionImages {
    kubernetes_materializer: Option<String>,
}

impl PlatformExecutionImages {
    fn from_values(values: &HashMap<String, String>) -> Result<Self, ConfigError> {
        let kubernetes_materializer = text(values, "ATHENA_KUBERNETES_MATERIALIZER_IMAGE")
            .map(|image| {
                if exact_image_reference(&image) {
                    Ok(image)
                } else {
                    Err(ConfigError::InvalidConfiguration(
                        "ATHENA_KUBERNETES_MATERIALIZER_IMAGE must be an exact image reference in repository@sha256:<64 lowercase hex characters> form"
                            .to_string(),
                    ))
                }
            })
            .transpose()?;
        Ok(Self {
            kubernetes_materializer,
        })
    }

    pub fn kubernetes_materializer(&self) -> Option<&str> {
        self.kubernetes_materializer.as_deref()
    }

    pub fn supports_kubernetes(&self) -> bool {
        self.kubernetes_materializer.is_some()
    }
}

impl RunEngineConfig {
    fn from_values(values: &HashMap<String, String>) -> Result<Self, ConfigError> {
        Ok(Self {
            max_concurrent_ticks: positive_u32(values, "RUN_ENGINE_MAX_CONCURRENT_TICKS")? as usize,
            poll_interval: Duration::from_millis(positive_u64(
                values,
                "RUN_ENGINE_POLL_INTERVAL_MS",
            )?),
            lease_ttl: Duration::from_millis(positive_u64(values, "RUN_ENGINE_LEASE_TTL_MS")?),
            idle_recheck: Duration::from_millis(positive_u64(
                values,
                "RUN_ENGINE_IDLE_RECHECK_MS",
            )?),
            expansion_safety: ExpansionSafetyLimits::from_values(values)?,
        })
    }
}

#[derive(Clone)]
pub struct BootstrapConfig {
    pub environment: Environment,
    pub debug: bool,
    pub logging: LoggingConfig,
    pub database_url: Option<String>,
    pub model_bootstrap_file: Option<PathBuf>,
    pub inference: std::sync::Arc<InferenceConfig>,
    credential_key: Option<String>,
    credential_key_previous: Option<String>,
}

impl BootstrapConfig {
    pub fn from_values(
        values: &HashMap<String, String>,
        endpoint_policy: InferenceEndpointPolicy,
    ) -> Result<Self, ConfigError> {
        let environment = parse_environment(values)?;
        let debug = optional_bool(values, "DEBUG")?;
        let model_bootstrap_file = text(values, "ATHENA_MODEL_BOOTSTRAP_FILE")
            .map(PathBuf::from)
            .map(|path| {
                if path.is_absolute() {
                    Ok(path)
                } else {
                    Ok(project_root_from_cwd()?.join(path))
                }
            })
            .transpose()?;
        if let Some(path) = model_bootstrap_file.as_ref() {
            if !path.is_file() {
                return Err(ConfigError::InvalidConfiguration(format!(
                    "ATHENA_MODEL_BOOTSTRAP_FILE points to a missing file: {}",
                    path.display()
                )));
            }
        }
        let inference_secrets = values
            .iter()
            .filter(|(name, value)| {
                name.starts_with("ATHENA_INFERENCE_SECRET_") && !value.trim().is_empty()
            })
            .map(|(name, value)| (name.clone(), value.trim().to_string()))
            .collect();
        Ok(Self {
            environment,
            debug,
            logging: LoggingConfig {
                environment,
                filter_directive: setting(values, "RUST_LOG")?,
            },
            database_url: resolve_database_url_from(values)?,
            model_bootstrap_file,
            inference: std::sync::Arc::new(InferenceConfig::new(
                endpoint_policy,
                inference_secrets,
            )),
            credential_key: text(values, "ATHENA_CREDENTIAL_KEY"),
            credential_key_previous: text(values, "ATHENA_CREDENTIAL_KEY_PREVIOUS"),
        })
    }

    pub fn credential_cipher(&self) -> Result<CredentialCipher, ConfigError> {
        let current = self.credential_key.as_deref().ok_or_else(|| {
            ConfigError::InvalidConfiguration("ATHENA_CREDENTIAL_KEY is required".to_string())
        })?;
        CredentialCipher::from_keys(current, self.credential_key_previous.as_deref()).map_err(
            |error| {
                ConfigError::InvalidConfiguration(format!(
                    "credential encryption configuration is invalid: {error}"
                ))
            },
        )
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct OidcProviderConfig {
    pub id: String,
    pub label: String,
    pub issuer: String,
    pub client_id: String,
    pub client_secret: String,
    pub scopes: Vec<String>,
    pub auto_link_verified_email: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WebSearchProvider {
    Disabled,
    Exa,
}

#[derive(Clone)]
pub struct WebSearchConfig {
    pub provider: WebSearchProvider,
    pub exa_api_key: Option<String>,
    pub exa_api_base_url: String,
    pub timeout: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeConfig {
    pub execution_claim_lease_ttl_seconds: i32,
    pub execution_startup_grace_seconds: i32,
    pub execution_scheduler_interval: Duration,
    pub managed_artifact_upload_url_expiry: Duration,
    pub artifact_download_url_expiry: Duration,
    pub code_bundle_gc_grace: Duration,
    pub audit_retention_days: i64,
    pub transcript_capacity_per_replica: usize,
    pub transcript_scheduler_interval: Duration,
    pub transcript_claim_lease_ttl: Duration,
    pub transcript_claim_heartbeat: Duration,
    pub session_tool_execution_capacity: usize,
    pub interactive_connection_capacity: u32,
    pub usage_recovery_interval: Duration,
    pub session_stream_replay_limit: i64,
    pub session_stream_retention: Duration,
    pub maintenance_interval: Duration,
    pub image_build_recovery_after: Duration,
}

#[derive(Clone)]
pub struct StorageConfig {
    pub managed_store: BlobStoreConfig,
    pub code_bundle_store: Option<BlobStoreConfig>,
    pub ambient_aws_credentials: std::sync::Arc<HashMap<String, String>>,
}

/// One immutable process configuration. Every setting is parsed from one
/// startup snapshot, and consumers receive typed values or constructed
/// resources rather than rereading the environment.
#[derive(Clone)]
pub struct CoreConfig {
    pub environment: Environment,
    pub debug: bool,
    pub logging: LoggingConfig,
    /// Internal listener for process metadata and data-plane routes. Loopback
    /// by design — it performs no browser auth.
    pub bind_addr: SocketAddr,
    /// Public edge listener: native browser routes plus the unmatched-route
    /// `/api` 404 / SPA fallback chain. Enabled only when
    /// `ATHENA_EDGE_BIND_ADDR` is set.
    pub edge_bind_addr: Option<SocketAddr>,
    pub database_url: Option<String>,
    /// Optional deployment manifest reconciled into the installation model
    /// catalog on every durable server startup.
    pub model_bootstrap_file: Option<PathBuf>,
    pub db_max_connections: u32,
    pub db_acquire_timeout: Duration,
    /// The complete typed run-engine process policy, parsed once at startup.
    pub run_engine: RunEngineConfig,
    /// Release-bound infrastructure images supplied to endpoint assignments.
    pub platform_execution_images: PlatformExecutionImages,
    /// Local-only worker gRPC listener: the tonic-served
    /// `RuntimeWorkerGateway` the colocated stateless Python provider worker
    /// dials over IPv4 or IPv6 loopback.
    pub worker_grpc_bind_addr: SocketAddr,
    /// Shared secret checked against the worker's `x-athena-worker-token`
    /// metadata header. It can authenticate the local process boundary but
    /// never authorizes a nonlocal listener.
    pub worker_token: Option<String>,
    /// Test-only: assign an `__echo__` model turn to every worker on connect
    /// and print a marker line with the outcome. Drives the isolated
    /// worker-gateway smoke; never enabled in product runtimes.
    pub worker_echo_selftest: bool,
    /// When true, readiness requires at least one live runtime worker.
    pub runtime_worker_required: bool,
    pub auth: crate::auth::AuthConfig,
    pub cors_origins: Vec<String>,
    pub trusted_proxies: Vec<String>,
    pub static_dir: PathBuf,
    pub gcp_project_id: Option<String>,
    pub frontend_url: String,
    pub public_server_url: String,
    /// Dedicated browser origin for repository-authored inspector bundles.
    /// It must remain distinct from the trusted frontend origin.
    pub inspector_origin: String,
    pub endpoint_release_base_url: String,
    pub email: EmailConfig,
    pub oidc_providers: Vec<OidcProviderConfig>,
    pub credential_cipher: std::sync::Arc<CredentialCipher>,
    pub runtime: RuntimeConfig,
    pub web_search: WebSearchConfig,
    pub inference: std::sync::Arc<InferenceConfig>,
    pub storage: StorageConfig,
}

impl Default for EmailConfig {
    fn default() -> Self {
        Self {
            resend_api_key: None,
            from: defaults::value("EMAIL_FROM"),
        }
    }
}

impl Default for WebSearchConfig {
    fn default() -> Self {
        Self::from_values(&HashMap::new(), false)
            .expect("embedded web search defaults must be valid")
    }
}

impl WebSearchConfig {
    fn from_values(
        values: &HashMap<String, String>,
        require_https: bool,
    ) -> Result<Self, ConfigError> {
        let provider = match setting(values, "ATHENA_WEB_SEARCH_PROVIDER")?.as_str() {
            "disabled" => WebSearchProvider::Disabled,
            "exa" => WebSearchProvider::Exa,
            _ => {
                return Err(ConfigError::InvalidConfiguration(
                    "ATHENA_WEB_SEARCH_PROVIDER must be disabled or exa".to_string(),
                ))
            }
        };
        let exa_api_key = text(values, "EXA_API_KEY");
        if provider == WebSearchProvider::Exa && exa_api_key.is_none() {
            return Err(ConfigError::InvalidConfiguration(
                "EXA_API_KEY is required when ATHENA_WEB_SEARCH_PROVIDER=exa".to_string(),
            ));
        }
        Ok(Self {
            provider,
            exa_api_key,
            exa_api_base_url: canonical_http_url(
                "EXA_API_BASE_URL",
                &setting(values, "EXA_API_BASE_URL")?,
                require_https,
                HttpUrlShape::BaseUrl,
            )?,
            timeout: Duration::from_secs(bounded_u64(
                values,
                "ATHENA_WEB_SEARCH_TIMEOUT_SECONDS",
                1,
                120,
            )?),
        })
    }
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self::from_values(&HashMap::new()).expect("embedded runtime defaults must be valid")
    }
}

/// Shared public frontend configuration for normal startup and data migrations.
pub fn public_frontend_url(values: &HashMap<String, String>) -> Result<String, ConfigError> {
    canonical_http_url(
        "FRONTEND_URL",
        &setting(values, "FRONTEND_URL")?,
        parse_environment(values)?.is_production(),
        HttpUrlShape::BaseUrl,
    )
}

pub fn environment_snapshot() -> HashMap<String, String> {
    env::vars().collect()
}

fn process_env_text(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn resolve_database_url_from(
    values: &HashMap<String, String>,
) -> Result<Option<String>, ConfigError> {
    if let Some(url) = text(values, "DATABASE_URL") {
        return Ok(Some(url));
    }

    let postgres_names = [
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "POSTGRES_DB",
    ];
    if !postgres_names.iter().any(|name| values.contains_key(*name)) {
        return Ok(None);
    }
    build_postgres_database_url(
        &setting(values, "POSTGRES_HOST")?,
        &setting(values, "POSTGRES_PORT")?,
        &setting(values, "POSTGRES_USER")?,
        text(values, "POSTGRES_PASSWORD").as_deref(),
        &setting(values, "POSTGRES_DB")?,
    )
    .map(Some)
}

fn build_postgres_database_url(
    host: &str,
    port: &str,
    user: &str,
    password: Option<&str>,
    database: &str,
) -> Result<String, ConfigError> {
    let port = port.parse::<u16>().map_err(|_| {
        ConfigError::InvalidConfiguration("POSTGRES_PORT must be a valid TCP port".to_string())
    })?;
    let mut url = url::Url::parse("postgresql://localhost").expect("static PostgreSQL URL");
    url.set_host(Some(host.trim()))
        .map_err(|_| ConfigError::InvalidConfiguration("POSTGRES_HOST is invalid".to_string()))?;
    url.set_port(Some(port))
        .map_err(|_| ConfigError::InvalidConfiguration("POSTGRES_PORT is invalid".to_string()))?;
    url.set_username(user)
        .map_err(|_| ConfigError::InvalidConfiguration("POSTGRES_USER is invalid".to_string()))?;
    url.set_password(password).map_err(|_| {
        ConfigError::InvalidConfiguration("POSTGRES_PASSWORD is invalid".to_string())
    })?;
    url.set_path(&format!("/{}", database.trim()));
    Ok(url.into())
}

impl CoreConfig {
    pub fn from_values(values: &HashMap<String, String>) -> Result<Self, ConfigError> {
        let bootstrap = BootstrapConfig::from_values(values, InferenceEndpointPolicy::PublicHttps)?;
        Self::from_startup_values(values, bootstrap)
    }

    pub fn from_startup_values(
        values: &HashMap<String, String>,
        bootstrap: BootstrapConfig,
    ) -> Result<Self, ConfigError> {
        let environment = bootstrap.environment;
        let get = |name: &str| values.get(name).cloned();
        let bind_addr = setting(values, "ATHENA_CONTROL_API_BIND_ADDR")?
            .parse()
            .map_err(ConfigError::InvalidBindAddr)?;
        let edge_bind_addr = text(values, "ATHENA_EDGE_BIND_ADDR")
            .map(|raw| raw.parse().map_err(ConfigError::InvalidEdgeBindAddr))
            .transpose()?;
        let database_url = bootstrap.database_url.clone();
        let db_pool_size = positive_u32(values, "DB_POOL_SIZE")?;
        let db_max_overflow = nonnegative_u32(values, "DB_MAX_OVERFLOW")?;
        let db_max_connections = db_pool_size.checked_add(db_max_overflow).ok_or_else(|| {
            ConfigError::InvalidConfiguration(
                "DB_POOL_SIZE + DB_MAX_OVERFLOW exceeds u32 capacity".to_string(),
            )
        })?;
        let run_engine = RunEngineConfig::from_values(values)?;
        let platform_execution_images = PlatformExecutionImages::from_values(values)?;
        validate_run_tick_pool_headroom(
            run_engine.max_concurrent_ticks as u32,
            db_max_connections,
        )?;
        let db_acquire_timeout =
            Duration::from_secs(u64::from(positive_u32(values, "DB_POOL_TIMEOUT")?));
        let worker_grpc_bind_addr: SocketAddr = setting(values, "ATHENA_WORKER_GRPC_BIND_ADDR")?
            .parse()
            .map_err(ConfigError::InvalidWorkerGrpcBindAddr)?;
        if !worker_grpc_bind_addr.ip().is_loopback() {
            return Err(ConfigError::InvalidConfiguration(
                "ATHENA_WORKER_GRPC_BIND_ADDR must use an IPv4 or IPv6 loopback address; the provider runtime worker is local-only"
                    .to_string(),
            ));
        }
        if worker_grpc_bind_addr.port() == 0 {
            return Err(ConfigError::InvalidConfiguration(
                "ATHENA_WORKER_GRPC_BIND_ADDR must use a port between 1 and 65535".to_string(),
            ));
        }
        let worker_token = text(values, "ATHENA_WORKER_TOKEN");
        let worker_echo_selftest = optional_bool(values, "ATHENA_WORKER_GATEWAY_ECHO_SELFTEST")?;
        let runtime_worker_required = optional_bool(values, "ATHENA_RUNTIME_WORKER_REQUIRED")?;
        let debug = bootstrap.debug;
        let logging = bootstrap.logging.clone();
        let auth = crate::auth::AuthConfig::try_from_lookup(&get, environment.is_production())
            .map_err(ConfigError::InvalidConfiguration)?;
        let cors_origins = text(values, "CORS_ORIGINS")
            .map(|raw| parse_cors_origins(&raw))
            .transpose()?
            .unwrap_or_default()
            .into_iter()
            .map(|origin| {
                canonical_http_url(
                    "CORS_ORIGINS",
                    &origin,
                    environment.is_production(),
                    HttpUrlShape::Origin,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let trusted_proxies = setting(values, "ATHENA_TRUSTED_PROXIES")?
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .collect();
        let frontend_url = public_frontend_url(values)?;
        let public_server_url = canonical_http_url(
            "SERVER_PUBLIC_URL",
            &setting(values, "SERVER_PUBLIC_URL")?,
            environment.is_production(),
            HttpUrlShape::Origin,
        )?;
        let inspector_origin = canonical_http_url(
            "ATHENA_INSPECTOR_ORIGIN",
            &setting(values, "ATHENA_INSPECTOR_ORIGIN")?,
            environment.is_production(),
            HttpUrlShape::Origin,
        )?;
        let frontend_url_parsed = url::Url::parse(&frontend_url).expect("validated frontend URL");
        let frontend_origin = frontend_url_parsed.origin().ascii_serialization();
        let inspector_origin_parsed =
            url::Url::parse(&inspector_origin).expect("validated inspector origin");
        if inspector_origin == frontend_origin || inspector_origin == public_server_url {
            return Err(ConfigError::InvalidConfiguration(
                "ATHENA_INSPECTOR_ORIGIN must be distinct from FRONTEND_URL and SERVER_PUBLIC_URL"
                    .to_string(),
            ));
        }
        if !is_same_site(&frontend_url_parsed, &inspector_origin_parsed) {
            return Err(ConfigError::InvalidConfiguration(
                "ATHENA_INSPECTOR_ORIGIN must be same-site with FRONTEND_URL".to_string(),
            ));
        }
        let endpoint_release_base_url = canonical_http_url(
            "ENDPOINT_RELEASE_BASE_URL",
            &setting(values, "ENDPOINT_RELEASE_BASE_URL")?,
            environment.is_production(),
            HttpUrlShape::BaseUrl,
        )?;
        let email_from =
            normalize_email_address(&setting(values, "EMAIL_FROM")?).map_err(|_| {
                ConfigError::InvalidConfiguration(
                    "EMAIL_FROM must be a valid address of at most 255 characters".to_string(),
                )
            })?;
        let email = EmailConfig {
            resend_api_key: text(values, "RESEND_API_KEY"),
            from: email_from,
        };
        let oidc_providers =
            parse_oidc_providers(text(values, "ATHENA_AUTH_OIDC_PROVIDERS_JSON").as_deref())?;
        let credential_cipher = std::sync::Arc::new(bootstrap.credential_cipher()?);
        let storage = resolve_storage_configuration(values)?;
        let runtime = RuntimeConfig::from_values(values)?;
        let web_search = WebSearchConfig::from_values(values, environment.is_production())?;
        let config = Self {
            environment,
            debug,
            logging,
            bind_addr,
            edge_bind_addr,
            database_url,
            model_bootstrap_file: bootstrap.model_bootstrap_file.clone(),
            db_max_connections,
            db_acquire_timeout,
            run_engine,
            platform_execution_images,
            worker_grpc_bind_addr,
            worker_token,
            worker_echo_selftest,
            runtime_worker_required,
            auth,
            cors_origins,
            trusted_proxies,
            static_dir: PathBuf::from(setting(values, "ATHENA_STATIC_DIR")?),
            gcp_project_id: text(values, "GCP_PROJECT_ID"),
            frontend_url,
            public_server_url,
            inspector_origin,
            endpoint_release_base_url,
            email,
            oidc_providers,
            credential_cipher,
            runtime,
            web_search,
            inference: bootstrap.inference.clone(),
            storage,
        };
        if environment.is_production() {
            validate_production_configuration(&config, values)?;
        }
        Ok(config)
    }
}

impl RuntimeConfig {
    pub(crate) fn from_values(values: &HashMap<String, String>) -> Result<Self, ConfigError> {
        let transcript_claim_lease_ttl = Duration::from_secs(bounded_u64(
            values,
            "ATHENA_SESSION_TRANSCRIPT_CLAIM_TTL_SECONDS",
            10,
            3_600,
        )?);
        let transcript_claim_heartbeat = Duration::from_secs(bounded_u64(
            values,
            "ATHENA_SESSION_TRANSCRIPT_CLAIM_HEARTBEAT_SECONDS",
            1,
            3_599,
        )?);
        if transcript_claim_heartbeat >= transcript_claim_lease_ttl {
            return Err(ConfigError::InvalidConfiguration(
                "ATHENA_SESSION_TRANSCRIPT_CLAIM_HEARTBEAT_SECONDS must be lower than ATHENA_SESSION_TRANSCRIPT_CLAIM_TTL_SECONDS"
                    .to_string(),
            ));
        }
        Ok(Self {
            execution_claim_lease_ttl_seconds: positive_i32(
                values,
                "EXECUTION_CLAIM_LEASE_TTL_SECONDS",
            )?,
            execution_startup_grace_seconds: positive_i32(
                values,
                "EXECUTION_STARTUP_GRACE_SECONDS",
            )?,
            execution_scheduler_interval: Duration::from_secs(positive_u64(
                values,
                "EXECUTION_SCHEDULER_CLOCK_INTERVAL_SECONDS",
            )?),
            managed_artifact_upload_url_expiry: Duration::from_secs(bounded_u64(
                values,
                "MANAGED_ARTIFACT_UPLOAD_URL_EXPIRES_SECONDS",
                60,
                7 * 24 * 60 * 60,
            )?),
            artifact_download_url_expiry: Duration::from_secs(bounded_u64(
                values,
                "ARTIFACT_DOWNLOAD_URL_EXPIRES_SECONDS",
                60,
                3600,
            )?),
            code_bundle_gc_grace: Duration::from_secs(bounded_u64(
                values,
                "ATHENA_CODE_BUNDLE_GC_GRACE_SECONDS",
                3600,
                u64::MAX,
            )?),
            audit_retention_days: positive_i64(values, "ATHENA_AUDIT_RETENTION_DAYS")?,
            transcript_capacity_per_replica: positive_usize(
                values,
                "ATHENA_SESSION_TRANSCRIPT_CAPACITY_PER_REPLICA",
            )?,
            transcript_scheduler_interval: Duration::from_millis(bounded_u64(
                values,
                "ATHENA_SESSION_TURN_SCHEDULER_INTERVAL_MS",
                25,
                10_000,
            )?),
            transcript_claim_lease_ttl,
            transcript_claim_heartbeat,
            session_tool_execution_capacity: positive_usize(
                values,
                "ATHENA_SESSION_TOOL_EXECUTION_CAPACITY",
            )?,
            interactive_connection_capacity: positive_u32(
                values,
                "ATHENA_INTERACTIVE_CONNECTION_CAPACITY",
            )?,
            usage_recovery_interval: Duration::from_secs(bounded_u64(
                values,
                "ATHENA_USAGE_RECOVERY_INTERVAL_SECONDS",
                5,
                u64::MAX,
            )?),
            session_stream_replay_limit: positive_i64(
                values,
                "SESSION_STREAM_DURABLE_REPLAY_LIMIT",
            )?,
            session_stream_retention: Duration::from_secs(bounded_u64(
                values,
                "SESSION_STREAM_EVENT_RETENTION_SECONDS",
                60,
                u64::MAX,
            )?),
            maintenance_interval: Duration::from_secs(positive_u64(
                values,
                "MAINTENANCE_CLEANUP_INTERVAL_SECONDS",
            )?),
            image_build_recovery_after: Duration::from_secs(bounded_u64(
                values,
                "ATHENA_IMAGE_BUILD_RECOVERY_SECONDS",
                900,
                u64::MAX,
            )?),
        })
    }
}

fn resolve_storage_configuration(
    values: &HashMap<String, String>,
) -> Result<StorageConfig, ConfigError> {
    let env_lookup = |name: &str| {
        values
            .get(name)
            .cloned()
            .or_else(|| defaults::lookup(name).map(str::to_owned))
    };
    let managed_store = BlobStoreConfig::resolve(StoreRole::ManagedArtifact, &env_lookup)
        .map_err(|error| ConfigError::InvalidConfiguration(error.to_string()))?;
    let code_bundle_store = text(values, "CODE_BUNDLE_STORE_PROVIDER")
        .map(|_| BlobStoreConfig::resolve(StoreRole::CodeBundle, &env_lookup))
        .transpose()
        .map_err(|error| ConfigError::InvalidConfiguration(error.to_string()))?;
    let ambient_aws_credentials = [
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
    ]
    .into_iter()
    .filter_map(|name| text(values, name).map(|value| (name.to_owned(), value)))
    .collect();
    Ok(StorageConfig {
        managed_store,
        code_bundle_store,
        ambient_aws_credentials: std::sync::Arc::new(ambient_aws_credentials),
    })
}

fn validate_run_tick_pool_headroom(
    run_tick_permits: u32,
    db_max_connections: u32,
) -> Result<(), ConfigError> {
    if run_tick_permits >= db_max_connections {
        return Err(ConfigError::InvalidConfiguration(format!(
            "RUN_ENGINE_MAX_CONCURRENT_TICKS ({run_tick_permits}) must be lower than the database pool maximum ({db_max_connections})"
        )));
    }
    Ok(())
}

pub fn parse_bool(name: &str, raw: &str) -> Result<bool, ConfigError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(ConfigError::InvalidConfiguration(format!(
            "{name} must be a boolean"
        ))),
    }
}

fn parse_bounded_u64(
    name: &str,
    raw: &str,
    minimum: u64,
    maximum: u64,
) -> Result<u64, ConfigError> {
    let value = raw
        .parse::<u64>()
        .map_err(|_| ConfigError::InvalidConfiguration(format!("{name} must be an integer")))?;
    if !(minimum..=maximum).contains(&value) {
        let range = if maximum == u64::MAX {
            format!("at least {minimum}")
        } else {
            format!("between {minimum} and {maximum}")
        };
        return Err(ConfigError::InvalidConfiguration(format!(
            "{name} must be {range}"
        )));
    }
    Ok(value)
}

pub(crate) fn setting(values: &HashMap<String, String>, name: &str) -> Result<String, ConfigError> {
    let raw = values
        .get(name)
        .map(String::as_str)
        .or_else(|| defaults::lookup(name))
        .ok_or_else(|| ConfigError::InvalidConfiguration(format!("{name} is required")))?;
    if raw.trim().is_empty() {
        return Err(ConfigError::InvalidConfiguration(format!(
            "{name} must not be blank"
        )));
    }
    Ok(raw.trim().to_owned())
}

fn positive_u32(values: &HashMap<String, String>, name: &str) -> Result<u32, ConfigError> {
    Ok(bounded_u64(values, name, 1, u32::MAX.into())? as u32)
}

fn positive_u64(values: &HashMap<String, String>, name: &str) -> Result<u64, ConfigError> {
    bounded_u64(values, name, 1, u64::MAX)
}

fn nonnegative_u32(values: &HashMap<String, String>, name: &str) -> Result<u32, ConfigError> {
    Ok(bounded_u64(values, name, 0, u32::MAX.into())? as u32)
}

fn text(values: &HashMap<String, String>, name: &str) -> Option<String> {
    values
        .get(name)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn exact_image_reference(value: &str) -> bool {
    let Some((repository, digest)) = value.rsplit_once("@sha256:") else {
        return false;
    };
    !repository.is_empty()
        && !repository.contains('@')
        && !repository.contains(char::is_whitespace)
        && digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn parse_environment(values: &HashMap<String, String>) -> Result<Environment, ConfigError> {
    let raw = setting(values, "ENVIRONMENT")?;
    match raw.as_str() {
        "development" => Ok(Environment::Development),
        "production" => Ok(Environment::Production),
        _ => Err(ConfigError::InvalidConfiguration(format!(
            "ENVIRONMENT must be development or production (got '{raw}')"
        ))),
    }
}

fn optional_bool(values: &HashMap<String, String>, name: &str) -> Result<bool, ConfigError> {
    parse_bool(name, &setting(values, name)?)
}

fn bounded_u64(
    values: &HashMap<String, String>,
    name: &str,
    minimum: u64,
    maximum: u64,
) -> Result<u64, ConfigError> {
    parse_bounded_u64(name, &setting(values, name)?, minimum, maximum)
}

fn positive_i32(values: &HashMap<String, String>, name: &str) -> Result<i32, ConfigError> {
    let value = positive_u64(values, name)?;
    i32::try_from(value).map_err(|_| {
        ConfigError::InvalidConfiguration(format!("{name} exceeds the supported range"))
    })
}

fn positive_i64(values: &HashMap<String, String>, name: &str) -> Result<i64, ConfigError> {
    let value = positive_u64(values, name)?;
    i64::try_from(value).map_err(|_| {
        ConfigError::InvalidConfiguration(format!("{name} exceeds the supported range"))
    })
}

fn positive_usize(values: &HashMap<String, String>, name: &str) -> Result<usize, ConfigError> {
    let value = positive_u64(values, name)?;
    usize::try_from(value).map_err(|_| {
        ConfigError::InvalidConfiguration(format!("{name} exceeds the supported range"))
    })
}

pub(crate) fn parse_cors_origins(raw: &str) -> Result<Vec<String>, ConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    if trimmed.starts_with('[') {
        let values: Vec<String> = serde_json::from_str(trimmed).map_err(|error| {
            ConfigError::InvalidConfiguration(format!(
                "CORS_ORIGINS must be a JSON array or comma-separated list: {error}"
            ))
        })?;
        return Ok(values
            .into_iter()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .collect());
    }
    Ok(trimmed
        .split(',')
        .map(str::trim)
        .map(|value| value.trim_matches(['\'', '"']))
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect())
}

fn parse_oidc_providers(raw: Option<&str>) -> Result<Vec<OidcProviderConfig>, ConfigError> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    let providers: serde_json::Value = serde_json::from_str(&raw).map_err(|error| {
        ConfigError::InvalidConfiguration(format!(
            "ATHENA_AUTH_OIDC_PROVIDERS_JSON must be valid JSON: {error}"
        ))
    })?;
    let providers = providers.as_array().ok_or_else(|| {
        ConfigError::InvalidConfiguration(
            "ATHENA_AUTH_OIDC_PROVIDERS_JSON must be a JSON array".to_string(),
        )
    })?;
    let mut seen = HashSet::new();
    let mut parsed = Vec::with_capacity(providers.len());
    for provider in providers {
        let provider = provider.as_object().ok_or_else(|| {
            ConfigError::InvalidConfiguration(
                "Each OIDC provider config must be a JSON object".to_string(),
            )
        })?;
        let required_text = |name: &str| {
            provider
                .get(name)
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    ConfigError::InvalidConfiguration(format!(
                        "OIDC provider field '{name}' is required"
                    ))
                })
        };
        let id = required_text("id")?;
        let label = required_text("label")?;
        let issuer = required_text("issuer")?;
        let client_id = required_text("client_id")?;
        let client_secret = required_text("client_secret")?;
        if !id
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '_' | '-'))
        {
            return Err(ConfigError::InvalidConfiguration(format!(
                "OIDC provider id '{id}' may only contain letters, numbers, '_' and '-'"
            )));
        }
        if !seen.insert(id.to_string()) {
            return Err(ConfigError::InvalidConfiguration(format!(
                "Duplicate OIDC provider id: {id}"
            )));
        }
        let issuer = canonical_http_url(
            &format!("OIDC provider {id} issuer"),
            issuer,
            true,
            HttpUrlShape::BaseUrl,
        )?;
        let scopes = if let Some(scopes) = provider.get("scopes") {
            let scopes = scopes.as_array().ok_or_else(|| {
                ConfigError::InvalidConfiguration(format!(
                    "OIDC provider {id} scopes must be an array"
                ))
            })?;
            scopes
                .iter()
                .map(|scope| {
                    scope.as_str().map(str::to_owned).ok_or_else(|| {
                        ConfigError::InvalidConfiguration(format!(
                            "OIDC provider {id} scopes must contain nonempty strings"
                        ))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            defaults::oidc_provider().scopes.clone()
        };
        if !scopes.iter().any(|scope| scope == "openid") {
            return Err(ConfigError::InvalidConfiguration(format!(
                "OIDC provider {id} scopes must include 'openid'"
            )));
        }
        if scopes.iter().any(|scope| scope.trim().is_empty()) {
            return Err(ConfigError::InvalidConfiguration(format!(
                "OIDC provider {id} scopes must contain nonempty strings"
            )));
        }
        parsed.push(OidcProviderConfig {
            id: id.to_string(),
            label: label.to_string(),
            issuer,
            client_id: client_id.to_string(),
            client_secret: client_secret.to_string(),
            scopes,
            auto_link_verified_email: provider
                .get("auto_link_verified_email")
                .map(|value| {
                    value.as_bool().ok_or_else(|| {
                        ConfigError::InvalidConfiguration(format!(
                            "OIDC provider {id} auto_link_verified_email must be a boolean"
                        ))
                    })
                })
                .transpose()?
                .unwrap_or(defaults::oidc_provider().auto_link_verified_email),
        });
    }
    Ok(parsed)
}

fn validate_production_configuration(
    config: &CoreConfig,
    values: &HashMap<String, String>,
) -> Result<(), ConfigError> {
    let mut errors = Vec::new();
    if !config.platform_execution_images.supports_kubernetes() {
        errors.push("ATHENA_KUBERNETES_MATERIALIZER_IMAGE is required in production".to_string());
    }
    if config.database_url.is_none() {
        errors
            .push("DATABASE_URL or POSTGRES_* configuration is required in production".to_string());
    }
    if config.edge_bind_addr.is_none() {
        errors.push("ATHENA_EDGE_BIND_ADDR is required in production".to_string());
    }
    if !config.bind_addr.ip().is_loopback() {
        errors.push(
            "ATHENA_CONTROL_API_BIND_ADDR must use an IPv4 or IPv6 loopback address in production; expose public traffic with ATHENA_EDGE_BIND_ADDR instead"
                .to_string(),
        );
    }
    let secret = text(values, "ATHENA_CONTROL_API_SECRET_KEY");
    match secret {
        None => errors.push("ATHENA_CONTROL_API_SECRET_KEY is required in production".to_string()),
        Some(secret) if secret.len() < 32 => errors.push(
            "ATHENA_CONTROL_API_SECRET_KEY must be at least 32 characters in production"
                .to_string(),
        ),
        Some(_) => {}
    }
    if config.debug {
        errors.push("DEBUG must not be enabled in production".to_string());
    }
    if config.cors_origins.is_empty() {
        errors.push("CORS_ORIGINS must be explicitly set in production".to_string());
    }
    if config.auth.local_password_enabled && config.email.resend_api_key.is_none() {
        errors.push(
            "RESEND_API_KEY must be set when local password authentication is enabled in production"
                .to_string(),
        );
    }
    for name in [
        "FRONTEND_URL",
        "SERVER_PUBLIC_URL",
        "ATHENA_INSPECTOR_ORIGIN",
    ] {
        if text(values, name).is_none() {
            errors.push(format!("{name} must be explicitly set in production"));
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(ConfigError::InvalidConfiguration(format!(
            "Production configuration errors: {}",
            errors.join("; ")
        )))
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("ATHENA_CONTROL_API_BIND_ADDR is invalid: {0}")]
    InvalidBindAddr(std::net::AddrParseError),
    #[error("ATHENA_EDGE_BIND_ADDR is invalid: {0}")]
    InvalidEdgeBindAddr(std::net::AddrParseError),
    #[error("ATHENA_WORKER_GRPC_BIND_ADDR is invalid: {0}")]
    InvalidWorkerGrpcBindAddr(std::net::AddrParseError),
    #[error("{0}")]
    InvalidConfiguration(String),
}

#[cfg(test)]
mod tests;
