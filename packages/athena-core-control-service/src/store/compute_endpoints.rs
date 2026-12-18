//! Durable compute endpoints, runtime credentials, and execution backends.

use athena_core_control::discovery_model::ExecutionBackend;
use athena_core_control::kubernetes::KubernetesInstallationConfig;
use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::StoreError;

mod authority;
pub use authority::{require_endpoint_use, require_endpoint_use_tx};

#[derive(Debug, Clone, serde::Serialize, sqlx::FromRow)]
pub struct ComputeEndpointRow {
    pub id: Uuid,
    pub compute_pool_id: Uuid,
    pub compute_identity_id: Option<Uuid>,
    pub enrolled_by_user_id: Option<Uuid>,
    pub lab_id: Uuid,
    pub team_id: Uuid,
    pub kind: String,
    pub machine_id: String,
    pub name: String,
    pub status: String,
    pub worker_limit: Option<i32>,
    #[sqlx(rename = "telemetry_json")]
    pub telemetry: serde_json::Value,
    pub connected_at: Option<DateTime<Utc>>,
    pub reservation_expires_at: Option<DateTime<Utc>>,
    pub last_heartbeat_at: Option<DateTime<Utc>>,
    pub disconnected_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
    pub connection_owner_id: Option<Uuid>,
    pub connection_generation: Option<i64>,
    pub connection_lease_expires_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

/// Evidence presented to admission, never a pre-authorized identity ID.
#[derive(Clone)]
pub enum ComputeEnrollmentAuthority {
    Human { user_id: Uuid },
    IdentityCredential { token_hash: String },
}

struct EnrollmentOwner {
    compute_identity_id: Option<Uuid>,
    enrolled_by_user_id: Option<Uuid>,
}

pub struct EnrollComputeEndpoint {
    pub kubernetes_config: Option<KubernetesInstallationConfig>,
    pub compute_pool_id: Uuid,
    pub authority: ComputeEnrollmentAuthority,
    pub kind: String,
    pub machine_id: String,
    /// Durable identity for one local endpoint profile, independent of process
    /// launches and shared by sync and runner roles.
    pub endpoint_instance_id: Uuid,
    /// The last generation accepted by this endpoint profile. A new process
    /// launch may replace an existing endpoint only through this exact CAS fence.
    pub expected_connection_generation: Option<i64>,
    pub launch_id: Uuid,
    pub name: String,
    pub worker_limit: Option<i32>,
    pub telemetry: serde_json::Value,
    pub initial_status: String,
    pub reservation_expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct EnrollComputeEndpointOutcome {
    pub endpoint: ComputeEndpointRow,
    /// A different launch replaced this exact durable endpoint generation.
    /// Callers use it to cancel a local socket and place its work into the
    /// normal reconnect/deadline path.
    pub superseded_connection_generation: Option<i64>,
}

pub struct EnrollAndConnectComputeEndpoint {
    pub enrollment: EnrollComputeEndpoint,
    pub connection_owner_id: Uuid,
    pub connection_lease_expires_at: DateTime<Utc>,
    pub backends: Vec<ComputeEndpointBackendRegistration>,
    pub live_endpoint_limit_per_team: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct EnrollAndConnectComputeEndpointOutcome {
    pub endpoint: ComputeEndpointRow,
    pub backends: Vec<ComputeEndpointBackendRow>,
    pub superseded_connection_generation: Option<i64>,
}

#[derive(sqlx::FromRow)]
struct ExistingDurableEndpointEnrollment {
    id: Uuid,
    compute_pool_id: Uuid,
    compute_identity_id: Option<Uuid>,
    enrolled_by_user_id: Option<Uuid>,
    kind: String,
    machine_id: String,
    launch_id: Uuid,
    revoked_at: Option<DateTime<Utc>>,
    connection_generation: Option<i64>,
    kubernetes_config: Option<serde_json::Value>,
}

fn endpoint_insert_error(error: sqlx::Error) -> StoreError {
    match &error {
        sqlx::Error::Database(database)
            if database.is_unique_violation()
                && matches!(
                    database.constraint(),
                    Some(
                        "uq_compute_endpoints_identity_launch_id"
                            | "uq_compute_endpoints_interactive_launch_id"
                    )
                ) =>
        {
            StoreError::Conflict(
                "launch_id is already enrolled for a different endpoint".to_string(),
            )
        }
        _ => StoreError::Database(error),
    }
}

fn validate_enroll_compute_endpoint(command: &EnrollComputeEndpoint) -> Result<(), StoreError> {
    if let Some(config) = &command.kubernetes_config {
        if command.kind != "runner" {
            return Err(StoreError::Validation(
                "Kubernetes installations require the runner role".into(),
            ));
        }
        config.validate().map_err(StoreError::Validation)?;
    }
    if !matches!(command.kind.as_str(), "daemon" | "runner") {
        return Err(StoreError::Validation(
            "Compute endpoint kind must be daemon or runner".to_string(),
        ));
    }
    if command.worker_limit.is_some_and(|limit| limit < 0)
        || (command.kind == "runner" && command.worker_limit == Some(0))
    {
        return Err(StoreError::Validation(
            "Compute endpoint worker_limit must be positive, zero for an authoring-only daemon, or unbounded".to_string(),
        ));
    }
    if command
        .expected_connection_generation
        .is_some_and(|generation| generation < 1)
    {
        return Err(StoreError::Validation(
            "expected_connection_generation must be positive".to_string(),
        ));
    }
    if command
        .initial_status
        .parse::<athena_core_control::ComputeEndpointStatus>()
        .is_err()
    {
        return Err(StoreError::Validation(
            "Compute endpoint initial status is invalid".to_string(),
        ));
    }
    Ok(())
}

async fn authorize_compute_endpoint_enrollment_tx(
    transaction: &mut Transaction<'_, Postgres>,
    authorization: &super::authorization::AuthorizationService,
    command: &EnrollComputeEndpoint,
    backends: &[ComputeEndpointBackendRegistration],
) -> Result<EnrollmentOwner, StoreError> {
    let owner = match &command.authority {
        ComputeEnrollmentAuthority::IdentityCredential { token_hash } => {
            let identity = super::compute_identities::authenticate_compute_identity_tx(
                transaction,
                authorization,
                token_hash,
            )
            .await?;
            if identity.compute_pool_id != command.compute_pool_id {
                return Err(StoreError::Forbidden(
                    "Compute identity is not active for the requested pool".into(),
                ));
            }
            validate_identity_capabilities(
                &command.kind,
                backends,
                identity.daemon_enabled,
                &identity.allowed_backends,
            )?;
            EnrollmentOwner {
                compute_identity_id: Some(identity.id),
                enrolled_by_user_id: None,
            }
        }
        ComputeEnrollmentAuthority::Human { user_id } => {
            authority::require_interactive_pool_use_tx(
                transaction,
                authorization,
                command.compute_pool_id,
                *user_id,
            )
            .await?;
            EnrollmentOwner {
                compute_identity_id: None,
                enrolled_by_user_id: Some(*user_id),
            }
        }
    };
    let lab_id = sqlx::query_scalar!(
        "SELECT lab_id FROM compute_pools WHERE id = $1",
        command.compute_pool_id
    )
    .fetch_one(&mut **transaction)
    .await?;
    authorization
        .check_lab_action(
            transaction,
            lab_id,
            athena_core_control::LabAction::ManageCompute,
        )
        .await?;
    Ok(owner)
}

fn validate_identity_capabilities(
    kind: &str,
    backends: &[ComputeEndpointBackendRegistration],
    daemon_enabled: bool,
    allowed_backends: &serde_json::Value,
) -> Result<(), StoreError> {
    if kind == "daemon" {
        return daemon_enabled.then_some(()).ok_or_else(|| {
            StoreError::Forbidden("compute identity does not permit daemon enrollment".into())
        });
    }
    let allowed = allowed_backends
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .filter_map(ExecutionBackend::parse)
        .collect::<std::collections::HashSet<_>>();
    if let Some(backend) = backends
        .iter()
        .find(|backend| !allowed.contains(&backend.backend))
    {
        return Err(StoreError::Forbidden(format!(
            "compute identity does not permit the '{}' backend",
            backend.backend.as_str(),
        )));
    }
    Ok(())
}

pub async fn enroll_compute_endpoint(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    command: EnrollComputeEndpoint,
) -> Result<EnrollComputeEndpointOutcome, StoreError> {
    validate_enroll_compute_endpoint(&command)?;

    let mut tx = super::begin_bounded_tx(pool).await?;
    let owner =
        authorize_compute_endpoint_enrollment_tx(&mut tx, authorization, &command, &[]).await?;

    let (endpoint_id, superseded_connection_generation) =
        enroll_durable_endpoint(&mut tx, &command, &owner).await?;
    let endpoint = get_compute_endpoint_tx(&mut tx, endpoint_id).await?;
    tx.commit().await?;
    Ok(EnrollComputeEndpointOutcome {
        endpoint,
        superseded_connection_generation,
    })
}

/// Atomically replace one durable endpoint generation and admit its declared
/// capacity. A rejected backend or team admission therefore cannot leave a
/// half-enrolled generation behind for the endpoint profile to recover.
pub async fn enroll_and_connect_compute_endpoint(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    command: EnrollAndConnectComputeEndpoint,
) -> Result<EnrollAndConnectComputeEndpointOutcome, StoreError> {
    validate_enroll_compute_endpoint(&command.enrollment)?;
    if command.connection_lease_expires_at <= Utc::now() {
        return Err(StoreError::Validation(
            "connection_lease_expires_at must be in the future".to_string(),
        ));
    }
    validate_endpoint_capacity(
        &command.enrollment.kind,
        command.enrollment.worker_limit,
        &command.backends,
    )?;
    let has_kubernetes = command
        .backends
        .iter()
        .any(|backend| backend.backend == ExecutionBackend::Kubernetes);
    if has_kubernetes != command.enrollment.kubernetes_config.is_some()
        || (has_kubernetes && command.backends.len() != 1)
    {
        return Err(StoreError::Validation("Kubernetes installations require their configuration and exactly the Kubernetes backend".into()));
    }

    let mut transaction = super::begin_bounded_tx(pool).await?;
    let owner = authorize_compute_endpoint_enrollment_tx(
        &mut transaction,
        authorization,
        &command.enrollment,
        &command.backends,
    )
    .await?;
    let (compute_endpoint_id, superseded_connection_generation) =
        enroll_durable_endpoint(&mut transaction, &command.enrollment, &owner).await?;
    let connected = connect_compute_endpoint_tx(
        &mut transaction,
        &ConnectComputeEndpoint {
            compute_endpoint_id,
            connection_owner_id: command.connection_owner_id,
            connection_lease_expires_at: command.connection_lease_expires_at,
            telemetry: command.enrollment.telemetry,
            worker_limit: command.enrollment.worker_limit,
            backends: command.backends,
            live_endpoint_limit_per_team: command.live_endpoint_limit_per_team,
        },
    )
    .await?;
    transaction.commit().await?;
    Ok(EnrollAndConnectComputeEndpointOutcome {
        endpoint: connected.endpoint,
        backends: connected.backends,
        superseded_connection_generation,
    })
}

/// Enroll a durable endpoint profile. The database lock is only a short atomic
/// admission primitive; the durable profile identity plus generation CAS
/// is the ownership law, including across hosts and control-api replicas.
async fn enroll_durable_endpoint(
    transaction: &mut Transaction<'_, Postgres>,
    command: &EnrollComputeEndpoint,
    owner: &EnrollmentOwner,
) -> Result<(Uuid, Option<i64>), StoreError> {
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        format!("endpoint-instance:{}", command.endpoint_instance_id)
    )
    .execute(&mut **transaction)
    .await?;

    let existing = sqlx::query_as!(
        ExistingDurableEndpointEnrollment,
        "SELECT id, compute_pool_id, compute_identity_id, enrolled_by_user_id, kind, machine_id, launch_id, \
                revoked_at, connection_generation, kubernetes_config \
         FROM compute_endpoints WHERE endpoint_instance_id = $1 FOR UPDATE",
        command.endpoint_instance_id
    )
    .fetch_optional(&mut **transaction)
    .await?;

    let kubernetes_config = command
        .kubernetes_config
        .as_ref()
        .map(serde_json::to_value)
        .transpose()
        .map_err(|error| StoreError::Internal(error.to_string()))?;
    let (endpoint_id, superseded_connection_generation) = match existing {
        None => {
            if command.expected_connection_generation.is_some() {
                return Err(StoreError::Conflict(
                    "Endpoint profile has no endpoint for its expected generation".to_string(),
                ));
            }
            let endpoint_id = Uuid::new_v4();
            sqlx::query!(
                "INSERT INTO compute_endpoints \
                     (id, compute_pool_id, compute_identity_id, enrolled_by_user_id, kind, \
                      machine_id, endpoint_instance_id, launch_id, name, status, worker_limit, \
                      telemetry_json, connection_generation, reservation_expires_at, created_at, kubernetes_config) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'disconnected', $10, \
                         $11, 1, $12, now(), $13)",
                endpoint_id,
                command.compute_pool_id,
                owner.compute_identity_id,
                owner.enrolled_by_user_id,
                &command.kind,
                &command.machine_id,
                command.endpoint_instance_id,
                command.launch_id,
                &command.name,
                command.worker_limit,
                &command.telemetry,
                command.reservation_expires_at,
                kubernetes_config,
            )
            .execute(&mut **transaction)
            .await
            .map_err(endpoint_insert_error)?;
            (endpoint_id, None)
        }
        Some(existing) => {
            if existing.revoked_at.is_some() {
                return Err(StoreError::Forbidden(
                    "Revoked endpoint profiles cannot be re-enrolled".to_string(),
                ));
            }
            if existing.compute_pool_id != command.compute_pool_id {
                return Err(StoreError::Conflict(
                    "Endpoint profile is already enrolled in a different compute pool".to_string(),
                ));
            }
            if existing.compute_identity_id != owner.compute_identity_id {
                return Err(StoreError::Conflict(
                    "Endpoint profile is already enrolled to a different compute identity"
                        .to_string(),
                ));
            }
            if existing.enrolled_by_user_id != owner.enrolled_by_user_id {
                return Err(StoreError::Conflict(
                    "Endpoint profile is already enrolled by a different user".to_string(),
                ));
            }
            if existing.kind != command.kind {
                return Err(StoreError::Conflict(
                    "Endpoint profile cannot change roles".to_string(),
                ));
            }
            match (&existing.kubernetes_config, &command.kubernetes_config) {
                (None, None) => {}
                (Some(previous), Some(config)) => {
                    let previous: KubernetesInstallationConfig =
                        serde_json::from_value(previous.clone())
                            .map_err(|error| StoreError::Internal(error.to_string()))?;
                    if previous.cluster != config.cluster
                        || previous.namespace != config.namespace
                        || previous.namespace_uid != config.namespace_uid
                    {
                        return Err(StoreError::Conflict(
                            "Kubernetes installation cannot change cluster or namespace".into(),
                        ));
                    }
                    if existing.launch_id == command.launch_id && previous != *config {
                        return Err(StoreError::Conflict(
                            "Kubernetes configuration cannot change within a supervisor generation"
                                .into(),
                        ));
                    }
                }
                _ => {
                    return Err(StoreError::Conflict(
                        "Endpoint profile cannot change its supervision model".into(),
                    ))
                }
            }
            let current_generation = existing.connection_generation.ok_or_else(|| {
                StoreError::Conflict(
                    "Endpoint profile is missing its durable connection generation".to_string(),
                )
            })?;
            if existing.launch_id == command.launch_id {
                let previous_generation = current_generation.checked_sub(1);
                let expected_matches = match command.expected_connection_generation {
                    None => command.kubernetes_config.is_some() || current_generation == 1,
                    Some(expected) => {
                        expected == current_generation || Some(expected) == previous_generation
                    }
                };
                if !expected_matches || existing.machine_id != command.machine_id {
                    return Err(StoreError::Conflict("endpoint_superseded".to_string()));
                }
                (existing.id, None)
            } else {
                if command.kubernetes_config.is_some() {
                    // A fresh Pod knows its installation identity, not the old
                    // Pod's journal/generation. The row lock and database clock
                    // make expired-lease takeover atomic across API replicas.
                    let leased = sqlx::query_scalar!(
                        "SELECT COALESCE(connection_lease_expires_at > clock_timestamp(), false) AS \"leased!\" FROM compute_endpoints WHERE id = $1",
                        existing.id,
                    ).fetch_one(&mut **transaction).await?;
                    if leased {
                        return Err(StoreError::Conflict("supervisor_lease_active".into()));
                    }
                } else if command.expected_connection_generation != Some(current_generation) {
                    return Err(StoreError::Conflict("endpoint_superseded".to_string()));
                }
                let next_generation = current_generation.checked_add(1).ok_or_else(|| {
                    StoreError::Conflict("Endpoint connection generation overflowed".to_string())
                })?;
                sqlx::query!(
                    "UPDATE compute_endpoints \
                     SET machine_id = $2, launch_id = $3, name = $4, status = 'disconnected', \
                         worker_limit = $5, telemetry_json = $6, connected_at = NULL, \
                         last_heartbeat_at = NULL, disconnected_at = now(), \
                         reservation_expires_at = $7, connection_owner_id = NULL, \
                         connection_generation = $8, connection_lease_expires_at = NULL, kubernetes_config = $9 \
                     WHERE id = $1",
                    existing.id,
                    &command.machine_id,
                    command.launch_id,
                    &command.name,
                    command.worker_limit,
                    &command.telemetry,
                    command.reservation_expires_at,
                    next_generation,
                    kubernetes_config,
                )
                .execute(&mut **transaction)
                .await?;
                // A rotated refresh token can follow its successor or trigger reuse
                // revocation. End both authorities when its launch is superseded.
                sqlx::query!(
                    "UPDATE compute_endpoint_credentials
                     SET revoked_at = COALESCE(revoked_at, now()), replaced_by_id = NULL
                     WHERE compute_endpoint_id = $1
                       AND (revoked_at IS NULL OR replaced_by_id IS NOT NULL)",
                    existing.id,
                )
                .execute(&mut **transaction)
                .await?;
                if command.kubernetes_config.is_some() {
                    super::kubernetes_dispatches::adopt_supervision_tx(
                        transaction,
                        existing.id,
                        next_generation,
                    )
                    .await?;
                }
                super::session_process_sessions::terminalize_superseded_generation_tx(
                    transaction,
                    existing.id,
                    current_generation,
                )
                .await?;
                (existing.id, Some(current_generation))
            }
        }
    };
    Ok((endpoint_id, superseded_connection_generation))
}

pub async fn get_compute_endpoint(
    pool: &PgPool,
    compute_endpoint_id: Uuid,
) -> Result<ComputeEndpointRow, StoreError> {
    let row = athena_core_control_service::query_as_checked!(
        ComputeEndpointRow,
        "SELECT endpoint.id, endpoint.compute_pool_id, endpoint.compute_identity_id, \
         endpoint.enrolled_by_user_id, compute_pool.lab_id, lab.team_id, endpoint.kind, \
         endpoint.machine_id, endpoint.name, endpoint.status, endpoint.worker_limit, \
         endpoint.telemetry_json, endpoint.connected_at, endpoint.reservation_expires_at, \
         endpoint.last_heartbeat_at, endpoint.disconnected_at, endpoint.revoked_at, \
         endpoint.connection_owner_id, endpoint.connection_generation, \
         endpoint.connection_lease_expires_at, endpoint.created_at FROM compute_endpoints endpoint \
         JOIN compute_pools compute_pool ON compute_pool.id = endpoint.compute_pool_id \
         JOIN labs lab ON lab.id = compute_pool.lab_id WHERE endpoint.id = $1",
        compute_endpoint_id,
    )
    .fetch_optional(pool)
    .await?;
    row.ok_or(StoreError::NotFound {
        entity: "ComputeEndpoint",
        id: compute_endpoint_id,
    })
}

pub(super) async fn get_compute_endpoint_tx(
    transaction: &mut Transaction<'_, Postgres>,
    compute_endpoint_id: Uuid,
) -> Result<ComputeEndpointRow, StoreError> {
    athena_core_control_service::query_as_checked!(
        ComputeEndpointRow,
        "SELECT endpoint.id, endpoint.compute_pool_id, endpoint.compute_identity_id, \
         endpoint.enrolled_by_user_id, compute_pool.lab_id, lab.team_id, endpoint.kind, \
         endpoint.machine_id, endpoint.name, endpoint.status, endpoint.worker_limit, \
         endpoint.telemetry_json, endpoint.connected_at, endpoint.reservation_expires_at, \
         endpoint.last_heartbeat_at, endpoint.disconnected_at, endpoint.revoked_at, \
         endpoint.connection_owner_id, endpoint.connection_generation, \
         endpoint.connection_lease_expires_at, endpoint.created_at FROM compute_endpoints endpoint \
         JOIN compute_pools compute_pool ON compute_pool.id = endpoint.compute_pool_id \
         JOIN labs lab ON lab.id = compute_pool.lab_id WHERE endpoint.id = $1",
        compute_endpoint_id,
    )
    .fetch_optional(&mut **transaction)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "ComputeEndpoint",
        id: compute_endpoint_id,
    })
}

pub async fn list_compute_endpoints_for_pools(
    pool: &PgPool,
    compute_pool_ids: &[Uuid],
) -> Result<Vec<ComputeEndpointRow>, StoreError> {
    if compute_pool_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = athena_core_control_service::query_as_checked!(
        ComputeEndpointRow,
        "SELECT endpoint.id, endpoint.compute_pool_id, endpoint.compute_identity_id, \
         endpoint.enrolled_by_user_id, compute_pool.lab_id, lab.team_id, endpoint.kind, \
         endpoint.machine_id, endpoint.name, endpoint.status, endpoint.worker_limit, \
         endpoint.telemetry_json, endpoint.connected_at, endpoint.reservation_expires_at, \
         endpoint.last_heartbeat_at, endpoint.disconnected_at, endpoint.revoked_at, \
         endpoint.connection_owner_id, endpoint.connection_generation, \
         endpoint.connection_lease_expires_at, endpoint.created_at FROM compute_endpoints endpoint \
         JOIN compute_pools compute_pool ON compute_pool.id = endpoint.compute_pool_id \
         JOIN labs lab ON lab.id = compute_pool.lab_id WHERE endpoint.compute_pool_id = ANY($1) \
         ORDER BY endpoint.created_at ASC",
        compute_pool_ids,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// Endpoint rows required by the normal compute-summary tiles. The browser and
/// model retain a ten-minute offline window so a just-lost endpoint is explainable
/// without turning the summary into a historical endpoint list. Endpoints
/// with active attempts are always retained until that work resolves.
/// Callers may load a smaller diagnostic set for pending work separately.
pub async fn list_compute_summary_visible_endpoints(
    pool: &PgPool,
    compute_pool_ids: &[Uuid],
    active_compute_endpoint_ids: &[Uuid],
    recent_since: DateTime<Utc>,
) -> Result<Vec<ComputeEndpointRow>, StoreError> {
    if compute_pool_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = athena_core_control_service::query_as_checked!(
        ComputeEndpointRow,
        "SELECT endpoint.id, endpoint.compute_pool_id, endpoint.compute_identity_id, \
         endpoint.enrolled_by_user_id, compute_pool.lab_id, lab.team_id, endpoint.kind, \
         endpoint.machine_id, endpoint.name, endpoint.status, endpoint.worker_limit, \
         endpoint.telemetry_json, endpoint.connected_at, endpoint.reservation_expires_at, \
         endpoint.last_heartbeat_at, endpoint.disconnected_at, endpoint.revoked_at, \
         endpoint.connection_owner_id, endpoint.connection_generation, \
         endpoint.connection_lease_expires_at, endpoint.created_at FROM compute_endpoints endpoint \
         JOIN compute_pools compute_pool ON compute_pool.id = endpoint.compute_pool_id \
         JOIN labs lab ON lab.id = compute_pool.lab_id WHERE endpoint.compute_pool_id = ANY($1) AND (\
             endpoint.id = ANY($2) OR (\
                 endpoint.revoked_at IS NULL \
                 AND endpoint.last_heartbeat_at >= $3\
             )\
         ) ORDER BY endpoint.created_at ASC"
        ,
        compute_pool_ids,
        active_compute_endpoint_ids,
        recent_since,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

/// Minimal bounded endpoint evidence needed to explain a pending placement as
/// a known-but-offline backend. One most-recent endpoint per pool/backend is
/// sufficient for that diagnosis; the browser summary must not scan or return
/// the full historical endpoint list. Revoked endpoints are intentionally
/// excluded: they cannot become available without a fresh enrollment.
pub async fn list_compute_summary_diagnostic_endpoints(
    pool: &PgPool,
    compute_pool_ids: &[Uuid],
    backends: &[ExecutionBackend],
) -> Result<Vec<ComputeEndpointRow>, StoreError> {
    if compute_pool_ids.is_empty() || backends.is_empty() {
        return Ok(Vec::new());
    }
    let backend_names = backends
        .iter()
        .map(|backend| backend.as_str().to_owned())
        .collect::<Vec<_>>();
    let rows = athena_core_control_service::query_as_checked!(
        ComputeEndpointRow,
        "WITH diagnostic_endpoint_ids AS ( \
             SELECT DISTINCT id FROM ( \
                 SELECT DISTINCT ON (endpoint.compute_pool_id, backend.backend) endpoint.id \
                 FROM compute_endpoints endpoint \
                 JOIN compute_endpoint_backends backend \
                   ON backend.compute_endpoint_id = endpoint.id \
                 WHERE endpoint.compute_pool_id = ANY($1) \
                   AND endpoint.revoked_at IS NULL \
                   AND backend.backend = ANY($2) \
                 ORDER BY endpoint.compute_pool_id, backend.backend, \
                          endpoint.last_heartbeat_at DESC NULLS LAST, endpoint.created_at DESC \
             ) selected \
         ) \
         SELECT endpoint.id, endpoint.compute_pool_id, endpoint.compute_identity_id, \
         endpoint.enrolled_by_user_id, compute_pool.lab_id, lab.team_id, endpoint.kind, \
         endpoint.machine_id, endpoint.name, endpoint.status, endpoint.worker_limit, \
         endpoint.telemetry_json, endpoint.connected_at, endpoint.reservation_expires_at, \
         endpoint.last_heartbeat_at, endpoint.disconnected_at, endpoint.revoked_at, \
         endpoint.connection_owner_id, endpoint.connection_generation, \
         endpoint.connection_lease_expires_at, endpoint.created_at FROM compute_endpoints endpoint \
         JOIN compute_pools compute_pool ON compute_pool.id = endpoint.compute_pool_id \
         JOIN labs lab ON lab.id = compute_pool.lab_id \
         JOIN diagnostic_endpoint_ids diagnostic ON diagnostic.id = endpoint.id \
         ORDER BY endpoint.created_at ASC",
        compute_pool_ids,
        &backend_names,
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

#[derive(Debug, Clone, serde::Deserialize)]
pub struct ComputeEndpointBackendRegistration {
    pub backend: ExecutionBackend,
    pub lane_limit: Option<i32>,
}

#[derive(Debug, Clone)]
pub struct ConnectComputeEndpoint {
    pub compute_endpoint_id: Uuid,
    pub connection_owner_id: Uuid,
    pub connection_lease_expires_at: DateTime<Utc>,
    pub telemetry: serde_json::Value,
    pub worker_limit: Option<i32>,
    pub backends: Vec<ComputeEndpointBackendRegistration>,
    pub live_endpoint_limit_per_team: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ConnectComputeEndpointOutcome {
    pub endpoint: ComputeEndpointRow,
    pub backends: Vec<ComputeEndpointBackendRow>,
}

pub async fn connect_compute_endpoint(
    pool: &PgPool,
    command: ConnectComputeEndpoint,
) -> Result<ConnectComputeEndpointOutcome, StoreError> {
    let mut transaction = pool.begin().await?;
    let outcome = connect_compute_endpoint_tx(&mut transaction, &command).await?;
    transaction.commit().await?;
    Ok(outcome)
}

async fn connect_compute_endpoint_tx(
    transaction: &mut Transaction<'_, Postgres>,
    command: &ConnectComputeEndpoint,
) -> Result<ConnectComputeEndpointOutcome, StoreError> {
    if command.connection_lease_expires_at <= Utc::now() {
        return Err(StoreError::Validation(
            "connection_lease_expires_at must be in the future".to_string(),
        ));
    }
    let endpoint = athena_core_control_service::query_as_checked!(
        (String, String, Uuid, Option<i32>, Option<DateTime<Utc>>),
        "SELECT endpoint.kind, endpoint.status, lab.team_id, endpoint.worker_limit, \
                endpoint.last_heartbeat_at \
         FROM compute_endpoints endpoint \
         JOIN compute_pools compute_pool ON compute_pool.id = endpoint.compute_pool_id \
         JOIN labs lab ON lab.id = compute_pool.lab_id \
         WHERE endpoint.id = $1 AND endpoint.revoked_at IS NULL FOR UPDATE OF endpoint",
        command.compute_endpoint_id
    )
    .fetch_optional(&mut **transaction)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "ComputeEndpoint",
        id: command.compute_endpoint_id,
    })?;
    let (kind, status, team_id, persisted_worker_limit, last_heartbeat_at) = endpoint;
    if status
        .parse::<athena_core_control::ComputeEndpointStatus>()
        .is_err()
    {
        return Err(StoreError::Conflict(
            "Compute endpoint cannot enter connected state".to_string(),
        ));
    }
    validate_endpoint_capacity(&kind, command.worker_limit, &command.backends)?;
    if persisted_worker_limit != command.worker_limit {
        return Err(StoreError::Conflict(
            "compute endpoint worker_limit is immutable after enrollment".to_string(),
        ));
    }
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        format!("team-live-{kind}-endpoint-admission:{team_id}")
    )
    .execute(&mut **transaction)
    .await?;
    if let Some(limit) = command.live_endpoint_limit_per_team {
        if limit < 1 {
            return Err(StoreError::Validation(
                "live_endpoint_limit_per_team must be positive".to_string(),
            ));
        }
        let current: i64 = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"value!\" FROM compute_endpoints endpoint \
             JOIN compute_pools compute_pool ON compute_pool.id = endpoint.compute_pool_id \
             JOIN labs lab ON lab.id = compute_pool.lab_id \
             WHERE lab.team_id = $1 AND endpoint.kind = $2 \
               AND endpoint.status = 'connected' AND endpoint.revoked_at IS NULL \
               AND endpoint.id <> $3",
            team_id,
            &kind,
            command.compute_endpoint_id
        )
        .fetch_one(&mut **transaction)
        .await?;
        if current >= limit {
            return Err(StoreError::LimitExceeded {
                resource: if kind == "daemon" {
                    "live_daemon_endpoint"
                } else {
                    "live_runner_endpoint"
                },
                scope: "team",
                limit,
            });
        }
    }
    let now = Utc::now();
    let backends = reconcile_compute_endpoint_backends_tx(
        transaction,
        command.compute_endpoint_id,
        &command.backends,
        now,
        last_heartbeat_at.is_none(),
    )
    .await?;
    // One endpoint represents one process launch. Repeated enrollment for the
    // same endpoint is a retry of that launch, so it must retain the same
    // externally visible generation instead of fencing itself.
    sqlx::query!(
        "UPDATE compute_endpoints SET status = 'connected', telemetry_json = $2, \
             connected_at = COALESCE(connected_at, $3), \
             last_heartbeat_at = $3, reservation_expires_at = NULL, \
             disconnected_at = NULL, \
             connection_owner_id = COALESCE(connection_owner_id, $4), \
             connection_generation = COALESCE(connection_generation, 1), \
             connection_lease_expires_at = COALESCE(connection_lease_expires_at, $5) \
         WHERE id = $1",
        command.compute_endpoint_id,
        &command.telemetry,
        now,
        command.connection_owner_id,
        command.connection_lease_expires_at
    )
    .execute(&mut **transaction)
    .await?;
    let endpoint = get_compute_endpoint_tx(transaction, command.compute_endpoint_id).await?;
    Ok(ConnectComputeEndpointOutcome { endpoint, backends })
}

/// Resume or move the transport lease for one endpoint generation onto the
/// control-api process that accepted its typed endpoint stream. The externally
/// visible connection generation does not change: reconnecting the same
/// endpoint process keeps its in-flight attempt fence, while the internal
/// owner prevents a superseded control-api replica from renewing the lease.
pub async fn adopt_compute_endpoint_connection(
    pool: &PgPool,
    compute_endpoint_id: Uuid,
    connection_generation: i64,
    connection_owner_id: Uuid,
    connection_lease_expires_at: DateTime<Utc>,
) -> Result<ComputeEndpointRow, StoreError> {
    if connection_generation < 1 {
        return Err(StoreError::Validation(
            "connection_generation must be positive".to_owned(),
        ));
    }
    if connection_lease_expires_at <= Utc::now() {
        return Err(StoreError::Validation(
            "connection_lease_expires_at must be in the future".to_owned(),
        ));
    }
    let mut transaction = pool.begin().await?;
    let updated = sqlx::query!(
        "UPDATE compute_endpoints SET status = 'connected', disconnected_at = NULL, \
             connection_owner_id = $3, connection_lease_expires_at = $4 \
         WHERE id = $1 AND connection_generation = $2 \
           AND status IN ('connected', 'disconnected') AND revoked_at IS NULL",
        compute_endpoint_id,
        connection_generation,
        connection_owner_id,
        connection_lease_expires_at
    )
    .execute(&mut *transaction)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::coded_conflict(
            super::StoreConflictKind::EndpointSessionSuperseded,
        ));
    }
    let endpoint = get_compute_endpoint_tx(&mut transaction, compute_endpoint_id).await?;
    // The generation-fenced heartbeat reconnects only the backend declarations
    // accepted for this launch. Adoption must not revive historical lanes.
    transaction.commit().await?;
    Ok(endpoint)
}

/// Count non-terminal work after the affected endpoints have been locked.
/// Dispatch takes a shared endpoint lock, so callers that take the exclusive
/// lock first cannot revoke capacity underneath a newly claimed attempt.
pub(super) async fn nonterminal_attempt_count_for_endpoints_tx(
    transaction: &mut Transaction<'_, Postgres>,
    compute_endpoint_ids: &[Uuid],
) -> Result<i64, StoreError> {
    if compute_endpoint_ids.is_empty() {
        return Ok(0);
    }
    sqlx::query_scalar!(
        "SELECT count(*)::bigint AS \"value!\" FROM execution_attempts \
         WHERE compute_endpoint_id = ANY($1) \
           AND status NOT IN ('succeeded', 'failed', 'skipped', 'killed') \
           AND dispatch_id IS NOT NULL",
        compute_endpoint_ids
    )
    .fetch_one(&mut **transaction)
    .await
    .map_err(StoreError::from)
}

/// Revoke one or more durable endpoints and every live capability derived
/// from them. Endpoint rows and their last connection generation remain as
/// durable history; runtime credentials, backend lanes, and materialization
/// bindings stop being usable in the same transaction.
pub(super) async fn revoke_compute_endpoints_tx(
    transaction: &mut Transaction<'_, Postgres>,
    compute_endpoint_ids: &[Uuid],
    revoked_at: DateTime<Utc>,
) -> Result<u64, StoreError> {
    if compute_endpoint_ids.is_empty() {
        return Ok(0);
    }
    let updated = sqlx::query!(
        "UPDATE compute_endpoints SET status = 'revoked', \
             revoked_at = COALESCE(revoked_at, $2), \
             disconnected_at = COALESCE(disconnected_at, $2), \
             reservation_expires_at = NULL, connection_owner_id = NULL, \
             connection_lease_expires_at = NULL WHERE id = ANY($1)",
        compute_endpoint_ids,
        revoked_at
    )
    .execute(&mut **transaction)
    .await?;
    sqlx::query!(
        "UPDATE compute_endpoint_credentials SET revoked_at = COALESCE(revoked_at, $2) \
         WHERE compute_endpoint_id = ANY($1)",
        compute_endpoint_ids,
        revoked_at
    )
    .execute(&mut **transaction)
    .await?;
    sqlx::query!(
        "UPDATE compute_endpoint_backends SET status = 'disconnected', \
             disconnected_at = COALESCE(disconnected_at, $2) \
         WHERE compute_endpoint_id = ANY($1) AND status = 'connected'",
        compute_endpoint_ids,
        revoked_at
    )
    .execute(&mut **transaction)
    .await?;
    sqlx::query!(
        "UPDATE context_materialization_bindings \
         SET binding_state = 'released', released_at = COALESCE(released_at, $2) \
         WHERE compute_endpoint_id = ANY($1) AND binding_state = 'active'",
        compute_endpoint_ids,
        revoked_at
    )
    .execute(&mut **transaction)
    .await?;
    Ok(updated.rows_affected())
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ComputeEndpointBackendRow {
    pub id: Uuid,
    pub compute_endpoint_id: Uuid,
    pub backend: ExecutionBackend,
    pub status: String,
    pub lane_limit: Option<i32>,
    pub last_heartbeat_at: Option<DateTime<Utc>>,
    pub disconnected_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

struct BackendDbRow {
    id: Uuid,
    compute_endpoint_id: Uuid,
    backend: String,
    status: String,
    lane_limit: Option<i32>,
    last_heartbeat_at: Option<DateTime<Utc>>,
    disconnected_at: Option<DateTime<Utc>>,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct ComputeSummaryBackendRow {
    pub backend: ComputeEndpointBackendRow,
    pub capabilities: Option<athena_core_control::RunnerCapabilities>,
}

struct ComputeSummaryBackendDbRow {
    id: Uuid,
    compute_endpoint_id: Uuid,
    backend: String,
    status: String,
    lane_limit: Option<i32>,
    last_heartbeat_at: Option<DateTime<Utc>>,
    disconnected_at: Option<DateTime<Utc>>,
    created_at: DateTime<Utc>,
    runner_capabilities: Option<serde_json::Value>,
    runner_capabilities_connection_generation: Option<i64>,
    endpoint_connection_generation: Option<i64>,
}

fn backend_from_db(row: BackendDbRow) -> Result<ComputeEndpointBackendRow, StoreError> {
    let backend = ExecutionBackend::parse(&row.backend).ok_or_else(|| {
        StoreError::Conflict(format!(
            "stored compute backend '{}' is invalid",
            row.backend
        ))
    })?;
    Ok(ComputeEndpointBackendRow {
        id: row.id,
        compute_endpoint_id: row.compute_endpoint_id,
        backend,
        status: row.status,
        lane_limit: row.lane_limit,
        last_heartbeat_at: row.last_heartbeat_at,
        disconnected_at: row.disconnected_at,
        created_at: row.created_at,
    })
}

fn compute_summary_backend_from_db(
    row: ComputeSummaryBackendDbRow,
) -> Result<ComputeSummaryBackendRow, StoreError> {
    let backend = ExecutionBackend::parse(&row.backend).ok_or_else(|| {
        StoreError::Conflict(format!(
            "stored compute backend '{}' is invalid",
            row.backend
        ))
    })?;
    let capabilities = if backend == ExecutionBackend::Process
        && row
            .status
            .parse::<athena_core_control::ComputeEndpointStatus>()
            .ok()
            == Some(athena_core_control::ComputeEndpointStatus::Connected)
        && row.endpoint_connection_generation.is_some()
    {
        Some(athena_core_control::RunnerCapabilities::Process)
    } else if row.runner_capabilities_connection_generation == row.endpoint_connection_generation
        && row.endpoint_connection_generation.is_some()
    {
        row.runner_capabilities
            .map(|value| {
                serde_json::from_value::<athena_core_control::RunnerCapabilities>(value).map_err(
                    |error| {
                        StoreError::Conflict(format!(
                            "stored runner capabilities for backend {} are invalid: {error}",
                            row.id
                        ))
                    },
                )
            })
            .transpose()?
    } else {
        None
    };
    if capabilities
        .as_ref()
        .is_some_and(|capabilities| capabilities.backend() != backend)
    {
        return Err(StoreError::Conflict(format!(
            "stored runner capabilities for backend {} do not match '{}'",
            row.id,
            backend.as_str()
        )));
    }
    let backend = backend_from_db(BackendDbRow {
        id: row.id,
        compute_endpoint_id: row.compute_endpoint_id,
        backend: row.backend,
        status: row.status,
        lane_limit: row.lane_limit,
        last_heartbeat_at: row.last_heartbeat_at,
        disconnected_at: row.disconnected_at,
        created_at: row.created_at,
    })?;
    Ok(ComputeSummaryBackendRow {
        backend,
        capabilities,
    })
}

pub(super) fn validate_backend_registrations(
    backends: &[ComputeEndpointBackendRegistration],
) -> Result<(), StoreError> {
    let mut seen = std::collections::HashSet::new();
    for backend in backends {
        if !seen.insert(backend.backend) {
            return Err(StoreError::Validation(format!(
                "Duplicate compute endpoint backend '{}'",
                backend.backend.as_str()
            )));
        }
        if backend.lane_limit.is_some_and(|limit| limit < 1) {
            return Err(StoreError::Validation(format!(
                "Backend '{}' lane_limit must be positive",
                backend.backend.as_str()
            )));
        }
    }
    Ok(())
}

pub(super) fn validate_endpoint_capacity(
    kind: &str,
    worker_limit: Option<i32>,
    backends: &[ComputeEndpointBackendRegistration],
) -> Result<(), StoreError> {
    validate_backend_registrations(backends)?;
    if worker_limit.is_some_and(|limit| limit < 0) {
        return Err(StoreError::Validation(
            "worker_limit must be non-negative".to_string(),
        ));
    }
    let valid = match kind {
        "daemon" if worker_limit == Some(0) => backends.is_empty(),
        "daemon" => backends.len() == 1 && backends[0].backend == ExecutionBackend::Process,
        "runner" => {
            worker_limit != Some(0)
                && !backends.is_empty()
                && backends
                    .iter()
                    .all(|backend| backend.backend.is_container())
        }
        _ => false,
    };
    if !valid {
        return Err(StoreError::Validation(match (kind, worker_limit) {
            ("daemon", Some(0)) => {
                "Authoring-only daemon endpoints cannot advertise compute backends".to_string()
            }
            ("daemon", _) => {
                "Compute-capable daemon endpoints require exactly the process backend".to_string()
            }
            ("runner", _) => {
                "Runner endpoints require positive or unbounded capacity and at least one docker or kubernetes backend".to_string()
            }
            _ => format!("Unsupported compute endpoint kind '{kind}'"),
        }));
    }
    Ok(())
}

pub(super) async fn reconcile_compute_endpoint_backends_tx(
    transaction: &mut Transaction<'_, Postgres>,
    compute_endpoint_id: Uuid,
    backends: &[ComputeEndpointBackendRegistration],
    observed_at: DateTime<Utc>,
    allow_reconfiguration: bool,
) -> Result<Vec<ComputeEndpointBackendRow>, StoreError> {
    validate_backend_registrations(backends)?;
    let backend_names: Vec<String> = backends
        .iter()
        .map(|backend| backend.backend.as_str().to_owned())
        .collect();
    let persisted = sqlx::query!(
        r#"
        SELECT backend.backend AS "backend!", backend.lane_limit
        FROM compute_endpoint_backends backend
        JOIN compute_endpoints endpoint ON endpoint.id = backend.compute_endpoint_id
        WHERE backend.compute_endpoint_id = $1
          AND (
            backend.status = 'connected'
            OR backend.runner_capabilities_connection_generation = endpoint.connection_generation
            OR (
              endpoint.last_heartbeat_at IS NOT NULL
              AND backend.last_heartbeat_at = endpoint.last_heartbeat_at
            )
          )
        ORDER BY backend.backend
        FOR UPDATE OF backend
        "#,
        compute_endpoint_id,
    )
    .fetch_all(&mut **transaction)
    .await?;
    if !allow_reconfiguration
        && (persisted.len() != backends.len()
            || persisted.iter().any(|row| {
                backends.iter().all(|registration| {
                    registration.backend.as_str() != row.backend
                        || registration.lane_limit != row.lane_limit
                })
            }))
    {
        return Err(StoreError::Conflict(
            "compute endpoint backend set and lane limits cannot change within one connection generation"
                .to_string(),
        ));
    }
    if allow_reconfiguration {
        sqlx::query!(
            "UPDATE compute_endpoint_backends \
             SET status = 'disconnected', disconnected_at = $3 \
             WHERE compute_endpoint_id = $1 AND NOT (backend = ANY($2)) \
               AND status = 'connected'",
            compute_endpoint_id,
            &backend_names,
            observed_at
        )
        .execute(&mut **transaction)
        .await?;
    }
    for backend in backends {
        sqlx::query!(
            "INSERT INTO compute_endpoint_backends \
                 (id, compute_endpoint_id, backend, status, lane_limit, \
                  last_heartbeat_at, disconnected_at, created_at) \
             VALUES ($1, $2, $3, 'connected', $4, $5, NULL, $5) \
             ON CONFLICT (compute_endpoint_id, backend) DO UPDATE SET \
                 status = 'connected', lane_limit = EXCLUDED.lane_limit, \
                 last_heartbeat_at = EXCLUDED.last_heartbeat_at, disconnected_at = NULL",
            Uuid::new_v4(),
            compute_endpoint_id,
            backend.backend.as_str(),
            backend.lane_limit,
            observed_at
        )
        .execute(&mut **transaction)
        .await?;
    }
    let rows = sqlx::query_as!(
        BackendDbRow,
        "SELECT id, compute_endpoint_id, backend, status, lane_limit, \
                last_heartbeat_at, disconnected_at, created_at \
         FROM compute_endpoint_backends WHERE compute_endpoint_id = $1 \
           AND backend = ANY($2) \
         ORDER BY backend ASC",
        compute_endpoint_id,
        &backend_names
    )
    .fetch_all(&mut **transaction)
    .await?;
    rows.into_iter().map(backend_from_db).collect()
}

pub async fn list_compute_endpoint_backends(
    pool: &PgPool,
    compute_endpoint_ids: &[Uuid],
) -> Result<Vec<ComputeEndpointBackendRow>, StoreError> {
    if compute_endpoint_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_as!(
        BackendDbRow,
        "SELECT id, compute_endpoint_id, backend, status, lane_limit, \
                last_heartbeat_at, disconnected_at, created_at \
         FROM compute_endpoint_backends WHERE compute_endpoint_id = ANY($1) \
         ORDER BY created_at ASC",
        compute_endpoint_ids
    )
    .fetch_all(pool)
    .await?;
    rows.into_iter().map(backend_from_db).collect()
}

/// Backends declared by the endpoint's current connection generation. Rows
/// removed by a later launch remain durable history, but cannot participate in
/// the typed transport handshake. A current lane stays identifiable across a
/// transient disconnect through its generation-fenced capabilities or its
/// last exact endpoint heartbeat.
pub async fn list_compute_endpoint_connection_backends(
    pool: &PgPool,
    compute_endpoint_ids: &[Uuid],
) -> Result<Vec<ComputeEndpointBackendRow>, StoreError> {
    if compute_endpoint_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_as!(
        BackendDbRow,
        "SELECT backend.id, backend.compute_endpoint_id, backend.backend, backend.status, \
                backend.lane_limit, backend.last_heartbeat_at, backend.disconnected_at, \
                backend.created_at \
         FROM compute_endpoint_backends backend \
         JOIN compute_endpoints endpoint ON endpoint.id = backend.compute_endpoint_id \
         WHERE backend.compute_endpoint_id = ANY($1) AND ( \
             backend.status = 'connected' \
             OR backend.runner_capabilities_connection_generation = endpoint.connection_generation \
             OR (endpoint.last_heartbeat_at IS NOT NULL \
                 AND backend.last_heartbeat_at = endpoint.last_heartbeat_at) \
         ) ORDER BY backend.created_at ASC",
        compute_endpoint_ids
    )
    .fetch_all(pool)
    .await?;
    rows.into_iter().map(backend_from_db).collect()
}

/// Persist the validated, generation-fenced resource capabilities advertised
/// by one live endpoint handshake. Capabilities describe a backend lane; they
/// are not an attempt placement decision. Within one endpoint generation they
/// are immutable so a previously admitted descendant reservation cannot
/// silently lose its compatibility guarantee.
pub async fn record_compute_endpoint_backend_capabilities(
    pool: &PgPool,
    compute_endpoint_id: Uuid,
    connection_generation: i64,
    declarations: &[(Uuid, athena_core_control::RunnerCapabilities)],
) -> Result<(), StoreError> {
    if connection_generation < 1 {
        return Err(StoreError::Validation(
            "compute endpoint capability generation must be positive".to_string(),
        ));
    }
    if declarations.is_empty() {
        // Authoring-only sync endpoints intentionally have no execution
        // backends. Their exact empty capability set needs no durable rows.
        return Ok(());
    }
    let mut seen = std::collections::HashSet::new();
    let mut transaction = pool.begin().await?;
    let live_generation = sqlx::query_scalar!(
        r#"
        SELECT connection_generation AS "connection_generation!"
        FROM compute_endpoints
        WHERE id = $1
          AND status = 'connected'
          AND revoked_at IS NULL
          AND connection_generation = $2
          AND connection_lease_expires_at > now()
        FOR SHARE
        "#,
        compute_endpoint_id,
        connection_generation,
    )
    .fetch_optional(&mut *transaction)
    .await?;
    if live_generation.is_none() {
        return Err(StoreError::Conflict(
            "compute endpoint capability declaration is stale".to_string(),
        ));
    }

    for (compute_endpoint_backend_id, capabilities) in declarations {
        if !seen.insert(*compute_endpoint_backend_id) {
            return Err(StoreError::Validation(format!(
                "compute endpoint backend {compute_endpoint_backend_id} was declared more than once"
            )));
        }
        let expected_backend = match capabilities {
            athena_core_control::RunnerCapabilities::Process => ExecutionBackend::Process,
            athena_core_control::RunnerCapabilities::Docker { .. } => ExecutionBackend::Docker,
            athena_core_control::RunnerCapabilities::Kubernetes { .. } => {
                ExecutionBackend::Kubernetes
            }
        };
        let persisted = sqlx::query!(
            r#"
            SELECT backend AS "backend!",
                   runner_capabilities,
                   runner_capabilities_connection_generation
            FROM compute_endpoint_backends
            WHERE id = $1
              AND compute_endpoint_id = $2
              AND status = 'connected'
            FOR UPDATE
            "#,
            compute_endpoint_backend_id,
            compute_endpoint_id,
        )
        .fetch_optional(&mut *transaction)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "ComputeEndpointBackend",
            id: *compute_endpoint_backend_id,
        })?;
        if ExecutionBackend::parse(&persisted.backend) != Some(expected_backend) {
            return Err(StoreError::Validation(format!(
                "runner capabilities kind '{}' does not match backend '{}'",
                expected_backend.as_str(),
                persisted.backend
            )));
        }
        let value = serde_json::to_value(capabilities).map_err(|error| {
            StoreError::Internal(format!(
                "failed to serialize runner capabilities for backend {compute_endpoint_backend_id}: {error}"
            ))
        })?;
        match (
            persisted.runner_capabilities,
            persisted.runner_capabilities_connection_generation,
        ) {
            (None, None) => {
                sqlx::query!(
                    r#"
                    UPDATE compute_endpoint_backends
                    SET runner_capabilities = $2,
                        runner_capabilities_connection_generation = $3
                    WHERE id = $1
                    "#,
                    compute_endpoint_backend_id,
                    value,
                    connection_generation,
                )
                .execute(&mut *transaction)
                .await?;
            }
            (Some(current), Some(generation))
                if generation == connection_generation && current == value => {}
            (Some(_), Some(generation)) if generation < connection_generation => {
                sqlx::query!(
                    r#"
                    UPDATE compute_endpoint_backends
                    SET runner_capabilities = $2,
                        runner_capabilities_connection_generation = $3
                    WHERE id = $1
                    "#,
                    compute_endpoint_backend_id,
                    value,
                    connection_generation,
                )
                .execute(&mut *transaction)
                .await?;
            }
            _ => {
                return Err(StoreError::Conflict(format!(
                    "compute endpoint backend {compute_endpoint_backend_id} capabilities changed within one connection generation"
                )));
            }
        }
    }
    transaction.commit().await?;
    Ok(())
}

/// Backend rows needed by a canonical compute summary. This is intentionally
/// narrower than `list_compute_endpoint_backends`: tiles need backend
/// declarations for visible endpoints, while waiting-run diagnosis needs only
/// the requested backend names for otherwise-hidden endpoints.
pub async fn list_compute_summary_backends(
    pool: &PgPool,
    compute_endpoint_ids: &[Uuid],
    visible_compute_endpoint_ids: &[Uuid],
    active_compute_endpoint_backend_ids: &[Uuid],
    diagnostic_backends: &[ExecutionBackend],
) -> Result<Vec<ComputeSummaryBackendRow>, StoreError> {
    if compute_endpoint_ids.is_empty() {
        return Ok(Vec::new());
    }
    let diagnostic_backend_names = diagnostic_backends
        .iter()
        .map(|backend| backend.as_str().to_owned())
        .collect::<Vec<_>>();
    let rows = sqlx::query_as!(
        ComputeSummaryBackendDbRow,
        "SELECT backend.id, backend.compute_endpoint_id, backend.backend, backend.status, \
                backend.lane_limit, backend.last_heartbeat_at, backend.disconnected_at, \
                backend.created_at, backend.runner_capabilities, \
                backend.runner_capabilities_connection_generation, \
                endpoint.connection_generation AS endpoint_connection_generation \
         FROM compute_endpoint_backends backend \
         JOIN compute_endpoints endpoint ON endpoint.id = backend.compute_endpoint_id \
         WHERE backend.compute_endpoint_id = ANY($1) AND (\
             backend.compute_endpoint_id = ANY($2) \
             OR backend.id = ANY($3) \
             OR backend.backend = ANY($4)\
         ) ORDER BY backend.created_at ASC",
        compute_endpoint_ids,
        visible_compute_endpoint_ids,
        active_compute_endpoint_backend_ids,
        &diagnostic_backend_names
    )
    .fetch_all(pool)
    .await?;
    rows.into_iter()
        .map(compute_summary_backend_from_db)
        .collect()
}

#[cfg(test)]
mod tests;
