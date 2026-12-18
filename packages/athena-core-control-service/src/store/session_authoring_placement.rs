//! Canonical per-user session policy and endpoint eligibility for authoring.
//!
//! This module owns the interpretation of a missing session-user row as
//! `AnyVisible` version zero, exact-pool admission, policy CAS, and the durable
//! endpoint facts that every future authoring-placement consumer uses. It does
//! not choose workflow execution capacity and does not register bindings.

use athena_core_control::authoring_placement::{
    choose_new_authoring_target, AuthoringPlacementCandidate, AuthoringPlacementScope,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::BTreeSet;
use uuid::Uuid;

use super::{
    authorization::AuthorizationService,
    session_api_authority::{self, SessionApiPrincipal},
    session_idempotency::{self, LedgerIdentity},
    session_lifecycle, StoreError,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetSessionAuthoringPool {
    pub lab_id: Uuid,
    pub session_id: Uuid,
    pub user_id: Uuid,
    pub selected_compute_pool_id: Option<Uuid>,
    pub expected_version: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SetSessionAuthoringPoolOutcome {
    pub scope: AuthoringPlacementScope,
    pub changed: bool,
}

#[derive(Debug, Clone)]
pub struct SetPublicSessionAuthoringPool {
    pub principal: SessionApiPrincipal,
    pub session_id: Uuid,
    pub selected_compute_pool_id: Option<Uuid>,
    pub expected_version: i32,
    pub idempotency_key: String,
    pub request_digest: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublicSessionAuthoringPoolPreflight {
    pub lab_id: Uuid,
    pub principal_user_id: Uuid,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SetPublicSessionAuthoringPoolOutcome {
    pub lab_id: Uuid,
    pub session_id: Uuid,
    pub principal_user_id: Uuid,
    pub changed: bool,
    pub idempotent_replay: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct PublicSessionAuthoringPoolReplay {
    session_id: Uuid,
}

/// One live authoring endpoint joined to one required workspace mount.
///
/// Batch callers group these rows by endpoint when one daemon mounts multiple
/// requested workspaces.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct EligibleAuthoringEndpoint {
    pub compute_endpoint_id: Uuid,
    pub compute_endpoint_name: String,
    pub machine_id: String,
    pub compute_pool_id: Uuid,
    pub compute_pool_scope: String,
    pub compute_pool_name: String,
    pub workspace_id: Uuid,
    pub connection_generation: i64,
    pub repository_mount_path: String,
    pub repository_remote_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct EligibleAuthoringBinding {
    pub materialization_binding_id: Uuid,
    pub compute_endpoint_id: Uuid,
    pub connection_generation: i64,
    pub binding_kind: String,
    pub materialized_path: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthoringPlacementTargetKind {
    PreferredBinding,
    ExistingBinding,
    NewEndpoint,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthoringPlacementTarget {
    pub endpoint: EligibleAuthoringEndpoint,
    pub kind: AuthoringPlacementTargetKind,
}

fn scope_from_row(row: Option<(Option<Uuid>, i32)>) -> Result<AuthoringPlacementScope, StoreError> {
    match row {
        Some((selected_compute_pool_id, version)) => {
            AuthoringPlacementScope::new(selected_compute_pool_id, version)
                .map_err(|error| StoreError::Conflict(error.to_string()))
        }
        None => Ok(AuthoringPlacementScope::ABSENT_ANY_VISIBLE),
    }
}

async fn require_session_member_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<(), StoreError> {
    session_lifecycle::lock_visible_active_session(tx, lab_id, session_id).await?;
    let is_member = sqlx::query_scalar!(
        "SELECT EXISTS( \
             SELECT 1 FROM effective_lab_members \
             WHERE lab_id = $1 AND user_id = $2 \
         ) AS \"value!\"",
        lab_id,
        user_id
    )
    .fetch_one(&mut **tx)
    .await?;
    if !is_member {
        return Err(StoreError::NotFound {
            entity: "Session",
            id: session_id,
        });
    }
    Ok(())
}

/// Read one caller's policy without upgrading shared session or attachment
/// locks held by projection and candidate-list consumers.
pub(crate) async fn read_authoring_placement_scope_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<AuthoringPlacementScope, StoreError> {
    let visible = sqlx::query_scalar!(
        "SELECT EXISTS( \
             SELECT 1 FROM athena_sessions session \
             JOIN effective_lab_members member \
               ON member.lab_id = session.lab_id AND member.user_id = $3 \
             WHERE session.id = $1 AND session.lab_id = $2 \
               AND session.archived_at IS NULL \
               AND session.archive_operation_id IS NULL \
         ) AS \"value!\"",
        session_id,
        lab_id,
        user_id
    )
    .fetch_one(&mut **tx)
    .await?;
    if !visible {
        return Err(StoreError::NotFound {
            entity: "Session",
            id: session_id,
        });
    }
    let row = athena_core_control_service::query_as_checked!(
        (Option<Uuid>, i32),
        "SELECT authoring_compute_pool_id, authoring_pool_version \
         FROM session_user_states \
         WHERE session_id = $1 AND user_id = $2",
        session_id,
        user_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    scope_from_row(row)
}

/// Load and lock one caller's current policy.
///
/// A user who has no durable row has the canonical `AnyVisible`/version-zero
/// scope. The active session and membership locks make a later insert/CAS safe
/// without creating a row during reads.
pub(crate) async fn lock_authoring_placement_scope_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<AuthoringPlacementScope, StoreError> {
    require_session_member_tx(tx, lab_id, session_id, user_id).await?;
    lock_stored_authoring_placement_scope_tx(tx, session_id, user_id).await
}

/// The caller must hold the session lock. Checkout ownership transfers use the
/// stored policy even for archived sessions whose attachments retain references.
pub(crate) async fn lock_stored_authoring_placement_scope_tx(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<AuthoringPlacementScope, StoreError> {
    let row = athena_core_control_service::query_as_checked!(
        (Option<Uuid>, i32),
        "SELECT authoring_compute_pool_id, authoring_pool_version \
         FROM session_user_states \
         WHERE session_id = $1 AND user_id = $2 \
         FOR UPDATE",
        session_id,
        user_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    scope_from_row(row)
}

pub async fn authoring_placement_scope(
    pool: &PgPool,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<AuthoringPlacementScope, StoreError> {
    let mut tx = pool.begin().await?;
    let scope = read_authoring_placement_scope_tx(&mut tx, lab_id, session_id, user_id).await?;
    tx.commit().await?;
    Ok(scope)
}

/// Resolve one caller's policy and eligible mounted endpoints in one durable
/// snapshot for API consumers that do not own a store transaction.
pub async fn eligible_authoring_endpoint_mounts(
    pool: &PgPool,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    workspace_ids: &[Uuid],
) -> Result<(AuthoringPlacementScope, Vec<EligibleAuthoringEndpoint>), StoreError> {
    let mut tx = pool.begin().await?;
    let scope = read_authoring_placement_scope_tx(&mut tx, lab_id, session_id, user_id).await?;
    let endpoints =
        eligible_authoring_endpoint_mounts_tx(&mut tx, lab_id, user_id, workspace_ids, scope)
            .await?;
    tx.commit().await?;
    Ok((scope, endpoints))
}

/// Validate and share-lock one exact selected pool.
///
/// Lab pools are visible to all current lab members; personal pools are visible
/// only to their owner. Retirement removes both kinds from new policy choices.
pub async fn validate_selected_authoring_pool_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    user_id: Uuid,
    pool_id: Uuid,
) -> Result<(), StoreError> {
    let selected = sqlx::query_scalar!(
        "SELECT pool.id \
         FROM compute_pools pool \
         JOIN effective_lab_members member \
           ON member.lab_id = pool.lab_id AND member.user_id = $2 \
         WHERE pool.id = $1 AND pool.lab_id = $3 \
           AND pool.retired_at IS NULL \
           AND (pool.scope = 'lab' OR \
                (pool.scope = 'personal' AND pool.owner_user_id = $2)) \
         FOR SHARE OF pool",
        pool_id,
        user_id,
        lab_id
    )
    .fetch_optional(&mut **tx)
    .await?;
    if selected.is_none() {
        return Err(StoreError::Validation(
            "selected authoring compute pool is unavailable".to_string(),
        ));
    }
    Ok(())
}

pub async fn require_current_authoring_placement_scope_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    expected: AuthoringPlacementScope,
) -> Result<(), StoreError> {
    let current = lock_authoring_placement_scope_tx(tx, lab_id, session_id, user_id).await?;
    if current != expected {
        return Err(StoreError::Conflict(
            "authoring pool selection changed during placement".to_string(),
        ));
    }
    Ok(())
}

pub async fn set_session_authoring_pool(
    pool: &PgPool,
    command: SetSessionAuthoringPool,
) -> Result<SetSessionAuthoringPoolOutcome, StoreError> {
    validate_expected_version(command.expected_version)?;
    let mut tx = pool.begin().await?;
    let outcome = set_session_authoring_pool_tx(&mut tx, &command).await?;
    tx.commit().await?;
    Ok(outcome)
}

/// Apply a caller-private human authoring-pool mutation under the same
/// transaction that proves current Session authority.
pub async fn set_private_session_authoring_pool(
    pool: &PgPool,
    authorization: &AuthorizationService,
    command: SetSessionAuthoringPool,
) -> Result<SetSessionAuthoringPoolOutcome, StoreError> {
    validate_expected_version(command.expected_version)?;
    let mut tx = pool.begin().await?;
    let authorized = session_api_authority::authorize_session_private_mutation_tx(
        &mut tx,
        authorization,
        &SessionApiPrincipal::Human {
            user_id: command.user_id,
        },
        command.session_id,
    )
    .await?;
    if authorized.authority.lab_id != command.lab_id
        || authorized.authority.principal_user_id != command.user_id
    {
        return Err(StoreError::Internal(
            "authoring-pool command scope does not match Session authority".to_string(),
        ));
    }
    let outcome = set_session_authoring_pool_tx(&mut tx, &command).await?;
    tx.commit().await?;
    Ok(outcome)
}

fn validate_expected_version(expected_version: i32) -> Result<(), StoreError> {
    if expected_version < 0 {
        return Err(StoreError::Validation(
            "authoring pool expected_version cannot be negative".to_string(),
        ));
    }
    Ok(())
}

async fn set_session_authoring_pool_tx(
    tx: &mut Transaction<'_, Postgres>,
    command: &SetSessionAuthoringPool,
) -> Result<SetSessionAuthoringPoolOutcome, StoreError> {
    let current =
        lock_authoring_placement_scope_tx(tx, command.lab_id, command.session_id, command.user_id)
            .await?;
    if current.version != command.expected_version {
        return Err(StoreError::Conflict(
            "authoring pool selection changed; refresh and retry".to_string(),
        ));
    }
    if current.selected_compute_pool_id == command.selected_compute_pool_id {
        return Ok(SetSessionAuthoringPoolOutcome {
            scope: current,
            changed: false,
        });
    }
    if let Some(pool_id) = command.selected_compute_pool_id {
        validate_selected_authoring_pool_tx(tx, command.lab_id, command.user_id, pool_id).await?;
    }

    let next_version = current
        .version
        .checked_add(1)
        .ok_or_else(|| StoreError::Conflict("authoring pool version overflow".to_string()))?;
    if current.version == 0 {
        sqlx::query!(
            "INSERT INTO session_user_states \
                 (id, session_id, user_id, authoring_compute_pool_id, \
                  authoring_pool_version, \
                  created_at, updated_at, last_activity) \
             VALUES ($1, $2, $3, $4, $5, now(), now(), now())",
            Uuid::new_v4(),
            command.session_id,
            command.user_id,
            command.selected_compute_pool_id,
            next_version
        )
        .execute(&mut **tx)
        .await?;
    } else {
        let updated = sqlx::query!(
            "UPDATE session_user_states \
             SET authoring_compute_pool_id = $3, authoring_pool_version = $4, \
                 updated_at = now(), last_activity = now() \
             WHERE session_id = $1 AND user_id = $2 \
               AND authoring_pool_version = $5",
            command.session_id,
            command.user_id,
            command.selected_compute_pool_id,
            next_version,
            current.version
        )
        .execute(&mut **tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(StoreError::Conflict(
                "authoring pool selection changed; refresh and retry".to_string(),
            ));
        }
    }
    let scope = AuthoringPlacementScope::new(command.selected_compute_pool_id, next_version)
        .map_err(|error| StoreError::Internal(error.to_string()))?;
    Ok(SetSessionAuthoringPoolOutcome {
        scope,
        changed: true,
    })
}

/// Check an idempotent public authoring-pool mutation before resolving a
/// moving semantic pool reference. Exact replay wins before lifecycle or pool
/// availability checks while current caller authority is still required.
pub async fn preflight_public_session_authoring_pool(
    pool: &PgPool,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    session_id: Uuid,
    idempotency_key: &str,
    request_digest: &str,
) -> Result<PublicSessionAuthoringPoolPreflight, StoreError> {
    if principal.managed_agent_id().is_some() {
        return Err(StoreError::Forbidden(
            "Managed Agents cannot change authoring placement".into(),
        ));
    }
    let mut tx = pool.begin().await?;
    let authorized = session_api_authority::authorize_session_private_mutation_tx(
        &mut tx,
        authorization,
        principal,
        session_id,
    )
    .await?;
    let command_scope = public_authoring_pool_command_scope(
        session_id,
        authorized.authority.principal_user_id,
        authorized.authority.controller.as_ref(),
    );
    let ledger = LedgerIdentity {
        key: idempotency_key,
        command_kind: "set_session_authoring_pool",
        command_scope: &command_scope,
        lab_id: authorized.authority.lab_id,
        principal_user_id: authorized.authority.principal_user_id,
        request_digest,
    };
    let replay = session_idempotency::lock_and_replay_tx::<PublicSessionAuthoringPoolReplay>(
        &mut tx, &ledger,
    )
    .await?;
    if replay.is_none() {
        session_lifecycle::lock_visible_active_session(
            &mut tx,
            authorized.authority.lab_id,
            session_id,
        )
        .await?;
    }
    if replay.is_some_and(|replay| replay.session_id != session_id) {
        return Err(StoreError::Internal(
            "Session authoring-pool idempotency result has the wrong Session".to_string(),
        ));
    }
    tx.commit().await?;
    Ok(PublicSessionAuthoringPoolPreflight {
        lab_id: authorized.authority.lab_id,
        principal_user_id: authorized.authority.principal_user_id,
        idempotent_replay: replay.is_some(),
    })
}

/// Apply one idempotent public mutation by reusing the canonical CAS operation
/// and recording its result in the same transaction.
pub async fn set_public_session_authoring_pool(
    pool: &PgPool,
    authorization: &AuthorizationService,
    command: SetPublicSessionAuthoringPool,
) -> Result<SetPublicSessionAuthoringPoolOutcome, StoreError> {
    validate_expected_version(command.expected_version)?;
    if command.principal.managed_agent_id().is_some() {
        return Err(StoreError::Forbidden(
            "Managed Agents cannot change authoring placement".into(),
        ));
    }
    let mut tx = pool.begin().await?;
    let authorized = session_api_authority::authorize_session_private_mutation_tx(
        &mut tx,
        authorization,
        &command.principal,
        command.session_id,
    )
    .await?;
    let command_scope = public_authoring_pool_command_scope(
        command.session_id,
        authorized.authority.principal_user_id,
        authorized.authority.controller.as_ref(),
    );
    let ledger = LedgerIdentity {
        key: &command.idempotency_key,
        command_kind: "set_session_authoring_pool",
        command_scope: &command_scope,
        lab_id: authorized.authority.lab_id,
        principal_user_id: authorized.authority.principal_user_id,
        request_digest: &command.request_digest,
    };
    if let Some(replay) =
        session_idempotency::lock_and_replay_tx::<PublicSessionAuthoringPoolReplay>(
            &mut tx, &ledger,
        )
        .await?
    {
        if replay.session_id != command.session_id {
            return Err(StoreError::Internal(
                "Session authoring-pool idempotency result has the wrong Session".to_string(),
            ));
        }
        tx.commit().await?;
        return Ok(SetPublicSessionAuthoringPoolOutcome {
            lab_id: authorized.authority.lab_id,
            session_id: command.session_id,
            principal_user_id: authorized.authority.principal_user_id,
            changed: false,
            idempotent_replay: true,
        });
    }
    let outcome = set_session_authoring_pool_tx(
        &mut tx,
        &SetSessionAuthoringPool {
            lab_id: authorized.authority.lab_id,
            session_id: command.session_id,
            user_id: authorized.authority.principal_user_id,
            selected_compute_pool_id: command.selected_compute_pool_id,
            expected_version: command.expected_version,
        },
    )
    .await?;
    session_idempotency::record_tx(
        &mut tx,
        &ledger,
        &PublicSessionAuthoringPoolReplay {
            session_id: command.session_id,
        },
    )
    .await?;
    tx.commit().await?;
    Ok(SetPublicSessionAuthoringPoolOutcome {
        lab_id: authorized.authority.lab_id,
        session_id: command.session_id,
        principal_user_id: authorized.authority.principal_user_id,
        changed: outcome.changed,
        idempotent_replay: false,
    })
}

fn public_authoring_pool_command_scope(
    session_id: Uuid,
    principal_user_id: Uuid,
    controller: Option<&super::SessionControllerProvenance>,
) -> String {
    match controller {
        Some(controller) => format!(
            "{session_id}:{principal_user_id}:action:{}:{}",
            controller.run_id(),
            controller.node_id(),
        ),
        None => format!("{session_id}:{principal_user_id}:human"),
    }
}

/// Load every live daemon/mount pair eligible under one captured scope.
///
/// This query owns pool visibility, exact-pool filtering, retirement,
/// connection lease/generation, daemon kind, revocation, and workspace-mount
/// predicates. It intentionally does not inspect workflow runner capacity.
pub async fn eligible_authoring_endpoint_mounts_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    user_id: Uuid,
    workspace_ids: &[Uuid],
    scope: AuthoringPlacementScope,
) -> Result<Vec<EligibleAuthoringEndpoint>, StoreError> {
    if workspace_ids.is_empty() {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_as!(
        EligibleAuthoringEndpoint,
        r#"
        SELECT endpoint.id AS compute_endpoint_id,
               endpoint.name AS compute_endpoint_name,
               endpoint.machine_id,
               pool.id AS compute_pool_id,
               pool.scope AS compute_pool_scope,
               pool.name AS compute_pool_name,
               mount.workspace_id,
               endpoint.connection_generation AS "connection_generation!",
               mount.local_path AS repository_mount_path,
               mount.canonical_remote_name AS repository_remote_name
        FROM compute_endpoints endpoint
        JOIN compute_pools pool
          ON pool.id = endpoint.compute_pool_id
         AND pool.lab_id = $1
         AND pool.retired_at IS NULL
         AND (
              pool.scope = 'lab'
              OR (pool.scope = 'personal' AND pool.owner_user_id = $2)
         )
        JOIN effective_lab_members member
          ON member.lab_id = pool.lab_id AND member.user_id = $2
        JOIN compute_endpoint_repository_mounts mount
          ON mount.compute_endpoint_id = endpoint.id
         AND mount.workspace_id = ANY($3)
        WHERE endpoint.kind = 'daemon'
          AND endpoint.status = 'connected'
          AND endpoint.revoked_at IS NULL
          AND endpoint.connection_owner_id IS NOT NULL
          AND endpoint.connection_generation IS NOT NULL
          AND endpoint.connection_lease_expires_at > now()
          AND ($4::uuid IS NULL OR pool.id = $4)
        ORDER BY endpoint.id, mount.workspace_id
        "#,
        lab_id,
        user_id,
        workspace_ids,
        scope.selected_compute_pool_id
    )
    .fetch_all(&mut **tx)
    .await?)
}

/// Share-lock one exact live endpoint/mount under one captured scope.
pub async fn lock_authoring_endpoint_eligibility_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    user_id: Uuid,
    workspace_id: Uuid,
    compute_endpoint_id: Uuid,
    scope: AuthoringPlacementScope,
    expected_generation: Option<i64>,
) -> Result<Option<EligibleAuthoringEndpoint>, StoreError> {
    if expected_generation.is_some_and(|generation| generation < 1) {
        return Err(StoreError::Validation(
            "authoring endpoint generation must be positive".to_string(),
        ));
    }
    Ok(sqlx::query_as!(
        EligibleAuthoringEndpoint,
        r#"
        SELECT endpoint.id AS compute_endpoint_id,
               endpoint.name AS compute_endpoint_name,
               endpoint.machine_id,
               pool.id AS compute_pool_id,
               pool.scope AS compute_pool_scope,
               pool.name AS compute_pool_name,
               mount.workspace_id,
               endpoint.connection_generation AS "connection_generation!",
               mount.local_path AS repository_mount_path,
               mount.canonical_remote_name AS repository_remote_name
        FROM compute_endpoints endpoint
        JOIN compute_pools pool
          ON pool.id = endpoint.compute_pool_id
         AND pool.lab_id = $1
         AND pool.retired_at IS NULL
         AND (
              pool.scope = 'lab'
              OR (pool.scope = 'personal' AND pool.owner_user_id = $2)
         )
        JOIN effective_lab_members member
          ON member.lab_id = pool.lab_id AND member.user_id = $2
        JOIN compute_endpoint_repository_mounts mount
          ON mount.compute_endpoint_id = endpoint.id
         AND mount.workspace_id = $3
        WHERE endpoint.id = $4
          AND endpoint.kind = 'daemon'
          AND endpoint.status = 'connected'
          AND endpoint.revoked_at IS NULL
          AND endpoint.connection_owner_id IS NOT NULL
          AND endpoint.connection_generation IS NOT NULL
          AND endpoint.connection_lease_expires_at > now()
          AND ($5::uuid IS NULL OR pool.id = $5)
          AND ($6::bigint IS NULL OR endpoint.connection_generation = $6)
        FOR SHARE OF endpoint, pool, mount
        "#,
        lab_id,
        user_id,
        workspace_id,
        compute_endpoint_id,
        scope.selected_compute_pool_id,
        expected_generation
    )
    .fetch_optional(&mut **tx)
    .await?)
}

pub async fn eligible_existing_authoring_bindings_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    user_id: Uuid,
    workspace_id: Uuid,
    authoring_context_id: Uuid,
    scope: AuthoringPlacementScope,
) -> Result<Vec<EligibleAuthoringBinding>, StoreError> {
    Ok(sqlx::query_as!(
        EligibleAuthoringBinding,
        r#"
        SELECT binding.id AS materialization_binding_id,
               endpoint.id AS compute_endpoint_id,
               endpoint.connection_generation AS "connection_generation!",
               binding.binding_kind,
               binding.materialized_path
        FROM context_materialization_bindings binding
        JOIN compute_endpoints endpoint
          ON endpoint.id = binding.compute_endpoint_id
         AND endpoint.kind = 'daemon'
         AND endpoint.status = 'connected'
         AND endpoint.revoked_at IS NULL
         AND endpoint.connection_owner_id IS NOT NULL
         AND endpoint.connection_generation IS NOT NULL
         AND endpoint.connection_lease_expires_at > now()
        JOIN compute_pools pool
          ON pool.id = endpoint.compute_pool_id
         AND pool.lab_id = $1
         AND pool.retired_at IS NULL
         AND (
              pool.scope = 'lab'
              OR (pool.scope = 'personal' AND pool.owner_user_id = $2)
         )
        JOIN effective_lab_members member
          ON member.lab_id = pool.lab_id AND member.user_id = $2
        JOIN compute_endpoint_repository_mounts mount
          ON mount.compute_endpoint_id = endpoint.id
         AND mount.workspace_id = $3
        WHERE binding.authoring_context_id = $4
          AND binding.workspace_id = $3
          AND binding.binding_state = 'active'
          AND binding.released_at IS NULL
          AND ($5::uuid IS NULL OR pool.id = $5)
        ORDER BY binding.bound_at, binding.id
        "#,
        lab_id,
        user_id,
        workspace_id,
        authoring_context_id,
        scope.selected_compute_pool_id
    )
    .fetch_all(&mut **tx)
    .await?)
}

/// Load ranker inputs for genuinely new managed-worktree materialization.
///
/// Every supplied endpoint remains represented at zero load unless the exact
/// context/workspace/endpoint has a released repository-root tombstone.
/// Existing bindings bypass this loader in the selector above it.
pub async fn new_authoring_placement_candidates_tx(
    tx: &mut Transaction<'_, Postgres>,
    authoring_context_id: Uuid,
    workspace_id: Uuid,
    compute_endpoint_ids: &[Uuid],
) -> Result<Vec<AuthoringPlacementCandidate>, StoreError> {
    if compute_endpoint_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = athena_core_control_service::query_as_checked!(
        (Uuid, i64),
        r#"
        WITH candidates AS (
            SELECT DISTINCT unnest($1::uuid[]) AS compute_endpoint_id
        ),
        viable_candidates AS (
            SELECT candidate.compute_endpoint_id
            FROM candidates candidate
            WHERE NOT EXISTS (
                SELECT 1
                FROM context_materialization_bindings released_root
                WHERE released_root.authoring_context_id = $2
                  AND released_root.workspace_id = $3
                  AND released_root.compute_endpoint_id = candidate.compute_endpoint_id
                  AND released_root.binding_kind = 'repository_root'
                  AND released_root.binding_state = 'released'
                  AND released_root.released_at IS NOT NULL
            )
        )
        SELECT candidate.compute_endpoint_id,
               count(binding.id)::bigint AS "active_binding_count!"
        FROM viable_candidates candidate
        LEFT JOIN context_materialization_bindings binding
          ON binding.compute_endpoint_id = candidate.compute_endpoint_id
         AND binding.binding_kind = 'managed_worktree'
         AND binding.binding_state = 'active'
         AND binding.released_at IS NULL
        GROUP BY candidate.compute_endpoint_id
        ORDER BY candidate.compute_endpoint_id
        "#,
        compute_endpoint_ids,
        authoring_context_id,
        workspace_id
    )
    .fetch_all(&mut **tx)
    .await?;
    rows.into_iter()
        .map(|(compute_endpoint_id, active_binding_count)| {
            Ok(AuthoringPlacementCandidate {
                compute_endpoint_id,
                active_managed_worktree_binding_count: u64::try_from(active_binding_count)
                    .map_err(|_| {
                        StoreError::Conflict(
                            "active authoring binding count is outside the supported range"
                                .to_string(),
                        )
                    })?,
            })
        })
        .collect()
}

/// Rank only genuinely new materialization targets.
///
/// `eligible` must already be restricted to a single workspace and intersected
/// with the caller's live runtime registry. Automatic mode considers personal
/// endpoints first only here; preferred/existing reuse must happen before this
/// function is called.
pub async fn choose_new_authoring_endpoint_tx(
    tx: &mut Transaction<'_, Postgres>,
    authoring_context_id: Uuid,
    scope: AuthoringPlacementScope,
    eligible: &[EligibleAuthoringEndpoint],
) -> Result<Option<EligibleAuthoringEndpoint>, StoreError> {
    let Some(workspace_id) = eligible.first().map(|endpoint| endpoint.workspace_id) else {
        return Ok(None);
    };
    if eligible
        .iter()
        .any(|endpoint| endpoint.workspace_id != workspace_id)
    {
        return Err(StoreError::Conflict(
            "eligible authoring placement endpoints span workspaces".to_string(),
        ));
    }

    let endpoint_ids = eligible
        .iter()
        .map(|endpoint| endpoint.compute_endpoint_id)
        .collect::<Vec<_>>();
    let candidates = new_authoring_placement_candidates_tx(
        tx,
        authoring_context_id,
        workspace_id,
        &endpoint_ids,
    )
    .await?;
    let viable_endpoint_ids = candidates
        .iter()
        .map(|candidate| candidate.compute_endpoint_id)
        .collect::<BTreeSet<_>>();
    let viable = eligible
        .iter()
        .filter(|endpoint| viable_endpoint_ids.contains(&endpoint.compute_endpoint_id))
        .cloned()
        .collect::<Vec<_>>();
    let selected_tier = if scope.is_any_visible()
        && viable
            .iter()
            .any(|endpoint| endpoint.compute_pool_scope == "personal")
    {
        "personal"
    } else {
        ""
    };
    let tier = viable
        .iter()
        .filter(|endpoint| selected_tier.is_empty() || endpoint.compute_pool_scope == selected_tier)
        .cloned()
        .collect::<Vec<_>>();
    let tier_endpoint_ids = tier
        .iter()
        .map(|endpoint| endpoint.compute_endpoint_id)
        .collect::<BTreeSet<_>>();
    let candidates = candidates
        .into_iter()
        .filter(|candidate| tier_endpoint_ids.contains(&candidate.compute_endpoint_id))
        .collect::<Vec<_>>();
    let Some(selected_endpoint_id) = choose_new_authoring_target(authoring_context_id, &candidates)
    else {
        return Ok(None);
    };
    Ok(tier
        .into_iter()
        .find(|endpoint| endpoint.compute_endpoint_id == selected_endpoint_id))
}

/// Durable placement options. Runtime checkout probes happen after this read
/// transaction closes and before callers rank new destinations.
pub struct AuthoringPlacementOptions {
    pub scope: AuthoringPlacementScope,
    pub existing_target: Option<AuthoringPlacementTarget>,
    pub eligible: Vec<EligibleAuthoringEndpoint>,
    pub adoption_endpoint_ids: Vec<Uuid>,
}

#[allow(clippy::too_many_arguments)]
pub async fn select_authoring_placement_target(
    pool: &PgPool,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    workspace_id: Uuid,
    authoring_context_id: Uuid,
    preferred_compute_endpoint_id: Option<Uuid>,
    connected_endpoint_generations: &[(Uuid, i64)],
) -> Result<(AuthoringPlacementScope, Option<AuthoringPlacementTarget>), StoreError> {
    let options = authoring_placement_options(
        pool,
        lab_id,
        session_id,
        user_id,
        workspace_id,
        authoring_context_id,
        preferred_compute_endpoint_id,
        connected_endpoint_generations,
    )
    .await?;
    let target = match options.existing_target {
        Some(target) => Some(target),
        None => {
            let mut tx = pool.begin().await?;
            let target = choose_new_authoring_endpoint_tx(
                &mut tx,
                authoring_context_id,
                options.scope,
                &options.eligible,
            )
            .await?;
            tx.commit().await?;
            target.map(|endpoint| AuthoringPlacementTarget {
                endpoint,
                kind: AuthoringPlacementTargetKind::NewEndpoint,
            })
        }
    };
    Ok((options.scope, target))
}

/// Capture reusable bindings and eligible probe destinations before ranking
/// new materializations. Admission still fences this scope and the selection.
#[allow(clippy::too_many_arguments)]
pub async fn authoring_placement_options(
    pool: &PgPool,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    workspace_id: Uuid,
    authoring_context_id: Uuid,
    preferred_compute_endpoint_id: Option<Uuid>,
    connected_endpoint_generations: &[(Uuid, i64)],
) -> Result<AuthoringPlacementOptions, StoreError> {
    let connected = connected_endpoint_generations
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    let mut tx = pool.begin().await?;
    let scope = read_authoring_placement_scope_tx(&mut tx, lab_id, session_id, user_id).await?;
    let eligible =
        eligible_authoring_endpoint_mounts_tx(&mut tx, lab_id, user_id, &[workspace_id], scope)
            .await?
            .into_iter()
            .filter(|endpoint| {
                connected.contains(&(endpoint.compute_endpoint_id, endpoint.connection_generation))
            })
            .collect::<Vec<_>>();
    let eligible_endpoint_ids = eligible
        .iter()
        .map(|endpoint| endpoint.compute_endpoint_id)
        .collect::<BTreeSet<_>>();
    let bindings = eligible_existing_authoring_bindings_tx(
        &mut tx,
        lab_id,
        user_id,
        workspace_id,
        authoring_context_id,
        scope,
    )
    .await?
    .into_iter()
    .filter(|binding| {
        eligible_endpoint_ids.contains(&binding.compute_endpoint_id)
            && connected.contains(&(binding.compute_endpoint_id, binding.connection_generation))
    })
    .collect::<Vec<_>>();

    let binding_target = |compute_endpoint_id, kind| {
        eligible
            .iter()
            .find(|endpoint| endpoint.compute_endpoint_id == compute_endpoint_id)
            .cloned()
            .map(|endpoint| AuthoringPlacementTarget { endpoint, kind })
    };
    let target = preferred_compute_endpoint_id
        .and_then(|preferred| {
            bindings
                .iter()
                .find(|binding| binding.compute_endpoint_id == preferred)
                .and_then(|binding| {
                    binding_target(
                        binding.compute_endpoint_id,
                        AuthoringPlacementTargetKind::PreferredBinding,
                    )
                })
        })
        .or_else(|| {
            bindings.first().and_then(|binding| {
                binding_target(
                    binding.compute_endpoint_id,
                    AuthoringPlacementTargetKind::ExistingBinding,
                )
            })
        });
    let occupied = sqlx::query_scalar!(
        "SELECT compute_endpoint_id FROM context_materialization_bindings \
         WHERE authoring_context_id = $1 AND workspace_id = $2 \
           AND binding_state = 'active' AND released_at IS NULL",
        authoring_context_id,
        workspace_id
    )
    .fetch_all(&mut *tx)
    .await?
    .into_iter()
    .collect::<BTreeSet<_>>();
    let adoption_endpoint_ids = eligible
        .iter()
        .map(|endpoint| endpoint.compute_endpoint_id)
        .filter(|endpoint| !occupied.contains(endpoint))
        .collect();
    tx.commit().await?;
    Ok(AuthoringPlacementOptions {
        scope,
        existing_target: target,
        eligible,
        adoption_endpoint_ids,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn endpoint(id: u128, pool_scope: &str) -> EligibleAuthoringEndpoint {
        EligibleAuthoringEndpoint {
            compute_endpoint_id: Uuid::from_u128(id),
            compute_endpoint_name: format!("endpoint-{id}"),
            machine_id: format!("machine-{id}"),
            compute_pool_id: Uuid::from_u128(id + 100),
            compute_pool_scope: pool_scope.to_string(),
            compute_pool_name: format!("{pool_scope}-{id}"),
            workspace_id: Uuid::from_u128(999),
            connection_generation: 1,
            repository_mount_path: format!("/repo/{id}"),
            repository_remote_name: "origin".to_string(),
        }
    }

    #[test]
    fn scope_rows_preserve_absent_any_visible() {
        assert_eq!(
            scope_from_row(None).unwrap(),
            AuthoringPlacementScope::ABSENT_ANY_VISIBLE
        );
    }

    #[test]
    fn corrupt_zero_version_exact_scope_fails_closed() {
        let error = scope_from_row(Some((Some(Uuid::from_u128(1)), 0))).unwrap_err();
        assert!(matches!(error, StoreError::Conflict(_)));
    }

    #[test]
    fn endpoint_row_shape_can_represent_repeated_mounts() {
        let first = endpoint(1, "lab");
        let mut second = first.clone();
        second.workspace_id = Uuid::from_u128(1000);

        assert_eq!(first.compute_endpoint_id, second.compute_endpoint_id);
        assert_ne!(first.workspace_id, second.workspace_id);
    }
}
