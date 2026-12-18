//! Durable lab-membership lookups and role decisions.

use athena_core_control::LabAction;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::{
    action_fence::ActionReadAuthority,
    authorization::{
        authorize_lab_action, authorize_lab_action_after_resource_lock_tx, authorize_lab_action_tx,
        AuthorizationService,
    },
    StoreError,
};

/// The read permissions an executing action may exercise within its own lab.
/// Reference reuse exercises the same permissions; Run control remains separate.
#[derive(Debug, Clone, Copy)]
pub enum LabReadAction {
    Runs,
    Events,
    Artifacts,
}

impl LabReadAction {
    pub fn lab_action(self) -> LabAction {
        match self {
            Self::Runs => LabAction::ViewRuns,
            Self::Events => LabAction::ViewRuns,
            Self::Artifacts => LabAction::ViewArtifacts,
        }
    }
}

/// Authorize a read after read-only inspection of the current action capability.
/// The parent Run fixes the lab and delegation principal; current membership
/// and the shared role policy bound that delegation on every read.
pub async fn require_action_read_access(
    pool: &PgPool,
    authorization: &AuthorizationService,
    authority: &ActionReadAuthority,
    target_lab_id: Uuid,
    action: LabReadAction,
) -> Result<(), StoreError> {
    let user_id = action_read_principal(authority, target_lab_id)?;
    let lab_action = action.lab_action();
    require_lab_access(pool, authorization, authority.lab_id, user_id, lab_action).await?;
    let mut conn = pool.acquire().await?;
    super::authorization::authorize_run_authority_action_tx(
        &mut conn,
        authority.lab_id,
        authority.run_authority,
        lab_action,
    )
    .await?;
    Ok(())
}

fn action_read_principal(
    authority: &ActionReadAuthority,
    target_lab_id: Uuid,
) -> Result<Uuid, StoreError> {
    if authority.lab_id != target_lab_id {
        return Err(StoreError::Forbidden(
            "Action authority cannot cross labs".to_string(),
        ));
    }
    authority.principal_user_id.ok_or_else(|| {
        StoreError::Forbidden("Parent Run no longer has an active launch principal".to_string())
    })
}

/// Authorize data reuse inside admission after the caller has fenced the current
/// attempt. The parent Run supplies authority; references never supply it.
/// Use the same current membership and role policy as ordinary action reads.
pub(crate) async fn require_action_run_read_access_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    run_id: Uuid,
    target_lab_id: Uuid,
    action: LabReadAction,
) -> Result<(), StoreError> {
    require_action_lab_access_tx(
        tx,
        authorization,
        run_id,
        target_lab_id,
        action.lab_action(),
    )
    .await
}

/// Bound an executing block's lab-wide authority by its launch principal's
/// current permissions. Callers retain the current attempt fence through commit.
pub(crate) async fn require_action_lab_access_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    run_id: Uuid,
    target_lab_id: Uuid,
    action: LabAction,
) -> Result<(), StoreError> {
    let row = sqlx::query!(
        "SELECT lab_id, principal_user_id, principal_credential_id, authority_kind, authority_role, \
                authority_custom_role_id \
         FROM runs WHERE id = $1",
        run_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    let run_authority = athena_core_control::AgentAuthority::from_stored(
        &row.authority_kind,
        row.authority_role.as_deref(),
        row.authority_custom_role_id,
    )
    .map_err(|_| StoreError::Internal("invalid stored run authority".to_string()))?;
    let authority = ActionReadAuthority {
        lab_id: row.lab_id,
        principal_user_id: row.principal_user_id,
        run_authority,
    };
    let user_id = action_read_principal(&authority, target_lab_id)?;
    authorize_lab_action_after_resource_lock_tx(
        &mut **tx,
        authorization,
        authority.lab_id,
        user_id,
        action,
    )
    .await?;
    if let Some(credential_id) = row.principal_credential_id {
        super::rbac::authorize_credential_lab_action_tx(
            tx,
            authorization,
            credential_id,
            authority.lab_id,
            action,
        )
        .await?;
    }
    super::authorization::authorize_run_authority_action_tx(
        &mut **tx,
        authority.lab_id,
        run_authority,
        action,
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunAccessGrant {
    pub run_id: Uuid,
    pub lab_id: Uuid,
}

/// Resolves the durable owning team for a lab. Callers that already hold a
/// non-human principal scoped to the exact lab use this instead of fabricating
/// a user membership lookup.
pub async fn lab_team_id(pool: &PgPool, lab_id: Uuid) -> Result<Uuid, StoreError> {
    sqlx::query_scalar!(
        "SELECT team_id AS \"team_id!\" FROM labs WHERE id = $1",
        lab_id
    )
    .fetch_optional(pool)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Lab",
        id: lab_id,
    })
}

pub async fn require_lab_access(
    pool: &PgPool,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    action: LabAction,
) -> Result<Option<Uuid>, StoreError> {
    authorize_lab_action(pool, authorization, lab_id, user_id, action)
        .await
        .map(|authorized| Some(authorized.team_id))
}

/// Authorize a set of Runs without loading their complete projections. Request
/// order deterministically selects the first missing Run.
pub async fn require_runs_access(
    pool: &PgPool,
    authorization: &AuthorizationService,
    run_ids: &[Uuid],
    user_id: Uuid,
    action: LabAction,
) -> Result<Vec<RunAccessGrant>, StoreError> {
    let rows = sqlx::query!(
        r#"
        SELECT requested.run_id AS "requested_run_id!",
               run_record.id AS "existing_run_id?",
               run_record.lab_id AS "lab_id?"
        FROM UNNEST($1::uuid[]) WITH ORDINALITY AS requested(run_id, ordinal)
        LEFT JOIN runs AS run_record ON run_record.id = requested.run_id
        ORDER BY requested.ordinal
        "#,
        run_ids,
    )
    .fetch_all(pool)
    .await?;

    let mut grants = Vec::with_capacity(rows.len());
    for row in rows {
        let (Some(run_id), Some(lab_id)) = (row.existing_run_id, row.lab_id) else {
            return Err(StoreError::NotFound {
                entity: "Run",
                id: row.requested_run_id,
            });
        };
        authorize_lab_action(pool, authorization, lab_id, user_id, action).await?;
        grants.push(RunAccessGrant { run_id, lab_id });
    }
    Ok(grants)
}

/// Hold the durable human principal before any Lab or resource lock inside a
/// human command. Team-membership commands first fence their containing Team;
/// hosted hard deletion follows that outer-scope order, then locks all affected
/// principals deterministically before reassignment or deletion. Audited
/// mutations later reference this row through `audit_logs`.
pub async fn lock_user_principal_tx(
    transaction: &mut Transaction<'_, Postgres>,
    user_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query_scalar!("SELECT id FROM users WHERE id = $1 FOR KEY SHARE", user_id)
        .fetch_optional(&mut **transaction)
        .await?
        .map(|_| ())
        .ok_or(StoreError::NotFound {
            entity: "User",
            id: user_id,
        })
}

/// Fence the containing Lab before a command acquires locks on resources in
/// that Lab. Complete Lab deletion takes the conflicting outer-scope lock.
pub async fn lock_lab_scope_tx(
    transaction: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
) -> Result<(), StoreError> {
    sqlx::query_scalar!("SELECT id FROM labs WHERE id = $1 FOR KEY SHARE", lab_id)
        .fetch_optional(&mut **transaction)
        .await?
        .map(|_| ())
        .ok_or(StoreError::NotFound {
            entity: "Lab",
            id: lab_id,
        })
}

/// Authorize a durable human command while holding the membership and lab
/// rows through commit. Revocation that wins this lock therefore wins the
/// command; revocation after commit cannot invalidate an already-created
/// durable claim.
pub async fn require_lab_access_tx(
    transaction: &mut Transaction<'_, Postgres>,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    action: LabAction,
) -> Result<Option<Uuid>, StoreError> {
    authorize_lab_action_tx(transaction, authorization, lab_id, user_id, action)
        .await
        .map(|authorized| Some(authorized.team_id))
}
