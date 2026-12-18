use athena_core_control::TeamRole;
use athena_core_control_service::store::{
    teams::{self, InviteRecord, MemberRecord, TeamStoreError},
    PgCoreControlStore,
};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::edition::EditionExtension;

pub(crate) struct PersonalTeamSpec {
    pub id: Uuid,
    pub name: String,
    pub slug: String,
}

pub(crate) fn normalize_role(role: &str) -> Result<TeamRole, TeamStoreError> {
    role.trim().to_lowercase().parse::<TeamRole>().map_err(|_| {
        TeamStoreError::BadRequest("Team role must be 'admin' or 'member'".to_string())
    })
}

pub(crate) async fn effective_max_seats(
    pool: &PgPool,
    edition: &EditionExtension,
    team_id: Uuid,
) -> Result<Option<i64>, TeamStoreError> {
    edition
        .limits
        .team_limits(pool, team_id)
        .await
        .map(|limits| limits.max_seats)
        .map_err(|error| match error {
            athena_core_control_service::store::StoreError::Database(error) => {
                TeamStoreError::Database(error)
            }
            error => TeamStoreError::Configuration(error.to_string()),
        })
}

pub(crate) fn personal_team_spec(
    user_id: Uuid,
    email: &str,
    display_name: Option<&str>,
) -> PersonalTeamSpec {
    let identity = display_name
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| email.split('@').next().unwrap_or("user"));
    PersonalTeamSpec {
        id: Uuid::new_v4(),
        name: format!("{identity}'s Team"),
        slug: format!("{}-team", &user_id.simple().to_string()[..8]),
    }
}

pub(crate) async fn sync_seats_best_effort(
    store: &PgCoreControlStore,
    edition: &EditionExtension,
    team_id: Uuid,
    reason: &'static str,
) {
    if let Err(error) = edition
        .team_hooks
        .reconcile_team_entitlements(store.pool(), team_id)
        .await
    {
        tracing::warn!(%team_id, %error, reason, "team seat reconciliation failed");
    }
}

pub(crate) async fn add_member(
    store: &PgCoreControlStore,
    edition: &EditionExtension,
    team_id: Uuid,
    actor_id: Uuid,
    member_id: Uuid,
    role: TeamRole,
) -> Result<MemberRecord, TeamStoreError> {
    let max_seats = effective_max_seats(store.pool(), edition, team_id).await?;
    let member = teams::add_member(store, team_id, actor_id, member_id, role, max_seats).await?;
    sync_seats_best_effort(store, edition, team_id, "member added").await;
    Ok(member)
}

pub(crate) async fn remove_member(
    store: &PgCoreControlStore,
    edition: &EditionExtension,
    team_id: Uuid,
    actor_id: Uuid,
    member_id: Uuid,
) -> Result<(), TeamStoreError> {
    teams::remove_member(store, team_id, actor_id, member_id).await?;
    sync_seats_best_effort(store, edition, team_id, "member removed").await;
    Ok(())
}

pub(crate) async fn create_invite(
    connection: &mut PgConnection,
    team_id: Uuid,
    email: &str,
    role: TeamRole,
    invited_by: Uuid,
    token: &str,
    max_seats: Option<i64>,
) -> Result<InviteRecord, TeamStoreError> {
    let email = crate::config::normalize_email_address(email).map_err(|_| {
        TeamStoreError::BadRequest(
            "Invite email must be a valid address of at most 255 characters.".to_string(),
        )
    })?;
    teams::create_invite(
        connection, team_id, &email, role, invited_by, token, max_seats,
    )
    .await
}
