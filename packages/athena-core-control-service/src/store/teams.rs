//! Team persistence and complete authorized membership changes.

use std::str::FromStr;

use athena_core_control::{TeamAction, TeamRole};
use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgExecutor, PgPool};
use uuid::Uuid;

use super::{PgCoreControlStore, StoreError};

#[derive(Debug)]
pub enum TeamStoreError {
    BadRequest(String),
    NotFound(String),
    Conflict(String),
    Forbidden(String),
    Configuration(String),
    Database(sqlx::Error),
    Authorization(StoreError),
    Commit(sqlx::Error),
}

impl From<sqlx::Error> for TeamStoreError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct TeamRecord {
    pub id: Uuid,
    pub name: String,
    pub slug: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct MemberRecord {
    pub id: Uuid,
    pub team_id: Uuid,
    pub user_id: Uuid,
    pub user_email: Option<String>,
    pub user_display_name: Option<String>,
    pub role: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct InviteRecord {
    pub id: Uuid,
    pub team_id: Uuid,
    pub email: String,
    pub role: String,
    pub status: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InviteStatus {
    Pending,
    Accepted,
    Revoked,
    Expired,
}

impl InviteStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Accepted => "accepted",
            Self::Revoked => "revoked",
            Self::Expired => "expired",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid invite status")]
pub struct InvalidInviteStatus;

impl FromStr for InviteStatus {
    type Err = InvalidInviteStatus;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pending" => Ok(Self::Pending),
            "accepted" => Ok(Self::Accepted),
            "revoked" => Ok(Self::Revoked),
            "expired" => Ok(Self::Expired),
            _ => Err(InvalidInviteStatus),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InviteAcceptanceState {
    Ready,
    AlreadyMember,
    BlockedEmailMismatch,
    Accepted,
    Revoked,
    Expired,
}

impl InviteAcceptanceState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::AlreadyMember => "already_member",
            Self::BlockedEmailMismatch => "blocked_email_mismatch",
            Self::Accepted => "accepted",
            Self::Revoked => "revoked",
            Self::Expired => "expired",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid invite acceptance state")]
pub struct InvalidInviteAcceptanceState;

impl FromStr for InviteAcceptanceState {
    type Err = InvalidInviteAcceptanceState;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "ready" => Ok(Self::Ready),
            "already_member" => Ok(Self::AlreadyMember),
            "blocked_email_mismatch" => Ok(Self::BlockedEmailMismatch),
            "accepted" => Ok(Self::Accepted),
            "revoked" => Ok(Self::Revoked),
            "expired" => Ok(Self::Expired),
            _ => Err(InvalidInviteAcceptanceState),
        }
    }
}

#[derive(Debug)]
pub struct InviteResolution {
    pub invite: InviteRecord,
    pub team_name: String,
    pub state: InviteAcceptanceState,
    pub email_matches: bool,
}

/// The minimal invite state safe to disclose to an authenticated browser.
///
/// The underlying invite remains email-addressed. Never project its email or
/// team metadata to a different account merely because it possesses the token.
pub enum InviteStatusView {
    Ready {
        team_name: String,
        role: String,
        expires_at: DateTime<Utc>,
    },
    AlreadyMember {
        team_name: String,
    },
    BlockedEmailMismatch,
    Unavailable,
}

fn durable_role(role: &str) -> Result<TeamRole, TeamStoreError> {
    role.parse::<TeamRole>()
        .map_err(|_| TeamStoreError::Configuration(format!("invalid durable team role '{role}'")))
}

async fn lock_team(
    connection: &mut PgConnection,
    team_id: Uuid,
) -> Result<TeamRecord, TeamStoreError> {
    sqlx::query_as!(
        TeamRecord,
        "SELECT id, name, slug, created_at FROM teams \
         WHERE id = $1 FOR UPDATE",
        team_id
    )
    .fetch_optional(connection)
    .await?
    .ok_or_else(|| TeamStoreError::NotFound(format!("Team {team_id} not found")))
}

pub async fn create_team(
    connection: &mut PgConnection,
    team_id: Uuid,
    name: &str,
    slug: &str,
) -> Result<TeamRecord, TeamStoreError> {
    let team = sqlx::query_as!(
        TeamRecord,
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, $2, $3, now()) \
         RETURNING id, name, slug, created_at",
        team_id,
        name,
        slug
    )
    .fetch_one(&mut *connection)
    .await?;
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) \
         VALUES ($1, $2, 0)",
        Uuid::new_v4(),
        team_id,
    )
    .execute(&mut *connection)
    .await?;
    Ok(team)
}

pub async fn add_initial_admin(
    connection: &mut PgConnection,
    team_id: Uuid,
    user_id: Uuid,
) -> Result<(), TeamStoreError> {
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        team_id,
        user_id
    )
    .execute(connection)
    .await?;
    Ok(())
}

pub async fn create_team_with_admin(
    connection: &mut PgConnection,
    team_id: Uuid,
    name: &str,
    slug: &str,
    user_id: Uuid,
) -> Result<TeamRecord, TeamStoreError> {
    let team = create_team(connection, team_id, name, slug).await?;
    add_initial_admin(connection, team_id, user_id).await?;
    Ok(team)
}

pub async fn member_record(
    connection: &mut PgConnection,
    team_id: Uuid,
    user_id: Uuid,
) -> Result<MemberRecord, TeamStoreError> {
    sqlx::query_as!(
        MemberRecord,
        "SELECT m.id, m.team_id, m.user_id, u.email AS user_email, \
                u.display_name AS user_display_name, m.role, m.created_at \
         FROM team_members m JOIN users u ON u.id = m.user_id \
         WHERE m.team_id = $1 AND m.user_id = $2",
        team_id,
        user_id
    )
    .fetch_optional(connection)
    .await?
    .ok_or_else(|| TeamStoreError::NotFound("Member not found".to_string()))
}

async fn expire_team_invites(
    connection: &mut PgConnection,
    team_id: Uuid,
) -> Result<(), TeamStoreError> {
    sqlx::query!(
        "UPDATE team_invites SET status = 'expired' \
         WHERE team_id = $1 AND status = 'pending' AND expires_at <= now()",
        team_id
    )
    .execute(connection)
    .await?;
    Ok(())
}

pub async fn occupied_seats<'e>(
    executor: impl PgExecutor<'e>,
    team_id: Uuid,
) -> Result<i64, TeamStoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT ((SELECT COUNT(*) FROM team_members WHERE team_id = $1) + \
                (SELECT COUNT(*) FROM team_invites \
                 WHERE team_id = $1 AND status = 'pending' AND expires_at > now())) AS \"value!\"",
        team_id
    )
    .fetch_one(executor)
    .await?)
}

async fn insert_member_locked(
    connection: &mut PgConnection,
    team_id: Uuid,
    user_id: Uuid,
    role: TeamRole,
    max_seats: Option<i64>,
) -> Result<MemberRecord, TeamStoreError> {
    if sqlx::query_scalar!(
        "SELECT EXISTS (SELECT 1 FROM team_members WHERE team_id = $1 AND user_id = $2) AS \"value!\"",
        team_id,
        user_id
    )
    .fetch_one(&mut *connection)
    .await?
    {
        return Err(TeamStoreError::Conflict(
            "User is already a member of this team".to_string(),
        ));
    }
    expire_team_invites(connection, team_id).await?;
    if let Some(max_seats) = max_seats {
        if occupied_seats(&mut *connection, team_id).await? >= max_seats {
            return Err(TeamStoreError::Forbidden(format!(
                "Team has reached its seat limit ({max_seats}). Increase the deployment seat limit or remove an existing member/invite."
            )));
        }
    }
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) VALUES ($1, $2, $3, $4)",
        Uuid::new_v4(),
        team_id,
        user_id,
        role.as_str()
    )
    .execute(&mut *connection)
    .await?;
    member_record(connection, team_id, user_id).await
}

// Authorization locks and membership invariants must survive through the same commit.
pub async fn add_member(
    store: &PgCoreControlStore,
    team_id: Uuid,
    actor_id: Uuid,
    member_id: Uuid,
    role: TeamRole,
    max_seats: Option<i64>,
) -> Result<MemberRecord, TeamStoreError> {
    let mut tx = store.pool().begin().await?;
    store
        .authorize_team_action_tx(
            &mut tx,
            team_id,
            actor_id,
            athena_core_control::TeamAction::ManageMembers,
        )
        .await
        .map_err(TeamStoreError::Authorization)?;
    let member = add_member_tx(&mut tx, team_id, member_id, role, max_seats).await?;
    tx.commit().await.map_err(TeamStoreError::Commit)?;
    Ok(member)
}

pub async fn update_member_role(
    store: &PgCoreControlStore,
    team_id: Uuid,
    actor_id: Uuid,
    member_id: Uuid,
    role: TeamRole,
) -> Result<MemberRecord, TeamStoreError> {
    store
        .update_team_member_role_ref(
            team_id,
            actor_id,
            member_id,
            athena_core_control::TeamRoleRef::BuiltIn { role },
        )
        .await
        .map_err(|error| match error {
            StoreError::NotFound { entity, id } => {
                TeamStoreError::NotFound(format!("{entity} {id} not found"))
            }
            StoreError::Forbidden(message) => TeamStoreError::Forbidden(message),
            StoreError::Conflict(message) => TeamStoreError::Conflict(message),
            StoreError::Validation(message) => TeamStoreError::BadRequest(message),
            other => TeamStoreError::Authorization(other),
        })?;
    let mut connection = store.pool().acquire().await?;
    member_record(&mut connection, team_id, member_id).await
}

pub async fn remove_member(
    store: &PgCoreControlStore,
    team_id: Uuid,
    actor_id: Uuid,
    member_id: Uuid,
) -> Result<(), TeamStoreError> {
    let mut tx = store.pool().begin().await?;
    store
        .authorize_team_action_tx(
            &mut tx,
            team_id,
            actor_id,
            athena_core_control::TeamAction::ManageMembers,
        )
        .await
        .map_err(TeamStoreError::Authorization)?;
    remove_member_tx(&mut tx, team_id, actor_id, member_id).await?;
    tx.commit().await.map_err(TeamStoreError::Commit)
}

async fn add_member_tx(
    connection: &mut PgConnection,
    team_id: Uuid,
    user_id: Uuid,
    role: TeamRole,
    max_seats: Option<i64>,
) -> Result<MemberRecord, TeamStoreError> {
    lock_team(connection, team_id).await?;
    insert_member_locked(connection, team_id, user_id, role, max_seats).await
}

async fn remove_member_tx(
    connection: &mut PgConnection,
    team_id: Uuid,
    acting_user_id: Uuid,
    target_user_id: Uuid,
) -> Result<(), TeamStoreError> {
    lock_team(connection, team_id).await?;
    if acting_user_id == target_user_id {
        return Err(TeamStoreError::Forbidden(
            "You cannot remove your own team membership".to_string(),
        ));
    }
    let owner_state: (Uuid, Uuid) = crate::query_as_checked!(
        "SELECT personal_team_id, selected_team_id FROM users WHERE id = $1 FOR UPDATE",
        target_user_id
    )
    .fetch_optional(&mut *connection)
    .await?
    .ok_or_else(|| TeamStoreError::NotFound(format!("User {target_user_id} not found")))?;
    let (personal_team_id, selected_team_id) = owner_state;
    if personal_team_id == team_id {
        return Err(TeamStoreError::Forbidden(
            "The personal team owner's membership cannot be removed".to_string(),
        ));
    }
    let role: Option<String> = sqlx::query_scalar!(
        "SELECT role FROM team_members WHERE team_id = $1 AND user_id = $2 FOR UPDATE",
        team_id,
        target_user_id
    )
    .fetch_optional(&mut *connection)
    .await?;
    let Some(role) = role else {
        return Err(TeamStoreError::NotFound("Member not found".to_string()));
    };
    if role == TeamRole::Admin.as_str() {
        let admins: i64 = sqlx::query_scalar!(
            "SELECT COUNT(*) AS \"value!\" FROM team_members WHERE team_id = $1 AND role = 'admin'",
            team_id
        )
        .fetch_one(&mut *connection)
        .await?;
        if admins <= 1 {
            return Err(TeamStoreError::Forbidden(
                "Cannot remove the last admin from the team".to_string(),
            ));
        }
    }
    sqlx::query!(
        "DELETE FROM lab_members WHERE user_id = $2 \
         AND lab_id IN (SELECT id FROM labs WHERE team_id = $1)",
        team_id,
        target_user_id
    )
    .execute(&mut *connection)
    .await?;
    sqlx::query!(
        "DELETE FROM team_members WHERE team_id = $1 AND user_id = $2",
        team_id,
        target_user_id
    )
    .execute(&mut *connection)
    .await?;
    if selected_team_id == team_id {
        sqlx::query!(
            "UPDATE users SET selected_team_id = personal_team_id WHERE id = $1",
            target_user_id
        )
        .execute(connection)
        .await?;
    }
    Ok(())
}

pub async fn invite_team_id(pool: &PgPool, token: &str) -> Result<Uuid, TeamStoreError> {
    sqlx::query_scalar!("SELECT team_id FROM team_invites WHERE token = $1", token)
        .fetch_optional(pool)
        .await?
        .ok_or_else(|| TeamStoreError::NotFound("TeamInvite token not found".to_string()))
}

async fn lock_invite(
    connection: &mut PgConnection,
    token: &str,
) -> Result<(InviteRecord, TeamRecord), TeamStoreError> {
    let team_id: Uuid =
        sqlx::query_scalar!("SELECT team_id FROM team_invites WHERE token = $1", token)
            .fetch_optional(&mut *connection)
            .await?
            .ok_or_else(|| TeamStoreError::NotFound("TeamInvite token not found".to_string()))?;
    let team = lock_team(connection, team_id).await?;
    let mut invite = sqlx::query_as!(
        InviteRecord,
        "SELECT id, team_id, email, role, status, created_at, expires_at \
         FROM team_invites WHERE token = $1 FOR UPDATE",
        token
    )
    .fetch_optional(&mut *connection)
    .await?
    .ok_or_else(|| TeamStoreError::NotFound("TeamInvite token not found".to_string()))?;
    if invite.status.parse::<InviteStatus>().ok() == Some(InviteStatus::Pending)
        && invite.expires_at <= Utc::now()
    {
        sqlx::query!(
            "UPDATE team_invites SET status = 'expired' WHERE id = $1",
            invite.id
        )
        .execute(&mut *connection)
        .await?;
        invite.status = InviteStatus::Expired.as_str().to_string();
    }
    Ok((invite, team))
}

pub async fn registration_invite(
    connection: &mut PgConnection,
    token: &str,
) -> Result<InviteRecord, TeamStoreError> {
    let (invite, _) = lock_invite(connection, token).await?;
    match invite.status.parse::<InviteStatus>() {
        Ok(InviteStatus::Revoked) => Err(TeamStoreError::Forbidden(
            "Invite has been revoked".to_string(),
        )),
        Ok(InviteStatus::Expired) => {
            Err(TeamStoreError::Forbidden("Invite has expired".to_string()))
        }
        Ok(InviteStatus::Accepted) => Err(TeamStoreError::Conflict(
            "Invite has already been accepted".to_string(),
        )),
        Ok(InviteStatus::Pending) => Ok(invite),
        Err(_) => Err(TeamStoreError::Conflict(
            "Invite cannot be accepted".to_string(),
        )),
    }
}

pub async fn accept_registration_invite(
    connection: &mut PgConnection,
    authorization: &super::authorization::AuthorizationService,
    invite: &InviteRecord,
    user_id: Uuid,
    max_seats: Option<i64>,
) -> Result<MemberRecord, TeamStoreError> {
    authorization
        .check_team_action(connection, invite.team_id, TeamAction::ManageMembers)
        .await
        .map_err(TeamStoreError::Authorization)?;
    sqlx::query!(
        "UPDATE team_invites SET status = 'accepted' WHERE id = $1",
        invite.id
    )
    .execute(&mut *connection)
    .await?;
    let member = insert_member_locked(
        connection,
        invite.team_id,
        user_id,
        durable_role(&invite.role)?,
        max_seats,
    )
    .await?;
    sqlx::query!(
        "UPDATE users SET selected_team_id = $2 WHERE id = $1",
        user_id,
        invite.team_id
    )
    .execute(connection)
    .await?;
    Ok(member)
}

pub async fn create_invite(
    connection: &mut PgConnection,
    team_id: Uuid,
    email: &str,
    role: TeamRole,
    invited_by: Uuid,
    token: &str,
    max_seats: Option<i64>,
) -> Result<InviteRecord, TeamStoreError> {
    lock_team(connection, team_id).await?;
    expire_team_invites(connection, team_id).await?;
    if let Some(max_seats) = max_seats {
        if occupied_seats(&mut *connection, team_id).await? >= max_seats {
            return Err(TeamStoreError::Forbidden(format!(
                "Team has reached its seat limit ({max_seats}). Increase the deployment seat limit or remove an existing member/invite."
            )));
        }
    }
    Ok(sqlx::query_as!(
        InviteRecord,
        "INSERT INTO team_invites \
             (id, team_id, email, role, token, status, invited_by, created_at, expires_at) \
         VALUES ($1, $2, $3, $4, $5, 'pending', $6, now(), now() + interval '7 days') \
         RETURNING id, team_id, email, role, status, created_at, expires_at",
        Uuid::new_v4(),
        team_id,
        email,
        role.as_str(),
        token,
        invited_by
    )
    .fetch_one(connection)
    .await?)
}

pub async fn list_pending_invites(
    connection: &mut PgConnection,
    team_id: Uuid,
) -> Result<Vec<InviteRecord>, TeamStoreError> {
    lock_team(connection, team_id).await?;
    expire_team_invites(connection, team_id).await?;
    Ok(sqlx::query_as!(
        InviteRecord,
        "SELECT id, team_id, email, role, status, created_at, expires_at \
         FROM team_invites WHERE team_id = $1 AND status = 'pending' AND expires_at > now() \
         ORDER BY created_at DESC",
        team_id
    )
    .fetch_all(connection)
    .await?)
}

pub async fn revoke_invite(
    connection: &mut PgConnection,
    team_id: Uuid,
    invite_id: Uuid,
) -> Result<(), TeamStoreError> {
    lock_team(connection, team_id).await?;
    let updated = sqlx::query!(
        "UPDATE team_invites SET status = 'revoked' WHERE id = $1 AND team_id = $2",
        invite_id,
        team_id
    )
    .execute(connection)
    .await?;
    if updated.rows_affected() == 0 {
        return Err(TeamStoreError::NotFound(format!(
            "TeamInvite {invite_id} not found"
        )));
    }
    Ok(())
}

fn acceptance_state(
    invite: &InviteRecord,
    email_matches: bool,
    is_member: bool,
) -> Result<InviteAcceptanceState, TeamStoreError> {
    let status = invite.status.parse::<InviteStatus>().map_err(|_| {
        TeamStoreError::Configuration(format!("invalid durable invite status '{}'", invite.status))
    })?;
    Ok(match status {
        InviteStatus::Accepted => {
            if is_member {
                InviteAcceptanceState::AlreadyMember
            } else {
                InviteAcceptanceState::Accepted
            }
        }
        InviteStatus::Revoked => InviteAcceptanceState::Revoked,
        InviteStatus::Expired => InviteAcceptanceState::Expired,
        InviteStatus::Pending => {
            if !email_matches {
                InviteAcceptanceState::BlockedEmailMismatch
            } else if is_member {
                InviteAcceptanceState::AlreadyMember
            } else {
                InviteAcceptanceState::Ready
            }
        }
    })
}

pub async fn resolve_invite(
    connection: &mut PgConnection,
    token: &str,
    user_id: Uuid,
) -> Result<InviteResolution, TeamStoreError> {
    let (invite, team) = lock_invite(connection, token).await?;
    let user_email: String = sqlx::query_scalar!("SELECT email FROM users WHERE id = $1", user_id)
        .fetch_optional(&mut *connection)
        .await?
        .ok_or_else(|| TeamStoreError::NotFound(format!("User {user_id} not found")))?;
    let is_member: bool = sqlx::query_scalar!(
        "SELECT EXISTS (SELECT 1 FROM team_members WHERE team_id = $1 AND user_id = $2) AS \"value!\"",
        invite.team_id,
        user_id
    )
    .fetch_one(&mut *connection)
    .await?;
    let email_matches = user_email.eq_ignore_ascii_case(&invite.email);
    Ok(InviteResolution {
        state: acceptance_state(&invite, email_matches, is_member)?,
        invite,
        team_name: team.name,
        email_matches,
    })
}

pub async fn invite_status_view(
    connection: &mut PgConnection,
    token: &str,
    user_id: Uuid,
) -> Result<InviteStatusView, TeamStoreError> {
    let resolution = match resolve_invite(connection, token, user_id).await {
        Ok(resolution) => resolution,
        Err(TeamStoreError::NotFound(_)) => return Ok(InviteStatusView::Unavailable),
        Err(error) => return Err(error),
    };

    if !resolution.email_matches {
        return Ok(InviteStatusView::BlockedEmailMismatch);
    }

    match resolution.state {
        InviteAcceptanceState::Ready => Ok(InviteStatusView::Ready {
            team_name: resolution.team_name,
            role: resolution.invite.role,
            expires_at: resolution.invite.expires_at,
        }),
        InviteAcceptanceState::AlreadyMember => Ok(InviteStatusView::AlreadyMember {
            team_name: resolution.team_name,
        }),
        InviteAcceptanceState::BlockedEmailMismatch => Ok(InviteStatusView::BlockedEmailMismatch),
        InviteAcceptanceState::Accepted
        | InviteAcceptanceState::Revoked
        | InviteAcceptanceState::Expired => Ok(InviteStatusView::Unavailable),
    }
}

pub async fn accept_invite(
    connection: &mut PgConnection,
    authorization: &super::authorization::AuthorizationService,
    token: &str,
    user_id: Uuid,
    max_seats: Option<i64>,
) -> Result<MemberRecord, TeamStoreError> {
    let resolution = resolve_invite(connection, token, user_id).await?;
    authorization
        .check_team_action(
            connection,
            resolution.invite.team_id,
            TeamAction::ManageMembers,
        )
        .await
        .map_err(TeamStoreError::Authorization)?;
    match resolution.state {
        InviteAcceptanceState::BlockedEmailMismatch => {
            return Err(TeamStoreError::Forbidden(
                "Invite must be accepted by the invited email address.".to_string(),
            ))
        }
        InviteAcceptanceState::Accepted => {
            return Err(TeamStoreError::Conflict(
                "Invite has already been accepted.".to_string(),
            ))
        }
        InviteAcceptanceState::Revoked => {
            return Err(TeamStoreError::Forbidden(
                "Invite has been revoked.".to_string(),
            ))
        }
        InviteAcceptanceState::Expired => {
            return Err(TeamStoreError::Forbidden("Invite has expired.".to_string()))
        }
        InviteAcceptanceState::AlreadyMember => {
            if resolution.invite.status.parse::<InviteStatus>().ok() == Some(InviteStatus::Pending)
            {
                sqlx::query!(
                    "UPDATE team_invites SET status = 'accepted' WHERE id = $1",
                    resolution.invite.id
                )
                .execute(&mut *connection)
                .await?;
            }
            sqlx::query!(
                "UPDATE users SET selected_team_id = $2 WHERE id = $1",
                user_id,
                resolution.invite.team_id
            )
            .execute(&mut *connection)
            .await?;
            return member_record(connection, resolution.invite.team_id, user_id).await;
        }
        InviteAcceptanceState::Ready => {}
    }
    sqlx::query!(
        "UPDATE team_invites SET status = 'accepted' WHERE id = $1",
        resolution.invite.id
    )
    .execute(&mut *connection)
    .await?;
    let member = insert_member_locked(
        connection,
        resolution.invite.team_id,
        user_id,
        durable_role(&resolution.invite.role)?,
        max_seats,
    )
    .await?;
    sqlx::query!(
        "UPDATE users SET selected_team_id = $2 WHERE id = $1",
        user_id,
        resolution.invite.team_id
    )
    .execute(connection)
    .await?;
    Ok(member)
}
