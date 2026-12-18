//! Transaction ownership for Lab creation, updates, and team membership provisioning.

use athena_core_control::{FailureCertainty, LabAction, TeamAction};
use sqlx::PgConnection;
use uuid::Uuid;

use super::{PgCoreControlStore, StoreError};

/// Preserve whether failure happened before or during commit across the store boundary.
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub struct LabWriteError {
    pub error: StoreError,
    pub certainty: FailureCertainty,
}

impl From<StoreError> for LabWriteError {
    fn from(error: StoreError) -> Self {
        Self {
            error,
            certainty: FailureCertainty::Known,
        }
    }
}

impl From<sqlx::Error> for LabWriteError {
    fn from(error: sqlx::Error) -> Self {
        StoreError::from(error).into()
    }
}

impl LabWriteError {
    fn commit(error: sqlx::Error) -> Self {
        Self {
            error: error.into(),
            certainty: FailureCertainty::Unknown,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct CreatedLab {
    pub lab_id: Uuid,
    pub initial_session_id: Uuid,
}

/// Admit one new Lab or one newly admitted team member into the existing Lab set.
pub enum LabMembershipGrant {
    Lab(Uuid),
    Member(Uuid),
}

pub async fn provision_team_lab_memberships(
    connection: &mut PgConnection,
    team_id: Uuid,
    grant: LabMembershipGrant,
) -> Result<(), sqlx::Error> {
    let (lab_id, user_id) = match grant {
        LabMembershipGrant::Lab(id) => (Some(id), None),
        LabMembershipGrant::Member(id) => (None, Some(id)),
    };
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         SELECT gen_random_uuid(), lab.id, member.user_id, 'editor' \
         FROM labs lab JOIN team_members member ON member.team_id = lab.team_id \
         WHERE lab.team_id = $1 \
           AND ($2::uuid IS NULL OR lab.id = $2) \
           AND ($3::uuid IS NULL OR member.user_id = $3) \
         ON CONFLICT (lab_id, user_id) DO NOTHING",
        team_id,
        lab_id,
        user_id,
    )
    .execute(connection)
    .await?;
    Ok(())
}

fn slugify(value: &str) -> String {
    let slug = value
        .to_lowercase()
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character
            } else {
                '-'
            }
        })
        .collect::<String>()
        .split('-')
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("-");
    if slug.is_empty() {
        "lab".to_owned()
    } else {
        slug
    }
}

impl PgCoreControlStore {
    /// Quota and globally unique slug admission share the aggregate transaction.
    pub async fn create_team_lab(
        &self,
        user_id: Uuid,
        team_id: Uuid,
        name: &str,
        description: Option<&str>,
        max_labs: i64,
    ) -> Result<CreatedLab, LabWriteError> {
        let mut transaction = self.pool().begin().await?;
        sqlx::query!(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            format!("lab-admission:{team_id}")
        )
        .execute(&mut *transaction)
        .await?;
        sqlx::query!("SELECT pg_advisory_xact_lock(hashtextextended('lab-slug-all', 0))")
            .execute(&mut *transaction)
            .await?;
        self.authorize_team_action_tx(&mut transaction, team_id, user_id, TeamAction::CreateLab)
            .await?;
        let current_labs: i64 = sqlx::query_scalar!(
            "SELECT count(*) AS \"value!\" FROM labs WHERE team_id = $1",
            team_id
        )
        .fetch_one(&mut *transaction)
        .await?;
        if current_labs >= max_labs {
            return Err(StoreError::Forbidden(format!(
                "Lab quota exceeded: maximum {max_labs} per team"
            ))
            .into());
        }

        let base_slug = slugify(name);
        let mut slug = base_slug.clone();
        let mut counter = 1_u64;
        loop {
            let taken: bool = sqlx::query_scalar!(
                "SELECT EXISTS (SELECT 1 FROM labs WHERE slug = $1) AS \"value!\"",
                &slug
            )
            .fetch_one(&mut *transaction)
            .await?;
            if !taken {
                break;
            }
            slug = format!("{base_slug}-{counter}");
            counter += 1;
        }

        let lab_id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, $4, $5, 'main', now())",
            lab_id,
            user_id,
            team_id,
            name,
            &slug
        )
        .execute(&mut *transaction)
        .await?;
        if let Some(description) = description {
            sqlx::query!(
                "UPDATE labs SET description = $2 WHERE id = $1",
                lab_id,
                description
            )
            .execute(&mut *transaction)
            .await?;
        }
        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role) \
             VALUES ($1, $2, $3, 'admin') \
             ON CONFLICT (lab_id, user_id) DO UPDATE SET role = 'admin', custom_role_id = NULL",
            Uuid::new_v4(),
            lab_id,
            user_id,
        )
        .execute(&mut *transaction)
        .await?;
        let default_session_id = Uuid::new_v4();
        super::session_initialization::initialize_session_tx(
            &mut transaction,
            super::session_initialization::InitialSession {
                created_by_agent_id: None,
                session_id: default_session_id,
                lab_id,
                user_id,
                title: "default-workspace",
                visible: true,
                controller: None,
                authoring_compute_pool_id: None,
            },
        )
        .await?;
        sqlx::query!(
            "INSERT INTO compute_pools \
             (id, lab_id, name, scope, owner_user_id, metadata, created_at) \
         VALUES ($1, $2, 'default', 'lab', NULL, '{}'::jsonb, now())",
            Uuid::new_v4(),
            lab_id
        )
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await.map_err(LabWriteError::commit)?;
        Ok(CreatedLab {
            lab_id,
            initial_session_id: default_session_id,
        })
    }

    pub async fn update_lab(
        &self,
        user_id: Uuid,
        lab_id: Uuid,
        name: Option<String>,
        description: Option<Option<String>>,
    ) -> Result<(), LabWriteError> {
        let name = match name {
            Some(name) => {
                let name = name.trim().to_owned();
                if name.is_empty() {
                    return Err(StoreError::Validation("name must not be empty".to_string()).into());
                }
                Some(name)
            }
            None => None,
        };
        if name.is_none() && description.is_none() {
            return Err(
                StoreError::Validation("at least one lab field is required".to_string()).into(),
            );
        }
        let name_supplied = name.is_some();
        let description_supplied = description.is_some();
        let description = description.flatten();
        let mut tx = self.pool().begin().await?;
        self.authorize_lab_action_for_update_tx(&mut tx, lab_id, user_id, LabAction::Update)
            .await?;
        sqlx::query!(
            "UPDATE labs \
         SET name = CASE WHEN $2 THEN $3 ELSE name END, \
             description = CASE WHEN $4 THEN $5 ELSE description END, \
             updated_at = now() \
         WHERE id = $1",
            lab_id,
            name_supplied,
            name,
            description_supplied,
            description
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await.map_err(LabWriteError::commit)?;
        Ok(())
    }
}
