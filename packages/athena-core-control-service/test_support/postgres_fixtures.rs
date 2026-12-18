#![allow(dead_code)]

use sqlx::PgPool;
use uuid::Uuid;

pub async fn seed_registered_inspector_bundle(pool: &PgPool, lab_id: Uuid, revision: &str) {
    let manifest =
        serde_json::json!({"assets": {"dist/index.html": {"offset": 0, "size_bytes": 1}}});
    sqlx::query!(
        "WITH inserted AS (INSERT INTO inspector_bundles (lab_id, revision, storage_key, size_bytes, manifest, status, upload_id, upload_expires_at, accounted) \
         VALUES ($1, $2, $3, 1, $4, 'ready', $5, now(), true) ON CONFLICT DO NOTHING RETURNING lab_id) \
         UPDATE team_storage_usage SET managed_blob_bytes = managed_blob_bytes + 1 \
         WHERE team_id IN (SELECT team_id FROM labs JOIN inserted ON inserted.lab_id = labs.id)",
        lab_id, revision, format!("labs/{lab_id}/inspector-bundles/{revision}.bundle"), manifest, Uuid::new_v4(),
    ).execute(pool).await.expect("seed registered inspector bundle");
}

async fn create_personal_team(pool: &PgPool) -> Uuid {
    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) VALUES ($1, $2, $3)",
        team_id,
        "Fixture personal team",
        format!("fixture-personal-{team_id}")
    )
    .execute(pool)
    .await
    .expect("seed personal team");
    team_id
}

async fn add_personal_team_admin(pool: &PgPool, team_id: Uuid, user_id: Uuid) {
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        team_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed personal team membership");
}

pub async fn seed_user_with_personal_team(pool: &PgPool, user_id: Uuid, email: impl AsRef<str>) {
    let team_id = create_personal_team(pool).await;
    sqlx::query!(
        "INSERT INTO users (id, email, is_active, email_verified, created_at, personal_team_id, selected_team_id) \
         VALUES ($1, $2, true, true, now(), $3, $3)",
        user_id,
        email.as_ref(),
        team_id
    )
    .execute(pool)
    .await
    .expect("seed user");
    add_personal_team_admin(pool, team_id, user_id).await;
}

pub async fn seed_named_user_with_personal_team(
    pool: &PgPool,
    user_id: Uuid,
    email: impl AsRef<str>,
) {
    let team_id = create_personal_team(pool).await;
    sqlx::query!(
        "INSERT INTO users (id, email, display_name, is_active, email_verified, personal_team_id, selected_team_id) VALUES ($1, $2, 'Test User', true, true, $3, $3)",
        user_id,
        email.as_ref(),
        team_id
    )
    .execute(pool)
    .await
    .expect("seed named user");
    add_personal_team_admin(pool, team_id, user_id).await;
}

pub async fn seed_user_with_personal_team_selection(
    pool: &PgPool,
    user_id: Uuid,
    email: impl AsRef<str>,
    selected_team_id: Uuid,
) {
    let personal_team_id = create_personal_team(pool).await;
    sqlx::query!(
        "INSERT INTO users \
             (id, email, selected_team_id, is_active, email_verified, personal_team_id) \
         VALUES ($1, $2, $3, true, true, $4)",
        user_id,
        email.as_ref(),
        selected_team_id,
        personal_team_id
    )
    .execute(pool)
    .await
    .expect("seed selected user");
    add_personal_team_admin(pool, personal_team_id, user_id).await;
}

pub async fn seed_unverified_user_with_personal_team_selection(
    pool: &PgPool,
    user_id: Uuid,
    email: impl AsRef<str>,
    selected_team_id: Uuid,
) {
    let personal_team_id = create_personal_team(pool).await;
    sqlx::query!(
        "INSERT INTO users (id, email, is_active, selected_team_id, personal_team_id) \
         VALUES ($1, $2, true, $3, $4)",
        user_id,
        email.as_ref(),
        selected_team_id,
        personal_team_id
    )
    .execute(pool)
    .await
    .expect("seed unverified selected user");
    add_personal_team_admin(pool, personal_team_id, user_id).await;
}

/// Exercise the store selection transaction with its required mutation claim.
/// Transport tests separately supply the live daemon observation.
pub async fn select_attachment_authoring_context(
    pool: &PgPool,
    command: athena_core_control_service::store::session_attachments::SelectAttachmentAuthoringContext,
) -> Result<
    athena_core_control_service::store::session_attachments::AttachmentSelectionMutation,
    athena_core_control_service::store::StoreError,
> {
    use athena_core_control_service::store::{
        session_attachment_mutations as mutations, session_attachments,
    };
    let authorization =
        athena_core_control_service::store::authorization::AuthorizationService::default();
    let claim = mutations::claim_visible_attachment_mutation(
        pool,
        &authorization,
        command.lab_id,
        command.session_id,
        command.user_id,
        command.attachment_id,
        "select_branch",
        chrono::Duration::seconds(90),
    )
    .await?;
    let result =
        session_attachments::select_attachment_authoring_context(pool, command, claim).await;
    if result.is_err() {
        mutations::complete_attachment_mutation_claim(pool, claim, false).await?;
    }
    result
}

/// Remove inherited team access so revocation tests exercise explicit lab grants.
pub async fn require_explicit_lab_membership(pool: &PgPool, lab_id: Uuid, user_id: Uuid) {
    use athena_core_control_service::store::{
        authorization::resolve_effective_lab_role, PgCoreControlStore,
    };
    let (team_id, _) = resolve_effective_lab_role(pool, lab_id, user_id)
        .await
        .unwrap();
    PgCoreControlStore::new(pool.clone())
        .update_lab_default_team_role(lab_id, user_id, None)
        .await
        .unwrap();
    sqlx::query!(
        "UPDATE team_members SET role = 'member' WHERE team_id = $1 AND user_id = $2",
        team_id,
        user_id
    )
    .execute(pool)
    .await
    .unwrap();
}
