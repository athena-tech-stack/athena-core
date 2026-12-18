use super::*;

/// Resolve the one logical authoring context for a repository branch.
///
/// Authoring contexts are lab-shared branch identities. Sessions and users
/// select them through attachment-user state; they never own or duplicate
/// them. The domain canonicalizer removes only known display/ref prefixes and
/// preserves Git's case-sensitive branch identity.
#[allow(clippy::too_many_arguments)]
pub async fn upsert_canonical_authoring_context(
    pool: &PgPool,
    workspace_id: Uuid,
    lab_id: Uuid,
    repo_id: &str,
    repo_url: Option<&str>,
    branch_name: &str,
    known_remote_name: Option<&str>,
    display_name: Option<&str>,
) -> Result<Uuid, StoreError> {
    let branch_name = athena_core_control::repo_identity::canonicalize_branch_name(
        branch_name,
        known_remote_name,
    )
    .map_err(|error| StoreError::Validation(error.to_string()))?;
    let repo_id = athena_core_control::normalize_repo_identity(repo_id);
    if repo_id.is_empty() {
        return Err(StoreError::Validation(
            "authoring context repository identity is required".to_string(),
        ));
    }

    let workspace = athena_core_control_service::query_as_checked!(
        (Uuid, Option<String>, String),
        "SELECT lab_id, repo_url, name FROM workspaces WHERE id = $1",
        workspace_id
    )
    .fetch_optional(pool)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Workspace",
        id: workspace_id,
    })?;
    let workspace_repo_id = workspace
        .1
        .as_deref()
        .map(athena_core_control::normalize_repo_identity)
        .unwrap_or_default();
    if workspace.0 != lab_id || workspace_repo_id != repo_id {
        return Err(StoreError::Validation(
            "authoring context workspace repository does not match".to_string(),
        ));
    }

    let context_id = sqlx::query_scalar!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name, \
              created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, now(), now()) \
         ON CONFLICT (workspace_id, branch_name) WHERE retired_at IS NULL DO UPDATE SET \
             lab_id = EXCLUDED.lab_id, repo_id = EXCLUDED.repo_id, \
             repo_url = EXCLUDED.repo_url, display_name = EXCLUDED.display_name, \
             updated_at = now() \
         WHERE authoring_contexts.lab_id = EXCLUDED.lab_id \
           AND authoring_contexts.repo_id = EXCLUDED.repo_id \
         RETURNING id",
        Uuid::new_v4(),
        lab_id,
        workspace_id,
        &repo_id,
        repo_url.or(workspace.1.as_deref()),
        &branch_name,
        display_name.or(Some(workspace.2.as_str()))
    )
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| {
        StoreError::Conflict(
            "canonical authoring context belongs to another workspace repository".to_string(),
        )
    })?;

    sqlx::query!(
        "INSERT INTO authoring_context_verification_states \
             (id, authoring_context_id, created_at, updated_at) \
         VALUES ($1, $2, now(), now()) \
         ON CONFLICT (authoring_context_id) DO NOTHING",
        Uuid::new_v4(),
        context_id
    )
    .execute(pool)
    .await?;

    Ok(context_id)
}

/// Seed a newly observed canonical branch from an exact remote head. Existing
/// published state always wins, so a stale branch-list response cannot roll a
/// concurrent publication backward.
pub async fn initialize_canonical_authoring_context_remote_head(
    pool: &PgPool,
    authoring_context_id: Uuid,
    remote_head_sha: &str,
) -> Result<String, StoreError> {
    let remote_head_sha = remote_head_sha.trim();
    if remote_head_sha.is_empty() {
        return Err(StoreError::Validation(
            "remote branch head is required".to_string(),
        ));
    }
    let mut tx = pool.begin().await?;
    let context = athena_core_control_service::query_as_checked!(
        (Uuid, String, String),
        "SELECT lab_id, repo_id, branch_name \
         FROM authoring_contexts WHERE id = $1 AND retired_at IS NULL FOR SHARE",
        authoring_context_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Authoring context",
        id: authoring_context_id,
    })?;
    sqlx::query!(
        "INSERT INTO published_branch_heads \
             (id, lab_id, repo_id, branch_name, commit_sha, updated_at) \
         VALUES ($1, $2, $3, $4, $5, now()) \
         ON CONFLICT (lab_id, repo_id, branch_name) DO NOTHING",
        Uuid::new_v4(),
        context.0,
        &context.1,
        &context.2,
        remote_head_sha
    )
    .execute(&mut *tx)
    .await?;
    let published_head = sqlx::query_scalar!(
        "SELECT commit_sha FROM published_branch_heads \
         WHERE lab_id = $1 AND repo_id = $2 AND branch_name = $3",
        context.0,
        &context.1,
        &context.2
    )
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(published_head)
}

/// Create a branch at an existing immutable publication. The caller holds lab
/// authority and commits the replay receipt in this same transaction. Both
/// inserts are create-only: an existing context or pointer is a name collision.
/// Only an explicit branch source supplies provenance; an exact commit cannot
/// identify which branch the caller intended as the parent or review target.
pub async fn create_published_branch_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: Uuid,
    lab_id: Uuid,
    repo_id: &str,
    branch_name: &str,
    commit_sha: &str,
    seed_branch_name: Option<&str>,
) -> Result<(), StoreError> {
    let snapshot = sqlx::query_scalar!(
        "SELECT id FROM published_snapshots \
         WHERE lab_id = $1 AND repo_id = $2 AND commit_sha = $3 FOR SHARE",
        lab_id,
        repo_id,
        commit_sha
    )
    .fetch_optional(&mut **tx)
    .await?;
    if snapshot.is_none() {
        return Err(StoreError::Validation(
            "Exact published commit is unavailable in this lab and repository".to_string(),
        ));
    }
    let context_id = Uuid::new_v4();
    let inserted = sqlx::query!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, seed_branch_name, display_name, created_at, updated_at) \
         SELECT $1, lab_id, id, $4, repo_url, $5, $6, name, now(), now() \
         FROM workspaces WHERE id = $2 AND lab_id = $3 \
         ON CONFLICT (workspace_id, branch_name) WHERE retired_at IS NULL DO NOTHING",
        context_id, workspace_id, lab_id, repo_id, branch_name, seed_branch_name
    ).execute(&mut **tx).await?;
    if inserted.rows_affected() != 1 {
        return Err(StoreError::Conflict("Branch already exists".to_string()));
    }
    let inserted = sqlx::query!(
        "INSERT INTO published_branch_heads \
             (id, lab_id, repo_id, branch_name, commit_sha, updated_at) \
         VALUES ($1, $2, $3, $4, $5, now()) \
         ON CONFLICT (lab_id, repo_id, branch_name) DO NOTHING",
        Uuid::new_v4(),
        lab_id,
        repo_id,
        branch_name,
        commit_sha
    )
    .execute(&mut **tx)
    .await?;
    if inserted.rows_affected() != 1 {
        return Err(StoreError::Conflict("Branch already exists".to_string()));
    }
    sqlx::query!(
        "INSERT INTO authoring_context_verification_states \
             (id, authoring_context_id, created_at, updated_at) \
         VALUES ($1, $2, now(), now())",
        Uuid::new_v4(),
        context_id
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}
