//! Typed resource projections over the existing domain-owned session stores.

use athena_core_control::normalize_repo_identity;
use athena_core_control_service::store::{
    agent_tree, session_api_authority::AuthorizedAgent, session_attachments,
    session_lifecycle::CreatePublicAgentOutcome, PgCoreControlStore, StoreError,
};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::run_api::ApplicationError;

use super::{
    AgentApprovalMode, AgentResource, RepoResource, SessionRepoAuthoring,
    SessionRepoAuthoringState, SessionRepoResource, SessionResource,
};

pub(super) async fn repos_in_lab_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
) -> Result<Vec<RepoResource>, ApplicationError> {
    let rows = sqlx::query!(
        "SELECT name, repo_url FROM workspaces \
         WHERE lab_id = $1 AND repo_url IS NOT NULL",
        lab_id
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(StoreError::from)
    .map_err(ApplicationError::known_from_store_error)?;
    let mut repos: Vec<RepoResource> = rows
        .into_iter()
        .filter_map(|row| {
            let repo_url = row.repo_url?;
            let canonical_ref = normalize_repo_identity(&repo_url);
            if canonical_ref.is_empty() {
                return None;
            }
            Some(RepoResource {
                canonical_ref,
                name: row.name,
            })
        })
        .collect();
    repos.sort_by(|a, b| {
        a.name
            .cmp(&b.name)
            .then_with(|| a.canonical_ref.cmp(&b.canonical_ref))
    });
    Ok(repos)
}

pub(super) async fn repo_in_lab_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    requested_ref: &str,
) -> Result<RepoResource, ApplicationError> {
    let canonical_ref = normalize_repo_identity(requested_ref);
    if canonical_ref.is_empty() {
        return Err(ApplicationError::known_invalid(
            "invalid_repo_ref",
            "canonical_ref",
            "canonical_ref must identify a repository",
        ));
    }
    let repos = repos_in_lab_tx(tx, lab_id).await?;
    let mut matches = repos
        .into_iter()
        .filter(|repo| repo.canonical_ref == canonical_ref);
    let repo = matches.next().ok_or_else(|| {
        ApplicationError::known_missing("repo_not_found", "Repository is not known in this lab")
    })?;
    if matches.next().is_some() {
        return Err(ApplicationError::known_conflict(
            "ambiguous_repo_ref",
            "Repository identity resolves to more than one workspace",
        ));
    }
    Ok(repo)
}

pub(super) async fn workspace_id_for_repo(
    pool: &PgPool,
    lab_id: Uuid,
    requested_ref: &str,
) -> Result<(Uuid, RepoResource), ApplicationError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(StoreError::from)
        .map_err(ApplicationError::known_from_store_error)?;
    let result = workspace_id_for_repo_tx(&mut tx, lab_id, requested_ref).await?;
    tx.commit()
        .await
        .map_err(StoreError::from)
        .map_err(ApplicationError::known_from_store_error)?;
    Ok(result)
}

pub(super) async fn workspace_id_for_repo_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    requested_ref: &str,
) -> Result<(Uuid, RepoResource), ApplicationError> {
    let canonical_ref = normalize_repo_identity(requested_ref);
    if canonical_ref.is_empty() {
        return Err(ApplicationError::known_invalid(
            "invalid_repo_ref",
            "repos.canonical_ref",
            "canonical_ref must identify a repository",
        ));
    }
    let rows = sqlx::query!(
        "SELECT id, name, repo_url FROM workspaces \
         WHERE lab_id = $1 AND repo_url IS NOT NULL FOR SHARE",
        lab_id
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(StoreError::from)
    .map_err(ApplicationError::known_from_store_error)?;
    let mut matches = rows.into_iter().filter_map(|row| {
        let repo_url = row.repo_url?;
        (normalize_repo_identity(&repo_url) == canonical_ref).then_some((
            row.id,
            RepoResource {
                canonical_ref: canonical_ref.clone(),
                name: row.name,
            },
        ))
    });
    let repo = matches.next().ok_or_else(|| {
        ApplicationError::known_missing("repo_not_found", "Repository is not known in this lab")
    })?;
    if matches.next().is_some() {
        return Err(ApplicationError::known_conflict(
            "ambiguous_repo_ref",
            "Repository identity resolves to more than one workspace",
        ));
    }
    Ok(repo)
}

pub(super) async fn project_session(
    store: &PgCoreControlStore,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<SessionResource, ApplicationError> {
    retry_session_projection(|| async {
        let mut tx = begin_session_projection(store.pool()).await?;
        let session = project_session_tx(&mut tx, session_id, Some(user_id), true).await?;
        tx.commit().await.map_err(super::application::store_error)?;
        Ok(session)
    })
    .await
}

/// Retry only the complete snapshot owner, including authority checks and commit.
pub(super) async fn retry_session_projection<T, F, Fut>(read: F) -> Result<T, ApplicationError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, ApplicationError>>,
{
    athena_core_control_service::store::read_snapshot::retry_read_snapshot(
        read,
        |error: &ApplicationError| error.retryable_transaction,
    )
    .await
}

pub(crate) async fn begin_session_projection(
    pool: &PgPool,
) -> Result<Transaction<'static, Postgres>, ApplicationError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(super::application::store_error)?;
    sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await
        .map_err(super::application::store_error)?;
    Ok(tx)
}

pub(super) fn session_repo_authoring_projection(
    selection: &session_attachments::AttachmentSelectionProjection,
    preparation_failure: Option<athena_core_control::Failure>,
) -> SessionRepoAuthoring {
    if !selection.binding_is_in_current_policy
        || selection.surface.materialization_binding_id.is_none()
    {
        SessionRepoAuthoring {
            state: if preparation_failure.is_some() {
                SessionRepoAuthoringState::Unavailable
            } else {
                SessionRepoAuthoringState::Unknown
            },
            head_sha: None,
            dirty: None,
            preparation_failure,
        }
    } else if selection.surface.connection_generation.is_none() {
        SessionRepoAuthoring {
            state: SessionRepoAuthoringState::Unavailable,
            head_sha: None,
            dirty: None,
            preparation_failure,
        }
    } else {
        SessionRepoAuthoring {
            state: SessionRepoAuthoringState::Available,
            head_sha: selection.head_sha.clone(),
            dirty: Some(selection.is_dirty),
            preparation_failure: None,
        }
    }
}

/// Hydrate one ordered caller-private Session snapshot under caller-owned
/// authority locks. `include_archived` is used only by exact mutation replay
/// and immutable Run-origin projection; ordinary Session reads remain
/// active-only.
pub(super) async fn project_session_tx(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    user_id: Option<Uuid>,
    include_archived: bool,
) -> Result<SessionResource, ApplicationError> {
    let session = sqlx::query!(
        "SELECT id, lab_id, title, \
                (archived_at IS NULL AND archive_operation_id IS NULL) AS \"active!\" \
         FROM athena_sessions \
         WHERE id = $1 \
           AND ($2 OR (archived_at IS NULL AND archive_operation_id IS NULL)) \
         FOR SHARE",
        session_id,
        include_archived,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(StoreError::from)
    .map_err(ApplicationError::known_from_store_error)?
    .ok_or_else(|| ApplicationError::known_not_found("Session", session_id))?;
    let Some(user_id) = user_id else {
        return Ok(SessionResource {
            id: session.id,
            title: session.title,
            repos: Vec::new(),
            settings: Default::default(),
        });
    };
    athena_core_control_service::store::session_attachments::lock_session_attachment_contexts_tx(
        tx, session_id, user_id, None,
    )
    .await
    .map_err(ApplicationError::known_from_store_error)?;
    let attachments = sqlx::query!(
        "SELECT attachment.id, attachment.position, \
                attachment.seed_branch_name, attachment.version, \
                workspace.name AS repo_name, \
                context.repo_id AS context_repo_id, \
                context.branch_name AS selected_branch_name \
         FROM session_attachments attachment \
         JOIN workspaces workspace ON workspace.id = attachment.workspace_id \
         JOIN authoring_contexts context \
           ON context.id = attachment.selected_authoring_context_id \
          AND context.workspace_id = attachment.workspace_id \
         WHERE attachment.session_id = $1 AND attachment.user_id = $2 \
           AND workspace.lab_id = $3 AND context.lab_id = $3 \
         ORDER BY attachment.position ASC, attachment.created_at ASC \
         FOR SHARE OF attachment, workspace, context",
        session_id,
        user_id,
        session.lab_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(StoreError::from)
    .map_err(ApplicationError::known_from_store_error)?;
    let mut repos = Vec::with_capacity(attachments.len());
    for attachment in attachments {
        let canonical_ref = normalize_repo_identity(&attachment.context_repo_id);
        if canonical_ref.is_empty() || attachment.context_repo_id != canonical_ref {
            return Err(ApplicationError::known_internal(
                "Session repository context identity is not canonical",
            ));
        }
        let (branch_name, selection_version, authoring) = if session.active {
            let selection = session_attachments::resolve_attachment_availability_selection_tx(
                tx,
                session.lab_id,
                session_id,
                user_id,
                attachment.id,
            )
            .await
            .map_err(ApplicationError::known_from_store_error)?
            .ok_or_else(|| {
                ApplicationError::known_internal(
                    "Session repository selection changed during projection",
                )
            })?;
            let preparation_failure = session_attachments::attachment_preparation_failure_tx(
                tx,
                attachment.id,
                user_id,
                selection.selection_version,
            )
            .await
            .map_err(ApplicationError::known_from_store_error)?;
            let authoring = session_repo_authoring_projection(&selection, preparation_failure);
            let version = u64::try_from(selection.selection_version).map_err(|_| {
                ApplicationError::known_internal("Session repository version is invalid")
            })?;
            (selection.branch_name, version, authoring)
        } else {
            (
                attachment.selected_branch_name,
                u64::try_from(attachment.version).map_err(|_| {
                    ApplicationError::known_internal("Session repository version is invalid")
                })?,
                SessionRepoAuthoring {
                    state: SessionRepoAuthoringState::Unavailable,
                    head_sha: None,
                    dirty: None,
                    preparation_failure: None,
                },
            )
        };
        repos.push(SessionRepoResource {
            id: attachment.id,
            position: u32::try_from(attachment.position).map_err(|_| {
                ApplicationError::known_internal("Session repository position is invalid")
            })?,
            repo: RepoResource {
                canonical_ref,
                name: attachment.repo_name,
            },
            branch_name,
            seed_branch_name: attachment.seed_branch_name,
            selection_version,
            authoring,
        });
    }
    let settings = athena_core_control_service::store::session_patch::session_user_settings_tx(
        tx, session_id, user_id,
    )
    .await
    .map_err(ApplicationError::known_from_store_error)?;
    Ok(SessionResource {
        settings,
        id: session.id,
        title: session.title,
        repos,
    })
}

struct AgentRow {
    id: Uuid,
    session_id: Uuid,
    parent_agent_id: Option<Uuid>,
    status: String,
    activity: Option<String>,
    active_tools: Vec<String>,
    model_route_id: Uuid,
    thinking: Option<serde_json::Value>,
    authority_kind: String,
    authority_role: Option<String>,
    authority_custom_role_id: Option<Uuid>,
    memory_namespaces: Option<Vec<String>>,
    created_at: chrono::DateTime<chrono::Utc>,
    ended_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// Project an Agent after the canonical authority owner has locked and admitted
/// its exact identity. The projection is deliberately scoped by the authorized
/// Agent/Session pair rather than by the viewer, because controller-created
/// Agents have authorized observers and controllers who are not their durable owner.
pub(super) async fn project_authorized_agent_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorized: &AuthorizedAgent,
) -> Result<AgentResource, ApplicationError> {
    let row = sqlx::query_as!(AgentRow,
        r#"SELECT transcript.id, transcript.session_id, transcript.parent_agent_id,
                a.status AS "status!", a.activity AS "activity?", a.active_tools AS "active_tools!",
                transcript.model_route_id, transcript.thinking,
                transcript.authority_kind, transcript.authority_role, transcript.authority_custom_role_id,
                transcript.memory_namespaces, transcript.created_at, transcript.ended_at
         FROM session_transcripts transcript
         JOIN agent_activity a ON a.id = transcript.id
         WHERE transcript.id = $1 AND transcript.session_id = $2"#,
        authorized.agent_id,
        authorized.session_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(StoreError::from)
    .map_err(ApplicationError::known_from_store_error)?
    .ok_or_else(|| ApplicationError::known_not_found("Agent", authorized.agent_id))?;
    let lineage = agent_tree::lineage_tx(tx, row.id)
        .await
        .map_err(ApplicationError::known_from_store_error)?;
    project_agent_row(row, &lineage)
}

fn project_agent_row(
    row: AgentRow,
    lineage: &agent_tree::Lineage,
) -> Result<AgentResource, ApplicationError> {
    let authority = athena_core_control::AgentAuthority::from_stored(
        &row.authority_kind,
        row.authority_role.as_deref(),
        row.authority_custom_role_id,
    )
    .map_err(|_| ApplicationError::known_internal("Agent has an invalid authority"))?;
    Ok(AgentResource {
        parent_agent_id: row.parent_agent_id,
        status: row.status,
        activity: row.activity,
        active_tools: row.active_tools,
        id: row.id,
        session_id: row.session_id,
        model_route_id: row.model_route_id,
        thinking: crate::inference_thinking::from_storage(row.thinking)?,
        approval_mode: parse_approval_mode(&lineage.agent().approval_mode)?,
        effective_approval_mode: lineage
            .approval_mode()
            .map_err(ApplicationError::known_from_store_error)?,
        authority,
        memory_namespaces: row.memory_namespaces,
        created_at: row.created_at,
        closed_at: row.ended_at,
    })
}

pub(super) fn project_created_agent(
    outcome: CreatePublicAgentOutcome,
) -> Result<AgentResource, ApplicationError> {
    let transcript = outcome.transcript;
    Ok(AgentResource {
        parent_agent_id: transcript.parent_agent_id,
        status: transcript.agent_status,
        activity: transcript.activity,
        active_tools: transcript.active_tools,
        id: transcript.id,
        session_id: transcript.session_id,
        model_route_id: transcript.model_route_id,
        thinking: crate::inference_thinking::from_storage(transcript.thinking)?,
        approval_mode: parse_approval_mode(&transcript.approval_mode)?,
        effective_approval_mode: outcome.effective_approval_mode,
        authority: transcript.authority,
        memory_namespaces: transcript.memory_namespaces,
        created_at: transcript.created_at,
        closed_at: transcript.ended_at,
    })
}

pub(super) async fn list_agents_before_tx(
    tx: &mut Transaction<'_, Postgres>,
    session_id: Uuid,
    user_id: Uuid,
    before: Option<(chrono::DateTime<chrono::Utc>, Uuid)>,
    limit_plus_one: i64,
    include_unlisted: bool,
    managed_agent_id: Option<Uuid>,
) -> Result<Vec<AgentResource>, ApplicationError> {
    let (before_created_at, before_id) = before.unzip();
    // Full Agent resources follow history access. Only non-Agent callers can
    // use Run visibility to discover a controller tree.
    let rows = sqlx::query_as!(AgentRow,
        r#"SELECT transcript.id, transcript.session_id, transcript.parent_agent_id,
                a.status AS "status!", a.activity AS "activity?", a.active_tools AS "active_tools!",
                transcript.model_route_id, transcript.thinking,
                transcript.authority_kind, transcript.authority_role, transcript.authority_custom_role_id,
                transcript.memory_namespaces, transcript.created_at, transcript.ended_at
         FROM session_transcripts transcript
         JOIN agent_activity a ON a.id = transcript.id
         JOIN athena_sessions session ON session.id = transcript.session_id
         WHERE transcript.session_id = $1
           AND (
             ($7::uuid IS NOT NULL AND (transcript.id = $7 OR transcript.parent_agent_id = $7))
             OR ($7 IS NULL AND (transcript.user_id = $2 OR ($6 AND EXISTS (
                WITH RECURSIVE path AS (
                  SELECT transcript.parent_agent_id, transcript.controller_run_id, 0 AS depth
                  UNION ALL
                  SELECT p.parent_agent_id, p.controller_run_id, path.depth + 1
                  FROM path JOIN session_transcripts p ON p.id = path.parent_agent_id WHERE path.depth < $8
                ) SELECT 1 FROM path WHERE parent_agent_id IS NULL AND controller_run_id IS NOT NULL
             ))))
           )
           AND transcript.ended_at IS NULL AND (transcript.visible OR $6 OR $7::uuid IS NOT NULL)
           AND transcript.lifecycle_generation = session.lifecycle_generation
           AND session.archived_at IS NULL AND session.archive_operation_id IS NULL
           AND ($3::timestamptz IS NULL
                OR (transcript.created_at, transcript.id) < ($3, $4))
         ORDER BY transcript.created_at DESC, transcript.id DESC LIMIT $5"#,
        session_id,
        user_id,
        before_created_at,
        before_id,
        limit_plus_one,
        include_unlisted,
        managed_agent_id,
        athena_core_control::agent_tree::MAX_AGENT_DEPTH as i32
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(StoreError::from)
    .map_err(ApplicationError::known_from_store_error)?;
    let ids: Vec<_> = rows.iter().map(|row| row.id).collect();
    let paths = agent_tree::lineages_tx(tx, &ids)
        .await
        .map_err(ApplicationError::known_from_store_error)?;
    rows.into_iter()
        .map(|row| {
            let path = paths
                .get(&row.id)
                .ok_or_else(|| ApplicationError::known_not_found("Agent", row.id))?;
            project_agent_row(row, path)
        })
        .collect()
}

fn parse_approval_mode(value: &str) -> Result<AgentApprovalMode, ApplicationError> {
    value
        .parse()
        .map_err(|_| ApplicationError::known_internal("Agent has an invalid approval mode"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control_service::store::session_attachments::{
        AttachmentRuntimeSurface, AttachmentSelectionProjection,
    };

    fn selection(
        binding_is_in_current_policy: bool,
        connection_generation: Option<i64>,
    ) -> AttachmentSelectionProjection {
        AttachmentSelectionProjection {
            attachment_id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
            workspace_id: Uuid::new_v4(),
            selected_authoring_context_id: Uuid::new_v4(),
            selection_version: 1,
            preferred_compute_endpoint_id: Some(Uuid::new_v4()),
            branch_name: "main".to_string(),
            head_sha: Some("a".repeat(40)),
            is_dirty: true,
            published_head_sha: Some("b".repeat(40)),
            binding_is_in_current_policy,
            surface: AttachmentRuntimeSurface {
                target_kind: "managed_worktree",
                binding_kind: "managed_worktree".to_string(),
                authoring_context_id: Uuid::new_v4(),
                branch_name: Some("main".to_string()),
                materialization_binding_id: Some(Uuid::new_v4()),
                host_compute_endpoint_id: Some(Uuid::new_v4()),
                connection_generation,
                worktree_path: Some("/tmp/worktree".to_string()),
                workspace_sync_root: None,
            },
        }
    }

    #[test]
    fn out_of_policy_retained_binding_projects_unknown_authoring_state() {
        let projected = session_repo_authoring_projection(&selection(false, Some(7)), None);

        assert_eq!(projected.state, SessionRepoAuthoringState::Unknown);
        assert_eq!(projected.head_sha, None);
        assert_eq!(projected.dirty, None);
    }

    #[test]
    fn in_policy_binding_without_generation_projects_unavailable_authoring_state() {
        let projected = session_repo_authoring_projection(&selection(true, None), None);

        assert_eq!(projected.state, SessionRepoAuthoringState::Unavailable);
        assert_eq!(projected.head_sha, None);
        assert_eq!(projected.dirty, None);
    }

    #[test]
    fn in_policy_generation_projects_live_authoring_state() {
        let projected = session_repo_authoring_projection(&selection(true, Some(7)), None);

        assert_eq!(projected.state, SessionRepoAuthoringState::Available);
        assert_eq!(projected.head_sha, Some("a".repeat(40)));
        assert_eq!(projected.dirty, Some(true));
    }

    #[test]
    fn preparation_failure_explains_unavailable_selections_and_hides_after_recovery() {
        let failure = athena_core_control::Failure::known(
            athena_core_control::FailureKind::FailedPrecondition,
            "git_failed",
            "error: unknown switch 'z'\nusage: git worktree list",
        );
        for selection in [selection(false, Some(7)), selection(true, None)] {
            let projected = session_repo_authoring_projection(&selection, Some(failure.clone()));
            assert_eq!(projected.state, SessionRepoAuthoringState::Unavailable);
            assert_eq!(projected.preparation_failure.as_ref(), Some(&failure));
            assert_eq!(projected.head_sha, None);
            assert_eq!(projected.dirty, None);
        }
        let recovered = session_repo_authoring_projection(&selection(true, Some(7)), Some(failure));
        assert_eq!(recovered.state, SessionRepoAuthoringState::Available);
        assert_eq!(recovered.preparation_failure, None);
        assert_eq!(recovered.head_sha, Some("a".repeat(40)));
    }
}
