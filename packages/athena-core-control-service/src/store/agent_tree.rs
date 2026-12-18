//! Resolve immutable Agent ancestry and serialize changes to open tree membership.

use std::collections::HashMap;

use athena_core_control::agent_tree::{Relationship, MAX_AGENT_DEPTH, MAX_OPEN_DESCENDANTS};
use athena_core_control::{AgentApprovalMode, AgentAuthority};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::{
    authorization::AuthorizationService,
    session_api_authority::{self, AuthorizedAgent, SessionApiPrincipal},
    StoreError,
};

#[derive(Debug)]
pub struct Ancestor {
    origin_id: Uuid,
    pub id: Uuid,
    pub session_id: Uuid,
    pub lab_id: Uuid,
    pub user_id: Uuid,
    pub parent_agent_id: Option<Uuid>,
    pub controller_run_id: Option<Uuid>,
    pub active: bool,
    pub authority_kind: String,
    pub authority_role: Option<String>,
    pub authority_custom_role_id: Option<Uuid>,
    pub model_route_id: Uuid,
    pub thinking: Option<serde_json::Value>,
    pub owner_credential_id: Option<Uuid>,
    pub approval_mode: String,
    pub memory_namespaces: Option<Vec<String>>,
}

impl Ancestor {
    pub fn authority(&self) -> Result<athena_core_control::AgentAuthority, StoreError> {
        athena_core_control::AgentAuthority::from_stored(
            &self.authority_kind,
            self.authority_role.as_deref(),
            self.authority_custom_role_id,
        )
        .map_err(|_| StoreError::Internal("invalid stored agent authority".into()))
    }
}

/// A validated, nonempty path, from the addressed Agent up to its root.
pub struct Lineage(Vec<Ancestor>);

impl Lineage {
    pub fn agent(&self) -> &Ancestor {
        &self.0[0]
    }

    pub fn root(&self) -> &Ancestor {
        &self.0[self.0.len() - 1]
    }

    pub fn members(&self) -> &[Ancestor] {
        &self.0
    }

    pub fn require_active(&self) -> Result<(), StoreError> {
        if self.0.iter().any(|a| !a.active) {
            return Err(StoreError::Forbidden("Agent tree is inactive".into()));
        }
        Ok(())
    }

    /// None represents the universal set. Some(empty) is the empty set.
    pub fn memory_namespaces(&self) -> Option<Vec<String>> {
        self.0
            .iter()
            .filter_map(|a| a.memory_namespaces.clone())
            .reduce(|mut scope, grant| {
                scope.retain(|name| grant.contains(name));
                scope
            })
    }

    pub fn approval_mode(&self) -> Result<AgentApprovalMode, StoreError> {
        self.0
            .iter()
            .try_fold(AgentApprovalMode::Skip, |current, row| {
                let mode = row
                    .approval_mode
                    .parse()
                    .map_err(|_| StoreError::Internal("Invalid Agent approval mode".into()))?;
                Ok(current.min(mode))
            })
    }

    pub fn check_memory(&self, requested: &[String]) -> Result<(), StoreError> {
        if self
            .memory_namespaces()
            .is_some_and(|allowed| requested.iter().any(|ns| !allowed.contains(ns)))
        {
            return Err(StoreError::Forbidden(
                "Cannot delegate inaccessible memory namespaces".into(),
            ));
        }
        Ok(())
    }

    /// A named role may have a custom action set. Validate it against the live
    /// owner and every configured ceiling without assuming a total role order.
    pub async fn check_role_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        requested: AgentAuthority,
    ) -> Result<(), StoreError> {
        use super::rbac::{
            resolve_agent_grant_tx, resolve_and_authorize_agent_authority_tx,
            CallerAuthorityCeiling,
        };
        let agent = self.agent();
        let (_, target, _) = resolve_and_authorize_agent_authority_tx(
            tx,
            agent.lab_id,
            agent.user_id,
            &CallerAuthorityCeiling::Human,
            Some(requested),
        )
        .await?;
        let grant = resolve_agent_grant_tx(tx, agent.lab_id, agent.id).await?;
        if !grant
            .roles()
            .iter()
            .all(|limit| athena_core_control::can_assign_agent_role(limit, &target))
        {
            return Err(StoreError::Forbidden(
                "Cannot delegate a role beyond the Agent's effective authority".into(),
            ));
        }
        Ok(())
    }

    pub fn relationship_to(&self, target: &Self) -> Relationship {
        let from = self.agent();
        let to = target.agent();
        if from.lab_id != to.lab_id || self.root().id != target.root().id {
            return Relationship::Unrelated;
        }
        if from.id == to.id {
            Relationship::Caller
        } else if from.parent_agent_id == Some(to.id) {
            Relationship::Parent
        } else if to.parent_agent_id == Some(from.id) {
            Relationship::Child
        } else if from.parent_agent_id.is_some() && from.parent_agent_id == to.parent_agent_id {
            Relationship::Sibling
        } else {
            Relationship::Unrelated
        }
    }
}

pub async fn lineage_tx(
    tx: &mut Transaction<'_, Postgres>,
    id: Uuid,
) -> Result<Lineage, StoreError> {
    lineages_tx(tx, &[id])
        .await?
        .remove(&id)
        .ok_or(StoreError::NotFound {
            entity: "Agent",
            id,
        })
}

/// Resolve a page of Agents in one query using the same ancestry checks as a single read.
pub async fn lineages_tx(
    tx: &mut Transaction<'_, Postgres>,
    ids: &[Uuid],
) -> Result<HashMap<Uuid, Lineage>, StoreError> {
    let rows = sqlx::query_as!(
        Ancestor,
        r#"WITH RECURSIVE path AS (
            SELECT id AS origin_id, id, parent_agent_id, 0 AS depth FROM session_transcripts WHERE id = ANY($1)
            UNION ALL
            SELECT path.origin_id, p.id, p.parent_agent_id, path.depth + 1 FROM path
            JOIN session_transcripts p ON p.id = path.parent_agent_id WHERE path.depth < $2
        )
        SELECT path.origin_id AS "origin_id!", t.id, t.session_id, s.lab_id, t.user_id, t.parent_agent_id, t.controller_run_id,
               (t.ended_at IS NULL AND s.archived_at IS NULL AND s.archive_operation_id IS NULL
                AND t.lifecycle_generation = s.lifecycle_generation) AS "active!",
               t.authority_kind, t.authority_role, t.authority_custom_role_id,
               t.model_route_id, t.thinking, t.owner_credential_id, t.approval_mode, t.memory_namespaces
        FROM path JOIN session_transcripts t ON t.id = path.id
        JOIN athena_sessions s ON s.id = t.session_id ORDER BY path.depth"#,
        ids,
        MAX_AGENT_DEPTH as i32
    )
    .fetch_all(&mut **tx)
    .await?;
    let mut paths = HashMap::new();
    for row in rows {
        paths
            .entry(row.origin_id)
            .or_insert_with(|| Lineage(Vec::new()))
            .0
            .push(row);
    }
    for path in paths.values() {
        let agent = path.agent();
        if path.root().parent_agent_id.is_some()
            || path
                .members()
                .iter()
                .any(|row| row.lab_id != agent.lab_id || row.user_id != agent.user_id)
        {
            return Err(StoreError::Forbidden("Invalid Agent ancestry".into()));
        }
    }
    Ok(paths)
}

/// Pin mutable restrictions for a scoped read or write. Edges are immutable,
/// so reloading after the row locks sees every committed policy change.
pub async fn lock_lineage_tx(
    tx: &mut Transaction<'_, Postgres>,
    id: Uuid,
) -> Result<Lineage, StoreError> {
    let path = lineage_tx(tx, id).await?;
    let ids: Vec<_> = path.members().iter().rev().map(|a| a.id).collect();
    sqlx::query_scalar!(
        "SELECT id FROM session_transcripts WHERE id = ANY($1) ORDER BY array_position($1, id) FOR SHARE",
        &ids
    ).fetch_all(&mut **tx).await?;
    lineage_tx(tx, id).await
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Member {
    pub id: Uuid,
    pub session_id: Uuid,
}

/// Include the target even when closed so resume and retry can lock it.
pub async fn subtree_tx(
    tx: &mut Transaction<'_, Postgres>,
    id: Uuid,
) -> Result<Vec<Member>, StoreError> {
    Ok(sqlx::query_as!(
        Member,
        r#"WITH RECURSIVE tree AS (
            SELECT id, session_id FROM session_transcripts WHERE id = $1
            UNION ALL
            SELECT c.id, c.session_id FROM tree
            JOIN session_transcripts c ON c.parent_agent_id = tree.id
            WHERE c.ended_at IS NULL
        )
        SELECT id AS "id!", session_id AS "session_id!" FROM tree ORDER BY id"#,
        id
    )
    .fetch_all(&mut **tx)
    .await?)
}

/// Lock Session rows in UUID order before the root. Recheck the affected set
/// after the root lock, since a different branch can change while we wait.
pub(crate) async fn lock_tree_tx(
    tx: &mut Transaction<'_, Postgres>,
    id: Uuid,
    destination: Option<Uuid>,
) -> Result<Option<Vec<Member>>, StoreError> {
    let path = lineage_tx(tx, id).await?;
    let mut sessions = path
        .members()
        .iter()
        .map(|a| a.session_id)
        .collect::<Vec<_>>();
    sessions.extend(destination);
    if destination.is_none() {
        sessions.extend(subtree_tx(tx, id).await?.iter().map(|m| m.session_id));
    }
    sessions.sort_unstable();
    sessions.dedup();
    sqlx::query_scalar!(
        "SELECT id FROM athena_sessions WHERE id = ANY($1) ORDER BY id FOR UPDATE",
        &sessions
    )
    .fetch_all(&mut **tx)
    .await?;
    sqlx::query_scalar!(
        "SELECT id FROM session_transcripts WHERE id = $1 FOR UPDATE",
        path.root().id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Agent",
        id,
    })?;
    if destination.is_some() {
        return Ok(Some(Vec::new()));
    }
    let members = subtree_tx(tx, id).await?;
    if members.iter().any(|m| !sessions.contains(&m.session_id)) {
        return Ok(None);
    }
    Ok(Some(members))
}

/// Acquire the same subtree fence for Stop, Close and Resume. The action
/// attempt, if any, precedes the sorted Session locks and root lock.
pub(super) async fn begin_supervision(
    pool: &PgPool,
    authorization: &AuthorizationService,
    principal: &SessionApiPrincipal,
    agent_id: Uuid,
) -> Result<(Transaction<'static, Postgres>, AuthorizedAgent, Vec<Member>), StoreError> {
    loop {
        let mut tx = pool.begin().await?;
        if let SessionApiPrincipal::Action { action_match } = principal {
            session_api_authority::lock_action_scope_tx(&mut tx, action_match).await?;
        }
        let members = if let SessionApiPrincipal::ManagedAgent {
            agent_id: sender, ..
        } = principal
        {
            if lock_tree_tx(&mut tx, *sender, None).await?.is_none() {
                tx.rollback().await?;
                continue;
            }
            None
        } else {
            let Some(members) = lock_tree_tx(&mut tx, agent_id, None).await? else {
                tx.rollback().await?;
                continue;
            };
            Some(members)
        };
        let authorized = session_api_authority::authorize_agent_mutation_tx(
            &mut tx,
            authorization,
            principal,
            agent_id,
        )
        .await?;
        let members = match members {
            Some(members) => members,
            None => subtree_tx(&mut tx, agent_id).await?,
        };
        lock_members_tx(&mut tx, &members).await?;
        return Ok((tx, authorized, members));
    }
}

pub(super) async fn lock_members_tx(
    tx: &mut Transaction<'_, Postgres>,
    members: &[Member],
) -> Result<(), StoreError> {
    let ids: Vec<_> = members.iter().map(|m| m.id).collect();
    sqlx::query_scalar!(
        "SELECT id FROM session_transcripts WHERE id = ANY($1) ORDER BY id FOR UPDATE",
        &ids
    )
    .fetch_all(&mut **tx)
    .await?;
    Ok(())
}

/// Call only after locking the root and replaying any previous acceptance.
/// This must be a new statement so READ COMMITTED sees the last slot winner.
pub(crate) async fn admit_child_tx(
    tx: &mut Transaction<'_, Postgres>,
    parent: Uuid,
) -> Result<Lineage, StoreError> {
    let path = lineage_tx(tx, parent).await?;
    path.require_active()?;
    if path.members().len() > MAX_AGENT_DEPTH {
        return Err(StoreError::LimitExceeded {
            resource: "Agent depth",
            scope: "Agent tree",
            limit: MAX_AGENT_DEPTH as i64,
        });
    }
    if subtree_tx(tx, path.root().id).await?.len() > MAX_OPEN_DESCENDANTS {
        return Err(StoreError::LimitExceeded {
            resource: "open descendants",
            scope: "Agent tree",
            limit: MAX_OPEN_DESCENDANTS as i64,
        });
    }
    Ok(path)
}

/// The family roster deliberately carries no transcript or configuration.
#[derive(Debug, serde::Serialize)]
pub struct Relative {
    pub id: Uuid,
    pub session_id: Uuid,
    pub parent_agent_id: Option<Uuid>,
    pub relationship: String,
    pub ordinal: i32,
    pub display_name: String,
    pub starter_preview: Option<String>,
    pub status: String,
    pub pending_count: i32,
    pub activity: Option<String>,
    pub active_tools: Vec<String>,
}

/// Only for an already authorized, active Agent's own context.
pub async fn family_tx(
    tx: &mut Transaction<'_, Postgres>,
    agent_id: Uuid,
) -> Result<Vec<Relative>, StoreError> {
    Ok(sqlx::query_as!(
        Relative,
        r#"SELECT a.id AS "id!", a.session_id AS "session_id!", a.parent_agent_id,
                  CASE WHEN a.id = me.parent_agent_id THEN 'parent'
                       WHEN a.parent_agent_id = me.id THEN 'child'
                       ELSE 'sibling' END AS "relationship!",
                  t.ordinal AS "ordinal!",
                  a.display_name AS "display_name!",
                  t.starter_preview AS "starter_preview?",
                  a.status AS "status!",
                  a.pending_directive_count AS "pending_count!",
                  a.activity AS "activity?", a.active_tools AS "active_tools!"
           FROM session_transcripts me
           JOIN agent_activity a ON a.id = me.parent_agent_id
               OR a.parent_agent_id = me.id OR a.parent_agent_id = me.parent_agent_id
           JOIN session_transcripts t ON t.id = a.id
           JOIN athena_sessions s ON s.id = a.session_id
           WHERE me.id = $1 AND a.id <> me.id AND me.ended_at IS NULL AND a.ended_at IS NULL
             AND s.archived_at IS NULL AND s.archive_operation_id IS NULL
           ORDER BY (a.id = me.parent_agent_id) DESC NULLS LAST,
                    (a.parent_agent_id = me.id), a.id"#,
        agent_id
    )
    .fetch_all(&mut **tx)
    .await?)
}
