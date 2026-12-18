use crate::ApplicationError;

use std::collections::HashMap;

use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    Json,
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use uuid::Uuid;

use athena_core_control_service::store::StoreError;

use super::{
    admitted_run_for_caller_with_action, app_error, authenticate, store_error, RunsBrowserHttpState,
};

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RunNodeSessionsQuery {
    node_id: String,
}

#[derive(Debug, sqlx::FromRow)]
struct RunNodeSessionRow {
    id: Uuid,
    title: String,
    created_at: DateTime<Utc>,
    last_activity: DateTime<Utc>,
}

#[derive(Debug, sqlx::FromRow)]
struct RunNodeAgentRow {
    id: Uuid,
    session_id: Uuid,
    ordinal: i32,
    title: Option<String>,
    starter_preview: String,
    created_at: DateTime<Utc>,
    ended_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
pub(super) struct BrowserRunNodeAgentResponse {
    id: String,
    ordinal: i32,
    display_name: String,
    starter_preview: String,
    is_open: bool,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub(super) struct BrowserRunNodeSessionResponse {
    id: String,
    title: String,
    created_at: DateTime<Utc>,
    last_activity: DateTime<Utc>,
    agent_count: usize,
    agents: Vec<BrowserRunNodeAgentResponse>,
}

#[derive(Debug, Serialize)]
pub(super) struct BrowserRunNodeSessionsResponse {
    sessions: Vec<BrowserRunNodeSessionResponse>,
}

#[derive(Debug, sqlx::FromRow)]
struct RunLaunchSurfaceRow {
    session_id: Uuid,
    agent_id: Option<Uuid>,
}

#[derive(Debug, Serialize)]
pub(super) struct BrowserRunLaunchSurfaceResponse {
    session_id: String,
    agent_id: Option<String>,
}

fn browser_run_node_sessions_response(
    sessions: Vec<RunNodeSessionRow>,
    agents: Vec<RunNodeAgentRow>,
) -> BrowserRunNodeSessionsResponse {
    let mut agents_by_session: HashMap<Uuid, Vec<BrowserRunNodeAgentResponse>> = HashMap::new();
    for agent in agents {
        agents_by_session
            .entry(agent.session_id)
            .or_default()
            .push(BrowserRunNodeAgentResponse {
                id: agent.id.to_string(),
                ordinal: agent.ordinal,
                display_name: agent
                    .title
                    .filter(|title| !title.is_empty())
                    .unwrap_or_else(|| format!("Agent {}", agent.ordinal)),
                starter_preview: agent.starter_preview,
                is_open: agent.ended_at.is_none(),
                created_at: agent.created_at,
            });
    }
    BrowserRunNodeSessionsResponse {
        sessions: sessions
            .into_iter()
            .map(|session| {
                let agents = agents_by_session.remove(&session.id).unwrap_or_default();
                BrowserRunNodeSessionResponse {
                    id: session.id.to_string(),
                    title: session.title,
                    created_at: session.created_at,
                    last_activity: session.last_activity,
                    agent_count: agents.len(),
                    agents,
                }
            })
            .collect(),
    }
}

pub(super) async fn get_run_node_sessions(
    State(RunsBrowserHttpState { auth, runs: state }): State<RunsBrowserHttpState>,
    headers: HeaderMap,
    crate::ApiPath(raw_run_id): crate::ApiPath<String>,
    crate::ApiQuery(query): crate::ApiQuery<RunNodeSessionsQuery>,
) -> Result<Json<BrowserRunNodeSessionsResponse>, ApplicationError> {
    let principal = authenticate(&state, &auth, &headers).await?;
    let (run_id, lab_id, _) = admitted_run_for_caller_with_action(
        &state,
        &raw_run_id,
        &principal,
        athena_core_control::LabAction::ViewRuns,
    )
    .await?;
    let node_id = query.node_id.trim();
    if node_id.is_empty() {
        return Err(app_error(
            StatusCode::BAD_REQUEST,
            "node_id must be a non-empty string".to_string(),
        ));
    }

    // Exact links may bypass collection visibility, but archived Sessions are
    // no longer active authoring surfaces and cannot be hydrated by the browser.
    let sessions = sqlx::query_as!(
        RunNodeSessionRow,
        "SELECT id, title, created_at, last_activity \
         FROM athena_sessions \
         WHERE lab_id = $1 AND controller_run_id = $2 AND controller_node_id = $3 \
           AND archived_at IS NULL AND archive_operation_id IS NULL \
         ORDER BY last_activity DESC, created_at DESC, id DESC \
         LIMIT 100",
        lab_id,
        run_id,
        node_id,
    )
    .fetch_all(state.store.pool())
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;
    if sessions.is_empty() {
        return Ok(Json(BrowserRunNodeSessionsResponse {
            sessions: Vec::new(),
        }));
    }

    let session_ids = sessions
        .iter()
        .map(|session| session.id)
        .collect::<Vec<_>>();
    // Ordinary Agents remain owner-private and absent from this surface. Exact
    // controller provenance makes an Agent readable through its Run/node link;
    // mutation authority remains owner/controller exact.
    let agents = sqlx::query_as!(
        RunNodeAgentRow,
        "SELECT id, session_id, ordinal, title, starter_preview, created_at, ended_at \
         FROM session_transcripts \
         WHERE session_id = ANY($1) \
           AND controller_run_id = $2 AND controller_node_id = $3 \
         ORDER BY session_id, ordinal ASC, created_at ASC, id ASC",
        &session_ids,
        run_id,
        node_id,
    )
    .fetch_all(state.store.pool())
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;

    Ok(Json(browser_run_node_sessions_response(sessions, agents)))
}

pub(super) async fn get_run_launch_surface(
    State(RunsBrowserHttpState { auth, runs: state }): State<RunsBrowserHttpState>,
    headers: HeaderMap,
    crate::ApiPath(raw_run_id): crate::ApiPath<String>,
) -> Result<Json<Option<BrowserRunLaunchSurfaceResponse>>, ApplicationError> {
    let principal = authenticate(&state, &auth, &headers).await?;
    let (run_id, _lab_id, user_id) = admitted_run_for_caller_with_action(
        &state,
        &raw_run_id,
        &principal,
        athena_core_control::LabAction::ViewRuns,
    )
    .await?;
    // Keep this aligned with ordinary exact Session hydration: unlisted is
    // linkable, while archived belongs to the separate historical Agent API.
    let surface = sqlx::query_as!(
        RunLaunchSurfaceRow,
        "SELECT run.launch_session_id AS \"session_id!\", \
                CASE WHEN transcript.user_id = $2 AND transcript.session_id = session.id \
                     THEN transcript.id ELSE NULL END AS \"agent_id?\" \
         FROM runs run \
         JOIN athena_sessions session \
           ON session.id = run.launch_session_id AND session.lab_id = run.lab_id \
         LEFT JOIN session_transcripts transcript ON transcript.id = run.launch_transcript_id \
         WHERE run.id = $1 \
           AND session.archived_at IS NULL AND session.archive_operation_id IS NULL",
        run_id,
        user_id,
    )
    .fetch_optional(state.store.pool())
    .await
    .map_err(|error| store_error(StoreError::from(error)))?;

    Ok(Json(surface.map(|surface| {
        BrowserRunLaunchSurfaceResponse {
            session_id: surface.session_id.to_string(),
            agent_id: surface.agent_id.map(|id| id.to_string()),
        }
    })))
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, Utc};
    use serde_json::json;
    use uuid::Uuid;

    use super::{
        browser_run_node_sessions_response, BrowserRunLaunchSurfaceResponse, RunNodeAgentRow,
        RunNodeSessionRow,
    };

    #[test]
    fn run_node_session_projection_keeps_only_explicit_private_agent_rows() {
        let session_id = Uuid::new_v4();
        let created_at = DateTime::parse_from_rfc3339("2026-08-01T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let response = browser_run_node_sessions_response(
            vec![RunNodeSessionRow {
                id: session_id,
                title: "Research candidate".to_string(),
                created_at,
                last_activity: created_at,
            }],
            vec![
                RunNodeAgentRow {
                    id: Uuid::new_v4(),
                    session_id,
                    ordinal: 1,
                    title: None,
                    starter_preview: "First pass".to_string(),
                    created_at,
                    ended_at: None,
                },
                RunNodeAgentRow {
                    id: Uuid::new_v4(),
                    session_id,
                    ordinal: 2,
                    title: Some("Gate triage".to_string()),
                    starter_preview: "Gate wake".to_string(),
                    created_at,
                    ended_at: Some(created_at),
                },
            ],
        );
        let payload = serde_json::to_value(response).expect("serialize node sessions");

        assert_eq!(payload["sessions"][0]["agent_count"], json!(2));
        assert_eq!(
            payload["sessions"][0]["agents"][0]["display_name"],
            json!("Agent 1")
        );
        assert_eq!(payload["sessions"][0]["agents"][0]["is_open"], json!(true));
        assert_eq!(payload["sessions"][0]["agents"][1]["is_open"], json!(false));
        assert!(payload["sessions"][0].get("controller_run_id").is_none());
        assert!(payload["sessions"][0]["agents"][0].get("user_id").is_none());
        assert!(payload["sessions"][0]["agents"][0]
            .get("controller_node_id")
            .is_none());
    }

    #[test]
    fn launch_surface_serializes_only_the_authorized_agent_projection() {
        let response = BrowserRunLaunchSurfaceResponse {
            session_id: Uuid::new_v4().to_string(),
            agent_id: Some(Uuid::new_v4().to_string()),
        };
        let payload = serde_json::to_value(response).expect("serialize launch surface");

        assert!(payload.get("session_id").is_some());
        assert!(payload.get("agent_id").is_some());
        assert!(payload.get("launch_transcript_id").is_none());
        assert!(payload.get("principal_user_id").is_none());
    }
}
