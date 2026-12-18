//! Shared notes application surface used by HTTP and agent tools.

use crate::live_fanout::LiveNotification;
use crate::{
    auth::{authenticate_api_caller, authorize_api_lab_action, AuthConfig},
    ApplicationError,
};
use athena_core_control::notes::{
    Note, NoteGraph, NoteGraphQuery, NoteHistoryPage, NotePage, NoteQuery, SaveNote,
};
use athena_core_control::references::ReferenceUrls;
use athena_core_control::LabAction;
use athena_core_control_service::store::PgCoreControlStore;
use athena_proto::notification::v1 as notification_pb;
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::{extract::State, http::HeaderMap, Json, Router};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

pub(crate) fn publish_notes_invalidated(runtime: &RuntimePlaneState, lab: Uuid, note: Uuid) {
    crate::live_fanout::publish_lab_notification(
        runtime,
        lab,
        LiveNotification::NotesInvalidated(notification_pb::NotesInvalidated {
            lab_id: lab.to_string(),
            note_id: note.to_string(),
        }),
    );
}

#[derive(Clone)]
struct NotesState {
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
    urls: ReferenceUrls,
}

pub fn public_api_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
    urls: ReferenceUrls,
) -> aide::axum::ApiRouter {
    aide::axum::ApiRouter::new()
        .api_route(
            "/api/v1/labs/:lab_id/notes/list",
            aide::axum::routing::post_with(list, |op| {
                op.id("list_notes")
                    .tag("Notes")
                    .summary("List lab notes")
                    .description("Query and list notes in a lab.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/notes/get",
            aide::axum::routing::post_with(get, |op| {
                op.id("get_note")
                    .tag("Notes")
                    .summary("Get a lab note")
                    .description("Retrieve a single note and its content from a lab.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/notes/save",
            aide::axum::routing::post_with(save, |op| {
                op.id("save_note")
                    .tag("Notes")
                    .summary("Create or update a lab note")
                    .description("Create a new note or save a revised version in a lab.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/notes/delete",
            aide::axum::routing::post_with(delete, |op| {
                op.id("delete_note")
                    .tag("Notes")
                    .summary("Delete a lab note")
                    .description("Delete a note from a lab.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/notes/history",
            aide::axum::routing::post_with(history, |op| {
                op.id("note_history")
                    .tag("Notes")
                    .summary("List note revision history")
                    .description("Retrieve prior revisions for a note in a lab.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/notes/graph",
            aide::axum::routing::post_with(graph, |op| {
                op.id("note_graph")
                    .tag("Notes")
                    .summary("Query the lab note reference graph")
                    .description("Retrieve linked notes, runs, and artifacts in a lab.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/notes/namespaces",
            aide::axum::routing::get_with(namespaces, |op| {
                op.id("list_note_namespaces")
                    .tag("Notes")
                    .summary("List note namespaces in a lab")
                    .description("List namespaces used by Notes and the default namespace.")
                    .security_requirement("bearerAuth")
            }),
        )
        .api_route(
            "/api/v1/labs/:lab_id/notes/memory-access",
            aide::axum::routing::get_with(memory_access, |op| {
                op.id("get_note_memory_access")
                    .tag("Notes")
                    .summary("Get agent memory access setting")
                    .description(
                        "Check whether agent memory access to notes is disabled for a lab.",
                    )
                    .security_requirement("bearerAuth")
            })
            .put_with(set_memory_access, |op| {
                op.id("set_note_memory_access")
                    .tag("Notes")
                    .summary("Update agent memory access setting")
                    .description("Enable or disable agent memory access to notes for a lab.")
                    .security_requirement("bearerAuth")
            }),
        )
        .with_state(NotesState {
            store,
            auth,
            runtime,
            urls,
        })
}

pub fn routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    runtime: RuntimePlaneState,
    urls: ReferenceUrls,
) -> Router {
    public_api_routes(store, auth, runtime, urls).into()
}

async fn authenticate_note_caller(
    state: &NotesState,
    headers: &HeaderMap,
    lab: Uuid,
    action: LabAction,
) -> Result<Uuid, ApplicationError> {
    let principal = authenticate_api_caller(state.store.pool(), &state.auth, headers).await?;
    authorize_api_lab_action(&state.store, &principal, lab, action).await
}

#[derive(Serialize, JsonSchema)]
struct NoteEnvelope {
    note: Note,
}

#[derive(Serialize, JsonSchema)]
struct DeleteNoteResponse {
    note_id: Uuid,
    deleted: bool,
}

async fn list(
    State(state): State<NotesState>,
    headers: HeaderMap,
    crate::ApiPath(lab): crate::ApiPath<Uuid>,
    aide::UseApi(crate::ApiJson(input), _): aide::UseApi<crate::ApiJson<Value>, Json<NoteQuery>>,
) -> Result<Json<NotePage>, ApplicationError> {
    let user_id = authenticate_note_caller(&state, &headers, lab, LabAction::ViewNotes).await?;
    state
        .store
        .list_notes(lab, user_id, decode::<NoteQuery>(input)?)
        .await
        .map(Json)
        .map_err(ApplicationError::known_from_store_error)
}

async fn get(
    State(state): State<NotesState>,
    headers: HeaderMap,
    crate::ApiPath(lab): crate::ApiPath<Uuid>,
    aide::UseApi(crate::ApiJson(input), _): aide::UseApi<crate::ApiJson<Value>, Json<Get>>,
) -> Result<Json<NoteEnvelope>, ApplicationError> {
    let user_id = authenticate_note_caller(&state, &headers, lab, LabAction::ViewNotes).await?;
    let request: Get = decode(input)?;
    let note = state
        .store
        .get_note(lab, user_id, request.note_id, request.revision)
        .await
        .map_err(ApplicationError::known_from_store_error)?;
    Ok(Json(NoteEnvelope { note }))
}

async fn save(
    State(state): State<NotesState>,
    headers: HeaderMap,
    crate::ApiPath(lab): crate::ApiPath<Uuid>,
    aide::UseApi(crate::ApiJson(input), _): aide::UseApi<crate::ApiJson<Value>, Json<SaveNote>>,
) -> Result<Json<NoteEnvelope>, ApplicationError> {
    let user_id = authenticate_note_caller(&state, &headers, lab, LabAction::ManageNotes).await?;
    let note = state
        .store
        .save_note(&state.urls, lab, user_id, decode::<SaveNote>(input)?)
        .await
        .map_err(ApplicationError::from_dispatched_store_mutation)?;
    publish_notes_invalidated(&state.runtime, lab, note.id);
    Ok(Json(NoteEnvelope { note }))
}

async fn delete(
    State(state): State<NotesState>,
    headers: HeaderMap,
    crate::ApiPath(lab): crate::ApiPath<Uuid>,
    aide::UseApi(crate::ApiJson(input), _): aide::UseApi<crate::ApiJson<Value>, Json<Delete>>,
) -> Result<Json<DeleteNoteResponse>, ApplicationError> {
    let user_id = authenticate_note_caller(&state, &headers, lab, LabAction::ManageNotes).await?;
    let request: Delete = decode(input)?;
    state
        .store
        .delete_note(lab, user_id, request.note_id)
        .await
        .map_err(ApplicationError::from_dispatched_store_mutation)?;
    publish_notes_invalidated(&state.runtime, lab, request.note_id);
    Ok(Json(DeleteNoteResponse {
        note_id: request.note_id,
        deleted: true,
    }))
}

async fn history(
    State(state): State<NotesState>,
    headers: HeaderMap,
    crate::ApiPath(lab): crate::ApiPath<Uuid>,
    aide::UseApi(crate::ApiJson(input), _): aide::UseApi<crate::ApiJson<Value>, Json<History>>,
) -> Result<Json<NoteHistoryPage>, ApplicationError> {
    let user_id = authenticate_note_caller(&state, &headers, lab, LabAction::ViewNotes).await?;
    let request: History = decode(input)?;
    state
        .store
        .note_history(lab, user_id, request.note_id, request.cursor, request.limit)
        .await
        .map(Json)
        .map_err(ApplicationError::known_from_store_error)
}

async fn graph(
    State(state): State<NotesState>,
    headers: HeaderMap,
    crate::ApiPath(lab): crate::ApiPath<Uuid>,
    aide::UseApi(crate::ApiJson(input), _): aide::UseApi<
        crate::ApiJson<Value>,
        Json<NoteGraphQuery>,
    >,
) -> Result<Json<NoteGraph>, ApplicationError> {
    let user_id = authenticate_note_caller(&state, &headers, lab, LabAction::ViewNotes).await?;
    let request: NoteGraphQuery = decode(input)?;
    state
        .store
        .note_graph(lab, user_id, request)
        .await
        .map(Json)
        .map_err(ApplicationError::known_from_store_error)
}

#[derive(Serialize, JsonSchema)]
struct NoteNamespacesResponse {
    namespaces: Vec<String>,
}

async fn namespaces(
    State(state): State<NotesState>,
    headers: HeaderMap,
    crate::ApiPath(lab): crate::ApiPath<Uuid>,
) -> Result<Json<NoteNamespacesResponse>, ApplicationError> {
    let user_id = authenticate_note_caller(&state, &headers, lab, LabAction::ViewNotes).await?;
    let namespaces = state
        .store
        .list_note_namespaces(lab, user_id)
        .await
        .map_err(ApplicationError::known_from_store_error)?;
    Ok(Json(NoteNamespacesResponse { namespaces }))
}

async fn memory_access(
    State(state): State<NotesState>,
    headers: HeaderMap,
    crate::ApiPath(lab): crate::ApiPath<Uuid>,
) -> Result<Json<MemoryAccess>, ApplicationError> {
    let user_id = authenticate_note_caller(&state, &headers, lab, LabAction::ViewNotes).await?;
    let disabled = state
        .store
        .memory_access_disabled(lab, user_id)
        .await
        .map_err(ApplicationError::known_from_store_error)?;
    Ok(Json(MemoryAccess {
        memory_access_disabled: disabled,
    }))
}
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct MemoryAccess {
    memory_access_disabled: bool,
}
async fn set_memory_access(
    State(state): State<NotesState>,
    headers: HeaderMap,
    crate::ApiPath(lab): crate::ApiPath<Uuid>,
    crate::ApiJson(input): crate::ApiJson<MemoryAccess>,
) -> Result<Json<MemoryAccess>, ApplicationError> {
    let user_id = authenticate_note_caller(&state, &headers, lab, LabAction::ManageNotes).await?;
    state
        .store
        .set_memory_access_disabled(lab, user_id, input.memory_access_disabled)
        .await
        .map_err(ApplicationError::from_dispatched_store_mutation)?;
    Ok(Json(input))
}

#[cfg(test)]
pub(crate) async fn execute_agent(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    urls: &ReferenceUrls,
    lab: Uuid,
    user: Uuid,
    operation: &str,
    input: Value,
) -> Result<Value, ApplicationError> {
    execute_agent_for_transcript(store, runtime, urls, lab, user, None, operation, input).await
}

pub(crate) async fn execute_agent_for_transcript(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    urls: &ReferenceUrls,
    lab: Uuid,
    user: Uuid,
    transcript_id: Option<Uuid>,
    operation: &str,
    input: Value,
) -> Result<Value, ApplicationError> {
    if transcript_id.is_none() {
        require_agent_memory_access(store, lab, user).await?;
    }
    execute_in_scope(
        store,
        runtime,
        urls,
        lab,
        user,
        transcript_id,
        operation,
        input,
    )
    .await
}

pub(crate) async fn require_agent_memory_access(
    store: &PgCoreControlStore,
    lab: Uuid,
    user: Uuid,
) -> Result<(), ApplicationError> {
    if store
        .memory_access_disabled(lab, user)
        .await
        .map_err(ApplicationError::known_from_store_error)?
    {
        return Err(ApplicationError::known_failed_precondition(
            "memory_access_disabled",
            "Memory access disabled",
        ));
    }
    Ok(())
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Get {
    note_id: Uuid,
    revision: Option<i64>,
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Delete {
    note_id: Uuid,
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct History {
    note_id: Uuid,
    cursor: Option<String>,
    limit: Option<u32>,
}

fn decode<T: serde::de::DeserializeOwned>(input: Value) -> Result<T, ApplicationError> {
    serde_json::from_value(input).map_err(|e| {
        ApplicationError::known_invalid("invalid_note_request", "input", e.to_string())
    })
}

#[cfg(test)]
pub(crate) async fn execute(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    urls: &ReferenceUrls,
    lab: Uuid,
    user: Uuid,
    operation: &str,
    input: Value,
) -> Result<Value, ApplicationError> {
    execute_in_scope(store, runtime, urls, lab, user, None, operation, input).await
}

#[allow(clippy::too_many_arguments)]
async fn execute_in_scope(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    urls: &ReferenceUrls,
    lab: Uuid,
    user: Uuid,
    transcript_id: Option<Uuid>,
    operation: &str,
    input: Value,
) -> Result<Value, ApplicationError> {
    let error = ApplicationError::known_from_store_error;
    match operation {
        "list" => Ok(json!(store
            .list_notes_in_scope(lab, user, decode::<NoteQuery>(input)?, transcript_id)
            .await
            .map_err(error)?)),
        "get" => {
            let request: Get = decode(input)?;
            Ok(
                json!({"note":store.get_note_in_scope(lab, user, request.note_id, request.revision, transcript_id).await.map_err(error)?}),
            )
        }
        "save" => {
            let note = store
                .save_note_in_scope(urls, lab, user, decode::<SaveNote>(input)?, transcript_id)
                .await
                .map_err(ApplicationError::from_dispatched_store_mutation)?;
            publish_notes_invalidated(runtime, lab, note.id);
            Ok(json!({"note": note}))
        }
        "delete" => {
            let request: Delete = decode(input)?;
            store
                .delete_note_in_scope(lab, user, request.note_id, transcript_id)
                .await
                .map_err(ApplicationError::from_dispatched_store_mutation)?;
            publish_notes_invalidated(runtime, lab, request.note_id);
            Ok(json!({"note_id":request.note_id,"deleted":true}))
        }
        "history" => {
            let request: History = decode(input)?;
            Ok(json!(store
                .note_history_in_scope(
                    lab,
                    user,
                    request.note_id,
                    request.cursor,
                    request.limit,
                    transcript_id,
                )
                .await
                .map_err(error)?))
        }
        "namespaces" => {
            let namespaces = store
                .list_note_namespaces_in_scope(lab, user, transcript_id)
                .await
                .map_err(error)?;
            Ok(json!({ "namespaces": namespaces }))
        }
        "graph" => {
            let request: NoteGraphQuery = decode(input)?;
            Ok(json!(store
                .note_graph_in_scope(lab, user, request, transcript_id)
                .await
                .map_err(error)?))
        }
        _ => Err(ApplicationError::known_invalid(
            "invalid_note_operation",
            "operation",
            "Unknown notes operation",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn invalidation_uses_existing_lab_fanout_and_is_lab_scoped() {
        let runtime = RuntimePlaneState::default();
        let lab = Uuid::new_v4();
        let subscriber = Uuid::new_v4();
        let other = Uuid::new_v4();
        let scope = crate::live_fanout::LAB_NOTIFICATION_SCOPE;
        runtime
            .live_events
            .subscribe(scope, [lab], subscriber)
            .unwrap();
        runtime
            .live_events
            .subscribe(scope, [Uuid::new_v4()], other)
            .unwrap();
        let note = Uuid::new_v4();
        publish_notes_invalidated(&runtime, lab, note);
        let event = runtime
            .live_events
            .next(scope, subscriber)
            .envelope
            .unwrap();
        assert_eq!(event.payload["notesInvalidated"]["labId"], lab.to_string());
        assert_eq!(
            event.payload["notesInvalidated"]["noteId"],
            note.to_string()
        );
        assert!(runtime.live_events.next(scope, other).envelope.is_none());
    }

    #[tokio::test]
    async fn memory_switch_blocks_every_agent_operation_but_not_human_notes() {
        let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
            return;
        };
        let pool = sqlx::PgPool::connect(&url).await.unwrap();
        let user = Uuid::new_v4();
        let lab = Uuid::new_v4();
        let team = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO teams (id, name, slug) VALUES ($1, $2, $3)",
            team,
            "Memory test",
            format!("memory-{team}")
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query!("INSERT INTO users (id, email, is_active, email_verified, created_at, personal_team_id, selected_team_id) VALUES ($1, $2, true, true, now(), $3, $3)", user, format!("memory-{user}@example.test"), team).execute(&pool).await.unwrap();
        sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) VALUES ($1, $2, $3, 'Notes test', $4, 'main')", lab, user, team, format!("memory-{lab}")).execute(&pool).await.unwrap();
        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
            Uuid::new_v4(),
            lab,
            user
        )
        .execute(&pool)
        .await
        .unwrap();
        let store = PgCoreControlStore::new(pool);
        let runtime = RuntimePlaneState::default();
        let scope = crate::live_fanout::LAB_NOTIFICATION_SCOPE;
        let subscriber = Uuid::new_v4();
        runtime
            .live_events
            .subscribe(scope, [lab], subscriber)
            .unwrap();
        assert!(!store.memory_access_disabled(lab, user).await.unwrap());
        let saved = execute_agent(
            &store,
            &runtime,
            &ReferenceUrls::new("https://athena.example").unwrap(),
            lab,
            user,
            "save",
            json!({"title":"Before", "body":"memory"}),
        )
        .await
        .unwrap();
        let event = runtime
            .live_events
            .next(scope, subscriber)
            .envelope
            .unwrap();
        assert_eq!(
            event.payload["notesInvalidated"]["noteId"],
            saved["note"]["id"]
        );
        store
            .set_memory_access_disabled(lab, user, true)
            .await
            .unwrap();
        for operation in ["list", "get", "save", "delete", "history"] {
            let error = execute_agent(
                &store,
                &runtime,
                &ReferenceUrls::new("https://athena.example").unwrap(),
                lab,
                user,
                operation,
                json!({"note_id":saved["note"]["id"]}),
            )
            .await
            .unwrap_err();
            assert_eq!(error.failure.code, "memory_access_disabled");
        }
        assert!(runtime
            .live_events
            .next(scope, subscriber)
            .envelope
            .is_none());
        let updated = execute(
            &store,
            &runtime,
            &ReferenceUrls::new("https://athena.example").unwrap(),
            lab,
            user,
            "save",
            json!({"note_id":saved["note"]["id"], "title":"Human edit", "body":"Still accessible"}),
        )
        .await
        .unwrap();
        assert_eq!(updated["note"]["revision"], 2);
        let event = runtime
            .live_events
            .next(scope, subscriber)
            .envelope
            .unwrap();
        assert_eq!(
            event.payload["notesInvalidated"]["noteId"],
            saved["note"]["id"]
        );
        store
            .set_memory_access_disabled(lab, user, false)
            .await
            .unwrap();
        assert!(execute_agent(
            &store,
            &runtime,
            &ReferenceUrls::new("https://athena.example").unwrap(),
            lab,
            user,
            "get",
            json!({"note_id":saved["note"]["id"]})
        )
        .await
        .is_ok());
        assert!(runtime
            .live_events
            .next(scope, subscriber)
            .envelope
            .is_none());
        execute_agent(
            &store,
            &runtime,
            &ReferenceUrls::new("https://athena.example").unwrap(),
            lab,
            user,
            "delete",
            json!({"note_id":saved["note"]["id"]}),
        )
        .await
        .unwrap();
        let event = runtime
            .live_events
            .next(scope, subscriber)
            .envelope
            .unwrap();
        assert_eq!(
            event.payload["notesInvalidated"]["noteId"],
            saved["note"]["id"]
        );
    }
}
