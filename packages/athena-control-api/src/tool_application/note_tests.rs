use super::execution::{test_application, ResourceToolRequest, ToolApplication, ToolScope};
use crate::{run_api::RunCaller, session_api::CreateSessionCommand, ApplicationError};
use athena_core_control::{
    validate_and_classify_session_tool, validate_session_tool_output, FailureKind, ToolSurface,
};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Clone, Copy, Debug)]
enum Surface {
    Managed,
    McpLab,
    McpSession,
}

struct Fixture {
    application: ToolApplication,
    user_id: Uuid,
    lab_id: Uuid,
    session_id: Uuid,
}

impl Fixture {
    async fn new() -> Option<Self> {
        let seed = crate::run_engine::test_support::fixture(false).await?;
        let application = test_application(seed.store.pool().clone(), 4).unwrap();
        let session = application
            .sessions
            .create_session(
                &RunCaller::Human {
                    user_id: seed.user_id,
                },
                CreateSessionCommand {
                    requested_lab_id: Some(seed.lab_id),
                    title: Some("Note tools".into()),
                    repos: vec![],
                    authoring_pool: None,
                    visible: true,
                    idempotency_key: Uuid::new_v4().to_string(),
                },
            )
            .await
            .unwrap();
        Some(Self {
            application,
            user_id: seed.user_id,
            lab_id: seed.lab_id,
            session_id: session.id,
        })
    }

    async fn call(&self, surface: Surface, input: Value) -> Result<Value, ApplicationError> {
        self.call_tool(surface, "athena_note", input).await
    }

    async fn call_tool(
        &self,
        surface: Surface,
        name: &str,
        mut input: Value,
    ) -> Result<Value, ApplicationError> {
        let output = match surface {
            Surface::Managed => {
                let invocation_meta = validate_and_classify_session_tool(name, &input).unwrap();
                self.application
                    .execute_resource(ResourceToolRequest {
                        command_id: Uuid::new_v4(),
                        principal: crate::tool_application::ToolPrincipal::Human {
                            grant: None,
                            user_id: self.user_id,
                        },
                        scope: ToolScope::Session {
                            lab_id: self.lab_id,
                            session_id: self.session_id,
                        },
                        transcript_id: None,
                        surface: ToolSurface::SessionAgent,
                        tool_name: name.into(),
                        tool_input: input,
                        invocation_meta,
                        attachment_route: None,
                        attachment_snapshot: vec![],
                        cancellation: CancellationToken::new(),
                    })
                    .await?
            }
            Surface::McpLab | Surface::McpSession => {
                match surface {
                    Surface::McpLab => input["lab_id"] = json!(self.lab_id),
                    Surface::McpSession => input["session_id"] = json!(self.session_id),
                    Surface::Managed => unreachable!(),
                }
                self.application
                    .execute_external(self.user_id, name.into(), input, CancellationToken::new())
                    .await?
            }
        };
        validate_session_tool_output(name, &output).unwrap();
        Ok(output)
    }
}

#[tokio::test]
async fn consolidated_notes_preserve_lifecycle_and_memory_controls_on_all_surfaces() {
    for surface in [Surface::Managed, Surface::McpLab, Surface::McpSession] {
        let Some(fixture) = Fixture::new().await else {
            return;
        };
        let first = fixture
            .call(
                surface,
                json!({
                    "action":"save", "title":"Finding", "body":"Original", "namespace":"fieldwork",
                }),
            )
            .await
            .unwrap();
        let namespaces = fixture
            .call(surface, json!({"action": "namespaces"}))
            .await
            .unwrap();
        assert_eq!(namespaces["namespaces"], json!(["default", "fieldwork"]));
        let note_id = first["note"]["id"].clone();
        let second = fixture
            .call(
                surface,
                json!({
                    "action":"save", "title":"Follow-up", "namespace":"fieldwork", "body":format!("Related [finding]({})", first["note"]["url"].as_str().unwrap()),
                }),
            )
            .await
            .unwrap();
        let updated = fixture
            .call(
                Surface::Managed,
                json!({
                    "action":"save", "note_id":note_id, "title":"Finding", "body":"Revised",
                }),
            )
            .await
            .unwrap();
        assert_eq!(updated["note"]["revision"], 2);
        let current = fixture
            .call(surface, json!({"action":"get", "note_id":note_id}))
            .await
            .unwrap();
        assert_eq!(current, updated, "{surface:?}");
        let historical = fixture
            .call(
                surface,
                json!({
                    "action":"get", "note_id":note_id, "revision":1,
                }),
            )
            .await
            .unwrap();
        assert_eq!(historical["note"]["body"], "Original");
        let mut query = json!({
            "action":"list", "namespaces":["fieldwork", "default"], "principal_user_id":fixture.user_id,
            "sort_by":"created", "order":"asc", "limit":1,
        });
        let page = fixture.call(surface, query.clone()).await.unwrap();
        assert_eq!(page["notes"][0]["id"], note_id);
        assert!(page["next_cursor"].is_string());
        query["cursor"] = page["next_cursor"].clone();
        let next = fixture.call(surface, query).await.unwrap();
        assert_eq!(next["notes"][0]["id"], second["note"]["id"]);
        assert!(next["next_cursor"].is_null());
        assert_eq!(
            next["notes"][0]["targets"],
            json!([{"type":"note","id":note_id}])
        );
        let mut history_query = json!({"action":"history", "note_id":note_id, "limit":1});
        let history = fixture.call(surface, history_query.clone()).await.unwrap();
        assert_eq!(history["revisions"][0]["revision"], 2);
        assert!(history["next_cursor"].is_string());
        history_query["cursor"] = history["next_cursor"].clone();
        let prior = fixture.call(surface, history_query).await.unwrap();
        assert_eq!(prior["revisions"][0]["revision"], 1);
        assert!(prior["next_cursor"].is_null());

        fixture
            .application
            .store
            .set_memory_access_disabled(fixture.lab_id, fixture.user_id, true)
            .await
            .unwrap();
        for input in [
            json!({"action":"list"}),
            json!({"action":"get", "note_id":note_id}),
            json!({"action":"save", "title":"Blocked", "body":"Blocked"}),
            json!({"action":"delete", "note_id":note_id}),
            json!({"action":"history", "note_id":note_id}),
        ] {
            let error = fixture.call(surface, input).await.unwrap_err();
            assert_eq!(error.failure.code, "memory_access_disabled", "{surface:?}");
        }
        fixture
            .application
            .store
            .set_memory_access_disabled(fixture.lab_id, fixture.user_id, false)
            .await
            .unwrap();
        let deleted = fixture
            .call(surface, json!({"action":"delete", "note_id":note_id}))
            .await
            .unwrap();
        assert_eq!(deleted["deleted"], true);
        let error = fixture
            .call(surface, json!({"action":"get", "note_id":note_id}))
            .await
            .unwrap_err();
        assert_eq!(error.failure.kind, FailureKind::NotFound);
        let related = fixture
            .call(
                surface,
                json!({"action":"get", "note_id":second["note"]["id"]}),
            )
            .await
            .unwrap();
        assert_eq!(
            related["note"]["targets"],
            json!([{"type":"note","id":note_id}])
        );
    }
}

#[tokio::test]
async fn links_share_resolution_and_resource_urls_on_managed_and_external_surfaces() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    let note = fixture
        .call(
            Surface::Managed,
            json!({"action":"save", "title":"Link contract", "body":"Evidence"}),
        )
        .await
        .unwrap();
    let target = json!({"type":"note", "id":note["note"]["id"]});
    let inspector = json!({"type":"inspector", "id":Uuid::new_v4()});
    let mut expected = None;
    for surface in [Surface::Managed, Surface::McpLab, Surface::McpSession] {
        let bare = json!({"target":inspector});
        if matches!(surface, Surface::Managed) {
            assert!(validate_and_classify_session_tool("athena_link", &bare).is_err());
        } else {
            assert!(fixture
                .call_tool(surface, "athena_link", bare)
                .await
                .is_err());
        }
        let selected = fixture
            .call_tool(
                surface,
                "athena_link",
                json!({"target":inspector, "view":{"run_ids":[Uuid::new_v4()]}}),
            )
            .await
            .unwrap();
        assert_eq!(selected["status"], "unavailable");
        assert!(selected["url"].as_str().unwrap().contains("?run_ids="));
        let result = fixture
            .call_tool(surface, "athena_link", json!({"target":target}))
            .await
            .unwrap();
        assert_eq!(result["url"], note["note"]["url"]);
        assert_eq!(result["lab_id"], json!(fixture.lab_id));
        assert_eq!(result["target"], target);
        assert_eq!(result["status"], "available");
        if let Some(expected) = &expected {
            assert_eq!(&result, expected);
        }
        expected = Some(result);
    }
    let unknown = fixture
        .call_tool(
            Surface::McpLab,
            "athena_link",
            json!({"target":{"type":"gate", "id":Uuid::new_v4()}}),
        )
        .await
        .unwrap();
    assert_eq!(unknown["status"], "unavailable");
    let resolved = fixture
        .application
        .references
        .resolve(
            fixture.lab_id,
            fixture.user_id,
            crate::references::ReferenceRequest::Url(crate::references::ReferenceUrl {
                url: note["note"]["url"].as_str().unwrap().into(),
            }),
        )
        .await
        .unwrap();
    assert_eq!(serde_json::to_value(resolved).unwrap(), expected.unwrap());
    fixture
        .application
        .store
        .set_memory_access_disabled(fixture.lab_id, fixture.user_id, true)
        .await
        .unwrap();
    for surface in [Surface::Managed, Surface::McpLab, Surface::McpSession] {
        let error = fixture
            .call_tool(surface, "athena_link", json!({"target":target}))
            .await
            .unwrap_err();
        assert_eq!(error.failure.code, "memory_access_disabled");
    }
}
