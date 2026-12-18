use super::*;
use athena_core_control::{validate_and_classify_session_tool, ToolSurface};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn compute_pool_tools_share_crud_authority_and_bounded_inspection() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let app = crate::tool_application::execution::test_application(pool.clone(), 4).unwrap();
    let call = |user_id, mut input: Value| {
        input["lab_id"] = json!(seed.lab_id);
        app.execute_external(
            user_id,
            "athena_compute_pool".into(),
            input,
            CancellationToken::new(),
        )
    };
    let metadata = json!({"description":"x".repeat(30_000)});
    let created = call(
        seed.owner_user_id,
        json!({
            "action":"create", "scope":"personal", "name":"  private  ", "metadata":metadata,
        }),
    )
    .await
    .unwrap();
    assert_eq!(created.as_object().unwrap().len(), 2);
    let id = created["compute_pool_id"].clone();
    let compute_pool_id: Uuid = serde_json::from_value(id.clone()).unwrap();

    // HTTP and tools use the same authorized application owner and persisted rows.
    let rows = crate::compute::pools::list_for_user(&app.store, seed.lab_id, seed.owner_user_id)
        .await
        .unwrap();
    let row = rows.iter().find(|row| row.id == compute_pool_id).unwrap();
    assert_eq!(row.name, "private");
    assert_eq!(row.metadata, metadata);
    let listed = call(seed.peer_user_id, json!({"action":"list"}))
        .await
        .unwrap();
    assert!(!listed["data"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["id"] == id));
    for input in [
        json!({"action":"get", "compute_pool_id":id}),
        json!({"action":"update", "compute_pool_id":id, "metadata":{}}),
        json!({"action":"delete", "compute_pool_id":id}),
        json!({"action":"create", "scope":"lab", "name":"forbidden"}),
    ] {
        assert!(call(seed.peer_user_id, input).await.is_err());
    }

    let detail = call(
        seed.owner_user_id,
        json!({"action":"get", "compute_pool_id":id}),
    )
    .await
    .unwrap();
    assert!(crate::tool_inspection::fits(&detail));
    assert!(!detail["details"].as_array().unwrap().is_empty());
    let mut text = String::new();
    let mut offset = json!(0);
    let mut hash = Value::Null;
    loop {
        let mut input = json!({"action":"get", "compute_pool_id":id,
            "path":"/pool/metadata/description", "read_mode":"text", "offset":offset});
        if !hash.is_null() {
            input["value_sha256"] = hash.clone();
        }
        let page = call(seed.owner_user_id, input).await.unwrap();
        assert!(crate::tool_inspection::fits(&page));
        text.push_str(page["data"].as_str().unwrap());
        hash = page["value_sha256"].clone();
        offset = page["next_offset"].clone();
        if offset.is_null() {
            break;
        }
    }
    assert_eq!(
        serde_json::from_str::<Value>(&text).unwrap(),
        metadata["description"]
    );

    // A managed turn gets lab scope from its Session, with no external selector.
    let input = json!({"action":"update", "compute_pool_id":id, "metadata":{"updated":true}});
    let updated = app
        .execute_resource(crate::tool_application::execution::ResourceToolRequest {
            command_id: Uuid::new_v4(),
            principal: crate::tool_application::ToolPrincipal::Human {
                grant: None,
                user_id: seed.owner_user_id,
            },
            scope: crate::tool_application::execution::ToolScope::Session {
                lab_id: seed.lab_id,
                session_id: seed.session_id,
            },
            transcript_id: None,
            surface: ToolSurface::SessionAgent,
            tool_name: "athena_compute_pool".into(),
            invocation_meta: validate_and_classify_session_tool("athena_compute_pool", &input)
                .unwrap(),
            tool_input: input,
            attachment_route: None,
            attachment_snapshot: Vec::new(),
            cancellation: CancellationToken::new(),
        })
        .await
        .unwrap();
    assert_eq!(updated, json!({"action":"update", "compute_pool_id":id}));
    let detail = call(
        seed.owner_user_id,
        json!({"action":"get", "compute_pool_id":id, "path":"/pool/metadata"}),
    )
    .await
    .unwrap();
    assert_eq!(detail["data"], json!({"updated":true}));

    let shared = call(
        seed.owner_user_id,
        json!({"action":"create", "scope":"lab", "name":"shared"}),
    )
    .await
    .unwrap();
    let listed = call(seed.peer_user_id, json!({"action":"list"}))
        .await
        .unwrap();
    assert!(listed["data"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["id"] == shared["compute_pool_id"]));
    let mut offset = json!(0);
    let mut ids = Vec::new();
    let total = loop {
        let page = call(
            seed.owner_user_id,
            json!({"action":"list", "limit":1, "offset":offset}),
        )
        .await
        .unwrap();
        let data = page["data"].as_array().unwrap();
        assert_eq!(data.len(), 1);
        ids.push(data[0]["id"].clone());
        offset = page["next_offset"].clone();
        if offset.is_null() {
            break page["total"].as_u64().unwrap();
        }
    };
    assert_eq!(ids.len() as u64, total);
    assert!(ids.contains(&id));
    assert!(ids.contains(&shared["compute_pool_id"]));
    let mut unique = ids.iter().map(Value::to_string).collect::<Vec<_>>();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), ids.len());

    // Idle private credentials do not block shared pool retirement.
    app.execute_external(seed.owner_user_id, "athena_compute_identity".into(),
        json!({"action":"create", "lab_id":seed.lab_id, "compute_pool_id":id, "daemon_enabled":true}),
        CancellationToken::new()).await.unwrap();
    let readiness = call(
        seed.owner_user_id,
        json!({"action":"get", "compute_pool_id":id, "path":"/retirement_readiness"}),
    )
    .await
    .unwrap();
    assert_eq!(readiness["data"]["can_retire"], true);
    assert_eq!(readiness["data"]["active_endpoint_count"], 0);
    call(
        seed.owner_user_id,
        json!({"action":"delete", "compute_pool_id":id}),
    )
    .await
    .unwrap();
    let rows = crate::compute::pools::list_for_user(&app.store, seed.lab_id, seed.owner_user_id)
        .await
        .unwrap();
    assert!(rows.iter().all(|row| row.id != compute_pool_id));
    assert!(call(
        seed.owner_user_id,
        json!({"action":"get", "compute_pool_id":id})
    )
    .await
    .is_err());
    pool.close().await;
}

#[tokio::test]
async fn compute_pool_inspection_pages_the_full_authorized_collection() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let app = crate::tool_application::execution::test_application(pool.clone(), 4).unwrap();
    for index in 0..31 {
        crate::compute::pools::create_for_user(
            &app.store,
            seed.lab_id,
            seed.owner_user_id,
            crate::compute::pools::CreatePoolBody {
                scope: "personal".into(),
                name: format!("page-{index:03}"),
                metadata: json!({"description": "bounded"}),
            },
        )
        .await
        .unwrap();
    }
    let all = crate::compute::pools::list_for_user(&app.store, seed.lab_id, seed.owner_user_id)
        .await
        .unwrap();
    let call = |input| {
        app.execute_external(
            seed.owner_user_id,
            "athena_compute_pool".into(),
            input,
            CancellationToken::new(),
        )
    };
    let mut ids = std::collections::BTreeSet::new();
    let mut offset = 0;
    loop {
        let page = call(json!({"action":"list", "lab_id":seed.lab_id, "offset":offset, "limit":7}))
            .await
            .unwrap();
        assert_eq!(page["total"], all.len());
        let rows = page["data"].as_array().unwrap();
        assert!(rows.len() <= 7);
        for row in rows {
            assert!(ids.insert(row["id"].as_str().unwrap().to_owned()));
        }
        let Some(next) = page["next_offset"].as_u64() else {
            break;
        };
        assert!(next > offset);
        offset = next;
    }
    assert_eq!(ids, all.iter().map(|row| row.id.to_string()).collect());
    let empty = call(json!({"action":"list", "lab_id":seed.lab_id, "offset":all.len(), "limit":7}))
        .await
        .unwrap();
    assert_eq!(empty["total"], all.len());
    assert_eq!(empty["data"], json!([]));
    assert!(
        call(json!({"action":"list", "lab_id":seed.lab_id, "read_mode":"text"}))
            .await
            .is_err()
    );
    let item =
        call(json!({"action":"list", "lab_id":seed.lab_id, "path":"/30/id", "read_mode":"text"}))
            .await
            .unwrap();
    assert!(item["data"].as_str().is_some());
}
