//! Authorized native summaries feed the distinct browser and context-tool contracts.

use super::*;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

async fn context(
    app: &crate::tool_application::ToolApplication,
    user_id: Uuid,
    input: Value,
) -> Value {
    app.execute_external(
        user_id,
        "athena_context".into(),
        input,
        CancellationToken::new(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn resource_summaries_preserve_principal_visibility_capabilities_and_tool_projections() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let owner = seed_surface(&pool).await;
    let peer = seed_surface(&pool).await;
    let app = crate::tool_application::execution::test_application(pool.clone(), 2).unwrap();
    app.runtime
        .endpoints
        .register(
            athena_runtime_plane::EndpointRegistration {
                compute_endpoint_id: owner.compute_endpoint_id,
                lab_id: owner.lab_id,
                connection_generation:
                    athena_runtime_plane::ComputeEndpointConnectionGeneration::new(
                        owner.generation as u64,
                    )
                    .unwrap(),
                workspace_ids: [owner.workspace_id].into_iter().collect(),
            },
            Utc::now(),
        )
        .unwrap();

    let user = crate::auth_routes::current_user_for_id(&app.store, owner.user_id)
        .await
        .unwrap();
    let identity = context(&app, owner.user_id, json!({"action":"identity"})).await;
    assert_eq!(
        identity,
        json!({"user": {
            "id": owner.user_id, "email": user.email, "display_name": null,
            "selected_team_id": user.selected_team_id,
        }})
    );
    let browser_user = json!(&user);
    assert_eq!(browser_user["is_active"], true);
    assert_eq!(browser_user["email_verified"], true);
    assert_eq!(browser_user["linked_identity_providers"], json!([]));

    let teams = crate::teams::list_teams_for_user(
        &app.store,
        &crate::edition::core_edition(),
        owner.user_id,
    )
    .await
    .unwrap();
    let selected = teams.iter().find(|team| team.is_selected).unwrap();
    assert_eq!(selected.id, user.selected_team_id);
    assert!(selected.capabilities.can_manage_members);
    let tool_teams = context(&app, owner.user_id, json!({"action":"teams"})).await;
    assert_eq!(
        tool_teams["teams"][0],
        json!({
            "id":selected.id,"name":selected.name,"slug":selected.slug,"role":"admin",
            "role_name":"admin","is_selected":true,"max_seats":selected.max_seats,
            "occupied_seats":selected.occupied_seats,
        })
    );
    assert_eq!(
        context(&app, owner.user_id, json!({"action":"labs"})).await["labs"],
        json!([])
    );

    let lab =
        crate::labs_read::get_lab_for_user(&app.store, &app.runtime, owner.lab_id, owner.user_id)
            .await
            .unwrap();
    assert!(lab.capabilities.can_manage_sessions);
    assert_eq!(lab.daemon_status, "connected");
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        lab.team_id,
        owner.user_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let lab =
        crate::labs_read::get_lab_for_user(&app.store, &app.runtime, owner.lab_id, owner.user_id)
            .await
            .unwrap();
    let labs = context(
        &app,
        owner.user_id,
        json!({"action":"labs","team_id":lab.team_id}),
    )
    .await;
    assert_eq!(
        labs,
        json!({"labs":[{
            "id":lab.id,"team_id":lab.team_id,"name":lab.name,"slug":lab.slug,"daemon_status":"connected",
        }]})
    );
    let full_lab = app
        .execute_external(
            owner.user_id,
            "athena_lab".into(),
            json!({"action":"get","lab_id":owner.lab_id}),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(full_lab["lab"], json!(lab));
    let full_list = app
        .execute_external(
            owner.user_id,
            "athena_lab".into(),
            json!({"action":"list","team_id":lab.team_id}),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(full_list, json!({"total":1,"labs":[lab]}));

    let workspaces = crate::workspaces_read::list_workspaces_for_user(
        &app.store,
        &app.runtime,
        owner.lab_id,
        owner.user_id,
    )
    .await
    .unwrap();
    assert_eq!(workspaces.len(), 1);
    let workspace = &workspaces[0];
    assert_eq!(workspace.connected_daemons.len(), 1);
    assert_eq!(
        workspace.connected_daemons[0].compute_endpoint_id,
        owner.compute_endpoint_id
    );
    assert_eq!(
        workspace.connected_daemons[0].connection_generation,
        owner.generation
    );
    assert!(workspace.readiness.has_active_host);
    assert_eq!(
        context(
            &app,
            owner.user_id,
            json!({"action":"workspaces","lab_id":owner.lab_id})
        )
        .await,
        json!({"workspaces":[{"id":workspace.id,"name":workspace.name,"repo_id":workspace.repo_id,
            "repo_url":workspace.repo_url,"status":"connected","connected_daemon_count":1}]})
    );

    for input in [
        json!({"action":"labs","team_id":lab.team_id}),
        json!({"action":"workspaces","lab_id":owner.lab_id}),
    ] {
        let denied = app
            .execute_external(
                peer.user_id,
                "athena_context".into(),
                input,
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(
            denied.failure.kind,
            athena_core_control::FailureKind::PermissionDenied
        );
    }
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, $4)",
        Uuid::new_v4(),
        owner.lab_id,
        peer.user_id,
        "viewer",
    )
    .execute(&pool)
    .await
    .unwrap();
    let peer_lab =
        crate::labs_read::get_lab_for_user(&app.store, &app.runtime, owner.lab_id, peer.user_id)
            .await
            .unwrap();
    assert!(!peer_lab.capabilities.can_manage_sessions);
    assert_eq!(
        peer_lab.daemon_status, "disconnected",
        "a personal endpoint belongs to its caller"
    );
    let peer_workspaces = context(
        &app,
        peer.user_id,
        json!({"action":"workspaces","lab_id":owner.lab_id}),
    )
    .await;
    assert_eq!(
        peer_workspaces["workspaces"][0]["connected_daemon_count"],
        0
    );
    assert_eq!(peer_workspaces["workspaces"][0]["status"], "disconnected");
}

#[tokio::test]
async fn daemon_inspection_pages_only_eligible_endpoint_details() {
    let Some(pool) = test_pool().await else {
        return;
    };
    let surface = seed_surface(&pool).await;
    let app = crate::tool_application::execution::test_application(pool.clone(), 4).unwrap();
    let mut expected = std::collections::BTreeSet::new();
    for index in 0..17 {
        let endpoint_id = seed_discovery_endpoint(
            &pool,
            &surface,
            surface.compute_pool_id,
            surface.generation,
            &format!("page-{index:03}"),
        )
        .await;
        expected.insert(endpoint_id.to_string());
        app.runtime
            .endpoints
            .register(
                athena_runtime_plane::EndpointRegistration {
                    compute_endpoint_id: endpoint_id,
                    lab_id: surface.lab_id,
                    connection_generation:
                        athena_runtime_plane::ComputeEndpointConnectionGeneration::new(
                            surface.generation as u64,
                        )
                        .unwrap(),
                    workspace_ids: [surface.workspace_id].into_iter().collect(),
                },
                chrono::Utc::now(),
            )
            .unwrap();
    }
    let call = |input| {
        app.execute_external(
            surface.user_id,
            "athena_compute".into(),
            input,
            CancellationToken::new(),
        )
    };
    let mut actual = std::collections::BTreeSet::new();
    let mut offset = 0;
    loop {
        let page = call(json!({"action":"daemons", "session_id":surface.session_id, "offset":offset, "limit":3})).await.unwrap();
        assert_eq!(page["total"], 17);
        assert_eq!(
            page["authoring_compute_pool_id"],
            surface.compute_pool_id.to_string()
        );
        assert_eq!(page["kind"], "array");
        let rows = page["data"].as_array().unwrap();
        assert!(rows.len() <= 3);
        for row in rows {
            assert!(actual.insert(row["compute_endpoint_id"].as_str().unwrap().to_owned()));
        }
        let Some(next) = page["next_offset"].as_u64() else {
            break;
        };
        assert!(next > offset);
        offset = next;
    }
    assert_eq!(actual, expected);
    let empty = call(json!({"action":"daemons", "session_id":surface.session_id, "offset":17}))
        .await
        .unwrap();
    assert_eq!(empty["total"], 17);
    assert_eq!(empty["data"], json!([]));
    assert!(
        call(json!({"action":"daemons", "session_id":surface.session_id, "read_mode":"text"}))
            .await
            .is_err()
    );
    let item = call(json!({"action":"daemons", "session_id":surface.session_id, "path":"/16/compute_endpoint_id", "read_mode":"text"})).await.unwrap();
    let id: String = serde_json::from_str(item["data"].as_str().unwrap()).unwrap();
    assert!(expected.contains(&id));
    assert!(call(
        json!({"action":"daemons", "session_id":surface.session_id, "path":"/compute_endpoints"})
    )
    .await
    .is_err());
}
