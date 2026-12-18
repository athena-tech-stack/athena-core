//! The same controller Agent is a valid target for an authorized human or
//! workflow and invisible to a managed Agent from a different tree.
use super::*;
use crate::run_api::{launch::launch_authority, RunCaller};
use athena_core_control::{AgentAuthority, LabRole, LabRoleRef};

fn token(auth: &AuthConfig, seed: &Seed, agent: &pb::Agent) -> String {
    crate::auth::issue_agent_repl_jwt(
        auth,
        agent.id.parse().unwrap(),
        seed.owner_user_id,
        seed.lab_id,
        seed.session_id,
        None,
    )
    .unwrap()
}

fn role(role: common_pb::BuiltInLabRole) -> common_pb::AgentAuthority {
    common_pb::AgentAuthority {
        authority: Some(common_pb::agent_authority::Authority::BuiltInRole(
            role as i32,
        )),
    }
}

#[tokio::test]
async fn managed_trees_are_isolated_even_when_the_owner_can_coordinate_controller_work() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let auth = AuthConfig::default();
    let (app, endpoint, server) = mount_services(&pool, &auth).await;
    let mut agents = pb::agent_service_client::AgentServiceClient::connect(endpoint)
        .await
        .unwrap();
    let owner = issue_browser_session(&pool, &auth, seed.owner_user_id)
        .await
        .unwrap()
        .0;
    let viewer = issue_browser_session(&pool, &auth, seed.peer_user_id)
        .await
        .unwrap()
        .0;
    let root = agents
        .create_agent(human_request(
            pb::CreateAgentRequest {
                session_id: seed.session_id.to_string(),
                model_selector: Some(pb::AgentModelSelector {
                    model_key: seed.platform_model_key.clone(),
                    connection_name: None,
                }),
                approval_mode: Some(common_pb::AgentApprovalMode::Edits as i32),
                idempotency_key: "private-root".into(),
                ..Default::default()
            },
            &owner,
        ))
        .await
        .unwrap()
        .into_inner();
    let managed = token(&auth, &seed, &root);
    let child = agents
        .create_agent(human_request(
            pb::CreateAgentRequest {
                session_id: seed.session_id.to_string(),
                idempotency_key: "child".into(),
                ..Default::default()
            },
            &managed,
        ))
        .await
        .unwrap()
        .into_inner();
    let edits = common_pb::AgentApprovalMode::Edits as i32;
    let ask = common_pb::AgentApprovalMode::Ask as i32;
    assert_eq!(
        (child.approval_mode, child.effective_approval_mode),
        (edits, edits)
    );
    let child_token = token(&auth, &seed, &child);
    let create = |key: &str| pb::CreateAgentRequest {
        session_id: seed.session_id.to_string(),
        idempotency_key: key.into(),
        ..Default::default()
    };
    let sibling = agents
        .create_agent(human_request(create("sibling"), &managed))
        .await
        .unwrap()
        .into_inner();
    let grandchild = agents
        .create_agent(human_request(create("grandchild"), &child_token))
        .await
        .unwrap()
        .into_inner();
    let family = agents
        .get_agent_context(human_request(pb::GetAgentContextRequest {}, &child_token))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(family.parent.unwrap().id, root.id);
    assert_eq!(family.siblings[0].id, sibling.id);
    assert_eq!(family.children[0].id, grandchild.id);

    agents
        .set_agent_approval_mode(human_request(
            pb::SetAgentApprovalModeRequest {
                agent_id: root.id.clone(),
                approval_mode: ask,
                idempotency_key: "tighten-root".into(),
            },
            &owner,
        ))
        .await
        .unwrap();
    let replay = agents
        .create_agent(human_request(create("child"), &managed))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replay.id, child.id);
    assert_eq!(
        (replay.approval_mode, replay.effective_approval_mode),
        (edits, ask)
    );

    // The sender gets an acceptance receipt, never an implicit read of its recipient.
    for recipient in [&root, &sibling] {
        let receipt = agents
            .send_message(human_request(
                pb::SendMessageRequest {
                    agent_id: recipient.id.clone(),
                    text: "Please reply explicitly".into(),
                    idempotency_key: format!("message-{}", recipient.id),
                    ..Default::default()
                },
                &child_token,
            ))
            .await
            .unwrap()
            .into_inner();
        let mut request = human_request(
            pb::WaitForTurnRequest {
                receipt_id: receipt.id,
            },
            &child_token,
        );
        request.set_timeout(std::time::Duration::from_secs(3));
        assert_eq!(
            agents.wait_for_turn(request).await.unwrap_err().code(),
            Code::NotFound
        );
    }
    for (caller, recipient) in [
        (&child_token, &root),
        (&child_token, &sibling),
        (&managed, &grandchild),
    ] {
        let request = pb::ListAgentItemsRequest {
            agent_id: recipient.id.clone(),
            ..Default::default()
        };
        assert_eq!(
            agents
                .list_agent_items(human_request(request, caller))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        let get = pb::GetAgentRequest {
            agent_id: recipient.id.clone(),
        };
        assert_eq!(
            agents
                .get_agent(human_request(get, caller))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
    }
    let get = pb::GetAgentRequest {
        agent_id: grandchild.id.clone(),
    };
    for caller in [&child_token, &owner] {
        let observed = agents
            .get_agent(human_request(get.clone(), caller))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            (observed.approval_mode, observed.effective_approval_mode),
            (edits, ask)
        );
    }
    let target = seed.agent_id.to_string();
    let get = pb::GetAgentRequest {
        agent_id: target.clone(),
    };
    let items = pb::ListAgentItemsRequest {
        agent_id: target.clone(),
        ..Default::default()
    };
    let send = pb::SendMessageRequest {
        agent_id: target.clone(),
        text: "Independent controller task".into(),
        idempotency_key: "controller-task".into(),
        ..Default::default()
    };
    let list = pb::ListAgentsRequest {
        session_id: seed.session_id.to_string(),
        include_unlisted: true,
        page: None,
    };
    let stop = pb::StopAgentRequest {
        agent_id: target.clone(),
        idempotency_key: "stop".into(),
        reason: None,
    };
    for (bearer, expected) in [
        (
            &managed,
            vec![root.id.as_str(), child.id.as_str(), sibling.id.as_str()],
        ),
        (
            &child_token,
            vec![child.id.as_str(), grandchild.id.as_str()],
        ),
    ] {
        assert_eq!(
            agents
                .get_agent(human_request(get.clone(), bearer))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        assert_eq!(
            agents
                .list_agent_items(human_request(items.clone(), bearer))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        assert_eq!(
            agents
                .send_message(human_request(send.clone(), bearer))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        assert_eq!(
            agents
                .stop_agent(human_request(stop.clone(), bearer))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        let page = agents
            .list_agents(human_request(list.clone(), bearer))
            .await
            .unwrap()
            .into_inner();
        for agent in &page.agents {
            assert_eq!(agent.effective_approval_mode, ask);
            assert_eq!(
                agent.approval_mode,
                if agent.id == root.id { ask } else { edits }
            );
        }
        let ids = page
            .agents
            .iter()
            .map(|a| a.id.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(ids, expected.into_iter().collect());
    }

    let approval = pb::RespondToAgentRequestRequest {
        agent_id: child.id,
        request_id: "decision".into(),
        idempotency_key: "approve".into(),
        response: Some(pb::respond_to_agent_request_request::Response::Approve(
            pb::ApproveAgentRequest {},
        )),
    };
    for request in [
        human_request(approval.clone(), &managed),
        action_request(approval, &seed.action),
    ] {
        assert_eq!(
            agents
                .respond_to_agent_request(request)
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }

    // The active Block has no family relationship with the controller root.
    agents
        .send_message(action_request(send, &seed.action))
        .await
        .expect("authorized cross-tree Block message");
    for bearer in [&owner, &viewer] {
        agents
            .get_agent(human_request(get.clone(), bearer))
            .await
            .unwrap();
        let history = agents
            .list_agent_items(human_request(items.clone(), bearer))
            .await
            .unwrap()
            .into_inner();
        assert!(!history.items.is_empty());
        let page = agents
            .list_agents(human_request(list.clone(), bearer))
            .await
            .unwrap()
            .into_inner();
        assert!(page.agents.iter().any(|a| a.id == target));
    }
    for action in ["get", "items"] {
        crate::tool_application::sessions::execute(
            &app,
            seed.peer_user_id,
            "athena_agent_get",
            &serde_json::json!({"action":action,"agent_id":target}),
        )
        .await
        .expect("MCP retains the human viewer's controller access");
    }
    agents
        .stop_agent(action_request(stop, &seed.action))
        .await
        .expect("authorized cross-tree Block stop");
    server.abort();
}

#[tokio::test]
async fn a_run_captures_the_live_launch_ceiling_without_inheriting_the_agent_tree() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let auth = AuthConfig::default();
    let (app, endpoint, server) = mount_services(&pool, &auth).await;
    let mut agents = pb::agent_service_client::AgentServiceClient::connect(endpoint)
        .await
        .unwrap();
    let owner = issue_browser_session(&pool, &auth, seed.owner_user_id)
        .await
        .unwrap()
        .0;
    let parent = agents
        .create_agent(human_request(
            pb::CreateAgentRequest {
                session_id: seed.session_id.to_string(),
                model_selector: Some(pb::AgentModelSelector {
                    model_key: seed.platform_model_key.clone(),
                    connection_name: None,
                }),
                idempotency_key: "launch-parent".into(),
                ..Default::default()
            },
            &owner,
        ))
        .await
        .unwrap()
        .into_inner();
    let child = agents
        .create_agent(human_request(
            pb::CreateAgentRequest {
                session_id: seed.session_id.to_string(),
                idempotency_key: "launch-child".into(),
                ..Default::default()
            },
            &token(&auth, &seed, &parent),
        ))
        .await
        .unwrap()
        .into_inner();
    let caller = RunCaller::ManagedAgent(Box::new(
        crate::auth::authenticate_agent_repl_jwt(&pool, &auth, &token(&auth, &seed, &child))
            .await
            .unwrap()
            .unwrap(),
    ));
    let set_role = |target, key: &str| {
        human_request(
            pb::SetAgentRoleRequest {
                agent_id: parent.id.clone(),
                authority: Some(role(target)),
                idempotency_key: key.into(),
            },
            &owner,
        )
    };
    agents
        .set_agent_role(set_role(common_pb::BuiltInLabRole::Editor, "editor"))
        .await
        .unwrap();
    let principal = crate::tool_application::ToolPrincipal::Agent {
        user_id: seed.owner_user_id,
        agent_id: child.id.parse().unwrap(),
    };
    let tool_launch = || {
        crate::runs_browser::create::tool_launch_authority(
            &app.store,
            &principal,
            seed.lab_id,
            Some(seed.session_id),
            principal.agent_id(),
        )
    };
    let launch = launch_authority(&app.store, &caller, Some(seed.lab_id))
        .await
        .unwrap();
    let direct = tool_launch().await.unwrap();
    assert_eq!(direct.authority, launch.authority);
    assert_eq!(
        direct.principal_credential_id,
        launch.principal_credential_id
    );
    assert_eq!(launch.principal_user_id, seed.owner_user_id);
    assert!(launch.action_match.is_none());
    assert_eq!(
        launch.authority,
        AgentAuthority::LabRole {
            role: LabRoleRef::built_in(LabRole::Editor)
        }
    );
    agents
        .set_agent_role(set_role(common_pb::BuiltInLabRole::Viewer, "viewer"))
        .await
        .unwrap();
    assert!(tool_launch().await.is_err());
    assert!(launch_authority(&app.store, &caller, Some(seed.lab_id))
        .await
        .is_err());
    assert_eq!(
        launch.authority,
        AgentAuthority::LabRole {
            role: LabRoleRef::built_in(LabRole::Editor)
        }
    );
    server.abort();
}
