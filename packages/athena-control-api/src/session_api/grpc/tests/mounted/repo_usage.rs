use super::*;

#[tokio::test]
async fn branch_usage_is_private_paginated_and_endpoint_independent() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let application = SessionApplication::new(
        PgCoreControlStore::new(pool.clone()),
        RuntimePlaneState::default(),
        RuntimeWorkerGateway::new(None, Duration::from_secs(5)),
        None,
        Default::default(),
        new_response_waiters(),
        AuthConfig::default().secret_key,
        4,
    );
    let repos = crate::session_api::RepoApplication::new(
        PgCoreControlStore::new(pool.clone()),
        RuntimePlaneState::default(),
        new_response_waiters(),
    );
    let second_session = Uuid::new_v4();
    let second_attachment = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, total_turns, total_cost_microusd)
         VALUES ($1, $2, $3, 'Another exploration', 0, 0, 0, 0)",
        second_session, seed.lab_id, seed.owner_user_id,
    ).execute(&pool).await.unwrap();
    sqlx::query!(
        "INSERT INTO session_attachments (id, session_id, user_id, workspace_id, position, selected_authoring_context_id)
         SELECT $1, $2, user_id, workspace_id, 0, selected_authoring_context_id
         FROM session_attachments WHERE id = $3",
        second_attachment, second_session, seed.owner_attachment_ids[1],
    ).execute(&pool).await.unwrap();
    let input = serde_json::json!({
        "action": "attachments", "lab_id": seed.lab_id,
        "canonical_ref": seed.canonical_refs[1], "branch_name": "main", "limit": 1,
    });
    let first =
        crate::tool_application::repos::execute(&repos, seed.owner_user_id, "athena_repo", &input)
            .await
            .unwrap();
    let mut next_input = input.clone();
    next_input["after"] = first["next_after"].clone();
    let second = crate::tool_application::repos::execute(
        &repos,
        seed.owner_user_id,
        "athena_repo",
        &next_input,
    )
    .await
    .unwrap();
    let mut actual = vec![
        first["attachments"][0]["attachment_id"].clone(),
        second["attachments"][0]["attachment_id"].clone(),
    ];
    actual.sort_by_key(|value| value.as_str().unwrap().to_owned());
    let mut expected = vec![
        serde_json::json!(seed.owner_attachment_ids[1]),
        serde_json::json!(second_attachment),
    ];
    expected.sort_by_key(|value| value.as_str().unwrap().to_owned());
    assert_eq!(actual, expected);
    let other_session = [&first, &second]
        .into_iter()
        .map(|page| &page["attachments"][0])
        .find(|attachment| attachment["session_id"] == serde_json::json!(second_session))
        .expect("branch usage includes the other session");
    assert_eq!(other_session["session_title"], "Another exploration");
    assert!(second["next_after"].is_null());
    application
        .archive_session(
            &crate::run_api::RunCaller::Human {
                user_id: seed.owner_user_id,
            },
            Some(seed.lab_id),
            second_session,
            Uuid::new_v4(),
        )
        .await
        .unwrap();
    let after_archive =
        crate::tool_application::repos::execute(&repos, seed.owner_user_id, "athena_repo", &input)
            .await
            .unwrap();
    assert_eq!(
        after_archive["attachments"][0]["attachment_id"],
        serde_json::json!(seed.owner_attachment_ids[1])
    );
    assert!(after_archive["next_after"].is_null());
    let peer =
        crate::tool_application::repos::execute(&repos, seed.peer_user_id, "athena_repo", &input)
            .await
            .unwrap();
    assert_eq!(
        peer["attachments"][0]["attachment_id"],
        serde_json::json!(seed.peer_attachment_id)
    );
    assert!(peer["next_after"].is_null());
    assert!(crate::tool_application::repos::execute(
        &repos,
        seed.outsider_user_id,
        "athena_repo",
        &input,
    )
    .await
    .is_err());
    next_input = input.clone();
    next_input["branch_name"] = serde_json::json!("absent");
    let empty = crate::tool_application::repos::execute(
        &repos,
        seed.owner_user_id,
        "athena_repo",
        &next_input,
    )
    .await
    .unwrap();
    assert_eq!(empty["attachments"], serde_json::json!([]));
    next_input["limit"] = serde_json::json!(0);
    assert!(crate::tool_application::repos::execute(
        &repos,
        seed.owner_user_id,
        "athena_repo",
        &next_input,
    )
    .await
    .is_err());
}
