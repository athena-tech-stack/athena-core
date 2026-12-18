use super::*;

async fn head(pool: &PgPool, seed: &Seed, branch: &str) -> Option<String> {
    sqlx::query_scalar!(
        "SELECT commit_sha FROM published_branch_heads WHERE lab_id = $1 AND repo_id = $2 AND branch_name = $3",
        seed.lab_id, seed.canonical_refs[0], branch
    ).fetch_optional(pool).await.unwrap()
}

#[tokio::test]
async fn exact_commit_branch_creation_replays_without_reset_and_attaches() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let auth = AuthConfig::default();
    let owner = issue_browser_session(&pool, &auth, seed.owner_user_id)
        .await
        .unwrap()
        .0;
    let viewer = issue_browser_session(&pool, &auth, seed.peer_user_id)
        .await
        .unwrap()
        .0;
    let outsider = issue_browser_session(&pool, &auth, seed.outsider_user_id)
        .await
        .unwrap()
        .0;
    let application = SessionApplication::new(
        PgCoreControlStore::new(pool.clone()),
        RuntimePlaneState::default(),
        RuntimeWorkerGateway::new(None, Duration::from_secs(5)),
        None,
        Default::default(),
        new_response_waiters(),
        auth.secret_key.clone(),
        4,
    );
    let router = grpc_services(application, auth, 60).into_axum_router();
    let repos = crate::session_api::RepoApplication::new(
        PgCoreControlStore::new(pool.clone()),
        RuntimePlaneState::default(),
        new_response_waiters(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let mut client = pb::repo_service_client::RepoServiceClient::connect(endpoint.clone())
        .await
        .unwrap();
    let old = "a".repeat(40);
    let advanced = "b".repeat(40);
    // The selected historical snapshot remains available after main advances.
    for sha in [&old, &advanced] {
        sqlx::query!(
            "INSERT INTO published_snapshots (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, scan_errors) \
             VALUES ($1, $2, $3, $4, '{}'::jsonb, '{}'::jsonb, '[]'::jsonb)",
            Uuid::new_v4(), seed.lab_id, seed.canonical_refs[0], sha
        ).execute(&pool).await.unwrap();
    }
    sqlx::query!(
        "INSERT INTO published_branch_heads (id, lab_id, repo_id, branch_name, commit_sha) VALUES ($1, $2, $3, 'main', $4)",
        Uuid::new_v4(), seed.lab_id, seed.canonical_refs[0], advanced
    ).execute(&pool).await.unwrap();
    let listed = client
        .list_repo_branches(action_request(
            pb::ListRepoBranchesRequest {
                lab_id: None,
                canonical_ref: seed.canonical_refs[0].clone(),
                source: pb::RepoBranchSource::Published as i32,
            },
            &seed.action,
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        listed.branches,
        vec![pb::RepoBranch {
            name: "main".into(),
            commit_sha: advanced.clone()
        }]
    );
    // Browser gRPC-Web and SDK gRPC enter this same application command.
    let human = client
        .list_repo_branches(human_request(
            pb::ListRepoBranchesRequest {
                lab_id: Some(seed.lab_id.to_string()),
                canonical_ref: seed.canonical_refs[0].clone(),
                source: pb::RepoBranchSource::Published as i32,
            },
            &viewer,
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(human, listed);
    assert_eq!(human.source, pb::RepoBranchSource::Published as i32);
    let tool_input = serde_json::json!({"action":"branches", "lab_id":seed.lab_id,
        "canonical_ref":seed.canonical_refs[0], "source":"published"});
    let listed_tool = crate::tool_application::repos::execute(
        &repos,
        seed.owner_user_id,
        "athena_repo",
        &tool_input,
    )
    .await
    .unwrap();
    assert_eq!(
        listed_tool,
        serde_json::json!({"source":"published", "branches":[{"name":"main", "commit_sha":advanced}]})
    );
    // Origin is not reachable; having published heads must not hide that failure.
    assert!(client
        .list_repo_branches(action_request(
            pb::ListRepoBranchesRequest {
                lab_id: None,
                canonical_ref: seed.canonical_refs[0].clone(),
                source: pb::RepoBranchSource::Origin as i32,
            },
            &seed.action
        ))
        .await
        .is_err());
    for source in [pb::RepoBranchSource::Published as i32, 0] {
        assert!(client
            .list_repo_branches(human_request(
                pb::ListRepoBranchesRequest {
                    lab_id: Some(seed.lab_id.to_string()),
                    canonical_ref: seed.canonical_refs[0].clone(),
                    source,
                },
                &outsider
            ))
            .await
            .is_err());
    }
    let create_tool = serde_json::json!({"action":"create_branch", "lab_id":seed.lab_id,
        "canonical_ref":seed.canonical_refs[0], "name":"tool-candidate", "from_commit":old, "idempotency_key":"tool-create"});
    let selection = crate::tool_application::repos::execute(
        &repos,
        seed.owner_user_id,
        "athena_repo",
        &create_tool,
    )
    .await
    .unwrap();
    let replay = client
        .create_repo_branch(human_request(
            pb::CreateRepoBranchRequest {
                lab_id: Some(seed.lab_id.to_string()),
                canonical_ref: seed.canonical_refs[0].clone(),
                name: "tool-candidate".into(),
                from_commit: old.clone(),
                from_branch: None,
                idempotency_key: "tool-create".into(),
            },
            &owner,
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(selection["branch_name"], replay.branch_name);
    let mut changed = create_tool.clone();
    changed["from_commit"] = serde_json::json!(advanced);
    assert!(crate::tool_application::repos::execute(
        &repos,
        seed.owner_user_id,
        "athena_repo",
        &changed,
    )
    .await
    .is_err());
    let request = pb::CreateRepoBranchRequest {
        canonical_ref: seed.canonical_refs[0].clone(),
        name: "candidate-001".into(),
        from_commit: old.clone(),
        from_branch: None,
        idempotency_key: "create-candidate".into(),
        lab_id: None,
    };
    for token in [&viewer, &outsider] {
        let denied = client
            .create_repo_branch(human_request(
                pb::CreateRepoBranchRequest {
                    lab_id: Some(seed.lab_id.to_string()),
                    ..request.clone()
                },
                token,
            ))
            .await
            .unwrap_err();
        assert_eq!(denied.code(), Code::PermissionDenied);
    }
    // Exact controller authority derives the lab; no endpoint or checkout exists.
    let child = client
        .create_repo_branch(action_request(request.clone(), &seed.action))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(child.branch_name, "candidate-001");
    assert_eq!(head(&pool, &seed, "candidate-001").await, Some(old.clone()));
    assert_eq!(head(&pool, &seed, "main").await, Some(advanced.clone()));

    let from_branch = pb::CreateRepoBranchRequest {
        canonical_ref: seed.canonical_refs[0].clone(),
        name: "from-parent".into(),
        from_commit: String::new(),
        from_branch: Some("main".into()),
        idempotency_key: "from-parent-key".into(),
        lab_id: None,
    };
    client
        .create_repo_branch(action_request(from_branch.clone(), &seed.action))
        .await
        .unwrap();
    assert_eq!(
        head(&pool, &seed, "from-parent").await,
        Some(advanced.clone())
    );
    sqlx::query!(
        "UPDATE published_branch_heads SET commit_sha = $1 WHERE lab_id = $2 AND repo_id = $3 AND branch_name = 'main'",
        old, seed.lab_id, seed.canonical_refs[0]
    ).execute(&pool).await.unwrap();
    client
        .create_repo_branch(action_request(from_branch.clone(), &seed.action))
        .await
        .unwrap();
    assert_eq!(
        head(&pool, &seed, "from-parent").await,
        Some(advanced.clone())
    );
    assert_eq!(head(&pool, &seed, "main").await, Some(old.clone()));
    for (commit, branch) in [
        (old.clone(), Some("main".to_owned())),
        (String::new(), None),
    ] {
        let error = client
            .create_repo_branch(action_request(
                pb::CreateRepoBranchRequest {
                    from_commit: commit,
                    from_branch: branch,
                    ..from_branch.clone()
                },
                &seed.action,
            ))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument);
    }
    assert!(
        client
            .create_repo_branch(action_request(
                pb::CreateRepoBranchRequest {
                    from_branch: Some("missing".into()),
                    ..from_branch.clone()
                },
                &seed.action
            ))
            .await
            .is_err(),
        "changed replay intent must conflict"
    );
    let missing = client
        .create_repo_branch(action_request(
            pb::CreateRepoBranchRequest {
                name: "missing-parent-child".into(),
                from_branch: Some("missing".into()),
                idempotency_key: "missing-parent-key".into(),
                ..from_branch
            },
            &seed.action,
        ))
        .await
        .unwrap_err();
    assert_eq!(missing.code(), Code::NotFound);
    assert_eq!(head(&pool, &seed, "missing-parent-child").await, None);

    let mut sessions = pb::session_service_client::SessionServiceClient::connect(endpoint)
        .await
        .unwrap();
    let session = sessions
        .create_session(action_request(
            pb::CreateSessionRequest {
                repos: vec![child.clone()],
                idempotency_key: "attach-candidate".into(),
                ..Default::default()
            },
            &seed.action,
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(session.repos[0].branch_name, child.branch_name);
    let attached_head = sqlx::query_scalar!(
        "SELECT head.commit_sha FROM session_attachments attachment \
         JOIN authoring_contexts context ON context.id = attachment.selected_authoring_context_id \
         JOIN published_branch_heads head ON head.lab_id = context.lab_id AND head.repo_id = context.repo_id AND head.branch_name = context.branch_name \
         WHERE attachment.id = $1",
        Uuid::parse_str(&session.repos[0].id).unwrap()
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(attached_head, old);

    sqlx::query!(
        "UPDATE published_branch_heads SET commit_sha = $3 WHERE lab_id = $1 AND repo_id = $2 AND branch_name = 'candidate-001'",
        seed.lab_id, seed.canonical_refs[0], advanced
    ).execute(&pool).await.unwrap();
    let replay = client
        .create_repo_branch(action_request(request.clone(), &seed.action))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replay, child);
    assert_eq!(
        head(&pool, &seed, "candidate-001").await,
        Some(advanced.clone())
    );
    let changed = client
        .create_repo_branch(action_request(
            pb::CreateRepoBranchRequest {
                from_commit: advanced.clone(),
                from_branch: None,
                ..request.clone()
            },
            &seed.action,
        ))
        .await
        .unwrap_err();
    assert_eq!(rpc_error_reason(&changed), "idempotency_conflict");

    // An unrelated intent cannot claim a branch even when the HEAD matches.
    let collision = client
        .create_repo_branch(human_request(
            pb::CreateRepoBranchRequest {
                lab_id: Some(seed.lab_id.to_string()),
                from_commit: advanced.clone(),
                from_branch: None,
                ..request.clone()
            },
            &owner,
        ))
        .await
        .unwrap_err();
    assert_eq!(collision.code(), Code::FailedPrecondition);

    for (name, repo, commit) in [
        ("missing", seed.canonical_refs[0].clone(), "c".repeat(40)),
        ("wrong-repo", seed.canonical_refs[1].clone(), old.clone()),
        ("invalid", seed.canonical_refs[0].clone(), "main".into()),
    ] {
        client
            .create_repo_branch(action_request(
                pb::CreateRepoBranchRequest {
                    name: name.into(),
                    canonical_ref: repo,
                    from_commit: commit,
                    from_branch: None,
                    idempotency_key: name.into(),
                    ..request.clone()
                },
                &seed.action,
            ))
            .await
            .expect_err("no fallback to a branch HEAD");
        assert_eq!(head(&pool, &seed, name).await, None);
    }

    // A failed admission leaves neither a branch nor a replay receipt behind.
    client
        .create_repo_branch(action_request(
            pb::CreateRepoBranchRequest {
                name: "missing".into(),
                idempotency_key: "missing".into(),
                ..request.clone()
            },
            &seed.action,
        ))
        .await
        .expect("retry failed admission with an available commit");
    assert_eq!(head(&pool, &seed, "missing").await, Some(old.clone()));

    let same = pb::CreateRepoBranchRequest {
        lab_id: Some(seed.lab_id.to_string()),
        name: "same-request".into(),
        idempotency_key: "same-request".into(),
        ..request.clone()
    };
    let mut same_client = client.clone();
    let (first, second) = tokio::join!(
        client.create_repo_branch(human_request(same.clone(), &owner)),
        same_client.create_repo_branch(human_request(same, &owner)),
    );
    assert_eq!(first.unwrap().into_inner(), second.unwrap().into_inner());

    // Concurrent distinct intents serialize on the unique context identity.
    let race = pb::CreateRepoBranchRequest {
        lab_id: Some(seed.lab_id.to_string()),
        name: "race".into(),
        idempotency_key: "race-one".into(),
        ..request.clone()
    };
    let mut other = client.clone();
    let (one, two) = tokio::join!(
        client.create_repo_branch(human_request(race.clone(), &owner)),
        other.create_repo_branch(human_request(
            pb::CreateRepoBranchRequest {
                idempotency_key: "race-two".into(),
                ..race
            },
            &owner
        )),
    );
    assert_eq!(usize::from(one.is_ok()) + usize::from(two.is_ok()), 1);
    assert_eq!(head(&pool, &seed, "race").await, Some(old));
    server.abort();
}
