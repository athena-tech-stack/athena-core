use super::*;
use crate::{
    run_api::RunCaller,
    session_api::{CreateSessionCommand, RequestedRepo},
    tool_application::execution::test_application,
};
use serde_json::json;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn branch_creation_preserves_immediate_source_independently_of_session_start() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let application = test_application(pool.clone(), 4).unwrap();
    let original = "a".repeat(40);
    let advanced = "b".repeat(40);
    for commit in [&original, &advanced] {
        sqlx::query!(
            "INSERT INTO published_snapshots (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, scan_errors) \
             VALUES ($1, $2, $3, $4, '{}'::jsonb, '{}'::jsonb, '[]'::jsonb)",
            Uuid::new_v4(), seed.lab_id, seed.canonical_refs[0], commit
        ).execute(&pool).await.unwrap();
    }
    sqlx::query!(
        "INSERT INTO published_branch_heads (id, lab_id, repo_id, branch_name, commit_sha) VALUES ($1, $2, $3, 'main', $4)",
        Uuid::new_v4(), seed.lab_id, seed.canonical_refs[0], original
    ).execute(&pool).await.unwrap();

    let mut requests = Vec::new();
    let mut selections = Vec::new();
    for (name, source_field, source_value) in [
        ("feature", "from_branch", "origin/main"),
        ("experiment", "from_branch", "feature"),
        ("exact-commit", "from_commit", original.as_str()),
    ] {
        let mut input = json!({
            "action": "create_branch", "lab_id": seed.lab_id,
            "canonical_ref": seed.canonical_refs[0], "name": name, "idempotency_key": name,
        });
        input[source_field] = json!(source_value);
        let selection = application
            .execute_external(
                seed.owner_user_id,
                "athena_repo".into(),
                input.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        selections.push(serde_json::from_value::<RequestedRepo>(selection).unwrap());
        requests.push(input);
    }

    // Main and feature currently point to the same commit. A different named
    // source still changes the intent and must not rewrite the first receipt.
    let mut changed = requests[1].clone();
    changed["from_branch"] = json!("main");
    let error = application
        .execute_external(
            seed.owner_user_id,
            "athena_repo".into(),
            changed,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.failure.code, "idempotency_conflict");

    sqlx::query!(
        "UPDATE published_branch_heads SET commit_sha = $1 WHERE lab_id = $2 AND repo_id = $3 AND branch_name = 'feature'",
        advanced, seed.lab_id, seed.canonical_refs[0]
    ).execute(&pool).await.unwrap();
    // Canonicalizing the same source does not change replay identity.
    requests[0]["from_branch"] = json!("main");
    for (request, selection) in requests.iter().zip(&selections) {
        let replay = application
            .execute_external(
                seed.owner_user_id,
                "athena_repo".into(),
                request.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(replay, serde_json::to_value(selection).unwrap());
    }

    let mut first_context_ids = Vec::new();
    // Independent Sessions select the same branch identities. Neither may
    // replace branch provenance with its own starting-branch name.
    for session_index in 0..2 {
        let session = application
            .sessions
            .create_session(
                &RunCaller::Human {
                    user_id: seed.owner_user_id,
                },
                CreateSessionCommand {
                    requested_lab_id: Some(seed.lab_id),
                    title: Some("Branch provenance".into()),
                    repos: selections.clone(),
                    authoring_pool: None,
                    visible: true,
                    idempotency_key: format!("attach-{session_index}"),
                },
            )
            .await
            .unwrap();
        for (index, (repo, expected_source)) in session
            .repos
            .iter()
            .zip([Some("main"), Some("feature"), None])
            .enumerate()
        {
            assert_eq!(
                repo.seed_branch_name.as_deref(),
                Some(repo.branch_name.as_str())
            );
            let attachment =
                athena_core_control_service::store::session_attachments::get_session_attachment(
                    &pool,
                    repo.id,
                    seed.owner_user_id,
                )
                .await
                .unwrap()
                .unwrap();
            let context_id = attachment.selected_authoring_context_id;
            if session_index == 0 {
                first_context_ids.push((context_id, attachment.workspace_id));
            } else {
                assert_eq!(context_id, first_context_ids[index].0);
            }
            // This is the exact projection the Run provenance modal consumes.
            let source = application
                .store
                .get_authoring_context_seed_branch(
                    context_id,
                    seed.lab_id,
                    attachment.workspace_id,
                    &repo.repo.canonical_ref,
                    &repo.branch_name,
                )
                .await
                .unwrap();
            assert_eq!(source.as_deref(), expected_source, "{}", repo.branch_name);
            let head = sqlx::query_scalar!(
                "SELECT commit_sha FROM published_branch_heads WHERE lab_id = $1 AND repo_id = $2 AND branch_name = $3",
                seed.lab_id, seed.canonical_refs[0], repo.branch_name
            ).fetch_one(&pool).await.unwrap();
            assert_eq!(
                head,
                if index == 0 { &advanced } else { &original }.as_str()
            );
        }
    }

    // Replay retains the recorded source even after its published name is gone.
    sqlx::query!(
        "DELETE FROM published_branch_heads WHERE lab_id = $1 AND repo_id = $2 AND branch_name = 'feature'",
        seed.lab_id, seed.canonical_refs[0]
    ).execute(&pool).await.unwrap();
    application
        .execute_external(
            seed.owner_user_id,
            "athena_repo".into(),
            requests[1].clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let (context_id, workspace_id) = first_context_ids[1];
    assert_eq!(
        application
            .store
            .get_authoring_context_seed_branch(
                context_id,
                seed.lab_id,
                workspace_id,
                &seed.canonical_refs[0],
                "experiment",
            )
            .await
            .unwrap()
            .as_deref(),
        Some("feature")
    );
}
