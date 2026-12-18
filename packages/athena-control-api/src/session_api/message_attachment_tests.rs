use super::*;
use serde_json::json;

pub(super) async fn artifact(pool: &PgPool, lab_id: Uuid) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO artifacts (id, lab_id, name, tags, metadata, source_kind, external_uri) \
         VALUES ($1, $2, 'canonical-result.json', '{}', '{}', 'external', 'https://example.test/result.json')",
        id, lab_id,
    ).execute(pool).await.expect("artifact");
    id
}

async fn user_attachments(app: &SessionApplication, seed: &Seed) -> Vec<Value> {
    let page = app
        .list_agent_items(
            &human(seed.owner_user_id),
            command(seed.agent_id, None, 100, ""),
        )
        .await
        .expect("message history");
    let AgentItemContent::UserMessage(user) = &page.items[0].content else {
        panic!("expected user message");
    };
    user.attachments.clone()
}

async fn run(pool: &PgPool, seed: &Seed) -> Uuid {
    let experiment_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO experiments (id, lab_id, name, status, plan) VALUES ($1, $2, 'attachment test', 'active', '{}')",
        experiment_id, seed.lab_id,
    ).execute(pool).await.unwrap();
    let run_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO runs (id, lab_id, experiment_id, principal_user_id, launch_source, name, run_number, workflow_key, status) \
         VALUES ($1, $2, $3, $4, $5, 'Canonical Run', 1, 'workflows/train.py:train', 'preparing')",
        run_id, seed.lab_id, experiment_id, seed.owner_user_id,
        json!({"kind": "published_ref", "repo_id": "example.com/repo", "repo_url": "https://example.com/repo.git", "requested_ref": {"kind": "commit", "commit_sha": "abc123"}, "commit_sha": "abc123"}),
    ).execute(pool).await.unwrap();
    run_id
}

#[tokio::test]
async fn run_node_attachments_resolve_the_compiled_run_graph() {
    use athena_core_control::workflow_model::executable_test_support::{leaf, workflow};
    use std::collections::BTreeMap;

    let Some(pool) = connect().await else { return };
    let owner = seed(&pool).await;
    let app = application(&pool);
    let run_id = run(&pool, &owner).await;
    let mut node = leaf("train");
    node.label = Some("Recorded Run node".into());
    let plan = workflow(BTreeMap::from([("train".into(), node)])).to_storage_json();
    sqlx::query!(
        "INSERT INTO compiled_execution_plans (id, run_id, workflow_key, payload) VALUES ($1, $2, 'workflows/train.py:train', $3)",
        Uuid::new_v4(), run_id, plan,
    ).execute(&pool).await.unwrap();
    let send = SendMessageCommand {
        agent_id: owner.agent_id,
        text: String::new(),
        attachments: vec![json!({"type": "run_node", "runId": run_id, "nodeId": "train"})],
        idempotency_key: format!("run-node:{}", owner.agent_id),
    };
    app.send_message(&human(owner.owner_user_id), send.clone())
        .await
        .unwrap();
    assert_eq!(
        user_attachments(&app, &owner).await[0],
        json!({
            "type": "run_node", "runId": run_id, "nodeId": "train",
            "label": "Recorded Run node", "blockKey": "blocks/fixture.py:run", "status": null,
        })
    );
    let missing = app
        .send_message(
            &human(owner.owner_user_id),
            SendMessageCommand {
                attachments: vec![
                    json!({"type": "run_node", "runId": run_id, "nodeId": "missing"}),
                ],
                idempotency_key: format!("missing-run-node:{}", owner.agent_id),
                ..send
            },
        )
        .await
        .expect_err("only compiled root nodes are attachable");
    assert_eq!(
        missing.failure.kind,
        athena_core_control::FailureKind::InvalidArgument
    );
}

#[tokio::test]
async fn run_attachment_projects_current_metadata_without_inventing_a_node_count() {
    let Some(pool) = connect().await else { return };
    let owner = seed(&pool).await;
    let app = application(&pool);
    let run_id = run(&pool, &owner).await;
    let send = SendMessageCommand {
        agent_id: owner.agent_id,
        text: String::new(),
        attachments: vec![json!({"type": "run", "runId": run_id})],
        idempotency_key: format!("run-attachment:{}", owner.agent_id),
    };
    let receipt = app
        .send_message(&human(owner.owner_user_id), send.clone())
        .await
        .unwrap();
    let accepted = user_attachments(&app, &owner).await;
    assert_eq!(
        accepted[0],
        json!({
            "type": "run", "runId": run_id, "runName": "Canonical Run", "runNumber": 1,
            "status": "preparing", "nodeCount": null,
        })
    );
    sqlx::query!(
        "UPDATE runs SET name = 'Renamed Run', status = 'running' WHERE id = $1",
        run_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let replay = app
        .send_message(&human(owner.owner_user_id), send)
        .await
        .unwrap();
    assert_eq!(receipt.id, replay.id);
    assert_eq!(user_attachments(&app, &owner).await, accepted);
    let other = seed(&pool).await;
    let error = app
        .send_message(
            &human(other.owner_user_id),
            SendMessageCommand {
                agent_id: other.agent_id,
                text: String::new(),
                attachments: vec![json!({"type": "run", "runId": run_id})],
                idempotency_key: format!("cross-lab-run:{}", other.agent_id),
            },
        )
        .await
        .expect_err("cross-lab Run is not visible");
    assert_eq!(
        error.failure.kind,
        athena_core_control::FailureKind::NotFound
    );
}

#[tokio::test]
async fn attachment_metadata_is_authorized_projected_once_and_replayed_after_deletion() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let app = application(&pool);
    let artifact_id = artifact(&pool, seed.lab_id).await;
    let send = SendMessageCommand {
        agent_id: seed.agent_id,
        text: String::new(),
        attachments: vec![
            json!({"type": "artifact", "artifactId": artifact_id}),
            json!({"type": "pasted_content", "content": "🦉\nexact body"}),
        ],
        idempotency_key: format!("attachments:{}", seed.agent_id),
    };
    let receipt = app
        .send_message(&human(seed.owner_user_id), send.clone())
        .await
        .unwrap();
    let accepted = user_attachments(&app, &seed).await;
    assert_eq!(
        accepted[0],
        json!({
            "type": "artifact", "artifactId": artifact_id,
            "artifactName": "canonical-result.json", "contentHash": null,
            "sizeBytes": null, "nodeId": null, "runId": null,
        })
    );
    assert_eq!(
        accepted[1],
        json!({
            "type": "pasted_content", "content": "🦉\nexact body", "preview": "🦉 exact body",
            "lineCount": 2, "charCount": 12,
        })
    );
    sqlx::query!("DELETE FROM artifacts WHERE id = $1", artifact_id)
        .execute(&pool)
        .await
        .unwrap();
    let replay = app
        .send_message(&human(seed.owner_user_id), send.clone())
        .await
        .unwrap();
    assert_eq!(receipt.id, replay.id);
    assert_eq!(user_attachments(&app, &seed).await, accepted);
    let error = app
        .send_message(
            &human(seed.owner_user_id),
            SendMessageCommand {
                idempotency_key: format!("new:{}", seed.agent_id),
                ..send
            },
        )
        .await
        .expect_err("a new message must resolve its resources");
    assert_eq!(
        error.failure.kind,
        athena_core_control::FailureKind::NotFound
    );
}

#[tokio::test]
async fn attachments_reject_other_labs_missing_resources_and_forged_metadata_atomically() {
    let Some(pool) = connect().await else { return };
    let owner = seed(&pool).await;
    let other = seed(&pool).await;
    let app = application(&pool);
    let other_artifact = artifact(&pool, other.lab_id).await;
    let local_artifact = artifact(&pool, owner.lab_id).await;
    for (index, input) in [
        json!({"type": "artifact", "artifactId": other_artifact}),
        json!({"type": "artifact", "artifactId": Uuid::new_v4()}),
        json!({"type": "artifact", "artifactId": local_artifact, "artifactName": "forged"}),
        json!({"type": "run", "runId": Uuid::new_v4()}),
    ]
    .into_iter()
    .enumerate()
    {
        app.send_message(
            &human(owner.owner_user_id),
            SendMessageCommand {
                agent_id: owner.agent_id,
                text: "must not persist".into(),
                attachments: vec![json!({"type": "pasted_content", "content": "valid"}), input],
                idempotency_key: format!("invalid:{}:{index}", owner.agent_id),
            },
        )
        .await
        .expect_err("invalid resource cannot be attached");
    }
    let page = app
        .list_agent_items(
            &human(owner.owner_user_id),
            command(owner.agent_id, None, 100, ""),
        )
        .await
        .unwrap();
    assert!(page.items.is_empty());
}

#[tokio::test]
async fn attachment_size_limit_applies_to_the_resolved_message() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let app = application(&pool);
    let artifact_id = artifact(&pool, seed.lab_id).await;
    let error = app
        .send_message(
            &human(seed.owner_user_id),
            SendMessageCommand {
                agent_id: seed.agent_id,
                text: "x".repeat(super::super::mutations::MAX_INLINE_AGENT_MESSAGE_BYTES - 160),
                attachments: vec![json!({"type": "artifact", "artifactId": artifact_id})],
                idempotency_key: format!("projected-size:{}", seed.agent_id),
            },
        )
        .await
        .expect_err("resolved metadata exceeds inline limit");
    assert_eq!(error.failure.code, "message_too_large");
    let page = app
        .list_agent_items(
            &human(seed.owner_user_id),
            command(seed.agent_id, None, 100, ""),
        )
        .await
        .unwrap();
    assert!(page.items.is_empty());
}
