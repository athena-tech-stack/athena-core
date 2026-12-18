use super::*;

async fn sdk_oracle() -> Option<(
    EventOracle,
    pb::run_service_client::RunServiceClient<tonic::transport::Channel>,
)> {
    let (oracle, _) = event_oracle(1).await?;
    let client = pb::run_service_client::RunServiceClient::connect(oracle.endpoint.clone())
        .await
        .unwrap();
    Some((oracle, client))
}

#[tokio::test]
async fn deletion_replays_only_the_authorized_lab_receipt() {
    let Some((oracle, mut client)) = sdk_oracle().await else {
        return;
    };
    let run_id = oracle.run_ids[0].to_string();
    client
        .fail_run(human_request(
            pb::FailRunRequest {
                run_id: run_id.clone(),
                idempotency_key: Uuid::new_v4().to_string(),
                error_message: None,
            },
            &oracle.token,
        ))
        .await
        .unwrap();
    let evaluator = spawn_test_policy_evaluator(oracle.store.clone(), oracle.runtime.clone());
    wait_for_policy_barrier(&oracle.store, oracle.run_ids[0]).await;
    evaluator.abort();
    let mut delete = pb::DeleteRunRequest {
        lab_id: oracle.lab_id.to_string(),
        run_id: run_id.clone(),
        idempotency_key: String::new(),
    };
    assert!(client
        .delete_run(human_request(delete.clone(), &oracle.token))
        .await
        .is_err());
    delete.idempotency_key = Uuid::new_v4().to_string();
    for _ in 0..2 {
        let receipt = client
            .delete_run(human_request(delete.clone(), &oracle.token))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(receipt.run_id, run_id);
    }
    let mut conflicting = delete.clone();
    conflicting.run_id = Uuid::new_v4().to_string();
    assert!(client
        .delete_run(human_request(conflicting, &oracle.token))
        .await
        .is_err());
    test_support::require_explicit_lab_membership(&oracle.pool, oracle.lab_id, oracle.user_id)
        .await;
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        oracle.lab_id,
        oracle.user_id,
    )
    .execute(&oracle.pool)
    .await
    .unwrap();
    assert_eq!(
        client
            .delete_run(human_request(delete, &oracle.token))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
}

#[tokio::test]
async fn note_previews_and_graph_use_deployment_links() {
    let Some((oracle, mut client)) = sdk_oracle().await else {
        return;
    };
    let lab_id = Some(oracle.lab_id.to_string());
    let save = |title: &str, body: String| {
        human_request(
            pb::SaveNoteRequest {
                lab_id: lab_id.clone(),
                title: title.into(),
                body,
                ..Default::default()
            },
            &oracle.token,
        )
    };
    let target = client
        .save_note(save("Target", "x".repeat(2001)))
        .await
        .unwrap()
        .into_inner();
    let link = format!(
        "[target](https://frontend.example/app/labs/{}/open/note/{})",
        oracle.lab_id, target.note_id
    );
    let source = client
        .save_note(save("Source", link))
        .await
        .unwrap()
        .into_inner();
    let page = client
        .list_notes(human_request(
            pb::ListNotesRequest {
                lab_id: lab_id.clone(),
                ..Default::default()
            },
            &oracle.token,
        ))
        .await
        .unwrap()
        .into_inner();
    let preview = page
        .notes
        .iter()
        .find(|n| n.note_id == target.note_id)
        .unwrap();
    assert!(preview.body_truncated);
    assert_eq!(preview.body.chars().count(), 2000);
    assert_eq!(preview.updated_at, target.updated_at);
    let graph = client
        .get_note_graph(human_request(
            pb::GetNoteGraphRequest {
                lab_id,
                ..Default::default()
            },
            &oracle.token,
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(!graph.partial);
    assert_eq!(graph.nodes.len(), 2);
    assert_eq!(graph.edges.len(), 1);
    assert_eq!(graph.edges[0].source_note_id, source.note_id);
    assert_eq!(graph.edges[0].target_id, target.note_id);
}

#[tokio::test]
async fn metric_bounds_and_artifact_kinds_precede_page_limits() {
    let Some((oracle, mut client)) = sdk_oracle().await else {
        return;
    };
    let run_id = oracle.run_ids[0];
    let attempts = oracle.store.list_run_attempts(run_id).await.unwrap();
    let attempt = attempts.first().expect("initial parent attempt");
    for step in 0..6 {
        oracle
            .store
            .append_event(
                &Uuid::new_v4().to_string(),
                EventAppend {
                    run_id,
                    execution_attempt_id: Some(attempt.execution_attempt_id),
                    event_type: "metric".into(),
                    event_name: Some("loss".into()),
                    node_id: None,
                    payload: json!({"value": 0.5, "step": step}),
                },
            )
            .await
            .unwrap();
    }
    for (limit, truncated) in [(1, true), (2, false)] {
        let page = client
            .query_metric_points(human_request(
                pb::QueryMetricPointsRequest {
                    run_ids: vec![run_id.to_string()],
                    name: "loss".into(),
                    min_step: Some(3.0),
                    max_step: Some(4.0),
                    limit,
                    node_id: None,
                    page_token: None,
                },
                &oracle.token,
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(page.points.len(), limit as usize);
        assert_eq!(page.points[0].step, Some(3.0));
        assert_eq!(page.truncated, truncated);
        assert_eq!(page.next_page_token.is_some(), truncated);
    }
    for (kind, total) in [("external", 1), ("unrelated", 0)] {
        let page = client
            .list_artifacts(human_request(
                pb::ListArtifactsRequest {
                    lab_id: Some(oracle.lab_id.to_string()),
                    kind: Some(kind.into()),
                    limit: 1,
                    ..Default::default()
                },
                &oracle.token,
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(page.total, total);
        assert_eq!(page.artifacts.len(), total as usize);
        assert!(!page.has_more);
    }
}
