//! Message references use the same private repository scope and discovery view as reads.
use super::*;
use athena_core_control::{
    discovery_model::DiscoveredWorkflow,
    workflow_model::{
        CallNode, CallSource, WorkflowInterface, WorkflowIr, WorkflowNode, WorkflowNodeKind,
        WorkflowSpec,
    },
};
use athena_core_control_service::store::{
    discovery_projection::{upsert_live_discovery_projection_tx, DiscoveryProjectionWrite},
    message_attachments::parse_attachment_inputs,
    session_ingress::{ingest_user_message, IngestUserMessage},
    session_lifecycle::{create_public_agent, CreatePublicAgent},
};
use serde_json::json;

const WORKFLOW_KEY: &str = "workflows/train.py:train";

fn discovery() -> NativeDiscoverySnapshot {
    NativeDiscoverySnapshot::try_new(
        BlockRegistry::try_new(
            REGISTRY_REVISION_V2,
            Vec::new(),
            vec![DiscoveredWorkflow {
                workflow_key: WORKFLOW_KEY.into(),
                name: "Canonical training".into(),
                description: None,
                language: "python".into(),
                spec: WorkflowSpec {
                    interface: WorkflowInterface {
                        inputs: Vec::new(),
                        outputs: Vec::new(),
                    },
                    ir: WorkflowIr {
                        nodes: vec![WorkflowNode {
                            id: "train".into(),
                            label: "Canonical node".into(),
                            inputs: Vec::new(),
                            kind: WorkflowNodeKind::Call(CallNode {
                                source: CallSource::Block("blocks/train.py:train".into()),
                                code_selector: Some(
                                    athena_core_control::cross_repo::ExplicitCodeSelector::Commit {
                                        repo_url: "https://example.test/blocks.git".into(),
                                        commit_sha: "b".repeat(40),
                                    },
                                ),
                                allow_failure: false,
                            }),
                        }],
                        outputs: Vec::new(),
                    },
                },
            }],
        )
        .unwrap(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        BTreeMap::from([("python".into(), env!("CARGO_PKG_VERSION").into())]),
    )
    .unwrap()
}

#[tokio::test]
async fn message_workflow_and_node_references_are_private_and_resolved_before_persistence() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    sqlx::query!(
        "UPDATE compute_pools SET scope = 'lab', owner_user_id = NULL WHERE id = $1",
        seed.compute_pool_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let snapshot = discovery().to_storage_json().unwrap();
    sqlx::query!(
        "INSERT INTO published_snapshots \
         (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, scan_errors) \
         VALUES ($1, $2, $3, $4, '{}', $5, '[]')",
        Uuid::new_v4(),
        seed.lab_id,
        seed.repo_id,
        seed.published_head,
        snapshot,
    )
    .execute(&pool)
    .await
    .unwrap();
    let agent = create_public_agent(
        &pool,
        authorization(),
        CreatePublicAgent {
            thinking: None,
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            session_id: seed.session_id,
            model_route_id: Some(seed.model_route_id),
            approval_mode: Some(athena_core_control::AgentApprovalMode::Ask),
            requested_authority: None,
            memory_namespaces: None,
            title: None,
            controller_visible: false,
            idempotency_key: format!("attachment-agent:{}", seed.session_id),
            request_digest: "a".repeat(64),
        },
    )
    .await
    .unwrap();
    let base = IngestUserMessage {
        session_id: seed.session_id,
        transcript_id: agent.transcript.id,
        principal: SessionApiPrincipal::Human { user_id: seed.user_id },
        idempotency_key: format!("attachment-message:{}", seed.session_id),
        request_digest: "b".repeat(64),
        content: String::new(),
        attachments: parse_attachment_inputs(vec![
            json!({"type": "workflow", "attachmentId": seed.attachment_id, "workflowKey": WORKFLOW_KEY}),
            json!({"type": "node", "attachmentId": seed.attachment_id, "workflowKey": WORKFLOW_KEY, "nodeId": "train"}),
        ]).unwrap(),
    };
    let accepted = ingest_user_message(&pool, authorization(), base.clone())
        .await
        .unwrap();
    let payload = sqlx::query_scalar!(
        "SELECT payload FROM session_events WHERE id = $1",
        accepted.event_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        payload["attachments"],
        json!([
            {"type": "workflow", "attachmentId": seed.attachment_id, "workflowKey": WORKFLOW_KEY,
             "workflowName": "Canonical training", "nodeCount": 1},
            {"type": "node", "attachmentId": seed.attachment_id, "workflowKey": WORKFLOW_KEY,
             "nodeId": "train", "label": "Canonical node", "blockKey": "blocks/train.py:train"},
        ])
    );
    for (index, reference) in [
        json!({"type": "workflow", "attachmentId": seed.peer_attachment_id, "workflowKey": WORKFLOW_KEY}),
        json!({"type": "workflow", "attachmentId": Uuid::new_v4(), "workflowKey": WORKFLOW_KEY}),
        json!({"type": "workflow", "attachmentId": seed.attachment_id, "workflowKey": "workflows/missing.py:missing"}),
        json!({"type": "node", "attachmentId": seed.attachment_id, "workflowKey": WORKFLOW_KEY, "nodeId": "missing"}),
    ].into_iter().enumerate() {
        let error = ingest_user_message(&pool, authorization(), IngestUserMessage {
            attachments: parse_attachment_inputs(vec![reference]).unwrap(),
            idempotency_key: format!("attachment-rejected:{}:{index}", seed.session_id),
            ..base.clone()
        }).await.expect_err("private or nonexistent resource must not resolve");
        assert!(matches!(error, StoreError::NotFound { .. } | StoreError::Validation(_)), "{error:?}");
    }
    let mut live = discovery();
    live.registry.workflows[0].name = "Current live training".into();
    live.registry.workflows[0].spec.ir.nodes[0].label = "Current live node".into();
    for (generation, expected_name) in [
        (SOURCE_GENERATION, "Current live training"),
        (SOURCE_GENERATION - 1, "Canonical training"),
    ] {
        let mut tx = pool.begin().await.unwrap();
        upsert_live_discovery_projection_tx(
            &mut tx,
            DiscoveryProjectionWrite {
                materialization_binding_id: seed.source_binding_id,
                authoring_context_id: seed.main_context_id,
                compute_endpoint_id: seed.source_endpoint_id,
                connection_generation: generation,
                observed_head_sha: Some(&seed.published_head),
                observed_is_dirty: false,
                snapshot: &live,
            },
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let accepted = ingest_user_message(
            &pool,
            authorization(),
            IngestUserMessage {
                idempotency_key: format!("attachment-live:{}:{generation}", seed.session_id),
                ..base.clone()
            },
        )
        .await
        .unwrap();
        let payload = sqlx::query_scalar!(
            "SELECT payload FROM session_events WHERE id = $1",
            accepted.event_id
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(payload["attachments"][0]["workflowName"], expected_name);
    }
    sqlx::query!(
        "DELETE FROM published_snapshots WHERE lab_id = $1",
        seed.lab_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let replay = ingest_user_message(&pool, authorization(), base.clone())
        .await
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.event_id, accepted.event_id);
    let error = ingest_user_message(
        &pool,
        authorization(),
        IngestUserMessage {
            idempotency_key: format!("attachment-unavailable:{}", seed.session_id),
            ..base
        },
    )
    .await
    .expect_err("new message needs current discovery");
    assert!(matches!(error, StoreError::Conflict(_)));
    let count = sqlx::query_scalar!(
        "SELECT count(*) FROM session_events WHERE transcript_id = $1",
        agent.transcript.id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, Some(3));
}
