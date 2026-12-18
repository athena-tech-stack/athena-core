//! PostgreSQL-backed ownership coverage for caller-private transcript
//! construction. Skips when `ATHENA_TEST_DATABASE_URL` is unset.

#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;

use athena_core_control_service::store::{
    session_agent_config::{set_public_agent_approval_mode, SetPublicAgentApprovalMode},
    session_api_authority::SessionApiPrincipal,
    session_lifecycle::{
        clear_session_transcript, close_public_agent, create_public_agent, resume_public_agent,
        CreatePublicAgent, PublicAgentLifecycleCommand,
    },
    StoreConflictKind, StoreError,
};
use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

fn authorization(
) -> &'static athena_core_control_service::store::authorization::AuthorizationService {
    static AUTHORIZATION: std::sync::OnceLock<
        athena_core_control_service::store::authorization::AuthorizationService,
    > = std::sync::OnceLock::new();
    AUTHORIZATION.get_or_init(Default::default)
}

mod model_route_fixture;
use model_route_fixture::seed_model_route;

async fn connect() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .expect("connect to ATHENA_TEST_DATABASE_URL"),
    )
}

struct Seed {
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    model_route_id: Uuid,
}

async fn seed(pool: &PgPool) -> Seed {
    let user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        pool,
        user_id,
        format!("transcript-ownership-{user_id}@test.local"),
    )
    .await;
    let team_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'transcript ownership', $2, now())",
        team_id,
        format!("transcript-ownership-{team_id}"),
    )
    .execute(pool)
    .await
    .expect("team");
    let model_route = seed_model_route(pool, team_id, "anthropic_messages", "claude").await;
    let lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'transcript ownership', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("transcript-ownership-{lab_id}"),
    )
    .execute(pool)
    .await
    .expect("lab");
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab_id,
        user_id,
    )
    .execute(pool)
    .await
    .expect("lab member");
    let session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, \
              total_turns, total_cost_microusd, created_at, last_activity) \
         VALUES ($1, $2, $3, 'transcript ownership', 0, 0, 0, 0, now(), now())",
        session_id,
        lab_id,
        user_id,
    )
    .execute(pool)
    .await
    .expect("session");
    Seed {
        lab_id,
        session_id,
        user_id,
        model_route_id: model_route.model_route_id,
    }
}

#[tokio::test]
async fn public_agent_creation_and_clear_preserve_agent_owned_configuration() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;

    let create = CreatePublicAgent {
        thinking: None,
        principal: SessionApiPrincipal::Human {
            user_id: seed.user_id,
        },
        session_id: seed.session_id,
        model_route_id: Some(seed.model_route_id),
        approval_mode: Some(athena_core_control::AgentApprovalMode::Skip),
        requested_authority: None,
        memory_namespaces: None,
        title: None,
        controller_visible: false,
        idempotency_key: format!("create-agent-{}", Uuid::new_v4()),
        request_digest: "a".repeat(64),
    };
    let initial_outcome = create_public_agent(&pool, authorization(), create.clone())
        .await
        .expect("create public agent");
    assert!(!initial_outcome.idempotent_replay);
    let initial = initial_outcome.transcript;
    assert_eq!(initial.approval_mode, "skip");

    let replay = create_public_agent(&pool, authorization(), create)
        .await
        .expect("replay public agent creation");
    assert!(replay.idempotent_replay);
    assert_eq!(replay.transcript.id, initial.id);

    set_public_agent_approval_mode(
        &pool,
        authorization(),
        SetPublicAgentApprovalMode {
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            agent_id: initial.id,
            approval_mode: "ask".to_string(),
            idempotency_key: format!("agent-approval-{}", Uuid::new_v4()),
            request_digest: "b".repeat(64),
        },
    )
    .await
    .expect("set exact open agent approval mode");

    let cleared = clear_session_transcript(
        &pool,
        authorization(),
        Uuid::new_v4(),
        seed.lab_id,
        seed.session_id,
        initial.id,
        seed.user_id,
    )
    .await
    .expect("clear public agent")
    .transcript;
    assert_ne!(cleared.id, initial.id);
    assert_eq!(cleared.model_route_id, initial.model_route_id);
    assert_eq!(cleared.approval_mode, "ask");

    for transcript_id in [initial.id, cleared.id] {
        let persisted = sqlx::query!(
            "SELECT visible, controller_run_id, controller_node_id \
             FROM session_transcripts WHERE id = $1",
            transcript_id
        )
        .fetch_one(&pool)
        .await
        .expect("agent provenance");
        assert!(persisted.visible, "ordinary Agents are always discoverable");
        assert_eq!(persisted.controller_run_id, None);
        assert_eq!(persisted.controller_node_id, None);
    }
}

#[tokio::test]
async fn public_agent_close_fences_ingress_until_explicit_resume() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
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
            idempotency_key: format!("create-agent-{}", Uuid::new_v4()),
            request_digest: "lifecycle-create".to_string(),
        },
    )
    .await
    .expect("create public agent")
    .transcript;
    let close = PublicAgentLifecycleCommand {
        principal: SessionApiPrincipal::Human {
            user_id: seed.user_id,
        },
        agent_id: agent.id,
        idempotency_key: format!("close-agent-{}", Uuid::new_v4()),
        request_digest: "lifecycle-close".to_string(),
    };
    let closed = close_public_agent(&pool, authorization(), close.clone())
        .await
        .expect("close public agent");
    assert!(closed.changed);
    assert!(!closed.idempotent_replay);
    let replay = close_public_agent(&pool, authorization(), close)
        .await
        .expect("replay close");
    assert!(replay.idempotent_replay);

    let second_close = close_public_agent(
        &pool,
        authorization(),
        PublicAgentLifecycleCommand {
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            agent_id: agent.id,
            idempotency_key: format!("close-agent-{}", Uuid::new_v4()),
            request_digest: "lifecycle-second-close".to_string(),
        },
    )
    .await
    .expect_err("new close must observe the closed lifecycle");
    assert_eq!(
        second_close.conflict_kind(),
        Some(StoreConflictKind::AgentClosed)
    );

    let resumed = resume_public_agent(
        &pool,
        authorization(),
        PublicAgentLifecycleCommand {
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            agent_id: agent.id,
            idempotency_key: format!("resume-agent-{}", Uuid::new_v4()),
            request_digest: "lifecycle-resume".to_string(),
        },
    )
    .await
    .expect("resume public agent");
    assert!(resumed.changed);
    close_public_agent(
        &pool,
        authorization(),
        PublicAgentLifecycleCommand {
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            agent_id: agent.id,
            idempotency_key: format!("close-agent-{}", Uuid::new_v4()),
            request_digest: "lifecycle-close-after-resume".to_string(),
        },
    )
    .await
    .expect("resumed Agent accepts a new close");
}

#[tokio::test]
async fn revoked_membership_blocks_private_transcript_mutations_and_replay() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let created = create_public_agent(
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
            idempotency_key: format!("create-agent-{}", Uuid::new_v4()),
            request_digest: "c".repeat(64),
        },
    )
    .await
    .expect("create public agent")
    .transcript;
    let clear_operation_id = Uuid::new_v4();
    let replacement = clear_session_transcript(
        &pool,
        authorization(),
        clear_operation_id,
        seed.lab_id,
        seed.session_id,
        created.id,
        seed.user_id,
    )
    .await
    .expect("clear transcript before revocation")
    .transcript;

    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id,
    )
    .execute(&pool)
    .await
    .expect("revoke lab membership");

    let replay = clear_session_transcript(
        &pool,
        authorization(),
        clear_operation_id,
        seed.lab_id,
        seed.session_id,
        created.id,
        seed.user_id,
    )
    .await
    .expect_err("current authorization must precede lifecycle replay");
    assert!(matches!(replay, StoreError::Forbidden(_)));

    let clear = clear_session_transcript(
        &pool,
        authorization(),
        Uuid::new_v4(),
        seed.lab_id,
        seed.session_id,
        replacement.id,
        seed.user_id,
    )
    .await
    .expect_err("revoked membership must block clear");
    assert!(matches!(clear, StoreError::Forbidden(_)));

    let close = close_public_agent(
        &pool,
        authorization(),
        PublicAgentLifecycleCommand {
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            agent_id: replacement.id,
            idempotency_key: Uuid::new_v4().to_string(),
            request_digest: "close-after-revocation".to_string(),
        },
    )
    .await
    .expect_err("revoked membership must block close");
    assert!(matches!(close, StoreError::Forbidden(_)));

    let resume = resume_public_agent(
        &pool,
        authorization(),
        PublicAgentLifecycleCommand {
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            agent_id: created.id,
            idempotency_key: Uuid::new_v4().to_string(),
            request_digest: "resume-after-revocation".to_string(),
        },
    )
    .await
    .expect_err("revoked membership must block resume");
    assert!(matches!(resume, StoreError::Forbidden(_)));

    let transcript_count = sqlx::query_scalar!(
        "SELECT COUNT(*) AS \"count!\" FROM session_transcripts \
         WHERE session_id = $1 AND user_id = $2",
        seed.session_id,
        seed.user_id,
    )
    .fetch_one(&pool)
    .await
    .expect("count transcripts after denied mutations");
    assert_eq!(transcript_count, 2);
    let lifecycle = sqlx::query!(
        "SELECT source.ended_at IS NOT NULL AS \"source_ended!\", \
                replacement.ended_at IS NULL AS \"replacement_open!\" \
         FROM session_transcripts source, session_transcripts replacement \
         WHERE source.id = $1 AND replacement.id = $2",
        created.id,
        replacement.id,
    )
    .fetch_one(&pool)
    .await
    .expect("inspect transcript lifecycle after denied mutations");
    assert!(lifecycle.source_ended);
    assert!(lifecycle.replacement_open);
}

mod delegation {
    use super::*;
    use athena_core_control_service::store::agent_tree::{lineage_tx, subtree_tx};

    impl Seed {
        fn actor(&self, agent_id: Uuid) -> SessionApiPrincipal {
            SessionApiPrincipal::ManagedAgent {
                agent_id,
                owner_user_id: self.user_id,
                lab_id: self.lab_id,
                session_id: self.session_id,
            }
        }

        fn create(&self, parent: Option<Uuid>) -> CreatePublicAgent {
            CreatePublicAgent {
                principal: parent.map_or(
                    SessionApiPrincipal::Human {
                        user_id: self.user_id,
                    },
                    |id| self.actor(id),
                ),
                session_id: self.session_id,
                model_route_id: Some(self.model_route_id),
                thinking: None,
                approval_mode: Some(athena_core_control::AgentApprovalMode::Ask),
                requested_authority: None,
                memory_namespaces: None,
                title: None,
                controller_visible: false,
                idempotency_key: Uuid::new_v4().to_string(),
                request_digest: "a".repeat(64),
            }
        }

        async fn spawn(&self, pool: &PgPool, parent: Option<Uuid>) -> Uuid {
            create_public_agent(pool, authorization(), self.create(parent))
                .await
                .unwrap()
                .transcript
                .id
        }

        fn lifecycle(&self, agent_id: Uuid) -> PublicAgentLifecycleCommand {
            PublicAgentLifecycleCommand {
                principal: SessionApiPrincipal::Human {
                    user_id: self.user_id,
                },
                agent_id,
                idempotency_key: Uuid::new_v4().to_string(),
                request_digest: "b".repeat(64),
            }
        }
    }

    #[tokio::test]
    async fn children_resolve_live_limits_without_rewriting_their_configuration() {
        use athena_core_control::{AgentApprovalMode, LabAction};
        use athena_core_control_service::store::{
            agent_tree::family_tx, session_api_authority::authorize_lab_tx,
        };
        let Some(pool) = connect().await else { return };
        let seed = seed(&pool).await;
        let root = seed.spawn(&pool, None).await;
        let sibling_root = seed.spawn(&pool, None).await;
        sqlx::query!("UPDATE session_transcripts SET approval_mode = 'skip', memory_namespaces = ARRAY['a','b']::text[] WHERE id = $1",root)
            .execute(&pool).await.unwrap();
        let mut request = seed.create(Some(root));
        request.approval_mode = None;
        request.model_route_id = None;
        let child = create_public_agent(&pool, authorization(), request)
            .await
            .unwrap()
            .transcript
            .id;
        let mut empty = seed.create(Some(root));
        empty.memory_namespaces = Some(vec![]);
        let sibling = create_public_agent(&pool, authorization(), empty)
            .await
            .unwrap()
            .transcript
            .id;
        let mut tx = pool.begin().await.unwrap();
        let path = lineage_tx(&mut tx, child).await.unwrap();
        assert_eq!(path.approval_mode().unwrap(), AgentApprovalMode::Skip);
        assert_eq!(path.memory_namespaces(), Some(vec!["a".into(), "b".into()]));
        assert_eq!(
            lineage_tx(&mut tx, sibling)
                .await
                .unwrap()
                .memory_namespaces(),
            Some(vec![])
        );
        let family = family_tx(&mut tx, child).await.unwrap();
        assert_eq!(
            family
                .iter()
                .map(|a| (a.id, a.relationship.as_str()))
                .collect::<Vec<_>>(),
            vec![(root, "parent"), (sibling, "sibling")]
        );
        assert!(family_tx(&mut tx, sibling_root).await.unwrap().is_empty());
        authorize_lab_tx(
            &mut tx,
            authorization(),
            &seed.actor(child),
            seed.lab_id,
            LabAction::CreateRuns,
        )
        .await
        .unwrap();
        sqlx::query!("UPDATE session_transcripts SET approval_mode = 'ask', memory_namespaces = ARRAY['a']::text[], authority_kind='lab_role', authority_role='viewer' WHERE id=$1",root)
            .execute(&mut *tx).await.unwrap();
        let path = lineage_tx(&mut tx, child).await.unwrap();
        assert_eq!(path.approval_mode().unwrap(), AgentApprovalMode::Ask);
        assert_eq!(path.agent().approval_mode, "skip");
        assert_eq!(path.memory_namespaces(), Some(vec!["a".into()]));
        assert!(path.check_memory(&["b".into()]).is_err());
        assert!(authorize_lab_tx(
            &mut tx,
            authorization(),
            &seed.actor(child),
            seed.lab_id,
            LabAction::CreateRuns
        )
        .await
        .is_err());
        sqlx::query!("UPDATE session_transcripts SET approval_mode='skip', memory_namespaces=NULL, authority_kind='owner', authority_role=NULL WHERE id=$1",root)
            .execute(&mut *tx).await.unwrap();
        authorize_lab_tx(
            &mut tx,
            authorization(),
            &seed.actor(child),
            seed.lab_id,
            LabAction::CreateRuns,
        )
        .await
        .unwrap();
        assert_eq!(
            lineage_tx(&mut tx, sibling)
                .await
                .unwrap()
                .memory_namespaces(),
            Some(vec![])
        );
        tx.commit().await.unwrap();
    }

    #[tokio::test]
    async fn note_history_graph_and_namespace_lists_follow_live_parent_scope() {
        use athena_core_control::{
            notes::{NoteGraphQuery, SaveNote},
            references::ReferenceUrls,
        };
        use athena_core_control_service::store::{
            session_agent_config::{
                set_public_agent_memory_namespaces, SetPublicAgentMemoryNamespaces,
            },
            PgCoreControlStore,
        };
        let Some(pool) = connect().await else { return };
        let seed = seed(&pool).await;
        let root = seed.spawn(&pool, None).await;
        let child = seed.spawn(&pool, Some(root)).await;
        let store = PgCoreControlStore::new(pool.clone());
        let lab = seed.lab_id;
        let user = seed.user_id;
        let urls = ReferenceUrls::new("https://athena.example").unwrap();
        let note = store
            .save_note(
                &urls,
                lab,
                user,
                SaveNote {
                    note_id: None,
                    title: "Measurements".into(),
                    body: "Observed".into(),
                    namespace: Some("research".into()),
                },
            )
            .await
            .unwrap();
        for names in [vec!["research".to_owned()], vec![]] {
            set_public_agent_memory_namespaces(
                &pool,
                authorization(),
                SetPublicAgentMemoryNamespaces {
                    agent_id: root,
                    principal: SessionApiPrincipal::Human { user_id: user },
                    memory_namespaces: Some(names.clone()),
                    idempotency_key: Uuid::new_v4().to_string(),
                    request_digest: "a".repeat(64),
                },
            )
            .await
            .unwrap();
            assert_eq!(
                store
                    .list_note_namespaces_in_scope(lab, user, Some(child))
                    .await
                    .unwrap(),
                names
            );
            let graph = store
                .note_graph_in_scope(lab, user, NoteGraphQuery::default(), Some(child))
                .await
                .unwrap();
            let history = store
                .note_history_in_scope(lab, user, note.id, None, None, Some(child))
                .await;
            if names.is_empty() {
                assert!(graph.nodes.is_empty());
                assert!(matches!(history, Err(StoreError::NotFound { .. })));
            } else {
                assert_eq!(graph.nodes[0].id, note.id);
                assert_eq!(history.unwrap().namespace, "research");
            }
        }
    }

    #[tokio::test]
    async fn depth_close_and_resume_follow_durable_edges() {
        let Some(pool) = connect().await else { return };
        let seed = seed(&pool).await;
        let root = seed.spawn(&pool, None).await;
        let mut parent = root;
        for _ in 0..4 {
            parent = seed.spawn(&pool, Some(parent)).await;
        }
        let denied = create_public_agent(&pool, authorization(), seed.create(Some(parent))).await;
        assert!(matches!(
            denied,
            Err(StoreError::LimitExceeded { limit: 4, .. })
        ));
        let mut tx = pool.begin().await.unwrap();
        let path = lineage_tx(&mut tx, parent).await.unwrap();
        assert_eq!(path.root().id, root);
        assert_eq!(path.members().len(), 5);
        tx.commit().await.unwrap();
        assert!(sqlx::query!(
            "UPDATE session_transcripts SET parent_agent_id = $2 WHERE id = $1",
            parent,
            root
        )
        .execute(&pool)
        .await
        .is_err());
        sqlx::query!(
            "UPDATE session_transcripts SET status = 'waiting' WHERE id = $1",
            parent
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(matches!(
            close_public_agent(&pool, authorization(), seed.lifecycle(root)).await,
            Err(StoreError::Conflict(_))
        ));
        sqlx::query!(
            "UPDATE session_transcripts SET status = 'idle' WHERE id = $1",
            parent
        )
        .execute(&pool)
        .await
        .unwrap();
        close_public_agent(&pool, authorization(), seed.lifecycle(root))
            .await
            .unwrap();
        assert!(
            resume_public_agent(&pool, authorization(), seed.lifecycle(parent))
                .await
                .is_err()
        );
        resume_public_agent(&pool, authorization(), seed.lifecycle(root))
            .await
            .unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert_eq!(subtree_tx(&mut tx, root).await.unwrap().len(), 1);
        assert_eq!(lineage_tx(&mut tx, parent).await.unwrap().root().id, root);
    }

    #[tokio::test]
    async fn cross_session_create_and_resume_compete_for_last_slot() {
        let Some(pool) = connect().await else { return };
        let seed = seed(&pool).await;
        let root = seed.spawn(&pool, None).await;
        let first = seed.spawn(&pool, Some(root)).await;
        let other = Uuid::new_v4();
        let mut foreign = seed.create(Some(root));
        foreign.session_id = other;
        sqlx::query!(
            "INSERT INTO athena_sessions
                 (id, lab_id, created_by_user_id, title, input_tokens, output_tokens,
                  total_turns, total_cost_microusd, created_at, last_activity)
             VALUES ($1, $2, $3, 'Alternative', 0, 0, 0, 0, now(), now())",
            other,
            seed.lab_id,
            seed.user_id
        )
        .execute(&pool)
        .await
        .unwrap();
        assert!(create_public_agent(&pool, authorization(), foreign.clone())
            .await
            .is_err());
        sqlx::query!(
            "UPDATE athena_sessions SET created_by_agent_id=$2 WHERE id=$1",
            other,
            root
        )
        .execute(&pool)
        .await
        .unwrap();
        use athena_core_control_service::store::session_archive_plan::session_can_archive_now;
        assert!(session_can_archive_now(&pool, seed.session_id)
            .await
            .unwrap());
        let second = create_public_agent(&pool, authorization(), foreign.clone())
            .await
            .unwrap()
            .transcript
            .id;
        assert!(!session_can_archive_now(&pool, seed.session_id)
            .await
            .unwrap());
        let closed = seed.spawn(&pool, Some(first)).await;
        close_public_agent(&pool, authorization(), seed.lifecycle(closed))
            .await
            .unwrap();
        for _ in 0..13 {
            seed.spawn(&pool, Some(first)).await;
        }
        let mut create = seed.create(Some(second));
        create.session_id = other;
        if let SessionApiPrincipal::ManagedAgent { session_id, .. } = &mut create.principal {
            *session_id = other;
        }
        let resume = seed.lifecycle(closed);
        let (spawned, resumed) = tokio::join!(
            create_public_agent(&pool, authorization(), create.clone()),
            resume_public_agent(&pool, authorization(), resume.clone())
        );
        match (spawned, resumed) {
            (Ok(new), Err(StoreError::LimitExceeded { limit: 16, .. })) => {
                let replay = create_public_agent(&pool, authorization(), create)
                    .await
                    .unwrap();
                assert!(replay.idempotent_replay);
                assert_eq!(replay.transcript.id, new.transcript.id);
            }
            (Err(StoreError::LimitExceeded { limit: 16, .. }), Ok(_)) => {
                assert!(
                    resume_public_agent(&pool, authorization(), resume)
                        .await
                        .unwrap()
                        .idempotent_replay
                );
            }
            other => panic!("expected one slot winner, got {other:?}"),
        }
        assert!(
            create_public_agent(&pool, authorization(), foreign)
                .await
                .unwrap()
                .idempotent_replay
        );
        let mut tx = pool.begin().await.unwrap();
        assert_eq!(subtree_tx(&mut tx, root).await.unwrap().len(), 17);
        tx.commit().await.unwrap();
        close_public_agent(&pool, authorization(), seed.lifecycle(root))
            .await
            .unwrap();
        assert!(
            sqlx::query!("DELETE FROM athena_sessions WHERE id=$1", seed.session_id)
                .execute(&pool)
                .await
                .is_err()
        );
        sqlx::query!("DELETE FROM athena_sessions WHERE id=$1", other)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query!("DELETE FROM athena_sessions WHERE id=$1", seed.session_id)
            .execute(&pool)
            .await
            .unwrap();
    }

    use athena_core_control_service::store::{
        session_directives::{claim_directive, complete_directive},
        session_ingress::{
            ingest_interrupt, ingest_user_message, IngestInterrupt, IngestUserMessage,
            MessageSubmissionOrigin,
        },
        session_receipts::message_receipt_turn,
        session_runtime_claims::{
            try_claim_transcript, TranscriptClaimOutcome, TranscriptDriverClaim,
            TranscriptRuntimeCandidate,
        },
    };

    impl Seed {
        fn message(&self, sender: Uuid, target: Uuid) -> IngestUserMessage {
            IngestUserMessage {
                session_id: self.session_id,
                transcript_id: target,
                principal: self.actor(sender),
                idempotency_key: Uuid::new_v4().to_string(),
                request_digest: "d".repeat(64),
                content: "Review.".into(),
                attachments: Vec::new(),
            }
        }

        async fn claim(
            &self,
            pool: &PgPool,
            target: Uuid,
            directive_id: Uuid,
        ) -> TranscriptDriverClaim {
            let team_id =
                sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", self.lab_id)
                    .fetch_one(pool)
                    .await
                    .unwrap();
            let candidate = TranscriptRuntimeCandidate {
                transcript_id: target,
                team_id,
                lifecycle_generation: 1,
                adapter: "anthropic_messages".into(),
                requires_inference_worker: true,
            };
            let TranscriptClaimOutcome::Claimed(claim) = try_claim_transcript(
                pool,
                &candidate,
                Uuid::new_v4(),
                10,
                std::time::Duration::from_secs(60),
            )
            .await
            .unwrap() else {
                panic!("expected a runnable transcript")
            };
            assert!(claim_directive(pool, &claim, directive_id).await.unwrap());
            claim
        }
    }

    #[tokio::test]
    async fn spawn_cannot_escape_concurrent_close_or_lose_work_after_stop() {
        let Some(pool) = connect().await else { return };
        let seed = seed(&pool).await;
        let root = seed.spawn(&pool, None).await;
        let parent = seed.spawn(&pool, Some(root)).await;
        let (created, closed) = tokio::join!(
            create_public_agent(&pool, authorization(), seed.create(Some(parent))),
            close_public_agent(&pool, authorization(), seed.lifecycle(parent)),
        );
        closed.unwrap();
        let mut tx = pool.begin().await.unwrap();
        assert!(!lineage_tx(&mut tx, parent).await.unwrap().agent().active);
        match created {
            Ok(outcome) => assert!(
                !lineage_tx(&mut tx, outcome.transcript.id)
                    .await
                    .unwrap()
                    .agent()
                    .active
            ),
            Err(StoreError::Forbidden(_) | StoreError::NotFound { .. }) => {}
            Err(error) => panic!("unexpected admission failure: {error}"),
        }
        tx.commit().await.unwrap();

        resume_public_agent(&pool, authorization(), seed.lifecycle(parent))
            .await
            .unwrap();
        let stop = IngestInterrupt {
            principal: seed.actor(root),
            transcript_id: parent,
            reason: None,
            idempotency_key: Uuid::new_v4().to_string(),
            request_digest: "e".repeat(64),
        };
        let (created, stopped) = tokio::join!(
            create_public_agent(&pool, authorization(), seed.create(Some(parent))),
            ingest_interrupt(&pool, authorization(), stop.clone()),
        );
        let child = created.unwrap().transcript.id;
        assert!(!stopped.unwrap().had_active_work);
        let receipt = ingest_user_message(&pool, authorization(), seed.message(parent, child))
            .await
            .unwrap();
        assert!(
            ingest_interrupt(&pool, authorization(), stop)
                .await
                .unwrap()
                .idempotent_replay
        );
        assert_eq!(
            message_receipt_turn(&pool, receipt.directive_id)
                .await
                .unwrap()
                .receipt_status,
            "pending"
        );
    }

    #[tokio::test]
    async fn sender_scope_and_recursive_stop_fence_assignments() {
        let Some(pool) = connect().await else { return };
        let seed = seed(&pool).await;
        let root = seed.spawn(&pool, None).await;
        let unrelated = seed.spawn(&pool, None).await;
        let child = seed.spawn(&pool, Some(root)).await;
        let sibling = seed.spawn(&pool, Some(root)).await;
        let grandchild = seed.spawn(&pool, Some(child)).await;
        for (sender, target) in [
            (root, root),
            (root, unrelated),
            (root, grandchild),
            (grandchild, root),
        ] {
            assert!(matches!(
                ingest_user_message(&pool, authorization(), seed.message(sender, target)).await,
                Err(StoreError::NotFound { .. })
            ));
        }
        let assignment = seed.message(root, child);
        let queued = ingest_user_message(&pool, authorization(), assignment.clone())
            .await
            .unwrap();
        assert_eq!(
            queued.submission_origin,
            Some(MessageSubmissionOrigin::ManagedAgent {
                principal_user_id: seed.user_id,
                agent_id: root,
                session_id: seed.session_id
            })
        );
        assert!(
            ingest_user_message(&pool, authorization(), assignment.clone())
                .await
                .unwrap()
                .idempotent_replay
        );
        let mut message = assignment;
        message.principal = seed.actor(sibling);
        let coordination = ingest_user_message(&pool, authorization(), message)
            .await
            .unwrap();
        assert_ne!(queued.directive_id, coordination.directive_id);
        let running = ingest_user_message(&pool, authorization(), seed.message(child, grandchild))
            .await
            .unwrap();
        let claim = seed.claim(&pool, grandchild, running.directive_id).await;
        let stop = IngestInterrupt {
            principal: seed.actor(root),
            transcript_id: child,
            reason: None,
            idempotency_key: Uuid::new_v4().to_string(),
            request_digest: "e".repeat(64),
        };
        assert!(
            ingest_interrupt(&pool, authorization(), stop.clone())
                .await
                .unwrap()
                .had_active_work
        );
        let projection = message_receipt_turn(&pool, running.directive_id)
            .await
            .unwrap();
        assert_eq!(projection.owner_status.as_deref(), Some("interrupted"));
        assert_eq!(
            message_receipt_turn(&pool, queued.directive_id)
                .await
                .unwrap()
                .receipt_status,
            "interrupted"
        );
        assert!(matches!(
            complete_directive(&pool, &claim, running.directive_id, "completed").await,
            Err(StoreError::InterruptPending)
        ));
        let newer = ingest_user_message(&pool, authorization(), seed.message(root, child))
            .await
            .unwrap();
        assert!(
            ingest_interrupt(&pool, authorization(), stop)
                .await
                .unwrap()
                .idempotent_replay
        );
        for agent_id in [child, grandchild] {
            let context = athena_core_control_service::store::session_turns::turn_context_inputs(
                &pool,
                seed.session_id,
                agent_id,
            )
            .await
            .unwrap();
            assert_eq!(
                context
                    .transcript_items
                    .iter()
                    .filter(|item| item.kind == "interrupt_requested")
                    .count(),
                1,
                "a replayed stop must leave exactly one model-visible interruption per Agent"
            );
        }
        assert_eq!(
            message_receipt_turn(&pool, newer.directive_id)
                .await
                .unwrap()
                .receipt_status,
            "pending"
        );
    }

    async fn observe_relative(
        pool: &PgPool,
        observer: Uuid,
        target: Uuid,
    ) -> athena_core_control_service::store::agent_tree::Relative {
        let mut tx = pool.begin().await.unwrap();
        let family = athena_core_control_service::store::agent_tree::family_tx(&mut tx, observer)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        family
            .into_iter()
            .find(|relative| relative.id == target)
            .unwrap()
    }

    #[tokio::test]
    async fn provider_activity_belongs_only_to_the_current_driver() {
        use athena_core_control_service::store::session_runtime_claims::{
            release_transcript_claim, set_provider_activity, ProviderActivity,
        };
        let Some(pool) = connect().await else { return };
        let seed = seed(&pool).await;
        let root = seed.spawn(&pool, None).await;
        let child = seed.spawn(&pool, Some(root)).await;
        let receipt = ingest_user_message(&pool, authorization(), seed.message(root, child))
            .await
            .unwrap()
            .directive_id;
        let driver = seed.claim(&pool, child, receipt).await;
        for (stage, label) in [
            (ProviderActivity::Model, "model"),
            (ProviderActivity::Compacting, "compacting"),
        ] {
            set_provider_activity(&pool, &driver, Some(stage))
                .await
                .unwrap();
            let row = observe_relative(&pool, root, child).await;
            assert_eq!(row.status, "running");
            assert_eq!(row.activity.as_deref(), Some(label));
            assert!(row.active_tools.is_empty());
        }
        let mut stale = driver.clone();
        stale.claim_token = Uuid::new_v4();
        assert!(set_provider_activity(&pool, &stale, None).await.is_err());
        assert_eq!(
            observe_relative(&pool, root, child)
                .await
                .activity
                .as_deref(),
            Some("compacting")
        );
        release_transcript_claim(&pool, &driver).await.unwrap();
        assert!(observe_relative(&pool, root, child)
            .await
            .activity
            .is_none());
    }

    #[tokio::test]
    async fn committed_wait_consumes_only_the_observed_child_completion() {
        use athena_core_control::tool_permission::{PermissionAction, PermissionDecision};
        use athena_core_control_service::store::{
            session_directives::admit_pending_ingress_after_tool_frontier,
            session_turns::{self as turns, CompleteCallResult, NewTurn, NewTurnCall},
        };
        use serde_json::json;
        let Some(pool) = connect().await else { return };
        let seed = seed(&pool).await;
        let root = seed.spawn(&pool, None).await;
        let mut input = seed.message(root, root);
        input.principal = SessionApiPrincipal::Human {
            user_id: seed.user_id,
        };
        let source = ingest_user_message(&pool, authorization(), input)
            .await
            .unwrap()
            .directive_id;
        let parent = seed.claim(&pool, root, source).await;
        let turn_id = turns::create_turn_with_calls(
            &pool,
            &parent,
            NewTurn {
                session_id: seed.session_id,
                transcript_id: root,
                source_directive_id: Some(source),
                turn_index: 0,
                model_route_id: seed.model_route_id,
                thinking: None,
                context_generation: 1,
                provider_state_before: None,
                provider_state_after: None,
                diagnostics: None,
                provider_disposition: "complete",
                truncation_reason: "none",
                active_context_tokens: 0,
                usage: None,
            },
            &[NewTurnCall {
                tool_index: 0,
                tool_use_id: Some("wait"),
                tool_name: "athena_python",
                tool_input: &json!({"code": "await first.wait()"}),
                routing_facts: &json!({}),
                invocation_meta: &json!({}),
                permission_decision: &PermissionDecision {
                    mode: "ask".into(),
                    action: PermissionAction::Allow,
                    reason: None,
                    chain: vec![],
                },
            }],
        )
        .await
        .unwrap();
        let call_id = turns::list_turn_calls(&pool, turn_id).await.unwrap()[0].id;
        assert!(turns::mark_calls_running(&pool, &parent, &[call_id])
            .await
            .unwrap());
        let observer = seed.spawn(&pool, Some(root)).await;
        let running = observe_relative(&pool, observer, root).await;
        assert_eq!(running.activity.as_deref(), Some("tool"));
        assert_eq!(running.active_tools, ["athena_python"]);
        let assign = || async {
            let id = seed.spawn(&pool, Some(root)).await;
            let receipt = ingest_user_message(&pool, authorization(), seed.message(root, id))
                .await
                .unwrap()
                .directive_id;
            let claim = seed.claim(&pool, id, receipt).await;
            complete_directive(&pool, &claim, receipt, "completed")
                .await
                .unwrap();
            receipt
        };
        let (first, second) = tokio::join!(assign(), assign());
        assert_ne!(first, second);
        let result = json!({"type": "tool_result", "tool_use_id": "wait", "is_error": false, "content": "done"});
        let waited =
            athena_core_control_service::store::session_receipts::pending_assignment_results(
                &pool,
                root,
                &[first],
            )
            .await
            .unwrap();
        assert_eq!(waited.len(), 1);
        assert_eq!(waited[0]["receipt_id"], first.to_string());
        let unrelated = seed.spawn(&pool, None).await;
        assert!(
            athena_core_control_service::store::session_receipts::pending_assignment_results(
                &pool,
                unrelated,
                &[first, second],
            )
            .await
            .unwrap()
            .is_empty()
        );
        let payload = json!({"name": "athena_python", "tool_use_id": "wait", "is_error": false,
            "response_payload": {"waited_turns": waited}, "content": "done"});
        for _ in 0..2 {
            turns::complete_call_result(
                &pool,
                &parent,
                CompleteCallResult {
                    session_id: seed.session_id,
                    transcript_id: root,
                    directive_id: source,
                    turn_id,
                    turn_call_id: call_id,
                    tool_index: 0,
                    state: "succeeded",
                    result_block: &result,
                    item_payload: &payload,
                    deferred_question: None,
                },
            )
            .await
            .unwrap();
        }
        assert!(observe_relative(&pool, observer, root)
            .await
            .active_tools
            .is_empty());
        assert_eq!(
            admit_pending_ingress_after_tool_frontier(&pool, &parent, source)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            admit_pending_ingress_after_tool_frontier(&pool, &parent, source)
                .await
                .unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn failed_assignment_shares_the_child_notice_with_the_parent() {
        use athena_core_control::{Failure, FailureKind};
        use athena_core_control_service::store::{
            session_directives::{terminalize_with_notice, DirectiveNotice},
            session_receipts::pending_assignment_results,
            session_turns::turn_context_inputs,
        };
        let Some(pool) = connect().await else { return };
        let seed = seed(&pool).await;
        let root = seed.spawn(&pool, None).await;
        let child = seed.spawn(&pool, Some(root)).await;
        let receipt = ingest_user_message(&pool, authorization(), seed.message(root, child))
            .await
            .unwrap()
            .directive_id;
        let claim = seed.claim(&pool, child, receipt).await;
        let failure = Failure::known(
            FailureKind::FailedPrecondition,
            "provider_malformed_tool_call",
            "The model returned a malformed tool call.",
        );
        terminalize_with_notice(
            &pool,
            &claim,
            receipt,
            "dropped",
            "error",
            DirectiveNotice::Failure(&failure),
        )
        .await
        .unwrap()
        .unwrap();

        let context = turn_context_inputs(&pool, seed.session_id, child)
            .await
            .unwrap();
        let notice = context
            .transcript_items
            .iter()
            .find(|item| item.kind == "system_notice")
            .unwrap();
        assert_eq!(notice.payload["content"], failure.message);
        let results = pending_assignment_results(&pool, root, &[receipt])
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0]["outcome"], "failed");
        assert_eq!(results[0]["failure"], serde_json::json!(failure));
        assert!(results[0]["final_text"].is_null());
        assert!(results[0]["turn_id"].is_null());
    }

    #[tokio::test]
    async fn folded_assignments_deliver_once_and_notifications_do_not_reply() {
        use athena_core_control_service::store::session_directives::admit_pending_ingress_after_tool_frontier;
        let Some(pool) = connect().await else { return };
        let seed = seed(&pool).await;
        let root = seed.spawn(&pool, None).await;
        let child = seed.spawn(&pool, Some(root)).await;
        let first = ingest_user_message(&pool, authorization(), seed.message(root, child))
            .await
            .unwrap()
            .directive_id;
        let claim = seed.claim(&pool, child, first).await;
        let second = ingest_user_message(&pool, authorization(), seed.message(root, child))
            .await
            .unwrap()
            .directive_id;
        assert_eq!(
            admit_pending_ingress_after_tool_frontier(&pool, &claim, first)
                .await
                .unwrap(),
            1
        );
        complete_directive(&pool, &claim, first, "completed")
            .await
            .unwrap();
        complete_directive(&pool, &claim, first, "failed")
            .await
            .unwrap();
        let events = sqlx::query!(
            "SELECT id, completion_receipt_id, payload FROM session_directives
             WHERE transcript_id = $1 AND completion_receipt_id IS NOT NULL ORDER BY created_at, id",root
        ).fetch_all(&pool).await.unwrap();
        assert_eq!(events.len(), 2);
        for receipt in [first, second] {
            let event = events
                .iter()
                .find(|d| d.completion_receipt_id == Some(receipt))
                .unwrap();
            assert_eq!(
                event.payload["events"][0]["payload"]["outcome"],
                "completed"
            );
            let turn = message_receipt_turn(&pool, receipt).await.unwrap();
            assert_eq!(turn.owner_status.as_deref(), Some("completed"));
            assert!(event.payload["events"][0]["payload"]
                .get("failure")
                .is_none());
        }
        let owner = seed.claim(&pool, root, events[0].id).await;
        complete_directive(&pool, &owner, events[0].id, "completed")
            .await
            .unwrap();
        assert_eq!(
            sqlx::query_scalar!(
                "SELECT pending_directive_count FROM session_transcripts WHERE id=$1",
                child
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            0
        );
        let third = ingest_user_message(&pool, authorization(), seed.message(root, child))
            .await
            .unwrap()
            .directive_id;
        assert!(claim_directive(&pool, &claim, third).await.unwrap());
        complete_directive(&pool, &claim, third, "pending")
            .await
            .unwrap();
        let premature = sqlx::query_scalar!("SELECT payload FROM session_directives WHERE transcript_id=$1 AND completion_receipt_id=$2",root,third).fetch_optional(&pool).await.unwrap();
        assert!(premature.is_none(), "requeue must not wake the parent");
        assert!(claim_directive(&pool, &claim, third).await.unwrap());
        complete_directive(&pool, &claim, third, "failed")
            .await
            .unwrap();
        let failed = sqlx::query_scalar!("SELECT payload FROM session_directives WHERE transcript_id=$1 AND completion_receipt_id=$2",root,third).fetch_one(&pool).await.unwrap();
        assert_eq!(failed["events"][0]["payload"]["outcome"], "failed");
    }
}
