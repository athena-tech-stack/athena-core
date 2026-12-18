mod model_route_fixture;
#[path = "notes_pg/page_reads.rs"]
mod page_reads;
#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;
use athena_core_control::notes::{NoteGraphQuery, NoteQuery, NoteSortBy, NoteSortOrder, SaveNote};
use athena_core_control::references::{
    InspectorReferenceView, ReferenceLink, ReferenceStatus, ReferenceTarget, ReferenceType,
    ReferenceUrls, ReferenceView,
};
use athena_core_control_service::store::{PgCoreControlStore, StoreConflictKind};
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

fn save(lab: Uuid, title: &str, body: &str, targets: Vec<ReferenceTarget>) -> SaveNote {
    SaveNote {
        note_id: None,
        title: title.into(),
        namespace: None,
        body: format!(
            "{}{}",
            body,
            targets
                .iter()
                .map(|target| format!(
                    "\n\n[reference]({})",
                    ReferenceUrls::new("https://athena.example")
                        .unwrap()
                        .resource(lab, target.clone())
                        .unwrap()
                ))
                .collect::<String>()
        ),
    }
}
fn link(id: Uuid) -> ReferenceTarget {
    ReferenceTarget {
        kind: ReferenceType::Note,
        id,
    }
}

async fn expect_reference(
    store: &PgCoreControlStore,
    lab: Uuid,
    user: Uuid,
    target: ReferenceTarget,
    status: ReferenceStatus,
    label: Option<&str>,
) {
    expect_reference_link(
        store,
        lab,
        user,
        ReferenceLink::resource(lab, target),
        status,
        label,
    )
    .await;
}

async fn expect_reference_link(
    store: &PgCoreControlStore,
    lab: Uuid,
    user: Uuid,
    link: ReferenceLink,
    status: ReferenceStatus,
    label: Option<&str>,
) {
    let location = store
        .resolve_reference(
            lab,
            user,
            link,
            &ReferenceUrls::new("https://athena.example").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(location.status, status);
    if let Some(label) = label {
        assert_eq!(location.label, label);
    }
    if status != ReferenceStatus::Available {
        assert!(
            location.session_id.is_none()
                && location.run_id.is_none()
                && location.node_id.is_none()
                && location.attachment_id.is_none()
        );
    }
}

#[tokio::test]
async fn notes_current_search_history_graph_and_lifecycle() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        eprintln!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .unwrap();
    let user = Uuid::new_v4();
    test_support::seed_user_with_personal_team(&pool, user, format!("notes-{user}@example.test"))
        .await;
    let team = sqlx::query_scalar!("SELECT personal_team_id FROM users WHERE id = $1", user)
        .fetch_one(&pool)
        .await
        .unwrap();
    let lab = Uuid::new_v4();
    sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) VALUES ($1, $2, $3, 'Notes test', $4, 'main')", lab, user, team, format!("notes-{lab}")).execute(&pool).await.unwrap();
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab,
        user
    )
    .execute(&pool)
    .await
    .unwrap();
    let store = PgCoreControlStore::new(pool.clone());
    store
        .update_lab_default_team_role(lab, user, None)
        .await
        .unwrap();
    let urls = ReferenceUrls::new("https://athena.example").unwrap();
    let viewer = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        viewer,
        format!("notes-viewer-{viewer}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) VALUES ($1, $2, $3, 'member')",
        Uuid::new_v4(),
        team,
        viewer
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!("INSERT INTO lab_members (id, lab_id, user_id, role, created_at) VALUES ($1, $2, $3, 'viewer', now())", Uuid::new_v4(), lab, viewer).execute(&pool).await.unwrap();
    assert!(store
        .save_note(&urls, lab, viewer, save(lab, "Denied", "body", vec![]))
        .await
        .is_err());
    let session = Uuid::new_v4();
    sqlx::query!("INSERT INTO athena_sessions (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, total_turns, total_cost_microusd) VALUES ($1, $2, $3, 'Private agent fixture', 0, 0, 0, 0)", session, lab, user).execute(&pool).await.unwrap();
    let model =
        model_route_fixture::seed_model_route(&pool, team, "openai_responses", "notes-test").await;
    let agent = Uuid::new_v4();
    sqlx::query!("INSERT INTO session_transcripts (id, session_id, user_id, ordinal, starter_preview, status, pending_directive_count, model_route_id, memory_namespaces) VALUES ($1, $2, $3, 1, 'Please inspect this candidate', 'open', 0, $4, ARRAY['research'])", agent, session, user, model.model_route_id).execute(&pool).await.unwrap();
    let absent = Uuid::new_v4();
    assert!(matches!(
        store.list_note_namespaces_in_scope(lab, user, Some(absent)).await,
        Err(athena_core_control_service::store::StoreError::NotFound { entity: "Agent", id }) if id == absent
    ));
    let agent_target = ReferenceTarget {
        kind: ReferenceType::Agent,
        id: agent,
    };
    let private_link = store
        .save_note(
            &urls,
            lab,
            user,
            save(
                lab,
                "Agent reference",
                "No private content copied",
                vec![agent_target.clone()],
            ),
        )
        .await
        .unwrap();
    assert!(store
        .get_note(lab, viewer, private_link.id, None)
        .await
        .is_ok());
    let private_location = store
        .resolve_reference(
            lab,
            viewer,
            ReferenceLink::resource(lab, agent_target.clone()),
            &urls,
        )
        .await
        .unwrap();
    assert_eq!(private_location.status, ReferenceStatus::Unavailable);
    assert!(private_location.session_id.is_none());
    assert!(!private_location.label.contains("Agent 1"));
    let owned_agent = store
        .resolve_reference(lab, user, ReferenceLink::resource(lab, agent_target), &urls)
        .await
        .unwrap();
    assert_eq!(owned_agent.session_id, Some(session));
    assert_eq!(owned_agent.label, "Agent 1");
    assert!(store
        .delete_note(lab, viewer, private_link.id)
        .await
        .is_err());
    store.delete_note(lab, user, private_link.id).await.unwrap();

    // No note or transcript has ever referenced this identity. Resource
    // lifecycle alone retains the latest title, including transaction rollback.
    let unreferenced = store
        .save_note(
            &urls,
            lab,
            user,
            save(lab, "Original unreferenced title", "body", vec![]),
        )
        .await
        .unwrap();
    store
        .save_note(
            &urls,
            lab,
            user,
            SaveNote {
                note_id: Some(unreferenced.id),
                title: "Latest unreferenced title".into(),
                body: "body".into(),
                namespace: None,
            },
        )
        .await
        .unwrap();
    let mut rollback = pool.begin().await.unwrap();
    sqlx::query!("DELETE FROM notes WHERE id = $1", unreferenced.id)
        .execute(&mut *rollback)
        .await
        .unwrap();
    rollback.rollback().await.unwrap();
    expect_reference(
        &store,
        lab,
        viewer,
        link(unreferenced.id),
        ReferenceStatus::Available,
        Some("Latest unreferenced title"),
    )
    .await;
    store.delete_note(lab, user, unreferenced.id).await.unwrap();
    expect_reference(
        &store,
        lab,
        viewer,
        link(unreferenced.id),
        ReferenceStatus::Deleted,
        Some("Latest unreferenced title"),
    )
    .await;

    let other_lab = Uuid::new_v4();
    sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) VALUES ($1, $2, $3, 'Other lab', $4, 'main')", other_lab, user, team, format!("references-{other_lab}")).execute(&pool).await.unwrap();
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        other_lab,
        user
    )
    .execute(&pool)
    .await
    .unwrap();
    // Even a caller who can access both labs cannot resolve a target under the wrong lab.
    expect_reference(
        &store,
        other_lab,
        user,
        link(unreferenced.id),
        ReferenceStatus::Unavailable,
        Some(&format!("note · {}", &unreferenced.id.to_string()[..8])),
    )
    .await;
    sqlx::query!("DELETE FROM labs WHERE id = $1", other_lab)
        .execute(&pool)
        .await
        .unwrap();

    let create_namespaced = |title: &str, body: &str, targets| SaveNote {
        namespace: Some("research".into()),
        ..save(lab, title, body, targets)
    };
    let a = store
        .save_note(
            &urls,
            lab,
            user,
            create_namespaced("Attention", "obsoleteword qualifications", vec![]),
        )
        .await
        .unwrap();
    let b = store
        .save_note(
            &urls,
            lab,
            user,
            create_namespaced("Evidence", &"🧪".repeat(2100), vec![link(a.id)]),
        )
        .await
        .unwrap();
    let c = store
        .save_note(
            &urls,
            lab,
            user,
            create_namespaced("Unlinked", "Independent question", vec![]),
        )
        .await
        .unwrap();
    let ordinary = store
        .save_note(&urls, lab, user, save(lab, "Default", "", vec![]))
        .await
        .unwrap();
    assert_eq!(ordinary.namespace, "default");
    assert!(store
        .save_note(
            &urls,
            lab,
            user,
            save(lab, "Cross namespace", "", vec![link(a.id)])
        )
        .await
        .is_err());
    let namespaces = vec!["research".to_owned(), "default".to_owned()];
    let combined = store
        .note_graph(
            lab,
            user,
            NoteGraphQuery {
                namespaces: namespaces.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(combined.nodes.iter().any(|n| n.id == a.id));
    assert!(combined.nodes.iter().any(|n| n.id == ordinary.id));
    let scoped = store
        .list_notes_in_scope(
            lab,
            user,
            NoteQuery {
                namespaces,
                ..Default::default()
            },
            Some(agent),
        )
        .await
        .unwrap();
    assert!(scoped.notes.iter().any(|n| n.id == a.id));
    assert!(scoped.notes.iter().all(|n| n.namespace == "research"));
    let reference = |id| {
        store.resolve_reference_in_scope(
            lab,
            user,
            Some(agent),
            ReferenceLink::resource(lab, link(id)),
            &urls,
        )
    };
    reference(a.id).await.unwrap();
    assert!(matches!(
        reference(ordinary.id).await,
        Err(athena_core_control_service::store::StoreError::NotFound { entity: "Note", id }) if id == ordinary.id
    ));
    store.delete_note(lab, user, ordinary.id).await.unwrap();
    let mut update = save(
        lab,
        "Attention revised",
        "currentword uncertainty",
        vec![link(b.id), link(c.id)],
    );
    update.note_id = Some(a.id);
    let revised = store.save_note(&urls, lab, user, update).await.unwrap();
    assert_eq!(revised.revision, 2);
    assert_eq!(revised.namespace, "research");
    let old = store.get_note(lab, user, a.id, Some(1)).await.unwrap();
    assert!(old.body.contains("obsoleteword"));
    assert!(old.targets.is_empty());
    let history = store
        .note_history(lab, user, a.id, None, Some(1))
        .await
        .unwrap();
    assert_eq!(history.revisions[0].revision, 2);
    assert_eq!(
        store
            .note_history(lab, user, a.id, history.next_cursor, Some(1))
            .await
            .unwrap()
            .revisions[0]
            .revision,
        1
    );
    for (text, count) in [("obsoleteword", 0), ("currentword", 1), ("Attention", 1)] {
        let page = store
            .list_notes(
                lab,
                user,
                NoteQuery {
                    query: Some(text.into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(page.notes.len(), count);
    }
    let both = store
        .list_notes(
            lab,
            user,
            NoteQuery {
                targets: vec![link(b.id), link(c.id)],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(both.notes.len(), 1);
    assert_eq!(both.notes[0].id, a.id);
    let missing = store
        .list_notes(
            lab,
            user,
            NoteQuery {
                targets: vec![link(b.id), link(a.id)],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(missing.notes.is_empty());
    let page = store
        .list_notes(
            lab,
            user,
            NoteQuery {
                limit: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(page.notes[0].id, c.id);
    let cursor = page.next_cursor.unwrap();
    assert!(store
        .list_notes(
            lab,
            user,
            NoteQuery {
                cursor: Some(cursor.clone()),
                query: Some("different".into()),
                ..Default::default()
            }
        )
        .await
        .is_err());
    let second = store
        .list_notes(
            lab,
            user,
            NoteQuery {
                limit: Some(1),
                cursor: Some(cursor),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_ne!(second.notes[0].id, c.id);
    // Sort applies to text search too, while creator filtering and pagination remain shared.
    for (sort_by, order, expected) in [
        (NoteSortBy::Created, NoteSortOrder::Asc, [a.id, b.id, c.id]),
        (NoteSortBy::Created, NoteSortOrder::Desc, [c.id, b.id, a.id]),
        (NoteSortBy::Updated, NoteSortOrder::Asc, [b.id, c.id, a.id]),
        (NoteSortBy::Updated, NoteSortOrder::Desc, [a.id, c.id, b.id]),
    ] {
        let mut query = NoteQuery {
            sort_by,
            order,
            principal_user_id: Some(user),
            query: Some("Attention OR Evidence OR Unlinked".into()),
            limit: Some(1),
            ..Default::default()
        };
        for (index, id) in expected.into_iter().enumerate() {
            let page = store.list_notes(lab, user, query.clone()).await.unwrap();
            assert_eq!(
                page.notes.iter().map(|note| note.id).collect::<Vec<_>>(),
                vec![id]
            );
            assert_eq!(page.next_cursor.is_some(), index < 2);
            query.cursor = page.next_cursor;
            if query.cursor.is_some() {
                let mut wrong_sort = query.clone();
                wrong_sort.sort_by = match sort_by {
                    NoteSortBy::Created => NoteSortBy::Updated,
                    NoteSortBy::Updated => NoteSortBy::Created,
                };
                assert!(store.list_notes(lab, user, wrong_sort).await.is_err());
                let mut wrong_order = query.clone();
                wrong_order.order = match order {
                    NoteSortOrder::Asc => NoteSortOrder::Desc,
                    NoteSortOrder::Desc => NoteSortOrder::Asc,
                };
                assert!(store.list_notes(lab, user, wrong_order).await.is_err());
            }
        }
    }
    let preview = store
        .list_notes(
            lab,
            user,
            NoteQuery {
                targets: vec![link(a.id)],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(preview.notes[0].body.chars().count(), 2000);
    assert!(preview.notes[0].body_truncated);
    let graph = store
        .note_graph(lab, user, NoteGraphQuery::default())
        .await
        .unwrap();
    assert_eq!(graph.nodes.len(), 3);
    assert_eq!(graph.edges.len(), 3);
    assert!(!graph.partial);
    assert!(
        store
            .note_graph(
                lab,
                user,
                NoteGraphQuery {
                    limit: Some(1),
                    ..Default::default()
                }
            )
            .await
            .unwrap()
            .partial
    );
    let mut preserve = save(lab, "Evidence updated", "body", vec![link(a.id)]);
    preserve.note_id = Some(b.id);
    assert_eq!(
        store
            .save_note(&urls, lab, user, preserve.clone())
            .await
            .unwrap()
            .targets,
        vec![link(a.id)]
    );
    preserve.body = "All links removed".into();
    assert!(store
        .save_note(&urls, lab, user, preserve)
        .await
        .unwrap()
        .targets
        .is_empty());
    let concurrent = store
        .save_note(
            &urls,
            lab,
            user,
            create_namespaced("Concurrent", "initial", vec![]),
        )
        .await
        .unwrap();
    let mut left = save(lab, "Concurrent", "left", vec![]);
    left.note_id = Some(concurrent.id);
    let mut right = save(lab, "Concurrent", "right", vec![]);
    right.note_id = Some(concurrent.id);
    let (left, right) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(
            store.save_note(&urls, lab, user, left),
            store.save_note(&urls, lab, user, right)
        )
    })
    .await
    .expect("simultaneous writes must not deadlock");
    let mut revisions = vec![left.unwrap().revision, right.unwrap().revision];
    revisions.sort();
    assert_eq!(revisions, vec![2, 3]);
    assert_eq!(
        store
            .note_history_in_scope(lab, user, concurrent.id, None, None, Some(agent))
            .await
            .unwrap()
            .revisions
            .len(),
        3
    );
    let mut moving = pool.begin().await.unwrap();
    sqlx::query!(
        "UPDATE notes SET namespace = 'archive' WHERE id = $1",
        concurrent.id
    )
    .execute(&mut *moving)
    .await
    .unwrap();
    let history = store.note_history_in_scope(lab, user, concurrent.id, None, None, Some(agent));
    tokio::pin!(history);
    tokio::time::timeout(std::time::Duration::from_millis(100), &mut history)
        .await
        .expect_err("history must wait for the namespace change");
    moving.commit().await.unwrap();
    assert!(matches!(history.await,
        Err(athena_core_control_service::store::StoreError::NotFound { entity: "Note", id }) if id == concurrent.id
    ));
    store.delete_note(lab, user, concurrent.id).await.unwrap();

    store
        .set_memory_access_disabled(lab, user, true)
        .await
        .unwrap();
    assert!(!store.memory_access_disabled(lab, viewer).await.unwrap());
    assert_eq!(
        store
            .list_note_namespaces_in_scope(lab, user, Some(agent))
            .await
            .expect_err("disabled Agent memory must reject namespace discovery")
            .conflict_kind(),
        Some(StoreConflictKind::MemoryAccessDisabled)
    );
    assert_eq!(
        reference(a.id)
            .await
            .expect_err("disabled Agent memory must reject note references")
            .conflict_kind(),
        Some(StoreConflictKind::MemoryAccessDisabled)
    );
    store.get_note(lab, user, a.id, None).await.unwrap();
    store
        .set_memory_access_disabled(lab, user, false)
        .await
        .unwrap();
    let mine = store
        .list_notes(
            lab,
            user,
            NoteQuery {
                principal_user_id: Some(user),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(mine.notes.len(), 3);
    let theirs = store
        .list_notes(
            lab,
            user,
            NoteQuery {
                principal_user_id: Some(viewer),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(theirs.notes.is_empty());
    let filtered = store
        .note_graph(
            lab,
            user,
            NoteGraphQuery {
                principal_user_id: Some(viewer),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(filtered.nodes.is_empty());
    let outsider = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        outsider,
        format!("notes-outsider-{outsider}@example.test"),
    )
    .await;
    assert!(store.get_note(lab, outsider, a.id, None).await.is_err());
    assert!(store
        .list_notes(lab, outsider, NoteQuery::default())
        .await
        .is_err());
    assert!(store
        .save_note(
            &urls,
            lab,
            user,
            save(lab, "Invalid", "body", vec![link(Uuid::new_v4())])
        )
        .await
        .is_err());
    let move_target = SaveNote {
        note_id: Some(c.id),
        namespace: Some("other".into()),
        ..save(lab, "Unlinked", "Independent question", vec![])
    };
    assert!(store
        .save_note(&urls, lab, user, move_target)
        .await
        .is_err());
    store.delete_note(lab, user, c.id).await.unwrap();
    let retained = store.get_note(lab, user, a.id, None).await.unwrap();
    assert!(retained.targets.contains(&link(c.id)));
    assert_eq!(retained.targets.len(), 2);
    assert!(store
        .get_note(lab, user, a.id, Some(2))
        .await
        .unwrap()
        .targets
        .contains(&link(c.id)));
    let deleted = store
        .resolve_reference(lab, viewer, ReferenceLink::resource(lab, link(c.id)), &urls)
        .await
        .unwrap();
    assert_eq!(deleted.status, ReferenceStatus::Deleted);
    assert_eq!(deleted.label, "Unlinked");
    assert!(deleted.session_id.is_none() && deleted.run_id.is_none() && deleted.node_id.is_none());
    let unknown = store
        .resolve_reference(
            lab,
            user,
            ReferenceLink::resource(lab, link(Uuid::new_v4())),
            &urls,
        )
        .await
        .unwrap();
    assert_eq!(unknown.status, ReferenceStatus::Unavailable);
    // Body edits can keep an existing deleted reference while removing another
    // link. New notes still cannot add a deleted target.
    let mut keep_deleted = save(
        lab,
        "Attention revised",
        "Keep the context",
        vec![link(c.id)],
    );
    keep_deleted.note_id = Some(a.id);
    let retained = store
        .save_note(&urls, lab, user, keep_deleted)
        .await
        .unwrap();
    assert_eq!(retained.targets, vec![link(c.id)]);
    assert_eq!(retained.namespace, "research");
    assert!(serde_json::from_value::<SaveNote>(serde_json::json!({
        "note_id": a.id, "title": retained.title, "body": retained.body, "namespace": null
    }))
    .is_err());
    let self_link = SaveNote {
        note_id: Some(a.id),
        namespace: Some("archive".into()),
        ..save(lab, "Moved note", "", vec![link(a.id)])
    };
    let moved = store.save_note(&urls, lab, user, self_link).await.unwrap();
    assert_eq!(moved.namespace, "archive");
    assert_eq!(moved.targets, vec![link(a.id)]);
    assert!(store
        .save_note(
            &urls,
            lab,
            user,
            save(lab, "Invalid deleted target", "", vec![link(c.id)])
        )
        .await
        .is_err());
    let graph = store
        .note_graph(lab, user, NoteGraphQuery::default())
        .await
        .unwrap();
    assert!(!graph.nodes.iter().any(|node| node.id == c.id));
    assert!(!graph.edges.iter().any(|edge| edge.target == c.id));
    store.delete_note(lab, user, a.id).await.unwrap();
    assert!(store.get_note(lab, user, a.id, Some(1)).await.is_err());
    assert!(store
        .note_history(lab, user, a.id, None, None)
        .await
        .is_err());
    assert!(store.get_note(lab, user, b.id, None).await.is_ok());
    // Removing the referring note cannot erase another resource's deletion state.
    expect_reference(
        &store,
        lab,
        viewer,
        link(c.id),
        ReferenceStatus::Deleted,
        Some("Unlinked"),
    )
    .await;
    let experiment = Uuid::new_v4();
    let run = Uuid::new_v4();
    sqlx::query!("INSERT INTO experiments (id, lab_id, name, status, plan) VALUES ($1, $2, 'Note references', 'active', '{}')", experiment, lab).execute(&pool).await.unwrap();
    sqlx::query!("INSERT INTO runs (id, lab_id, experiment_id, principal_user_id, launch_source, name, run_number, workflow_key, status) VALUES ($1, $2, $3, $4, '{\"kind\":\"published_ref\"}', 'Retained run name', 1, 'test:workflow', 'created')", run, lab, experiment, user).execute(&pool).await.unwrap();
    let run_target = ReferenceTarget {
        kind: ReferenceType::Run,
        id: run,
    };
    let mut run_link = save(lab, "Evidence", "Run reference", vec![run_target.clone()]);
    run_link.note_id = Some(b.id);
    let run_link = store.save_note(&urls, lab, user, run_link).await.unwrap();
    let available = store
        .resolve_reference(
            lab,
            viewer,
            ReferenceLink::resource(lab, run_target.clone()),
            &urls,
        )
        .await
        .unwrap();
    assert_eq!(available.status, ReferenceStatus::Available);
    assert_eq!(available.run_id, Some(run));
    // Gate ownership and Inspector attachments come from registered resources;
    // a link cannot choose an unrelated Session, lab, or Run selection.
    let gate = Uuid::new_v4();
    sqlx::query!("INSERT INTO gates (id, run_id, created_by, name, source, predicate, actions, budget, active_from_sequence) VALUES ($1, $2, $3, 'Reference gate', 'runtime', '{}', '[{\"action\":\"pause\"}]', 0, 1)", gate, run, user).execute(&pool).await.unwrap();
    let gate_link = ReferenceLink::resource(
        lab,
        ReferenceTarget {
            kind: ReferenceType::Gate,
            id: gate,
        },
    );
    let gate_location = store
        .resolve_reference(lab, user, gate_link.clone(), &urls)
        .await
        .unwrap();
    assert_eq!(gate_location.run_id, Some(run));
    assert_eq!(gate_location.status, ReferenceStatus::Available);
    let workspace = Uuid::new_v4();
    let context = Uuid::new_v4();
    let attachment = Uuid::new_v4();
    let inspector = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name) VALUES ($1, $2, 'Reference workspace')",
        workspace,
        lab
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!("INSERT INTO authoring_contexts (id, lab_id, workspace_id, repo_id, branch_name) VALUES ($1, $2, $3, 'github.com/test/references', 'main')", context, lab, workspace).execute(&pool).await.unwrap();
    sqlx::query!("INSERT INTO session_attachments (id, session_id, user_id, workspace_id, position, seed_branch_name, selected_authoring_context_id) VALUES ($1, $2, $3, $4, 0, 'main', $5)", attachment, session, user, workspace, context).execute(&pool).await.unwrap();
    sqlx::query!("INSERT INTO overlay_inspectors (id, created_by, package_name, source_id, source_kind, workspace_id, attachment_id, inputs) VALUES ($1, $2, 'comparison', 'reference-source', 'attachment', $3, $4, '{}')", inspector, user, workspace, attachment).execute(&pool).await.unwrap();
    let base = ReferenceLink::resource(
        lab,
        ReferenceTarget {
            kind: ReferenceType::Inspector,
            id: inspector,
        },
    );
    let mut selected = base.clone();
    selected.view = Some(ReferenceView::Inspector(InspectorReferenceView {
        run_ids: vec![run],
    }));
    let resolved = store
        .resolve_reference(lab, user, selected.clone(), &urls)
        .await
        .unwrap();
    assert_eq!(resolved.status, ReferenceStatus::Available);
    assert_eq!(resolved.attachment_id, Some(attachment));
    assert_eq!(resolved.session_id, Some(session));
    assert_eq!(resolved.link.run_ids(), &[run]);
    assert_eq!(
        store
            .resolve_reference(lab, viewer, selected.clone(), &urls)
            .await
            .unwrap()
            .status,
        ReferenceStatus::Unavailable
    );
    let body = format!(
        "[Inspector]({}) [comparison]({}) [repeat]({})",
        urls.url(&selected).unwrap(),
        urls.url(&selected).unwrap(),
        urls.url(&selected).unwrap()
    );
    let comparison_note = store
        .save_note(
            &urls,
            lab,
            user,
            SaveNote {
                note_id: None,
                title: "Inspector comparison".into(),
                body,
                namespace: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(comparison_note.targets, vec![base.target.clone()]);
    let mut missing_run = selected.clone();
    missing_run.view = Some(ReferenceView::Inspector(InspectorReferenceView {
        run_ids: vec![Uuid::new_v4()],
    }));
    assert_eq!(
        store
            .resolve_reference(lab, user, missing_run.clone(), &urls)
            .await
            .unwrap()
            .status,
        ReferenceStatus::Unavailable
    );
    assert!(store
        .save_note(
            &urls,
            lab,
            user,
            SaveNote {
                note_id: Some(comparison_note.id),
                title: "Bad selection".into(),
                body: format!("[comparison]({})", urls.url(&missing_run).unwrap()),
                namespace: None,
            }
        )
        .await
        .is_err());
    let mut foreign_context = selected.clone();
    foreign_context.lab_id = Uuid::new_v4();
    assert_eq!(
        store
            .resolve_reference(lab, user, foreign_context.clone(), &urls)
            .await
            .unwrap()
            .status,
        ReferenceStatus::Unavailable
    );
    assert!(store
        .save_note(
            &urls,
            lab,
            user,
            SaveNote {
                note_id: None,
                title: "Wrong lab".into(),
                body: format!("[comparison]({})", urls.url(&foreign_context).unwrap()),
                namespace: None,
            }
        )
        .await
        .is_err());
    assert!(store
        .resolve_reference(lab, outsider, selected, &urls)
        .await
        .is_err());
    let artifact = Uuid::new_v4();
    sqlx::query!("INSERT INTO artifacts (id, lab_id, name, source_kind, external_uri, tags, metadata) VALUES ($1, $2, 'Unreferenced artifact', 'external', 'https://example.test/data', '{}', '{}')", artifact, lab).execute(&pool).await.unwrap();
    sqlx::query!("DELETE FROM artifacts WHERE id = $1", artifact)
        .execute(&pool)
        .await
        .unwrap();
    expect_reference(
        &store,
        lab,
        viewer,
        ReferenceTarget {
            kind: ReferenceType::Artifact,
            id: artifact,
        },
        ReferenceStatus::Deleted,
        Some("Unreferenced artifact"),
    )
    .await;

    // Controller provenance may be read by Run viewers even after its Agent is
    // removed, but only while that same-lab Run remains accessible.
    let controller = Uuid::new_v4();
    let controller_target = ReferenceTarget {
        kind: ReferenceType::Agent,
        id: controller,
    };
    sqlx::query!("INSERT INTO session_transcripts (id, session_id, user_id, ordinal, starter_preview, status, pending_directive_count, model_route_id, controller_run_id, controller_node_id) VALUES ($1, $2, $3, 2, 'Controller provenance', 'closed', 0, $4, $5, 'controller')", controller, session, user, model.model_route_id, run).execute(&pool).await.unwrap();
    expect_reference(
        &store,
        lab,
        viewer,
        controller_target.clone(),
        ReferenceStatus::Available,
        Some("Agent 2"),
    )
    .await;
    sqlx::query!("DELETE FROM session_transcripts WHERE id = $1", controller)
        .execute(&pool)
        .await
        .unwrap();
    expect_reference(
        &store,
        lab,
        viewer,
        controller_target.clone(),
        ReferenceStatus::Deleted,
        Some("Agent 2"),
    )
    .await;

    sqlx::query!("DELETE FROM runs WHERE id = $1", run)
        .execute(&pool)
        .await
        .unwrap();
    let deleted = store
        .resolve_reference(
            lab,
            viewer,
            ReferenceLink::resource(lab, run_target.clone()),
            &urls,
        )
        .await
        .unwrap();
    assert_eq!(deleted.status, ReferenceStatus::Deleted);
    assert_eq!(deleted.label, "Retained run name");
    assert!(deleted.run_id.is_none());
    expect_reference(
        &store,
        lab,
        viewer,
        gate_link.target,
        ReferenceStatus::Deleted,
        Some("Reference gate"),
    )
    .await;
    expect_reference(
        &store,
        lab,
        viewer,
        controller_target.clone(),
        ReferenceStatus::Unavailable,
        None,
    )
    .await;
    expect_reference(
        &store,
        lab,
        user,
        controller_target,
        ReferenceStatus::Deleted,
        Some("Agent 2"),
    )
    .await;
    assert_eq!(
        store
            .get_note(lab, viewer, b.id, Some(run_link.revision))
            .await
            .unwrap()
            .targets,
        vec![run_target]
    );

    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        session
    )
    .execute(&pool)
    .await
    .unwrap();
    let archived = store
        .resolve_reference(
            lab,
            user,
            ReferenceLink::resource(
                lab,
                ReferenceTarget {
                    kind: ReferenceType::Session,
                    id: session,
                },
            ),
            &urls,
        )
        .await
        .unwrap();
    assert_eq!(
        archived.status,
        ReferenceStatus::Available,
        "archiving preserves the target"
    );
    // Session deletion cascades through attachments and Agents. Their private
    // scope must survive the parent rows disappearing, without leaking labels.
    sqlx::query!("DELETE FROM athena_sessions WHERE id = $1", session)
        .execute(&pool)
        .await
        .unwrap();
    expect_reference(
        &store,
        lab,
        viewer,
        ReferenceTarget {
            kind: ReferenceType::Session,
            id: session,
        },
        ReferenceStatus::Deleted,
        Some("Private agent fixture"),
    )
    .await;
    for (target, label) in [
        (
            ReferenceTarget {
                kind: ReferenceType::Agent,
                id: agent,
            },
            "Agent 1",
        ),
        (
            ReferenceTarget {
                kind: ReferenceType::Inspector,
                id: inspector,
            },
            "comparison",
        ),
    ] {
        let generic = format!("{} · {}", target.kind.as_str(), &target.id.to_string()[..8]);
        let mut resource = ReferenceLink::resource(lab, target);
        if resource.target.kind == ReferenceType::Inspector {
            resource.view = Some(ReferenceView::Inspector(InspectorReferenceView {
                run_ids: vec![run],
            }));
        }
        expect_reference_link(
            &store,
            lab,
            user,
            resource.clone(),
            ReferenceStatus::Deleted,
            Some(label),
        )
        .await;
        expect_reference_link(
            &store,
            lab,
            viewer,
            resource,
            ReferenceStatus::Unavailable,
            Some(&generic),
        )
        .await;
    }
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        lab,
        viewer
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        store
            .resolve_reference(
                lab,
                viewer,
                ReferenceLink::resource(lab, link(unreferenced.id)),
                &urls
            )
            .await
            .is_err(),
        "deletion records must not bypass revoked access"
    );
    sqlx::query!("DELETE FROM labs WHERE id = $1", lab)
        .execute(&pool)
        .await
        .unwrap();
}
