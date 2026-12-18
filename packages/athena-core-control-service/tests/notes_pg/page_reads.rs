use super::*;
use std::{collections::BTreeMap, str::FromStr};

async fn prepared_executions(pool: &sqlx::PgPool) -> i64 {
    sqlx::query_scalar!(
        "SELECT COALESCE(SUM(generic_plans + custom_plans), 0)::bigint AS \"total!\" \
         FROM pg_prepared_statements"
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn note_pages_batch_targets_without_mixing_revisions() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        eprintln!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    let user = Uuid::new_v4();
    test_support::seed_user_with_personal_team(&pool, user, format!("note-page-{user}@test.local"))
        .await;
    let lab = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         SELECT $1, id, personal_team_id, 'Note pages', $2, 'main' FROM users WHERE id = $3",
        lab,
        format!("note-page-{lab}"),
        user,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        lab,
        user,
    )
    .execute(&pool)
    .await
    .unwrap();
    let writer = PgCoreControlStore::new(pool.clone());
    let urls = ReferenceUrls::new("https://athena.example").unwrap();
    let mut expected = BTreeMap::new();
    let mut anchors = Vec::new();
    for title in ["First target", "Second target"] {
        let note = writer
            .save_note(&urls, lab, user, save(lab, title, "", vec![]))
            .await
            .unwrap();
        anchors.push(note.id);
        expected.insert(note.id, note);
    }
    for index in 0..98 {
        let mut note = writer
            .save_note(
                &urls,
                lab,
                user,
                save(
                    lab,
                    &format!("Page note {index}"),
                    "body",
                    vec![link(anchors[0])],
                ),
            )
            .await
            .unwrap();
        if index % 3 == 0 {
            let mut revision = save(
                lab,
                &note.title,
                &"body ".repeat(500),
                vec![link(anchors[1])],
            );
            revision.note_id = Some(note.id);
            note = writer.save_note(&urls, lab, user, revision).await.unwrap();
        }
        expected.insert(note.id, note);
    }
    let reads = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            sqlx::postgres::PgConnectOptions::from_str(&url)
                .unwrap()
                .options([("plan_cache_mode", "force_generic_plan")]),
        )
        .await
        .unwrap();
    let store = PgCoreControlStore::new(reads.clone());
    let mut executions = Vec::new();
    for limit in [1, 100] {
        let before = prepared_executions(&reads).await;
        let page = store
            .list_notes(
                lab,
                user,
                NoteQuery {
                    limit: Some(limit),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        executions.push(prepared_executions(&reads).await - before);
        assert_eq!(page.notes.len(), limit as usize);
        assert_eq!(page.next_cursor.is_some(), limit == 1);
        for preview in page.notes {
            let note = &expected[&preview.id];
            assert_eq!(preview.title, note.title);
            assert_eq!(preview.targets, note.targets);
            assert_eq!(
                preview.body,
                note.body.chars().take(2000).collect::<String>()
            );
            assert_eq!(preview.body_truncated, note.body.chars().count() > 2000);
            assert_eq!(preview.updated_at, note.updated_at);
        }
    }
    assert_eq!(
        executions[0], executions[1],
        "query count must not grow with the number of notes"
    );
    let empty = store
        .list_notes(
            lab,
            user,
            NoteQuery {
                query: Some("unmatchedword".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(empty.notes.is_empty());
    assert!(empty.next_cursor.is_none());
    reads.close().await;
    sqlx::query!("DELETE FROM labs WHERE id = $1", lab)
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
}
