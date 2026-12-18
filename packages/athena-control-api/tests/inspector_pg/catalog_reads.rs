use super::*;
use axum::{body::Body, http::Request, Router};
use serde_json::{json, Value};
use std::cmp::Ordering;
use tower::ServiceExt;

#[derive(Clone)]
struct Expected {
    id: Uuid,
    name: &'static str,
    size: Option<i64>,
    day: i32,
    node: &'static str,
    reuse: Option<&'static str>,
}

async fn search(router: &Router, token: &str, body: Value) -> Value {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/artifacts/search")
                .header("Content-Type", "application/json")
                .header("Authorization", format!("Bearer {token}"))
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(status, axum::http::StatusCode::OK, "{bytes:?}");
    serde_json::from_slice(&bytes).unwrap()
}

async fn usage(pool: &PgPool, seed: &Seed, run: Uuid, origin: &str, deleted: bool) {
    sqlx::query!(
        r#"
        WITH output AS (
            INSERT INTO execution_outputs (
                id, owner_kind, lab_id, run_id, node_id, output_name, resolution_origin,
                output_generation_id, value, tags, output_metadata, deleted_at
            ) VALUES ($1, 'run', $2, $3, '__workflow__', $4, $5, $6, $7, '[]', '{}',
                      CASE WHEN $8 THEN now() END)
            RETURNING id
        )
        INSERT INTO execution_output_references (execution_output_id, path, artifact_id)
        SELECT id, '/first', $9::uuid FROM output
        UNION ALL SELECT id, '/second', $9::uuid FROM output
        "#,
        Uuid::new_v4(),
        seed.lab_id,
        run,
        Uuid::new_v4().to_string(),
        origin,
        Uuid::new_v4(),
        json!({"type": "artifact_ref", "artifact_id": seed.artifact_id}),
        deleted,
        seed.artifact_id,
    )
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn catalog_page_and_total_share_a_snapshot_during_insert_and_delete() {
    use tokio::time::{sleep, timeout, Duration};

    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let auth = athena_control_api::auth::AuthConfig::default();
    let (token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.user_id)
            .await
            .unwrap();
    let application_name = format!("catalog-snapshot-{}", Uuid::new_v4());
    let reads = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            sqlx::postgres::PgConnectOptions::from_str(
                &std::env::var("ATHENA_TEST_DATABASE_URL").unwrap(),
            )
            .unwrap()
            .application_name(&application_name)
            .options([("plan_cache_mode", "force_generic_plan")]),
        )
        .await
        .unwrap();
    let router = athena_control_api::artifacts_read::routes(
        PgCoreControlStore::new(reads.clone()),
        auth,
        None,
    );
    let body = json!({"lab_id": seed.lab_id, "run_ids": [seed.run_a], "limit": 100});
    let inserted_id = Uuid::new_v4();
    for insert in [true, false] {
        // Warm the prepared page before blocking its execution. The reader takes
        // its snapshot while the writer holds the lock, then finishes after commit.
        let before = search(&router, &token, body.clone()).await;
        let mut writer = pool.begin().await.unwrap();
        sqlx::query!("LOCK TABLE artifacts IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *writer)
            .await
            .unwrap();
        let (reader_router, reader_token, reader_body) =
            (router.clone(), token.clone(), body.clone());
        let reader =
            tokio::spawn(async move { search(&reader_router, &reader_token, reader_body).await });
        let blocked = timeout(Duration::from_secs(10), async {
            loop {
                let waiting = sqlx::query_scalar!(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                     WHERE application_name = $1 AND state = 'active' AND wait_event_type = 'Lock' \
                       AND query LIKE '%WITH visible AS%' AND backend_xmin IS NOT NULL) AS \"waiting!\"",
                    &application_name,
                ).fetch_one(&pool).await.unwrap();
                if waiting { break; }
                sleep(Duration::from_millis(10)).await;
            }
        }).await;
        if blocked.is_err() {
            writer.rollback().await.unwrap();
            reader.abort();
            panic!("catalog page did not block with an active snapshot");
        }
        if insert {
            sqlx::query!(
                "INSERT INTO artifacts (id, lab_id, run_id, name, source_kind, tags, metadata) \
                 VALUES ($1, $2, $3, 'concurrent upload', 'managed', ARRAY[]::varchar[], '{}')",
                inserted_id,
                seed.lab_id,
                seed.run_a,
            )
            .execute(&mut *writer)
            .await
            .unwrap();
        } else {
            sqlx::query!("DELETE FROM artifacts WHERE id = $1", inserted_id)
                .execute(&mut *writer)
                .await
                .unwrap();
        }
        writer.commit().await.unwrap();
        let during = timeout(Duration::from_secs(10), reader)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(during["artifacts"], before["artifacts"]);
        assert_eq!(during["total"], before["total"]);
        assert_eq!(during["has_more"], before["has_more"]);
        let after = search(&router, &token, body.clone()).await;
        assert_eq!(after["total"], if insert { 2 } else { 1 });
        assert_eq!(
            after["artifacts"].as_array().unwrap().len(),
            if insert { 2 } else { 1 }
        );
    }
    reads.close().await;
}

#[tokio::test]
async fn catalog_generic_plans_preserve_scope_reuse_sorts_filters_and_pages() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let foreign = super::super::seed(&pool).await;
    sqlx::query!(
        "UPDATE artifacts SET name = 'beta', size_bytes = 10, node_id = 'metrics', \
         producer_attempt_id = $1, created_at = '2026-01-02T00:00:00Z' WHERE id = $2",
        seed.metric_attempt_id,
        seed.artifact_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let original = Expected {
        id: seed.artifact_id,
        name: "beta",
        size: Some(10),
        day: 2,
        node: "metrics",
        reuse: None,
    };
    let mut produced = vec![original.clone()];
    for (name, size, day, run) in [
        ("alpha", None, 3, seed.run_a),
        ("beta", Some(10), 2, seed.run_a),
        ("gamma", Some(20), 1, seed.run_b),
    ] {
        let id = Uuid::new_v4();
        sqlx::query!(
            "INSERT INTO artifacts (id, lab_id, run_id, node_id, name, size_bytes, \
             mime_type, tags, metadata, source_kind, created_at) \
             VALUES ($1, $2, $3, 'metrics', $4, $5, 'application/json', \
             ARRAY['summary']::varchar[], '{}', 'managed', \
             '2026-01-01T00:00:00Z'::timestamptz + ($6::int - 1) * interval '1 day')",
            id,
            seed.lab_id,
            run,
            name,
            size,
            day,
        )
        .execute(&pool)
        .await
        .unwrap();
        produced.push(Expected {
            id,
            name,
            size,
            day,
            node: "metrics",
            reuse: None,
        });
    }
    usage(&pool, &seed, seed.run_a, "executed", false).await;
    usage(&pool, &seed, seed.run_b, "cached", false).await;
    usage(&pool, &seed, seed.run_b, "cached", false).await;
    usage(&pool, &seed, seed.run_b, "seeded", false).await;
    usage(&pool, &seed, seed.run_b, "executed", true).await;
    let reused = |kind| Expected {
        node: RUN_OUTPUT_NODE_ID,
        reuse: kind,
        ..original.clone()
    };
    let mut run_a = produced[..3].to_vec();
    run_a.push(reused(None));
    let run_b = vec![
        produced[3].clone(),
        reused(Some("cached")),
        reused(Some("seeded")),
    ];
    let both = [run_a.clone(), run_b.clone()].concat();

    let auth = athena_control_api::auth::AuthConfig::default();
    let (token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.user_id)
            .await
            .unwrap();
    let reads = generic_pool().await;
    let router = athena_control_api::artifacts_read::routes(
        PgCoreControlStore::new(reads.clone()),
        auth,
        None,
    );
    for (runs, expected) in [
        (vec![], produced),
        (vec![seed.run_a], run_a.clone()),
        (vec![seed.run_b], run_b),
        (vec![seed.run_a, seed.run_b], both.clone()),
        (vec![seed.run_a, foreign.run_a], run_a),
        (vec![foreign.run_a], vec![]),
    ] {
        for sort in ["created_at", "size_bytes", "name"] {
            for direction in ["asc", "desc"] {
                let mut ordered = expected.clone();
                ordered.sort_by(|a, b| {
                    let primary = match sort {
                        "created_at" => a.day.cmp(&b.day),
                        "name" => a.name.cmp(b.name),
                        _ => match (a.size, b.size) {
                            (None, Some(_)) => return Ordering::Greater,
                            (Some(_), None) => return Ordering::Less,
                            (a, b) => a.cmp(&b),
                        },
                    };
                    let primary = if direction == "desc" {
                        primary.reverse()
                    } else {
                        primary
                    };
                    primary
                        .then_with(|| a.id.cmp(&b.id))
                        .then_with(|| a.node.cmp(b.node))
                        .then_with(|| match (a.reuse, b.reuse) {
                            (None, Some(_)) => Ordering::Greater,
                            (Some(_), None) => Ordering::Less,
                            (a, b) => a.cmp(&b),
                        })
                });
                for offset in [0, 2, ordered.len(), 1000] {
                    let page = search(
                        &router,
                        &token,
                        json!({
                            "lab_id": seed.lab_id, "run_ids": runs,
                            "sort_by": sort, "sort_order": direction, "limit": 2, "offset": offset,
                        }),
                    )
                    .await;
                    assert_eq!(page["total"], ordered.len());
                    assert_eq!(page["has_more"], offset + 2 < ordered.len());
                    let actual = page["artifacts"].as_array().unwrap();
                    let wanted = ordered.iter().skip(offset).take(2).collect::<Vec<_>>();
                    assert_eq!(actual.len(), wanted.len());
                    for (actual, expected) in actual.iter().zip(wanted) {
                        assert_eq!(actual["id"], expected.id.to_string());
                        assert_eq!(actual["output_node_id"], expected.node);
                        assert_eq!(actual["reuse"]["kind"], json!(expected.reuse));
                        if expected.id == seed.artifact_id {
                            assert_eq!(actual["run_id"], seed.run_a.to_string());
                            assert_eq!(
                                actual["producer_attempt"]["id"],
                                seed.metric_attempt_id.to_string()
                            );
                        }
                    }
                }
            }
        }
    }
    for (filters, count) in [
        (json!({"node_id": "metrics"}), 4),
        (json!({"node_id": RUN_OUTPUT_NODE_ID}), 3),
        (json!({"mime_type": "application/json"}), 3),
        (json!({"tags": ["summary", "absent"]}), 3),
        (json!({"content_hash": "a".repeat(64)}), 4),
        (json!({"name_pattern": "BeTa"}), 5),
        (
            json!({"node_id": RUN_OUTPUT_NODE_ID, "tags": ["checkpoint"], "name_pattern": "beta", "mime_type": "application/octet-stream", "content_hash": "a".repeat(64)}),
            3,
        ),
        (json!({"tags": ["absent"]}), 0),
        (json!({"node_id": "absent"}), 0),
    ] {
        let mut body = json!({"lab_id": seed.lab_id, "run_ids": [seed.run_a, seed.run_b]});
        body.as_object_mut()
            .unwrap()
            .extend(filters.as_object().unwrap().clone());
        let page = search(&router, &token, body).await;
        assert_eq!(page["total"], count, "filter {filters}");
        assert_eq!(page["artifacts"].as_array().unwrap().len(), count);
        assert_eq!(page["has_more"], false);
    }
    assert_generic_reuse(&reads, "FROM page visible").await;
    assert_generic_reuse(&reads, "SELECT count(*) AS \"count!\" FROM visible").await;
    reads.close().await;
}
