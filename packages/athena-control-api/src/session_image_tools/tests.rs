use super::*;

#[tokio::test]
async fn stale_image_build_recovery_never_replays_external_work() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect to ATHENA_TEST_DATABASE_URL");
    let user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    crate::test_support::seed_user_with_personal_team(
        &pool,
        user_id,
        format!("image-recovery-{user_id}@test.local"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug, created_at) \
         VALUES ($1, 'image recovery', $2, now())",
        team_id,
        format!("image-recovery-{team_id}")
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch, created_at) \
         VALUES ($1, $2, $3, 'image recovery', $4, 'main', now())",
        lab_id,
        user_id,
        team_id,
        format!("image-recovery-{lab_id}")
    )
    .execute(&pool)
    .await
    .unwrap();
    let stale_id = Uuid::new_v4();
    let live_id = Uuid::new_v4();
    for (build_id, started_at) in [
        (stale_id, Utc::now() - chrono::Duration::hours(2)),
        (live_id, Utc::now()),
    ] {
        sqlx::query!(
            "INSERT INTO image_builds \
                 (id, lab_id, repo_url, commit_sha, image_spec_hash, fingerprint_mode, \
                  image_fingerprint, platform, image_spec, image_uri, status, created_by, \
                  created_at, started_at) \
             VALUES ($1, $2, 'example/repo', $3, $4, 'commit', $5, 'linux/amd64', \
                     '{}'::jsonb, 'registry/image:test', 'running', $6, $7, $7)",
            build_id,
            lab_id,
            "a".repeat(40),
            "b".repeat(64),
            "c".repeat(64),
            user_id,
            started_at
        )
        .execute(&pool)
        .await
        .unwrap();
    }
    let recovered = reconcile_stale_image_builds(&pool, Utc::now() - chrono::Duration::minutes(30))
        .await
        .unwrap();
    assert_eq!(recovered, 1);
    let rows: Vec<(Uuid, String, Option<String>)> = athena_core_control_service::query_as_checked!(
        "SELECT id, status, error_message FROM image_builds \
         WHERE id = ANY($1) ORDER BY id",
        &[stale_id, live_id]
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let stale = rows.iter().find(|row| row.0 == stale_id).unwrap();
    let live = rows.iter().find(|row| row.0 == live_id).unwrap();
    assert_eq!(stale.1, "unknown");
    assert!(stale
        .2
        .as_deref()
        .is_some_and(|message| message.contains("outcome is unknown")));
    assert_eq!(live.1, "running");
    assert!(live.2.is_none());
}
