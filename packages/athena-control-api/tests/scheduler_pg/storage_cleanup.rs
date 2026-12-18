use super::*;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};

#[tokio::test]
async fn blob_cleanup_drains_multiple_pages_with_bounded_concurrency_and_retries() {
    let _guard = test_lock().lock().await;
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect(&url)
        .await
        .unwrap();
    let (_, lab_id, _) = seed_compute_owner(&pool, "cleanup-backlog").await;
    let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", lab_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    seed_team_storage_usage(&pool, team_id).await;
    // More than three candidate pages. The first object fails; later pages must still drain.
    for index in 0..101 {
        let hash = format!("{index:064x}");
        sqlx::query!(
            "INSERT INTO managed_artifact_blobs (id, lab_id, content_hash, size_bytes, ref_count, gc_pending_at)
             VALUES (gen_random_uuid(), $1, $2, 10, 0, now())", lab_id, hash,
        ).execute(&pool).await.unwrap();
    }
    sqlx::query!(
        "UPDATE team_storage_usage SET managed_blob_bytes = 1010 WHERE team_id = $1",
        team_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let fail = Arc::new(AtomicBool::new(true));
    let first_key = format!("{0:064x}", 0);
    let server_fail = fail.clone();
    let server_calls = calls.clone();
    let server_peak = peak.clone();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(move |uri: axum::http::Uri| {
                let (active, peak, calls, fail, first_key) = (
                    active.clone(),
                    server_peak.clone(),
                    server_calls.clone(),
                    server_fail.clone(),
                    first_key.clone(),
                );
                async move {
                    let count = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(count, Ordering::SeqCst);
                    calls.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    if uri.path().ends_with(&first_key) && fail.load(Ordering::SeqCst) {
                        StatusCode::SERVICE_UNAVAILABLE
                    } else {
                        StatusCode::NO_CONTENT
                    }
                }
            }),
        )
        .await
        .unwrap();
    });
    let store = PgCoreControlStore::new(pool.clone());
    let data = storage_test_data_plane(origin);
    // Two concurrent drains share the bound; durable claims also prevent duplicate deletes.
    let (a, b) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(
            athena_control_api::storage_cleanup::sweep_managed_blob_gc(&store, &data),
            athena_control_api::storage_cleanup::sweep_managed_blob_gc(&store, &data),
        )
    })
    .await
    .expect("multiple pages must drain without periodic sleeps");
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.0 + b.0, 100);
    assert_eq!(a.1 + b.1, 1000);
    assert_eq!(calls.load(Ordering::SeqCst), 101);
    assert!((2..=4).contains(&peak.load(Ordering::SeqCst)));
    let usage = sqlx::query_scalar!(
        "SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = $1",
        team_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(usage, 10, "failed deletion retains accounted bytes");
    let replay = athena_control_api::storage_cleanup::sweep_managed_blob_gc(&store, &data)
        .await
        .unwrap();
    assert_eq!(replay, (0, 0));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        101,
        "unexpired failed claim is not retried immediately"
    );
    fail.store(false, Ordering::SeqCst);
    sqlx::query!("UPDATE managed_artifact_blobs SET gc_claim_expires_at = now() - interval '1 second' WHERE lab_id = $1", lab_id)
        .execute(&pool).await.unwrap();
    assert_eq!(
        athena_control_api::storage_cleanup::sweep_managed_blob_gc(&store, &data)
            .await
            .unwrap(),
        (1, 10)
    );
    assert_eq!(
        athena_control_api::storage_cleanup::sweep_managed_blob_gc(&store, &data)
            .await
            .unwrap(),
        (0, 0)
    );
    let usage = sqlx::query_scalar!(
        "SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = $1",
        team_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(usage, 0);
    server.abort();
}
