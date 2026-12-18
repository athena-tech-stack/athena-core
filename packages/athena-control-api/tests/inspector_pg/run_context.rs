use super::*;
use athena_control_api::inspector_proxy::build_inspector_session_key;
use axum::http::StatusCode;
use serde_json::json;

#[tokio::test]
async fn profile_read_returns_only_the_recorded_profile_and_rechecks_admission() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let attachment = seed_attachment(&pool, &seed).await;
    let auth = AuthConfig::default();
    let (token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.user_id)
            .await
            .unwrap();
    let store = PgCoreControlStore::new(pool.clone());
    let router = bootstrap_routes(store.clone(), auth, inspector_origin());
    let query = |ids: &[Uuid], run_id: Uuid| {
        json!({
            "session_key": build_inspector_session_key(attachment, "my_inspector", ids),
            "context": { "package_name": "my_inspector", "run_ids": ids },
            "query_name": "get_run_profile", "params": { "run_id": run_id },
        })
    };

    let (status, body) = post_inspector_query(
        &router,
        attachment,
        &token,
        query(&[seed.run_a], seed.run_a),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        json!({ "profile": store.get_run_inspection_profile(seed.run_a).await.unwrap() })
    );
    assert_eq!(
        body,
        json!({ "profile": { "inputs": { "learning_rate": 0.1 } } })
    );
    let (status, body) = post_inspector_query(
        &router,
        attachment,
        &token,
        query(&[seed.run_b], seed.run_b),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({ "profile": null }));

    // Access to another Run in the same Lab does not widen this inspector's scope.
    assert_eq!(
        post_inspector_query(
            &router,
            attachment,
            &token,
            query(&[seed.run_a], seed.run_b)
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    let mut wrong_key = query(&[seed.run_a], seed.run_a);
    wrong_key["context"]["run_ids"] = json!([seed.run_b]);
    assert_eq!(
        post_inspector_query(&router, attachment, &token, wrong_key)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        post_inspector_query(&router, attachment, "", query(&[seed.run_a], seed.run_a))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    let mut malformed = query(&[seed.run_a], seed.run_a);
    malformed["params"]["run_ids"] = json!([seed.run_a]);
    assert_eq!(
        post_inspector_query(&router, attachment, &token, malformed)
            .await
            .0,
        StatusCode::UNPROCESSABLE_ENTITY
    );

    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        post_inspector_query(
            &router,
            attachment,
            &token,
            query(&[seed.run_a], seed.run_a)
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
}
