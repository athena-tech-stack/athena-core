use super::*;
use athena_core_control_service::store::compute_pools::{create_compute_pool, CreateComputePool};
use serde_json::json;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn mcp_compute_settings_preserve_private_selection_versions_and_authority() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let store = PgCoreControlStore::new(pool.clone());
    let compute_pool = create_compute_pool(
        &pool,
        store.authorization(),
        CreateComputePool {
            lab_id: seed.lab_id,
            user_id: seed.owner_user_id,
            scope: "personal".into(),
            name: "authoring".into(),
            metadata: json!({}),
        },
    )
    .await
    .unwrap();
    let peer_compute_pool_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'personal', $3, 'peer authoring', '{}'::jsonb)",
        peer_compute_pool_id,
        seed.lab_id,
        seed.peer_user_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let app = crate::tool_application::execution::test_application(pool.clone(), 4).unwrap();
    let call = |user, name: &str, input| {
        app.execute_external(user, name.to_owned(), input, CancellationToken::new())
    };
    let created = call(
        seed.owner_user_id,
        "athena_session",
        json!({
            "action":"create", "lab_id":seed.lab_id, "repos":[],
            "title":"Compute settings", "idempotency_key":Uuid::new_v4().to_string(),
        }),
    )
    .await
    .unwrap();
    let session_id: Uuid = serde_json::from_value(created["id"].clone()).unwrap();
    assert_eq!(created["authoring_pool_version"], 1);
    let changed = call(
        seed.owner_user_id,
        "athena_session",
        json!({
            "action":"set_authoring_pool", "session_id":session_id,
            "authoring_compute_pool_id":compute_pool.id, "expected_version":1,
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        changed["authoring_compute_pool_id"],
        compute_pool.id.to_string()
    );
    assert_eq!(changed["authoring_pool_version"], 2);
    assert!(call(
        seed.owner_user_id,
        "athena_session",
        json!({
            "action":"set_authoring_pool", "session_id":session_id,
            "authoring_compute_pool_id":null, "expected_version":0,
        })
    )
    .await
    .is_err());
    let unchanged = call(
        seed.owner_user_id,
        "athena_session",
        json!({
            "action":"set_authoring_pool", "session_id":session_id,
            "authoring_compute_pool_id":compute_pool.id, "expected_version":2,
        }),
    )
    .await
    .unwrap();
    assert_eq!(unchanged["authoring_pool_version"], 2);
    let collection = call(
        seed.owner_user_id,
        "athena_session",
        json!({"action":"list", "lab_id":seed.lab_id}),
    )
    .await
    .unwrap();
    // The original fixture session is unlisted; settings do not promote it.
    assert_eq!(collection["sessions"].as_array().unwrap().len(), 1);
    let entry = collection["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["id"] == session_id.to_string())
        .unwrap();
    assert_eq!(
        entry["authoring_compute_pool_id"],
        compute_pool.id.to_string()
    );
    assert_eq!(entry["authoring_pool_version"], 2);
    let peer = call(
        seed.peer_user_id,
        "athena_session",
        json!({"action":"get", "session_id":session_id}),
    )
    .await
    .unwrap();
    assert!(peer["authoring_compute_pool_id"].is_null());
    assert_eq!(peer["authoring_pool_version"], 0);
    assert!(call(
        seed.peer_user_id,
        "athena_session",
        json!({
            "action":"set_authoring_pool", "session_id":session_id,
            "authoring_compute_pool_id":compute_pool.id, "expected_version":0,
        })
    )
    .await
    .is_err());
    let peer_changed = call(
        seed.peer_user_id,
        "athena_session",
        json!({
            "action":"set_authoring_pool", "session_id":session_id,
            "authoring_compute_pool_id":peer_compute_pool_id, "expected_version":0,
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        peer_changed["authoring_compute_pool_id"],
        peer_compute_pool_id.to_string()
    );
    assert_eq!(peer_changed["authoring_pool_version"], 1);
    let daemons = call(
        seed.owner_user_id,
        "athena_compute",
        json!({"action":"daemons", "session_id":session_id}),
    )
    .await
    .unwrap();
    assert_eq!(
        daemons["authoring_compute_pool_id"],
        compute_pool.id.to_string()
    );
    assert_eq!(daemons["authoring_pool_version"], 2);
    assert_eq!(daemons["kind"], "array");
    assert_eq!(daemons["data"], json!([]));
    assert_eq!(daemons["total"], 0);
    let identity = call(
        seed.owner_user_id,
        "athena_compute_identity",
        json!({
            "action":"create", "lab_id":seed.lab_id, "compute_pool_id":compute_pool.id,
            "name":"headless", "daemon_enabled":true,
        }),
    )
    .await
    .unwrap();
    let id = identity["id"].clone();
    assert!(identity["token"]
        .as_str()
        .unwrap()
        .starts_with("athena_ct_"));
    let rotated = call(
        seed.owner_user_id,
        "athena_compute_identity",
        json!({
            "action":"rotate_token", "lab_id":seed.lab_id, "compute_identity_id":id,
        }),
    )
    .await
    .unwrap();
    assert_ne!(rotated["token"], identity["token"]);
    assert!(call(
        seed.peer_user_id,
        "athena_compute_identity",
        json!({
            "action":"revoke", "lab_id":seed.lab_id, "compute_identity_id":id,
        })
    )
    .await
    .is_err());
    let listed = call(
        seed.owner_user_id,
        "athena_compute_identity",
        json!({"action":"list", "lab_id":seed.lab_id}),
    )
    .await
    .unwrap();
    assert!(listed["identities"][0].get("token").is_none());
    let revoked = call(
        seed.owner_user_id,
        "athena_compute_identity",
        json!({
            "action":"revoke", "lab_id":seed.lab_id, "compute_identity_id":id,
        }),
    )
    .await
    .unwrap();
    assert_eq!(revoked["status"], "revoked");
    let summary = call(
        seed.owner_user_id,
        "athena_compute",
        json!({"action":"summary", "lab_id":seed.lab_id}),
    )
    .await
    .unwrap();
    assert_eq!(summary["view"], "summary");
    assert!(summary.get("session_id").is_none());
    pool.close().await;
}

#[tokio::test]
async fn mcp_compute_identity_ownership_uses_the_shared_command_policy() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let store = PgCoreControlStore::new(pool.clone());
    let compute_pool = create_compute_pool(
        &pool,
        store.authorization(),
        CreateComputePool {
            lab_id: seed.lab_id,
            user_id: seed.owner_user_id,
            scope: "lab".into(),
            name: "shared-identity-pool".into(),
            metadata: json!({}),
        },
    )
    .await
    .unwrap();
    let app = crate::tool_application::execution::test_application(pool.clone(), 4).unwrap();
    let call = |user, input| {
        app.execute_external(
            user,
            "athena_compute_identity".into(),
            input,
            CancellationToken::new(),
        )
    };
    assert!(
        call(
            seed.owner_user_id,
            json!({
                "action":"create", "lab_id":seed.lab_id, "compute_pool_id":compute_pool.id,
                "owner_user_id":seed.peer_user_id, "daemon_enabled":true,
            })
        )
        .await
        .is_err(),
        "tool schema rejects caller-supplied ownership"
    );
    let created = call(
        seed.owner_user_id,
        json!({
            "action":"create", "lab_id":seed.lab_id, "compute_pool_id":compute_pool.id,
            "daemon_enabled":true,
        }),
    )
    .await
    .unwrap();
    assert_eq!(created["owner_user_id"], json!(seed.owner_user_id));
    assert_eq!(created["permissions"]["can_rotate_token"], true);
    let listed = call(
        seed.peer_user_id,
        json!({"action":"list", "lab_id":seed.lab_id}),
    )
    .await
    .unwrap();
    assert_eq!(listed["total"], 0);
    assert_eq!(listed["identities"], json!([]));
    let rotate =
        json!({"action":"rotate_token", "lab_id":seed.lab_id, "compute_identity_id":created["id"]});
    assert!(call(seed.peer_user_id, rotate.clone()).await.is_err());
    let rotated = call(seed.owner_user_id, rotate).await.unwrap();
    assert_ne!(rotated["token"], created["token"]);
    let revoke =
        json!({"action":"revoke", "lab_id":seed.lab_id, "compute_identity_id":created["id"]});
    assert!(call(seed.peer_user_id, revoke.clone()).await.is_err());
    let revoked = call(seed.owner_user_id, revoke).await.unwrap();
    assert_eq!(revoked["status"], "revoked");
    assert_eq!(
        revoked["permissions"],
        json!({"can_rotate_token":false, "can_revoke":false})
    );
}
