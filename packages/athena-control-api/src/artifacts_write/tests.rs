use super::*;
use athena_core_control_service::store::{
    artifacts_write as publication, storage_usage::StorageAdmissionPolicy,
};
use axum::{body::Body, http::Request};
use sqlx::PgPool;
use tower::ServiceExt;

#[path = "../../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod fixtures;

async fn fixture() -> Option<(PgCoreControlStore, Uuid, Uuid, Uuid)> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return None;
    };
    let pool = PgPool::connect(&url).await.expect("artifact test database");
    let user = Uuid::new_v4();
    fixtures::seed_user_with_personal_team(&pool, user, format!("artifact-{user}@test.local"))
        .await;
    let peer = Uuid::new_v4();
    fixtures::seed_user_with_personal_team(&pool, peer, format!("artifact-{peer}@test.local"))
        .await;
    let team_id = sqlx::query_scalar!("SELECT personal_team_id FROM users WHERE id = $1", user)
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) \
         VALUES ($1, $2, 0) ON CONFLICT (team_id) DO NOTHING",
        Uuid::new_v4(),
        team_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let lab = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         SELECT $1, id, personal_team_id, 'artifact replay', $2, 'main' FROM users WHERE id = $3",
        lab,
        lab.to_string(),
        user,
    )
    .execute(&pool)
    .await
    .unwrap();
    for member in [user, peer] {
        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
            Uuid::new_v4(),
            lab,
            member
        )
        .execute(&pool)
        .await
        .unwrap();
    }
    Some((PgCoreControlStore::new(pool), lab, user, peer))
}

fn signing_state(endpoint: &str, bucket: &str) -> DataPlaneState {
    DataPlaneState::from_pairs(
        [
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3"),
            ("MANAGED_ARTIFACT_STORE_S3_BUCKET", bucket),
            ("MANAGED_ARTIFACT_STORE_S3_ENDPOINT_URL", endpoint),
            ("MANAGED_ARTIFACT_STORE_S3_PUBLIC_ENDPOINT_URL", endpoint),
            ("MANAGED_ARTIFACT_STORE_S3_RUNNER_ENDPOINT_URL", endpoint),
            ("MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID", "test-access"),
            ("MANAGED_ARTIFACT_STORE_S3_SECRET_ACCESS_KEY", "test-secret"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect(),
    )
}

async fn ready_upload(store: &PgCoreControlStore, lab: Uuid, user: Uuid) -> Uuid {
    let id = Uuid::new_v4();
    let owner = ArtifactUploadOwner::User(user);
    let hash = format!("{:x}", sha2::Sha256::digest(id.as_bytes()));
    let upload = publication::reserve_upload_session(
        store.pool(),
        Some(store.authorization()),
        &UploadSessionCreate {
            upload_id: id,
            lab_id: lab,
            owner,
            content_hash: hash,
            size_bytes: 1,
            mime_type: None,
        },
        StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(upload.status, "pending");
    let claim =
        publication::claim_upload_promotion(store.pool(), Some(store.authorization()), id, owner)
            .await
            .unwrap();
    publication::complete_upload_promotion(
        store.pool(),
        Some(store.authorization()),
        id,
        owner,
        claim.claim_id.unwrap(),
    )
    .await
    .unwrap();
    id
}

async fn send(
    router: Router,
    token: &str,
    method: &str,
    path: &str,
    body: Value,
) -> (StatusCode, Value) {
    let response = router
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("Authorization", format!("Bearer {token}"))
                .header("Content-Type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let body = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, body)
}

use sha2::Digest;

#[tokio::test]
async fn browser_finalization_and_replay_share_owner_and_provenance_checks() {
    let Some((store, lab, user, peer)) = fixture().await else {
        return;
    };
    let auth = AuthConfig::default();
    let (token, _) = crate::auth_routes::issue_browser_session(store.pool(), &auth, user)
        .await
        .unwrap();
    let (peer_token, _) = crate::auth_routes::issue_browser_session(store.pool(), &auth, peer)
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().fallback(|| async { "x" }))
            .await
            .unwrap();
    });
    let router = routes(
        store.clone(),
        auth,
        crate::edition::core_edition(),
        signing_state(&endpoint, "artifacts"),
        endpoint,
    );
    let upload = ready_upload(&store, lab, user).await;
    let body = json!({ "upload_id": upload, "lab_id": lab, "name": "result", "node_id": "source" });
    let ((status, first), (second_status, second)) = tokio::join!(
        send(
            router.clone(),
            &token,
            "POST",
            "/api/artifacts",
            body.clone()
        ),
        send(
            router.clone(),
            &token,
            "POST",
            "/api/artifacts",
            body.clone()
        ),
    );
    assert_eq!(status, StatusCode::CREATED, "{first}");
    assert_eq!(second_status, StatusCode::CREATED, "{second}");
    assert_eq!(first["id"], second["id"]);
    // Replaying a committed registration must not need another storage read.
    server.abort();
    let (status, replay) = send(
        router.clone(),
        &token,
        "POST",
        "/api/artifacts",
        body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{replay}");
    assert_eq!(first["id"], replay["id"]);
    let (status, _) = send(
        router.clone(),
        &peer_token,
        "POST",
        "/api/artifacts",
        body.clone(),
    )
    .await;
    assert!(
        !status.is_success(),
        "another lab editor must not consume the owner's upload"
    );
    let mut changed = body.clone();
    changed["node_id"] = json!("other");
    assert_eq!(
        send(router.clone(), &token, "POST", "/api/artifacts", changed)
            .await
            .0,
        StatusCode::CONFLICT
    );

    let experiment = Uuid::new_v4();
    let run = Uuid::new_v4();
    sqlx::query!("INSERT INTO experiments (id, lab_id, name, status, plan, created_by) VALUES ($1, $2, 'replay', 'active', '{}'::jsonb, $3)", experiment, lab, user).execute(store.pool()).await.unwrap();
    sqlx::query!("INSERT INTO runs (id, lab_id, experiment_id, principal_user_id, launch_source, run_number, workflow_key, status) VALUES ($1, $2, $3, $4, '{\"kind\":\"published_ref\"}'::jsonb, 1, 'workflow', 'created')", run, lab, experiment, user).execute(store.pool()).await.unwrap();
    let mut changed = body.clone();
    changed["run_id"] = json!(run);
    assert_eq!(
        send(router.clone(), &token, "POST", "/api/artifacts", changed)
            .await
            .0,
        StatusCode::CONFLICT
    );
    // Parent declarations are no longer part of the registration contract.
    let mut replay = body;
    replay["input_artifact_ids"] = json!([Uuid::new_v4().to_string()]);
    let (status, _) = send(router, &token, "POST", "/api/artifacts", replay).await;
    assert!(status.is_client_error());
}

#[tokio::test]
async fn artifact_access_uses_explicit_storage_and_preserves_native_errors_at_adapters() {
    use crate::data_plane::{
        artifact_data_descriptor, artifact_direct_access_url, artifact_transport_routes,
        ArtifactTransferAudience,
    };
    let Some((store, lab, user, _)) = fixture().await else {
        return;
    };
    let id = Uuid::new_v4();
    sqlx::query!("INSERT INTO artifacts (id, lab_id, name, tags, metadata, source_kind, content_hash, size_bytes) VALUES ($1, $2, 'result', ARRAY[]::varchar[], '{}'::jsonb, 'managed', $3, 1)", id, lab, "a".repeat(64)).execute(store.pool()).await.unwrap();
    let a = signing_state("https://storage-a.example", "bucket-a");
    let b = signing_state("https://storage-b.example", "bucket-b");
    let auth = AuthConfig::default();
    let (token, _) = crate::auth_routes::issue_browser_session(store.pool(), &auth, user)
        .await
        .unwrap();
    for (state, expected_host, expected_bucket) in [
        (a, "storage-a.example", "bucket-a"),
        (b, "storage-b.example", "bucket-b"),
    ] {
        let direct = artifact_direct_access_url(
            store.clone(),
            state.clone(),
            id,
            300,
            ArtifactTransferAudience::Public,
        )
        .await
        .unwrap();
        let parsed = url::Url::parse(&direct).unwrap();
        assert_eq!(parsed.host_str(), Some(expected_host));
        assert!(parsed.path().contains(expected_bucket));
        let router = artifact_transport_routes(store.clone(), state, auth.clone());
        let (status, descriptor) = send(
            router,
            &token,
            "GET",
            &format!("/api/artifacts/{id}/data"),
            Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            url::Url::parse(descriptor["access_url"].as_str().unwrap())
                .unwrap()
                .host_str(),
            Some(expected_host)
        );
        assert_eq!(descriptor["content_hash"], "a".repeat(64));
    }
    sqlx::query!("UPDATE artifacts SET source_kind = 'external_file', external_uri = 'file:///data/result' WHERE id = $1", id).execute(store.pool()).await.unwrap();
    let state = DataPlaneState::default();
    let native = artifact_data_descriptor(store.clone(), state.clone(), id, 300)
        .await
        .err()
        .unwrap();
    assert_eq!(native.failure.code, "artifact_reference_only");
    assert_eq!(native.failure.certainty, FailureCertainty::Known);
    assert!(native.failure.message.contains("filesystem"));
    let worker = artifact_direct_access_url(
        store.clone(),
        state.clone(),
        id,
        300,
        ArtifactTransferAudience::Public,
    )
    .await
    .unwrap_err();
    assert_eq!(worker.failure.code, "artifact_reference_only");
    assert!(worker.failure.message.contains("action execution"));
    let grpc = crate::run_api::grpc_support::application_status(worker.clone());
    assert_eq!(grpc.message(), worker.failure.message);
    let details =
        <athena_proto::google::rpc::Status as prost::Message>::decode(grpc.details()).unwrap();
    let wire_failure = <athena_proto::common::v1::Failure as prost::Message>::decode(
        details.details[0].value.as_slice(),
    )
    .unwrap();
    assert_eq!(
        crate::application_error::decode_protocol_failure(wire_failure).unwrap(),
        worker.failure
    );
    let (status, response) = send(
        artifact_transport_routes(store, state, auth),
        &token,
        "GET",
        &format!("/api/artifacts/{id}/data"),
        Value::Null,
    )
    .await;
    assert_eq!(status, native.status());
    assert_eq!(
        response["failure"],
        serde_json::to_value(&native.failure).unwrap()
    );
}
