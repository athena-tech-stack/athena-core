use super::*;
use athena_core_control::inspector_bundle::{
    self, CommitInspectorBundle, InspectorBundlePreparation, PrepareInspectorBundle,
};
use athena_core_control_service::store::inspector_bundles;
use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, Method, Request, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::any,
    Router,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tower::ServiceExt;

#[derive(Default)]
struct ObjectStore {
    bytes: BTreeMap<String, Vec<u8>>,
    reads: Vec<String>,
    read_barrier: Option<Arc<tokio::sync::Barrier>>,
    fail_reads: bool,
}

type Objects = Arc<Mutex<ObjectStore>>;

async fn object_request(
    State(objects): State<Objects>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let key = uri.path().to_owned();
    let (bytes, read_barrier) = {
        let mut objects = objects.lock().unwrap();
        if method == Method::PUT {
            assert!(
                headers.get("x-amz-copy-source").is_none(),
                "inspector uploads never copy objects"
            );
            assert_eq!(headers.get("if-none-match").unwrap(), "*");
            if objects.bytes.contains_key(&key) {
                return StatusCode::PRECONDITION_FAILED.into_response();
            }
            objects.bytes.insert(key, body.to_vec());
            return StatusCode::OK.into_response();
        }
        if method == Method::DELETE {
            objects.bytes.remove(&key);
            return StatusCode::NO_CONTENT.into_response();
        }
        assert_eq!(method, Method::GET);
        objects.reads.push(key.clone());
        if objects.fail_reads {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        let Some(bytes) = objects.bytes.get(&key) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        (bytes.clone(), objects.read_barrier.clone())
    };
    if let Some(range) = headers.get("range") {
        let (start, end) = range
            .to_str()
            .unwrap()
            .strip_prefix("bytes=")
            .unwrap()
            .split_once('-')
            .unwrap();
        let start: usize = start.parse().unwrap();
        let end: usize = end.parse().unwrap();
        return (
            StatusCode::PARTIAL_CONTENT,
            [(
                "content-range",
                format!("bytes {start}-{end}/{}", bytes.len()),
            )],
            bytes[start..=end].to_vec(),
        )
            .into_response();
    }
    if let Some(barrier) = read_barrier {
        barrier.wait().await;
    }
    // No Content-Length: validation must count actual bytes across chunk boundaries.
    let chunks = bytes
        .chunks(7)
        .map(Bytes::copy_from_slice)
        .collect::<Vec<_>>();
    Body::from_stream(futures_util::stream::iter(
        chunks.into_iter().map(Ok::<_, std::io::Error>),
    ))
    .into_response()
}

async fn object_store() -> (
    athena_control_api::data_plane::DataPlaneState,
    Objects,
    tokio::task::JoinHandle<()>,
) {
    let objects = Objects::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/*key", any(object_request))
        .with_state(objects.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let state = athena_control_api::data_plane::DataPlaneState::from_pairs(vec![
        ("CODE_BUNDLE_STORE_PROVIDER".into(), "s3".into()),
        ("CODE_BUNDLE_STORE_S3_BUCKET".into(), "inspectors".into()),
        ("CODE_BUNDLE_STORE_S3_ENDPOINT_URL".into(), endpoint.clone()),
        (
            "CODE_BUNDLE_STORE_S3_PUBLIC_ENDPOINT_URL".into(),
            endpoint.clone(),
        ),
        ("CODE_BUNDLE_STORE_S3_RUNNER_ENDPOINT_URL".into(), endpoint),
        (
            "CODE_BUNDLE_STORE_S3_ACCESS_KEY_ID".into(),
            "fixture".into(),
        ),
        (
            "CODE_BUNDLE_STORE_S3_SECRET_ACCESS_KEY".into(),
            "fixture".into(),
        ),
    ]);
    (state, objects, server)
}

async fn json_post(
    router: &Router,
    path: &str,
    token: &str,
    body: impl serde::Serialize,
) -> (StatusCode, serde_json::Value) {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| serde_json::json!({"body":String::from_utf8_lossy(&bytes)})),
    )
}

#[tokio::test]
async fn stored_bundle_upload_view_disconnect_and_cleanup() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let attachment = seed_attachment(&pool, &seed).await;
    let endpoint = sqlx::query!("SELECT endpoint.id, endpoint.compute_pool_id, binding.materialized_path FROM context_materialization_bindings binding JOIN compute_endpoints endpoint ON endpoint.id = binding.compute_endpoint_id WHERE binding.id = $1", seed.binding_id).fetch_one(&pool).await.unwrap();
    sqlx::query!(
        "UPDATE session_attachments SET preferred_compute_endpoint_id = $2 WHERE id = $1",
        attachment,
        endpoint.id
    )
    .execute(&pool)
    .await
    .unwrap();
    let auth = AuthConfig::default();
    let (endpoint_token, _, _) =
        athena_control_api::auth_routes::issue_compute_endpoint_runtime_tokens(
            &pool,
            &auth,
            &athena_control_api::auth_routes::ComputeEndpointIdentity {
                id: endpoint.id,
                lab_id: seed.lab_id,
                compute_pool_id: endpoint.compute_pool_id,
                compute_identity_id: None,
                kind: "daemon".into(),
                name: "inspector-test".into(),
            },
            1,
            athena_core_control::FailureCertainty::Known,
        )
        .await
        .unwrap();
    let (user_token, _) =
        athena_control_api::auth_routes::issue_browser_session(&pool, &auth, seed.user_id)
            .await
            .unwrap();
    let (data_plane, objects, object_task) = object_store().await;
    let control = PgCoreControlStore::new(pool.clone());
    let router = athena_control_api::inspector_bundles::routes(
        control.clone(),
        auth.clone(),
        athena_control_api::edition::core_edition(),
        data_plane.clone(),
    )
    .merge(bootstrap_routes(
        control.clone(),
        auth.clone(),
        inspector_origin(),
    ))
    .merge(athena_control_api::discovery::routes(
        control.clone(),
        athena_runtime_plane_service::state::RuntimePlaneState::default(),
        auth.clone(),
        athena_control_api::endpoint_transport::new_response_waiters(),
    ))
    .merge(athena_control_api::inspector_proxy::asset_routes(
        control.clone(),
        auth,
        data_plane.clone(),
    ));
    let html = b"<html>persisted inspector</html>";
    let script = b"window.inspector = true;";
    let bytes = inspector_bundle::encode([
        ("dist/app.js", script.as_slice()),
        ("dist/index.html", html.as_slice()),
    ])
    .unwrap();
    let revision = inspector_bundle::revision(&bytes);
    let request = PrepareInspectorBundle {
        binding_id: seed.binding_id,
        revision: revision.clone(),
        size_bytes: bytes.len() as u64,
    };
    let mut foreign_source = request.clone();
    foreign_source.binding_id = Uuid::new_v4();
    assert_eq!(
        json_post(
            &router,
            "/api/compute/inspector-bundles/uploads",
            &endpoint_token,
            &foreign_source
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        json_post(
            &router,
            "/api/compute/inspector-bundles/uploads",
            &user_token,
            &request
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED
    );
    let before = sqlx::query_scalar!("SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = (SELECT team_id FROM labs WHERE id = $1)", seed.lab_id).fetch_one(&pool).await.unwrap();
    let (status, preparation) = json_post(
        &router,
        "/api/compute/inspector-bundles/uploads",
        &endpoint_token,
        &request,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{preparation}");
    let InspectorBundlePreparation::Upload {
        upload_id,
        url,
        headers,
    } = serde_json::from_value(preparation).unwrap()
    else {
        panic!("new upload")
    };
    let uploaded_key = reqwest::Url::parse(&url).unwrap().path().to_owned();
    let mut put = reqwest::Client::new().put(&url).body(bytes.clone());
    for (name, value) in &headers {
        put = put.header(name, value);
    }
    assert!(put.send().await.unwrap().status().is_success());
    let mut overwrite = reqwest::Client::new()
        .put(&url)
        .body("changed after upload");
    for (name, value) in &headers {
        overwrite = overwrite.header(name, value);
    }
    assert_eq!(
        overwrite.send().await.unwrap().status(),
        StatusCode::PRECONDITION_FAILED
    );
    let (status, result) = json_post(
        &router,
        "/api/compute/inspector-bundles/commit",
        &endpoint_token,
        CommitInspectorBundle {
            upload_id,
            binding_id: seed.binding_id,
        },
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(objects.lock().unwrap().reads, [uploaded_key.clone()]);
    let stored_key = sqlx::query_scalar!(
        "SELECT storage_key FROM inspector_bundles WHERE lab_id = $1 AND revision = $2",
        seed.lab_id,
        revision
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(uploaded_key.ends_with(&format!("/{stored_key}")));
    assert_eq!(
        json_post(
            &router,
            "/api/compute/inspector-bundles/commit",
            &endpoint_token,
            CommitInspectorBundle {
                upload_id,
                binding_id: seed.binding_id
            }
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        objects.lock().unwrap().reads.len(),
        1,
        "registered retries do not read again"
    );
    assert_eq!(
        json_post(
            &router,
            "/api/compute/inspector-bundles/uploads",
            &endpoint_token,
            &request
        )
        .await
        .1,
        serde_json::json!({"state":"ready"})
    );
    let after = sqlx::query_scalar!("SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = (SELECT team_id FROM labs WHERE id = $1)", seed.lab_id).fetch_one(&pool).await.unwrap();
    assert_eq!(after - before, bytes.len() as i64);
    let mut corrupt = request.clone();
    corrupt.revision = "c".repeat(64);
    let (_, admission) = json_post(
        &router,
        "/api/compute/inspector-bundles/uploads",
        &endpoint_token,
        &corrupt,
    )
    .await;
    let InspectorBundlePreparation::Upload {
        upload_id: corrupt_id,
        url,
        headers,
    } = serde_json::from_value(admission).unwrap()
    else {
        panic!("unregistered corrupt upload")
    };
    let mut put = reqwest::Client::new().put(url).body(bytes.clone());
    for (key, value) in headers {
        put = put.header(key, value);
    }
    assert!(put.send().await.unwrap().status().is_success());
    assert_eq!(
        json_post(
            &router,
            "/api/compute/inspector-bundles/commit",
            &endpoint_token,
            CommitInspectorBundle {
                upload_id: corrupt_id,
                binding_id: seed.binding_id
            }
        )
        .await
        .0,
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert!(inspector_bundles::asset_descriptor(
        &pool,
        seed.lab_id,
        seed.binding_id,
        "my_inspector",
        &corrupt.revision,
        "dist/index.html"
    )
    .await
    .unwrap()
    .is_none());
    let rejected = sqlx::query!("SELECT object_key, not_before FROM managed_storage_deletions WHERE lab_id = $1 AND store_role = 'inspector_bundle'", seed.lab_id).fetch_all(&pool).await.unwrap();
    assert_eq!(rejected.len(), 1);
    assert!(rejected[0].not_before > chrono::Utc::now());
    let (status, retry) = json_post(
        &router,
        "/api/compute/inspector-bundles/uploads",
        &endpoint_token,
        &corrupt,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(
        retry["upload_id"],
        corrupt_id.to_string(),
        "rejected bytes cannot poison later attempts"
    );
    let mut catalog =
        athena_core_control_service::store::inspector_projection::read_inspector_catalog(
            &pool,
            seed.binding_id,
            seed.authoring_context_id,
        )
        .await
        .unwrap()
        .unwrap()
        .catalog;
    catalog.sequence += 1;
    catalog.inspectors[0].bundle_revision = Some("f".repeat(64));
    assert!(
        athena_core_control_service::store::inspector_projection::persist_inspector_catalog(
            &pool,
            athena_core_control_service::store::inspector_projection::InspectorProjectionWrite {
                binding_id: seed.binding_id,
                authoring_context_id: seed.authoring_context_id,
                workspace_id: seed.workspace_id,
                endpoint_id: endpoint.id,
                generation: 1,
                branch_name: "main",
                materialized_path: &endpoint.materialized_path,
                catalog: &catalog,
            }
        )
        .await
        .is_err(),
        "unregistered bundles cannot become current"
    );
    catalog.inspectors[0].bundle_revision = Some(revision.clone());
    athena_core_control_service::store::inspector_projection::persist_inspector_catalog(
        &pool,
        athena_core_control_service::store::inspector_projection::InspectorProjectionWrite {
            binding_id: seed.binding_id,
            authoring_context_id: seed.authoring_context_id,
            workspace_id: seed.workspace_id,
            endpoint_id: endpoint.id,
            generation: 1,
            branch_name: "main",
            materialized_path: &endpoint.materialized_path,
            catalog: &catalog,
        },
    )
    .await
    .unwrap();
    assert!(
        inspector_bundles::asset_descriptor(
            &pool,
            seed.lab_id,
            seed.binding_id,
            "my_inspector",
            &"b".repeat(64),
            "dist/index.html"
        )
        .await
        .unwrap()
        .is_some(),
        "replaced revision remains authorized during its grace period"
    );
    assert!(inspector_bundles::asset_descriptor(
        &pool,
        seed.lab_id,
        Uuid::new_v4(),
        "my_inspector",
        &revision,
        "dist/index.html"
    )
    .await
    .unwrap()
    .is_none());
    catalog.sequence += 1;
    catalog.inspectors[0].bundle_revision = None;
    catalog.inspectors[0].build_status =
        Some(athena_core_control::discovery_model::InspectorBuildStatus::Failed);
    catalog.inspectors[0].build_error = Some("new source is invalid".into());
    athena_core_control_service::store::inspector_projection::persist_inspector_catalog(
        &pool,
        athena_core_control_service::store::inspector_projection::InspectorProjectionWrite {
            binding_id: seed.binding_id,
            authoring_context_id: seed.authoring_context_id,
            workspace_id: seed.workspace_id,
            endpoint_id: endpoint.id,
            generation: 1,
            branch_name: "main",
            materialized_path: &endpoint.materialized_path,
            catalog: &catalog,
        },
    )
    .await
    .unwrap();
    sqlx::query!("UPDATE compute_endpoints SET status = 'disconnected', connection_lease_expires_at = now() WHERE id = $1", endpoint.id).execute(&pool).await.unwrap();
    let discovery = router.clone().oneshot(Request::builder().uri(format!("/api/discovery?subject_kind=attachment_collection&lab_id={}&attachment_ids={attachment}", seed.lab_id))
        .header("authorization", format!("Bearer {user_token}")).body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(discovery.status(), StatusCode::OK);
    let discovery: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(discovery.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        discovery["sources"][0]["inspector_availability"], "ready",
        "{discovery}"
    );
    assert_eq!(discovery["inspectors"][0]["bundle_revision"], revision);
    let (status, bootstrap) = json_post(
        &router,
        &format!("/api/attachments/{attachment}/inspector-sessions/bootstrap"),
        &user_token,
        serde_json::json!({"package_name":"my_inspector","run_ids":[seed.run_a]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{bootstrap}");
    assert_eq!(bootstrap["bundle_revision"], revision);
    let url = reqwest::Url::parse(bootstrap["bundle_url"].as_str().unwrap()).unwrap();
    let uri = format!("{}?{}", url.path(), url.query().unwrap());
    let response = router
        .clone()
        .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().get("set-cookie").is_some());
    assert_eq!(
        axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap()
            .as_ref(),
        html
    );
    let wrong = uri.replace("/dist/index.html", "/dist/unknown.js");
    assert_eq!(
        router
            .clone()
            .oneshot(Request::builder().uri(wrong).body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    let pending = sqlx::query_scalar!("SELECT count(*) AS \"count!\" FROM compute_endpoint_outbound_commands WHERE compute_endpoint_id = $1", endpoint.id).fetch_one(&pool).await.unwrap();
    assert_eq!(pending, 0, "asset reads do not dispatch endpoint commands");
    assert!(
        inspector_bundles::claim_cleanup(&pool, seed.lab_id, &revision)
            .await
            .unwrap()
            .is_none()
    );
    sqlx::query!("UPDATE inspector_bundles SET upload_expires_at = now() - interval '1 hour', retained_until = now() - interval '1 hour' WHERE lab_id = $1 AND revision = $2", seed.lab_id, revision).execute(&pool).await.unwrap();
    athena_control_api::inspector_bundles::sweep(&control, &data_plane)
        .await
        .unwrap();
    assert!(
        objects
            .lock()
            .unwrap()
            .bytes
            .keys()
            .any(|key| key.contains(&upload_id.to_string())),
        "the uploaded object is the retained bundle"
    );
    assert!(
        inspector_bundles::claim_cleanup(&pool, seed.lab_id, &revision)
            .await
            .unwrap()
            .is_none()
    );
    sqlx::query!("UPDATE inspector_bundle_references SET is_current = false, retained_until = now() - interval '1 hour' WHERE lab_id = $1 AND revision = $2", seed.lab_id, revision).execute(&pool).await.unwrap();
    let claim = inspector_bundles::claim_cleanup(&pool, seed.lab_id, &revision)
        .await
        .unwrap()
        .unwrap();
    assert!(inspector_bundles::asset_descriptor(
        &pool,
        seed.lab_id,
        seed.binding_id,
        "my_inspector",
        &revision,
        "dist/index.html"
    )
    .await
    .unwrap()
    .is_none());
    // A claimed object cannot be reused until remote deletion has been confirmed.
    assert!(inspector_bundles::prepare_upload(
        &pool,
        seed.lab_id,
        endpoint.id,
        &request,
        StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap(),
        chrono::Utc::now() + chrono::Duration::minutes(15)
    )
    .await
    .is_err());
    sqlx::query!("UPDATE inspector_bundles SET lease_expires_at = now() - interval '1 minute' WHERE lab_id = $1 AND revision = $2 AND lease_id = $3", claim.lab_id, claim.revision, claim.lease_id).execute(&pool).await.unwrap();
    athena_control_api::inspector_bundles::sweep(&control, &data_plane)
        .await
        .unwrap();
    assert!(objects
        .lock()
        .unwrap()
        .bytes
        .keys()
        .all(|key| !key.contains(&upload_id.to_string())));
    let final_usage = sqlx::query_scalar!("SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = (SELECT team_id FROM labs WHERE id = $1)", seed.lab_id).fetch_one(&pool).await.unwrap();
    assert_eq!(final_usage, before);
    object_task.abort();
}

#[tokio::test]
async fn concurrent_commits_and_storage_read_retries_keep_one_object_per_bundle() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let endpoint = sqlx::query!("SELECT endpoint.id, endpoint.compute_pool_id FROM context_materialization_bindings binding JOIN compute_endpoints endpoint ON endpoint.id = binding.compute_endpoint_id WHERE binding.id = $1", seed.binding_id).fetch_one(&pool).await.unwrap();
    let auth = AuthConfig::default();
    let (token, _, _) = athena_control_api::auth_routes::issue_compute_endpoint_runtime_tokens(
        &pool,
        &auth,
        &athena_control_api::auth_routes::ComputeEndpointIdentity {
            id: endpoint.id,
            lab_id: seed.lab_id,
            compute_pool_id: endpoint.compute_pool_id,
            compute_identity_id: None,
            kind: "daemon".into(),
            name: "concurrent-inspectors".into(),
        },
        1,
        athena_core_control::FailureCertainty::Known,
    )
    .await
    .unwrap();
    let (data_plane, objects, task) = object_store().await;
    let control = PgCoreControlStore::new(pool.clone());
    let router = athena_control_api::inspector_bundles::routes(
        control.clone(),
        auth,
        athena_control_api::edition::core_edition(),
        data_plane.clone(),
    );

    async fn stage(
        router: &Router,
        token: &str,
        request: &PrepareInspectorBundle,
        bytes: &[u8],
    ) -> CommitInspectorBundle {
        let (status, response) = json_post(
            router,
            "/api/compute/inspector-bundles/uploads",
            token,
            request,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{response}");
        let InspectorBundlePreparation::Upload {
            upload_id,
            url,
            headers,
        } = serde_json::from_value(response).unwrap()
        else {
            panic!("pending upload");
        };
        let mut put = reqwest::Client::new().put(url).body(bytes.to_vec());
        for (name, value) in headers {
            put = put.header(name, value);
        }
        let status = put.send().await.unwrap().status();
        assert!(status.is_success() || status == StatusCode::PRECONDITION_FAILED);
        CommitInspectorBundle {
            upload_id,
            binding_id: request.binding_id,
        }
    }

    let mut commits = Vec::new();
    for index in 0..3 {
        let html = format!("<html>bundle {index}</html>");
        let bytes = inspector_bundle::encode([("dist/index.html", html.as_bytes())]).unwrap();
        let request = PrepareInspectorBundle {
            binding_id: seed.binding_id,
            revision: inspector_bundle::revision(&bytes),
            size_bytes: bytes.len() as u64,
        };
        commits.push(stage(&router, &token, &request, &bytes).await);
    }
    // All three reads must be active together; a two-slot fast-fail gate cannot pass.
    objects.lock().unwrap().read_barrier = Some(Arc::new(tokio::sync::Barrier::new(3)));
    let results = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        futures_util::future::join_all(commits.iter().map(|commit| {
            json_post(
                &router,
                "/api/compute/inspector-bundles/commit",
                &token,
                commit,
            )
        })),
    )
    .await
    .expect("three concurrent reads");
    for (status, response) in results {
        assert_eq!(status, StatusCode::OK, "{response}");
    }
    {
        let mut objects = objects.lock().unwrap();
        assert_eq!(objects.reads.len(), 3);
        assert_eq!(objects.bytes.len(), 3);
        objects.read_barrier = None;
        objects.fail_reads = true;
    }

    let bytes = inspector_bundle::encode([("dist/index.html", b"retry".as_slice())]).unwrap();
    let request = PrepareInspectorBundle {
        binding_id: seed.binding_id,
        revision: inspector_bundle::revision(&bytes),
        size_bytes: bytes.len() as u64,
    };
    let first = stage(&router, &token, &request, &bytes).await;
    assert_eq!(
        json_post(
            &router,
            "/api/compute/inspector-bundles/commit",
            &token,
            &first
        )
        .await
        .0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    objects.lock().unwrap().fail_reads = false;
    let retry = stage(&router, &token, &request, &bytes).await;
    assert_eq!(first.upload_id, retry.upload_id);
    assert_eq!(
        json_post(
            &router,
            "/api/compute/inspector-bundles/commit",
            &token,
            &retry
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(objects.lock().unwrap().bytes.len(), 4);

    // The fixture streams without Content-Length, so neither an oversized nor a
    // short response can rely on HTTP metadata to reject mismatched admission.
    let bytes =
        inspector_bundle::encode([("dist/index.html", b"size mismatch".as_slice())]).unwrap();
    for size_bytes in [bytes.len() as u64 - 1, bytes.len() as u64 + 1] {
        let request = PrepareInspectorBundle {
            binding_id: seed.binding_id,
            revision: inspector_bundle::revision(&bytes),
            size_bytes,
        };
        let upload = stage(&router, &token, &request, &bytes).await;
        assert_eq!(
            json_post(
                &router,
                "/api/compute/inspector-bundles/commit",
                &token,
                &upload
            )
            .await
            .0,
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }
    let rejected = sqlx::query!("SELECT object_key, not_before FROM managed_storage_deletions WHERE lab_id = $1 AND store_role = 'inspector_bundle'", seed.lab_id).fetch_all(&pool).await.unwrap();
    assert_eq!(rejected.len(), 2);
    assert!(rejected
        .iter()
        .all(|row| row.not_before > chrono::Utc::now()));
    athena_control_api::storage_cleanup::sweep_managed_storage_deletions(&control, &data_plane)
        .await
        .unwrap();
    assert_eq!(
        objects.lock().unwrap().bytes.len(),
        6,
        "live upload capabilities delay deletion"
    );
    sqlx::query!("UPDATE managed_storage_deletions SET not_before = now() - interval '1 minute' WHERE lab_id = $1", seed.lab_id).execute(&pool).await.unwrap();
    athena_control_api::storage_cleanup::sweep_managed_storage_deletions(&control, &data_plane)
        .await
        .unwrap();
    assert_eq!(objects.lock().unwrap().bytes.len(), 4);
    task.abort();
}

#[tokio::test]
async fn bundle_admission_reserves_quota_once_and_lab_deletion_inventories_bytes() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let endpoint = sqlx::query_scalar!(
        "SELECT compute_endpoint_id FROM context_materialization_bindings WHERE id = $1",
        seed.binding_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let team = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", seed.lab_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    let current = sqlx::query_scalar!(
        "SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = $1",
        team
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let bytes = inspector_bundle::encode([("dist/index.html", b"admitted".as_slice())]).unwrap();
    let request = PrepareInspectorBundle {
        binding_id: seed.binding_id,
        revision: inspector_bundle::revision(&bytes),
        size_bytes: bytes.len() as u64,
    };
    let expiry = chrono::Utc::now() + chrono::Duration::minutes(20);
    let policy = StorageAdmissionPolicy::hard_cap(current + bytes.len() as i64).unwrap();
    let first =
        inspector_bundles::prepare_upload(&pool, seed.lab_id, endpoint, &request, policy, expiry)
            .await
            .unwrap();
    let same = inspector_bundles::prepare_upload(
        &pool,
        seed.lab_id,
        endpoint,
        &request,
        policy,
        expiry - chrono::Duration::minutes(5),
    )
    .await
    .unwrap();
    assert_eq!(first.upload_id, same.upload_id);
    let mut next = request.clone();
    next.revision = "d".repeat(64);
    assert!(
        inspector_bundles::prepare_upload(&pool, seed.lab_id, endpoint, &next, policy, expiry)
            .await
            .is_err(),
        "pending bytes reserve quota"
    );
    let claim = inspector_bundles::claim_upload(
        &pool,
        seed.lab_id,
        endpoint,
        &CommitInspectorBundle {
            upload_id: first.upload_id,
            binding_id: seed.binding_id,
        },
    )
    .await
    .unwrap();
    let commit = CommitInspectorBundle {
        upload_id: first.upload_id,
        binding_id: seed.binding_id,
    };
    assert!(
        inspector_bundles::claim_upload(&pool, seed.lab_id, endpoint, &commit)
            .await
            .is_err(),
        "one upload cannot have concurrent validation owners"
    );
    inspector_bundles::release_upload(&pool, &claim)
        .await
        .unwrap();
    let retry = inspector_bundles::claim_upload(&pool, seed.lab_id, endpoint, &commit)
        .await
        .unwrap();
    inspector_bundles::reject_upload(&pool, &claim)
        .await
        .unwrap();
    inspector_bundles::release_upload(&pool, &claim)
        .await
        .unwrap();
    assert!(
        inspector_bundles::finish_upload(
            &pool,
            &claim,
            &inspector_bundle::inspect(&bytes).unwrap()
        )
        .await
        .is_err(),
        "a stale validation lease cannot register or discard another attempt"
    );
    let claim = retry;
    inspector_bundles::finish_upload(&pool, &claim, &inspector_bundle::inspect(&bytes).unwrap())
        .await
        .unwrap();
    assert!(
        inspector_bundles::finish_upload(
            &pool,
            &claim,
            &inspector_bundle::inspect(&bytes).unwrap()
        )
        .await
        .is_err(),
        "registration cannot double charge"
    );
    assert!(
        inspector_bundles::prepare_upload(&pool, seed.lab_id, endpoint, &request, policy, expiry)
            .await
            .unwrap()
            .ready
    );
    use athena_core_control_service::store::storage_usage::{
        enqueue_lab_managed_storage_deletions_tx, lock_team_storage_usage_tx,
    };
    let mut tx = pool.begin().await.unwrap();
    let usage = lock_team_storage_usage_tx(&mut tx, team).await.unwrap();
    enqueue_lab_managed_storage_deletions_tx(&mut tx, &usage, seed.lab_id, chrono::Utc::now())
        .await
        .unwrap();
    let rows = sqlx::query!("SELECT object_key, accounted_bytes, not_before FROM managed_storage_deletions WHERE lab_id = $1 AND store_role = 'inspector_bundle'", seed.lab_id).fetch_all(&mut *tx).await.unwrap();
    assert!(rows.iter().any(
        |row| row.object_key == first.storage_key && row.accounted_bytes == bytes.len() as i64
    ));
    assert_eq!(
        rows.len(),
        2,
        "the fixture bundle and the single uploaded object are inventoried"
    );
    // PostgreSQL stores timestamps at microsecond precision.
    assert!(rows
        .iter()
        .all(|row| row.not_before.timestamp_micros() >= expiry.timestamp_micros()));
    tx.rollback().await.unwrap();
}
