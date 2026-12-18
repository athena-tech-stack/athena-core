//! Focused PostgreSQL guards for canonical code-bundle references and cleanup.

#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;

use std::{collections::BTreeMap, env};

use athena_core_control::{
    discovery_model::{
        AuthoredResourceSpec, BlockConfigEntry, BlockEnvironment, BlockRegistry, DiscoveredBlock,
        ExecutionBackend, NativeDiscoverySnapshot, BLOCK_CONFIG_CODEC, BLOCK_CONFIG_MEDIA_TYPE,
        BLOCK_CONFIG_SCHEMA_URI, REGISTRY_REVISION_V2,
    },
    logical_value::{EncodedValue, EncodedValueBody},
};
use athena_core_control_service::store::storage_usage::StorageAdmissionPolicy;
use athena_core_control_service::store::{
    code_bundles::{
        canonical_code_bundle_json_reference_tx, claim_code_bundle_gc, claim_code_bundle_promotion,
        claim_code_bundle_upload_cleanup, code_bundle_by_repo_commit,
        code_bundle_upload_cleanup_candidate_ids, finalize_code_bundle_gc,
        finalize_code_bundle_upload_cleanup, prepare_code_bundle_upload, register_code_bundle,
        CodeBundleGcCandidate, CodeBundleRegistration, CodeBundleRegistrationSource,
        CodeBundleUploadCleanupKind, CodeBundleUploadCreate, CodeBundleUploadPreparation,
    },
    StoreError,
};
use chrono::{Duration, Utc};
use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

async fn connect_pool() -> Option<PgPool> {
    let Ok(url) = env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        PgPoolOptions::new()
            .max_connections(5)
            .connect(&url)
            .await
            .expect("connect to ATHENA_TEST_DATABASE_URL"),
    )
}

struct LabSeed {
    lab_id: Uuid,
    user_id: Uuid,
    team_id: Uuid,
}

async fn seed_lab(pool: &PgPool) -> LabSeed {
    let team_id = Uuid::new_v4();
    let seed = LabSeed {
        lab_id: Uuid::new_v4(),
        user_id: Uuid::new_v4(),
        team_id,
    };
    let unique = Uuid::new_v4().simple().to_string();
    test_support::seed_user_with_personal_team(
        pool,
        seed.user_id,
        format!("bundle-pg-{unique}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) VALUES ($1, $2, $3)",
        team_id,
        "Bundle PG Test",
        format!("bundle-pg-team-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed team");
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) VALUES ($1, $2, 0)",
        Uuid::new_v4(),
        team_id,
    )
    .execute(pool)
    .await
    .expect("seed canonical team storage usage");
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, description, default_branch) \
         VALUES ($1, $2, $3, $4, $5, NULL, 'main')",
        seed.lab_id,
        seed.user_id,
        team_id,
        "Bundle PG Test Lab",
        format!("bundle-pg-lab-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed lab");
    seed
}

fn upload_create(
    lab: &LabSeed,
    repo_suffix: &str,
    content_hash: &str,
    size_bytes: i64,
    limit_bytes: i64,
) -> CodeBundleUploadCreate {
    let upload_id = Uuid::new_v4();
    CodeBundleUploadCreate {
        upload_id,
        lab_id: lab.lab_id,
        repo_url: format!("github.com/athenalabs/{repo_suffix}"),
        commit_sha: "0123456789abcdef0123456789abcdef01234567".to_string(),
        content_hash: content_hash.to_string(),
        size_bytes,
        storage_key: athena_data_plane::code_bundle_key(&lab.lab_id.to_string(), content_hash),
        staging_key: athena_data_plane::code_bundle_upload_staging_key(&upload_id.to_string()),
        created_by: Some(lab.user_id),
        storage_policy: StorageAdmissionPolicy::hard_cap(limit_bytes).unwrap(),
    }
}

async fn claimed_registration(
    pool: &PgPool,
    create: &CodeBundleUploadCreate,
) -> CodeBundleRegistration {
    let mut registration = CodeBundleRegistration {
        upload_id: create.upload_id,
        lab_id: create.lab_id,
        repo_url: create.repo_url.clone(),
        commit_sha: create.commit_sha.clone(),
        content_hash: create.content_hash.clone(),
        size_bytes: create.size_bytes,
        storage_key: create.storage_key.clone(),
        created_by: create.created_by,
        storage_policy: create.storage_policy,
        promotion_claim_id: None,
        source: CodeBundleRegistrationSource::PromotedStagingObject,
    };
    let claim = claim_code_bundle_promotion(pool, &registration, Utc::now() + Duration::minutes(5))
        .await
        .expect("claim bundle promotion");
    assert!(claim.promotion_required);
    registration.promotion_claim_id = claim.claim_id;
    registration
}

#[tokio::test]
async fn daemon_prepared_upload_keeps_human_audit_identity_empty() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let lab = seed_lab(&pool).await;
    let mut create = upload_create(&lab, "daemon-audit", &"a".repeat(64), 42, 1_000);
    create.created_by = None;

    let preparation = prepare_code_bundle_upload(&pool, &create)
        .await
        .expect("prepare daemon upload");
    let CodeBundleUploadPreparation::Upload(upload) = preparation else {
        panic!("new daemon upload must be staged");
    };
    assert_eq!(upload.created_by, None);
}

struct BundleSeed {
    bundle_id: Uuid,
    repo_url: String,
    commit_sha: String,
    content_hash: String,
    storage_key: String,
    size_bytes: i64,
}

async fn seed_bundle(pool: &PgPool, lab: &LabSeed) -> BundleSeed {
    let bundle = BundleSeed {
        bundle_id: Uuid::new_v4(),
        repo_url: format!("github.com/athenalabs/bundle-{}", Uuid::new_v4().simple()),
        commit_sha: "0123456789abcdef0123456789abcdef01234567".to_string(),
        content_hash: "a".repeat(64),
        storage_key: athena_data_plane::code_bundle_key(&lab.lab_id.to_string(), &"a".repeat(64)),
        size_bytes: 42,
    };
    sqlx::query!(
        "INSERT INTO code_bundles \
             (id, lab_id, repo_url, commit_sha, storage_key, content_hash, size_bytes, created_by) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        bundle.bundle_id,
        lab.lab_id,
        &bundle.repo_url,
        &bundle.commit_sha,
        &bundle.storage_key,
        &bundle.content_hash,
        bundle.size_bytes,
        lab.user_id
    )
    .execute(pool)
    .await
    .expect("seed code bundle");
    bundle
}

async fn seed_published_snapshot(
    pool: &PgPool,
    lab: &LabSeed,
    bundle: &BundleSeed,
    backends: &[&str],
) {
    let backends = backends
        .iter()
        .map(|backend| match *backend {
            "process" => ExecutionBackend::Process,
            "docker" => ExecutionBackend::Docker,
            "kubernetes" => ExecutionBackend::Kubernetes,
            other => panic!("unsupported test backend {other}"),
        })
        .collect();
    let registry = BlockRegistry::try_new(
        REGISTRY_REVISION_V2,
        vec![DiscoveredBlock {
            block_key: "blocks/step.py:step".to_string(),
            name: "step".to_string(),
            inputs: Vec::new(),
            outputs: Vec::new(),
            config_ref: None,
            secrets: Vec::new(),
            environment: BlockEnvironment {
                image: None,
                image_spec: None,
                executable: vec!["python".to_string()],
                resources: AuthoredResourceSpec::default(),
                backends,
                environment_variables: Vec::new(),
            },
            description: None,
            language: "python".to_string(),
        }],
        Vec::new(),
    )
    .expect("valid test registry");
    let discovery = NativeDiscoverySnapshot::try_new(
        registry,
        vec![BlockConfigEntry {
            block_key: "blocks/step.py:step".to_string(),
            config: EncodedValue {
                codec: BLOCK_CONFIG_CODEC.to_string(),
                body: EncodedValueBody::InlineBytes(b"{}".to_vec()),
                media_type: Some(BLOCK_CONFIG_MEDIA_TYPE.to_string()),
                schema_uri: Some(BLOCK_CONFIG_SCHEMA_URI.to_string()),
            },
            is_composed: false,
        }],
        Vec::new(),
        Vec::new(),
        BTreeMap::from([("python".to_string(), "test".to_string())]),
    )
    .expect("valid test discovery")
    .to_storage_json()
    .expect("test storage projection");
    sqlx::query!("INSERT INTO published_snapshots \
             (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, scan_errors, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, now())", Uuid::new_v4(), lab.lab_id, &bundle.repo_url, &bundle.commit_sha, &discovery, &discovery, serde_json::json!([]))
    .execute(pool)
    .await
    .expect("seed published snapshot");
}

#[tokio::test]
async fn spoofed_attempt_bundle_projection_is_rebuilt_from_the_locked_row() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let lab = seed_lab(&pool).await;
    let bundle = seed_bundle(&pool, &lab).await;
    let spoofed = serde_json::json!({
        "bundle_id": bundle.bundle_id.to_string(),
        "repo_url": "evil.invalid/repo",
        "commit_sha": "evil",
        "storage_key": "code-bundles/evil.tar.gz",
        "content_hash": "f".repeat(64),
        "size_bytes": 999_999,
        "archive_format": "zip",
    });

    let mut tx = pool.begin().await.expect("begin canonicalization");
    let canonical = canonical_code_bundle_json_reference_tx(&mut tx, lab.lab_id, Some(&spoofed))
        .await
        .expect("canonical reference")
        .expect("bundle projection");
    tx.commit().await.expect("commit canonicalization");

    assert_eq!(canonical["bundle_id"], bundle.bundle_id.to_string());
    assert_eq!(canonical["repo_url"], bundle.repo_url);
    assert_eq!(canonical["commit_sha"], bundle.commit_sha);
    assert_eq!(canonical["storage_key"], bundle.storage_key);
    assert_eq!(canonical["content_hash"], bundle.content_hash);
    assert_eq!(canonical["size_bytes"], bundle.size_bytes);
    assert_eq!(canonical["archive_format"], "tar.gz");
}

#[tokio::test]
async fn cross_lab_attempt_bundle_reference_is_rejected() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let owner_lab = seed_lab(&pool).await;
    let attempt_lab = seed_lab(&pool).await;
    let bundle = seed_bundle(&pool, &owner_lab).await;
    let reference = serde_json::json!({"bundle_id": bundle.bundle_id.to_string()});

    let mut tx = pool.begin().await.expect("begin cross-lab check");
    let error =
        canonical_code_bundle_json_reference_tx(&mut tx, attempt_lab.lab_id, Some(&reference))
            .await
            .expect_err("cross-lab reference must fail");
    assert!(matches!(error, StoreError::Forbidden(_)));
}

#[tokio::test]
async fn finalized_upload_keeps_cleanup_evidence_until_staging_delete_is_confirmed() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let lab = seed_lab(&pool).await;
    let bundle = seed_bundle(&pool, &lab).await;
    let upload_id = Uuid::new_v4();
    let staging_key = athena_data_plane::code_bundle_upload_staging_key(&upload_id.to_string());
    sqlx::query!(
        "INSERT INTO code_bundle_uploads \
             (id, lab_id, repo_url, commit_sha, expected_content_hash, expected_size_bytes, \
              storage_key, staging_key, status, created_by, code_bundle_id, finalized_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'finalized', $9, $10, now())",
        upload_id,
        lab.lab_id,
        &bundle.repo_url,
        &bundle.commit_sha,
        &bundle.content_hash,
        bundle.size_bytes,
        &bundle.storage_key,
        &staging_key,
        lab.user_id,
        bundle.bundle_id
    )
    .execute(&pool)
    .await
    .expect("seed finalized upload");

    let candidates = code_bundle_upload_cleanup_candidate_ids(&pool, Utc::now(), None, 32)
        .await
        .expect("list cleanup candidates");
    assert!(candidates.contains(&upload_id));
    let claim = claim_code_bundle_upload_cleanup(
        &pool,
        upload_id,
        Utc::now(),
        Utc::now() + Duration::minutes(5),
    )
    .await
    .expect("claim finalized staging cleanup")
    .expect("cleanup claim");
    assert_eq!(claim.kind, CodeBundleUploadCleanupKind::FinalizedStaging);
    assert!(!claim.delete_final_object);

    finalize_code_bundle_upload_cleanup(&pool, &claim)
        .await
        .expect("finalize staging cleanup");
    let row: (String, Option<String>, Option<Uuid>, Option<Uuid>) =
        athena_core_control_service::query_as_checked!(
            "SELECT status, staging_key, code_bundle_id, promotion_claim_id \
         FROM code_bundle_uploads WHERE id = $1",
            upload_id
        )
        .fetch_one(&pool)
        .await
        .expect("load cleaned upload");
    assert_eq!(row.0, "finalized");
    assert_eq!(row.1, None);
    assert_eq!(row.2, Some(bundle.bundle_id));
    assert_eq!(row.3, None);
}

#[tokio::test]
async fn baseline_rejects_retired_uploaded_bundle_status() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let lab = seed_lab(&pool).await;
    let create = upload_create(&lab, "retired-uploaded", &"f".repeat(64), 42, 1_000);
    assert!(matches!(
        prepare_code_bundle_upload(&pool, &create)
            .await
            .expect("prepare code bundle upload"),
        CodeBundleUploadPreparation::Upload(_)
    ));

    let error = sqlx::query!(
        "UPDATE code_bundle_uploads SET status = 'uploaded' WHERE id = $1",
        create.upload_id
    )
    .execute(&pool)
    .await
    .expect_err("retired uploaded status must be rejected");
    assert_eq!(
        error
            .as_database_error()
            .and_then(|database_error| database_error.constraint()),
        Some("ck_code_bundle_uploads_status")
    );
}

#[tokio::test]
async fn expired_promotion_is_claimed_with_its_orphaned_final_object() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let lab = seed_lab(&pool).await;
    let create = upload_create(&lab, "expired-promotion", &"e".repeat(64), 42, 1_000);
    assert!(matches!(
        prepare_code_bundle_upload(&pool, &create)
            .await
            .expect("prepare code bundle upload"),
        CodeBundleUploadPreparation::Upload(_)
    ));
    let expired_claim_id = Uuid::new_v4();
    sqlx::query!(
        "UPDATE code_bundle_uploads \
         SET status = 'promoting', created_at = now() - interval '2 days', \
             promotion_claim_id = $2, \
             promotion_claim_expires_at = now() - interval '1 minute' \
         WHERE id = $1",
        create.upload_id,
        expired_claim_id
    )
    .execute(&pool)
    .await
    .expect("expire bundle promotion claim");

    let candidates = code_bundle_upload_cleanup_candidate_ids(&pool, Utc::now(), None, 32)
        .await
        .expect("list cleanup candidates");
    assert!(candidates.contains(&create.upload_id));
    let claim = claim_code_bundle_upload_cleanup(
        &pool,
        create.upload_id,
        Utc::now(),
        Utc::now() + Duration::minutes(5),
    )
    .await
    .expect("claim expired bundle promotion cleanup")
    .expect("cleanup claim");
    assert_eq!(claim.kind, CodeBundleUploadCleanupKind::Abandon);
    assert!(claim.delete_final_object);

    assert!(finalize_code_bundle_upload_cleanup(&pool, &claim)
        .await
        .expect("finalize expired bundle promotion cleanup"));
    let status: String = sqlx::query_scalar!(
        "SELECT status FROM code_bundle_uploads WHERE id = $1",
        create.upload_id
    )
    .fetch_one(&pool)
    .await
    .expect("load abandoned upload");
    assert_eq!(status, "abandoned");
}

#[tokio::test]
async fn pending_reservation_fences_an_expired_promotion_from_final_object_deletion() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let lab = seed_lab(&pool).await;
    let content_hash = "8".repeat(64);
    let expired = upload_create(&lab, "expired-owner", &content_hash, 42, 1_000);
    assert!(matches!(
        prepare_code_bundle_upload(&pool, &expired)
            .await
            .expect("prepare expired owner"),
        CodeBundleUploadPreparation::Upload(_)
    ));
    let _registration = claimed_registration(&pool, &expired).await;
    sqlx::query!(
        "UPDATE code_bundle_uploads \
         SET created_at = now() - interval '2 days', \
             promotion_claim_expires_at = now() - interval '1 minute' \
         WHERE id = $1",
        expired.upload_id
    )
    .execute(&pool)
    .await
    .expect("expire bundle promotion");

    let replacement = upload_create(&lab, "replacement-owner", &content_hash, 42, 1_000);
    assert!(matches!(
        prepare_code_bundle_upload(&pool, &replacement)
            .await
            .expect("prepare replacement reservation"),
        CodeBundleUploadPreparation::Upload(_)
    ));

    let cleanup = claim_code_bundle_upload_cleanup(
        &pool,
        expired.upload_id,
        Utc::now(),
        Utc::now() + Duration::minutes(5),
    )
    .await
    .expect("claim expired promotion cleanup")
    .expect("cleanup claim");
    assert_eq!(cleanup.kind, CodeBundleUploadCleanupKind::Abandon);
    assert!(
        !cleanup.delete_final_object,
        "the replacement reservation owns the same canonical object"
    );
}

#[tokio::test]
async fn concurrent_revision_registration_charges_shared_content_once() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let lab = seed_lab(&pool).await;
    let content_hash = "b".repeat(64);
    let left = upload_create(&lab, "bundle-left", &content_hash, 60, 1_000);
    let right = upload_create(&lab, "bundle-right", &content_hash, 60, 1_000);
    assert!(matches!(
        prepare_code_bundle_upload(&pool, &left)
            .await
            .expect("prepare left upload"),
        CodeBundleUploadPreparation::Upload(_)
    ));
    assert!(matches!(
        prepare_code_bundle_upload(&pool, &right)
            .await
            .expect("prepare right upload"),
        CodeBundleUploadPreparation::Upload(_)
    ));
    let left_registration = claimed_registration(&pool, &left).await;
    let right_registration = claimed_registration(&pool, &right).await;

    let (left_result, right_result) = tokio::join!(
        register_code_bundle(&pool, &left_registration),
        register_code_bundle(&pool, &right_registration),
    );
    let left_bundle = left_result.expect("register left revision");
    let right_bundle = right_result.expect("register right revision");
    assert_ne!(left_bundle.id, right_bundle.id);
    assert_eq!(left_bundle.storage_key, right_bundle.storage_key);

    let managed_blob_bytes: i64 = sqlx::query_scalar!(
        "SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = $1",
        lab.team_id
    )
    .fetch_one(&pool)
    .await
    .expect("load team storage usage");
    assert_eq!(managed_blob_bytes, 60);
}

#[tokio::test]
async fn existing_canonical_object_registration_is_reservation_owned_and_charges_once() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let lab = seed_lab(&pool).await;
    let content_hash = "9".repeat(64);
    let left = upload_create(&lab, "verified-existing-left", &content_hash, 64, 1_000);
    let right = upload_create(&lab, "verified-existing-right", &content_hash, 64, 1_000);
    assert!(matches!(
        prepare_code_bundle_upload(&pool, &left)
            .await
            .expect("prepare first reservation"),
        CodeBundleUploadPreparation::Upload(_)
    ));
    assert!(matches!(
        prepare_code_bundle_upload(&pool, &right)
            .await
            .expect("prepare second reservation"),
        CodeBundleUploadPreparation::Upload(_)
    ));
    let mut left_registration = claimed_registration(&pool, &left).await;
    left_registration.source = CodeBundleRegistrationSource::ExistingCanonicalObject;
    let mut right_registration = claimed_registration(&pool, &right).await;
    right_registration.source = CodeBundleRegistrationSource::ExistingCanonicalObject;

    let first = register_code_bundle(&pool, &left_registration)
        .await
        .expect("register first existing canonical object");
    let second = register_code_bundle(&pool, &right_registration)
        .await
        .expect("register second existing canonical object");

    assert_ne!(first.id, second.id);
    assert_eq!(first.storage_key, second.storage_key);
    let retained_staging_keys: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM code_bundle_uploads \
         WHERE id = ANY($1) AND staging_key IS NOT NULL",
        &[left.upload_id, right.upload_id]
    )
    .fetch_one(&pool)
    .await
    .expect("count retained staging keys");
    assert_eq!(retained_staging_keys, 0);
    let managed_blob_bytes: i64 = sqlx::query_scalar!(
        "SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = $1",
        lab.team_id
    )
    .fetch_one(&pool)
    .await
    .expect("load team storage usage");
    assert_eq!(managed_blob_bytes, 64);
}

#[tokio::test]
async fn active_bundle_reservations_enforce_team_capacity_transactionally() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let lab = seed_lab(&pool).await;
    let first = upload_create(&lab, "quota-first", &"c".repeat(64), 60, 100);
    let second = upload_create(&lab, "quota-second", &"d".repeat(64), 60, 100);
    prepare_code_bundle_upload(&pool, &first)
        .await
        .expect("first reservation fits");
    let error = prepare_code_bundle_upload(&pool, &second)
        .await
        .expect_err("second reservation exceeds capacity");
    assert!(matches!(error, StoreError::Forbidden(_)));

    let pending_count: i64 = sqlx::query_scalar!(
        "SELECT COUNT(*)::bigint AS \"value!\" FROM code_bundle_uploads \
         WHERE lab_id = $1 AND status = 'pending'",
        lab.lab_id
    )
    .fetch_one(&pool)
    .await
    .expect("count pending reservations");
    assert_eq!(pending_count, 1);
}

#[tokio::test]
async fn gc_claim_hides_bundle_rejects_new_references_and_releases_one_charge() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let lab = seed_lab(&pool).await;
    let create = upload_create(&lab, "gc-bundle", &"e".repeat(64), 75, 1_000);
    prepare_code_bundle_upload(&pool, &create)
        .await
        .expect("prepare gc upload");
    let registration = claimed_registration(&pool, &create).await;
    let bundle = register_code_bundle(&pool, &registration)
        .await
        .expect("register gc bundle");
    sqlx::query!(
        "UPDATE code_bundles SET created_at = now() - interval '2 days' WHERE id = $1",
        bundle.id
    )
    .execute(&pool)
    .await
    .expect("age gc bundle");

    let claim = claim_code_bundle_gc(
        &pool,
        &CodeBundleGcCandidate {
            lab_id: lab.lab_id,
            content_hash: create.content_hash.clone(),
        },
        Utc::now() - Duration::days(1),
        Utc::now() + Duration::minutes(5),
    )
    .await
    .expect("claim bundle gc")
    .expect("eligible gc claim");
    assert!(
        code_bundle_by_repo_commit(&pool, lab.lab_id, &create.repo_url, &create.commit_sha)
            .await
            .expect("public bundle lookup")
            .is_none()
    );
    let reference = serde_json::json!({"bundle_id": bundle.id.to_string()});
    let mut tx = pool.begin().await.expect("begin gc reference check");
    assert!(matches!(
        canonical_code_bundle_json_reference_tx(&mut tx, lab.lab_id, Some(&reference)).await,
        Err(StoreError::Conflict(_))
    ));
    tx.rollback().await.expect("rollback gc reference check");

    let (deleted_rows, freed_bytes) = finalize_code_bundle_gc(&pool, &claim)
        .await
        .expect("finalize bundle gc");
    assert_eq!(deleted_rows, 1);
    assert_eq!(freed_bytes, 75);
    let managed_blob_bytes: i64 = sqlx::query_scalar!(
        "SELECT managed_blob_bytes FROM team_storage_usage WHERE team_id = $1",
        lab.team_id
    )
    .fetch_one(&pool)
    .await
    .expect("load post-gc usage");
    assert_eq!(managed_blob_bytes, 0);
}

#[tokio::test]
async fn any_published_snapshot_retains_its_exact_bundle_without_backend_heuristic() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let lab = seed_lab(&pool).await;
    let bundle = seed_bundle(&pool, &lab).await;
    sqlx::query!(
        "UPDATE code_bundles SET created_at = now() - interval '2 days' WHERE id = $1",
        bundle.bundle_id
    )
    .execute(&pool)
    .await
    .expect("age process-only bundle");
    seed_published_snapshot(&pool, &lab, &bundle, &["process"]).await;

    let claim = claim_code_bundle_gc(
        &pool,
        &CodeBundleGcCandidate {
            lab_id: lab.lab_id,
            content_hash: bundle.content_hash.clone(),
        },
        Utc::now() - Duration::days(1),
        Utc::now() + Duration::minutes(5),
    )
    .await
    .expect("evaluate process-only bundle GC");
    assert!(
        claim.is_none(),
        "any published snapshot for the exact revision retains its uploaded bundle"
    );
}

#[tokio::test]
async fn container_published_snapshot_retains_its_exact_bundle() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let lab = seed_lab(&pool).await;
    let bundle = seed_bundle(&pool, &lab).await;
    sqlx::query!(
        "UPDATE code_bundles SET created_at = now() - interval '2 days' WHERE id = $1",
        bundle.bundle_id
    )
    .execute(&pool)
    .await
    .expect("age container bundle");
    seed_published_snapshot(&pool, &lab, &bundle, &["docker"]).await;

    let claim = claim_code_bundle_gc(
        &pool,
        &CodeBundleGcCandidate {
            lab_id: lab.lab_id,
            content_hash: bundle.content_hash.clone(),
        },
        Utc::now() - Duration::days(1),
        Utc::now() + Duration::minutes(5),
    )
    .await
    .expect("evaluate container bundle GC");
    assert!(
        claim.is_none(),
        "a container snapshot must retain its exact bundle"
    );
}

#[tokio::test]
async fn gc_observes_references_committed_while_waiting_for_the_storage_lock() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let lab = seed_lab(&pool).await;
    let bundle = seed_bundle(&pool, &lab).await;
    sqlx::query!(
        "UPDATE code_bundles SET created_at = now() - interval '2 days' WHERE id = $1",
        bundle.bundle_id
    )
    .execute(&pool)
    .await
    .unwrap();

    let mut writer = pool.begin().await.unwrap();
    athena_core_control_service::store::storage_usage::lock_team_storage_usage_tx(
        &mut writer,
        lab.team_id,
    )
    .await
    .unwrap();
    let writer_pid = sqlx::query_scalar!("SELECT pg_backend_pid() AS \"pid!\"")
        .fetch_one(&mut *writer)
        .await
        .unwrap();
    let gc_pool = pool.clone();
    let candidate = CodeBundleGcCandidate {
        lab_id: lab.lab_id,
        content_hash: bundle.content_hash.clone(),
    };
    let gc = tokio::spawn(async move {
        claim_code_bundle_gc(
            &gc_pool,
            &candidate,
            Utc::now() - Duration::days(1),
            Utc::now() + Duration::minutes(5),
        )
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            let blocked = sqlx::query_scalar!(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) AS \"blocked!\"",
                writer_pid,
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            if blocked {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("GC must wait for the team lock");

    seed_published_snapshot(&pool, &lab, &bundle, &["docker"]).await;
    writer.commit().await.unwrap();
    let claim = tokio::time::timeout(std::time::Duration::from_secs(2), gc)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        claim.is_none(),
        "the locked decision must protect the new reference"
    );
}

#[tokio::test]
async fn gc_bounds_storage_lock_waits_and_can_retry_after_rollback() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let lab = seed_lab(&pool).await;
    let bundle = seed_bundle(&pool, &lab).await;
    sqlx::query!(
        "UPDATE code_bundles SET created_at = now() - interval '2 days' WHERE id = $1",
        bundle.bundle_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let candidate = CodeBundleGcCandidate {
        lab_id: lab.lab_id,
        content_hash: bundle.content_hash,
    };
    let mut writer = pool.begin().await.unwrap();
    athena_core_control_service::store::storage_usage::lock_team_storage_usage_tx(
        &mut writer,
        lab.team_id,
    )
    .await
    .unwrap();
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        claim_code_bundle_gc(
            &pool,
            &candidate,
            Utc::now() - Duration::days(1),
            Utc::now() + Duration::minutes(5),
        ),
    )
    .await
    .expect("GC must release its serving connection after a bounded wait")
    .expect_err("the live storage writer prevents the GC claim");
    assert!(error.is_retryable_transaction_failure());
    assert!(
        matches!(error, StoreError::Database(sqlx::Error::Database(ref db))
        if db.code().as_deref() == Some("55P03"))
    );
    writer.rollback().await.unwrap();
    assert!(claim_code_bundle_gc(
        &pool,
        &candidate,
        Utc::now() - Duration::days(1),
        Utc::now() + Duration::minutes(5),
    )
    .await
    .unwrap()
    .is_some());
}

#[tokio::test]
async fn gc_checks_only_publications_for_the_exact_bundle_revisions() {
    let Some(pool) = connect_pool().await else {
        return;
    };
    let lab = seed_lab(&pool).await;
    let bundle = seed_bundle(&pool, &lab).await;
    sqlx::query!(
        "UPDATE code_bundles SET created_at = now() - interval '2 days' WHERE id = $1",
        bundle.bundle_id
    )
    .execute(&pool)
    .await
    .unwrap();
    // An unrelated repository at the same SHA and this repository at another
    // SHA must not be read or interpreted when deciding this bundle's lifetime.
    for (repo, revision) in [
        (
            "example.test/unrelated".to_string(),
            bundle.commit_sha.clone(),
        ),
        (bundle.repo_url.clone(), "other-revision".to_string()),
    ] {
        sqlx::query!(
            "INSERT INTO published_snapshots (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, scan_errors) \
             VALUES ($1, $2, $3, $4, '{}'::jsonb, '{}'::jsonb, '[]'::jsonb)",
            Uuid::new_v4(), lab.lab_id, repo, revision,
        ).execute(&pool).await.unwrap();
    }
    let claim = claim_code_bundle_gc(
        &pool,
        &CodeBundleGcCandidate {
            lab_id: lab.lab_id,
            content_hash: bundle.content_hash,
        },
        Utc::now() - Duration::days(1),
        Utc::now() + Duration::minutes(5),
    )
    .await
    .expect("unrelated payloads must not participate in retention");
    assert!(claim.is_some());
}
