//! Focused PG coverage for canonical attachment publication.
//!
//! Sessions are shared, while attachments, branch selection, and endpoint
//! preference are caller-owned. Publication therefore claims one user's exact
//! attachment, authoring context, and binding, then atomically advances the shared
//! published branch head and immutable discovery snapshot.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use athena_core_control::workflow_model::executable_test_support as xt;
use std::collections::BTreeMap;

use athena_core_control::{
    discovery_model::{
        AuthoredResourceSpec, BlockConfigEntry, BlockEnvironment, BlockRegistry, DiscoveredBlock,
        ExecutionBackend, NativeDiscoverySnapshot, BLOCK_CONFIG_CODEC, BLOCK_CONFIG_MEDIA_TYPE,
        BLOCK_CONFIG_SCHEMA_URI, REGISTRY_REVISION_V2,
    },
    logical_value::{EncodedValue, EncodedValueBody},
    AttachmentSourceRevision, RunAttachmentSelectionFence, RunLaunchSource, RunStatus,
};
use athena_core_control_service::store::session_attachment_mutations::cap_attachment_mutation_claim_lease;
use athena_core_control_service::store::session_attachments::{
    abandon_claimed_publication, claim_visible_publication_surface,
    finalize_published_head_and_start_preparing_run, finalize_published_head_with_snapshot,
    finalize_reconciled_head, published_revision_is_runnable, PublicationOperation,
};
use athena_core_control_service::store::storage_usage::StorageAdmissionPolicy;
use athena_core_control_service::store::{
    PgCoreControlStore, PreparedRunAdmission, PreparingRunCreate, PreparingRunFinalization,
    StoreError,
};
use chrono::Duration;
use serde_json::{json, Value};
use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

fn authorization(
) -> &'static athena_core_control_service::store::authorization::AuthorizationService {
    static AUTHORIZATION: std::sync::OnceLock<
        athena_core_control_service::store::authorization::AuthorizationService,
    > = std::sync::OnceLock::new();
    AUTHORIZATION.get_or_init(Default::default)
}

const ACTOR_GENERATION: i64 = 31;
const PEER_GENERATION: i64 = 32;

#[derive(Clone)]
struct Seed {
    lab_id: Uuid,
    actor_user_id: Uuid,
    peer_user_id: Uuid,
    session_id: Uuid,
    attachment_id: Uuid,
    peer_attachment_id: Uuid,
    actor_context_id: Uuid,
    peer_context_id: Uuid,
    actor_endpoint_id: Uuid,
    actor_binding_id: Uuid,
    peer_binding_id: Uuid,
    workspace_id: Uuid,
    repo_id: String,
    repo_url: String,
    prior_published_head: String,
    actor_head: String,
    peer_head: String,
}

async fn connect() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .expect("connect attachment publication database"),
    )
}

async fn seed_endpoint(
    pool: &PgPool,
    compute_pool_id: Uuid,
    user_id: Uuid,
    workspace_id: Uuid,
    authoring_context_id: Uuid,
    generation: i64,
    head_sha: &str,
    label: &str,
) -> (Uuid, Uuid) {
    let endpoint_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_endpoints \
             (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, \
              machine_id, launch_id, name, status, telemetry_json, connected_at, \
              last_heartbeat_at, connection_owner_id, connection_generation, \
              connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'daemon', $4, $5, $6, 'connected', \
                 '{}'::jsonb, now(), now(), $7, $8, now() + interval '10 minutes')",
        endpoint_id,
        compute_pool_id,
        user_id,
        format!("publication-{label}-{endpoint_id}"),
        Uuid::new_v4(),
        format!("publication-{label}"),
        Uuid::new_v4(),
        generation
    )
    .execute(pool)
    .await
    .expect("seed compute endpoint");
    sqlx::query!(
        "INSERT INTO compute_endpoint_repository_mounts \
             (id, compute_endpoint_id, workspace_id, local_path, canonical_remote_name) \
         VALUES ($1, $2, $3, $4, 'origin')",
        Uuid::new_v4(),
        endpoint_id,
        workspace_id,
        format!("/repos/{label}")
    )
    .execute(pool)
    .await
    .expect("seed repository mount");

    let binding_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, \
              binding_kind, binding_state, materialized_path) \
         VALUES ($1, $2, $3, $4, 'managed_worktree', 'active', $5)",
        binding_id,
        authoring_context_id,
        endpoint_id,
        workspace_id,
        format!("/worktrees/{label}")
    )
    .execute(pool)
    .await
    .expect("seed materialization binding");
    sqlx::query!(
        "INSERT INTO context_materialization_observations \
             (materialization_binding_id, authoring_context_id, connection_generation, \
              observed_head_sha, observed_is_dirty, last_seen_at) \
         VALUES ($1, $2, $3, $4, false, now())",
        binding_id,
        authoring_context_id,
        generation,
        head_sha
    )
    .execute(pool)
    .await
    .expect("seed materialization observation");
    (endpoint_id, binding_id)
}

async fn seed(pool: &PgPool) -> Seed {
    let unique = Uuid::new_v4().simple().to_string();
    let actor_user_id = Uuid::new_v4();
    let peer_user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let workspace_id = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let attachment_id = Uuid::new_v4();
    let peer_attachment_id = Uuid::new_v4();
    let actor_context_id = Uuid::new_v4();
    let peer_context_id = Uuid::new_v4();
    let compute_pool_id = Uuid::new_v4();
    let repo_id = format!("example.test/{unique}");
    let repo_url = format!("https://{repo_id}.git");
    let prior_published_head = "a".repeat(40);
    let actor_head = "b".repeat(40);
    let peer_head = "c".repeat(40);

    for (user_id, label) in [(actor_user_id, "actor"), (peer_user_id, "peer")] {
        test_support::seed_user_with_personal_team(
            pool,
            user_id,
            format!("publication-{label}-{unique}@example.test"),
        )
        .await;
    }
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) \
         VALUES ($1, 'Publication', $2)",
        team_id,
        format!("publication-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed team");
    sqlx::query!(
        "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) \
         VALUES ($1, $2, 0) ON CONFLICT (team_id) DO NOTHING",
        Uuid::new_v4(),
        team_id,
    )
    .execute(pool)
    .await
    .expect("seed canonical team storage usage");
    for user_id in [actor_user_id, peer_user_id] {
        sqlx::query!(
            "INSERT INTO team_members (id, team_id, user_id, role) \
             VALUES ($1, $2, $3, 'member')",
            Uuid::new_v4(),
            team_id,
            user_id
        )
        .execute(pool)
        .await
        .expect("seed team member");
    }
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, 'Publication', $4, 'main')",
        lab_id,
        actor_user_id,
        team_id,
        format!("publication-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed lab");
    for user_id in [actor_user_id, peer_user_id] {
        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role) \
             VALUES ($1, $2, $3, 'editor')",
            Uuid::new_v4(),
            lab_id,
            user_id
        )
        .execute(pool)
        .await
        .expect("seed lab member");
    }
    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url) \
         VALUES ($1, $2, 'repo', $3)",
        workspace_id,
        lab_id,
        &repo_url
    )
    .execute(pool)
    .await
    .expect("seed workspace");
    for (context_id, branch_name) in [
        (actor_context_id, "main"),
        (peer_context_id, "feature/peer"),
    ] {
        sqlx::query!(
            "INSERT INTO authoring_contexts \
                 (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
             VALUES ($1, $2, $3, $4, $5, $6, $6)",
            context_id,
            lab_id,
            workspace_id,
            &repo_id,
            &repo_url,
            branch_name
        )
        .execute(pool)
        .await
        .expect("seed authoring context");
        sqlx::query!(
            "INSERT INTO authoring_context_verification_states \
                 (id, authoring_context_id) VALUES ($1, $2)",
            Uuid::new_v4(),
            context_id
        )
        .execute(pool)
        .await
        .expect("seed verification state");
    }
    sqlx::query!(
        "INSERT INTO published_branch_heads \
             (id, lab_id, repo_id, branch_name, commit_sha) \
         VALUES ($1, $2, $3, 'main', $4)",
        Uuid::new_v4(),
        lab_id,
        &repo_id,
        &prior_published_head
    )
    .execute(pool)
    .await
    .expect("seed published head");
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, total_cost_microusd) \
         VALUES ($1, $2, $3, 'Shared publication', 0, 0, 0, 0)",
        session_id,
        lab_id,
        actor_user_id
    )
    .execute(pool)
    .await
    .expect("seed shared session");
    for user_id in [actor_user_id, peer_user_id] {
        sqlx::query!(
            "INSERT INTO session_user_states \
                 (id, session_id, user_id) \
             VALUES ($1, $2, $3)",
            Uuid::new_v4(),
            session_id,
            user_id
        )
        .execute(pool)
        .await
        .expect("seed session user state");
    }
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'personal', $3, 'publication', '{}'::jsonb)",
        compute_pool_id,
        lab_id,
        actor_user_id
    )
    .execute(pool)
    .await
    .expect("seed compute pool");
    let (actor_endpoint_id, actor_binding_id) = seed_endpoint(
        pool,
        compute_pool_id,
        actor_user_id,
        workspace_id,
        actor_context_id,
        ACTOR_GENERATION,
        &actor_head,
        "actor",
    )
    .await;
    let (peer_endpoint_id, peer_binding_id) = seed_endpoint(
        pool,
        compute_pool_id,
        actor_user_id,
        workspace_id,
        peer_context_id,
        PEER_GENERATION,
        &peer_head,
        "peer",
    )
    .await;
    for (private_attachment_id, user_id, context_id, endpoint_id) in [
        (
            attachment_id,
            actor_user_id,
            actor_context_id,
            actor_endpoint_id,
        ),
        (
            peer_attachment_id,
            peer_user_id,
            peer_context_id,
            peer_endpoint_id,
        ),
    ] {
        sqlx::query!(
            "INSERT INTO session_attachments \
                 (id, session_id, user_id, workspace_id, position, seed_branch_name, \
                  selected_authoring_context_id, preferred_compute_endpoint_id) \
             VALUES ($1, $2, $3, $4, 0, 'main', $5, $6)",
            private_attachment_id,
            session_id,
            user_id,
            workspace_id,
            context_id,
            endpoint_id
        )
        .execute(pool)
        .await
        .expect("seed private attachment");
    }

    Seed {
        lab_id,
        actor_user_id,
        peer_user_id,
        session_id,
        attachment_id,
        peer_attachment_id,
        actor_context_id,
        peer_context_id,
        actor_endpoint_id,
        actor_binding_id,
        peer_binding_id,
        workspace_id,
        repo_id,
        repo_url,
        prior_published_head,
        actor_head,
        peer_head,
    }
}

fn discovery(_head_sha: &str) -> NativeDiscoverySnapshot {
    NativeDiscoverySnapshot::try_new(
        BlockRegistry::try_new(REGISTRY_REVISION_V2, Vec::new(), Vec::new())
            .expect("empty registry"),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        BTreeMap::from([("python".to_string(), "0.1.0".to_string())]),
    )
    .expect("valid test discovery")
}

fn container_discovery(backend: ExecutionBackend) -> NativeDiscoverySnapshot {
    let block_key = "blocks/step.py:step";
    NativeDiscoverySnapshot::try_new(
        BlockRegistry::try_new(
            REGISTRY_REVISION_V2,
            vec![DiscoveredBlock {
                block_key: block_key.to_owned(),
                name: "step".to_owned(),
                inputs: Vec::new(),
                outputs: Vec::new(),
                config_ref: None,
                secrets: Vec::new(),
                environment: BlockEnvironment {
                    image: None,
                    image_spec: None,
                    executable: vec!["python".to_owned()],
                    resources: AuthoredResourceSpec::default(),
                    backends: vec![backend],
                    environment_variables: Vec::new(),
                },
                description: None,
                language: "python".to_owned(),
            }],
            Vec::new(),
        )
        .expect("container registry"),
        vec![BlockConfigEntry {
            block_key: block_key.to_owned(),
            config: EncodedValue {
                codec: BLOCK_CONFIG_CODEC.to_owned(),
                body: EncodedValueBody::InlineBytes(b"{}".to_vec()),
                media_type: Some(BLOCK_CONFIG_MEDIA_TYPE.to_owned()),
                schema_uri: Some(BLOCK_CONFIG_SCHEMA_URI.to_owned()),
            },
            is_composed: false,
        }],
        Vec::new(),
        Vec::new(),
        BTreeMap::from([("python".to_owned(), "0.1.0".to_owned())]),
    )
    .expect("valid container discovery")
}

#[tokio::test]
async fn another_user_cannot_claim_private_attachment_publication_or_reconcile() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;

    for operation in [
        PublicationOperation::Publish,
        PublicationOperation::Reconcile,
    ] {
        let error = claim_visible_publication_surface(
            &pool,
            authorization(),
            seed.lab_id,
            seed.session_id,
            seed.peer_user_id,
            seed.attachment_id,
            operation,
            Duration::seconds(60),
        )
        .await
        .expect_err("another user's attachment must be indistinguishable from missing");
        assert!(matches!(
            error,
            StoreError::NotFound {
                entity: "Session attachment",
                id,
            } if id == seed.attachment_id
        ));
    }
}

#[tokio::test]
async fn unresolved_publication_claim_can_be_bounded_without_completing_it() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let claimed = claim_visible_publication_surface(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.actor_user_id,
        seed.attachment_id,
        PublicationOperation::Publish,
        Duration::seconds(240),
    )
    .await
    .expect("claim publication");

    cap_attachment_mutation_claim_lease(&pool, claimed.claim, Duration::seconds(15))
        .await
        .expect("bound unresolved publication claim");

    let bounded: (String, bool, bool, bool) = athena_core_control_service::query_as_checked!(
        "SELECT status, \
                lease_expires_at > now(), \
                lease_expires_at <= now() + interval '16 seconds', \
                completed_at IS NULL \
         FROM session_attachment_mutation_claims WHERE id = $1",
        claimed.claim.id,
    )
    .fetch_one(&pool)
    .await
    .expect("bounded mutation claim");
    assert_eq!(bounded.0, "active");
    assert!(bounded.1);
    assert!(bounded.2);
    assert!(bounded.3);

    abandon_claimed_publication(&pool, &claimed)
        .await
        .expect("release bounded publication claim");
}

#[tokio::test]
async fn publication_finalizes_the_actors_exact_selection_and_immutable_snapshot() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let claimed = claim_visible_publication_surface(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.actor_user_id,
        seed.attachment_id,
        PublicationOperation::Publish,
        Duration::seconds(60),
    )
    .await
    .expect("claim actor publication");
    assert_eq!(claimed.claim.authoring_context_id, seed.actor_context_id);
    assert_eq!(claimed.materialization_binding_id, seed.actor_binding_id);
    assert_eq!(claimed.compute_endpoint_id, seed.actor_endpoint_id);
    assert_eq!(claimed.head_sha.as_deref(), Some(seed.actor_head.as_str()));
    assert_eq!(
        claimed.published_head_sha.as_deref(),
        Some(seed.prior_published_head.as_str())
    );

    finalize_published_head_with_snapshot(
        &pool,
        &claimed,
        &seed.actor_head,
        &discovery(&seed.actor_head),
    )
    .await
    .expect("finalize publication");

    let published_head: String = sqlx::query_scalar!(
        "SELECT commit_sha FROM published_branch_heads \
         WHERE lab_id = $1 AND repo_id = $2 AND branch_name = 'main'",
        seed.lab_id,
        &seed.repo_id
    )
    .fetch_one(&pool)
    .await
    .expect("published branch head");
    assert_eq!(published_head, seed.actor_head);
    let snapshot: Value = sqlx::query_scalar!(
        "SELECT discovery_payload FROM published_snapshots \
         WHERE lab_id = $1 AND repo_id = $2 AND commit_sha = $3",
        seed.lab_id,
        &seed.repo_id,
        &seed.actor_head
    )
    .fetch_one(&pool)
    .await
    .expect("immutable published snapshot");
    let admitted_snapshot = NativeDiscoverySnapshot::from_storage_json(&snapshot)
        .expect("published snapshot is the private native storage projection");
    assert!(admitted_snapshot.registry.blocks.is_empty());
    assert!(snapshot.pointer("/snapshot/registry/workspace").is_none());

    let actor_observation: (Option<String>, bool, Option<String>) =
        athena_core_control_service::query_as_checked!(
            "SELECT observed_head_sha, observed_is_dirty, last_discovered_sha \
         FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
            seed.actor_binding_id
        )
        .fetch_one(&pool)
        .await
        .expect("actor observation");
    assert_eq!(
        actor_observation,
        (
            Some(seed.actor_head.clone()),
            false,
            Some(seed.actor_head.clone())
        )
    );
    let peer_observation: (Option<String>, bool, Option<String>) =
        athena_core_control_service::query_as_checked!(
            "SELECT observed_head_sha, observed_is_dirty, last_discovered_sha \
         FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
            seed.peer_binding_id
        )
        .fetch_one(&pool)
        .await
        .expect("peer observation");
    assert_eq!(
        peer_observation,
        (Some(seed.peer_head.clone()), false, None)
    );
    let verification: Option<String> = sqlx::query_scalar!(
        "SELECT last_verified_snapshot_commit_sha \
         FROM authoring_context_verification_states WHERE authoring_context_id = $1",
        seed.actor_context_id
    )
    .fetch_one(&pool)
    .await
    .expect("actor verification");
    assert_eq!(verification, Some(seed.actor_head.clone()));
    let actor_state: (Uuid, Option<Uuid>, i32) = athena_core_control_service::query_as_checked!(
        "SELECT selected_authoring_context_id, preferred_compute_endpoint_id, version \
         FROM session_attachments \
         WHERE id = $1 AND user_id = $2",
        seed.attachment_id,
        seed.actor_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("actor selection");
    assert_eq!(
        actor_state,
        (seed.actor_context_id, Some(seed.actor_endpoint_id), 1)
    );
    let peer_selection: Uuid = sqlx::query_scalar!(
        "SELECT selected_authoring_context_id FROM session_attachments \
         WHERE id = $1 AND user_id = $2",
        seed.peer_attachment_id,
        seed.peer_user_id
    )
    .fetch_one(&pool)
    .await
    .expect("peer selection");
    assert_eq!(peer_selection, seed.peer_context_id);
}

#[tokio::test]
async fn container_publication_succeeds_without_a_code_bundle() {
    let Some(pool) = connect().await else { return };

    for backend in [ExecutionBackend::Docker, ExecutionBackend::Kubernetes] {
        let seed = seed(&pool).await;
        let claimed = claim_visible_publication_surface(
            &pool,
            authorization(),
            seed.lab_id,
            seed.session_id,
            seed.actor_user_id,
            seed.attachment_id,
            PublicationOperation::Publish,
            Duration::seconds(60),
        )
        .await
        .expect("claim container publication");
        finalize_published_head_with_snapshot(
            &pool,
            &claimed,
            &seed.actor_head,
            &container_discovery(backend),
        )
        .await
        .expect("container publication no longer requires a pre-uploaded code bundle");

        let published_head: String = sqlx::query_scalar!(
            "SELECT commit_sha FROM published_branch_heads \
             WHERE lab_id = $1 AND repo_id = $2 AND branch_name = 'main'",
            seed.lab_id,
            &seed.repo_id
        )
        .fetch_one(&pool)
        .await
        .expect("updated published head");
        assert_eq!(published_head, seed.actor_head);
        let snapshot_exists: bool = sqlx::query_scalar!(
            "SELECT EXISTS(SELECT 1 FROM published_snapshots \
             WHERE lab_id = $1 AND repo_id = $2 AND commit_sha = $3) AS \"value!\"",
            seed.lab_id,
            &seed.repo_id,
            &seed.actor_head
        )
        .fetch_one(&pool)
        .await
        .expect("container snapshot existence");
        assert!(snapshot_exists);
    }
}

#[tokio::test]
async fn published_container_snapshot_is_valid_independently_of_code_bundle() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let snapshot = container_discovery(ExecutionBackend::Docker);
    let payload = snapshot
        .to_storage_json()
        .expect("container discovery storage payload");
    sqlx::query!(
        "INSERT INTO published_snapshots \
             (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, \
              sdk_versions, scan_errors, created_at) \
         VALUES ($1, $2, $3, $4, $5, $5, $6, $7, now())",
        Uuid::new_v4(),
        seed.lab_id,
        &seed.repo_id,
        &seed.actor_head,
        &payload,
        serde_json::to_value(&snapshot.sdk_versions).expect("SDK versions"),
        serde_json::to_value(&snapshot.issues).expect("scan issues"),
    )
    .execute(&pool)
    .await
    .expect("seed historical container snapshot");

    assert!(
        published_revision_is_runnable(&pool, seed.lab_id, &seed.repo_id, &seed.actor_head,)
            .await
            .expect("check snapshot without bundle")
    );

    sqlx::query!(
        "INSERT INTO code_bundles \
             (id, lab_id, repo_url, commit_sha, storage_key, content_hash, size_bytes) \
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
        Uuid::new_v4(),
        seed.lab_id,
        &seed.repo_id,
        &seed.actor_head,
        format!("code-bundles/{}.tar.gz", Uuid::new_v4()),
        "b".repeat(64),
        42_i64,
    )
    .execute(&pool)
    .await
    .expect("seed exact code bundle");

    assert!(
        published_revision_is_runnable(&pool, seed.lab_id, &seed.repo_id, &seed.actor_head,)
            .await
            .expect("check runnable container snapshot")
    );
}

#[tokio::test]
async fn published_snapshot_rejects_different_content_for_the_same_revision() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let first_claim = claim_visible_publication_surface(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.actor_user_id,
        seed.attachment_id,
        PublicationOperation::Publish,
        Duration::seconds(60),
    )
    .await
    .expect("claim initial publication");
    finalize_published_head_with_snapshot(
        &pool,
        &first_claim,
        &seed.actor_head,
        &discovery(&seed.actor_head),
    )
    .await
    .expect("persist initial immutable snapshot");

    let retry_claim = claim_visible_publication_surface(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.actor_user_id,
        seed.attachment_id,
        PublicationOperation::Publish,
        Duration::seconds(60),
    )
    .await
    .expect("claim repeated publication");
    let mut conflicting_discovery = discovery(&seed.actor_head);
    conflicting_discovery
        .sdk_versions
        .insert("python".to_string(), "9.9.9".to_string());
    let error = finalize_published_head_with_snapshot(
        &pool,
        &retry_claim,
        &seed.actor_head,
        &conflicting_discovery,
    )
    .await
    .expect_err("the same revision cannot be rewritten with different discovery");
    match error {
        StoreError::Conflict(message) => assert!(
            message.contains("different immutable content"),
            "unexpected immutable snapshot conflict: {message}"
        ),
        other => panic!("expected immutable snapshot conflict, got {other}"),
    }

    let stored: (Value, Value, i64) = athena_core_control_service::query_as_checked!(
        "SELECT discovery_payload, sdk_versions, \
                (SELECT count(*) FROM published_snapshots matching \
                 WHERE matching.lab_id = snapshot.lab_id \
                   AND matching.repo_id = snapshot.repo_id \
                   AND matching.commit_sha = snapshot.commit_sha) \
         FROM published_snapshots snapshot \
         WHERE lab_id = $1 AND repo_id = $2 AND commit_sha = $3",
        seed.lab_id,
        &seed.repo_id,
        &seed.actor_head
    )
    .fetch_one(&pool)
    .await
    .expect("read immutable published snapshot");
    let stored_snapshot = NativeDiscoverySnapshot::from_storage_json(&stored.0)
        .expect("stored snapshot remains admitted");
    assert!(stored_snapshot.registry.workflows.is_empty());
    assert_eq!(
        stored_snapshot.sdk_versions,
        BTreeMap::from([("python".to_string(), "0.1.0".to_string())])
    );
    assert_eq!(stored.1, json!({"python": "0.1.0"}));
    assert_eq!(stored.2, 1);

    abandon_claimed_publication(&pool, &retry_claim)
        .await
        .expect("release rejected retry claim");
}

#[tokio::test]
async fn publish_and_run_finalization_is_atomic_and_replayable() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let store = PgCoreControlStore::new(pool.clone());
    let preparing_source = RunLaunchSource::Attachment {
        attachment_id: seed.attachment_id,
        workspace_id: seed.workspace_id,
        authoring_context_id: seed.actor_context_id,
        repo_id: seed.repo_id.clone(),
        repo_url: seed.repo_url.clone(),
        branch_name: "main".to_string(),
        revision: AttachmentSourceRevision::Preparing {
            observed_head_sha: seed.actor_head.clone(),
            is_dirty: false,
        },
    };
    let root_selection_fence = RunAttachmentSelectionFence {
        attachment_id: seed.attachment_id,
        selected_authoring_context_id: seed.actor_context_id,
        selection_version: 1,
    };
    let reserved = store
        .create_preparing_run(
            &format!("reserve-{}", Uuid::new_v4()),
            PreparingRunCreate {
                lab_id: seed.lab_id,
                experiment_id: None,
                principal_user_id: seed.actor_user_id,
                principal_credential_id: None,
                authority: athena_core_control::AgentAuthority::Owner,
                launch_source: preparing_source,
                root_selection_fence: Some(root_selection_fence),
                name: Some("atomic publication".to_string()),
                workflow_key: "publication:workflow".to_string(),
                launch_session_id: Some(seed.session_id),
                launch_transcript_id: None,
                wake_transcript_seed: None,
                admission: PreparedRunAdmission {
                    max_concurrent_runs_for_team: i64::MAX,
                    storage_policy: StorageAdmissionPolicy::hard_cap(i64::MAX)
                        .expect("unbounded test storage"),
                },
                gates: Vec::new(),
                preparation_snapshot: serde_json::json!({"version": 1}),
                launch_command: None,
            },
        )
        .await
        .expect("reserve preparing run");
    let claimed = claim_visible_publication_surface(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.actor_user_id,
        seed.attachment_id,
        PublicationOperation::Publish,
        Duration::seconds(60),
    )
    .await
    .expect("claim publish-and-run publication");
    let final_source = RunLaunchSource::Attachment {
        attachment_id: seed.attachment_id,
        workspace_id: seed.workspace_id,
        authoring_context_id: seed.actor_context_id,
        repo_id: seed.repo_id.clone(),
        repo_url: seed.repo_url.clone(),
        branch_name: "main".to_string(),
        revision: AttachmentSourceRevision::Published {
            commit_sha: seed.actor_head.clone(),
        },
    };
    let finalization = PreparingRunFinalization {
        launch_source: final_source,
        root_selection_fence: Some(root_selection_fence),
        workflow_key: "publication:workflow".to_string(),
        compiled_plan: {
            let mut plan = xt::workflow(std::collections::BTreeMap::new());
            plan.root_code_ref = serde_json::from_value(serde_json::json!({
                "repo_url": seed.repo_url.clone(),
                "commit_sha": seed.actor_head.clone(),
            }))
            .unwrap();
            plan.root_code_ref = athena_core_control::cross_repo::CodeRef::try_new(
                &plan.root_code_ref.repo_url,
                &plan.root_code_ref.commit_sha,
            )
            .unwrap();
            plan
        },
        initial_attempts: Vec::new(),
    };
    let finalize_request_id = format!("finalize-{}", Uuid::new_v4());
    let invalid_discovery = NativeDiscoverySnapshot {
        registry: BlockRegistry {
            registry_revision: 0,
            blocks: Vec::new(),
            workflows: Vec::new(),
        },
        block_configs: Vec::new(),
        inspectors: Vec::new(),
        issues: Vec::new(),
        sdk_versions: BTreeMap::new(),
    };

    finalize_published_head_and_start_preparing_run(
        &pool,
        &claimed,
        &seed.actor_head,
        &invalid_discovery,
        &finalize_request_id,
        reserved.run_id,
        finalization.clone(),
    )
    .await
    .expect_err("invalid staged discovery must roll back every run and publication write");

    let rolled_back_status: String =
        sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1", reserved.run_id)
            .fetch_one(&pool)
            .await
            .expect("rolled-back run status");
    assert_eq!(rolled_back_status, "preparing");
    let rolled_back_plan_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM compiled_execution_plans WHERE run_id = $1",
        reserved.run_id
    )
    .fetch_one(&pool)
    .await
    .expect("rolled-back plan count");
    assert_eq!(rolled_back_plan_count, 0);
    let rolled_back_head: String = sqlx::query_scalar!(
        "SELECT commit_sha FROM published_branch_heads \
         WHERE lab_id = $1 AND repo_id = $2 AND branch_name = 'main'",
        seed.lab_id,
        &seed.repo_id
    )
    .fetch_one(&pool)
    .await
    .expect("rolled-back branch head");
    assert_eq!(rolled_back_head, seed.prior_published_head);

    let finalized = finalize_published_head_and_start_preparing_run(
        &pool,
        &claimed,
        &seed.actor_head,
        &discovery(&seed.actor_head),
        &finalize_request_id,
        reserved.run_id,
        finalization.clone(),
    )
    .await
    .expect("atomically finalize publication and run");
    assert_eq!(
        store.get_run_status(finalized.run_id).await.unwrap(),
        RunStatus::Running
    );
    assert!(!finalized.idempotent_replay);

    let replay = finalize_published_head_and_start_preparing_run(
        &pool,
        &claimed,
        &seed.actor_head,
        &discovery(&seed.actor_head),
        &finalize_request_id,
        reserved.run_id,
        finalization,
    )
    .await
    .expect("replay committed atomic finalization without a live claim");
    assert!(replay.idempotent_replay);
    assert!(replay.notification.is_none());

    let committed: (String, i64, bool, String) = athena_core_control_service::query_as_checked!(
        "SELECT runs.status, \
                (SELECT count(*) FROM compiled_execution_plans plan \
                 WHERE plan.run_id = runs.id), \
                EXISTS(SELECT 1 FROM published_snapshots snapshot \
                       WHERE snapshot.lab_id = runs.lab_id \
                         AND snapshot.repo_id = $2 AND snapshot.commit_sha = $3), \
                (SELECT commit_sha FROM published_branch_heads head \
                 WHERE head.lab_id = runs.lab_id AND head.repo_id = $2 \
                   AND head.branch_name = 'main') \
         FROM runs WHERE runs.id = $1",
        reserved.run_id,
        &seed.repo_id,
        &seed.actor_head
    )
    .fetch_one(&pool)
    .await
    .expect("committed publication and run facts");
    assert_eq!(
        committed,
        ("running".to_string(), 1, true, seed.actor_head.clone())
    );
}

#[tokio::test]
async fn publication_cas_never_rewinds_a_newer_branch_pointer() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let claimed = claim_visible_publication_surface(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.actor_user_id,
        seed.attachment_id,
        PublicationOperation::Publish,
        Duration::seconds(60),
    )
    .await
    .expect("claim actor publication");
    let concurrent_head = "d".repeat(40);
    sqlx::query!(
        "UPDATE published_branch_heads SET commit_sha = $1, updated_at = now() \
         WHERE lab_id = $2 AND repo_id = $3 AND branch_name = 'main'",
        &concurrent_head,
        seed.lab_id,
        &seed.repo_id
    )
    .execute(&pool)
    .await
    .expect("advance published branch concurrently");

    let error = finalize_published_head_with_snapshot(
        &pool,
        &claimed,
        &seed.actor_head,
        &discovery(&seed.actor_head),
    )
    .await
    .expect_err("stale publication must not rewind branch");
    assert!(matches!(error, StoreError::Conflict(_)));
    let published_head: String = sqlx::query_scalar!(
        "SELECT commit_sha FROM published_branch_heads \
         WHERE lab_id = $1 AND repo_id = $2 AND branch_name = 'main'",
        seed.lab_id,
        &seed.repo_id
    )
    .fetch_one(&pool)
    .await
    .expect("concurrent published head");
    assert_eq!(published_head, concurrent_head);
    let snapshot_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM published_snapshots \
         WHERE lab_id = $1 AND repo_id = $2 AND commit_sha = $3",
        seed.lab_id,
        &seed.repo_id,
        &seed.actor_head
    )
    .fetch_one(&pool)
    .await
    .expect("snapshot count");
    assert_eq!(snapshot_count, 0);
    abandon_claimed_publication(&pool, &claimed)
        .await
        .expect("release rejected publication claim");
}

#[tokio::test]
async fn reconcile_updates_only_the_claimed_binding_observation() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    sqlx::query!(
        "UPDATE context_materialization_observations \
         SET observed_is_dirty = true WHERE materialization_binding_id = $1",
        seed.actor_binding_id
    )
    .execute(&pool)
    .await
    .expect("mark selected binding dirty");
    let claimed = claim_visible_publication_surface(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.actor_user_id,
        seed.attachment_id,
        PublicationOperation::Reconcile,
        Duration::seconds(60),
    )
    .await
    .expect("claim actor reconcile");
    assert_eq!(claimed.claim.authoring_context_id, seed.actor_context_id);
    assert_eq!(claimed.materialization_binding_id, seed.actor_binding_id);

    finalize_reconciled_head(&pool, &claimed, &seed.prior_published_head)
        .await
        .expect("finalize reconcile");
    let actor_observation: (Option<String>, bool) = athena_core_control_service::query_as_checked!(
        "SELECT observed_head_sha, observed_is_dirty \
         FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
        seed.actor_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("actor observation");
    assert_eq!(
        actor_observation,
        (Some(seed.prior_published_head.clone()), false)
    );
    let peer_observation: (Option<String>, bool) = athena_core_control_service::query_as_checked!(
        "SELECT observed_head_sha, observed_is_dirty \
         FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
        seed.peer_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("peer observation");
    assert_eq!(peer_observation, (Some(seed.peer_head), false));
}
