//! Canonical owner-scoped attachment selection and placement.
//!
//! These tests exercise only the unified model: shared sessions, private
//! user-owned attachments, canonical authoring contexts, and endpoint-local
//! bindings.
//! They skip when `ATHENA_TEST_DATABASE_URL` is unavailable.

#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;
use test_support::select_attachment_authoring_context;

use athena_core_control::authoring_placement::choose_new_authoring_target;
use athena_core_control::discovery_model::{
    BlockRegistry, ExecutionBackend, NativeDiscoverySnapshot, REGISTRY_REVISION_V2,
};
use athena_core_control_service::store::authoring_context::{
    apply_compute_endpoint_topology, has_released_repository_root_binding,
    ApplyComputeEndpointHeartbeat, ApplyComputeEndpointTopology,
    ComputeEndpointRepositoryMountInput, HeartbeatMaterializationApply,
};
use athena_core_control_service::store::compute_endpoints::ComputeEndpointBackendRegistration;
use athena_core_control_service::store::session_api_authority::SessionApiPrincipal;
use athena_core_control_service::store::session_attachment_mutations::{
    abandon_attachment_mutation_claim, claim_visible_attachment_mutation,
    claim_visible_attachment_selection_mutation, complete_attachment_mutation_claim,
};
use athena_core_control_service::store::session_attachments::surface_availability::{
    RunAvailability, SurfaceBlockReason,
};
use athena_core_control_service::store::session_attachments::{
    abandon_claimed_discovery_surface, abort_attachment_placement, add_public_session_repos,
    attachment_availability_decision, attachment_projection_payload,
    claim_or_follow_visible_pinned_discovery_surface, delete_session_attachment,
    effective_authoring_context_id, finalize_attachment_placement,
    list_session_attachment_discovery_projections, persist_claimed_discovery_observation,
    persist_claimed_materialization_observation, resolve_attachment_availability_selection_tx,
    resolve_attachment_run_source, resolve_attachment_run_source_for_route,
    resolve_attachment_runtime_surface, resolve_attachment_selection,
    resolve_authoring_context_binding_surface, resolve_authoring_context_durable_preferred_surface,
    set_attachment_preferred_compute_endpoint_tx, upsert_materialization_binding_observation_tx,
    wait_claim_visible_discovery_surface_for_context, AddPublicSessionRepos,
    AddPublicSessionReposOutcome, AttachmentPlacementObservation, AttachmentPlacementPolicy,
    ClaimedLiveObservationSurface, ObservedDiscoverySurface, ObservedMaterializationSurface,
    PinnedDiscoveryAdmission, SelectAttachmentAuthoringContext, SessionAttachmentAdmissionInput,
};
use athena_core_control_service::store::session_authoring_placement::{
    authoring_placement_scope, eligible_authoring_endpoint_mounts,
    new_authoring_placement_candidates_tx, select_authoring_placement_target,
    set_session_authoring_pool, AuthoringPlacementTarget, AuthoringPlacementTargetKind,
    SetSessionAuthoringPool,
};
use athena_core_control_service::store::session_lifecycle::{
    lock_active_session, lock_active_session_attachment,
};
use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use chrono::Duration;
use sqlx::{
    postgres::{PgConnectOptions, PgPoolOptions},
    PgPool,
};
use std::{collections::BTreeMap, str::FromStr, time::Duration as StdDuration};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

fn authorization(
) -> &'static athena_core_control_service::store::authorization::AuthorizationService {
    static AUTHORIZATION: std::sync::OnceLock<
        athena_core_control_service::store::authorization::AuthorizationService,
    > = std::sync::OnceLock::new();
    AUTHORIZATION.get_or_init(Default::default)
}

#[path = "session_attachment_placement/message_attachments.rs"]
mod message_attachments;
mod model_route_fixture;
use model_route_fixture::seed_model_route;

const SOURCE_GENERATION: i64 = 11;
const TARGET_GENERATION: i64 = 12;

fn empty_discovery_snapshot() -> NativeDiscoverySnapshot {
    NativeDiscoverySnapshot::try_new(
        BlockRegistry::try_new(REGISTRY_REVISION_V2, Vec::new(), Vec::new())
            .expect("empty test registry"),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        BTreeMap::new(),
    )
    .expect("empty test discovery snapshot")
}

#[derive(Clone)]
struct Seed {
    lab_id: Uuid,
    user_id: Uuid,
    peer_user_id: Uuid,
    session_id: Uuid,
    workspace_id: Uuid,
    repo_id: String,
    attachment_id: Uuid,
    peer_attachment_id: Uuid,
    main_context_id: Uuid,
    feature_context_id: Uuid,
    source_endpoint_id: Uuid,
    target_endpoint_id: Uuid,
    compute_pool_id: Uuid,
    source_binding_id: Uuid,
    published_head: String,
    model_route_id: Uuid,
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
            .expect("connect placement test database"),
    )
}

async fn connect_named_pool(application_name: &str) -> PgPool {
    let url = std::env::var("ATHENA_TEST_DATABASE_URL").expect("test database URL");
    let options = PgConnectOptions::from_str(&url)
        .expect("parse test database URL")
        .application_name(application_name);
    PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .expect("connect named placement test pool")
}

async fn wait_for_database_lock(pool: &PgPool, application_name: &str) {
    timeout(StdDuration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar!(
                r#"
                SELECT EXISTS (
                    SELECT 1
                    FROM pg_stat_activity
                    WHERE application_name = $1
                      AND wait_event_type = 'Lock'
                ) AS "exists!"
                "#,
                application_name,
            )
            .fetch_one(pool)
            .await
            .expect("inspect attachment lock wait");
            if waiting {
                return;
            }
            sleep(StdDuration::from_millis(10)).await;
        }
    })
    .await
    .expect("attachment database session entered a lock wait");
}

async fn add_repos(
    pool: &PgPool,
    session_id: Uuid,
    user_id: Uuid,
    idempotency_key: &str,
    request_digest: &str,
    attachments: &[SessionAttachmentAdmissionInput],
) -> Result<AddPublicSessionReposOutcome, StoreError> {
    add_public_session_repos(
        pool,
        authorization(),
        AddPublicSessionRepos {
            principal: SessionApiPrincipal::Human { user_id },
            session_id,
            idempotency_key: idempotency_key.to_string(),
            request_digest: request_digest.to_string(),
            attachments: attachments.to_vec(),
        },
    )
    .await
}

async fn seed_endpoint(
    pool: &PgPool,
    compute_pool_id: Uuid,
    user_id: Uuid,
    workspace_id: Uuid,
    generation: i64,
    label: &str,
) -> Uuid {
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
        format!("placement-machine-{label}-{endpoint_id}"),
        Uuid::new_v4(),
        format!("placement-{label}-{endpoint_id}"),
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
    endpoint_id
}

async fn seed_compute_pool(
    pool: &PgPool,
    lab_id: Uuid,
    owner_user_id: Option<Uuid>,
    scope: &str,
    label: &str,
) -> Uuid {
    let compute_pool_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, $3, $4, $5, '{}'::jsonb)",
        compute_pool_id,
        lab_id,
        scope,
        owner_user_id,
        format!("placement-{label}-{compute_pool_id}")
    )
    .execute(pool)
    .await
    .expect("seed compute pool");
    compute_pool_id
}

async fn seed_binding(
    pool: &PgPool,
    context_id: Uuid,
    workspace_id: Uuid,
    endpoint_id: Uuid,
    generation: i64,
    head_sha: &str,
    dirty: bool,
    label: &str,
) -> Uuid {
    let binding_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, \
              binding_kind, binding_state, materialized_path, bound_at) \
         VALUES ($1, $2, $3, $4, 'managed_worktree', 'active', $5, now())",
        binding_id,
        context_id,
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
              observed_head_sha, observed_is_dirty, last_seen_at, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, now(), now(), now())",
        binding_id,
        context_id,
        generation,
        head_sha,
        dirty
    )
    .execute(pool)
    .await
    .expect("seed materialization observation");
    binding_id
}

async fn seed_released_repository_root(
    pool: &PgPool,
    context_id: Uuid,
    workspace_id: Uuid,
    endpoint_id: Uuid,
    label: &str,
) -> Uuid {
    let binding_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, \
              binding_kind, binding_state, materialized_path, bound_at, released_at) \
         VALUES ($1, $2, $3, $4, 'repository_root', 'released', $5, now(), now())",
        binding_id,
        context_id,
        endpoint_id,
        workspace_id,
        format!("/released-roots/{label}/{binding_id}")
    )
    .execute(pool)
    .await
    .expect("seed released repository root");
    binding_id
}

async fn load_new_authoring_candidates(
    pool: &PgPool,
    authoring_context_id: Uuid,
    workspace_id: Uuid,
    compute_endpoint_ids: &[Uuid],
) -> Vec<athena_core_control::authoring_placement::AuthoringPlacementCandidate> {
    let mut tx = pool.begin().await.expect("begin candidate load");
    let candidates = new_authoring_placement_candidates_tx(
        &mut tx,
        authoring_context_id,
        workspace_id,
        compute_endpoint_ids,
    )
    .await
    .expect("load new authoring candidates");
    tx.commit().await.expect("commit candidate load");
    candidates
}

fn candidate_count(
    candidates: &[athena_core_control::authoring_placement::AuthoringPlacementCandidate],
    compute_endpoint_id: Uuid,
) -> Option<u64> {
    candidates
        .iter()
        .find(|candidate| candidate.compute_endpoint_id == compute_endpoint_id)
        .map(|candidate| candidate.active_managed_worktree_binding_count)
}

async fn select_target(
    pool: &PgPool,
    seed: &Seed,
    authoring_context_id: Uuid,
    preferred_compute_endpoint_id: Option<Uuid>,
    connected_endpoint_generations: &[(Uuid, i64)],
) -> Option<AuthoringPlacementTarget> {
    select_authoring_placement_target(
        pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.workspace_id,
        authoring_context_id,
        preferred_compute_endpoint_id,
        connected_endpoint_generations,
    )
    .await
    .expect("select authoring placement target")
    .1
}

async fn seed(pool: &PgPool, source_head: &str, source_dirty: bool) -> Seed {
    let unique = Uuid::new_v4().simple().to_string();
    let user_id = Uuid::new_v4();
    let peer_user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let workspace_id = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let main_context_id = Uuid::new_v4();
    let feature_context_id = Uuid::new_v4();
    let attachment_id = Uuid::new_v4();
    let peer_attachment_id = Uuid::new_v4();
    let compute_pool_id = Uuid::new_v4();
    let published_head = "a".repeat(40);
    let repo_id = format!("example.test/{unique}");

    for (user_id, label) in [(user_id, "actor"), (peer_user_id, "peer")] {
        test_support::seed_user_with_personal_team(
            pool,
            user_id,
            format!("placement-{label}-{unique}@example.test"),
        )
        .await;
    }
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) \
         VALUES ($1, 'Placement', $2)",
        team_id,
        format!("placement-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed team");
    let model_route = seed_model_route(pool, team_id, "anthropic_messages", "placement-test").await;
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, 'Placement', $4, 'main')",
        lab_id,
        user_id,
        team_id,
        format!("placement-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed lab");
    for member_id in [user_id, peer_user_id] {
        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role) \
             VALUES ($1, $2, $3, 'editor')",
            Uuid::new_v4(),
            lab_id,
            member_id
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
        &repo_id
    )
    .execute(pool)
    .await
    .expect("seed workspace");
    for (context_id, branch_name) in [
        (main_context_id, "main"),
        (feature_context_id, "feature/shared"),
    ] {
        sqlx::query!(
            "INSERT INTO authoring_contexts \
                 (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
             VALUES ($1, $2, $3, $4, $5, $6, $6)",
            context_id,
            lab_id,
            workspace_id,
            &repo_id,
            &repo_id,
            branch_name
        )
        .execute(pool)
        .await
        .expect("seed authoring context");
    }
    sqlx::query!(
        "INSERT INTO published_branch_heads \
             (id, lab_id, repo_id, branch_name, commit_sha) \
         VALUES ($1, $2, $3, 'main', $4)",
        Uuid::new_v4(),
        lab_id,
        &repo_id,
        &published_head
    )
    .execute(pool)
    .await
    .expect("seed published head");
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, total_cost_microusd) \
         VALUES ($1, $2, $3, 'Shared placement', 0, 0, 0, 0)",
        session_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed session");
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'personal', $3, 'placement', '{}'::jsonb)",
        compute_pool_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed compute pool");
    let source_endpoint_id = seed_endpoint(
        pool,
        compute_pool_id,
        user_id,
        workspace_id,
        SOURCE_GENERATION,
        "source",
    )
    .await;
    let target_endpoint_id = seed_endpoint(
        pool,
        compute_pool_id,
        user_id,
        workspace_id,
        TARGET_GENERATION,
        "target",
    )
    .await;
    let source_binding_id = seed_binding(
        pool,
        main_context_id,
        workspace_id,
        source_endpoint_id,
        SOURCE_GENERATION,
        source_head,
        source_dirty,
        "source",
    )
    .await;
    for (attachment_id, member_id) in [(attachment_id, user_id), (peer_attachment_id, peer_user_id)]
    {
        sqlx::query!(
            "INSERT INTO session_attachments \
                 (id, session_id, user_id, workspace_id, position, seed_branch_name, \
                  selected_authoring_context_id, preferred_compute_endpoint_id) \
             VALUES ($1, $2, $3, $4, 0, 'main', $5, $6)",
            attachment_id,
            session_id,
            member_id,
            workspace_id,
            main_context_id,
            source_endpoint_id
        )
        .execute(pool)
        .await
        .expect("seed private attachment");
    }

    Seed {
        lab_id,
        user_id,
        peer_user_id,
        session_id,
        workspace_id,
        repo_id,
        attachment_id,
        peer_attachment_id,
        main_context_id,
        feature_context_id,
        source_endpoint_id,
        target_endpoint_id,
        compute_pool_id,
        source_binding_id,
        published_head,
        model_route_id: model_route.model_route_id,
    }
}

#[tokio::test]
async fn effective_context_and_lifecycle_use_session_before_attachment_lock_order() {
    let Some(observer) = connect().await else {
        return;
    };
    let seed = seed(&observer, &"a".repeat(40), false).await;

    let blocker_pool = connect_named_pool("athena-attachment-lifecycle-blocker").await;
    let mut blocker = blocker_pool.begin().await.expect("begin lifecycle blocker");
    lock_active_session(&mut blocker, seed.session_id)
        .await
        .expect("lock lifecycle session first");

    let reader_pool = connect_named_pool("athena-attachment-effective-context").await;
    let attachment_id = seed.attachment_id;
    let actor_user_id = seed.user_id;
    let context_reader = tokio::spawn(async move {
        effective_authoring_context_id(&reader_pool, attachment_id, actor_user_id).await
    });
    wait_for_database_lock(&observer, "athena-attachment-effective-context").await;

    let attachment_id = seed.attachment_id;
    let lifecycle = tokio::spawn(async move {
        lock_active_session_attachment(&mut blocker, attachment_id).await?;
        blocker.commit().await?;
        Ok::<(), StoreError>(())
    });

    timeout(StdDuration::from_secs(5), lifecycle)
        .await
        .expect("lifecycle lock completed")
        .expect("lifecycle task joined")
        .expect("lifecycle lock avoided a deadlock");
    let context_id = timeout(StdDuration::from_secs(5), context_reader)
        .await
        .expect("effective-context lock completed")
        .expect("effective-context task joined")
        .expect("effective-context lock avoided a deadlock");
    assert_eq!(context_id, Some(seed.main_context_id));
}

#[tokio::test]
async fn effective_context_preserves_missing_attachment_after_session_lock_wait() {
    let Some(observer) = connect().await else {
        return;
    };
    let seed = seed(&observer, &"b".repeat(40), false).await;

    let blocker_pool = connect_named_pool("athena-attachment-delete-blocker").await;
    let mut blocker = blocker_pool.begin().await.expect("begin delete blocker");
    lock_active_session(&mut blocker, seed.session_id)
        .await
        .expect("lock lifecycle session first");

    let reader_pool = connect_named_pool("athena-attachment-delete-reader").await;
    let attachment_id = seed.attachment_id;
    let actor_user_id = seed.user_id;
    let context_reader = tokio::spawn(async move {
        effective_authoring_context_id(&reader_pool, attachment_id, actor_user_id).await
    });
    wait_for_database_lock(&observer, "athena-attachment-delete-reader").await;

    sqlx::query!(
        "DELETE FROM session_attachments WHERE id = $1 AND user_id = $2",
        seed.attachment_id,
        seed.user_id
    )
    .execute(&mut *blocker)
    .await
    .expect("delete attachment in lifecycle lock order");
    blocker.commit().await.expect("commit attachment deletion");

    let context_id = timeout(StdDuration::from_secs(5), context_reader)
        .await
        .expect("effective-context miss completed")
        .expect("effective-context task joined")
        .expect("effective-context miss remained a normal result");
    assert_eq!(context_id, None);
}

#[tokio::test]
async fn unpublished_context_discovery_preserves_absent_published_head() {
    let Some(pool) = connect().await else { return };
    let source_head = "b".repeat(40);
    let seed = seed(&pool, &source_head, false).await;
    sqlx::query!(
        "DELETE FROM published_branch_heads \
         WHERE lab_id = $1 AND repo_id = $2 AND branch_name = 'main'",
        seed.lab_id,
        seed.repo_id
    )
    .execute(&pool)
    .await
    .expect("remove published head");

    let projections = list_session_attachment_discovery_projections(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        &[seed.attachment_id],
    )
    .await
    .expect("project unpublished attachment discovery");
    assert_eq!(projections.len(), 1);
    assert_eq!(projections[0].published_head_sha, None);

    let claimed = wait_claim_visible_discovery_surface_for_context(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        seed.main_context_id,
        Duration::seconds(30),
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("claim unpublished discovery surface");

    assert_eq!(claimed.materialization_binding_id, seed.source_binding_id);
    assert_eq!(claimed.compute_endpoint_id, seed.source_endpoint_id);
    assert_eq!(claimed.connection_generation, SOURCE_GENERATION);
    assert_eq!(claimed.branch_name, "main");
    assert_eq!(claimed.published_head_sha, None);
    abandon_claimed_discovery_surface(&pool, &claimed)
        .await
        .expect("abandon discovery claim");
}

#[tokio::test]
async fn matching_discovery_calls_follow_one_durable_refresh() {
    let Some(pool) = connect().await else { return };
    let source_head = "c".repeat(40);
    let seed = seed(&pool, &source_head, false).await;
    sqlx::query!(
        "UPDATE compute_pools SET scope = 'lab', owner_user_id = NULL WHERE id = $1",
        seed.compute_pool_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let claimed = claim_or_follow_visible_pinned_discovery_surface(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        seed.main_context_id,
        seed.source_binding_id,
        seed.source_endpoint_id,
        SOURCE_GENERATION,
        Duration::seconds(30),
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("claim discovery leader");
    let PinnedDiscoveryAdmission::Claimed(claimed) = claimed else {
        panic!("first discovery caller should lead the refresh");
    };
    let follower_pool = pool.clone();
    let follower_lab_id = seed.lab_id;
    let follower_session_id = seed.session_id;
    let follower_user_id = seed.peer_user_id;
    let follower_attachment_id = seed.peer_attachment_id;
    let follower_context_id = seed.main_context_id;
    let follower_binding_id = seed.source_binding_id;
    let follower_endpoint_id = seed.source_endpoint_id;
    let follower = tokio::spawn(async move {
        claim_or_follow_visible_pinned_discovery_surface(
            &follower_pool,
            authorization(),
            follower_lab_id,
            follower_session_id,
            follower_user_id,
            follower_attachment_id,
            follower_context_id,
            follower_binding_id,
            follower_endpoint_id,
            SOURCE_GENERATION,
            Duration::seconds(30),
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
    });
    sleep(StdDuration::from_millis(100)).await;
    let discovery = empty_discovery_snapshot();
    persist_claimed_discovery_observation(
        &pool,
        &claimed,
        ObservedDiscoverySurface {
            target_kind: claimed.target_kind.clone(),
            authoring_context_id: Some(seed.main_context_id),
            branch_name: claimed.branch_name.clone(),
            head_sha: Some(source_head),
            is_dirty: false,
            worktree_path: claimed.worktree_path.clone(),
            discovery: discovery.clone(),
        },
    )
    .await
    .expect("persist leader discovery");

    let followed_projection = timeout(StdDuration::from_secs(5), follower)
        .await
        .expect("follower completed")
        .expect("follower task joined")
        .expect("follower read projection");
    let PinnedDiscoveryAdmission::Followed(followed_projection) = followed_projection else {
        panic!("competing discovery should follow the active leader");
    };
    assert_eq!(followed_projection, discovery);
}

#[tokio::test]
async fn heartbeat_defers_a_claimed_checkout_without_waiting_for_its_binding() {
    let Some(pool) = connect().await else { return };
    let source_head = "e".repeat(40);
    let seed = seed(&pool, &source_head, false).await;
    let claimed = wait_claim_visible_discovery_surface_for_context(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        seed.main_context_id,
        Duration::seconds(30),
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("claim discovery surface");
    let connection_owner_id = sqlx::query_scalar!(
        "SELECT connection_owner_id FROM compute_endpoints WHERE id = $1",
        seed.source_endpoint_id,
    )
    .fetch_one(&pool)
    .await
    .expect("read endpoint owner")
    .expect("connected endpoint has an owner");
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends (id, compute_endpoint_id, backend, status) \
         VALUES ($1, $2, 'process', 'connected')",
        Uuid::new_v4(),
        seed.source_endpoint_id,
    )
    .execute(&pool)
    .await
    .expect("seed the endpoint's current process backend");

    let blocker_pool = connect_named_pool("binding-lock-order-blocker").await;
    let mut blocker = blocker_pool.begin().await.expect("begin binding blocker");
    sqlx::query_scalar!(
        "SELECT id FROM context_materialization_bindings WHERE id = $1 FOR UPDATE",
        seed.source_binding_id,
    )
    .fetch_one(&mut *blocker)
    .await
    .expect("lock materialization binding");

    let heartbeat_pool = connect_named_pool("heartbeat-binding-lock-order").await;
    let heartbeat_endpoint_id = seed.source_endpoint_id;
    let heartbeat_binding_id = seed.source_binding_id;
    let heartbeat_context_id = seed.main_context_id;
    let heartbeat_workspace_id = seed.workspace_id;
    let heartbeat_head = "f".repeat(40);
    let heartbeat_path = claimed.worktree_path.clone();
    let heartbeat = tokio::spawn(async move {
        PgCoreControlStore::new(heartbeat_pool)
            .apply_compute_endpoint_status_heartbeat(ApplyComputeEndpointHeartbeat {
                compute_endpoint_id: heartbeat_endpoint_id,
                connection_owner_id,
                connection_generation: SOURCE_GENERATION,
                connection_lease_expires_at: chrono::Utc::now() + Duration::minutes(5),
                telemetry: serde_json::json!({"test": "endpoint-binding-lock-order"}),
                worker_limit: None,
                backends: vec![ComputeEndpointBackendRegistration {
                    backend: ExecutionBackend::Process,
                    lane_limit: None,
                }],
                bindings: Vec::new(),
                materializations: vec![HeartbeatMaterializationApply {
                    materialization_binding_id: heartbeat_binding_id,
                    authoring_context_id: heartbeat_context_id,
                    workspace_id: heartbeat_workspace_id,
                    branch_name: "main".to_string(),
                    materialized_path: heartbeat_path,
                    observed_head_sha: Some(heartbeat_head),
                    observed_is_dirty: false,
                    observation_confidence: "exact".to_string(),
                }],
            })
            .await
    });
    timeout(StdDuration::from_secs(2), heartbeat)
        .await
        .expect("heartbeat must defer the owned checkout without locking its binding")
        .expect("heartbeat task joined")
        .expect("heartbeat liveness persisted");
    let retained_head = sqlx::query_scalar!(
        "SELECT observed_head_sha FROM context_materialization_observations WHERE materialization_binding_id = $1",
        seed.source_binding_id,
    ).fetch_one(&pool).await.unwrap();
    assert_eq!(retained_head.as_deref(), Some(source_head.as_str()));

    let discovery_pool = connect_named_pool("discovery-endpoint-lock-order").await;
    let discovery_context_id = seed.main_context_id;
    let discovery_head = source_head;
    let discovery = tokio::spawn(async move {
        let observed = ObservedDiscoverySurface {
            target_kind: claimed.target_kind.clone(),
            authoring_context_id: Some(discovery_context_id),
            branch_name: claimed.branch_name.clone(),
            head_sha: Some(discovery_head),
            is_dirty: false,
            worktree_path: claimed.worktree_path.clone(),
            discovery: empty_discovery_snapshot(),
        };
        persist_claimed_discovery_observation(&discovery_pool, &claimed, observed).await
    });
    wait_for_database_lock(&pool, "discovery-endpoint-lock-order").await;

    blocker.commit().await.expect("release binding blocker");
    timeout(StdDuration::from_secs(5), discovery)
        .await
        .expect("discovery completed")
        .expect("discovery task joined")
        .expect("discovery persisted");
}

#[tokio::test]
async fn discovery_does_not_follow_a_different_attachment_mutation() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"d".repeat(40), false).await;
    let mutation = claim_visible_attachment_mutation(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        "materialization_commit",
        Duration::seconds(30),
    )
    .await
    .expect("claim commit mutation");

    let error = claim_or_follow_visible_pinned_discovery_surface(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        seed.main_context_id,
        seed.source_binding_id,
        seed.source_endpoint_id,
        SOURCE_GENERATION,
        Duration::seconds(30),
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect_err("commit is not a discovery refresh");
    assert!(matches!(error, StoreError::Conflict(_)));
    abandon_attachment_mutation_claim(&pool, mutation)
        .await
        .expect("release commit mutation");
}

#[tokio::test]
async fn discovery_claims_on_different_surfaces_are_independent() {
    let Some(pool) = connect().await else { return };
    let first = seed(&pool, &"e".repeat(40), false).await;
    let second = seed(&pool, &"f".repeat(40), false).await;

    let first_claim = claim_or_follow_visible_pinned_discovery_surface(
        &pool,
        authorization(),
        first.lab_id,
        first.session_id,
        first.user_id,
        first.attachment_id,
        first.main_context_id,
        first.source_binding_id,
        first.source_endpoint_id,
        SOURCE_GENERATION,
        Duration::seconds(30),
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("claim first discovery surface");
    let PinnedDiscoveryAdmission::Claimed(first_claim) = first_claim else {
        panic!("first independent surface should be claimed");
    };

    let second_claim = claim_or_follow_visible_pinned_discovery_surface(
        &pool,
        authorization(),
        second.lab_id,
        second.session_id,
        second.user_id,
        second.attachment_id,
        second.main_context_id,
        second.source_binding_id,
        second.source_endpoint_id,
        SOURCE_GENERATION,
        Duration::seconds(30),
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("claim second discovery surface");
    let PinnedDiscoveryAdmission::Claimed(second_claim) = second_claim else {
        panic!("second independent surface should not follow the first");
    };

    abandon_claimed_discovery_surface(&pool, &first_claim)
        .await
        .expect("release first discovery claim");
    abandon_claimed_discovery_surface(&pool, &second_claim)
        .await
        .expect("release second discovery claim");
}

#[tokio::test]
async fn pinned_discovery_rejects_a_stale_binding_without_leaking_a_claim() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"1".repeat(40), false).await;

    let error = claim_or_follow_visible_pinned_discovery_surface(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        seed.main_context_id,
        Uuid::new_v4(),
        seed.source_endpoint_id,
        SOURCE_GENERATION,
        Duration::seconds(30),
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect_err("stale materialization binding must fail closed");
    assert!(matches!(error, StoreError::Conflict(_)));

    let retry = claim_or_follow_visible_pinned_discovery_surface(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        seed.main_context_id,
        seed.source_binding_id,
        seed.source_endpoint_id,
        SOURCE_GENERATION,
        Duration::seconds(30),
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("claim remains available after rejecting stale binding");
    let PinnedDiscoveryAdmission::Claimed(retry) = retry else {
        panic!("rejected stale binding must not leave a discovery leader");
    };
    abandon_claimed_discovery_surface(&pool, &retry)
        .await
        .expect("release retry discovery claim");
}

#[tokio::test]
async fn sync_on_another_branch_preserves_selection_without_creating_private_demand() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    sqlx::query!(
        "DELETE FROM session_attachments WHERE id = $1 AND user_id = $2",
        seed.peer_attachment_id,
        seed.peer_user_id
    )
    .execute(&pool)
    .await
    .expect("remove peer selection");
    let compute_pool_id: Uuid = sqlx::query_scalar!(
        "SELECT compute_pool_id FROM compute_endpoints WHERE id = $1",
        seed.source_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("compute pool");
    let feature_endpoint_id = seed_endpoint(
        &pool,
        compute_pool_id,
        seed.peer_user_id,
        seed.workspace_id,
        17,
        "feature-sync",
    )
    .await;

    apply_compute_endpoint_topology(
        &pool,
        ApplyComputeEndpointTopology {
            lab_id: seed.lab_id,
            compute_endpoint_id: feature_endpoint_id,
            enrolled_by_user_id: Some(seed.peer_user_id),
            repositories: vec![ComputeEndpointRepositoryMountInput {
                repo_id: seed.repo_id.clone(),
                workspace_name: "repo".to_string(),
                requested_name: None,
                local_path: Some("/repos/feature-sync".to_string()),
                canonical_remote_name: Some("origin".to_string()),
                current_branch: Some("feature/a".to_string()),
                last_commit_sha: Some("f".repeat(40)),
                is_dirty: false,
            }],
            workspace_limit_per_team: None,
        },
    )
    .await
    .expect("sync feature branch");

    let actor_state: (Uuid, Option<Uuid>) = athena_core_control_service::query_as_checked!(
        "SELECT selected_authoring_context_id, preferred_compute_endpoint_id \
         FROM session_attachments \
         WHERE id = $1 AND user_id = $2",
        seed.attachment_id,
        seed.user_id
    )
    .fetch_one(&pool)
    .await
    .expect("actor attachment");
    assert_eq!(
        actor_state,
        (seed.main_context_id, Some(seed.source_endpoint_id))
    );

    let peer_state: Option<(Uuid, Option<Uuid>)> = athena_core_control_service::query_as_checked!(
        "SELECT selected_authoring_context_id, preferred_compute_endpoint_id \
         FROM session_attachments \
         WHERE id = $1 AND user_id = $2",
        seed.peer_attachment_id,
        seed.peer_user_id
    )
    .fetch_optional(&pool)
    .await
    .expect("read peer state after sync");
    assert_eq!(peer_state, None);
}

#[tokio::test]
async fn explicit_detached_root_releases_only_the_root() {
    assert_root_observation_releases_only_the_root(None, false).await;
}

#[tokio::test]
async fn retired_branch_root_releases_only_the_previous_root() {
    assert_root_observation_releases_only_the_root(Some("retired"), false).await;
}

#[tokio::test]
async fn retired_branch_root_defers_release_until_checkout_mutation_finishes() {
    assert_root_observation_releases_only_the_root(Some("retired"), true).await;
}

async fn assert_root_observation_releases_only_the_root(
    observed_branch: Option<&str>,
    guard_checkout: bool,
) {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let root_head = "c".repeat(40);
    let topology = |branch: Option<&str>| ApplyComputeEndpointTopology {
        lab_id: seed.lab_id,
        compute_endpoint_id: seed.target_endpoint_id,
        enrolled_by_user_id: Some(seed.user_id),
        repositories: vec![ComputeEndpointRepositoryMountInput {
            repo_id: seed.repo_id.clone(),
            workspace_name: "repo".to_string(),
            requested_name: None,
            local_path: Some("/repos/target".to_string()),
            canonical_remote_name: Some("origin".to_string()),
            current_branch: branch.map(str::to_string),
            last_commit_sha: Some(root_head.clone()),
            is_dirty: false,
        }],
        workspace_limit_per_team: None,
    };
    if let Some(branch) = observed_branch {
        apply_compute_endpoint_topology(&pool, topology(Some(branch)))
            .await
            .expect("observe branch before retirement");
        let mut tx = pool.begin().await.expect("begin retirement");
        athena_core_control_service::store::authoring_context_retirement::retire_context_tx(
            &mut tx,
            seed.lab_id,
            seed.workspace_id,
            branch,
            Uuid::new_v4(),
        )
        .await
        .expect("retire unselected branch");
        tx.commit().await.expect("commit retirement");
    }

    apply_compute_endpoint_topology(&pool, topology(Some("main")))
        .await
        .expect("observe target repository root");
    let managed_binding_id = seed_binding(
        &pool,
        seed.feature_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &"f".repeat(40),
        false,
        "detached-preserved",
    )
    .await;
    let root_binding_id: Uuid = sqlx::query_scalar!(
        "SELECT id FROM context_materialization_bindings \
         WHERE authoring_context_id = $1 AND compute_endpoint_id = $2 \
           AND binding_kind = 'repository_root' \
           AND binding_state = 'active' AND released_at IS NULL",
        seed.main_context_id,
        seed.target_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("read active root binding");

    if guard_checkout {
        let claim = claim_visible_attachment_mutation(
            &pool,
            authorization(),
            seed.lab_id,
            seed.session_id,
            seed.user_id,
            seed.attachment_id,
            "materialization_commit",
            Duration::seconds(30),
        )
        .await
        .expect("claim checkout mutation");
        let mut tx = pool.begin().await.expect("begin checkout reservation");
        athena_core_control_service::store::session_attachment_mutations::reserve_mutation_checkout_tx(
            &mut tx,
            claim,
            seed.target_endpoint_id,
            TARGET_GENERATION,
            Some(root_binding_id),
        )
        .await
        .expect("reserve root checkout");
        tx.commit().await.expect("commit checkout reservation");
        let error = apply_compute_endpoint_topology(&pool, topology(observed_branch))
            .await
            .expect_err("root reconciliation must defer while its checkout is reserved");
        assert!(matches!(error, StoreError::Conflict(_)));
        assert!(!has_released_repository_root_binding(
            &pool,
            seed.main_context_id,
            seed.workspace_id,
            seed.target_endpoint_id,
        )
        .await
        .expect("root stays active while reserved"));
        abandon_attachment_mutation_claim(&pool, claim)
            .await
            .expect("release checkout mutation");
    }
    for _ in 0..2 {
        apply_compute_endpoint_topology(&pool, topology(observed_branch))
            .await
            .expect("observe root without an active branch context");
    }

    let released_root: (String, bool) = athena_core_control_service::query_as_checked!(
        "SELECT binding_state, released_at IS NOT NULL AS \"released!\" \
         FROM context_materialization_bindings WHERE id = $1",
        root_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read released root");
    assert_eq!(released_root, ("released".to_string(), true));
    assert!(has_released_repository_root_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
    )
    .await
    .expect("read released-root preparation guard"));
    assert!(!has_released_repository_root_binding(
        &pool,
        seed.feature_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
    )
    .await
    .expect("read unrelated context preparation guard"));
    let managed_state: (String, bool) = athena_core_control_service::query_as_checked!(
        "SELECT binding_state, released_at IS NULL AS \"active!\" \
         FROM context_materialization_bindings WHERE id = $1",
        managed_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read preserved managed worktree");
    assert_eq!(managed_state, ("active".to_string(), true));
    let mount_path: String = sqlx::query_scalar!(
        "SELECT local_path FROM compute_endpoint_repository_mounts \
         WHERE compute_endpoint_id = $1 AND workspace_id = $2",
        seed.target_endpoint_id,
        seed.workspace_id
    )
    .fetch_one(&pool)
    .await
    .expect("read retained repository mount");
    assert_eq!(mount_path, "/repos/target");
    let context_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM authoring_contexts WHERE workspace_id = $1",
        seed.workspace_id
    )
    .fetch_one(&pool)
    .await
    .expect("count canonical contexts");
    assert_eq!(
        context_count,
        if observed_branch.is_some() { 3 } else { 2 },
        "root observation must not create a context"
    );
    let topology = athena_core_control_service::store::repo_surfaces::list_workspace_repo_topology(
        &pool,
        seed.lab_id,
        seed.user_id,
        &Default::default(),
    )
    .await
    .expect("read reconciled topology");
    let mount = topology
        .iter()
        .find(|workspace| workspace.workspace_id == seed.workspace_id)
        .expect("workspace remains visible")
        .mounts
        .iter()
        .find(|mount| mount.compute_endpoint_id == seed.target_endpoint_id)
        .expect("repository mount remains visible");
    assert_eq!(mount.authoring_context_id, None);
    assert_eq!(mount.observed_branch, None);
    assert_eq!(mount.observed_head_sha, None);
    let actor_state: (Uuid, Option<Uuid>, i32) = athena_core_control_service::query_as_checked!(
        "SELECT selected_authoring_context_id, preferred_compute_endpoint_id, version \
             FROM session_attachments \
             WHERE id = $1 AND user_id = $2",
        seed.attachment_id,
        seed.user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read untouched actor attachment");
    assert_eq!(
        actor_state,
        (seed.main_context_id, Some(seed.source_endpoint_id), 1)
    );
}

#[tokio::test]
async fn repository_topology_sync_never_mutates_session_membership() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let second_active_session_id = Uuid::new_v4();
    let archived_session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, total_cost_microusd) \
         VALUES ($1, $2, $3, 'Second active session', 0, 0, 0, 0)",
        second_active_session_id,
        seed.lab_id,
        seed.user_id
    )
    .execute(&pool)
    .await
    .expect("seed second active session");
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, archived_at, archive_operation_id, \
              lifecycle_generation, input_tokens, output_tokens, total_turns, total_cost_microusd) \
         VALUES ($1, $2, $3, 'Archived session', now(), $4, 2, 0, 0, 0, 0)",
        archived_session_id,
        seed.lab_id,
        seed.user_id,
        Uuid::new_v4()
    )
    .execute(&pool)
    .await
    .expect("seed archived session");

    let repo_id = format!("example.test/synced-{}", Uuid::new_v4().simple());
    let command = || ApplyComputeEndpointTopology {
        lab_id: seed.lab_id,
        compute_endpoint_id: seed.source_endpoint_id,
        enrolled_by_user_id: Some(seed.user_id),
        repositories: vec![ComputeEndpointRepositoryMountInput {
            repo_id: repo_id.clone(),
            workspace_name: "synced repo".to_string(),
            requested_name: None,
            local_path: Some("/repos/synced".to_string()),
            canonical_remote_name: Some("origin".to_string()),
            current_branch: Some("main".to_string()),
            last_commit_sha: Some("b".repeat(40)),
            is_dirty: false,
        }],
        workspace_limit_per_team: None,
    };

    let (first, concurrent) = tokio::join!(
        apply_compute_endpoint_topology(&pool, command()),
        apply_compute_endpoint_topology(&pool, command()),
    );
    first.expect("first concurrent repository sync");
    concurrent.expect("second concurrent repository sync");

    for session_id in [
        seed.session_id,
        second_active_session_id,
        archived_session_id,
    ] {
        let attachment_count: i64 = sqlx::query_scalar!(
            "SELECT COUNT(*)::bigint AS \"value!\" \
             FROM session_attachments attachment \
             JOIN workspaces workspace ON workspace.id = attachment.workspace_id \
             WHERE attachment.session_id = $1 AND workspace.repo_url = $2",
            session_id,
            &repo_id
        )
        .fetch_one(&pool)
        .await
        .expect("count synced attachment");
        assert_eq!(
            attachment_count, 0,
            "topology sync mutated session {session_id}"
        );
    }

    apply_compute_endpoint_topology(&pool, command())
        .await
        .expect("replay sync");
}

#[tokio::test]
async fn independent_repository_binding_registers_during_authoring_mutation() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let mutation = claim_visible_attachment_mutation(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        "image_build",
        Duration::minutes(5),
    )
    .await
    .expect("hold source build claim");
    let command = |path: &str| ApplyComputeEndpointTopology {
        lab_id: seed.lab_id,
        compute_endpoint_id: seed.target_endpoint_id,
        enrolled_by_user_id: Some(seed.user_id),
        repositories: vec![ComputeEndpointRepositoryMountInput {
            repo_id: seed.repo_id.clone(),
            workspace_name: "repo".into(),
            requested_name: None,
            local_path: Some(path.into()),
            canonical_remote_name: Some("origin".into()),
            current_branch: Some("main".into()),
            last_commit_sha: Some(seed.published_head.clone()),
            is_dirty: false,
        }],
        workspace_limit_per_team: None,
    };
    apply_compute_endpoint_topology(&pool, command("/repos/target"))
        .await
        .expect("independent checkout must register despite source build");
    let binding_id = sqlx::query_scalar!(
        "SELECT id FROM context_materialization_bindings \
         WHERE authoring_context_id = $1 AND compute_endpoint_id = $2 \
           AND binding_kind = 'repository_root' \
           AND binding_state = 'active' AND released_at IS NULL",
        seed.main_context_id,
        seed.target_endpoint_id,
    )
    .fetch_one(&pool)
    .await
    .expect("registration establishes an active binding");
    use athena_core_control_service::store::inspector_projection::{
        persist_inspector_catalog, read_inspector_catalog, InspectorProjectionWrite,
    };
    test_support::seed_registered_inspector_bundle(&pool, seed.lab_id, &"a".repeat(64)).await;
    let catalog = serde_json::from_value(serde_json::json!({
        "sequence": 1,
        "inspectors": [{"name": "review", "build_status": "succeeded", "bundle_revision": "a".repeat(64)}],
        "error": null,
    })).unwrap();
    assert!(persist_inspector_catalog(
        &pool,
        InspectorProjectionWrite {
            binding_id,
            authoring_context_id: seed.main_context_id,
            workspace_id: seed.workspace_id,
            endpoint_id: seed.target_endpoint_id,
            generation: TARGET_GENERATION,
            branch_name: "main",
            materialized_path: "/repos/target",
            catalog: &catalog,
        }
    )
    .await
    .expect("independent inspector catalog remains writable during source build"));
    let retained = read_inspector_catalog(&pool, binding_id, seed.main_context_id)
        .await
        .unwrap()
        .unwrap();
    assert!(retained.is_current);
    assert_eq!(retained.catalog, catalog);
    apply_compute_endpoint_topology(&pool, command("/repos/target"))
        .await
        .expect("unchanged binding remains usable while claim is held");
    sqlx::query!("UPDATE compute_endpoints SET connection_generation = connection_generation + 1 WHERE id = $1", seed.target_endpoint_id)
        .execute(&pool).await.unwrap();
    apply_compute_endpoint_topology(&pool, command("/repos/target"))
        .await
        .expect("reconnecting the same independent checkout is not an authoring mutation");
    apply_compute_endpoint_topology(&pool, command("/repos/moved"))
        .await
        .expect("independent checkout geometry changes do not contend with the source build");
    let active: (String, bool) = athena_core_control_service::query_as_checked!(
        "SELECT binding_state, released_at IS NULL AS \"active!\" \
         FROM context_materialization_bindings WHERE id = $1",
        binding_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(active, ("active".into(), true));
    complete_attachment_mutation_claim(&pool, mutation, false)
        .await
        .unwrap();
}

async fn claim(
    pool: &PgPool,
    seed: &Seed,
) -> athena_core_control_service::store::session_attachment_mutations::AttachmentMutationClaim {
    claim_visible_attachment_mutation(
        pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        "attachment_placement",
        Duration::seconds(30),
    )
    .await
    .expect("claim attachment placement")
}

async fn preferred_endpoint_for_user(pool: &PgPool, attachment_id: Uuid, user_id: Uuid) -> Uuid {
    sqlx::query_scalar!(
        "SELECT preferred_compute_endpoint_id AS \"preferred_compute_endpoint_id!\" \
         FROM session_attachments \
         WHERE id = $1 AND user_id = $2",
        attachment_id,
        user_id
    )
    .fetch_one(pool)
    .await
    .expect("read preferred endpoint")
}

async fn preferred_endpoint(pool: &PgPool, seed: &Seed) -> Uuid {
    preferred_endpoint_for_user(pool, seed.attachment_id, seed.user_id).await
}

#[tokio::test]
async fn authoring_pool_policy_cas_is_monotonic_private_and_preserves_retired_selection() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let lab_pool_id = seed_compute_pool(&pool, seed.lab_id, None, "lab", "exact-lab").await;
    let peer_pool_id = seed_compute_pool(
        &pool,
        seed.lab_id,
        Some(seed.peer_user_id),
        "personal",
        "peer-private",
    )
    .await;
    let retired_pool_id =
        seed_compute_pool(&pool, seed.lab_id, None, "lab", "already-retired").await;
    sqlx::query!(
        "UPDATE compute_pools SET retired_at = now() WHERE id = $1",
        retired_pool_id
    )
    .execute(&pool)
    .await
    .expect("retire pool before selection");
    let foreign_lab_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         SELECT $1, creator_id, team_id, 'Foreign placement', $2, default_branch \
         FROM labs WHERE id = $3",
        foreign_lab_id,
        format!("foreign-placement-{}", Uuid::new_v4().simple()),
        seed.lab_id
    )
    .execute(&pool)
    .await
    .expect("seed foreign lab");
    let foreign_pool_id =
        seed_compute_pool(&pool, foreign_lab_id, None, "lab", "foreign-lab").await;

    let absent = authoring_placement_scope(&pool, seed.lab_id, seed.session_id, seed.user_id)
        .await
        .expect("read absent automatic policy");
    assert!(absent.is_any_visible());
    assert_eq!(absent.version, 0);
    let no_op = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: None,
            expected_version: 0,
        },
    )
    .await
    .expect("reassert absent automatic policy");
    assert!(!no_op.changed);
    assert_eq!(no_op.scope.version, 0);

    let first = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(seed.compute_pool_id),
            expected_version: 0,
        },
    )
    .await
    .expect("select first exact pool");
    assert!(first.changed);
    assert_eq!(first.scope.version, 1);
    let replay = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(seed.compute_pool_id),
            expected_version: 1,
        },
    )
    .await
    .expect("reassert current exact pool");
    assert!(!replay.changed);
    assert_eq!(replay.scope.version, 1);
    let stale = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(lab_pool_id),
            expected_version: 0,
        },
    )
    .await
    .expect_err("stale policy CAS");
    assert!(matches!(stale, StoreError::Conflict(_)));
    let private = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(peer_pool_id),
            expected_version: 1,
        },
    )
    .await
    .expect_err("another user's personal pool must be unavailable");
    assert!(matches!(private, StoreError::Validation(_)));
    for (pool_id, expectation) in [
        (retired_pool_id, "retired pool"),
        (foreign_pool_id, "foreign-lab pool"),
    ] {
        let error = set_session_authoring_pool(
            &pool,
            SetSessionAuthoringPool {
                lab_id: seed.lab_id,
                session_id: seed.session_id,
                user_id: seed.user_id,
                selected_compute_pool_id: Some(pool_id),
                expected_version: 1,
            },
        )
        .await
        .expect_err(expectation);
        assert!(matches!(error, StoreError::Validation(_)));
    }

    let second = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(lab_pool_id),
            expected_version: 1,
        },
    )
    .await
    .expect("switch to lab pool");
    assert_eq!(second.scope.version, 2);
    let third = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(seed.compute_pool_id),
            expected_version: 2,
        },
    )
    .await
    .expect("switch back to first pool");
    assert_eq!(third.scope.version, 3, "A -> B -> A must advance version");

    let peer = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.peer_user_id,
            selected_compute_pool_id: Some(peer_pool_id),
            expected_version: 0,
        },
    )
    .await
    .expect("peer selects an independent private pool");
    assert_eq!(peer.scope.version, 1);
    assert_eq!(
        authoring_placement_scope(&pool, seed.lab_id, seed.session_id, seed.user_id)
            .await
            .expect("read actor policy"),
        third.scope
    );
    assert_eq!(
        authoring_placement_scope(&pool, seed.lab_id, seed.session_id, seed.peer_user_id)
            .await
            .expect("read peer policy"),
        peer.scope
    );

    sqlx::query!(
        "UPDATE compute_pools SET retired_at = now() WHERE id = $1",
        seed.compute_pool_id
    )
    .execute(&pool)
    .await
    .expect("retire selected pool");
    let preserved = authoring_placement_scope(&pool, seed.lab_id, seed.session_id, seed.user_id)
        .await
        .expect("read retired exact policy");
    assert_eq!(preserved, third.scope);
    let (_, eligible) = eligible_authoring_endpoint_mounts(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        &[seed.workspace_id],
    )
    .await
    .expect("resolve retired exact policy");
    assert!(eligible.is_empty(), "retired exact pool must not fall back");
}

#[tokio::test]
async fn new_authoring_candidates_count_only_active_managed_worktrees_and_filter_exact_tombstones()
{
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let endpoint_ids = [
        seed.target_endpoint_id,
        seed.source_endpoint_id,
        seed.target_endpoint_id,
    ];

    let initial = load_new_authoring_candidates(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        &endpoint_ids,
    )
    .await;
    assert_eq!(initial.len(), 2, "duplicate endpoints must collapse");
    assert_eq!(candidate_count(&initial, seed.source_endpoint_id), Some(1));
    assert_eq!(candidate_count(&initial, seed.target_endpoint_id), Some(0));

    let released_managed_binding_id = seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &seed.published_head,
        false,
        "released-count",
    )
    .await;
    sqlx::query!(
        "UPDATE context_materialization_bindings \
         SET binding_state = 'released', released_at = now() \
         WHERE id = $1",
        released_managed_binding_id
    )
    .execute(&pool)
    .await
    .expect("release managed binding");
    let repository_root_binding_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, \
              binding_kind, binding_state, materialized_path, bound_at) \
         VALUES ($1, $2, $3, $4, 'repository_root', 'active', $5, now())",
        repository_root_binding_id,
        seed.feature_context_id,
        seed.target_endpoint_id,
        seed.workspace_id,
        "/repos/feature"
    )
    .execute(&pool)
    .await
    .expect("seed active repository root");

    let main_candidates = load_new_authoring_candidates(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        &endpoint_ids,
    )
    .await;
    assert_eq!(main_candidates.len(), 2);
    assert_eq!(
        candidate_count(&main_candidates, seed.target_endpoint_id),
        Some(0),
        "released managed worktrees and repository roots do not add load"
    );

    sqlx::query!(
        "UPDATE context_materialization_bindings \
         SET binding_state = 'released', released_at = now() \
         WHERE id = $1",
        repository_root_binding_id
    )
    .execute(&pool)
    .await
    .expect("release repository root");
    let feature_candidates = load_new_authoring_candidates(
        &pool,
        seed.feature_context_id,
        seed.workspace_id,
        &endpoint_ids,
    )
    .await;
    assert_eq!(
        candidate_count(&feature_candidates, seed.target_endpoint_id),
        None,
        "the exact released repository root must remove only its endpoint",
    );
}

#[tokio::test]
async fn new_target_selection_skips_tombstones_before_pool_tiering() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    seed_released_repository_root(
        &pool,
        seed.feature_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        "personal-target",
    )
    .await;
    let personal_connected = [
        (seed.source_endpoint_id, SOURCE_GENERATION),
        (seed.target_endpoint_id, TARGET_GENERATION),
    ];

    let target = select_target(
        &pool,
        &seed,
        seed.feature_context_id,
        None,
        &personal_connected,
    )
    .await;
    let target = target.expect("viable personal target");
    assert_eq!(target.kind, AuthoringPlacementTargetKind::NewEndpoint);
    assert_eq!(target.endpoint.compute_endpoint_id, seed.source_endpoint_id);

    seed_released_repository_root(
        &pool,
        seed.feature_context_id,
        seed.workspace_id,
        seed.source_endpoint_id,
        "personal-source",
    )
    .await;
    let lab_pool_id = seed_compute_pool(&pool, seed.lab_id, None, "lab", "fallback").await;
    let lab_endpoint_id = seed_endpoint(
        &pool,
        lab_pool_id,
        seed.user_id,
        seed.workspace_id,
        41,
        "lab-fallback",
    )
    .await;
    let all_connected = [
        (seed.source_endpoint_id, SOURCE_GENERATION),
        (seed.target_endpoint_id, TARGET_GENERATION),
        (lab_endpoint_id, 41),
    ];

    let exact_personal = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(seed.compute_pool_id),
            expected_version: 0,
        },
    )
    .await
    .expect("select exact personal pool");
    let target = select_target(&pool, &seed, seed.feature_context_id, None, &all_connected).await;
    assert!(
        target.is_none(),
        "exact-pool placement must not fall back to the viable lab endpoint"
    );

    let placement_claim = claim(&pool, &seed).await;
    let explicit_error = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        placement_claim,
        lab_endpoint_id,
        41,
        AttachmentPlacementPolicy::PublishedHead,
        Duration::seconds(30),
        None,
        Some(exact_personal.scope),
    )
    .await
    .expect_err("explicit placement outside the exact pool must fail");
    assert!(matches!(explicit_error, StoreError::Conflict(_)));
    complete_attachment_mutation_claim(&pool, placement_claim, false)
        .await
        .expect("release rejected explicit placement claim");

    set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: None,
            expected_version: exact_personal.scope.version,
        },
    )
    .await
    .expect("restore automatic pool selection");
    let target = select_target(&pool, &seed, seed.feature_context_id, None, &all_connected).await;
    let target = target.expect("viable lab fallback");
    assert_eq!(target.kind, AuthoringPlacementTargetKind::NewEndpoint);
    assert_eq!(target.endpoint.compute_endpoint_id, lab_endpoint_id);

    seed_released_repository_root(
        &pool,
        seed.feature_context_id,
        seed.workspace_id,
        lab_endpoint_id,
        "lab-target",
    )
    .await;
    let target = select_target(&pool, &seed, seed.feature_context_id, None, &all_connected).await;
    assert!(
        target.is_none(),
        "all tombstoned candidates yield no target"
    );
}

#[tokio::test]
async fn equal_count_selection_matches_the_pure_ranker_and_empty_input_has_no_target() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &seed.published_head,
        false,
        "equal-count",
    )
    .await;
    let connected = [
        (seed.source_endpoint_id, SOURCE_GENERATION),
        (seed.target_endpoint_id, TARGET_GENERATION),
    ];
    let candidates = load_new_authoring_candidates(
        &pool,
        seed.feature_context_id,
        seed.workspace_id,
        &[seed.source_endpoint_id, seed.target_endpoint_id],
    )
    .await;
    assert!(candidates
        .iter()
        .all(|candidate| candidate.active_managed_worktree_binding_count == 1));
    let expected =
        choose_new_authoring_target(seed.feature_context_id, &candidates).expect("golden winner");

    let target = select_target(&pool, &seed, seed.feature_context_id, None, &connected).await;
    let target = target.expect("equal-count target");
    assert_eq!(target.kind, AuthoringPlacementTargetKind::NewEndpoint);
    assert_eq!(target.endpoint.compute_endpoint_id, expected);

    let target = select_target(&pool, &seed, seed.feature_context_id, None, &[]).await;
    assert!(target.is_none());
}

#[tokio::test]
async fn repeated_new_materialization_demand_converges_on_one_active_binding() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &seed.published_head,
        false,
        "equal-count-convergence",
    )
    .await;
    select_attachment_authoring_context(
        &pool,
        SelectAttachmentAuthoringContext {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            attachment_id: seed.attachment_id,
            authoring_context_id: seed.feature_context_id,
            expected_version: 1,
        },
    )
    .await
    .expect("select unmaterialized feature context");
    let connected = [
        (seed.source_endpoint_id, SOURCE_GENERATION),
        (seed.target_endpoint_id, TARGET_GENERATION),
    ];

    let first = select_target(&pool, &seed, seed.feature_context_id, None, &connected)
        .await
        .expect("first new-materialization target");
    let second = select_target(&pool, &seed, seed.feature_context_id, None, &connected)
        .await
        .expect("second new-materialization target");
    assert_eq!(first.kind, AuthoringPlacementTargetKind::NewEndpoint);
    assert_eq!(second, first);

    let selected_endpoint_id = first.endpoint.compute_endpoint_id;
    let selected_generation = first.endpoint.connection_generation;
    let planned_binding_id = Uuid::new_v4();
    let materialized_path = format!("/worktrees/converged-{}", seed.feature_context_id);
    let mut first_tx = pool.begin().await.expect("begin first materialization");
    let first_binding_id = upsert_materialization_binding_observation_tx(
        &mut first_tx,
        planned_binding_id,
        seed.attachment_id,
        seed.user_id,
        seed.feature_context_id,
        selected_endpoint_id,
        seed.workspace_id,
        "managed_worktree",
        &materialized_path,
        Some(selected_generation),
        &"f".repeat(40),
        false,
    )
    .await
    .expect("record first materialization");
    first_tx
        .commit()
        .await
        .expect("commit first materialization");

    let mut second_tx = pool.begin().await.expect("begin repeated materialization");
    let second_binding_id = upsert_materialization_binding_observation_tx(
        &mut second_tx,
        planned_binding_id,
        seed.attachment_id,
        seed.user_id,
        seed.feature_context_id,
        selected_endpoint_id,
        seed.workspace_id,
        "managed_worktree",
        &materialized_path,
        Some(selected_generation),
        &"f".repeat(40),
        false,
    )
    .await
    .expect("record repeated materialization");
    second_tx
        .commit()
        .await
        .expect("commit repeated materialization");
    assert_eq!(second_binding_id, first_binding_id);

    let reused = select_target(&pool, &seed, seed.feature_context_id, None, &connected)
        .await
        .expect("existing binding target");
    assert_eq!(reused.kind, AuthoringPlacementTargetKind::ExistingBinding);
    assert_eq!(reused.endpoint.compute_endpoint_id, selected_endpoint_id);

    for endpoint_id in [seed.source_endpoint_id, seed.target_endpoint_id] {
        let binding_count: i64 = sqlx::query_scalar!(
            "SELECT count(*) AS \"value!\" FROM context_materialization_bindings \
             WHERE authoring_context_id = $1 AND compute_endpoint_id = $2",
            seed.feature_context_id,
            endpoint_id
        )
        .fetch_one(&pool)
        .await
        .expect("count converged binding rows");
        assert_eq!(
            binding_count,
            i64::from(endpoint_id == selected_endpoint_id),
            "the repeated demand must converge on one binding row"
        );
    }
    assert!(resolve_authoring_context_binding_surface(
        &pool,
        seed.attachment_id,
        seed.user_id,
        seed.feature_context_id,
        first_binding_id,
    )
    .await
    .expect("resolve converged binding")
    .is_some());
}

#[tokio::test]
async fn target_selection_reuses_any_visible_lab_binding_before_balancing_new_personal_work() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    sqlx::query!(
        "UPDATE session_attachments SET preferred_compute_endpoint_id = NULL \
         WHERE id = $1 AND user_id = $2",
        seed.attachment_id,
        seed.user_id
    )
    .execute(&pool)
    .await
    .expect("clear preference");
    let lab_pool_id = seed_compute_pool(&pool, seed.lab_id, None, "lab", "shared").await;
    let lab_endpoint_id = seed_endpoint(
        &pool,
        lab_pool_id,
        seed.user_id,
        seed.workspace_id,
        31,
        "lab-existing",
    )
    .await;
    seed_released_repository_root(
        &pool,
        seed.feature_context_id,
        seed.workspace_id,
        lab_endpoint_id,
        "sticky-existing",
    )
    .await;
    seed_binding(
        &pool,
        seed.feature_context_id,
        seed.workspace_id,
        lab_endpoint_id,
        31,
        &"f".repeat(40),
        false,
        "lab-existing",
    )
    .await;
    seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        lab_endpoint_id,
        31,
        &seed.published_head,
        false,
        "lab-load",
    )
    .await;
    let connected = [
        (seed.source_endpoint_id, SOURCE_GENERATION),
        (seed.target_endpoint_id, TARGET_GENERATION),
        (lab_endpoint_id, 31),
    ];
    let (_, preferred) = select_authoring_placement_target(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.workspace_id,
        seed.feature_context_id,
        Some(lab_endpoint_id),
        &connected,
    )
    .await
    .expect("choose eligible preferred binding");
    let preferred = preferred.expect("preferred target");
    assert_eq!(
        preferred.kind,
        AuthoringPlacementTargetKind::PreferredBinding
    );
    assert_eq!(preferred.endpoint.compute_endpoint_id, lab_endpoint_id);
    let (_, existing) = select_authoring_placement_target(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.workspace_id,
        seed.feature_context_id,
        None,
        &connected,
    )
    .await
    .expect("choose eligible existing binding");
    let existing = existing.expect("existing target");
    assert_eq!(existing.kind, AuthoringPlacementTargetKind::ExistingBinding);
    assert_eq!(existing.endpoint.compute_endpoint_id, lab_endpoint_id);

    let new_context_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         VALUES ($1, $2, $3, $4, $4, 'feature/new', 'feature/new')",
        new_context_id,
        seed.lab_id,
        seed.workspace_id,
        &seed.repo_id
    )
    .execute(&pool)
    .await
    .expect("seed new authoring context");
    let options = athena_core_control_service::store::session_authoring_placement::authoring_placement_options(
        &pool, seed.lab_id, seed.session_id, seed.user_id, seed.workspace_id,
        new_context_id, None, &connected,
    ).await.unwrap();
    assert!(options.existing_target.is_none());
    assert_eq!(
        options.eligible.len(),
        3,
        "checkout probes must see all eligible endpoints before load or pool-tier ranking"
    );
    assert!(options
        .eligible
        .iter()
        .any(|endpoint| endpoint.compute_endpoint_id == lab_endpoint_id));
    let (_, new_target) = select_authoring_placement_target(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.workspace_id,
        new_context_id,
        None,
        &connected,
    )
    .await
    .expect("rank genuinely new target");
    let new_target = new_target.expect("new target");
    assert_eq!(new_target.kind, AuthoringPlacementTargetKind::NewEndpoint);
    assert_eq!(new_target.endpoint.compute_pool_scope, "personal");
    assert_eq!(
        new_target.endpoint.compute_endpoint_id, seed.target_endpoint_id,
        "least-loaded personal endpoint must win"
    );
}

#[tokio::test]
async fn placement_scope_fences_resolution_and_finalization_across_a_b_a() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let other_pool_id = seed_compute_pool(&pool, seed.lab_id, None, "lab", "other").await;
    let selected = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(seed.compute_pool_id),
            expected_version: 0,
        },
    )
    .await
    .expect("select target pool")
    .scope;
    let connected = [
        (seed.source_endpoint_id, SOURCE_GENERATION),
        (seed.target_endpoint_id, TARGET_GENERATION),
    ];
    let (resolved_scope, resolved_target) = select_authoring_placement_target(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.workspace_id,
        seed.main_context_id,
        Some(seed.source_endpoint_id),
        &connected,
    )
    .await
    .expect("resolve target under first policy");
    assert_eq!(resolved_scope, selected);
    assert!(resolved_target.is_some());

    let away = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(other_pool_id),
            expected_version: 1,
        },
    )
    .await
    .expect("switch away");
    let back = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(seed.compute_pool_id),
            expected_version: away.scope.version,
        },
    )
    .await
    .expect("switch back");
    let stale_claim = claim(&pool, &seed).await;
    let stale = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        stale_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::Portable,
        Duration::seconds(30),
        None,
        Some(resolved_scope),
    )
    .await
    .expect_err("A -> B -> A must invalidate pre-plan resolution");
    assert!(matches!(stale, StoreError::Conflict(_)));
    abandon_attachment_mutation_claim(&pool, stale_claim)
        .await
        .expect("release rejected stale claim");

    let plan_claim = claim(&pool, &seed).await;
    let plan = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        plan_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::Portable,
        Duration::seconds(30),
        None,
        Some(back.scope),
    )
    .await
    .expect("prepare current policy");
    let away_again = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(other_pool_id),
            expected_version: back.scope.version,
        },
    )
    .await
    .expect("switch away during dispatch");
    set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(seed.compute_pool_id),
            expected_version: away_again.scope.version,
        },
    )
    .await
    .expect("switch back during dispatch");
    let finalize = finalize_attachment_placement(
        &pool,
        &plan,
        Some(AttachmentPlacementObservation {
            target_kind: "managed_worktree".to_string(),
            authoring_context_id: seed.main_context_id,
            branch_name: "main".to_string(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            materialized_path: "/worktrees/pool-fenced".to_string(),
        }),
    )
    .await
    .expect_err("A -> B -> A must invalidate finalization");
    assert!(matches!(finalize, StoreError::Conflict(_)));
    abort_attachment_placement(&pool, &plan, &placement_abort_failure())
        .await
        .expect("stale plan cleanup ignores current policy");
    let state: (String, String) = athena_core_control_service::query_as_checked!(
        "SELECT intent.status, claim.status \
         FROM session_attachment_placement_intents intent \
         JOIN session_attachment_mutation_claims claim ON claim.id = $2 \
         WHERE intent.id = $1",
        plan.intent_id,
        plan.claim.id
    )
    .fetch_one(&pool)
    .await
    .expect("read stale workflow cleanup");
    assert_eq!(state, ("failed".to_string(), "failed".to_string()));
    let mut tx = pool.begin().await.unwrap();
    let failure =
        athena_core_control_service::store::session_attachments::attachment_preparation_failure_tx(
            &mut tx,
            seed.attachment_id,
            seed.user_id,
            1,
        )
        .await
        .unwrap();
    assert_eq!(failure, Some(placement_abort_failure()));
    tx.rollback().await.unwrap();
}

#[tokio::test]
async fn exact_pool_hides_out_of_scope_preference_but_exact_binding_route_survives() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let pre_switch = resolve_attachment_selection(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
    )
    .await
    .expect("resolve pre-switch selection")
    .expect("pre-switch attachment selection");
    let pre_switch_route = athena_core_control::SessionAttachmentRoute {
        attachment_id: seed.attachment_id,
        workspace_id: seed.workspace_id,
        selection_version: pre_switch.selection_version,
        authoring_context_id: pre_switch.selected_authoring_context_id,
        repo_id: seed.repo_id.clone(),
        branch_name: pre_switch.branch_name.clone(),
        published_head_sha: pre_switch.published_head_sha.clone(),
        materialization_binding_id: pre_switch.surface.materialization_binding_id,
        compute_endpoint_id: pre_switch.surface.host_compute_endpoint_id,
        connection_generation: pre_switch.surface.connection_generation,
        target_kind: Some(pre_switch.surface.target_kind.to_string()),
        worktree_path: pre_switch.surface.worktree_path.clone(),
    };
    let lab_pool_id = seed_compute_pool(&pool, seed.lab_id, None, "lab", "route-policy").await;
    set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(lab_pool_id),
            expected_version: 0,
        },
    )
    .await
    .expect("select exact lab pool");

    let pinned_source = resolve_attachment_run_source_for_route(
        &pool,
        seed.lab_id,
        seed.user_id,
        &pre_switch_route,
    )
    .await
    .expect("resolve pre-switch pinned run source after pool switch")
    .expect("pre-switch pinned run source remains valid");
    assert!(pinned_source.has_live_host);
    assert_eq!(
        pinned_source.materialization_binding_id,
        Some(seed.source_binding_id)
    );

    let active = resolve_attachment_runtime_surface(&pool, seed.attachment_id, seed.user_id)
        .await
        .expect("resolve active preferred")
        .expect("logical attachment surface");
    assert_eq!(active.materialization_binding_id, None);
    assert_eq!(active.host_compute_endpoint_id, None);

    let pinned = resolve_authoring_context_binding_surface(
        &pool,
        seed.attachment_id,
        seed.user_id,
        seed.main_context_id,
        seed.source_binding_id,
    )
    .await
    .expect("resolve exact compiled binding")
    .expect("exact binding remains routable");
    assert_eq!(
        pinned.materialization_binding_id,
        Some(seed.source_binding_id)
    );
    assert_eq!(
        pinned.host_compute_endpoint_id,
        Some(seed.source_endpoint_id)
    );
    let reconnected_generation = SOURCE_GENERATION + 1;
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET connection_generation = $2, connection_owner_id = $3, \
             connection_lease_expires_at = now() + interval '10 minutes' \
         WHERE id = $1",
        seed.source_endpoint_id,
        reconnected_generation,
        Uuid::new_v4()
    )
    .execute(&pool)
    .await
    .expect("reconnect out-of-scope preferred endpoint");
    let mut availability_tx = pool.begin().await.expect("begin availability projection");
    let retained = resolve_attachment_availability_selection_tx(
        &mut availability_tx,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
    )
    .await
    .expect("resolve policy-masked availability")
    .expect("attachment availability selection");
    availability_tx
        .rollback()
        .await
        .expect("close availability projection");
    assert_eq!(
        retained.surface.materialization_binding_id,
        Some(seed.source_binding_id),
        "the durable preferred binding remains visible"
    );
    assert_eq!(
        retained.surface.host_compute_endpoint_id,
        Some(seed.source_endpoint_id)
    );
    assert_eq!(
        retained.surface.connection_generation, None,
        "out-of-policy live authority is masked from availability"
    );
    assert!(!retained.binding_is_in_current_policy);

    let run_source =
        resolve_attachment_run_source(&pool, seed.lab_id, seed.user_id, seed.attachment_id)
            .await
            .expect("resolve policy-masked run source")
            .expect("attachment run source");
    assert_eq!(run_source.state, "pending_initialization");
    assert!(!run_source.has_live_host);
    assert_eq!(
        run_source.materialization_binding_id,
        Some(seed.source_binding_id)
    );
    assert_eq!(
        run_source.host_compute_endpoint_id,
        Some(seed.source_endpoint_id)
    );

    let discovery = list_session_attachment_discovery_projections(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        &[seed.attachment_id],
    )
    .await
    .expect("project policy-masked attachment discovery");
    let [discovery] = discovery.as_slice() else {
        panic!("expected one attachment discovery projection");
    };
    assert_eq!(discovery.state, "pending_initialization");
    assert!(!discovery.binding_is_in_current_policy);
    assert!(!discovery.has_live_host);
    assert_eq!(discovery.head_sha, None);
    assert!(!discovery.is_dirty);
    assert_eq!(
        discovery.materialization_binding_id,
        Some(seed.source_binding_id)
    );
    assert_eq!(
        discovery.host_compute_endpoint_id,
        Some(seed.source_endpoint_id)
    );
    let projected = attachment_projection_payload(&pool, seed.attachment_id, seed.user_id)
        .await
        .expect("project attachment under switched pool")
        .expect("attachment projection");
    assert_eq!(projected["state"], "pending_initialization");
    assert!(projected["worktree_path"].is_null());
    let availability = attachment_availability_decision(&pool, seed.attachment_id, seed.user_id)
        .await
        .expect("resolve switched-pool availability")
        .expect("attachment availability");
    assert_eq!(availability.lifecycle.as_str(), "pending_initialization");
    assert!(matches!(
        availability.run,
        RunAvailability::PublishedSnapshot { ref commit_sha, .. }
            if commit_sha == &seed.published_head
    ));
    let active_after_reconnect =
        resolve_attachment_runtime_surface(&pool, seed.attachment_id, seed.user_id)
            .await
            .expect("resolve policy-filtered runtime surface")
            .expect("logical attachment surface");
    assert_eq!(active_after_reconnect.materialization_binding_id, None);
    assert_eq!(active_after_reconnect.host_compute_endpoint_id, None);
    assert_eq!(active_after_reconnect.connection_generation, None);
    assert_eq!(active_after_reconnect.worktree_path, None);

    let durable_preferred = resolve_authoring_context_durable_preferred_surface(
        &pool,
        seed.attachment_id,
        seed.user_id,
        seed.main_context_id,
    )
    .await
    .expect("resolve durable preferred source")
    .expect("out-of-scope preferred source remains available for a portability probe");
    assert_eq!(
        durable_preferred.materialization_binding_id,
        Some(seed.source_binding_id)
    );
    assert_eq!(
        durable_preferred.host_compute_endpoint_id,
        Some(seed.source_endpoint_id)
    );
    assert_eq!(
        durable_preferred.connection_generation,
        Some(reconnected_generation),
        "the narrow portability probe must pin the endpoint's current live generation even when its old observation is stale"
    );

    sqlx::query!(
        "UPDATE context_materialization_observations \
         SET connection_generation = $2 WHERE materialization_binding_id = $1",
        seed.source_binding_id,
        reconnected_generation,
    )
    .execute(&pool)
    .await
    .expect("refresh the preserved binding observation");
    let switched_back = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(seed.compute_pool_id),
            expected_version: 1,
        },
    )
    .await
    .expect("switch back to the original pool");
    assert!(switched_back.changed);
    assert_eq!(switched_back.scope.version, 2);

    let restored = resolve_attachment_runtime_surface(&pool, seed.attachment_id, seed.user_id)
        .await
        .expect("resolve restored runtime surface")
        .expect("logical attachment surface");
    assert_eq!(
        restored.materialization_binding_id,
        Some(seed.source_binding_id)
    );
    assert_eq!(
        restored.host_compute_endpoint_id,
        Some(seed.source_endpoint_id)
    );
    assert_eq!(restored.connection_generation, Some(reconnected_generation));
}

#[tokio::test]
async fn exact_pool_without_preference_keeps_out_of_policy_candidates_pending() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    sqlx::query!(
        "UPDATE session_attachments SET preferred_compute_endpoint_id = NULL \
         WHERE id = $1",
        seed.attachment_id,
    )
    .execute(&pool)
    .await
    .expect("clear the durable endpoint preference");
    let other_pool = seed_compute_pool(&pool, seed.lab_id, None, "lab", "no-preference").await;
    set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(other_pool),
            expected_version: 0,
        },
    )
    .await
    .expect("select a pool without a mounted endpoint");

    let mut tx = pool.begin().await.expect("begin availability projection");
    let selection = resolve_attachment_availability_selection_tx(
        &mut tx,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
    )
    .await
    .expect("resolve hostless out-of-policy availability")
    .expect("logical hostless availability");
    tx.rollback().await.expect("close availability projection");
    assert_eq!(selection.surface.materialization_binding_id, None);
    assert_eq!(selection.surface.host_compute_endpoint_id, None);
    assert_eq!(selection.surface.connection_generation, None);
    assert!(!selection.binding_is_in_current_policy);

    let discovery = list_session_attachment_discovery_projections(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        &[seed.attachment_id],
    )
    .await
    .expect("project no-preference attachment discovery");
    let [discovery] = discovery.as_slice() else {
        panic!("expected one no-preference discovery projection");
    };
    assert_eq!(discovery.state, "pending_initialization");
    assert!(!discovery.binding_is_in_current_policy);
    assert!(!discovery.has_live_host);
    assert_eq!(discovery.materialization_binding_id, None);

    let run_source =
        resolve_attachment_run_source(&pool, seed.lab_id, seed.user_id, seed.attachment_id)
            .await
            .expect("resolve no-preference run source")
            .expect("logical no-preference run source");
    assert_eq!(run_source.state, "pending_initialization");
    assert!(!run_source.has_live_host);
}

#[tokio::test]
async fn successful_live_observation_restores_exact_confidence_and_allows_portable_placement() {
    assert_exact_observation_restores_portable_placement(false).await;
}

#[tokio::test]
async fn successful_discovery_restores_exact_confidence_and_allows_portable_placement() {
    assert_exact_observation_restores_portable_placement(true).await;
}

async fn assert_exact_observation_restores_portable_placement(discovery: bool) {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let refreshed_generation = if discovery {
        SOURCE_GENERATION
    } else {
        SOURCE_GENERATION + 1
    };
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET connection_generation = $2, connection_owner_id = $3, \
             connection_lease_expires_at = now() + interval '10 minutes' \
         WHERE id = $1",
        seed.source_endpoint_id,
        refreshed_generation,
        Uuid::new_v4()
    )
    .execute(&pool)
    .await
    .expect("reconnect source endpoint");

    sqlx::query!(
        "UPDATE context_materialization_observations \
         SET observation_confidence = 'uncertain' \
         WHERE materialization_binding_id = $1",
        seed.source_binding_id
    )
    .execute(&pool)
    .await
    .expect("seed uncertain source observation");
    let rejection = assert_portable_rejected_without_side_effects(
        &pool,
        &seed,
        "uncertain source proof must reject portable placement",
    )
    .await;
    assert!(
        rejection.contains("observation confidence is uncertain"),
        "{rejection}"
    );

    let refresh_claim = claim(&pool, &seed).await;
    let mut tx = pool.begin().await.unwrap();
    athena_core_control_service::store::session_attachment_mutations::reserve_mutation_checkout_tx(
        &mut tx,
        refresh_claim,
        seed.source_endpoint_id,
        refreshed_generation,
        Some(seed.source_binding_id),
    )
    .await
    .expect("reserve the exact recovery probe before dispatch");
    tx.commit().await.unwrap();
    if discovery {
        let claimed =
            athena_core_control_service::store::session_attachments::ClaimedDiscoverySurface {
                claim: refresh_claim,
                lab_id: seed.lab_id,
                workspace_id: seed.workspace_id,
                target_kind: "managed_worktree".to_string(),
                materialization_binding_id: seed.source_binding_id,
                compute_endpoint_id: seed.source_endpoint_id,
                connection_generation: refreshed_generation,
                worktree_path: "/worktrees/source".to_string(),
                branch_name: "main".to_string(),
                published_head_sha: Some(seed.published_head.clone()),
            };
        persist_claimed_discovery_observation(
            &pool,
            &claimed,
            ObservedDiscoverySurface {
                target_kind: claimed.target_kind.clone(),
                authoring_context_id: Some(seed.main_context_id),
                branch_name: claimed.branch_name.clone(),
                head_sha: Some(seed.published_head.clone()),
                is_dirty: false,
                worktree_path: claimed.worktree_path.clone(),
                discovery: empty_discovery_snapshot(),
            },
        )
        .await
        .expect("successful discovery restores the exact observation");
    } else {
        let refreshed = persist_claimed_materialization_observation(
            &pool,
            &ClaimedLiveObservationSurface {
                claim: refresh_claim,
                lab_id: seed.lab_id,
                workspace_id: seed.workspace_id,
                repo_id: seed.repo_id.clone(),
                branch_name: "main".to_string(),
                target_kind: "managed_worktree".to_string(),
                materialization_binding_id: seed.source_binding_id,
                compute_endpoint_id: seed.source_endpoint_id,
                connection_generation: refreshed_generation,
            },
            ObservedMaterializationSurface {
                target_kind: "managed_worktree".to_string(),
                authoring_context_id: Some(seed.main_context_id),
                branch_name: "main".to_string(),
                head_sha: seed.published_head.clone(),
                is_dirty: false,
                worktree_path: "/worktrees/source".to_string(),
            },
        )
        .await
        .expect("persist fresh observation over stale generation");
        assert_eq!(refreshed.attachment_state, "ready");
        complete_attachment_mutation_claim(&pool, refresh_claim, true)
            .await
            .expect("complete refresh claim");
    }
    let persisted_generation = sqlx::query_scalar!(
        "SELECT connection_generation \
         FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
        seed.source_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read refreshed observation generation");
    assert_eq!(persisted_generation, Some(refreshed_generation));
    let confidence = sqlx::query_scalar!(
        "SELECT observation_confidence FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
        seed.source_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read refreshed confidence");
    assert_eq!(confidence, "exact");

    let placement_claim = claim(&pool, &seed).await;
    prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        placement_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::Portable,
        Duration::seconds(30),
        None,
        None,
    )
    .await
    .expect("portable placement accepts the refreshed exact clean published source");
}

#[tokio::test]
async fn claimed_live_observation_refreshes_a_stale_generation_and_rejects_a_generation_race() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let refreshed_generation = SOURCE_GENERATION + 1;
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET connection_generation = $2, connection_owner_id = $3, \
             connection_lease_expires_at = now() + interval '10 minutes' \
         WHERE id = $1",
        seed.source_endpoint_id,
        refreshed_generation,
        Uuid::new_v4()
    )
    .execute(&pool)
    .await
    .expect("reconnect source endpoint");

    let refresh_claim = claim(&pool, &seed).await;
    let mut tx = pool.begin().await.unwrap();
    athena_core_control_service::store::session_attachment_mutations::reserve_mutation_checkout_tx(
        &mut tx,
        refresh_claim,
        seed.source_endpoint_id,
        refreshed_generation,
        Some(seed.source_binding_id),
    )
    .await
    .expect("reserve the exact recovery probe before dispatch");
    tx.commit().await.unwrap();
    let refreshed = persist_claimed_materialization_observation(
        &pool,
        &ClaimedLiveObservationSurface {
            claim: refresh_claim,
            lab_id: seed.lab_id,
            workspace_id: seed.workspace_id,
            repo_id: seed.repo_id.clone(),
            branch_name: "main".to_string(),
            target_kind: "managed_worktree".to_string(),
            materialization_binding_id: seed.source_binding_id,
            compute_endpoint_id: seed.source_endpoint_id,
            connection_generation: refreshed_generation,
        },
        ObservedMaterializationSurface {
            target_kind: "managed_worktree".to_string(),
            authoring_context_id: Some(seed.main_context_id),
            branch_name: "main".to_string(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            worktree_path: "/worktrees/source".to_string(),
        },
    )
    .await
    .expect("persist fresh observation over stale generation");
    assert_eq!(refreshed.attachment_state, "ready");
    let persisted_generation = sqlx::query_scalar!(
        "SELECT connection_generation \
         FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
        seed.source_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read refreshed observation generation");
    assert_eq!(persisted_generation, Some(refreshed_generation));
    complete_attachment_mutation_claim(&pool, refresh_claim, true)
        .await
        .expect("complete refresh claim");

    let raced_claim = claim(&pool, &seed).await;
    let raced_generation = refreshed_generation + 1;
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET connection_generation = $2, connection_owner_id = $3 \
         WHERE id = $1",
        seed.source_endpoint_id,
        raced_generation,
        Uuid::new_v4()
    )
    .execute(&pool)
    .await
    .expect("race source endpoint generation");
    let error = persist_claimed_materialization_observation(
        &pool,
        &ClaimedLiveObservationSurface {
            claim: raced_claim,
            lab_id: seed.lab_id,
            workspace_id: seed.workspace_id,
            repo_id: seed.repo_id.clone(),
            branch_name: "main".to_string(),
            target_kind: "managed_worktree".to_string(),
            materialization_binding_id: seed.source_binding_id,
            compute_endpoint_id: seed.source_endpoint_id,
            connection_generation: refreshed_generation,
        },
        ObservedMaterializationSurface {
            target_kind: "managed_worktree".to_string(),
            authoring_context_id: Some(seed.main_context_id),
            branch_name: "main".to_string(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            worktree_path: "/worktrees/source".to_string(),
        },
    )
    .await
    .expect_err("stale generation observation must fail closed");
    assert!(matches!(error, StoreError::Conflict(_)));
    let persisted_generation = sqlx::query_scalar!(
        "SELECT connection_generation \
         FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
        seed.source_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read observation after rejected generation race");
    assert_eq!(persisted_generation, Some(refreshed_generation));
    complete_attachment_mutation_claim(&pool, raced_claim, false)
        .await
        .expect("release raced refresh claim");
}

async fn selected_context(pool: &PgPool, seed: &Seed, user_id: Uuid) -> Uuid {
    let attachment_id = if user_id == seed.peer_user_id {
        seed.peer_attachment_id
    } else {
        seed.attachment_id
    };
    sqlx::query_scalar!(
        "SELECT selected_authoring_context_id \
         FROM session_attachments \
         WHERE id = $1 AND user_id = $2",
        attachment_id,
        user_id
    )
    .fetch_one(pool)
    .await
    .expect("read selected context")
}

async fn assert_portable_rejected_without_side_effects(
    pool: &PgPool,
    seed: &Seed,
    expectation: &str,
) -> String {
    let placement_claim = claim(pool, seed).await;
    let error = prepare_attachment_placement(
        pool,
        Uuid::new_v4(),
        placement_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::Portable,
        Duration::seconds(30),
        None,
        None,
    )
    .await
    .expect_err(expectation);
    let StoreError::Conflict(message) = error else {
        panic!("expected portable conflict, got {error:?}");
    };
    assert_eq!(
        preferred_endpoint(pool, seed).await,
        seed.source_endpoint_id
    );
    let target_binding_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM context_materialization_bindings \
         WHERE authoring_context_id = $1 AND compute_endpoint_id = $2",
        seed.main_context_id,
        seed.target_endpoint_id
    )
    .fetch_one(pool)
    .await
    .expect("count rejected portable target bindings");
    assert_eq!(target_binding_count, 0);
    let intent_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM session_attachment_placement_intents \
         WHERE attachment_id = $1 AND user_id = $2",
        seed.attachment_id,
        seed.user_id
    )
    .fetch_one(pool)
    .await
    .expect("count rejected portable placement intents");
    assert_eq!(intent_count, 0);
    complete_attachment_mutation_claim(pool, placement_claim, false)
        .await
        .expect("release rejected portable claim");
    message
}

async fn release_target_repository_root(pool: &PgPool, seed: &Seed) {
    for current_branch in [Some("main".to_string()), None] {
        apply_compute_endpoint_topology(
            pool,
            ApplyComputeEndpointTopology {
                lab_id: seed.lab_id,
                compute_endpoint_id: seed.target_endpoint_id,
                enrolled_by_user_id: Some(seed.user_id),
                repositories: vec![ComputeEndpointRepositoryMountInput {
                    repo_id: seed.repo_id.clone(),
                    workspace_name: "repo".to_string(),
                    requested_name: None,
                    local_path: Some("/repos/target".to_string()),
                    canonical_remote_name: Some("origin".to_string()),
                    current_branch,
                    last_commit_sha: Some(seed.published_head.clone()),
                    is_dirty: false,
                }],
                workspace_limit_per_team: None,
            },
        )
        .await
        .expect("observe target repository root");
    }
    assert!(has_released_repository_root_binding(
        pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
    )
    .await
    .expect("read released target repository root"));
}

async fn release_source_repository_root(pool: &PgPool, seed: &Seed) {
    sqlx::query!(
        "UPDATE context_materialization_bindings \
         SET binding_kind = 'repository_root', binding_state = 'released', released_at = now() \
         WHERE id = $1",
        seed.source_binding_id
    )
    .execute(pool)
    .await
    .expect("release source repository root");
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET status = 'disconnected', disconnected_at = now(), \
             connection_owner_id = NULL, connection_generation = $2, \
             connection_lease_expires_at = NULL \
         WHERE id = $1",
        seed.source_endpoint_id,
        SOURCE_GENERATION + 1
    )
    .execute(pool)
    .await
    .expect("disconnect released source on a later generation");
}

#[tokio::test]
async fn explicit_branch_switch_changes_only_the_callers_selection() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;

    let unchanged = select_attachment_authoring_context(
        &pool,
        SelectAttachmentAuthoringContext {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            attachment_id: seed.attachment_id,
            authoring_context_id: seed.main_context_id,
            expected_version: 1,
        },
    )
    .await
    .expect("reselect current branch")
    .selection;
    assert_eq!(unchanged.selection_version, 1);
    assert_eq!(
        unchanged.preferred_compute_endpoint_id,
        Some(seed.source_endpoint_id)
    );

    let selected = select_attachment_authoring_context(
        &pool,
        SelectAttachmentAuthoringContext {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            attachment_id: seed.attachment_id,
            authoring_context_id: seed.feature_context_id,
            expected_version: unchanged.selection_version,
        },
    )
    .await
    .expect("switch branch")
    .selection;
    assert_eq!(
        selected.selected_authoring_context_id,
        seed.feature_context_id
    );
    assert_eq!(selected.selection_version, 2);
    assert_eq!(selected.preferred_compute_endpoint_id, None);
    assert_eq!(
        selected_context(&pool, &seed, seed.user_id).await,
        seed.feature_context_id
    );
    assert_eq!(
        selected_context(&pool, &seed, seed.peer_user_id).await,
        seed.main_context_id
    );
    let peer = resolve_attachment_selection(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.peer_user_id,
        seed.peer_attachment_id,
    )
    .await
    .expect("resolve peer selection")
    .expect("peer selection");
    assert_eq!(peer.selected_authoring_context_id, seed.main_context_id);
}

#[tokio::test]
async fn branch_selection_rejects_contexts_outside_the_attachment_geometry() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let other_workspace_id = Uuid::new_v4();
    let other_workspace_context_id = Uuid::new_v4();
    let other_lab_id = Uuid::new_v4();
    let other_lab_context_id = Uuid::new_v4();
    let team_id: Uuid = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", seed.lab_id)
        .fetch_one(&pool)
        .await
        .expect("read seed team");

    sqlx::query!(
        "INSERT INTO workspaces (id, lab_id, name, repo_url) \
         VALUES ($1, $2, 'other workspace', $3)",
        other_workspace_id,
        seed.lab_id,
        format!("https://example.test/{other_workspace_id}.git")
    )
    .execute(&pool)
    .await
    .expect("seed other workspace");
    sqlx::query!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         VALUES ($1, $2, $3, $4, $4, 'feature/other-workspace', 'other workspace')",
        other_workspace_context_id,
        seed.lab_id,
        other_workspace_id,
        format!("example.test/{other_workspace_id}")
    )
    .execute(&pool)
    .await
    .expect("seed other-workspace context");
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, 'other lab', $4, 'main')",
        other_lab_id,
        seed.user_id,
        team_id,
        format!("other-lab-{}", Uuid::new_v4().simple())
    )
    .execute(&pool)
    .await
    .expect("seed other lab");
    sqlx::query!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         VALUES ($1, $2, $3, $4, $4, 'feature/other-lab', 'other lab')",
        other_lab_context_id,
        other_lab_id,
        seed.workspace_id,
        &seed.repo_id
    )
    .execute(&pool)
    .await
    .expect("seed cross-lab context");

    for foreign_context_id in [other_workspace_context_id, other_lab_context_id] {
        let error = select_attachment_authoring_context(
            &pool,
            SelectAttachmentAuthoringContext {
                lab_id: seed.lab_id,
                session_id: seed.session_id,
                user_id: seed.user_id,
                attachment_id: seed.attachment_id,
                authoring_context_id: foreign_context_id,
                expected_version: 1,
            },
        )
        .await
        .expect_err("foreign context geometry must fail closed");
        assert!(matches!(
            error,
            StoreError::Validation(message)
                if message == "attachment authoring context belongs to another workspace"
        ));
    }

    let unchanged: (Uuid, i32) = athena_core_control_service::query_as_checked!(
        "SELECT selected_authoring_context_id, version \
         FROM session_attachments WHERE id = $1 AND user_id = $2",
        seed.attachment_id,
        seed.user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read unchanged attachment");
    assert_eq!(unchanged, (seed.main_context_id, 1));
}

#[tokio::test]
async fn placement_selection_version_detects_a_to_b_to_a() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &seed.published_head,
        false,
        "round-trip-target",
    )
    .await;
    let placement_claim = claim(&pool, &seed).await;
    let plan = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        placement_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::ReuseExisting,
        Duration::seconds(30),
        Some(1),
        None,
    )
    .await
    .expect("prepare against selection version one");

    for selected_authoring_context_id in [seed.feature_context_id, seed.main_context_id] {
        sqlx::query!(
            "UPDATE session_attachments \
             SET selected_authoring_context_id = $3, version = version + 1, updated_at = now() \
             WHERE id = $1 AND user_id = $2",
            seed.attachment_id,
            seed.user_id,
            selected_authoring_context_id
        )
        .execute(&pool)
        .await
        .expect("simulate round-trip branch selection");
    }

    let error = finalize_attachment_placement(
        &pool,
        &plan,
        Some(AttachmentPlacementObservation {
            target_kind: "managed_worktree".to_string(),
            authoring_context_id: seed.main_context_id,
            branch_name: "main".to_string(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            materialized_path: "/worktrees/round-trip-target".to_string(),
        }),
    )
    .await
    .expect_err("A -> B -> A must invalidate the original placement plan");
    assert!(matches!(
        error,
        StoreError::Conflict(message)
            if message == "attachment selection changed during placement"
    ));
    let attachment: (Uuid, Uuid, i32) = athena_core_control_service::query_as_checked!(
        "SELECT selected_authoring_context_id, preferred_compute_endpoint_id, version \
         FROM session_attachments WHERE id = $1 AND user_id = $2",
        seed.attachment_id,
        seed.user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read fenced placement selection");
    assert_eq!(
        attachment,
        (seed.main_context_id, seed.source_endpoint_id, 3)
    );

    sqlx::query!(
        "UPDATE session_attachment_placement_intents \
         SET status = 'failed', lease_expires_at = NULL, completed_at = now(), updated_at = now() \
         WHERE id = $1",
        plan.intent_id
    )
    .execute(&pool)
    .await
    .expect("clean up rejected placement intent");
    complete_attachment_mutation_claim(&pool, placement_claim, false)
        .await
        .expect("clean up rejected placement claim");
}

#[tokio::test]
async fn a_new_member_has_no_attachment_until_explicit_admission() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let unprepared_user_id = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        &pool,
        unprepared_user_id,
        format!("unprepared-{unprepared_user_id}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'editor')",
        Uuid::new_v4(),
        seed.lab_id,
        unprepared_user_id
    )
    .execute(&pool)
    .await
    .expect("seed unprepared lab member");
    let cross_user = resolve_attachment_selection(
        &pool,
        seed.lab_id,
        seed.session_id,
        unprepared_user_id,
        seed.attachment_id,
    )
    .await
    .expect("resolve another owner's attachment");
    assert!(cross_user.is_none());
    let empty = athena_core_control_service::store::session_attachments::list_session_attachments(
        &pool,
        seed.session_id,
        unprepared_user_id,
    )
    .await
    .expect("list new member attachments");
    assert!(empty.is_empty());

    let admitted_attachment_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, \
              selected_authoring_context_id) \
         VALUES ($1, $2, $3, $4, 0, 'main', $5)",
        admitted_attachment_id,
        seed.session_id,
        unprepared_user_id,
        seed.workspace_id,
        seed.main_context_id
    )
    .execute(&pool)
    .await
    .expect("explicitly admit private attachment");
    let admitted =
        athena_core_control_service::store::session_attachments::list_session_attachments(
            &pool,
            seed.session_id,
            unprepared_user_id,
        )
        .await
        .expect("list admitted member attachments");
    assert_eq!(admitted.len(), 1);
    assert_eq!(admitted[0].id, admitted_attachment_id);
}

#[tokio::test]
async fn another_user_cannot_resolve_select_or_claim_a_private_attachment() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;

    let resolved = resolve_attachment_selection(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.peer_user_id,
        seed.attachment_id,
    )
    .await
    .expect("foreign attachment resolution is a normal miss");
    assert!(resolved.is_none());

    let selection_error = select_attachment_authoring_context(
        &pool,
        SelectAttachmentAuthoringContext {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.peer_user_id,
            attachment_id: seed.attachment_id,
            authoring_context_id: seed.main_context_id,
            expected_version: 1,
        },
    )
    .await
    .expect_err("foreign attachment selection must fail closed");
    assert!(matches!(
        selection_error,
        StoreError::NotFound {
            entity: "Session attachment",
            id,
        } if id == seed.attachment_id
    ));

    let claim_error = claim_visible_attachment_mutation(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.peer_user_id,
        seed.attachment_id,
        "foreign_attachment_operation",
        Duration::seconds(30),
    )
    .await
    .expect_err("foreign attachment operations must not acquire a claim");
    assert!(matches!(
        claim_error,
        StoreError::NotFound {
            entity: "Session attachment",
            id,
        } if id == seed.attachment_id
    ));
}

#[tokio::test]
async fn private_attachment_order_allows_distinct_contexts_and_scopes_context_uniqueness() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let feature_attachment_id = Uuid::new_v4();
    let appended = add_repos(
        &pool,
        seed.session_id,
        seed.user_id,
        "append-distinct-context",
        "append-distinct-context",
        &[SessionAttachmentAdmissionInput {
            attachment_id: feature_attachment_id,
            workspace_id: seed.workspace_id,
            expected_repo_id: seed.repo_id.clone(),
            seed_branch_name: "feature/shared".to_string(),
            seed_commit_sha: None,
            branch_name: "feature/shared".to_string(),
        }],
    )
    .await
    .expect("append distinct context from the same workspace");
    assert!(!appended.idempotent_replay);

    let actor = athena_core_control_service::store::session_attachments::list_session_attachments(
        &pool,
        seed.session_id,
        seed.user_id,
    )
    .await
    .expect("list actor attachments");
    assert_eq!(
        actor.iter().map(|row| row.id).collect::<Vec<_>>(),
        vec![seed.attachment_id, feature_attachment_id]
    );
    assert_eq!(
        actor
            .iter()
            .map(|row| row.selected_authoring_context_id)
            .collect::<Vec<_>>(),
        vec![seed.main_context_id, seed.feature_context_id]
    );
    assert!(actor
        .iter()
        .all(|row| row.workspace_id == seed.workspace_id));

    let peer = athena_core_control_service::store::session_attachments::list_session_attachments(
        &pool,
        seed.session_id,
        seed.peer_user_id,
    )
    .await
    .expect("list peer attachments");
    assert_eq!(
        peer.iter().map(|row| row.id).collect::<Vec<_>>(),
        vec![seed.peer_attachment_id]
    );
    assert_eq!(
        peer[0].selected_authoring_context_id, seed.main_context_id,
        "the same context remains valid for another user in the session"
    );

    let second_session_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, total_cost_microusd) \
         VALUES ($1, $2, $3, 'Shared placement', 0, 0, 0, 0)",
        second_session_id,
        seed.lab_id,
        seed.user_id
    )
    .execute(&pool)
    .await
    .expect("seed second session");
    let second_session_attachment_id = Uuid::new_v4();
    add_repos(
        &pool,
        second_session_id,
        seed.user_id,
        "append-same-context-to-another-session",
        "append-same-context-to-another-session",
        &[SessionAttachmentAdmissionInput {
            attachment_id: second_session_attachment_id,
            workspace_id: seed.workspace_id,
            expected_repo_id: seed.repo_id.clone(),
            seed_branch_name: "main".to_string(),
            seed_commit_sha: None,
            branch_name: "main".to_string(),
        }],
    )
    .await
    .expect("the same context remains valid in another session");

    let second_session =
        athena_core_control_service::store::session_attachments::list_session_attachments(
            &pool,
            second_session_id,
            seed.user_id,
        )
        .await
        .expect("list second-session attachments");
    assert_eq!(second_session.len(), 1);
    assert_eq!(second_session[0].id, second_session_attachment_id);
    assert_eq!(
        second_session[0].selected_authoring_context_id,
        seed.main_context_id
    );
}

#[tokio::test]
async fn duplicate_context_append_is_atomic_and_does_not_write_a_replay() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let idempotency_key = format!("atomic-duplicate-append-{}", Uuid::new_v4());
    let new_branch_attachment_id = Uuid::new_v4();
    let duplicate_attachment_id = Uuid::new_v4();
    let error = add_repos(
        &pool,
        seed.session_id,
        seed.user_id,
        &idempotency_key,
        "atomic-duplicate-append",
        &[
            SessionAttachmentAdmissionInput {
                attachment_id: new_branch_attachment_id,
                workspace_id: seed.workspace_id,
                expected_repo_id: seed.repo_id.clone(),
                seed_branch_name: "feature/atomic".to_string(),
                seed_commit_sha: None,
                branch_name: "feature/atomic".to_string(),
            },
            SessionAttachmentAdmissionInput {
                attachment_id: duplicate_attachment_id,
                workspace_id: seed.workspace_id,
                expected_repo_id: seed.repo_id.clone(),
                seed_branch_name: "main".to_string(),
                seed_commit_sha: None,
                branch_name: "main".to_string(),
            },
        ],
    )
    .await
    .expect_err("duplicate context in append batch must fail closed");
    assert!(matches!(
        error,
        StoreError::Conflict(message)
            if message == "session already has an attachment for this repository branch"
    ));

    let unchanged =
        athena_core_control_service::store::session_attachments::list_session_attachments(
            &pool,
            seed.session_id,
            seed.user_id,
        )
        .await
        .expect("list attachments after rejected batch");
    assert_eq!(
        unchanged.iter().map(|row| row.id).collect::<Vec<_>>(),
        vec![seed.attachment_id],
        "the earlier distinct row in the rejected batch must roll back"
    );
    let replay_count: i64 = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM core_control_idempotency_keys \
         WHERE request_id = $1 AND command_kind = 'add_public_session_repos'",
        &idempotency_key,
    )
    .fetch_one(&pool)
    .await
    .expect("count failed append replay");
    assert_eq!(replay_count, 0);

    let retried = add_repos(
        &pool,
        seed.session_id,
        seed.user_id,
        &idempotency_key,
        "atomic-duplicate-append-retry",
        &[SessionAttachmentAdmissionInput {
            attachment_id: new_branch_attachment_id,
            workspace_id: seed.workspace_id,
            expected_repo_id: seed.repo_id.clone(),
            seed_branch_name: "feature/atomic".to_string(),
            seed_commit_sha: None,
            branch_name: "feature/atomic".to_string(),
        }],
    )
    .await
    .expect("failed operation id remains reusable");
    assert!(!retried.idempotent_replay);
    assert_eq!(
        retried.attachments[0].attachment_id,
        new_branch_attachment_id
    );
}

#[tokio::test]
async fn concurrent_duplicate_context_appends_have_one_winner() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let left_input = [SessionAttachmentAdmissionInput {
        attachment_id: Uuid::new_v4(),
        workspace_id: seed.workspace_id,
        expected_repo_id: seed.repo_id.clone(),
        seed_branch_name: "feature/concurrent".to_string(),
        seed_commit_sha: None,
        branch_name: "feature/concurrent".to_string(),
    }];
    let right_input = [SessionAttachmentAdmissionInput {
        attachment_id: Uuid::new_v4(),
        workspace_id: seed.workspace_id,
        expected_repo_id: seed.repo_id.clone(),
        seed_branch_name: "feature/concurrent".to_string(),
        seed_commit_sha: None,
        branch_name: "feature/concurrent".to_string(),
    }];
    let (left, right) = tokio::join!(
        add_repos(
            &pool,
            seed.session_id,
            seed.user_id,
            "concurrent-left",
            "concurrent-left",
            &left_input,
        ),
        add_repos(
            &pool,
            seed.session_id,
            seed.user_id,
            "concurrent-right",
            "concurrent-right",
            &right_input,
        ),
    );
    let mut winners = 0;
    let mut conflicts = 0;
    for result in [left, right] {
        match result {
            Ok(outcome) => {
                winners += 1;
                assert!(!outcome.idempotent_replay);
            }
            Err(StoreError::Conflict(message))
                if message == "session already has an attachment for this repository branch" =>
            {
                conflicts += 1;
            }
            other => panic!("unexpected concurrent append result: {other:?}"),
        }
    }
    assert_eq!(winners, 1);
    assert_eq!(conflicts, 1);

    let actor = athena_core_control_service::store::session_attachments::list_session_attachments(
        &pool,
        seed.session_id,
        seed.user_id,
    )
    .await
    .expect("list attachments after concurrent appends");
    assert_eq!(actor.len(), 2);
    assert_eq!(
        actor
            .iter()
            .filter(|row| row.selected_authoring_context_id != seed.main_context_id)
            .count(),
        1
    );
}

#[tokio::test]
async fn branch_selection_rejects_a_context_selected_by_another_attachment() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let feature_attachment_id = Uuid::new_v4();
    add_repos(
        &pool,
        seed.session_id,
        seed.user_id,
        "append-branch-switch-target",
        "append-branch-switch-target",
        &[SessionAttachmentAdmissionInput {
            attachment_id: feature_attachment_id,
            workspace_id: seed.workspace_id,
            expected_repo_id: seed.repo_id.clone(),
            seed_branch_name: "feature/shared".to_string(),
            seed_commit_sha: None,
            branch_name: "feature/shared".to_string(),
        }],
    )
    .await
    .expect("append distinct branch-switch target");

    let error = select_attachment_authoring_context(
        &pool,
        SelectAttachmentAuthoringContext {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            attachment_id: seed.attachment_id,
            authoring_context_id: seed.feature_context_id,
            expected_version: 1,
        },
    )
    .await
    .expect_err("selecting another attachment's context must fail closed");
    assert!(matches!(
        error,
        StoreError::Conflict(message)
            if message == "session already has an attachment for this repository branch"
    ));

    let original = resolve_attachment_selection(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
    )
    .await
    .expect("resolve rejected source selection")
    .expect("source selection");
    assert_eq!(original.selected_authoring_context_id, seed.main_context_id);
    assert_eq!(original.selection_version, 1);
    assert_eq!(
        original.preferred_compute_endpoint_id,
        Some(seed.source_endpoint_id)
    );
    let target = resolve_attachment_selection(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        feature_attachment_id,
    )
    .await
    .expect("resolve target selection")
    .expect("target selection");
    assert_eq!(
        target.selected_authoring_context_id,
        seed.feature_context_id
    );
    assert_eq!(target.selection_version, 1);
}

#[tokio::test]
async fn private_membership_mutations_ignore_peer_work_but_fence_owner_work() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let peer_transcript_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, ordinal, model_route_id, starter_preview, \
              status, pending_directive_count) \
         VALUES ($1, $2, $3, 1, $4, 'peer', 'processing', 0)",
        peer_transcript_id,
        seed.session_id,
        seed.peer_user_id,
        seed.model_route_id,
    )
    .execute(&pool)
    .await
    .expect("seed peer active transcript");

    let appended_attachment_id = Uuid::new_v4();
    add_repos(
        &pool,
        seed.session_id,
        seed.user_id,
        "actor-append",
        "actor-append",
        &[SessionAttachmentAdmissionInput {
            attachment_id: appended_attachment_id,
            workspace_id: seed.workspace_id,
            expected_repo_id: seed.repo_id.clone(),
            seed_branch_name: "feature/shared".to_string(),
            seed_commit_sha: None,
            branch_name: "feature/shared".to_string(),
        }],
    )
    .await
    .expect("peer work must not block actor append");

    let actor_transcript_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_transcripts \
             (id, session_id, user_id, ordinal, model_route_id, starter_preview, \
              status, pending_directive_count) \
         VALUES ($1, $2, $3, 1, $4, 'actor', 'processing', 0)",
        actor_transcript_id,
        seed.session_id,
        seed.user_id,
        seed.model_route_id,
    )
    .execute(&pool)
    .await
    .expect("seed actor active transcript");
    let error = add_repos(
        &pool,
        seed.session_id,
        seed.user_id,
        "actor-blocked-append",
        "actor-blocked-append",
        &[SessionAttachmentAdmissionInput {
            attachment_id: Uuid::new_v4(),
            workspace_id: seed.workspace_id,
            expected_repo_id: seed.repo_id.clone(),
            seed_branch_name: "feature/blocked".to_string(),
            seed_commit_sha: None,
            branch_name: "feature/blocked".to_string(),
        }],
    )
    .await
    .expect_err("owner work must block owner append");
    assert!(matches!(error, StoreError::Conflict(_)));
}

#[tokio::test]
async fn private_attachment_delete_ignores_peer_claim_but_fences_its_own_claim() {
    let Some(pool) = connect().await else { return };
    let peer_claim_seed = seed(&pool, &"a".repeat(40), false).await;
    let peer_claim = claim_visible_attachment_mutation(
        &pool,
        authorization(),
        peer_claim_seed.lab_id,
        peer_claim_seed.session_id,
        peer_claim_seed.peer_user_id,
        peer_claim_seed.peer_attachment_id,
        "peer_mutation",
        Duration::seconds(30),
    )
    .await
    .expect("claim peer attachment");
    delete_session_attachment(
        &pool,
        authorization(),
        &athena_core_control_service::store::session_api_authority::SessionApiPrincipal::Human {
            user_id: peer_claim_seed.user_id,
        },
        Uuid::new_v4(),
        peer_claim_seed.lab_id,
        peer_claim_seed.session_id,
        peer_claim_seed.attachment_id,
        "delete-actor",
    )
    .await
    .expect("peer claim must not block actor attachment deletion");
    complete_attachment_mutation_claim(&pool, peer_claim, false)
        .await
        .expect("complete peer claim");

    let seed = seed(&pool, &"a".repeat(40), false).await;
    let actor_claim = claim(&pool, &seed).await;
    let error = delete_session_attachment(
        &pool,
        authorization(),
        &athena_core_control_service::store::session_api_authority::SessionApiPrincipal::Human {
            user_id: seed.user_id,
        },
        Uuid::new_v4(),
        seed.lab_id,
        seed.session_id,
        seed.attachment_id,
        "delete-claimed-actor",
    )
    .await
    .expect_err("own live claim must fence attachment deletion");
    assert!(matches!(error, StoreError::Conflict(_)));
    complete_attachment_mutation_claim(&pool, actor_claim, false)
        .await
        .expect("complete actor claim");
}

#[tokio::test]
async fn private_attachment_delete_fences_its_exact_placement() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let placement_intent_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO session_attachment_placement_intents \
             (id, operation_id, attachment_id, user_id, authoring_context_id, \
              target_compute_endpoint_id, workspace_id, selection_version, \
              authoring_compute_pool_id, authoring_pool_version, strategy, status) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, 1, NULL, 0, \
                 'reuse_existing', 'pending')",
        placement_intent_id,
        Uuid::new_v4(),
        seed.attachment_id,
        seed.user_id,
        seed.main_context_id,
        seed.source_endpoint_id,
        seed.workspace_id
    )
    .execute(&pool)
    .await
    .expect("seed pending placement");

    let placement_error = delete_session_attachment(
        &pool,
        authorization(),
        &athena_core_control_service::store::session_api_authority::SessionApiPrincipal::Human {
            user_id: seed.user_id,
        },
        Uuid::new_v4(),
        seed.lab_id,
        seed.session_id,
        seed.attachment_id,
        "delete-with-placement",
    )
    .await
    .expect_err("exact pending placement must fence deletion");
    assert!(matches!(placement_error, StoreError::Conflict(_)));
    sqlx::query!(
        "UPDATE session_attachment_placement_intents \
         SET status = 'failed', completed_at = now(), updated_at = now() \
         WHERE id = $1",
        placement_intent_id
    )
    .execute(&pool)
    .await
    .expect("finish pending placement");

    delete_session_attachment(
        &pool,
        authorization(),
        &athena_core_control_service::store::session_api_authority::SessionApiPrincipal::Human {
            user_id: seed.user_id,
        },
        Uuid::new_v4(),
        seed.lab_id,
        seed.session_id,
        seed.attachment_id,
        "delete-after-placement",
    )
    .await
    .expect("completed placement no longer fences deletion");
}

#[tokio::test]
async fn reasserting_the_same_preferred_endpoint_does_not_advance_selection_version() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;

    let mut tx = pool.begin().await.expect("begin idempotent preference");
    set_attachment_preferred_compute_endpoint_tx(
        &mut tx,
        seed.attachment_id,
        seed.user_id,
        seed.main_context_id,
        1,
        seed.source_endpoint_id,
    )
    .await
    .expect("reassert current endpoint");
    tx.commit().await.expect("commit idempotent preference");
    let unchanged: (Option<Uuid>, i32) = athena_core_control_service::query_as_checked!(
        "SELECT preferred_compute_endpoint_id, version \
             FROM session_attachments \
             WHERE id = $1 AND user_id = $2",
        seed.attachment_id,
        seed.user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read unchanged preference");
    assert_eq!(unchanged, (Some(seed.source_endpoint_id), 1));

    let mut tx = pool.begin().await.expect("begin changed preference");
    set_attachment_preferred_compute_endpoint_tx(
        &mut tx,
        seed.attachment_id,
        seed.user_id,
        seed.main_context_id,
        1,
        seed.target_endpoint_id,
    )
    .await
    .expect("change endpoint");
    tx.commit().await.expect("commit changed preference");
    let changed: (Option<Uuid>, i32) = athena_core_control_service::query_as_checked!(
        "SELECT preferred_compute_endpoint_id, version \
         FROM session_attachments \
         WHERE id = $1 AND user_id = $2",
        seed.attachment_id,
        seed.user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read changed preference");
    assert_eq!(changed, (Some(seed.target_endpoint_id), 2));
}

#[tokio::test]
async fn initialization_fences_reject_a_to_b_to_a_before_dispatch_and_finalization() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;

    let feature = select_attachment_authoring_context(
        &pool,
        SelectAttachmentAuthoringContext {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            attachment_id: seed.attachment_id,
            authoring_context_id: seed.feature_context_id,
            expected_version: 1,
        },
    )
    .await
    .expect("switch from main to feature")
    .selection;
    let main = select_attachment_authoring_context(
        &pool,
        SelectAttachmentAuthoringContext {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            attachment_id: seed.attachment_id,
            authoring_context_id: seed.main_context_id,
            expected_version: feature.selection_version,
        },
    )
    .await
    .expect("switch from feature back to main")
    .selection;
    assert_eq!(main.selection_version, 3);

    let claim_error = claim_visible_attachment_selection_mutation(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        seed.main_context_id,
        1,
        "attachment_initialization",
        Duration::seconds(30),
    )
    .await
    .expect_err("stale initialization must fail before daemon dispatch");
    assert!(matches!(claim_error, StoreError::Conflict(_)));

    let mut tx = pool.begin().await.expect("begin newer endpoint preference");
    set_attachment_preferred_compute_endpoint_tx(
        &mut tx,
        seed.attachment_id,
        seed.user_id,
        seed.main_context_id,
        main.selection_version,
        seed.target_endpoint_id,
    )
    .await
    .expect("persist newer endpoint preference");
    tx.commit().await.expect("commit newer endpoint preference");

    let mut tx = pool
        .begin()
        .await
        .expect("begin stale initialization finalizer");
    let finalization_error = set_attachment_preferred_compute_endpoint_tx(
        &mut tx,
        seed.attachment_id,
        seed.user_id,
        seed.main_context_id,
        1,
        seed.source_endpoint_id,
    )
    .await
    .expect_err("stale initialization must not overwrite a newer preference");
    assert!(matches!(finalization_error, StoreError::Conflict(_)));
    tx.rollback()
        .await
        .expect("rollback stale initialization finalizer");

    let state: (Uuid, Option<Uuid>, i32) = athena_core_control_service::query_as_checked!(
        "SELECT selected_authoring_context_id, preferred_compute_endpoint_id, version \
             FROM session_attachments WHERE id = $1 AND user_id = $2",
        seed.attachment_id,
        seed.user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read version-fenced attachment");
    assert_eq!(
        state,
        (seed.main_context_id, Some(seed.target_endpoint_id), 4)
    );
}

#[tokio::test]
async fn reuse_existing_accepts_dirty_target_and_changes_only_endpoint_preference() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"b".repeat(40), true).await;
    let dirty_target_head = "d".repeat(40);
    let target_binding_id = seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &dirty_target_head,
        true,
        "dirty-target",
    )
    .await;
    let placement_claim = claim(&pool, &seed).await;
    let plan = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        placement_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::ReuseExisting,
        Duration::seconds(30),
        None,
        None,
    )
    .await
    .expect("prepare reuse_existing");
    assert!(!plan.requires_ensure);
    assert_eq!(
        plan.target_materialization_binding_id,
        Some(target_binding_id)
    );
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.source_endpoint_id
    );

    assert!(matches!(
        finalize_attachment_placement(&pool, &plan, None)
            .await
            .expect_err("reuse_existing requires a current-generation status observation"),
        StoreError::Validation(_)
    ));
    let finalized = finalize_attachment_placement(
        &pool,
        &plan,
        Some(AttachmentPlacementObservation {
            target_kind: "managed_worktree".to_string(),
            authoring_context_id: seed.main_context_id,
            branch_name: "main".to_string(),
            head_sha: dirty_target_head.clone(),
            is_dirty: true,
            materialized_path: "/worktrees/dirty-target".to_string(),
        }),
    )
    .await
    .expect("finalize reuse_existing");
    assert_eq!(finalized, target_binding_id);
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.target_endpoint_id
    );
    assert_eq!(
        selected_context(&pool, &seed, seed.user_id).await,
        seed.main_context_id
    );
    assert_eq!(
        preferred_endpoint_for_user(&pool, seed.peer_attachment_id, seed.peer_user_id).await,
        seed.source_endpoint_id
    );
    let target_observation: (String, bool) = athena_core_control_service::query_as_checked!(
        "SELECT observed_head_sha, observed_is_dirty \
         FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
        target_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read dirty target");
    assert_eq!(target_observation, (dirty_target_head, true));
}

#[tokio::test]
async fn placement_retry_expires_an_elapsed_dispatching_intent() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &seed.published_head,
        false,
        "retry-target",
    )
    .await;

    let first_claim = claim(&pool, &seed).await;
    let first = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        first_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::ReuseExisting,
        Duration::seconds(30),
        None,
        None,
    )
    .await
    .expect("prepare first placement");
    sqlx::query!(
        "UPDATE session_attachment_placement_intents \
         SET lease_expires_at = now() - interval '1 second' WHERE id = $1",
        first.intent_id,
    )
    .execute(&pool)
    .await
    .expect("expire first placement intent lease");
    sqlx::query!(
        "UPDATE session_attachment_mutation_claims \
         SET lease_expires_at = now() - interval '1 second' WHERE id = $1",
        first_claim.id,
    )
    .execute(&pool)
    .await
    .expect("expire first placement claim lease");

    let retry_claim = claim(&pool, &seed).await;
    let retry = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        retry_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::ReuseExisting,
        Duration::seconds(30),
        None,
        None,
    )
    .await
    .expect("retry placement after elapsed dispatch lease");

    let first_state: (String, Option<chrono::DateTime<chrono::Utc>>) =
        athena_core_control_service::query_as_checked!(
            "SELECT status, lease_expires_at \
             FROM session_attachment_placement_intents WHERE id = $1",
            first.intent_id,
        )
        .fetch_one(&pool)
        .await
        .expect("read expired placement intent");
    assert_eq!(first_state, ("expired".to_owned(), None));
    assert_ne!(retry.intent_id, first.intent_id);

    abort_attachment_placement(&pool, &retry, &placement_abort_failure())
        .await
        .expect("clean up retry placement");
}

#[tokio::test]
async fn offline_preferred_binding_remains_available_to_policy_but_not_execution() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET status = 'disconnected', disconnected_at = now(), \
             connection_owner_id = NULL, connection_lease_expires_at = NULL \
         WHERE id = $1",
        seed.source_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("disconnect preferred source");

    let payload = attachment_projection_payload(&pool, seed.attachment_id, seed.user_id)
        .await
        .expect("project offline attachment")
        .expect("attachment payload");
    assert_eq!(payload["state"], "host_unavailable");
    assert_eq!(payload["published_head_sha"], seed.published_head);
    assert!(payload["head_sha"].is_null());
    assert!(payload["worktree_path"].is_null());

    let availability = attachment_availability_decision(&pool, seed.attachment_id, seed.user_id)
        .await
        .expect("resolve offline availability")
        .expect("attachment availability");
    assert_eq!(availability.lifecycle.as_str(), "host_unavailable");
    assert!(availability.run.allowed());

    let run_source =
        resolve_attachment_run_source(&pool, seed.lab_id, seed.user_id, seed.attachment_id)
            .await
            .expect("resolve offline run source")
            .expect("attachment run source");
    assert_eq!(run_source.state, "host_unavailable");
    assert_eq!(
        run_source.published_head_sha,
        Some(seed.published_head.clone())
    );
    assert_eq!(run_source.head_sha, None);
    assert!(!run_source.is_dirty);
    assert!(run_source.availability.run.allowed());

    let runtime = resolve_attachment_runtime_surface(&pool, seed.attachment_id, seed.user_id)
        .await
        .expect("resolve executable surface")
        .expect("logical attachment surface");
    assert_eq!(runtime.materialization_binding_id, None);
    assert_eq!(runtime.host_compute_endpoint_id, None);
    assert_eq!(runtime.connection_generation, None);
    assert_eq!(runtime.worktree_path, None);

    let discovery = list_session_attachment_discovery_projections(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        &[seed.attachment_id],
    )
    .await
    .expect("project offline discovery source");
    assert_eq!(discovery.len(), 1);
    assert_eq!(discovery[0].state, "host_unavailable");
    assert_eq!(discovery[0].head_sha, None);
    assert!(!discovery[0].is_dirty);
    assert_eq!(
        discovery[0].materialization_binding_id,
        Some(seed.source_binding_id)
    );
    assert!(!discovery[0].has_live_host);
}

#[tokio::test]
async fn placement_preserves_the_exact_seed_until_a_branch_switch_retires_it() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let seed_commit = "b".repeat(40);
    let unrelated_commit = "c".repeat(40);

    sqlx::query!(
        "UPDATE session_attachments SET seed_commit_sha = $2 WHERE id = $1",
        seed.attachment_id,
        seed_commit,
    )
    .execute(&pool)
    .await
    .expect("record exact initial seed");
    sqlx::query!(
        "DELETE FROM published_branch_heads WHERE lab_id = $1 AND repo_id = $2",
        seed.lab_id,
        seed.repo_id,
    )
    .execute(&pool)
    .await
    .expect("remove selected branch publication");
    for (commit_sha, marker, created_offset) in [
        (&seed_commit, "seed", "2 minutes"),
        (&unrelated_commit, "unrelated", "1 minute"),
    ] {
        sqlx::query!(
            "INSERT INTO published_snapshots \
                 (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, scan_errors, created_at) \
             VALUES ($1, $2, $3, $4, '{}'::jsonb, $5, '[]'::jsonb, \
                     now() - $6::text::interval)",
            Uuid::new_v4(),
            seed.lab_id,
            seed.repo_id,
            commit_sha,
            serde_json::json!({"marker": marker}),
            created_offset,
        )
        .execute(&pool)
        .await
        .expect("seed published snapshot");
    }
    let unchanged = select_attachment_authoring_context(
        &pool,
        SelectAttachmentAuthoringContext {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            attachment_id: seed.attachment_id,
            authoring_context_id: seed.main_context_id,
            expected_version: 1,
        },
    )
    .await
    .expect("reselect the admitted branch")
    .selection;
    assert_eq!(unchanged.selection_version, 1);

    let mut placement = pool.begin().await.expect("begin endpoint placement");
    set_attachment_preferred_compute_endpoint_tx(
        &mut placement,
        seed.attachment_id,
        seed.user_id,
        seed.main_context_id,
        1,
        seed.target_endpoint_id,
    )
    .await
    .expect("place the admitted selection on another endpoint");
    placement.commit().await.expect("commit endpoint placement");

    let placed_attachment: (Option<String>, i32) = athena_core_control_service::query_as_checked!(
        "SELECT seed_commit_sha, version \
             FROM session_attachments WHERE id = $1 AND user_id = $2",
        seed.attachment_id,
        seed.user_id
    )
    .fetch_one(&pool)
    .await
    .expect("read placed attachment seed");
    assert_eq!(placed_attachment, (Some(seed_commit.clone()), 2));

    sqlx::query!(
        "UPDATE compute_endpoints \
         SET status = 'disconnected', disconnected_at = now(), \
             connection_owner_id = NULL, connection_lease_expires_at = NULL \
         WHERE id = $1",
        seed.source_endpoint_id,
    )
    .execute(&pool)
    .await
    .expect("disconnect initial selection host");

    let run_source =
        resolve_attachment_run_source(&pool, seed.lab_id, seed.user_id, seed.attachment_id)
            .await
            .expect("resolve initial run source")
            .expect("initial run source");
    assert!(matches!(
        run_source.availability.run,
        RunAvailability::PublishedSnapshot { ref commit_sha, .. }
            if commit_sha == &seed_commit
    ));

    let discovery = list_session_attachment_discovery_projections(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        &[seed.attachment_id],
    )
    .await
    .expect("resolve initial discovery projection");
    let [discovery] = discovery.as_slice() else {
        panic!("expected one initial discovery projection");
    };
    assert_eq!(
        discovery.published_snapshot_sha.as_deref(),
        Some(seed_commit.as_str()),
        "a newer snapshot from another branch must never replace the exact seed"
    );
    assert_eq!(
        discovery
            .published_snapshot_payload
            .as_ref()
            .and_then(|payload| payload["marker"].as_str()),
        Some("seed")
    );

    select_attachment_authoring_context(
        &pool,
        SelectAttachmentAuthoringContext {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            attachment_id: seed.attachment_id,
            authoring_context_id: seed.feature_context_id,
            expected_version: 2,
        },
    )
    .await
    .expect("switch attachment branch");

    let switched_attachment: (Option<String>, i32) =
        athena_core_control_service::query_as_checked!(
            "SELECT seed_commit_sha, version \
             FROM session_attachments WHERE id = $1 AND user_id = $2",
            seed.attachment_id,
            seed.user_id
        )
        .fetch_one(&pool)
        .await
        .expect("read switched attachment seed");
    assert_eq!(switched_attachment, (None, 3));

    let switched_run_source =
        resolve_attachment_run_source(&pool, seed.lab_id, seed.user_id, seed.attachment_id)
            .await
            .expect("resolve switched run source")
            .expect("switched run source");
    assert!(matches!(
        switched_run_source.availability.run,
        RunAvailability::Blocked {
            reason: SurfaceBlockReason::PendingInitialization,
            ..
        }
    ));
    let switched_discovery = list_session_attachment_discovery_projections(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        &[seed.attachment_id],
    )
    .await
    .expect("resolve switched discovery projection");
    assert_eq!(
        switched_discovery[0].published_snapshot_sha, None,
        "the original attachment seed must not follow a later branch selection"
    );

    select_attachment_authoring_context(
        &pool,
        SelectAttachmentAuthoringContext {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            attachment_id: seed.attachment_id,
            authoring_context_id: seed.main_context_id,
            expected_version: 3,
        },
    )
    .await
    .expect("switch attachment back to its admitted branch");
    let restored_attachment: (Option<String>, i32) =
        athena_core_control_service::query_as_checked!(
            "SELECT seed_commit_sha, version \
             FROM session_attachments WHERE id = $1 AND user_id = $2",
            seed.attachment_id,
            seed.user_id
        )
        .fetch_one(&pool)
        .await
        .expect("read restored attachment seed");
    assert_eq!(restored_attachment, (None, 4));
}

#[tokio::test]
async fn portable_uses_durably_observed_clean_state_after_source_disconnects() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET status = 'disconnected', disconnected_at = now(), \
             connection_owner_id = NULL, connection_lease_expires_at = NULL \
         WHERE id = $1",
        seed.source_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("disconnect clean source");

    let placement_claim = claim(&pool, &seed).await;
    let plan = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        placement_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::Portable,
        Duration::seconds(30),
        None,
        None,
    )
    .await
    .expect("prepare portable placement from durable clean observation");
    assert!(plan.requires_ensure);
    assert_eq!(
        plan.source_materialization_binding_id,
        Some(seed.source_binding_id)
    );
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.source_endpoint_id
    );

    finalize_attachment_placement(
        &pool,
        &plan,
        Some(AttachmentPlacementObservation {
            target_kind: "managed_worktree".to_string(),
            authoring_context_id: seed.main_context_id,
            branch_name: "main".to_string(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            materialized_path: "/worktrees/offline-portable-target".to_string(),
        }),
    )
    .await
    .expect("finalize portable placement from durable clean observation");
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.target_endpoint_id
    );
    let source: (String, bool) = athena_core_control_service::query_as_checked!(
        "SELECT observed_head_sha, observed_is_dirty \
         FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
        seed.source_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read untouched disconnected source");
    assert_eq!(source, (seed.published_head, false));
}

#[tokio::test]
async fn portable_uses_exact_clean_published_released_root_as_source() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    release_source_repository_root(&pool, &seed).await;

    let placement_claim = claim(&pool, &seed).await;
    let plan = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        placement_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::Portable,
        Duration::seconds(30),
        None,
        None,
    )
    .await
    .expect("prepare automatic placement from released clean published source");
    assert_eq!(
        plan.source_materialization_binding_id,
        Some(seed.source_binding_id)
    );

    finalize_attachment_placement(
        &pool,
        &plan,
        Some(AttachmentPlacementObservation {
            target_kind: "managed_worktree".to_string(),
            authoring_context_id: seed.main_context_id,
            branch_name: "main".to_string(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            materialized_path: "/worktrees/released-source-portable-target".to_string(),
        }),
    )
    .await
    .expect("finalize automatic placement from released clean published source");
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.target_endpoint_id
    );
    let source_state: (String, bool) = athena_core_control_service::query_as_checked!(
        "SELECT binding_state, released_at IS NOT NULL AS \"released!\" \
         FROM context_materialization_bindings WHERE id = $1",
        seed.source_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read preserved released source");
    assert_eq!(source_state, ("released".to_string(), true));
}

#[tokio::test]
async fn portable_rejects_released_root_without_exact_clean_published_proof() {
    for invalid_source in ["dirty", "unpublished", "uncertain"] {
        let Some(pool) = connect().await else { return };
        let source_head = if invalid_source == "unpublished" {
            "b".repeat(40)
        } else {
            "a".repeat(40)
        };
        let seed = seed(&pool, &source_head, invalid_source == "dirty").await;
        if invalid_source == "uncertain" {
            sqlx::query!(
                "UPDATE context_materialization_observations \
                 SET observation_confidence = 'uncertain' \
                 WHERE materialization_binding_id = $1",
                seed.source_binding_id
            )
            .execute(&pool)
            .await
            .expect("mark released source observation uncertain");
        }
        release_source_repository_root(&pool, &seed).await;
        let message = assert_portable_rejected_without_side_effects(
            &pool,
            &seed,
            "released source still requires exact clean published proof",
        )
        .await;
        let reason = match invalid_source {
            "dirty" => "source checkout is dirty",
            "unpublished" => "source HEAD differs from published HEAD",
            "uncertain" => "observation confidence is uncertain",
            _ => unreachable!(),
        };
        assert!(message.contains(reason), "{message}");
    }
}

#[tokio::test]
async fn portable_rejects_observed_dirty_or_unpublished_source_without_fallback() {
    for (source_head, source_dirty) in [("a".repeat(40), true), ("b".repeat(40), false)] {
        let Some(pool) = connect().await else { return };
        let seed = seed(&pool, &source_head, source_dirty).await;
        assert_portable_rejected_without_side_effects(
            &pool,
            &seed,
            "dirty or unpublished source cannot port automatically",
        )
        .await;
    }
}

#[tokio::test]
async fn portable_requires_a_current_daemon_observation() {
    for invalid_source in [
        "runner",
        "revoked",
        "missing_observation",
        "missing_last_seen",
        "missing_observation_generation",
    ] {
        let Some(pool) = connect().await else { return };
        let seed = seed(&pool, &"a".repeat(40), false).await;
        match invalid_source {
            "runner" => {
                sqlx::query!(
                    "UPDATE compute_endpoints SET kind = 'runner' WHERE id = $1",
                    seed.source_endpoint_id
                )
                .execute(&pool)
                .await
                .expect("mark portable source as runner");
            }
            "revoked" => {
                sqlx::query!(
                    "UPDATE compute_endpoints SET revoked_at = now() WHERE id = $1",
                    seed.source_endpoint_id
                )
                .execute(&pool)
                .await
                .expect("revoke portable source");
            }
            "missing_observation" => {
                sqlx::query!(
                    "DELETE FROM context_materialization_observations \
                     WHERE materialization_binding_id = $1",
                    seed.source_binding_id
                )
                .execute(&pool)
                .await
                .expect("remove portable source observation");
            }
            "missing_last_seen" => {
                sqlx::query!(
                    "UPDATE context_materialization_observations \
                     SET last_seen_at = NULL WHERE materialization_binding_id = $1",
                    seed.source_binding_id
                )
                .execute(&pool)
                .await
                .expect("clear portable source observation timestamp");
            }
            "missing_observation_generation" => {
                sqlx::query!(
                    "UPDATE context_materialization_observations \
                     SET connection_generation = NULL WHERE materialization_binding_id = $1",
                    seed.source_binding_id
                )
                .execute(&pool)
                .await
                .expect("clear portable source observation generation");
            }
            _ => unreachable!("enumerated invalid portable source"),
        }
        let message = assert_portable_rejected_without_side_effects(
            &pool,
            &seed,
            "portable source requires a current daemon observation",
        )
        .await;
        let reason = match invalid_source {
            "runner" => "preferred endpoint is not a daemon",
            "revoked" => "preferred endpoint is revoked",
            "missing_observation" => "durable observation is missing or inaccessible",
            "missing_last_seen" => "observation timestamp is missing",
            "missing_observation_generation" => "observation generation is missing",
            _ => unreachable!(),
        };
        assert!(message.contains(reason), "{message}");
    }
}

#[tokio::test]
async fn portable_rejects_offline_stale_or_missing_durable_generation() {
    for invalid_generation in ["stale_observation", "missing_endpoint_generation"] {
        let Some(pool) = connect().await else { return };
        let seed = seed(&pool, &"a".repeat(40), false).await;
        sqlx::query!(
            "UPDATE compute_endpoints \
             SET status = 'disconnected', disconnected_at = now(), \
                 connection_owner_id = NULL, connection_lease_expires_at = NULL \
             WHERE id = $1",
            seed.source_endpoint_id
        )
        .execute(&pool)
        .await
        .expect("disconnect portable source");
        match invalid_generation {
            "stale_observation" => {
                sqlx::query!(
                    "UPDATE context_materialization_observations \
                     SET connection_generation = $2 WHERE materialization_binding_id = $1",
                    seed.source_binding_id,
                    SOURCE_GENERATION - 1
                )
                .execute(&pool)
                .await
                .expect("stale portable source observation");
            }
            "missing_endpoint_generation" => {
                sqlx::query!(
                    "UPDATE compute_endpoints SET connection_generation = NULL WHERE id = $1",
                    seed.source_endpoint_id
                )
                .execute(&pool)
                .await
                .expect("clear portable source durable generation");
            }
            _ => unreachable!("enumerated invalid portable generation"),
        }
        let message = assert_portable_rejected_without_side_effects(
            &pool,
            &seed,
            "portable source generation proof must be current",
        )
        .await;
        let reason = match invalid_generation {
            "stale_observation" => "observation generation is stale",
            "missing_endpoint_generation" => "endpoint generation is missing",
            _ => unreachable!(),
        };
        assert!(message.contains(reason), "{message}");
    }
}

#[tokio::test]
async fn placement_never_overwrites_a_non_exact_repository_root() {
    for strategy in [
        AttachmentPlacementPolicy::Portable,
        AttachmentPlacementPolicy::PublishedHead,
    ] {
        let Some(pool) = connect().await else { return };
        let seed = seed(&pool, &"a".repeat(40), false).await;
        let divergent_head = "b".repeat(40);
        let target_binding_id = seed_binding(
            &pool,
            seed.main_context_id,
            seed.workspace_id,
            seed.target_endpoint_id,
            TARGET_GENERATION,
            &divergent_head,
            false,
            "divergent-root",
        )
        .await;
        sqlx::query!(
            "UPDATE context_materialization_bindings \
             SET binding_kind = 'repository_root' WHERE id = $1",
            target_binding_id
        )
        .execute(&pool)
        .await
        .expect("mark target as repository root");

        let placement_claim = claim(&pool, &seed).await;
        let error = prepare_attachment_placement(
            &pool,
            Uuid::new_v4(),
            placement_claim,
            seed.target_endpoint_id,
            TARGET_GENERATION,
            strategy,
            Duration::seconds(30),
            None,
            None,
        )
        .await
        .expect_err("placement must not overwrite a divergent repository root");
        assert!(matches!(error, StoreError::Conflict(_)));
        assert_eq!(
            preferred_endpoint(&pool, &seed).await,
            seed.source_endpoint_id
        );
        let target: (String, bool) = athena_core_control_service::query_as_checked!(
            "SELECT observed_head_sha, observed_is_dirty \
             FROM context_materialization_observations \
             WHERE materialization_binding_id = $1",
            target_binding_id
        )
        .fetch_one(&pool)
        .await
        .expect("read untouched repository root");
        assert_eq!(target, (divergent_head, false));
        complete_attachment_mutation_claim(&pool, placement_claim, false)
            .await
            .expect("release rejected placement claim");
    }
}

#[tokio::test]
async fn released_repository_root_requires_explicit_published_head_for_new_worktree() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    release_target_repository_root(&pool, &seed).await;

    let portable_claim = claim(&pool, &seed).await;
    let portable_error = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        portable_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::Portable,
        Duration::seconds(30),
        None,
        None,
    )
    .await
    .expect_err("portable placement must not replace a released repository root");
    assert!(matches!(
        portable_error,
        StoreError::Conflict(message) if message.contains("released repository root")
    ));
    complete_attachment_mutation_claim(&pool, portable_claim, false)
        .await
        .expect("release rejected portable claim");

    let published_head_claim = claim(&pool, &seed).await;
    let plan = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        published_head_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::PublishedHead,
        Duration::seconds(30),
        None,
        None,
    )
    .await
    .expect("explicit published-head placement may replace released root demand");
    assert!(plan.requires_ensure);
    assert_eq!(plan.target_kind, "managed_worktree");
    assert!(plan.target_materialization_binding_id.is_none());

    let binding_id = finalize_attachment_placement(
        &pool,
        &plan,
        Some(AttachmentPlacementObservation {
            target_kind: "managed_worktree".to_string(),
            authoring_context_id: seed.main_context_id,
            branch_name: "main".to_string(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            materialized_path: "/worktrees/explicit-published-target".to_string(),
        }),
    )
    .await
    .expect("finalize explicit published-head placement");
    assert_ne!(binding_id, seed.source_binding_id);
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.target_endpoint_id
    );
    assert!(has_released_repository_root_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
    )
    .await
    .expect("read preserved released repository root"));
}

#[tokio::test]
async fn portable_ensures_exact_published_commit_then_changes_preference() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let placement_claim = claim(&pool, &seed).await;
    let plan = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        placement_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::Portable,
        Duration::seconds(30),
        None,
        None,
    )
    .await
    .expect("prepare portable placement");
    assert!(plan.requires_ensure);
    assert_eq!(
        plan.published_head_sha.as_deref(),
        Some(seed.published_head.as_str())
    );
    assert_eq!(
        plan.source_materialization_binding_id,
        Some(seed.source_binding_id)
    );
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.source_endpoint_id
    );

    let target_binding_id = finalize_attachment_placement(
        &pool,
        &plan,
        Some(AttachmentPlacementObservation {
            target_kind: "managed_worktree".to_string(),
            authoring_context_id: seed.main_context_id,
            branch_name: "main".to_string(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            materialized_path: "/worktrees/portable-target".to_string(),
        }),
    )
    .await
    .expect("finalize portable placement");
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.target_endpoint_id
    );
    let target: (String, bool) = athena_core_control_service::query_as_checked!(
        "SELECT observed_head_sha, observed_is_dirty \
         FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
        target_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read portable target");
    assert_eq!(target, (seed.published_head.clone(), false));
    let source: (String, bool) = athena_core_control_service::query_as_checked!(
        "SELECT observed_head_sha, observed_is_dirty \
         FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
        seed.source_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read portable source");
    assert_eq!(source, (seed.published_head, false));
}

#[tokio::test]
async fn ensured_placement_cannot_retarget_an_existing_binding_path() {
    let Some(pool) = connect().await else { return };
    let dirty_target_head = "d".repeat(40);
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let target_binding_id = seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &dirty_target_head,
        true,
        "existing-target",
    )
    .await;
    let placement_claim = claim(&pool, &seed).await;
    let plan = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        placement_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::PublishedHead,
        Duration::seconds(30),
        None,
        None,
    )
    .await
    .expect("prepare published-head replacement");
    assert!(plan.requires_ensure);
    assert_eq!(
        plan.target_materialization_binding_id,
        Some(target_binding_id)
    );
    assert_eq!(
        plan.target_materialized_path.as_deref(),
        Some("/worktrees/existing-target")
    );

    let error = finalize_attachment_placement(
        &pool,
        &plan,
        Some(AttachmentPlacementObservation {
            target_kind: "managed_worktree".to_string(),
            authoring_context_id: seed.main_context_id,
            branch_name: "main".to_string(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            materialized_path: "/worktrees/other-target".to_string(),
        }),
    )
    .await
    .expect_err("existing binding path must remain fixed");
    assert!(matches!(error, StoreError::Conflict(_)));

    let target: (String, String, bool) = athena_core_control_service::query_as_checked!(
        "SELECT binding.materialized_path, observation.observed_head_sha, \
                observation.observed_is_dirty \
         FROM context_materialization_bindings binding \
         JOIN context_materialization_observations observation \
           ON observation.materialization_binding_id = binding.id \
         WHERE binding.id = $1",
        target_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read unchanged target binding");
    assert_eq!(
        target,
        (
            "/worktrees/existing-target".to_string(),
            dirty_target_head.clone(),
            true,
        )
    );

    sqlx::query!(
        "UPDATE context_materialization_bindings \
         SET materialized_path = '/worktrees/concurrent-target' \
         WHERE id = $1",
        target_binding_id
    )
    .execute(&pool)
    .await
    .expect("simulate binding geometry change after prepare");
    let error = finalize_attachment_placement(
        &pool,
        &plan,
        Some(AttachmentPlacementObservation {
            target_kind: "managed_worktree".to_string(),
            authoring_context_id: seed.main_context_id,
            branch_name: "main".to_string(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            materialized_path: "/worktrees/existing-target".to_string(),
        }),
    )
    .await
    .expect_err("stale plan must not restore changed binding geometry");
    assert!(matches!(error, StoreError::Conflict(_)));
    let target: (String, String, bool) = athena_core_control_service::query_as_checked!(
        "SELECT binding.materialized_path, observation.observed_head_sha, \
                observation.observed_is_dirty \
         FROM context_materialization_bindings binding \
         JOIN context_materialization_observations observation \
           ON observation.materialization_binding_id = binding.id \
         WHERE binding.id = $1",
        target_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read concurrently changed target binding");
    assert_eq!(
        target,
        (
            "/worktrees/concurrent-target".to_string(),
            dirty_target_head,
            true,
        )
    );
    assert_ne!(
        preferred_endpoint(&pool, &seed).await,
        seed.target_endpoint_id
    );
    abort_attachment_placement(&pool, &plan, &placement_abort_failure())
        .await
        .expect("abort rejected placement");
}

#[tokio::test]
async fn binding_observation_upsert_never_retargets_existing_geometry() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let mut tx = pool.begin().await.expect("begin binding observation");
    let error = upsert_materialization_binding_observation_tx(
        &mut tx,
        seed.source_binding_id,
        seed.attachment_id,
        seed.user_id,
        seed.main_context_id,
        seed.source_endpoint_id,
        seed.workspace_id,
        "managed_worktree",
        "/worktrees/retargeted-source",
        Some(SOURCE_GENERATION),
        &seed.published_head,
        false,
    )
    .await
    .expect_err("binding observation must not retarget an existing path");
    assert!(matches!(error, StoreError::Conflict(_)));
    tx.rollback().await.expect("rollback rejected observation");

    let mut identity_tx = pool.begin().await.expect("begin binding identity check");
    let error = upsert_materialization_binding_observation_tx(
        &mut identity_tx,
        Uuid::new_v4(),
        seed.attachment_id,
        seed.user_id,
        seed.main_context_id,
        seed.source_endpoint_id,
        seed.workspace_id,
        "managed_worktree",
        "/worktrees/source",
        Some(SOURCE_GENERATION),
        &seed.published_head,
        false,
    )
    .await
    .expect_err("binding observation must preserve its preallocated identity");
    assert!(matches!(error, StoreError::Conflict(_)));
    identity_tx
        .rollback()
        .await
        .expect("rollback rejected binding identity");

    let source: (String, String, bool) = athena_core_control_service::query_as_checked!(
        "SELECT binding.materialized_path, observation.observed_head_sha, \
                observation.observed_is_dirty \
         FROM context_materialization_bindings binding \
         JOIN context_materialization_observations observation \
           ON observation.materialization_binding_id = binding.id \
         WHERE binding.id = $1",
        seed.source_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read unchanged source binding");
    assert_eq!(
        source,
        ("/worktrees/source".to_string(), seed.published_head, false,)
    );
}

#[tokio::test]
async fn exact_target_reuse_rejects_binding_geometry_changed_after_prepare() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let target_binding_id = seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &seed.published_head,
        false,
        "exact-target",
    )
    .await;
    let placement_claim = claim(&pool, &seed).await;
    let plan = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        placement_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::Portable,
        Duration::seconds(30),
        None,
        None,
    )
    .await
    .expect("prepare exact target reuse");
    assert!(!plan.requires_ensure);
    assert_eq!(
        plan.target_materialization_binding_id,
        Some(target_binding_id)
    );
    assert_eq!(
        plan.target_materialized_path.as_deref(),
        Some("/worktrees/exact-target")
    );

    sqlx::query!(
        "UPDATE context_materialization_observations \
         SET observed_is_dirty = true, updated_at = now() \
         WHERE materialization_binding_id = $1",
        target_binding_id
    )
    .execute(&pool)
    .await
    .expect("change exact target observation after prepare");
    let error = finalize_attachment_placement(&pool, &plan, None)
        .await
        .expect_err("exact target reuse must revalidate its clean observation");
    assert!(matches!(error, StoreError::Conflict(_)));
    sqlx::query!(
        "UPDATE context_materialization_observations \
         SET observed_is_dirty = false, updated_at = now() \
         WHERE materialization_binding_id = $1",
        target_binding_id
    )
    .execute(&pool)
    .await
    .expect("restore exact target observation");
    sqlx::query!(
        "UPDATE context_materialization_bindings \
         SET materialized_path = '/worktrees/concurrent-target' \
         WHERE id = $1",
        target_binding_id
    )
    .execute(&pool)
    .await
    .expect("simulate binding geometry change after prepare");
    let error = finalize_attachment_placement(&pool, &plan, None)
        .await
        .expect_err("exact target reuse must retain its planned geometry");
    assert!(matches!(error, StoreError::Conflict(_)));
    let path: String = sqlx::query_scalar!(
        "SELECT materialized_path FROM context_materialization_bindings WHERE id = $1",
        target_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read concurrently changed target binding");
    assert_eq!(path, "/worktrees/concurrent-target");
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.source_endpoint_id
    );
    abort_attachment_placement(&pool, &plan, &placement_abort_failure())
        .await
        .expect("abort rejected placement");
}

#[tokio::test]
async fn placement_does_not_retarget_a_binding_created_after_prepare() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let placement_claim = claim(&pool, &seed).await;
    let plan = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        placement_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::Portable,
        Duration::seconds(30),
        None,
        None,
    )
    .await
    .expect("prepare target placement");
    assert!(plan.requires_ensure);
    assert!(plan.target_materialization_binding_id.is_none());

    let concurrent_head = "d".repeat(40);
    let concurrent_binding_id = seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &concurrent_head,
        true,
        "concurrent-target",
    )
    .await;
    let error = finalize_attachment_placement(
        &pool,
        &plan,
        Some(AttachmentPlacementObservation {
            target_kind: "managed_worktree".to_string(),
            authoring_context_id: seed.main_context_id,
            branch_name: "main".to_string(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            materialized_path: "/worktrees/ensured-target".to_string(),
        }),
    )
    .await
    .expect_err("placement must not retarget a binding created after prepare");
    assert!(matches!(error, StoreError::Conflict(_)));
    let concurrent: (String, String, bool) = athena_core_control_service::query_as_checked!(
        "SELECT binding.materialized_path, observation.observed_head_sha, \
                observation.observed_is_dirty \
         FROM context_materialization_bindings binding \
         JOIN context_materialization_observations observation \
           ON observation.materialization_binding_id = binding.id \
         WHERE binding.id = $1",
        concurrent_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read concurrent target binding");
    assert_eq!(
        concurrent,
        (
            "/worktrees/concurrent-target".to_string(),
            concurrent_head,
            true,
        )
    );
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.source_endpoint_id
    );
    abort_attachment_placement(&pool, &plan, &placement_abort_failure())
        .await
        .expect("abort rejected placement");
}

#[tokio::test]
async fn placement_rejects_target_disconnect_after_prepare() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let placement_claim = claim(&pool, &seed).await;
    let plan = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        placement_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::Portable,
        Duration::seconds(30),
        None,
        None,
    )
    .await
    .expect("prepare target placement");
    assert!(plan.requires_ensure);

    sqlx::query!(
        "UPDATE compute_endpoints \
         SET status = 'disconnected', disconnected_at = now(), \
             connection_owner_id = NULL, connection_generation = NULL, \
             connection_lease_expires_at = NULL \
         WHERE id = $1",
        seed.target_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("disconnect target after prepare");
    let error = finalize_attachment_placement(
        &pool,
        &plan,
        Some(AttachmentPlacementObservation {
            target_kind: "managed_worktree".to_string(),
            authoring_context_id: seed.main_context_id,
            branch_name: "main".to_string(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            materialized_path: "/worktrees/disconnected-target".to_string(),
        }),
    )
    .await
    .expect_err("disconnected placement target must fail closed");
    assert!(matches!(error, StoreError::Conflict(_)));
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.source_endpoint_id
    );
    let binding_exists: bool = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM context_materialization_bindings \
         WHERE authoring_context_id = $1 AND compute_endpoint_id = $2 \
           AND binding_state = 'active' AND released_at IS NULL) AS \"value!\"",
        seed.main_context_id,
        seed.target_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .expect("check disconnected target binding");
    assert!(!binding_exists);
    abort_attachment_placement(&pool, &plan, &placement_abort_failure())
        .await
        .expect("abort rejected placement");
}

#[tokio::test]
async fn placement_rejects_repository_mount_change_after_prepare() {
    let Some(pool) = connect().await else { return };
    for changed_fact in ["local_path", "canonical_remote_name"] {
        let seed = seed(&pool, &"a".repeat(40), false).await;
        let placement_claim = claim(&pool, &seed).await;
        let plan = prepare_attachment_placement(
            &pool,
            Uuid::new_v4(),
            placement_claim,
            seed.target_endpoint_id,
            TARGET_GENERATION,
            AttachmentPlacementPolicy::Portable,
            Duration::seconds(30),
            None,
            None,
        )
        .await
        .expect("prepare target placement");
        assert!(plan.requires_ensure);

        match changed_fact {
            "local_path" => {
                sqlx::query!(
                    "UPDATE compute_endpoint_repository_mounts \
                     SET local_path = '/repos/changed-after-prepare' \
                     WHERE compute_endpoint_id = $1 AND workspace_id = $2",
                    seed.target_endpoint_id,
                    seed.workspace_id
                )
                .execute(&pool)
                .await
                .expect("change target repository mount path");
            }
            "canonical_remote_name" => {
                sqlx::query!(
                    "UPDATE compute_endpoint_repository_mounts \
                     SET canonical_remote_name = 'upstream' \
                     WHERE compute_endpoint_id = $1 AND workspace_id = $2",
                    seed.target_endpoint_id,
                    seed.workspace_id
                )
                .execute(&pool)
                .await
                .expect("change target repository remote");
            }
            _ => unreachable!("covered mount fact"),
        }
        let error = finalize_attachment_placement(
            &pool,
            &plan,
            Some(AttachmentPlacementObservation {
                target_kind: "managed_worktree".to_string(),
                authoring_context_id: seed.main_context_id,
                branch_name: "main".to_string(),
                head_sha: seed.published_head.clone(),
                is_dirty: false,
                materialized_path: "/worktrees/mount-change-target".to_string(),
            }),
        )
        .await
        .expect_err("changed repository mount must fail placement");
        assert!(matches!(error, StoreError::Conflict(_)));
        assert_eq!(
            preferred_endpoint(&pool, &seed).await,
            seed.source_endpoint_id
        );
        abort_attachment_placement(&pool, &plan, &placement_abort_failure())
            .await
            .expect("abort rejected placement");
    }
}

#[tokio::test]
async fn published_head_places_without_source_continuity_and_leaves_dirty_source_untouched() {
    let Some(pool) = connect().await else { return };
    let dirty_head = "b".repeat(40);
    let seed = seed(&pool, &dirty_head, true).await;
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET status = 'disconnected', disconnected_at = now(), \
             connection_owner_id = NULL, connection_generation = NULL, \
             connection_lease_expires_at = NULL \
         WHERE id = $1",
        seed.source_endpoint_id
    )
    .execute(&pool)
    .await
    .expect("disconnect dirty source");
    let placement_claim = claim(&pool, &seed).await;
    let plan = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        placement_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::PublishedHead,
        Duration::seconds(30),
        None,
        None,
    )
    .await
    .expect("prepare published_head placement");
    assert!(plan.requires_ensure);
    assert!(plan.source_materialization_binding_id.is_none());
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.source_endpoint_id
    );

    let dirty_target = AttachmentPlacementObservation {
        target_kind: "managed_worktree".to_string(),
        authoring_context_id: seed.main_context_id,
        branch_name: "main".to_string(),
        head_sha: seed.published_head.clone(),
        is_dirty: true,
        materialized_path: "/worktrees/published-target".to_string(),
    };
    assert!(matches!(
        finalize_attachment_placement(&pool, &plan, Some(dirty_target)).await,
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.source_endpoint_id
    );

    finalize_attachment_placement(
        &pool,
        &plan,
        Some(AttachmentPlacementObservation {
            target_kind: "managed_worktree".to_string(),
            authoring_context_id: seed.main_context_id,
            branch_name: "main".to_string(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            materialized_path: "/worktrees/published-target".to_string(),
        }),
    )
    .await
    .expect("finalize published_head placement");
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.target_endpoint_id
    );
    let source: (String, bool, String) = athena_core_control_service::query_as_checked!(
        "SELECT observation.observed_head_sha, observation.observed_is_dirty, \
                binding.materialized_path \
         FROM context_materialization_observations observation \
         JOIN context_materialization_bindings binding \
           ON binding.id = observation.materialization_binding_id \
         WHERE observation.materialization_binding_id = $1",
        seed.source_binding_id
    )
    .fetch_one(&pool)
    .await
    .expect("read untouched dirty source");
    assert_eq!(source, (dirty_head, true, "/worktrees/source".to_string()));
}

async fn prepare_attachment_placement(
    pool: &sqlx::PgPool,
    operation_id: Uuid,
    claim: athena_core_control_service::store::session_attachment_mutations::AttachmentMutationClaim,
    target_compute_endpoint_id: Uuid,
    target_connection_generation: i64,
    policy: athena_core_control_service::store::session_attachments::AttachmentPlacementPolicy,
    lease_duration: chrono::Duration,
    expected_selection_version: Option<i32>,
    expected_authoring_placement_scope: Option<
        athena_core_control::authoring_placement::AuthoringPlacementScope,
    >,
) -> Result<
    athena_core_control_service::store::session_attachments::AttachmentPlacementPlan,
    athena_core_control_service::store::StoreError,
> {
    let mut tx = pool.begin().await?;
    let plan =
        athena_core_control_service::store::session_attachments::prepare_attachment_placement_tx(
            &mut tx,
            operation_id,
            claim,
            target_compute_endpoint_id,
            target_connection_generation,
            policy,
            lease_duration,
            expected_selection_version,
            expected_authoring_placement_scope,
            None,
        )
        .await?;
    tx.commit().await?;
    Ok(plan)
}

async fn seed_checkout_reference(
    pool: &PgPool,
    seed: &Seed,
    context_id: Uuid,
    endpoint_id: Uuid,
) -> Seed {
    let mut reference = seed.clone();
    reference.session_id = Uuid::new_v4();
    reference.attachment_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, total_turns, total_cost_microusd) \
         VALUES ($1, $2, $3, 'Checkout reference', 0, 0, 0, 0)",
        reference.session_id,
        seed.lab_id,
        seed.user_id
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, \
              selected_authoring_context_id, preferred_compute_endpoint_id) \
         SELECT $1, $2, $3, workspace_id, 0, branch_name, id, $5 \
         FROM authoring_contexts WHERE id = $4",
        reference.attachment_id,
        reference.session_id,
        seed.user_id,
        context_id,
        endpoint_id
    )
    .execute(pool)
    .await
    .unwrap();
    reference
}

async fn attachment_preference_version(pool: &PgPool, attachment_id: Uuid) -> (Option<Uuid>, i32) {
    athena_core_control_service::query_as_checked!(
        (Option<Uuid>, i32),
        "SELECT preferred_compute_endpoint_id, version FROM session_attachments WHERE id = $1",
        attachment_id
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn share_adoption_clone(pool: &PgPool, source: Uuid, target: Uuid, workspace: Uuid) {
    sqlx::query!("UPDATE compute_endpoints target SET machine_id = source.machine_id FROM compute_endpoints source WHERE source.id = $1 AND target.id = $2", source, target)
        .execute(pool).await.unwrap();
    sqlx::query!("UPDATE compute_endpoint_repository_mounts target SET local_path = source.local_path FROM compute_endpoint_repository_mounts source WHERE source.compute_endpoint_id = $1 AND target.compute_endpoint_id = $2 AND source.workspace_id = $3 AND target.workspace_id = $3", source, target, workspace)
        .execute(pool).await.unwrap();
}

async fn prepare_adoption(
    pool: &PgPool,
    seed: &Seed,
    source_binding_id: Uuid,
    target_endpoint_id: Uuid,
    selection_version: i32,
) -> athena_core_control_service::store::session_attachments::AttachmentPlacementPlan {
    let source_endpoint = sqlx::query_scalar!(
        "SELECT compute_endpoint_id FROM context_materialization_bindings WHERE id = $1",
        source_binding_id
    )
    .fetch_one(pool)
    .await
    .unwrap();
    share_adoption_clone(pool, source_endpoint, target_endpoint_id, seed.workspace_id).await;
    let placement_claim = claim(pool, seed).await;
    let mut tx = pool.begin().await.unwrap();
    let plan =
        athena_core_control_service::store::session_attachments::prepare_attachment_placement_tx(
            &mut tx,
            Uuid::new_v4(),
            placement_claim,
            target_endpoint_id,
            TARGET_GENERATION,
            AttachmentPlacementPolicy::Automatic,
            Duration::seconds(30),
            Some(selection_version),
            None,
            Some(athena_core_control_service::store::session_attachments::ManagedWorktreeAdoption {
                source_binding_id: Some(source_binding_id),
                worktree_path: sqlx::query_scalar!("SELECT materialized_path FROM context_materialization_bindings WHERE id = $1", source_binding_id).fetch_one(pool).await.unwrap(),
            }),
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    plan
}

#[tokio::test]
async fn adoption_atomically_moves_all_exact_checkout_references_and_preparation_uses_the_new_owner(
) {
    use athena_core_control_service::store::session_attachments as attachments;
    let Some(pool) = connect().await else { return };
    let unpublished = "b".repeat(40);
    let seed = seed(&pool, &unpublished, true).await;
    // Both attachment owners must be allowed to continue on the new endpoint.
    sqlx::query!(
        "UPDATE compute_pools SET scope = 'lab', owner_user_id = NULL WHERE id = $1",
        seed.compute_pool_id
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "DELETE FROM published_branch_heads WHERE lab_id = $1 AND repo_id = $2 AND branch_name = 'main'",
        seed.lab_id, seed.repo_id
    ).execute(&pool).await.unwrap();
    let unrelated_endpoint = seed_endpoint(
        &pool,
        seed.compute_pool_id,
        seed.user_id,
        seed.workspace_id,
        TARGET_GENERATION,
        "unrelated",
    )
    .await;
    let unrelated_binding = seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        unrelated_endpoint,
        TARGET_GENERATION,
        &unpublished,
        true,
        "unrelated",
    )
    .await;
    let other_context = seed_checkout_reference(
        &pool,
        &seed,
        seed.feature_context_id,
        seed.source_endpoint_id,
    )
    .await;
    let other_preference =
        seed_checkout_reference(&pool, &seed, seed.main_context_id, unrelated_endpoint).await;
    let other_session =
        seed_checkout_reference(&pool, &seed, seed.main_context_id, seed.source_endpoint_id).await;
    let archived =
        seed_checkout_reference(&pool, &seed, seed.main_context_id, seed.source_endpoint_id).await;
    sqlx::query!(
        "UPDATE athena_sessions SET archived_at = now() WHERE id = $1",
        archived.session_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let route = athena_core_control::SessionAttachmentRoute {
        attachment_id: seed.attachment_id,
        workspace_id: seed.workspace_id,
        selection_version: 1,
        authoring_context_id: seed.main_context_id,
        repo_id: seed.repo_id.clone(),
        branch_name: "main".into(),
        published_head_sha: None,
        materialization_binding_id: Some(seed.source_binding_id),
        compute_endpoint_id: Some(seed.source_endpoint_id),
        connection_generation: Some(SOURCE_GENERATION),
        target_kind: Some("managed_worktree".into()),
        worktree_path: Some("/worktrees/source".into()),
    };
    let plan = prepare_adoption(
        &pool,
        &seed,
        seed.source_binding_id,
        seed.target_endpoint_id,
        1,
    )
    .await;
    assert!(plan.published_head_sha.is_none());
    // Recovery must use the same finalization as the original request.
    let recovered =
        attachments::load_attachment_placement_plan_for_projection(&pool, plan.operation_id, true)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        recovered.source_materialization_binding_id,
        Some(seed.source_binding_id)
    );
    let observation = AttachmentPlacementObservation {
        target_kind: "managed_worktree".into(),
        authoring_context_id: seed.main_context_id,
        branch_name: "main".into(),
        head_sha: unpublished.clone(),
        is_dirty: true,
        materialized_path: "/worktrees/source".into(),
    };
    let (foreground, recovery) = tokio::join!(
        finalize_attachment_placement(&pool, &plan, Some(observation.clone())),
        finalize_attachment_placement(&pool, &recovered, Some(observation.clone())),
    );
    assert_ne!(
        foreground.is_ok(),
        recovery.is_ok(),
        "only one finalizer commits"
    );
    let binding_id = foreground.or(recovery).unwrap();
    assert_eq!(binding_id, plan.intent_id);
    for id in [
        seed.attachment_id,
        seed.peer_attachment_id,
        other_session.attachment_id,
        archived.attachment_id,
    ] {
        assert_eq!(
            attachment_preference_version(&pool, id).await,
            (Some(seed.target_endpoint_id), 2)
        );
    }
    assert_eq!(
        attachment_preference_version(&pool, other_context.attachment_id).await,
        (Some(seed.source_endpoint_id), 1)
    );
    assert_eq!(
        attachment_preference_version(&pool, other_preference.attachment_id).await,
        (Some(unrelated_endpoint), 1)
    );
    let bindings = sqlx::query!(
        "SELECT id, binding_state, materialized_path FROM context_materialization_bindings WHERE id = ANY($1)",
        &[seed.source_binding_id, binding_id, unrelated_binding]
    ).fetch_all(&pool).await.unwrap();
    for binding in bindings {
        assert_eq!(
            binding.binding_state,
            if binding.id == seed.source_binding_id {
                "released"
            } else {
                "active"
            }
        );
        if binding.id == binding_id {
            assert_eq!(binding.materialized_path, "/worktrees/source");
        }
    }
    let mut peer = seed.clone();
    peer.user_id = seed.peer_user_id;
    peer.attachment_id = seed.peer_attachment_id;
    for attachment in [&seed, &peer, &other_session] {
        let selection = resolve_attachment_selection(
            &pool,
            attachment.lab_id,
            attachment.session_id,
            attachment.user_id,
            attachment.attachment_id,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            selection.surface.materialization_binding_id,
            Some(binding_id)
        );
        assert_eq!(selection.head_sha.as_deref(), Some(unpublished.as_str()));
        assert!(selection.is_dirty);
        let target = select_target(
            &pool,
            attachment,
            seed.main_context_id,
            selection.preferred_compute_endpoint_id,
            &[
                (unrelated_endpoint, TARGET_GENERATION),
                (seed.target_endpoint_id, TARGET_GENERATION),
            ],
        )
        .await
        .unwrap();
        assert_eq!(target.kind, AuthoringPlacementTargetKind::PreferredBinding);
        assert_eq!(target.endpoint.compute_endpoint_id, seed.target_endpoint_id);
    }
    // An issued route remains pinned to A; it cannot silently execute on C.
    let error = resolve_attachment_run_source_for_route(&pool, seed.lab_id, seed.user_id, &route)
        .await
        .expect_err("an issued route cannot follow the updated preference");
    assert!(
        matches!(error, StoreError::Conflict(message) if message.contains("selection changed"))
    );
    assert_eq!(route.compute_endpoint_id, Some(seed.source_endpoint_id));
    assert_eq!(
        attachments::completed_attachment_placement_binding(&pool, &plan)
            .await
            .unwrap(),
        Some(binding_id)
    );
    assert!(
        finalize_attachment_placement(&pool, &recovered, Some(observation.clone()))
            .await
            .is_err()
    );
    assert_eq!(
        attachment_preference_version(&pool, seed.peer_attachment_id)
            .await
            .1,
        2
    );

    // A second handoff again moves all current references, without lineage lookup.
    let next = seed_endpoint(
        &pool,
        seed.compute_pool_id,
        seed.user_id,
        seed.workspace_id,
        TARGET_GENERATION,
        "next",
    )
    .await;
    let second = prepare_adoption(&pool, &peer, binding_id, next, 2).await;
    finalize_attachment_placement(&pool, &second, Some(observation))
        .await
        .unwrap();
    for id in [
        seed.attachment_id,
        seed.peer_attachment_id,
        other_session.attachment_id,
        archived.attachment_id,
    ] {
        assert_eq!(
            attachment_preference_version(&pool, id).await,
            (Some(next), 3)
        );
    }
}

#[tokio::test]
async fn adoption_rejects_ineligible_followers_and_stale_selection_without_partial_changes() {
    let Some(pool) = connect().await else { return };
    for failure in [
        "personal_pool",
        "selected_pool",
        "selection_version",
        "source_ownership",
        "destination_machine",
        "destination_mount",
        "version_overflow",
    ] {
        let seed = seed(&pool, &"b".repeat(40), true).await;
        sqlx::query!(
            "UPDATE compute_pools SET scope = 'lab', owner_user_id = NULL WHERE id = $1",
            seed.compute_pool_id
        )
        .execute(&pool)
        .await
        .unwrap();
        let plan = prepare_adoption(
            &pool,
            &seed,
            seed.source_binding_id,
            seed.target_endpoint_id,
            1,
        )
        .await;
        match failure {
            "personal_pool" => {
                sqlx::query!(
                    "UPDATE compute_pools SET scope = 'personal', owner_user_id = $2 WHERE id = $1",
                    seed.compute_pool_id,
                    seed.user_id
                )
                .execute(&pool)
                .await
                .unwrap();
            }
            "selected_pool" => {
                let other_pool = seed_compute_pool(&pool, seed.lab_id, None, "lab", "other").await;
                set_session_authoring_pool(
                    &pool,
                    SetSessionAuthoringPool {
                        lab_id: seed.lab_id,
                        session_id: seed.session_id,
                        user_id: seed.peer_user_id,
                        selected_compute_pool_id: Some(other_pool),
                        expected_version: 0,
                    },
                )
                .await
                .unwrap();
            }
            "selection_version" => {
                sqlx::query!(
                    "UPDATE session_attachments SET version = version + 1 WHERE id = $1",
                    seed.attachment_id
                )
                .execute(&pool)
                .await
                .unwrap();
            }
            "destination_machine" => {
                sqlx::query!(
                    "UPDATE compute_endpoints SET machine_id = 'another-machine' WHERE id = $1",
                    seed.target_endpoint_id
                )
                .execute(&pool)
                .await
                .unwrap();
            }
            "destination_mount" => {
                sqlx::query!("UPDATE compute_endpoint_repository_mounts SET local_path = '/another-clone' WHERE compute_endpoint_id = $1 AND workspace_id = $2", seed.target_endpoint_id, seed.workspace_id).execute(&pool).await.unwrap();
            }
            "source_ownership" => {
                sqlx::query!("UPDATE context_materialization_bindings SET binding_state = 'released', released_at = now() WHERE id = $1", seed.source_binding_id)
                    .execute(&pool).await.unwrap();
            }
            "version_overflow" => {
                sqlx::query!(
                    "UPDATE session_attachments SET version = 2147483647 WHERE id = $1",
                    seed.peer_attachment_id
                )
                .execute(&pool)
                .await
                .unwrap();
            }
            _ => {}
        }
        let before_owner = attachment_preference_version(&pool, seed.attachment_id).await;
        let before_peer = attachment_preference_version(&pool, seed.peer_attachment_id).await;
        let error = finalize_attachment_placement(
            &pool,
            &plan,
            Some(AttachmentPlacementObservation {
                target_kind: "managed_worktree".into(),
                authoring_context_id: seed.main_context_id,
                branch_name: "main".into(),
                head_sha: "b".repeat(40),
                is_dirty: true,
                materialized_path: "/worktrees/source".into(),
            }),
        )
        .await
        .expect_err(failure);
        if failure != "version_overflow" {
            assert!(
                matches!(error, StoreError::Conflict(_)),
                "{failure}: {error:?}"
            );
        }
        assert_eq!(
            attachment_preference_version(&pool, seed.attachment_id).await,
            before_owner
        );
        assert_eq!(
            attachment_preference_version(&pool, seed.peer_attachment_id).await,
            before_peer
        );
        assert_eq!(
            sqlx::query_scalar!(
                "SELECT binding_state FROM context_materialization_bindings WHERE id = $1",
                seed.source_binding_id
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            if failure == "source_ownership" {
                "released"
            } else {
                "active"
            }
        );
        assert_eq!(sqlx::query_scalar!("SELECT count(*) FROM context_materialization_bindings WHERE authoring_context_id = $1 AND compute_endpoint_id = $2", seed.main_context_id, seed.target_endpoint_id)
            .fetch_one(&pool).await.unwrap(), Some(0));
        assert_eq!(
            sqlx::query_scalar!(
                "SELECT status FROM session_attachment_placement_intents WHERE id = $1",
                plan.intent_id
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            "dispatching"
        );
        abort_attachment_placement(&pool, &plan, &placement_abort_failure())
            .await
            .unwrap();
    }
}

// Automatic admission must enforce the same source proof whether the target
// already owns a binding or is acquiring an unrelated clone's binding.
#[tokio::test]
async fn automatic_placement_preserves_dirty_and_unpublished_preference() {
    use athena_core_control_service::store::session_attachments as attachments;
    let Some(pool) = connect().await else { return };
    for (head, dirty) in [("a".repeat(40), true), ("b".repeat(40), false)] {
        for adopt in [false, true] {
            let seed = seed(&pool, &head, dirty).await;
            let checkout_endpoint = if adopt {
                seed_endpoint(
                    &pool,
                    seed.compute_pool_id,
                    seed.user_id,
                    seed.workspace_id,
                    TARGET_GENERATION,
                    "unrelated",
                )
                .await
            } else {
                seed.target_endpoint_id
            };
            let unrelated = seed_binding(
                &pool,
                seed.main_context_id,
                seed.workspace_id,
                checkout_endpoint,
                TARGET_GENERATION,
                &seed.published_head,
                false,
                "unrelated",
            )
            .await;
            sqlx::query!(
                "UPDATE compute_endpoints SET status = 'disconnected', disconnected_at = now(), \
                 connection_owner_id = NULL, connection_lease_expires_at = NULL WHERE id = $1",
                seed.source_endpoint_id
            )
            .execute(&pool)
            .await
            .unwrap();
            let placement_claim = claim(&pool, &seed).await;
            let mut tx = pool.begin().await.unwrap();
            let error = attachments::prepare_attachment_placement_tx(
                &mut tx,
                Uuid::new_v4(),
                placement_claim,
                seed.target_endpoint_id,
                TARGET_GENERATION,
                AttachmentPlacementPolicy::Automatic,
                Duration::seconds(30),
                Some(1),
                None,
                adopt.then_some(attachments::ManagedWorktreeAdoption {
                    source_binding_id: Some(unrelated),
                    worktree_path: "/worktrees/unrelated".to_owned(),
                }),
            )
            .await
            .expect_err("an unrelated checkout cannot bypass dirty/unpublished affinity");
            assert!(
                matches!(error, StoreError::Conflict(ref message) if message.contains("portable placement rejected: source"))
            );
            tx.rollback().await.unwrap();
            assert_eq!(
                preferred_endpoint(&pool, &seed).await,
                seed.source_endpoint_id
            );
            let state = sqlx::query!(
                "SELECT binding_state, released_at FROM context_materialization_bindings WHERE id = $1",
                unrelated
            ).fetch_one(&pool).await.unwrap();
            assert_eq!(state.binding_state, "active");
            assert!(state.released_at.is_none());
            let intents = sqlx::query_scalar!(
                "SELECT count(*) AS \"count!\" FROM session_attachment_placement_intents WHERE attachment_id = $1",
                seed.attachment_id
            ).fetch_one(&pool).await.unwrap();
            assert_eq!(intents, 0);
        }
    }
}

#[tokio::test]
async fn automatic_portable_placement_admits_a_clean_published_source() {
    use athena_core_control_service::store::session_attachments as attachments;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let placement_claim = claim(&pool, &seed).await;
    let plan = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        placement_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::Automatic,
        Duration::seconds(30),
        Some(1),
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        plan.strategy,
        attachments::AttachmentPlacementStrategy::Portable
    );
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.source_endpoint_id
    );
    finalize_attachment_placement(
        &pool,
        &plan,
        Some(AttachmentPlacementObservation {
            target_kind: "managed_worktree".into(),
            authoring_context_id: seed.main_context_id,
            branch_name: "main".into(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            materialized_path: "/worktrees/portable".into(),
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.target_endpoint_id
    );
}

#[tokio::test]
async fn unrelated_adoption_requires_a_clean_published_target_during_recovered_settlement() {
    use athena_core_control_service::store::session_attachments as attachments;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let unrelated_endpoint = seed_endpoint(
        &pool,
        seed.compute_pool_id,
        seed.user_id,
        seed.workspace_id,
        TARGET_GENERATION,
        "unrelated",
    )
    .await;
    let unrelated = seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        unrelated_endpoint,
        TARGET_GENERATION,
        &seed.published_head,
        false,
        "unrelated",
    )
    .await;
    share_adoption_clone(
        &pool,
        unrelated_endpoint,
        seed.target_endpoint_id,
        seed.workspace_id,
    )
    .await;
    let placement_claim = claim(&pool, &seed).await;
    let operation_id = Uuid::new_v4();
    let mut tx = pool.begin().await.unwrap();
    let plan = attachments::prepare_attachment_placement_tx(
        &mut tx,
        operation_id,
        placement_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::Automatic,
        Duration::seconds(30),
        Some(1),
        None,
        Some(attachments::ManagedWorktreeAdoption {
            source_binding_id: Some(unrelated),
            worktree_path: "/worktrees/unrelated".to_owned(),
        }),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        plan.strategy,
        attachments::AttachmentPlacementStrategy::AdoptExisting
    );
    let recovered =
        attachments::load_attachment_placement_plan_for_projection(&pool, operation_id, true)
            .await
            .unwrap()
            .unwrap();
    for (head, dirty) in [(seed.published_head.clone(), true), ("b".repeat(40), false)] {
        let error = finalize_attachment_placement(
            &pool,
            &recovered,
            Some(AttachmentPlacementObservation {
                target_kind: "managed_worktree".into(),
                authoring_context_id: seed.main_context_id,
                branch_name: "main".into(),
                head_sha: head,
                is_dirty: dirty,
                materialized_path: "/worktrees/unrelated".into(),
            }),
        )
        .await
        .expect_err("handoff does not authorize dirty or unpublished target bytes");
        assert!(
            matches!(error, StoreError::Conflict(ref message) if message.contains("clean published placement"))
        );
        assert_eq!(
            preferred_endpoint(&pool, &seed).await,
            seed.source_endpoint_id
        );
    }
    let binding_id = finalize_attachment_placement(
        &pool,
        &recovered,
        Some(AttachmentPlacementObservation {
            target_kind: "managed_worktree".into(),
            authoring_context_id: seed.main_context_id,
            branch_name: "main".into(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            materialized_path: "/worktrees/unrelated".into(),
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.target_endpoint_id
    );
    assert_eq!(binding_id, recovered.intent_id);
    // The initiating attachment moved from its separately admitted source; the
    // peer still references that source, not the adopted unrelated checkout.
    assert_eq!(
        attachment_preference_version(&pool, seed.peer_attachment_id).await,
        (Some(seed.source_endpoint_id), 1)
    );
    let preferred_source = sqlx::query_scalar!(
        "SELECT binding_state FROM context_materialization_bindings WHERE id = $1",
        seed.source_binding_id
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        preferred_source, "active",
        "portable adoption leaves the preferred checkout untouched"
    );
}

#[tokio::test]
async fn failed_initial_preparation_exposes_warning_until_retry_succeeds() {
    use athena_core_control_service::store::session_attachments as attachments;
    use attachments::surface_availability::CheckoutStatus;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    sqlx::query!(
        "UPDATE context_materialization_bindings \
         SET binding_state = 'released', released_at = now() \
         WHERE id = $1",
        seed.source_binding_id
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "UPDATE session_attachments SET preferred_compute_endpoint_id = NULL \
         WHERE id = $1 AND user_id = $2",
        seed.attachment_id,
        seed.user_id
    )
    .execute(&pool)
    .await
    .unwrap();

    let failure = athena_core_control::Failure::known(
        athena_core_control::FailureKind::FailedPrecondition,
        "git_failed",
        "worktree creation failed",
    );
    let failed_claim = claim(&pool, &seed).await;
    attachments::fail_attachment_preparation_claim(&pool, failed_claim, &failure)
        .await
        .unwrap();
    let payload = attachment_projection_payload(&pool, seed.attachment_id, seed.user_id)
        .await
        .unwrap()
        .unwrap();
    let decision = attachment_availability_decision(&pool, seed.attachment_id, seed.user_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(payload["checkout_unavailable"], true);
    assert_eq!(
        payload["preparation_failure"]["message"],
        "worktree creation failed"
    );
    assert!(payload["head_sha"].is_null());
    assert_eq!(decision.checkout, CheckoutStatus::InitializationFailed);
    assert_eq!(payload["checkout_status_label"], decision.checkout.label());

    seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &seed.published_head,
        false,
        "prepared-retry",
    )
    .await;
    let retry = prepare_attachment_placement(
        &pool,
        Uuid::new_v4(),
        claim(&pool, &seed).await,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::ReuseExisting,
        Duration::seconds(30),
        Some(1),
        None,
    )
    .await
    .unwrap();
    finalize_attachment_placement(
        &pool,
        &retry,
        Some(AttachmentPlacementObservation {
            target_kind: "managed_worktree".into(),
            authoring_context_id: seed.main_context_id,
            branch_name: "main".into(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            materialized_path: "/worktrees/prepared-retry".into(),
        }),
    )
    .await
    .unwrap();
    assert!(
        attachments::fail_attachment_preparation_claim(&pool, failed_claim, &failure)
            .await
            .is_err(),
        "an old failed claim cannot overwrite successful retry settlement"
    );
    let payload = attachment_projection_payload(&pool, seed.attachment_id, seed.user_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(payload["checkout_unavailable"], false);
    assert!(payload["preparation_failure"].is_null());
}

#[tokio::test]
async fn preparation_failure_is_visible_only_for_its_unavailable_selection() {
    use athena_core_control_service::store::session_attachments as attachments;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let failure = athena_core_control::Failure::known(
        athena_core_control::FailureKind::Conflict,
        "existing_worktree_conflict",
        "branch is already checked out",
    );
    let failed_claim = claim(&pool, &seed).await;
    attachments::fail_attachment_preparation_claim(&pool, failed_claim, &failure)
        .await
        .unwrap();
    let payload =
        attachments::attachment_projection_payload(&pool, seed.attachment_id, seed.user_id)
            .await
            .unwrap()
            .unwrap();
    assert!(
        payload["preparation_failure"].is_null(),
        "live checkouts do not display stale failures"
    );
    sqlx::query!("UPDATE compute_endpoints SET status = 'disconnected', connection_owner_id = NULL, connection_lease_expires_at = NULL WHERE id = $1", seed.source_endpoint_id)
        .execute(&pool).await.unwrap();
    let payload =
        attachments::attachment_projection_payload(&pool, seed.attachment_id, seed.user_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        payload["preparation_failure"]["code"],
        "existing_worktree_conflict"
    );
    assert!(
        attachments::fail_attachment_preparation_claim(&pool, failed_claim, &failure)
            .await
            .is_err()
    );
    let payload =
        attachments::attachment_projection_payload(&pool, seed.attachment_id, seed.user_id)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        payload["preparation_failure"]["code"], "existing_worktree_conflict",
        "stale operations cannot clear a current failure"
    );
    // An outcome belongs to its original selection only.
    sqlx::query!(
        "UPDATE session_attachments SET version = version + 1 WHERE id = $1",
        seed.attachment_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let payload =
        attachments::attachment_projection_payload(&pool, seed.attachment_id, seed.user_id)
            .await
            .unwrap()
            .unwrap();
    assert!(payload["preparation_failure"].is_null());
}

#[tokio::test]
async fn adoption_rejects_ineligible_followers_before_dispatch() {
    use athena_core_control_service::store::session_attachments as attachments;
    let Some(pool) = connect().await else { return };
    for selected_pool in [false, true] {
        let seed = seed(&pool, &"b".repeat(40), true).await;
        if selected_pool {
            sqlx::query!(
                "UPDATE compute_pools SET scope = 'lab', owner_user_id = NULL WHERE id = $1",
                seed.compute_pool_id
            )
            .execute(&pool)
            .await
            .unwrap();
            let other_pool = seed_compute_pool(&pool, seed.lab_id, None, "lab", "other").await;
            set_session_authoring_pool(
                &pool,
                SetSessionAuthoringPool {
                    lab_id: seed.lab_id,
                    session_id: seed.session_id,
                    user_id: seed.peer_user_id,
                    selected_compute_pool_id: Some(other_pool),
                    expected_version: 0,
                },
            )
            .await
            .unwrap();
        }
        share_adoption_clone(
            &pool,
            seed.source_endpoint_id,
            seed.target_endpoint_id,
            seed.workspace_id,
        )
        .await;
        let placement_claim = claim(&pool, &seed).await;
        let mut tx = pool.begin().await.unwrap();
        let error = attachments::prepare_attachment_placement_tx(
            &mut tx,
            Uuid::new_v4(),
            placement_claim,
            seed.target_endpoint_id,
            TARGET_GENERATION,
            AttachmentPlacementPolicy::Automatic,
            Duration::seconds(30),
            Some(1),
            None,
            Some(attachments::ManagedWorktreeAdoption {
                source_binding_id: Some(seed.source_binding_id),
                worktree_path: "/worktrees/source".to_owned(),
            }),
        )
        .await
        .expect_err("every affected attachment must admit the target before dispatch");
        assert!(
            matches!(error, StoreError::Conflict(ref message) if message.contains("every attachment"))
        );
        tx.rollback().await.unwrap();
        assert_eq!(
            attachment_preference_version(&pool, seed.attachment_id).await,
            (Some(seed.source_endpoint_id), 1)
        );
        assert_eq!(
            attachment_preference_version(&pool, seed.peer_attachment_id).await,
            (Some(seed.source_endpoint_id), 1)
        );
        assert_eq!(sqlx::query_scalar!("SELECT count(*) FROM session_attachment_placement_intents WHERE attachment_id = $1", seed.attachment_id)
            .fetch_one(&pool).await.unwrap(), Some(0));
    }
}

#[tokio::test]
async fn continuity_candidates_preserve_exact_preference_and_exclude_bound_destinations() {
    use athena_core_control_service::store::{
        session_attachments as attachments, session_authoring_placement as authoring,
    };
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"b".repeat(40), true).await;
    let unrelated = seed_endpoint(
        &pool,
        seed.compute_pool_id,
        seed.user_id,
        seed.workspace_id,
        TARGET_GENERATION,
        "unrelated",
    )
    .await;
    let unrelated_binding = seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        unrelated,
        TARGET_GENERATION,
        &seed.published_head,
        false,
        "unrelated",
    )
    .await;
    let sources = attachments::managed_worktree_adoption_sources(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        Some(seed.source_endpoint_id),
    )
    .await
    .unwrap();
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0].binding_id, seed.source_binding_id);
    let unpreferred = attachments::managed_worktree_adoption_sources(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        None,
    )
    .await
    .unwrap();
    assert_eq!(unpreferred.len(), 2);
    assert!(unpreferred
        .iter()
        .any(|source| source.binding_id == unrelated_binding));
    let options = authoring::authoring_placement_options(
        &pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.workspace_id,
        seed.main_context_id,
        Some(seed.source_endpoint_id),
        &[
            (unrelated, TARGET_GENERATION),
            (seed.target_endpoint_id, TARGET_GENERATION),
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        options
            .existing_target
            .unwrap()
            .endpoint
            .compute_endpoint_id,
        unrelated
    );
    assert_eq!(options.adoption_endpoint_ids, vec![seed.target_endpoint_id]);
}

#[tokio::test]
async fn relocation_preflight_and_dispatch_share_portability_and_selection_fences() {
    use athena_core_control_service::store::{
        session_attachments as attachments, session_authoring_placement as authoring,
    };
    let Some(pool) = connect().await else { return };
    for (head, dirty, allowed) in [
        ("a".repeat(40), false, true),
        ("a".repeat(40), true, false),
        ("b".repeat(40), false, false),
    ] {
        let seed = seed(&pool, &head, dirty).await;
        let scope =
            authoring::authoring_placement_scope(&pool, seed.lab_id, seed.session_id, seed.user_id)
                .await
                .unwrap();
        let placement_claim = claim(&pool, &seed).await;
        let admission =
            attachments::admit_attachment_relocation(&pool, placement_claim, 1, scope).await;
        assert_eq!(admission.is_ok(), allowed, "{admission:?}");
        if allowed {
            assert!(
                attachments::admit_attachment_relocation(&pool, placement_claim, 2, scope)
                    .await
                    .is_err()
            );
            sqlx::query!("UPDATE context_materialization_observations SET observed_is_dirty = true WHERE materialization_binding_id = $1", seed.source_binding_id)
                .execute(&pool).await.unwrap();
        }
        let mut tx = pool.begin().await.unwrap();
        assert!(attachments::prepare_attachment_placement_tx(
            &mut tx,
            Uuid::new_v4(),
            placement_claim,
            seed.target_endpoint_id,
            TARGET_GENERATION,
            AttachmentPlacementPolicy::Automatic,
            Duration::seconds(30),
            Some(1),
            Some(scope),
            None
        )
        .await
        .is_err());
        tx.rollback().await.unwrap();
        assert_eq!(
            preferred_endpoint(&pool, &seed).await,
            seed.source_endpoint_id
        );
    }
}

#[tokio::test]
async fn recovered_portable_finalization_rechecks_source_proof() {
    use athena_core_control_service::store::session_attachments as attachments;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let placement_claim = claim(&pool, &seed).await;
    let operation_id = Uuid::new_v4();
    let plan = prepare_attachment_placement(
        &pool,
        operation_id,
        placement_claim,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        AttachmentPlacementPolicy::Automatic,
        Duration::seconds(30),
        Some(1),
        None,
    )
    .await
    .unwrap();
    let recovered =
        attachments::load_attachment_placement_plan_for_projection(&pool, operation_id, true)
            .await
            .unwrap()
            .unwrap();
    let observation = AttachmentPlacementObservation {
        target_kind: "managed_worktree".into(),
        authoring_context_id: seed.main_context_id,
        branch_name: "main".into(),
        head_sha: seed.published_head.clone(),
        is_dirty: false,
        materialized_path: "/worktrees/portable-recovered".into(),
    };
    sqlx::query!("UPDATE context_materialization_observations SET observed_is_dirty = true WHERE materialization_binding_id = $1", seed.source_binding_id)
        .execute(&pool).await.unwrap();
    for pending in [&plan, &recovered] {
        let error = finalize_attachment_placement(&pool, pending, Some(observation.clone()))
            .await
            .unwrap_err();
        assert!(
            matches!(error, StoreError::Conflict(ref message) if message.contains("source checkout is dirty"))
        );
        assert_eq!(
            preferred_endpoint(&pool, &seed).await,
            seed.source_endpoint_id
        );
    }
    sqlx::query!("UPDATE context_materialization_observations SET observed_is_dirty = false WHERE materialization_binding_id = $1", seed.source_binding_id)
        .execute(&pool).await.unwrap();
    finalize_attachment_placement(&pool, &recovered, Some(observation))
        .await
        .unwrap();
    assert_eq!(
        preferred_endpoint(&pool, &seed).await,
        seed.target_endpoint_id
    );
}

#[tokio::test]
async fn hostless_preparation_claim_preserves_the_sampled_revision() {
    use athena_core_control_service::store::session_attachment_mutations::{
        claim_public_attachment_selection_mutation, AttachmentSelectionFence,
    };
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let principal = SessionApiPrincipal::Human {
        user_id: seed.user_id,
    };
    let mut route = athena_core_control::SessionAttachmentRoute {
        attachment_id: seed.attachment_id,
        workspace_id: seed.workspace_id,
        selection_version: 1,
        authoring_context_id: seed.main_context_id,
        repo_id: seed.repo_id.clone(),
        branch_name: "main".to_owned(),
        published_head_sha: Some("b".repeat(40)),
        materialization_binding_id: None,
        compute_endpoint_id: None,
        connection_generation: None,
        target_kind: None,
        worktree_path: None,
    };
    let claim = async |route: &athena_core_control::SessionAttachmentRoute| {
        claim_public_attachment_selection_mutation(
            &pool,
            authorization(),
            &principal,
            seed.session_id,
            seed.attachment_id,
            AttachmentSelectionFence::Sampled {
                agent_id: None,
                route,
            },
            "attachment_placement",
            Duration::seconds(30),
        )
        .await
    };
    assert_eq!(
        claim(&route).await.unwrap_err().conflict_kind(),
        Some(athena_core_control_service::store::StoreConflictKind::AttachmentSelectionChanged),
    );
    route.published_head_sha = Some(seed.published_head.clone());
    complete_attachment_mutation_claim(&pool, claim(&route).await.unwrap(), true)
        .await
        .unwrap();
}

#[tokio::test]
async fn public_publication_claim_requires_both_grants_from_the_credential() {
    use athena_core_control::{ApiCredentialKind, LabAction, LabRoleRef};
    use athena_core_control_service::store::{
        rbac::authenticate_api_credential, session_attachments::claim_public_publication_surface,
        PgCoreControlStore,
    };
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let store = PgCoreControlStore::new(pool.clone());
    sqlx::query!(
        "UPDATE lab_members SET role = 'admin' WHERE user_id = $1 AND lab_id = $2",
        seed.user_id,
        seed.lab_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    for (name, grants, allowed) in [
        ("placement", vec![LabAction::ManageAttachments], false),
        ("publication", vec![LabAction::PublishCode], false),
        (
            "publisher",
            vec![LabAction::ManageAttachments, LabAction::PublishCode],
            true,
        ),
    ] {
        let actions = grants
            .iter()
            .map(|grant| grant.id().to_owned())
            .collect::<Vec<_>>();
        let role = store
            .create_lab_role(seed.lab_id, seed.user_id, name, None, &actions)
            .await
            .unwrap();
        let issued = store
            .create_lab_credential(
                seed.lab_id,
                seed.user_id,
                ApiCredentialKind::LabApiKey,
                name,
                LabRoleRef::custom(role.id),
                None,
            )
            .await
            .unwrap();
        let credential = authenticate_api_credential(&pool, &issued.token)
            .await
            .unwrap()
            .unwrap();
        let result = claim_public_publication_surface(
            &pool,
            authorization(),
            &SessionApiPrincipal::ApiCredential(Box::new(credential)),
            seed.session_id,
            seed.attachment_id,
            1,
            Duration::seconds(30),
        )
        .await;
        if allowed {
            let surface = result.unwrap();
            assert_eq!(surface.materialization_binding_id, seed.source_binding_id);
            complete_attachment_mutation_claim(&pool, surface.claim, true)
                .await
                .unwrap();
        } else {
            assert!(
                matches!(result, Err(StoreError::Forbidden(_))),
                "{result:?}"
            );
        }
    }
}

#[tokio::test]
async fn public_reconciliation_claim_fences_ownership_selection_and_mutations() {
    use athena_core_control_service::store::session_attachments::claim_public_reconciliation_surface;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let principal = SessionApiPrincipal::Human {
        user_id: seed.user_id,
    };
    let peer = SessionApiPrincipal::Human {
        user_id: seed.peer_user_id,
    };
    let lease = Duration::seconds(30);

    let private = claim_public_reconciliation_surface(
        &pool,
        authorization(),
        &peer,
        seed.session_id,
        seed.attachment_id,
        1,
        lease,
    )
    .await
    .expect_err("attachment belongs to another caller");
    assert!(matches!(private, StoreError::NotFound { .. }));

    let stale = claim_public_reconciliation_surface(
        &pool,
        authorization(),
        &principal,
        seed.session_id,
        seed.attachment_id,
        2,
        lease,
    )
    .await
    .expect_err("stale selection rejected under lock");
    assert!(matches!(stale, StoreError::Conflict(_)));

    let claimed = claim_public_reconciliation_surface(
        &pool,
        authorization(),
        &principal,
        seed.session_id,
        seed.attachment_id,
        1,
        lease,
    )
    .await
    .expect("claim current materialized selection");
    assert_eq!(claimed.claim.authoring_context_id, seed.main_context_id);
    assert_eq!(claimed.compute_endpoint_id, seed.source_endpoint_id);
    assert_eq!(claimed.materialization_binding_id, seed.source_binding_id);

    let busy = claim_public_reconciliation_surface(
        &pool,
        authorization(),
        &principal,
        seed.session_id,
        seed.attachment_id,
        1,
        lease,
    )
    .await
    .expect_err("concurrent mutation excluded");
    assert!(matches!(busy, StoreError::Conflict(_)));
    let switched = select_attachment_authoring_context(
        &pool,
        SelectAttachmentAuthoringContext {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            attachment_id: seed.attachment_id,
            authoring_context_id: seed.feature_context_id,
            expected_version: 1,
        },
    )
    .await
    .expect_err("selection cannot change during Git mutation");
    assert!(matches!(switched, StoreError::Conflict(_)));
    complete_attachment_mutation_claim(&pool, claimed.claim, true)
        .await
        .expect("release claim");

    let next = claim_public_reconciliation_surface(
        &pool,
        authorization(),
        &principal,
        seed.session_id,
        seed.attachment_id,
        1,
        lease,
    )
    .await
    .expect("completed claim permits next reconciliation");
    complete_attachment_mutation_claim(&pool, next.claim, false)
        .await
        .expect("release next claim");
}

fn placement_abort_failure() -> athena_core_control::Failure {
    athena_core_control::Failure::known(
        athena_core_control::FailureKind::Conflict,
        "test_placement_aborted",
        "Placement aborted by test",
    )
}

#[tokio::test]
async fn discovery_finalization_waits_on_endpoint_before_binding_and_rechecks_generation() {
    use athena_core_control_service::store::discovery_projection::{
        persist_claimed_projection, resolve_refresh_target, try_claim_refresh,
        DiscoveryProjectionObservation,
    };
    let Some(pool) = connect().await else { return };
    for replace_generation in [false, true] {
        let seed = seed(&pool, &"a".repeat(40), false).await;
        let target = resolve_refresh_target(&pool, seed.main_context_id, seed.source_endpoint_id)
            .await
            .unwrap()
            .unwrap();
        let observation = DiscoveryProjectionObservation {
            branch_name: target.branch_name.clone(),
            head_sha: target.head_sha.clone(),
            is_dirty: false,
            snapshot: empty_discovery_snapshot(),
        };
        let claim = try_claim_refresh(&pool, target).await.unwrap().unwrap();
        let mut heartbeat = pool.begin().await.unwrap();
        sqlx::query_scalar!(
            "SELECT id FROM compute_endpoints WHERE id = $1 FOR UPDATE",
            seed.source_endpoint_id
        )
        .fetch_one(&mut *heartbeat)
        .await
        .unwrap();
        let name = format!("discovery-lock-order-{}", Uuid::new_v4());
        let writer = connect_named_pool(&name).await;
        let task =
            tokio::spawn(
                async move { persist_claimed_projection(&writer, &claim, &observation).await },
            );
        wait_for_database_lock(&pool, &name).await;
        // A heartbeat already owning the endpoint must still be able to acquire
        // its binding. NOWAIT makes the reversed lock order fail deterministically.
        sqlx::query_scalar!(
            "SELECT id FROM context_materialization_bindings WHERE id = $1 FOR UPDATE NOWAIT",
            seed.source_binding_id
        )
        .fetch_one(&mut *heartbeat)
        .await
        .expect("discovery must not hold binding before endpoint");
        if replace_generation {
            sqlx::query!("UPDATE compute_endpoints SET connection_generation = connection_generation + 1 WHERE id = $1", seed.source_endpoint_id)
                .execute(&mut *heartbeat).await.unwrap();
        }
        heartbeat.commit().await.unwrap();
        let persisted = timeout(StdDuration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(persisted, !replace_generation);
    }
}

#[tokio::test]
async fn discovery_finalization_does_not_upgrade_shared_endpoint_fence() {
    use athena_core_control_service::store::discovery_projection::{
        persist_claimed_projection, resolve_refresh_target, try_claim_refresh,
        DiscoveryProjectionObservation,
    };
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let target = resolve_refresh_target(&pool, seed.main_context_id, seed.source_endpoint_id)
        .await
        .unwrap()
        .unwrap();
    let observation = DiscoveryProjectionObservation {
        branch_name: target.branch_name.clone(),
        head_sha: target.head_sha.clone(),
        is_dirty: false,
        snapshot: empty_discovery_snapshot(),
    };
    let claim = try_claim_refresh(&pool, target).await.unwrap().unwrap();
    let mut reader = pool.begin().await.unwrap();
    sqlx::query_scalar!(
        "SELECT id FROM compute_endpoints WHERE id = $1 FOR SHARE",
        seed.source_endpoint_id
    )
    .fetch_one(&mut *reader)
    .await
    .unwrap();
    assert!(timeout(
        StdDuration::from_secs(2),
        persist_claimed_projection(&pool, &claim, &observation)
    )
    .await
    .expect("shared endpoint readers must not block discovery")
    .unwrap());
    reader.rollback().await.unwrap();
}

#[tokio::test]
async fn discovery_snapshot_restarts_after_concurrent_attachment_update() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let mut writer = pool.begin().await.unwrap();
    sqlx::query!("UPDATE session_attachments SET selected_authoring_context_id = $2, version = version + 1 WHERE id = $1", seed.attachment_id, seed.feature_context_id)
        .execute(&mut *writer).await.unwrap();
    let name = format!("discovery-snapshot-retry-{}", Uuid::new_v4());
    let reader = connect_named_pool(&name).await;
    let task = tokio::spawn(async move {
        list_session_attachment_discovery_projections(
            &reader,
            seed.lab_id,
            seed.session_id,
            seed.user_id,
            &[seed.attachment_id],
        )
        .await
    });
    wait_for_database_lock(&pool, &name).await;
    writer.commit().await.unwrap();
    let rows = timeout(StdDuration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .expect("concurrent update must restart the entire discovery snapshot");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].effective_authoring_context_id,
        seed.feature_context_id
    );
}

fn ordered_context_inputs(seed: &Seed) -> Vec<SessionAttachmentAdmissionInput> {
    // Deliberately reverse canonical order; normalize origin/ before sorting.
    ["main", "origin/feature/shared"]
        .into_iter()
        .map(|branch| SessionAttachmentAdmissionInput {
            attachment_id: Uuid::new_v4(),
            workspace_id: seed.workspace_id,
            expected_repo_id: seed.repo_id.clone(),
            seed_branch_name: "main".into(),
            seed_commit_sha: None,
            branch_name: branch.into(),
        })
        .collect()
}

#[tokio::test]
async fn context_lock_order_for_create_and_append_preserves_request_positions() {
    use athena_core_control_service::store::session_attachments::{
        create_public_session, list_session_attachments, CreatePublicSession,
    };
    let Some(pool) = connect().await else { return };
    for append in [false, true] {
        let seed = seed(&pool, &"a".repeat(40), false).await;
        let session_id = Uuid::new_v4();
        let inputs = ordered_context_inputs(&seed);
        let create = CreatePublicSession {
            principal: SessionApiPrincipal::Human {
                user_id: seed.user_id,
            },
            lab_id: seed.lab_id,
            session_id,
            title: "Context lock order".into(),
            visible: true,
            idempotency_key: Uuid::new_v4().to_string(),
            request_digest: "a".repeat(64),
            authoring_compute_pool_id: None,
            attachments: if append { Vec::new() } else { inputs.clone() },
        };
        if append {
            create_public_session(&pool, authorization(), create.clone())
                .await
                .unwrap();
        }
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query!(
            "SELECT id FROM authoring_contexts WHERE id = $1 FOR UPDATE",
            seed.feature_context_id
        )
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
        let name = format!("context-order-admission-{}", Uuid::new_v4());
        let writer = connect_named_pool(&name).await;
        let writer_inputs = inputs.clone();
        let user_id = seed.user_id;
        let task = tokio::spawn(async move {
            if append {
                add_repos(
                    &writer,
                    session_id,
                    user_id,
                    "ordered-append",
                    "ordered-append",
                    &writer_inputs,
                )
                .await
                .map(|outcome| outcome.attachments)
            } else {
                create_public_session(&writer, authorization(), create)
                    .await
                    .map(|outcome| outcome.attachments)
            }
        });
        wait_for_database_lock(&pool, &name).await;
        sqlx::query!(
            "SELECT id FROM authoring_contexts WHERE id = $1 FOR UPDATE NOWAIT",
            seed.main_context_id
        )
        .fetch_one(&mut *blocker)
        .await
        .expect("writer must wait on feature before locking main");
        blocker.rollback().await.unwrap();
        let result = timeout(StdDuration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            result
                .iter()
                .map(|row| row.attachment_id)
                .collect::<Vec<_>>(),
            inputs
                .iter()
                .map(|row| row.attachment_id)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            result.iter().map(|row| row.position).collect::<Vec<_>>(),
            vec![0, 1]
        );
        let stored = list_session_attachments(&pool, session_id, user_id)
            .await
            .unwrap();
        assert_eq!(
            stored
                .iter()
                .map(|row| row.selected_authoring_context_id)
                .collect::<Vec<_>>(),
            vec![seed.main_context_id, seed.feature_context_id]
        );
    }
}

#[tokio::test]
async fn context_lock_order_for_snapshots_preserves_display_order() {
    use athena_core_control_service::store::session_attachments::tool_attachment_snapshot;
    let Some(pool) = connect().await else { return };
    for discovery in [false, true] {
        let seed = seed(&pool, &"a".repeat(40), false).await;
        let feature_input = ordered_context_inputs(&seed).pop().unwrap();
        let ids = vec![seed.attachment_id, feature_input.attachment_id];
        add_repos(
            &pool,
            seed.session_id,
            seed.user_id,
            "ordered-reader",
            "ordered-reader",
            &[feature_input],
        )
        .await
        .unwrap();
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query!(
            "SELECT id FROM authoring_contexts WHERE id = $1 FOR UPDATE",
            seed.feature_context_id
        )
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
        let name = format!("context-order-reader-{}", Uuid::new_v4());
        let reader = connect_named_pool(&name).await;
        let reader_ids = ids.clone();
        let task = tokio::spawn(async move {
            if discovery {
                list_session_attachment_discovery_projections(
                    &reader,
                    seed.lab_id,
                    seed.session_id,
                    seed.user_id,
                    &reader_ids,
                )
                .await
                .map(|rows| {
                    rows.into_iter()
                        .map(|row| row.attachment_id)
                        .collect::<Vec<_>>()
                })
            } else {
                let store = PgCoreControlStore::new(reader);
                tool_attachment_snapshot(&store, seed.session_id, seed.user_id)
                    .await
                    .map(|(_, rows)| {
                        rows.into_iter()
                            .map(|row| row.attachment_id)
                            .collect::<Vec<_>>()
                    })
            }
        });
        wait_for_database_lock(&pool, &name).await;
        sqlx::query!(
            "SELECT id FROM authoring_contexts WHERE id = $1 FOR UPDATE NOWAIT",
            seed.main_context_id
        )
        .fetch_one(&mut *blocker)
        .await
        .expect("reader must wait on feature before locking main");
        blocker.rollback().await.unwrap();
        let result = timeout(StdDuration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(result, ids);
    }
}

#[tokio::test]
async fn context_lock_order_for_selection_locks_previous_and_target_together() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    sqlx::query!("UPDATE session_attachments SET selected_authoring_context_id = $2, preferred_compute_endpoint_id = NULL WHERE id = $1", seed.attachment_id, seed.feature_context_id)
        .execute(&pool).await.unwrap();
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query!(
        "SELECT id FROM authoring_contexts WHERE id = $1 FOR UPDATE",
        seed.feature_context_id
    )
    .fetch_one(&mut *blocker)
    .await
    .unwrap();
    let name = format!("context-order-selection-{}", Uuid::new_v4());
    let writer = connect_named_pool(&name).await;
    let task = tokio::spawn(async move {
        select_attachment_authoring_context(
            &writer,
            SelectAttachmentAuthoringContext {
                lab_id: seed.lab_id,
                session_id: seed.session_id,
                user_id: seed.user_id,
                attachment_id: seed.attachment_id,
                authoring_context_id: seed.main_context_id,
                expected_version: 1,
            },
        )
        .await
    });
    wait_for_database_lock(&pool, &name).await;
    sqlx::query!(
        "SELECT id FROM authoring_contexts WHERE id = $1 FOR UPDATE NOWAIT",
        seed.main_context_id
    )
    .fetch_one(&mut *blocker)
    .await
    .expect("selection must lock feature before its main target");
    blocker.rollback().await.unwrap();
    let result = timeout(StdDuration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        result.selection.selected_authoring_context_id,
        seed.main_context_id
    );
}

#[tokio::test]
async fn context_lock_order_for_topology_preserves_repository_order() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let mut workspaces = [Uuid::new_v4(), Uuid::new_v4()];
    workspaces.sort_unstable();
    let contexts = [Uuid::new_v4(), Uuid::new_v4()];
    let mut repositories = Vec::new();
    for (workspace_id, context_id) in workspaces.into_iter().zip(contexts) {
        let repo_id = format!("example.test/{workspace_id}");
        sqlx::query!("INSERT INTO workspaces (id, lab_id, name, repo_url) VALUES ($1, $2, 'ordered topology', $3)", workspace_id, seed.lab_id, &repo_id)
            .execute(&pool).await.unwrap();
        sqlx::query!("INSERT INTO authoring_contexts (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) VALUES ($1, $2, $3, $4, $4, 'main', 'ordered topology')", context_id, seed.lab_id, workspace_id, &repo_id)
            .execute(&pool).await.unwrap();
        repositories.push(ComputeEndpointRepositoryMountInput {
            repo_id,
            workspace_name: "ordered topology".into(),
            requested_name: None,
            local_path: Some(format!("/repos/{workspace_id}")),
            canonical_remote_name: Some("origin".into()),
            current_branch: Some("main".into()),
            last_commit_sha: Some("a".repeat(40)),
            is_dirty: false,
        });
    }
    repositories.reverse();
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query!(
        "SELECT id FROM authoring_contexts WHERE id = $1 FOR UPDATE",
        contexts[0]
    )
    .fetch_one(&mut *blocker)
    .await
    .unwrap();
    let name = format!("context-order-topology-{}", Uuid::new_v4());
    let writer = connect_named_pool(&name).await;
    let task = tokio::spawn(async move {
        apply_compute_endpoint_topology(
            &writer,
            ApplyComputeEndpointTopology {
                lab_id: seed.lab_id,
                compute_endpoint_id: seed.source_endpoint_id,
                enrolled_by_user_id: Some(seed.user_id),
                repositories,
                workspace_limit_per_team: None,
            },
        )
        .await
    });
    wait_for_database_lock(&pool, &name).await;
    sqlx::query!(
        "SELECT id FROM authoring_contexts WHERE id = $1 FOR UPDATE NOWAIT",
        contexts[1]
    )
    .fetch_one(&mut *blocker)
    .await
    .expect("topology must not lock the later workspace context first");
    sqlx::query!(
        "SELECT id FROM workspaces WHERE id = $1 FOR KEY SHARE NOWAIT",
        workspaces[0],
    )
    .fetch_one(&mut *blocker)
    .await
    .expect("workspace metadata lock must permit attachment foreign-key reads");
    blocker.rollback().await.unwrap();
    let result = timeout(StdDuration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        result
            .repositories
            .iter()
            .map(|row| row.workspace_id)
            .collect::<Vec<_>>(),
        vec![workspaces[1], workspaces[0]]
    );
}

#[tokio::test]
async fn context_lock_order_for_heartbeat_takes_workspace_before_context() {
    use athena_core_control_service::store::authoring_context::HeartbeatBindingApply;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let connection_owner_id = sqlx::query_scalar!(
        "SELECT connection_owner_id FROM compute_endpoints WHERE id = $1",
        seed.source_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .unwrap()
    .unwrap();
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends (id, compute_endpoint_id, backend, status) \
         VALUES ($1, $2, 'process', 'connected')",
        Uuid::new_v4(),
        seed.source_endpoint_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query!(
        "SELECT id FROM workspaces WHERE id = $1 FOR SHARE",
        seed.workspace_id
    )
    .fetch_one(&mut *blocker)
    .await
    .unwrap();
    let name = format!("context-order-heartbeat-{}", Uuid::new_v4());
    let writer = connect_named_pool(&name).await;
    let task = tokio::spawn(async move {
        PgCoreControlStore::new(writer)
            .apply_compute_endpoint_status_heartbeat(ApplyComputeEndpointHeartbeat {
                compute_endpoint_id: seed.source_endpoint_id,
                connection_owner_id,
                connection_generation: SOURCE_GENERATION,
                connection_lease_expires_at: chrono::Utc::now() + Duration::minutes(5),
                telemetry: serde_json::json!({}),
                worker_limit: None,
                backends: vec![ComputeEndpointBackendRegistration {
                    backend: ExecutionBackend::Process,
                    lane_limit: None,
                }],
                bindings: vec![HeartbeatBindingApply {
                    workspace_id: seed.workspace_id,
                    repo_url: Some(seed.repo_id),
                    canonical_remote_name: Some("origin".into()),
                    current_branch: Some("feature/shared".into()),
                    current_branch_supplied: true,
                    last_commit_sha: Some("b".repeat(40)),
                    last_commit_sha_supplied: true,
                    is_dirty: Some(false),
                    is_dirty_supplied: true,
                }],
                materializations: Vec::new(),
            })
            .await
    });
    wait_for_database_lock(&pool, &name).await;
    sqlx::query!(
        "SELECT id FROM authoring_contexts WHERE id = $1 FOR UPDATE NOWAIT",
        seed.feature_context_id
    )
    .fetch_one(&mut *blocker)
    .await
    .expect("heartbeat must wait on workspace before taking context");
    blocker.rollback().await.unwrap();
    timeout(StdDuration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn independent_personal_checkouts_allow_build_edit_and_commit_claims() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), true).await;
    let peer_pool = seed_compute_pool(
        &pool,
        seed.lab_id,
        Some(seed.peer_user_id),
        "personal",
        "peer",
    )
    .await;
    let peer_endpoint = seed_endpoint(
        &pool,
        peer_pool,
        seed.peer_user_id,
        seed.workspace_id,
        TARGET_GENERATION,
        "peer",
    )
    .await;
    let peer_binding = seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        peer_endpoint,
        TARGET_GENERATION,
        &"b".repeat(40),
        true,
        "peer",
    )
    .await;
    sqlx::query!(
        "UPDATE session_attachments SET preferred_compute_endpoint_id = $2 WHERE id = $1",
        seed.peer_attachment_id,
        peer_endpoint,
    )
    .execute(&pool)
    .await
    .unwrap();

    let build = claim_visible_attachment_mutation(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        "image_build",
        Duration::seconds(30),
    )
    .await
    .expect("build reserves only the owner's checkout");
    for kind in ["apply_patch", "materialization_commit"] {
        let peer = claim_visible_attachment_mutation(
            &pool,
            authorization(),
            seed.lab_id,
            seed.session_id,
            seed.peer_user_id,
            seed.peer_attachment_id,
            kind,
            Duration::seconds(30),
        )
        .await
        .expect("independent personal checkout remains writable during build");
        let reserved = sqlx::query_scalar!(
            "SELECT materialization_binding_id FROM attachment_mutation_checkouts WHERE claim_id = $1",
            peer.id,
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(reserved, Some(peer_binding));
        complete_attachment_mutation_claim(&pool, peer, true)
            .await
            .unwrap();
    }
    complete_attachment_mutation_claim(&pool, build, true)
        .await
        .unwrap();
}

#[tokio::test]
async fn shared_checkout_claims_exclude_peers_until_abandonment() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), true).await;
    sqlx::query!(
        "UPDATE compute_pools SET scope = 'lab', owner_user_id = NULL WHERE id = $1",
        seed.compute_pool_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let first = claim(&pool, &seed).await;
    let peer = || {
        claim_visible_attachment_mutation(
            &pool,
            authorization(),
            seed.lab_id,
            seed.session_id,
            seed.peer_user_id,
            seed.peer_attachment_id,
            "materialization_commit",
            Duration::seconds(30),
        )
    };
    assert!(
        peer().await.is_err(),
        "another attachment cannot mutate the shared checkout"
    );
    abandon_attachment_mutation_claim(&pool, first)
        .await
        .unwrap();
    let next = peer()
        .await
        .expect("abandonment releases checkout with the claim");
    assert!(
        complete_attachment_mutation_claim(&pool, first, true)
            .await
            .is_err(),
        "late completion cannot resurrect abandoned claim"
    );
    complete_attachment_mutation_claim(&pool, next, true)
        .await
        .unwrap();
}

#[tokio::test]
async fn publication_reservation_excludes_publication_but_not_an_independent_checkout() {
    use athena_core_control_service::store::session_attachment_mutations::reserve_mutation_publication_tx;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    sqlx::query!(
        "UPDATE compute_pools SET scope = 'lab', owner_user_id = NULL WHERE id = $1",
        seed.compute_pool_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &seed.published_head,
        false,
        "publication-peer",
    )
    .await;
    sqlx::query!(
        "UPDATE session_attachments SET preferred_compute_endpoint_id = $2 WHERE id = $1",
        seed.peer_attachment_id,
        seed.target_endpoint_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let publisher = claim(&pool, &seed).await;
    let mut tx = pool.begin().await.unwrap();
    reserve_mutation_publication_tx(&mut tx, publisher)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let peer = claim_visible_attachment_mutation(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.peer_user_id,
        seed.peer_attachment_id,
        "materialization_commit",
        Duration::seconds(30),
    )
    .await
    .expect("publication leaves other checkout available");
    let mut tx = pool.begin().await.unwrap();
    assert!(
        reserve_mutation_publication_tx(&mut tx, peer)
            .await
            .is_err(),
        "only one publication owns the shared branch"
    );
    tx.rollback().await.unwrap();
    complete_attachment_mutation_claim(&pool, publisher, true)
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    reserve_mutation_publication_tx(&mut tx, peer)
        .await
        .expect("publication reservation releases with operation");
    tx.commit().await.unwrap();
    complete_attachment_mutation_claim(&pool, peer, true)
        .await
        .unwrap();
}

#[tokio::test]
async fn discovery_rejects_completed_intervening_mutations_only_on_its_own_binding() {
    use athena_core_control_service::store::discovery_projection::{
        persist_claimed_projection, resolve_refresh_target, try_claim_refresh,
        DiscoveryProjectionObservation,
    };
    for same_binding in [false, true] {
        let Some(pool) = connect().await else { return };
        let seed = seed(&pool, &"a".repeat(40), true).await;
        sqlx::query!(
            "UPDATE compute_pools SET scope = 'lab', owner_user_id = NULL WHERE id = $1",
            seed.compute_pool_id
        )
        .execute(&pool)
        .await
        .unwrap();
        seed_binding(
            &pool,
            seed.main_context_id,
            seed.workspace_id,
            seed.target_endpoint_id,
            TARGET_GENERATION,
            &seed.published_head,
            true,
            "discovery-peer",
        )
        .await;
        let peer_endpoint = if same_binding {
            seed.source_endpoint_id
        } else {
            seed.target_endpoint_id
        };
        sqlx::query!(
            "UPDATE session_attachments SET preferred_compute_endpoint_id = $2 WHERE id = $1",
            seed.peer_attachment_id,
            peer_endpoint
        )
        .execute(&pool)
        .await
        .unwrap();
        let target = resolve_refresh_target(&pool, seed.main_context_id, seed.source_endpoint_id)
            .await
            .unwrap()
            .unwrap();
        let observation = DiscoveryProjectionObservation {
            branch_name: target.branch_name.clone(),
            head_sha: target.head_sha.clone(),
            is_dirty: true,
            snapshot: empty_discovery_snapshot(),
        };
        let refresh = try_claim_refresh(&pool, target).await.unwrap().unwrap();
        let mutation = claim_visible_attachment_mutation(
            &pool,
            authorization(),
            seed.lab_id,
            seed.session_id,
            seed.peer_user_id,
            seed.peer_attachment_id,
            "apply_patch",
            Duration::seconds(30),
        )
        .await
        .unwrap();
        complete_attachment_mutation_claim(&pool, mutation, true)
            .await
            .unwrap();
        // HEAD and dirty can remain identical even when file bytes change.
        assert_eq!(
            persist_claimed_projection(&pool, &refresh, &observation)
                .await
                .unwrap(),
            !same_binding
        );
    }
}

#[tokio::test]
async fn pinned_claim_reserves_captured_binding_after_preference_changes() {
    use athena_core_control_service::store::session_attachment_mutations::claim_visible_attachment_binding_mutation;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), true).await;
    sqlx::query!(
        "UPDATE compute_pools SET scope = 'lab', owner_user_id = NULL WHERE id = $1",
        seed.compute_pool_id
    )
    .execute(&pool)
    .await
    .unwrap();
    seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &seed.published_head,
        true,
        "new-preference",
    )
    .await;
    sqlx::query!("UPDATE session_attachments SET preferred_compute_endpoint_id = $2, version = version + 1 WHERE session_id = $1", seed.session_id, seed.target_endpoint_id)
        .execute(&pool).await.unwrap();
    let pinned = claim_visible_attachment_binding_mutation(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        seed.main_context_id,
        seed.source_binding_id,
        "image_build",
        Duration::seconds(30),
    )
    .await
    .expect("compiled route retains its exact old binding");
    let peer = claim_visible_attachment_mutation(
        &pool,
        authorization(),
        seed.lab_id,
        seed.session_id,
        seed.peer_user_id,
        seed.peer_attachment_id,
        "apply_patch",
        Duration::seconds(30),
    )
    .await
    .expect("the newer preference was not accidentally reserved");
    let reservations = sqlx::query_scalar!(
        "SELECT materialization_binding_id FROM attachment_mutation_checkouts WHERE claim_id = $1",
        pinned.id
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(reservations, vec![Some(seed.source_binding_id)]);
    complete_attachment_mutation_claim(&pool, pinned, true)
        .await
        .unwrap();
    complete_attachment_mutation_claim(&pool, peer, true)
        .await
        .unwrap();
}

#[tokio::test]
async fn competing_publications_have_one_owner_and_waiting_can_be_cancelled() {
    use athena_core_control_service::store::session_attachments::{
        claim_visible_pinned_publication_surface, wait_claim_visible_pinned_publication_surface,
        PublicationOperation,
    };
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    sqlx::query!(
        "UPDATE compute_pools SET scope = 'lab', owner_user_id = NULL WHERE id = $1",
        seed.compute_pool_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let peer_binding = seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &seed.published_head,
        false,
        "publisher-peer",
    )
    .await;
    let publish = |user_id, attachment_id, binding_id| {
        claim_visible_pinned_publication_surface(
            &pool,
            authorization(),
            seed.lab_id,
            seed.session_id,
            user_id,
            attachment_id,
            seed.main_context_id,
            binding_id,
            PublicationOperation::Publish,
            Duration::seconds(30),
        )
    };
    let (first, second) = tokio::join!(
        publish(seed.user_id, seed.attachment_id, seed.source_binding_id),
        publish(seed.peer_user_id, seed.peer_attachment_id, peer_binding),
    );
    let (winner, user_id, attachment_id, binding_id) = match (first, second) {
        (Ok(winner), Err(error)) => {
            assert_eq!(
                error.conflict_kind(),
                Some(athena_core_control_service::store::StoreConflictKind::AttachmentMutationBusy)
            );
            (
                winner,
                seed.peer_user_id,
                seed.peer_attachment_id,
                peer_binding,
            )
        }
        (Err(error), Ok(winner)) => {
            assert_eq!(
                error.conflict_kind(),
                Some(athena_core_control_service::store::StoreConflictKind::AttachmentMutationBusy)
            );
            (
                winner,
                seed.user_id,
                seed.attachment_id,
                seed.source_binding_id,
            )
        }
        other => panic!("exactly one publication must win: {other:?}"),
    };
    let cancellation = tokio_util::sync::CancellationToken::new();
    let token = cancellation.clone();
    let waiter_pool = pool.clone();
    let waiter = tokio::spawn(async move {
        wait_claim_visible_pinned_publication_surface(
            &waiter_pool,
            authorization(),
            seed.lab_id,
            seed.session_id,
            user_id,
            attachment_id,
            seed.main_context_id,
            binding_id,
            PublicationOperation::Publish,
            Duration::seconds(30),
            &token,
        )
        .await
    });
    sleep(StdDuration::from_millis(100)).await;
    assert!(
        !waiter.is_finished(),
        "publication contention must wait, not fail immediately"
    );
    cancellation.cancel();
    let error = timeout(StdDuration::from_secs(2), waiter)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(error, StoreError::InterruptPending));
    let active = sqlx::query_scalar!("SELECT COUNT(*) FROM session_attachment_mutation_claims WHERE attachment_id = $1 AND status = 'active'", attachment_id)
        .fetch_one(&pool).await.unwrap();
    assert_eq!(
        active,
        Some(0),
        "cancelled waiter must not retain a checkout claim"
    );
    complete_attachment_mutation_claim(&pool, winner.claim, true)
        .await
        .unwrap();
    let next = publish(user_id, attachment_id, binding_id)
        .await
        .expect("publication proceeds after prior owner settles");
    complete_attachment_mutation_claim(&pool, next.claim, true)
        .await
        .unwrap();
}

#[tokio::test]
async fn independent_session_admissions_do_not_upgrade_shared_context_reads() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), true).await;
    sqlx::query!(
        "UPDATE compute_pools SET scope = 'lab', owner_user_id = NULL WHERE id = $1",
        seed.compute_pool_id
    )
    .execute(&pool)
    .await
    .unwrap();
    seed_binding(
        &pool,
        seed.main_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &seed.published_head,
        true,
        "concurrent-peer",
    )
    .await;
    let peer_session = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, total_turns, total_cost_microusd) VALUES ($1, $2, $3, 'Independent editor', 0, 0, 0, 0)",
        peer_session, seed.lab_id, seed.peer_user_id,
    ).execute(&pool).await.unwrap();
    sqlx::query!(
        "UPDATE session_attachments SET session_id = $2, preferred_compute_endpoint_id = $3 WHERE id = $1",
        seed.peer_attachment_id, peer_session, seed.target_endpoint_id,
    ).execute(&pool).await.unwrap();
    let mut reader = pool.begin().await.unwrap();
    sqlx::query!(
        "SELECT id FROM authoring_contexts WHERE id = $1 FOR SHARE",
        seed.main_context_id
    )
    .fetch_one(&mut *reader)
    .await
    .unwrap();
    let (first, second) = timeout(StdDuration::from_secs(2), async {
        tokio::join!(
            claim_visible_attachment_mutation(
                &pool,
                authorization(),
                seed.lab_id,
                seed.session_id,
                seed.user_id,
                seed.attachment_id,
                "image_build",
                Duration::seconds(30)
            ),
            claim_visible_attachment_mutation(
                &pool,
                authorization(),
                seed.lab_id,
                peer_session,
                seed.peer_user_id,
                seed.peer_attachment_id,
                "apply_patch",
                Duration::seconds(30)
            ),
        )
    })
    .await
    .expect("independent admission must not require a context-wide write lock");
    let first = first.expect("source admitted without lock upgrade");
    let second = second.expect("peer admitted without lock upgrade");
    reader.rollback().await.unwrap();
    complete_attachment_mutation_claim(&pool, first, true)
        .await
        .unwrap();
    complete_attachment_mutation_claim(&pool, second, true)
        .await
        .unwrap();
}

async fn assert_concurrent_endpoint_admissions(same_checkout: bool) {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), true).await;
    sqlx::query!(
        "UPDATE compute_pools SET scope = 'lab', owner_user_id = NULL WHERE id = $1",
        seed.compute_pool_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let peer_context = if same_checkout {
        seed.main_context_id
    } else {
        seed_binding(
            &pool,
            seed.feature_context_id,
            seed.workspace_id,
            seed.source_endpoint_id,
            SOURCE_GENERATION,
            &seed.published_head,
            true,
            "independent-checkout",
        )
        .await;
        seed.feature_context_id
    };
    let peer_session = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO athena_sessions (id, lab_id, created_by_user_id, title, input_tokens, output_tokens, total_turns, total_cost_microusd) VALUES ($1, $2, $3, 'Independent editor', 0, 0, 0, 0)",
        peer_session, seed.lab_id, seed.peer_user_id,
    ).execute(&pool).await.unwrap();
    sqlx::query!(
        "UPDATE session_attachments SET session_id = $2, preferred_compute_endpoint_id = $3, selected_authoring_context_id = $4 WHERE id = $1",
        seed.peer_attachment_id, peer_session, seed.source_endpoint_id, peer_context,
    ).execute(&pool).await.unwrap();

    // Queue both admissions behind the short checkout admission guard.
    // The durable claim decides which checkouts can remain active together.
    let mut reader = pool.begin().await.unwrap();
    athena_core_control_service::store::session_attachment_mutations::lock_mutation_checkout_endpoints_tx(
        &mut reader,
        &[seed.source_endpoint_id],
    )
    .await
    .unwrap();
    let first_name = format!("checkout-first-{}", Uuid::new_v4());
    let second_name = format!("checkout-second-{}", Uuid::new_v4());
    let first_pool = connect_named_pool(&first_name).await;
    let second_pool = connect_named_pool(&second_name).await;
    let admit = |pool: PgPool, session_id, user_id, attachment_id| {
        tokio::spawn(async move {
            claim_visible_attachment_mutation(
                &pool,
                authorization(),
                seed.lab_id,
                session_id,
                user_id,
                attachment_id,
                "apply_patch",
                Duration::seconds(30),
            )
            .await
        })
    };
    let first = admit(
        first_pool,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
    );
    wait_for_database_lock(&pool, &first_name).await;
    let second = admit(
        second_pool,
        peer_session,
        seed.peer_user_id,
        seed.peer_attachment_id,
    );
    wait_for_database_lock(&pool, &second_name).await;
    reader.rollback().await.unwrap();
    let (first, second) = timeout(StdDuration::from_secs(5), async {
        (first.await.unwrap(), second.await.unwrap())
    })
    .await
    .expect("endpoint admission must finish without a lock upgrade deadlock");
    let first = first.expect("first checkout admitted");
    if same_checkout {
        assert_eq!(
            second
                .expect_err("same checkout remains busy")
                .conflict_kind(),
            Some(athena_core_control_service::store::StoreConflictKind::AttachmentMutationBusy)
        );
    } else {
        let second = second.expect("independent checkout admitted on the same endpoint");
        complete_attachment_mutation_claim(&pool, second, true)
            .await
            .unwrap();
    }
    complete_attachment_mutation_claim(&pool, first, true)
        .await
        .unwrap();
}

#[tokio::test]
async fn same_endpoint_shared_checkout_admissions_return_busy_without_deadlock() {
    assert_concurrent_endpoint_admissions(true).await;
}

#[tokio::test]
async fn same_endpoint_independent_checkout_admissions_succeed_without_deadlock() {
    assert_concurrent_endpoint_admissions(false).await;
}

#[tokio::test]
async fn checkout_admission_and_discovery_refresh_follow_endpoint_first_order() {
    use athena_core_control_service::store::discovery_projection::{
        persist_claimed_projection, resolve_refresh_target, try_claim_refresh,
        DiscoveryProjectionObservation,
    };
    use athena_core_control_service::store::session_attachment_mutations::claim_visible_attachment_binding_mutation;

    let Some(pool) = connect().await else { return };
    for (pinned, preferred) in [(false, true), (false, false), (true, true)] {
        let seed = seed(&pool, &"a".repeat(40), false).await;
        if !preferred {
            sqlx::query!(
                "UPDATE session_attachments SET preferred_compute_endpoint_id = NULL WHERE id = $1",
                seed.attachment_id,
            )
            .execute(&pool)
            .await
            .unwrap();
        }
        let target = resolve_refresh_target(&pool, seed.main_context_id, seed.source_endpoint_id)
            .await
            .unwrap()
            .unwrap();
        let observation = DiscoveryProjectionObservation {
            branch_name: target.branch_name.clone(),
            head_sha: target.head_sha.clone(),
            is_dirty: false,
            snapshot: empty_discovery_snapshot(),
        };
        let refresh = try_claim_refresh(&pool, target).await.unwrap().unwrap();

        // Pause refresh after its admission guard, before its binding UPDATE.
        // Admission must wait until the observation commits, then reserve the
        // same checkout without relying on an exclusive endpoint row lock.
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query!(
            "SELECT id FROM context_materialization_bindings WHERE id = $1 FOR NO KEY UPDATE",
            seed.source_binding_id,
        )
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
        let refresh_name = format!("refresh-context-{}", Uuid::new_v4());
        let refresh_pool = connect_named_pool(&refresh_name).await;
        let refresh_task = tokio::spawn(async move {
            persist_claimed_projection(&refresh_pool, &refresh, &observation).await
        });
        wait_for_database_lock(&pool, &refresh_name).await;

        let admission_name = format!("admission-endpoint-{}", Uuid::new_v4());
        let admission_pool = connect_named_pool(&admission_name).await;
        let admission_task = tokio::spawn(async move {
            if pinned {
                claim_visible_attachment_binding_mutation(
                    &admission_pool,
                    authorization(),
                    seed.lab_id,
                    seed.session_id,
                    seed.user_id,
                    seed.attachment_id,
                    seed.main_context_id,
                    seed.source_binding_id,
                    "apply_patch",
                    Duration::seconds(30),
                )
                .await
            } else {
                claim_visible_attachment_mutation(
                    &admission_pool,
                    authorization(),
                    seed.lab_id,
                    seed.session_id,
                    seed.user_id,
                    seed.attachment_id,
                    "apply_patch",
                    Duration::seconds(30),
                )
                .await
            }
        });
        wait_for_database_lock(&pool, &admission_name).await;
        blocker.rollback().await.unwrap();
        let (refreshed, admitted) = timeout(StdDuration::from_secs(5), async {
            (refresh_task.await.unwrap(), admission_task.await.unwrap())
        })
        .await
        .expect("refresh and admission must finish without a deadlock");
        assert!(refreshed.expect("discovery refresh persists before admission"));
        let claim = admitted.expect("checkout admission succeeds after refresh");
        let checkout = sqlx::query!(
            "SELECT compute_endpoint_id, materialization_binding_id FROM attachment_mutation_checkouts WHERE claim_id = $1",
            claim.id,
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(checkout.compute_endpoint_id, seed.source_endpoint_id);
        assert_eq!(
            checkout.materialization_binding_id,
            Some(seed.source_binding_id)
        );
        complete_attachment_mutation_claim(&pool, claim, true)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn checkout_admission_rejects_generation_changed_while_waiting_for_endpoint() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"a".repeat(40), false).await;
    let mut reconnect = pool.begin().await.unwrap();
    sqlx::query!(
        "SELECT id FROM compute_endpoints WHERE id = $1 FOR NO KEY UPDATE",
        seed.source_endpoint_id,
    )
    .fetch_one(&mut *reconnect)
    .await
    .unwrap();
    let name = format!("admission-reconnect-{}", Uuid::new_v4());
    let admission_pool = connect_named_pool(&name).await;
    let admission = tokio::spawn(async move {
        claim_visible_attachment_mutation(
            &admission_pool,
            authorization(),
            seed.lab_id,
            seed.session_id,
            seed.user_id,
            seed.attachment_id,
            "apply_patch",
            Duration::seconds(30),
        )
        .await
    });
    wait_for_database_lock(&pool, &name).await;
    sqlx::query!("UPDATE compute_endpoints SET connection_generation = connection_generation + 1 WHERE id = $1", seed.source_endpoint_id)
        .execute(&mut *reconnect).await.unwrap();
    reconnect.commit().await.unwrap();
    let error = timeout(StdDuration::from_secs(5), admission)
        .await
        .unwrap()
        .unwrap()
        .expect_err("stale checkout must not be admitted");
    assert!(
        matches!(error, StoreError::Conflict(ref message) if message == "mutation checkout changed during admission")
    );
    let attachment_id = seed.attachment_id;
    let active = sqlx::query_scalar!("SELECT COUNT(*) FROM session_attachment_mutation_claims WHERE attachment_id = $1 AND status = 'active'", attachment_id)
        .fetch_one(&pool).await.unwrap();
    assert_eq!(active, Some(0), "stale admission must not leave a claim");
}

#[tokio::test]
async fn adoption_rejects_an_independent_clone_before_dispatch() {
    use athena_core_control_service::store::session_attachments as attachments;
    let Some(pool) = connect().await else { return };
    for mismatch in ["machine", "mount"] {
        let seed = seed(&pool, &"b".repeat(40), true).await;
        share_adoption_clone(
            &pool,
            seed.source_endpoint_id,
            seed.target_endpoint_id,
            seed.workspace_id,
        )
        .await;
        if mismatch == "machine" {
            sqlx::query!(
                "UPDATE compute_endpoints SET machine_id = 'another-machine' WHERE id = $1",
                seed.target_endpoint_id
            )
            .execute(&pool)
            .await
            .unwrap();
        } else {
            sqlx::query!("UPDATE compute_endpoint_repository_mounts SET local_path = '/another-clone' WHERE compute_endpoint_id = $1 AND workspace_id = $2", seed.target_endpoint_id, seed.workspace_id).execute(&pool).await.unwrap();
        }
        let placement_claim = claim(&pool, &seed).await;
        let mut tx = pool.begin().await.unwrap();
        let error = attachments::prepare_attachment_placement_tx(
            &mut tx,
            Uuid::new_v4(),
            placement_claim,
            seed.target_endpoint_id,
            TARGET_GENERATION,
            AttachmentPlacementPolicy::Automatic,
            Duration::seconds(30),
            Some(1),
            None,
            Some(attachments::ManagedWorktreeAdoption {
                source_binding_id: Some(seed.source_binding_id),
                worktree_path: "/worktrees/matching-branch-in-other-clone".to_owned(),
            }),
        )
        .await
        .expect_err("a matching branch in another clone is not continuity");
        assert!(
            matches!(error, StoreError::Conflict(message) if message.contains("same machine and repository mount"))
        );
        tx.rollback().await.unwrap();
        assert_eq!(
            attachment_preference_version(&pool, seed.attachment_id).await,
            (Some(seed.source_endpoint_id), 1)
        );
    }
}

#[tokio::test]
async fn explicit_adopt_preserves_destination_without_source_or_published_head_and_replays() {
    use athena_core_control_service::store::session_attachments as attachments;
    let Some(pool) = connect().await else { return };
    for remove_source in [false, true] {
        let seed = seed(&pool, &"b".repeat(40), true).await;
        sqlx::query!(
            "DELETE FROM published_branch_heads WHERE lab_id = $1",
            seed.lab_id
        )
        .execute(&pool)
        .await
        .unwrap();
        if remove_source {
            sqlx::query!(
                "DELETE FROM context_materialization_bindings WHERE id = $1",
                seed.source_binding_id
            )
            .execute(&pool)
            .await
            .unwrap();
        }
        // The source has no generation; explicit destination adoption must not reserve it.
        sqlx::query!(
            "UPDATE compute_endpoints SET connection_generation = NULL WHERE id = $1",
            seed.source_endpoint_id
        )
        .execute(&pool)
        .await
        .unwrap();
        let other =
            seed_checkout_reference(&pool, &seed, seed.main_context_id, seed.source_endpoint_id)
                .await;
        let destination_path = "/another-clone/existing-checkout";
        for replay in [false, true] {
            let placement_claim = claim(&pool, &seed).await;
            let mut tx = pool.begin().await.unwrap();
            let plan = attachments::prepare_attachment_placement_tx(
                &mut tx,
                Uuid::new_v4(),
                placement_claim,
                seed.target_endpoint_id,
                TARGET_GENERATION,
                AttachmentPlacementPolicy::Adopt,
                Duration::seconds(30),
                Some(if replay { 2 } else { 1 }),
                None,
                Some(attachments::ManagedWorktreeAdoption {
                    source_binding_id: None,
                    worktree_path: destination_path.into(),
                }),
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
            assert_eq!(
                plan.strategy,
                attachments::AttachmentPlacementStrategy::Adopt
            );
            assert!(plan.source_materialization_binding_id.is_none());
            assert!(plan.published_head_sha.is_none());
            let recovered = attachments::load_attachment_placement_plan_for_projection(
                &pool,
                plan.operation_id,
                true,
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(
                recovered.target_materialized_path.as_deref(),
                Some(destination_path)
            );
            finalize_attachment_placement(
                &pool,
                &recovered,
                Some(AttachmentPlacementObservation {
                    target_kind: "managed_worktree".into(),
                    authoring_context_id: seed.main_context_id,
                    branch_name: "main".into(),
                    head_sha: "c".repeat(40),
                    is_dirty: true,
                    materialized_path: destination_path.into(),
                }),
            )
            .await
            .unwrap();
            assert_eq!(
                attachment_preference_version(&pool, seed.attachment_id).await,
                (Some(seed.target_endpoint_id), 2)
            );
            assert_eq!(
                attachment_preference_version(&pool, other.attachment_id).await,
                (Some(seed.source_endpoint_id), 1)
            );
            assert_eq!(
                attachment_preference_version(&pool, seed.peer_attachment_id).await,
                (Some(seed.source_endpoint_id), 1)
            );
        }
        if !remove_source {
            assert_eq!(
                sqlx::query_scalar!(
                    "SELECT binding_state FROM context_materialization_bindings WHERE id = $1",
                    seed.source_binding_id
                )
                .fetch_one(&pool)
                .await
                .unwrap(),
                "active"
            );
        }
    }
}

#[tokio::test]
async fn explicit_adopt_rejects_missing_path_and_conflicting_destination_owner() {
    use athena_core_control_service::store::session_attachments as attachments;
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, &"b".repeat(40), true).await;
    let owner = seed_binding(
        &pool,
        seed.feature_context_id,
        seed.workspace_id,
        seed.target_endpoint_id,
        TARGET_GENERATION,
        &seed.published_head,
        true,
        "owned",
    )
    .await;
    let owned_path = sqlx::query_scalar!(
        "SELECT materialized_path FROM context_materialization_bindings WHERE id = $1",
        owner
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let placement_claim = claim(&pool, &seed).await;
    for adoption in [
        None,
        Some(attachments::ManagedWorktreeAdoption {
            source_binding_id: None,
            worktree_path: owned_path,
        }),
    ] {
        let mut tx = pool.begin().await.unwrap();
        let error = attachments::prepare_attachment_placement_tx(
            &mut tx,
            Uuid::new_v4(),
            placement_claim,
            seed.target_endpoint_id,
            TARGET_GENERATION,
            AttachmentPlacementPolicy::Adopt,
            Duration::seconds(30),
            Some(1),
            None,
            adoption,
        )
        .await
        .unwrap_err();
        assert!(matches!(error, StoreError::Conflict(_)), "{error:?}");
        tx.rollback().await.unwrap();
    }
    assert_eq!(
        attachment_preference_version(&pool, seed.attachment_id).await,
        (Some(seed.source_endpoint_id), 1)
    );
}

#[tokio::test]
async fn heartbeat_invalidates_changed_surfaces_but_not_liveness() {
    let Some(pool) = connect().await else { return };
    let head = "a".repeat(40);
    let seed = seed(&pool, &head, false).await;
    let owner = sqlx::query_scalar!(
        "SELECT connection_owner_id FROM compute_endpoints WHERE id = $1",
        seed.source_endpoint_id
    )
    .fetch_one(&pool)
    .await
    .unwrap()
    .unwrap();
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends (id, compute_endpoint_id, backend, status) \
         VALUES ($1, $2, 'process', 'connected')",
        Uuid::new_v4(),
        seed.source_endpoint_id,
    )
    .execute(&pool)
    .await
    .unwrap();
    let store = PgCoreControlStore::new(pool.clone());
    let mut command = ApplyComputeEndpointHeartbeat {
        compute_endpoint_id: seed.source_endpoint_id,
        connection_owner_id: owner,
        connection_generation: SOURCE_GENERATION,
        connection_lease_expires_at: chrono::Utc::now() + Duration::minutes(5),
        telemetry: serde_json::json!({}),
        worker_limit: None,
        backends: vec![ComputeEndpointBackendRegistration {
            backend: ExecutionBackend::Process,
            lane_limit: None,
        }],
        bindings: Vec::new(),
        materializations: vec![HeartbeatMaterializationApply {
            materialization_binding_id: seed.source_binding_id,
            authoring_context_id: seed.main_context_id,
            workspace_id: seed.workspace_id,
            branch_name: "main".into(),
            materialized_path: "/worktrees/source".into(),
            observed_head_sha: Some(head),
            observed_is_dirty: false,
            observation_confidence: "exact".into(),
        }],
    };
    store
        .apply_compute_endpoint_status_heartbeat(command.clone())
        .await
        .unwrap();
    let unchanged = store
        .apply_compute_endpoint_status_heartbeat(command.clone())
        .await
        .unwrap();
    assert!(unchanged.changed_workspace_ids.is_empty());
    assert!(unchanged.endpoint.last_heartbeat_at.is_some());
    for change in 0..4 {
        match change {
            0 => command.materializations[0].observed_head_sha = Some("b".repeat(40)),
            1 => command.materializations[0].observed_is_dirty = true,
            2 => command.materializations[0].observation_confidence = "uncertain".into(),
            _ => command.materializations[0].materialized_path = "/worktrees/moved".into(),
        }
        let changed = store
            .apply_compute_endpoint_status_heartbeat(command.clone())
            .await
            .unwrap();
        assert_eq!(
            changed.changed_workspace_ids,
            vec![seed.workspace_id],
            "change {change}"
        );
        assert!(store
            .apply_compute_endpoint_status_heartbeat(command.clone())
            .await
            .unwrap()
            .changed_workspace_ids
            .is_empty());
    }
}
