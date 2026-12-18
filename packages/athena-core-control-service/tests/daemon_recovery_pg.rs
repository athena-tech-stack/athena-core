//! Exact, demand-driven daemon materialization recovery fences.
//!
//! These tests skip when `ATHENA_TEST_DATABASE_URL` is unavailable.

#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;

use athena_core_control::discovery_model::{
    BlockRegistry, NativeDiscoverySnapshot, REGISTRY_REVISION_V2,
};
use athena_core_control_service::store::discovery_projection::{
    load_live_discovery_projection, upsert_live_discovery_projection_tx, DiscoveryProjectionWrite,
};
use athena_core_control_service::store::session_attachment_mutations::{
    claim_attachment_mutation, complete_attachment_mutation_claim,
};
use athena_core_control_service::store::session_attachments::{
    finalize_daemon_recovery_observation, finalize_daemon_recovery_repair,
    prepare_claimed_daemon_recovery, prepare_daemon_recovery_probe,
    resolve_daemon_recovery_candidate, ClaimedDaemonRecovery, DaemonRecoveryCandidate,
    DaemonRecoveryObservation, DaemonRecoveryProbe,
};
use athena_core_control_service::store::session_authoring_placement::{
    set_session_authoring_pool, SetSessionAuthoringPool,
};
use chrono::Duration;
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::collections::BTreeMap;
use uuid::Uuid;

const PERSONAL_GENERATION: i64 = 12;
const LAB_GENERATION: i64 = 13;
const SOURCE_GENERATION: i64 = 11;

struct Seed {
    lab_id: Uuid,
    user_id: Uuid,
    workspace_id: Uuid,
    authoring_context_id: Uuid,
    attachment_id: Uuid,
    session_id: Uuid,
    personal_endpoint_id: Uuid,
    lab_endpoint_id: Uuid,
    lab_pool_id: Uuid,
    published_head: String,
}

struct PreparedRecovery {
    seed: Seed,
    binding_id: Uuid,
    worktree_path: String,
    probe: DaemonRecoveryProbe,
    recovery: ClaimedDaemonRecovery,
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
            .expect("connect daemon recovery test database"),
    )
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
        format!("recovery-machine-{label}-{endpoint_id}"),
        Uuid::new_v4(),
        format!("recovery-{label}-{endpoint_id}"),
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

async fn seed_binding(
    pool: &PgPool,
    context_id: Uuid,
    workspace_id: Uuid,
    endpoint_id: Uuid,
    generation: i64,
    binding_kind: &str,
    path: &str,
    head_sha: &str,
    dirty: bool,
) -> Uuid {
    let binding_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO context_materialization_bindings \
             (id, authoring_context_id, compute_endpoint_id, workspace_id, \
              binding_kind, binding_state, materialized_path, bound_at) \
         VALUES ($1, $2, $3, $4, $5, 'active', $6, now())",
        binding_id,
        context_id,
        endpoint_id,
        workspace_id,
        binding_kind,
        path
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

async fn seed(pool: &PgPool, published: bool) -> Seed {
    let unique = Uuid::new_v4().simple().to_string();
    let user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let workspace_id = Uuid::new_v4();
    let authoring_context_id = Uuid::new_v4();
    let attachment_id = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let personal_pool_id = Uuid::new_v4();
    let lab_pool_id = Uuid::new_v4();
    let repo_id = format!("example.test/recovery-{unique}");
    let published_head = "a".repeat(40);

    test_support::seed_user_with_personal_team(
        pool,
        user_id,
        format!("daemon-recovery-{unique}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) \
         VALUES ($1, 'Daemon recovery', $2)",
        team_id,
        format!("daemon-recovery-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed team");
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, 'Daemon recovery', $4, 'main')",
        lab_id,
        user_id,
        team_id,
        format!("daemon-recovery-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed lab");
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
    sqlx::query!(
        "INSERT INTO authoring_contexts \
             (id, lab_id, workspace_id, repo_id, repo_url, branch_name, display_name) \
         VALUES ($1, $2, $3, $4, $4, 'main', 'main')",
        authoring_context_id,
        lab_id,
        workspace_id,
        &repo_id
    )
    .execute(pool)
    .await
    .expect("seed authoring context");
    if published {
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
    }
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'personal', $3, $4, '{}'::jsonb)",
        personal_pool_id,
        lab_id,
        user_id,
        format!("personal-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed personal pool");
    sqlx::query!(
        "INSERT INTO compute_pools \
             (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'lab', NULL, $3, '{}'::jsonb)",
        lab_pool_id,
        lab_id,
        format!("lab-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed lab pool");
    let personal_endpoint_id = seed_endpoint(
        pool,
        personal_pool_id,
        user_id,
        workspace_id,
        PERSONAL_GENERATION,
        "personal",
    )
    .await;
    let lab_endpoint_id = seed_endpoint(
        pool,
        lab_pool_id,
        user_id,
        workspace_id,
        LAB_GENERATION,
        "lab",
    )
    .await;

    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, title, \
              input_tokens, output_tokens, total_turns, total_cost_microusd) \
         VALUES ($1, $2, $3, 'Recovery', 0, 0, 0, 0)",
        session_id,
        lab_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed session");
    sqlx::query!(
        "INSERT INTO session_attachments \
             (id, session_id, user_id, workspace_id, position, seed_branch_name, \
              seed_commit_sha, selected_authoring_context_id) \
         VALUES ($1, $2, $3, $4, $5, 'main', NULL, $6)",
        attachment_id,
        session_id,
        user_id,
        workspace_id,
        0_i32,
        authoring_context_id
    )
    .execute(pool)
    .await
    .expect("seed attachment");

    Seed {
        lab_id,
        user_id,
        workspace_id,
        authoring_context_id,
        attachment_id,
        session_id,
        personal_endpoint_id,
        lab_endpoint_id,
        lab_pool_id,
        published_head,
    }
}

async fn resolve_candidate(
    pool: &PgPool,
    seed: &Seed,
    endpoint_id: Uuid,
) -> Option<DaemonRecoveryCandidate> {
    resolve_daemon_recovery_candidate(
        pool,
        seed.lab_id,
        seed.session_id,
        seed.user_id,
        seed.attachment_id,
        endpoint_id,
    )
    .await
    .expect("resolve exact daemon recovery candidate")
}

async fn claim_and_prepare(
    pool: &PgPool,
    candidate: &DaemonRecoveryCandidate,
    endpoint_id: Uuid,
    generation: i64,
) -> ClaimedDaemonRecovery {
    let claim = claim_attachment_mutation(
        pool,
        candidate.attachment_id,
        candidate.user_id,
        "exact_daemon_recovery_test",
        Duration::minutes(2),
    )
    .await
    .expect("claim exact daemon recovery demand");
    prepare_claimed_daemon_recovery(pool, candidate, claim, endpoint_id, generation)
        .await
        .expect("prepare exact daemon recovery demand")
}

async fn prepare_safe_recovery(pool: &PgPool) -> PreparedRecovery {
    let seed = seed(pool, true).await;
    let worktree_path = format!("/worktrees/{}", seed.authoring_context_id);
    let binding_id = seed_binding(
        pool,
        seed.authoring_context_id,
        seed.workspace_id,
        seed.personal_endpoint_id,
        SOURCE_GENERATION,
        "managed_worktree",
        &worktree_path,
        &seed.published_head,
        false,
    )
    .await;
    let candidate = resolve_candidate(pool, &seed, seed.personal_endpoint_id)
        .await
        .expect("resolve safe managed recovery candidate");
    let probe = prepare_daemon_recovery_probe(
        pool,
        &candidate,
        seed.personal_endpoint_id,
        PERSONAL_GENERATION,
    )
    .await
    .expect("prepare exact read-only daemon recovery probe");
    let recovery = claim_and_prepare(
        pool,
        &candidate,
        seed.personal_endpoint_id,
        PERSONAL_GENERATION,
    )
    .await;
    PreparedRecovery {
        seed,
        binding_id,
        worktree_path,
        probe,
        recovery,
    }
}

fn exact_observation(prepared: &PreparedRecovery) -> DaemonRecoveryObservation {
    DaemonRecoveryObservation {
        branch_name: "main".to_string(),
        head_sha: prepared.seed.published_head.clone(),
        is_dirty: false,
        worktree_path: prepared.worktree_path.clone(),
    }
}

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

#[tokio::test]
async fn exact_present_probe_preserves_the_current_live_projection_without_a_mutation_claim() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, true).await;
    let worktree_path = format!("/worktrees/{}", seed.authoring_context_id);
    let binding_id = seed_binding(
        &pool,
        seed.authoring_context_id,
        seed.workspace_id,
        seed.personal_endpoint_id,
        PERSONAL_GENERATION,
        "managed_worktree",
        &worktree_path,
        &seed.published_head,
        false,
    )
    .await;
    let snapshot = empty_discovery_snapshot();
    let mut tx = pool.begin().await.expect("begin live projection write");
    upsert_live_discovery_projection_tx(
        &mut tx,
        DiscoveryProjectionWrite {
            materialization_binding_id: binding_id,
            authoring_context_id: seed.authoring_context_id,
            compute_endpoint_id: seed.personal_endpoint_id,
            connection_generation: PERSONAL_GENERATION,
            observed_head_sha: Some(&seed.published_head),
            observed_is_dirty: false,
            snapshot: &snapshot,
        },
    )
    .await
    .expect("seed exact live projection");
    tx.commit().await.expect("commit exact live projection");

    let candidate = resolve_candidate(&pool, &seed, seed.personal_endpoint_id)
        .await
        .expect("resolve exact present recovery candidate");
    let probe = prepare_daemon_recovery_probe(
        &pool,
        &candidate,
        seed.personal_endpoint_id,
        PERSONAL_GENERATION,
    )
    .await
    .expect("prepare exact present probe without a claim");
    finalize_daemon_recovery_observation(
        &pool,
        &probe,
        DaemonRecoveryObservation {
            branch_name: "main".to_string(),
            head_sha: seed.published_head.clone(),
            is_dirty: false,
            worktree_path,
        },
    )
    .await
    .expect("finalize exact read-only observation");

    assert!(
        load_live_discovery_projection(&pool, binding_id)
            .await
            .expect("load exact live projection")
            .is_some(),
        "a present probe must create no invalidating mutation claim and the exact live projection must remain current"
    );
}

#[tokio::test]
async fn read_only_probe_cannot_overwrite_a_newer_postflight_observation() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, true).await;
    let worktree_path = format!("/worktrees/{}", seed.authoring_context_id);
    let binding_id = seed_binding(
        &pool,
        seed.authoring_context_id,
        seed.workspace_id,
        seed.personal_endpoint_id,
        PERSONAL_GENERATION,
        "managed_worktree",
        &worktree_path,
        &seed.published_head,
        false,
    )
    .await;
    let candidate = resolve_candidate(&pool, &seed, seed.personal_endpoint_id)
        .await
        .expect("resolve exact read-only recovery candidate");
    let probe = prepare_daemon_recovery_probe(
        &pool,
        &candidate,
        seed.personal_endpoint_id,
        PERSONAL_GENERATION,
    )
    .await
    .expect("prepare read-only probe at observation A");

    let newer_head = "b".repeat(40);
    sqlx::query!(
        "UPDATE context_materialization_observations \
         SET observed_head_sha = $2, observed_is_dirty = false, \
             last_seen_at = clock_timestamp(), \
             updated_at = updated_at + interval '1 second' \
         WHERE materialization_binding_id = $1",
        binding_id,
        &newer_head,
    )
    .execute(&pool)
    .await
    .expect("store newer claimed-command postflight observation B");

    assert!(
        finalize_daemon_recovery_observation(
            &pool,
            &probe,
            DaemonRecoveryObservation {
                branch_name: "main".to_string(),
                head_sha: seed.published_head,
                is_dirty: false,
                worktree_path,
            },
        )
        .await
        .is_err(),
        "a probe prepared at observation A must be discarded after postflight stores B"
    );
    assert_eq!(
        observation_state(&pool, binding_id).await,
        (Some(PERSONAL_GENERATION), Some(newer_head), false),
        "the newer postflight observation must remain authoritative"
    );
}

async fn observation_state(pool: &PgPool, binding_id: Uuid) -> (Option<i64>, Option<String>, bool) {
    athena_core_control_service::query_as_checked!(
        "SELECT connection_generation, observed_head_sha, observed_is_dirty \
         FROM context_materialization_observations \
         WHERE materialization_binding_id = $1",
        binding_id
    )
    .fetch_one(pool)
    .await
    .expect("read materialization observation")
}

async fn assert_repair_ineligible(
    pool: &PgPool,
    published: bool,
    binding_kind: &str,
    observed_head: Option<String>,
    dirty: bool,
    uncertain: bool,
    label: &str,
) {
    let seed = seed(pool, published).await;
    let worktree_path = if binding_kind == "repository_root" {
        "/repos/personal".to_string()
    } else {
        format!("/worktrees/{}", seed.authoring_context_id)
    };
    let observed_head = observed_head.unwrap_or_else(|| seed.published_head.clone());
    let binding_id = seed_binding(
        pool,
        seed.authoring_context_id,
        seed.workspace_id,
        seed.personal_endpoint_id,
        SOURCE_GENERATION,
        binding_kind,
        &worktree_path,
        &observed_head,
        dirty,
    )
    .await;
    if uncertain {
        sqlx::query!(
            "UPDATE context_materialization_observations \
             SET observation_confidence = 'uncertain', updated_at = clock_timestamp() \
             WHERE materialization_binding_id = $1",
            binding_id,
        )
        .execute(pool)
        .await
        .expect("mark prior observation uncertain");
    }

    let candidate = resolve_candidate(pool, &seed, seed.personal_endpoint_id)
        .await
        .expect("resolve status-only exact candidate");
    let recovery = claim_and_prepare(
        pool,
        &candidate,
        seed.personal_endpoint_id,
        PERSONAL_GENERATION,
    )
    .await;
    assert_eq!(
        recovery.repair_head_sha(),
        None,
        "{label} must not authorize missing-worktree repair"
    );
    assert!(
        finalize_daemon_recovery_repair(
            pool,
            &recovery,
            DaemonRecoveryObservation {
                branch_name: "main".to_string(),
                head_sha: observed_head,
                is_dirty: dirty,
                worktree_path,
            },
        )
        .await
        .is_err(),
        "{label} must fail closed when repair finalization is attempted"
    );
    complete_attachment_mutation_claim(pool, recovery.claim, false)
        .await
        .expect("release status-only recovery claim");
}

#[tokio::test]
async fn exact_lookup_requires_the_full_private_identity_and_an_existing_binding() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, true).await;

    assert!(
        resolve_candidate(&pool, &seed, seed.personal_endpoint_id)
            .await
            .is_none(),
        "exact recovery never creates a binding during lookup"
    );
    seed_binding(
        &pool,
        seed.authoring_context_id,
        seed.workspace_id,
        seed.personal_endpoint_id,
        SOURCE_GENERATION,
        "managed_worktree",
        "/worktrees/exact",
        &seed.published_head,
        false,
    )
    .await;

    let exact = resolve_candidate(&pool, &seed, seed.personal_endpoint_id)
        .await
        .expect("resolve exact private attachment target");
    assert_eq!(exact.lab_id, seed.lab_id);
    assert_eq!(exact.session_id, seed.session_id);
    assert_eq!(exact.user_id, seed.user_id);
    assert_eq!(exact.attachment_id, seed.attachment_id);
    assert_eq!(exact.authoring_context_id, seed.authoring_context_id);

    for (lab_id, session_id, user_id, attachment_id, endpoint_id) in [
        (
            Uuid::new_v4(),
            seed.session_id,
            seed.user_id,
            seed.attachment_id,
            seed.personal_endpoint_id,
        ),
        (
            seed.lab_id,
            Uuid::new_v4(),
            seed.user_id,
            seed.attachment_id,
            seed.personal_endpoint_id,
        ),
        (
            seed.lab_id,
            seed.session_id,
            Uuid::new_v4(),
            seed.attachment_id,
            seed.personal_endpoint_id,
        ),
        (
            seed.lab_id,
            seed.session_id,
            seed.user_id,
            Uuid::new_v4(),
            seed.personal_endpoint_id,
        ),
        (
            seed.lab_id,
            seed.session_id,
            seed.user_id,
            seed.attachment_id,
            seed.lab_endpoint_id,
        ),
    ] {
        assert!(
            resolve_daemon_recovery_candidate(
                &pool,
                lab_id,
                session_id,
                user_id,
                attachment_id,
                endpoint_id,
            )
            .await
            .expect("resolve mismatched exact recovery identity")
            .is_none(),
            "a partial identity or another endpoint must not resolve the target"
        );
    }
}

#[tokio::test]
async fn exact_lookup_obeys_the_current_pool_and_aba_fences() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool, true).await;
    seed_binding(
        &pool,
        seed.authoring_context_id,
        seed.workspace_id,
        seed.personal_endpoint_id,
        PERSONAL_GENERATION,
        "managed_worktree",
        "/worktrees/personal",
        &seed.published_head,
        false,
    )
    .await;
    seed_binding(
        &pool,
        seed.authoring_context_id,
        seed.workspace_id,
        seed.lab_endpoint_id,
        LAB_GENERATION,
        "managed_worktree",
        "/worktrees/lab",
        &seed.published_head,
        false,
    )
    .await;
    let selected = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(seed.lab_pool_id),
            expected_version: 0,
        },
    )
    .await
    .expect("select exact lab authoring pool");
    assert_eq!(selected.scope.version, 1);

    assert!(
        resolve_candidate(&pool, &seed, seed.personal_endpoint_id)
            .await
            .is_none(),
        "an exact policy must not fall back to a bound endpoint in another pool"
    );
    let stale_candidate = resolve_candidate(&pool, &seed, seed.lab_endpoint_id)
        .await
        .expect("resolve candidate in the exact selected pool");

    let automatic = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: None,
            expected_version: 1,
        },
    )
    .await
    .expect("temporarily select automatic authoring placement");
    assert_eq!(automatic.scope.version, 2);
    let reselected = set_session_authoring_pool(
        &pool,
        SetSessionAuthoringPool {
            lab_id: seed.lab_id,
            session_id: seed.session_id,
            user_id: seed.user_id,
            selected_compute_pool_id: Some(seed.lab_pool_id),
            expected_version: 2,
        },
    )
    .await
    .expect("reselect the exact lab authoring pool");
    assert_eq!(reselected.scope.version, 3);

    let claim = claim_attachment_mutation(
        &pool,
        stale_candidate.attachment_id,
        stale_candidate.user_id,
        "exact_daemon_recovery_pool_race_test",
        Duration::minutes(2),
    )
    .await
    .expect("claim stale exact recovery demand");
    assert!(
        prepare_claimed_daemon_recovery(
            &pool,
            &stale_candidate,
            claim,
            seed.lab_endpoint_id,
            LAB_GENERATION,
        )
        .await
        .is_err(),
        "an A -> B -> A policy change must invalidate the stale exact candidate"
    );
    complete_attachment_mutation_claim(&pool, claim, false)
        .await
        .expect("release stale exact recovery claim");

    sqlx::query!(
        "UPDATE compute_pools SET retired_at = now() WHERE id = $1",
        seed.lab_pool_id
    )
    .execute(&pool)
    .await
    .expect("retire selected exact pool");
    assert!(
        resolve_candidate(&pool, &seed, seed.lab_endpoint_id)
            .await
            .is_none(),
        "a retired exact pool remains selected but unavailable"
    );
}

#[tokio::test]
async fn safe_managed_repair_accepts_only_the_exact_clean_published_head() {
    let Some(pool) = connect().await else { return };
    let prepared = prepare_safe_recovery(&pool).await;
    assert_eq!(
        prepared.recovery.repair_head_sha(),
        Some(prepared.seed.published_head.as_str())
    );

    let finalized =
        finalize_daemon_recovery_repair(&pool, &prepared.recovery, exact_observation(&prepared))
            .await
            .expect("finalize exact managed repair");
    assert_eq!(finalized.session_recipients.len(), 1);
    assert_eq!(
        finalized.session_recipients[0].session_id,
        prepared.seed.session_id
    );
    assert_eq!(
        finalized.session_recipients[0].user_id,
        prepared.seed.user_id
    );
    assert_eq!(
        observation_state(&pool, prepared.binding_id).await,
        (
            Some(PERSONAL_GENERATION),
            Some(prepared.seed.published_head),
            false,
        )
    );
}

#[tokio::test]
async fn missing_or_unsafe_surfaces_never_authorize_repair() {
    let Some(pool) = connect().await else { return };

    assert_repair_ineligible(
        &pool,
        true,
        "repository_root",
        None,
        false,
        false,
        "repository root",
    )
    .await;
    assert_repair_ineligible(
        &pool,
        true,
        "managed_worktree",
        None,
        true,
        false,
        "dirty managed worktree",
    )
    .await;
    assert_repair_ineligible(
        &pool,
        true,
        "managed_worktree",
        Some("b".repeat(40)),
        false,
        false,
        "diverged managed worktree",
    )
    .await;
    assert_repair_ineligible(
        &pool,
        false,
        "managed_worktree",
        None,
        false,
        false,
        "unpublished managed worktree",
    )
    .await;
    assert_repair_ineligible(
        &pool,
        true,
        "managed_worktree",
        None,
        false,
        true,
        "uncertain prior observation",
    )
    .await;
}

#[tokio::test]
async fn observation_finalization_rechecks_demand_binding_and_generation() {
    let Some(pool) = connect().await else { return };

    let demand_race = prepare_safe_recovery(&pool).await;
    let demand_before = observation_state(&pool, demand_race.binding_id).await;
    sqlx::query!(
        "UPDATE session_attachments \
         SET version = version + 1, updated_at = now() \
         WHERE id = $1",
        demand_race.seed.attachment_id
    )
    .execute(&pool)
    .await
    .expect("race attachment demand version");
    assert!(
        finalize_daemon_recovery_observation(
            &pool,
            &demand_race.probe,
            exact_observation(&demand_race),
        )
        .await
        .is_err(),
        "the attachment demand version must fence finalization"
    );
    assert_eq!(
        observation_state(&pool, demand_race.binding_id).await,
        demand_before
    );
    complete_attachment_mutation_claim(&pool, demand_race.recovery.claim, false)
        .await
        .expect("release demand-race recovery claim");

    let binding_race = prepare_safe_recovery(&pool).await;
    let binding_before = observation_state(&pool, binding_race.binding_id).await;
    sqlx::query!(
        "UPDATE context_materialization_bindings SET materialized_path = $2 WHERE id = $1",
        binding_race.binding_id,
        format!("{}-moved", binding_race.worktree_path)
    )
    .execute(&pool)
    .await
    .expect("race exact binding geometry");
    assert!(
        finalize_daemon_recovery_observation(
            &pool,
            &binding_race.probe,
            exact_observation(&binding_race),
        )
        .await
        .is_err(),
        "the exact binding id, kind, and path must fence finalization"
    );
    assert_eq!(
        observation_state(&pool, binding_race.binding_id).await,
        binding_before
    );
    complete_attachment_mutation_claim(&pool, binding_race.recovery.claim, false)
        .await
        .expect("release binding-race recovery claim");

    let generation_race = prepare_safe_recovery(&pool).await;
    let generation_before = observation_state(&pool, generation_race.binding_id).await;
    sqlx::query!(
        "UPDATE compute_endpoints \
         SET connection_generation = $2, connection_owner_id = $3, \
             last_heartbeat_at = now(), connection_lease_expires_at = now() + interval '10 minutes' \
         WHERE id = $1",
        generation_race.seed.personal_endpoint_id,
        PERSONAL_GENERATION + 1,
        Uuid::new_v4()
    )
    .execute(&pool)
    .await
    .expect("advance exact recovery endpoint generation");
    assert!(
        finalize_daemon_recovery_observation(
            &pool,
            &generation_race.probe,
            exact_observation(&generation_race),
        )
        .await
        .is_err(),
        "an obsolete endpoint generation must not finalize"
    );
    assert_eq!(
        observation_state(&pool, generation_race.binding_id).await,
        generation_before
    );
    complete_attachment_mutation_claim(&pool, generation_race.recovery.claim, false)
        .await
        .expect("release generation-race recovery claim");
}

#[tokio::test]
async fn repair_finalization_rechecks_the_published_head_and_prior_observation() {
    let Some(pool) = connect().await else { return };

    let published_head_race = prepare_safe_recovery(&pool).await;
    let published_before = observation_state(&pool, published_head_race.binding_id).await;
    let changed_head = "b".repeat(40);
    sqlx::query!(
        "UPDATE published_branch_heads SET commit_sha = $2 \
         WHERE lab_id = $1 AND repo_id = ( \
             SELECT repo_id FROM authoring_contexts WHERE id = $3)",
        published_head_race.seed.lab_id,
        &changed_head,
        published_head_race.seed.authoring_context_id
    )
    .execute(&pool)
    .await
    .expect("move published head after recovery preparation");
    assert!(
        finalize_daemon_recovery_repair(
            &pool,
            &published_head_race.recovery,
            exact_observation(&published_head_race),
        )
        .await
        .is_err(),
        "repair finalization must fence the published branch head"
    );
    assert_eq!(
        observation_state(&pool, published_head_race.binding_id).await,
        published_before
    );
    complete_attachment_mutation_claim(&pool, published_head_race.recovery.claim, false)
        .await
        .expect("release published-head-race recovery claim");

    let observation_race = prepare_safe_recovery(&pool).await;
    let observation_before = observation_state(&pool, observation_race.binding_id).await;
    sqlx::query!(
        "UPDATE context_materialization_observations \
         SET observation_confidence = 'uncertain', updated_at = clock_timestamp() \
         WHERE materialization_binding_id = $1",
        observation_race.binding_id,
    )
    .execute(&pool)
    .await
    .expect("race the prior exact observation");
    assert!(
        finalize_daemon_recovery_repair(
            &pool,
            &observation_race.recovery,
            exact_observation(&observation_race),
        )
        .await
        .is_err(),
        "repair finalization must fence the prior exact observation"
    );
    assert_eq!(
        observation_state(&pool, observation_race.binding_id).await,
        observation_before
    );
    complete_attachment_mutation_claim(&pool, observation_race.recovery.claim, false)
        .await
        .expect("release prior-observation-race recovery claim");
}
