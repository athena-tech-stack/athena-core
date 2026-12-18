//! PostgreSQL-backed proof that external code selectors resolve only through
//! explicit immutable publication coordinates.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use std::collections::BTreeMap;

use athena_control_api::code_resolution::resolve_cross_repo_selectors;
use athena_core_control::{
    cross_repo::ExplicitCodeSelector,
    discovery_model::{BlockRegistry, NativeDiscoverySnapshot, REGISTRY_REVISION_V2},
};
use athena_core_control_service::store::PgCoreControlStore;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use uuid::Uuid;

async fn seed_lab(pool: &PgPool) -> Uuid {
    let user_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let unique = Uuid::new_v4().simple().to_string();
    test_support::seed_user_with_personal_team(
        pool,
        user_id,
        format!("code-resolution-{unique}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) VALUES ($1, $2, $3)",
        team_id,
        "Code Resolution Test",
        format!("code-resolution-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed team");
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) \
         VALUES ($1, $2, $3, 'admin')",
        Uuid::new_v4(),
        team_id,
        user_id
    )
    .execute(pool)
    .await
    .expect("seed team member");
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, $4, $5, 'main')",
        lab_id,
        user_id,
        team_id,
        "Code Resolution Lab",
        format!("code-resolution-lab-{unique}")
    )
    .execute(pool)
    .await
    .expect("seed lab");
    lab_id
}

async fn seed_snapshot(
    pool: &PgPool,
    lab_id: Uuid,
    repo_url: &str,
    commit_sha: &str,
    marker: &str,
) {
    let discovery_payload = NativeDiscoverySnapshot::try_new(
        BlockRegistry::try_new(REGISTRY_REVISION_V2, Vec::new(), Vec::new())
            .expect("empty registry"),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        BTreeMap::from([("test".to_string(), marker.to_string())]),
    )
    .expect("valid discovery snapshot")
    .to_storage_json()
    .expect("storage projection");
    sqlx::query!(
        "INSERT INTO published_snapshots \
             (id, lab_id, repo_id, commit_sha, manifest, discovery_payload, scan_errors) \
         VALUES ($1, $2, $3, $4, '{}'::jsonb, $5, '[]'::jsonb)",
        Uuid::new_v4(),
        lab_id,
        athena_core_control::normalize_repo_identity(repo_url),
        commit_sha,
        discovery_payload
    )
    .execute(pool)
    .await
    .expect("seed published snapshot");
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
            .expect("connect test database"),
    )
}

#[tokio::test]
async fn explicit_branch_and_commit_resolve_without_any_session_fallback() {
    let Some(pool) = connect().await else { return };
    let lab_id = seed_lab(&pool).await;
    let store = PgCoreControlStore::new(pool.clone());
    let repo_url = "https://github.com/athena/target.git";
    let commit_a = "a".repeat(40);
    let commit_b = "b".repeat(40);
    seed_snapshot(&pool, lab_id, repo_url, &commit_a, "commit").await;
    seed_snapshot(&pool, lab_id, repo_url, &commit_b, "branch").await;
    sqlx::query!(
        "INSERT INTO published_branch_heads \
             (id, lab_id, repo_id, branch_name, commit_sha) \
         VALUES ($1, $2, $3, 'main', $4)",
        Uuid::new_v4(),
        lab_id,
        athena_core_control::normalize_repo_identity(repo_url),
        &commit_b
    )
    .execute(&pool)
    .await
    .expect("seed branch head");

    let selectors = BTreeMap::from([
        (
            "branch".to_string(),
            (
                ExplicitCodeSelector::Branch {
                    repo_url: repo_url.to_string(),
                    branch_name: "main".to_string(),
                },
                "branch-node".to_string(),
            ),
        ),
        (
            "commit".to_string(),
            (
                ExplicitCodeSelector::Commit {
                    repo_url: repo_url.to_string(),
                    commit_sha: commit_a.clone(),
                },
                "commit-node".to_string(),
            ),
        ),
    ]);
    let resolved = resolve_cross_repo_selectors(&store, lab_id, &selectors)
        .await
        .expect("resolution query")
        .expect("explicit selectors resolve");

    assert_eq!(resolved["branch"].code_ref.commit_sha, commit_b);
    assert_eq!(
        resolved["branch"].discovery_snapshot.sdk_versions["test"],
        "branch"
    );
    assert_eq!(resolved["commit"].code_ref.commit_sha, commit_a);
    assert_eq!(
        resolved["commit"].discovery_snapshot.sdk_versions["test"],
        "commit"
    );
}

#[tokio::test]
async fn selector_cannot_resolve_a_snapshot_from_another_lab() {
    let Some(pool) = connect().await else { return };
    let source_lab_id = seed_lab(&pool).await;
    let requesting_lab_id = seed_lab(&pool).await;
    let store = PgCoreControlStore::new(pool.clone());
    let repo_url = "https://github.com/athena/private-target.git";
    let commit_sha = "c".repeat(40);
    seed_snapshot(&pool, source_lab_id, repo_url, &commit_sha, "foreign").await;

    let selectors = BTreeMap::from([(
        "commit".to_string(),
        (
            ExplicitCodeSelector::Commit {
                repo_url: repo_url.to_string(),
                commit_sha,
            },
            "commit-node".to_string(),
        ),
    )]);
    let error = resolve_cross_repo_selectors(&store, requesting_lab_id, &selectors)
        .await
        .expect("resolution query")
        .expect_err("foreign-lab snapshot must not resolve");
    assert!(error.contains("unpublished code"));
}
