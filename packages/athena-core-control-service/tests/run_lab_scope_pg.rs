//! Postgres-backed proof that a run's lab is a direct durable identity.
//!
//! The test is skipped when `ATHENA_TEST_DATABASE_URL` is unset.

#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;

use athena_core_control::RunStatus;
use athena_core_control_service::store::run_visibility::{
    resolve_browser_run_visibility, BrowserRunListScope, BrowserRunVisibilityRequest,
};
use athena_core_control_service::store::{
    lab_access::require_runs_access, PgCoreControlStore, RunListFilter, StoreError,
};
use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

fn authorization(
) -> &'static athena_core_control_service::store::authorization::AuthorizationService {
    static AUTHORIZATION: std::sync::OnceLock<
        athena_core_control_service::store::authorization::AuthorizationService,
    > = std::sync::OnceLock::new();
    AUTHORIZATION.get_or_init(Default::default)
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
            .expect("connect to ATHENA_TEST_DATABASE_URL"),
    )
}

#[tokio::test]
async fn run_lab_scope_is_direct_visible_and_experiment_fenced() {
    let Some(pool) = connect().await else {
        return;
    };
    let owner_id = Uuid::new_v4();
    let viewer_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    let lab_a = Uuid::new_v4();
    let lab_b = Uuid::new_v4();
    let experiment_a = Uuid::new_v4();
    let experiment_b = Uuid::new_v4();
    let run_id = Uuid::new_v4();

    for (user_id, label) in [(owner_id, "owner"), (viewer_id, "viewer")] {
        test_support::seed_user_with_personal_team(
            &pool,
            user_id,
            format!("run-lab-{label}-{user_id}@example.test"),
        )
        .await;
    }
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) VALUES ($1, 'Run Lab', $2)",
        team_id,
        format!("run-lab-{team_id}")
    )
    .execute(&pool)
    .await
    .expect("team");
    for (lab_id, name) in [(lab_a, "A"), (lab_b, "B")] {
        sqlx::query!(
            "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
             VALUES ($1, $2, $3, $4, $5, 'main')",
            lab_id,
            owner_id,
            team_id,
            format!("Run Lab {name}"),
            format!("run-lab-{name}-{lab_id}")
        )
        .execute(&pool)
        .await
        .expect("lab");
    }
    sqlx::query!(
        "INSERT INTO lab_members (id, lab_id, user_id, role) \
         VALUES ($1, $2, $3, 'viewer')",
        Uuid::new_v4(),
        lab_a,
        viewer_id
    )
    .execute(&pool)
    .await
    .expect("viewer membership");
    sqlx::query!(
        "INSERT INTO experiments (id, lab_id, name, status, plan, created_by) \
         VALUES ($1, $2, 'temporary grouping', 'active', '{}'::jsonb, $3)",
        experiment_a,
        lab_a,
        owner_id
    )
    .execute(&pool)
    .await
    .expect("experiment");
    sqlx::query!(
        "INSERT INTO experiments (id, lab_id, name, status, plan, created_by) \
         VALUES ($1, $2, 'other grouping', 'active', '{}'::jsonb, $3)",
        experiment_b,
        lab_a,
        owner_id
    )
    .execute(&pool)
    .await
    .expect("other experiment");

    let launch_source = serde_json::json!({
        "kind": "published_ref",
        "repo_id": "example.test/run-lab",
        "repo_url": "https://example.test/run-lab.git",
        "requested_ref": {
            "kind": "commit",
            "commit_sha": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        },
        "commit_sha": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    });
    let mismatch = sqlx::query!(
        "INSERT INTO runs \
             (id, lab_id, experiment_id, principal_user_id, launch_source, \
              run_number, workflow_key, status) \
         VALUES ($1, $2, $3, $4, $5, 1, 'workflow', 'preparing')",
        Uuid::new_v4(),
        lab_b,
        experiment_a,
        owner_id,
        &launch_source
    )
    .execute(&pool)
    .await
    .expect_err("cross-lab experiment/run identity must fail closed");
    assert_eq!(
        mismatch.as_database_error().and_then(|error| error.code()),
        Some(std::borrow::Cow::Borrowed("23503"))
    );

    sqlx::query!(
        "INSERT INTO runs \
             (id, lab_id, experiment_id, principal_user_id, launch_source, \
              run_number, workflow_key, status) \
         VALUES ($1, $2, $3, $4, $5, 1, 'workflow', 'preparing')",
        run_id,
        lab_a,
        experiment_a,
        owner_id,
        &launch_source
    )
    .execute(&pool)
    .await
    .expect("same-lab sessionless published-reference run");

    let duplicate_number = sqlx::query!(
        "INSERT INTO runs \
             (id, lab_id, experiment_id, principal_user_id, launch_source, \
              run_number, workflow_key, status) \
         VALUES ($1, $2, $3, $4, $5, 1, 'other-workflow', 'preparing')",
        Uuid::new_v4(),
        lab_a,
        experiment_b,
        owner_id,
        &launch_source
    )
    .execute(&pool)
    .await
    .expect_err("run numbers must be unique within a lab");
    assert_eq!(
        duplicate_number
            .as_database_error()
            .and_then(|error| error.code()),
        Some(std::borrow::Cow::Borrowed("23505"))
    );

    let durable_lab_id: Uuid = sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", run_id)
        .fetch_one(&pool)
        .await
        .expect("direct run lab");
    assert_eq!(durable_lab_id, lab_a);

    require_runs_access(
        &pool,
        authorization(),
        &[run_id],
        viewer_id,
        athena_core_control::LabAction::ViewRuns,
    )
    .await
    .expect("viewer can read an existing Run");
    let missing_run_id = Uuid::new_v4();
    assert!(matches!(
        require_runs_access(
            &pool,
            authorization(),
            &[run_id, missing_run_id],
            viewer_id,
            athena_core_control::LabAction::ViewRuns,
        )
        .await,
        Err(StoreError::NotFound {
            entity: "Run",
            id,
        }) if id == missing_run_id
    ));
    assert!(matches!(
        require_runs_access(
            &pool,
            authorization(),
            &[run_id],
            owner_id,
            athena_core_control::LabAction::ViewRuns,
        )
        .await,
        Err(StoreError::Forbidden(message))
            if message == "You do not have access to this lab"
    ));
    assert!(matches!(
        require_runs_access(
            &pool,
            authorization(),
            &[run_id],
            viewer_id,
            athena_core_control::LabAction::ManageRuns,
        )
        .await,
        Err(StoreError::Forbidden(message))
            if message == "Permission lab.runs.manage is required"
    ));

    resolve_browser_run_visibility(
        &pool,
        authorization(),
        BrowserRunVisibilityRequest {
            lab_id: lab_a,
            viewer_user_id: viewer_id,
            scope: BrowserRunListScope::All,
            session_id: None,
        },
    )
    .await
    .expect("lab member can list lab runs");
    let listed = PgCoreControlStore::new(pool.clone())
        .list_run_summaries(RunListFilter {
            principal_user_id: None,
            lab_id: lab_a,
            experiment_id: None,
            launch_session_id: None,
            statuses: vec![RunStatus::Preparing],
            limit: 10,
            offset: 0,
        })
        .await
        .expect("direct lab run list");
    assert_eq!(
        listed.runs.iter().map(|r| r.run_id).collect::<Vec<_>>(),
        vec![run_id]
    );
    assert_eq!(listed.total, 1);

    let other_lab = PgCoreControlStore::new(pool.clone())
        .list_run_summaries(RunListFilter {
            principal_user_id: None,
            lab_id: lab_b,
            experiment_id: None,
            launch_session_id: None,
            statuses: Vec::new(),
            limit: 10,
            offset: 0,
        })
        .await
        .expect("other lab run list");
    assert!(other_lab.runs.is_empty());

    // A newer run from another principal must not consume the filtered page.
    sqlx::query!(
        "INSERT INTO runs (id, lab_id, experiment_id, principal_user_id, launch_source, run_number, workflow_key, status) VALUES ($1, $2, $3, $4, $5, 2, 'workflow', 'preparing')",
        Uuid::new_v4(), lab_a, experiment_a, viewer_id, &launch_source
    ).execute(&pool).await.unwrap();
    let store = PgCoreControlStore::new(pool.clone());
    let filter = RunListFilter {
        principal_user_id: Some(owner_id),
        lab_id: lab_a,
        experiment_id: None,
        launch_session_id: None,
        statuses: vec![RunStatus::Preparing],
        limit: 1,
        offset: 0,
    };
    let page = store.list_run_summaries(filter.clone()).await.unwrap();
    assert_eq!(
        page.runs.iter().map(|r| r.run_id).collect::<Vec<_>>(),
        vec![run_id]
    );
    assert_eq!(page.total, 1);
    let second = store
        .list_run_summaries(RunListFilter {
            offset: 1,
            ..filter.clone()
        })
        .await
        .unwrap();
    assert!(second.runs.is_empty());
    assert_eq!(second.total, 1);
    let other = store
        .list_run_summaries(RunListFilter {
            lab_id: lab_b,
            ..filter
        })
        .await
        .unwrap();
    assert_eq!(other.total, 0);
    // Display names are read projections, never copied into the durable run.
    sqlx::query!(
        "UPDATE users SET display_name = 'JJ' WHERE id = $1",
        owner_id
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!("UPDATE runs SET status = 'preparing' WHERE id = $1", run_id)
        .execute(&pool)
        .await
        .unwrap();
    let projection = store.get_run_browser_inspection(run_id).await.unwrap();
    assert_eq!(
        projection
            .overview
            .summary
            .principal_display_name
            .as_deref(),
        Some("JJ")
    );

    let delete_experiment = sqlx::query!("DELETE FROM experiments WHERE id = $1", experiment_a)
        .execute(&pool)
        .await
        .expect_err("experiment grouping cannot delete a lab-owned run");
    assert_eq!(
        delete_experiment
            .as_database_error()
            .and_then(|error| error.code()),
        Some(std::borrow::Cow::Borrowed("23503"))
    );
    let run_still_exists: bool = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM runs WHERE id = $1) AS \"value!\"",
        run_id
    )
    .fetch_one(&pool)
    .await
    .expect("preserved run");
    assert!(run_still_exists);
}
