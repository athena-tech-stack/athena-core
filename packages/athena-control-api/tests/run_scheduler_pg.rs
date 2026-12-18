//! Process-isolated proofs of the canonical due-run scheduler. Each scenario
//! owns a fresh database. Child processes run the actual coordinator or pause
//! at specific durable claim/transaction boundaries; no in-memory registry is
//! shared. Skips only when ATHENA_TEST_DATABASE_URL is absent.

#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
mod test_support;

use athena_control_api::{
    config::RunEngineConfig, data_plane::DataPlaneState, edition::core_edition,
    run_engine::spawn_run_coordinator,
};
use athena_core_control::{
    workflow_model::executable_test_support as xt, Failure, FailureKind, PublishedRefSelector,
    RunLaunchSource, RunStatus,
};
use athena_core_control_service::store::{
    storage_usage::StorageAdmissionPolicy, PgCoreControlStore, PreparedRunAdmission,
    PreparedRunCreate, RunSchedulerClaim, StoreError,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use sqlx::{postgres::PgPoolOptions, Executor, PgPool};
use std::{collections::BTreeMap, io::Write, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, Command},
};
use uuid::Uuid;

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");
const TTL: Duration = Duration::from_millis(450);

struct Database {
    url: String,
    name: String,
    admin: PgPool,
    store: PgCoreControlStore,
    user_id: Uuid,
    lab_id: Uuid,
}

impl Database {
    async fn fresh() -> Option<Self> {
        let url = std::env::var("ATHENA_TEST_DATABASE_URL").ok()?;
        let (prefix, _) = url.rsplit_once('/').expect("test database URL");
        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect(&format!("{prefix}/postgres"))
            .await
            .unwrap();
        let name = format!("run_scheduler_{}", Uuid::new_v4().simple());
        admin
            // sqlx-static-boundary: run-scheduler-scratch-database
            .execute(format!("CREATE DATABASE {name}").as_str())
            .await
            .unwrap();
        let url = format!("{prefix}/{name}");
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .connect(&url)
            .await
            .unwrap();
        MIGRATOR.run(&pool).await.unwrap();
        let user_id = Uuid::new_v4();
        let lab_id = Uuid::new_v4();
        test_support::seed_user_with_personal_team(
            &pool,
            user_id,
            format!("{user_id}@test.example"),
        )
        .await;
        let team_id =
            sqlx::query_scalar!("SELECT personal_team_id FROM users WHERE id = $1", user_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        sqlx::query!(
            "INSERT INTO team_storage_usage (id, team_id, managed_blob_bytes) VALUES ($1, $2, 0)",
            Uuid::new_v4(),
            team_id
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query!("INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) VALUES ($1, $2, $3, 'Scheduler test', $4, 'main')", lab_id, user_id, team_id, lab_id.to_string())
            .execute(&pool).await.unwrap();
        sqlx::query!(
            "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
            Uuid::new_v4(),
            lab_id,
            user_id
        )
        .execute(&pool)
        .await
        .unwrap();
        Some(Self {
            url,
            name,
            admin,
            store: PgCoreControlStore::new(pool),
            user_id,
            lab_id,
        })
    }

    async fn run(&self) -> Uuid {
        let plan = xt::workflow(BTreeMap::new());
        let code = plan.root_code_ref.clone();
        let created = self
            .store
            .create_prepared_run(
                &Uuid::new_v4().to_string(),
                PreparedRunCreate {
                    lab_id: self.lab_id,
                    experiment_id: None,
                    principal_user_id: self.user_id,
                    principal_credential_id: None,
                    authority: athena_core_control::AgentAuthority::Owner,
                    launch_source: RunLaunchSource::PublishedRef {
                        repo_id: code.repo_url.clone(),
                        repo_url: code.repo_url,
                        requested_ref: PublishedRefSelector::Commit {
                            commit_sha: code.commit_sha.clone(),
                        },
                        commit_sha: code.commit_sha,
                    },
                    root_selection_fence: None,
                    name: None,
                    workflow_key: "workflows/test.py:empty".into(),
                    launch_session_id: None,
                    launch_transcript_id: None,
                    wake_transcript_seed: None,
                    admission: PreparedRunAdmission {
                        max_concurrent_runs_for_team: i64::MAX,
                        storage_policy: StorageAdmissionPolicy::hard_cap(i64::MAX).unwrap(),
                    },
                    compiled_plan: plan,
                    gates: vec![],
                    initial_attempts: vec![],
                    launch_command: None,
                },
            )
            .await
            .unwrap();
        self.store
            .transition_run_status(
                &Uuid::new_v4().to_string(),
                created.run_id,
                RunStatus::Created,
                RunStatus::Running,
                None,
            )
            .await
            .unwrap();
        while self
            .store
            .evaluate_next_policy_batch(512)
            .await
            .unwrap()
            .is_some()
        {}
        created.run_id
    }

    async fn claim(&self, owner: Uuid) -> RunSchedulerClaim {
        let claims = self.store.claim_due_runs(owner, 1, TTL).await.unwrap();
        assert_eq!(claims.len(), 1);
        claims[0]
    }

    async fn reclaim(&self) -> RunSchedulerClaim {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                if let Some(claim) = self
                    .store
                    .claim_due_runs(Uuid::new_v4(), 1, TTL)
                    .await
                    .unwrap()
                    .first()
                {
                    return *claim;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("bounded lease takeover")
    }

    async fn close(self) {
        self.store.pool().close().await;
        self.admin
            // sqlx-static-boundary: run-scheduler-scratch-database
            .execute(format!("DROP DATABASE {} WITH (FORCE)", self.name).as_str())
            .await
            .unwrap();
        self.admin.close().await;
    }
}

fn config() -> RunEngineConfig {
    RunEngineConfig {
        max_concurrent_ticks: 2,
        poll_interval: Duration::from_millis(20),
        lease_ttl: TTL,
        idle_recheck: Duration::from_secs(60),
        expansion_safety: Default::default(),
    }
}

struct Process {
    child: Child,
    output: BufReader<tokio::process::ChildStdout>,
    owner: Uuid,
}

impl Process {
    async fn start(db: &Database, mode: &str) -> Self {
        let owner = Uuid::new_v4();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "scheduler_process", "--nocapture"])
            .env("ATHENA_SCHEDULER_CHILD_URL", &db.url)
            .env("ATHENA_SCHEDULER_CHILD_MODE", mode)
            .env("ATHENA_SCHEDULER_CHILD_OWNER", owner.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        let mut process = Self {
            child,
            output,
            owner,
        };
        process.expect("SCHEDULER_READY").await;
        process
    }

    async fn expect(&mut self, expected: &str) {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let mut line = String::new();
                assert!(
                    self.output.read_line(&mut line).await.unwrap() > 0,
                    "child exited before {expected}"
                );
                if line.contains(expected) {
                    break;
                }
            }
        })
        .await
        .expect("child protocol deadline");
    }

    async fn signal(&mut self) {
        self.child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(b"continue\n")
            .await
            .unwrap();
    }

    async fn stop(mut self) {
        self.signal().await;
        let status = tokio::time::timeout(Duration::from_secs(10), self.child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(status.success());
    }

    async fn crash(mut self) {
        self.child.kill().await.unwrap();
        self.child.wait().await.unwrap();
    }
}

fn ready() {
    println!("SCHEDULER_READY");
    std::io::stdout().flush().unwrap();
}

fn stdin_signal() -> tokio::task::JoinHandle<()> {
    tokio::task::spawn_blocking(|| {
        let mut line = String::new();
        std::io::stdin().read_line(&mut line).unwrap();
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduler_process() {
    // The parent scenarios launch this exact entry point with a disposable
    // database and a protocol mode. The ordinary harness has no child role.
    let Ok(url) = std::env::var("ATHENA_SCHEDULER_CHILD_URL") else {
        return;
    };
    let mode = std::env::var("ATHENA_SCHEDULER_CHILD_MODE").unwrap();
    let owner = Uuid::parse_str(&std::env::var("ATHENA_SCHEDULER_CHILD_OWNER").unwrap()).unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .unwrap();
    let store = PgCoreControlStore::new(pool);
    if mode == "coordinator" {
        let mut runtime = RuntimePlaneState::default();
        runtime.process_id = owner;
        let task = spawn_run_coordinator(
            DataPlaneState::default(),
            store.clone(),
            runtime.clone(),
            core_edition().limits,
            config(),
        );
        ready();
        stdin_signal().await.unwrap();
        runtime.shutdown.cancel();
        task.await.unwrap();
        store.pool().close().await;
        return;
    }
    let claims = store
        .claim_due_runs(
            owner,
            if mode == "competing" { 2 } else { 1 },
            if mode == "competing" {
                Duration::from_secs(5)
            } else {
                TTL
            },
        )
        .await
        .unwrap();
    if mode == "competing" {
        assert_eq!(claims.len(), 2);
        ready();
        stdin_signal().await.unwrap();
        for claim in claims {
            store.release_run_schedule(claim).await.unwrap();
        }
        return;
    }
    let claim = claims[0];
    let owned = store.for_run_scheduler(claim);
    let mut signal = stdin_signal();
    match mode.as_str() {
        "renew" => {
            ready();
            loop {
                tokio::select! {
                    _ = &mut signal => break,
                    _ = tokio::time::sleep(Duration::from_millis(60)) => {
                        store.renew_run_schedule(claim, TTL).await.unwrap();
                    }
                }
            }
            store.release_run_schedule(claim).await.unwrap();
        }
        "stale" => {
            ready();
            signal.await.unwrap();
            let error = owned
                .fail_active_run(
                    "stale-owner",
                    claim.run_id,
                    Failure::known(FailureKind::Internal, "run_failed", "must not commit"),
                )
                .await
                .unwrap_err();
            assert!(matches!(error, StoreError::RunSchedulerLeaseLost));
        }
        "mutation_open" => {
            let mut tx = owned.begin_run_mutation(claim.run_id).await.unwrap();
            sqlx::query!(
                "UPDATE runs SET name = 'uncommitted owner write' WHERE id = $1",
                claim.run_id
            )
            .execute(&mut *tx)
            .await
            .unwrap();
            ready();
            signal.await.unwrap();
            // A suspended process may outlive PostgreSQL's idle transaction
            // deadline. Its old transaction must no longer be committable.
            let error = StoreError::Database(tx.commit().await.unwrap_err());
            assert!(
                athena_core_control_service::store::is_transient_infrastructure_error(&error),
                "suspension must not poison the Run: {error}"
            );
        }
        "committed" => {
            owned
                .complete_terminal_run("one-terminal-transition", claim.run_id, true, None)
                .await
                .unwrap();
            ready();
            signal.await.unwrap();
        }
        "claimed" => {
            ready();
            signal.await.unwrap();
        }
        _ => panic!("unknown process mode"),
    }
    store.pool().close().await;
}

#[tokio::test]
async fn renewal_crash_and_expiry_transfer_one_claim_between_processes() {
    let Some(db) = Database::fresh().await else {
        return;
    };
    let run = db.run().await;
    let process = Process::start(&db, "renew").await;
    tokio::time::sleep(TTL * 2).await;
    assert!(db
        .store
        .claim_due_runs(Uuid::new_v4(), 1, TTL)
        .await
        .unwrap()
        .is_empty());
    let first_owner = process.owner;
    process.crash().await;
    let claim = db.reclaim().await;
    assert_eq!(claim.run_id, run);
    assert_eq!(claim.generation, 2);
    assert_ne!(claim.owner_process_id, first_owner);
    db.close().await;
}

#[tokio::test]
async fn expired_process_cannot_mutate_after_another_process_takes_over() {
    let Some(db) = Database::fresh().await else {
        return;
    };
    let run = db.run().await;
    let process = Process::start(&db, "stale").await;
    let old = RunSchedulerClaim {
        run_id: run,
        owner_process_id: process.owner,
        generation: 1,
    };
    let claim = db.reclaim().await;
    process.stop().await;
    assert!(matches!(
        db.store.renew_run_schedule(old, TTL).await,
        Err(StoreError::RunSchedulerLeaseLost)
    ));
    assert!(matches!(
        db.store.finish_run_schedule(old, 0, None).await,
        Err(StoreError::RunSchedulerLeaseLost)
    ));
    db.store
        .for_run_scheduler(claim)
        .complete_terminal_run("new-owner", run, true, None)
        .await
        .unwrap();
    assert_eq!(
        db.store.get_run_status(run).await.unwrap(),
        RunStatus::Succeeded
    );
    db.close().await;
}

#[tokio::test]
async fn suspended_transaction_is_bounded_and_cannot_commit_after_takeover() {
    let Some(db) = Database::fresh().await else {
        return;
    };
    let run = db.run().await;
    let process = Process::start(&db, "mutation_open").await;
    // Keep the process alive and paused. PostgreSQL's transaction deadline,
    // rather than process death, must release its fencing lock.
    let claim = db.reclaim().await;
    assert_eq!(claim.generation, 2);
    process.stop().await;
    let name = sqlx::query_scalar!("SELECT name FROM runs WHERE id = $1", run)
        .fetch_one(db.store.pool())
        .await
        .unwrap();
    assert_eq!(name, None);
    db.close().await;
}

#[tokio::test]
async fn process_crashes_before_during_and_after_commit_recover_without_duplicate_transitions() {
    for mode in ["claimed", "mutation_open", "committed"] {
        let Some(db) = Database::fresh().await else {
            return;
        };
        let run = db.run().await;
        let process = Process::start(&db, mode).await;
        process.crash().await;
        let coordinator = Process::start(&db, "coordinator").await;
        wait_until_parked(&db, 1).await;
        coordinator.stop().await;
        assert_eq!(
            db.store.get_run_status(run).await.unwrap(),
            RunStatus::Succeeded
        );
        let terminals = sqlx::query_scalar!(
            "SELECT count(*) AS \"count!\" FROM events WHERE run_id = $1 AND event_type = 'run_status' AND payload ->> 'status' = 'succeeded'", run,
        ).fetch_one(db.store.pool()).await.unwrap();
        assert_eq!(
            terminals, 1,
            "{mode}: exactly one committed terminal transition"
        );
        db.close().await;
    }
}

async fn wait_until_parked(db: &Database, count: i64) {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let parked = sqlx::query_scalar!(
                "SELECT count(*) AS \"count!\" FROM run_schedules schedule JOIN runs ON runs.id = schedule.run_id WHERE schedule.owner_process_id IS NULL AND schedule.next_tick_at IS NULL AND runs.status = 'succeeded'",
            ).fetch_one(db.store.pool()).await.unwrap();
            if parked == count { break; }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }).await.expect("all durable work completed and acknowledged");
}

#[tokio::test]
async fn wake_commit_wins_over_finish_and_rollback_does_not_schedule_work() {
    let Some(db) = Database::fresh().await else {
        return;
    };
    let run = db.run().await;
    let claim = db.claim(Uuid::new_v4()).await;
    let observed = db
        .store
        .renew_run_schedule(claim, Duration::from_secs(10))
        .await
        .unwrap();
    let mut mutation = db.store.pool().begin().await.unwrap();
    sqlx::query!(
        "UPDATE runs SET held_nodes = '[\"new-hold\"]' WHERE id = $1",
        run
    )
    .execute(&mut *mutation)
    .await
    .unwrap();
    let finish = tokio::spawn({
        let store = db.store.clone();
        async move { store.finish_run_schedule(claim, observed, None).await }
    });
    tokio::task::yield_now().await;
    assert!(
        !finish.is_finished(),
        "finish must serialize with the uncommitted wake"
    );
    mutation.commit().await.unwrap();
    finish.await.unwrap().unwrap();
    let next = db.claim(Uuid::new_v4()).await;
    assert_eq!(next.generation, claim.generation + 1);
    let observed = db.store.renew_run_schedule(next, TTL).await.unwrap();
    db.store
        .finish_run_schedule(next, observed, None)
        .await
        .unwrap();
    let mut mutation = db.store.pool().begin().await.unwrap();
    sqlx::query!("UPDATE runs SET held_nodes = '[]' WHERE id = $1", run)
        .execute(&mut *mutation)
        .await
        .unwrap();
    mutation.rollback().await.unwrap();
    assert!(db
        .store
        .claim_due_runs(Uuid::new_v4(), 1, TTL)
        .await
        .unwrap()
        .is_empty());
    // A committed mutation on a connection with no local scheduler still wakes.
    sqlx::query!("UPDATE runs SET held_nodes = '[]' WHERE id = $1", run)
        .execute(db.store.pool())
        .await
        .unwrap();
    assert_eq!(db.claim(Uuid::new_v4()).await.run_id, run);
    db.close().await;
}

#[tokio::test]
async fn replicas_share_work_and_parked_runs_are_not_repolled() {
    const RUNS: i64 = 48;
    let mut total_claims = Vec::new();
    for replicas in [1, 3, 10] {
        let Some(db) = Database::fresh().await else {
            return;
        };
        let mut processes = Vec::new();
        for _ in 0..replicas {
            processes.push(Process::start(&db, "coordinator").await);
        }
        for _ in 0..RUNS {
            db.run().await;
        }
        wait_until_parked(&db, RUNS).await;
        let before =
            sqlx::query_scalar!("SELECT sum(generation)::bigint AS \"count!\" FROM run_schedules")
                .fetch_one(db.store.pool())
                .await
                .unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;
        let after =
            sqlx::query_scalar!("SELECT sum(generation)::bigint AS \"count!\" FROM run_schedules")
                .fetch_one(db.store.pool())
                .await
                .unwrap();
        assert_eq!(before, after, "parked runs perform no scheduling work");
        assert!(
            before <= RUNS * 3,
            "replicas must not multiply per-run claims: {before}"
        );
        println!("RUN_SCHEDULER_SCALE replicas={replicas} runs={RUNS} total_claims={before} parked_claims={}", after - before);
        total_claims.push(before);
        for process in processes {
            process.stop().await;
        }
        db.close().await;
    }
    assert!(total_claims.iter().max().unwrap() <= &(RUNS * 3));
}

#[tokio::test]
async fn independent_processes_claim_disjoint_bounded_batches() {
    let Some(db) = Database::fresh().await else {
        return;
    };
    for _ in 0..8 {
        db.run().await;
    }
    let mut processes = Vec::new();
    for _ in 0..3 {
        processes.push(Process::start(&db, "competing").await);
    }
    let counts = sqlx::query!(
        "SELECT owner_process_id, count(*) AS \"count!\" FROM run_schedules WHERE owner_process_id IS NOT NULL GROUP BY owner_process_id",
    ).fetch_all(db.store.pool()).await.unwrap();
    assert_eq!(counts.len(), 3);
    assert!(counts.iter().all(|row| row.count == 2));
    assert_eq!(
        db.store
            .claim_due_runs(Uuid::new_v4(), 1, TTL)
            .await
            .unwrap()
            .len(),
        1
    );
    for process in processes {
        process.stop().await;
    }
    db.close().await;
}

#[tokio::test]
async fn renewal_cannot_resurrect_a_lease_that_expired_while_waiting_for_a_lock() {
    let Some(db) = Database::fresh().await else {
        return;
    };
    let run = db.run().await;
    let claim = db.claim(Uuid::new_v4()).await;
    let tx = db
        .store
        .for_run_scheduler(claim)
        .begin_run_mutation(run)
        .await
        .unwrap();
    let renewal = tokio::spawn({
        let store = db.store.clone();
        async move { store.renew_run_schedule(claim, TTL).await }
    });
    tokio::time::sleep(TTL * 2).await;
    tx.commit().await.unwrap();
    assert!(matches!(
        renewal.await.unwrap(),
        Err(StoreError::RunSchedulerLeaseLost)
    ));
    assert_eq!(db.reclaim().await.generation, claim.generation + 1);
    db.close().await;
}

#[tokio::test]
async fn scheduler_mutations_take_outer_scope_and_policy_locks_before_the_run() {
    let Some(db) = Database::fresh().await else {
        return;
    };
    let run = db.run().await;
    let claim = db
        .store
        .claim_due_runs(Uuid::new_v4(), 1, Duration::from_secs(20))
        .await
        .unwrap()[0];
    for lab_fence in [true, false] {
        let mut blocker = db.store.pool().begin().await.unwrap();
        if lab_fence {
            sqlx::query!("SELECT id FROM labs WHERE id = $1 FOR UPDATE", db.lab_id)
                .fetch_one(&mut *blocker)
                .await
                .unwrap();
        } else {
            sqlx::query!(
                "SELECT run_id FROM run_policy_state WHERE run_id = $1 FOR UPDATE",
                run
            )
            .fetch_one(&mut *blocker)
            .await
            .unwrap();
        }
        let mutation = tokio::spawn({
            let store = db.store.for_run_scheduler(claim);
            async move {
                store
                    .begin_run_mutation(run)
                    .await
                    .unwrap()
                    .commit()
                    .await
                    .unwrap();
            }
        });
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let waiting = sqlx::query_scalar!(
                    r#"SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                       WHERE datname = current_database() AND wait_event_type = 'Lock') AS "waiting!""#,
                ).fetch_one(db.store.pool()).await.unwrap();
                if waiting { break; }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("scheduler reached the held outer fence");
        // Deletion and policy evaluation may take the Run after their outer
        // fence without deadlocking against a scheduler that already owns it.
        sqlx::query!("SELECT id FROM runs WHERE id = $1 FOR UPDATE NOWAIT", run)
            .fetch_one(&mut *blocker)
            .await
            .expect("scheduler must not lock Run first");
        blocker.commit().await.unwrap();
        mutation.await.unwrap();
    }
    db.close().await;
}

#[tokio::test]
async fn claim_for_one_run_cannot_mutate_another_and_backoff_survives_owner_changes() {
    let Some(db) = Database::fresh().await else {
        return;
    };
    let first = db.run().await;
    let second = db.run().await;
    let first_claim = db.claim(Uuid::new_v4()).await;
    assert_eq!(first_claim.run_id, first);
    let error = db
        .store
        .for_run_scheduler(first_claim)
        .complete_terminal_run("wrong-run", second, true, None)
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::RunSchedulerLeaseLost));
    let second_claim = db.claim(Uuid::new_v4()).await;
    let observed = db
        .store
        .renew_run_schedule(second_claim, TTL)
        .await
        .unwrap();
    db.store
        .finish_run_schedule(second_claim, observed, None)
        .await
        .unwrap();
    let mut claim = first_claim;
    for count in 1..=3 {
        let observed = db.store.renew_run_schedule(claim, TTL).await.unwrap();
        db.store
            .defer_run_schedule(
                claim,
                observed,
                Duration::from_secs(1),
                Duration::from_secs(8),
            )
            .await
            .unwrap();
        let row = sqlx::query!("SELECT consecutive_errors, EXTRACT(EPOCH FROM next_tick_at - statement_timestamp())::double precision AS delay FROM run_schedules WHERE run_id = $1", first)
            .fetch_one(db.store.pool()).await.unwrap();
        assert_eq!(row.consecutive_errors, count);
        assert!(row.delay.unwrap() > f64::from(1 << (count - 1)) * 0.4);
        sqlx::query!(
            "UPDATE run_schedules SET next_tick_at = clock_timestamp() WHERE run_id = $1",
            first
        )
        .execute(db.store.pool())
        .await
        .unwrap();
        claim = db.claim(Uuid::new_v4()).await;
    }
    let observed = db.store.renew_run_schedule(claim, TTL).await.unwrap();
    db.store
        .finish_run_schedule(claim, observed, None)
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar!(
            "SELECT consecutive_errors FROM run_schedules WHERE run_id = $1",
            first
        )
        .fetch_one(db.store.pool())
        .await
        .unwrap(),
        0
    );
    db.close().await;
}
