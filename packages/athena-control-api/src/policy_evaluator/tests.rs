use super::*;
use crate::run_engine::test_support::{fixture, Fixture};
use athena_core_control::{GatePredicate, RunStatus};
use athena_core_control_service::store::{EventAppend, GateCreate};
use sqlx::postgres::{PgListener, PgPoolOptions};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use uuid::Uuid;

struct WorkerPoolProbe {
    pool: sqlx::PgPool,
    acquisitions: Arc<AtomicUsize>,
    pause_at: Arc<AtomicUsize>,
    paused: Arc<tokio::sync::Notify>,
    resume: Arc<tokio::sync::Notify>,
}

impl WorkerPoolProbe {
    async fn new(fixture: &Fixture) -> Self {
        let acquisitions = Arc::new(AtomicUsize::new(0));
        let pause_at = Arc::new(AtomicUsize::new(usize::MAX));
        let paused = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let pool = PgPoolOptions::new()
            .max_connections(16)
            .min_connections(16)
            .before_acquire({
                let acquisitions = acquisitions.clone();
                let pause_at = pause_at.clone();
                let paused = paused.clone();
                let resume = resume.clone();
                move |_, _| {
                    let should_pause = acquisitions.fetch_add(1, Ordering::SeqCst) + 1
                        == pause_at.load(Ordering::SeqCst);
                    let paused = paused.clone();
                    let resume = resume.clone();
                    Box::pin(async move {
                        if should_pause {
                            paused.notify_one();
                            resume.notified().await;
                        }
                        Ok(true)
                    })
                }
            })
            .connect_with((*fixture.store.pool().connect_options()).clone())
            .await
            .unwrap();
        Self {
            pool,
            acquisitions,
            pause_at,
            paused,
            resume,
        }
    }

    fn count(&self) -> usize {
        self.acquisitions.load(Ordering::SeqCst)
    }

    async fn assert_count(&self, expected: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.count() < expected {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("workers must reach the expected number of database acquisitions");
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            self.count(),
            expected,
            "a hint must not wake every idle worker"
        );
    }
}

async fn policy_pending(fixture: &Fixture) -> bool {
    sqlx::query_scalar!(
        "SELECT policy.applied_sequence < head.available_sequence AS \"pending!\" \
         FROM run_policy_state policy JOIN run_event_heads head USING (run_id) WHERE run_id = $1",
        fixture.run_id,
    )
    .fetch_one(fixture.store.pool())
    .await
    .unwrap()
}

async fn append_log(fixture: &Fixture) {
    fixture
        .store
        .append_event(
            &Uuid::new_v4().to_string(),
            EventAppend {
                run_id: fixture.run_id,
                execution_attempt_id: None,
                event_type: "log".into(),
                event_name: None,
                node_id: None,
                payload: serde_json::json!({"level":"info", "message":"wake", "source":"test"}),
            },
        )
        .await
        .unwrap();
}

async fn stop(runtime: RuntimePlaneState, workers: Vec<JoinHandle<()>>) {
    runtime.shutdown.cancel();
    for worker in workers {
        tokio::time::timeout(Duration::from_secs(3), worker)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn placement_wakes_its_pool_only_after_policy_catches_up() {
    let Some(fixture) = fixture(false).await else {
        return;
    };
    fixture.settle_policy().await;
    let attempt = fixture.attempt("producer").await;
    let mut listener = PgListener::connect_with(fixture.store.pool())
        .await
        .unwrap();
    listener.listen("athena_pool_work").await.unwrap();
    fixture
        .store
        .mark_attempt_pending_placement(
            &format!("queue-{}", attempt.execution_attempt_id),
            attempt.execution_attempt_id,
            fixture.pool_id,
            athena_core_control_service::store::AttemptPlacementUpdate {
                input_uploads: Default::default(),
                input_sources: Default::default(),
                effective_cache_key: None,
                node_config: Some(serde_json::json!({})),
                node_inputs: Some(serde_json::json!({})),
                node_environment: Some(serde_json::json!({"executable": ["python"]})),
                placement_backends: vec![
                    athena_core_control::discovery_model::ExecutionBackend::Process,
                ],
                queue_timeout_seconds: Some(300),
                priority: Some(5),
                error_message: None,
            },
        )
        .await
        .unwrap();
    append_log(&fixture).await;
    fixture.store.evaluate_next_policy_batch(1).await.unwrap();
    assert!(policy_pending(&fixture).await);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), listener.recv())
            .await
            .is_err()
    );
    fixture.settle_policy().await;
    let wake = tokio::time::timeout(Duration::from_secs(2), listener.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(wake.payload(), fixture.pool_id.to_string());
}

#[tokio::test]
async fn locked_policy_work_stays_due_without_a_second_notification() {
    let Some(fixture) = fixture(false).await else {
        return;
    };
    fixture.settle_policy().await;
    append_log(&fixture).await;
    let mut lock = fixture.store.pool().begin().await.unwrap();
    sqlx::query_scalar!(
        "SELECT run_id FROM run_policy_state WHERE run_id = $1 FOR UPDATE",
        fixture.run_id,
    )
    .fetch_one(&mut *lock)
    .await
    .unwrap();

    assert!(fixture
        .store
        .evaluate_next_policy_batch(512)
        .await
        .unwrap()
        .is_none());
    let due = tokio::time::timeout(
        Duration::from_secs(1),
        fixture.store.next_policy_evaluation_at(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(due.is_some());

    let probe = WorkerPoolProbe::new(&fixture).await;
    // Pause the retry before it acquires a connection. The worker must have
    // completed both the empty claim and its deadline read under the lock.
    probe.pause_at.store(probe.count() + 3, Ordering::SeqCst);
    let runtime = RuntimePlaneState::default();
    let worker = tokio::spawn(run_worker(
        PgCoreControlStore::new(probe.pool.clone()),
        runtime.clone(),
        None,
        PolicyWork::Evaluation,
        0,
    ));
    tokio::time::timeout(Duration::from_secs(2), probe.paused.notified())
        .await
        .expect("a locked row must schedule a retry without another hint");
    lock.rollback().await.unwrap();
    probe.resume.notify_one();
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture
            .store
            .next_policy_evaluation_at()
            .await
            .unwrap()
            .is_some()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("worker should retry before reconciliation");
    runtime.shutdown.cancel();
    worker.await.unwrap();
    probe.pool.close().await;
}

#[tokio::test]
async fn worker_hints_bound_database_acquisitions_and_preserve_idle_quiescence() {
    let Some(fixture) = fixture(false).await else {
        return;
    };
    fixture.settle_policy().await;
    while fixture
        .store
        .evaluate_next_policy_batch(512)
        .await
        .unwrap()
        .is_some()
    {}
    assert!(fixture
        .store
        .next_policy_evaluation_at()
        .await
        .unwrap()
        .is_none());
    assert!(fixture
        .store
        .next_gate_run_delivery_at()
        .await
        .unwrap()
        .is_none());
    let probe = WorkerPoolProbe::new(&fixture).await;
    let before_start = probe.count();
    let runtime = RuntimePlaneState::default();
    let sessions = crate::session_fanout::SessionStreamFanout::new(
        fixture.store.pool().clone(),
        runtime.clone(),
    );
    let mut ready = sessions.subscribe_inference_admission_changes();
    let listener = sessions.start_listener().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), ready.recv())
        .await
        .unwrap()
        .unwrap();
    for wake in [
        &runtime.control_wakeups.policy_evaluation,
        &runtime.control_wakeups.gate_deliveries,
        &runtime.control_wakeups.webhook_deliveries,
    ] {
        tokio::time::timeout(Duration::from_secs(1), wake.notified())
            .await
            .unwrap();
    }
    let workers = spawn_policy_evaluators(
        PgCoreControlStore::new(probe.pool.clone()),
        runtime.clone(),
        None,
    );
    // Twelve workers each perform an empty claim and a deadline read at startup.
    let mut idle = before_start + POLICY_EVALUATOR_WORKERS * 6;
    probe.assert_count(idle).await;
    tokio::time::sleep(Duration::from_millis(750)).await;
    assert_eq!(
        probe.count(),
        idle,
        "idle workers must not retain the former 250ms claim loop"
    );
    for wake in [
        &runtime.control_wakeups.policy_evaluation,
        &runtime.control_wakeups.gate_deliveries,
        &runtime.control_wakeups.webhook_deliveries,
    ] {
        wake.wake();
        idle += 2;
        probe.assert_count(idle).await;
    }
    let attempt = fixture.attempt("producer").await;
    fixture
        .store
        .append_event(
            &Uuid::new_v4().to_string(),
            EventAppend {
                run_id: fixture.run_id,
                execution_attempt_id: Some(attempt.execution_attempt_id),
                event_type: "metric".into(),
                event_name: Some("loss".into()),
                node_id: Some("producer".into()),
                payload: serde_json::json!({"value": 0.5}),
            },
        )
        .await
        .unwrap();
    // One successful claim plus empty claim/deadline reads by it and one sibling.
    probe.assert_count(idle + 5).await;
    assert!(
        !policy_pending(&fixture).await,
        "runs without gates must still pass the policy barrier"
    );
    stop(runtime, workers).await;
    listener.await.unwrap();
    fixture.settle_policy().await;
    probe.pool.close().await;
}

#[tokio::test]
async fn work_hint_during_a_deadline_read_is_retained() {
    let Some(fixture) = fixture(false).await else {
        return;
    };
    fixture.settle_policy().await;
    for kind in [
        PolicyWork::Evaluation,
        PolicyWork::Delivery,
        PolicyWork::WebhookDelivery,
    ] {
        let probe = WorkerPoolProbe::new(&fixture).await;
        let before_start = probe.count();
        probe.pause_at.store(before_start + 2, Ordering::SeqCst);
        let runtime = RuntimePlaneState::default();
        let worker = tokio::spawn(run_worker(
            PgCoreControlStore::new(probe.pool.clone()),
            runtime.clone(),
            None,
            kind,
            0,
        ));
        tokio::time::timeout(Duration::from_secs(3), probe.paused.notified())
            .await
            .unwrap();
        match kind {
            PolicyWork::Evaluation => runtime.control_wakeups.policy_evaluation.wake(),
            PolicyWork::Delivery => runtime.control_wakeups.gate_deliveries.wake(),
            PolicyWork::WebhookDelivery => runtime.control_wakeups.webhook_deliveries.wake(),
        }
        probe.resume.notify_one();
        // The empty deadline read cannot discover work; only the retained hint can wake it.
        probe.assert_count(before_start + 4).await;
        stop(runtime, vec![worker]).await;
        probe.pool.close().await;
    }
}

#[tokio::test]
async fn one_hint_drains_multiple_runs_and_event_batches() {
    let Some(fixture) = fixture(false).await else {
        return;
    };
    fixture.settle_policy().await;
    let second = fixture.sibling().await;
    let third = fixture.sibling().await;
    let probe = WorkerPoolProbe::new(&fixture).await;
    let before_start = probe.count();
    let runtime = RuntimePlaneState::default();
    let workers = spawn_policy_evaluators(
        PgCoreControlStore::new(probe.pool.clone()),
        runtime.clone(),
        None,
    );
    probe
        .assert_count(before_start + POLICY_EVALUATOR_WORKERS * 6)
        .await;
    // No listener is running: all committed work is covered by one local hint.
    for _ in 0..=POLICY_EVALUATION_BATCH_SIZE {
        append_log(&fixture).await;
    }
    append_log(&second).await;
    append_log(&third).await;
    for run in [&fixture, &second, &third] {
        assert!(policy_pending(run).await);
    }
    runtime.control_wakeups.policy_evaluation.wake();
    tokio::time::timeout(Duration::from_secs(5), async {
        for run in [&fixture, &second, &third] {
            while policy_pending(run).await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    })
    .await
    .expect("one hint must drain every available batch without the recovery timer");
    stop(runtime, workers).await;
    probe.pool.close().await;
}

#[tokio::test]
async fn policy_retry_deadline_runs_without_a_new_notification() {
    let Some(fixture) = fixture(false).await else {
        return;
    };
    fixture.settle_policy().await;
    append_log(&fixture).await;
    sqlx::query!(
        "UPDATE run_policy_state SET retry_after = NOW() + INTERVAL '800 milliseconds' WHERE run_id = $1",
        fixture.run_id,
    ).execute(fixture.store.pool()).await.unwrap();
    let runtime = RuntimePlaneState::default();
    let worker = tokio::spawn(run_worker(
        fixture.store.clone(),
        runtime.clone(),
        None,
        PolicyWork::Evaluation,
        0,
    ));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(sqlx::query_scalar!(
        "SELECT policy.applied_sequence < head.available_sequence AS \"pending!\" \
         FROM run_policy_state policy JOIN run_event_heads head USING (run_id) WHERE run_id = $1",
        fixture.run_id,
    )
    .fetch_one(fixture.store.pool())
    .await
    .unwrap());
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let pending = sqlx::query_scalar!(
                "SELECT policy.applied_sequence < head.available_sequence AS \"pending!\" \
                 FROM run_policy_state policy JOIN run_event_heads head USING (run_id) WHERE run_id = $1",
                fixture.run_id,
            ).fetch_one(fixture.store.pool()).await.unwrap();
            if !pending { break; }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }).await.expect("persisted retry deadline, not the 30s recovery sweep, drives evaluation");
    stop(runtime, vec![worker]).await;
}

#[tokio::test]
async fn gate_delivery_retry_deadline_runs_without_a_new_notification() {
    let Some(fixture) = fixture(false).await else {
        return;
    };
    fixture.settle_policy().await;
    let target = fixture.sibling().await;
    let gate = fixture.store.create_gate(&Uuid::new_v4().to_string(), GateCreate {
        run_id: fixture.run_id,
        created_by: Some(fixture.user_id),
        name: "pause destination".into(),
        description: None,
        predicate: GatePredicate::from_value(serde_json::json!({"type":"run_status", "status":"paused"})).unwrap(),
        actions: athena_core_control::normalize_gate_actions(&[
            serde_json::json!({"action":"pause", "action_params":{"run_ids":[target.run_id]}}),
        ]).unwrap(),
        budget: Some(1),
        input_schema: None,
        lazy_wake_model_route_id: None,
        wake_transcript_seed: None,
    }).await.unwrap().gate;
    let mut listener = PgListener::connect_with(fixture.store.pool())
        .await
        .unwrap();
    listener.listen("athena_gate_delivery_work").await.unwrap();
    fixture
        .store
        .transition_run_status(
            &Uuid::new_v4().to_string(),
            fixture.run_id,
            RunStatus::Running,
            RunStatus::Paused,
            None,
        )
        .await
        .unwrap();
    fixture.settle_policy().await;
    tokio::time::timeout(Duration::from_secs(2), listener.recv())
        .await
        .unwrap()
        .unwrap();
    let rows = sqlx::query!(
        "UPDATE gate_run_action_deliveries delivery \
         SET retry_after = NOW() + INTERVAL '800 milliseconds' \
         FROM gate_firings firing WHERE firing.id = delivery.gate_firing_id AND firing.gate_id = $1",
        gate.gate_id,
    ).execute(fixture.store.pool()).await.unwrap().rows_affected();
    assert_eq!(rows, 1);
    tokio::time::timeout(Duration::from_secs(2), listener.recv())
        .await
        .unwrap()
        .unwrap();
    let runtime = RuntimePlaneState::default();
    let worker = tokio::spawn(run_worker(
        fixture.store.clone(),
        runtime.clone(),
        None,
        PolicyWork::Delivery,
        0,
    ));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1", target.run_id)
            .fetch_one(fixture.store.pool())
            .await
            .unwrap(),
        "running"
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let status =
                sqlx::query_scalar!("SELECT status FROM runs WHERE id = $1", target.run_id)
                    .fetch_one(fixture.store.pool())
                    .await
                    .unwrap();
            if status == "paused" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("persisted retry deadline drives gate delivery");
    stop(runtime, vec![worker]).await;
    target.settle_policy().await;
}

#[tokio::test]
async fn journal_hints_follow_commits_and_do_not_escape_rollbacks() {
    let Some(fixture) = fixture(false).await else {
        return;
    };
    fixture.settle_policy().await;
    let mut listener = PgListener::connect_with(fixture.store.pool())
        .await
        .unwrap();
    listener
        .listen_all(["athena_run_events", "athena_run_policy_work"])
        .await
        .unwrap();
    let mut tx = fixture.store.pool().begin().await.unwrap();
    sqlx::query!(
        "INSERT INTO events (run_id, run_sequence, event_type, payload) \
         SELECT run_id, available_sequence + 1, 'log', '{}'::jsonb FROM run_event_heads WHERE run_id = $1",
        fixture.run_id,
    ).execute(&mut *tx).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(75), listener.recv())
            .await
            .is_err()
    );
    tx.rollback().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(75), listener.recv())
            .await
            .is_err()
    );
    append_log(&fixture).await;
    let mut channels = std::collections::BTreeSet::new();
    for _ in 0..2 {
        let notification = tokio::time::timeout(Duration::from_secs(2), listener.recv())
            .await
            .unwrap()
            .unwrap();
        if notification.channel() == "athena_run_events" {
            assert_eq!(notification.payload(), fixture.run_id.to_string());
        }
        channels.insert(notification.channel().to_string());
    }
    assert_eq!(
        channels,
        [
            "athena_run_events".to_string(),
            "athena_run_policy_work".to_string()
        ]
        .into()
    );
    fixture.settle_policy().await;
    sqlx::query!(
        "UPDATE run_policy_state SET retry_after = NOW() WHERE run_id = $1",
        fixture.run_id
    )
    .execute(fixture.store.pool())
    .await
    .unwrap();
    let retry = tokio::time::timeout(Duration::from_secs(2), listener.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retry.channel(), "athena_run_policy_work");
}

#[test]
fn webhook_destination_policy_blocks_private_loopback_and_metadata_targets() {
    for blocked in [
        "https://127.0.0.1:8080/hook",
        "https://localhost/hook",
        "https://sub.localhost/hook",
        "https://169.254.169.254/latest/meta-data",
        "https://metadata.google.internal/computeMetadata/v1",
        "https://10.0.0.5/hook",
        "https://172.16.0.1/hook",
        "https://192.168.1.10/hook",
        "https://100.64.0.1/hook",
        "https://[::1]:8080/hook",
        "https://[fe80::1]/hook",
        "https://[fc00::1]/hook",
        "http://hooks.example.com/hook",
        "ftp://hooks.example.com/hook",
    ] {
        assert!(
            parse_webhook_url(blocked).is_err(),
            "expected webhook URL {blocked} to be rejected"
        );
    }

    assert!(parse_webhook_url("https://hooks.example.com/athena").is_ok());
    assert!(parse_webhook_url("https://1.1.1.1/athena").is_ok());
    assert!(is_public_address("1.1.1.1".parse().unwrap()));
    assert!(!is_public_address("127.0.0.1".parse().unwrap()));
    assert!(!is_public_address("169.254.169.254".parse().unwrap()));
    assert!(!is_public_address("::1".parse().unwrap()));
}

#[tokio::test]
async fn webhook_gate_firing_commits_and_claims_durably() {
    let Some(fixture) = fixture(false).await else {
        return;
    };
    fixture.settle_policy().await;
    fixture
        .store
        .create_gate(
            &Uuid::new_v4().to_string(),
            GateCreate {
                run_id: fixture.run_id,
                created_by: Some(fixture.user_id),
                name: "notify-webhook".to_string(),
                description: None,
                predicate: GatePredicate::from_value(serde_json::json!({
                    "type": "run_status",
                    "status": "paused"
                }))
                .unwrap(),
                actions: vec![athena_core_control::GateActionDefinition::Webhook {
                    action_params: athena_core_control::WebhookGateActionParams {
                        url: "https://hooks.example.com/athena".to_string(),
                        secret_ref: Some("WEBHOOK_SECRET".to_string()),
                    },
                }],
                budget: Some(1),
                input_schema: None,
                lazy_wake_model_route_id: None,
                wake_transcript_seed: None,
            },
        )
        .await
        .unwrap();

    fixture
        .store
        .transition_run_status(
            &Uuid::new_v4().to_string(),
            fixture.run_id,
            RunStatus::Running,
            RunStatus::Paused,
            None,
        )
        .await
        .unwrap();
    let outcome = fixture
        .store
        .evaluate_next_policy_batch(512)
        .await
        .unwrap()
        .expect("policy batch should evaluate");
    let fired_gates: Vec<_> = outcome
        .evaluations
        .iter()
        .flat_map(|evaluation| &evaluation.fired_gates)
        .collect();
    assert_eq!(fired_gates.len(), 1);
    assert_eq!(fired_gates[0].actions[0].status, "pending");

    let claimed = fixture
        .store
        .claim_next_pending_webhook_delivery()
        .await
        .unwrap()
        .expect("pending webhook firing action should be claimable durably");
    assert_eq!(claimed.url, "https://hooks.example.com/athena");
    assert_eq!(claimed.secret_ref.as_deref(), Some("WEBHOOK_SECRET"));
    assert_eq!(claimed.gate_name, "notify-webhook");

    // While leased, another worker must not double-claim the same action.
    assert!(fixture
        .store
        .claim_next_pending_webhook_delivery()
        .await
        .unwrap()
        .is_none());

    sqlx::query!(
        "UPDATE gate_firing_actions SET webhook_lease_until = now() WHERE webhook_claim_token = $1",
        claimed.claim_token
    )
    .execute(fixture.store.pool())
    .await
    .unwrap();
    let reclaimed = fixture
        .store
        .claim_next_pending_webhook_delivery()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.gate_firing_id, reclaimed.gate_firing_id);
    assert_ne!(claimed.claim_token, reclaimed.claim_token);
    assert!(fixture
        .store
        .settle_webhook_delivery(
            reclaimed.gate_firing_id,
            reclaimed.action_index,
            reclaimed.claim_token,
            "succeeded",
            serde_json::json!({"outcome": "webhook_dispatched", "http_status": 200})
        )
        .await
        .unwrap());
    assert!(!fixture
        .store
        .settle_webhook_delivery(
            claimed.gate_firing_id,
            claimed.action_index,
            claimed.claim_token,
            "failed",
            serde_json::json!({"reason": "late completion"})
        )
        .await
        .unwrap());
}

#[test]
fn validate_public_webhook_addresses_retains_all_public_addresses() {
    let first: SocketAddr = "93.184.216.34:443".parse().unwrap();
    let second: SocketAddr = "[2606:2800:220:1:248:1893:25c8:1946]:443".parse().unwrap();
    assert_eq!(
        validate_public_webhook_addresses(vec![first, second]).unwrap(),
        vec![first, second]
    );
    let private: SocketAddr = "127.0.0.1:443".parse().unwrap();
    assert!(validate_public_webhook_addresses(vec![first, private]).is_err());
    assert!(validate_public_webhook_addresses(vec![]).is_err());
}
