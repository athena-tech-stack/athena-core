use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_attempt_capacity_is_atomic_across_endpoints_and_reconnects() {
    verify_run_attempt_capacity(1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lowering_run_capacity_waits_for_existing_claims_without_eviction() {
    verify_run_attempt_capacity(2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "large isolated database stress; run explicitly on disposable resources"]
async fn hosted_attempt_caps_stress() {
    for limit in [10_000, 100_000] {
        verify_run_attempt_capacity(limit).await;
    }
}

async fn verify_run_attempt_capacity(limit: i64) {
    let Some(store) = connect_store().await else {
        return;
    };
    let pool = store.pool().clone();
    let seed = seed(&pool).await;
    let other_endpoint = Uuid::new_v4();
    let other_backend = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO compute_endpoints (id, endpoint_instance_id, compute_pool_id, \
             enrolled_by_user_id, kind, machine_id, launch_id, name, status, telemetry_json, \
             connection_owner_id, connection_generation, connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'runner', $4, $5, 'run-capacity-peer', 'connected', \
                 '{}'::jsonb, $6, $7, now() + interval '5 minutes')",
        other_endpoint,
        seed.compute_pool_id,
        seed.user_id,
        format!("machine-{}", Uuid::new_v4()),
        Uuid::new_v4(),
        Uuid::new_v4(),
        seed.connection_generation,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO compute_endpoint_backends (id, compute_endpoint_id, backend, status) \
         VALUES ($1, $2, 'process', 'connected')",
        other_backend,
        other_endpoint,
    )
    .execute(&pool)
    .await
    .unwrap();

    let run = create_run(
        &store,
        &seed,
        xt::workflow(BTreeMap::from([
            ("node-a".into(), xt::leaf("node-a")),
            ("node-b".into(), xt::leaf("node-b")),
        ])),
    )
    .await;
    store
        .transition_run_status(
            &request_id("run-capacity-start"),
            run.run_id,
            RunStatus::Created,
            RunStatus::Running,
            None,
        )
        .await
        .unwrap();
    let mut ids = Vec::new();
    for node in ["node-a", "node-b"] {
        let id = create_attempt(&store, run.run_id, node)
            .await
            .execution_attempt_id;
        store
            .mark_attempt_pending_placement(
                &request_id("run-capacity-queue"),
                id,
                seed.compute_pool_id,
                placement_update(),
            )
            .await
            .unwrap();
        ids.push(id);
    }
    drain_run_policy(&store, run.run_id).await;
    // Populate existing live claims without creating a worker process for each.
    // The boundary admissions and all replay/settlement decisions use the store.
    if limit > 1 {
        sqlx::query!(
            r#"INSERT INTO execution_attempts (
                id, execution_plan_id, run_id, node_id, attempt_number, status, resolution,
                materialized_node, execution_backend, queue_timeout_s, priority,
                system_retry_count, system_retry_limit, runner_reconnect_grace_s, placement_failures,
                dispatch_id, dispatch_token, compute_endpoint_id, compute_endpoint_backend_id,
                compute_pool_id, claimed_connection_generation, claimed_at, started_at)
            SELECT gen_random_uuid(), a.execution_plan_id, a.run_id, 'active/' || n,
                1, 'running', 'executed', a.materialized_node, a.execution_backend,
                a.queue_timeout_s, a.priority, 0, a.system_retry_limit,
                a.runner_reconnect_grace_s, '[]'::jsonb, 'active/' || n, 'fixture', $3, $4,
                $5, $6, now(), now()
            FROM execution_attempts a CROSS JOIN generate_series(1, $2::bigint) active(n)
            WHERE a.id = $1"#,
            ids[0], limit - 1, seed.compute_endpoint_id, seed.compute_endpoint_backend_id,
            seed.compute_pool_id, seed.connection_generation,
        ).execute(&pool).await.unwrap();
    }
    let boundary_started = std::time::Instant::now();
    let first = AttemptDispatchClaim {
        max_concurrent_attempts_per_run: limit,
        ..dispatch_claim("run-capacity-a", &seed)
    };
    let second = AttemptDispatchClaim {
        max_concurrent_attempts_per_run: limit,
        compute_endpoint_id: Some(other_endpoint),
        compute_endpoint_backend_id: other_backend,
        ..dispatch_claim("run-capacity-b", &seed)
    };
    let store_a = PgCoreControlStore::new(connect_named_pool("run-capacity-a").await);
    let store_b = PgCoreControlStore::new(connect_named_pool("run-capacity-b").await);
    let (a, b) = tokio::join!(
        store_a.claim_attempt_dispatch("run-capacity-a", ids[0], first.clone()),
        store_b.claim_attempt_dispatch("run-capacity-b", ids[1], second.clone()),
    );
    let a = a.unwrap();
    let b = b.unwrap();
    println!(
        "VOLUME_CAP_RACE run={} limit={limit} elapsed_ms={:.3}",
        run.run_id,
        boundary_started.elapsed().as_secs_f64() * 1000.0
    );
    assert_eq!(
        [&a, &b]
            .into_iter()
            .filter(|outcome| matches!(outcome, AttemptDispatchOutcome::Claimed { .. }))
            .count(),
        1
    );
    let (winner, loser, winner_claim, loser_claim, winner_request) =
        if matches!(a, AttemptDispatchOutcome::Claimed { .. }) {
            (ids[0], ids[1], first, second, "run-capacity-a")
        } else {
            (ids[1], ids[0], second, first, "run-capacity-b")
        };
    drain_run_policy(&store, run.run_id).await;

    // A fresh store instance observes the durable claim, including an
    // idempotent replay at full capacity. No process-local counter is needed.
    let reconnected = PgCoreControlStore::new(connect_named_pool("run-capacity-reconnected").await);
    let replay = reconnected
        .claim_attempt_dispatch(winner_request, winner, winner_claim)
        .await
        .unwrap();
    assert!(
        matches!(replay, AttemptDispatchOutcome::Claimed { attempt, .. }
        if attempt.idempotent_replay)
    );
    for status in ["dispatched", "running", "killing"] {
        sqlx::query!(
            "UPDATE execution_attempts SET status = $2 WHERE id = $1",
            winner,
            status
        )
        .execute(&pool)
        .await
        .unwrap();
        let deferred = reconnected
            .claim_attempt_dispatch(&request_id("run-capacity-full"), loser, loser_claim.clone())
            .await
            .unwrap();
        assert_eq!(
            deferred,
            AttemptDispatchOutcome::Deferred(AttemptDispatchDeferral::RunCapacityUnavailable)
        );
    }

    if limit > 1 {
        let lowered = AttemptDispatchClaim {
            max_concurrent_attempts_per_run: limit - 1,
            ..loser_claim.clone()
        };
        assert_eq!(
            reconnected
                .claim_attempt_dispatch(&request_id("run-capacity-lowered"), loser, lowered,)
                .await
                .unwrap(),
            AttemptDispatchOutcome::Deferred(AttemptDispatchDeferral::RunCapacityUnavailable)
        );
        let surviving = reconnected.get_attempt(winner).await.unwrap();
        assert_eq!(surviving.status, AttemptStatus::Killing);
        assert!(surviving.dispatch_id.is_some());
    }

    // Capacity belongs to each run, so another run on the same team is admitted.
    let (_, independent) = placed_attempt(&store, &seed).await;
    let admitted = store
        .claim_attempt_dispatch(
            &request_id("independent-run-capacity"),
            independent,
            AttemptDispatchClaim {
                max_concurrent_attempts_per_run: 1,
                ..dispatch_claim("independent-run-capacity", &seed)
            },
        )
        .await
        .unwrap();
    assert!(matches!(admitted, AttemptDispatchOutcome::Claimed { .. }));

    // Retained terminal history does not consume capacity, even when it still
    // carries its dispatch identity for inspection.
    sqlx::query!(
        "UPDATE execution_attempts SET status = 'killed', completed_at = now() WHERE id = $1",
        winner
    )
    .execute(&pool)
    .await
    .unwrap();
    let admitted = reconnected
        .claim_attempt_dispatch(&request_id("run-capacity-released"), loser, loser_claim)
        .await
        .unwrap();
    assert!(matches!(admitted, AttemptDispatchOutcome::Claimed { .. }));
}
