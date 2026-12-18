use super::*;
use athena_core_control::{discovery_model::ExecutionBackend, BackendHandle};
use athena_core_control_service::store::{
    action_tasks, ActionTaskClaim, AttemptResourceReportOutcome,
};
use athena_core_control_service::store::{kubernetes_dispatches, SupervisorFence};

async fn kubernetes_dispatch(
    store: &PgCoreControlStore,
    tag: &str,
) -> (Uuid, ActionAttemptIdentity, SupervisorFence, BackendHandle) {
    kubernetes_dispatch_with_secrets(store, &seed(store.pool()).await, tag, &[]).await
}

async fn kubernetes_dispatch_with_secrets(
    store: &PgCoreControlStore,
    seed: &Seed,
    tag: &str,
    secret_names: &[&str],
) -> (Uuid, ActionAttemptIdentity, SupervisorFence, BackendHandle) {
    sqlx::query!(
        "UPDATE compute_endpoint_backends SET backend = 'kubernetes' WHERE id = $1",
        seed.compute_endpoint_backend_id,
    )
    .execute(store.pool())
    .await
    .unwrap();
    sqlx::query!(
        "UPDATE compute_endpoints SET kind = 'runner', kubernetes_config = $2 WHERE id = $1",
        seed.compute_endpoint_id,
        serde_json::json!({"cluster":"https://execution-cluster.example", "namespace":"compute", "namespace_uid":"00000000-0000-4000-8000-000000000001", "workers":{"env":[{"name":"MODE","value":"original"}, {"name":"SERVICE_URL","valueFrom":{"configMapKeyRef":{"name":"application","key":"url"}}}],
            "configFiles":[{"name":"application","key":"settings","mountPath":"/etc/app/settings.yaml"}], "blockSecrets":{
            "DB_PASSWORD": {"name": "database", "key": "password"},
            "UNREQUESTED": {"name": "other", "key": "token"},
            "NAMED_PASSWORD": {"name":"database","key":"password","asEnv":"APP_PASSWORD"},
            "FILE_PASSWORD": {"name":"database","key":"password","mountPath":"/etc/app/password"}
        }}}),
    ).execute(store.pool()).await.unwrap();
    let (run_id, attempt_id) = placed_attempt(store, seed).await;
    if !secret_names.is_empty() {
        let mut node = store
            .get_attempt(attempt_id)
            .await
            .unwrap()
            .materialized_node
            .unwrap();
        let ExecutableNodeKind::Leaf(leaf) = &mut node.kind else {
            unreachable!()
        };
        leaf.secrets = secret_names.iter().map(|name| name.to_string()).collect();
        sqlx::query!(
            "UPDATE execution_attempts SET materialized_node = $2 WHERE id = $1",
            attempt_id,
            serde_json::to_value(node).unwrap()
        )
        .execute(store.pool())
        .await
        .unwrap();
    }
    let mut claim = dispatch_claim(tag, seed);
    claim.dispatch_id = Uuid::new_v4().to_string();
    claim.execution_backend = ExecutionBackend::Kubernetes;
    claim.runner_capabilities = RunnerCapabilities::Kubernetes {
        accelerator_profiles: vec![],
    };
    claim.lease_expires_at = Some(chrono::Utc::now() + chrono::Duration::seconds(30));
    let identity = ActionAttemptIdentity {
        execution_attempt_id: attempt_id,
        compute_endpoint_id: seed.compute_endpoint_id,
        compute_endpoint_backend_id: seed.compute_endpoint_backend_id,

        dispatch_id: claim.dispatch_id.clone(),
        capability: ActionAttemptCapability::new(claim.dispatch_token.clone()).unwrap(),
    };
    store
        .claim_attempt_dispatch(&request_id(tag), attempt_id, claim)
        .await
        .unwrap();
    assert_eq!(
        store.get_attempt(attempt_id).await.unwrap().status,
        AttemptStatus::Dispatched
    );
    let owner = sqlx::query_scalar!(
        "SELECT connection_owner_id FROM compute_endpoints WHERE id = $1",
        seed.compute_endpoint_id,
    )
    .fetch_one(store.pool())
    .await
    .unwrap()
    .unwrap();
    let handle = BackendHandle::KubernetesJob {
        cluster: "https://execution-cluster.example".into(),
        namespace: "compute".into(),
        name: athena_core_control::kubernetes::dispatch_job_name(&identity.dispatch_id),
        uid: Uuid::new_v4().to_string(),
    };
    let supervisor = SupervisorFence {
        compute_endpoint_id: identity.compute_endpoint_id,
        connection_generation: seed.connection_generation,
        connection_owner_id: owner,
    };
    (run_id, identity, supervisor, handle)
}

#[tokio::test]
async fn resource_reports_preserve_startup_and_worker_liveness_and_reject_stale_owners() {
    use AttemptResourceReportOutcome::{AlreadyApplied, Applied, Stale};
    let Some(store) = connect_store().await else {
        return;
    };
    let (_, identity, owner, handle) = kubernetes_dispatch(&store, "resource-startup").await;
    let id = identity.execution_attempt_id;
    let before = store.get_attempt(id).await.unwrap();
    assert!(
        before.backend_handle.is_none(),
        "dispatch must not invent a resource"
    );

    for expected in [Applied, AlreadyApplied] {
        assert_eq!(
            store
                .record_attempt_resource(owner, identity.clone(), handle.clone())
                .await
                .unwrap(),
            expected
        );
        let after = store.get_attempt(id).await.unwrap();
        assert_eq!(after.status, AttemptStatus::Dispatched);
        assert_eq!(after.started_at, None);
        assert_eq!(after.last_observed_at, before.last_observed_at);
        assert_eq!(after.lease_expires_at, before.lease_expires_at);
        assert_eq!(
            after.backend_handle,
            Some(serde_json::to_value(&handle).unwrap())
        );
    }
    let mut other_resource = handle.clone();
    let BackendHandle::KubernetesJob { uid, .. } = &mut other_resource else {
        unreachable!()
    };
    *uid = Uuid::new_v4().to_string();
    assert!(matches!(
        store
            .record_attempt_resource(owner, identity.clone(), other_resource)
            .await,
        Err(StoreError::Conflict(_))
    ));
    let wrong_backend = BackendHandle::DockerContainer {
        docker_host: "unix:///var/run/docker.sock".into(),
        container_id: "container-id".into(),
    };
    assert!(matches!(
        store
            .record_attempt_resource(owner, identity.clone(), wrong_backend)
            .await,
        Err(StoreError::Validation(_))
    ));

    for field in 0..5 {
        let mut stale = identity.clone();
        match field {
            0 => stale.dispatch_id = "replaced-dispatch".into(),
            1 => stale.capability = ActionAttemptCapability::new("wrong-token").unwrap(),
            2 => stale.compute_endpoint_backend_id = Uuid::new_v4(),
            3 => stale.compute_endpoint_id = Uuid::new_v4(),
            _ => stale.execution_attempt_id = Uuid::new_v4(),
        }
        assert_eq!(
            store
                .record_attempt_resource(owner, stale, handle.clone())
                .await
                .unwrap(),
            Stale
        );
    }
    assert_eq!(
        store
            .record_attempt_resource(
                SupervisorFence {
                    connection_owner_id: Uuid::new_v4(),
                    ..owner
                },
                identity.clone(),
                handle.clone()
            )
            .await
            .unwrap(),
        Stale
    );

    let renew = || AttemptLeaseRenewal {
        execution_attempt_ids: vec![id],
        compute_endpoint_id: Some(identity.compute_endpoint_id),
        connection_generation: owner.connection_generation,
        connection_owner_id: Some(owner.connection_owner_id),
        accepted_statuses: vec![AttemptStatus::Dispatched, AttemptStatus::Running],
        lease_ttl_seconds: 120,
    };
    let renewed = store
        .renew_attempt_leases(&request_id("renew-startup"), renew())
        .await
        .unwrap();
    assert_eq!(renewed.len(), 1);
    assert_eq!(renewed[0].execution_attempt_id, id);
    let started = action_tasks::claim_action_task(
        store.pool(),
        None,
        ActionTaskClaim {
            identity: identity.clone(),
            lease_ttl_seconds: 30,
        },
    )
    .await
    .unwrap();
    assert!(started.started);
    let running = started.attempt.unwrap();
    assert_eq!(running.status, AttemptStatus::Running);
    assert!(running.started_at.is_some());
    assert!(store
        .renew_attempt_leases(&request_id("runner-cannot-renew-worker"), renew())
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        store
            .record_attempt_resource(owner, identity.clone(), handle)
            .await
            .unwrap(),
        AlreadyApplied
    );
    let replay = action_tasks::claim_action_task(
        store.pool(),
        None,
        ActionTaskClaim {
            identity,
            lease_ttl_seconds: 300,
        },
    )
    .await
    .unwrap();
    assert!(!replay.started);
    let after = replay.attempt.unwrap();
    assert_eq!(after.started_at, running.started_at);
    assert_eq!(after.last_observed_at, running.last_observed_at);
    assert_eq!(after.lease_expires_at, running.lease_expires_at);
}

#[tokio::test]
async fn first_resource_report_after_worker_start_preserves_worker_liveness() {
    let Some(store) = connect_store().await else {
        return;
    };
    let (_, identity, owner, handle) = kubernetes_dispatch(&store, "resource-running").await;
    let claim = action_tasks::claim_action_task(
        store.pool(),
        None,
        ActionTaskClaim {
            identity: identity.clone(),
            lease_ttl_seconds: 30,
        },
    )
    .await
    .unwrap();
    let before = claim.attempt.unwrap();
    assert_eq!(before.status, AttemptStatus::Running);
    assert!(before.backend_handle.is_none());
    assert_eq!(
        store
            .record_attempt_resource(owner, identity.clone(), handle.clone())
            .await
            .unwrap(),
        AttemptResourceReportOutcome::Applied
    );
    let after = store
        .get_attempt(identity.execution_attempt_id)
        .await
        .unwrap();
    assert_eq!(
        after.backend_handle,
        Some(serde_json::to_value(handle).unwrap())
    );
    assert_eq!(after.status, before.status);
    assert_eq!(after.started_at, before.started_at);
    assert_eq!(after.last_observed_at, before.last_observed_at);
    assert_eq!(after.lease_expires_at, before.lease_expires_at);
}

#[tokio::test]
async fn retired_dispatch_rejects_resource_reports_after_worker_and_run_completion() {
    let Some(store) = connect_store().await else {
        return;
    };
    let (run_id, identity, owner, handle) = kubernetes_dispatch(&store, "resource-late").await;
    let id = identity.execution_attempt_id;
    action_tasks::claim_action_task(
        store.pool(),
        None,
        ActionTaskClaim {
            identity: identity.clone(),
            lease_ttl_seconds: 30,
        },
    )
    .await
    .unwrap();
    store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("complete-before-resource-report"),
            AttemptCallbackCommit {
                identity: AttemptCallbackIdentity {
                    dispatch_id: identity.dispatch_id.clone(),
                    capability: identity.capability.clone(),
                    owner: AttemptCallbackOwner::Action {
                        execution_attempt_id: id,
                        compute_endpoint_id: identity.compute_endpoint_id,
                        compute_endpoint_backend_id: identity.compute_endpoint_backend_id,
                    },
                },
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: BTreeMap::new(),
                }),
                failure: None,
            },
        )
        .await
        .unwrap();
    store
        .transition_run_status(
            &request_id("complete-run-before-resource-report"),
            run_id,
            RunStatus::Running,
            RunStatus::Succeeded,
            None,
        )
        .await
        .unwrap();
    let before = store.get_attempt(id).await.unwrap();
    assert_eq!(before.status, AttemptStatus::Succeeded);
    assert!(before.backend_handle.is_none());
    assert_eq!(
        store
            .record_attempt_resource(owner, identity, handle.clone())
            .await
            .unwrap(),
        AttemptResourceReportOutcome::Stale
    );
    let after = store.get_attempt(id).await.unwrap();
    assert!(after.backend_handle.is_none());
    assert_eq!(after.status, before.status);
    assert_eq!(after.started_at, before.started_at);
    assert_eq!(after.completed_at, before.completed_at);
    assert_eq!(after.last_observed_at, before.last_observed_at);
    assert_eq!(after.lease_expires_at, before.lease_expires_at);
}

#[tokio::test]
async fn kubernetes_takeover_preserves_worker_authority_and_fences_old_supervisor() {
    use athena_core_control_service::store::compute_endpoints::{
        enroll_and_connect_compute_endpoint, ComputeEnrollmentAuthority,
        EnrollAndConnectComputeEndpoint,
    };
    let Some(store) = connect_store().await else {
        return;
    };
    let (_, worker, first, handle) = kubernetes_dispatch_with_secrets(
        &store,
        &seed(store.pool()).await,
        "durable-takeover",
        &["DB_PASSWORD"],
    )
    .await;
    let started = action_tasks::claim_action_task(
        store.pool(),
        None,
        ActionTaskClaim {
            identity: worker.clone(),
            lease_ttl_seconds: 300,
        },
    )
    .await
    .unwrap()
    .attempt
    .unwrap();
    kubernetes_dispatches::record_resource(store.pool(), first, &worker.dispatch_id, &handle)
        .await
        .unwrap();
    let endpoint = sqlx::query!(
        "SELECT endpoint_instance_id, enrolled_by_user_id, compute_pool_id, kubernetes_config FROM compute_endpoints WHERE id = $1",
        worker.compute_endpoint_id,
    ).fetch_one(store.pool()).await.unwrap();
    let replacement_owner = Uuid::new_v4();
    let next_launch = Uuid::new_v4();
    let replacement = || EnrollAndConnectComputeEndpoint {
        enrollment: EnrollComputeEndpoint {
            kubernetes_config: Some({
                let mut config: athena_core_control::kubernetes::KubernetesInstallationConfig =
                    serde_json::from_value(endpoint.kubernetes_config.clone().unwrap()).unwrap();
                config
                    .workers
                    .block_secrets
                    .get_mut("DB_PASSWORD")
                    .unwrap()
                    .name = "updated-database".into();
                config
                    .workers
                    .block_secrets
                    .get_mut("DB_PASSWORD")
                    .unwrap()
                    .as_env = Some("UPDATED_PASSWORD".into());
                config.workers.env[0].value = Some("updated".into());
                config.workers.env[1]
                    .value_from
                    .as_mut()
                    .unwrap()
                    .config_map_key_ref
                    .name = "updated-application".into();
                config.workers.config_files[0].name = "updated-application".into();
                config.workers.config_files[0].mount_path = "/etc/app/updated.yaml".into();
                config
            }),
            compute_pool_id: endpoint.compute_pool_id,
            authority: ComputeEnrollmentAuthority::Human {
                user_id: endpoint.enrolled_by_user_id.unwrap(),
            },
            kind: "runner".into(),
            machine_id: "replacement-pod".into(),
            endpoint_instance_id: endpoint.endpoint_instance_id,
            expected_connection_generation: None,
            launch_id: next_launch,
            name: "durable-installation".into(),
            worker_limit: Some(2),
            telemetry: serde_json::json!({}),
            initial_status: "disconnected".into(),
            reservation_expires_at: None,
        },
        connection_owner_id: replacement_owner,
        connection_lease_expires_at: chrono::Utc::now() + chrono::Duration::minutes(5),
        backends: vec![ComputeEndpointBackendRegistration {
            backend: ExecutionBackend::Kubernetes,
            lane_limit: Some(2),
        }],
        live_endpoint_limit_per_team: None,
    };
    let error =
        enroll_and_connect_compute_endpoint(store.pool(), store.authorization(), replacement())
            .await
            .unwrap_err();
    assert!(
        matches!(error, StoreError::Conflict(ref message) if message == "supervisor_lease_active")
    );
    sqlx::query!("UPDATE compute_endpoints SET connection_lease_expires_at = now() - interval '1 second' WHERE id = $1", worker.compute_endpoint_id)
        .execute(store.pool()).await.unwrap();
    let adopted =
        enroll_and_connect_compute_endpoint(store.pool(), store.authorization(), replacement())
            .await
            .unwrap();
    assert_eq!(adopted.endpoint.id, worker.compute_endpoint_id);
    assert_eq!(adopted.backends[0].id, worker.compute_endpoint_backend_id);
    let current = SupervisorFence {
        compute_endpoint_id: worker.compute_endpoint_id,
        connection_generation: first.connection_generation + 1,
        connection_owner_id: replacement_owner,
    };
    assert_eq!(
        adopted.endpoint.connection_generation,
        Some(current.connection_generation)
    );
    let after = store
        .get_attempt(worker.execution_attempt_id)
        .await
        .unwrap();
    assert_eq!(after.dispatch_id, started.dispatch_id);
    assert_eq!(after.lease_expires_at, started.lease_expires_at);
    assert_eq!(after.last_observed_at, started.last_observed_at);
    assert_eq!(after.status, AttemptStatus::Running);
    let replay = action_tasks::claim_action_task(
        store.pool(),
        None,
        ActionTaskClaim {
            identity: worker.clone(),
            lease_ttl_seconds: 300,
        },
    )
    .await
    .unwrap();
    assert!(replay.idempotent_replay);
    let plans = kubernetes_dispatches::reconcile(store.pool(), current)
        .await
        .unwrap();
    assert_eq!(plans.len(), 1);
    assert_eq!(plans[0].dispatch_id, worker.dispatch_id);
    assert!(plans[0].job_uid.is_some());
    assert!(plans[0].cleanup_requested_at.is_none());
    assert_eq!(
        plans[0].workers.block_secrets["DB_PASSWORD"].name, "database",
        "configuration updates do not reinterpret existing dispatches"
    );
    assert_eq!(plans[0].workers.env[0].value.as_deref(), Some("original"));
    assert_eq!(
        plans[0].workers.env[1]
            .value_from
            .as_ref()
            .unwrap()
            .config_map_key_ref
            .name,
        "application"
    );
    assert_eq!(plans[0].workers.config_files[0].name, "application");
    assert_eq!(
        plans[0].workers.config_files[0].mount_path,
        "/etc/app/settings.yaml"
    );
    assert_eq!(
        replay.secret_environment["DB_PASSWORD"],
        athena_core_control::kubernetes::block_secret_environment_name("DB_PASSWORD")
    );
    assert!(replay.secret_files.is_empty());
    assert!(kubernetes_dispatches::record_resource(
        store.pool(),
        first,
        &worker.dispatch_id,
        &handle
    )
    .await
    .is_err());
    assert!(kubernetes_dispatches::reconcile(store.pool(), first)
        .await
        .is_err());
    assert!(
        kubernetes_dispatches::release_supervisor(store.pool(), first)
            .await
            .is_err()
    );
    assert!(kubernetes_dispatches::confirm_cleanup(
        store.pool(),
        first,
        &worker.dispatch_id,
        plans[0].job_uid.as_deref()
    )
    .await
    .is_err());
    // Worker liveness still belongs to this same dispatch after adoption.
    let renewed = athena_core_control_service::store::action_fence::renew_action_liveness(
        store.pool(),
        &ActionAttemptMatch {
            identity: worker.clone(),
            accepted_statuses: vec![AttemptStatus::Running],
        },
        300,
    )
    .await
    .unwrap();
    assert_eq!(renewed, Some(AttemptStatus::Running));
    kubernetes_dispatches::release_supervisor(store.pool(), current)
        .await
        .unwrap();
    assert!(kubernetes_dispatches::reconcile(store.pool(), current)
        .await
        .is_err());
    // Releasing supervision never revokes the healthy worker's own authority.
    assert_eq!(
        athena_core_control_service::store::action_fence::renew_action_liveness(
            store.pool(),
            &ActionAttemptMatch {
                identity: worker,
                accepted_statuses: vec![AttemptStatus::Running]
            },
            300,
        )
        .await
        .unwrap(),
        Some(AttemptStatus::Running)
    );
}

#[tokio::test]
async fn kubernetes_retry_retains_previous_job_until_exact_cleanup_is_acknowledged() {
    let Some(store) = connect_store().await else {
        return;
    };
    let (_, worker, supervisor, handle) = kubernetes_dispatch(&store, "durable-cleanup").await;
    let BackendHandle::KubernetesJob { uid, .. } = &handle else {
        unreachable!()
    };
    // Simulate Job creation followed by a crash before the resource acknowledgement.
    let plans = kubernetes_dispatches::reconcile(store.pool(), supervisor)
        .await
        .unwrap();
    assert_eq!(plans.len(), 1);
    assert!(plans[0].job_uid.is_none());
    store
        .release_endpoint_attempt_claim(
            &request_id("durable-cleanup-retry"),
            supervisor,
            worker.execution_attempt_id,
            AttemptClaimRelease {
                identity: worker.clone(),
                reason: "infrastructure loss".into(),
                retryable: true,
                details: None,
                observed_at: chrono::Utc::now(),
            },
        )
        .await
        .unwrap();
    let plans = kubernetes_dispatches::reconcile(store.pool(), supervisor)
        .await
        .unwrap();
    assert!(plans[0].cleanup_requested_at.is_some());
    // Recovery discovers the old Job even though the current attempt cleared its dispatch.
    kubernetes_dispatches::record_resource(store.pool(), supervisor, &worker.dispatch_id, &handle)
        .await
        .unwrap();
    assert!(!kubernetes_dispatches::confirm_cleanup(
        store.pool(),
        supervisor,
        &worker.dispatch_id,
        Some("different-job")
    )
    .await
    .unwrap());
    assert!(!kubernetes_dispatches::confirm_cleanup(
        store.pool(),
        supervisor,
        &worker.dispatch_id,
        None
    )
    .await
    .unwrap());
    for _ in 0..2 {
        assert!(kubernetes_dispatches::confirm_cleanup(
            store.pool(),
            supervisor,
            &worker.dispatch_id,
            Some(uid)
        )
        .await
        .unwrap());
    }
    kubernetes_dispatches::record_resource(store.pool(), supervisor, &worker.dispatch_id, &handle)
        .await
        .unwrap();
    assert!(kubernetes_dispatches::reconcile(store.pool(), supervisor)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn kubernetes_cancellation_during_supervisor_outage_creates_durable_cleanup() {
    let Some(store) = connect_store().await else {
        return;
    };
    let (_, worker, supervisor, handle) = kubernetes_dispatch(&store, "durable-cancel").await;
    kubernetes_dispatches::record_resource(store.pool(), supervisor, &worker.dispatch_id, &handle)
        .await
        .unwrap();
    let plans = kubernetes_dispatches::reconcile(store.pool(), supervisor)
        .await
        .unwrap();
    assert!(!kubernetes_dispatches::confirm_cleanup(
        store.pool(),
        supervisor,
        &worker.dispatch_id,
        plans[0].job_uid.as_deref()
    )
    .await
    .unwrap());
    sqlx::query!(
        "UPDATE execution_attempts SET status = 'killing' WHERE id = $1",
        worker.execution_attempt_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    let plans = kubernetes_dispatches::reconcile(store.pool(), supervisor)
        .await
        .unwrap();
    let intent = plans[0].cleanup_requested_at;
    assert!(intent.is_some());
    // Losing the response leaves the deletion intent pending and unchanged.
    let replay = kubernetes_dispatches::reconcile(store.pool(), supervisor)
        .await
        .unwrap();
    assert_eq!(replay[0].cleanup_requested_at, intent);
    assert_eq!(replay[0].job_uid, plans[0].job_uid);
}

#[tokio::test]
async fn kubernetes_late_create_reopens_only_cleanup_after_confirmed_absence() {
    let Some(store) = connect_store().await else {
        return;
    };
    let (_, worker, supervisor, handle) = kubernetes_dispatch(&store, "late-create").await;
    sqlx::query!(
        "UPDATE execution_attempts SET status = 'killing' WHERE id = $1",
        worker.execution_attempt_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    kubernetes_dispatches::reconcile(store.pool(), supervisor)
        .await
        .unwrap();
    assert!(kubernetes_dispatches::confirm_cleanup(
        store.pool(),
        supervisor,
        &worker.dispatch_id,
        None
    )
    .await
    .unwrap());
    // The old supervisor's create arrives after the replacement observed absence.
    kubernetes_dispatches::record_resource(store.pool(), supervisor, &worker.dispatch_id, &handle)
        .await
        .unwrap();
    let plans = kubernetes_dispatches::reconcile(store.pool(), supervisor)
        .await
        .unwrap();
    assert_eq!(plans.len(), 1);
    assert!(plans[0].cleanup_requested_at.is_some());
    assert!(plans[0].launch_assignment.is_none());
    let BackendHandle::KubernetesJob {
        cluster,
        namespace,
        name,
        uid,
    } = handle
    else {
        unreachable!()
    };
    let later = BackendHandle::KubernetesJob {
        cluster,
        namespace,
        name,
        uid: Uuid::new_v4().to_string(),
    };
    assert!(kubernetes_dispatches::record_resource(
        store.pool(),
        supervisor,
        &worker.dispatch_id,
        &later
    )
    .await
    .is_err());
    assert!(kubernetes_dispatches::confirm_cleanup(
        store.pool(),
        supervisor,
        &worker.dispatch_id,
        Some(&uid)
    )
    .await
    .unwrap());
    // A later incarnation cannot replace the active UID. Once that UID's
    // cleanup is confirmed it can only acquire the existing cleanup obligation.
    kubernetes_dispatches::record_resource(store.pool(), supervisor, &worker.dispatch_id, &later)
        .await
        .unwrap();
    let plans = kubernetes_dispatches::reconcile(store.pool(), supervisor)
        .await
        .unwrap();
    assert_eq!(plans.len(), 1);
    assert!(plans[0].cleanup_requested_at.is_some());
    assert_ne!(plans[0].job_uid.as_deref(), Some(uid.as_str()));
    assert!(!kubernetes_dispatches::confirm_cleanup(
        store.pool(),
        supervisor,
        &worker.dispatch_id,
        Some(&uid)
    )
    .await
    .unwrap());
    assert_eq!(
        store
            .get_attempt(worker.execution_attempt_id)
            .await
            .unwrap()
            .status,
        AttemptStatus::Killing
    );
}

#[tokio::test]
async fn kubernetes_secret_source_suppresses_server_decryption_and_delivery() {
    use athena_core_control_service::{
        crypto::CredentialCipher, store::credentials::create_secret_credential,
    };
    let Some(store) = connect_store().await else {
        return;
    };
    let (_, worker, supervisor, _) = kubernetes_dispatch_with_secrets(
        &store,
        &seed(store.pool()).await,
        "secret-precedence",
        &["DB_PASSWORD"],
    )
    .await;
    let owner = sqlx::query!(
        "SELECT pool.lab_id, endpoint.enrolled_by_user_id FROM compute_endpoints endpoint \
         JOIN compute_pools pool ON pool.id = endpoint.compute_pool_id WHERE endpoint.id = $1",
        worker.compute_endpoint_id,
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    let cipher = CredentialCipher::from_keys(&fernet::Fernet::generate_key(), None).unwrap();
    let credential = create_secret_credential(
        store.pool(),
        store.authorization(),
        &cipher,
        owner.lab_id,
        "DB_PASSWORD",
        "server-value-must-not-be-delivered",
        None,
        owner.enrolled_by_user_id.unwrap(),
    )
    .await
    .unwrap();
    // No server cipher is provided: even trying to decrypt the competing
    // server secret would fail this handoff.
    let outcome = action_tasks::claim_action_task(
        store.pool(),
        None,
        ActionTaskClaim {
            identity: worker.clone(),
            lease_ttl_seconds: 30,
        },
    )
    .await
    .unwrap();
    assert!(outcome.secrets.is_empty());
    assert_eq!(
        outcome.secret_environment,
        BTreeMap::from([(
            "DB_PASSWORD".into(),
            athena_core_control::kubernetes::block_secret_environment_name("DB_PASSWORD")
        )])
    );
    let access = sqlx::query_scalar!(
        "SELECT last_accessed_at FROM credentials WHERE id = $1",
        credential.id
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert!(access.is_none());
    let plans = kubernetes_dispatches::reconcile(store.pool(), supervisor)
        .await
        .unwrap();
    assert_eq!(plans[0].workers.block_secrets.len(), 1);
    assert_eq!(
        plans[0].workers.block_secrets["DB_PASSWORD"].name,
        "database"
    );
}

#[tokio::test]
async fn kubernetes_named_environment_and_file_handoff_contains_only_declared_references() {
    let Some(store) = connect_store().await else {
        return;
    };
    let (_, worker, supervisor, _) = kubernetes_dispatch_with_secrets(
        &store,
        &seed(store.pool()).await,
        "native-delivery",
        &["NAMED_PASSWORD", "FILE_PASSWORD"],
    )
    .await;
    let outcome = action_tasks::claim_action_task(
        store.pool(),
        None,
        ActionTaskClaim {
            identity: worker,
            lease_ttl_seconds: 30,
        },
    )
    .await
    .unwrap();
    assert!(outcome.secrets.is_empty());
    assert_eq!(
        outcome.secret_environment,
        BTreeMap::from([("NAMED_PASSWORD".into(), "APP_PASSWORD".into())])
    );
    assert_eq!(
        outcome.secret_files,
        BTreeMap::from([("FILE_PASSWORD".into(), "/etc/app/password".into())])
    );
    let plans = kubernetes_dispatches::reconcile(store.pool(), supervisor)
        .await
        .unwrap();
    assert_eq!(plans[0].workers.block_secrets.len(), 2);
    assert!(!plans[0].workers.block_secrets.contains_key("UNREQUESTED"));
    assert_eq!(plans[0].workers.env.len(), 2);
    assert_eq!(plans[0].workers.config_files.len(), 1);
}

#[tokio::test]
async fn kubernetes_configuration_updates_apply_to_new_dispatches_only() {
    let Some(store) = connect_store().await else {
        return;
    };
    let (run_id, worker, supervisor, _) = kubernetes_dispatch(&store, "configuration-update").await;
    sqlx::query!("UPDATE compute_endpoints SET kubernetes_config = jsonb_set(kubernetes_config, '{workers,env,0,value}', '\"updated\"'::jsonb) WHERE id=$1", worker.compute_endpoint_id)
        .execute(store.pool()).await.unwrap();
    store
        .release_endpoint_attempt_claim(
            &request_id("configuration-retry"),
            supervisor,
            worker.execution_attempt_id,
            AttemptClaimRelease {
                identity: worker.clone(),
                reason: "infrastructure loss".into(),
                retryable: true,
                details: None,
                observed_at: chrono::Utc::now(),
            },
        )
        .await
        .unwrap();
    let compute_pool_id = sqlx::query_scalar!(
        "SELECT compute_pool_id FROM compute_endpoints WHERE id=$1",
        worker.compute_endpoint_id
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    drain_run_policy(&store, run_id).await;
    let next_dispatch = Uuid::new_v4().to_string();
    store
        .claim_attempt_dispatch(
            &request_id("configuration-new-dispatch"),
            worker.execution_attempt_id,
            AttemptDispatchClaim {
                max_concurrent_attempts_per_run: 10_000,
                dispatch_id: next_dispatch.clone(),
                dispatch_token: "next-token".into(),
                claimed_connection_generation: supervisor.connection_generation,
                connection_owner_id: Some(supervisor.connection_owner_id),
                workspace_id: None,
                compute_pool_id,
                effective_cache_key: None,
                execution_backend: ExecutionBackend::Kubernetes,
                compute_endpoint_id: Some(worker.compute_endpoint_id),
                compute_endpoint_backend_id: worker.compute_endpoint_backend_id,
                node_config: Some(serde_json::json!({})),
                node_inputs: Some(serde_json::json!({})),
                node_environment: Some(serde_json::json!({})),
                code_bundle_ref: None,
                lease_expires_at: Some(chrono::Utc::now() + chrono::Duration::seconds(30)),
                dispatch_message: None,
                runner_capabilities: RunnerCapabilities::Kubernetes {
                    accelerator_profiles: vec![],
                },
            },
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .get_attempt(worker.execution_attempt_id)
            .await
            .unwrap()
            .dispatch_id
            .as_deref(),
        Some(next_dispatch.as_str())
    );
    let plans = kubernetes_dispatches::reconcile(store.pool(), supervisor)
        .await
        .unwrap();
    assert_eq!(plans.len(), 2);
    let old = plans
        .iter()
        .find(|plan| plan.dispatch_id == worker.dispatch_id)
        .unwrap();
    let next = plans
        .iter()
        .find(|plan| plan.dispatch_id == next_dispatch)
        .unwrap();
    assert_eq!(old.workers.env[0].value.as_deref(), Some("original"));
    assert!(old.cleanup_requested_at.is_some());
    assert_eq!(next.workers.env[0].value.as_deref(), Some("updated"));
    assert!(next.cleanup_requested_at.is_none());
}

#[tokio::test]
async fn kubernetes_launch_payload_recovers_after_response_loss_without_changing_identity() {
    use athena_proto::runtime::endpoint::v1::{AttemptAssignment, AttemptFence, CodeBundleRef};
    let Some(store) = connect_store().await else {
        return;
    };
    let (_, worker, supervisor, _) = kubernetes_dispatch(&store, "launch-replay").await;
    let assignment = AttemptAssignment {
        attempt: Some(AttemptFence {
            execution_attempt_id: worker.execution_attempt_id.to_string(),
            dispatch_id: worker.dispatch_id.clone(),
            dispatch_token: worker.capability.expose().into(),
            compute_endpoint_backend_id: worker.compute_endpoint_backend_id.to_string(),
        }),
        code_bundle: Some(CodeBundleRef {
            download_url: "https://bundle.example/temporary-capability".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    for _ in 0..2 {
        kubernetes_dispatches::persist_assignment(store.pool(), supervisor, &assignment)
            .await
            .unwrap();
    }
    let plans = kubernetes_dispatches::reconcile(store.pool(), supervisor)
        .await
        .unwrap();
    let recovered = plans[0].launch_assignment.as_ref().unwrap();
    assert_eq!(recovered.attempt, assignment.attempt);
    assert!(recovered
        .code_bundle
        .as_ref()
        .unwrap()
        .download_url
        .is_empty());
    let mut changed = assignment.clone();
    changed.attempt.as_mut().unwrap().dispatch_token = "different-capability".into();
    assert!(
        kubernetes_dispatches::persist_assignment(store.pool(), supervisor, &changed)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn kubernetes_run_deletion_preserves_cleanup_and_lab_deletion_waits_for_it() {
    let Some(store) = connect_store().await else {
        return;
    };
    let (run_id, worker, supervisor, handle) =
        kubernetes_dispatch(&store, "cleanup-after-run-deletion").await;
    let owner = sqlx::query!(
        "SELECT pool.lab_id, endpoint.enrolled_by_user_id FROM compute_endpoints endpoint \
         JOIN compute_pools pool ON pool.id = endpoint.compute_pool_id WHERE endpoint.id = $1",
        worker.compute_endpoint_id,
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    kubernetes_dispatches::record_resource(store.pool(), supervisor, &worker.dispatch_id, &handle)
        .await
        .unwrap();
    action_tasks::claim_action_task(
        store.pool(),
        None,
        ActionTaskClaim {
            identity: worker.clone(),
            lease_ttl_seconds: 300,
        },
    )
    .await
    .unwrap();
    store
        .commit_attempt_callback(
            |output| output.value.validate("output"),
            &request_id("complete-before-run-deletion"),
            AttemptCallbackCommit {
                identity: AttemptCallbackIdentity {
                    dispatch_id: worker.dispatch_id.clone(),
                    capability: worker.capability.clone(),
                    owner: AttemptCallbackOwner::Action {
                        execution_attempt_id: worker.execution_attempt_id,
                        compute_endpoint_id: worker.compute_endpoint_id,
                        compute_endpoint_backend_id: worker.compute_endpoint_backend_id,
                    },
                },
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: BTreeMap::new(),
                }),
                failure: None,
            },
        )
        .await
        .unwrap();
    store
        .transition_run_status(
            &request_id("complete-run-before-deletion"),
            run_id,
            RunStatus::Running,
            RunStatus::Succeeded,
            None,
        )
        .await
        .unwrap();
    drain_run_policy(&store, run_id).await;
    store
        .delete_run(&request_id("delete-before-cleanup"), run_id)
        .await
        .unwrap();
    let plans = kubernetes_dispatches::reconcile(store.pool(), supervisor)
        .await
        .unwrap();
    assert_eq!(plans.len(), 1);
    assert!(plans[0].cleanup_requested_at.is_some());
    let result = store
        .delete_lab_with_terminal_runs(
            owner.enrolled_by_user_id.unwrap(),
            owner.lab_id,
            chrono::Utc::now(),
        )
        .await;
    assert!(
        matches!(result, Err(StoreError::Conflict(ref message)) if message.contains("Kubernetes Job cleanup"))
    );
    assert!(kubernetes_dispatches::confirm_cleanup(
        store.pool(),
        supervisor,
        &worker.dispatch_id,
        plans[0].job_uid.as_deref()
    )
    .await
    .unwrap());
    store
        .delete_lab_with_terminal_runs(
            owner.enrolled_by_user_id.unwrap(),
            owner.lab_id,
            chrono::Utc::now(),
        )
        .await
        .unwrap();
}

async fn latest_status_event(store: &PgCoreControlStore, run_id: Uuid) -> serde_json::Value {
    sqlx::query_scalar!(
        "SELECT payload FROM events WHERE run_id = $1 AND event_type = 'run_status' ORDER BY run_sequence DESC LIMIT 1",
        run_id,
    )
    .fetch_one(store.pool())
    .await
    .unwrap()
}

#[tokio::test]
async fn typed_block_pause_persists_schema_and_distinguishes_request_ids() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    require_explicit_lab_membership(&store, &seed).await;
    let (run_id, identity, _, _) =
        kubernetes_dispatch_with_secrets(&store, &seed, "typed-pause", &[]).await;
    let schema = serde_json::json!({
        "$defs": { "Rate": { "type": "number" } },
        "type": "object",
        "properties": {
            "lr": { "$ref": "#/$defs/Rate", "exclusiveMinimum": 0 }
        },
        "required": ["lr"]
    });

    let holds = serde_json::json!({"held": {"review_id": Uuid::new_v4()}});
    sqlx::query!(
        "UPDATE runs SET held_nodes = $2 WHERE id = $1",
        run_id,
        holds
    )
    .execute(store.pool())
    .await
    .unwrap();

    let req1 = Uuid::new_v4().to_string();
    let (paused_run_id, outcome) = store
        .request_run_pause_from_attempt(
            identity.clone(),
            &req1,
            Some("review lr"),
            Some(schema.clone()),
        )
        .await
        .expect("typed block pause must commit cleanly");
    assert_eq!(paused_run_id, run_id);
    assert_eq!(outcome.status, RunStatus::Paused);
    assert!(!outcome.idempotent_replay);

    let event_payload = latest_status_event(&store, run_id).await;
    assert_eq!(event_payload["held_nodes"], holds);
    assert_eq!(event_payload.get("pause_input_schema"), Some(&schema));
    assert!(event_payload.get("pause_gate").is_none() || event_payload["pause_gate"].is_null());

    assert_eq!(
        store
            .get_run_api_snapshot(run_id)
            .await
            .unwrap()
            .pause_input_schema
            .as_ref(),
        Some(&schema)
    );
    assert!(matches!(
        store
            .request_run_pause_from_attempt(
                identity.clone(),
                &req1,
                Some("changed"),
                Some(schema.clone())
            )
            .await,
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store
            .request_run_pause_from_attempt(identity.clone(), "another-block", None, None)
            .await,
        Err(StoreError::Conflict(_))
    ));
    // Invalid payload (lr == 0 violates sibling exclusiveMinimum: 0) must fail closed.
    let review = observed_pause(&store, run_id, None).await;
    let decision = |lr| ReviewDecision {
        expected: review.expected.clone(),
        input: Some(serde_json::json!({"lr": lr})),
    };
    let invalid_resume = store
        .resume_run(&Uuid::new_v4().to_string(), run_id, decision(0.0))
        .await;
    assert!(matches!(invalid_resume, Err(StoreError::Validation(_))));

    let resume_key = Uuid::new_v4().to_string();
    let resumed = store
        .resume_run(&resume_key, run_id, decision(0.05))
        .await
        .expect("valid resume payload must succeed");
    assert_eq!(resumed.status, RunStatus::Running);

    assert!(
        store
            .resume_run(&resume_key, run_id, decision(0.05))
            .await
            .unwrap()
            .idempotent_replay
    );
    assert!(matches!(
        store.resume_run(&resume_key, run_id, decision(0.1)).await,
        Err(StoreError::Conflict(_))
    ));

    // Replaying req1 after resolution is a no-op replay, not a second pause.
    let (_, replayed) = store
        .request_run_pause_from_attempt(
            identity.clone(),
            &req1,
            Some("review lr"),
            Some(schema.clone()),
        )
        .await
        .unwrap();
    assert_eq!(replayed.status, RunStatus::Running);
    assert!(replayed.idempotent_replay);

    // JSONB expands the exponent on write. Retrying the original schema must still match.
    let req2 = Uuid::new_v4().to_string();
    let mut schema = schema;
    schema["properties"]["lr"]["exclusiveMinimum"] = serde_json::from_str("1e-7").unwrap();
    let (_, second_pause) = store
        .request_run_pause_from_attempt(
            identity.clone(),
            &req2,
            Some("review lr"),
            Some(schema.clone()),
        )
        .await
        .expect("fresh pause request_id must open a second pause");
    assert_eq!(second_pause.status, RunStatus::Paused);
    assert!(!second_pause.idempotent_replay);
    let (_, retry) = store
        .request_run_pause_from_attempt(
            identity.clone(),
            &req2,
            Some("review lr"),
            Some(schema.clone()),
        )
        .await
        .unwrap();
    assert!(retry.idempotent_replay);
    schema["properties"]["lr"]["exclusiveMinimum"] = serde_json::from_str("2e-7").unwrap();
    assert!(matches!(
        store
            .request_run_pause_from_attempt(
                identity.clone(),
                &req2,
                Some("review lr"),
                Some(schema),
            )
            .await,
        Err(StoreError::Conflict(_))
    ));
    let first_decision = serde_json::json!({"lr": 0.05});
    let second_decision = serde_json::json!({"lr": 0.1});
    assert_eq!(
        store
            .get_block_pause_resolution(identity.execution_attempt_id, &req1)
            .await
            .unwrap(),
        Some(first_decision.clone())
    );
    store
        .resume_run(
            &request_id("second-review"),
            run_id,
            observed_pause(&store, run_id, Some(second_decision.clone())).await,
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .get_block_pause_resolution(identity.execution_attempt_id, &req1)
            .await
            .unwrap(),
        Some(first_decision)
    );
    assert_eq!(
        store
            .get_block_pause_resolution(identity.execution_attempt_id, &req2)
            .await
            .unwrap(),
        Some(second_decision)
    );
    assert!(store
        .get_block_pause_resolution(Uuid::new_v4(), &req1)
        .await
        .is_err());
    assert!(store
        .get_run_api_snapshot(run_id)
        .await
        .unwrap()
        .pause_input_schema
        .is_none());

    store
        .request_run_pause_from_attempt(identity.clone(), "untyped", None, None)
        .await
        .unwrap();
    let untyped = observed_pause(&store, run_id, None).await;
    assert!(matches!(
        store
            .transition_authorized_run_status(
                seed.user_id,
                &request_id("delayed-start"),
                run_id,
                RunStatus::Paused,
                RunStatus::Running,
                "run.start",
            )
            .await,
        Err(StoreError::Conflict(_))
    ));
    store
        .resume_run(&request_id("explicit-resume"), run_id, untyped)
        .await
        .unwrap();
    assert!(store
        .get_block_pause_resolution(identity.execution_attempt_id, "untyped")
        .await
        .unwrap()
        .is_none());
    assert!(
        store
            .request_run_pause_from_attempt(identity.clone(), "untyped", None, None)
            .await
            .unwrap()
            .1
            .idempotent_replay
    );

    let principal = SessionApiPrincipal::Human {
        user_id: seed.user_id,
    };
    let (_, paused) = store
        .pause_authorized_run(&principal, &request_id("sdk-pause"), run_id, None)
        .await
        .unwrap();
    let event = latest_status_event(&store, run_id).await;
    assert_eq!(event["held_nodes"], holds);
    assert_eq!(
        event["pause_review_id"],
        serde_json::json!(paused.pause_review_id)
    );
    store
        .resume_run(
            &request_id("sdk-resume"),
            run_id,
            observed_pause(&store, run_id, None).await,
        )
        .await
        .unwrap();

    sqlx::query!(
        "DELETE FROM lab_members WHERE (lab_id, user_id) IN
        (SELECT lab_id, principal_user_id FROM runs WHERE id = $1)",
        run_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(matches!(
        store
            .request_run_pause_from_attempt(identity, "after-revocation", None, None)
            .await,
        Err(StoreError::Forbidden(_))
    ));
    assert_eq!(
        store.get_run_status(run_id).await.unwrap(),
        RunStatus::Running
    );
}
