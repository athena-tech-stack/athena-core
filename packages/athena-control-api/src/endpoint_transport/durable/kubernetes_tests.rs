use super::*;
use athena_core_control::{
    discovery_model::ExecutionBackend, kubernetes::dispatch_job_name, BlockCompletion,
};
use athena_core_control_service::store::{action_tasks, kubernetes_dispatches, ActionTaskClaim};
use athena_proto::runtime::endpoint::v1::{KubernetesResourceCleaned, KubernetesResourceIdentity};

#[tokio::test]
async fn kubernetes_wire_recovery_replays_launch_completion_and_cleanup_without_local_state() {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        return;
    };
    for cancel in [false, true] {
        let (mut sink, mut identity, attempt_id, dispatch, capability, run_id, backend_id, _) =
            failure_fixture(&url).await;
        let pool = sink.store.pool().clone();
        let mut node = xt::leaf("node-a");
        if let athena_core_control::workflow_model::executable::ExecutableNodeKind::Leaf(leaf) =
            &mut node.kind
        {
            leaf.output_names.clear();
            leaf.secrets = vec!["PASSWORD".into(), "CERTIFICATE".into()];
        }
        sqlx::query!(
            "UPDATE execution_attempts SET materialized_node = $2 WHERE id = $1",
            attempt_id,
            serde_json::to_value(node).unwrap()
        )
        .execute(&pool)
        .await
        .unwrap();
        let image = format!("example.test/compute@sha256:{}", "a".repeat(64));
        let config = crate::config::CoreConfig::from_values(
            &[
                ("ENVIRONMENT", "development"),
                ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3"),
                ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "test"),
                (
                    "ATHENA_CREDENTIAL_KEY",
                    "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
                ),
                ("ATHENA_KUBERNETES_MATERIALIZER_IMAGE", image.as_str()),
            ]
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect(),
        )
        .unwrap();
        sink.platform_execution_images = config.platform_execution_images;
        sink.data_plane = crate::data_plane::DataPlaneState::from_pairs(
            [
                ("CODE_BUNDLE_STORE_PROVIDER", "s3"),
                ("CODE_BUNDLE_STORE_S3_BUCKET", "bundles"),
                (
                    "CODE_BUNDLE_STORE_S3_ENDPOINT_URL",
                    "https://storage.example.test",
                ),
                ("CODE_BUNDLE_STORE_S3_ACCESS_KEY_ID", "test"),
                ("CODE_BUNDLE_STORE_S3_SECRET_ACCESS_KEY", "fixture-secret"),
            ]
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect(),
        );
        sqlx::query!("UPDATE compute_endpoints SET kubernetes_config = $2 WHERE id = $1", identity.compute_endpoint_id,
            json!({"cluster":"https://cluster.example", "namespace":"compute", "namespace_uid":Uuid::new_v4()}))
            .execute(&pool).await.unwrap();
        sqlx::query!(
            "UPDATE compute_endpoint_backends SET backend = 'kubernetes' WHERE id = $1",
            backend_id
        )
        .execute(&pool)
        .await
        .unwrap();
        identity.backends = vec![athena_core_control_service::store::compute_endpoints::ComputeEndpointBackendRegistration {
            backend: ExecutionBackend::Kubernetes, lane_limit: Some(1),
        }];
        sqlx::query!("UPDATE execution_attempts SET status = 'dispatched', execution_backend = 'kubernetes', \
            node_environment = $2, code_bundle_ref = $3 WHERE id = $1", attempt_id,
            json!({"executable":["python"], "image":image, "env":{}}),
            json!({"bundle_id":Uuid::new_v4(), "storage_key":"code/bundle", "content_hash":"a".repeat(64), "size_bytes":1, "archive_format":"tar.gz"}))
            .execute(&pool).await.unwrap();
        let job_name = dispatch_job_name(&dispatch);
        sqlx::query!("INSERT INTO kubernetes_dispatches \
            (dispatch_id, execution_attempt_id, compute_endpoint_id, compute_endpoint_backend_id, cluster, namespace, job_name, worker_configuration, placement) \
            VALUES ($1,$2,$3,$4,'https://cluster.example','compute',$5,$6,'{}'::jsonb)",
            dispatch, attempt_id, identity.compute_endpoint_id, backend_id, job_name,
            json!({"env":[{"name":"LOG_LEVEL","value":"info"},{"name":"URL","valueFrom":{"configMapKeyRef":{"name":"application","key":"url"}}}],
                "blockSecrets":{"PASSWORD":{"name":"database","key":"password","asEnv":"DB_PASSWORD"},"CERTIFICATE":{"name":"database","key":"certificate","mountPath":"/etc/app/certificate"}},
                "configFiles":[{"name":"application","key":"settings","mountPath":"/etc/app/settings"}]}))
            .execute(&pool).await.unwrap();

        // Crash after the atomic dispatch claim, before its wire payload was saved.
        let first = sink
            .claim_work(&identity, WorkClaim::default())
            .await
            .unwrap();
        assert!(first.assignments.is_empty());
        assert_eq!(first.kubernetes_dispatches.len(), 1);
        let plan = &first.kubernetes_dispatches[0];
        let fence = plan.attempt.clone().unwrap();
        assert_eq!(fence.dispatch_token, capability.expose());
        assert!(plan.job_uid.is_none());
        let workers = plan.workers.as_ref().unwrap();
        use athena_proto::runtime::endpoint::v1::kubernetes_environment_variable::Source;
        assert_eq!(workers.env[0].source, Some(Source::Value("info".into())));
        assert!(
            matches!(&workers.env[1].source, Some(Source::ConfigMapKeyRef(source)) if source.name == "application" && source.key == "url")
        );
        assert_eq!(workers.block_secrets.len(), 2);
        assert_eq!(
            workers.block_secrets[0].mount_path.as_deref(),
            Some("/etc/app/certificate")
        );
        assert_eq!(
            workers.block_secrets[1].as_env.as_deref(),
            Some("DB_PASSWORD")
        );
        assert_eq!(workers.config_files[0].mount_path, "/etc/app/settings");
        let durable = kubernetes_dispatches::reconcile(&pool, sink.supervisor(&identity).unwrap())
            .await
            .unwrap();
        assert!(durable[0]
            .launch_assignment
            .as_ref()
            .unwrap()
            .code_bundle
            .as_ref()
            .unwrap()
            .download_url
            .is_empty());
        let replay = sink
            .claim_work(&identity, WorkClaim::default())
            .await
            .unwrap();
        assert_eq!(replay.kubernetes_dispatches[0].attempt, plan.attempt);
        assert_eq!(replay.kubernetes_dispatches[0].workers, plan.workers);
        assert!(replay.kubernetes_dispatches[0]
            .assignment
            .as_ref()
            .unwrap()
            .code_bundle
            .as_ref()
            .unwrap()
            .download_url
            .starts_with("https://storage.example.test"));
        let job_uid = Uuid::new_v4().to_string();
        let created = AttemptEvent {
            event_id: Uuid::new_v4().to_string(),
            attempt: Some(fence.clone()),
            event: Some(attempt_event::Event::ResourceCreated(
                AttemptResourceCreated {
                    resource: Some(attempt_resource_created::Resource::Kubernetes(
                        KubernetesResourceIdentity {
                            cluster: plan.cluster.clone(),
                            namespace: plan.namespace.clone(),
                            name: job_name,
                            uid: job_uid.clone(),
                        },
                    )),
                },
            )),
            ..Default::default()
        };
        assert_eq!(
            sink.persist_attempt_event(&identity, created.clone())
                .await
                .unwrap(),
            DurableAckDisposition::Applied
        );
        assert_eq!(
            sink.store.get_attempt(attempt_id).await.unwrap().status,
            AttemptStatus::Dispatched
        );
        let worker = ActionAttemptIdentity {
            execution_attempt_id: attempt_id,
            compute_endpoint_id: identity.compute_endpoint_id,
            compute_endpoint_backend_id: backend_id,
            dispatch_id: dispatch.clone(),
            capability: capability.clone(),
        };
        let handoff = action_tasks::claim_action_task(
            &pool,
            None,
            ActionTaskClaim {
                identity: worker,
                lease_ttl_seconds: 300,
            },
        )
        .await
        .unwrap();

        assert!(handoff.secrets.is_empty());
        assert_eq!(handoff.secret_environment["PASSWORD"], "DB_PASSWORD");
        assert_eq!(handoff.secret_files["CERTIFICATE"], "/etc/app/certificate");

        // Store takeover is tested separately; exercise the transport projection
        // and report fence after the admitted generation has advanced.
        let old = identity.clone();
        identity.connection_generation = 2;
        sqlx::query!(
            "UPDATE compute_endpoints SET connection_generation = 2 WHERE id = $1",
            identity.compute_endpoint_id
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query!(
            "UPDATE execution_attempts SET claimed_connection_generation = 2 WHERE id = $1",
            attempt_id
        )
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(
            sink.persist_attempt_event(&old, created.clone())
                .await
                .unwrap(),
            DurableAckDisposition::StaleRejected
        );
        assert!(sink.release_supervisor(&old).await.is_err());
        let recovered = sink
            .claim_work(&identity, WorkClaim::default())
            .await
            .unwrap();
        assert_eq!(recovered.kubernetes_dispatches[0].workers, plan.workers);
        assert_eq!(
            recovered.kubernetes_dispatches[0].attempt,
            Some(fence.clone())
        );
        assert_eq!(
            recovered.kubernetes_dispatches[0].job_uid,
            Some(job_uid.clone())
        );

        if cancel {
            sink.store
                .request_run_kill(&format!("cancel-{run_id}"), run_id)
                .await
                .unwrap();
        } else {
            let completion = AttemptCallbackCommit {
                identity: AttemptCallbackIdentity {
                    dispatch_id: dispatch.clone(),
                    capability,
                    owner: AttemptCallbackOwner::Action {
                        execution_attempt_id: attempt_id,
                        compute_endpoint_id: identity.compute_endpoint_id,
                        compute_endpoint_backend_id: backend_id,
                    },
                },
                kind: RuntimeCallbackKind::BlockComplete,
                completion: Some(BlockCompletion::Outputs {
                    outputs: Default::default(),
                }),
                failure: None,
            };
            for _ in 0..2 {
                sink.store
                    .commit_attempt_callback(
                        crate::execution_value_delivery::validate_output_projection,
                        &format!("completion-{attempt_id}"),
                        completion.clone(),
                    )
                    .await
                    .unwrap();
            }
        }
        let cleanup = sink
            .claim_work(&identity, WorkClaim::default())
            .await
            .unwrap();
        let cleanup_plan = &cleanup.kubernetes_dispatches[0];
        assert!(cleanup_plan.cleanup && cleanup_plan.assignment.is_none());
        let cleanup_fence = cleanup_plan.attempt.clone().unwrap();
        assert!(cleanup_fence.dispatch_token.is_empty());
        // Failure between committing cancellation and recording physical cleanup
        // leaves the durable record available for the next supervisor's replay.
        if cancel {
            sink.settle_kubernetes_cancellation(&identity, Uuid::new_v4(), &cleanup_fence)
                .await
                .unwrap();
            assert_eq!(
                sink.store.get_attempt(attempt_id).await.unwrap().status,
                AttemptStatus::Killed
            );
            assert_eq!(
                sink.claim_work(&identity, WorkClaim::default())
                    .await
                    .unwrap()
                    .kubernetes_dispatches
                    .len(),
                1
            );
        }
        let cleaned = AttemptEvent {
            event_id: Uuid::new_v4().to_string(),
            attempt: Some(cleanup_fence),
            event: Some(attempt_event::Event::KubernetesResourceCleaned(
                KubernetesResourceCleaned {
                    job_uid: Some(job_uid),
                },
            )),
            ..Default::default()
        };
        for _ in 0..2 {
            assert_eq!(
                sink.persist_attempt_event(&identity, cleaned.clone())
                    .await
                    .unwrap(),
                DurableAckDisposition::Applied
            );
        }
        assert!(sink
            .claim_work(&identity, WorkClaim::default())
            .await
            .unwrap()
            .kubernetes_dispatches
            .is_empty());
        assert_eq!(
            sink.store.get_attempt(attempt_id).await.unwrap().status,
            if cancel {
                AttemptStatus::Killed
            } else {
                AttemptStatus::Succeeded
            }
        );
    }
}
