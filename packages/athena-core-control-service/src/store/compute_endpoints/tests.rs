use super::*;

fn summary_backend_db_row(
    backend: ExecutionBackend,
    capabilities: Option<athena_core_control::RunnerCapabilities>,
    capability_generation: Option<i64>,
    endpoint_generation: Option<i64>,
) -> ComputeSummaryBackendDbRow {
    ComputeSummaryBackendDbRow {
        id: Uuid::new_v4(),
        compute_endpoint_id: Uuid::new_v4(),
        backend: backend.as_str().to_owned(),
        status: "connected".to_owned(),
        lane_limit: Some(1),
        last_heartbeat_at: Some(Utc::now()),
        disconnected_at: None,
        created_at: Utc::now(),
        runner_capabilities: capabilities
            .map(|value| serde_json::to_value(value).expect("persisted runner capabilities")),
        runner_capabilities_connection_generation: capability_generation,
        endpoint_connection_generation: endpoint_generation,
    }
}

#[test]
fn compute_summary_projects_only_current_generation_runner_capabilities() {
    let docker = athena_core_control::RunnerCapabilities::Docker {
        cpu_millicores: 4_000,
        memory_bytes: 8 * 1024 * 1024 * 1024,
        gpus: vec![athena_core_control::resources::DockerGpuCapability {
            id: "GPU-a".to_owned(),
            accelerator_class: "nvidia-l4".to_owned(),
            memory_bytes: 24 * 1024 * 1024 * 1024,
        }],
    };
    let kubernetes = athena_core_control::RunnerCapabilities::Kubernetes {
        accelerator_profiles: vec![
            athena_core_control::resources::KubernetesAcceleratorProfile {
                name: "l4".to_owned(),
                accelerator_class: "nvidia-l4".to_owned(),
                gpu_memory_bytes: 24 * 1024 * 1024 * 1024,
                default: true,
            },
        ],
    };

    for (backend, capabilities) in [
        (ExecutionBackend::Docker, docker.clone()),
        (ExecutionBackend::Kubernetes, kubernetes.clone()),
    ] {
        let projected = compute_summary_backend_from_db(summary_backend_db_row(
            backend,
            Some(capabilities.clone()),
            Some(7),
            Some(7),
        ))
        .expect("current capabilities");
        assert_eq!(projected.capabilities, Some(capabilities));
    }

    let process = compute_summary_backend_from_db(summary_backend_db_row(
        ExecutionBackend::Process,
        None,
        None,
        Some(7),
    ))
    .expect("process capabilities");
    assert_eq!(
        process.capabilities,
        Some(athena_core_control::RunnerCapabilities::Process)
    );

    let stale = compute_summary_backend_from_db(summary_backend_db_row(
        ExecutionBackend::Docker,
        Some(docker),
        Some(6),
        Some(7),
    ))
    .expect("stale capabilities are omitted");
    assert_eq!(stale.capabilities, None);
}

fn backend(backend: ExecutionBackend, limit: Option<i32>) -> ComputeEndpointBackendRegistration {
    ComputeEndpointBackendRegistration {
        backend,
        lane_limit: limit,
    }
}

#[test]
fn endpoint_capacity_has_one_authoring_only_daemon_shape() {
    assert!(validate_endpoint_capacity("daemon", Some(0), &[]).is_ok());
    assert!(validate_endpoint_capacity(
        "daemon",
        Some(0),
        &[backend(ExecutionBackend::Process, Some(1))]
    )
    .is_err());
    assert!(validate_endpoint_capacity("daemon", Some(1), &[]).is_err());
    assert!(validate_endpoint_capacity("runner", Some(0), &[]).is_err());
    assert!(validate_endpoint_capacity(
        "runner",
        Some(1),
        &[backend(ExecutionBackend::Docker, Some(1))]
    )
    .is_ok());
}
