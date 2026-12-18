use crate::{
    config::CoreConfig,
    edge::{edge_app, EdgeMiddlewareConfig},
    http::{native_edge_routes, router},
    runtime::{
        serve_worker_gateway, GatewayOptions, RuntimeWorkerGateway, DEFAULT_HEARTBEAT_TIMEOUT,
        DEFAULT_WORKER_DRAIN_GRACE,
    },
};
use athena_core_control_service::store::{authorization::AuthorizationService, PgCoreControlStore};
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::Router;
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

type BoxError = Box<dyn std::error::Error + Send + Sync>;
const SERVER_SHUTDOWN_GRACE: Duration = Duration::from_secs(30);

/// The shared composition body: both edition binaries call this with their
/// EditionExtension. The edition axis lives only in the crate graph.
pub async fn run_with_edition<F>(
    config: std::sync::Arc<CoreConfig>,
    edition_factory: F,
    migrator: &'static sqlx::migrate::Migrator,
) -> Result<(), BoxError>
where
    F: FnOnce(
        Option<PgCoreControlStore>,
        crate::auth::AuthConfig,
        std::sync::Arc<CoreConfig>,
    ) -> crate::edition::EditionExtension,
{
    run_with_edition_inner(config, edition_factory, migrator).await
}

async fn run_with_edition_inner<F>(
    config: std::sync::Arc<CoreConfig>,
    edition_factory: F,
    migrator: &'static sqlx::migrate::Migrator,
) -> Result<(), BoxError>
where
    F: FnOnce(
        Option<PgCoreControlStore>,
        crate::auth::AuthConfig,
        std::sync::Arc<CoreConfig>,
    ) -> crate::edition::EditionExtension,
{
    let auth = config.auth.clone();
    let data_plane = crate::data_plane::DataPlaneState::from_core_config(&config)?;
    crate::data_plane::validate_durable_storage(&data_plane).await?;
    let store = match config.database_url.as_deref() {
        Some(database_url) => {
            let pool = athena_core_control_service::store::pg_pool_options()
                .max_connections(config.db_max_connections)
                .acquire_timeout(config.db_acquire_timeout)
                .connect(database_url)
                .await?;
            // Verify the edition-correct schema before reconciling the
            // deployment-owned installation catalog.
            crate::preflight::run_startup_preflight(&pool, migrator).await?;
            crate::inference_catalog::warn_missing_bootstrap_credentials(
                config.model_bootstrap_file.as_deref(),
                &config.inference,
            )?;
            crate::inference_catalog::reconcile(
                &config.inference,
                &pool,
                config.model_bootstrap_file.as_deref(),
            )
            .await?;
            crate::inference_catalog::verify_catalog(&pool).await?;
            Some(PgCoreControlStore::with_authorization(
                pool,
                AuthorizationService::default(),
            ))
        }
        None => {
            warn!(
                "DATABASE_URL or POSTGRES_* configuration is not set; serving health and metadata routes without durable core-control"
            );
            None
        }
    };
    let shared_pool = store.as_ref().map(|store| store.pool().clone());
    // Edition-owned routes receive the same store, including its policy
    // evaluator, as core routes. This prevents one HTTP surface from silently
    // falling back to a different authorization engine.
    let edition = edition_factory(store.clone(), auth.clone(), config.clone());
    let store = store.map(|store| store.with_team_access(edition.team_access.clone()));
    if let Some(pool) = shared_pool.as_ref() {
        edition
            .limits
            .prepare_startup_policy(pool)
            .await
            .map_err(|error| {
                crate::preflight::PreflightError(format!(
                    "edition startup policy preparation failed: {error}"
                ))
            })?;
    }
    let mut background_tasks = Vec::new();
    let runtime_shutdown = CancellationToken::new();

    // One runtime-plane state for the whole process. Every registry and bounded
    // ingress lives behind an Arc, so endpoint gRPC, the provider-worker
    // gateway, and live fanout share process-local accelerators over durable
    // state.
    let runtime_state = RuntimePlaneState::with_shutdown(runtime_shutdown.clone());

    let response_waiters = crate::endpoint_transport::new_response_waiters();
    let endpoint_gateway = store.as_ref().map(|store| {
        let authority = Arc::new(crate::endpoint_transport::PgEndpointSessionAuthority::new(
            store.clone(),
            runtime_state.clone(),
            auth.clone(),
            config.platform_execution_images.clone(),
            response_waiters.clone(),
        ));
        let durable_sink = Arc::new(crate::endpoint_transport::PgEndpointDurableSink::new(
            store.clone(),
            runtime_state.clone(),
            data_plane.clone(),
            config.platform_execution_images.clone(),
            config.runtime.execution_claim_lease_ttl_seconds,
            edition.limits.clone(),
        ));
        crate::endpoint_transport::EndpointGateway::new(
            authority,
            durable_sink,
            crate::endpoint_transport::EndpointGatewayOptions::default(),
            runtime_state.control_wakeups.clone(),
        )
    });

    let session_fanout = if let Some(store) = store.as_ref() {
        let fanout = crate::session_fanout::SessionStreamFanout::new(
            store.pool().clone(),
            runtime_state.clone(),
        );
        background_tasks.push(fanout.start_listener().await?);
        Some(fanout)
    } else {
        None
    };

    if let Some(store) = store.as_ref() {
        let expired = crate::maintenance::expire_stale_compute_endpoint_runtime_leases(
            store,
            &runtime_state,
            &response_waiters,
        )
        .await?;
        if expired > 0 {
            info!(
                expired_endpoints = expired,
                "retired expired compute endpoint runtime leases at startup"
            );
        }
        background_tasks.extend(crate::endpoint_fabric::spawn_endpoint_fabric(
            store.pool().clone(),
            runtime_state.clone(),
            endpoint_gateway
                .clone()
                .expect("durable endpoint gateway exists with the durable store"),
            response_waiters.clone(),
        ));
        background_tasks.extend(
            crate::live_fanout::start_live_event_fanout(
                store.pool().clone(),
                runtime_state.clone(),
            )
            .await?,
        );
    }

    // Worker gRPC gateway: the tonic-served RuntimeWorkerGateway the stateless
    // Python provider worker dials out to. It shares the same RuntimePlaneState
    // as the native edge so session model-turn deltas publish straight into the
    // session-stream buffer the browser watch pump reads.
    let worker_gateway = RuntimeWorkerGateway::with_options(GatewayOptions {
        worker_token: config.worker_token.clone(),
        heartbeat_timeout: DEFAULT_HEARTBEAT_TIMEOUT,
        shutdown_grace: DEFAULT_WORKER_DRAIN_GRACE,
        echo_selftest: config.worker_echo_selftest,
        session_fanout,
    });

    let tool_application = if let Some(store) = store.as_ref() {
        let launch_services = crate::run_api::launch::RunLaunchServices {
            store: store.clone(),
            runtime: runtime_state.clone(),
            edition: edition.clone(),
            credential_cipher: data_plane.credential_cipher(),
            inference: config.inference.clone(),
            response_waiters: response_waiters.clone(),
            attachment_claim_lease_ttl_seconds: config.runtime.execution_claim_lease_ttl_seconds,
            expansion_safety: config.run_engine.expansion_safety,
        };
        let sessions = crate::session_api::SessionApplication::new(
            store.clone(),
            runtime_state.clone(),
            worker_gateway.clone(),
            data_plane.credential_cipher(),
            config.inference.clone(),
            response_waiters.clone(),
            auth.secret_key.clone(),
            config.runtime.interactive_connection_capacity,
        );
        Some(
            crate::tool_application::ToolApplication::new(
                launch_services,
                auth.clone(),
                Arc::<str>::from(auth.secret_key.clone()),
                sessions,
                config.web_search.clone(),
                config.runtime.session_tool_execution_capacity,
                config.runtime.managed_artifact_upload_url_expiry,
                data_plane.clone(),
                athena_core_control::references::ReferenceUrls::new(&config.frontend_url)
                    .map_err(std::io::Error::other)?,
            )
            .map_err(std::io::Error::other)?,
        )
    } else {
        None
    };

    if let (Some(store), Some(application)) = (store.as_ref(), tool_application.as_ref()) {
        let session_tool_executor = crate::session_tool_executor::SessionToolExecutor::new(
            application.clone(),
            worker_gateway
                .session_fanout()
                .expect("durable tool executor requires session fanout"),
        );
        background_tasks.push(crate::turn_driver::spawn_pending_transcript_scheduler(
            store.pool().clone(),
            worker_gateway.clone(),
            edition.clone(),
            session_tool_executor,
            Some(config.credential_cipher.clone()),
            config.inference.clone(),
            runtime_state.clone(),
            crate::turn_driver::TurnDriverConfig::from(&config.runtime),
        ));
    }

    // Native background clocks that replace main.py's Python loops: the
    // execution-scheduler clock (reconciles due attempt deadlines + wakes
    // progressed labs) and the maintenance clock (stale daemon-reservation
    // expiry). Only with durable core-control.
    if let Some(store) = store.clone() {
        // One-time startup recovery (interrupted runs + stale preparing runs),
        // then claim durable due-run work and start the
        // ongoing scheduler + maintenance clocks.
        let scheduler_config = crate::scheduler::ExecutionSchedulerConfig::from(&config.runtime);
        crate::scheduler::run_startup_recovery(&store, &runtime_state, scheduler_config).await;
        match crate::accounting::reconcile_pending_turn_usage(store.pool(), &edition, 1_000).await {
            Ok((completed, failed)) if completed > 0 || failed > 0 => {
                info!(completed, failed, "startup turn-usage recovery completed")
            }
            Ok(_) => {}
            Err(error) => warn!(error = %error, "startup turn-usage recovery failed"),
        }
        background_tasks.extend(crate::policy_evaluator::spawn_policy_evaluators(
            store.clone(),
            runtime_state.clone(),
            data_plane.credential_cipher(),
        ));
        background_tasks.push(crate::run_engine::spawn_run_coordinator(
            data_plane.clone(),
            store.clone(),
            runtime_state.clone(),
            edition.limits.clone(),
            config.run_engine,
        ));
        background_tasks.push(crate::scheduler::spawn_execution_scheduler(
            store.clone(),
            runtime_state.clone(),
            scheduler_config,
        ));
        background_tasks.push(crate::accounting::spawn_usage_recovery(
            store.pool().clone(),
            edition.clone(),
            runtime_shutdown.clone(),
            config.runtime.usage_recovery_interval,
        ));
        background_tasks.push(crate::storage_cleanup::spawn_storage_cleanup(
            store.clone(),
            data_plane.clone(),
            runtime_shutdown.clone(),
            config.runtime.code_bundle_gc_grace,
        ));
        background_tasks.push(crate::maintenance::spawn_maintenance(
            store,
            runtime_state.clone(),
            response_waiters.clone(),
            runtime_shutdown.clone(),
            crate::maintenance::MaintenanceConfig::from(&config.runtime),
        ));
    }

    if let (Some(start_runtime_tasks), Some(pool)) =
        (edition.start_runtime_tasks.clone(), shared_pool.clone())
    {
        background_tasks.extend(start_runtime_tasks(pool, runtime_shutdown.clone()));
    }

    // Build every listener from the same verified pool and runtime state. No
    // edition task can race a second pool or bypass the shared preflight.
    // The loopback internal listener exposes only health and architecture
    // metadata; authenticated data-plane and endpoint gateway traffic lives on
    // the edge listener.
    let internal_app = router();
    let edge_app = config.edge_bind_addr.map(|_| {
        let native = store
            .clone()
            .map(|store| {
                native_edge_routes(
                    tool_application
                        .clone()
                        .expect("durable tools exist with the durable store"),
                    store,
                    runtime_state.clone(),
                    edition.clone(),
                    worker_gateway.clone(),
                    response_waiters.clone(),
                    auth.clone(),
                    config.runtime_worker_required,
                    config.clone(),
                    data_plane.clone(),
                    endpoint_gateway
                        .clone()
                        .expect("durable endpoint gateway exists with the durable store"),
                )
            })
            .unwrap_or_else(Router::new);
        let native = match edition.extra_routes.clone() {
            Some(extra) => native.merge(extra),
            None => native,
        };
        let middleware_config = EdgeMiddlewareConfig::from_core_config(&config);
        edge_app(native, &middleware_config)
    });

    let listener_shutdown = CancellationToken::new();
    let signal_shutdown = listener_shutdown.clone();
    let signal_task = tokio::spawn(async move {
        shutdown_signal().await;
        info!("shutdown signal received; draining listeners");
        signal_shutdown.cancel();
    });

    let serve_result: Result<(), BoxError> = async {
        info!(
            bind_addr = %config.bind_addr,
            "starting athena Rust control/API backend (internal listener)"
        );
        let internal_listener = TcpListener::bind(config.bind_addr).await?;
        let edge_listener = match (config.edge_bind_addr, edge_app) {
            (Some(edge_addr), Some(edge)) => {
                info!(edge_bind_addr = %edge_addr, "starting athena public edge listener");
                Some((TcpListener::bind(edge_addr).await?, edge))
            }
            _ => None,
        };
        info!(
            worker_grpc_bind_addr = %config.worker_grpc_bind_addr,
            worker_auth = %if config.worker_token.is_some() { "token" } else { "loopback-open" },
            "starting athena runtime worker gateway (gRPC)"
        );

        let internal_shutdown = listener_shutdown.clone();
        let worker_shutdown = listener_shutdown.clone();
        let worker_serve = serve_worker_gateway(
            worker_gateway.clone(),
            config.worker_grpc_bind_addr,
            worker_shutdown,
        );
        let worker_branch = async {
            worker_serve
                .await
                .map_err(|error| Box::new(error) as BoxError)
        };
        let servers = async {
            let internal_serve = axum::serve(internal_listener, internal_app)
                .with_graceful_shutdown(internal_shutdown.cancelled_owned());
            if let Some((edge_listener, edge)) = edge_listener {
                let edge_shutdown = listener_shutdown.clone();
                let edge_serve = axum::serve(
                    edge_listener,
                    edge.into_make_service_with_connect_info::<SocketAddr>(),
                )
                .with_graceful_shutdown(edge_shutdown.cancelled_owned());
                tokio::try_join!(
                    async {
                        internal_serve
                            .await
                            .map_err(|error| Box::new(error) as BoxError)
                    },
                    async {
                        edge_serve
                            .await
                            .map_err(|error| Box::new(error) as BoxError)
                    },
                    worker_branch,
                )?;
            } else {
                tokio::try_join!(
                    async {
                        internal_serve
                            .await
                            .map_err(|error| Box::new(error) as BoxError)
                    },
                    worker_branch,
                )?;
            }
            Ok(())
        };
        tokio::pin!(servers);
        tokio::select! {
            result = &mut servers => result,
            _ = listener_shutdown.cancelled() => {
                match tokio::time::timeout(SERVER_SHUTDOWN_GRACE, &mut servers).await {
                    Ok(result) => result,
                    Err(_) => {
                        warn!(
                            grace_seconds = SERVER_SHUTDOWN_GRACE.as_secs(),
                            "listener drain deadline exceeded; forcing shutdown"
                        );
                        Ok(())
                    }
                }
            }
        }
    }
    .await;

    listener_shutdown.cancel();
    runtime_shutdown.cancel();
    signal_task.abort();
    let _ = signal_task.await;
    stop_background_tasks(background_tasks).await;
    let owned_task_count = runtime_state.drain_owned_tasks(SERVER_SHUTDOWN_GRACE).await;
    if owned_task_count > 0 {
        info!(count = owned_task_count, "dynamic runtime tasks stopped");
    }
    if let Some(pool) = shared_pool {
        pool.close().await;
        info!("database pool closed");
    }
    info!(
        marker = "ATHENA_SHUTDOWN_COMPLETE",
        listener_grace_seconds = SERVER_SHUTDOWN_GRACE.as_secs(),
        background_grace_seconds = SERVER_SHUTDOWN_GRACE.as_secs(),
        result = if serve_result.is_ok() { "ok" } else { "error" },
        "server shutdown complete"
    );
    serve_result
}

async fn stop_background_tasks(tasks: Vec<tokio::task::JoinHandle<()>>) {
    let count = tasks.len();
    let deadline = tokio::time::Instant::now() + SERVER_SHUTDOWN_GRACE;
    while tasks.iter().any(|task| !task.is_finished()) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let unfinished = tasks.iter().filter(|task| !task.is_finished()).count();
    if unfinished > 0 {
        warn!(
            unfinished,
            "background task drain deadline exceeded; aborting"
        );
        for task in &tasks {
            if !task.is_finished() {
                task.abort();
            }
        }
    }
    for task in tasks {
        let _ = task.await;
    }
    if count > 0 {
        info!(count, "background runtime tasks stopped");
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    result = tokio::signal::ctrl_c() => {
                        if let Err(error) = result {
                            warn!(%error, "failed to listen for SIGINT");
                        }
                    }
                    _ = terminate.recv() => {}
                }
            }
            Err(error) => {
                warn!(%error, "failed to listen for SIGTERM");
                if let Err(error) = tokio::signal::ctrl_c().await {
                    warn!(%error, "failed to listen for SIGINT");
                }
            }
        }
    }
    #[cfg(not(unix))]
    if let Err(error) = tokio::signal::ctrl_c().await {
        warn!(%error, "failed to listen for shutdown signal");
    }
}
