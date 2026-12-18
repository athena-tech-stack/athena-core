use athena_proto::transport::CURRENT_ENDPOINT_PROTOCOL_REVISION;
mod reconnect;

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};

use athena_core_control::discovery_model::ExecutionBackend as CoreExecutionBackend;
use athena_proto::{
    execution::v1::ExecutionBackend as ProtoExecutionBackend,
    runtime::endpoint::v1::{
        AcceleratorProfile, BackendCapability, EndpointRole, GpuDevice, Hello,
        RepositoryObservation as WireRepositoryObservation, ResourceInventory,
    },
};
use tokio::sync::watch;
use tracing::{info, warn};
use uuid::Uuid;

use crate::{
    control_client::{
        ensure_user_authenticated, BackendDeclaration, ControlClient, ControlClientError,
        EnrollmentRequest, EnrollmentResponse, SessionRepositorySelection,
    },
    credentials::{CredentialPaths, EndpointCredential},
    endpoint_application::{EndpointCommandHandler, EndpointWorkspaceRegistration},
    endpoint_runtime::{
        EndpointRuntime, EndpointRuntimeConfig, EndpointRuntimeError, EndpointRuntimeSnapshot,
    },
    endpoint_transport::{EndpointConnectRequest, EndpointRecoveryState},
    execution::{BackendExecutionConfig, EndpointExecutionConfig, RustEndpointApplication},
    identity::load_or_create_machine_id,
    journal::{EndpointJournal, EndpointRole as JournalEndpointRole},
    lifecycle::ResourceSupervisor,
    profile::{EndpointProfile, InitialLabBootstrap, RunnerProfile},
    runner_capabilities::{
        discover_docker_capabilities, DockerCapabilities, KubernetesAcceleratorProfiles,
    },
    workspace::{self, EnrolledWorkspace, RepositoryObservation},
};

use super::{
    environment_secret, resolve_lab,
    terminal::{BannerStyle, TerminalUi},
    CapacityLimit, CliError, LabResolution, RunnerStartArgs, SyncArgs,
};

pub(super) use reconnect::shutdown_token;
use reconnect::{
    reconnect_action, reconnect_delay, retryable_control_error, wait_or_shutdown, ReconnectAction,
    RECONNECT_STABLE_AFTER,
};

use super::RunnerBackend;

struct SyncPlacementSummary {
    lab_name: String,
    lab_slug: String,
    pool_name: String,
}

struct PendingInitialSessionBootstrap {
    client: ControlClient,
    bootstrap: InitialLabBootstrap,
    repositories: Vec<SessionRepositorySelection>,
}

struct SyncBootstrap<'a> {
    profile: &'a mut EndpointProfile,
    initial_session: Option<PendingInitialSessionBootstrap>,
}

impl SyncBootstrap<'_> {
    fn is_pending(&self) -> bool {
        self.initial_session.is_some()
    }

    async fn complete(&mut self, ui: Option<TerminalUi>) -> Result<(), CliError> {
        let Some(initial_session) = self.initial_session.as_ref() else {
            return Ok(());
        };
        initial_session
            .client
            .append_session_repositories(
                initial_session.bootstrap.lab_id,
                initial_session.bootstrap.initial_session_id,
                &initial_session.bootstrap.attachment_idempotency_key,
                &initial_session.repositories,
            )
            .await?;
        self.profile
            .complete_initial_lab_bootstrap(&initial_session.bootstrap)?;
        let completed = self
            .initial_session
            .take()
            .expect("successful bootstrap retains its pending identity");
        if let Some(ui) = ui {
            ui.banner(
                format!(
                    "Attached {} {} to initial session {}",
                    completed.repositories.len(),
                    if completed.repositories.len() == 1 {
                        "repository"
                    } else {
                        "repositories"
                    },
                    completed.bootstrap.initial_session_id
                ),
                BannerStyle::Success,
            );
        }
        Ok(())
    }
}

enum ConnectedBootstrapOutcome<SessionError, BootstrapError> {
    Completed,
    SessionEnded(Result<(), SessionError>),
    BootstrapFailed(BootstrapError),
}

async fn drive_connected_bootstrap<Session, Bootstrap, SessionError, BootstrapError>(
    mut session: Pin<&mut Session>,
    activation: &mut watch::Receiver<bool>,
    bootstrap: Bootstrap,
) -> ConnectedBootstrapOutcome<SessionError, BootstrapError>
where
    Session: Future<Output = Result<(), SessionError>>,
    Bootstrap: Future<Output = Result<(), BootstrapError>>,
{
    while !*activation.borrow() {
        tokio::select! {
            biased;
            result = session.as_mut() => {
                return ConnectedBootstrapOutcome::SessionEnded(result);
            }
            changed = activation.changed() => {
                if changed.is_err() {
                    return ConnectedBootstrapOutcome::SessionEnded(session.await);
                }
            }
        }
    }

    tokio::pin!(bootstrap);
    tokio::select! {
        biased;
        result = bootstrap.as_mut() => match result {
            Ok(()) => ConnectedBootstrapOutcome::Completed,
            Err(error) => ConnectedBootstrapOutcome::BootstrapFailed(error),
        },
        result = session.as_mut() => ConnectedBootstrapOutcome::SessionEnded(result),
    }
}

pub(super) async fn sync(mut arguments: SyncArgs) -> Result<(), CliError> {
    let paths = CredentialPaths::from_environment()?;
    if arguments.paths.is_empty() {
        arguments.paths.push(PathBuf::from("."));
    }
    let workspace_roots = canonical_workspace_roots(&arguments.paths)?;
    let server = resolve_sync_server(&paths, arguments.server.as_deref(), &workspace_roots)?;
    crate::self_update::before_endpoint_start(&server).await;
    let _clone_ownership = crate::clone_ownership::CloneOwnership::acquire(&workspace_roots)?;
    super::splash::print_for_sync()?;
    let ui = TerminalUi::detect();
    let observed = workspace::inspect_repositories(&workspace_roots).await?;
    let machine_id = load_or_create_machine_id(paths.root())?;
    let compute_token = environment_secret("ATHENA_COMPUTE_TOKEN", arguments.compute_token)
        .map(|token| token.trim().to_owned())
        .filter(|token| !token.is_empty());
    let headless = compute_token.is_some();

    if headless && (arguments.lab.is_some() || arguments.pool.is_some() || arguments.web.is_some())
    {
        return Err(CliError::Invalid(
            "--lab, --pool, and --web cannot be combined with --compute-token; \
             the compute identity determines headless placement"
                .to_owned(),
        ));
    }
    verify_sync_remote_fetch_access(&observed, arguments.limit).await?;

    let mut profile = EndpointProfile::lock(&paths, &server, &workspace_roots)?;
    let default_lab_name = observed
        .first()
        .map(|repository| repository.name.as_str())
        .unwrap_or("workspace");
    let (bootstrap_token, lab_id, pool_ref, initial_lab_bootstrap, placement_summary) =
        match compute_token {
            Some(token) => {
                if profile.pending_initial_lab_bootstrap().is_some() {
                    return Err(CliError::Invalid(
                        "this workspace has an unfinished interactive first-sync bootstrap; \
                     rerun without --compute-token to finish it"
                            .to_owned(),
                    ));
                }
                (token, None, None, None, None)
            }
            None => {
                let credential =
                    ensure_user_authenticated(&paths, &server, arguments.web.as_deref()).await?;
                let workspace_display = workspace_roots
                    .first()
                    .map(|path| path.display().to_string())
                    .unwrap_or_else(|| "workspace".to_owned());
                ui.welcome(credential.email.as_deref(), &workspace_display);
                let client = ControlClient::new(&server, Some(credential.access_token.clone()))?;
                let (lab_id, lab_name, lab_slug, initial_lab_bootstrap) =
                    if let Some(pending) = profile.pending_initial_lab_bootstrap().cloned() {
                        if arguments
                            .lab
                            .as_deref()
                            .is_some_and(|selector| !pending.matches_selector(selector))
                        {
                            return Err(CliError::Invalid(format!(
                                "this workspace is still bootstrapping lab `{}` ({}); \
                             rerun with that lab or omit --lab",
                                pending.lab_name, pending.lab_id
                            )));
                        }
                        (
                            pending.lab_id,
                            pending.lab_name.clone(),
                            pending.lab_slug.clone(),
                            Some(pending),
                        )
                    } else {
                        match resolve_lab(&client, arguments.lab.as_deref(), default_lab_name, &ui)
                            .await?
                        {
                            LabResolution::Existing(lab) => (lab.id, lab.name, lab.slug, None),
                            LabResolution::Create { name } => {
                                if profile.endpoint_id().is_some() {
                                    return Err(CliError::Invalid(
                                        "this workspace profile already belongs to an enrolled \
                                     endpoint and cannot bootstrap another lab"
                                            .to_owned(),
                                    ));
                                }
                                require_initial_session_branches(&observed)?;
                                let created = client.create_lab(&name).await?;
                                let bootstrap = InitialLabBootstrap {
                                    lab_id: created.id,
                                    lab_name: created.name,
                                    lab_slug: created.slug,
                                    initial_session_id: created.initial_session_id,
                                    attachment_idempotency_key: format!(
                                        "athena-sync-initial-session:{}",
                                        Uuid::new_v4()
                                    ),
                                    initial_session_repositories: None,
                                };
                                profile.record_initial_lab_bootstrap(bootstrap.clone())?;
                                ui.banner(
                                    format!(
                                        "Created lab `{}` ({})",
                                        bootstrap.lab_name, bootstrap.lab_id
                                    ),
                                    BannerStyle::Success,
                                );
                                (
                                    bootstrap.lab_id,
                                    bootstrap.lab_name.clone(),
                                    bootstrap.lab_slug.clone(),
                                    Some(bootstrap),
                                )
                            }
                        }
                    };
                let pool_name = arguments
                    .pool
                    .as_deref()
                    .unwrap_or("default")
                    .trim()
                    .to_owned();
                if pool_name.is_empty() {
                    return Err(CliError::Invalid(
                        "--pool must be a non-empty personal compute-pool name".to_owned(),
                    ));
                }
                (
                    credential.access_token,
                    Some(lab_id),
                    Some(athena_proto::json::ProtoJson(
                        athena_proto::execution::v1::ComputePoolRef {
                            scope: athena_proto::execution::v1::ComputePoolScope::Personal as i32,
                            name: pool_name.clone(),
                        },
                    )),
                    initial_lab_bootstrap,
                    Some(SyncPlacementSummary {
                        lab_name,
                        lab_slug,
                        pool_name,
                    }),
                )
            }
        };

    let (launch_id, expected_connection_generation) = profile.begin_launch()?;
    let endpoint_name = arguments
        .name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .unwrap_or(&machine_id)
        .to_owned();
    let process_limit = arguments.limit.as_option();
    let backends = if matches!(arguments.limit, CapacityLimit::Bounded(0)) {
        Vec::new()
    } else {
        vec![BackendDeclaration {
            backend: CoreExecutionBackend::Process,
            limit: process_limit,
        }]
    };
    let request = EnrollmentRequest {
        kubernetes_config: None,
        kind: "daemon".to_owned(),
        launch_id,
        endpoint_instance_id: profile.endpoint_instance_id(),
        expected_connection_generation,
        name: endpoint_name,
        machine_id: machine_id.clone(),
        limit: process_limit,
        backends,
        repositories: observed
            .iter()
            .map(RepositoryObservation::enrollment_declaration)
            .collect(),
        lab_id,
        pool_ref,
    };
    let enrollment_client = ControlClient::new(&server, Some(bootstrap_token))?;
    let enrollment = enrollment_client.enroll(&request).await?;
    profile.accept_enrollment(
        enrollment.endpoint.id,
        enrollment.endpoint.connection_generation,
    )?;
    save_runtime_credential(&paths, &server, &enrollment)?;
    let workspaces =
        workspace::bind_enrollment(&server, enrollment.endpoint.id, &observed, &enrollment)?;
    for repository in &enrollment.repositories {
        ui.binding_banner(format!(
            "{} workspace `{}`",
            if repository.created_workspace {
                "Created"
            } else {
                "Bound"
            },
            repository.workspace_name
        ));
    }
    let initial_session = match initial_lab_bootstrap {
        Some(mut bootstrap) => {
            let repositories = match bootstrap.initial_session_repositories.clone() {
                Some(repositories) => repositories,
                None => {
                    let repositories = initial_session_repositories(&workspaces)?;
                    bootstrap = profile
                        .record_initial_session_repositories(&bootstrap, repositories.clone())?;
                    repositories
                }
            };
            Some(PendingInitialSessionBootstrap {
                client: enrollment_client,
                bootstrap,
                repositories,
            })
        }
        None => None,
    };
    let repositories = wire_repositories(&workspaces);
    let hello = sync_hello(&enrollment, machine_id, repositories.clone())?;
    let state_dir = profile.state_dir().to_owned();

    ui.banner(
        format!(
            "Connected {} `{}` to {} (endpoint {}, generation {})",
            if matches!(arguments.limit, CapacityLimit::Bounded(0)) {
                "authoring-only sync"
            } else {
                "workspace sync"
            },
            enrollment.endpoint.name,
            server,
            enrollment.endpoint.id,
            enrollment.endpoint.connection_generation
        ),
        BannerStyle::Success,
    );
    if let Some(placement) = placement_summary.as_ref() {
        ui.selection_summary(
            &placement.lab_name,
            &placement.lab_slug,
            &placement.pool_name,
        );
    }
    let snapshot = EndpointRuntimeSnapshot {
        repositories,
        ..EndpointRuntimeSnapshot::default()
    };
    // The bootstrap retains the profile lock for the foreground lifetime. The
    // journal adds a second endpoint-state lock before any stream is opened.
    let mut sync_bootstrap = SyncBootstrap {
        profile: &mut profile,
        initial_session,
    };
    run_foreground_endpoint(
        &paths,
        &server,
        state_dir,
        hello,
        JournalEndpointRole::Sync,
        EndpointComposition {
            initial_snapshot: snapshot,
            max_inflight_attempts: arguments.limit.advertised(),
            workspaces,
            docker_host: None,
            kubernetes_target: None,
            kubernetes_namespace: "default".to_owned(),
        },
        Some(&mut sync_bootstrap),
        Some(ui),
    )
    .await
}

pub(super) async fn runner_start(mut arguments: RunnerStartArgs) -> Result<(), CliError> {
    let configuration = arguments
        .config
        .as_deref()
        .map(crate::runner_config::KubernetesRunnerConfig::load)
        .transpose()?;
    if let Some(config) = &configuration {
        crate::endpoint_runtime::readiness::ReadinessFile::clear_previous()?;
        arguments.server = Some(config.server_url.clone());
        arguments.name = Some(config.name.clone());
        arguments.limit = config
            .worker_limit
            .map(CapacityLimit::Bounded)
            .unwrap_or(CapacityLimit::Unbounded);
        arguments.backend = Some(RunnerBackend(CoreExecutionBackend::Kubernetes));
    }
    let paths = CredentialPaths::from_environment()?;
    let server = paths.resolve_server(arguments.server.as_deref())?;
    if configuration.is_none() {
        crate::self_update::before_endpoint_start(&server).await;
    }
    validate_runner_arguments(&arguments)?;
    let compute_token = environment_secret("ATHENA_COMPUTE_TOKEN", arguments.compute_token.take())
        .map(|token| token.trim().to_owned())
        .filter(|token| !token.is_empty())
        .ok_or_else(|| {
            CliError::Invalid(
                "`runner start` requires --compute-token or ATHENA_COMPUTE_TOKEN".to_owned(),
            )
        })?;
    let machine_id = load_or_create_machine_id(paths.root())?;
    let runner_name = arguments
        .name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("runner-{}", &machine_id[..8]));
    let inventory = discover_runner_inventory(&arguments, configuration.as_ref()).await?;
    let mut profile = if let Some(config) = &configuration {
        RunnerProfile::lock_installation(&paths, &server, config.installation_id)?
    } else {
        RunnerProfile::lock(
            &paths,
            &server,
            &runner_profile_scope(&runner_name, &arguments)?,
        )?
    };
    let kubernetes_config = if let Some(config) = &configuration {
        let target = inventory
            .kubernetes_target
            .as_ref()
            .expect("Kubernetes inventory");
        let namespace_uid = target
            .namespace_uid(&config.namespace)
            .await
            .map_err(|error| CliError::Invalid(error.to_string()))?;
        Some(config.installation(target.server.clone(), namespace_uid)?)
    } else {
        None
    };
    let (launch_id, expected_connection_generation) = profile.begin_launch()?;
    let backend = arguments.backend.expect("validated runner backend").0;
    let request = EnrollmentRequest {
        kubernetes_config,
        kind: "runner".to_owned(),
        launch_id,
        endpoint_instance_id: profile.endpoint_instance_id(),
        expected_connection_generation,
        name: runner_name,
        machine_id: machine_id.clone(),
        limit: arguments.limit.as_option(),
        backends: vec![BackendDeclaration {
            backend,
            limit: arguments.limit.as_option(),
        }],
        repositories: Vec::new(),
        lab_id: None,
        pool_ref: None,
    };
    let enrollment_client = ControlClient::new(&server, Some(compute_token))?;
    let enrollment_shutdown = shutdown_token(None);
    let enrollment = loop {
        match enrollment_client.enroll(&request).await {
            Ok(enrollment) => break enrollment,
            Err(ControlClientError::Http {
                failure: Some(failure),
                ..
            }) if configuration.is_some() && failure.code == "supervisor_lease_active" => {
                info!("waiting for the previous Kubernetes supervisor lease");
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(3)) => {},
                    _ = enrollment_shutdown.cancelled() => return Ok(()),
                }
            }
            Err(error) => return Err(error.into()),
        }
    };
    profile.accept_enrollment(
        enrollment.endpoint.id,
        enrollment.endpoint.connection_generation,
    )?;
    save_runtime_credential(&paths, &server, &enrollment)?;
    let hello = runner_hello(
        &enrollment,
        machine_id,
        inventory.docker.as_ref(),
        &inventory.kubernetes,
    )?;
    let state_dir = profile.state_dir().to_owned();
    println!(
        "Connected runner `{}` to {} (endpoint {}, generation {})",
        enrollment.endpoint.name,
        server,
        enrollment.endpoint.id,
        enrollment.endpoint.connection_generation
    );
    let _profile = profile;
    run_foreground_endpoint(
        &paths,
        &server,
        state_dir,
        hello,
        JournalEndpointRole::Runner,
        EndpointComposition {
            initial_snapshot: EndpointRuntimeSnapshot::default(),
            max_inflight_attempts: arguments.limit.advertised(),
            workspaces: Vec::new(),
            docker_host: inventory.docker_host,
            kubernetes_target: inventory.kubernetes_target,
            kubernetes_namespace: configuration
                .as_ref()
                .map(|config| config.namespace.clone())
                .unwrap_or_else(|| "default".into()),
        },
        None,
        None,
    )
    .await
}

fn require_initial_session_branches(
    repositories: &[RepositoryObservation],
) -> Result<(), CliError> {
    if let Some(repository) = repositories.iter().find(|repository| {
        repository
            .current_branch
            .as_deref()
            .is_none_or(|branch| branch.trim().is_empty())
    }) {
        return Err(CliError::Invalid(format!(
            "cannot create the initial session attachment for {}: \
             the checkout is not on a named branch",
            repository.root.display()
        )));
    }
    Ok(())
}

fn initial_session_repositories(
    workspaces: &[EnrolledWorkspace],
) -> Result<Vec<SessionRepositorySelection>, CliError> {
    workspaces
        .iter()
        .map(|workspace| {
            let branch_name = workspace
                .current_branch
                .as_deref()
                .map(str::trim)
                .filter(|branch| !branch.is_empty())
                .ok_or_else(|| {
                    CliError::Invalid(format!(
                        "cannot attach {} to the initial session: \
                         the enrolled checkout is not on a named branch",
                        workspace.root.display()
                    ))
                })?;
            Ok(SessionRepositorySelection {
                canonical_ref: workspace.repo_url.clone(),
                branch_name: branch_name.to_owned(),
            })
        })
        .collect()
}

fn canonical_workspace_roots(paths: &[PathBuf]) -> Result<Vec<PathBuf>, CliError> {
    let mut roots = Vec::with_capacity(paths.len());
    for path in paths {
        let root = path.canonicalize()?;
        if !roots.contains(&root) {
            roots.push(root);
        }
    }
    if roots.is_empty() {
        return Err(CliError::Invalid(
            "sync requires at least one workspace root".to_owned(),
        ));
    }
    Ok(roots)
}

fn resolve_sync_server(
    paths: &CredentialPaths,
    explicit: Option<&str>,
    workspaces: &[PathBuf],
) -> Result<String, CliError> {
    if explicit.is_some() || std::env::var_os("ATHENA_SERVER_URL").is_some() {
        return Ok(paths.resolve_server(explicit)?);
    }
    let mut bound_servers = BTreeSet::new();
    for workspace in workspaces {
        if let Some(server) = workspace::read_workspace_server(workspace)? {
            bound_servers.insert(crate::credentials::normalize_server_url(&server)?);
        }
    }
    match bound_servers.len() {
        0 => Ok(paths.resolve_server(None)?),
        1 => Ok(bound_servers.into_iter().next().expect("one bound server")),
        _ => Err(CliError::Invalid(
            "workspace set is already bound to more than one server; pass --server explicitly \
             only after resolving the conflicting bindings"
                .to_owned(),
        )),
    }
}

fn save_runtime_credential(
    paths: &CredentialPaths,
    server: &str,
    enrollment: &EnrollmentResponse,
) -> Result<(), CliError> {
    paths.save_endpoint(
        &enrollment.endpoint.id.to_string(),
        EndpointCredential {
            server_url: server.to_owned(),
            access_token: enrollment.runtime_auth.access_token.clone(),
            refresh_token: enrollment.runtime_auth.refresh_token.clone(),
        },
    )?;
    Ok(())
}

async fn verify_sync_remote_fetch_access(
    observed: &[RepositoryObservation],
    limit: CapacityLimit,
) -> Result<(), CliError> {
    if matches!(limit, CapacityLimit::Bounded(0)) {
        return Ok(());
    }
    let cancellation = tokio_util::sync::CancellationToken::new();
    for repository in observed {
        crate::endpoint_application::verify_remote_fetch_access(
            &repository.root,
            &repository.canonical_remote_name,
            &repository.git_remote,
            &cancellation,
        )
        .await?;
    }
    Ok(())
}

fn wire_repositories(workspaces: &[EnrolledWorkspace]) -> Vec<WireRepositoryObservation> {
    workspaces
        .iter()
        .map(|workspace| WireRepositoryObservation {
            workspace_id: workspace.workspace_id.to_string(),
            local_path: workspace.root.display().to_string(),
            repo_url: Some(workspace.repo_url.clone()),
            canonical_remote_name: Some(workspace.canonical_remote_name.clone()),
            current_branch: workspace.current_branch.clone(),
            last_commit_sha: workspace.last_commit_sha.clone(),
            is_dirty: workspace.is_dirty,
        })
        .collect()
}

fn sync_hello(
    enrollment: &EnrollmentResponse,
    machine_id: String,
    repositories: Vec<WireRepositoryObservation>,
) -> Result<Hello, CliError> {
    if enrollment.endpoint.backends.len() > 1 {
        return Err(CliError::Invalid(
            "sync enrollment returned more than one backend".to_owned(),
        ));
    }
    let backend = match enrollment.endpoint.backends.first() {
        None => None,
        Some(backend) => {
            if backend.backend != CoreExecutionBackend::Process {
                return Err(CliError::Invalid(format!(
                    "sync enrollment returned unsupported backend `{}`",
                    backend.backend.as_str()
                )));
            }
            Some(BackendCapability {
                compute_endpoint_backend_id: backend.id.to_string(),
                backend: ProtoExecutionBackend::Process as i32,
                lane_limit: backend.limit,
                resources: Some(ResourceInventory {
                    cpu_millis: 0,
                    memory_bytes: 0,
                    gpus: Vec::new(),
                    accelerator_profiles: Vec::new(),
                }),
            })
        }
    };
    Ok(base_hello(
        enrollment,
        machine_id,
        EndpointRole::Sync,
        backend,
        repositories,
    ))
}

fn runner_hello(
    enrollment: &EnrollmentResponse,
    machine_id: String,
    docker: Option<&DockerCapabilities>,
    kubernetes: &KubernetesAcceleratorProfiles,
) -> Result<Hello, CliError> {
    if enrollment.endpoint.backends.len() != 1 {
        return Err(CliError::Invalid(
            "runner enrollment must return exactly one backend".to_owned(),
        ));
    }
    let backend = &enrollment.endpoint.backends[0];
    let (backend_kind, resources) = match backend.backend {
        CoreExecutionBackend::Docker => {
            let docker = docker.ok_or_else(|| {
                CliError::Invalid(
                    "enrollment returned Docker without discovered Docker capacity".to_owned(),
                )
            })?;
            (
                ProtoExecutionBackend::Docker,
                ResourceInventory {
                    cpu_millis: docker.cpu_millis,
                    memory_bytes: docker.memory_bytes,
                    gpus: docker
                        .gpus
                        .iter()
                        .map(|gpu| GpuDevice {
                            device_id: gpu.device_id.clone(),
                            memory_bytes: gpu.memory_bytes,
                            accelerator_class: gpu.accelerator_class.clone(),
                        })
                        .collect(),
                    accelerator_profiles: Vec::new(),
                },
            )
        }
        CoreExecutionBackend::Kubernetes => (
            ProtoExecutionBackend::Kubernetes,
            ResourceInventory {
                cpu_millis: 0,
                memory_bytes: 0,
                gpus: Vec::new(),
                // Node selectors, resource names, and tolerations remain
                // endpoint-local. Only canonical matcher inputs cross the
                // server boundary.
                accelerator_profiles: kubernetes
                    .profiles
                    .iter()
                    .map(|profile| AcceleratorProfile {
                        name: profile.name.clone(),
                        accelerator_class: profile.accelerator_class.clone(),
                        gpu_memory_bytes: profile.gpu_memory_bytes,
                        default: profile.default,
                    })
                    .collect(),
            },
        ),
        other => {
            return Err(CliError::Invalid(format!(
                "runner enrollment returned unsupported backend `{}`",
                other.as_str()
            )))
        }
    };
    let capability = BackendCapability {
        compute_endpoint_backend_id: backend.id.to_string(),
        backend: backend_kind as i32,
        lane_limit: backend.limit,
        resources: Some(resources),
    };
    Ok(base_hello(
        enrollment,
        machine_id,
        EndpointRole::Runner,
        Some(capability),
        Vec::new(),
    ))
}

fn base_hello(
    enrollment: &EnrollmentResponse,
    machine_id: String,
    role: EndpointRole,
    backend: Option<BackendCapability>,
    repositories: Vec<WireRepositoryObservation>,
) -> Hello {
    Hello {
        compute_endpoint_id: enrollment.endpoint.id.to_string(),
        machine_id,
        connection_generation: enrollment.endpoint.connection_generation,
        role: role as i32,
        endpoint_version: env!("CARGO_PKG_VERSION").to_owned(),
        protocol_revision: CURRENT_ENDPOINT_PROTOCOL_REVISION as i32,
        backend,
        repositories,
        authoring_contexts: Vec::new(),
    }
}

fn validate_runner_arguments(arguments: &RunnerStartArgs) -> Result<(), CliError> {
    if matches!(arguments.limit, CapacityLimit::Bounded(0)) {
        return Err(CliError::Invalid(
            "runner --limit must be positive or 'none'".to_owned(),
        ));
    }
    let Some(backend) = arguments.backend else {
        return Err(CliError::Invalid(
            "runner requires --backend or --config".to_owned(),
        ));
    };
    if (backend.0 == CoreExecutionBackend::Kubernetes) != arguments.config.is_some() {
        return Err(CliError::Invalid(
            "Kubernetes runners require --config with a stable installation identity".to_owned(),
        ));
    }
    Ok(())
}

async fn discover_runner_inventory(
    arguments: &RunnerStartArgs,
    configuration: Option<&crate::runner_config::KubernetesRunnerConfig>,
) -> Result<RunnerInventory, CliError> {
    let backend = arguments.backend.expect("validated runner backend").0;
    let docker = if backend == CoreExecutionBackend::Docker {
        Some(discover_docker_capabilities().await?)
    } else {
        None
    };
    let kubernetes = configuration
        .map(|config| config.profiles.clone())
        .unwrap_or_default();
    Ok(RunnerInventory {
        kubernetes_target: if backend == CoreExecutionBackend::Kubernetes {
            Some(
                crate::kubernetes::KubernetesTarget::resolve(std::path::Path::new("kubectl"))
                    .await
                    .map_err(|error| CliError::Invalid(error.to_string()))?,
            )
        } else {
            None
        },
        docker_host: docker.as_ref().map(|discovery| discovery.host.clone()),
        docker: docker.map(|discovery| discovery.capabilities),
        kubernetes,
    })
}

struct RunnerInventory {
    kubernetes_target: Option<crate::kubernetes::KubernetesTarget>,
    docker_host: Option<String>,
    docker: Option<DockerCapabilities>,
    kubernetes: KubernetesAcceleratorProfiles,
}

fn runner_profile_scope(
    runner_name: &str,
    arguments: &RunnerStartArgs,
) -> Result<String, CliError> {
    let backend = arguments.backend.expect("validated runner backend").0;
    let limit = arguments
        .limit
        .as_option()
        .map(|value| value.to_string())
        .unwrap_or_else(|| "none".to_owned());
    Ok(format!(
        "{runner_name}|{}={limit}|{limit}|default|",
        backend.as_str(),
    ))
}

struct EndpointComposition {
    kubernetes_target: Option<crate::kubernetes::KubernetesTarget>,
    initial_snapshot: EndpointRuntimeSnapshot,
    max_inflight_attempts: u32,
    workspaces: Vec<EnrolledWorkspace>,
    docker_host: Option<String>,
    kubernetes_namespace: String,
}

async fn run_foreground_endpoint(
    paths: &CredentialPaths,
    server: &str,
    state_dir: PathBuf,
    mut hello: Hello,
    role: JournalEndpointRole,
    composition: EndpointComposition,
    mut sync_bootstrap: Option<&mut SyncBootstrap<'_>>,
    ui: Option<TerminalUi>,
) -> Result<(), CliError> {
    let endpoint_id = Uuid::parse_str(&hello.compute_endpoint_id)
        .map_err(|_| CliError::Invalid("enrollment endpoint id is invalid".to_owned()))?;
    let credential = paths
        .endpoint(&endpoint_id.to_string())?
        .ok_or_else(|| CliError::Invalid("runtime credentials are missing".to_owned()))?;
    if credential.server_url != server {
        return Err(CliError::Invalid(
            "runtime credential belongs to another server".to_owned(),
        ));
    }
    let control_client = ControlClient::new(server, Some(credential.access_token.clone()))?;
    let journal = EndpointJournal::open(&state_dir)?;
    let state_dir = state_dir.canonicalize()?;
    let supervisor = ResourceSupervisor::new(journal.clone(), composition.docker_host.clone())
        .with_kubernetes_target(composition.kubernetes_target);
    let shutdown = shutdown_token(ui);
    let command_handler = if composition.workspaces.is_empty() {
        None
    } else {
        let registrations = composition
            .workspaces
            .iter()
            .map(EndpointWorkspaceRegistration::from)
            .collect::<Vec<_>>();
        Some(Arc::new(
            EndpointCommandHandler::new(
                endpoint_id.to_string(),
                registrations,
                control_client.clone(),
                shutdown.child_token(),
                supervisor.clone(),
            )
            .map_err(|error| {
                CliError::Invalid(format!(
                    "workspace endpoint application could not start: {error}"
                ))
            })?,
        ))
    };
    if let Some(commands) = &command_handler {
        commands
            .recover_image_worktrees()
            .await
            .map_err(|error| CliError::Invalid(format!("image build recovery failed: {error}")))?;
        commands
            .reconcile_process_sessions()
            .await
            .map_err(|error| {
                CliError::Invalid(format!(
                    "workspace process-session recovery failed: {error}"
                ))
            })?;
    }
    let mut workspace_snapshot = composition.initial_snapshot;
    if let Some(commands) = &command_handler {
        workspace_snapshot = commands.snapshot(&shutdown).await.map_err(|error| {
            CliError::Invalid(format!(
                "workspace endpoint snapshot could not be produced: {error}"
            ))
        })?;
        hello.repositories = workspace_snapshot.repositories.clone();
        hello.authoring_contexts = workspace_snapshot.authoring_contexts.clone();
    }
    let backends = execution_backends(&hello)?;
    // Successful wakes share one status; the journal owns delivery. A failure
    // stays in that status until the runtime stops the endpoint.
    let (terminal_event_tx, terminal_events) = watch::channel(Ok(()));
    let application = RustEndpointApplication::new(
        EndpointExecutionConfig {
            compute_endpoint_id: endpoint_id.to_string(),
            connection_generation: hello.connection_generation,
            endpoint_version: hello.endpoint_version.clone(),
            server_endpoint: server.to_owned(),
            state_dir: state_dir.clone(),
            max_inflight_attempts: composition.max_inflight_attempts,
            backends,
            docker_host: composition.docker_host,
            kubernetes_namespace: composition.kubernetes_namespace,
        },
        command_handler,
        journal.clone(),
        supervisor.clone(),
        workspace_snapshot,
        terminal_event_tx,
    )
    .map_err(|error| {
        CliError::Invalid(format!(
            "Rust endpoint application could not start: {error}"
        ))
    })?;
    let mut runtime = EndpointRuntime::new(journal, application.clone(), terminal_events);
    let boot_id = Uuid::new_v4();
    let mut failures = 0_u32;
    let mut auth_refresh_failures = 0_u32;
    let mut refresh_required = false;
    let mut runtime_drained = false;
    let mut terminal_error = None;

    if let Some(ui) = ui {
        ui.running();
    }

    loop {
        if shutdown.is_cancelled() {
            break;
        }
        // Credential refresh can retry without entering run_session. Reporting
        // failures must still stop the endpoint while its transport is offline.
        if let Err(error) = runtime.check_terminal_reporting() {
            terminal_error = Some(CliError::from(error));
            break;
        }
        if refresh_required {
            match refresh_runtime_credential(paths, server, endpoint_id).await {
                Ok(()) => {
                    refresh_required = false;
                    failures = 0;
                }
                Err(error) if retryable_control_error(&error) => {
                    failures = failures.saturating_add(1);
                    let delay = reconnect_delay(failures, boot_id);
                    warn!(%error, ?delay, "endpoint credential refresh will retry");
                    if wait_or_shutdown(delay, &shutdown).await {
                        break;
                    }
                    continue;
                }
                Err(error) => {
                    terminal_error = Some(CliError::from(error));
                    break;
                }
            }
        }
        let credential = match paths.endpoint(&endpoint_id.to_string()) {
            Ok(Some(credential)) => credential,
            Ok(None) => {
                terminal_error = Some(CliError::Invalid(format!(
                    "runtime credentials for endpoint {endpoint_id} are missing"
                )));
                break;
            }
            Err(error) => {
                terminal_error = Some(CliError::from(error));
                break;
            }
        };
        if credential.server_url != server {
            terminal_error = Some(CliError::Invalid(
                "runtime credential belongs to another server".to_owned(),
            ));
            break;
        }
        control_client.set_bearer_token(credential.access_token.clone());
        let connect = EndpointConnectRequest {
            gateway_uri: server.to_owned(),
            access_token: credential.access_token,
            hello: hello.clone(),
            recovery: EndpointRecoveryState {
                snapshot_id: Uuid::new_v4().to_string(),
                active_attempts: Vec::new(),
                commands: Vec::new(),
                unacked_attempt_event_ids: Vec::new(),
            },
        };
        let bootstrap_pending = sync_bootstrap
            .as_ref()
            .is_some_and(|bootstrap| bootstrap.is_pending());
        let (activation_tx, mut activation_rx) = watch::channel(false);
        let config = EndpointRuntimeConfig::with_defaults(connect, boot_id, role.clone());
        let config = if bootstrap_pending {
            config.notify_activation(activation_tx)
        } else {
            config
        };
        let connected_at = Instant::now();
        let mut session = Box::pin(runtime.run_session(config, shutdown.clone()));
        let session_result = if bootstrap_pending {
            let bootstrap = sync_bootstrap
                .as_mut()
                .expect("pending bootstrap has a sync owner")
                .complete(ui);
            match drive_connected_bootstrap(session.as_mut(), &mut activation_rx, bootstrap).await {
                ConnectedBootstrapOutcome::Completed => session.await,
                ConnectedBootstrapOutcome::SessionEnded(result) => result,
                ConnectedBootstrapOutcome::BootstrapFailed(error) => {
                    terminal_error = Some(error);
                    shutdown.cancel();
                    match session.await {
                        Ok(()) => runtime_drained = true,
                        Err(drain_error) => {
                            warn!(%drain_error, "endpoint stream failed while bootstrap error was draining");
                        }
                    }
                    break;
                }
            }
        } else {
            session.await
        };
        match session_result {
            Ok(()) => {
                runtime_drained = true;
                break;
            }
            Err(EndpointRuntimeError::ShutdownRequested) => break,
            Err(EndpointRuntimeError::CredentialRefreshRequired { .. }) => {
                refresh_required = true;
                auth_refresh_failures = if connected_at.elapsed() >= RECONNECT_STABLE_AFTER {
                    1
                } else {
                    auth_refresh_failures.saturating_add(1)
                };
                if auth_refresh_failures > 1 {
                    let delay = reconnect_delay(auth_refresh_failures - 1, boot_id);
                    warn!(
                        ?delay,
                        "endpoint credential refresh repeated rapidly; backing off"
                    );
                    if wait_or_shutdown(delay, &shutdown).await {
                        break;
                    }
                }
                continue;
            }
            Err(error) if shutdown.is_cancelled() => {
                warn!(%error, "endpoint stream ended while shutdown was requested");
                break;
            }
            Err(error) => match reconnect_action(&error) {
                ReconnectAction::Refresh => {
                    refresh_required = true;
                    auth_refresh_failures = if connected_at.elapsed() >= RECONNECT_STABLE_AFTER {
                        1
                    } else {
                        auth_refresh_failures.saturating_add(1)
                    };
                    if auth_refresh_failures > 1 {
                        let delay = reconnect_delay(auth_refresh_failures - 1, boot_id);
                        warn!(
                            %error,
                            ?delay,
                            "endpoint transport remained unauthenticated after credential refresh; backing off"
                        );
                        if wait_or_shutdown(delay, &shutdown).await {
                            break;
                        }
                    }
                }
                ReconnectAction::Retry => {
                    auth_refresh_failures = 0;
                    failures = if connected_at.elapsed() >= RECONNECT_STABLE_AFTER {
                        1
                    } else {
                        failures.saturating_add(1)
                    };
                    let delay = reconnect_delay(failures, boot_id);
                    warn!(%error, ?delay, "endpoint transport will reconnect");
                    if wait_or_shutdown(delay, &shutdown).await {
                        break;
                    }
                }
                ReconnectAction::Fatal => {
                    terminal_error = Some(CliError::from(error));
                    break;
                }
            },
        }
    }

    if !runtime_drained {
        let drain_grace = Duration::from_secs(30);
        if let Err(error) = runtime.drain_application(drain_grace).await {
            let error = CliError::from(error);
            if terminal_error.is_none() {
                terminal_error = Some(error);
            } else {
                warn!(%error, "endpoint drain also failed");
            }
        }
    }
    match paths.endpoint(&endpoint_id.to_string()) {
        Ok(Some(credential)) => {
            if let Ok(client) = ControlClient::new(server, Some(credential.access_token)) {
                if let Err(error) = client
                    .disconnect(endpoint_id, hello.connection_generation)
                    .await
                {
                    warn!(%error, "could not confirm endpoint disconnect");
                }
            }
        }
        Ok(None) => {}
        Err(error) => {
            let error = CliError::from(error);
            if terminal_error.is_none() {
                terminal_error = Some(error);
            } else {
                warn!(%error, "endpoint credential cleanup also failed");
            }
        }
    }
    info!(%endpoint_id, "endpoint stopped");
    if let Some(ui) = ui {
        ui.stopped();
    }
    match terminal_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn execution_backends(hello: &Hello) -> Result<BTreeMap<String, BackendExecutionConfig>, CliError> {
    let mut backends = BTreeMap::new();
    for capability in hello.backend.iter() {
        let backend = match ProtoExecutionBackend::try_from(capability.backend).map_err(|_| {
            CliError::Invalid(format!(
                "endpoint backend {} has an invalid execution kind",
                capability.compute_endpoint_backend_id
            ))
        })? {
            ProtoExecutionBackend::Process => CoreExecutionBackend::Process,
            ProtoExecutionBackend::Docker => CoreExecutionBackend::Docker,
            ProtoExecutionBackend::Kubernetes => CoreExecutionBackend::Kubernetes,
            ProtoExecutionBackend::Unspecified => {
                return Err(CliError::Invalid(format!(
                    "endpoint backend {} has no execution kind",
                    capability.compute_endpoint_backend_id
                )))
            }
        };
        let lane_limit = capability.lane_limit.unwrap_or(u32::MAX);
        if lane_limit == 0 {
            return Err(CliError::Invalid(format!(
                "endpoint backend {} has zero lane capacity",
                capability.compute_endpoint_backend_id
            )));
        }
        let previous = backends.insert(
            capability.compute_endpoint_backend_id.clone(),
            BackendExecutionConfig {
                backend,
                lane_limit,
            },
        );
        if previous.is_some() {
            return Err(CliError::Invalid(format!(
                "endpoint backend {} was advertised more than once",
                capability.compute_endpoint_backend_id
            )));
        }
    }
    Ok(backends)
}

async fn refresh_runtime_credential(
    paths: &CredentialPaths,
    server: &str,
    endpoint_id: Uuid,
) -> Result<(), ControlClientError> {
    let credential = paths.endpoint(&endpoint_id.to_string())?.ok_or_else(|| {
        ControlClientError::Authentication("runtime credentials are missing".to_owned())
    })?;
    if credential.server_url != server {
        return Err(ControlClientError::Authentication(
            "runtime credential belongs to another server".to_owned(),
        ));
    }
    let mut client = ControlClient::new(server, Some(credential.access_token))?;
    client.refresh_endpoint(paths, endpoint_id).await?;
    Ok(())
}

#[cfg(test)]
mod tests;
