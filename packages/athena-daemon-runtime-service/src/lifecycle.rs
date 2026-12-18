//! Physical resource ownership and cleanup for the Rust endpoint.

use std::{
    collections::{BTreeMap, HashMap},
    ffi::CString,
    io,
    os::{fd::AsRawFd, unix::process::ExitStatusExt},
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};

use nix::{
    sys::signal::{killpg, Signal},
    unistd::Pid,
};
use serde_json::Value;
use tokio::{io::AsyncWriteExt, process::Command, sync::Mutex};

use crate::journal::{
    EndpointJournal, JournalError, LaunchIntent, ManagedResource, ManagedResourceIdentity,
    ManagedResourceKind, PendingLaunch,
};

mod docker_workspace;
mod process_identity;
mod process_output;

use process_output::ProcessChild;
pub use process_output::ProcessExit;

pub(crate) use process_identity::{
    process_group_id, process_start_id, signal_process_group, validate_process_identity_or_absent,
};

pub(crate) const PROCESS_TERMINATION_GRACE: Duration = Duration::from_secs(1);
pub(crate) const OWNERSHIP_LABEL: &str = "dev.athena/resource-id";

#[derive(Debug, thiserror::Error)]
pub enum LifecycleError {
    #[error("resource process failed: {0}")]
    Io(#[from] io::Error),
    #[error(transparent)]
    Journal(#[from] JournalError),
    #[error("resource identity no longer matches: {0}")]
    StaleIdentity(String),
    #[error("resource command failed: {0}")]
    Command(String),
}

#[derive(Debug, Clone)]
pub struct AttemptIdentity {
    pub run_id: String,
    pub node_id: String,
    pub attempt_id: String,
    pub dispatch_id: String,
    pub compute_endpoint_backend_id: String,
    pub execution_generation: u64,
}

#[derive(Debug, Clone)]
pub struct ProcessLaunch {
    pub executable: PathBuf,
    pub arguments: Vec<String>,
    pub working_directory: PathBuf,
    /// Complete child environment. The parent environment is never inherited.
    pub environment: BTreeMap<String, String>,
}

#[derive(Clone)]
pub struct ResourceSupervisor {
    journal: EndpointJournal,
    children: Arc<Mutex<HashMap<String, (ProcessChild, tokio::sync::watch::Sender<bool>)>>>,
    process_exits: Arc<Mutex<HashMap<String, tokio::sync::watch::Receiver<bool>>>>,
    docker_program: Arc<PathBuf>,
    docker_host: Option<Arc<str>>,
    kubernetes_target: Option<crate::kubernetes::KubernetesTarget>,
}

impl std::fmt::Debug for ResourceSupervisor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ResourceSupervisor")
    }
}

impl ResourceSupervisor {
    pub fn new(journal: EndpointJournal, docker_host: Option<String>) -> Self {
        Self {
            journal,
            children: Arc::new(Mutex::new(HashMap::new())),
            process_exits: Arc::new(Mutex::new(HashMap::new())),
            docker_program: Arc::new(PathBuf::from("docker")),
            docker_host: docker_host.map(Arc::from),
            kubernetes_target: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_docker_program(
        journal: EndpointJournal,
        docker_program: PathBuf,
        docker_host: Option<String>,
    ) -> Self {
        Self {
            journal,
            children: Arc::new(Mutex::new(HashMap::new())),
            process_exits: Arc::new(Mutex::new(HashMap::new())),
            docker_program: Arc::new(docker_program),
            docker_host: docker_host.map(Arc::from),
            kubernetes_target: None,
        }
    }

    pub(crate) fn journal(&self) -> &EndpointJournal {
        &self.journal
    }

    pub(crate) async fn scanner_docker_host(&self) -> Result<String, LifecycleError> {
        match &self.docker_host {
            Some(host) => Ok(host.to_string()),
            None => crate::runner_capabilities::resolve_docker_host(&self.docker_program)
                .await
                .map_err(|error| LifecycleError::Command(error.to_string())),
        }
    }

    pub(crate) fn docker_command(&self, host: &str) -> Command {
        docker_command(&self.docker_program, host)
    }

    pub(crate) fn docker_program(&self) -> &Path {
        &self.docker_program
    }

    pub(crate) async fn begin_scanner_launch(
        &self,
        command_id: &str,
        generation: u64,
        host: String,
    ) -> Result<LaunchIntent, LifecycleError> {
        let resource_id = uuid::Uuid::new_v4().to_string();
        let intent = LaunchIntent {
            resource_name: Some(format!("athena-scanner-{resource_id}")),
            resource_id,
            owner: crate::journal::ResourceOwner::Scanner {
                command_id: command_id.to_owned(),
            },
            execution_generation: generation,
            resource_kind: ManagedResourceKind::Docker,
            docker_host: Some(host),
        };
        self.journal.begin_launch(intent.clone()).await?;
        Ok(intent)
    }

    pub fn with_kubernetes_target(
        mut self,
        target: Option<crate::kubernetes::KubernetesTarget>,
    ) -> Self {
        self.kubernetes_target = target;
        self
    }

    pub(crate) fn require_kubernetes_target(
        &self,
    ) -> Result<&crate::kubernetes::KubernetesTarget, LifecycleError> {
        self.kubernetes_target.as_ref().ok_or_else(|| {
            LifecycleError::StaleIdentity("Kubernetes launch has no resolved target".into())
        })
    }

    pub async fn begin_launch(
        &self,
        attempt: &AttemptIdentity,
        resource_kind: ManagedResourceKind,
        resource_name: Option<String>,
    ) -> Result<LaunchIntent, LifecycleError> {
        let docker_host = match resource_kind {
            ManagedResourceKind::Docker => Some(self.require_docker_host()?.to_owned()),
            ManagedResourceKind::Process => None,
            ManagedResourceKind::Kubernetes => return Err(kubernetes_requires_dispatch_authority()),
        };
        let intent = launch_intent(attempt, resource_kind, resource_name, docker_host);
        self.journal.begin_launch(intent.clone()).await?;
        Ok(intent)
    }

    pub async fn mark_launch_running(&self, resource_id: &str) -> Result<(), LifecycleError> {
        self.journal.mark_launch_running(resource_id).await?;
        Ok(())
    }

    pub async fn spawn_process(
        &self,
        attempt: AttemptIdentity,
        launch: ProcessLaunch,
    ) -> Result<ManagedResource, LifecycleError> {
        validate_launch(&launch)?;
        let (stderr_reader, stderr_writer) = std::os::unix::net::UnixStream::pair()?;
        stderr_reader.set_nonblocking(true)?;
        let stderr = tokio::net::UnixStream::from_std(stderr_reader)?;
        let resource_id = attempt.dispatch_id.clone();
        self.journal
            .begin_launch(launch_intent(
                &attempt,
                ManagedResourceKind::Process,
                None,
                None,
            ))
            .await?;
        let (pid, barrier) = match fork_process(&launch, stderr_writer.as_raw_fd()) {
            Ok(spawned) => spawned,
            Err(error) => {
                let _ = self.journal.mark_launch_cleaned(&resource_id).await;
                return Err(error);
            }
        };
        drop(stderr_writer);
        let process_start_id = match process_start_id(pid).await {
            Ok(identity) => identity,
            Err(error) => {
                reap_unregistered_process(pid, barrier).await;
                let _ = self.journal.mark_launch_cleaned(&resource_id).await;
                return Err(error);
            }
        };
        let process_group_id = match process_group_id(pid).await {
            Ok(group) => group,
            Err(error) => {
                reap_unregistered_process(pid, barrier).await;
                let _ = self.journal.mark_launch_cleaned(&resource_id).await;
                return Err(error);
            }
        };
        if process_group_id != i32::try_from(pid).unwrap_or_default() {
            reap_unregistered_process(pid, barrier).await;
            let _ = self.journal.mark_launch_cleaned(&resource_id).await;
            return Err(LifecycleError::StaleIdentity(format!(
                "pid {pid} did not become its own process group"
            )));
        }
        let resource = ManagedResource {
            resource_id: resource_id.clone(),
            owner: crate::journal::ResourceOwner::Attempt {
                attempt: crate::journal::AttemptResourceOwner {
                    run_id: attempt.run_id,
                    node_id: attempt.node_id,
                    attempt_id: attempt.attempt_id,
                    dispatch_id: attempt.dispatch_id,
                    compute_endpoint_backend_id: attempt.compute_endpoint_backend_id,
                },
            },
            execution_generation: attempt.execution_generation,
            identity: ManagedResourceIdentity::Process {
                pid,
                process_start_id: process_start_id.clone(),
                process_group_id,
            },
        };
        if let Err(error) = self.register_resource(&resource).await {
            reap_unregistered_process(pid, barrier).await;
            let _ = self.journal.mark_launch_cleaned(&resource_id).await;
            return Err(error);
        }
        let (exit_tx, exit_rx) = tokio::sync::watch::channel(false);
        self.process_exits
            .lock()
            .await
            .insert(resource_id.clone(), exit_rx);
        self.children
            .lock()
            .await
            .insert(resource_id.clone(), (ProcessChild { pid, stderr }, exit_tx));
        if let Err(error) = barrier.release() {
            self.children.lock().await.remove(&resource_id);
            self.process_exits.lock().await.remove(&resource_id);
            reap_process_group(pid).await;
            let _ = self.journal.mark_launch_cleaned(&resource_id).await;
            return Err(error);
        }
        if let Err(error) = self.journal.mark_launch_running(&resource_id).await {
            let _ = self.cancel_process(&resource_id, &resource.identity).await;
            return Err(error.into());
        }
        Ok(resource)
    }

    /// Reap a naturally exited child without releasing its durable cleanup
    /// obligation. The execution owner persists the terminal event first,
    /// then calls `cleanup_resource` to retire descendants and the journal.
    pub async fn wait_process_exit(
        &self,
        resource_id: &str,
        secrets: &[String],
    ) -> Result<ProcessExit, LifecycleError> {
        let (child, exit_tx) = self
            .children
            .lock()
            .await
            .remove(resource_id)
            .ok_or_else(|| LifecycleError::StaleIdentity(resource_id.to_owned()))?;
        let result = child.wait(secrets).await;
        let _ = exit_tx.send(true);
        self.process_exits.lock().await.remove(resource_id);
        result
    }

    pub async fn cancel_process(
        &self,
        resource_id: &str,
        identity: &ManagedResourceIdentity,
    ) -> Result<(), LifecycleError> {
        let ManagedResourceIdentity::Process {
            pid,
            process_start_id: expected_start,
            process_group_id: expected_group,
        } = identity
        else {
            return Err(LifecycleError::StaleIdentity(format!(
                "{resource_id} is not a process"
            )));
        };
        // The process-group leader may have exited while grandchildren remain.
        // A live leader must still match its durable start/group identity; an
        // absent leader is safe because the kernel does not reuse its numeric
        // process-group ID while that group still has members.
        validate_process_identity_or_absent(*pid, expected_start, *expected_group).await?;
        signal_process_group(*expected_group, Signal::SIGTERM)?;

        let child = self.children.lock().await.remove(resource_id);
        if let Some((child, exit_tx)) = child {
            if !wait_for_child_until(child.pid, PROCESS_TERMINATION_GRACE).await? {
                validate_process_identity_or_absent(*pid, expected_start, *expected_group).await?;
                signal_process_group(*expected_group, Signal::SIGKILL)?;
                let _ = wait_for_child(child.pid).await;
            }
            let _ = exit_tx.send(true);
            self.process_exits.lock().await.remove(resource_id);
            if !wait_for_process_group_absent(*expected_group, PROCESS_TERMINATION_GRACE).await {
                validate_process_identity_or_absent(*pid, expected_start, *expected_group).await?;
                signal_process_group(*expected_group, Signal::SIGKILL)?;
                let _ =
                    wait_for_process_group_absent(*expected_group, PROCESS_TERMINATION_GRACE).await;
            }
        } else if let Some(mut exit_rx) = {
            let exits = self.process_exits.lock().await;
            exits.get(resource_id).cloned()
        } {
            let exited =
                tokio::time::timeout(PROCESS_TERMINATION_GRACE, exit_rx.wait_for(|done| *done))
                    .await
                    .is_ok();
            if !exited {
                validate_process_identity_or_absent(*pid, expected_start, *expected_group).await?;
                signal_process_group(*expected_group, Signal::SIGKILL)?;
                let _ =
                    tokio::time::timeout(PROCESS_TERMINATION_GRACE, exit_rx.wait_for(|done| *done))
                        .await;
            }
            self.process_exits.lock().await.remove(resource_id);
            if !wait_for_process_group_absent(*expected_group, PROCESS_TERMINATION_GRACE).await {
                validate_process_identity_or_absent(*pid, expected_start, *expected_group).await?;
                signal_process_group(*expected_group, Signal::SIGKILL)?;
                let _ =
                    wait_for_process_group_absent(*expected_group, PROCESS_TERMINATION_GRACE).await;
            }
        } else {
            if !wait_for_process_group_absent(*expected_group, PROCESS_TERMINATION_GRACE).await {
                validate_process_identity_or_absent(*pid, expected_start, *expected_group).await?;
                signal_process_group(*expected_group, Signal::SIGKILL)?;
                let _ =
                    wait_for_process_group_absent(*expected_group, PROCESS_TERMINATION_GRACE).await;
            }
        }
        self.journal.mark_resource_cleaned(resource_id).await?;
        Ok(())
    }

    pub async fn cleanup_pending_launch(
        &self,
        pending: &PendingLaunch,
    ) -> Result<(), LifecycleError> {
        if let Some(resource) = &pending.resource {
            return self.cleanup_resource(resource).await;
        }
        match pending.intent.resource_kind {
            ManagedResourceKind::Process => {}
            ManagedResourceKind::Docker => {
                let name = pending.intent.resource_name.as_deref().ok_or_else(|| {
                    LifecycleError::StaleIdentity(
                        "Docker launch intent omitted its stable name".to_owned(),
                    )
                })?;
                self.cleanup_docker_execution(
                    pending.intent.docker_host.as_deref().ok_or_else(|| {
                        LifecycleError::StaleIdentity(
                            "Docker launch intent omitted its resolved engine host".to_owned(),
                        )
                    })?,
                    name,
                    &format!("{OWNERSHIP_LABEL}={}", pending.intent.resource_id),
                    &pending.intent.owner,
                )
                .await?;
            }
            ManagedResourceKind::Kubernetes => {
                return Err(kubernetes_requires_dispatch_authority());
            }
        }
        self.journal
            .mark_launch_cleaned(&pending.intent.resource_id)
            .await?;
        Ok(())
    }

    pub async fn cleanup_resource(&self, resource: &ManagedResource) -> Result<(), LifecycleError> {
        match &resource.identity {
            ManagedResourceIdentity::Process { .. } => {
                self.cancel_process(&resource.resource_id, &resource.identity)
                    .await
            }
            ManagedResourceIdentity::Docker {
                docker_host,
                container_id,
                ownership_label,
            } => {
                self.cleanup_docker_execution(
                    docker_host,
                    container_id,
                    ownership_label,
                    &resource.owner,
                )
                .await?;
                self.journal
                    .mark_resource_cleaned(&resource.resource_id)
                    .await?;
                Ok(())
            }
            ManagedResourceIdentity::Kubernetes { .. } => {
                Err(kubernetes_requires_dispatch_authority())
            }
        }
    }

    fn require_docker_host(&self) -> Result<&str, LifecycleError> {
        self.docker_host.as_deref().ok_or_else(|| {
            LifecycleError::Command("Docker cleanup omitted its resolved local host".to_owned())
        })
    }

    /// Persist the exact identity used by live execution and failure cleanup.
    pub async fn register_resource(
        &self,
        resource: &ManagedResource,
    ) -> Result<(), LifecycleError> {
        if matches!(
            resource.identity,
            ManagedResourceIdentity::Kubernetes { .. }
        ) {
            return Err(kubernetes_requires_dispatch_authority());
        }
        self.journal.record_resource(resource.clone()).await?;
        Ok(())
    }
}

fn launch_intent(
    attempt: &AttemptIdentity,
    resource_kind: ManagedResourceKind,
    resource_name: Option<String>,
    docker_host: Option<String>,
) -> LaunchIntent {
    LaunchIntent {
        resource_id: attempt.dispatch_id.clone(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: attempt.run_id.clone(),
                node_id: attempt.node_id.clone(),
                attempt_id: attempt.attempt_id.clone(),
                dispatch_id: attempt.dispatch_id.clone(),
                compute_endpoint_backend_id: attempt.compute_endpoint_backend_id.clone(),
            },
        },
        execution_generation: attempt.execution_generation,
        resource_kind,
        resource_name,
        docker_host,
    }
}

struct ProcessStartBarrier {
    write_fd: Option<libc::c_int>,
}

impl ProcessStartBarrier {
    fn release(mut self) -> Result<(), LifecycleError> {
        let write_fd = self
            .write_fd
            .take()
            .expect("process start barrier is released once");
        let byte = [1_u8];
        let written = loop {
            // SAFETY: `write_fd` is the owned write side of the launch gate and
            // `byte` remains valid for the duration of the syscall.
            #[cfg(target_os = "linux")]
            let flags = libc::MSG_NOSIGNAL;
            #[cfg(not(target_os = "linux"))]
            let flags = 0;
            let written = unsafe {
                libc::send(
                    write_fd,
                    byte.as_ptr().cast(),
                    byte.len() as libc::size_t,
                    flags,
                )
            };
            if written == -1 && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break written;
        };
        let write_error = (written != 1).then(io::Error::last_os_error);
        // SAFETY: ownership of the descriptor is consumed by this method.
        unsafe {
            libc::close(write_fd);
        }
        if written == 1 {
            Ok(())
        } else {
            Err(LifecycleError::Io(
                write_error.expect("unsuccessful write captured its error"),
            ))
        }
    }
}

impl Drop for ProcessStartBarrier {
    fn drop(&mut self) {
        if let Some(write_fd) = self.write_fd.take() {
            // SAFETY: this type uniquely owns the descriptor.
            unsafe {
                libc::close(write_fd);
            }
        }
    }
}

fn fork_process(
    launch: &ProcessLaunch,
    stderr_fd: libc::c_int,
) -> Result<(u32, ProcessStartBarrier), LifecycleError> {
    use std::os::unix::ffi::OsStrExt;

    let executable_path = resolve_launch_executable(launch)?;
    let executable = CString::new(executable_path.as_os_str().as_bytes())
        .map_err(|_| LifecycleError::Command("process executable contains NUL".to_owned()))?;
    let working_directory =
        CString::new(launch.working_directory.as_os_str().as_bytes()).map_err(|_| {
            LifecycleError::Command("process working directory contains NUL".to_owned())
        })?;
    let mut arguments = Vec::with_capacity(launch.arguments.len() + 1);
    arguments.push(executable.clone());
    for argument in &launch.arguments {
        arguments
            .push(CString::new(argument.as_bytes()).map_err(|_| {
                LifecycleError::Command("process argument contains NUL".to_owned())
            })?);
    }
    let mut environment = Vec::with_capacity(launch.environment.len());
    for (name, value) in &launch.environment {
        environment.push(
            CString::new(format!("{name}={value}")).map_err(|_| {
                LifecycleError::Command("process environment contains NUL".to_owned())
            })?,
        );
    }
    let mut argv = arguments
        .iter()
        .map(|value| value.as_ptr())
        .collect::<Vec<_>>();
    argv.push(std::ptr::null());
    let mut envp = environment
        .iter()
        .map(|value| value.as_ptr())
        .collect::<Vec<_>>();
    envp.push(std::ptr::null());

    let mut pipe_fds = [-1; 2];
    // A socketpair lets the parent release the child without risking SIGPIPE
    // if the child failed before reaching the barrier.
    // SAFETY: `pipe_fds` points to two writable integers.
    if unsafe { libc::socketpair(libc::AF_UNIX, libc::SOCK_STREAM, 0, pipe_fds.as_mut_ptr()) } == -1
    {
        return Err(LifecycleError::Io(io::Error::last_os_error()));
    }
    #[cfg(target_os = "macos")]
    {
        let enabled: libc::c_int = 1;
        // SAFETY: the option pointer and length describe `enabled`.
        if unsafe {
            libc::setsockopt(
                pipe_fds[1],
                libc::SOL_SOCKET,
                libc::SO_NOSIGPIPE,
                (&enabled as *const libc::c_int).cast(),
                std::mem::size_of_val(&enabled) as libc::socklen_t,
            )
        } == -1
        {
            let error = io::Error::last_os_error();
            // SAFETY: both descriptors are still owned here.
            unsafe {
                libc::close(pipe_fds[0]);
                libc::close(pipe_fds[1]);
            }
            return Err(LifecycleError::Io(error));
        }
    }
    for fd in pipe_fds {
        // SAFETY: both descriptors were returned by `pipe`.
        if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
            let error = io::Error::last_os_error();
            // SAFETY: both descriptors are still owned here.
            unsafe {
                libc::close(pipe_fds[0]);
                libc::close(pipe_fds[1]);
            }
            return Err(LifecycleError::Io(error));
        }
    }
    let dev_null = CString::new("/dev/null").expect("static path has no NUL");
    // SAFETY: the C string is valid and the returned descriptor is checked.
    let null_fd = unsafe { libc::open(dev_null.as_ptr(), libc::O_RDONLY) };
    if null_fd == -1 {
        let error = io::Error::last_os_error();
        // SAFETY: both descriptors are still owned here.
        unsafe {
            libc::close(pipe_fds[0]);
            libc::close(pipe_fds[1]);
        }
        return Err(LifecycleError::Io(error));
    }
    // Capture the exact parent before `fork`; Linux rechecks it after arming
    // PR_SET_PDEATHSIG to close the documented parent-exit race.
    // SAFETY: `getpid` has no preconditions.
    #[cfg(target_os = "linux")]
    let parent_pid = unsafe { libc::getpid() };
    // SAFETY: every child branch operation before `execve` is an
    // async-signal-safe libc syscall over memory prepared above.
    let pid = unsafe { libc::fork() };
    if pid == -1 {
        let error = io::Error::last_os_error();
        // SAFETY: the parent still owns all three descriptors.
        unsafe {
            libc::close(pipe_fds[0]);
            libc::close(pipe_fds[1]);
            libc::close(null_fd);
        }
        return Err(LifecycleError::Io(error));
    }
    if pid == 0 {
        unsafe {
            libc::close(pipe_fds[1]);
            if libc::setpgid(0, 0) == -1 {
                libc::_exit(126);
            }
            #[cfg(target_os = "linux")]
            {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) == -1
                    || libc::getppid() != parent_pid
                {
                    libc::_exit(126);
                }
            }
            if libc::chdir(working_directory.as_ptr()) == -1 {
                libc::_exit(126);
            }
            let mut gate = [0_u8; 1];
            let opened = libc::read(pipe_fds[0], gate.as_mut_ptr().cast(), 1);
            if opened != 1 || gate[0] != 1 {
                libc::_exit(126);
            }
            if libc::dup2(null_fd, libc::STDIN_FILENO) == -1
                || libc::dup2(stderr_fd, libc::STDERR_FILENO) == -1
            {
                libc::_exit(126);
            }
            libc::close(pipe_fds[0]);
            libc::close(null_fd);
            libc::execve(executable.as_ptr(), argv.as_ptr(), envp.as_ptr());
            libc::_exit(127);
        }
    }
    // Establish the group from the parent as well. This removes the scheduling
    // race where the parent could observe the child before its identical
    // child-side `setpgid` call.
    if unsafe { libc::setpgid(pid, pid) } == -1 {
        let error = io::Error::last_os_error();
        // SAFETY: the parent still owns these descriptors and `pid` is its
        // exact child. Closing the gate also prevents an exec if the child is
        // waiting inside the barrier.
        unsafe {
            libc::close(pipe_fds[0]);
            libc::close(pipe_fds[1]);
            libc::close(null_fd);
            libc::kill(pid, libc::SIGKILL);
            libc::waitpid(pid, std::ptr::null_mut(), 0);
        }
        return Err(LifecycleError::Io(error));
    }
    // SAFETY: the parent owns these descriptor ends after `fork`.
    unsafe {
        libc::close(pipe_fds[0]);
        libc::close(null_fd);
    }
    let pid = u32::try_from(pid)
        .map_err(|_| LifecycleError::Command("fork returned an invalid pid".to_owned()))?;
    Ok((
        pid,
        ProcessStartBarrier {
            write_fd: Some(pipe_fds[1]),
        },
    ))
}

fn resolve_launch_executable(launch: &ProcessLaunch) -> Result<PathBuf, LifecycleError> {
    if launch.executable.is_absolute() {
        return Ok(launch.executable.clone());
    }
    if launch.executable.components().count() > 1 {
        return Ok(launch.working_directory.join(&launch.executable));
    }
    let search_path = launch.environment.get("PATH").ok_or_else(|| {
        LifecycleError::Command(
            "process executable is not absolute and the child environment has no PATH".to_owned(),
        )
    })?;
    std::env::split_paths(search_path)
        .map(|directory| directory.join(&launch.executable))
        .find(|candidate| candidate.is_file())
        .ok_or_else(|| {
            LifecycleError::Command(format!(
                "process executable '{}' was not found on the child PATH",
                launch.executable.display()
            ))
        })
}

async fn wait_for_child(pid: u32) -> Result<std::process::ExitStatus, LifecycleError> {
    tokio::task::spawn_blocking(move || {
        let raw_pid = i32::try_from(pid)
            .map_err(|_| LifecycleError::Command("child pid exceeds i32".to_owned()))?;
        let mut status = 0;
        loop {
            // SAFETY: `status` is writable and `raw_pid` is the exact owned child.
            let waited = unsafe { libc::waitpid(raw_pid, &mut status, 0) };
            if waited == raw_pid {
                return Ok(std::process::ExitStatus::from_raw(status));
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(LifecycleError::Io(error));
            }
        }
    })
    .await
    .map_err(|error| LifecycleError::Command(format!("child wait task failed: {error}")))?
}

async fn wait_for_child_until(pid: u32, timeout: Duration) -> Result<bool, LifecycleError> {
    let raw_pid = i32::try_from(pid)
        .map_err(|_| LifecycleError::Command("child pid exceeds i32".to_owned()))?;
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let mut status = 0;
        // SAFETY: `status` is writable and WNOHANG makes this call nonblocking.
        let waited = unsafe { libc::waitpid(raw_pid, &mut status, libc::WNOHANG) };
        if waited == raw_pid {
            return Ok(true);
        }
        if waited == -1 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::ECHILD) {
                return Ok(true);
            }
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(LifecycleError::Io(error));
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(false);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_for_process_group_absent(group: i32, timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        // SAFETY: signal 0 probes whether any process remains in the group
        // without delivering a signal.
        let rc = unsafe { libc::kill(-group, 0) };
        if rc == -1 && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn reap_unregistered_process(pid: u32, barrier: ProcessStartBarrier) {
    drop(barrier);
    reap_process_group(pid).await;
}

async fn reap_process_group(pid: u32) {
    if let Ok(group) = i32::try_from(pid) {
        let _ = killpg(Pid::from_raw(group), Signal::SIGKILL);
    }
    let _ = wait_for_child(pid).await;
}

fn validate_launch(launch: &ProcessLaunch) -> Result<(), LifecycleError> {
    if launch.executable.as_os_str().is_empty() {
        return Err(LifecycleError::Command(
            "process executable must be non-empty".to_owned(),
        ));
    }
    if !launch.working_directory.is_absolute() || !launch.working_directory.is_dir() {
        return Err(LifecycleError::Command(
            "process working directory must be an existing absolute directory".to_owned(),
        ));
    }
    if launch
        .environment
        .keys()
        .any(|key| key.is_empty() || key.contains('=') || key.contains('\0'))
        || launch
            .environment
            .values()
            .any(|value| value.contains('\0'))
        || launch.arguments.iter().any(|value| value.contains('\0'))
    {
        return Err(LifecycleError::Command(
            "process arguments or environment contain an invalid value".to_owned(),
        ));
    }
    Ok(())
}

fn docker_command(program: &Path, host: &str) -> Command {
    let mut command = Command::new(program);
    command
        .args(["--host", host])
        .env_clear()
        .envs(crate::process_environment::host_tool_environment())
        .env_remove("DOCKER_CONTEXT")
        .env_remove("DOCKER_HOST")
        .stdin(Stdio::null())
        .kill_on_drop(true);
    command
}

pub(crate) async fn observe_docker(
    program: &Path,
    host: &str,
    selector: &str,
    expected_owner: &str,
) -> Result<Option<String>, LifecycleError> {
    // Successful typed enumeration proves absence; failed inspection diagnostics never do.
    let listing = docker_command(program, host)
        .args([
            "container",
            "ls",
            "--all",
            "--no-trunc",
            "--format",
            "{{json .}}",
        ])
        .output()
        .await?;
    if !listing.status.success() {
        return Err(LifecycleError::Command(
            "Docker container enumeration failed".into(),
        ));
    }
    let mut found = None;
    for line in listing
        .stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
    {
        let row: Value = serde_json::from_slice(line).map_err(|_| {
            LifecycleError::Command("Docker returned an invalid container listing".into())
        })?;
        let id = row
            .get("ID")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                LifecycleError::Command("Docker container listing omitted identity".into())
            })?;
        let name = row.get("Names").and_then(Value::as_str).ok_or_else(|| {
            LifecycleError::Command("Docker container listing omitted name".into())
        })?;
        if id == selector || name.trim_start_matches('/') == selector {
            if found.replace(id.to_owned()).is_some() {
                return Err(LifecycleError::StaleIdentity(
                    "Docker selector is not unique".into(),
                ));
            }
        }
    }
    let Some(id) = found else {
        return Ok(None);
    };
    let inspect = docker_command(program, host)
        .args(["container", "inspect", "--format", "{{json .}}", &id])
        .output()
        .await?;
    if !inspect.status.success() {
        return Err(LifecycleError::Command(
            "Docker identity inspection failed".into(),
        ));
    }
    let value: Value = serde_json::from_slice(&inspect.stdout).map_err(|_| {
        LifecycleError::Command("Docker returned an invalid container identity".into())
    })?;
    if value.get("Id").and_then(Value::as_str) != Some(id.as_str())
        || value
            .pointer("/Config/Labels/dev.athena~1resource-id")
            .and_then(Value::as_str)
            != Some(expected_owner)
    {
        return Err(LifecycleError::StaleIdentity(
            "Docker container ownership changed".into(),
        ));
    }
    Ok(Some(id))
}

async fn cleanup_docker(
    program: &Path,
    host: &str,
    selector: &str,
    ownership_label: &str,
) -> Result<(), LifecycleError> {
    if host.trim().is_empty() {
        return Err(LifecycleError::StaleIdentity(
            "Docker cleanup omitted its original engine".into(),
        ));
    }
    let (_, owner) = ownership_label
        .split_once('=')
        .filter(|(key, owner)| *key == OWNERSHIP_LABEL && !owner.is_empty())
        .ok_or_else(|| {
            LifecycleError::StaleIdentity("Docker ownership label is not canonical".into())
        })?;
    tokio::time::timeout(Duration::from_secs(10), async {
        let Some(id) = observe_docker(program, host, selector, owner).await? else {
            return Ok(());
        };
        let removed = docker_command(program, host)
            .args(["rm", "--force", &id])
            .output()
            .await?;
        match observe_docker(program, host, selector, owner).await? {
            None => Ok(()),
            Some(current) if current != id => Err(LifecycleError::StaleIdentity(
                "Docker container was replaced during removal".into(),
            )),
            Some(_) => Err(LifecycleError::Command(
                if removed.status.success() {
                    "Docker accepted removal but container absence is unconfirmed"
                } else {
                    "Docker container removal failed"
                }
                .into(),
            )),
        }
    })
    .await
    .map_err(|_| LifecycleError::Command("Docker cleanup timed out; obligation retained".into()))?
}

/// Only the adapter's resource-scoped successful absence result retires a
/// cleanup obligation. Delete acceptance and physical termination are separate.
enum KubernetesJobObservation {
    Absent,
    Present(Value),
}

async fn observe_kubernetes_job(
    program: &Path,
    config: &crate::kubernetes::PinnedKubernetesConfig,
    namespace: &str,
    name: &str,
    expected_uid: Option<&str>,
    resource_id: &str,
) -> Result<KubernetesJobObservation, LifecycleError> {
    let output = tokio::time::timeout(
        Duration::from_secs(15),
        config
            .command(program)
            .args([
                "get",
                "jobs.v1.batch",
                name,
                "-n",
                namespace,
                "--ignore-not-found",
                "-o",
                "json",
                "--request-timeout=10s",
            ])
            .output(),
    )
    .await
    .map_err(|_| LifecycleError::Command("Kubernetes observation timed out".into()))??;
    if !output.status.success() {
        return Err(LifecycleError::Command(format!(
            "Kubernetes observation failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    // kubectl uses the API's typed IsNotFound handling for this exact named
    // object. Failed configuration/authentication can never enter this arm.
    if output.stdout.iter().all(u8::is_ascii_whitespace) {
        return Ok(KubernetesJobObservation::Absent);
    }
    let job: Value = serde_json::from_slice(&output.stdout).map_err(|_| {
        LifecycleError::Command("Kubernetes observation returned invalid Job JSON".into())
    })?;
    crate::kubernetes::validate_job_identity(&job, namespace, name, expected_uid, resource_id)?;
    Ok(KubernetesJobObservation::Present(job))
}

pub(crate) async fn cleanup_kubernetes(
    kubectl_program: &Path,
    target: &crate::kubernetes::KubernetesTarget,
    namespace: &str,
    name: &str,
    expected_uid: &str,
    resource_id: &str,
) -> Result<(), LifecycleError> {
    if namespace.is_empty() || name.is_empty() || name.contains('/') || expected_uid.is_empty() {
        return Err(LifecycleError::StaleIdentity(
            "Kubernetes cleanup identity is incomplete".to_owned(),
        ));
    }
    let config = target.prepare(kubectl_program).await?;
    let job = match observe_kubernetes_job(
        kubectl_program,
        &config,
        namespace,
        name,
        Some(expected_uid),
        resource_id,
    )
    .await?
    {
        KubernetesJobObservation::Absent => return Ok(()),
        KubernetesJobObservation::Present(job) => job,
    };
    let uid = job["metadata"]["uid"].as_str().expect("validated Job UID");
    let uri = format!("/apis/batch/v1/namespaces/{namespace}/jobs/{name}");
    let delete_options = serde_json::to_vec(&serde_json::json!({
        "apiVersion": "v1", "kind": "DeleteOptions", "propagationPolicy": "Foreground",
        "preconditions": {"uid": uid},
    }))
    .expect("delete options serialization");
    let delete = async {
        let mut child = config
            .command(kubectl_program)
            .args(["delete", "--raw", &uri, "-f", "-", "--request-timeout=10s"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        child
            .stdin
            .take()
            .ok_or_else(|| LifecycleError::Command("kubectl stdin was unavailable".into()))?
            .write_all(&delete_options)
            .await?;
        Ok::<_, LifecycleError>(child.wait_with_output().await?)
    };
    let output = tokio::time::timeout(Duration::from_secs(15), delete)
        .await
        .map_err(|_| LifecycleError::Command("Kubernetes deletion outcome is unknown".into()))??;
    // Re-observe even a rejected/lost delete response. A replacement is an
    // identity conflict; a successful DELETE alone is only acceptance.
    loop {
        match observe_kubernetes_job(
            kubectl_program,
            &config,
            namespace,
            name,
            Some(uid),
            resource_id,
        )
        .await?
        {
            KubernetesJobObservation::Absent => return Ok(()),
            KubernetesJobObservation::Present(_) if output.status.success() => {
                // Foreground deletion is asynchronous. The durable cleanup
                // obligation stays unfinished until absence is observed. The
                // caller can cancel this future without losing that obligation.
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            KubernetesJobObservation::Present(_) => {
                return Err(LifecycleError::Command(format!(
                    "Kubernetes UID-conditioned deletion failed: {}",
                    String::from_utf8_lossy(&output.stderr).trim()
                )));
            }
        }
    }
}

fn kubernetes_requires_dispatch_authority() -> LifecycleError {
    LifecycleError::StaleIdentity("Kubernetes resources require server dispatch authority; the local journal cannot launch or delete Jobs".into())
}

#[cfg(test)]
mod tests;
