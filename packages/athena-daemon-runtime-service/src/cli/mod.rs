//! One foreground `athena` CLI for account, workspace, and endpoint lifecycle.
//!
//! The CLI owns bootstrap and reconnect policy. Durable execution, workspace
//! mutation, and discovery behavior remain behind the endpoint application
//! boundary rather than being reimplemented as command-line policy.

mod endpoint;
mod splash;
mod terminal;

use std::{
    env, io,
    path::{Path, PathBuf},
    str::FromStr,
};

use athena_core_control::discovery_model::ExecutionBackend;
use clap::{Parser, Subcommand};
use serde_json::Value;

#[cfg(test)]
use uuid::Uuid;

use crate::{
    control_client::{ensure_user_authenticated, ControlClient, ControlClientError, LabSummary},
    credentials::{normalize_server_url, CredentialError, CredentialPaths},
    endpoint_runtime::EndpointApplicationError,
    runner_capabilities::CapabilityError,
    workspace::{self, WorkspaceError},
};

use terminal::{LabPromptChoice, LabPrompter};

#[derive(Debug, thiserror::Error)]
pub enum CliError {
    #[error(transparent)]
    Control(#[from] ControlClientError),
    #[error(transparent)]
    Credential(#[from] CredentialError),
    #[error(transparent)]
    Workspace(#[from] WorkspaceError),
    #[error(transparent)]
    Profile(#[from] crate::profile::ProfileError),
    #[error(transparent)]
    Journal(#[from] crate::journal::JournalError),
    #[error(transparent)]
    Capability(#[from] CapabilityError),
    #[error(transparent)]
    Runtime(#[from] crate::endpoint_runtime::EndpointRuntimeError),
    #[error(transparent)]
    EndpointApplication(#[from] crate::endpoint_runtime::EndpointApplicationError),
    #[error("CLI I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("invalid command: {0}")]
    Invalid(String),
    #[error("sync cancelled")]
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CapacityLimit {
    Bounded(u32),
    Unbounded,
}

impl CapacityLimit {
    pub(super) fn as_option(self) -> Option<u32> {
        match self {
            Self::Bounded(value) => Some(value),
            Self::Unbounded => None,
        }
    }

    pub(super) fn advertised(self) -> u32 {
        match self {
            Self::Bounded(value) => value,
            Self::Unbounded => u32::MAX,
        }
    }
}

impl FromStr for CapacityLimit {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let raw = raw.trim();
        if raw.eq_ignore_ascii_case("none") {
            return Ok(Self::Unbounded);
        }
        raw.parse::<u32>()
            .map(Self::Bounded)
            .map_err(|_| "expected a non-negative integer or 'none'".to_owned())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RunnerBackend(pub(super) ExecutionBackend);

impl FromStr for RunnerBackend {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let Some(name) =
            ExecutionBackend::parse(raw.trim()).filter(|backend| backend.is_container())
        else {
            return Err(
                "backend must be docker or kubernetes (use --limit for concurrency)".to_owned(),
            );
        };
        Ok(Self(name))
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "athena",
    version,
    about = "Athena CLI and foreground endpoint runtime",
    disable_help_subcommand = true
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Authenticate through a browser login session.
    Login {
        #[arg(short, long)]
        server: Option<String>,
        #[arg(short, long)]
        web: Option<String>,
    },
    /// Remove saved user and endpoint credentials.
    Logout {
        #[arg(short, long)]
        server: Option<String>,
    },
    /// Show the saved account and verify it with the server.
    Whoami {
        #[arg(short, long)]
        server: Option<String>,
    },
    /// List labs visible to the current account.
    Labs {
        #[arg(short, long)]
        server: Option<String>,
    },
    /// Show account and repository status.
    Status {
        #[arg(short = 'd', long, default_value = ".")]
        path: PathBuf,
        #[arg(short, long)]
        server: Option<String>,
    },
    /// Bind trusted local Git workspaces to a lab and run their foreground endpoint.
    Sync(SyncArgs),
    /// Manage workspace-free compute runners.
    Runner {
        #[command(subcommand)]
        command: RunnerCommand,
    },
    #[command(hide = true)]
    MaterializeBundle(MaterializeBundleArgs),
}

#[derive(clap::Args)]
pub(super) struct SyncArgs {
    /// Athena control-plane URL.
    #[arg(short, long)]
    pub(super) server: Option<String>,
    /// Headless enrollment secret; placement comes from its compute identity.
    #[arg(long)]
    pub(super) compute_token: Option<String>,
    /// Target lab id, slug, or exact name. Interactive terminals prompt when omitted.
    #[arg(long)]
    pub(super) lab: Option<String>,
    /// Endpoint display name. Defaults to the stable local machine identity.
    #[arg(short, long)]
    pub(super) name: Option<String>,
    /// Frontend URL override used only for browser authentication.
    #[arg(short, long)]
    pub(super) web: Option<String>,
    /// Personal compute-pool name. Defaults deterministically to `default`.
    #[arg(long)]
    pub(super) pool: Option<String>,
    /// Maximum concurrent local process attempts; use 0 for authoring-only or `none` for unbounded.
    #[arg(long, default_value = "1")]
    pub(super) limit: CapacityLimit,
    /// Git workspace roots. Defaults to the current directory.
    #[arg(value_name = "PATH")]
    pub(super) paths: Vec<PathBuf>,
}

impl std::fmt::Debug for SyncArgs {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SyncArgs")
            .field("server", &self.server)
            .field(
                "compute_token",
                &self.compute_token.as_ref().map(|_| "<redacted>"),
            )
            .field("lab", &self.lab)
            .field("name", &self.name)
            .field("web", &self.web)
            .field("pool", &self.pool)
            .field("limit", &self.limit)
            .field("paths", &self.paths)
            .finish()
    }
}

#[derive(Debug, Subcommand)]
enum RunnerCommand {
    /// Start one foreground Docker/Kubernetes endpoint.
    Start(RunnerStartArgs),
}

#[derive(clap::Args)]
pub(super) struct RunnerStartArgs {
    #[arg(short, long)]
    pub(super) server: Option<String>,
    #[arg(long)]
    pub(super) compute_token: Option<String>,
    #[arg(short, long)]
    pub(super) name: Option<String>,
    /// Single execution backend for this runner (`docker` or `kubernetes`).
    #[arg(long, required_unless_present = "config")]
    pub(super) backend: Option<RunnerBackend>,
    /// Kubernetes installation configuration, normally rendered by Helm.
    #[arg(long, conflicts_with_all = ["server", "name", "backend", "limit"])]
    pub(super) config: Option<PathBuf>,
    /// Maximum concurrent attempts on this runner; positive integer or `none` for unbounded.
    #[arg(long, default_value = "1")]
    pub(super) limit: CapacityLimit,
}

impl std::fmt::Debug for RunnerStartArgs {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RunnerStartArgs")
            .field("server", &self.server)
            .field(
                "compute_token",
                &self.compute_token.as_ref().map(|_| "<redacted>"),
            )
            .field("name", &self.name)
            .field("backend", &self.backend)
            .field("config", &self.config)
            .field("limit", &self.limit)
            .finish()
    }
}

#[derive(Debug, clap::Args)]
struct MaterializeBundleArgs {
    #[arg(long)]
    destination: PathBuf,
    #[arg(long)]
    failure_message_path: PathBuf,
}

pub async fn run() -> Result<(), CliError> {
    let cli = Cli::parse();
    match cli.command {
        None => splash::print()?,
        Some(Command::Login { server, web }) => login(server.as_deref(), web.as_deref()).await?,
        Some(Command::Logout { server }) => logout(server.as_deref())?,
        Some(Command::Whoami { server }) => whoami(server.as_deref()).await?,
        Some(Command::Labs { server }) => labs(server.as_deref()).await?,
        Some(Command::Status { path, server }) => status(&path, server.as_deref()).await?,
        Some(Command::Sync(arguments)) => endpoint::sync(arguments).await?,
        Some(Command::Runner {
            command: RunnerCommand::Start(arguments),
        }) => endpoint::runner_start(arguments).await?,
        Some(Command::MaterializeBundle(arguments)) => {
            materialize_bundle(arguments).await?;
        }
    }
    Ok(())
}

async fn materialize_bundle(arguments: MaterializeBundleArgs) -> Result<(), CliError> {
    let result = materialize_bundle_into(&arguments.destination).await;
    if let Err(error) = &result {
        let secrets = env::var("ATHENA_CODE_BUNDLE_URL")
            .into_iter()
            .collect::<Vec<_>>();
        let failure =
            crate::failure_projection::materializer_failure_message(error.clone(), &secrets);
        // Preserve the producer's classification across the init-container boundary.
        // Diagnostic I/O must never replace the actual materialization error.
        let _ = tokio::fs::write(&arguments.failure_message_path, failure).await;
    }
    result.map_err(CliError::from)
}

async fn materialize_bundle_into(destination: &Path) -> Result<(), EndpointApplicationError> {
    use athena_proto::runtime::endpoint::v1::CodeBundleRef;

    if !destination.is_absolute() {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_assignment",
            "bundle destination must be an absolute path",
        ));
    }
    let required = |name: &str| {
        env::var(name)
            .ok()
            .filter(|value| !value.is_empty() && value.trim() == value)
            .ok_or_else(|| {
                EndpointApplicationError::known_invalid_argument(
                    "invalid_assignment",
                    format!("{name} is required"),
                )
            })
    };
    let size_text = required("ATHENA_CODE_BUNDLE_SIZE_BYTES")?;
    let size_bytes = size_text.parse::<u64>().map_err(|_| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_assignment",
            "ATHENA_CODE_BUNDLE_SIZE_BYTES must be an unsigned integer",
        )
    })?;
    if size_bytes.to_string() != size_text {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_assignment",
            "ATHENA_CODE_BUNDLE_SIZE_BYTES must use canonical decimal spelling",
        ));
    }
    let bundle = CodeBundleRef {
        bundle_id: "kubernetes-materialization".to_owned(),
        storage_key: String::new(),
        content_hash: required("ATHENA_CODE_BUNDLE_SHA256")?,
        size_bytes: Some(size_bytes),
        download_url: required("ATHENA_CODE_BUNDLE_URL")?,
        archive_format: required("ATHENA_CODE_BUNDLE_ARCHIVE_FORMAT")?,
    };
    let archive_path =
        env::temp_dir().join(format!("athena-code-bundle-{}.tar.gz", std::process::id()));
    crate::execution::materialize_code_bundle(
        &bundle,
        &archive_path,
        destination,
        &endpoint::shutdown_token(None),
    )
    .await?;
    Ok(())
}

async fn login(server: Option<&str>, web: Option<&str>) -> Result<(), CliError> {
    let paths = CredentialPaths::from_environment()?;
    let server = paths.resolve_server(server)?;
    let credential = ensure_user_authenticated(&paths, &server, web).await?;
    println!(
        "Logged in{} to {server}",
        credential
            .email
            .as_deref()
            .map(|email| format!(" as {email}"))
            .unwrap_or_default()
    );
    Ok(())
}

fn logout(server: Option<&str>) -> Result<(), CliError> {
    let paths = CredentialPaths::from_environment()?;
    let normalized = server.map(normalize_server_url).transpose()?;
    paths.clear_user(normalized.as_deref())?;
    match normalized {
        Some(server) => println!("Logged out from {server}"),
        None => println!("Logged out from all servers"),
    }
    Ok(())
}

async fn whoami(server: Option<&str>) -> Result<(), CliError> {
    let paths = CredentialPaths::from_environment()?;
    let server = paths.resolve_server(server)?;
    let Some(credential) = paths.user(&server)? else {
        println!("Not logged in\nServer: {server}\nRun `athena login` to authenticate.");
        return Ok(());
    };
    let client = ControlClient::new(&server, Some(credential.access_token))?;
    match client.current_user().await {
        Ok(user) => {
            let email = user
                .get("email")
                .and_then(Value::as_str)
                .unwrap_or("unknown account");
            println!("Logged in as {email}\nServer: {server}");
            Ok(())
        }
        Err(error) if crate::control_client::is_unauthorized(&error) => {
            println!(
                "Saved login is expired or invalid\nServer: {server}\nRun `athena login` to authenticate."
            );
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}

async fn labs(server: Option<&str>) -> Result<(), CliError> {
    let paths = CredentialPaths::from_environment()?;
    let server = paths.resolve_server(server)?;
    let credential = ensure_user_authenticated(&paths, &server, None).await?;
    let client = ControlClient::new(&server, Some(credential.access_token))?;
    let labs = client.list_labs().await?;
    if labs.is_empty() {
        println!("No labs found.");
        return Ok(());
    }
    for lab in labs {
        println!("{}\t{}\t{}", lab.id, lab.slug, lab.name);
    }
    Ok(())
}

async fn status(path: &Path, explicit_server: Option<&str>) -> Result<(), CliError> {
    let paths = CredentialPaths::from_environment()?;
    let workspace = path.canonicalize()?;
    let server = resolve_workspace_server(&paths, explicit_server, &workspace)?;
    let credential = paths.user(&server)?;
    println!("Account");
    println!("  Server: {server}");
    match credential.and_then(|credential| credential.email) {
        Some(email) => println!("  Email:  {email}"),
        None => println!("  Not logged in. Run `athena login`."),
    }
    println!("Workspace");
    println!("  Path:   {}", workspace.display());
    match workspace::inspect_repository(&workspace).await {
        Ok(repository) => {
            println!(
                "  Branch: {}",
                repository.current_branch.as_deref().unwrap_or("detached")
            );
            println!(
                "  Commit: {}{}",
                repository
                    .last_commit_sha
                    .as_deref()
                    .map(|sha| &sha[..sha.len().min(8)])
                    .unwrap_or("N/A"),
                if repository.is_dirty { " (dirty)" } else { "" }
            );
        }
        Err(WorkspaceError::Git(_)) | Err(WorkspaceError::Contract(_)) => {
            println!("  Git:    Not a supported repository root");
        }
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::cli) enum LabResolution {
    Existing(LabSummary),
    Create { name: String },
}

pub(in crate::cli) async fn resolve_lab(
    client: &ControlClient,
    selector: Option<&str>,
    default_name: &str,
    prompter: &dyn LabPrompter,
) -> Result<LabResolution, CliError> {
    // Explicit identity is independent of the user's selected team. The detail
    // endpoint authorizes access; a lookup failure must never create a lab.
    if let Some(lab_id) = selector.and_then(|value| uuid::Uuid::parse_str(value.trim()).ok()) {
        return Ok(LabResolution::Existing(client.get_lab(lab_id).await?));
    }
    let labs = client.list_labs().await?;
    resolve_lab_for_environment(&labs, selector, default_name, prompter)
}

fn resolve_lab_for_environment(
    labs: &[LabSummary],
    selector: Option<&str>,
    default_name: &str,
    prompter: &dyn LabPrompter,
) -> Result<LabResolution, CliError> {
    if selector.is_none() && !labs.is_empty() && prompter.is_interactive() {
        return match prompter.choose_lab(labs)? {
            LabPromptChoice::Existing(selected_id) => labs
                .iter()
                .find(|lab| lab.id == selected_id)
                .cloned()
                .map(LabResolution::Existing)
                .ok_or_else(|| {
                    CliError::Invalid("terminal selected a lab outside the offered list".to_owned())
                }),
            LabPromptChoice::Create => {
                let default_name = default_name.trim();
                if default_name.is_empty() {
                    return Err(CliError::Invalid(
                        "cannot derive a name for the first lab".to_owned(),
                    ));
                }
                let name = prompter.prompt_new_lab_name(default_name)?;
                let name = name.trim();
                if name.is_empty() {
                    return Err(CliError::Invalid(
                        "new lab name must be non-empty".to_owned(),
                    ));
                }
                Ok(LabResolution::Create {
                    name: name.to_owned(),
                })
            }
        };
    }
    resolve_lab_from_list(labs, selector, default_name)
}

fn resolve_lab_from_list(
    labs: &[LabSummary],
    selector: Option<&str>,
    default_name: &str,
) -> Result<LabResolution, CliError> {
    if let Some(raw_selector) = selector {
        let selector = raw_selector.trim();
        if selector.is_empty() {
            return Err(CliError::Invalid(
                "--lab must be a non-empty id, slug, or name".to_owned(),
            ));
        }
        let matches = labs
            .iter()
            .filter(|lab| lab.slug == selector || lab.name == selector)
            .collect::<Vec<_>>();
        return match matches.as_slice() {
            [lab] => Ok(LabResolution::Existing((*lab).clone())),
            [] => Ok(LabResolution::Create {
                name: selector.to_owned(),
            }),
            _ => Err(CliError::Invalid(format!(
                "lab selector `{selector}` is ambiguous; use its id or slug"
            ))),
        };
    }
    match labs {
        [lab] => Ok(LabResolution::Existing(lab.clone())),
        [] => {
            let default_name = default_name.trim();
            if default_name.is_empty() {
                return Err(CliError::Invalid(
                    "cannot derive a name for the first lab".to_owned(),
                ));
            }
            Ok(LabResolution::Create {
                name: default_name.to_owned(),
            })
        }
        _ => Err(CliError::Invalid(
            "more than one lab is available; pass `--lab <id|slug|name>`".to_owned(),
        )),
    }
}

pub(super) fn resolve_workspace_server(
    paths: &CredentialPaths,
    explicit: Option<&str>,
    workspace: &Path,
) -> Result<String, CliError> {
    if explicit.is_some() || env::var_os("ATHENA_SERVER_URL").is_some() {
        return Ok(paths.resolve_server(explicit)?);
    }
    match workspace::read_workspace_server(workspace)? {
        Some(server) => Ok(normalize_server_url(&server)?),
        None => Ok(paths.resolve_server(None)?),
    }
}

pub(super) fn environment_secret(name: &str, explicit: Option<String>) -> Option<String> {
    explicit.or_else(|| env::var(name).ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[tokio::test]
    async fn materializer_retains_the_owned_failure_without_masking_it() {
        let directory = tempfile::tempdir().unwrap();
        let message = directory.path().join("termination");
        let error = materialize_bundle(MaterializeBundleArgs {
            destination: PathBuf::from("relative"),
            failure_message_path: message.clone(),
        })
        .await
        .unwrap_err();
        let CliError::EndpointApplication(error) = error else {
            panic!("materializer must preserve its application failure");
        };
        let reason = tokio::fs::read_to_string(&message).await.unwrap();
        let failure: athena_core_control::Failure = serde_json::from_str(&reason).unwrap();
        failure.validate().unwrap();
        assert_eq!(failure, error.into());
        assert_eq!(failure.code, "invalid_assignment");
        assert!(!failure.retryable);
        let error = materialize_bundle(MaterializeBundleArgs {
            destination: PathBuf::from("relative"),
            failure_message_path: directory.path().join("absent/termination"),
        })
        .await
        .unwrap_err();
        let CliError::EndpointApplication(error) = error else {
            panic!("diagnostic I/O must not mask the application failure");
        };
        assert_eq!(athena_core_control::Failure::from(error), failure);
    }

    struct FakeLabPrompter {
        interactive: bool,
        choice: LabPromptChoice,
        new_name: &'static str,
        choose_calls: Cell<usize>,
        name_calls: Cell<usize>,
    }

    impl FakeLabPrompter {
        fn new(interactive: bool, choice: LabPromptChoice, new_name: &'static str) -> Self {
            Self {
                interactive,
                choice,
                new_name,
                choose_calls: Cell::new(0),
                name_calls: Cell::new(0),
            }
        }
    }

    impl LabPrompter for FakeLabPrompter {
        fn is_interactive(&self) -> bool {
            self.interactive
        }

        fn choose_lab(&self, _labs: &[LabSummary]) -> Result<LabPromptChoice, CliError> {
            self.choose_calls.set(self.choose_calls.get() + 1);
            Ok(self.choice)
        }

        fn prompt_new_lab_name(&self, _default_name: &str) -> Result<String, CliError> {
            self.name_calls.set(self.name_calls.get() + 1);
            Ok(self.new_name.to_owned())
        }
    }

    struct CancellingLabPrompter {
        cancel_during_name: bool,
    }

    impl LabPrompter for CancellingLabPrompter {
        fn is_interactive(&self) -> bool {
            true
        }

        fn choose_lab(&self, _labs: &[LabSummary]) -> Result<LabPromptChoice, CliError> {
            if self.cancel_during_name {
                Ok(LabPromptChoice::Create)
            } else {
                Err(CliError::Cancelled)
            }
        }

        fn prompt_new_lab_name(&self, _default_name: &str) -> Result<String, CliError> {
            Err(CliError::Cancelled)
        }
    }

    fn lab(id: Uuid, name: &str, slug: &str) -> LabSummary {
        LabSummary {
            id,
            name: name.to_owned(),
            slug: slug.to_owned(),
            daemon_status: "disconnected".to_owned(),
        }
    }

    #[test]
    fn endpoint_cli_debug_output_redacts_compute_tokens() {
        let arguments = SyncArgs {
            server: None,
            compute_token: Some("compute-secret".to_owned()),
            lab: None,
            name: None,
            web: None,
            pool: None,
            limit: CapacityLimit::Bounded(1),
            paths: vec![PathBuf::from(".")],
        };
        let output = format!("{arguments:?}");
        assert!(!output.contains("compute-secret"));
        assert!(output.contains("<redacted>"));
    }

    #[test]
    fn endpoint_modes_have_one_unambiguous_cli_surface() {
        Cli::try_parse_from(["athena", "sync", "--limit", "0", "."]).expect("authoring sync");
        Cli::try_parse_from([
            "athena",
            "runner",
            "start",
            "--compute-token",
            "secret",
            "--backend",
            "docker",
            "--limit",
            "2",
        ])
        .expect("single-backend runner");
        assert!(
            Cli::try_parse_from([
                "athena",
                "runner",
                "start",
                "--compute-token",
                "secret",
                "--backend",
                "docker=2",
            ])
            .is_err(),
            "legacy backend=limit syntax must be rejected"
        );
        assert!(
            Cli::try_parse_from([
                "athena",
                "runner",
                "start",
                "--compute-token",
                "secret",
                "--backend",
                "docker",
                "--backend",
                "kubernetes",
            ])
            .is_err(),
            "multi-backend runner flags must be rejected"
        );
        assert!(
            Cli::try_parse_from(["athena", "runner", "start", "--backend", "process"]).is_err()
        );
    }

    #[test]
    fn sync_help_explains_human_headless_and_capacity_controls() {
        let help = Cli::try_parse_from(["athena", "sync", "--help"])
            .expect_err("help exits without running sync")
            .to_string();
        assert!(help.contains("Bind trusted local Git workspaces"));
        assert!(help.contains("Headless enrollment secret"));
        assert!(help.contains("placement comes from its compute identity"));
        assert!(help.contains("Defaults deterministically to `default`"));
        assert!(help.contains("use 0 for authoring-only or `none` for unbounded"));
        assert!(help.contains("Defaults to the current directory"));
    }

    #[test]
    fn capacity_distinguishes_zero_from_unbounded() {
        assert_eq!(
            CapacityLimit::from_str("0").expect("zero"),
            CapacityLimit::Bounded(0)
        );
        assert_eq!(
            CapacityLimit::from_str("none").expect("none"),
            CapacityLimit::Unbounded
        );
    }

    #[test]
    fn first_sync_creates_a_lab_named_for_the_workspace() {
        assert_eq!(
            resolve_lab_from_list(&[], None, "fixture-0024").expect("resolution"),
            LabResolution::Create {
                name: "fixture-0024".to_owned(),
            }
        );
    }

    #[tokio::test]
    async fn explicit_lab_id_bypasses_team_listing_and_never_creates_on_lookup_failure() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        for status in [200, 403, 404] {
            let lab_id = Uuid::new_v4();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let server = format!("http://{}", listener.local_addr().unwrap());
            let response_body = if status == 200 {
                serde_json::json!({
                    "id": lab_id, "name": "Other team lab", "slug": "other-team-lab",
                    "daemon_status": "disconnected"
                })
            } else {
                serde_json::json!({"detail": "Lab not found or inaccessible"})
            }
            .to_string();
            let request = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                while !bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                    let mut chunk = [0; 1024];
                    let count = stream.read(&mut chunk).await.unwrap();
                    assert!(count > 0);
                    bytes.extend_from_slice(&chunk[..count]);
                }
                let response = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
                    response_body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                String::from_utf8(bytes).unwrap()
            });
            let client = ControlClient::new(&server, Some("test-token".to_owned())).unwrap();
            let prompter = FakeLabPrompter::new(true, LabPromptChoice::Create, "unexpected");
            let selector = format!(" {lab_id} ");
            let result = resolve_lab(&client, Some(&selector), "ignored", &prompter).await;
            assert!(request
                .await
                .unwrap()
                .starts_with(&format!("GET /api/v1/labs/{lab_id} HTTP/1.1")));
            if status == 200 {
                assert_eq!(
                    result.unwrap(),
                    LabResolution::Existing(lab(lab_id, "Other team lab", "other-team-lab"))
                );
            } else {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains(&format!("HTTP {status}")));
            }
            assert_eq!(prompter.choose_calls.get(), 0);
            assert_eq!(prompter.name_calls.get(), 0);
        }
    }

    #[test]
    fn an_unknown_explicit_lab_selector_names_the_new_lab() {
        let existing_id = Uuid::new_v4();
        let labs = [lab(existing_id, "Existing", "existing")];
        assert_eq!(
            resolve_lab_from_list(&labs, Some("New Fixture Lab"), "ignored").expect("resolution"),
            LabResolution::Create {
                name: "New Fixture Lab".to_owned(),
            }
        );
    }

    #[test]
    fn sync_reuses_the_only_or_explicitly_selected_lab() {
        let first_id = Uuid::new_v4();
        let second_id = Uuid::new_v4();
        let labs = [
            lab(first_id, "First", "first"),
            lab(second_id, "Second", "second"),
        ];
        assert_eq!(
            resolve_lab_from_list(&labs[..1], None, "ignored").expect("only lab"),
            LabResolution::Existing(labs[0].clone())
        );
        assert_eq!(
            resolve_lab_from_list(&labs, Some("second"), "ignored").expect("selected lab"),
            LabResolution::Existing(labs[1].clone())
        );
    }

    #[test]
    fn ambiguous_or_missing_lab_selection_stays_explicit() {
        let labs = [
            lab(Uuid::new_v4(), "Duplicate", "first"),
            lab(Uuid::new_v4(), "Duplicate", "second"),
        ];
        assert!(resolve_lab_from_list(&labs, None, "ignored").is_err());
        assert!(resolve_lab_from_list(&labs, Some("Duplicate"), "ignored").is_err());
        assert!(resolve_lab_from_list(&labs, Some("  "), "ignored").is_err());
    }

    #[test]
    fn interactive_sync_prompts_even_when_only_one_lab_exists() {
        let existing_id = Uuid::new_v4();
        let labs = [lab(existing_id, "Existing", "existing")];
        let prompter = FakeLabPrompter::new(true, LabPromptChoice::Existing(existing_id), "unused");

        assert_eq!(
            resolve_lab_for_environment(&labs, None, "fixture", &prompter).expect("resolution"),
            LabResolution::Existing(labs[0].clone())
        );
        assert_eq!(prompter.choose_calls.get(), 1);
        assert_eq!(prompter.name_calls.get(), 0);
    }

    #[test]
    fn interactive_picker_can_create_a_trimmed_lab_name() {
        let labs = [lab(Uuid::new_v4(), "Existing", "existing")];
        let prompter = FakeLabPrompter::new(true, LabPromptChoice::Create, "  New Research  ");

        assert_eq!(
            resolve_lab_for_environment(&labs, None, "fixture", &prompter).expect("resolution"),
            LabResolution::Create {
                name: "New Research".to_owned(),
            }
        );
        assert_eq!(prompter.choose_calls.get(), 1);
        assert_eq!(prompter.name_calls.get(), 1);
    }

    #[test]
    fn interactive_picker_and_name_prompt_preserve_sync_cancellation() {
        let labs = [lab(Uuid::new_v4(), "Existing", "existing")];
        for cancel_during_name in [false, true] {
            let error = resolve_lab_for_environment(
                &labs,
                None,
                "fixture",
                &CancellingLabPrompter { cancel_during_name },
            )
            .expect_err("cancelled prompt");
            assert!(matches!(error, CliError::Cancelled));
        }
    }

    #[test]
    fn explicit_and_noninteractive_resolution_never_prompt() {
        let first_id = Uuid::new_v4();
        let second_id = Uuid::new_v4();
        let labs = [
            lab(first_id, "First", "first"),
            lab(second_id, "Second", "second"),
        ];
        let interactive = FakeLabPrompter::new(true, LabPromptChoice::Existing(first_id), "unused");

        assert_eq!(
            resolve_lab_for_environment(&labs, Some("second"), "fixture", &interactive)
                .expect("explicit resolution"),
            LabResolution::Existing(labs[1].clone())
        );
        assert_eq!(interactive.choose_calls.get(), 0);
        assert_eq!(interactive.name_calls.get(), 0);

        let noninteractive =
            FakeLabPrompter::new(false, LabPromptChoice::Existing(first_id), "unused");
        assert!(resolve_lab_for_environment(&labs, None, "fixture", &noninteractive).is_err());
        assert_eq!(noninteractive.choose_calls.get(), 0);
        assert_eq!(noninteractive.name_calls.get(), 0);
    }

    #[test]
    fn first_interactive_sync_without_labs_keeps_deterministic_bootstrap() {
        let prompter = FakeLabPrompter::new(true, LabPromptChoice::Create, "unused");

        assert_eq!(
            resolve_lab_for_environment(&[], None, "fixture", &prompter).expect("first lab"),
            LabResolution::Create {
                name: "fixture".to_owned(),
            }
        );
        assert_eq!(prompter.choose_calls.get(), 0);
        assert_eq!(prompter.name_calls.get(), 0);
    }

    #[test]
    fn interactive_picker_rejects_a_lab_that_was_not_offered() {
        let labs = [lab(Uuid::new_v4(), "Existing", "existing")];
        let prompter =
            FakeLabPrompter::new(true, LabPromptChoice::Existing(Uuid::new_v4()), "unused");

        let error = resolve_lab_for_environment(&labs, None, "fixture", &prompter)
            .expect_err("unoffered lab");
        assert!(error.to_string().contains("outside the offered list"));
    }
}
