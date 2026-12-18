mod publication;
mod reconciliation;
mod retirement;

use std::{io::Read, path::Path, process::Command, sync::Arc};

use athena_proto::execution::v1::ExecutionBackend as ProtoExecutionBackend;
use athena_proto::runtime::endpoint::v1::{
    endpoint_command, CancelCommand, DiscoverWorkspaceCommand, EnsureMaterializationCommand,
    ExecuteRepositoryToolCommand, GetMaterializationStatusCommand, GitCommitCommand,
    GitPushCommand, InspectDiscoveryCommand, PrepareExactPublicationCommand,
    ReconcileMaterializationCommand,
};
use athena_proto::value::v1::{encoded_value, EncodedValue};
use serde_json::Value;
use sha2::Digest as _;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::*;

#[test]
fn discovery_errors_include_bounded_scanner_process_context() {
    let stderr_tail = format!(
        "{}{}/.venv stalled; use the direct interpreter",
        "x".repeat(2_048),
        "/private/workspace"
    );
    let error = discovery_error(
        crate::discovery::DiscoveryScanError::Scanner(crate::discovery::ScannerRunError {
            code: ScannerRunErrorCode::ScanTimeout,
            language: "python".to_owned(),
            message: "scanner timed out after 25s".to_owned(),
            interpreter: Some("uv run python".to_owned()),
            stderr_tail,
            exit_code: None,
            scanner_failure_code: None,
        }),
        &[Path::new("/private/workspace")],
    );

    assert_eq!(error.code, "scanner_scan_timeout");
    assert!(error.retryable);
    assert_eq!(error.certainty, FailureCertainty::Known);
    assert!(error.message.contains("interpreter: uv run python"));
    assert!(error.message.contains("stderr tail:"));
    assert!(error.message.ends_with("use the direct interpreter"));
    assert!(error.message.contains("<workspace>/.venv stalled"));
    assert!(!error.message.contains("/private/workspace"));
    assert!(error.message.len() < 1_200);
}

#[test]
fn materialization_preflight_is_definite_but_post_creation_is_ambiguous() {
    let dirty = GitStatus {
        branch: "authoring".to_owned(),
        head: Some("a".repeat(40)),
        dirty: true,
        changed_paths: vec!["README.md".to_owned()],
    };
    let preflight = require_clean_exact_status(&dirty, &"a".repeat(40))
        .expect_err("dirty preflight must reject");
    assert_eq!(preflight.code, "target_dirty");

    let post_creation = materialization_outcome_ambiguous(preflight);
    assert_eq!(
        post_creation.code,
        athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE
    );
    assert_eq!(
        post_creation.certainty,
        athena_core_control::FailureCertainty::Unknown
    );
    assert!(post_creation.message.contains("target_dirty"));
}

#[test]
fn mutating_operations_own_their_outcome_certainty() {
    let git_unknown = workspace_commands::git_mutation_failure(
        EndpointApplicationError::known_failed_precondition("git_failed", "commit command failed"),
    );
    assert_eq!(
        git_unknown.certainty,
        athena_core_control::FailureCertainty::Unknown
    );

    let git_known = workspace_commands::git_mutation_failure(
        EndpointApplicationError::known_failed_precondition(
            "git_head_unreachable",
            "requested head is not reachable",
        ),
    );
    assert_eq!(
        git_known.certainty,
        athena_core_control::FailureCertainty::Known
    );

    let repository_unknown =
        repository_tools::repository_command_failure(EndpointApplicationError::known_unavailable(
            "repository_command_timeout",
            "repository command timed out",
        ));
    assert_eq!(
        repository_unknown.certainty,
        athena_core_control::FailureCertainty::Unknown
    );

    let repository_known = repository_tools::repository_command_failure(
        EndpointApplicationError::known_failed_precondition(
            "repository_command_start_failed",
            "repository command did not start",
        ),
    );
    assert_eq!(
        repository_known.certainty,
        athena_core_control::FailureCertainty::Known
    );
}

#[test]
fn discovery_diagnostics_do_not_publish_endpoint_workspace_paths() {
    let mut issue = athena_proto::discovery::v1::DiscoveryIssue {
        message: "failed below /private/tmp/athena-scan/workflows.py".to_owned(),
        hint: Some("source /private/workspace/repo".to_owned()),
        interpreter: Some("/private/workspace/repo/.venv/bin/python".to_owned()),
        file: Some("workflows.py".to_owned()),
        traceback: Some("at /private/tmp/athena-scan/workflows.py:1".to_owned()),
        ..Default::default()
    };

    redact_discovery_issue_paths(
        &mut issue,
        &[
            Path::new("/private/tmp/athena-scan"),
            Path::new("/private/workspace/repo"),
        ],
    );

    for value in [
        Some(issue.message.as_str()),
        issue.hint.as_deref(),
        issue.interpreter.as_deref(),
        issue.traceback.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        assert!(!value.contains("/private/"));
        assert!(value.contains("<workspace>"));
    }
    assert_eq!(issue.file.as_deref(), Some("workflows.py"));
}

struct GitFixture {
    _temp: TempDir,
    workspace: PathBuf,
    remote: PathBuf,
    workspace_id: String,
    endpoint_id: String,
    authoring_context_id: String,
    binding_id: String,
    head: String,
}

impl GitFixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let workspace = temp.path().join("workspace");
        let remote = temp.path().join("remote.git");
        std::fs::create_dir(&workspace).unwrap();
        git(temp.path(), ["init", "--bare", remote.to_str().unwrap()]);
        git(&workspace, ["init", "-b", "main"]);
        git(&workspace, ["config", "user.name", "Athena Test"]);
        git(
            &workspace,
            ["config", "user.email", "athena-test@example.com"],
        );
        std::fs::write(workspace.join("README.md"), "initial\n").unwrap();
        git(&workspace, ["add", "README.md"]);
        git(&workspace, ["commit", "-m", "initial"]);
        git(
            &workspace,
            ["remote", "add", "origin", remote.to_str().unwrap()],
        );
        git(&workspace, ["push", "-u", "origin", "main"]);
        git(&workspace, ["push", "origin", "HEAD:refs/heads/authoring"]);
        let head = git(&workspace, ["rev-parse", "HEAD"]);
        Self {
            _temp: temp,
            workspace,
            remote,
            workspace_id: Uuid::new_v4().to_string(),
            endpoint_id: Uuid::new_v4().to_string(),
            authoring_context_id: Uuid::new_v4().to_string(),
            binding_id: Uuid::new_v4().to_string(),
            head,
        }
    }

    fn handler(&self) -> EndpointCommandHandler {
        self.handler_for_endpoint(&self.endpoint_id)
    }

    fn handler_with_control_client(&self, control_client: ControlClient) -> EndpointCommandHandler {
        self.handler_for_endpoint_with_control_client(&self.endpoint_id, control_client)
    }

    fn handler_for_endpoint(&self, endpoint_id: &str) -> EndpointCommandHandler {
        self.handler_for_endpoint_with_control_client(
            endpoint_id,
            ControlClient::new("http://127.0.0.1:1", Some("test".to_owned())).unwrap(),
        )
    }

    fn handler_for_endpoint_with_control_client(
        &self,
        endpoint_id: &str,
        control_client: ControlClient,
    ) -> EndpointCommandHandler {
        EndpointCommandHandler::new(
            endpoint_id.to_owned(),
            [EndpointWorkspaceRegistration {
                workspace_id: self.workspace_id.clone(),
                local_path: self.workspace.clone(),
                repo_url: Some(self.remote.display().to_string()),
                canonical_remote_name: "origin".to_owned(),
            }],
            control_client,
            CancellationToken::new(),
            crate::lifecycle::ResourceSupervisor::new(
                crate::journal::EndpointJournal::open(
                    self._temp
                        .path()
                        .join(format!("journal-{endpoint_id}-{}", Uuid::new_v4())),
                )
                .unwrap(),
                None,
            ),
        )
        .unwrap()
    }

    fn fence(&self) -> MaterializationFence {
        MaterializationFence {
            workspace_id: self.workspace_id.clone(),
            authoring_context_id: self.authoring_context_id.clone(),
            context_materialization_binding_id: self.binding_id.clone(),
            branch_name: "authoring".to_owned(),
        }
    }

    fn root_fence(&self) -> MaterializationFence {
        MaterializationFence {
            branch_name: "main".to_owned(),
            ..self.fence()
        }
    }

    async fn adopt_root(&self, handler: &EndpointCommandHandler) {
        handler
            .get_materialization_status(
                GetMaterializationStatusCommand {
                    materialization: Some(self.root_fence()),
                    expected_path: self.workspace.canonicalize().unwrap().display().to_string(),
                },
                &CancellationToken::new(),
            )
            .await
            .unwrap();
    }

    async fn ensure(&self, handler: &EndpointCommandHandler) -> LocalMaterialization {
        let outcome = handler
            .ensure_materialization(
                EnsureMaterializationCommand {
                    materialization: Some(self.fence()),
                    commit_sha: self.head.clone(),
                    requested_path: None,
                },
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(matches!(
            outcome,
            command_result::Outcome::Materialization(_)
        ));
        handler
            .materialization(&self.fence(), &CancellationToken::new())
            .await
            .unwrap()
            .0
    }
}

#[tokio::test]
async fn discovery_budget_reads_live_or_exact_source_without_starting_the_interpreter() {
    let fixture = GitFixture::new();
    let declaration = |startup, scan| {
        format!(
        "discovery:\n  scanners:\n    python:\n      interpreter: /missing/python\n      startup_timeout_seconds: {startup}\n      scan_timeout_seconds: {scan}\n"
    )
    };
    std::fs::write(
        fixture.workspace.join("athena.yaml"),
        declaration(3600, 180),
    )
    .unwrap();
    git(&fixture.workspace, ["add", "athena.yaml"]);
    git(&fixture.workspace, ["commit", "-m", "scanner budgets"]);
    let published_commit = git(&fixture.workspace, ["rev-parse", "HEAD"]);
    std::fs::write(
        fixture.workspace.join("athena.yaml"),
        declaration(7200, 300),
    )
    .unwrap();
    let handler = fixture.handler();
    for (commit_sha, expected_timeout) in [(None, 7620), (Some(published_commit), 3900)] {
        fixture.adopt_root(&handler).await;
        let outcome = handler
            .inspect_discovery(
                InspectDiscoveryCommand {
                    materialization: Some(fixture.root_fence()),
                    commit_sha: commit_sha.clone(),
                },
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        let command_result::Outcome::DiscoveryInspection(inspection) = outcome else {
            panic!("expected discovery configuration");
        };
        assert_eq!(inspection.materialization, Some(fixture.root_fence()));
        assert_eq!(inspection.commit_sha, commit_sha);
        assert_eq!(inspection.timeout_seconds, expected_timeout);
    }
    // Dirty configuration remains untouched, and an invalid live declaration
    // fails closed rather than choosing the default environment or budget.
    assert_eq!(
        std::fs::read_to_string(fixture.workspace.join("athena.yaml")).unwrap(),
        declaration(7200, 300)
    );
    std::fs::write(fixture.workspace.join("athena.yaml"), declaration(0, 300)).unwrap();
    assert!(handler
        .inspect_discovery(
            InspectDiscoveryCommand {
                materialization: Some(fixture.root_fence()),
                commit_sha: None
            },
            &CancellationToken::new(),
        )
        .await
        .is_err());
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BundleServerMode {
    Fresh,
    Existing,
    DropFirstRegisterResponse,
}

#[derive(Clone, Debug, Default)]
struct BundleServerState {
    requests: Vec<String>,
    preparations: Vec<Value>,
    uploaded_archives: Vec<Vec<u8>>,
    registrations: Vec<Value>,
    durable: bool,
    dropped_register_response: bool,
    inspector_preparation: Option<Value>,
    inspector_upload: Option<Vec<u8>>,
    inspector_revisions: std::collections::BTreeSet<String>,
}

struct BundleTestServer {
    base_url: String,
    state: Arc<StdMutex<BundleServerState>>,
    shutdown: CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl BundleTestServer {
    async fn start(mode: BundleServerMode) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bundle listener");
        let base_url = format!("http://{}", listener.local_addr().expect("bundle address"));
        let state = Arc::new(StdMutex::new(BundleServerState {
            durable: mode == BundleServerMode::Existing,
            ..BundleServerState::default()
        }));
        let server_state = state.clone();
        let server_base_url = base_url.clone();
        let shutdown = CancellationToken::new();
        let server_shutdown = shutdown.clone();
        let task = tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    _ = server_shutdown.cancelled() => break,
                    accepted = listener.accept() => accepted,
                };
                let (mut stream, _) = accepted.expect("accept bundle request");
                let request = read_bundle_http_request(&mut stream).await;
                if request.path.starts_with("/api/") {
                    assert_eq!(
                        request.headers.get("authorization").map(String::as_str),
                        Some("Bearer test")
                    );
                }

                let response = match (request.method.as_str(), request.path.as_str()) {
                    ("POST", "/api/compute/inspector-bundles/uploads") => {
                        let identity: Value = serde_json::from_slice(&request.body).unwrap();
                        let mut state = server_state.lock().unwrap();
                        state.requests.push("inspector_prepare".into());
                        let ready = state
                            .inspector_revisions
                            .contains(identity["revision"].as_str().unwrap());
                        if state.inspector_upload.as_ref().is_some_and(|bytes| {
                            athena_core_control::inspector_bundle::revision(bytes)
                                != identity["revision"].as_str().unwrap()
                        }) {
                            state.inspector_upload = None;
                        }
                        state.inspector_preparation = Some(identity);
                        Some(bundle_json_response(if ready {
                            serde_json::json!({"state":"ready"})
                        } else {
                            serde_json::json!({"state":"upload", "upload_id":"aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "url":format!("{server_base_url}/inspector-upload"), "headers":{"content-type":"application/octet-stream", "if-none-match":"*"}})
                        }))
                    }
                    ("PUT", "/inspector-upload") => {
                        let mut state = server_state.lock().unwrap();
                        state.requests.push("inspector_put".into());
                        assert_eq!(
                            request.headers.get("if-none-match").map(String::as_str),
                            Some("*")
                        );
                        if state.inspector_upload.is_some() {
                            Some(b"HTTP/1.1 412 Precondition Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec())
                        } else {
                            state.inspector_upload = Some(request.body);
                            Some(bundle_empty_response())
                        }
                    }
                    ("POST", "/api/compute/inspector-bundles/commit") => {
                        let mut state = server_state.lock().unwrap();
                        let identity = state.inspector_preparation.as_ref().unwrap();
                        let bytes = state.inspector_upload.as_ref().unwrap();
                        let revision = athena_core_control::inspector_bundle::revision(bytes);
                        assert_eq!(identity["revision"], revision);
                        assert_eq!(identity["size_bytes"], bytes.len());
                        athena_core_control::inspector_bundle::inspect(bytes).unwrap();
                        state.inspector_revisions.insert(revision);
                        state.requests.push("inspector_commit".into());
                        Some(bundle_json_response(serde_json::json!({})))
                    }
                    ("POST", "/api/code-bundles/uploads") => {
                        let identity: Value =
                            serde_json::from_slice(&request.body).expect("upload identity JSON");
                        let mut state = server_state.lock().expect("bundle state");
                        state.requests.push("prepare".to_owned());
                        state.preparations.push(identity.clone());
                        if state.durable {
                            Some(bundle_json_response(serde_json::json!({
                                "upload_required": false,
                                "storage_key": "code-bundles/test.tar.gz",
                                "upload_id": null,
                                "upload_url": null,
                                "upload_headers": {},
                                "expires_at": null,
                                "code_bundle": bundle_record(&identity),
                            })))
                        } else {
                            Some(bundle_json_response(serde_json::json!({
                                "upload_required": true,
                                "storage_key": "code-bundles/test.tar.gz",
                                "upload_id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
                                "upload_url": format!("{server_base_url}/upload"),
                                "upload_headers": {"x-athena-test": "exact"},
                                "expires_at": null,
                                "code_bundle": null,
                            })))
                        }
                    }
                    ("PUT", "/upload") => {
                        assert_eq!(
                            request.headers.get("content-type").map(String::as_str),
                            Some("application/gzip")
                        );
                        assert_eq!(
                            request.headers.get("x-athena-test").map(String::as_str),
                            Some("exact")
                        );
                        let mut state = server_state.lock().expect("bundle state");
                        state.requests.push("put".to_owned());
                        state.uploaded_archives.push(request.body);
                        Some(bundle_empty_response())
                    }
                    ("POST", "/api/code-bundles/register") => {
                        let registration: Value = serde_json::from_slice(&request.body)
                            .expect("bundle registration JSON");
                        let mut state = server_state.lock().expect("bundle state");
                        state.requests.push("register".to_owned());
                        state.registrations.push(registration.clone());
                        state.durable = true;
                        if mode == BundleServerMode::DropFirstRegisterResponse
                            && !state.dropped_register_response
                        {
                            state.dropped_register_response = true;
                            None
                        } else {
                            Some(bundle_json_response(serde_json::json!({
                                "code_bundle": bundle_record(&registration),
                            })))
                        }
                    }
                    other => panic!("unexpected bundle request: {other:?}"),
                };
                if let Some(response) = response {
                    stream
                        .write_all(&response)
                        .await
                        .expect("write bundle response");
                }
            }
        });
        Self {
            base_url,
            state,
            shutdown,
            task: Some(task),
        }
    }

    fn client(&self) -> ControlClient {
        ControlClient::new(&self.base_url, Some("test".to_owned())).expect("bundle client")
    }

    fn snapshot(&self) -> BundleServerState {
        self.state.lock().expect("bundle state").clone()
    }

    async fn stop(mut self) {
        self.shutdown.cancel();
        self.task
            .take()
            .expect("bundle task")
            .await
            .expect("bundle server task");
    }
}

impl Drop for BundleTestServer {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

struct BundleHttpRequest {
    method: String,
    path: String,
    headers: std::collections::BTreeMap<String, String>,
    body: Vec<u8>,
}

async fn read_bundle_http_request(stream: &mut tokio::net::TcpStream) -> BundleHttpRequest {
    let mut bytes = Vec::new();
    let mut buffer = [0_u8; 8192];
    let (header_end, content_length) = loop {
        let read = stream.read(&mut buffer).await.expect("read bundle request");
        assert!(read > 0, "bundle request ended before its headers");
        bytes.extend_from_slice(&buffer[..read]);
        assert!(bytes.len() <= 32 * 1024 * 1024, "bundle request too large");
        let Some(header_end) = bytes
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .map(|index| index + 4)
        else {
            continue;
        };
        let headers = std::str::from_utf8(&bytes[..header_end]).expect("request header UTF-8");
        let content_length = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().expect("content length"))
            })
            .unwrap_or(0);
        break (header_end, content_length);
    };
    while bytes.len() < header_end + content_length {
        let read = stream.read(&mut buffer).await.expect("read bundle body");
        assert!(read > 0, "bundle request ended before its body");
        bytes.extend_from_slice(&buffer[..read]);
    }
    let header_text = std::str::from_utf8(&bytes[..header_end]).expect("request header UTF-8");
    let mut lines = header_text.lines();
    let request_line = lines.next().expect("request line");
    let mut request_parts = request_line.split_whitespace();
    let method = request_parts.next().expect("request method").to_owned();
    let path = request_parts.next().expect("request path").to_owned();
    let headers = lines
        .filter_map(|line| {
            let (name, value) = line.split_once(':')?;
            Some((name.to_ascii_lowercase(), value.trim().to_owned()))
        })
        .collect();
    BundleHttpRequest {
        method,
        path,
        headers,
        body: bytes[header_end..header_end + content_length].to_vec(),
    }
}

fn bundle_record(identity: &Value) -> Value {
    serde_json::json!({
        "bundle_id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
        "storage_key": "code-bundles/test.tar.gz",
        "content_hash": identity["content_hash"],
        "size_bytes": identity["size_bytes"],
        "archive_format": "tar.gz",
    })
}

fn bundle_json_response(body: Value) -> Vec<u8> {
    let body = serde_json::to_vec(&body).expect("bundle response JSON");
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes()
    .into_iter()
    .chain(body)
    .collect()
}

fn bundle_empty_response() -> Vec<u8> {
    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec()
}

fn add_publication_source(fixture: &mut GitFixture, backend: &str) {
    let repository_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repository root");
    std::fs::write(
        fixture.workspace.join("athena.yaml"),
        format!(
            "discovery:\n  scanners:\n    python:\n      extensions: [.py]\n      interpreter: \"uv run --project '{}' python\"\n",
            repository_root.display()
        ),
    )
    .expect("write discovery config");
    let image = (backend != "process")
        .then_some("        image=\"python:3.12-slim\",\n")
        .unwrap_or_default();
    std::fs::write(
        fixture.workspace.join("blocks.py"),
        format!(
            "from athena import BlockEnvironment, block\n\n@block(\n    name=\"Published\",\n    environment=BlockEnvironment(\n{image}        backends=[\"{backend}\"],\n    ),\n)\ndef published(ctx):\n    return {{}}\n"
        ),
    )
    .expect("write publication block");
    std::fs::write(
        fixture.workspace.join("published.txt"),
        format!("exact-{backend}\n"),
    )
    .expect("write exact source marker");
    git(
        &fixture.workspace,
        ["add", "athena.yaml", "blocks.py", "published.txt"],
    );
    git(&fixture.workspace, ["commit", "-m", "publication source"]);
    git(
        &fixture.workspace,
        ["push", "origin", "HEAD:refs/heads/authoring"],
    );
    fixture.head = git(&fixture.workspace, ["rev-parse", "HEAD"]);
}

async fn prepare_exact_publication(
    fixture: &GitFixture,
    handler: &EndpointCommandHandler,
    lab_id: Uuid,
    upload_code_bundle: bool,
) -> ApplicationResult<command_result::Outcome> {
    fixture.ensure(handler).await;
    handler
        .prepare_exact_publication(
            &Uuid::new_v4().to_string(),
            1,
            PrepareExactPublicationCommand {
                materialization: Some(fixture.fence()),
                lab_id: lab_id.to_string(),
                repo_url: athena_core_control::normalize_repo_identity(
                    &fixture.remote.display().to_string(),
                ),
                commit_sha: fixture.head.clone(),
                upload_code_bundle,
                workspace_id: None,
            },
            &CancellationToken::new(),
        )
        .await
}

fn archive_files(bytes: &[u8]) -> std::collections::BTreeMap<String, Vec<u8>> {
    let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(bytes));
    archive
        .entries()
        .expect("archive entries")
        .filter_map(|entry| {
            let mut entry = entry.expect("archive entry");
            if !entry.header().entry_type().is_file() {
                return None;
            }
            let path = entry
                .path()
                .expect("archive path")
                .to_string_lossy()
                .into_owned();
            let mut body = Vec::new();
            entry.read_to_end(&mut body).expect("archive file");
            Some((path, body))
        })
        .collect()
}

#[tokio::test]
async fn exact_publication_skips_bundle_by_default_even_for_docker_blocks() {
    let server = BundleTestServer::start(BundleServerMode::Fresh).await;
    let mut fixture = GitFixture::new();
    add_publication_source(&mut fixture, "docker");
    let handler = fixture.handler_with_control_client(server.client());

    let outcome = prepare_exact_publication(&fixture, &handler, Uuid::new_v4(), false)
        .await
        .expect("prepare docker publication without bundle");
    let command_result::Outcome::Discovery(result) = outcome else {
        panic!("publication discovery result");
    };
    let block = &result
        .snapshot
        .expect("publication snapshot")
        .block_registry
        .expect("block registry")
        .blocks[0];
    assert_eq!(
        block
            .environment
            .as_ref()
            .expect("block environment")
            .backends
            .as_ref()
            .unwrap()
            .values,
        vec![ProtoExecutionBackend::Docker as i32]
    );
    assert!(server.snapshot().requests.is_empty());
    server.stop().await;
}

#[tokio::test]
async fn exact_publication_uploads_and_registers_the_exact_docker_and_kubernetes_archive() {
    for (backend_name, backend) in [
        ("docker", ProtoExecutionBackend::Docker),
        ("kubernetes", ProtoExecutionBackend::Kubernetes),
    ] {
        let server = BundleTestServer::start(BundleServerMode::Fresh).await;
        let mut fixture = GitFixture::new();
        add_publication_source(&mut fixture, backend_name);
        let handler = fixture.handler_with_control_client(server.client());
        let lab_id = Uuid::new_v4();

        let outcome = prepare_exact_publication(&fixture, &handler, lab_id, true)
            .await
            .unwrap_or_else(|error| panic!("prepare {backend_name} publication: {error}"));
        let command_result::Outcome::Discovery(result) = outcome else {
            panic!("publication discovery result");
        };
        let block = &result
            .snapshot
            .expect("publication snapshot")
            .block_registry
            .expect("block registry")
            .blocks[0];
        assert_eq!(
            block
                .environment
                .as_ref()
                .expect("block environment")
                .backends
                .as_ref()
                .unwrap()
                .values,
            vec![backend as i32]
        );

        let state = server.snapshot();
        assert_eq!(state.requests, ["prepare", "put", "register"]);
        assert_eq!(state.preparations.len(), 1);
        assert_eq!(state.uploaded_archives.len(), 1);
        assert_eq!(state.registrations.len(), 1);
        let identity = &state.preparations[0];
        let registration = &state.registrations[0];
        let archive = &state.uploaded_archives[0];
        assert_eq!(identity["lab_id"], lab_id.to_string());
        assert_eq!(identity["commit_sha"], fixture.head);
        assert_eq!(registration["commit_sha"], identity["commit_sha"]);
        assert_eq!(registration["content_hash"], identity["content_hash"]);
        assert_eq!(registration["size_bytes"], identity["size_bytes"]);
        assert_eq!(identity["size_bytes"], archive.len() as u64);
        assert_eq!(
            identity["content_hash"],
            format!("{:x}", sha2::Sha256::digest(archive))
        );
        let files = archive_files(archive);
        assert_eq!(
            files.get("published.txt").map(Vec::as_slice),
            Some(format!("exact-{backend_name}\n").as_bytes())
        );
        assert!(files.contains_key("blocks.py"));
        assert!(files.contains_key("athena.yaml"));
        assert!(!files.keys().any(|path| path.starts_with(".git/")));
        server.stop().await;
    }
}

#[tokio::test]
async fn exact_publication_reuses_an_existing_bundle_without_put_or_register() {
    let server = BundleTestServer::start(BundleServerMode::Existing).await;
    let mut fixture = GitFixture::new();
    add_publication_source(&mut fixture, "docker");
    let handler = fixture.handler_with_control_client(server.client());

    prepare_exact_publication(&fixture, &handler, Uuid::new_v4(), true)
        .await
        .expect("reuse exact bundle");

    let state = server.snapshot();
    assert_eq!(state.requests, ["prepare"]);
    assert_eq!(state.preparations.len(), 1);
    assert!(state.uploaded_archives.is_empty());
    assert!(state.registrations.is_empty());
    server.stop().await;
}

#[tokio::test]
async fn exact_publication_replay_reuses_the_bundle_after_an_ambiguous_register_response() {
    let server = BundleTestServer::start(BundleServerMode::DropFirstRegisterResponse).await;
    let mut fixture = GitFixture::new();
    add_publication_source(&mut fixture, "docker");
    let handler = fixture.handler_with_control_client(server.client());
    let lab_id = Uuid::new_v4();

    let error = prepare_exact_publication(&fixture, &handler, lab_id, true)
        .await
        .expect_err("lost register response must be ambiguous");
    assert_eq!(error.code, "code_bundle_unavailable");
    assert_eq!(error.certainty, FailureCertainty::Unknown);
    assert!(error.retryable);

    prepare_exact_publication(&fixture, &handler, lab_id, true)
        .await
        .expect("exact replay reuses committed bundle");

    let state = server.snapshot();
    assert_eq!(state.requests, ["prepare", "put", "register", "prepare"]);
    assert_eq!(state.uploaded_archives.len(), 1);
    assert_eq!(state.registrations.len(), 1);
    assert_eq!(state.preparations.len(), 2);
    assert_eq!(state.preparations[0], state.preparations[1]);
    assert!(state.durable);
    server.stop().await;
}

#[tokio::test]
async fn commit_targeted_publication_and_standalone_bundle_upload_stage_isolated_commit() {
    let server = BundleTestServer::start(BundleServerMode::Fresh).await;
    let mut fixture = GitFixture::new();
    add_publication_source(&mut fixture, "docker");
    let handler = fixture.handler_with_control_client(server.client());
    let lab_id = Uuid::new_v4();
    let repo_url =
        athena_core_control::normalize_repo_identity(&fixture.remote.display().to_string());

    let outcome = handler
        .prepare_exact_publication(
            &Uuid::new_v4().to_string(),
            1,
            PrepareExactPublicationCommand {
                materialization: None,
                lab_id: lab_id.to_string(),
                repo_url: repo_url.clone(),
                commit_sha: fixture.head.clone(),
                upload_code_bundle: false,
                workspace_id: Some(fixture.workspace_id.to_string()),
            },
            &CancellationToken::new(),
        )
        .await
        .expect("commit-targeted publication without bundle");
    let command_result::Outcome::Discovery(result) = outcome else {
        panic!("expected discovery result");
    };
    assert!(result.materialization.is_none());
    assert!(result.snapshot.is_some());
    assert!(server.snapshot().requests.is_empty());

    let upload_outcome = handler
        .upload_code_bundle(
            &Uuid::new_v4().to_string(),
            athena_proto::runtime::endpoint::v1::UploadCodeBundleCommand {
                workspace_id: fixture.workspace_id.to_string(),
                lab_id: lab_id.to_string(),
                repo_url: repo_url.clone(),
                commit_sha: fixture.head.clone(),
            },
            &CancellationToken::new(),
        )
        .await
        .expect("standalone code bundle upload");
    let command_result::Outcome::CodeBundleUpload(uploaded) = upload_outcome else {
        panic!("expected code bundle upload result");
    };
    assert_eq!(uploaded.repo_url, repo_url);
    assert_eq!(uploaded.commit_sha, fixture.head);
    assert!(uploaded.size_bytes > 0);
    assert_eq!(uploaded.content_hash.len(), 64);
    assert_eq!(server.snapshot().requests, ["prepare", "put", "register"]);
    server.stop().await;
}

fn git<I, S>(root: &Path, arguments: I) -> String
where
    I: IntoIterator<Item = S>,
    S: AsRef<std::ffi::OsStr>,
{
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(arguments)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn endpoint_command(payload: endpoint_command::Payload) -> EndpointCommand {
    EndpointCommand {
        command_id: Uuid::new_v4().to_string(),
        target_connection_generation: 1,
        deadline_unix_ms: 0,
        payload_digest: vec![1; 32],
        payload: Some(payload),
    }
}

fn repository_parameters(value: Value) -> EncodedValue {
    EncodedValue {
        codec: REPOSITORY_TOOL_DOCUMENT_CODEC.to_owned(),
        body: Some(encoded_value::Body::InlineBytes(
            serde_json::to_vec(&value).unwrap(),
        )),
        media_type: Some(REPOSITORY_TOOL_DOCUMENT_MEDIA_TYPE.to_owned()),
        schema_uri: None,
    }
}

fn repository_result_document(value: Option<&EncodedValue>) -> Value {
    let encoded = value.expect("encoded repository result");
    let encoded_value::Body::InlineBytes(bytes) =
        encoded.body.as_ref().expect("inline repository result")
    else {
        panic!("repository result was not inline");
    };
    serde_json::from_slice(bytes).unwrap()
}

async fn execute_repository_tool(
    handler: &EndpointCommandHandler,
    fixture: &GitFixture,
    tool_name: &str,
    parameters: Value,
) -> RepositoryToolResult {
    let outcome = handler
        .handle_command(endpoint_command(
            endpoint_command::Payload::ExecuteRepositoryTool(ExecuteRepositoryToolCommand {
                materialization: Some(fixture.fence()),
                tool_name: tool_name.to_owned(),
                parameters: Some(repository_parameters(parameters)),
            }),
        ))
        .await
        .unwrap();
    let command_result::Outcome::RepositoryTool(result) = outcome else {
        panic!("unexpected repository tool outcome");
    };
    result
}

#[tokio::test]
async fn status_adopts_only_the_exact_server_pinned_repository_root() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let fence = fixture.root_fence();
    let canonical_workspace = fixture.workspace.canonicalize().unwrap();

    let missing = handler
        .get_materialization_status(
            GetMaterializationStatusCommand {
                materialization: Some(fence.clone()),
                expected_path: String::new(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(missing.code, "invalid_worktree_path");

    let wrong_path = handler
        .get_materialization_status(
            GetMaterializationStatusCommand {
                materialization: Some(fence.clone()),
                expected_path: canonical_workspace
                    .join("not-the-root")
                    .display()
                    .to_string(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(wrong_path.code, "worktree_missing");

    let outcome = handler
        .get_materialization_status(
            GetMaterializationStatusCommand {
                materialization: Some(fence.clone()),
                expected_path: canonical_workspace.display().to_string(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let command_result::Outcome::Materialization(observed) = outcome else {
        panic!("repository-root status result");
    };
    assert_eq!(observed.materialization.as_ref(), Some(&fence));
    assert_eq!(
        observed.materialized_path,
        canonical_workspace.display().to_string()
    );
    assert_eq!(observed.head_sha.as_deref(), Some(fixture.head.as_str()));
    assert!(!observed.is_dirty);
    assert_eq!(
        handler
            .materialization(&fence, &CancellationToken::new())
            .await
            .unwrap()
            .0
            .kind,
        MaterializationKind::RepositoryRoot
    );
    drop(handler);

    let restarted = fixture.handler();
    restarted
        .get_materialization_status(
            GetMaterializationStatusCommand {
                materialization: Some(fence.clone()),
                expected_path: canonical_workspace.display().to_string(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        restarted
            .materialization(&fence, &CancellationToken::new())
            .await
            .unwrap()
            .0
            .kind,
        MaterializationKind::RepositoryRoot
    );
}

#[tokio::test]
async fn commit_missing_identity_is_known_leaves_the_index_unchanged_and_can_retry() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    std::fs::write(materialization.path.join("README.md"), "updated\n").unwrap();
    git(&materialization.path, ["config", "user.name", ""]);
    git(&materialization.path, ["config", "user.email", ""]);
    let index_path = PathBuf::from(git(
        &materialization.path,
        ["rev-parse", "--path-format=absolute", "--git-path", "index"],
    ));
    let index_before = std::fs::read(&index_path).unwrap();

    let error = handler
        .handle_command(endpoint_command(endpoint_command::Payload::GitCommit(
            GitCommitCommand {
                materialization: Some(fixture.fence()),
                message: "update readme".to_owned(),
                paths: Vec::new(),
            },
        )))
        .await
        .expect_err("missing identity must reject the commit");
    assert_eq!(error.code, "git_identity_missing");
    assert_eq!(error.kind, FailureKind::FailedPrecondition);
    assert!(!error.retryable);
    assert_eq!(error.certainty, FailureCertainty::Known);
    assert_eq!(std::fs::read(index_path).unwrap(), index_before);
    assert!(git(&materialization.path, ["diff", "--cached", "--name-only"]).is_empty());

    git(
        &materialization.path,
        ["config", "user.name", "Athena Test"],
    );
    git(
        &materialization.path,
        ["config", "user.email", "athena-test@example.com"],
    );
    let outcome = handler
        .handle_command(endpoint_command(endpoint_command::Payload::GitCommit(
            GitCommitCommand {
                materialization: Some(fixture.fence()),
                message: "update readme".to_owned(),
                paths: Vec::new(),
            },
        )))
        .await
        .expect("a new claim can retry immediately after identity is configured");
    assert!(matches!(outcome, command_result::Outcome::GitCommit(_)));
}

#[tokio::test]
async fn commit_replay_finds_its_receipt_before_requiring_current_identity() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    std::fs::write(materialization.path.join("README.md"), "updated\n").unwrap();
    let command_id = Uuid::new_v4().to_string();
    let command = GitCommitCommand {
        materialization: Some(fixture.fence()),
        message: "update readme".to_owned(),
        paths: Vec::new(),
    };

    let first = handler
        .git_commit(&command_id, command.clone(), &CancellationToken::new())
        .await
        .expect("first execution commits the change");
    let command_result::Outcome::GitCommit(first) = first else {
        panic!("expected commit outcome")
    };

    git(&materialization.path, ["config", "user.name", ""]);
    git(&materialization.path, ["config", "user.email", ""]);

    let replay = handler
        .git_commit(&command_id, command, &CancellationToken::new())
        .await
        .expect("receipt replay must not depend on current Git identity");
    let command_result::Outcome::GitCommit(replay) = replay else {
        panic!("expected replayed commit outcome")
    };
    assert_eq!(replay.commit_sha, first.commit_sha);
    assert_eq!(
        git(&materialization.path, ["rev-parse", "HEAD"]),
        first.commit_sha
    );
}

#[tokio::test]
async fn commit_failure_after_staging_is_reconciled_and_can_retry() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    std::fs::write(materialization.path.join("README.md"), "updated\n").unwrap();
    git(&materialization.path, ["config", "commit.gpgSign", "true"]);
    git(
        &materialization.path,
        ["config", "gpg.program", "/definitely/missing/athena-gpg"],
    );

    let error = handler
        .handle_command(endpoint_command(endpoint_command::Payload::GitCommit(
            GitCommitCommand {
                materialization: Some(fixture.fence()),
                message: "update readme".to_owned(),
                paths: Vec::new(),
            },
        )))
        .await
        .expect_err("signing failure must preserve staged changes without a commit");
    assert_eq!(error.code, "git_failed");
    assert_eq!(error.certainty, FailureCertainty::Known);
    assert!(error.message.contains("HEAD is unchanged"));
    assert_eq!(
        git(&materialization.path, ["diff", "--cached", "--name-only"]),
        "README.md"
    );
    git(&materialization.path, ["config", "commit.gpgSign", "false"]);
    let outcome = handler
        .handle_command(endpoint_command(endpoint_command::Payload::GitCommit(
            GitCommitCommand {
                materialization: Some(fixture.fence()),
                message: "retry after signing failure".to_owned(),
                paths: Vec::new(),
            },
        )))
        .await
        .expect("a confirmed failure permits a new commit immediately");
    assert!(matches!(outcome, command_result::Outcome::GitCommit(_)));
}

#[tokio::test]
async fn commit_index_lock_rejection_is_known_and_preserves_the_other_lock() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    std::fs::write(materialization.path.join("README.md"), "updated\n").unwrap();
    let index = PathBuf::from(git(
        &materialization.path,
        ["rev-parse", "--path-format=absolute", "--git-path", "index"],
    ));
    let index_before = std::fs::read(&index).unwrap();
    let lock = index.with_extension("lock");
    std::fs::write(&lock, "another operation owns this lock").unwrap();
    let command = GitCommitCommand {
        materialization: Some(fixture.fence()),
        message: "update readme".to_owned(),
        paths: Vec::new(),
    };
    let error = handler
        .git_commit(
            &Uuid::new_v4().to_string(),
            command.clone(),
            &CancellationToken::new(),
        )
        .await
        .expect_err("git add must respect an existing index lock");
    assert_eq!(error.code, "git_failed");
    assert_eq!(error.certainty, FailureCertainty::Known);
    assert!(error.message.contains("index.lock"));
    assert!(error.message.contains("HEAD is unchanged"));
    assert_eq!(std::fs::read(&index).unwrap(), index_before);
    assert_eq!(
        std::fs::read_to_string(&lock).unwrap(),
        "another operation owns this lock"
    );
    std::fs::remove_file(lock).unwrap(); // Only the fixture releases its own lock.
    let outcome = handler
        .git_commit(
            &Uuid::new_v4().to_string(),
            command,
            &CancellationToken::new(),
        )
        .await
        .expect("commit can retry once the competing operation releases its lock");
    assert!(matches!(outcome, command_result::Outcome::GitCommit(_)));
}

#[tokio::test]
async fn commit_signal_interruption_keeps_an_unknown_outcome() {
    use std::os::unix::fs::PermissionsExt;

    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    std::fs::write(materialization.path.join("README.md"), "updated\n").unwrap();
    let helper_dir = tempfile::tempdir().unwrap();
    let signer = helper_dir.path().join("interrupt-git");
    // Git invokes this fixture instead of gpg. Interrupt only that child Git
    // process, exercising a real signal exit rather than a synthetic error.
    std::fs::write(&signer, "#!/bin/sh\nkill -KILL \"$PPID\"\n").unwrap();
    std::fs::set_permissions(&signer, std::fs::Permissions::from_mode(0o700)).unwrap();
    git(&materialization.path, ["config", "commit.gpgSign", "true"]);
    git(
        &materialization.path,
        ["config", "gpg.program", signer.to_str().unwrap()],
    );
    let error = handler
        .git_commit(
            &Uuid::new_v4().to_string(),
            GitCommitCommand {
                materialization: Some(fixture.fence()),
                message: "interrupted commit".to_owned(),
                paths: Vec::new(),
            },
            &CancellationToken::new(),
        )
        .await
        .expect_err("signal termination must not become a settled failure");
    assert_eq!(error.code, "git_interrupted");
    assert_eq!(error.certainty, FailureCertainty::Unknown);
}

#[tokio::test]
async fn commit_failure_reconciliation_retains_uncertain_outcomes() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    let cancellation = CancellationToken::new();
    let before = handler
        .git
        .status(&materialization.path, Some("authoring"), &cancellation)
        .await
        .unwrap();
    for code in [
        "git_timeout",
        "git_io_failed",
        "git_output_too_large",
        "git_invalid_output",
        "cancelled",
        "git_interrupted",
    ] {
        let error = handler
            .reconcile_failed_commit(
                &materialization,
                &before,
                EndpointApplicationError::known_unavailable(
                    code,
                    "execution or result not established",
                ),
                &cancellation,
            )
            .await;
        assert_eq!(error.certainty, FailureCertainty::Unknown, "{code}");
    }
    std::fs::write(materialization.path.join("README.md"), "external update\n").unwrap();
    git(&materialization.path, ["add", "-A"]);
    git(&materialization.path, ["commit", "-m", "external commit"]);
    let error = handler
        .reconcile_failed_commit(
            &materialization,
            &before,
            EndpointApplicationError::known_failed_precondition("git_failed", "failed"),
            &cancellation,
        )
        .await;
    assert_eq!(
        error.certainty,
        FailureCertainty::Unknown,
        "unexpected HEAD movement must not be declared a known failure"
    );
}

#[tokio::test]
async fn managed_materialization_preserves_root_branch_and_survives_restart() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    assert_eq!(
        git(&fixture.workspace, ["branch", "--show-current"]),
        "main"
    );
    assert_eq!(git(&fixture.workspace, ["rev-parse", "HEAD"]), fixture.head);
    assert_eq!(materialization.kind, MaterializationKind::ManagedWorktree);
    assert_eq!(
        git(&materialization.path, ["branch", "--show-current"]),
        "authoring"
    );
    assert_eq!(
        git(&fixture.workspace, ["status", "--porcelain"]),
        "",
        "materialization must not dirty the repository root"
    );
    drop(handler);

    let restarted = fixture.handler();
    restarted
        .get_materialization_status(
            GetMaterializationStatusCommand {
                materialization: Some(fixture.fence()),
                expected_path: materialization.path.display().to_string(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let (recovered, _) = restarted
        .materialization(&fixture.fence(), &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(recovered.path, materialization.path);
    assert_eq!(recovered.fence, fixture.fence());
}

#[tokio::test]
async fn restart_requires_server_binding_observation() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    fixture.ensure(&handler).await;
    drop(handler);

    let other_endpoint_id = Uuid::new_v4().to_string();
    let other = fixture.handler_for_endpoint(&other_endpoint_id);
    let error = other
        .materialization(&fixture.fence(), &CancellationToken::new())
        .await
        .expect_err("another endpoint starts without server-admitted bindings");
    assert_eq!(error.code, "worktree_missing");

    let restarted = fixture.handler();
    assert!(restarted
        .materialization(&fixture.fence(), &CancellationToken::new())
        .await
        .is_err());
}

#[tokio::test]
async fn new_endpoint_rejects_branch_already_checked_out_in_shared_clone() {
    let fixture = GitFixture::new();
    let original = fixture.handler();
    let materialization = fixture.ensure(&original).await;

    let other = fixture.handler_for_endpoint(&Uuid::new_v4().to_string());
    let other_fence = MaterializationFence {
        context_materialization_binding_id: Uuid::new_v4().to_string(),
        ..fixture.fence()
    };
    let error = other
        .ensure_materialization(
            EnsureMaterializationCommand {
                materialization: Some(other_fence),
                commit_sha: fixture.head.clone(),
                requested_path: None,
            },
            &CancellationToken::new(),
        )
        .await
        .expect_err("a second endpoint cannot check out the same branch in one clone");
    assert_eq!(error.code, "existing_worktree_conflict");
    assert_eq!(error.certainty, FailureCertainty::Known);
    assert!(error.message.contains("independent clone"));
    assert!(materialization.path.exists());
    assert!(original
        .materialization(&fixture.fence(), &CancellationToken::new())
        .await
        .is_ok());
}

#[tokio::test]
async fn fast_forward_reconcile_checks_remote_cas_without_changing_root_branch() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;

    std::fs::write(fixture.workspace.join("README.md"), "advanced\n").unwrap();
    git(&fixture.workspace, ["add", "README.md"]);
    git(&fixture.workspace, ["commit", "-m", "advance remote"]);
    let remote_head = git(&fixture.workspace, ["rev-parse", "HEAD"]);
    git(
        &fixture.workspace,
        ["push", "origin", "HEAD:refs/heads/authoring"],
    );

    let outcome = handler
        .reconcile_materialization(
            ReconcileMaterializationCommand {
                materialization: Some(fixture.fence()),
                remote_name: "origin".to_owned(),
                branch_name: "authoring".to_owned(),
                mode: MaterializationReconcileMode::FastForwardOnly as i32,
                expected_remote_head_sha: Some(remote_head.clone()),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let command_result::Outcome::MaterializationReconciled(result) = outcome else {
        panic!("unexpected reconcile outcome");
    };
    assert_eq!(result.head_sha, remote_head);
    assert_eq!(
        git(&materialization.path, ["rev-parse", "HEAD"]),
        remote_head
    );
    assert_eq!(
        git(&materialization.path, ["branch", "--show-current"]),
        "authoring"
    );
    assert_eq!(
        git(&fixture.workspace, ["branch", "--show-current"]),
        "main"
    );
}

#[tokio::test]
async fn discovery_builds_and_lists_a_source_only_inspector() {
    let mut fixture = GitFixture::new();
    let inspector = fixture.workspace.join("inspectors/catalog");
    std::fs::create_dir_all(inspector.join("src")).unwrap();
    std::fs::write(
        fixture.workspace.join("athena.yaml"),
        "discovery:\n  inspectors_paths: [inspectors]\n  scanners: {}\n",
    )
    .unwrap();
    std::fs::write(
        inspector.join("manifest.json"),
        r#"{
          "name": "catalog",
          "version": "0.1.0",
          "display_name": "Catalog",
          "entry": "dist/index.html",
          "multi_run": true
        }"#,
    )
    .unwrap();
    std::fs::write(
        inspector.join("src/index.html"),
        "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
    )
    .unwrap();
    std::fs::write(
        inspector.join("src/inspector.js"),
        "new AthenaBridge().ready();",
    )
    .unwrap();
    git(
        &fixture.workspace,
        ["add", "athena.yaml", "inspectors/catalog"],
    );
    git(
        &fixture.workspace,
        ["commit", "-m", "add source-only inspector"],
    );
    git(
        &fixture.workspace,
        ["push", "origin", "HEAD:refs/heads/authoring"],
    );
    fixture.head = git(&fixture.workspace, ["rev-parse", "HEAD"]);

    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    let outcome = handler
        .discover(
            &Uuid::new_v4().to_string(),
            1,
            DiscoverWorkspaceCommand {
                materialization: Some(fixture.fence()),
                scan_paths: Vec::new(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let command_result::Outcome::Discovery(result) = outcome else {
        panic!("discovery result");
    };
    let snapshot = result.snapshot.expect("discovery snapshot");

    assert_eq!(snapshot.inspectors.len(), 1);
    assert_eq!(snapshot.inspectors[0].name, "catalog");
    assert_eq!(
        snapshot.inspectors[0].build_status,
        athena_proto::discovery::v1::InspectorBuildStatus::Succeeded as i32
    );
    let bundle = materialization
        .path
        .join("inspectors/catalog/dist/index.html");
    assert!(bundle.is_file());
    assert!(std::fs::read_to_string(bundle)
        .unwrap()
        .contains("ATHENA_INSPECTOR_BUILD"));
}

#[tokio::test]
async fn discovery_lists_a_source_only_inspector_when_its_first_build_fails() {
    let mut fixture = GitFixture::new();
    let inspector = fixture.workspace.join("inspectors/broken/src");
    std::fs::create_dir_all(&inspector).unwrap();
    std::fs::write(
        fixture.workspace.join("athena.yaml"),
        "discovery:\n  inspectors_paths: [inspectors]\n  scanners: {}\n",
    )
    .unwrap();
    std::fs::write(
        inspector.join("index.html"),
        "<html><head><!-- LIB --></head><body></body></html>",
    )
    .unwrap();
    std::fs::write(inspector.join("inspector.js"), "console.log('broken');").unwrap();
    git(
        &fixture.workspace,
        ["add", "athena.yaml", "inspectors/broken"],
    );
    git(
        &fixture.workspace,
        ["commit", "-m", "add broken source-only inspector"],
    );
    git(
        &fixture.workspace,
        ["push", "origin", "HEAD:refs/heads/authoring"],
    );
    fixture.head = git(&fixture.workspace, ["rev-parse", "HEAD"]);

    let handler = fixture.handler();
    fixture.ensure(&handler).await;
    let outcome = handler
        .discover(
            &Uuid::new_v4().to_string(),
            1,
            DiscoverWorkspaceCommand {
                materialization: Some(fixture.fence()),
                scan_paths: Vec::new(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let command_result::Outcome::Discovery(result) = outcome else {
        panic!("discovery result");
    };
    let snapshot = result.snapshot.expect("discovery snapshot");

    assert_eq!(snapshot.inspectors.len(), 1);
    assert_eq!(snapshot.inspectors[0].name, "broken");
    assert_eq!(
        snapshot.inspectors[0].build_status,
        athena_proto::discovery::v1::InspectorBuildStatus::Failed as i32
    );
    assert!(snapshot.inspectors[0]
        .build_error
        .as_deref()
        .unwrap()
        .contains("no <!-- APP --> placeholder"));
    assert!(snapshot.inspectors[0].entry.is_none());
}

#[tokio::test]
async fn discovery_reports_a_source_candidate_missing_its_html_template() {
    let mut fixture = GitFixture::new();
    let inspector = fixture.workspace.join("inspectors/broken/src");
    std::fs::create_dir_all(&inspector).unwrap();
    std::fs::write(
        fixture.workspace.join("athena.yaml"),
        "discovery:\n  inspectors_paths: [inspectors]\n  scanners: {}\n",
    )
    .unwrap();
    std::fs::write(inspector.join("index.js"), "console.log('legacy');").unwrap();
    git(
        &fixture.workspace,
        ["add", "athena.yaml", "inspectors/broken"],
    );
    git(
        &fixture.workspace,
        ["commit", "-m", "add malformed source inspector"],
    );
    git(
        &fixture.workspace,
        ["push", "origin", "HEAD:refs/heads/authoring"],
    );
    fixture.head = git(&fixture.workspace, ["rev-parse", "HEAD"]);

    let handler = fixture.handler();
    fixture.ensure(&handler).await;
    let outcome = handler
        .discover(
            &Uuid::new_v4().to_string(),
            1,
            DiscoverWorkspaceCommand {
                materialization: Some(fixture.fence()),
                scan_paths: Vec::new(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let command_result::Outcome::Discovery(result) = outcome else {
        panic!("discovery result");
    };
    let snapshot = result.snapshot.expect("discovery snapshot");

    assert_eq!(snapshot.inspectors.len(), 1);
    assert_eq!(snapshot.inspectors[0].name, "broken");
    assert_eq!(
        snapshot.inspectors[0].build_status,
        athena_proto::discovery::v1::InspectorBuildStatus::Failed as i32
    );
    assert!(snapshot.inspectors[0]
        .build_error
        .as_deref()
        .unwrap()
        .contains("source-backed inspector is missing src/index.html"));
    assert!(snapshot.inspectors[0].entry.is_none());
}

#[tokio::test]
async fn periodic_inspector_observation_detects_edits_while_already_dirty() {
    let fixture = GitFixture::new();
    let server = BundleTestServer::start(BundleServerMode::Fresh).await;
    let handler = fixture.handler_with_control_client(server.client());
    let materialization = fixture.ensure(&handler).await;
    let source = materialization.path.join("athenalabs/inspectors/chart/src");
    std::fs::create_dir_all(&source).unwrap();
    std::fs::write(
        source.join("index.html"),
        "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
    )
    .unwrap();
    std::fs::write(source.join("inspector.js"), "console.log('first')").unwrap();
    let read = |registry: WorkspaceRegistryResult| {
        registry
            .workspaces
            .into_iter()
            .flat_map(|workspace| workspace.authoring_contexts)
            .find(|observation| observation.materialization.as_ref() == Some(&fixture.fence()))
            .unwrap()
            .inspector_catalog
            .unwrap()
    };
    let first = read(
        handler
            .workspace_registry(&CancellationToken::new())
            .await
            .unwrap(),
    );
    let unchanged = read(
        handler
            .workspace_registry(&CancellationToken::new())
            .await
            .unwrap(),
    );
    assert_eq!(
        first, unchanged,
        "unchanged content must not publish another observation"
    );
    std::fs::write(source.join("inspector.js"), "console.log('second')").unwrap();
    let second = read(
        handler
            .workspace_registry(&CancellationToken::new())
            .await
            .unwrap(),
    );
    assert!(second.sequence > first.sequence);
    assert_ne!(
        first.inspectors[0].bundle_revision,
        second.inspectors[0].bundle_revision
    );
}

#[tokio::test]
async fn workspace_registry_does_not_wait_for_an_active_checkout_mutation() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    // Force a stat-cache refresh without changing file contents. Background
    // observation must not write either the root or managed checkout's index.
    let mut indexes = Vec::new();
    for path in [&fixture.workspace, &materialization.path] {
        let index = PathBuf::from(git(
            path,
            ["rev-parse", "--path-format=absolute", "--git-path", "index"],
        ));
        std::fs::File::open(path.join("README.md"))
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1))
            .unwrap();
        indexes.push((
            index.clone(),
            std::fs::read(&index).unwrap(),
            std::fs::metadata(&index).unwrap().modified().unwrap(),
        ));
    }
    let checkout = handler.workspace_lock(&fixture.workspace_id).unwrap();
    let _mutation = checkout.lock().await;
    let registry = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        handler.snapshot(&CancellationToken::new()),
    )
    .await
    .expect("sync observation must not wait for a build's mutation lock")
    .unwrap();
    assert!(registry
        .authoring_contexts
        .iter()
        .any(|observation| observation.materialization.as_ref() == Some(&fixture.fence())));
    for (index, bytes, modified) in indexes {
        assert_eq!(std::fs::read(&index).unwrap(), bytes);
        assert_eq!(
            std::fs::metadata(index).unwrap().modified().unwrap(),
            modified
        );
    }
}

#[tokio::test]
async fn workspace_registry_observes_tracked_changes_from_inspector_preparation() {
    let fixture = GitFixture::new();
    let server = BundleTestServer::start(BundleServerMode::Fresh).await;
    let handler = fixture.handler_with_control_client(server.client());
    let materialization = fixture.ensure(&handler).await;
    let inspector = materialization.path.join("athenalabs/inspectors/catalog");
    std::fs::create_dir_all(inspector.join("src")).unwrap();
    std::fs::create_dir_all(inspector.join("dist")).unwrap();
    std::fs::write(
        inspector.join("src/index.html"),
        "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
    )
    .unwrap();
    std::fs::write(
        inspector.join("src/inspector.js"),
        "console.log('catalog');",
    )
    .unwrap();
    std::fs::write(inspector.join("dist/index.html"), "<html>old bundle</html>").unwrap();
    git(
        &materialization.path,
        ["add", "athenalabs/inspectors/catalog"],
    );
    git(
        &materialization.path,
        ["commit", "-m", "add inspector with stale dist"],
    );
    let head = git(&materialization.path, ["rev-parse", "HEAD"]);
    assert_eq!(git(&materialization.path, ["status", "--porcelain"]), "");

    let registry = handler
        .workspace_registry(&CancellationToken::new())
        .await
        .unwrap();
    let observation = registry
        .workspaces
        .into_iter()
        .flat_map(|workspace| workspace.authoring_contexts)
        .find(|observation| observation.materialization.as_ref() == Some(&fixture.fence()))
        .unwrap();
    assert!(git(&materialization.path, ["diff", "--name-only"])
        .contains("athenalabs/inspectors/catalog/dist/index.html"));
    assert_eq!(observation.confidence, ObservationConfidence::Exact as i32);
    assert_eq!(
        observation.observed_head_sha.as_deref(),
        Some(head.as_str())
    );
    assert!(
        observation.is_dirty,
        "preparation changed tracked dist files"
    );
    let catalog = observation.inspector_catalog.unwrap();
    assert!(catalog.error.is_none());
    assert!(catalog.inspectors[0].bundle_revision.is_some());
}

#[tokio::test]
async fn inspector_configuration_failure_is_observed_and_recovers_without_losing_bundles() {
    let fixture = GitFixture::new();
    let server = BundleTestServer::start(BundleServerMode::Fresh).await;
    let handler = fixture.handler_with_control_client(server.client());
    let materialization = fixture.ensure(&handler).await;
    let source = materialization
        .path
        .join("athenalabs/inspectors/chart/dist");
    std::fs::create_dir_all(&source).unwrap();
    std::fs::write(source.join("index.html"), "<html>stable</html>").unwrap();
    let refresh = || athena_proto::runtime::endpoint::v1::RefreshInspectorsCommand {
        materialization: Some(fixture.fence()),
    };
    let read = |outcome| {
        let command_result::Outcome::InspectorCatalog(result) = outcome else {
            panic!("expected inspector catalog");
        };
        result.catalog.unwrap()
    };
    let first = read(
        handler
            .refresh_inspector_catalog(refresh(), &CancellationToken::new())
            .await
            .unwrap(),
    );
    let revision = first.inspectors[0].bundle_revision.clone().unwrap();
    std::fs::write(
        materialization.path.join("athena.yaml"),
        "discovery: [invalid",
    )
    .unwrap();
    let failed = read(
        handler
            .refresh_inspector_catalog(refresh(), &CancellationToken::new())
            .await
            .unwrap(),
    );
    assert!(failed.error.is_some());
    assert_eq!(
        failed.inspectors[0].bundle_revision.as_deref(),
        Some(revision.as_str())
    );
    assert_eq!(
        failed.inspectors[0].build_status,
        athena_proto::discovery::v1::InspectorBuildStatus::Failed as i32
    );
    let unchanged = read(
        handler
            .refresh_inspector_catalog(refresh(), &CancellationToken::new())
            .await
            .unwrap(),
    );
    assert_eq!(
        failed, unchanged,
        "persistent errors must not emit repeated observations"
    );
    std::fs::remove_file(materialization.path.join("athena.yaml")).unwrap();
    let recovered = read(
        handler
            .refresh_inspector_catalog(refresh(), &CancellationToken::new())
            .await
            .unwrap(),
    );
    assert!(recovered.error.is_none());
    assert_eq!(
        recovered.inspectors[0].bundle_revision.as_deref(),
        Some(revision.as_str())
    );
    assert_eq!(
        recovered.inspectors[0].build_status,
        athena_proto::discovery::v1::InspectorBuildStatus::Succeeded as i32
    );
}

#[tokio::test]
async fn inspector_refresh_rejects_an_external_branch_switch_during_preparation() {
    let fixture = GitFixture::new();
    let handler = Arc::new(fixture.handler());
    let materialization = fixture.ensure(&handler).await;
    let (_, service) = handler.inspector_runtime(&materialization).await.unwrap();
    let build_gate = service.hold_refresh_for_test();
    let command = athena_proto::runtime::endpoint::v1::RefreshInspectorsCommand {
        materialization: Some(fixture.fence()),
    };
    let refresher = Arc::clone(&handler);
    let refresh = tokio::spawn(async move {
        refresher
            .refresh_inspector_catalog(command, &CancellationToken::new())
            .await
    });
    // The runtime and this test hold two references. The third belongs to
    // refresh_inspectors, reached only after the initial materialization check.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while Arc::strong_count(&service) < 3 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    git(&materialization.path, ["switch", "-c", "external-switch"]);
    drop(build_gate);
    assert!(
        refresh.await.unwrap().is_err(),
        "a result from the old branch must not be published"
    );
    let registry = handler
        .workspace_registry(&CancellationToken::new())
        .await
        .unwrap();
    let observation = registry
        .workspaces
        .into_iter()
        .flat_map(|workspace| workspace.authoring_contexts)
        .find(|observation| observation.materialization.as_ref() == Some(&fixture.fence()))
        .unwrap();
    assert_eq!(
        observation.confidence,
        ObservationConfidence::Uncertain as i32
    );
    assert!(observation.inspector_catalog.is_none());
}

#[tokio::test]
async fn cancelled_inspector_refresh_keeps_checkout_exclusion_until_build_stops() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    let (_, service) = handler.inspector_runtime(&materialization).await.unwrap();
    // Hold preparation at its boundary so cancellation happens while blocking work exists.
    let build_gate = service.hold_refresh_for_test();
    let checkout = handler
        .workspace_lock(&materialization.fence.workspace_id)
        .unwrap();
    let checkout_guard = Arc::new(Arc::clone(&checkout).lock_owned().await);
    let mut refresh = Box::pin(handler.refresh_inspectors(&materialization, checkout_guard));
    assert!(futures_util::poll!(refresh.as_mut()).is_pending());
    drop(refresh);
    assert!(
        checkout.try_lock().is_err(),
        "cancelled awaiter must not admit checkout mutations over an active build"
    );
    drop(build_gate);
    let _guard = tokio::time::timeout(std::time::Duration::from_secs(5), checkout.lock())
        .await
        .unwrap();
}

#[tokio::test]
async fn inspector_refresh_does_not_prepare_a_missing_python_scanner() {
    let fixture = GitFixture::new();
    let server = BundleTestServer::start(BundleServerMode::Fresh).await;
    let handler = fixture.handler_with_control_client(server.client());
    let materialization = fixture.ensure(&handler).await;
    std::fs::write(materialization.path.join("athena.yaml"),
        "discovery:\n  scanners:\n    python:\n      interpreter: /missing/python\n      image_spec:\n        kind: dockerfile\n        platform: linux/amd64\n        fingerprint_mode: context_digest\n        dockerfile: image/Dockerfile\n        context: image\n").unwrap();
    let source = materialization.path.join("athenalabs/inspectors/chart/src");
    std::fs::create_dir_all(&source).unwrap();
    std::fs::write(
        source.join("index.html"),
        "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
    )
    .unwrap();
    std::fs::write(source.join("inspector.js"), "console.log('first')").unwrap();
    let refresh = || athena_proto::runtime::endpoint::v1::RefreshInspectorsCommand {
        materialization: Some(fixture.fence()),
    };
    let command_result::Outcome::InspectorCatalog(first) = handler
        .refresh_inspector_catalog(refresh(), &CancellationToken::new())
        .await
        .unwrap()
    else {
        panic!("inspector catalog result");
    };
    assert_eq!(first.materialization, Some(fixture.fence()));
    assert_eq!(
        first.materialized_path,
        materialization.path.to_string_lossy()
    );
    let first = first.catalog.unwrap().inspectors;
    assert_eq!(first.len(), 1);
    assert!(first[0].bundle_revision.is_some());
    std::fs::write(source.join("inspector.js"), "console.log('second')").unwrap();
    let command_result::Outcome::InspectorCatalog(second) = handler
        .refresh_inspector_catalog(refresh(), &CancellationToken::new())
        .await
        .unwrap()
    else {
        panic!("inspector catalog result");
    };
    let second = second.catalog.unwrap().inspectors;
    assert_ne!(first[0].bundle_revision, second[0].bundle_revision);
}

#[tokio::test]
async fn cancel_command_reaches_a_running_argv_process_group() {
    let fixture = GitFixture::new();
    let handler = Arc::new(fixture.handler());
    fixture.ensure(&handler).await;
    let execute = endpoint_command(endpoint_command::Payload::ExecuteRepositoryTool(
        ExecuteRepositoryToolCommand {
            materialization: Some(fixture.fence()),
            tool_name: "run_command".to_owned(),
            parameters: Some(repository_parameters(serde_json::json!({
                "command": ["/bin/sleep", "30"],
            }))),
        },
    ));
    let target_command_id = execute.command_id.clone();
    let running_handler = Arc::clone(&handler);
    let running = tokio::spawn(async move { running_handler.handle_command(execute).await });

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if handler
                .active_commands
                .lock()
                .expect("active command lock poisoned")
                .contains_key(&target_command_id)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let cancel = endpoint_command(endpoint_command::Payload::Cancel(CancelCommand {
        target_command_id,
        reason: "test cancellation".to_owned(),
    }));
    assert!(matches!(
        handler.handle_command(cancel).await.unwrap(),
        command_result::Outcome::Completed(_)
    ));
    let error = tokio::time::timeout(Duration::from_secs(2), running)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, "cancelled");
}

#[tokio::test]
async fn deadline_preserves_success_that_becomes_known_after_cancellation() {
    let cancellation = CancellationToken::new();
    let observed_cancellation = cancellation.clone();
    let outcome = workspace_commands::await_command_deadline(
        async move {
            observed_cancellation.cancelled().await;
            Ok(completed())
        },
        unix_time_millis() + 10,
        cancellation,
    )
    .await
    .unwrap();

    assert!(matches!(outcome, command_result::Outcome::Completed(_)));
}

#[tokio::test]
async fn apply_patch_uses_hunks_and_internal_digests_and_replays_idempotently() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    std::fs::write(materialization.path.join("obsolete.txt"), "remove me\n").unwrap();
    let command_id = Uuid::new_v4().to_string();
    let command = EndpointCommand {
        command_id: command_id.clone(),
        target_connection_generation: 1,
        deadline_unix_ms: 0,
        payload_digest: vec![7; 32],
        payload: Some(endpoint_command::Payload::ExecuteRepositoryTool(
            ExecuteRepositoryToolCommand {
                materialization: Some(fixture.fence()),
                tool_name: "apply_patch".to_owned(),
                parameters: Some(repository_parameters(serde_json::json!({
                    "patch_text": "*** Begin Patch\n*** Update File: README.md\n@@\n-initial\n+updated\n*** Add File: notes.txt\n+durable\n*** Delete File: obsolete.txt\n*** End Patch",
                }))),
            },
        )),
    };
    let first = handler.handle_command(command.clone()).await.unwrap();
    let second = handler.handle_command(command).await.unwrap();
    assert_eq!(
        std::fs::read_to_string(materialization.path.join("README.md")).unwrap(),
        "updated\n"
    );
    assert_eq!(
        std::fs::read_to_string(materialization.path.join("notes.txt")).unwrap(),
        "durable\n"
    );
    assert!(!materialization.path.join("obsolete.txt").exists());
    let command_result::Outcome::RepositoryTool(first) = first else {
        panic!("unexpected first outcome");
    };
    let command_result::Outcome::RepositoryTool(second) = second else {
        panic!("unexpected replay outcome");
    };
    let first_content = repository_result_document(first.content.as_ref());
    assert!(first_content
        .as_str()
        .is_some_and(|content| content.starts_with("Applied patch to files:\n")));
    athena_core_control::validate_session_tool_output("apply_patch", &first_content)
        .expect("model-facing apply-patch result contract");

    let first_document = repository_result_document(first.metadata.as_ref());
    assert_eq!(
        first_document,
        repository_result_document(second.metadata.as_ref())
    );
    assert_eq!(first_document["operation"], "apply_patch");
    assert_eq!(first_document["files"].as_array().map(Vec::len), Some(3));

    drop(handler);
    let restarted = fixture.handler();
    restarted
        .get_materialization_status(
            GetMaterializationStatusCommand {
                materialization: Some(fixture.fence()),
                expected_path: materialization.path.display().to_string(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(restarted
        .resolve_materialization(&fixture.fence(), &CancellationToken::new())
        .await
        .is_ok());
}

#[tokio::test]
async fn apply_patch_executes_tool_description_examples() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    std::fs::create_dir_all(materialization.path.join("src")).unwrap();
    let target = materialization.path.join("src/app.py");
    std::fs::write(&target, "import torch\n\ndef greet():\n    print(\"Hi\")\n").unwrap();
    std::fs::write(materialization.path.join("obsolete.txt"), "old\n").unwrap();
    let tool = athena_core_control::session_tool_catalog_records()
        .into_iter()
        .find(|tool| tool.name == "apply_patch")
        .unwrap();
    let examples: Vec<_> = tool.description.split("```").skip(1).step_by(2).collect();
    assert_eq!(examples.len(), 2);
    for example in examples {
        execute_repository_tool(
            &handler,
            &fixture,
            "apply_patch",
            serde_json::json!({"patch_text": example.trim()}),
        )
        .await;
    }
    assert_eq!(
        std::fs::read_to_string(target).unwrap(),
        "import json\nimport torch\n\ndef greet():\n    print(\"Hello\")\n"
    );
    assert_eq!(
        std::fs::read_to_string(materialization.path.join("notes.txt")).unwrap(),
        "ready\n\ndone\n"
    );
    assert!(!materialization.path.join("obsolete.txt").exists());
}

#[tokio::test]
async fn apply_patch_explains_numbered_headers_without_mutating() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    for header in ["@@ -1,4 +1,6 @@", "@@ -1 +1 @@", "@@ -0,0 +1,2 @@ section"] {
        let error = handler
            .handle_command(endpoint_command(
                endpoint_command::Payload::ExecuteRepositoryTool(ExecuteRepositoryToolCommand {
                    materialization: Some(fixture.fence()),
                    tool_name: "apply_patch".to_owned(),
                    parameters: Some(repository_parameters(serde_json::json!({
                        "patch_text": format!("*** Begin Patch\n*** Add File: should-not-exist.txt\n+nope\n*** Update File: README.md\n{header}\n-initial\n+changed\n*** End Patch"),
                    }))),
                }),
            ))
            .await
            .unwrap_err();
        assert_eq!(error.code, "patch_conflict");
        assert!(error.message.contains(
            "use `@@` or `@@ <exact source line>`; numbered unified-diff headers aren't supported"
        ));
        assert!(!materialization.path.join("should-not-exist.txt").exists());
        assert_eq!(
            std::fs::read_to_string(materialization.path.join("README.md")).unwrap(),
            "initial\n"
        );
    }
}

#[tokio::test]
async fn apply_patch_preserves_empty_context_lines_in_updates() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    let target = materialization.path.join("script.py");
    std::fs::write(&target, "import pathlib\n\nprint(\"old\")\n").unwrap();

    execute_repository_tool(
        &handler,
        &fixture,
        "apply_patch",
        serde_json::json!({
            "patch_text": "*** Begin Patch\n*** Update File: script.py\n@@\n import pathlib\n\n-print(\"old\")\n+print(\"new\")\n*** End Patch",
        }),
    )
    .await;

    assert_eq!(
        std::fs::read_to_string(target).unwrap(),
        "import pathlib\n\nprint(\"new\")\n"
    );
}

#[tokio::test]
async fn apply_patch_uses_named_anchors_to_disambiguate_repeated_context() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    let target = materialization.path.join("sections.txt");
    std::fs::write(&target, "fn first\nvalue = old\nfn second\nvalue = old\n").unwrap();

    execute_repository_tool(
        &handler,
        &fixture,
        "apply_patch",
        serde_json::json!({
            "patch_text": "*** Begin Patch\n*** Update File: sections.txt\n@@ fn second\n-value = old\n+value = new\n*** End Patch",
        }),
    )
    .await;

    assert_eq!(
        std::fs::read_to_string(target).unwrap(),
        "fn first\nvalue = old\nfn second\nvalue = new\n"
    );
}

#[tokio::test]
async fn apply_patch_end_of_file_anchor_selects_the_final_repeated_context() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    let target = materialization.path.join("tail.txt");
    std::fs::write(&target, "marker\ntail\nmiddle\nmarker\ntail\n").unwrap();

    execute_repository_tool(
        &handler,
        &fixture,
        "apply_patch",
        serde_json::json!({
            "patch_text": "*** Begin Patch\n*** Update File: tail.txt\n@@\n-marker\n-tail\n+marker\n+done\n*** End of File\n*** End Patch",
        }),
    )
    .await;

    assert_eq!(
        std::fs::read_to_string(target).unwrap(),
        "marker\ntail\nmiddle\nmarker\ndone\n"
    );
}

#[tokio::test]
async fn apply_patch_rejects_malformed_update_lines_without_mutating() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    let target = materialization.path.join("malformed.txt");
    std::fs::write(&target, "before\n").unwrap();

    let error = handler
        .handle_command(endpoint_command(
            endpoint_command::Payload::ExecuteRepositoryTool(ExecuteRepositoryToolCommand {
                materialization: Some(fixture.fence()),
                tool_name: "apply_patch".to_owned(),
                parameters: Some(repository_parameters(serde_json::json!({
                    "patch_text": "*** Begin Patch\n*** Update File: malformed.txt\n@@before\n-before\n+after\n*** End Patch",
                }))),
            }),
        ))
        .await
        .unwrap_err();

    assert_eq!(error.code, "invalid_patch");
    assert!(error.message.contains("invalid update line"));
    assert_eq!(std::fs::read_to_string(target).unwrap(), "before\n");
}

#[tokio::test]
async fn apply_patch_validates_every_hunk_before_mutating() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    let error = handler
        .handle_command(endpoint_command(endpoint_command::Payload::ExecuteRepositoryTool(
            ExecuteRepositoryToolCommand {
                materialization: Some(fixture.fence()),
                tool_name: "apply_patch".to_owned(),
                parameters: Some(repository_parameters(serde_json::json!({
                    "patch_text": "*** Begin Patch\n*** Add File: should-not-exist.txt\n+nope\n*** Update File: README.md\n@@\n-stale\n+wrong\n*** End Patch",
                }))),
            },
        )))
        .await
        .unwrap_err();
    assert_eq!(error.code, "patch_conflict");
    assert!(error
        .message
        .contains("update hunk 1 context not found in README.md; expected:\nstale"));
    assert!(!error.message.contains("read token"));
    assert!(!error.message.contains("read the file again"));
    assert!(!materialization.path.join("should-not-exist.txt").exists());
    assert_eq!(
        std::fs::read_to_string(materialization.path.join("README.md")).unwrap(),
        "initial\n"
    );
}

#[tokio::test]
async fn scanner_image_inspection_bootstraps_dirty_source_without_imports() {
    use athena_proto::runtime::endpoint::v1::{
        image_build_source, BuildImageCommand, ImageBuildSource, InspectImageCommand,
        ScannerImageSource,
    };
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    std::fs::write(materialization.path.join("athena.yaml"),
        "discovery:\n  scanners:\n    python:\n      interpreter: missing-python\n      image_spec: {kind: dockerfile, dockerfile: Dockerfile, context: ., platform: linux/amd64, fingerprint_mode: context_digest}\n").unwrap();
    std::fs::write(materialization.path.join("Dockerfile"), "FROM scratch\n").unwrap();
    std::fs::write(
        materialization.path.join("workflow.py"),
        "import unavailable_dependency\n",
    )
    .unwrap();
    let source = ImageBuildSource {
        source: Some(image_build_source::Source::Scanner(ScannerImageSource {
            materialization: Some(fixture.fence()),
            language: "python".to_owned(),
        })),
    };
    let inspected = handler
        .handle_command(endpoint_command(endpoint_command::Payload::InspectImage(
            InspectImageCommand {
                source: Some(source.clone()),
            },
        )))
        .await
        .unwrap();
    let command_result::Outcome::ImageInspection(inspected) = inspected else {
        panic!("expected image inspection");
    };
    assert!(inspected.is_dirty);
    assert_eq!(inspected.commit_sha.as_deref(), Some(fixture.head.as_str()));
    assert!(inspected
        .image_spec
        .as_ref()
        .unwrap()
        .context_digest
        .is_some());

    // Both observations are dirty at the same HEAD. Only the content hash
    // detects this edit, before Docker is invoked or anything is published.
    std::fs::write(
        materialization.path.join("Dockerfile"),
        "FROM scratch\nCOPY . /app\n",
    )
    .unwrap();
    let error = handler
        .handle_command(endpoint_command(endpoint_command::Payload::BuildImage(
            BuildImageCommand {
                source: Some(source),
                expected: Some(inspected),
                image_uri: "example.invalid/test:build".to_owned(),
                timeout_seconds: 3_600,
            },
        )))
        .await
        .unwrap_err();
    assert_eq!(error.code, "image_inputs_changed");
}

#[tokio::test]
async fn published_block_inspection_uses_exact_checkout_and_leaves_authoring_untouched() {
    use athena_proto::{
        discovery::v1::{DockerfileImageSpec, ImageFingerprintMode},
        runtime::endpoint::v1::{
            image_build_source, ImageBuildSource, InspectImageCommand, PublishedBlockImageSource,
        },
    };
    let fixture = GitFixture::new();
    std::fs::write(fixture.workspace.join("Dockerfile"), "FROM scratch\n").unwrap();
    git(&fixture.workspace, ["add", "Dockerfile"]);
    git(&fixture.workspace, ["commit", "-m", "image declaration"]);
    let published_commit = git(&fixture.workspace, ["rev-parse", "HEAD"]);
    git(&fixture.workspace, ["push", "origin", "main"]);
    let published_tree = exact_revision::stage_exact_revision(
        &fixture.workspace,
        &published_commit,
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    let published_spec = image_context::fingerprint(
        &published_tree.scan_root,
        athena_core_control::image_specs::ImageSpec::default(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    // The authoring checkout's Dockerfile is now broken and dirty.
    std::fs::write(fixture.workspace.join("Dockerfile"), "not a dockerfile\n").unwrap();
    let handler = fixture.handler();
    let inspected = handler
        .handle_command(endpoint_command(endpoint_command::Payload::InspectImage(
            InspectImageCommand {
                source: Some(ImageBuildSource {
                    source: Some(image_build_source::Source::Block(
                        PublishedBlockImageSource {
                            workspace_id: fixture.workspace_id.clone(),
                            repo_url: fixture.remote.display().to_string(),
                            commit_sha: published_commit.clone(),
                            block_key: "blocks.py:train".to_owned(),
                            image_spec: Some(DockerfileImageSpec {
                                dockerfile: Some("Dockerfile".to_owned()),
                                context: Some(".".to_owned()),
                                platform: Some("linux/amd64".to_owned()),
                                fingerprint_mode: Some(ImageFingerprintMode::ContextDigest as i32),
                                ..Default::default()
                            }),
                        },
                    )),
                }),
            },
        )))
        .await
        .unwrap();
    let command_result::Outcome::ImageInspection(inspected) = inspected else {
        panic!("expected image inspection");
    };
    assert!(!inspected.is_dirty);
    assert!(inspected.materialization.is_none());
    assert_eq!(
        inspected.image_spec.as_ref().unwrap().context_digest,
        published_spec.context_digest
    );
    assert_eq!(
        inspected.commit_sha.as_deref(),
        Some(published_commit.as_str())
    );
    assert_eq!(
        std::fs::read_to_string(fixture.workspace.join("Dockerfile")).unwrap(),
        "not a dockerfile\n"
    );
    let worktrees = handler
        .workspace(&fixture.workspace_id)
        .unwrap()
        .git_dir
        .join("athena/image-builds/worktrees")
        .join(&fixture.workspace_id);
    assert_eq!(std::fs::read_dir(worktrees).unwrap().count(), 0);
}

#[tokio::test]
#[ignore = "requires Docker and a disposable registry in ATHENA_TEST_IMAGE_REGISTRY"]
async fn docker_image_builds_bootstrap_live_scanners_and_build_exact_published_blocks() {
    use athena_proto::runtime::endpoint::v1::{
        image_build_source, BuildImageCommand, ImageBuildSource, InspectImageCommand,
        PublishedBlockImageSource, ScannerImageSource,
    };
    let registry = std::env::var("ATHENA_TEST_IMAGE_REGISTRY").expect("disposable test registry");
    let fixture = GitFixture::new();
    // An enrolled branch can be unborn: scanner bootstrap cannot require HEAD.
    git(&fixture.workspace, ["update-ref", "-d", "refs/heads/main"]);
    let image_directory = fixture.workspace.join("image");
    std::fs::create_dir(&image_directory).unwrap();
    std::fs::write(
        image_directory.join("Dockerfile"),
        "FROM scratch\nCOPY payload /payload\n",
    )
    .unwrap();
    std::fs::write(image_directory.join("payload"), "committed image inputs\n").unwrap();
    std::fs::write(fixture.workspace.join("athena.yaml"),
        "discovery:\n  scanners:\n    python:\n      interpreter: /missing/python\n      image_spec:\n        kind: dockerfile\n        platform: linux/amd64\n        fingerprint_mode: context_digest\n        dockerfile: image/Dockerfile\n        context: image\n").unwrap();
    std::fs::write(
        fixture.workspace.join("workflow.py"),
        "import missing_dependency\n",
    )
    .unwrap();
    let handler = fixture.handler();
    let image_uri = format!("{registry}/athena-build-test:{}", Uuid::new_v4());
    fixture.adopt_root(&handler).await;
    struct LocalImage(String);
    impl Drop for LocalImage {
        fn drop(&mut self) {
            let _ = Command::new("docker")
                .args(["image", "rm", "--force", &self.0])
                .output();
        }
    }
    let _image = LocalImage(image_uri.clone());
    let scanner_source = ImageBuildSource {
        source: Some(image_build_source::Source::Scanner(ScannerImageSource {
            materialization: Some(fixture.root_fence()),
            language: "python".to_owned(),
        })),
    };
    let inspected = handler
        .handle_command(endpoint_command(endpoint_command::Payload::InspectImage(
            InspectImageCommand {
                source: Some(scanner_source.clone()),
            },
        )))
        .await
        .unwrap();
    let command_result::Outcome::ImageInspection(live) = inspected else {
        panic!("expected inspection")
    };
    assert!(live.is_dirty);
    assert!(live.commit_sha.is_none());
    let built = handler
        .handle_command(endpoint_command(endpoint_command::Payload::BuildImage(
            BuildImageCommand {
                source: Some(scanner_source),
                expected: Some(live.clone()),
                image_uri: image_uri.clone(),
                timeout_seconds: 3600,
            },
        )))
        .await
        .unwrap();
    let command_result::Outcome::ImageBuild(built) = built else {
        panic!("expected scanner build")
    };
    assert_eq!(built.source.as_ref(), Some(&live));
    assert!(built.image_digest.starts_with("sha256:"));
    assert_eq!(built.image_digest.len(), 71);

    // The same inputs retain their content identity after commit/publication.
    git(&fixture.workspace, ["add", "image", "athena.yaml"]);
    git(&fixture.workspace, ["commit", "-m", "publish image inputs"]);
    let published_commit = git(&fixture.workspace, ["rev-parse", "HEAD"]);
    git(&fixture.workspace, ["push", "--force", "origin", "main"]);
    std::fs::write(
        image_directory.join("Dockerfile"),
        "invalid Dockerfile in live authoring\n",
    )
    .unwrap();
    std::fs::write(image_directory.join("payload"), "dirty authoring bytes\n").unwrap();
    let block_source = ImageBuildSource {
        source: Some(image_build_source::Source::Block(
            PublishedBlockImageSource {
                workspace_id: fixture.workspace_id.clone(),
                repo_url: fixture.remote.display().to_string(),
                commit_sha: published_commit.clone(),
                block_key: "blocks.py:train".to_owned(),
                image_spec: live.image_spec.clone(),
            },
        )),
    };
    let inspected = handler
        .handle_command(endpoint_command(endpoint_command::Payload::InspectImage(
            InspectImageCommand {
                source: Some(block_source.clone()),
            },
        )))
        .await
        .unwrap();
    let command_result::Outcome::ImageInspection(published) = inspected else {
        panic!("expected inspection")
    };
    assert_eq!(published.image_spec, live.image_spec);
    assert_eq!(
        published.commit_sha.as_deref(),
        Some(published_commit.as_str())
    );
    assert!(!published.is_dirty);
    let built = handler
        .handle_command(endpoint_command(endpoint_command::Payload::BuildImage(
            BuildImageCommand {
                source: Some(block_source),
                expected: Some(published.clone()),
                image_uri: image_uri.clone(),
                timeout_seconds: 3600,
            },
        )))
        .await
        .unwrap();
    let command_result::Outcome::ImageBuild(built) = built else {
        panic!("expected block build")
    };
    assert_eq!(built.source.as_ref(), Some(&published));
    let registry_image = format!(
        "{}@{}",
        image_uri.rsplit_once(':').unwrap().0,
        built.image_digest
    );
    let inspected = Command::new("docker")
        .args(["buildx", "imagetools", "inspect", &registry_image])
        .output()
        .unwrap();
    assert!(
        inspected.status.success(),
        "pushed digest must identify the built image: {}",
        String::from_utf8_lossy(&inspected.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(image_directory.join("payload")).unwrap(),
        "dirty authoring bytes\n"
    );
    assert_eq!(
        git(&fixture.workspace, ["rev-parse", "HEAD"]),
        published_commit
    );
}

#[tokio::test]
async fn adoption_preserves_dirty_unpublished_work_and_can_return_to_original_endpoint() {
    use athena_proto::runtime::endpoint::v1::{
        AdoptManagedWorktreeCommand, FindManagedWorktreeCommand,
    };
    let fixture = GitFixture::new();
    let original = fixture.handler();
    let local = fixture.ensure(&original).await;
    std::fs::write(local.path.join("README.md"), "unpublished commit\n").unwrap();
    git(&local.path, ["commit", "-am", "unpublished"]);
    let unpublished = git(&local.path, ["rev-parse", "HEAD"]);
    std::fs::write(local.path.join("README.md"), "dirty edits\n").unwrap();
    std::fs::write(local.path.join("untracked.txt"), "keep me\n").unwrap();
    drop(original);
    let endpoint2 = Uuid::new_v4().to_string();
    let next = fixture.handler_for_endpoint(&endpoint2);
    let found = next
        .find_managed_worktree(
            FindManagedWorktreeCommand {
                workspace_id: fixture.workspace_id.clone(),
                branch_name: fixture.fence().branch_name,
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(
        matches!(found, command_result::Outcome::ManagedWorktreeFound(result) if result.worktree_path.as_deref() == Some(local.path.to_str().unwrap()))
    );
    let fence2 = MaterializationFence {
        context_materialization_binding_id: Uuid::new_v4().to_string(),
        ..fixture.fence()
    };
    let command = AdoptManagedWorktreeCommand {
        worktree_path: local.path.display().to_string(),
        materialization: Some(fence2.clone()),
    };
    for _ in 0..2 {
        let result = next
            .adopt_managed_worktree(command.clone(), &CancellationToken::new())
            .await
            .unwrap();
        let command_result::Outcome::Materialization(result) = result else {
            panic!("materialization");
        };
        assert!(result.is_dirty);
        assert_eq!(result.head_sha.as_deref(), Some(unpublished.as_str()));
        assert_eq!(result.materialized_path, local.path.display().to_string());
    }
    drop(next);
    let restarted = fixture.handler_for_endpoint(&endpoint2);
    restarted
        .get_materialization_status(
            GetMaterializationStatusCommand {
                materialization: Some(fence2.clone()),
                expected_path: local.path.display().to_string(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    restarted
        .adopt_managed_worktree(command, &CancellationToken::new())
        .await
        .unwrap();
    drop(restarted);
    let returned = fixture.handler();
    assert!(returned
        .materialization(&fixture.fence(), &CancellationToken::new())
        .await
        .is_err());
    // A stale delete for B1 must not remove B2's checkout at B1's original path.
    returned
        .delete_materialization(
            athena_proto::runtime::endpoint::v1::DeleteMaterializationCommand {
                materialization: Some(fixture.fence()),
                expected_path: String::new(),
                repository_root: false,
                retirement_operation_id: String::new(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(local.path.exists());
    returned
        .adopt_managed_worktree(
            AdoptManagedWorktreeCommand {
                worktree_path: local.path.display().to_string(),
                materialization: Some(MaterializationFence {
                    context_materialization_binding_id: Uuid::new_v4().to_string(),
                    ..fixture.fence()
                }),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(local.path.join("README.md")).unwrap(),
        "dirty edits\n"
    );
    assert_eq!(
        std::fs::read_to_string(local.path.join("untracked.txt")).unwrap(),
        "keep me\n"
    );
    assert_eq!(git(&local.path, ["rev-parse", "HEAD"]), unpublished);
}

#[tokio::test]
async fn adoption_reobserves_checkout_after_restart_without_local_receipt() {
    use athena_proto::runtime::endpoint::v1::{
        AdoptManagedWorktreeCommand, FindManagedWorktreeCommand,
    };
    let fixture = GitFixture::new();
    let original = fixture.handler();
    let local = fixture.ensure(&original).await;
    drop(original);
    let endpoint2 = Uuid::new_v4().to_string();
    let next = fixture.handler_for_endpoint(&endpoint2);
    next.adopt_managed_worktree(
        AdoptManagedWorktreeCommand {
            worktree_path: local.path.display().to_string(),
            materialization: Some(MaterializationFence {
                context_materialization_binding_id: Uuid::new_v4().to_string(),
                ..fixture.fence()
            }),
        },
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    drop(next);
    let retry = fixture.handler_for_endpoint(&endpoint2);
    let found = retry
        .find_managed_worktree(
            FindManagedWorktreeCommand {
                workspace_id: fixture.workspace_id.clone(),
                branch_name: fixture.fence().branch_name,
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(
        matches!(found, command_result::Outcome::ManagedWorktreeFound(result) if result.worktree_path.as_deref() == Some(local.path.to_str().unwrap()))
    );
    let replacement = MaterializationFence {
        context_materialization_binding_id: Uuid::new_v4().to_string(),
        ..fixture.fence()
    };
    retry
        .adopt_managed_worktree(
            AdoptManagedWorktreeCommand {
                worktree_path: local.path.display().to_string(),
                materialization: Some(replacement.clone()),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let owned = retry.materializations.read().unwrap();
    assert_eq!(owned.len(), 1);
    assert!(owned.contains_key(&replacement.context_materialization_binding_id));
}

#[tokio::test]
async fn adoption_discovers_moved_worktree_without_local_ownership_metadata() {
    use athena_proto::runtime::endpoint::v1::FindManagedWorktreeCommand;
    let fixture = GitFixture::new();
    let original = fixture.handler();
    let local = fixture.ensure(&original).await;
    drop(original);
    let moved = fixture
        .workspace
        .parent()
        .unwrap()
        .join("arbitrary checkout name");
    git(
        &fixture.workspace,
        [
            "worktree",
            "move",
            local.path.to_str().unwrap(),
            moved.to_str().unwrap(),
        ],
    );
    // A stale file from an older binary is neither read nor repaired.
    let metadata = fixture.workspace.join(".git/athena");
    std::fs::create_dir_all(&metadata).unwrap();
    let stale = metadata.join(format!(
        "workspace-materializations-{}.json",
        fixture.workspace_id
    ));
    std::fs::write(&stale, "invalid obsolete metadata").unwrap();
    let next = fixture.handler_for_endpoint(&Uuid::new_v4().to_string());
    let found = next
        .find_managed_worktree(
            FindManagedWorktreeCommand {
                workspace_id: fixture.workspace_id.clone(),
                branch_name: fixture.fence().branch_name,
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let command_result::Outcome::ManagedWorktreeFound(result) = found else {
        panic!("discovery");
    };
    assert_eq!(
        result.worktree_path.unwrap(),
        moved.canonicalize().unwrap().display().to_string()
    );
    assert_eq!(
        std::fs::read_to_string(stale).unwrap(),
        "invalid obsolete metadata"
    );
}

#[tokio::test]
async fn adoption_rejects_missing_and_ambiguous_checkouts_without_materializing() {
    use athena_proto::runtime::endpoint::v1::{
        AdoptManagedWorktreeCommand, FindManagedWorktreeCommand,
    };
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let missing_path = fixture.workspace.parent().unwrap().join("missing-checkout");
    let probe = FindManagedWorktreeCommand {
        workspace_id: fixture.workspace_id.clone(),
        branch_name: fixture.fence().branch_name,
    };
    let found = handler
        .find_managed_worktree(probe.clone(), &CancellationToken::new())
        .await
        .unwrap();
    assert!(
        matches!(found, command_result::Outcome::ManagedWorktreeFound(found) if found.worktree_path.is_none())
    );
    handler
        .adopt_managed_worktree(
            AdoptManagedWorktreeCommand {
                worktree_path: missing_path.display().to_string(),
                materialization: Some(MaterializationFence {
                    context_materialization_binding_id: Uuid::new_v4().to_string(),
                    ..fixture.fence()
                }),
            },
            &CancellationToken::new(),
        )
        .await
        .expect_err("adoption must not create a missing checkout");
    assert!(!missing_path.exists());
    fixture.ensure(&handler).await;
    let duplicate = fixture.workspace.parent().unwrap().join("duplicate");
    git(
        &fixture.workspace,
        [
            "worktree",
            "add",
            "--force",
            duplicate.to_str().unwrap(),
            "authoring",
        ],
    );
    let error = handler
        .find_managed_worktree(probe, &CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.code, "ambiguous_worktree_ownership");
    assert_eq!(git(&fixture.workspace, ["rev-parse", "HEAD"]), fixture.head);
}

#[tokio::test]
async fn inspector_upload_retry_commits_existing_create_only_bytes() {
    let server = BundleTestServer::start(BundleServerMode::Fresh).await;
    let bytes = athena_core_control::inspector_bundle::encode([(
        "dist/index.html",
        b"uploaded".as_slice(),
    )])
    .unwrap();
    let revision = athena_core_control::inspector_bundle::revision(&bytes);
    server.state.lock().unwrap().inspector_upload = Some(bytes.clone());
    server
        .client()
        .upload_inspector_bundle(Uuid::new_v4(), &revision, bytes)
        .await
        .unwrap();
    let snapshot = server.snapshot();
    assert_eq!(
        snapshot.requests,
        ["inspector_prepare", "inspector_put", "inspector_commit"]
    );
    assert!(snapshot.inspector_revisions.contains(&revision));
}

#[tokio::test]
async fn inspector_publication_waits_for_storage_and_retries_without_duplicate_uploads() {
    let workspace = tempfile::tempdir().unwrap();
    let dist = workspace.path().join("athenalabs/inspectors/chart/dist");
    std::fs::create_dir_all(&dist).unwrap();
    std::fs::write(dist.join("index.html"), "<html>first</html>").unwrap();
    let builder = Arc::new(StdMutex::new(
        crate::inspector::InspectorBuilder::new(workspace.path()).unwrap(),
    ));
    let service = crate::inspector::InspectorService::new(workspace.path(), builder).unwrap();
    let first = service.refresh().unwrap()[0]
        .bundle_revision
        .clone()
        .unwrap();
    assert!(service.observation().unwrap().inspectors[0]
        .bundle_revision
        .is_none());
    let server = BundleTestServer::start(BundleServerMode::Fresh).await;
    let binding = Uuid::new_v4();
    service.upload_prepared(&server.client(), binding).await;
    assert_eq!(
        service.observation().unwrap().inspectors[0]
            .bundle_revision
            .as_deref(),
        Some(first.as_str())
    );
    service.upload_prepared(&server.client(), binding).await;
    assert_eq!(
        server.snapshot().requests,
        ["inspector_prepare", "inspector_put", "inspector_commit"]
    );
    std::fs::write(dist.join("index.html"), "<html>second</html>").unwrap();
    let second = service.refresh().unwrap()[0]
        .bundle_revision
        .clone()
        .unwrap();
    let unavailable = ControlClient::new("http://127.0.0.1:1", Some("test".into())).unwrap();
    service.upload_prepared(&unavailable, binding).await;
    let failed = service.observation().unwrap();
    assert_eq!(
        failed.inspectors[0].bundle_revision.as_deref(),
        Some(first.as_str())
    );
    assert_eq!(
        failed.inspectors[0].build_status,
        athena_proto::discovery::v1::InspectorBuildStatus::Failed as i32
    );
    service.upload_prepared(&server.client(), binding).await;
    assert_eq!(
        service.observation().unwrap().inspectors[0]
            .bundle_revision
            .as_deref(),
        Some(second.as_str())
    );
    assert_eq!(server.snapshot().inspector_revisions.len(), 2);
}
