use std::{collections::BTreeMap, fs, process::Command};

use tempfile::TempDir;

use super::*;
use crate::{
    endpoint_application::EndpointWorkspaceRegistration,
    journal::EndpointJournal,
    lifecycle::{AttemptIdentity, ProcessLaunch, ResourceSupervisor},
};

fn git(root: &Path, arguments: &[&str]) -> String {
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(arguments)
        .output()
        .expect("git command");
    assert!(
        output.status.success(),
        "git {:?}: {}",
        arguments,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .expect("UTF-8 git output")
        .trim()
        .to_owned()
}

fn fixture() -> (TempDir, EndpointCommandHandler, String, String, PathBuf) {
    fixture_with_object_format("sha1")
}

fn fixture_with_object_format(
    object_format: &str,
) -> (TempDir, EndpointCommandHandler, String, String, PathBuf) {
    let temp = tempfile::tempdir().expect("temporary directory");
    let root = temp.path().canonicalize().expect("canonical fixture path");
    let remote = root.join("remote.git");
    let workspace = root.join("workspace");
    fs::create_dir(&workspace).expect("workspace directory");
    let remote_output = Command::new("git")
        .args(["init", "--bare"])
        .arg(format!("--object-format={object_format}"))
        .arg(&remote)
        .output()
        .expect("bare repository");
    assert!(remote_output.status.success());
    git(
        &workspace,
        &[
            "init",
            "-b",
            "main",
            &format!("--object-format={object_format}"),
        ],
    );
    git(&workspace, &["config", "user.name", "Athena Test"]);
    git(&workspace, &["config", "user.email", "athena@example.com"]);
    fs::write(workspace.join("value.txt"), "commit-pinned\n").expect("fixture source");
    git(&workspace, &["add", "value.txt"]);
    git(&workspace, &["commit", "-m", "fixture"]);
    let commit = git(&workspace, &["rev-parse", "HEAD"]);
    git(&workspace, &["branch", "session/candidate"]);
    git(&workspace, &["checkout", "session/candidate"]);
    git(
        &workspace,
        &["remote", "add", "origin", &remote.display().to_string()],
    );
    git(&workspace, &["push", "origin", "main", "session/candidate"]);
    fs::write(workspace.join("value.txt"), "session-dirty\n").expect("dirty authoring source");

    let workspace_id = Uuid::new_v4().to_string();
    let endpoint_id = Uuid::new_v4().to_string();
    let handler = EndpointCommandHandler::new(
        endpoint_id,
        [EndpointWorkspaceRegistration {
            workspace_id: workspace_id.clone(),
            local_path: workspace.clone(),
            repo_url: Some(athena_core_control::normalize_repo_identity(
                &remote.display().to_string(),
            )),
            canonical_remote_name: "origin".to_owned(),
        }],
        crate::control_client::ControlClient::new("http://127.0.0.1:1", Some("test".to_owned()))
            .unwrap(),
        CancellationToken::new(),
        crate::lifecycle::ResourceSupervisor::new(
            EndpointJournal::open(temp.path().join("journal")).expect("endpoint journal"),
            None,
        ),
    )
    .expect("endpoint command handler");
    (temp, handler, workspace_id, commit, workspace)
}

fn repository_url(handler: &EndpointCommandHandler, workspace_id: &str) -> String {
    handler.workspaces[workspace_id]
        .repo_url
        .clone()
        .expect("repository URL")
}

fn execution_repository(execution_root: &Path, workspace_id: &str) -> PathBuf {
    execution_root
        .join("repositories")
        .join(format!("{workspace_id}.git"))
}

fn assert_detached_at(worktree: &ExecutionWorktree, commit: &str) {
    assert_eq!(git(worktree.path(), &["rev-parse", "HEAD"]), commit);
    let branch = Command::new("git")
        .arg("-C")
        .arg(worktree.path())
        .args(["symbolic-ref", "-q", "HEAD"])
        .output()
        .expect("inspect detached HEAD");
    assert!(
        !branch.status.success(),
        "execution checkout must be detached"
    );
}

#[tokio::test]
async fn published_commit_is_fetched_without_changing_authoring_state() {
    let (temp, mut handler, workspace_id, old_commit, workspace) = fixture();
    let cancellation = CancellationToken::new();
    let execution_root = temp.path().join("execution");
    let repo_identity = repository_url(&handler, &workspace_id);
    // Enrollment may select a remote other than origin. Resolve relative
    // transports in the enrolled checkout, not in the execution cache.
    git(&workspace, &["remote", "rename", "origin", "published"]);
    git(
        &workspace,
        &["remote", "set-url", "published", "../remote.git"],
    );
    handler
        .workspaces
        .get_mut(&workspace_id)
        .unwrap()
        .canonical_remote_name = "published".to_owned();
    let first = handler
        .create_execution_worktree(
            &execution_root,
            &workspace_id,
            &repo_identity,
            &old_commit,
            &Uuid::new_v4().to_string(),
            &cancellation,
        )
        .await
        .expect("initial cached revision");
    handler
        .remove_execution_worktree(&first, &cancellation)
        .await
        .unwrap();
    let repository = execution_repository(&execution_root, &workspace_id);

    let publisher = temp.path().join("publisher");
    git(
        temp.path(),
        &["clone", "--branch", "main", "remote.git", "publisher"],
    );
    git(&publisher, &["config", "user.name", "Publisher"]);
    git(
        &publisher,
        &["config", "user.email", "publisher@example.com"],
    );
    fs::write(publisher.join("value.txt"), "new published revision\n").unwrap();
    git(&publisher, &["commit", "-am", "publish requested revision"]);
    let commit = git(&publisher, &["rev-parse", "HEAD"]);
    // The branch can advance again; the requested revision must still win.
    fs::write(publisher.join("value.txt"), "later revision\n").unwrap();
    git(&publisher, &["commit", "-am", "advance branch"]);
    git(&publisher, &["push", "origin", "main"]);
    assert_commit_absent(&workspace, &commit);
    assert_commit_absent(&repository, &commit);

    fs::write(workspace.join("private.txt"), "unpublished work\n").unwrap();
    git(&workspace, &["add", "private.txt"]);
    git(
        &workspace,
        &["commit", "-m", "unpublished authoring commit"],
    );
    fs::write(workspace.join("private.txt"), "staged work\n").unwrap();
    git(&workspace, &["add", "private.txt"]);
    fs::write(workspace.join("untracked.txt"), "untracked work\n").unwrap();
    let head = git(&workspace, &["rev-parse", "HEAD"]);
    let refs = git(&workspace, &["show-ref"]);
    let status = git(&workspace, &["status", "--porcelain=v1"]);
    let index = fs::read(workspace.join(".git/index")).unwrap();
    let config = fs::read(workspace.join(".git/config")).unwrap();

    // Exercise both an existing cache and first use of an empty cache.
    for root in [&execution_root, &temp.path().join("cold-execution")] {
        let worktree = handler
            .create_execution_worktree(
                root,
                &workspace_id,
                &repo_identity,
                &commit,
                &Uuid::new_v4().to_string(),
                &cancellation,
            )
            .await
            .expect("fetch newly published exact commit");
        assert_detached_at(&worktree, &commit);
        assert_eq!(
            fs::read_to_string(worktree.path().join("value.txt")).unwrap(),
            "new published revision\n"
        );
        assert!(!worktree.path().join("private.txt").exists());
        handler
            .remove_execution_worktree(&worktree, &cancellation)
            .await
            .unwrap();
    }
    assert_commit_absent(&workspace, &commit);
    assert_eq!(git(&workspace, &["rev-parse", "HEAD"]), head);
    assert_eq!(git(&workspace, &["show-ref"]), refs);
    assert_eq!(
        git(&workspace, &["branch", "--show-current"]),
        "session/candidate"
    );
    assert_eq!(git(&workspace, &["status", "--porcelain=v1"]), status);
    assert_eq!(fs::read(workspace.join(".git/index")).unwrap(), index);
    assert_eq!(fs::read(workspace.join(".git/config")).unwrap(), config);
    assert!(!workspace.join(".git/FETCH_HEAD").exists());
    assert_eq!(
        fs::read_to_string(workspace.join("value.txt")).unwrap(),
        "session-dirty\n"
    );
    assert_eq!(
        fs::read_to_string(workspace.join("private.txt")).unwrap(),
        "staged work\n"
    );
    assert_eq!(
        fs::read_to_string(workspace.join("untracked.txt")).unwrap(),
        "untracked work\n"
    );
}

fn assert_commit_absent(repository: &Path, commit: &str) {
    let output = Command::new("git")
        .arg("-C")
        .arg(repository)
        .args(["cat-file", "-e", &format!("{commit}^{{commit}}")])
        .output()
        .unwrap();
    assert!(
        !output.status.success(),
        "commit must not already exist locally"
    );
}

#[tokio::test]
async fn cold_fetch_preserves_repository_local_ssh_command() {
    let (temp, mut handler, workspace_id, commit, workspace) = fixture();
    let remote = workspace.parent().unwrap().join("remote.git");
    let ssh = workspace.join("authenticated-ssh");
    fs::write(
        &ssh,
        r#"#!/bin/sh
set -eu
for argument do last="$argument"; done
exec sh -c "$last"
"#,
    )
    .unwrap();
    fs::set_permissions(&ssh, fs::Permissions::from_mode(0o700)).unwrap();
    git(
        &workspace,
        &["config", "core.sshCommand", "./authenticated-ssh"],
    );
    git(&workspace, &["config", "ssh.variant", "ssh"]);
    let url = format!("ssh://auth.example{}", remote.display());
    git(&workspace, &["remote", "set-url", "origin", &url]);
    handler.workspaces.get_mut(&workspace_id).unwrap().repo_url = Some(url.clone());
    let config_before = fs::read(workspace.join(".git/config")).unwrap();
    let refs_before = git(&workspace, &["show-ref"]);
    let root = temp.path().join("execution");
    let worktree = handler
        .create_execution_worktree(
            &root,
            &workspace_id,
            &repository_url(&handler, &workspace_id),
            &commit,
            &Uuid::new_v4().to_string(),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_detached_at(&worktree, &commit);
    assert_eq!(
        fs::read(workspace.join(".git/config")).unwrap(),
        config_before
    );
    assert_eq!(git(&workspace, &["show-ref"]), refs_before);
    let cache_config =
        fs::read_to_string(execution_repository(&root, &workspace_id).join("config")).unwrap();
    assert!(!cache_config.contains("fixture-token"));
    assert!(!cache_config.contains("extraHeader"));
    assert_eq!(
        fs::read_to_string(workspace.join("value.txt")).unwrap(),
        "session-dirty\n"
    );
}

#[tokio::test]
async fn unadvertised_published_commit_is_fetched_through_advertised_refs() {
    let (temp, mut handler, workspace_id, _, workspace) = fixture();
    git(&workspace, &["commit", "-am", "published ancestor"]);
    let pinned = git(&workspace, &["rev-parse", "HEAD"]);
    fs::write(workspace.join("value.txt"), "branch tip\n").unwrap();
    git(&workspace, &["commit", "-am", "advance tip"]);
    git(&workspace, &["push", "origin", "session/candidate"]);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    struct Server(std::process::Child);
    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let mut server = Server(
        Command::new("git")
            .args([
                "daemon",
                "--export-all",
                "--reuseaddr",
                "--listen=127.0.0.1",
            ])
            .arg(format!("--port={}", address.port()))
            .arg(format!(
                "--base-path={}",
                workspace.parent().unwrap().display()
            ))
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    );
    for _ in 0..100 {
        if std::net::TcpStream::connect(address).is_ok() {
            break;
        }
        assert!(server.0.try_wait().unwrap().is_none());
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let url = format!("git://{address}/remote.git");
    git(&workspace, &["remote", "set-url", "origin", &url]);
    git(&workspace, &["config", "protocol.version", "0"]);
    handler.workspaces.get_mut(&workspace_id).unwrap().repo_url = Some(url.clone());
    // Prove this server declines the exact request used by the fast path.
    let probe = temp.path().join("probe.git");
    git(temp.path(), &["init", "--bare", probe.to_str().unwrap()]);
    let rejected = Command::new("git")
        .arg("-C")
        .arg(&probe)
        .args(["-c", "protocol.version=0", "fetch", &url, &pinned])
        .output()
        .unwrap();
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("unadvertised object"));
    let refs_before = git(&workspace, &["show-ref"]);
    let worktree = handler
        .create_execution_worktree(
            &temp.path().join("execution"),
            &workspace_id,
            &repository_url(&handler, &workspace_id),
            &pinned,
            &Uuid::new_v4().to_string(),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_detached_at(&worktree, &pinned);
    assert_eq!(git(&workspace, &["show-ref"]), refs_before);
    assert_eq!(
        fs::read_to_string(worktree.path().join("value.txt")).unwrap(),
        "session-dirty\n"
    );
}

#[tokio::test]
async fn cold_http_fetch_uses_gitdir_scoped_helper_and_headers() {
    use std::io::{BufRead, Write};
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    let (temp, mut handler, workspace_id, commit, workspace) = fixture();
    let remote = workspace.parent().unwrap().join("remote.git");
    git(&remote, &["update-server-info"]);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    struct HttpServer(Arc<AtomicBool>, Option<std::thread::JoinHandle<()>>);
    impl Drop for HttpServer {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
            self.1.take().unwrap().join().unwrap();
        }
    }
    let server_stop = stop.clone();
    let _server = HttpServer(
        stop,
        Some(std::thread::spawn(move || {
            while !server_stop.load(Ordering::Relaxed) {
                let (mut stream, _) = match listener.accept() {
                    Ok(connection) => connection,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                        continue;
                    }
                    Err(error) => panic!("HTTP fixture: {error}"),
                };
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                    .unwrap();
                let mut reader = std::io::BufReader::new(&mut stream);
                let mut request = String::new();
                reader.read_line(&mut request).unwrap();
                let mut headers = Vec::new();
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                        break;
                    }
                    headers.push(line.trim().to_ascii_lowercase());
                }
                // Basic athena:fixture-token plus both configured extra headers.
                let authenticated = headers
                    .iter()
                    .any(|h| h == "authorization: basic yxrozw5homzpehr1cmutdg9rzw4=");
                let configured = ["x-fixture: one", "x-fixture: two"].iter().all(|expected| {
                    headers.iter().filter(|h| h.as_str() == *expected).count() == 1
                });
                let path = request
                    .split_whitespace()
                    .nth(1)
                    .unwrap()
                    .split('?')
                    .next()
                    .unwrap();
                let body = path
                    .strip_prefix("/remote.git/")
                    .and_then(|path| fs::read(remote.join(path)).ok());
                let (status, body, extra) = if !authenticated {
                    (
                        "401 Unauthorized",
                        Vec::new(),
                        "WWW-Authenticate: Basic realm=fixture\r\n",
                    )
                } else if !configured {
                    ("403 Forbidden", Vec::new(), "")
                } else if let Some(body) = body {
                    ("200 OK", body, "")
                } else {
                    ("404 Not Found", Vec::new(), "")
                };
                write!(stream, "HTTP/1.1 {status}\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n", body.len()).unwrap();
                stream.write_all(&body).unwrap();
            }
        })),
    );
    let credentials = temp.path().join("credentials.config");
    git(
        &workspace,
        &[
            "config",
            "--file",
            credentials.to_str().unwrap(),
            "credential.helper",
            "",
        ],
    );
    git(
        &workspace,
        &[
            "config",
            "--file",
            credentials.to_str().unwrap(),
            "--add",
            "credential.helper",
            "!f() { printf '%s\\n' username=athena password=fixture-token; }; f",
        ],
    );
    for header in ["X-Fixture: one", "X-Fixture: two"] {
        git(
            &workspace,
            &[
                "config",
                "--file",
                credentials.to_str().unwrap(),
                "--add",
                "http.extraHeader",
                header,
            ],
        );
    }
    git(
        &workspace,
        &[
            "config",
            &format!("includeIf.gitdir:{}/.git.path", workspace.display()),
            credentials.to_str().unwrap(),
        ],
    );
    let url = format!("http://{address}/remote.git");
    git(&workspace, &["remote", "set-url", "origin", &url]);
    handler.workspaces.get_mut(&workspace_id).unwrap().repo_url = Some(url.clone());
    let config_before = fs::read(workspace.join(".git/config")).unwrap();
    let root = temp.path().join("execution");
    let worktree = handler
        .create_execution_worktree(
            &root,
            &workspace_id,
            &url,
            &commit,
            &Uuid::new_v4().to_string(),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_detached_at(&worktree, &commit);
    assert_eq!(
        fs::read(workspace.join(".git/config")).unwrap(),
        config_before
    );
    assert!(!workspace.join(".git/FETCH_HEAD").exists());
    let cache_config =
        fs::read_to_string(execution_repository(&root, &workspace_id).join("config")).unwrap();
    assert!(!cache_config.contains("fixture-token"));
    assert!(!cache_config.contains("extraHeader"));
}

#[tokio::test]
async fn sha256_revision_is_materialized_in_a_matching_cache() {
    let (temp, handler, workspace_id, commit, _) = fixture_with_object_format("sha256");
    assert_eq!(commit.len(), 64);
    let worktree = handler
        .create_execution_worktree(
            &temp.path().join("execution"),
            &workspace_id,
            &repository_url(&handler, &workspace_id),
            &commit,
            &Uuid::new_v4().to_string(),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_detached_at(&worktree, &commit);
    assert_eq!(
        git(worktree.path(), &["rev-parse", "--show-object-format"]),
        "sha256"
    );
}

#[tokio::test]
async fn changed_fetch_remote_is_rejected_even_for_a_cached_commit() {
    let (temp, handler, workspace_id, commit, workspace) = fixture();
    let execution_root = temp.path().join("execution");
    let repo_identity = repository_url(&handler, &workspace_id);
    let cancellation = CancellationToken::new();
    let first = handler
        .create_execution_worktree(
            &execution_root,
            &workspace_id,
            &repo_identity,
            &commit,
            &Uuid::new_v4().to_string(),
            &cancellation,
        )
        .await
        .unwrap();
    let other = temp.path().join("other.git");
    git(
        &workspace,
        &["remote", "set-url", "origin", other.to_str().unwrap()],
    );
    let attempt_id = Uuid::new_v4().to_string();
    let error = handler
        .create_execution_worktree(
            &execution_root,
            &workspace_id,
            &repo_identity,
            &commit,
            &attempt_id,
            &cancellation,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "repository_identity_mismatch");
    assert!(!execution_root
        .join("worktrees")
        .join(&workspace_id)
        .join(attempt_id)
        .exists());
    assert_detached_at(&first, &commit);
}

#[tokio::test]
async fn missing_configured_remote_is_reported() {
    let (temp, handler, workspace_id, commit, workspace) = fixture();
    git(&workspace, &["remote", "remove", "origin"]);
    let error = handler
        .create_execution_worktree(
            &temp.path().join("execution"),
            &workspace_id,
            &repository_url(&handler, &workspace_id),
            &commit,
            &Uuid::new_v4().to_string(),
            &CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "execution_remote_unavailable");
    assert!(error.message.contains("origin"));
}

#[tokio::test]
async fn unpublished_local_commit_is_not_used_as_a_fetch_fallback() {
    let (temp, handler, workspace_id, _, workspace) = fixture();
    git(&workspace, &["commit", "-am", "unpublished revision"]);
    let commit = git(&workspace, &["rev-parse", "HEAD"]);
    let execution_root = temp.path().join("execution");
    let attempt_id = Uuid::new_v4().to_string();
    let error = handler
        .create_execution_worktree(
            &execution_root,
            &workspace_id,
            &repository_url(&handler, &workspace_id),
            &commit,
            &attempt_id,
            &CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "execution_commit_unavailable");
    assert!(error.message.contains(&commit));
    assert_commit_absent(
        &execution_repository(&execution_root, &workspace_id),
        &commit,
    );
    assert!(!execution_root
        .join("worktrees")
        .join(workspace_id)
        .join(attempt_id)
        .exists());
    assert_eq!(git(&workspace, &["rev-parse", "HEAD"]), commit);
}

#[tokio::test]
async fn dispatch_teardown_preserves_the_replacement_checkout() {
    let (temp, handler, workspace_id, commit, workspace) = fixture();
    let execution_root = temp.path().join("execution");
    let first_dispatch = Uuid::new_v4().to_string();
    let second_dispatch = Uuid::new_v4().to_string();
    let repo_url = repository_url(&handler, &workspace_id);

    let first = handler
        .create_execution_worktree(
            &execution_root,
            &workspace_id,
            &repo_url,
            &commit,
            &first_dispatch,
            &CancellationToken::new(),
        )
        .await
        .expect("execution worktree");
    fs::write(first.path().join("value.txt"), "first-attempt\n").expect("mutate first attempt");
    let second = handler
        .create_execution_worktree(
            &execution_root,
            &workspace_id,
            &repo_url,
            &commit,
            &second_dispatch,
            &CancellationToken::new(),
        )
        .await
        .expect("second execution worktree");

    assert_ne!(first.path(), second.path());
    assert_detached_at(&first, &commit);
    assert_detached_at(&second, &commit);
    assert_eq!(
        fs::read_to_string(second.path().join("value.txt")).expect("second execution source"),
        "commit-pinned\n"
    );
    assert_eq!(
        fs::read_to_string(first.path().join("value.txt")).expect("first execution source"),
        "first-attempt\n"
    );
    assert_eq!(
        git(&workspace, &["branch", "--show-current"]),
        "session/candidate"
    );
    assert_eq!(
        fs::read_to_string(workspace.join("value.txt")).expect("authoring source"),
        "session-dirty\n"
    );

    handler
        .remove_execution_worktree(&first, &CancellationToken::new())
        .await
        .expect("remove first execution worktree");
    assert_eq!(
        fs::read_to_string(second.path().join("value.txt")).unwrap(),
        "commit-pinned\n"
    );
    handler
        .remove_execution_worktree(&second, &CancellationToken::new())
        .await
        .expect("remove second execution worktree");
    assert!(!first.path().exists());
    assert!(!second.path().exists());
}

#[tokio::test]
async fn supervised_process_observes_the_exact_execution_worktree() {
    let (temp, handler, workspace_id, commit, workspace) = fixture();
    let execution_root = temp.path().join("execution");
    let attempt_id = Uuid::new_v4().to_string();
    let dispatch_id = Uuid::new_v4().to_string();
    let worktree = handler
        .create_execution_worktree(
            &execution_root,
            &workspace_id,
            &repository_url(&handler, &workspace_id),
            &commit,
            &attempt_id,
            &CancellationToken::new(),
        )
        .await
        .expect("execution worktree");
    let observation = temp.path().join("process-observation.txt");
    let journal =
        EndpointJournal::open(temp.path().join("process-journal")).expect("process journal");
    let supervisor = ResourceSupervisor::new(journal.clone(), None);
    let mut environment = BTreeMap::new();
    environment.insert("PATH".to_owned(), std::env::var("PATH").expect("test PATH"));
    environment.insert(
        "ATHENA_WORKSPACE".to_owned(),
        worktree.path().to_string_lossy().into_owned(),
    );
    let spawned = supervisor
        .spawn_process(
            AttemptIdentity {
                run_id: Uuid::new_v4().to_string(),
                node_id: "observe-source".to_owned(),
                attempt_id,
                dispatch_id,
                compute_endpoint_backend_id: Uuid::new_v4().to_string(),
                execution_generation: 7,
            },
            ProcessLaunch {
                executable: PathBuf::from("/bin/sh"),
                arguments: vec![
                    "-c".to_owned(),
                    concat!(
                        "printf '%s\\n' ",
                        "\"$(pwd)\" ",
                        "\"$(git rev-parse HEAD)\" ",
                        "\"$(git symbolic-ref -q HEAD || true)\" ",
                        "\"$ATHENA_WORKSPACE\" > \"$1\""
                    )
                    .to_owned(),
                    "athena-observe".to_owned(),
                    observation.to_string_lossy().into_owned(),
                ],
                working_directory: worktree.path().to_owned(),
                environment,
            },
        )
        .await
        .expect("supervised process");
    let status = supervisor
        .wait_process_exit(&spawned.resource_id, &[])
        .await
        .expect("process exit");
    assert!(status.status.success());

    let observed = fs::read_to_string(&observation).expect("process observation");
    let lines = observed.lines().collect::<Vec<_>>();
    let worktree_text = worktree.path().to_string_lossy().into_owned();
    assert_eq!(lines.len(), 4);
    assert_eq!(
        Path::new(lines[0]).canonicalize().expect("observed cwd"),
        worktree.path().canonicalize().expect("execution cwd")
    );
    assert_eq!(lines[1], commit);
    assert_eq!(lines[2], "");
    assert_eq!(lines[3], worktree_text);
    assert_eq!(
        fs::read_to_string(workspace.join("value.txt")).expect("authoring source"),
        "session-dirty\n"
    );

    let resource = journal
        .recover()
        .await
        .expect("recover process resource")
        .resources
        .into_iter()
        .find(|resource| resource.resource_id == spawned.resource_id)
        .expect("process resource");
    supervisor
        .cleanup_resource(&resource)
        .await
        .expect("retire process resource");
    handler
        .remove_execution_worktree(&worktree, &CancellationToken::new())
        .await
        .expect("remove execution worktree");
}

#[tokio::test]
async fn poisoned_repository_cache_is_rebuilt_atomically() {
    let (temp, handler, workspace_id, commit, _) = fixture();
    let execution_root = temp.path().join("execution");
    let repository = execution_repository(&execution_root, &workspace_id);
    fs::create_dir_all(&repository).expect("poisoned repository directory");
    fs::write(repository.join("partial-clone"), "poison").expect("poisoned repository");
    let staging = repository
        .parent()
        .expect("repository root")
        .join(format!(".{workspace_id}.staging.git"));
    fs::create_dir_all(&staging).expect("stale staging directory");
    fs::write(staging.join("partial-clone"), "poison").expect("stale staged repository");

    let worktree = handler
        .create_execution_worktree(
            &execution_root,
            &workspace_id,
            &repository_url(&handler, &workspace_id),
            &commit,
            &Uuid::new_v4().to_string(),
            &CancellationToken::new(),
        )
        .await
        .expect("self-healed execution worktree");

    assert_eq!(
        git(&repository, &["rev-parse", "--is-bare-repository"]),
        "true"
    );
    assert!(!staging.exists());
    assert_detached_at(&worktree, &commit);
    assert_eq!(
        fs::read_to_string(worktree.path().join("value.txt")).expect("execution source"),
        "commit-pinned\n"
    );
    handler
        .remove_execution_worktree(&worktree, &CancellationToken::new())
        .await
        .expect("remove healed worktree");
}

#[tokio::test]
async fn exact_owned_path_is_removed_without_a_usable_cache() {
    let (temp, handler, workspace_id, commit, _) = fixture();
    let execution_root = temp.path().join("execution");
    let repo_url = repository_url(&handler, &workspace_id);

    let missing_cache = handler
        .create_execution_worktree(
            &execution_root,
            &workspace_id,
            &repo_url,
            &commit,
            &Uuid::new_v4().to_string(),
            &CancellationToken::new(),
        )
        .await
        .expect("first execution worktree");
    fs::remove_dir_all(&missing_cache.repository).expect("remove cache");
    handler
        .remove_execution_worktree(&missing_cache, &CancellationToken::new())
        .await
        .expect("cleanup without cache");
    assert!(!missing_cache.path().exists());

    let corrupt_cache = handler
        .create_execution_worktree(
            &execution_root,
            &workspace_id,
            &repo_url,
            &commit,
            &Uuid::new_v4().to_string(),
            &CancellationToken::new(),
        )
        .await
        .expect("second execution worktree");
    fs::remove_dir_all(&corrupt_cache.repository).expect("remove healthy cache");
    fs::write(&corrupt_cache.repository, "corrupt").expect("corrupt cache");
    handler
        .remove_execution_worktree(&corrupt_cache, &CancellationToken::new())
        .await
        .expect("cleanup with corrupt cache");
    assert!(!corrupt_cache.path().exists());
}

#[tokio::test]
async fn fresh_process_sweep_removes_orphans_and_preserves_caches() {
    let (temp, handler, workspace_id, commit, workspace) = fixture();
    let execution_root = temp.path().join("execution");
    let repo_url = repository_url(&handler, &workspace_id);
    let first_attempt = Uuid::new_v4().to_string();
    let second_attempt = Uuid::new_v4().to_string();
    let first = handler
        .create_execution_worktree(
            &execution_root,
            &workspace_id,
            &repo_url,
            &commit,
            &first_attempt,
            &CancellationToken::new(),
        )
        .await
        .expect("first orphan");
    let second = handler
        .create_execution_worktree(
            &execution_root,
            &workspace_id,
            &repo_url,
            &commit,
            &second_attempt,
            &CancellationToken::new(),
        )
        .await
        .expect("second orphan");
    let repository = first.repository.clone();
    let staging = repository
        .parent()
        .expect("repository root")
        .join(format!(".{workspace_id}.staging.git"));
    fs::create_dir_all(&staging).expect("orphan staging directory");

    handler
        .sweep_execution_worktrees(&execution_root)
        .await
        .expect("fresh-process sweep");

    assert!(!first.path().exists());
    assert!(!second.path().exists());
    assert!(repository.exists(), "the reusable cache remains");
    assert!(!staging.exists());
    assert!(!git(&repository, &["worktree", "list", "--porcelain"]).contains(&first_attempt));
    assert!(!git(&repository, &["worktree", "list", "--porcelain"]).contains(&second_attempt));
    assert_eq!(
        fs::read_to_string(workspace.join("value.txt")).expect("authoring source"),
        "session-dirty\n"
    );

    let recovered = handler
        .create_execution_worktree(
            &execution_root,
            &workspace_id,
            &repo_url,
            &commit,
            &Uuid::new_v4().to_string(),
            &CancellationToken::new(),
        )
        .await
        .expect("post-sweep execution worktree");
    assert_detached_at(&recovered, &commit);
    handler
        .remove_execution_worktree(&recovered, &CancellationToken::new())
        .await
        .expect("remove post-sweep worktree");
}
