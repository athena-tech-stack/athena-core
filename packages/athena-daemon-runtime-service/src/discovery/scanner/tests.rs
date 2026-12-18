use super::*;

use athena_proto::{
    discovery::v1::{
        AuthoredResourceSpec, BlockEnvironment, BlockRegistry, ConfigRef, DiscoveredBlock,
    },
    execution::v1::ExecutionBackend,
    runtime::scanner::v1::{ScanResult, ScannerHello},
    value::v1::{encoded_value, EncodedValue},
};
use std::collections::BTreeSet;

fn environment() -> BlockEnvironment {
    BlockEnvironment {
        image: None,
        image_spec: None,
        executable: vec!["python".to_owned()],
        resources: Some(AuthoredResourceSpec::default()),
        backends: Some(athena_proto::discovery::v1::ExecutionBackends {
            values: vec![ExecutionBackend::Process as i32],
        }),
        environment_variables: Vec::new(),
    }
}

fn block(config_ref: Option<ConfigRef>) -> DiscoveredBlock {
    DiscoveredBlock {
        block_key: "blocks/train.py:train".to_owned(),
        name: "train".to_owned(),
        inputs: Vec::new(),
        outputs: Vec::new(),
        config_ref,
        secrets: Vec::new(),
        environment: Some(environment()),
        description: None,
        language: "python".to_owned(),
    }
}

fn registry(blocks: Vec<DiscoveredBlock>) -> BlockRegistry {
    BlockRegistry {
        registry_revision: DISCOVERY_REGISTRY_REVISION,
        blocks,
        workflows: Vec::new(),
    }
}

fn encoded_config(value: serde_json::Value) -> EncodedValue {
    EncodedValue {
        codec: BLOCK_CONFIG_CODEC.to_owned(),
        body: Some(encoded_value::Body::InlineBytes(
            serde_json::to_vec(&value).unwrap(),
        )),
        media_type: Some(BLOCK_CONFIG_MEDIA_TYPE.to_owned()),
        schema_uri: Some(BLOCK_CONFIG_SCHEMA_URI.to_owned()),
    }
}

#[test]
fn interpreter_is_parsed_without_a_shell() {
    assert_eq!(
        parse_interpreter_argv("uv run 'python'").unwrap(),
        vec!["uv", "run", "python"]
    );
    assert_eq!(
        parse_interpreter_argv("'/repo path/.venv/bin/python' -I").unwrap(),
        vec!["/repo path/.venv/bin/python", "-I"]
    );
    assert!(parse_interpreter_argv("'unterminated").is_err());
    assert!(parse_interpreter_argv("python\0evil").is_err());
}

#[test]
fn scanner_executable_resolution_uses_the_scanned_workspace() {
    let workspace = tempfile::tempdir().unwrap();
    let runner = ScannerRunner::new();
    let scanner = |interpreter: &str| ScannerConfig {
        language: "python".to_owned(),
        extensions: BTreeSet::from([".py".to_owned()]),
        interpreter: Some(interpreter.to_owned()),
        ..ScannerConfig::default()
    };

    let relative = runner
        .invocation(&scanner(".venv/bin/python -I"), workspace.path())
        .unwrap();
    assert_eq!(
        relative.command,
        vec![
            workspace
                .path()
                .join(".venv/bin/python")
                .display()
                .to_string(),
            "-I".to_owned(),
            "-m".to_owned(),
            "athena.discovery.protocol".to_owned(),
        ]
    );

    let bare = runner
        .invocation(&scanner("uv run --frozen python"), workspace.path())
        .unwrap();
    assert_eq!(bare.command[0], "uv");

    let absolute = runner
        .invocation(&scanner("/opt/athena-env/bin/python"), workspace.path())
        .unwrap();
    assert_eq!(absolute.command[0], "/opt/athena-env/bin/python");
}

#[tokio::test]
async fn framed_protocol_round_trips() {
    let (mut writer, mut reader) = tokio::io::duplex(4096);
    let frame = ScannerFrame {
        body: Some(scanner_frame::Body::Hello(ScannerHello {
            protocol_revision: SCANNER_PROTOCOL_REVISION,
            language: "python".to_owned(),
            sdk_version: "0.1.0".to_owned(),
        })),
    };
    let expected = frame.clone();
    let write = tokio::spawn(async move {
        write_frame(&mut writer, &frame, SCANNER_REQUEST_LIMIT_BYTES)
            .await
            .unwrap();
    });

    let actual = read_frame(&mut reader, SCANNER_REQUEST_LIMIT_BYTES)
        .await
        .unwrap();
    write.await.unwrap();

    assert_eq!(actual, expected);
}

#[tokio::test]
async fn truncated_frame_payload_is_a_protocol_error() {
    let mut reader = std::io::Cursor::new(vec![4_u8, 0x0a, 0x01]);

    let error = read_frame(&mut reader, SCANNER_REQUEST_LIMIT_BYTES)
        .await
        .unwrap_err();

    assert!(matches!(error, FrameIoError::TruncatedPayload));
}

#[test]
fn scanner_admission_does_not_compare_package_versions() {
    let mut hello = ScannerHello {
        protocol_revision: SCANNER_PROTOCOL_REVISION,
        language: "python".to_owned(),
        sdk_version: "0.1.0".to_owned(),
    };
    validate_scanner_hello(&hello, "python").expect("older SDK release is admitted");

    hello.sdk_version = "99.0.0".to_owned();
    validate_scanner_hello(&hello, "python").expect("newer SDK release is admitted");
}

#[cfg(unix)]
#[tokio::test]
async fn timeout_terminates_a_scanner_that_never_returns_a_result() {
    let workspace = tempfile::tempdir().unwrap();
    let scanner_script = workspace.path().join("scanner.sh");
    std::fs::write(
        &scanner_script,
        "#!/bin/sh\nprintf '\\023\\012\\021\\010\\010\\022\\006python\\032\\0050.1.0'\nsleep 10\n",
    )
    .unwrap();
    let scanner = ScannerConfig {
        language: "python".to_owned(),
        extensions: BTreeSet::from([".py".to_owned()]),
        interpreter: Some(format!("/bin/sh {}", scanner_script.display())),
        scan_timeout: Duration::from_millis(250),
        ..ScannerConfig::default()
    };

    let error = ScannerRunner::new()
        .run(
            &scanner,
            ScannerRunRequest {
                container_owner: None,
                workspace_path: workspace.path().to_path_buf(),
                scan_paths: None,
                exclude_paths: Vec::new(),
                resolved_image: None,
                startup_deadline: None,
                candidate_paths: Vec::new(),
            },
            CancellationToken::new(),
        )
        .await
        .unwrap_err();

    assert_eq!(error.code, ScannerRunErrorCode::ScanTimeout);
}

#[tokio::test]
async fn startup_and_scan_have_independent_budgets() {
    let root = tempfile::tempdir().unwrap();
    let script = root.path().join("scanner.sh");
    std::fs::write(
        &script,
        "sleep 0.15\nprintf '\\023\\012\\021\\010\\010\\022\\006python\\032\\0050.1.0'\nsleep 10\n",
    )
    .unwrap();
    let mut scanner = ScannerConfig {
        interpreter: Some(format!("/bin/sh {}", script.display())),
        startup_timeout: Duration::from_secs(1),
        scan_timeout: Duration::from_millis(50),
        ..ScannerConfig::default()
    };
    let request = || ScannerRunRequest {
        container_owner: None,
        workspace_path: root.path().to_owned(),
        scan_paths: None,
        exclude_paths: Vec::new(),
        candidate_paths: Vec::new(),
        resolved_image: None,
        startup_deadline: None,
    };
    let started = tokio::time::Instant::now();
    let error = ScannerRunner::new()
        .run(&scanner, request(), CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.code, ScannerRunErrorCode::ScanTimeout);
    assert!(started.elapsed() >= Duration::from_millis(190));
    scanner.startup_timeout = Duration::from_millis(25);
    let error = ScannerRunner::new()
        .run(&scanner, request(), CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.code, ScannerRunErrorCode::StartupTimeout);
}

#[tokio::test]
#[ignore = "requires Docker and python:3.11-slim"]
async fn docker_scanner_mounts_live_source_and_cleans_up_after_timeout() {
    let root = tempfile::tempdir().unwrap();
    let journal = crate::journal::EndpointJournal::open(root.path().join("journal")).unwrap();
    let supervisor = crate::lifecycle::ResourceSupervisor::new(journal.clone(), None);
    std::fs::write(root.path().join("dirty.txt"), "uncommitted source").unwrap();
    let hello = ScannerFrame {
        body: Some(scanner_frame::Body::Hello(ScannerHello {
            protocol_revision: SCANNER_PROTOCOL_REVISION,
            language: "python".to_owned(),
            sdk_version: "0.1.0".to_owned(),
        })),
    }
    .encode_length_delimited_to_vec();
    std::fs::write(
        root.path().join("scanner.py"),
        format!(
            r#"
import os, pathlib, platform, sys, time
assert os.getcwd() == '/athena/workspace'
assert pathlib.Path('dirty.txt').read_text() == 'uncommitted source'
pathlib.Path('container-id').write_text(os.environ['HOSTNAME'])
pathlib.Path('architecture').write_text(platform.machine())
sys.stdout.buffer.write(bytes({hello:?}))
sys.stdout.buffer.flush()
time.sleep(60)
"#
        ),
    )
    .unwrap();
    for use_image_spec in [false, true] {
        let scanner = ScannerConfig {
            image: (!use_image_spec).then(|| "python:3.11-slim".to_owned()),
            image_spec: use_image_spec.then(|| serde_json::from_value::<athena_core_control::image_specs::ImageSpec>(serde_json::json!({"kind":"dockerfile", "dockerfile":"Dockerfile", "context":".", "platform":"linux/amd64", "fingerprint_mode":"context_digest"})).unwrap()),
            interpreter: Some("python /athena/workspace/scanner.py".to_owned()),
            scan_timeout: Duration::from_millis(100),
            ..ScannerConfig::default()
        };
        let error = ScannerRunner::new()
            .run(
                &scanner,
                ScannerRunRequest {
                    container_owner: Some(ScannerCommandOwner {
                        supervisor: supervisor.clone(),
                        command_id: Uuid::new_v4().to_string(),
                        generation: 1,
                    }),
                    workspace_path: root.path().to_owned(),
                    scan_paths: None,
                    exclude_paths: Vec::new(),
                    candidate_paths: vec!["dirty.txt".to_owned()],
                    resolved_image: Some("python:3.11-slim".to_owned()),
                    startup_deadline: None,
                },
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, ScannerRunErrorCode::ScanTimeout, "{error}");
        let container_id = std::fs::read_to_string(root.path().join("container-id")).unwrap();
        let inspected = Command::new("docker")
            .args(["container", "inspect", &container_id])
            .output()
            .await
            .unwrap();
        assert!(
            !inspected.status.success(),
            "timed out scanner container was not removed"
        );
        assert!(journal.recover().await.unwrap().pending_launches.is_empty());
        if use_image_spec {
            assert_eq!(std::fs::read_to_string(root.path().join("architecture")).unwrap(), "x86_64",
            "scanner must run on its declared image_spec platform, independently of the Docker host");
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn sdk_that_cannot_start_is_a_structured_discovery_error() {
    let workspace = tempfile::tempdir().unwrap();
    let scanner_script = workspace.path().join("missing-sdk.sh");
    std::fs::write(
        &scanner_script,
        "#!/bin/sh\necho 'workspace SDK module is unavailable' >&2\nexit 1\n",
    )
    .unwrap();
    let scanner = ScannerConfig {
        language: "python".to_owned(),
        extensions: BTreeSet::from([".py".to_owned()]),
        interpreter: Some(format!("/bin/sh {}", scanner_script.display())),
        scan_timeout: Duration::from_millis(250),
        ..ScannerConfig::default()
    };

    let error = ScannerRunner::new()
        .run(
            &scanner,
            ScannerRunRequest {
                container_owner: None,
                workspace_path: workspace.path().to_path_buf(),
                scan_paths: None,
                exclude_paths: Vec::new(),
                resolved_image: None,
                startup_deadline: None,
                candidate_paths: Vec::new(),
            },
            CancellationToken::new(),
        )
        .await
        .unwrap_err();

    assert_eq!(error.code, ScannerRunErrorCode::SdkUnavailable);
    assert!(error
        .stderr_tail
        .contains("workspace SDK module is unavailable"));
}

#[test]
fn typed_registry_is_admitted_without_workspace_identity() {
    let validated =
        super::super::admission::validate_registry(Some(registry(vec![block(None)])), "python")
            .unwrap();

    assert_eq!(validated.blocks[0].block_key, "blocks/train.py:train");
}

#[test]
fn malformed_typed_registry_is_rejected_at_admission() {
    let mut invalid_revision = registry(Vec::new());
    invalid_revision.registry_revision = 0;
    assert!(
        super::super::admission::validate_registry(Some(invalid_revision), "python")
            .unwrap_err()
            .contains("revision")
    );

    let mut absolute_key = block(None);
    absolute_key.block_key = "/private/workspace/train.py:train".to_owned();
    assert!(super::super::admission::validate_registry(
        Some(registry(vec![absolute_key])),
        "python"
    )
    .unwrap_err()
    .contains("repository-relative"));

    let mut wrong_language = block(None);
    wrong_language.language = "other".to_owned();
    assert!(super::super::admission::validate_registry(
        Some(registry(vec![wrong_language])),
        "python"
    )
    .unwrap_err()
    .contains("configured scanner"));
}

#[test]
fn typed_block_config_is_correlated_by_canonical_block_key() {
    let registry = registry(vec![block(Some(ConfigRef {
        search_path: "conf".to_owned(),
        config_name: "train".to_owned(),
        overrides: vec!["epochs=3".to_owned()],
    }))]);
    let entry = BlockConfigEntry {
        block_key: "blocks/train.py:train".to_owned(),
        config: Some(encoded_config(serde_json::json!({"epochs": 3}))),
        is_composed: false,
    };

    super::super::admission::validate_discovery_details(&[entry.clone()], &[], &registry, "python")
        .unwrap();

    let mut unknown = entry;
    unknown.block_key = "blocks/other.py:other".to_owned();
    assert!(super::super::admission::validate_discovery_details(
        &[unknown],
        &[],
        &registry,
        "python"
    )
    .unwrap_err()
    .contains("does not belong"));
}

#[test]
fn scanner_cannot_silently_omit_default_block_config() {
    let registry = registry(vec![block(None)]);
    let error = super::super::admission::validate_discovery_details(&[], &[], &registry, "python")
        .unwrap_err();

    assert!(error.contains("omitted default config"));
}

#[tokio::test]
#[ignore = "requires uv and the repository Python SDK environment"]
async fn python_workspace_sdk_scanner_round_trip() {
    let workspace = tempfile::tempdir().unwrap();
    std::process::Command::new("git")
        .args(["init", "--quiet"])
        .current_dir(workspace.path())
        .status()
        .unwrap();
    std::fs::create_dir(workspace.path().join("generated")).unwrap();
    std::fs::write(
        workspace.path().join("blocks.py"),
        "from athena import block\n@block()\ndef visible(ctx): return {}\n",
    )
    .unwrap();
    std::fs::write(
        workspace.path().join("generated/hidden.py"),
        "from athena import block\n@block(name='Hidden')\ndef hidden(ctx): pass\n",
    )
    .unwrap();
    let repository_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let sdk_project = repository_root.join("packages/athena-sdk/python");
    let scanner = ScannerConfig {
        language: "python".to_owned(),
        extensions: BTreeSet::from([".py".to_owned()]),
        interpreter: Some(format!(
            "uv run --project '{}' python",
            sdk_project.display()
        )),
        ..ScannerConfig::default()
    };
    let result = ScannerRunner::new()
        .run(
            &scanner,
            ScannerRunRequest {
                container_owner: None,
                workspace_path: workspace.path().to_path_buf(),
                scan_paths: None,
                exclude_paths: vec!["generated".to_owned()],
                resolved_image: None,
                startup_deadline: None,
                candidate_paths: vec!["blocks.py".to_owned(), "generated/hidden.py".to_owned()],
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();

    assert_eq!(
        result.registry.registry_revision,
        DISCOVERY_REGISTRY_REVISION
    );
    assert_eq!(result.registry.blocks.len(), 1);
    let block = &result.registry.blocks[0];
    assert_eq!(block.block_key, "blocks.py:visible");
    assert!(block.environment.as_ref().unwrap().backends.is_none());
    assert_eq!(result.sdk_version, env!("CARGO_PKG_VERSION"));
}

#[allow(dead_code)]
fn result_frame_for_type_check() -> ScannerFrame {
    ScannerFrame {
        body: Some(scanner_frame::Body::Result(ScanResult {
            request_id: Uuid::nil().to_string(),
            block_configs: Vec::new(),
            issues: Vec::new(),
            block_registry: None,
        })),
    }
}

#[tokio::test]
async fn docker_scanner_commits_command_ownership_before_the_container_can_start() {
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir().unwrap();
    let state = directory.path().join("state");
    let journal = crate::journal::EndpointJournal::open(&state).unwrap();
    let docker = directory.path().join("docker");
    let script = r#"#!/usr/bin/env python3
import json, sqlite3, sys
from pathlib import Path
args = sys.argv[1:]
assert args[:2] == ['--host', 'unix:///tmp/scanner-original.sock'], args
args = args[2:]
if args[:2] == ['image', 'inspect']:
    print('sha256:image')
elif args[0] == 'run':
    resource = args[args.index('--label') + 1].split('=', 1)[1]
    db = sqlite3.connect(__DATABASE__)
    row = db.execute('SELECT owner_json, resource_name, docker_host, state FROM launch_intents WHERE resource_id=?', (resource,)).fetchone()
    assert row is not None, 'container started without durable ownership'
    owner = json.loads(row[0])
    assert owner == {'kind': 'scanner', 'command_id': __COMMAND__}, owner
    assert row[1] == args[args.index('--name') + 1]
    assert row[2] == 'unix:///tmp/scanner-original.sock'
    assert row[3] == 'launching'
    assert '--rm' in args and '--init' in args and '--interactive' in args
    assert args[args.index('--workdir') + 1] == '/athena/workspace'
else: sys.exit(65)
"#;
    let command_id = Uuid::new_v4().to_string();
    std::fs::write(
        &docker,
        script
            .replace(
                "__DATABASE__",
                &serde_json::to_string(&state.join("endpoint-journal.sqlite3")).unwrap(),
            )
            .replace("__COMMAND__", &serde_json::to_string(&command_id).unwrap()),
    )
    .unwrap();
    std::fs::set_permissions(&docker, std::fs::Permissions::from_mode(0o700)).unwrap();
    let owner = ScannerCommandOwner {
        supervisor: crate::lifecycle::ResourceSupervisor::with_docker_program(
            journal.clone(),
            docker,
            Some("unix:///tmp/scanner-original.sock".into()),
        ),
        command_id,
        generation: 4,
    };
    let scanner = ScannerConfig {
        language: "python".into(),
        interpreter: Some("python".into()),
        ..ScannerConfig::default()
    };
    let container = container::ScannerContainer::prepare(
        &owner,
        "image",
        &scanner,
        tokio::time::Instant::now() + Duration::from_secs(10),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    let invocation = ScannerRunner::new()
        .invocation(&scanner, Path::new(container::WORKSPACE))
        .unwrap();
    let output = container
        .command("image", &scanner, directory.path(), &invocation)
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    drop(container);
    assert_eq!(
        journal.recover().await.unwrap().pending_launches.len(),
        1,
        "dropping a scanner cannot erase cleanup ownership"
    );
}
