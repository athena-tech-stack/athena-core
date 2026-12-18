use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Component, Path, PathBuf},
    time::Duration,
};

use athena_proto::discovery::v1::{
    BlockConfigEntry, BlockRegistry, DiscoveryIssue, DiscoveryIssueSeverity, DiscoveryIssueStage,
};
use futures_util::future::join_all;
use thiserror::Error;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use super::{
    resolve_repository_path, DiscoveryConfig, DiscoveryConfigError, DiscoveryConfigErrorCode,
    PreparedScanner, ScannerRunError, ScannerRunRequest, ScannerRunner,
};

const GIT_CANDIDATE_TIMEOUT: Duration = Duration::from_secs(10);
const GIT_CANDIDATE_OUTPUT_LIMIT: usize = 64 * 1024 * 1024;

// This bounds files that an inspector may read through the bridge. It is
// intentionally independent of the repository's discovery.exclude_paths.
const INSPECTOR_ALLOWED_FILE_SKIP_DIRECTORIES: &[&str] = &[
    ".git",
    ".venv",
    "venv",
    "__pycache__",
    ".athena",
    "node_modules",
    ".tox",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
];

#[derive(Debug, Clone)]
pub struct DiscoverySnapshot {
    pub registry: BlockRegistry,
    pub block_configs: Vec<BlockConfigEntry>,
    pub issues: Vec<DiscoveryIssue>,
    pub sdk_versions: BTreeMap<String, String>,
    pub config: DiscoveryConfig,
    pub candidate_files: BTreeSet<PathBuf>,
}

#[derive(Debug, Error)]
pub enum DiscoveryScanError {
    #[error("discovery configuration failed: {0}")]
    Config(#[from] DiscoveryConfigError),
    #[error("discovery scanner failed: {0}")]
    Scanner(#[from] ScannerRunError),
    #[error("discovery candidate enumeration failed: {0}")]
    Candidates(String),
}

#[derive(Debug, Clone)]
pub struct DiscoveryCoordinator {
    workspace_path: PathBuf,
    git_archive_tree: bool,
    scanner_runner: ScannerRunner,
    container_owner: super::scanner::ScannerCommandOwner,
}

impl DiscoveryCoordinator {
    pub fn new(
        workspace_path: PathBuf,
        git_archive_tree: bool,
        container_owner: super::scanner::ScannerCommandOwner,
    ) -> Self {
        Self {
            workspace_path,
            container_owner,
            git_archive_tree,
            scanner_runner: ScannerRunner::new(),
        }
    }

    pub async fn scan_once_with_paths(
        &self,
        mut config: DiscoveryConfig,
        scanners: Vec<PreparedScanner>,
        scan_paths: Option<Vec<String>>,
        cancellation: CancellationToken,
    ) -> Result<DiscoverySnapshot, DiscoveryScanError> {
        if let Some(scan_paths) = scan_paths {
            for path in &scan_paths {
                if path.trim() != path || path.is_empty() {
                    return Err(DiscoveryConfigError {
                        code: DiscoveryConfigErrorCode::InvalidPath,
                        message:
                            "DiscoverWorkspace.scan_paths must contain only non-empty trimmed paths"
                                .to_owned(),
                    }
                    .into());
                }
                resolve_repository_path(
                    &self.workspace_path,
                    path,
                    "DiscoverWorkspace.scan_paths",
                )?;
            }
            config.scan_paths = Some(scan_paths);
        }
        let source_root = fs::canonicalize(&self.workspace_path)
            .map_err(|error| DiscoveryScanError::Candidates(error.to_string()))?;
        let mut candidate_files = candidate_files(&source_root, self.git_archive_tree).await?;
        let candidate_paths: Vec<String> = candidate_files
            .iter()
            .map(|path| {
                path.strip_prefix(&source_root)
                    .expect("candidate below source root")
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        let scans = scanners.iter().map(|prepared| {
            let scanner = &prepared.config;
            self.scanner_runner.run(
                scanner,
                ScannerRunRequest {
                    container_owner: Some(self.container_owner.clone()),
                    workspace_path: self.workspace_path.clone(),
                    scan_paths: config.scan_paths.clone(),
                    exclude_paths: config.exclude_paths.clone(),
                    resolved_image: prepared.image.clone(),
                    startup_deadline: Some(prepared.startup_deadline),
                    candidate_paths: candidate_paths.clone(),
                },
                cancellation.child_token(),
            )
        });
        let results = join_all(scans).await;
        let mut issues = config
            .warnings
            .iter()
            .map(|warning| DiscoveryIssue {
                stage: DiscoveryIssueStage::AthenaYaml as i32,
                severity: DiscoveryIssueSeverity::Warning as i32,
                message: warning.message.clone(),
                error_code: Some("athena_yaml_unknown_key".to_owned()),
                hint: Some(format!("Remove or update '{}'.", warning.field)),
                recoverable: true,
                file: Some("athena.yaml".to_owned()),
                ..DiscoveryIssue::default()
            })
            .collect::<Vec<_>>();
        let aggregation = aggregate_scanner_results(results)?;
        let registries = aggregation.registries;
        let mut block_configs = aggregation.block_configs;
        let sdk_versions = aggregation.sdk_versions;
        issues.extend(aggregation.issues);
        block_configs.sort_by(|left, right| left.block_key.cmp(&right.block_key));
        if block_configs
            .windows(2)
            .any(|pair| pair[0].block_key == pair[1].block_key)
        {
            return Err(DiscoveryScanError::Candidates(
                "language scanners returned overlapping block config keys".to_owned(),
            ));
        }
        let registry = merge_registries(registries)?;
        candidate_files.retain(|path| {
            !path
                .strip_prefix(&source_root)
                .expect("candidate below root")
                .components()
                .any(|component| {
                    INSPECTOR_ALLOWED_FILE_SKIP_DIRECTORIES
                        .iter()
                        .any(|excluded| component.as_os_str() == std::ffi::OsStr::new(excluded))
                })
        });
        Ok(DiscoverySnapshot {
            registry,
            block_configs,
            issues,
            sdk_versions,
            config,
            candidate_files,
        })
    }
}

struct ScannerAggregation {
    registries: Vec<BlockRegistry>,
    block_configs: Vec<BlockConfigEntry>,
    issues: Vec<DiscoveryIssue>,
    sdk_versions: BTreeMap<String, String>,
}

fn aggregate_scanner_results(
    results: Vec<Result<super::ScannerRunResult, ScannerRunError>>,
) -> Result<ScannerAggregation, DiscoveryScanError> {
    let mut aggregation = ScannerAggregation {
        registries: Vec::with_capacity(results.len()),
        block_configs: Vec::new(),
        issues: Vec::new(),
        sdk_versions: BTreeMap::new(),
    };
    for result in results {
        let result = result?;
        if aggregation
            .sdk_versions
            .insert(result.language.clone(), result.sdk_version)
            .is_some()
        {
            return Err(DiscoveryScanError::Candidates(format!(
                "multiple scanners returned language '{}'",
                result.language
            )));
        }
        aggregation.registries.push(result.registry);
        aggregation.block_configs.extend(result.block_configs);
        aggregation.issues.extend(result.issues);
    }
    Ok(aggregation)
}

fn merge_registries(registries: Vec<BlockRegistry>) -> Result<BlockRegistry, DiscoveryScanError> {
    let mut blocks = Vec::new();
    let mut workflows = Vec::new();
    for registry in registries {
        if registry.registry_revision != super::DISCOVERY_REGISTRY_REVISION {
            return Err(DiscoveryScanError::Candidates(format!(
                "scanner returned unsupported registry revision {}",
                registry.registry_revision
            )));
        }
        blocks.extend(registry.blocks);
        workflows.extend(registry.workflows);
    }
    blocks.sort_by(|left, right| left.block_key.cmp(&right.block_key));
    if blocks
        .windows(2)
        .any(|pair| pair[0].block_key == pair[1].block_key)
    {
        return Err(DiscoveryScanError::Candidates(
            "language scanners returned overlapping block keys".to_owned(),
        ));
    }
    workflows.sort_by(|left, right| left.workflow_key.cmp(&right.workflow_key));
    if workflows
        .windows(2)
        .any(|pair| pair[0].workflow_key == pair[1].workflow_key)
    {
        return Err(DiscoveryScanError::Candidates(
            "language scanners returned overlapping workflow keys".to_owned(),
        ));
    }
    Ok(BlockRegistry {
        registry_revision: super::DISCOVERY_REGISTRY_REVISION,
        blocks,
        workflows,
    })
}

async fn candidate_files(
    workspace_path: &Path,
    git_archive_tree: bool,
) -> Result<BTreeSet<PathBuf>, DiscoveryScanError> {
    let workspace_path = workspace_path.canonicalize().map_err(|error| {
        DiscoveryScanError::Candidates(format!("could not resolve workspace: {error}"))
    })?;
    if git_archive_tree {
        let root = workspace_path.clone();
        return tokio::task::spawn_blocking(move || walk_archive_tree(&root))
            .await
            .map_err(|error| {
                DiscoveryScanError::Candidates(format!("archive candidate task failed: {error}"))
            })?;
    }

    let mut command = Command::new("git");
    command
        .args(["-c", "core.hooksPath=/dev/null"])
        .arg("-C")
        .arg(&workspace_path)
        .args([
            "ls-files",
            "--cached",
            "--others",
            "--exclude-standard",
            "-z",
        ])
        .env_clear()
        .envs(crate::process_environment::git_process_environment())
        .kill_on_drop(true);
    let output = tokio::time::timeout(GIT_CANDIDATE_TIMEOUT, command.output())
        .await
        .map_err(|_| {
            DiscoveryScanError::Candidates(format!(
                "Git candidate enumeration timed out after {}s",
                GIT_CANDIDATE_TIMEOUT.as_secs()
            ))
        })?
        .map_err(|error| {
            DiscoveryScanError::Candidates(format!(
                "could not enumerate Git discovery candidates: {error}"
            ))
        })?;
    if !output.status.success() {
        return Err(DiscoveryScanError::Candidates(format!(
            "Git candidate enumeration failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    if output.stdout.len() > GIT_CANDIDATE_OUTPUT_LIMIT {
        return Err(DiscoveryScanError::Candidates(format!(
            "Git candidate output exceeds {} bytes",
            GIT_CANDIDATE_OUTPUT_LIMIT
        )));
    }

    let mut candidates = BTreeSet::new();
    for raw_path in output.stdout.split(|byte| *byte == 0) {
        if raw_path.is_empty() {
            continue;
        }
        let relative_path = std::str::from_utf8(raw_path).map_err(|_| {
            DiscoveryScanError::Candidates("Git candidate path is not valid UTF-8".to_owned())
        })?;
        let path = Path::new(relative_path);
        if path.is_absolute()
            || path.components().any(|component| {
                matches!(
                    component,
                    Component::ParentDir | Component::RootDir | Component::Prefix(_)
                )
            })
            || path.components().any(|component| match component {
                Component::Normal(part) => [".git", ".athena"]
                    .iter()
                    .any(|skipped| part == std::ffi::OsStr::new(skipped)),
                _ => false,
            })
        {
            continue;
        }
        let candidate = workspace_path.join(path);
        if candidate.is_file()
            && resolve_repository_path(&workspace_path, path, "candidate").is_ok()
        {
            candidates.insert(candidate);
        }
    }
    Ok(candidates)
}

fn walk_archive_tree(root: &Path) -> Result<BTreeSet<PathBuf>, DiscoveryScanError> {
    fn visit(
        root: &Path,
        directory: &Path,
        candidates: &mut BTreeSet<PathBuf>,
    ) -> Result<(), DiscoveryScanError> {
        let entries = fs::read_dir(directory).map_err(|error| {
            DiscoveryScanError::Candidates(format!(
                "could not read archive directory {}: {error}",
                directory.display()
            ))
        })?;
        for entry in entries {
            let entry = entry.map_err(|error| {
                DiscoveryScanError::Candidates(format!("could not read archive entry: {error}"))
            })?;
            let file_type = entry.file_type().map_err(|error| {
                DiscoveryScanError::Candidates(format!(
                    "could not inspect archive entry {}: {error}",
                    entry.path().display()
                ))
            })?;
            if file_type.is_symlink() {
                continue;
            }
            let path = entry.path();
            let relative = path.strip_prefix(root).expect("walk remains below root");
            if relative.components().any(|component| match component {
                Component::Normal(part) => [".git", ".athena"]
                    .iter()
                    .any(|skipped| part == std::ffi::OsStr::new(skipped)),
                _ => false,
            }) {
                continue;
            }
            if file_type.is_dir() {
                visit(root, &path, candidates)?;
            } else if file_type.is_file() {
                candidates.insert(path);
            }
        }
        Ok(())
    }

    let mut candidates = BTreeSet::new();
    visit(root, root, &mut candidates)?;
    Ok(candidates)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn archive_candidates_skip_runtime_and_symlink_directories() {
        let workspace = tempfile::tempdir().unwrap();
        fs::create_dir_all(workspace.path().join("src")).unwrap();
        fs::create_dir_all(workspace.path().join(".git")).unwrap();
        fs::write(workspace.path().join("src/block.py"), "pass").unwrap();
        fs::write(workspace.path().join(".git/config"), "ignored").unwrap();

        let candidates = candidate_files(workspace.path(), true).await.unwrap();

        let canonical_workspace = workspace.path().canonicalize().unwrap();
        assert!(candidates.contains(&canonical_workspace.join("src/block.py")));
        assert!(!candidates.contains(&canonical_workspace.join(".git/config")));
    }

    #[test]
    fn registries_merge_deterministically_without_endpoint_local_fields() {
        let merged = merge_registries(vec![
            BlockRegistry {
                registry_revision: super::super::DISCOVERY_REGISTRY_REVISION,
                blocks: vec![athena_proto::discovery::v1::DiscoveredBlock {
                    block_key: "z.py:z".to_owned(),
                    inputs: vec![athena_proto::discovery::v1::BlockInput {
                        name: "optional".to_owned(),
                        source_type: "str | None".to_owned(),
                        value_type: athena_proto::workflow::v1::WorkflowValueType::ControlValue
                            .into(),
                        required: Some(false),
                    }],
                    ..Default::default()
                }],
                workflows: Vec::new(),
            },
            BlockRegistry {
                registry_revision: super::super::DISCOVERY_REGISTRY_REVISION,
                blocks: vec![athena_proto::discovery::v1::DiscoveredBlock {
                    block_key: "a.py:a".to_owned(),
                    ..Default::default()
                }],
                workflows: Vec::new(),
            },
        ])
        .unwrap();

        assert_eq!(
            merged
                .blocks
                .iter()
                .map(|block| block.block_key.as_str())
                .collect::<Vec<_>>(),
            vec!["a.py:a", "z.py:z"]
        );
        assert_eq!(
            merged.registry_revision,
            super::super::DISCOVERY_REGISTRY_REVISION
        );
        assert_eq!(merged.blocks[1].inputs[0].required, Some(false));
    }

    #[test]
    fn broken_scanner_fails_discovery() {
        let success = super::super::ScannerRunResult {
            request_id: uuid::Uuid::new_v4(),
            language: "python".to_owned(),
            sdk_version: "1.2.3".to_owned(),
            registry: BlockRegistry {
                registry_revision: super::super::DISCOVERY_REGISTRY_REVISION,
                blocks: Vec::new(),
                workflows: Vec::new(),
            },
            block_configs: Vec::new(),
            issues: Vec::new(),
            stderr_tail: String::new(),
        };
        let failure = super::super::ScannerRunError {
            code: super::super::ScannerRunErrorCode::InterpreterNotFound,
            language: "other".to_owned(),
            message: "other was not found".to_owned(),
            interpreter: Some("other".to_owned()),
            stderr_tail: String::new(),
            exit_code: None,
            scanner_failure_code: None,
        };

        let error = match aggregate_scanner_results(vec![Ok(success), Err(failure)]) {
            Ok(_) => panic!("scanner failure"),
            Err(error) => error,
        };

        let DiscoveryScanError::Scanner(error) = error else {
            panic!("scanner failure");
        };
        assert_eq!(
            error.code,
            super::super::ScannerRunErrorCode::InterpreterNotFound
        );
        assert_eq!(error.language, "other");
    }
}
