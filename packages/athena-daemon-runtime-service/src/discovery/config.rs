use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Component, Path, PathBuf},
    time::Duration,
};

use athena_core_control::image_specs::{ImageSpec, FINGERPRINT_CONTEXT_DIGEST};
use serde::Deserialize;
use thiserror::Error;

pub const DEFAULT_INSPECTORS_PATHS: &[&str] = &["athenalabs/inspectors"];
pub const DEFAULT_SCANNER_STARTUP_TIMEOUT_SECONDS: u64 = 600;
pub const DEFAULT_SCANNER_SCAN_TIMEOUT_SECONDS: u64 = 25;
pub const DEFAULT_EXCLUDE_PATHS: &[&str] = &[
    ".venv",
    "venv",
    "__pycache__",
    "node_modules",
    ".tox",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    "build",
    "dist",
];

fn default_exclude_paths() -> Vec<String> {
    DEFAULT_EXCLUDE_PATHS
        .iter()
        .map(|path| (*path).to_owned())
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScannerConfig {
    pub language: String,
    pub extensions: BTreeSet<String>,
    pub interpreter: Option<String>,
    pub image: Option<String>,
    pub image_spec: Option<ImageSpec>,
    pub startup_timeout: Duration,
    pub scan_timeout: Duration,
}

impl Default for ScannerConfig {
    fn default() -> Self {
        Self {
            language: "python".to_owned(),
            extensions: BTreeSet::from([".py".to_owned()]),
            interpreter: None,
            image: None,
            image_spec: None,
            startup_timeout: Duration::from_secs(DEFAULT_SCANNER_STARTUP_TIMEOUT_SECONDS),
            scan_timeout: Duration::from_secs(DEFAULT_SCANNER_SCAN_TIMEOUT_SECONDS),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveryConfig {
    pub scan_paths: Option<Vec<String>>,
    pub exclude_paths: Vec<String>,
    pub inspectors_paths: Vec<String>,
    pub scanners: Vec<ScannerConfig>,
    pub warnings: Vec<DiscoveryConfigWarning>,
}

impl DiscoveryConfig {
    /// Language scanners run concurrently. Allow each configured phase its full
    /// budget, plus the existing publication allowance for source/archive work,
    /// image fingerprints, inspector builds, and bundle registration.
    pub fn execution_timeout(&self) -> Result<Duration, DiscoveryConfigError> {
        let startup = self
            .scanners
            .iter()
            .map(|scanner| scanner.startup_timeout)
            .max()
            .unwrap_or_default();
        let scan = self
            .scanners
            .iter()
            .map(|scanner| scanner.scan_timeout)
            .max()
            .unwrap_or_default();
        startup
            .checked_add(scan)
            .and_then(|timeout| timeout.checked_add(Duration::from_secs(120)))
            .filter(|timeout| std::time::Instant::now().checked_add(*timeout).is_some())
            .ok_or_else(|| {
                DiscoveryConfigError::new(
                    DiscoveryConfigErrorCode::InvalidScanner,
                    "combined scanner execution budget is not representable",
                )
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveryConfigWarning {
    pub field: String,
    pub message: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiscoveryConfigErrorCode {
    InvalidYaml,
    InvalidPath,
    InvalidScanner,
    UnsupportedLanguage,
    Io,
}

#[derive(Debug, Error)]
#[error("{message}")]
pub struct DiscoveryConfigError {
    pub code: DiscoveryConfigErrorCode,
    pub message: String,
}

impl DiscoveryConfigError {
    fn new(code: DiscoveryConfigErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SupportedLanguage {
    pub default_extensions: BTreeSet<String>,
    pub default_interpreter: String,
    pub invocation_suffix: Vec<String>,
    pub enabled_by_default: bool,
}

#[derive(Debug, Clone)]
pub struct SupportedLanguageRegistry {
    languages: BTreeMap<String, SupportedLanguage>,
}

impl SupportedLanguageRegistry {
    pub fn python_sdk() -> Self {
        Self {
            languages: BTreeMap::from([(
                "python".to_owned(),
                SupportedLanguage {
                    default_extensions: BTreeSet::from([".py".to_owned()]),
                    default_interpreter: "python".to_owned(),
                    invocation_suffix: vec![
                        "-m".to_owned(),
                        "athena.discovery.protocol".to_owned(),
                    ],
                    enabled_by_default: true,
                },
            )]),
        }
    }

    pub fn get(&self, language: &str) -> Option<&SupportedLanguage> {
        self.languages.get(language)
    }

    pub fn default_scanners(&self) -> Vec<ScannerConfig> {
        self.languages
            .iter()
            .filter(|(_, supported)| supported.enabled_by_default)
            .map(|(language, supported)| ScannerConfig {
                language: language.clone(),
                extensions: supported.default_extensions.clone(),
                interpreter: None,
                ..ScannerConfig::default()
            })
            .collect()
    }
}

impl Default for SupportedLanguageRegistry {
    fn default() -> Self {
        Self::python_sdk()
    }
}

impl Default for DiscoveryConfig {
    fn default() -> Self {
        Self {
            scan_paths: None,
            exclude_paths: default_exclude_paths(),
            inspectors_paths: DEFAULT_INSPECTORS_PATHS
                .iter()
                .map(|path| (*path).to_owned())
                .collect(),
            scanners: SupportedLanguageRegistry::default().default_scanners(),
            warnings: Vec::new(),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct RawAthenaConfig {
    #[serde(default)]
    discovery: Option<RawDiscoveryConfig>,
    #[serde(default, rename = "repl")]
    _repl: Option<serde_yaml::Value>,
    #[serde(flatten)]
    extra: BTreeMap<String, serde_yaml::Value>,
}

#[derive(Debug, Default, Deserialize)]
struct RawDiscoveryConfig {
    #[serde(default)]
    scan_paths: Option<Vec<String>>,
    #[serde(default)]
    exclude_paths: Option<Vec<String>>,
    #[serde(default)]
    inspectors_paths: Option<Vec<String>>,
    #[serde(default)]
    scanners: Option<BTreeMap<String, RawScannerConfig>>,
    #[serde(flatten)]
    extra: BTreeMap<String, serde_yaml::Value>,
}

#[derive(Debug, Default, Deserialize)]
struct RawScannerConfig {
    #[serde(default)]
    extensions: Option<Vec<String>>,
    #[serde(default)]
    interpreter: Option<String>,
    #[serde(default)]
    image: Option<String>,
    #[serde(default)]
    image_spec: Option<ImageSpec>,
    #[serde(default = "default_startup_timeout_seconds")]
    startup_timeout_seconds: u64,
    #[serde(default = "default_scan_timeout_seconds")]
    scan_timeout_seconds: u64,
    #[serde(flatten)]
    extra: BTreeMap<String, serde_yaml::Value>,
}

fn default_startup_timeout_seconds() -> u64 {
    DEFAULT_SCANNER_STARTUP_TIMEOUT_SECONDS
}

fn default_scan_timeout_seconds() -> u64 {
    DEFAULT_SCANNER_SCAN_TIMEOUT_SECONDS
}

fn scanner_timeout(seconds: u64, field: &str) -> Result<Duration, DiscoveryConfigError> {
    let duration = Duration::from_secs(seconds);
    if seconds == 0 || std::time::Instant::now().checked_add(duration).is_none() {
        return Err(DiscoveryConfigError::new(
            DiscoveryConfigErrorCode::InvalidScanner,
            format!("{field} must be a positive, representable duration in seconds"),
        ));
    }
    Ok(duration)
}

pub fn load_discovery_config(
    workspace_path: &Path,
    registry: &SupportedLanguageRegistry,
) -> Result<DiscoveryConfig, DiscoveryConfigError> {
    let workspace_path = canonical_workspace(workspace_path)?;
    let config_path = workspace_path.join("athena.yaml");
    match fs::symlink_metadata(&config_path) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            return Err(DiscoveryConfigError::new(
                DiscoveryConfigErrorCode::InvalidPath,
                "athena.yaml must not be a symlink",
            ));
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(DiscoveryConfig {
                scanners: registry.default_scanners(),
                ..DiscoveryConfig::default()
            });
        }
        Err(error) => {
            return Err(DiscoveryConfigError::new(
                DiscoveryConfigErrorCode::Io,
                format!("could not inspect athena.yaml: {error}"),
            ));
        }
    }

    let raw_text = fs::read_to_string(&config_path).map_err(|error| {
        DiscoveryConfigError::new(
            DiscoveryConfigErrorCode::Io,
            format!("could not read athena.yaml: {error}"),
        )
    })?;
    let raw: RawAthenaConfig = serde_yaml::from_str(&raw_text).map_err(|error| {
        DiscoveryConfigError::new(
            DiscoveryConfigErrorCode::InvalidYaml,
            format!("athena.yaml is not valid configuration YAML: {error}"),
        )
    })?;

    let mut warnings = raw
        .extra
        .keys()
        .map(|field| DiscoveryConfigWarning {
            field: field.clone(),
            message: format!("athena.yaml contains unknown top-level key '{field}'"),
        })
        .collect::<Vec<_>>();
    let discovery = raw.discovery.unwrap_or_default();
    warnings.extend(discovery.extra.keys().map(|field| DiscoveryConfigWarning {
        field: format!("discovery.{field}"),
        message: format!("athena.yaml discovery contains unknown key '{field}'"),
    }));

    let scan_paths = match discovery.scan_paths {
        None => None,
        Some(paths) => {
            let mut validated = Vec::with_capacity(paths.len());
            for raw_path in paths {
                let path = raw_path.trim();
                if path.is_empty() {
                    return Err(DiscoveryConfigError::new(
                        DiscoveryConfigErrorCode::InvalidPath,
                        "discovery.scan_paths must contain only non-empty strings",
                    ));
                }
                resolve_repository_path(&workspace_path, path, "discovery.scan_paths")?;
                validated.push(path.to_owned());
            }
            Some(validated)
        }
    };

    let exclude_paths = match discovery.exclude_paths {
        None => default_exclude_paths(),
        Some(paths) => {
            let mut validated = Vec::with_capacity(paths.len());
            for raw_path in paths {
                let path = raw_path.trim();
                if path.is_empty()
                    || Path::new(path)
                        .components()
                        .all(|part| part == Component::CurDir)
                {
                    return Err(DiscoveryConfigError::new(
                        DiscoveryConfigErrorCode::InvalidPath,
                        "discovery.exclude_paths must contain only non-empty repository-relative paths below the repository root",
                    ));
                }
                resolve_repository_path(&workspace_path, path, "discovery.exclude_paths")?;
                validated.push(path.to_owned());
            }
            validated
        }
    };

    let inspectors_paths = discovery.inspectors_paths.unwrap_or_else(|| {
        DEFAULT_INSPECTORS_PATHS
            .iter()
            .map(|path| (*path).to_owned())
            .collect()
    });
    if inspectors_paths.is_empty() {
        return Err(DiscoveryConfigError::new(
            DiscoveryConfigErrorCode::InvalidPath,
            "discovery.inspectors_paths must be a non-empty list",
        ));
    }
    let mut validated_inspectors_paths = Vec::with_capacity(inspectors_paths.len());
    for raw_path in inspectors_paths {
        let path = raw_path.trim();
        if path.is_empty()
            || Path::new(path)
                .components()
                .all(|part| part == Component::CurDir)
        {
            return Err(DiscoveryConfigError::new(
                DiscoveryConfigErrorCode::InvalidPath,
                "discovery.inspectors_paths must contain only non-empty repository-relative paths below the repository root",
            ));
        }
        resolve_repository_path(&workspace_path, path, "discovery.inspectors_paths")?;
        validated_inspectors_paths.push(path.to_owned());
    }

    let scanners = match discovery.scanners {
        None => registry.default_scanners(),
        Some(scanners) => {
            let mut parsed = Vec::with_capacity(scanners.len());
            for (raw_language, scanner) in scanners {
                let language = raw_language.trim();
                if language.is_empty() {
                    return Err(DiscoveryConfigError::new(
                        DiscoveryConfigErrorCode::InvalidScanner,
                        "discovery.scanners keys must be non-empty language names",
                    ));
                }
                let Some(supported) = registry.get(language) else {
                    return Err(DiscoveryConfigError::new(
                        DiscoveryConfigErrorCode::UnsupportedLanguage,
                        format!(
                            "discovery.scanners.{language} is not supported by this Athena endpoint"
                        ),
                    ));
                };
                warnings.extend(scanner.extra.keys().map(|field| DiscoveryConfigWarning {
                    field: format!("discovery.scanners.{language}.{field}"),
                    message: format!(
                        "athena.yaml discovery.scanners.{language} contains unknown key '{field}'"
                    ),
                }));

                let extensions = match scanner.extensions {
                    None => supported.default_extensions.clone(),
                    Some(extensions) if extensions.is_empty() => {
                        return Err(DiscoveryConfigError::new(
                            DiscoveryConfigErrorCode::InvalidScanner,
                            format!(
                                "discovery.scanners.{language}.extensions must be a non-empty list"
                            ),
                        ));
                    }
                    Some(extensions) => {
                        let mut normalized = BTreeSet::new();
                        for raw_extension in extensions {
                            let extension = raw_extension.trim();
                            if extension.len() < 2 || !extension.starts_with('.') {
                                return Err(DiscoveryConfigError::new(
                                    DiscoveryConfigErrorCode::InvalidScanner,
                                    format!(
                                        "discovery.scanners.{language}.extensions must contain non-empty dotted strings"
                                    ),
                                ));
                            }
                            normalized.insert(extension.to_owned());
                        }
                        normalized
                    }
                };
                let interpreter = match scanner.interpreter {
                    Some(interpreter) if interpreter.trim().is_empty() => {
                        return Err(DiscoveryConfigError::new(
                            DiscoveryConfigErrorCode::InvalidScanner,
                            format!(
                                "discovery.scanners.{language}.interpreter must be a non-empty string or null"
                            ),
                        ));
                    }
                    Some(interpreter) => Some(interpreter.trim().to_owned()),
                    None => None,
                };
                let image = scanner.image.map(|value| value.trim().to_owned());
                if image
                    .as_deref()
                    .is_some_and(|value| value.is_empty() || value.contains('\0'))
                    || (image.is_some() && scanner.image_spec.is_some())
                {
                    return Err(DiscoveryConfigError::new(
                        DiscoveryConfigErrorCode::InvalidScanner,
                        format!("discovery.scanners.{language} accepts either a non-empty image or image_spec"),
                    ));
                }
                if let Some(spec) = &scanner.image_spec {
                    spec.validate().map_err(|message| {
                        DiscoveryConfigError::new(
                            DiscoveryConfigErrorCode::InvalidScanner,
                            format!("discovery.scanners.{language}: {message}"),
                        )
                    })?;
                    if spec.fingerprint_mode != FINGERPRINT_CONTEXT_DIGEST {
                        return Err(DiscoveryConfigError::new(
                            DiscoveryConfigErrorCode::InvalidScanner,
                            format!("discovery.scanners.{language}.image_spec requires fingerprint_mode context_digest"),
                        ));
                    }
                }
                parsed.push(ScannerConfig {
                    language: language.to_owned(),
                    extensions,
                    interpreter,
                    image,
                    image_spec: scanner.image_spec,
                    startup_timeout: scanner_timeout(
                        scanner.startup_timeout_seconds,
                        "startup_timeout_seconds",
                    )?,
                    scan_timeout: scanner_timeout(
                        scanner.scan_timeout_seconds,
                        "scan_timeout_seconds",
                    )?,
                });
            }
            parsed
        }
    };

    Ok(DiscoveryConfig {
        scan_paths,
        exclude_paths,
        inspectors_paths: validated_inspectors_paths,
        scanners,
        warnings,
    })
}

pub fn resolve_repository_path(
    workspace_path: &Path,
    raw_path: impl AsRef<Path>,
    field_name: &str,
) -> Result<PathBuf, DiscoveryConfigError> {
    let workspace_path = canonical_workspace(workspace_path)?;
    let raw_path = raw_path.as_ref();
    if raw_path.is_absolute()
        || raw_path.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(DiscoveryConfigError::new(
            DiscoveryConfigErrorCode::InvalidPath,
            format!("{field_name} must be repository-relative"),
        ));
    }

    let mut candidate = workspace_path.clone();
    for component in raw_path.components() {
        match component {
            Component::CurDir => continue,
            Component::Normal(part) => candidate.push(part),
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => unreachable!(),
        }
        match fs::symlink_metadata(&candidate) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(DiscoveryConfigError::new(
                    DiscoveryConfigErrorCode::InvalidPath,
                    format!("{field_name} must not traverse a symlink"),
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(DiscoveryConfigError::new(
                    DiscoveryConfigErrorCode::Io,
                    format!("could not inspect {field_name}: {error}"),
                ));
            }
        }
    }
    Ok(candidate)
}

fn canonical_workspace(workspace_path: &Path) -> Result<PathBuf, DiscoveryConfigError> {
    if !workspace_path.is_absolute() {
        return Err(DiscoveryConfigError::new(
            DiscoveryConfigErrorCode::InvalidPath,
            "workspace path must be absolute",
        ));
    }
    workspace_path.canonicalize().map_err(|error| {
        DiscoveryConfigError::new(
            DiscoveryConfigErrorCode::Io,
            format!("could not resolve workspace path: {error}"),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scanner_environment_and_timeout_contract() {
        let root = workspace();
        let registry = SupportedLanguageRegistry::default();
        let defaults = load_discovery_config(root.path(), &registry).unwrap();
        assert_eq!(
            defaults.scanners[0].startup_timeout,
            Duration::from_secs(600)
        );
        assert_eq!(defaults.scanners[0].scan_timeout, Duration::from_secs(25));
        assert_eq!(
            defaults.execution_timeout().unwrap(),
            Duration::from_secs(745)
        );
        for declaration in [
            "image: local/scanner:dev",
            "image_spec: {kind: dockerfile, dockerfile: env/Dockerfile, context: env, platform: linux/amd64, fingerprint_mode: context_digest}",
        ] {
            fs::write(root.path().join("athena.yaml"), format!(
                "discovery:\n  scanners:\n    python:\n      {declaration}\n      interpreter: /opt/venv/bin/python\n      startup_timeout_seconds: 3600\n      scan_timeout_seconds: 180\n"
            )).unwrap();
            let configured = load_discovery_config(root.path(), &registry).unwrap();
            let scanner = &configured.scanners[0];
            assert_eq!(scanner.interpreter.as_deref(), Some("/opt/venv/bin/python"));
            assert_eq!(scanner.startup_timeout, Duration::from_secs(3600));
            assert_eq!(scanner.scan_timeout, Duration::from_secs(180));
            assert_eq!(
                configured.execution_timeout().unwrap(),
                Duration::from_secs(3900)
            );
        }
        for declaration in [
            "image: ''",
            "image: one\n      image_spec: {}",
            "image_spec: {fingerprint_mode: commit}",
            "image_spec: {platform: ''}",
            "image_spec: {timeout_seconds: 20}",
            "startup_timeout_seconds: 0",
            "scan_timeout_seconds: -1",
            "scan_timeout_seconds: null",
        ] {
            fs::write(
                root.path().join("athena.yaml"),
                format!("discovery:\n  scanners:\n    python:\n      {declaration}\n"),
            )
            .unwrap();
            assert!(
                load_discovery_config(root.path(), &registry).is_err(),
                "{declaration}"
            );
        }
    }

    #[test]
    fn authoring_skill_example_matches_discovery_config_and_defaults() {
        let catalog: serde_json::Value = serde_json::from_str(include_str!(
            "../../../athena-core-control/catalog/session_skill_catalog.json"
        ))
        .unwrap();
        let skill = catalog["skills"]
            .as_array()
            .unwrap()
            .iter()
            .find(|skill| skill["skill_id"] == "athena:operating-guide")
            .unwrap();
        let yaml = skill["content"]
            .as_str()
            .unwrap()
            .split("```yaml\n")
            .nth(1)
            .unwrap()
            .split("```")
            .next()
            .unwrap();
        let workspace = tempfile::tempdir().unwrap();
        fs::write(workspace.path().join("athena.yaml"), yaml).unwrap();
        let registry = SupportedLanguageRegistry::default();
        let config = load_discovery_config(workspace.path(), &registry).unwrap();
        assert!(config.warnings.is_empty());
        assert_eq!(
            config.scan_paths,
            Some(vec!["athenalabs/blocks".to_owned()])
        );
        assert_eq!(
            config.exclude_paths,
            DiscoveryConfig::default().exclude_paths
        );
        assert_eq!(config.inspectors_paths, vec![DEFAULT_INSPECTORS_PATHS[0]]);
        assert_eq!(config.scanners.len(), 1);
        assert_eq!(
            config.scanners[0].interpreter.as_deref(),
            Some("uv run --frozen python")
        );
        assert_eq!(
            config.scanners[0].extensions,
            registry.get("python").unwrap().default_extensions
        );
        assert_eq!(
            registry.get("python").unwrap().default_interpreter,
            "python"
        );
    }

    fn workspace() -> tempfile::TempDir {
        tempfile::tempdir().expect("temp workspace")
    }

    #[test]
    fn defaults_preserve_public_discovery_surface() {
        let workspace = workspace();

        let config =
            load_discovery_config(workspace.path(), &SupportedLanguageRegistry::default()).unwrap();

        assert_eq!(config.scan_paths, None);
        assert_eq!(
            config.exclude_paths,
            DEFAULT_EXCLUDE_PATHS
                .iter()
                .map(|path| (*path).to_owned())
                .collect::<Vec<_>>()
        );
        assert_eq!(config.inspectors_paths, vec![DEFAULT_INSPECTORS_PATHS[0]]);
        assert_eq!(config.scanners.len(), 1);
        assert_eq!(config.scanners[0].language, "python");
        assert_eq!(
            config.scanners[0].extensions,
            BTreeSet::from([".py".to_owned()])
        );
        assert_eq!(config.scanners[0].interpreter, None);
    }

    #[test]
    fn configured_scanner_extensions_and_interpreter_are_preserved() {
        let workspace = workspace();
        fs::write(
            workspace.path().join("athena.yaml"),
            r#"
discovery:
  scan_paths: [src, workflows]
  exclude_paths: [vendor, generated/client.py]
  inspectors_paths: [ui/inspectors, projects/surrogate/inspectors]
  scanners:
    python:
      extensions: [.py, .pyi]
      interpreter: uv run python
"#,
        )
        .unwrap();

        let config =
            load_discovery_config(workspace.path(), &SupportedLanguageRegistry::default()).unwrap();

        assert_eq!(
            config.scan_paths,
            Some(vec!["src".to_owned(), "workflows".to_owned()])
        );
        assert_eq!(
            config.exclude_paths,
            vec!["vendor".to_owned(), "generated/client.py".to_owned()]
        );
        assert_eq!(
            config.inspectors_paths,
            vec!["ui/inspectors", "projects/surrogate/inspectors"]
        );
        assert_eq!(
            config.scanners[0].extensions,
            BTreeSet::from([".py".to_owned(), ".pyi".to_owned()])
        );
        assert_eq!(
            config.scanners[0].interpreter.as_deref(),
            Some("uv run python")
        );
    }

    #[test]
    fn explicit_empty_scanner_map_disables_scanners() {
        let workspace = workspace();
        fs::write(
            workspace.path().join("athena.yaml"),
            "discovery:\n  scanners: {}\n",
        )
        .unwrap();

        let config =
            load_discovery_config(workspace.path(), &SupportedLanguageRegistry::default()).unwrap();

        assert!(config.scanners.is_empty());
    }

    #[test]
    fn unsupported_language_is_structured_error() {
        let workspace = workspace();
        fs::write(
            workspace.path().join("athena.yaml"),
            "discovery:\n  scanners:\n    ruby:\n      extensions: [.rb]\n      interpreter: ruby\n",
        )
        .unwrap();

        let error = load_discovery_config(workspace.path(), &SupportedLanguageRegistry::default())
            .unwrap_err();

        assert_eq!(error.code, DiscoveryConfigErrorCode::UnsupportedLanguage);
        assert!(error.message.contains("ruby"));
    }

    #[test]
    fn explicit_empty_exclusions_replace_the_defaults() {
        let workspace = workspace();
        fs::write(
            workspace.path().join("athena.yaml"),
            "discovery:\n  exclude_paths: []\n",
        )
        .unwrap();

        let config =
            load_discovery_config(workspace.path(), &SupportedLanguageRegistry::default()).unwrap();

        assert!(config.exclude_paths.is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn configured_paths_cannot_traverse_symlinks() {
        use std::os::unix::fs::symlink;

        let workspace = workspace();
        let outside = tempfile::tempdir().unwrap();
        symlink(outside.path(), workspace.path().join("linked")).unwrap();
        fs::write(
            workspace.path().join("athena.yaml"),
            "discovery:\n  scan_paths: [linked/src]\n",
        )
        .unwrap();

        let error = load_discovery_config(workspace.path(), &SupportedLanguageRegistry::default())
            .unwrap_err();

        assert_eq!(error.code, DiscoveryConfigErrorCode::InvalidPath);
        assert!(error.message.contains("must not traverse a symlink"));
    }
}
