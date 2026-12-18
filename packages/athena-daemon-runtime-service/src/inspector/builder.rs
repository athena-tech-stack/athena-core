use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::SystemTime,
};

use super::path_safety::{
    create_dir_all_no_symlinks, ensure_no_symlink_components, is_directory_no_symlinks,
    is_regular_file_no_symlinks, read_bytes_no_symlinks, read_directory_no_symlinks,
    read_to_string_no_symlinks, write_atomic_no_symlinks, InspectorPathError,
};
use crate::discovery::{resolve_repository_path, DEFAULT_INSPECTORS_PATHS};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

const FORMAT_CATALOG: &str = "catalog";
const SHARED_RUNTIME_ORDER: &[&str] = &["core.js", "theme.js", "bridge.js", "charts.js", "ui.js"];
const SCENE_EXTENSION: &str = "scene.js";
const CORE_JS: &str = include_str!("../../assets/inspector/lib/core.js");
const THEME_JS: &str = include_str!("../../assets/inspector/lib/theme.js");
const BRIDGE_JS: &str = include_str!("../../assets/inspector/lib/bridge.js");
const CHARTS_JS: &str = include_str!("../../assets/inspector/lib/charts.js");
const SCENE_JS: &str = include_str!("../../assets/inspector/lib/scene.js");
const UI_JS: &str = include_str!("../../assets/inspector/lib/ui.js");
const THREE_JS: &[u8] = include_bytes!("../../assets/inspector/three.min.js");
const BUILD_STAMP_PREFIX: &str = "/* ATHENA_INSPECTOR_BUILD ";
const BUILD_STAMP_SUFFIX: &str = " */";
const BUILD_STAMP_VERSION: u32 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InspectorBuildStatus {
    Building,
    Succeeded,
    Failed,
    Skipped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InspectorBuildResult {
    pub status: InspectorBuildStatus,
    pub error: Option<String>,
    pub build_log: String,
    pub format: String,
    pub completed_unix_ms: u128,
}

#[derive(Debug, Error)]
pub enum InspectorBuildError {
    #[error("invalid inspector configuration: {0}")]
    InvalidConfiguration(String),
    #[error("inspector build failed: {0}")]
    Build(String),
    #[error("inspector IO failed: {0}")]
    Io(#[from] std::io::Error),
}

impl From<InspectorPathError> for InspectorBuildError {
    fn from(error: InspectorPathError) -> Self {
        match error {
            InspectorPathError::Io(error) => Self::Io(error),
            error => Self::InvalidConfiguration(error.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct BuildFingerprint {
    source_hash: String,
    runtime_hash: String,
}

#[derive(Debug, Clone)]
struct CatalogSourceSnapshot {
    src_html: String,
    inspector_code: String,
    fingerprint: BuildFingerprint,
}

#[derive(Debug)]
pub struct InspectorBuilder {
    workspace_path: PathBuf,
    inspectors_paths: Vec<String>,
    build_results: BTreeMap<String, InspectorBuildResult>,
}

impl InspectorBuilder {
    pub fn new(workspace_path: impl AsRef<Path>) -> Result<Self, InspectorBuildError> {
        let workspace_path = workspace_path
            .as_ref()
            .canonicalize()
            .map_err(InspectorBuildError::Io)?;
        Ok(Self {
            workspace_path,
            inspectors_paths: DEFAULT_INSPECTORS_PATHS
                .iter()
                .map(|path| (*path).to_owned())
                .collect(),
            build_results: BTreeMap::new(),
        })
    }

    pub fn configure(&mut self, inspectors_paths: Vec<String>) -> Result<(), InspectorBuildError> {
        if inspectors_paths.is_empty() {
            return Err(InspectorBuildError::InvalidConfiguration(
                "discovery.inspectors_paths must be a non-empty list".to_owned(),
            ));
        }
        for inspectors_path in &inspectors_paths {
            resolve_repository_path(
                &self.workspace_path,
                inspectors_path,
                "discovery.inspectors_paths",
            )
            .map_err(|error| InspectorBuildError::InvalidConfiguration(error.to_string()))?;
        }
        self.inspectors_paths = inspectors_paths;
        Ok(())
    }

    pub fn inspectors_paths(&self) -> &[String] {
        &self.inspectors_paths
    }

    pub fn build_results(&self) -> BTreeMap<String, InspectorBuildResult> {
        self.build_results.clone()
    }

    pub fn scan_inspectors(&self) -> Result<Vec<String>, InspectorBuildError> {
        let mut names = Vec::new();
        let mut seen = BTreeMap::new();
        for inspectors_path in &self.inspectors_paths {
            let inspectors_dir = self.workspace_path.join(inspectors_path);
            let entries = match read_directory_no_symlinks(&self.workspace_path, &inspectors_dir) {
                Ok(entries) => entries,
                Err(error) if error.is_not_found() => continue,
                Err(error) => return Err(error.into()),
            };
            for entry in entries {
                let name = entry.name.to_string_lossy().into_owned();
                if !entry.is_dir || name.starts_with('.') || !valid_inspector_name(&name) {
                    continue;
                }
                if self.is_catalog_candidate_path(&inspectors_dir.join(&entry.name))? {
                    if seen
                        .insert(name.clone(), inspectors_dir.join(entry.name))
                        .is_some()
                    {
                        return Err(InspectorBuildError::InvalidConfiguration(format!(
                            "inspector name '{name}' appears in multiple discovery.inspectors_paths"
                        )));
                    }
                    names.push(name);
                }
            }
        }
        names.sort();
        Ok(names)
    }

    pub fn is_catalog_candidate(&self, name: &str) -> Result<bool, InspectorBuildError> {
        let inspector_path = self.inspector_path(name)?;
        self.is_catalog_candidate_path(&inspector_path)
    }

    pub fn needs_build(&mut self, name: &str) -> Result<bool, InspectorBuildError> {
        let inspector_dir = self.inspector_path(name)?;
        let dist_index = inspector_dir.join("dist/index.html");
        let src_html_path = inspector_dir.join("src/index.html");
        if !is_regular_file_no_symlinks(&self.workspace_path, &dist_index)? {
            return Ok(true);
        }
        if is_regular_file_no_symlinks(&self.workspace_path, &src_html_path)? {
            let src_html = read_to_string_no_symlinks(&self.workspace_path, &src_html_path)?;
            if src_html.contains("<!-- LIB -->") {
                let current = self.catalog_source_snapshot(name)?.fingerprint;
                return Ok(!dist_stamp_matches(
                    &self.workspace_path,
                    &dist_index,
                    &current,
                ));
            }
        }

        // A generated bundle keeps catalog ownership if its source is
        // deleted or ceases to be a valid template. This makes the package
        // fail closed until the generated dist is explicitly replaced with
        // unstamped static content.
        dist_has_build_stamp(&self.workspace_path, &dist_index)
    }

    pub fn build_if_needed(
        &mut self,
        name: &str,
    ) -> Result<Option<InspectorBuildResult>, InspectorBuildError> {
        let inspector_dir = self.inspector_path(name)?;
        if !is_directory_no_symlinks(&self.workspace_path, &inspector_dir)?
            || !self.is_catalog_candidate_path(&inspector_dir)?
        {
            return Ok(None);
        }
        match self.needs_build(name) {
            Ok(false) => Ok(None),
            Ok(true) => self.build(name).map(Some),
            Err(error) => {
                let result = failed_build_result(name, &error.to_string());
                self.build_results.insert(name.to_owned(), result.clone());
                Ok(Some(result))
            }
        }
    }

    pub fn build_all(
        &mut self,
    ) -> Result<BTreeMap<String, InspectorBuildResult>, InspectorBuildError> {
        let mut results = BTreeMap::new();
        for name in self.scan_inspectors()? {
            let result = match self.build_if_needed(&name)? {
                Some(result) => result,
                None => InspectorBuildResult {
                    status: InspectorBuildStatus::Skipped,
                    error: None,
                    build_log: format!("Inspector {name}: build inputs unchanged"),
                    format: FORMAT_CATALOG.to_owned(),
                    completed_unix_ms: unix_millis(),
                },
            };
            self.build_results.insert(name.clone(), result.clone());
            results.insert(name, result);
        }
        Ok(results)
    }

    pub fn build(&mut self, name: &str) -> Result<InspectorBuildResult, InspectorBuildError> {
        ensure_valid_inspector_name(name)?;
        let build = self.catalog_source_snapshot(name).and_then(|snapshot| {
            self.build_catalog(name, &snapshot)
                .map(|log| (log, snapshot))
        });
        let result = match build {
            Ok((log, snapshot)) => match self.catalog_source_snapshot(name) {
                Ok(current) if current.fingerprint == snapshot.fingerprint => {
                    InspectorBuildResult {
                        status: InspectorBuildStatus::Succeeded,
                        error: None,
                        build_log: log,
                        format: FORMAT_CATALOG.to_owned(),
                        completed_unix_ms: unix_millis(),
                    }
                }
                Ok(_) => failed_build_result(
                    name,
                    "inspector source changed while its bundle was being published",
                ),
                Err(error) => failed_build_result(name, &error.to_string()),
            },
            Err(error) => failed_build_result(name, &error.to_string()),
        };
        self.build_results.insert(name.to_owned(), result.clone());
        Ok(result)
    }

    fn build_catalog(
        &self,
        name: &str,
        source: &CatalogSourceSnapshot,
    ) -> Result<String, InspectorBuildError> {
        let inspector_dir = self.inspector_path(name)?;
        let src_html_path = inspector_dir.join("src/index.html");
        let src_inspector_path = inspector_dir.join("src/inspector.js");
        let dist_dir = inspector_dir.join("dist");
        let dist_index_path = dist_dir.join("index.html");
        let dist_three_path = dist_dir.join("three.min.js");
        for path in [
            &inspector_dir,
            &src_html_path,
            &src_inspector_path,
            &dist_dir,
            &dist_index_path,
            &dist_three_path,
        ] {
            ensure_no_symlink_components(&self.workspace_path, path)?;
        }
        let src_html = &source.src_html;
        if placeholder_inside_script(&src_html) {
            return Err(InspectorBuildError::Build(format!(
                "{name}: src/index.html must not wrap <!-- LIB --> or <!-- APP --> inside script tags"
            )));
        }
        if !src_html.contains("<!-- LIB -->") {
            return Err(InspectorBuildError::Build(format!(
                "{name}: src/index.html has no <!-- LIB --> placeholder"
            )));
        }

        let has_scene_extension = template_uses_scene_extension(src_html);
        let runtime_files = self.runtime_files(has_scene_extension);
        let mut log = vec![
            format!("Building catalog inspector: {name}"),
            format!("Read src/index.html ({} bytes)", src_html.len()),
            "Runtime: shared inspector runtime".to_owned(),
        ];
        if has_scene_extension {
            log.push("Extension: Three.js scene runtime".to_owned());
        }
        let mut runtime_parts = Vec::new();
        for runtime_file in &runtime_files {
            let content = embedded_runtime_source(runtime_file).ok_or_else(|| {
                InspectorBuildError::Build(format!(
                    "{name}: embedded platform inspector runtime is missing {runtime_file}"
                ))
            })?;
            log.push(format!(
                "Included embedded platform runtime {} ({} bytes)",
                runtime_file,
                content.len()
            ));
            runtime_parts.push(content);
        }
        let build_stamp = build_stamp(&source.fingerprint);

        let inspector_code = &source.inspector_code;
        if inspector_code.is_empty() {
            log.push("Skipped src/inspector.js (not found or empty)".to_owned());
        } else {
            log.push(format!(
                "Included src/inspector.js ({} bytes)",
                inspector_code.len()
            ));
        }
        if !inspector_code.is_empty() && !src_html.contains("<!-- APP -->") {
            return Err(InspectorBuildError::Build(format!(
                "{name}: src/inspector.js exists but src/index.html has no <!-- APP --> placeholder"
            )));
        }

        let runtime_script = inline_script(
            &format!("{build_stamp}\n{}", runtime_parts.join("\n")),
            "inspector-runtime",
        );
        let app_script = inline_script(inspector_code, "inspector-app");
        let dist_content = src_html
            .replace("<!-- LIB -->", &runtime_script)
            .replace("<!-- APP -->", &app_script);

        create_dir_all_no_symlinks(&self.workspace_path, &dist_dir)?;

        // Publish supporting assets first. dist/index.html is the final commit
        // marker for a complete inspector bundle.
        if has_scene_extension {
            write_atomic_no_symlinks(&self.workspace_path, &dist_three_path, THREE_JS).map_err(
                |error| {
                    InspectorBuildError::Build(format!(
                        "{name}: failed to write embedded platform vendor/three.min.js: {error}"
                    ))
                },
            )?;
            log.push("Wrote embedded platform vendor/three.min.js to dist/".to_owned());
        }
        write_atomic_no_symlinks(
            &self.workspace_path,
            &dist_index_path,
            dist_content.as_bytes(),
        )?;
        log.push(format!(
            "Wrote dist/index.html ({} bytes)",
            dist_content.len()
        ));
        log.push("Build succeeded".to_owned());
        Ok(log.join("\n"))
    }

    fn detect_catalog(&self, inspector_dir: &Path) -> Result<bool, InspectorBuildError> {
        let src_html = inspector_dir.join("src/index.html");
        let source = read_to_string_no_symlinks(&self.workspace_path, &src_html);
        if source
            .as_ref()
            .is_ok_and(|content| content.contains("<!-- LIB -->"))
        {
            return Ok(true);
        }

        let dist_index = inspector_dir.join("dist/index.html");
        if is_regular_file_no_symlinks(&self.workspace_path, &dist_index)?
            && dist_has_build_stamp(&self.workspace_path, &dist_index)?
        {
            return Ok(true);
        }

        match source {
            Ok(_) => Ok(false),
            Err(error) if error.is_not_found() => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    fn is_catalog_candidate_path(&self, inspector_dir: &Path) -> Result<bool, InspectorBuildError> {
        if self.detect_catalog(inspector_dir)? {
            return Ok(true);
        }
        let dist_index = inspector_dir.join("dist/index.html");
        Ok(!is_regular_file_no_symlinks(
            &self.workspace_path,
            &dist_index,
        )?)
    }

    fn catalog_source_snapshot(
        &self,
        name: &str,
    ) -> Result<CatalogSourceSnapshot, InspectorBuildError> {
        let src_dir = self.inspector_path(name)?.join("src");
        let src_html_path = src_dir.join("index.html");
        let inspector_code_path = src_dir.join("inspector.js");
        ensure_no_symlink_components(&self.workspace_path, &src_html_path)?;
        ensure_no_symlink_components(&self.workspace_path, &inspector_code_path)?;

        let mut paths = Vec::new();
        collect_files(&self.workspace_path, &src_dir, &mut paths)?;
        paths.sort();
        let mut source_hasher = Sha256::new();
        let mut src_html = None;
        let mut inspector_code = String::new();
        for path in paths {
            let bytes = read_bytes_no_symlinks(&self.workspace_path, &path)?;
            let relative = path.strip_prefix(&src_dir).map_err(|_| {
                InspectorBuildError::InvalidConfiguration(
                    "inspector source escaped its package".to_owned(),
                )
            })?;
            let path_bytes = relative.as_os_str().as_encoded_bytes();
            let path_len = u64::try_from(path_bytes.len()).map_err(|_| {
                InspectorBuildError::InvalidConfiguration(
                    "inspector source path is too large to fingerprint".to_owned(),
                )
            })?;
            let content_len = u64::try_from(bytes.len()).map_err(|_| {
                InspectorBuildError::InvalidConfiguration(
                    "inspector source file is too large to fingerprint".to_owned(),
                )
            })?;
            source_hasher.update(path_len.to_be_bytes());
            source_hasher.update(path_bytes);
            source_hasher.update(content_len.to_be_bytes());
            source_hasher.update(&bytes);
            if path == src_html_path {
                src_html = Some(String::from_utf8(bytes).map_err(|error| {
                    InspectorBuildError::Build(format!(
                        "{name}: src/index.html is not UTF-8: {error}"
                    ))
                })?);
            } else if path == inspector_code_path {
                inspector_code = String::from_utf8(bytes).map_err(|error| {
                    InspectorBuildError::Build(format!(
                        "{name}: src/inspector.js is not UTF-8: {error}"
                    ))
                })?;
            }
        }
        let src_html = src_html.ok_or_else(|| {
            InspectorBuildError::Build(format!(
                "{name}: source-backed inspector is missing src/index.html"
            ))
        })?;
        Ok(CatalogSourceSnapshot {
            fingerprint: BuildFingerprint {
                source_hash: format!("{:x}", source_hasher.finalize()),
                runtime_hash: self.runtime_hash(template_uses_scene_extension(&src_html)),
            },
            src_html,
            inspector_code,
        })
    }

    fn runtime_files(&self, has_scene_extension: bool) -> Vec<&'static str> {
        let mut runtime = SHARED_RUNTIME_ORDER.to_vec();
        if has_scene_extension {
            runtime.push(SCENE_EXTENSION);
        }
        runtime
    }

    fn runtime_hash(&self, has_scene_extension: bool) -> String {
        embedded_runtime_hash(has_scene_extension)
    }

    pub fn inspector_path(&self, name: &str) -> Result<PathBuf, InspectorBuildError> {
        ensure_valid_inspector_name(name)?;
        let mut matches = self
            .inspectors_paths
            .iter()
            .map(|path| self.workspace_path.join(path).join(name))
            .filter(|path| path.exists());
        let Some(path) = matches.next() else {
            return Err(InspectorBuildError::Build(format!(
                "inspector '{name}' was not found"
            )));
        };
        if matches.next().is_some() {
            return Err(InspectorBuildError::InvalidConfiguration(format!(
                "inspector name '{name}' appears in multiple discovery.inspectors_paths"
            )));
        }
        Ok(path)
    }
}

fn collect_files(
    root: &Path,
    directory: &Path,
    files: &mut Vec<PathBuf>,
) -> Result<(), InspectorBuildError> {
    let entries = match read_directory_no_symlinks(root, directory) {
        Ok(entries) => entries,
        Err(error) if error.is_not_found() => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let path = directory.join(entry.name);
        if entry.is_dir {
            collect_files(root, &path, files)?;
        } else if entry.is_file {
            files.push(path);
        }
    }
    Ok(())
}

fn embedded_runtime_source(name: &str) -> Option<&'static str> {
    match name {
        "core.js" => Some(CORE_JS),
        "theme.js" => Some(THEME_JS),
        "bridge.js" => Some(BRIDGE_JS),
        "charts.js" => Some(CHARTS_JS),
        "scene.js" => Some(SCENE_JS),
        "ui.js" => Some(UI_JS),
        _ => None,
    }
}

fn template_uses_scene_extension(template: &str) -> bool {
    template.contains("three.min.js")
}

fn embedded_runtime_hash(has_scene_extension: bool) -> String {
    let mut hasher = Sha256::new();
    for name in SHARED_RUNTIME_ORDER {
        hasher.update(embedded_runtime_source(name).expect("runtime order is canonical"));
    }
    if has_scene_extension {
        hasher.update(SCENE_JS);
        hasher.update(THREE_JS);
    }
    format!("{:x}", hasher.finalize())
}

fn build_stamp(fingerprint: &BuildFingerprint) -> String {
    format!(
        "{BUILD_STAMP_PREFIX}{{\"format\":\"{FORMAT_CATALOG}\",\"runtime_hash\":\"{}\",\"source_hash\":\"{}\",\"version\":{BUILD_STAMP_VERSION}}}{BUILD_STAMP_SUFFIX}",
        fingerprint.runtime_hash, fingerprint.source_hash
    )
}

fn dist_stamp_matches(root: &Path, dist_index: &Path, fingerprint: &BuildFingerprint) -> bool {
    let Ok(dist_html) = read_to_string_no_symlinks(root, dist_index) else {
        return false;
    };
    dist_html.contains(&build_stamp(fingerprint))
}

fn dist_has_build_stamp(root: &Path, dist_index: &Path) -> Result<bool, InspectorBuildError> {
    let bytes = read_bytes_no_symlinks(root, dist_index)?;
    Ok(bytes
        .windows(BUILD_STAMP_PREFIX.len())
        .any(|window| window == BUILD_STAMP_PREFIX.as_bytes()))
}

fn failed_build_result(name: &str, error: &str) -> InspectorBuildResult {
    InspectorBuildResult {
        status: InspectorBuildStatus::Failed,
        error: Some(error.to_owned()),
        build_log: format!("Building catalog inspector: {name}\nERROR: {error}"),
        format: FORMAT_CATALOG.to_owned(),
        completed_unix_ms: unix_millis(),
    }
}

fn inline_script(code: &str, marker: &str) -> String {
    format!(
        "<script data-athena-{marker}>\n{}\n</script>\n",
        code.trim_end().replace("</script", "<\\/script")
    )
}

fn placeholder_inside_script(html: &str) -> bool {
    let lower = html.to_ascii_lowercase();
    let mut cursor = 0;
    while let Some(relative_start) = lower[cursor..].find("<script") {
        let start = cursor + relative_start;
        let Some(relative_end) = lower[start..].find("</script>") else {
            return html[start..].contains("<!-- LIB -->")
                || html[start..].contains("<!-- APP -->");
        };
        let end = start + relative_end + "</script>".len();
        if html[start..end].contains("<!-- LIB -->") || html[start..end].contains("<!-- APP -->") {
            return true;
        }
        cursor = end;
    }
    false
}

fn valid_inspector_name(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.starts_with('.')
        && Path::new(name).components().count() == 1
}

fn ensure_valid_inspector_name(name: &str) -> Result<(), InspectorBuildError> {
    if valid_inspector_name(name) {
        Ok(())
    } else {
        Err(InspectorBuildError::InvalidConfiguration(
            "inspector name must be one non-hidden path component".to_owned(),
        ))
    }
}

fn unix_millis() -> u128 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn inspector(root: &Path, name: &str, html: &str) -> PathBuf {
        let directory = root.join("athenalabs/inspectors").join(name);
        fs::create_dir_all(directory.join("src")).unwrap();
        fs::write(directory.join("src/index.html"), html).unwrap();
        fs::write(
            directory.join("src/inspector.js"),
            "console.log('</script> safe')",
        )
        .unwrap();
        directory
    }

    #[test]
    fn scan_inspectors_merges_ordered_roots_and_rejects_duplicate_names() {
        let workspace = tempfile::tempdir().unwrap();
        for (root, name) in [
            ("athenalabs/inspectors", "first"),
            ("projects/surrogate/inspectors", "second"),
        ] {
            let directory = workspace.path().join(root).join(name);
            fs::create_dir_all(directory.join("src")).unwrap();
            fs::write(directory.join("src/index.html"), "<html></html>").unwrap();
        }

        let mut builder = InspectorBuilder::new(workspace.path()).unwrap();
        builder
            .configure(vec![
                "athenalabs/inspectors".to_owned(),
                "projects/surrogate/inspectors".to_owned(),
            ])
            .unwrap();
        assert_eq!(builder.scan_inspectors().unwrap(), vec!["first", "second"]);

        let duplicate = workspace.path().join("projects/surrogate/inspectors/first");
        fs::create_dir_all(duplicate.join("src")).unwrap();
        fs::write(duplicate.join("src/index.html"), "<html></html>").unwrap();
        let error = builder.scan_inspectors().unwrap_err();
        assert!(error
            .to_string()
            .contains("appears in multiple discovery.inspectors_paths"));
    }

    #[test]
    fn every_builder_lookup_rejects_a_name_present_in_multiple_roots() {
        let workspace = tempfile::tempdir().unwrap();
        let static_package = workspace.path().join("athenalabs/inspectors/chart/dist");
        fs::create_dir_all(&static_package).unwrap();
        fs::write(static_package.join("index.html"), "<html>static</html>").unwrap();
        let source_package = workspace
            .path()
            .join("projects/surrogate/inspectors/chart/src");
        fs::create_dir_all(&source_package).unwrap();
        fs::write(
            source_package.join("index.html"),
            "<html><!-- LIB --></html>",
        )
        .unwrap();

        let mut builder = InspectorBuilder::new(workspace.path()).unwrap();
        builder
            .configure(vec![
                "athenalabs/inspectors".to_owned(),
                "projects/surrogate/inspectors".to_owned(),
            ])
            .unwrap();

        for error in [
            builder.is_catalog_candidate("chart").unwrap_err(),
            builder.needs_build("chart").unwrap_err(),
            builder.build_if_needed("chart").unwrap_err(),
        ] {
            assert!(error
                .to_string()
                .contains("appears in multiple discovery.inspectors_paths"));
        }
        let result = builder.build("chart").unwrap();
        assert_eq!(result.status, InspectorBuildStatus::Failed);
        assert!(result
            .error
            .as_deref()
            .unwrap()
            .contains("appears in multiple discovery.inspectors_paths"));
    }

    #[test]
    fn catalog_build_preserves_concat_and_stamp_semantics() {
        let workspace = tempfile::tempdir().unwrap();
        let inspector = inspector(
            workspace.path(),
            "chart",
            "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
        );
        let mut builder = InspectorBuilder::new(workspace.path()).unwrap();

        let result = builder.build("chart").unwrap();

        assert_eq!(result.status, InspectorBuildStatus::Succeeded);
        let built = fs::read_to_string(inspector.join("dist/index.html")).unwrap();
        assert!(built.contains("<script data-athena-inspector-runtime>"));
        assert!(built.contains("<script data-athena-inspector-app>"));
        assert!(built.contains("ATHENA_INSPECTOR_BUILD"));
        assert!(built.contains("<\\/script> safe"));
        assert!(!built.contains("<!-- LIB -->"));
        assert!(!built.contains("<!-- APP -->"));
        assert!(!builder.needs_build("chart").unwrap());
    }

    #[test]
    fn content_hash_detects_same_size_source_with_restored_mtime() {
        let workspace = tempfile::tempdir().unwrap();
        let inspector = inspector(
            workspace.path(),
            "chart",
            "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
        );
        let script = inspector.join("src/inspector.js");
        fs::write(&script, "console.log('old')").unwrap();
        let original_mtime = fs::metadata(&script).unwrap().modified().unwrap();
        let mut builder = InspectorBuilder::new(workspace.path()).unwrap();
        assert_eq!(
            builder.build("chart").unwrap().status,
            InspectorBuildStatus::Succeeded
        );

        fs::write(&script, "console.log('new')").unwrap();
        fs::File::options()
            .write(true)
            .open(&script)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(original_mtime))
            .unwrap();

        assert!(builder.needs_build("chart").unwrap());
        assert_eq!(
            builder.build("chart").unwrap().status,
            InspectorBuildStatus::Succeeded
        );
        assert!(fs::read_to_string(inspector.join("dist/index.html"))
            .unwrap()
            .contains("console.log('new')"));
    }

    #[test]
    fn scene_extension_adds_scene_and_vendor_to_the_shared_runtime() {
        let workspace = tempfile::tempdir().unwrap();
        let inspector = inspector(
            workspace.path(),
            "scene",
            "<html><head><!-- LIB --><script src=\"three.min.js\"></script></head><body><!-- APP --></body></html>",
        );
        let mut builder = InspectorBuilder::new(workspace.path()).unwrap();

        let result = builder.build("scene").unwrap();

        assert_eq!(result.status, InspectorBuildStatus::Succeeded);
        assert!(inspector.join("dist/three.min.js").is_file());
        let built = fs::read_to_string(inspector.join("dist/index.html")).unwrap();
        assert!(built.contains("Athena Inspector 3D Scene"));
        assert!(built.contains("Athena Inspector Chart Components"));
    }

    #[test]
    fn placeholders_inside_script_tags_are_rejected() {
        let workspace = tempfile::tempdir().unwrap();
        inspector(
            workspace.path(),
            "bad",
            "<html><script><!-- LIB --><!-- APP --></script></html>",
        );
        let mut builder = InspectorBuilder::new(workspace.path()).unwrap();

        let result = builder.build("bad").unwrap();

        assert_eq!(result.status, InspectorBuildStatus::Failed);
        assert!(result.error.unwrap().contains("must not wrap"));
    }

    #[test]
    fn build_all_records_skipped_results_as_the_current_observation() {
        let workspace = tempfile::tempdir().unwrap();
        inspector(
            workspace.path(),
            "chart",
            "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
        );
        let mut first = InspectorBuilder::new(workspace.path()).unwrap();
        assert_eq!(
            first.build("chart").unwrap().status,
            InspectorBuildStatus::Succeeded
        );

        let mut refreshed = InspectorBuilder::new(workspace.path()).unwrap();
        let results = refreshed.build_all().unwrap();

        assert_eq!(results["chart"].status, InspectorBuildStatus::Skipped);
        assert_eq!(
            refreshed.build_results()["chart"].status,
            InspectorBuildStatus::Skipped
        );
    }

    #[cfg(unix)]
    #[test]
    fn source_symlinks_are_rejected_before_build_output_is_created() {
        use std::os::unix::fs::symlink;

        let workspace = tempfile::tempdir().unwrap();
        let external = tempfile::NamedTempFile::new().unwrap();
        fs::write(
            external.path(),
            "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
        )
        .unwrap();
        let inspector = inspector(
            workspace.path(),
            "chart",
            "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
        );
        fs::remove_file(inspector.join("src/index.html")).unwrap();
        symlink(external.path(), inspector.join("src/index.html")).unwrap();
        let mut builder = InspectorBuilder::new(workspace.path()).unwrap();

        let result = builder.build("chart").unwrap();

        assert_eq!(result.status, InspectorBuildStatus::Failed);
        assert!(result.error.unwrap().contains("symlink"));
        assert!(!inspector.join("dist").exists());
    }

    #[cfg(unix)]
    #[test]
    fn inspector_script_symlinks_are_rejected_before_the_external_source_is_read() {
        use std::os::unix::fs::symlink;

        let workspace = tempfile::tempdir().unwrap();
        let external = tempfile::NamedTempFile::new().unwrap();
        fs::write(external.path(), "console.log('external')").unwrap();
        let inspector = inspector(
            workspace.path(),
            "chart",
            "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
        );
        fs::remove_file(inspector.join("src/inspector.js")).unwrap();
        symlink(external.path(), inspector.join("src/inspector.js")).unwrap();
        let mut builder = InspectorBuilder::new(workspace.path()).unwrap();

        let result = builder.build("chart").unwrap();

        assert_eq!(result.status, InspectorBuildStatus::Failed);
        assert!(result.error.unwrap().contains("symlink"));
        assert!(!inspector.join("dist").exists());
    }

    #[cfg(unix)]
    #[test]
    fn output_directory_symlinks_are_rejected_without_external_writes() {
        use std::os::unix::fs::symlink;

        let workspace = tempfile::tempdir().unwrap();
        let external = tempfile::tempdir().unwrap();
        fs::write(external.path().join("sentinel"), "unchanged").unwrap();
        let inspector = inspector(
            workspace.path(),
            "chart",
            "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
        );
        symlink(external.path(), inspector.join("dist")).unwrap();
        let mut builder = InspectorBuilder::new(workspace.path()).unwrap();

        let result = builder.build("chart").unwrap();

        assert_eq!(result.status, InspectorBuildStatus::Failed);
        assert!(result.error.unwrap().contains("symlink"));
        assert_eq!(
            fs::read_to_string(external.path().join("sentinel")).unwrap(),
            "unchanged"
        );
        assert!(!external.path().join("index.html").exists());
    }

    #[cfg(unix)]
    #[test]
    fn output_file_symlinks_are_rejected_without_overwriting_their_target() {
        use std::os::unix::fs::symlink;

        let workspace = tempfile::tempdir().unwrap();
        let external = tempfile::NamedTempFile::new().unwrap();
        fs::write(external.path(), "external sentinel").unwrap();
        let inspector = inspector(
            workspace.path(),
            "chart",
            "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
        );
        fs::create_dir_all(inspector.join("dist")).unwrap();
        symlink(external.path(), inspector.join("dist/index.html")).unwrap();
        let mut builder = InspectorBuilder::new(workspace.path()).unwrap();

        let result = builder.build("chart").unwrap();

        assert_eq!(result.status, InspectorBuildStatus::Failed);
        assert!(result.error.unwrap().contains("symlink"));
        assert_eq!(
            fs::read_to_string(external.path()).unwrap(),
            "external sentinel"
        );
    }

    #[test]
    fn concurrent_builds_use_independent_temporary_files() {
        let workspace = tempfile::tempdir().unwrap();
        let inspector = inspector(
            workspace.path(),
            "chart",
            "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
        );
        let workspace_path = workspace.path().to_path_buf();
        let first_path = workspace_path.clone();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let first_barrier = std::sync::Arc::clone(&barrier);
        let first = std::thread::spawn(move || {
            first_barrier.wait();
            InspectorBuilder::new(first_path)
                .unwrap()
                .build("chart")
                .unwrap()
        });
        let second = std::thread::spawn(move || {
            barrier.wait();
            InspectorBuilder::new(workspace_path)
                .unwrap()
                .build("chart")
                .unwrap()
        });

        assert_eq!(
            first.join().unwrap().status,
            InspectorBuildStatus::Succeeded
        );
        assert_eq!(
            second.join().unwrap().status,
            InspectorBuildStatus::Succeeded
        );
        assert!(inspector.join("dist/index.html").is_file());
        let temporary_files = fs::read_dir(inspector.join("dist"))
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
            .count();
        assert_eq!(temporary_files, 0);
    }

    #[test]
    fn stale_last_writer_is_rejected_by_the_published_source_stamp() {
        let workspace = tempfile::tempdir().unwrap();
        let inspector = inspector(
            workspace.path(),
            "chart",
            "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
        );
        let stale_builder = InspectorBuilder::new(workspace.path()).unwrap();
        let stale_snapshot = stale_builder.catalog_source_snapshot("chart").unwrap();

        fs::write(
            inspector.join("src/inspector.js"),
            "console.log('new source')",
        )
        .unwrap();
        let mut current_builder = InspectorBuilder::new(workspace.path()).unwrap();
        assert_eq!(
            current_builder.build("chart").unwrap().status,
            InspectorBuildStatus::Succeeded
        );

        stale_builder
            .build_catalog("chart", &stale_snapshot)
            .expect("simulate an older builder publishing last");
        assert!(
            current_builder.needs_build("chart").unwrap(),
            "the dist stamp must expose stale last-writer publication"
        );
        assert_eq!(
            current_builder.build("chart").unwrap().status,
            InspectorBuildStatus::Succeeded
        );
        assert!(fs::read_to_string(inspector.join("dist/index.html"))
            .unwrap()
            .contains("console.log('new source')"));
    }
}
