use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, RwLock,
    },
    time::{Duration, Instant},
};

use athena_proto::discovery::v1::{
    InspectorBuildStatus as ProtoInspectorBuildStatus, InspectorCatalogObservation,
    InspectorDescriptor,
};
use serde_json::{json, Map, Value};
use thiserror::Error;

use super::path_safety::{
    ensure_no_symlink_components, is_regular_file_no_symlinks, open_regular_file_no_symlinks,
    read_directory_no_symlinks, InspectorPathError,
};
use super::{InspectorBuildError, InspectorBuildStatus, InspectorBuilder, InspectorBundle};
use crate::discovery::{resolve_repository_path, DEFAULT_INSPECTORS_PATHS};

const ATTACHMENT_ENTRYPOINT: &str = "dist/index.html";
const MAX_MANIFEST_BYTES: u64 = 1024 * 1024;

#[derive(Debug, Error)]
pub enum InspectorServiceError {
    #[error("invalid inspector configuration: {0}")]
    InvalidConfiguration(String),
    #[error("inspector service IO failed: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug)]
pub struct InspectorService {
    workspace_path: PathBuf,
    inspectors_paths: RwLock<Vec<String>>,
    builder: Arc<Mutex<InspectorBuilder>>,
    allowed_files: RwLock<Option<BTreeSet<PathBuf>>>,
    refresh_lock: Mutex<()>,
    prepared: RwLock<PreparedInspectors>,
}

// The daemon keeps only each package's latest successful preparation for upload retries.
// Durable references and revision retention belong to the control-plane storage owner.
const MAX_PREPARED_BUNDLES: usize = 128;
const MAX_PREPARED_BUNDLE_BYTES: usize = 512 * 1024 * 1024;
static OBSERVATION_SEQUENCE: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Default)]
struct PreparedInspectors {
    sequence: u64,
    error: Option<String>,
    catalog: Vec<InspectorDescriptor>,
    bundles: BTreeMap<String, InspectorBundle>,
    uploaded: BTreeMap<String, (String, Instant)>,
    upload_errors: BTreeMap<String, String>,
}

impl PreparedInspectors {
    fn retain_bundle(
        &mut self,
        name: &str,
        bundle: InspectorBundle,
    ) -> Result<(), InspectorBuildError> {
        let other_bytes: usize = self
            .bundles
            .iter()
            .filter(|(key, _)| key.as_str() != name)
            .map(|(_, bundle)| bundle.byte_len())
            .sum();
        if (!self.bundles.contains_key(name) && self.bundles.len() >= MAX_PREPARED_BUNDLES)
            || bundle.byte_len() > MAX_PREPARED_BUNDLE_BYTES.saturating_sub(other_bytes)
        {
            return Err(InspectorBuildError::Build(
                "inspector prepared bundle capacity reached".into(),
            ));
        }
        self.bundles.insert(name.to_owned(), bundle);
        Ok(())
    }
}

impl InspectorService {
    pub fn new(
        workspace_path: impl AsRef<Path>,
        builder: Arc<Mutex<InspectorBuilder>>,
    ) -> Result<Arc<Self>, InspectorServiceError> {
        let workspace_path = workspace_path.as_ref().canonicalize()?;
        Ok(Arc::new(Self {
            workspace_path,
            inspectors_paths: RwLock::new(
                DEFAULT_INSPECTORS_PATHS
                    .iter()
                    .map(|path| (*path).to_owned())
                    .collect(),
            ),
            builder,
            allowed_files: RwLock::new(None),
            refresh_lock: Mutex::new(()),
            prepared: RwLock::new(PreparedInspectors::default()),
        }))
    }

    pub fn configure(&self, inspectors_paths: Vec<String>) -> Result<(), InspectorServiceError> {
        if inspectors_paths.is_empty() {
            return Err(InspectorServiceError::InvalidConfiguration(
                "discovery.inspectors_paths must be a non-empty list".to_owned(),
            ));
        }
        for inspectors_path in &inspectors_paths {
            resolve_repository_path(
                &self.workspace_path,
                inspectors_path,
                "discovery.inspectors_paths",
            )
            .map_err(|error| InspectorServiceError::InvalidConfiguration(error.to_string()))?;
        }
        *self
            .inspectors_paths
            .write()
            .expect("inspector path lock poisoned") = inspectors_paths.clone();
        self.builder
            .lock()
            .expect("inspector builder lock poisoned")
            .configure(inspectors_paths)
            .map_err(|error| InspectorServiceError::InvalidConfiguration(error.to_string()))
    }

    pub fn set_allowed_files(&self, files: Option<BTreeSet<PathBuf>>) {
        let files = files.map(|files| {
            files
                .into_iter()
                .map(|path| {
                    if path.is_absolute() {
                        path
                    } else {
                        self.workspace_path.join(path)
                    }
                })
                .collect()
        });
        *self
            .allowed_files
            .write()
            .expect("inspector allowed-files lock poisoned") = files;
    }

    #[cfg(test)]
    pub(crate) fn hold_refresh_for_test(&self) -> std::sync::MutexGuard<'_, ()> {
        self.refresh_lock.lock().unwrap()
    }

    /// The sole explicit preparation boundary. Fetches and catalog reads never build.
    pub fn refresh(&self) -> Result<Vec<InspectorDescriptor>, InspectorServiceError> {
        let _refresh = self
            .refresh_lock
            .lock()
            .expect("inspector refresh lock poisoned");
        match self.refresh_locked() {
            Ok(catalog) => Ok(catalog),
            Err(error) => {
                self.record_failure(&error.to_string());
                Err(error)
            }
        }
    }

    /// Configuration and enumeration failures belong to the same build observation.
    /// Retain immutable bundles so an existing view can explicitly show its last success.
    pub fn record_failure(&self, error: &str) {
        let mut prepared = self
            .prepared
            .write()
            .expect("inspector prepared lock poisoned");
        if prepared.error.as_deref() == Some(error) {
            return;
        }
        prepared.error = Some(error.to_owned());
        for inspector in &mut prepared.catalog {
            inspector.build_status = ProtoInspectorBuildStatus::Failed as i32;
            inspector.build_error = Some(error.to_owned());
        }
        prepared.sequence = OBSERVATION_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    }

    fn refresh_locked(&self) -> Result<Vec<InspectorDescriptor>, InspectorServiceError> {
        let needs_build = {
            let mut builder = self
                .builder
                .lock()
                .expect("inspector builder lock poisoned");
            builder
                .scan_inspectors()
                .map_err(|error| InspectorServiceError::InvalidConfiguration(error.to_string()))?
                .into_iter()
                .filter(|name| builder.needs_build(name).unwrap_or(true))
                .collect::<BTreeSet<_>>()
        };
        if !needs_build.is_empty() {
            let mut prepared = self
                .prepared
                .write()
                .expect("inspector prepared lock poisoned");
            let mut changed = false;
            for inspector in &mut prepared.catalog {
                // Retrying the same failed source must not oscillate the observation.
                // A failure remains visible until preparation establishes a new outcome.
                if needs_build.contains(&inspector.name)
                    && inspector.build_status == ProtoInspectorBuildStatus::Succeeded as i32
                {
                    inspector.build_status = ProtoInspectorBuildStatus::Building as i32;
                    inspector.build_error = None;
                    changed = true;
                }
            }
            if changed {
                prepared.sequence = OBSERVATION_SEQUENCE.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.builder
            .lock()
            .expect("inspector builder lock poisoned")
            .build_all()
            .map_err(|error| InspectorServiceError::InvalidConfiguration(error.to_string()))?;
        let allowed_files = self
            .allowed_files
            .read()
            .expect("inspector allowed-files lock poisoned")
            .clone();
        let mut catalog = self.discovery_descriptors()?;
        for inspector in &mut catalog {
            if inspector.build_status == ProtoInspectorBuildStatus::Failed as i32 {
                continue;
            }
            let result = self
                .inspector_dir(&inspector.name)
                .map_err(|error| InspectorBuildError::Build(error.to_string()))
                .and_then(|directory| {
                    let bundle = InspectorBundle::capture(
                        &self.workspace_path,
                        &directory,
                        allowed_files.as_ref(),
                    )?;
                    // Supporting assets are not necessarily builder inputs. Re-read the serving
                    // tree before publication as well as checking the builder's source stamp.
                    let confirmation = InspectorBundle::capture(
                        &self.workspace_path,
                        &directory,
                        allowed_files.as_ref(),
                    )?;
                    if bundle.revision() != confirmation.revision() {
                        return Err(InspectorBuildError::Build(
                            "inspector assets changed during preparation".into(),
                        ));
                    }
                    let mut builder = self
                        .builder
                        .lock()
                        .expect("inspector builder lock poisoned");
                    if builder.is_catalog_candidate(&inspector.name)?
                        && builder.needs_build(&inspector.name)?
                    {
                        return Err(InspectorBuildError::Build(
                            "inspector source changed during preparation".into(),
                        ));
                    }
                    Ok(bundle)
                });
            match result {
                Ok(bundle) => {
                    let revision = bundle.revision().to_owned();
                    let result = self
                        .prepared
                        .write()
                        .expect("inspector prepared lock poisoned")
                        .retain_bundle(&inspector.name, bundle);
                    match result {
                        Ok(()) => {
                            inspector.bundle_revision = Some(revision);
                            inspector.build_status = ProtoInspectorBuildStatus::Succeeded as i32;
                        }
                        Err(error) => {
                            inspector.build_status = ProtoInspectorBuildStatus::Failed as i32;
                            inspector.build_error = Some(error.to_string());
                        }
                    }
                }
                Err(error) => {
                    inspector.build_status = ProtoInspectorBuildStatus::Failed as i32;
                    inspector.build_error = Some(error.to_string());
                }
            }
        }
        let mut prepared = self
            .prepared
            .write()
            .expect("inspector prepared lock poisoned");
        prepared
            .bundles
            .retain(|name, _| catalog.iter().any(|item| &item.name == name));
        for inspector in &mut catalog {
            if inspector.bundle_revision.is_none() {
                // The published catalog owns the last successful revision. Cache insertion
                // order is unrelated when a user successfully reverts to retained bytes.
                inspector.bundle_revision = prepared
                    .catalog
                    .iter()
                    .find(|previous| previous.name == inspector.name)
                    .and_then(|previous| previous.bundle_revision.clone());
            }
        }
        for inspector in &mut catalog {
            if let Some(previous) = prepared
                .catalog
                .iter()
                .find(|previous| previous.name == inspector.name)
            {
                if inspector.build_status == ProtoInspectorBuildStatus::Succeeded as i32
                    && previous.build_status == inspector.build_status
                    && previous.bundle_revision == inspector.bundle_revision
                {
                    // "Skipped" is builder work, not a change in the served version.
                    inspector.build_log = previous.build_log.clone();
                }
            }
        }
        if prepared.sequence == 0 || prepared.catalog != catalog || prepared.error.is_some() {
            prepared.sequence = OBSERVATION_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        }
        prepared.error = None;
        prepared
            .uploaded
            .retain(|name, _| catalog.iter().any(|inspector| &inspector.name == name));
        prepared
            .upload_errors
            .retain(|name, _| catalog.iter().any(|inspector| &inspector.name == name));
        prepared.catalog = catalog.clone();
        Ok(catalog)
    }

    pub fn observation(&self) -> Option<InspectorCatalogObservation> {
        let prepared = self
            .prepared
            .read()
            .expect("inspector prepared lock poisoned");
        (prepared.sequence != 0).then(|| InspectorCatalogObservation {
            sequence: prepared.sequence,
            inspectors: prepared
                .catalog
                .iter()
                .cloned()
                .map(|mut inspector| {
                    let uploaded = prepared
                        .uploaded
                        .get(&inspector.name)
                        .map(|(revision, _)| revision);
                    if uploaded != inspector.bundle_revision.as_ref() {
                        inspector.bundle_revision = uploaded.cloned();
                        if let Some(error) = prepared.upload_errors.get(&inspector.name) {
                            inspector.build_status = ProtoInspectorBuildStatus::Failed as i32;
                            inspector.build_error = Some(error.clone());
                        } else if inspector.build_status != ProtoInspectorBuildStatus::Failed as i32
                        {
                            inspector.build_status = ProtoInspectorBuildStatus::Building as i32;
                        }
                    }
                    inspector
                })
                .collect(),
            error: prepared.error.clone(),
        })
    }

    pub async fn upload_prepared(
        &self,
        client: &crate::control_client::ControlClient,
        binding_id: uuid::Uuid,
    ) {
        let candidates =
            {
                let prepared = self
                    .prepared
                    .read()
                    .expect("inspector prepared lock poisoned");
                prepared
                    .catalog
                    .iter()
                    .filter_map(|inspector| {
                        let revision = inspector.bundle_revision.as_ref()?;
                        if prepared.uploaded.get(&inspector.name).is_some_and(
                            |(uploaded, checked)| {
                                uploaded == revision && checked.elapsed() < Duration::from_secs(300)
                            },
                        ) {
                            return None;
                        }
                        Some((inspector.name.clone(), revision.clone()))
                    })
                    .collect::<Vec<_>>()
            };
        for (name, revision) in candidates {
            let encoded = {
                let prepared = self
                    .prepared
                    .read()
                    .expect("inspector prepared lock poisoned");
                prepared
                    .bundles
                    .get(&name)
                    .filter(|bundle| bundle.revision() == revision)
                    .ok_or_else(|| "prepared inspector bundle is missing".to_owned())
                    .and_then(|bundle| bundle.encoded())
            };
            let result = match encoded {
                Ok(bytes) => client
                    .upload_inspector_bundle(binding_id, &revision, bytes)
                    .await
                    .map_err(|error| error.to_string()),
                Err(error) => Err(error),
            };
            let mut prepared = self
                .prepared
                .write()
                .expect("inspector prepared lock poisoned");
            match result {
                Ok(()) => {
                    let changed =
                        prepared.uploaded.get(&name).map(|(prior, _)| prior) != Some(&revision);
                    prepared
                        .uploaded
                        .insert(name.clone(), (revision, Instant::now()));
                    let recovered = prepared.upload_errors.remove(&name).is_some();
                    if changed || recovered {
                        prepared.sequence = OBSERVATION_SEQUENCE.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err(error) => {
                    if prepared.upload_errors.get(&name) != Some(&error) {
                        prepared.upload_errors.insert(name, error);
                        prepared.sequence = OBSERVATION_SEQUENCE.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }
    }

    pub fn prepared_catalog(&self) -> Vec<InspectorDescriptor> {
        self.prepared
            .read()
            .expect("inspector prepared lock poisoned")
            .catalog
            .clone()
    }

    pub fn discovery_descriptors(&self) -> Result<Vec<InspectorDescriptor>, InspectorServiceError> {
        let inspectors = self
            .list_inspectors()
            .map_err(|error| InspectorServiceError::InvalidConfiguration(error.to_string()))?;
        let current_build_results = self
            .builder
            .lock()
            .map_err(|_| {
                InspectorServiceError::InvalidConfiguration(
                    "inspector builder lock was poisoned".to_owned(),
                )
            })?
            .build_results();
        inspectors
            .into_iter()
            .map(|metadata| {
                let name = metadata
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|name| !name.is_empty())
                    .ok_or_else(|| {
                        InspectorServiceError::InvalidConfiguration(
                            "inspector metadata omitted its name".to_owned(),
                        )
                    })?
                    .to_owned();
                // Build state belongs only to the catalog identity enumerated
                // by this discovery pass. A generated bundle retains that
                // identity if its source breaks or disappears, while an
                // explicit unstamped static replacement does not inherit it.
                let build = self
                    .builder
                    .lock()
                    .map_err(|_| {
                        InspectorServiceError::InvalidConfiguration(
                            "inspector builder lock was poisoned".to_owned(),
                        )
                    })?
                    .is_catalog_candidate(&name)
                    .map_err(|error| {
                        InspectorServiceError::InvalidConfiguration(error.to_string())
                    })?
                    .then(|| current_build_results.get(&name))
                    .flatten();
                Ok(InspectorDescriptor {
                    name,
                    display_name: optional_metadata_text(&metadata, "display_name"),
                    description: optional_metadata_text(&metadata, "description"),
                    path: optional_metadata_text(&metadata, "path"),
                    entry: optional_metadata_text(&metadata, "entry"),
                    multi_run: metadata.get("multi_run").and_then(Value::as_bool),
                    build_status: build
                        .map(|result| {
                            (match result.status {
                                InspectorBuildStatus::Building => {
                                    ProtoInspectorBuildStatus::Building
                                }
                                InspectorBuildStatus::Succeeded => {
                                    ProtoInspectorBuildStatus::Succeeded
                                }
                                InspectorBuildStatus::Failed => ProtoInspectorBuildStatus::Failed,
                                InspectorBuildStatus::Skipped => ProtoInspectorBuildStatus::Skipped,
                            }) as i32
                        })
                        .unwrap_or(ProtoInspectorBuildStatus::Unspecified as i32),
                    build_error: build.and_then(|result| result.error.clone()),
                    build_log: build.map(|result| result.build_log.clone()),
                    bundle_revision: None,
                })
            })
            .collect()
    }

    fn inspectors_paths(&self) -> Vec<String> {
        self.inspectors_paths
            .read()
            .expect("inspector path lock poisoned")
            .clone()
    }

    fn inspector_dir(&self, name: &str) -> Result<PathBuf, InspectorAssetError> {
        if !valid_inspector_name(name) {
            return Err(InspectorAssetError::NotFound(
                "inspector not found".to_owned(),
            ));
        }
        let mut matches = self
            .inspectors_paths()
            .into_iter()
            .map(|path| self.workspace_path.join(path).join(name))
            .filter(|path| path.exists());
        let Some(directory) = matches.next() else {
            return Err(InspectorAssetError::NotFound(
                "inspector not found".to_owned(),
            ));
        };
        if matches.next().is_some() {
            return Err(InspectorAssetError::Internal(format!(
                "inspector '{name}' appears in multiple discovery.inspectors_paths"
            )));
        }
        ensure_no_symlink_components(&self.workspace_path, &directory)?;
        Ok(directory)
    }

    fn is_allowed_file(&self, path: &Path) -> bool {
        if ensure_no_symlink_components(&self.workspace_path, path).is_err() {
            return false;
        }
        self.allowed_files
            .read()
            .expect("inspector allowed-files lock poisoned")
            .as_ref()
            .is_none_or(|allowed| allowed.contains(path))
    }

    fn is_allowed_directory(&self, directory: &Path) -> bool {
        if ensure_no_symlink_components(&self.workspace_path, directory).is_err() {
            return false;
        }
        self.allowed_files
            .read()
            .expect("inspector allowed-files lock poisoned")
            .as_ref()
            .is_none_or(|allowed| {
                allowed
                    .iter()
                    .any(|candidate| candidate.starts_with(directory))
            })
    }

    fn list_inspectors(&self) -> Result<Vec<Value>, InspectorAssetError> {
        let mut inspectors = Vec::new();
        let mut names = BTreeSet::new();
        for inspectors_path in self.inspectors_paths() {
            let inspectors_dir = self.workspace_path.join(inspectors_path);
            if !self.is_allowed_directory(&inspectors_dir) {
                continue;
            }
            let entries = match read_directory_no_symlinks(&self.workspace_path, &inspectors_dir) {
                Ok(entries) => entries,
                Err(error) if error.is_not_found() => continue,
                Err(error) => return Err(InspectorAssetError::Internal(error.to_string())),
            };
            for entry in entries {
                let name = entry.name.to_string_lossy().into_owned();
                if !valid_inspector_name(&name) || !entry.is_dir {
                    continue;
                }
                let directory = inspectors_dir.join(entry.name);
                let entrypoint = directory.join(ATTACHMENT_ENTRYPOINT);
                let has_entrypoint = self.is_allowed_file(&entrypoint)
                    && is_regular_file_no_symlinks(&self.workspace_path, &entrypoint)?;
                let has_catalog_candidate = !has_entrypoint
                    && self
                        .builder
                        .lock()
                        .map_err(|_| {
                            InspectorAssetError::Internal(
                                "inspector builder lock was poisoned".to_owned(),
                            )
                        })?
                        .is_catalog_candidate(&name)
                        .map_err(build_asset_error)?;
                if self.is_allowed_directory(&directory)
                    && (has_entrypoint || has_catalog_candidate)
                {
                    if !names.insert(name.clone()) {
                        return Err(InspectorAssetError::Internal(format!(
                            "inspector '{name}' appears in multiple discovery.inspectors_paths"
                        )));
                    }
                    inspectors.push(self.inspector_metadata(&name, &directory)?);
                }
            }
        }
        inspectors.sort_by(|left, right| left["name"].as_str().cmp(&right["name"].as_str()));
        Ok(inspectors)
    }

    fn inspector_metadata(
        &self,
        name: &str,
        inspector_dir: &Path,
    ) -> Result<Value, InspectorAssetError> {
        let relative = inspector_dir
            .strip_prefix(&self.workspace_path)
            .map_err(|_| {
                InspectorAssetError::Forbidden("inspector escaped workspace".to_owned())
            })?;
        let mut metadata = Map::from_iter([
            ("name".to_owned(), Value::String(name.to_owned())),
            (
                "path".to_owned(),
                Value::String(relative.to_string_lossy().into_owned()),
            ),
        ]);
        if let Some(manifest) = self.read_manifest(inspector_dir)? {
            metadata.insert(
                "display_name".to_owned(),
                manifest
                    .get("display_name")
                    .or_else(|| manifest.get("name"))
                    .cloned()
                    .unwrap_or_else(|| Value::String(name.to_owned())),
            );
            metadata.insert(
                "description".to_owned(),
                manifest.get("description").cloned().unwrap_or(Value::Null),
            );
            metadata.insert(
                "multi_run".to_owned(),
                manifest
                    .get("multi_run")
                    .cloned()
                    .unwrap_or(Value::Bool(false)),
            );
        }
        let entrypoint = inspector_dir.join(ATTACHMENT_ENTRYPOINT);
        if self.is_allowed_file(&entrypoint)
            && is_regular_file_no_symlinks(&self.workspace_path, &entrypoint)?
        {
            metadata.insert(
                "entry".to_owned(),
                Value::String(ATTACHMENT_ENTRYPOINT.to_owned()),
            );
        }

        let mut files = self.inspector_files(inspector_dir)?;
        let file_count = files.len();
        files.truncate(20);
        metadata.insert(
            "files".to_owned(),
            Value::Array(files.into_iter().map(Value::String).collect()),
        );
        if file_count > 20 {
            metadata.insert("file_count".to_owned(), json!(file_count));
        }
        Ok(Value::Object(metadata))
    }

    fn read_manifest(
        &self,
        inspector_dir: &Path,
    ) -> Result<Option<Map<String, Value>>, InspectorAssetError> {
        let manifest_path = inspector_dir.join("manifest.json");
        if !self.is_allowed_file(&manifest_path) {
            return Ok(None);
        }
        let (mut file, metadata) =
            match open_regular_file_no_symlinks(&self.workspace_path, &manifest_path) {
                Ok(opened) => opened,
                Err(error) if error.is_not_found() => return Ok(None),
                Err(InspectorPathError::NotRegularFile) => return Ok(None),
                Err(error) => return Err(error.into()),
            };
        if metadata.len() > MAX_MANIFEST_BYTES {
            return Err(InspectorAssetError::Internal(
                "inspector manifest exceeds 1 MiB".to_owned(),
            ));
        }
        let mut bytes = Vec::with_capacity(metadata.len() as usize);
        file.read_to_end(&mut bytes)
            .map_err(|error| InspectorAssetError::Internal(error.to_string()))?;
        match serde_json::from_slice::<Value>(&bytes) {
            Ok(Value::Object(manifest)) => Ok(Some(manifest)),
            Ok(_) | Err(_) => Ok(None),
        }
    }

    fn inspector_files(&self, inspector_dir: &Path) -> Result<Vec<String>, InspectorAssetError> {
        let allowed = self
            .allowed_files
            .read()
            .expect("inspector allowed-files lock poisoned")
            .clone();
        let mut files = Vec::new();
        match allowed {
            Some(allowed) => {
                for candidate in allowed {
                    if candidate.starts_with(inspector_dir)
                        && self.is_allowed_file(&candidate)
                        && is_regular_file_no_symlinks(&self.workspace_path, &candidate)?
                    {
                        files.push(
                            candidate
                                .strip_prefix(inspector_dir)
                                .expect("candidate starts with inspector")
                                .to_string_lossy()
                                .into_owned(),
                        );
                    }
                }
            }
            None => collect_relative_files(
                &self.workspace_path,
                inspector_dir,
                inspector_dir,
                &mut files,
            )?,
        }
        files.retain(|path| {
            !Path::new(path)
                .components()
                .any(|component| component.as_os_str().to_string_lossy().starts_with('.'))
        });
        files.sort();
        Ok(files)
    }
}

fn optional_metadata_text(metadata: &Value, field: &str) -> Option<String> {
    metadata
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

#[derive(Debug, Error)]
pub enum InspectorAssetError {
    #[error("{0}")]
    Forbidden(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Internal(String),
}

impl From<InspectorPathError> for InspectorAssetError {
    fn from(error: InspectorPathError) -> Self {
        match error {
            InspectorPathError::Io(error) => Self::Internal(error.to_string()),
            error => Self::Forbidden(error.to_string()),
        }
    }
}

fn build_asset_error(error: InspectorBuildError) -> InspectorAssetError {
    match error {
        InspectorBuildError::InvalidConfiguration(message) => {
            InspectorAssetError::Forbidden(message)
        }
        error => InspectorAssetError::Internal(error.to_string()),
    }
}

fn valid_inspector_name(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.starts_with('.')
        && Path::new(name).components().count() == 1
}

fn collect_relative_files(
    workspace_root: &Path,
    listing_root: &Path,
    directory: &Path,
    files: &mut Vec<String>,
) -> Result<(), InspectorAssetError> {
    for entry in read_directory_no_symlinks(workspace_root, directory)? {
        let path = directory.join(entry.name);
        if entry.is_dir {
            collect_relative_files(workspace_root, listing_root, &path, files)?;
        } else if entry.is_file {
            files.push(
                path.strip_prefix(listing_root)
                    .expect("walk stays below root")
                    .to_string_lossy()
                    .into_owned(),
            );
        }
    }
    Ok(())
}

pub(crate) fn inject_platform_runtime(html: &str) -> String {
    use sha2::{Digest, Sha256};

    // Hash the bytes actually served, before platform injection. Reapplication
    // removes exactly our marked script, preserving the bundle's byte identity.
    let html = match html.find("<script data-athena-platform>") {
        Some(start) => match html[start..].find("</script>") {
            Some(relative_end) => {
                let end = start + relative_end + "</script>".len();
                format!("{}{}", &html[..start], &html[end..])
            }
            None => html.to_owned(),
        },
        None => html.to_owned(),
    };
    let fingerprint = format!("sha256:{:x}", Sha256::digest(html.as_bytes()));
    let runtime = include_str!("../../assets/inspector/platform_runtime.js")
        .replace("__ATHENA_BUNDLE_FINGERPRINT__", &fingerprint);
    let script = format!("<script data-athena-platform>{runtime}</script>");
    let lower = html.to_ascii_lowercase();
    if let Some(head) = lower.find("<head>") {
        let insert = head + "<head>".len();
        format!("{}{}{}", &html[..insert], script, &html[insert..])
    } else {
        format!("{script}{html}")
    }
}

#[cfg(test)]
mod tests;
