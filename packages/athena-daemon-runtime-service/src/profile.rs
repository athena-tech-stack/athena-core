//! Crash-safe logical identity for one `athena sync` workspace set.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    control_client::SessionRepositorySelection,
    credentials::{normalize_server_url, CredentialError, CredentialPaths},
};

#[derive(Debug, thiserror::Error)]
pub enum ProfileError {
    #[error(transparent)]
    Credential(#[from] CredentialError),
    #[error("endpoint profile I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("endpoint profile is invalid: {0}")]
    Json(#[from] serde_json::Error),
    #[error("endpoint profile invariant failed: {0}")]
    Invariant(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProfileDocument {
    version: u32,
    server_url: String,
    workspace_roots: Vec<String>,
    endpoint_instance_id: Uuid,
    endpoint_id: Option<Uuid>,
    accepted_connection_generation: Option<u64>,
    pending_launch_id: Option<Uuid>,
    pending_expected_connection_generation: Option<u64>,
    #[serde(default)]
    pending_initial_lab_bootstrap: Option<InitialLabBootstrap>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InitialLabBootstrap {
    pub lab_id: Uuid,
    pub lab_name: String,
    pub lab_slug: String,
    pub initial_session_id: Uuid,
    pub attachment_idempotency_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_session_repositories: Option<Vec<SessionRepositorySelection>>,
}

impl InitialLabBootstrap {
    pub fn matches_selector(&self, selector: &str) -> bool {
        let selector = selector.trim();
        selector == self.lab_id.to_string()
            || selector == self.lab_name.as_str()
            || selector == self.lab_slug.as_str()
    }
}

#[derive(Debug)]
pub struct EndpointProfile {
    document_path: PathBuf,
    state_dir: PathBuf,
    document: ProfileDocument,
    _lock: File,
}

/// Crash-safe identity for one workspace-free `athena runner start` process.
#[derive(Debug)]
pub struct RunnerProfile {
    stable_installation: bool,
    document_path: PathBuf,
    state_dir: PathBuf,
    document: ProfileDocument,
    _lock: File,
}

impl Drop for EndpointProfile {
    fn drop(&mut self) {
        // A runtime child can briefly inherit this descriptor between fork
        // and exec. Unlock explicitly so that inherited duplicates cannot
        // extend the logical profile lease after this owner is gone.
        let _ = FileExt::unlock(&self._lock);
    }
}

impl Drop for RunnerProfile {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self._lock);
    }
}

impl EndpointProfile {
    pub fn lock(
        paths: &CredentialPaths,
        server_url: &str,
        workspace_roots: &[PathBuf],
    ) -> Result<Self, ProfileError> {
        let server_url = normalize_server_url(server_url)?;
        let mut roots = workspace_roots
            .iter()
            .map(|path| {
                path.canonicalize()
                    .map(|path| path.to_string_lossy().into_owned())
            })
            .collect::<Result<Vec<_>, _>>()?;
        roots.sort();
        roots.dedup();
        if roots.is_empty() {
            return Err(ProfileError::Invariant(
                "sync requires at least one workspace root".to_owned(),
            ));
        }
        let scope = serde_json::to_vec(&(server_url.clone(), roots.clone()))?;
        let digest = format!("{:x}", Sha256::digest(scope));
        let profile_dir = paths.root().join("endpoint-profiles").join(digest);
        fs::create_dir_all(&profile_dir)?;
        fs::set_permissions(&profile_dir, fs::Permissions::from_mode(0o700))?;
        let lock_path = profile_dir.join("profile.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(lock_path)?;
        lock.try_lock_exclusive().map_err(|_| {
            ProfileError::Invariant("another local sync is enrolling this workspace set".to_owned())
        })?;
        let document_path = profile_dir.join("profile.json");
        let document = match fs::read(&document_path) {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => ProfileDocument {
                version: 1,
                server_url: server_url.clone(),
                workspace_roots: roots.clone(),
                endpoint_instance_id: Uuid::new_v4(),
                endpoint_id: None,
                accepted_connection_generation: None,
                pending_launch_id: None,
                pending_expected_connection_generation: None,
                pending_initial_lab_bootstrap: None,
            },
            Err(error) => return Err(error.into()),
        };
        validate_document(&document, &server_url, &roots)?;
        Ok(Self {
            document_path,
            state_dir: profile_dir,
            document,
            _lock: lock,
        })
    }

    pub fn state_dir(&self) -> &Path {
        &self.state_dir
    }

    pub fn endpoint_instance_id(&self) -> Uuid {
        self.document.endpoint_instance_id
    }

    pub fn endpoint_id(&self) -> Option<Uuid> {
        self.document.endpoint_id
    }

    pub fn accepted_generation(&self) -> Option<u64> {
        self.document.accepted_connection_generation
    }

    pub fn pending_initial_lab_bootstrap(&self) -> Option<&InitialLabBootstrap> {
        self.document.pending_initial_lab_bootstrap.as_ref()
    }

    pub fn record_initial_lab_bootstrap(
        &mut self,
        bootstrap: InitialLabBootstrap,
    ) -> Result<(), ProfileError> {
        validate_initial_lab_bootstrap(&bootstrap)?;
        if self.document.endpoint_id.is_some() {
            return Err(ProfileError::Invariant(
                "an enrolled endpoint profile cannot create another lab".to_owned(),
            ));
        }
        match self.document.pending_initial_lab_bootstrap.as_ref() {
            Some(existing) if existing == &bootstrap => return Ok(()),
            Some(_) => {
                return Err(ProfileError::Invariant(
                    "another initial lab bootstrap is already pending".to_owned(),
                ));
            }
            None => {}
        }
        self.document.pending_initial_lab_bootstrap = Some(bootstrap);
        self.persist()
    }

    pub fn complete_initial_lab_bootstrap(
        &mut self,
        completed: &InitialLabBootstrap,
    ) -> Result<(), ProfileError> {
        if self.document.pending_initial_lab_bootstrap.as_ref() != Some(completed) {
            return Err(ProfileError::Invariant(
                "completed initial lab bootstrap does not match the pending identity".to_owned(),
            ));
        }
        self.document.pending_initial_lab_bootstrap = None;
        self.persist()
    }

    pub fn record_initial_session_repositories(
        &mut self,
        bootstrap: &InitialLabBootstrap,
        repositories: Vec<SessionRepositorySelection>,
    ) -> Result<InitialLabBootstrap, ProfileError> {
        if self.document.pending_initial_lab_bootstrap.as_ref() != Some(bootstrap) {
            return Err(ProfileError::Invariant(
                "initial session repositories do not match the pending lab bootstrap".to_owned(),
            ));
        }
        if bootstrap.initial_session_repositories.is_some() {
            return Err(ProfileError::Invariant(
                "initial session repositories are already durable".to_owned(),
            ));
        }
        let mut updated = bootstrap.clone();
        updated.initial_session_repositories = Some(repositories);
        validate_initial_lab_bootstrap(&updated)?;
        self.document.pending_initial_lab_bootstrap = Some(updated.clone());
        self.persist()?;
        Ok(updated)
    }

    pub fn begin_launch(&mut self) -> Result<(Uuid, Option<u64>), ProfileError> {
        if self.document.pending_launch_id.is_none() {
            self.document.pending_launch_id = Some(Uuid::new_v4());
            self.document.pending_expected_connection_generation =
                self.document.accepted_connection_generation;
            self.persist()?;
        }
        Ok((
            self.document
                .pending_launch_id
                .expect("pending launch set before return"),
            self.document.pending_expected_connection_generation,
        ))
    }

    pub fn accept_enrollment(
        &mut self,
        endpoint_id: Uuid,
        generation: u64,
    ) -> Result<(), ProfileError> {
        accept_enrollment_document(&mut self.document, endpoint_id, generation, false)?;
        self.persist()
    }

    fn persist(&self) -> Result<(), ProfileError> {
        persist_profile(&self.document_path, &self.state_dir, &self.document)
    }
}

impl RunnerProfile {
    pub fn lock_installation(
        paths: &CredentialPaths,
        server_url: &str,
        installation_id: Uuid,
    ) -> Result<Self, ProfileError> {
        let mut profile = Self::lock(paths, server_url, &format!("kubernetes:{installation_id}"))?;
        if profile.document.endpoint_instance_id != installation_id {
            if profile.document.endpoint_id.is_some() {
                return Err(ProfileError::Invariant(
                    "runner installation identity changed".into(),
                ));
            }
            profile.document.endpoint_instance_id = installation_id;
            persist_profile(
                &profile.document_path,
                &profile.state_dir,
                &profile.document,
            )?;
        }
        profile.stable_installation = true;
        Ok(profile)
    }

    pub fn lock(
        paths: &CredentialPaths,
        server_url: &str,
        scope: &str,
    ) -> Result<Self, ProfileError> {
        let server_url = normalize_server_url(server_url)?;
        let scope = scope.trim();
        if scope.is_empty() || scope.contains('\0') {
            return Err(ProfileError::Invariant(
                "runner profile scope must be non-empty".to_owned(),
            ));
        }
        let scope_marker = format!("runner:{scope}");
        let digest = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&(server_url.clone(), &scope_marker))?)
        );
        let profile_dir = paths.root().join("runner-profiles").join(digest);
        fs::create_dir_all(&profile_dir)?;
        fs::set_permissions(&profile_dir, fs::Permissions::from_mode(0o700))?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(profile_dir.join("profile.lock"))?;
        lock.try_lock_exclusive().map_err(|_| {
            ProfileError::Invariant("this runner profile is already active".to_owned())
        })?;
        let document_path = profile_dir.join("profile.json");
        let document = match fs::read(&document_path) {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => ProfileDocument {
                version: 1,
                server_url: server_url.clone(),
                workspace_roots: vec![scope_marker.clone()],
                endpoint_instance_id: Uuid::new_v4(),
                endpoint_id: None,
                accepted_connection_generation: None,
                pending_launch_id: None,
                pending_expected_connection_generation: None,
                pending_initial_lab_bootstrap: None,
            },
            Err(error) => return Err(error.into()),
        };
        validate_document(&document, &server_url, &[scope_marker])?;
        Ok(Self {
            stable_installation: false,
            document_path,
            state_dir: profile_dir,
            document,
            _lock: lock,
        })
    }

    pub fn state_dir(&self) -> &Path {
        &self.state_dir
    }

    pub fn endpoint_id(&self) -> Option<Uuid> {
        self.document.endpoint_id
    }

    pub fn endpoint_instance_id(&self) -> Uuid {
        self.document.endpoint_instance_id
    }

    pub fn accepted_generation(&self) -> Option<u64> {
        self.document.accepted_connection_generation
    }

    pub fn begin_launch(&mut self) -> Result<(Uuid, Option<u64>), ProfileError> {
        if self.document.pending_launch_id.is_none() {
            self.document.pending_launch_id = Some(Uuid::new_v4());
            self.document.pending_expected_connection_generation =
                self.document.accepted_connection_generation;
            persist_profile(&self.document_path, &self.state_dir, &self.document)?;
        }
        Ok((
            self.document
                .pending_launch_id
                .expect("pending launch set before return"),
            self.document.pending_expected_connection_generation,
        ))
    }

    pub fn accept_enrollment(
        &mut self,
        endpoint_id: Uuid,
        generation: u64,
    ) -> Result<(), ProfileError> {
        accept_enrollment_document(
            &mut self.document,
            endpoint_id,
            generation,
            self.stable_installation,
        )?;
        persist_profile(&self.document_path, &self.state_dir, &self.document)
    }
}

fn accept_enrollment_document(
    document: &mut ProfileDocument,
    endpoint_id: Uuid,
    generation: u64,
    allow_generation_gap: bool,
) -> Result<(), ProfileError> {
    if generation == 0 {
        return Err(ProfileError::Invariant(
            "connection generation must be positive".to_owned(),
        ));
    }
    if document
        .endpoint_id
        .is_some_and(|accepted| accepted != endpoint_id)
    {
        return Err(ProfileError::Invariant(
            "enrollment changed the durable endpoint identity".to_owned(),
        ));
    }
    match document.accepted_connection_generation {
        None if generation != 1 && !allow_generation_gap => {
            return Err(ProfileError::Invariant(
                "initial enrollment must start at generation 1".to_owned(),
            ));
        }
        Some(previous)
            if generation < previous || (!allow_generation_gap && generation > previous + 1) =>
        {
            return Err(ProfileError::Invariant(
                "enrollment returned a non-monotonic generation".to_owned(),
            ));
        }
        _ => {}
    }
    document.endpoint_id = Some(endpoint_id);
    document.accepted_connection_generation = Some(generation);
    document.pending_launch_id = None;
    document.pending_expected_connection_generation = None;
    Ok(())
}

fn persist_profile(
    document_path: &Path,
    state_dir: &Path,
    document: &ProfileDocument,
) -> Result<(), ProfileError> {
    let temporary = document_path.with_extension(format!("{}.tmp", Uuid::new_v4().simple()));
    let bytes = serde_json::to_vec_pretty(document)?;
    let result = (|| -> io::Result<()> {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&temporary)?;
        file.write_all(&bytes)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        fs::rename(&temporary, document_path)?;
        fs::set_permissions(document_path, fs::Permissions::from_mode(0o600))?;
        File::open(state_dir)?.sync_all()
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result?;
    Ok(())
}

fn validate_document(
    document: &ProfileDocument,
    server_url: &str,
    roots: &[String],
) -> Result<(), ProfileError> {
    if document.version != 1
        || document.server_url != server_url
        || document.workspace_roots != roots
    {
        return Err(ProfileError::Invariant(
            "profile scope or version does not match its directory".to_owned(),
        ));
    }
    if document.endpoint_id.is_some() != document.accepted_connection_generation.is_some() {
        return Err(ProfileError::Invariant(
            "accepted endpoint identity is incomplete".to_owned(),
        ));
    }
    if document.pending_launch_id.is_none()
        && document.pending_expected_connection_generation.is_some()
    {
        return Err(ProfileError::Invariant(
            "pending launch identity is incomplete".to_owned(),
        ));
    }
    if let Some(bootstrap) = document.pending_initial_lab_bootstrap.as_ref() {
        validate_initial_lab_bootstrap(bootstrap)?;
    }
    Ok(())
}

fn validate_initial_lab_bootstrap(bootstrap: &InitialLabBootstrap) -> Result<(), ProfileError> {
    if bootstrap.lab_id.is_nil()
        || bootstrap.initial_session_id.is_nil()
        || bootstrap.lab_name.trim().is_empty()
        || bootstrap.lab_slug.trim().is_empty()
        || bootstrap.attachment_idempotency_key.is_empty()
        || bootstrap.attachment_idempotency_key.contains('\0')
        || bootstrap.attachment_idempotency_key.len() > 255
        || bootstrap
            .initial_session_repositories
            .as_ref()
            .is_some_and(|repositories| {
                repositories.is_empty()
                    || repositories.iter().any(|repository| !repository.is_valid())
            })
    {
        return Err(ProfileError::Invariant(
            "initial lab bootstrap identity is incomplete".to_owned(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn initial_lab_bootstrap() -> InitialLabBootstrap {
        InitialLabBootstrap {
            lab_id: Uuid::new_v4(),
            lab_name: "Fixture Lab".to_owned(),
            lab_slug: "fixture-lab".to_owned(),
            initial_session_id: Uuid::new_v4(),
            attachment_idempotency_key: format!("athena-sync-initial-session:{}", Uuid::new_v4()),
            initial_session_repositories: None,
        }
    }

    #[test]
    fn ambiguous_enrollment_reuses_launch_then_advances_generation() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let workspace = directory.path().join("workspace");
        fs::create_dir(&workspace).expect("workspace");
        let paths = CredentialPaths::new(directory.path().join("athena"));
        let mut profile = EndpointProfile::lock(
            &paths,
            "https://example.test",
            std::slice::from_ref(&workspace),
        )
        .expect("profile");
        let first = profile.begin_launch().expect("launch");
        assert_eq!(first, profile.begin_launch().expect("same launch"));
        let endpoint_id = Uuid::new_v4();
        profile.accept_enrollment(endpoint_id, 1).expect("accept");
        let second = profile.begin_launch().expect("next launch");
        assert_ne!(first.0, second.0);
        assert_eq!(second.1, Some(1));
    }

    #[test]
    fn runner_restart_keeps_endpoint_identity_and_advances_with_exact_cas() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let paths = CredentialPaths::new(directory.path().join("athena"));
        let endpoint_id = Uuid::new_v4();
        let (instance_id, first_launch) = {
            let mut profile = RunnerProfile::lock(&paths, "https://example.test", "docker=none")
                .expect("first runner profile");
            let instance_id = profile.endpoint_instance_id();
            let (launch_id, expected) = profile.begin_launch().expect("first launch");
            assert_eq!(expected, None);
            profile
                .accept_enrollment(endpoint_id, 1)
                .expect("first enrollment");
            (instance_id, launch_id)
        };

        let mut restarted = RunnerProfile::lock(&paths, "https://example.test", "docker=none")
            .expect("restarted runner profile");
        assert_eq!(restarted.endpoint_instance_id(), instance_id);
        assert_eq!(restarted.endpoint_id(), Some(endpoint_id));
        assert_eq!(restarted.accepted_generation(), Some(1));
        let (second_launch, expected) = restarted.begin_launch().expect("second launch");
        assert_ne!(second_launch, first_launch);
        assert_eq!(expected, Some(1));
        restarted
            .accept_enrollment(endpoint_id, 2)
            .expect("second enrollment");
    }

    #[test]
    fn kubernetes_installation_recovers_without_the_previous_pod_profile() {
        let installation_id = Uuid::new_v4();
        let endpoint_id = Uuid::new_v4();
        for generation in [1, 8] {
            let state = tempfile::tempdir().unwrap();
            let paths = CredentialPaths::new(state.path().join("athena"));
            let mut profile =
                RunnerProfile::lock_installation(&paths, "https://server.example", installation_id)
                    .unwrap();
            assert_eq!(profile.endpoint_instance_id(), installation_id);
            assert_eq!(profile.begin_launch().unwrap().1, None);
            profile.accept_enrollment(endpoint_id, generation).unwrap();
            drop(profile);
            let profile =
                RunnerProfile::lock_installation(&paths, "https://server.example", installation_id)
                    .unwrap();
            assert_eq!(profile.endpoint_instance_id(), installation_id);
            assert_eq!(profile.accepted_generation(), Some(generation));
        }
    }

    #[test]
    fn profile_drop_releases_a_lock_with_an_inherited_descriptor() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let workspace = directory.path().join("workspace");
        fs::create_dir(&workspace).expect("workspace");
        let paths = CredentialPaths::new(directory.path().join("athena"));
        let inherited_descriptor = {
            let profile = EndpointProfile::lock(
                &paths,
                "https://example.test",
                std::slice::from_ref(&workspace),
            )
            .expect("profile");
            profile._lock.try_clone().expect("inherited descriptor")
        };

        let _restarted = EndpointProfile::lock(
            &paths,
            "https://example.test",
            std::slice::from_ref(&workspace),
        )
        .expect("profile lock released by its logical owner");
        drop(inherited_descriptor);
    }

    #[test]
    fn initial_lab_bootstrap_survives_enrollment_until_attachment_completes() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let workspace = directory.path().join("workspace");
        fs::create_dir(&workspace).expect("workspace");
        let paths = CredentialPaths::new(directory.path().join("athena"));
        let bootstrap = initial_lab_bootstrap();
        let repositories = vec![SessionRepositorySelection {
            canonical_ref: "github.com/athenalabs/fixture".to_owned(),
            branch_name: "main".to_owned(),
        }];

        let bootstrap = {
            let mut profile = EndpointProfile::lock(
                &paths,
                "https://example.test",
                std::slice::from_ref(&workspace),
            )
            .expect("profile");
            profile
                .record_initial_lab_bootstrap(bootstrap.clone())
                .expect("record bootstrap");
            profile
                .accept_enrollment(Uuid::new_v4(), 1)
                .expect("accept enrollment");
            assert_eq!(profile.pending_initial_lab_bootstrap(), Some(&bootstrap));
            let updated = profile
                .record_initial_session_repositories(&bootstrap, repositories.clone())
                .expect("record exact attachment request");
            assert_eq!(
                updated.initial_session_repositories.as_ref(),
                Some(&repositories)
            );
            updated
        };

        let mut restarted = EndpointProfile::lock(
            &paths,
            "https://example.test",
            std::slice::from_ref(&workspace),
        )
        .expect("restarted profile");
        assert_eq!(restarted.pending_initial_lab_bootstrap(), Some(&bootstrap));
        let mut wrong_bootstrap = bootstrap.clone();
        wrong_bootstrap.initial_session_id = Uuid::new_v4();
        assert!(restarted
            .complete_initial_lab_bootstrap(&wrong_bootstrap)
            .is_err());
        restarted
            .complete_initial_lab_bootstrap(&bootstrap)
            .expect("complete bootstrap");
        assert_eq!(restarted.pending_initial_lab_bootstrap(), None);
    }

    #[test]
    fn initial_lab_bootstrap_matches_only_its_lab_identity() {
        let bootstrap = initial_lab_bootstrap();
        assert!(bootstrap.matches_selector(&bootstrap.lab_id.to_string()));
        assert!(bootstrap.matches_selector(&bootstrap.lab_name));
        assert!(bootstrap.matches_selector(&bootstrap.lab_slug));
        assert!(bootstrap.matches_selector("  fixture-lab  "));
        assert!(!bootstrap.matches_selector("another-lab"));
    }

    #[test]
    fn legacy_profile_documents_default_to_no_initial_lab_bootstrap() {
        let document: ProfileDocument = serde_json::from_value(serde_json::json!({
            "version": 1,
            "server_url": "https://example.test",
            "workspace_roots": ["/workspace"],
            "endpoint_instance_id": Uuid::new_v4(),
            "endpoint_id": null,
            "accepted_connection_generation": null,
            "pending_launch_id": null,
            "pending_expected_connection_generation": null
        }))
        .expect("legacy profile");
        assert_eq!(document.pending_initial_lab_bootstrap, None);
    }
}
