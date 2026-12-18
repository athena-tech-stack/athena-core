//! Resolve explicitly external code selectors to immutable published
//! snapshots.
//!
//! A selector-free call remains local to the discovery snapshot that contains
//! it and never reaches this module. Once a `code_selector` is authored, the
//! accepted cutover contract is deliberately complete:
//!
//! - a nonempty `repo_url`; and
//! - exactly one nonempty `branch_name` or `commit_sha`.
//!
//! Resolution depends only on the lab, one canonical selector, and the
//! published snapshot store; it never consults a run source, session
//! attachment, or caller fallback.

use std::collections::BTreeMap;

use athena_core_control::{
    cross_repo::{CodeRef, ExplicitCodeSelector, NativeCrossRepoResolution},
    discovery_model::NativeDiscoverySnapshot,
};
use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use uuid::Uuid;

async fn published_snapshot_by_commit(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    repo_id: &str,
    commit_sha: &str,
) -> Result<Option<NativeDiscoverySnapshot>, StoreError> {
    let row = sqlx::query!(
        "SELECT discovery_payload FROM published_snapshots \
         WHERE lab_id = $1 AND repo_id = $2 AND commit_sha = $3 LIMIT 1",
        lab_id,
        repo_id,
        commit_sha,
    )
    .fetch_optional(store.pool())
    .await
    .map_err(StoreError::from)?;
    row.map(|row| {
        NativeDiscoverySnapshot::from_storage_json(&row.discovery_payload).map_err(|error| {
            StoreError::Internal(format!(
                "published discovery projection for {repo_id}@{commit_sha} is invalid: {error}"
            ))
        })
    })
    .transpose()
}

/// Load one immutable published discovery snapshot by its exact native code
/// reference. Callers retain ownership of authorization and error vocabulary.
pub(crate) async fn published_snapshot_for_code_ref(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    code_ref: &CodeRef,
) -> Result<Option<NativeDiscoverySnapshot>, StoreError> {
    published_snapshot_by_commit(store, lab_id, &code_ref.repo_url, &code_ref.commit_sha).await
}

async fn published_snapshot_by_branch_head(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    repo_id: &str,
    branch_name: &str,
) -> Result<Option<(NativeDiscoverySnapshot, String)>, StoreError> {
    let row = sqlx::query!(
        "SELECT s.discovery_payload, s.commit_sha FROM published_snapshots s \
         JOIN published_branch_heads h \
           ON h.lab_id = s.lab_id AND h.repo_id = s.repo_id \
          AND h.commit_sha = s.commit_sha \
         WHERE s.lab_id = $1 AND s.repo_id = $2 AND h.branch_name = $3 \
         LIMIT 1",
        lab_id,
        repo_id,
        branch_name,
    )
    .fetch_optional(store.pool())
    .await
    .map_err(StoreError::from)?;
    row.map(|row| {
        Ok((
            NativeDiscoverySnapshot::from_storage_json(&row.discovery_payload)
                .map_err(|error| {
                    StoreError::Internal(format!(
                        "published discovery projection for {repo_id} branch {branch_name} is invalid: {error}"
                    ))
                })?,
            row.commit_sha,
        ))
    })
    .transpose()
}

/// One immutable discovery projection resolved from a lab-published code
/// reference. Branch selectors are resolved to their exact head commit before
/// this value is returned.
pub(crate) struct ResolvedPublishedDiscovery {
    pub(crate) repo_id: String,
    pub(crate) commit_sha: String,
    pub(crate) snapshot: NativeDiscoverySnapshot,
}

/// Principal-free source resolution shared by already-authorized discovery
/// inspection and system-owned run planning. User-facing callers must enforce
/// their current action authority before entering this internal seam. Exactly
/// one branch or commit must be supplied by the caller's input contract.
pub(crate) async fn resolve_published_discovery(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    repo_url: &str,
    branch_name: Option<&str>,
    commit_sha: Option<&str>,
) -> Result<Option<ResolvedPublishedDiscovery>, StoreError> {
    let repo_id = athena_core_control::normalize_repo_identity(repo_url);
    if repo_id.is_empty() {
        return Err(StoreError::Validation(
            "published discovery repo_url is not canonicalizable".to_string(),
        ));
    }
    let selector = match (branch_name, commit_sha) {
        (Some(branch_name), None) => ExplicitCodeSelector::Branch {
            repo_url: repo_id.clone(),
            branch_name: branch_name.trim().to_string(),
        },
        (None, Some(commit_sha)) => {
            let normalized = commit_sha.trim().to_ascii_lowercase();
            ExplicitCodeSelector::Commit {
                repo_url: repo_id.clone(),
                commit_sha: normalized,
            }
        }
        _ => {
            return Err(StoreError::Validation(
                "published discovery requires exactly one branch_name or commit_sha".to_string(),
            ))
        }
    };
    let resolved = match &selector {
        ExplicitCodeSelector::Branch { branch_name, .. } => {
            published_snapshot_by_branch_head(store, lab_id, &repo_id, branch_name).await?
        }
        ExplicitCodeSelector::Commit { commit_sha, .. } => {
            published_snapshot_by_commit(store, lab_id, &repo_id, commit_sha)
                .await?
                .map(|snapshot| (snapshot, commit_sha.clone()))
        }
    };
    Ok(
        resolved.map(|(snapshot, commit_sha)| ResolvedPublishedDiscovery {
            repo_id,
            commit_sha,
            snapshot,
        }),
    )
}

/// Resolve every authored external selector to an exact code ref and its
/// immutable published discovery snapshot.
///
/// The inner `Err(String)` is a contract/availability failure: a 400 at create
/// time and a failed attempt at runtime-expansion time.
pub async fn resolve_cross_repo_selectors(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    selectors: &BTreeMap<String, (ExplicitCodeSelector, String)>,
) -> Result<Result<BTreeMap<String, NativeCrossRepoResolution>, String>, StoreError> {
    let mut resolutions = BTreeMap::new();
    for (key, (selector, node_id)) in selectors {
        match selector {
            ExplicitCodeSelector::Commit {
                repo_url,
                commit_sha,
            } => {
                let repo_id = athena_core_control::normalize_repo_identity(repo_url);
                if repo_id.is_empty() {
                    return Ok(Err(format!(
                        "Workflow node '{node_id}' code_selector.repo_url is not canonicalizable"
                    )));
                }
                let Some(snapshot) =
                    published_snapshot_by_commit(store, lab_id, &repo_id, commit_sha).await?
                else {
                    return Ok(Err(format!(
                        "Workflow node '{node_id}' references unpublished code \
                        '{repo_id}@{commit_sha}'"
                    )));
                };
                resolutions.insert(
                    key.clone(),
                    NativeCrossRepoResolution {
                        code_ref: CodeRef::try_new(repo_id, commit_sha.clone())
                            .map_err(StoreError::Validation)?,
                        discovery_snapshot: snapshot,
                    },
                );
            }
            ExplicitCodeSelector::Branch {
                repo_url,
                branch_name,
            } => {
                let repo_id = athena_core_control::normalize_repo_identity(repo_url);
                if repo_id.is_empty() {
                    return Ok(Err(format!(
                        "Workflow node '{node_id}' code_selector.repo_url is not canonicalizable"
                    )));
                }
                let Some((snapshot, commit_sha)) =
                    published_snapshot_by_branch_head(store, lab_id, &repo_id, branch_name).await?
                else {
                    return Ok(Err(format!(
                        "Workflow node '{node_id}' references repo '{repo_id}' branch \
                         '{branch_name}' which has no published branch head in this lab"
                    )));
                };
                resolutions.insert(
                    key.clone(),
                    NativeCrossRepoResolution {
                        code_ref: CodeRef::try_new(repo_id, commit_sha)
                            .map_err(StoreError::Validation)?,
                        discovery_snapshot: snapshot,
                    },
                );
            }
        }
    }
    Ok(Ok(resolutions))
}

/// Resolve selectors for executable admission. Transport artifacts such as
/// code bundles and block images are validated per node against the resolved
/// launch policy rather than via a repo-wide snapshot heuristic.
pub async fn resolve_runnable_cross_repo_selectors(
    store: &PgCoreControlStore,
    lab_id: Uuid,
    selectors: &BTreeMap<String, (ExplicitCodeSelector, String)>,
) -> Result<Result<BTreeMap<String, NativeCrossRepoResolution>, String>, StoreError> {
    resolve_cross_repo_selectors(store, lab_id, selectors).await
}
