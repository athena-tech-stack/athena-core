//! Atomic code-bundle upload reservations and durable registration.

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::{
    storage_usage::{
        acquire_storage_content_lease_tx, adjust_team_managed_blob_bytes_tx,
        enforce_team_storage_capacity_tx, lock_team_storage_usage_tx, StorageAdmissionPolicy,
        StorageContentKind, TeamStorageUsageLock,
    },
    StoreError,
};

mod maintenance;

pub use maintenance::{
    claim_code_bundle_gc, claim_code_bundle_upload_cleanup, code_bundle_gc_candidates,
    code_bundle_upload_cleanup_candidate_ids, finalize_code_bundle_gc,
    finalize_code_bundle_upload_cleanup,
};

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct CodeBundleRow {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub repo_url: String,
    pub commit_sha: String,
    pub storage_key: String,
    pub content_hash: String,
    pub size_bytes: i64,
    pub gc_claim_id: Option<Uuid>,
    pub gc_claim_expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct CodeBundleUploadRow {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub repo_url: String,
    pub commit_sha: String,
    pub expected_content_hash: String,
    pub expected_size_bytes: i64,
    pub storage_key: String,
    pub staging_key: Option<String>,
    pub status: String,
    /// Optional audit identity for a human editor that prepared the
    /// lab-owned upload. Daemon-created uploads intentionally have no forged
    /// human creator. Any current lab editor or same-lab daemon may complete
    /// the upload; this is not an authorization owner field.
    pub created_by: Option<Uuid>,
    pub code_bundle_id: Option<Uuid>,
    pub promotion_claim_id: Option<Uuid>,
    pub promotion_claim_expires_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub uploaded_at: Option<DateTime<Utc>>,
    pub abandoned_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct CodeBundleUploadCreate {
    pub upload_id: Uuid,
    pub lab_id: Uuid,
    pub repo_url: String,
    pub commit_sha: String,
    pub content_hash: String,
    pub size_bytes: i64,
    pub storage_key: String,
    pub staging_key: String,
    pub created_by: Option<Uuid>,
    pub storage_policy: StorageAdmissionPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodeBundleUploadPreparation {
    Existing(CodeBundleRow),
    Upload(CodeBundleUploadRow),
}

#[derive(Debug, Clone)]
pub struct CodeBundleRegistration {
    pub upload_id: Uuid,
    pub lab_id: Uuid,
    pub repo_url: String,
    pub commit_sha: String,
    pub content_hash: String,
    pub size_bytes: i64,
    pub storage_key: String,
    pub created_by: Option<Uuid>,
    pub storage_policy: StorageAdmissionPolicy,
    pub promotion_claim_id: Option<Uuid>,
    pub source: CodeBundleRegistrationSource,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodeBundleRegistrationSource {
    PromotedStagingObject,
    ExistingCanonicalObject,
}

#[derive(Debug, Clone)]
pub struct CodeBundlePromotionClaim {
    pub upload: CodeBundleUploadRow,
    pub promotion_required: bool,
    pub claim_id: Option<Uuid>,
}

#[derive(Debug, Clone)]
pub struct CodeBundleUploadCleanupClaim {
    pub upload: CodeBundleUploadRow,
    pub claim_id: Uuid,
    pub delete_final_object: bool,
    pub kind: CodeBundleUploadCleanupKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodeBundleUploadCleanupKind {
    Abandon,
    FinalizedStaging,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct CodeBundleGcCandidate {
    pub lab_id: Uuid,
    pub content_hash: String,
}

#[derive(Debug, Clone)]
pub struct CodeBundleGcClaim {
    pub claim_id: Uuid,
    pub lab_id: Uuid,
    pub content_hash: String,
    pub storage_key: String,
    pub size_bytes: i64,
    pub bundle_ids: Vec<Uuid>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
struct CodeBundleGcRow {
    id: Uuid,
    lab_id: Uuid,
    storage_key: String,
    content_hash: String,
    size_bytes: i64,
    created_at: DateTime<Utc>,
    gc_claim_id: Option<Uuid>,
    gc_claim_expires_at: Option<DateTime<Utc>>,
}

fn validate_identity(
    lab_id: Uuid,
    repo_url: &str,
    commit_sha: &str,
    content_hash: &str,
    size_bytes: i64,
    storage_key: &str,
) -> Result<(), StoreError> {
    if athena_core_control::normalize_repo_identity(repo_url) != repo_url {
        return Err(StoreError::Validation(
            "Code bundle repo_url must use the canonical repository identity".to_string(),
        ));
    }
    if repo_url.is_empty() || repo_url.chars().count() > 512 {
        return Err(StoreError::Validation(
            "Code bundle repo_url must contain between 1 and 512 characters".to_string(),
        ));
    }
    if commit_sha.is_empty() || commit_sha.chars().count() > 40 {
        return Err(StoreError::Validation(
            "Code bundle commit_sha must contain between 1 and 40 characters".to_string(),
        ));
    }
    if commit_sha.trim() != commit_sha {
        return Err(StoreError::Validation(
            "Code bundle commit_sha must be trimmed".to_string(),
        ));
    }
    validate_content_hash(content_hash)?;
    if size_bytes < 0 {
        return Err(StoreError::Validation(
            "Code bundle size_bytes must be non-negative".to_string(),
        ));
    }
    let canonical_storage_key =
        athena_data_plane::code_bundle_key(&lab_id.to_string(), content_hash);
    if storage_key != canonical_storage_key {
        return Err(StoreError::Validation(
            "Code bundle storage_key does not match its canonical content identity".to_string(),
        ));
    }
    Ok(())
}

fn validate_content_hash(content_hash: &str) -> Result<(), StoreError> {
    if !athena_core_control::content_hash::is_content_hash(content_hash) {
        return Err(StoreError::Validation(
            "Code bundle content_hash must be a lowercase sha256 hex digest".to_string(),
        ));
    }
    Ok(())
}

fn validate_upload_create(create: &CodeBundleUploadCreate) -> Result<(), StoreError> {
    validate_identity(
        create.lab_id,
        &create.repo_url,
        &create.commit_sha,
        &create.content_hash,
        create.size_bytes,
        &create.storage_key,
    )?;
    let canonical_staging_key =
        athena_data_plane::code_bundle_upload_staging_key(&create.upload_id.to_string());
    if create.staging_key != canonical_staging_key {
        return Err(StoreError::Validation(
            "Code bundle staging_key does not match its canonical upload identity".to_string(),
        ));
    }
    Ok(())
}

async fn lab_team_id_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
) -> Result<Uuid, StoreError> {
    sqlx::query_scalar!(
        "SELECT team_id AS \"team_id!\" FROM labs WHERE id = $1 FOR KEY SHARE",
        lab_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Lab",
        id: lab_id,
    })
}

async fn bundle_by_repo_commit_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    repo_url: &str,
    commit_sha: &str,
) -> Result<Option<CodeBundleRow>, StoreError> {
    sqlx::query_as!(
        CodeBundleRow,
        r#"
        SELECT id, lab_id, repo_url, commit_sha, storage_key, content_hash, size_bytes,
               gc_claim_id, gc_claim_expires_at
        FROM code_bundles
        WHERE lab_id = $1 AND repo_url = $2 AND commit_sha = $3
        "#,
        lab_id,
        repo_url,
        commit_sha,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(Into::into)
}

pub async fn code_bundle_by_repo_commit(
    pool: &PgPool,
    lab_id: Uuid,
    repo_url: &str,
    commit_sha: &str,
) -> Result<Option<CodeBundleRow>, StoreError> {
    sqlx::query_as!(
        CodeBundleRow,
        r#"
        SELECT id, lab_id, repo_url, commit_sha, storage_key, content_hash, size_bytes,
               gc_claim_id, gc_claim_expires_at
        FROM code_bundles
        WHERE lab_id = $1 AND repo_url = $2 AND commit_sha = $3
          AND gc_claim_id IS NULL
        "#,
        lab_id,
        repo_url,
        commit_sha,
    )
    .fetch_optional(pool)
    .await
    .map_err(Into::into)
}

pub async fn code_bundle_by_content(
    pool: &PgPool,
    lab_id: Uuid,
    content_hash: &str,
) -> Result<Option<CodeBundleRow>, StoreError> {
    validate_content_hash(content_hash)?;
    sqlx::query_as!(
        CodeBundleRow,
        r#"
        SELECT id, lab_id, repo_url, commit_sha, storage_key, content_hash, size_bytes,
               gc_claim_id, gc_claim_expires_at
        FROM code_bundles
        WHERE lab_id = $1 AND content_hash = $2 AND gc_claim_id IS NULL
        ORDER BY created_at, id
        LIMIT 1
        "#,
        lab_id,
        content_hash,
    )
    .fetch_optional(pool)
    .await
    .map_err(Into::into)
}

/// Fence creation of a durable bundle-id reference against a concurrent GC
/// claim. `FOR SHARE` intentionally conflicts with the GC claimant's
/// `FOR UPDATE`; `FOR KEY SHARE` would not block a non-key claim update.
pub async fn lock_code_bundle_reference_tx(
    tx: &mut Transaction<'_, Postgres>,
    bundle_id: Uuid,
) -> Result<CodeBundleRow, StoreError> {
    let bundle = sqlx::query_as!(
        CodeBundleRow,
        r#"
        SELECT id, lab_id, repo_url, commit_sha, storage_key, content_hash, size_bytes,
               gc_claim_id, gc_claim_expires_at
        FROM code_bundles
        WHERE id = $1
        FOR SHARE
        "#,
        bundle_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "CodeBundle",
        id: bundle_id,
    })?;
    ensure_not_gc_claimed(&bundle)?;
    Ok(bundle)
}

/// Resolve and fence the canonical durable `code_bundle_ref` projection used
/// by execution attempts. Process-backed attempts carry JSON null; every other
/// persisted reference must identify a real, non-GC-claimed bundle owned by
/// the attempt's lab. Only `bundle_id` is accepted as caller authority: all
/// duplicated metadata is rebuilt from the locked database row so downstream
/// code never signs an untrusted storage key.
pub async fn canonical_code_bundle_json_reference_tx(
    tx: &mut Transaction<'_, Postgres>,
    attempt_lab_id: Uuid,
    reference: Option<&serde_json::Value>,
) -> Result<Option<serde_json::Value>, StoreError> {
    let Some(reference) = reference else {
        return Ok(None);
    };
    if reference.is_null() {
        return Ok(Some(serde_json::Value::Null));
    }
    let bundle_id = reference
        .as_object()
        .and_then(|object| object.get("bundle_id"))
        .and_then(serde_json::Value::as_str)
        .and_then(|value| Uuid::parse_str(value.trim()).ok())
        .ok_or_else(|| {
            StoreError::Validation(
                "Execution attempt code_bundle_ref requires a UUID bundle_id".to_string(),
            )
        })?;
    let bundle = lock_code_bundle_reference_tx(tx, bundle_id).await?;
    if bundle.lab_id != attempt_lab_id {
        return Err(StoreError::Forbidden(
            "Code bundle is outside the execution attempt lab".to_string(),
        ));
    }
    Ok(Some(serde_json::json!({
        "bundle_id": bundle.id.to_string(),
        "repo_url": bundle.repo_url,
        "commit_sha": bundle.commit_sha,
        "storage_key": bundle.storage_key,
        "content_hash": bundle.content_hash,
        "size_bytes": bundle.size_bytes,
        "archive_format": "tar.gz",
    })))
}

/// Fence creation of a published `(lab, repo, commit)` retention reference.
/// An existing bundle must not already be claimed for deletion. The snapshot
/// writer decides whether absence is valid from the shared discovery
/// capability predicate.
pub async fn lock_code_bundle_revision_reference_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    repo_url: &str,
    commit_sha: &str,
) -> Result<Option<CodeBundleRow>, StoreError> {
    if repo_url.is_empty()
        || repo_url.chars().count() > 512
        || athena_core_control::normalize_repo_identity(repo_url) != repo_url
        || commit_sha.is_empty()
        || commit_sha.chars().count() > 40
        || commit_sha.trim() != commit_sha
    {
        return Err(StoreError::Validation(
            "Published code bundle reference is not canonical".to_string(),
        ));
    }
    let bundle = sqlx::query_as!(
        CodeBundleRow,
        r#"
        SELECT id, lab_id, repo_url, commit_sha, storage_key, content_hash, size_bytes,
               gc_claim_id, gc_claim_expires_at
        FROM code_bundles
        WHERE lab_id = $1 AND repo_url = $2 AND commit_sha = $3
        FOR SHARE
        "#,
        lab_id,
        repo_url,
        commit_sha,
    )
    .fetch_optional(&mut **tx)
    .await?;
    if let Some(bundle) = bundle.as_ref() {
        ensure_not_gc_claimed(bundle)?;
    }
    Ok(bundle)
}

async fn first_content_bundle_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    content_hash: &str,
) -> Result<Option<CodeBundleRow>, StoreError> {
    sqlx::query_as!(
        CodeBundleRow,
        r#"
        SELECT id, lab_id, repo_url, commit_sha, storage_key, content_hash, size_bytes,
               gc_claim_id, gc_claim_expires_at
        FROM code_bundles
        WHERE lab_id = $1 AND content_hash = $2
        ORDER BY created_at, id
        LIMIT 1
        "#,
        lab_id,
        content_hash,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(Into::into)
}

async fn active_content_upload_sizes_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    content_hash: &str,
) -> Result<Vec<i64>, StoreError> {
    sqlx::query_scalar!(
        r#"
        SELECT expected_size_bytes AS "expected_size_bytes!"
        FROM code_bundle_uploads
        WHERE lab_id = $1 AND expected_content_hash = $2
          AND status IN ('pending', 'promoting')
        FOR UPDATE
        "#,
        lab_id,
        content_hash,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(Into::into)
}

fn ensure_upload_sizes_match(pending_sizes: &[i64], size_bytes: i64) -> Result<(), StoreError> {
    if pending_sizes
        .iter()
        .any(|pending_size| *pending_size != size_bytes)
    {
        return Err(StoreError::Conflict(
            "Code bundle content identity has conflicting upload sizes".to_string(),
        ));
    }
    Ok(())
}

fn ensure_content_identity(
    existing: &CodeBundleRow,
    storage_key: &str,
    size_bytes: i64,
) -> Result<(), StoreError> {
    ensure_not_gc_claimed(existing)?;
    if existing.storage_key != storage_key || existing.size_bytes != size_bytes {
        return Err(StoreError::Conflict(
            "Code bundle content identity has conflicting storage metadata".to_string(),
        ));
    }
    Ok(())
}

fn ensure_not_gc_claimed(existing: &CodeBundleRow) -> Result<(), StoreError> {
    if existing.gc_claim_id.is_some() {
        return Err(StoreError::Conflict(
            "Code bundle content is being garbage-collected; retry after cleanup".to_string(),
        ));
    }
    Ok(())
}

fn ensure_registration_values(
    existing: &CodeBundleRow,
    lab_id: Uuid,
    repo_url: &str,
    commit_sha: &str,
    content_hash: &str,
    size_bytes: i64,
    storage_key: &str,
) -> Result<(), StoreError> {
    ensure_not_gc_claimed(existing)?;
    if existing.lab_id != lab_id
        || existing.repo_url != repo_url
        || existing.commit_sha != commit_sha
        || existing.content_hash != content_hash
        || existing.size_bytes != size_bytes
        || existing.storage_key != storage_key
    {
        return Err(StoreError::Conflict(
            "Code bundle identity conflicts with the registration".to_string(),
        ));
    }
    Ok(())
}

fn ensure_registration_identity(
    existing: &CodeBundleRow,
    registration: &CodeBundleRegistration,
) -> Result<(), StoreError> {
    ensure_registration_values(
        existing,
        registration.lab_id,
        &registration.repo_url,
        &registration.commit_sha,
        &registration.content_hash,
        registration.size_bytes,
        &registration.storage_key,
    )
}

fn ensure_create_identity(
    existing: &CodeBundleRow,
    create: &CodeBundleUploadCreate,
) -> Result<(), StoreError> {
    ensure_not_gc_claimed(existing)?;
    if existing.lab_id != create.lab_id
        || existing.repo_url != create.repo_url
        || existing.commit_sha != create.commit_sha
        || existing.content_hash != create.content_hash
        || existing.size_bytes != create.size_bytes
        || existing.storage_key != create.storage_key
    {
        return Err(StoreError::Conflict(
            "Code bundle repository revision already has different content".to_string(),
        ));
    }
    Ok(())
}

fn ensure_upload_identity(
    upload: &CodeBundleUploadRow,
    registration: &CodeBundleRegistration,
) -> Result<(), StoreError> {
    if upload.lab_id != registration.lab_id
        || upload.repo_url != registration.repo_url
        || upload.commit_sha != registration.commit_sha
        || upload.expected_content_hash != registration.content_hash
        || upload.expected_size_bytes != registration.size_bytes
        || upload.storage_key != registration.storage_key
    {
        return Err(StoreError::Conflict(
            "Code bundle upload does not match the registration".to_string(),
        ));
    }
    Ok(())
}

pub async fn code_bundle_upload(
    pool: &PgPool,
    upload_id: Uuid,
) -> Result<Option<CodeBundleUploadRow>, StoreError> {
    sqlx::query_as!(
        CodeBundleUploadRow,
        r#"
        SELECT id, lab_id, repo_url, commit_sha, expected_content_hash,
               expected_size_bytes, storage_key, staging_key, status, created_by,
               code_bundle_id, promotion_claim_id, promotion_claim_expires_at,
               created_at, uploaded_at, abandoned_at
        FROM code_bundle_uploads
        WHERE id = $1
        "#,
        upload_id,
    )
    .fetch_optional(pool)
    .await
    .map_err(Into::into)
}

pub async fn prepare_code_bundle_upload(
    pool: &PgPool,
    create: &CodeBundleUploadCreate,
) -> Result<CodeBundleUploadPreparation, StoreError> {
    validate_upload_create(create)?;

    let mut tx = pool.begin().await?;
    let team_id = lab_team_id_tx(&mut tx, create.lab_id).await?;
    let usage = lock_team_storage_usage_tx(&mut tx, team_id).await?;
    acquire_storage_content_lease_tx(
        &mut tx,
        StorageContentKind::CodeBundle,
        create.lab_id,
        &create.content_hash,
    )
    .await?;

    let active_uploads = sqlx::query!(
        r#"
        SELECT expected_content_hash AS "expected_content_hash!",
               expected_size_bytes AS "expected_size_bytes!",
               storage_key AS "storage_key!",
               status AS "status!",
               repo_url AS "repo_url!",
               commit_sha AS "commit_sha!"
        FROM code_bundle_uploads
        WHERE lab_id = $1 AND status IN ('pending', 'promoting', 'abandoning')
          AND (expected_content_hash = $2 OR (repo_url = $3 AND commit_sha = $4))
        ORDER BY id
        FOR UPDATE
        "#,
        create.lab_id,
        &create.content_hash,
        &create.repo_url,
        &create.commit_sha,
    )
    .fetch_all(&mut *tx)
    .await?;
    if active_uploads.iter().any(|upload| {
        upload.expected_content_hash == create.content_hash && upload.status == "abandoning"
    }) {
        return Err(StoreError::Conflict(
            "Code bundle content cleanup is in progress; retry after cleanup".to_string(),
        ));
    }
    if active_uploads.iter().any(|upload| {
        upload.repo_url == create.repo_url
            && upload.commit_sha == create.commit_sha
            && (upload.expected_content_hash != create.content_hash
                || upload.expected_size_bytes != create.size_bytes
                || upload.storage_key != create.storage_key)
    }) {
        return Err(StoreError::Conflict(
            "Code bundle repository revision already has a conflicting upload".to_string(),
        ));
    }
    let content_upload_sizes = active_uploads
        .iter()
        .filter(|upload| {
            upload.expected_content_hash == create.content_hash && upload.status != "abandoning"
        })
        .map(|upload| upload.expected_size_bytes)
        .collect::<Vec<_>>();
    ensure_upload_sizes_match(&content_upload_sizes, create.size_bytes)?;

    if let Some(existing) =
        bundle_by_repo_commit_tx(&mut tx, create.lab_id, &create.repo_url, &create.commit_sha)
            .await?
    {
        ensure_create_identity(&existing, create)?;
        tx.commit().await?;
        return Ok(CodeBundleUploadPreparation::Existing(existing));
    }

    let prior_content =
        first_content_bundle_tx(&mut tx, create.lab_id, &create.content_hash).await?;
    if let Some(prior_content) = prior_content.as_ref() {
        ensure_content_identity(prior_content, &create.storage_key, create.size_bytes)?;
        let candidate_id = Uuid::new_v4();
        let inserted = sqlx::query_as!(
            CodeBundleRow,
            r#"
            INSERT INTO code_bundles
                (id, lab_id, repo_url, commit_sha, storage_key, content_hash,
                 size_bytes, created_by, created_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now())
            ON CONFLICT (lab_id, repo_url, commit_sha) DO NOTHING
            RETURNING id, lab_id, repo_url, commit_sha, storage_key, content_hash,
                      size_bytes, gc_claim_id, gc_claim_expires_at
            "#,
            candidate_id,
            create.lab_id,
            &create.repo_url,
            &create.commit_sha,
            &create.storage_key,
            &create.content_hash,
            create.size_bytes,
            create.created_by,
        )
        .fetch_optional(&mut *tx)
        .await?;
        let bundle = if let Some(inserted) = inserted {
            inserted
        } else {
            let existing = bundle_by_repo_commit_tx(
                &mut tx,
                create.lab_id,
                &create.repo_url,
                &create.commit_sha,
            )
            .await?
            .ok_or_else(|| {
                StoreError::Conflict(
                    "Code bundle identity conflict did not resolve to its canonical row"
                        .to_string(),
                )
            })?;
            ensure_create_identity(&existing, create)?;
            existing
        };
        tx.commit().await?;
        return Ok(CodeBundleUploadPreparation::Existing(bundle));
    }
    let additional_bytes = if !content_upload_sizes.is_empty() {
        0
    } else {
        create.size_bytes
    };
    enforce_team_storage_capacity_tx(&mut tx, &usage, create.storage_policy, additional_bytes)
        .await?;

    sqlx::query!(
        r#"
        INSERT INTO code_bundle_uploads
            (id, lab_id, repo_url, commit_sha, expected_content_hash,
             expected_size_bytes, storage_key, staging_key, status,
             created_by, created_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'pending', $9, now())
        "#,
        create.upload_id,
        create.lab_id,
        &create.repo_url,
        &create.commit_sha,
        &create.content_hash,
        create.size_bytes,
        &create.storage_key,
        &create.staging_key,
        create.created_by,
    )
    .execute(&mut *tx)
    .await?;
    let upload = code_bundle_upload_tx(&mut tx, create.upload_id)
        .await?
        .expect("inserted code bundle upload");
    tx.commit().await?;
    Ok(CodeBundleUploadPreparation::Upload(upload))
}

async fn code_bundle_upload_tx(
    tx: &mut Transaction<'_, Postgres>,
    upload_id: Uuid,
) -> Result<Option<CodeBundleUploadRow>, StoreError> {
    sqlx::query_as!(
        CodeBundleUploadRow,
        r#"
        SELECT id, lab_id, repo_url, commit_sha, expected_content_hash,
               expected_size_bytes, storage_key, staging_key, status, created_by,
               code_bundle_id, promotion_claim_id, promotion_claim_expires_at,
               created_at, uploaded_at, abandoned_at
        FROM code_bundle_uploads
        WHERE id = $1
        FOR UPDATE
        "#,
        upload_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(Into::into)
}

/// Durably claim one prepared upload before verifying or promoting remote
/// bytes. The short claim transaction establishes the only active promoter;
/// remote I/O follows after commit, and registration later revalidates this
/// claim under the same content and team locks.
pub async fn claim_code_bundle_promotion(
    pool: &PgPool,
    registration: &CodeBundleRegistration,
    claim_expires_at: DateTime<Utc>,
) -> Result<CodeBundlePromotionClaim, StoreError> {
    validate_identity(
        registration.lab_id,
        &registration.repo_url,
        &registration.commit_sha,
        &registration.content_hash,
        registration.size_bytes,
        &registration.storage_key,
    )?;
    if claim_expires_at <= Utc::now() {
        return Err(StoreError::Validation(
            "Code bundle promotion claim must expire in the future".to_string(),
        ));
    }

    let mut tx = pool.begin().await?;
    let team_id = lab_team_id_tx(&mut tx, registration.lab_id).await?;
    let _usage = lock_team_storage_usage_tx(&mut tx, team_id).await?;
    acquire_storage_content_lease_tx(
        &mut tx,
        StorageContentKind::CodeBundle,
        registration.lab_id,
        &registration.content_hash,
    )
    .await?;
    let mut upload = code_bundle_upload_tx(&mut tx, registration.upload_id)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "CodeBundleUpload",
            id: registration.upload_id,
        })?;
    ensure_upload_identity(&upload, registration)?;
    if let Some(content) =
        first_content_bundle_tx(&mut tx, registration.lab_id, &registration.content_hash).await?
    {
        ensure_content_identity(&content, &registration.storage_key, registration.size_bytes)?;
    }

    if upload.status == "finalized" {
        tx.commit().await?;
        return Ok(CodeBundlePromotionClaim {
            upload,
            promotion_required: false,
            claim_id: None,
        });
    }
    if upload.status == "abandoned" {
        return Err(StoreError::Conflict(
            "Code bundle upload has expired".to_string(),
        ));
    }
    if upload.status == "promoting"
        && upload
            .promotion_claim_expires_at
            .is_some_and(|expires_at| expires_at > Utc::now())
    {
        let claim_id = upload.promotion_claim_id.ok_or_else(|| {
            StoreError::Conflict("Live code bundle promotion has no claim identity".to_string())
        })?;
        tx.commit().await?;
        return Ok(CodeBundlePromotionClaim {
            upload,
            promotion_required: true,
            claim_id: Some(claim_id),
        });
    }
    if !matches!(upload.status.as_str(), "pending" | "promoting") {
        return Err(StoreError::Conflict(
            "Code bundle upload is not claimable for promotion".to_string(),
        ));
    }

    let claim_id = Uuid::new_v4();
    let transitioned = sqlx::query!(
        r#"
        UPDATE code_bundle_uploads
        SET status = 'promoting', promotion_claim_id = $2,
            promotion_claim_expires_at = $3
        WHERE id = $1 AND (status = 'pending' OR
             (status = 'promoting' AND promotion_claim_expires_at <= now()))
        "#,
        upload.id,
        claim_id,
        claim_expires_at,
    )
    .execute(&mut *tx)
    .await?;
    if transitioned.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Code bundle upload changed during promotion claim".to_string(),
        ));
    }
    upload.status = "promoting".to_string();
    upload.promotion_claim_id = Some(claim_id);
    upload.promotion_claim_expires_at = Some(claim_expires_at);
    tx.commit().await?;
    Ok(CodeBundlePromotionClaim {
        upload,
        promotion_required: true,
        claim_id: Some(claim_id),
    })
}

async fn finalize_upload_tx(
    tx: &mut Transaction<'_, Postgres>,
    upload: &CodeBundleUploadRow,
    code_bundle_id: Uuid,
    claim_id: Uuid,
    source: CodeBundleRegistrationSource,
) -> Result<(), StoreError> {
    let transitioned = sqlx::query_scalar!(
        r#"
        UPDATE code_bundle_uploads
        SET status = 'finalized', uploaded_at = COALESCE(uploaded_at, now()),
            finalized_at = now(), code_bundle_id = $2,
            promotion_claim_id = NULL, promotion_claim_expires_at = NULL
        WHERE id = $1 AND status = 'promoting'
          AND promotion_claim_id = $3 AND promotion_claim_expires_at > now()
        RETURNING id AS "id!"
        "#,
        upload.id,
        code_bundle_id,
        claim_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    if transitioned.is_none() {
        return Err(StoreError::Conflict(
            "Code bundle upload state changed during finalization".to_string(),
        ));
    }
    if source == CodeBundleRegistrationSource::ExistingCanonicalObject {
        sqlx::query!(
            "UPDATE code_bundle_uploads SET staging_key = NULL WHERE id = $1",
            upload.id
        )
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn upsert_registered_bundle_tx(
    tx: &mut Transaction<'_, Postgres>,
    usage: &TeamStorageUsageLock,
    lab_id: Uuid,
    repo_url: &str,
    commit_sha: &str,
    content_hash: &str,
    size_bytes: i64,
    storage_key: &str,
    created_by: Option<Uuid>,
    storage_policy: StorageAdmissionPolicy,
) -> Result<CodeBundleRow, StoreError> {
    if let Some(existing) = bundle_by_repo_commit_tx(tx, lab_id, repo_url, commit_sha).await? {
        ensure_registration_values(
            &existing,
            lab_id,
            repo_url,
            commit_sha,
            content_hash,
            size_bytes,
            storage_key,
        )?;
        return Ok(existing);
    }

    let prior_content = first_content_bundle_tx(tx, lab_id, content_hash).await?;
    let active_content_upload_sizes =
        active_content_upload_sizes_tx(tx, lab_id, content_hash).await?;
    ensure_upload_sizes_match(&active_content_upload_sizes, size_bytes)?;
    if let Some(prior_content) = prior_content.as_ref() {
        ensure_content_identity(prior_content, storage_key, size_bytes)?;
    }
    if prior_content.is_none() {
        let additional_bytes = if active_content_upload_sizes.is_empty() {
            size_bytes
        } else {
            0
        };
        enforce_team_storage_capacity_tx(tx, usage, storage_policy, additional_bytes).await?;
    }

    let candidate_id = Uuid::new_v4();
    let inserted = sqlx::query_as!(
        CodeBundleRow,
        r#"
        INSERT INTO code_bundles
            (id, lab_id, repo_url, commit_sha, storage_key, content_hash,
             size_bytes, created_by, created_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now())
        ON CONFLICT (lab_id, repo_url, commit_sha) DO NOTHING
        RETURNING id, lab_id, repo_url, commit_sha, storage_key, content_hash, size_bytes,
                  gc_claim_id, gc_claim_expires_at
        "#,
        candidate_id,
        lab_id,
        repo_url,
        commit_sha,
        storage_key,
        content_hash,
        size_bytes,
        created_by,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let (bundle, inserted) = if let Some(inserted) = inserted {
        (inserted, true)
    } else {
        let existing = bundle_by_repo_commit_tx(tx, lab_id, repo_url, commit_sha)
            .await?
            .ok_or_else(|| {
                StoreError::Conflict(
                    "Code bundle identity conflict did not resolve to its canonical row"
                        .to_string(),
                )
            })?;
        ensure_registration_values(
            &existing,
            lab_id,
            repo_url,
            commit_sha,
            content_hash,
            size_bytes,
            storage_key,
        )?;
        (existing, false)
    };
    if inserted && prior_content.is_none() {
        adjust_team_managed_blob_bytes_tx(tx, usage, size_bytes).await?;
    }
    Ok(bundle)
}

pub async fn register_code_bundle(
    pool: &PgPool,
    registration: &CodeBundleRegistration,
) -> Result<CodeBundleRow, StoreError> {
    validate_identity(
        registration.lab_id,
        &registration.repo_url,
        &registration.commit_sha,
        &registration.content_hash,
        registration.size_bytes,
        &registration.storage_key,
    )?;

    let mut tx = pool.begin().await?;
    let team_id = lab_team_id_tx(&mut tx, registration.lab_id).await?;
    let usage = lock_team_storage_usage_tx(&mut tx, team_id).await?;
    acquire_storage_content_lease_tx(
        &mut tx,
        StorageContentKind::CodeBundle,
        registration.lab_id,
        &registration.content_hash,
    )
    .await?;
    let upload = code_bundle_upload_tx(&mut tx, registration.upload_id)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "CodeBundleUpload",
            id: registration.upload_id,
        })?;
    ensure_upload_identity(&upload, registration)?;
    if upload.status == "finalized" {
        let code_bundle_id = upload.code_bundle_id.ok_or_else(|| {
            StoreError::Conflict("Finalized code bundle upload has no durable bundle".to_string())
        })?;
        let existing = sqlx::query_as!(
            CodeBundleRow,
            r#"
            SELECT id, lab_id, repo_url, commit_sha, storage_key, content_hash, size_bytes,
                   gc_claim_id, gc_claim_expires_at
            FROM code_bundles
            WHERE id = $1
            "#,
            code_bundle_id,
        )
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "CodeBundle",
            id: code_bundle_id,
        })?;
        ensure_registration_identity(&existing, registration)?;
        tx.commit().await?;
        return Ok(existing);
    }
    if upload.status == "abandoned" {
        return Err(StoreError::Conflict(
            "Code bundle upload has expired".to_string(),
        ));
    }
    if upload.status != "promoting" {
        return Err(StoreError::Conflict(
            "Code bundle upload has not completed remote promotion".to_string(),
        ));
    }
    let claim_id = registration.promotion_claim_id.ok_or_else(|| {
        StoreError::Conflict("Code bundle registration has no promotion claim".to_string())
    })?;
    if upload.promotion_claim_id != Some(claim_id)
        || !upload
            .promotion_claim_expires_at
            .is_some_and(|expires_at| expires_at > Utc::now())
    {
        return Err(StoreError::Conflict(
            "Code bundle promotion claim is no longer current".to_string(),
        ));
    }

    let bundle = upsert_registered_bundle_tx(
        &mut tx,
        &usage,
        registration.lab_id,
        &registration.repo_url,
        &registration.commit_sha,
        &registration.content_hash,
        registration.size_bytes,
        &registration.storage_key,
        registration.created_by,
        registration.storage_policy,
    )
    .await?;
    finalize_upload_tx(&mut tx, &upload, bundle.id, claim_id, registration.source).await?;
    tx.commit().await?;
    Ok(bundle)
}
