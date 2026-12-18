//! Artifact write flows: upload preparation classification, registration
//! with blob reference tracking, and deletion with GC. Pure DB semantics —
//! blob-store probing (existence, size, hash) happens at the edge and its
//! results are passed in, so every branch here is PG-testable.

use chrono::{DateTime, Duration, Utc};
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::BTreeSet;
use uuid::Uuid;

use super::{
    storage_usage::{
        acquire_storage_content_lease_tx, acquire_storage_content_leases_tx,
        adjust_team_managed_blob_bytes_tx, enforce_team_storage_capacity_tx,
        lock_team_storage_usage_tx, StorageAdmissionPolicy, StorageContentKind,
        TeamStorageUsageLock,
    },
    StoreError,
};
mod helpers;
mod references;
mod uploads;

use helpers::find_registered_artifact_id_tx;
pub(crate) use references::release_managed_blob_references_tx;
pub use uploads::{
    artifact_upload_cleanup_candidate_ids, bind_upload_commit_hash, claim_artifact_upload_cleanup,
    claim_upload_promotion, claim_upload_promotion_tx, complete_artifact_upload_cleanup,
    complete_upload_promotion, complete_upload_promotion_tx, lock_upload_session_tx,
    reserve_upload_session, reserve_upload_session_tx, ArtifactUploadCleanupClaim,
    ArtifactUploadCleanupKind, ArtifactUploadOwner, ArtifactUploadSessionRow, UploadPromotionClaim,
    UploadSessionCreate,
};
pub(crate) use uploads::{
    consume_managed_upload_reference_tx, finalize_managed_upload_without_reference_tx,
    link_upload_to_artifact_tx, link_upload_to_execution_output_tx,
    lock_managed_upload_for_consumption_tx, observe_upload_session_tx,
    reference_existing_managed_blob_tx,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManagedArtifactUpload {
    pub upload_id: Uuid,
    pub owner: ArtifactUploadOwner,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExternalArtifactSource {
    Gcs,
    S3,
    File,
}
fn normalize_posix_absolute_path(path: &str) -> Result<String, StoreError> {
    if !path.starts_with('/') {
        return Err(StoreError::Validation(
            "Shared-filesystem artifact URIs must contain an absolute path".to_string(),
        ));
    }
    let mut parts: Vec<&str> = Vec::new();
    for segment in path.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            other => parts.push(other),
        }
    }
    Ok(format!("/{}", parts.join("/")))
}
fn path_is_within_prefix(path: &str, prefix: &str) -> bool {
    prefix == "/" || path == prefix || path.starts_with(&format!("{prefix}/"))
}
async fn resolve_external_provider_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    connection_name: &str,
    external_uri: &str,
) -> Result<(ExternalArtifactSource, Uuid), StoreError> {
    let (scheme, _rest) = external_uri.split_once("://").ok_or_else(|| {
        StoreError::Validation(
            "External artifact URI must use a supported gs://, s3://, or file:// scheme"
                .to_string(),
        )
    })?;
    let source = match scheme {
        "gs" => ExternalArtifactSource::Gcs,
        "s3" => ExternalArtifactSource::S3,
        "file" => ExternalArtifactSource::File,
        _ => {
            return Err(StoreError::Validation(
                "External artifact URI must use a supported gs://, s3://, or file:// scheme"
                    .to_string(),
            ));
        }
    };
    let provider = sqlx::query!(
        r#"
        SELECT id AS "id!", provider_type AS "provider_type!", config_json
        FROM provider_connections
        WHERE lab_id = $1 AND name = $2 AND is_active
        FOR KEY SHARE
        "#,
        lab_id,
        connection_name,
    )
    .fetch_optional(&mut **tx)
    .await?;
    let Some(provider) = provider else {
        return Err(StoreError::Validation(format!(
            "Active provider connection '{connection_name}' was not found in this lab"
        )));
    };
    let provider_id = provider.id;
    let provider_type = provider.provider_type;
    let provider_config = provider.config_json;
    if provider_type != source.provider_type() {
        return Err(StoreError::Validation(format!(
            "Provider connection '{connection_name}' ({provider_type}) is incompatible with this artifact URI"
        )));
    }
    if source == ExternalArtifactSource::File {
        let path = external_uri
            .strip_prefix("file://")
            .expect("file source came from file URI");
        let normalized_path = normalize_posix_absolute_path(path)?;
        let allowed_prefixes = provider_config
            .as_ref()
            .and_then(|config| config.get("allowed_prefixes"))
            .and_then(serde_json::Value::as_array)
            .ok_or_else(|| {
                StoreError::Validation(format!(
                    "Provider connection '{connection_name}' has no allowed filesystem prefixes"
                ))
            })?;
        let allowed = allowed_prefixes.iter().any(|value| {
            value
                .as_str()
                .and_then(|prefix| normalize_posix_absolute_path(prefix).ok())
                .is_some_and(|prefix| path_is_within_prefix(&normalized_path, &prefix))
        });
        if !allowed {
            return Err(StoreError::Validation(format!(
                "Artifact path is outside the allowed prefixes for provider connection '{connection_name}'"
            )));
        }
    }
    Ok((source, provider_id))
}

impl ExternalArtifactSource {
    const fn source_kind(self) -> &'static str {
        match self {
            Self::Gcs => "external_gcs",
            Self::S3 => "external_s3",
            Self::File => "external_file",
        }
    }

    const fn provider_type(self) -> &'static str {
        match self {
            Self::Gcs => "gcs",
            Self::S3 => "s3",
            Self::File => "shared_fs",
        }
    }
}

#[derive(Debug, Clone)]
pub enum ArtifactStorageRegistration {
    Managed {
        upload: ManagedArtifactUpload,
    },
    External {
        external_uri: String,
        connection_name: String,
    },
}

/// One canonical artifact registration. When content hash, run, and node are
/// all present they identify the producing node. The exact attempt owns
/// registration identity; the first persisted row owns its metadata.
#[derive(Debug, Clone)]
pub struct ArtifactRegistration {
    pub lab_id: Uuid,
    pub run_id: Option<Uuid>,
    pub node_id: Option<String>,
    pub created_by: Option<Uuid>,
    pub content_hash: Option<String>,
    pub size_bytes: Option<i64>,
    pub name: String,
    pub format: Option<String>,
    pub mime_type: Option<String>,
    pub tags: Vec<String>,
    pub metadata: serde_json::Value,
    pub producer_attempt_id: Option<Uuid>,
    pub params_hash: Option<String>,
    pub code_sha: Option<String>,
    pub storage: ArtifactStorageRegistration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArtifactRegistrationOutcome {
    pub artifact_id: Uuid,
    pub inserted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactDeletePlan {
    pub artifact_id: Uuid,
    pub lab_id: Uuid,
    pub managed_content_hash: Option<String>,
    pub execution_outputs_to_tombstone: u32,
    pub managed_bytes_to_delete: i64,
    pub managed_bytes_shared: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactDeleteOutcome {
    pub plan: ArtifactDeletePlan,
    pub execution_outputs_tombstoned: u32,
}

#[derive(Debug, Clone)]
pub struct ManagedBlobGcClaim {
    pub claim_id: Uuid,
    pub lab_id: Uuid,
    pub content_hash: String,
    pub blob_key: String,
    pub size_bytes: i64,
}
async fn live_managed_blob_references_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    content_hash: &str,
) -> Result<i64, StoreError> {
    sqlx::query_scalar!(
        r#"
        SELECT (
            SELECT COUNT(*) AS "value!" FROM artifacts
            WHERE lab_id = $1 AND content_hash = $2 AND source_kind = 'managed'
        ) + (
            SELECT COUNT(*) AS "value!" FROM execution_output_references reference
            JOIN execution_outputs output ON output.id = reference.execution_output_id
            WHERE output.lab_id = $1 AND reference.content_hash = $2 AND output.deleted_at IS NULL
        ) + (
            SELECT COUNT(*) AS "value!"
            FROM runtime_call_input_uploads input
            JOIN artifact_uploads upload ON upload.id = input.upload_id
            WHERE upload.lab_id = $1
              AND upload.expected_content_hash = $2
              AND upload.status = 'finalized'
              AND input.value_ref IS NOT NULL
        ) + (
            SELECT COUNT(*) AS "value!"
            FROM run_input_lineage input
            JOIN artifact_uploads upload ON upload.id = input.upload_id
            WHERE upload.lab_id = $1
              AND upload.expected_content_hash = $2
              AND upload.status = 'finalized'
        ) + (
            SELECT COUNT(*) AS "value!"
            FROM execution_input_lineage input
            JOIN artifact_uploads upload ON upload.id = input.upload_id
            WHERE upload.lab_id = $1
              AND upload.expected_content_hash = $2
              AND upload.status = 'finalized'
        ) AS "reference_count!"
        "#,
        lab_id,
        content_hash,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(Into::into)
}
async fn active_managed_uploads_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    content_hash: &str,
) -> Result<i64, StoreError> {
    sqlx::query_scalar!(
        r#"
        SELECT COUNT(*) AS "upload_count!"
        FROM artifact_uploads
        WHERE lab_id = $1 AND expected_content_hash = $2
          AND status IN ('pending', 'promoting', 'uploaded', 'reused')
        "#,
        lab_id,
        content_hash,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(Into::into)
}

/// Claim one unreferenced Athena-managed object for edge-side deletion. New
/// reference writers observe the durable claim under the same team/content
/// fences and cannot adopt the object while storage deletion is in flight.
pub async fn claim_managed_blob_gc(
    pool: &PgPool,
    lab_id: Uuid,
    content_hash: &str,
) -> Result<Option<ManagedBlobGcClaim>, StoreError> {
    let team_id = sqlx::query_scalar!(
        "SELECT team_id AS \"team_id!\" FROM labs WHERE id = $1",
        lab_id,
    )
    .fetch_optional(pool)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Lab",
        id: lab_id,
    })?;
    let mut tx = pool.begin().await?;
    let _usage = lock_team_storage_usage_tx(&mut tx, team_id).await?;
    acquire_storage_content_lease_tx(
        &mut tx,
        StorageContentKind::ManagedArtifact,
        lab_id,
        content_hash,
    )
    .await?;
    let blob = sqlx::query!(
        r#"
        SELECT size_bytes AS "size_bytes!", ref_count AS "ref_count!", gc_pending_at,
               gc_claim_id, gc_claim_expires_at
        FROM managed_artifact_blobs
        WHERE lab_id = $1 AND content_hash = $2
        FOR UPDATE
        "#,
        lab_id,
        content_hash,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(blob) = blob else {
        tx.commit().await?;
        return Ok(None);
    };
    let size_bytes = blob.size_bytes;
    let _ref_count = blob.ref_count;
    let gc_pending_at = blob.gc_pending_at;
    let existing_claim = blob.gc_claim_id;
    let claim_expiry = blob.gc_claim_expires_at;
    if existing_claim.is_some() && claim_expiry.is_some_and(|expiry| expiry > Utc::now()) {
        tx.commit().await?;
        return Ok(None);
    }
    let live = live_managed_blob_references_tx(&mut tx, lab_id, content_hash).await?;
    let active_uploads = active_managed_uploads_tx(&mut tx, lab_id, content_hash).await?;
    if live > 0 {
        let live = i32::try_from(live).map_err(|_| {
            StoreError::Conflict("Managed artifact reference count overflowed".to_string())
        })?;
        sqlx::query!(
            r#"
            UPDATE managed_artifact_blobs
            SET ref_count = $3::int4, gc_pending_at = NULL,
                gc_claim_id = NULL, gc_claim_expires_at = NULL, updated_at = now()
            WHERE lab_id = $1 AND content_hash = $2
            "#,
            lab_id,
            content_hash,
            live,
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        return Ok(None);
    }
    if active_uploads > 0 {
        tx.commit().await?;
        return Ok(None);
    }
    if gc_pending_at.is_none() {
        tx.commit().await?;
        return Ok(None);
    }
    let claim_id = Uuid::new_v4();
    let claim_expires_at = Utc::now() + Duration::minutes(10);
    let claimed = sqlx::query!(
        r#"
        UPDATE managed_artifact_blobs
        SET gc_claim_id = $3, gc_claim_expires_at = $4, updated_at = now()
        WHERE lab_id = $1 AND content_hash = $2
          AND (gc_claim_id IS NULL OR gc_claim_expires_at IS NULL
               OR gc_claim_expires_at <= now())
        "#,
        lab_id,
        content_hash,
        claim_id,
        claim_expires_at,
    )
    .execute(&mut *tx)
    .await?;
    if claimed.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Managed artifact changed during GC claim".to_string(),
        ));
    }
    tx.commit().await?;
    Ok(Some(ManagedBlobGcClaim {
        claim_id,
        lab_id,
        content_hash: content_hash.to_string(),
        blob_key: athena_data_plane::managed_blob_key(&lab_id.to_string(), content_hash),
        size_bytes,
    }))
}

/// Finalize a remotely deleted object only if the durable GC claim still
/// owns an unreferenced identity.
pub async fn complete_managed_blob_gc(
    pool: &PgPool,
    claim: &ManagedBlobGcClaim,
) -> Result<bool, StoreError> {
    let team_id = sqlx::query_scalar!(
        "SELECT team_id AS \"team_id!\" FROM labs WHERE id = $1",
        claim.lab_id,
    )
    .fetch_optional(pool)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Lab",
        id: claim.lab_id,
    })?;
    let mut tx = pool.begin().await?;
    let usage = lock_team_storage_usage_tx(&mut tx, team_id).await?;
    acquire_storage_content_lease_tx(
        &mut tx,
        StorageContentKind::ManagedArtifact,
        claim.lab_id,
        &claim.content_hash,
    )
    .await?;
    let live = live_managed_blob_references_tx(&mut tx, claim.lab_id, &claim.content_hash).await?;
    let active_uploads =
        active_managed_uploads_tx(&mut tx, claim.lab_id, &claim.content_hash).await?;
    if live > 0 || active_uploads > 0 {
        sqlx::query!(
            r#"
            UPDATE managed_artifact_blobs
            SET ref_count = $3::int4, gc_pending_at = NULL,
                gc_claim_id = NULL, gc_claim_expires_at = NULL, updated_at = now()
            WHERE lab_id = $1 AND content_hash = $2 AND gc_claim_id = $4
            "#,
            claim.lab_id,
            &claim.content_hash,
            i32::try_from(live).unwrap_or(i32::MAX),
            claim.claim_id,
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        return Ok(false);
    }
    let deleted = sqlx::query!(
        r#"
        DELETE FROM managed_artifact_blobs
        WHERE lab_id = $1 AND content_hash = $2 AND size_bytes = $3
          AND gc_claim_id = $4 AND gc_claim_expires_at > now()
        "#,
        claim.lab_id,
        &claim.content_hash,
        claim.size_bytes,
        claim.claim_id,
    )
    .execute(&mut *tx)
    .await?;
    if deleted.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Managed artifact GC claim expired or changed before completion".to_string(),
        ));
    }
    adjust_team_managed_blob_bytes_tx(&mut tx, &usage, -claim.size_bytes).await?;
    tx.commit().await?;
    Ok(true)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ArtifactDeleteRow {
    lab_id: Uuid,
    run_id: Option<Uuid>,
    source_kind: String,
    content_hash: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ArtifactLinkedOutputDeleteRow {
    id: Uuid,
    lab_id: Uuid,
    run_id: Uuid,
    content_hash: Option<String>,
    path: Option<String>,
}
async fn observe_artifact_delete_row(
    pool: &PgPool,
    artifact_id: Uuid,
) -> Result<ArtifactDeleteRow, StoreError> {
    let row = sqlx::query_as!(
        ArtifactDeleteRow,
        r#"
        SELECT lab_id, run_id, source_kind, content_hash
        FROM artifacts
        WHERE id = $1
        "#,
        artifact_id,
    )
    .fetch_optional(pool)
    .await?;
    row.ok_or(StoreError::NotFound {
        entity: "Artifact",
        id: artifact_id,
    })
}
async fn lock_artifact_delete_row_tx(
    tx: &mut Transaction<'_, Postgres>,
    artifact_id: Uuid,
) -> Result<ArtifactDeleteRow, StoreError> {
    let row = sqlx::query_as!(
        ArtifactDeleteRow,
        r#"
        SELECT lab_id, run_id, source_kind, content_hash
        FROM artifacts
        WHERE id = $1
        FOR UPDATE
        "#,
        artifact_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    row.ok_or(StoreError::NotFound {
        entity: "Artifact",
        id: artifact_id,
    })
}
async fn observe_artifact_linked_outputs(
    pool: &PgPool,
    artifact_id: Uuid,
) -> Result<Vec<ArtifactLinkedOutputDeleteRow>, StoreError> {
    sqlx::query_as!(
        ArtifactLinkedOutputDeleteRow,
        r#"
        SELECT output.id AS "id!", output.lab_id AS "lab_id!", output.run_id AS "run_id!",
                   reference.path AS "path?", reference.content_hash AS "content_hash?"
            FROM execution_outputs output
            LEFT JOIN execution_output_references reference ON reference.execution_output_id = output.id
            WHERE output.deleted_at IS NULL AND EXISTS (
                SELECT 1 FROM execution_output_references linked
                WHERE linked.execution_output_id = output.id AND linked.artifact_id = $1
            )
            ORDER BY output.id, reference.path
        "#,
        artifact_id,
    )
    .fetch_all(pool)
    .await
    .map_err(Into::into)
}
async fn lock_artifact_linked_outputs_tx(
    tx: &mut Transaction<'_, Postgres>,
    artifact_id: Uuid,
    update: bool,
) -> Result<Vec<ArtifactLinkedOutputDeleteRow>, StoreError> {
    let rows = if update {
        sqlx::query_as!(
            ArtifactLinkedOutputDeleteRow,
            r#"
            SELECT output.id AS "id!", output.lab_id AS "lab_id!", output.run_id AS "run_id!",
                   reference.path AS "path?", reference.content_hash AS "content_hash?"
            FROM execution_outputs output
            LEFT JOIN execution_output_references reference ON reference.execution_output_id = output.id
            WHERE output.deleted_at IS NULL AND EXISTS (
                SELECT 1 FROM execution_output_references linked
                WHERE linked.execution_output_id = output.id AND linked.artifact_id = $1
            )
            ORDER BY output.id, reference.path
            FOR UPDATE OF output
            "#,
            artifact_id,
        )
        .fetch_all(&mut **tx)
        .await?
    } else {
        sqlx::query_as!(
            ArtifactLinkedOutputDeleteRow,
            r#"
            SELECT output.id AS "id!", output.lab_id AS "lab_id!", output.run_id AS "run_id!",
                   reference.path AS "path?", reference.content_hash AS "content_hash?"
            FROM execution_outputs output
            LEFT JOIN execution_output_references reference ON reference.execution_output_id = output.id
            WHERE output.deleted_at IS NULL AND EXISTS (
                SELECT 1 FROM execution_output_references linked
                WHERE linked.execution_output_id = output.id AND linked.artifact_id = $1
            )
            ORDER BY output.id, reference.path
            FOR KEY SHARE OF output
            "#,
            artifact_id,
        )
        .fetch_all(&mut **tx)
        .await?
    };
    Ok(rows)
}
fn artifact_delete_managed_references(
    artifact: &ArtifactDeleteRow,
    outputs: &[ArtifactLinkedOutputDeleteRow],
) -> Vec<(Uuid, String, i64)> {
    let mut references = Vec::new();
    if artifact.source_kind == "managed" {
        if let Some(content_hash) = artifact.content_hash.as_ref() {
            references.push((artifact.lab_id, content_hash.clone(), 1));
        }
    }
    for output in outputs {
        if let Some(content_hash) = output.content_hash.as_ref() {
            references.push((output.lab_id, content_hash.clone(), 1));
        }
    }
    references
}
async fn acquire_artifact_delete_storage_fences_tx(
    tx: &mut Transaction<'_, Postgres>,
    team_id: Uuid,
    references: &[(Uuid, String, i64)],
) -> Result<(), StoreError> {
    // Removing any artifact/output relationship can release retained managed values.
    let _usage = lock_team_storage_usage_tx(tx, team_id).await?;
    acquire_storage_content_leases_tx(
        tx,
        references
            .iter()
            .filter_map(|(lab_id, content_hash, count)| {
                (*count > 0).then_some((
                    StorageContentKind::ManagedArtifact,
                    *lab_id,
                    content_hash.clone(),
                ))
            }),
    )
    .await
}
async fn build_artifact_delete_plan_tx(
    tx: &mut Transaction<'_, Postgres>,
    artifact_id: Uuid,
    artifact: &ArtifactDeleteRow,
    outputs: &[ArtifactLinkedOutputDeleteRow],
) -> Result<ArtifactDeletePlan, StoreError> {
    let output_ids = outputs
        .iter()
        .map(|row| row.id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    super::runtime_call_pins::ensure_durable_sources_unpinned_tx(tx, &[artifact_id], &output_ids)
        .await?;
    if outputs
        .iter()
        .any(|output| output.lab_id != artifact.lab_id)
    {
        return Err(StoreError::Conflict(
            "Artifact-linked outputs cross the artifact lab boundary".to_string(),
        ));
    }

    let execution_outputs_to_tombstone = u32::try_from(output_ids.len()).unwrap_or(u32::MAX);
    let managed_content_hash = (artifact.source_kind == "managed")
        .then(|| artifact.content_hash.clone())
        .flatten()
        .filter(|content_hash| !content_hash.is_empty());
    let mut managed_bytes_to_delete: i64 = 0;
    let mut managed_bytes_shared = false;
    let content_hashes = artifact_delete_managed_references(artifact, outputs)
        .into_iter()
        .map(|(_, hash, _)| hash)
        .collect::<BTreeSet<_>>();
    for content_hash in &content_hashes {
        // The caller owns the team/content fences. Count the canonical
        // live rows rather than trusting the repairable ref_count cache,
        // excluding every row this delete will remove or tombstone.
        let remaining_live_references = sqlx::query_scalar!(
            r#"
                SELECT (
                    SELECT COUNT(*) AS "value!" FROM artifacts
                    WHERE lab_id = $1 AND content_hash = $2
                      AND source_kind = 'managed' AND id <> $3
                ) + (
                    SELECT COUNT(*) AS "value!" FROM execution_output_references reference
                    JOIN execution_outputs output ON output.id = reference.execution_output_id
                    WHERE output.lab_id = $1 AND reference.content_hash = $2 AND output.deleted_at IS NULL
                      AND NOT (output.id = ANY($4))
                ) AS "reference_count!"
                "#,
            artifact.lab_id,
            content_hash,
            artifact_id,
            &output_ids,
        )
        .fetch_one(&mut **tx)
        .await?;
        managed_bytes_shared |= remaining_live_references > 0;
        if remaining_live_references == 0 {
            let size_bytes = sqlx::query_scalar!(
                r#"
                    SELECT size_bytes AS "size_bytes!"
                    FROM managed_artifact_blobs
                    WHERE lab_id = $1 AND content_hash = $2
                    FOR KEY SHARE
                    "#,
                artifact.lab_id,
                content_hash,
            )
            .fetch_optional(&mut **tx)
            .await?
            .ok_or_else(|| {
                StoreError::Conflict(
                    "Managed artifact content is missing from storage accounting".to_string(),
                )
            })?;
            managed_bytes_to_delete =
                managed_bytes_to_delete
                    .checked_add(size_bytes)
                    .ok_or_else(|| {
                        StoreError::Conflict("Managed deletion byte count overflowed".into())
                    })?;
        }
    }

    Ok(ArtifactDeletePlan {
        artifact_id,
        lab_id: artifact.lab_id,
        managed_content_hash,
        execution_outputs_to_tombstone,
        managed_bytes_to_delete,
        managed_bytes_shared,
    })
}

/// Preview the exact relational and managed-byte consequences of deletion.
/// The Lab, team, and content fences make the projection coherent with
/// concurrent Lab deletion, upload, registration, reference, and GC writers
/// for the duration of the read transaction.
pub async fn preview_artifact_delete(
    pool: &PgPool,
    artifact_id: Uuid,
) -> Result<ArtifactDeletePlan, StoreError> {
    let observed_artifact = observe_artifact_delete_row(pool, artifact_id).await?;
    let observed_outputs = observe_artifact_linked_outputs(pool, artifact_id).await?;
    let observed_lab_id = observed_artifact.lab_id;
    if observed_outputs
        .iter()
        .any(|output| output.lab_id != observed_lab_id)
    {
        return Err(StoreError::Conflict(
            "Artifact-linked outputs cross the artifact lab boundary".to_string(),
        ));
    }
    let mut tx = pool.begin().await?;
    super::lab_access::lock_lab_scope_tx(&mut tx, observed_lab_id).await?;
    let team_id = sqlx::query_scalar!(
        "SELECT team_id AS \"team_id!\" FROM labs WHERE id = $1",
        observed_lab_id,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Lab",
        id: observed_lab_id,
    })?;
    let references = artifact_delete_managed_references(&observed_artifact, &observed_outputs);
    acquire_artifact_delete_storage_fences_tx(&mut tx, team_id, &references).await?;
    let artifact = lock_artifact_delete_row_tx(&mut tx, artifact_id).await?;
    if artifact.lab_id != observed_lab_id {
        return Err(StoreError::Conflict(
            "Artifact ownership changed during deletion preview".to_string(),
        ));
    }
    if artifact != observed_artifact {
        return Err(StoreError::Conflict(
            "Artifact changed during deletion preview".to_string(),
        ));
    }
    let outputs = lock_artifact_linked_outputs_tx(&mut tx, artifact_id, false).await?;
    if outputs != observed_outputs {
        return Err(StoreError::Conflict(
            "Artifact-linked outputs changed during deletion preview".to_string(),
        ));
    }
    let plan = build_artifact_delete_plan_tx(&mut tx, artifact_id, &artifact, &outputs).await?;
    tx.commit().await?;
    Ok(plan)
}

/// Delete artifact metadata and tombstone every linked live output in one
/// storage-fenced transaction. Managed reference release commits with the
/// relational mutation; managed-object GC is a separate claimed lifecycle.
pub async fn delete_artifact(
    pool: &PgPool,
    artifact_id: Uuid,
    deleted_reason: &str,
) -> Result<ArtifactDeleteOutcome, StoreError> {
    delete_artifact_with_authority(pool, None, artifact_id, deleted_reason, None).await
}

pub async fn delete_artifact_as_user(
    pool: &PgPool,
    authorization: &super::authorization::AuthorizationService,
    artifact_id: Uuid,
    deleted_reason: &str,
    user_id: Uuid,
) -> Result<ArtifactDeleteOutcome, StoreError> {
    delete_artifact_with_authority(
        pool,
        Some(authorization),
        artifact_id,
        deleted_reason,
        Some(user_id),
    )
    .await
}

async fn delete_artifact_with_authority(
    pool: &PgPool,
    authorization: Option<&super::authorization::AuthorizationService>,
    artifact_id: Uuid,
    deleted_reason: &str,
    authorized_user_id: Option<Uuid>,
) -> Result<ArtifactDeleteOutcome, StoreError> {
    let observed_artifact = observe_artifact_delete_row(pool, artifact_id).await?;
    let observed_outputs = observe_artifact_linked_outputs(pool, artifact_id).await?;
    let observed_lab_id = observed_artifact.lab_id;
    if observed_outputs
        .iter()
        .any(|output| output.lab_id != observed_lab_id)
    {
        return Err(StoreError::Conflict(
            "Artifact-linked outputs cross the artifact lab boundary".to_string(),
        ));
    }
    let mut tx = pool.begin().await?;
    if let Some(user_id) = authorized_user_id {
        let authorization = authorization.ok_or_else(|| {
            StoreError::Internal(
                "human artifact deletion requires an authorization service".to_string(),
            )
        })?;
        super::lab_access::lock_user_principal_tx(&mut tx, user_id).await?;
        super::lab_access::require_lab_access_tx(
            &mut tx,
            authorization,
            observed_lab_id,
            user_id,
            athena_core_control::LabAction::ManageArtifacts,
        )
        .await?;
    } else {
        super::lab_access::lock_lab_scope_tx(&mut tx, observed_lab_id).await?;
    }
    let mut run_ids = observed_outputs
        .iter()
        .map(|output| output.run_id)
        .collect::<Vec<_>>();
    if let Some(run_id) = observed_artifact.run_id {
        run_ids.push(run_id);
    }
    super::run_locking::lock_run_set_parent_first_tx(&mut tx, &run_ids).await?;
    let team_id = sqlx::query_scalar!(
        "SELECT team_id AS \"team_id!\" FROM labs WHERE id = $1",
        observed_lab_id,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Lab",
        id: observed_lab_id,
    })?;
    let references = artifact_delete_managed_references(&observed_artifact, &observed_outputs);
    acquire_artifact_delete_storage_fences_tx(&mut tx, team_id, &references).await?;
    let artifact = lock_artifact_delete_row_tx(&mut tx, artifact_id).await?;
    if artifact.lab_id != observed_lab_id {
        return Err(StoreError::Conflict(
            "Artifact ownership changed during deletion".to_string(),
        ));
    }
    if artifact != observed_artifact {
        return Err(StoreError::Conflict(
            "Artifact changed during deletion".to_string(),
        ));
    }
    let output_rows = lock_artifact_linked_outputs_tx(&mut tx, artifact_id, true).await?;
    if output_rows != observed_outputs {
        return Err(StoreError::Conflict(
            "Artifact-linked outputs changed during deletion".to_string(),
        ));
    }
    let plan = build_artifact_delete_plan_tx(&mut tx, artifact_id, &artifact, &output_rows).await?;
    release_managed_blob_references_tx(&mut tx, team_id, references).await?;
    let now = Utc::now();
    let tombstoned = sqlx::query!(
        r#"
        UPDATE execution_outputs
        SET deleted_at = $2, deleted_reason = $3
        WHERE deleted_at IS NULL AND EXISTS (SELECT 1 FROM execution_output_references reference WHERE reference.execution_output_id = execution_outputs.id AND reference.artifact_id = $1)
        "#,
        artifact_id,
        now,
        deleted_reason,
    )
    .execute(&mut *tx)
    .await?
    .rows_affected();
    let deleted = sqlx::query!("DELETE FROM artifacts WHERE id = $1", artifact_id)
        .execute(&mut *tx)
        .await?;
    if deleted.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Artifact changed during deletion".to_string(),
        ));
    }
    super::retained_run_values::collect_unreferenced_tx(&mut tx, observed_lab_id, team_id).await?;
    tx.commit().await?;
    Ok(ArtifactDeleteOutcome {
        plan,
        execution_outputs_tombstoned: u32::try_from(tombstoned).unwrap_or(u32::MAX),
    })
}

pub async fn register_artifact(
    pool: &PgPool,
    authorization: Option<&super::authorization::AuthorizationService>,
    registration: &ArtifactRegistration,
) -> Result<ArtifactRegistrationOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let outcome = register_artifact_tx(&mut tx, authorization, registration).await?;
    tx.commit().await?;
    Ok(outcome)
}

pub async fn register_artifact_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: Option<&super::authorization::AuthorizationService>,
    registration: &ArtifactRegistration,
) -> Result<ArtifactRegistrationOutcome, StoreError> {
    if let Some(user_id) = registration.created_by {
        let authorization = authorization.ok_or_else(|| {
            StoreError::Internal(
                "human artifact registration requires an authorization service".to_string(),
            )
        })?;
        super::lab_access::lock_user_principal_tx(tx, user_id).await?;
        super::lab_access::require_lab_access_tx(
            tx,
            authorization,
            registration.lab_id,
            user_id,
            athena_core_control::LabAction::ManageArtifacts,
        )
        .await?;
    }
    if let Some(content_hash) = registration.content_hash.as_deref() {
        if !athena_core_control::content_hash::is_content_hash(content_hash) {
            return Err(StoreError::Validation(
                "Artifact content_hash must be a lowercase sha256 hex digest".to_string(),
            ));
        }
    }
    if registration
        .size_bytes
        .is_some_and(|size_bytes| size_bytes < 0)
    {
        return Err(StoreError::Validation(
            "Artifact size_bytes must be non-negative".to_string(),
        ));
    }

    let lab_id = sqlx::query_scalar!(
        "SELECT id AS \"id!\" FROM labs WHERE id = $1 FOR KEY SHARE",
        registration.lab_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    lab_id.ok_or(StoreError::NotFound {
        entity: "Lab",
        id: registration.lab_id,
    })?;

    if let Some(run_id) = registration.run_id {
        let run_lab_id = sqlx::query_scalar!(
            r#"
            SELECT r.lab_id AS "lab_id!"
            FROM runs r
            WHERE r.id = $1
            FOR KEY SHARE OF r
            "#,
            run_id,
        )
        .fetch_optional(&mut **tx)
        .await?;
        let run_lab_id = run_lab_id.ok_or(StoreError::NotFound {
            entity: "Run",
            id: run_id,
        })?;
        if run_lab_id != registration.lab_id {
            return Err(StoreError::Forbidden(
                "Run is outside the artifact lab".to_string(),
            ));
        }
    }

    if let Some(attempt_id) = registration.producer_attempt_id {
        let attempt = sqlx::query!(
            "SELECT run_id, node_id FROM execution_attempts WHERE id = $1 FOR KEY SHARE",
            attempt_id,
        )
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "ExecutionAttempt",
            id: attempt_id,
        })?;
        if registration.run_id != Some(attempt.run_id)
            || registration.node_id.as_deref() != Some(attempt.node_id.as_str())
        {
            return Err(StoreError::Validation(
                "Artifact producer must match its execution attempt".into(),
            ));
        }
    }
    let (source_kind, external_uri, provider_connection_id, managed_upload) =
        match &registration.storage {
            ArtifactStorageRegistration::Managed { upload } => {
                if registration
                    .content_hash
                    .as_deref()
                    .is_none_or(|hash| hash.is_empty())
                {
                    return Err(StoreError::Validation(
                        "Managed artifact registration requires content_hash".to_string(),
                    ));
                }
                if registration.size_bytes.is_none() {
                    return Err(StoreError::Validation(
                        "Managed artifact tracking requires size_bytes".to_string(),
                    ));
                }
                ("managed", None, None, Some(*upload))
            }
            ArtifactStorageRegistration::External {
                external_uri,
                connection_name,
            } => {
                if external_uri.trim().is_empty() {
                    return Err(StoreError::Validation(
                        "External artifact registration requires external_uri".to_string(),
                    ));
                }
                if connection_name.trim().is_empty() {
                    return Err(StoreError::Validation(
                        "External artifact registration requires connection_name".to_string(),
                    ));
                }
                let (source, provider_connection_id) = resolve_external_provider_tx(
                    tx,
                    registration.lab_id,
                    connection_name,
                    external_uri,
                )
                .await?;
                (
                    source.source_kind(),
                    Some(external_uri.as_str()),
                    Some(provider_connection_id),
                    None,
                )
            }
        };

    // Managed registrations acquire the team usage fence before their content
    // lease inside the upload-consumption boundary. Reference-only artifacts
    // do not mutate physical storage accounting.
    let managed_guard = if let Some(upload) = managed_upload {
        let content_hash = registration
            .content_hash
            .as_deref()
            .expect("managed registration validated content_hash");
        let size_bytes = registration
            .size_bytes
            .expect("managed registration validated size_bytes");
        Some(
            lock_managed_upload_for_consumption_tx(
                tx,
                upload,
                registration.lab_id,
                content_hash,
                size_bytes,
            )
            .await?,
        )
    } else {
        None
    };

    if let Some(guard) = managed_guard.as_ref().filter(|guard| guard.is_finalized()) {
        let artifact_id = guard.artifact_id().ok_or_else(|| {
            StoreError::Conflict(
                "Finalized managed artifact upload is not linked to an artifact".to_string(),
            )
        })?;
        let matches_registration = sqlx::query_scalar!(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM artifacts
                WHERE id = $1 AND lab_id = $2
                  AND content_hash IS NOT DISTINCT FROM $3
                  AND run_id IS NOT DISTINCT FROM $4
                  AND node_id IS NOT DISTINCT FROM $5
                  AND producer_attempt_id IS NOT DISTINCT FROM $6
            ) AS "exists!"
            "#,
            artifact_id,
            registration.lab_id,
            registration.content_hash.as_deref(),
            registration.run_id,
            registration.node_id.as_deref(),
            registration.producer_attempt_id,
        )
        .fetch_one(&mut **tx)
        .await?;
        if !matches_registration {
            return Err(StoreError::Conflict(
                "Managed artifact upload was already consumed by another artifact".to_string(),
            ));
        }
        return Ok(ArtifactRegistrationOutcome {
            artifact_id,
            inserted: false,
        });
    }

    // Repeated registration is idempotent within the producing attempt.
    if let Some(existing_id) = find_registered_artifact_id_tx(
        tx,
        registration.content_hash.as_deref(),
        registration.producer_attempt_id,
        external_uri,
        provider_connection_id,
    )
    .await?
    {
        if let Some(guard) = managed_guard.as_ref() {
            finalize_managed_upload_without_reference_tx(tx, guard).await?;
            link_upload_to_artifact_tx(tx, guard.upload_id(), existing_id).await?;
        }
        return Ok(ArtifactRegistrationOutcome {
            artifact_id: existing_id,
            inserted: false,
        });
    }

    let artifact_id = Uuid::new_v4();
    let inserted_id = sqlx::query_scalar!(
        r#"
        INSERT INTO artifacts
            (id, content_hash, lab_id, run_id, node_id, created_by, name,
             format, mime_type, size_bytes, tags, metadata,
             source_kind, external_uri, provider_connection_id,
             params_hash, code_sha, producer_attempt_id, created_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12,
                $13, $14, $15, $16, $17, $18, now())
        ON CONFLICT DO NOTHING
        RETURNING id AS "id!"
        "#,
        artifact_id,
        registration.content_hash.as_deref(),
        registration.lab_id,
        registration.run_id,
        registration.node_id.as_deref(),
        registration.created_by,
        &registration.name,
        registration.format.as_deref(),
        registration.mime_type.as_deref(),
        registration.size_bytes,
        &registration.tags,
        &registration.metadata,
        source_kind,
        external_uri,
        provider_connection_id,
        registration.params_hash.as_deref(),
        registration.code_sha.as_deref(),
        registration.producer_attempt_id,
    )
    .fetch_optional(&mut **tx)
    .await?;

    if inserted_id.is_none() {
        if let Some(existing_id) = find_registered_artifact_id_tx(
            tx,
            registration.content_hash.as_deref(),
            registration.producer_attempt_id,
            external_uri,
            provider_connection_id,
        )
        .await?
        {
            if let Some(guard) = managed_guard.as_ref() {
                finalize_managed_upload_without_reference_tx(tx, guard).await?;
                link_upload_to_artifact_tx(tx, guard.upload_id(), existing_id).await?;
            }
            return Ok(ArtifactRegistrationOutcome {
                artifact_id: existing_id,
                inserted: false,
            });
        }
        return Err(StoreError::Conflict(
            "Artifact identity conflict did not resolve to its canonical row".to_string(),
        ));
    }

    if let Some(guard) = managed_guard.as_ref() {
        consume_managed_upload_reference_tx(tx, guard).await?;
        link_upload_to_artifact_tx(tx, guard.upload_id(), artifact_id).await?;
    }

    if let Some(run_id) = registration.run_id {
        let payload = serde_json::json!({
            "artifact_id": artifact_id.to_string(),
            "tags": registration.tags,
        });
        super::insert_event_tx(
            tx,
            run_id,
            "artifact_written",
            Some(&format!("artifact/{}", registration.name)),
            registration.node_id.as_deref(),
            payload,
        )
        .await?;
    }
    Ok(ArtifactRegistrationOutcome {
        artifact_id,
        inserted: true,
    })
}
