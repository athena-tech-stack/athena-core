//! Admission, retained source references, accounting, and deletion of inspector bundles.

use athena_core_control::inspector_bundle::{
    self, InspectorBundleManifest, PrepareInspectorBundle,
};
use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use super::{storage_usage::*, StoreError};

#[derive(Debug, Clone)]
pub struct BundleUpload {
    pub lab_id: Uuid,
    pub revision: String,
    pub upload_id: Uuid,
    pub storage_key: String,
    pub size_bytes: i64,
    pub ready: bool,
    pub lease_id: Option<Uuid>,
}

pub async fn lock_source_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    endpoint_id: Uuid,
    binding_id: Uuid,
) -> Result<(), StoreError> {
    // Lab deletion locks the Lab before cascading through endpoint bindings.
    sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1 FOR SHARE", lab_id)
        .fetch_one(&mut **tx)
        .await?;
    let valid = sqlx::query_scalar!(
        "SELECT binding.id FROM context_materialization_bindings binding \
         JOIN authoring_contexts context ON context.id = binding.authoring_context_id \
         JOIN workspaces workspace ON workspace.id = context.workspace_id \
         WHERE binding.id = $1 AND binding.compute_endpoint_id = $2 AND workspace.lab_id = $3 \
         AND binding.binding_state = 'active' AND binding.released_at IS NULL \
         AND context.retired_at IS NULL FOR SHARE OF context, binding",
        binding_id,
        endpoint_id,
        lab_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    if valid.is_none() {
        return Err(StoreError::Forbidden(
            "inspector upload source is unavailable".into(),
        ));
    }
    Ok(())
}

async fn storage_lock_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    revision: &str,
) -> Result<TeamStorageUsageLock, StoreError> {
    let team_id = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1 FOR SHARE", lab_id)
        .fetch_one(&mut **tx)
        .await?;
    let usage = lock_team_storage_usage_tx(tx, team_id).await?;
    acquire_storage_content_lease_tx(tx, StorageContentKind::InspectorBundle, lab_id, revision)
        .await?;
    Ok(usage)
}

pub async fn prepare_upload(
    pool: &PgPool,
    lab_id: Uuid,
    endpoint_id: Uuid,
    request: &PrepareInspectorBundle,
    policy: StorageAdmissionPolicy,
    upload_expires_at: DateTime<Utc>,
) -> Result<BundleUpload, StoreError> {
    if !inspector_bundle::valid_revision(&request.revision)
        || request.size_bytes == 0
        || request.size_bytes > inspector_bundle::MAX_ENCODED_BYTES as u64
    {
        return Err(StoreError::Validation(
            "invalid inspector bundle identity or size".into(),
        ));
    }
    let size = request.size_bytes as i64;
    let mut tx = pool.begin().await?;
    lock_source_tx(&mut tx, lab_id, endpoint_id, request.binding_id).await?;
    let usage = storage_lock_tx(&mut tx, lab_id, &request.revision).await?;
    let existing = sqlx::query!(
        "SELECT upload_id, storage_key, size_bytes, status, endpoint_id, binding_id, \
         upload_expires_at, lease_expires_at FROM inspector_bundles WHERE lab_id = $1 AND revision = $2 FOR UPDATE",
        lab_id,
        request.revision,
    )
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(row) = existing {
        if row.size_bytes != size {
            return Err(StoreError::Conflict(
                "inspector bundle has conflicting immutable size".into(),
            ));
        }
        let ready = row.status == "ready";
        if !ready
            && !((row.status == "pending"
                || (row.status == "validating"
                    && row
                        .lease_expires_at
                        .is_some_and(|expiry| expiry <= Utc::now())))
                && row.upload_expires_at > Utc::now()
                && row.endpoint_id == Some(endpoint_id)
                && row.binding_id == Some(request.binding_id))
        {
            return Err(StoreError::Conflict(
                "inspector bundle upload or cleanup is already in progress".into(),
            ));
        }
        // A deduplicated upload must survive until its catalog observation installs a reference.
        // A shorter new capability must not shorten the cleanup fence for an older URL.
        let upload_expires_at = upload_expires_at.max(row.upload_expires_at);
        sqlx::query!("UPDATE inspector_bundles SET retained_until = GREATEST(retained_until, now() + interval '15 minutes'), upload_expires_at = CASE WHEN status <> 'ready' THEN $3 ELSE upload_expires_at END, lease_id = CASE WHEN status <> 'ready' THEN NULL ELSE lease_id END, lease_expires_at = CASE WHEN status <> 'ready' THEN NULL ELSE lease_expires_at END, status = CASE WHEN status <> 'ready' THEN 'pending' ELSE status END WHERE lab_id = $1 AND revision = $2", lab_id, request.revision, upload_expires_at).execute(&mut *tx).await?;
        tx.commit().await?;
        return Ok(BundleUpload {
            lab_id,
            revision: request.revision.clone(),
            upload_id: row.upload_id,
            storage_key: row.storage_key,
            size_bytes: size,
            ready,
            lease_id: None,
        });
    }
    enforce_team_storage_capacity_tx(&mut tx, &usage, policy, size).await?;
    let upload_id = Uuid::new_v4();
    let storage_key = format!("labs/{lab_id}/inspector-bundles/{upload_id}.bundle");
    sqlx::query!(
        "INSERT INTO inspector_bundles (lab_id, revision, storage_key, size_bytes, status, upload_id, endpoint_id, binding_id, upload_expires_at) \
         VALUES ($1, $2, $3, $4, 'pending', $5, $6, $7, $8)",
        lab_id, request.revision, storage_key, size, upload_id, endpoint_id, request.binding_id, upload_expires_at,
    ).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(BundleUpload {
        lab_id,
        revision: request.revision.clone(),
        upload_id,
        storage_key,
        size_bytes: size,
        ready: false,
        lease_id: None,
    })
}

pub async fn claim_upload(
    pool: &PgPool,
    lab_id: Uuid,
    endpoint_id: Uuid,
    request: &inspector_bundle::CommitInspectorBundle,
) -> Result<BundleUpload, StoreError> {
    let mut tx = pool.begin().await?;
    lock_source_tx(&mut tx, lab_id, endpoint_id, request.binding_id).await?;
    let revision = sqlx::query_scalar!(
        "SELECT revision FROM inspector_bundles WHERE lab_id = $1 AND upload_id = $2",
        lab_id,
        request.upload_id
    )
    .fetch_one(&mut *tx)
    .await?;
    storage_lock_tx(&mut tx, lab_id, &revision).await?;
    let row = sqlx::query!(
        "SELECT storage_key, size_bytes, status, endpoint_id, binding_id, upload_expires_at, lease_expires_at \
         FROM inspector_bundles WHERE lab_id = $1 AND revision = $2 AND upload_id = $3 FOR UPDATE",
        lab_id, revision, request.upload_id,
    ).fetch_one(&mut *tx).await?;
    if row.endpoint_id != Some(endpoint_id) || row.binding_id != Some(request.binding_id) {
        return Err(StoreError::Forbidden(
            "inspector upload belongs to another source".into(),
        ));
    }
    if row.status == "ready" {
        return Ok(BundleUpload {
            lab_id,
            revision,
            upload_id: request.upload_id,
            storage_key: row.storage_key,
            size_bytes: row.size_bytes,
            ready: true,
            lease_id: None,
        });
    }
    if row.status == "deleting"
        || row.upload_expires_at <= Utc::now()
        || row
            .lease_expires_at
            .is_some_and(|expires| expires > Utc::now())
    {
        return Err(StoreError::Conflict(
            "inspector upload is expired or already claimed".into(),
        ));
    }
    let lease_id = Uuid::new_v4();
    sqlx::query!("UPDATE inspector_bundles SET status = 'validating', lease_id = $3, lease_expires_at = now() + interval '5 minutes' WHERE lab_id = $1 AND revision = $2", lab_id, revision, lease_id).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(BundleUpload {
        lab_id,
        revision,
        upload_id: request.upload_id,
        storage_key: row.storage_key,
        size_bytes: row.size_bytes,
        ready: false,
        lease_id: Some(lease_id),
    })
}

pub async fn finish_upload(
    pool: &PgPool,
    upload: &BundleUpload,
    manifest: &InspectorBundleManifest,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let usage = storage_lock_tx(&mut tx, upload.lab_id, &upload.revision).await?;
    let manifest =
        serde_json::to_value(manifest).map_err(|error| StoreError::Internal(error.to_string()))?;
    let changed = sqlx::query!(
        "UPDATE inspector_bundles SET status = 'ready', manifest = $4, accounted = true, lease_id = NULL, lease_expires_at = NULL, retained_until = now() + interval '15 minutes' \
         WHERE lab_id = $1 AND revision = $2 AND lease_id = $3 AND lease_expires_at > now() AND status = 'validating' AND NOT accounted",
        upload.lab_id, upload.revision, upload.lease_id, manifest,
    ).execute(&mut *tx).await?;
    if changed.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "inspector upload claim expired".into(),
        ));
    }
    adjust_team_managed_blob_bytes_tx(&mut tx, &usage, upload.size_bytes).await?;
    tx.commit().await?;
    Ok(())
}

pub async fn release_upload(pool: &PgPool, upload: &BundleUpload) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE inspector_bundles SET status = 'pending', lease_id = NULL, lease_expires_at = NULL \
         WHERE lab_id = $1 AND revision = $2 AND upload_id = $3 AND lease_id = $4 AND status = 'validating'",
        upload.lab_id, upload.revision, upload.upload_id, upload.lease_id,
    ).execute(pool).await?;
    Ok(())
}

/// Rejected bytes cannot be overwritten. Retire this attempt so another upload
/// can use a fresh key, keeping deletion fenced past the issued URL's lifetime.
pub async fn reject_upload(pool: &PgPool, upload: &BundleUpload) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let usage = storage_lock_tx(&mut tx, upload.lab_id, &upload.revision).await?;
    let row = sqlx::query!(
        "DELETE FROM inspector_bundles WHERE lab_id = $1 AND revision = $2 AND upload_id = $3 \
         AND lease_id = $4 AND lease_expires_at > now() AND status = 'validating' AND NOT accounted \
         RETURNING storage_key, upload_expires_at",
        upload.lab_id, upload.revision, upload.upload_id, upload.lease_id,
    ).fetch_optional(&mut *tx).await?;
    if let Some(row) = row {
        sqlx::query!(
            "INSERT INTO managed_storage_deletions \
             (id, team_id, lab_id, store_role, object_key, accounted_bytes, not_before) \
             VALUES ($1, $2, $3, 'inspector_bundle', $4, 0, $5)",
            Uuid::new_v4(),
            usage.team_id(),
            upload.lab_id,
            row.storage_key,
            row.upload_expires_at,
        )
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

pub async fn replace_references_tx(
    tx: &mut Transaction<'_, Postgres>,
    binding_id: Uuid,
    lab_id: Uuid,
    catalog: &athena_core_control::discovery_model::InspectorCatalog,
) -> Result<(), StoreError> {
    let mut revisions = catalog
        .inspectors
        .iter()
        .filter_map(|inspector| inspector.bundle_revision.as_deref())
        .collect::<Vec<_>>();
    revisions.sort_unstable();
    revisions.dedup();
    for revision in revisions {
        let ready = sqlx::query_scalar!("SELECT revision FROM inspector_bundles WHERE lab_id = $1 AND revision = $2 AND status = 'ready' FOR SHARE", lab_id, revision).fetch_optional(&mut **tx).await?;
        if ready.is_none() {
            return Err(StoreError::Conflict(
                "inspector catalog references an unregistered bundle".into(),
            ));
        }
    }
    // Retired links remain authorized for an asset-grant lifetime while an iframe finishes loading.
    sqlx::query!("UPDATE inspector_bundle_references SET is_current = false, retained_until = now() + interval '15 minutes' WHERE binding_id = $1 AND is_current", binding_id).execute(&mut **tx).await?;
    for inspector in &catalog.inspectors {
        if let Some(revision) = &inspector.bundle_revision {
            sqlx::query!("INSERT INTO inspector_bundle_references (binding_id, package_name, lab_id, revision) VALUES ($1, $2, $3, $4) ON CONFLICT (binding_id, package_name, revision) DO UPDATE SET is_current = true, retained_until = now() + interval '15 minutes'", binding_id, inspector.name, lab_id, revision).execute(&mut **tx).await?;
        }
    }
    Ok(())
}

pub async fn asset_descriptor(
    pool: &PgPool,
    lab_id: Uuid,
    binding_id: Uuid,
    package_name: &str,
    revision: &str,
    path: &str,
) -> Result<Option<(String, inspector_bundle::InspectorBundleAsset)>, StoreError> {
    let row = sqlx::query!(
        "SELECT bundle.storage_key, bundle.manifest->'assets'->$5 AS \"asset!\" FROM inspector_bundles bundle \
         JOIN inspector_bundle_references reference ON reference.lab_id = bundle.lab_id AND reference.revision = bundle.revision \
         WHERE bundle.lab_id = $1 AND bundle.revision = $2 AND bundle.status = 'ready' AND bundle.manifest->'assets' ? $5 \
         AND reference.binding_id = $3 AND reference.package_name = $4 AND (reference.is_current OR reference.retained_until > now())",
        lab_id, revision, binding_id, package_name, path,
    ).fetch_optional(pool).await?;
    row.map(|row| {
        serde_json::from_value(row.asset)
            .map(|manifest| (row.storage_key, manifest))
            .map_err(|error| StoreError::Internal(error.to_string()))
    })
    .transpose()
}

#[derive(Debug)]
pub struct BundleDeletion {
    pub lab_id: Uuid,
    pub revision: String,
    pub storage_key: String,
    pub lease_id: Uuid,
}

pub async fn claim_cleanup(
    pool: &PgPool,
    lab_id: Uuid,
    revision: &str,
) -> Result<Option<BundleDeletion>, StoreError> {
    let mut tx = pool.begin().await?;
    storage_lock_tx(&mut tx, lab_id, revision).await?;
    let row = sqlx::query!("SELECT storage_key, status, retained_until, upload_expires_at, lease_expires_at FROM inspector_bundles WHERE lab_id = $1 AND revision = $2 FOR UPDATE", lab_id, revision).fetch_optional(&mut *tx).await?;
    let Some(row) = row else { return Ok(None) };
    if row
        .lease_expires_at
        .is_some_and(|expires| expires > Utc::now())
        || row.upload_expires_at > Utc::now()
    {
        return Ok(None);
    }
    let referenced = sqlx::query_scalar!("SELECT EXISTS(SELECT 1 FROM inspector_bundle_references WHERE lab_id = $1 AND revision = $2 AND (is_current OR retained_until > now())) AS \"exists!\"", lab_id, revision).fetch_one(&mut *tx).await?;
    if referenced || row.retained_until > Utc::now() {
        return Ok(None);
    }
    sqlx::query!("DELETE FROM inspector_bundle_references WHERE lab_id = $1 AND revision = $2 AND NOT is_current AND retained_until <= now()", lab_id, revision).execute(&mut *tx).await?;
    let lease_id = Uuid::new_v4();
    sqlx::query!("UPDATE inspector_bundles SET status = 'deleting', lease_id = $3, lease_expires_at = now() + interval '1 minute' WHERE lab_id = $1 AND revision = $2", lab_id, revision, lease_id).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(Some(BundleDeletion {
        lab_id,
        revision: revision.to_owned(),
        storage_key: row.storage_key,
        lease_id,
    }))
}

pub async fn finish_cleanup(pool: &PgPool, claim: &BundleDeletion) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let usage = storage_lock_tx(&mut tx, claim.lab_id, &claim.revision).await?;
    let row = sqlx::query!("DELETE FROM inspector_bundles WHERE lab_id = $1 AND revision = $2 AND lease_id = $3 AND lease_expires_at > now() AND status = 'deleting' RETURNING size_bytes, accounted", claim.lab_id, claim.revision, claim.lease_id).fetch_optional(&mut *tx).await?;
    if let Some(row) = row {
        if row.accounted {
            adjust_team_managed_blob_bytes_tx(&mut tx, &usage, -row.size_bytes).await?;
        }
    }
    tx.commit().await?;
    Ok(())
}

pub async fn cleanup_candidates(
    pool: &PgPool,
    before: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<(Uuid, String)>, StoreError> {
    sqlx::query!(
        "UPDATE inspector_bundle_references reference SET is_current = false, retained_until = now() + interval '15 minutes' \
         FROM context_materialization_bindings binding JOIN authoring_contexts context ON context.id = binding.authoring_context_id \
         WHERE reference.binding_id = binding.id AND reference.is_current \
         AND (binding.released_at IS NOT NULL OR binding.binding_state <> 'active' OR context.retired_at IS NOT NULL)"
    ).execute(pool).await?;
    let rows = sqlx::query!("SELECT lab_id, revision FROM inspector_bundles bundle WHERE upload_expires_at < $1 AND retained_until < $1 AND (lease_expires_at IS NULL OR lease_expires_at < $1) AND NOT EXISTS (SELECT 1 FROM inspector_bundle_references reference WHERE reference.lab_id = bundle.lab_id AND reference.revision = bundle.revision AND (reference.is_current OR reference.retained_until > $1)) ORDER BY retained_until, lab_id, revision LIMIT $2", before, limit).fetch_all(pool).await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.lab_id, row.revision))
        .collect())
}
