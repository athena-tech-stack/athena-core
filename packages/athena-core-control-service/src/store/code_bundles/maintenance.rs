use super::*;
use crate::store::UploadStatus;

pub async fn code_bundle_upload_cleanup_candidate_ids(
    pool: &PgPool,
    pending_cutoff: DateTime<Utc>,
    after: Option<Uuid>,
    limit: i64,
) -> Result<Vec<Uuid>, StoreError> {
    sqlx::query_scalar!(
        r#"
        SELECT id AS "id!"
        FROM code_bundle_uploads
        WHERE ($2::uuid IS NULL OR id > $2) AND ((status = 'pending' AND created_at < $1)
           OR (status = 'promoting' AND (
               promotion_claim_expires_at <= now() OR
               (promotion_claim_expires_at IS NULL AND created_at < $1)))
           OR (status = 'abandoning' AND (
               promotion_claim_expires_at <= now() OR
               promotion_claim_expires_at IS NULL))
           OR (status = 'finalized' AND staging_key IS NOT NULL AND (
               promotion_claim_expires_at <= now() OR
               promotion_claim_expires_at IS NULL))
        )
        ORDER BY id LIMIT $3
        "#,
        pending_cutoff,
        after,
        limit,
    )
    .fetch_all(pool)
    .await
    .map_err(Into::into)
}

/// Claim cleanup of one expired or finalized upload. `abandoning` remains
/// part of the active reservation projection and fences new writers while
/// staging/final object deletion runs outside PostgreSQL. A finalized upload
/// keeps its durable bundle and status; its non-null staging key is cleanup
/// evidence until the claimed delete is confirmed.
pub async fn claim_code_bundle_upload_cleanup(
    pool: &PgPool,
    upload_id: Uuid,
    pending_cutoff: DateTime<Utc>,
    claim_expires_at: DateTime<Utc>,
) -> Result<Option<CodeBundleUploadCleanupClaim>, StoreError> {
    if claim_expires_at <= Utc::now() {
        return Err(StoreError::Validation(
            "Code bundle cleanup claim must expire in the future".to_string(),
        ));
    }
    let Some(observed) = code_bundle_upload(pool, upload_id).await? else {
        return Ok(None);
    };

    let mut tx = crate::store::begin_bounded_tx(pool).await?;
    let team_id = lab_team_id_tx(&mut tx, observed.lab_id).await?;
    let _usage = lock_team_storage_usage_tx(&mut tx, team_id).await?;
    acquire_storage_content_lease_tx(
        &mut tx,
        StorageContentKind::CodeBundle,
        observed.lab_id,
        &observed.expected_content_hash,
    )
    .await?;
    let mut upload =
        code_bundle_upload_tx(&mut tx, upload_id)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "CodeBundleUpload",
                id: upload_id,
            })?;
    if upload.lab_id != observed.lab_id
        || upload.expected_content_hash != observed.expected_content_hash
        || upload.storage_key != observed.storage_key
    {
        return Err(StoreError::Conflict(
            "Code bundle upload identity changed during cleanup claim".to_string(),
        ));
    }

    let now = Utc::now();
    let parsed_status = upload.status.parse::<UploadStatus>().ok();
    let kind = match parsed_status {
        Some(UploadStatus::Pending) if upload.created_at < pending_cutoff => {
            Some(CodeBundleUploadCleanupKind::Abandon)
        }
        Some(UploadStatus::Promoting)
            if upload
                .promotion_claim_expires_at
                .map_or(upload.created_at < pending_cutoff, |expires_at| {
                    expires_at <= now
                }) =>
        {
            Some(CodeBundleUploadCleanupKind::Abandon)
        }
        Some(UploadStatus::Abandoning)
            if upload
                .promotion_claim_expires_at
                .is_none_or(|expires_at| expires_at <= now) =>
        {
            Some(CodeBundleUploadCleanupKind::Abandon)
        }
        Some(UploadStatus::Finalized)
            if upload.staging_key.is_some()
                && upload
                    .promotion_claim_expires_at
                    .is_none_or(|expires_at| expires_at <= now) =>
        {
            Some(CodeBundleUploadCleanupKind::FinalizedStaging)
        }
        _ => None,
    };
    let Some(kind) = kind else {
        tx.commit().await?;
        return Ok(None);
    };

    let other_active: Vec<Uuid> = sqlx::query_scalar!(
        r#"
        SELECT id AS "id!"
        FROM code_bundle_uploads
        WHERE lab_id = $1 AND expected_content_hash = $2 AND id <> $3
          AND status IN ('pending', 'promoting', 'abandoning')
        ORDER BY id
        FOR UPDATE
        "#,
        upload.lab_id,
        &upload.expected_content_hash,
        upload.id,
    )
    .fetch_all(&mut *tx)
    .await?;
    let durable_exists = sqlx::query_scalar!(
        r#"
        SELECT EXISTS(
            SELECT 1 FROM code_bundles
            WHERE lab_id = $1 AND content_hash = $2
        ) AS "exists!"
        "#,
        upload.lab_id,
        &upload.expected_content_hash,
    )
    .fetch_one(&mut *tx)
    .await?;
    let delete_final_object = kind == CodeBundleUploadCleanupKind::Abandon
        && matches!(
            parsed_status,
            Some(UploadStatus::Promoting | UploadStatus::Abandoning)
        )
        && other_active.is_empty()
        && !durable_exists;

    let claim_id = Uuid::new_v4();
    let transitioned = match kind {
        CodeBundleUploadCleanupKind::Abandon => {
            sqlx::query!(
                r#"
                UPDATE code_bundle_uploads
                SET status = 'abandoning', promotion_claim_id = $2,
                    promotion_claim_expires_at = $3
                WHERE id = $1 AND status = $4
                "#,
                upload.id,
                claim_id,
                claim_expires_at,
                &upload.status,
            )
            .execute(&mut *tx)
            .await?
        }
        CodeBundleUploadCleanupKind::FinalizedStaging => {
            sqlx::query!(
                r#"
                UPDATE code_bundle_uploads
                SET promotion_claim_id = $2, promotion_claim_expires_at = $3
                WHERE id = $1 AND status = 'finalized' AND staging_key IS NOT NULL
                  AND (promotion_claim_id IS NULL OR promotion_claim_expires_at <= now())
                "#,
                upload.id,
                claim_id,
                claim_expires_at,
            )
            .execute(&mut *tx)
            .await?
        }
    };
    if transitioned.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Code bundle upload changed during cleanup claim".to_string(),
        ));
    }
    if kind == CodeBundleUploadCleanupKind::Abandon {
        upload.status = UploadStatus::Abandoning.as_str().to_string();
    }
    upload.promotion_claim_id = Some(claim_id);
    upload.promotion_claim_expires_at = Some(claim_expires_at);
    tx.commit().await?;
    Ok(Some(CodeBundleUploadCleanupClaim {
        upload,
        claim_id,
        delete_final_object,
        kind,
    }))
}

pub async fn finalize_code_bundle_upload_cleanup(
    pool: &PgPool,
    claim: &CodeBundleUploadCleanupClaim,
) -> Result<bool, StoreError> {
    let mut tx = crate::store::begin_bounded_tx(pool).await?;
    let team_id = lab_team_id_tx(&mut tx, claim.upload.lab_id).await?;
    let _usage = lock_team_storage_usage_tx(&mut tx, team_id).await?;
    acquire_storage_content_lease_tx(
        &mut tx,
        StorageContentKind::CodeBundle,
        claim.upload.lab_id,
        &claim.upload.expected_content_hash,
    )
    .await?;
    let upload = code_bundle_upload_tx(&mut tx, claim.upload.id)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "CodeBundleUpload",
            id: claim.upload.id,
        })?;
    if upload.lab_id != claim.upload.lab_id
        || upload.expected_content_hash != claim.upload.expected_content_hash
        || upload.storage_key != claim.upload.storage_key
    {
        return Err(StoreError::Conflict(
            "Code bundle upload does not match its cleanup claim".to_string(),
        ));
    }
    if claim.kind == CodeBundleUploadCleanupKind::Abandon
        && upload.status.parse::<UploadStatus>().ok() == Some(UploadStatus::Abandoned)
    {
        tx.commit().await?;
        return Ok(false);
    }
    let transitioned = match claim.kind {
        CodeBundleUploadCleanupKind::Abandon => {
            sqlx::query!(
                r#"
                UPDATE code_bundle_uploads
                SET status = 'abandoned', abandoned_at = now(), staging_key = NULL,
                    promotion_claim_id = NULL, promotion_claim_expires_at = NULL
                WHERE id = $1 AND status = 'abandoning'
                  AND promotion_claim_id = $2 AND promotion_claim_expires_at > now()
                "#,
                upload.id,
                claim.claim_id,
            )
            .execute(&mut *tx)
            .await?
        }
        CodeBundleUploadCleanupKind::FinalizedStaging => {
            sqlx::query!(
                r#"
                UPDATE code_bundle_uploads
                SET staging_key = NULL, promotion_claim_id = NULL,
                    promotion_claim_expires_at = NULL
                WHERE id = $1 AND status = 'finalized' AND staging_key IS NOT NULL
                  AND promotion_claim_id = $2 AND promotion_claim_expires_at > now()
                "#,
                upload.id,
                claim.claim_id,
            )
            .execute(&mut *tx)
            .await?
        }
    };
    if transitioned.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Code bundle cleanup claim is no longer current".to_string(),
        ));
    }
    tx.commit().await?;
    Ok(true)
}

pub async fn code_bundle_gc_candidates(
    pool: &PgPool,
    cutoff: DateTime<Utc>,
    after: Option<&CodeBundleGcCandidate>,
    limit: i64,
) -> Result<Vec<CodeBundleGcCandidate>, StoreError> {
    sqlx::query_as!(
        CodeBundleGcCandidate,
        r#"
        SELECT DISTINCT lab_id, content_hash
        FROM code_bundles
        WHERE created_at < $1
          AND (gc_claim_expires_at IS NULL OR gc_claim_expires_at <= now())
          AND ($2::uuid IS NULL OR (lab_id, content_hash) > ($2, $3))
        ORDER BY lab_id, content_hash LIMIT $4
        "#,
        cutoff,
        after.map(|row| row.lab_id),
        after.map(|row| row.content_hash.as_str()),
        limit,
    )
    .fetch_all(pool)
    .await
    .map_err(Into::into)
}

async fn gc_rows_are_retained_tx(
    tx: &mut Transaction<'_, Postgres>,
    rows: &[CodeBundleGcRow],
) -> Result<bool, StoreError> {
    let bundle_ids = rows
        .iter()
        .map(|row| row.id.to_string())
        .collect::<Vec<_>>();
    let attempt_reference_exists = sqlx::query_scalar!(
        r#"
        SELECT EXISTS(
            SELECT 1 FROM execution_attempts
            WHERE code_bundle_ref IS NOT NULL
              AND code_bundle_ref->>'bundle_id' = ANY($1)
        ) AS "exists!"
        "#,
        &bundle_ids,
    )
    .fetch_one(&mut **tx)
    .await?;
    if attempt_reference_exists {
        return Ok(true);
    }

    let ids = rows.iter().map(|row| row.id).collect::<Vec<_>>();
    // Both publication and registration persist canonical repository identities.
    // Retain any bundle that matches an existing published snapshot regardless
    // of backend heuristics, since transport selection is decided per node at runtime.
    let published_reference_exists = sqlx::query_scalar!(
        r#"
        SELECT EXISTS(
            SELECT 1
            FROM published_snapshots snapshot
            JOIN code_bundles bundle
              ON bundle.lab_id = snapshot.lab_id
             AND bundle.repo_url = snapshot.repo_id
             AND bundle.commit_sha = snapshot.commit_sha
            WHERE snapshot.lab_id = $1
              AND bundle.id = ANY($2)
        ) AS "exists!"
        "#,
        rows[0].lab_id,
        &ids,
    )
    .fetch_one(&mut **tx)
    .await?;
    Ok(published_reference_exists)
}

/// Claim deletion of one physical content identity after rechecking all
/// durable references under the team/content locks. New reference writers
/// take a conflicting row-share lock and reject claimed rows.
pub async fn claim_code_bundle_gc(
    pool: &PgPool,
    candidate: &CodeBundleGcCandidate,
    cutoff: DateTime<Utc>,
    claim_expires_at: DateTime<Utc>,
) -> Result<Option<CodeBundleGcClaim>, StoreError> {
    if claim_expires_at <= Utc::now() {
        return Err(StoreError::Validation(
            "Code bundle GC claim must expire in the future".to_string(),
        ));
    }
    validate_content_hash(&candidate.content_hash)?;

    let mut tx = crate::store::begin_bounded_tx(pool).await?;
    let team_id = lab_team_id_tx(&mut tx, candidate.lab_id).await?;
    let _usage = lock_team_storage_usage_tx(&mut tx, team_id).await?;
    acquire_storage_content_lease_tx(
        &mut tx,
        StorageContentKind::CodeBundle,
        candidate.lab_id,
        &candidate.content_hash,
    )
    .await?;
    let active_uploads: Vec<Uuid> = sqlx::query_scalar!(
        r#"
        SELECT id AS "id!"
        FROM code_bundle_uploads
        WHERE lab_id = $1 AND expected_content_hash = $2
          AND status IN ('pending', 'promoting', 'abandoning')
        ORDER BY id
        FOR UPDATE
        "#,
        candidate.lab_id,
        &candidate.content_hash,
    )
    .fetch_all(&mut *tx)
    .await?;
    if !active_uploads.is_empty() {
        tx.commit().await?;
        return Ok(None);
    }
    let rows = sqlx::query_as!(
        CodeBundleGcRow,
        r#"
        SELECT id, lab_id, storage_key, content_hash,
               size_bytes, created_at, gc_claim_id, gc_claim_expires_at
        FROM code_bundles
        WHERE lab_id = $1 AND content_hash = $2
        ORDER BY id
        FOR UPDATE
        "#,
        candidate.lab_id,
        &candidate.content_hash,
    )
    .fetch_all(&mut *tx)
    .await?;
    if rows.is_empty() || rows.iter().any(|row| row.created_at >= cutoff) {
        tx.commit().await?;
        return Ok(None);
    }
    if rows
        .iter()
        .any(|row| row.gc_claim_id.is_some() != row.gc_claim_expires_at.is_some())
    {
        return Err(StoreError::Conflict(
            "Code bundle GC claim metadata is incomplete".to_string(),
        ));
    }
    let storage_key = rows[0].storage_key.clone();
    let size_bytes = rows[0].size_bytes;
    let canonical_storage_key =
        athena_data_plane::code_bundle_key(&candidate.lab_id.to_string(), &candidate.content_hash);
    if storage_key != canonical_storage_key
        || rows.iter().any(|row| {
            row.lab_id != candidate.lab_id
                || row.content_hash != candidate.content_hash
                || row.storage_key != storage_key
                || row.size_bytes != size_bytes
        })
    {
        return Err(StoreError::Conflict(
            "Code bundle content rows have conflicting physical identity".to_string(),
        ));
    }
    let now = Utc::now();
    if rows.iter().any(|row| {
        row.gc_claim_id.is_some()
            && row
                .gc_claim_expires_at
                .is_some_and(|expires_at| expires_at > now)
    }) {
        tx.commit().await?;
        return Ok(None);
    }
    if gc_rows_are_retained_tx(&mut tx, &rows).await? {
        tx.commit().await?;
        return Ok(None);
    }

    let claim_id = Uuid::new_v4();
    let bundle_ids = rows.iter().map(|row| row.id).collect::<Vec<_>>();
    let claimed = sqlx::query!(
        r#"
        UPDATE code_bundles
        SET gc_claim_id = $2, gc_claim_expires_at = $3
        WHERE id = ANY($1) AND (gc_claim_id IS NULL OR gc_claim_expires_at <= now())
        "#,
        &bundle_ids,
        claim_id,
        claim_expires_at,
    )
    .execute(&mut *tx)
    .await?;
    if claimed.rows_affected() != bundle_ids.len() as u64 {
        return Err(StoreError::Conflict(
            "Code bundle rows changed during GC claim".to_string(),
        ));
    }
    tx.commit().await?;
    Ok(Some(CodeBundleGcClaim {
        claim_id,
        lab_id: candidate.lab_id,
        content_hash: candidate.content_hash.clone(),
        storage_key,
        size_bytes,
        bundle_ids,
    }))
}

pub async fn finalize_code_bundle_gc(
    pool: &PgPool,
    claim: &CodeBundleGcClaim,
) -> Result<(u64, u64), StoreError> {
    let mut tx = crate::store::begin_bounded_tx(pool).await?;
    let team_id = lab_team_id_tx(&mut tx, claim.lab_id).await?;
    let usage = lock_team_storage_usage_tx(&mut tx, team_id).await?;
    acquire_storage_content_lease_tx(
        &mut tx,
        StorageContentKind::CodeBundle,
        claim.lab_id,
        &claim.content_hash,
    )
    .await?;
    let active_uploads: Vec<Uuid> = sqlx::query_scalar!(
        r#"
        SELECT id AS "id!"
        FROM code_bundle_uploads
        WHERE lab_id = $1 AND expected_content_hash = $2
          AND status IN ('pending', 'promoting', 'abandoning')
        ORDER BY id
        FOR UPDATE
        "#,
        claim.lab_id,
        &claim.content_hash,
    )
    .fetch_all(&mut *tx)
    .await?;
    if !active_uploads.is_empty() {
        return Err(StoreError::Conflict(
            "Code bundle content gained an active upload during GC".to_string(),
        ));
    }
    let rows = sqlx::query_as!(
        CodeBundleGcRow,
        r#"
        SELECT id, lab_id, storage_key, content_hash,
               size_bytes, created_at, gc_claim_id, gc_claim_expires_at
        FROM code_bundles
        WHERE lab_id = $1 AND content_hash = $2
        ORDER BY id
        FOR UPDATE
        "#,
        claim.lab_id,
        &claim.content_hash,
    )
    .fetch_all(&mut *tx)
    .await?;
    let row_ids = rows.iter().map(|row| row.id).collect::<Vec<_>>();
    if row_ids != claim.bundle_ids
        || rows.iter().any(|row| {
            row.storage_key != claim.storage_key
                || row.size_bytes != claim.size_bytes
                || row.gc_claim_id != Some(claim.claim_id)
                || !row
                    .gc_claim_expires_at
                    .is_some_and(|expires_at| expires_at > Utc::now())
        })
    {
        return Err(StoreError::Conflict(
            "Code bundle GC claim is no longer current".to_string(),
        ));
    }
    if gc_rows_are_retained_tx(&mut tx, &rows).await? {
        return Err(StoreError::Conflict(
            "Code bundle content gained a durable reference during GC".to_string(),
        ));
    }
    let deleted = sqlx::query!(
        "DELETE FROM code_bundles WHERE id = ANY($1) AND gc_claim_id = $2",
        &claim.bundle_ids,
        claim.claim_id,
    )
    .execute(&mut *tx)
    .await?;
    if deleted.rows_affected() != claim.bundle_ids.len() as u64 {
        return Err(StoreError::Conflict(
            "Code bundle rows changed during GC finalization".to_string(),
        ));
    }
    if claim.size_bytes > 0 {
        adjust_team_managed_blob_bytes_tx(&mut tx, &usage, -claim.size_bytes).await?;
    }
    tx.commit().await?;
    Ok((deleted.rows_affected(), claim.size_bytes.max(0) as u64))
}
