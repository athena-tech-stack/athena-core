use super::*;
use crate::store::UploadStatus;

/// Durable owner of a managed upload session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArtifactUploadOwner {
    User(Uuid),
    Attempt(Uuid),
    Run(Uuid),
}

impl ArtifactUploadOwner {
    pub const fn kind(self) -> &'static str {
        match self {
            Self::User(_) => "user",
            Self::Attempt(_) => "attempt",
            Self::Run(_) => "run",
        }
    }

    const fn user_id(self) -> Option<Uuid> {
        match self {
            Self::User(user_id) => Some(user_id),
            Self::Attempt(_) | Self::Run(_) => None,
        }
    }

    const fn execution_attempt_id(self) -> Option<Uuid> {
        match self {
            Self::User(_) | Self::Run(_) => None,
            Self::Attempt(execution_attempt_id) => Some(execution_attempt_id),
        }
    }

    const fn run_id(self) -> Option<Uuid> {
        match self {
            Self::Run(run_id) => Some(run_id),
            Self::User(_) | Self::Attempt(_) => None,
        }
    }
}

/// Everything needed to persist one prepared upload session.
#[derive(Debug, Clone)]
pub struct UploadSessionCreate {
    pub upload_id: Uuid,
    pub lab_id: Uuid,
    pub content_hash: String,
    pub size_bytes: i64,
    pub mime_type: Option<String>,
    pub owner: ArtifactUploadOwner,
}

fn validate_upload_session_create(create: &UploadSessionCreate) -> Result<(), StoreError> {
    if !athena_core_control::content_hash::is_content_hash(&create.content_hash) {
        return Err(StoreError::Validation(
            "Artifact upload content_hash must be a lowercase sha256 hex digest".to_string(),
        ));
    }
    if create.size_bytes < 0 {
        return Err(StoreError::Validation(
            "Artifact upload size_bytes must be non-negative".to_string(),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct ArtifactUploadSessionRow {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub expected_content_hash: String,
    pub expected_size_bytes: i64,
    pub blob_key: String,
    pub staging_key: Option<String>,
    pub mime_type: Option<String>,
    pub status: String,
    pub artifact_id: Option<Uuid>,
    pub execution_output_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub promotion_claim_id: Option<Uuid>,
    pub promotion_claim_expires_at: Option<DateTime<Utc>>,
}

async fn upload_session(
    pool: &PgPool,
    upload_id: Uuid,
    owner: ArtifactUploadOwner,
) -> Result<Option<ArtifactUploadSessionRow>, StoreError> {
    sqlx::query_as!(
        ArtifactUploadSessionRow,
        r#"
        SELECT id, lab_id, expected_content_hash, expected_size_bytes,
               blob_key, staging_key, mime_type, status, artifact_id, execution_output_id,
               created_at, promotion_claim_id, promotion_claim_expires_at
        FROM artifact_uploads
        WHERE id = $1 AND owner_kind = $2
          AND created_by IS NOT DISTINCT FROM $3
          AND execution_attempt_id IS NOT DISTINCT FROM $4
          AND run_id IS NOT DISTINCT FROM $5
        "#,
        upload_id,
        owner.kind(),
        owner.user_id(),
        owner.execution_attempt_id(),
        owner.run_id(),
    )
    .fetch_optional(pool)
    .await
    .map_err(Into::into)
}

#[derive(Debug, Clone)]
pub struct UploadPromotionClaim {
    pub upload: ArtifactUploadSessionRow,
    pub promotion_required: bool,
    pub claim_id: Option<Uuid>,
}

#[derive(Debug, Clone)]
pub struct ArtifactUploadCleanupClaim {
    pub upload_id: Uuid,
    pub claim_id: Uuid,
    pub staging_key: Option<String>,
    pub final_blob_key: Option<String>,
    pub kind: ArtifactUploadCleanupKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArtifactUploadCleanupKind {
    Abandon,
    FinalizedStaging,
}

pub async fn artifact_upload_cleanup_candidate_ids(
    pool: &PgPool,
    pending_cutoff: DateTime<Utc>,
    after: Option<Uuid>,
    limit: i64,
) -> Result<Vec<Uuid>, StoreError> {
    sqlx::query_scalar!(
        r#"
        SELECT id AS "id!"
        FROM artifact_uploads
        WHERE ($2::uuid IS NULL OR id > $2) AND ((status IN ('pending', 'uploaded', 'reused') AND created_at < $1)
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
        pending_cutoff, after, limit,
    )
    .fetch_all(pool)
    .await
    .map_err(Into::into)
}

/// Fence cleanup of one expired or finalized upload before storage deletion.
/// `abandoning` remains an active reservation until the same claimant
/// finalizes it. A finalized upload keeps its durable owner and status; its
/// non-null staging key is cleanup evidence until deletion is confirmed.
pub async fn claim_artifact_upload_cleanup(
    pool: &PgPool,
    upload_id: Uuid,
    pending_cutoff: DateTime<Utc>,
    claim_expires_at: DateTime<Utc>,
) -> Result<Option<ArtifactUploadCleanupClaim>, StoreError> {
    if claim_expires_at <= Utc::now() {
        return Err(StoreError::Validation(
            "Artifact upload cleanup claim must expire in the future".to_string(),
        ));
    }
    let observed = sqlx::query!(
        r#"
        SELECT lab_id AS "lab_id!", expected_content_hash AS "expected_content_hash!"
        FROM artifact_uploads
        WHERE id = $1
        "#,
        upload_id,
    )
    .fetch_optional(pool)
    .await?;
    let Some(observed) = observed else {
        return Ok(None);
    };
    let lab_id = observed.lab_id;
    let content_hash = observed.expected_content_hash;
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
        &content_hash,
    )
    .await?;
    let row = sqlx::query!(
        r#"
        SELECT status AS "status!", staging_key, blob_key AS "blob_key!",
               created_at AS "created_at!", promotion_claim_expires_at
        FROM artifact_uploads
        WHERE id = $1
        FOR UPDATE
        "#,
        upload_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        tx.commit().await?;
        return Ok(None);
    };
    let status = row.status;
    let parsed_status = status.parse::<UploadStatus>().ok();
    let staging_key = row.staging_key;
    let blob_key = row.blob_key;
    let created_at = row.created_at;
    let prior_expiry = row.promotion_claim_expires_at;
    let now = Utc::now();
    let kind = match parsed_status {
        Some(UploadStatus::Pending | UploadStatus::Uploaded | UploadStatus::Reused)
            if created_at < pending_cutoff =>
        {
            Some(ArtifactUploadCleanupKind::Abandon)
        }
        Some(UploadStatus::Promoting)
            if prior_expiry.map_or(created_at < pending_cutoff, |expiry| expiry <= now) =>
        {
            Some(ArtifactUploadCleanupKind::Abandon)
        }
        Some(UploadStatus::Abandoning) if prior_expiry.is_none_or(|expiry| expiry <= now) => {
            Some(ArtifactUploadCleanupKind::Abandon)
        }
        Some(UploadStatus::Finalized)
            if staging_key.is_some() && prior_expiry.is_none_or(|expiry| expiry <= now) =>
        {
            Some(ArtifactUploadCleanupKind::FinalizedStaging)
        }
        _ => None,
    };
    let Some(kind) = kind else {
        tx.commit().await?;
        return Ok(None);
    };
    let durable = sqlx::query_scalar!(
        r#"
        SELECT EXISTS (
            SELECT 1 FROM managed_artifact_blobs
            WHERE lab_id = $1 AND content_hash = $2
        ) AS "exists!"
        "#,
        lab_id,
        &content_hash,
    )
    .fetch_one(&mut *tx)
    .await?;
    let other_publishable = sqlx::query_scalar!(
        r#"
        SELECT EXISTS (
            SELECT 1 FROM artifact_uploads
            WHERE id <> $1 AND lab_id = $2 AND expected_content_hash = $3
              AND status IN ('pending', 'promoting', 'uploaded', 'reused')
        ) AS "exists!"
        "#,
        upload_id,
        lab_id,
        &content_hash,
    )
    .fetch_one(&mut *tx)
    .await?;
    let delete_final = kind == ArtifactUploadCleanupKind::Abandon
        && matches!(
            parsed_status,
            Some(UploadStatus::Promoting | UploadStatus::Uploaded | UploadStatus::Abandoning)
        )
        && !durable
        && !other_publishable;
    let claim_id = Uuid::new_v4();
    let claimed = match kind {
        ArtifactUploadCleanupKind::Abandon => {
            sqlx::query!(
                r#"
                UPDATE artifact_uploads
                SET status = 'abandoning', promotion_claim_id = $2,
                    promotion_claim_expires_at = $3
                WHERE id = $1 AND status = $4
                "#,
                upload_id,
                claim_id,
                claim_expires_at,
                &status,
            )
            .execute(&mut *tx)
            .await?
        }
        ArtifactUploadCleanupKind::FinalizedStaging => {
            sqlx::query!(
                r#"
                UPDATE artifact_uploads
                SET promotion_claim_id = $2, promotion_claim_expires_at = $3
                WHERE id = $1 AND status = 'finalized' AND staging_key IS NOT NULL
                  AND (promotion_claim_id IS NULL OR promotion_claim_expires_at <= now())
                "#,
                upload_id,
                claim_id,
                claim_expires_at,
            )
            .execute(&mut *tx)
            .await?
        }
    };
    if claimed.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Artifact upload changed during cleanup claim".to_string(),
        ));
    }
    tx.commit().await?;
    Ok(Some(ArtifactUploadCleanupClaim {
        upload_id,
        claim_id,
        staging_key,
        final_blob_key: delete_final.then_some(blob_key),
        kind,
    }))
}

pub async fn complete_artifact_upload_cleanup(
    pool: &PgPool,
    claim: &ArtifactUploadCleanupClaim,
) -> Result<bool, StoreError> {
    let observed = sqlx::query!(
        r#"
        SELECT lab_id AS "lab_id!", expected_content_hash AS "expected_content_hash!"
        FROM artifact_uploads
        WHERE id = $1
        "#,
        claim.upload_id,
    )
    .fetch_optional(pool)
    .await?;
    let Some(observed) = observed else {
        return Ok(false);
    };
    let lab_id = observed.lab_id;
    let content_hash = observed.expected_content_hash;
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
        &content_hash,
    )
    .await?;
    let completed = match claim.kind {
        ArtifactUploadCleanupKind::Abandon => {
            sqlx::query!(
                r#"
                UPDATE artifact_uploads
                SET status = 'abandoned', staging_key = NULL,
                    promotion_claim_id = NULL, promotion_claim_expires_at = NULL
                WHERE id = $1 AND status = 'abandoning' AND promotion_claim_id = $2
                  AND promotion_claim_expires_at > now()
                "#,
                claim.upload_id,
                claim.claim_id,
            )
            .execute(&mut *tx)
            .await?
        }
        ArtifactUploadCleanupKind::FinalizedStaging => {
            sqlx::query!(
                r#"
                UPDATE artifact_uploads
                SET staging_key = NULL, promotion_claim_id = NULL,
                    promotion_claim_expires_at = NULL
                WHERE id = $1 AND status = 'finalized' AND staging_key IS NOT NULL
                  AND promotion_claim_id = $2 AND promotion_claim_expires_at > now()
                "#,
                claim.upload_id,
                claim.claim_id,
            )
            .execute(&mut *tx)
            .await?
        }
    };
    if completed.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Artifact upload cleanup claim expired or changed".to_string(),
        ));
    }
    tx.commit().await?;
    Ok(true)
}

/// Durably claim a pending upload before any remote promotion. The claim is
/// itself an active quota reservation and tells sweepers/GC that the staging
/// and final keys are live while network I/O occurs outside PostgreSQL.
pub async fn claim_upload_promotion(
    pool: &PgPool,
    authorization: Option<&crate::store::authorization::AuthorizationService>,
    upload_id: Uuid,
    owner: ArtifactUploadOwner,
) -> Result<UploadPromotionClaim, StoreError> {
    let mut tx = pool.begin().await?;
    let claim = claim_upload_promotion_tx(&mut tx, authorization, upload_id, owner).await?;
    tx.commit().await?;
    Ok(claim)
}

/// The caller may fence orchestration ownership in the same transaction.
pub async fn claim_upload_promotion_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: Option<&crate::store::authorization::AuthorizationService>,
    upload_id: Uuid,
    owner: ArtifactUploadOwner,
) -> Result<UploadPromotionClaim, StoreError> {
    let observed = observe_upload_session_tx(tx, upload_id, owner)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "ArtifactUpload",
            id: upload_id,
        })?;
    let observed_status = observed.status.parse::<UploadStatus>().ok();
    if observed_status.is_some_and(UploadStatus::is_publishable) {
        return Ok(UploadPromotionClaim {
            upload: observed,
            promotion_required: false,
            claim_id: None,
        });
    }
    if !matches!(
        observed_status,
        Some(UploadStatus::Pending | UploadStatus::Promoting)
    ) {
        return Err(StoreError::Conflict(
            "Artifact upload is not available for promotion".to_string(),
        ));
    }

    if let ArtifactUploadOwner::User(user_id) = owner {
        let authorization = authorization.ok_or_else(|| {
            StoreError::Internal(
                "human artifact promotion requires an authorization service".to_string(),
            )
        })?;
        crate::store::lab_access::require_lab_access_tx(
            tx,
            authorization,
            observed.lab_id,
            user_id,
            athena_core_control::LabAction::ManageArtifacts,
        )
        .await?;
    }
    let team_id = sqlx::query_scalar!(
        "SELECT team_id AS \"team_id!\" FROM labs WHERE id = $1 FOR KEY SHARE",
        observed.lab_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Lab",
        id: observed.lab_id,
    })?;
    let _usage = lock_team_storage_usage_tx(tx, team_id).await?;
    acquire_storage_content_lease_tx(
        tx,
        StorageContentKind::ManagedArtifact,
        observed.lab_id,
        &observed.expected_content_hash,
    )
    .await?;
    let mut upload =
        lock_upload_session_tx(tx, upload_id, owner)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "ArtifactUpload",
                id: upload_id,
            })?;
    if upload.lab_id != observed.lab_id
        || upload.expected_content_hash != observed.expected_content_hash
    {
        return Err(StoreError::Conflict(
            "Artifact upload identity changed during promotion claim".to_string(),
        ));
    }
    let upload_status = upload.status.parse::<UploadStatus>().ok();
    if upload_status.is_some_and(UploadStatus::is_publishable) {
        return Ok(UploadPromotionClaim {
            upload,
            promotion_required: false,
            claim_id: None,
        });
    }
    if upload_status == Some(UploadStatus::Promoting)
        && upload
            .promotion_claim_expires_at
            .is_some_and(|expires_at| expires_at > Utc::now())
    {
        let claim_id = upload.promotion_claim_id.ok_or_else(|| {
            StoreError::Conflict("Live artifact promotion has no claim identity".to_string())
        })?;
        return Ok(UploadPromotionClaim {
            upload,
            promotion_required: true,
            claim_id: Some(claim_id),
        });
    }
    if !matches!(
        upload_status,
        Some(UploadStatus::Pending | UploadStatus::Promoting)
    ) {
        return Err(StoreError::Conflict(
            "Artifact upload is not claimable for promotion".to_string(),
        ));
    }
    let claim_id = Uuid::new_v4();
    let claim_expires_at = Utc::now() + Duration::minutes(10);
    let claimed = sqlx::query!(
        r#"
        UPDATE artifact_uploads
        SET status = 'promoting', uploaded_at = now(),
            promotion_claim_id = $2, promotion_claim_expires_at = $3
        WHERE id = $1 AND (status = 'pending' OR
             (status = 'promoting' AND
              (promotion_claim_expires_at IS NULL OR promotion_claim_expires_at <= now())))
        "#,
        upload_id,
        claim_id,
        claim_expires_at,
    )
    .execute(&mut **tx)
    .await?;
    if claimed.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Artifact upload changed during promotion claim".to_string(),
        ));
    }
    upload.status = UploadStatus::Promoting.as_str().to_string();
    upload.promotion_claim_id = Some(claim_id);
    upload.promotion_claim_expires_at = Some(claim_expires_at);
    Ok(UploadPromotionClaim {
        upload,
        promotion_required: true,
        claim_id: Some(claim_id),
    })
}

pub async fn complete_upload_promotion(
    pool: &PgPool,
    authorization: Option<&crate::store::authorization::AuthorizationService>,
    upload_id: Uuid,
    owner: ArtifactUploadOwner,
    claim_id: Uuid,
) -> Result<(), StoreError> {
    let observed = upload_session(pool, upload_id, owner)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "ArtifactUpload",
            id: upload_id,
        })?;
    let mut tx = pool.begin().await?;
    complete_upload_promotion_tx(
        &mut tx,
        authorization,
        upload_id,
        owner,
        claim_id,
        &observed,
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

pub async fn complete_upload_promotion_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: Option<&crate::store::authorization::AuthorizationService>,
    upload_id: Uuid,
    owner: ArtifactUploadOwner,
    claim_id: Uuid,
    expected: &ArtifactUploadSessionRow,
) -> Result<(), StoreError> {
    if let ArtifactUploadOwner::User(user_id) = owner {
        let authorization = authorization.ok_or_else(|| {
            StoreError::Internal(
                "human artifact promotion completion requires an authorization service".to_string(),
            )
        })?;
        crate::store::lab_access::require_lab_access_tx(
            tx,
            authorization,
            expected.lab_id,
            user_id,
            athena_core_control::LabAction::ManageArtifacts,
        )
        .await?;
    }
    let team_id = sqlx::query_scalar!(
        "SELECT team_id AS \"team_id!\" FROM labs WHERE id = $1 FOR KEY SHARE",
        expected.lab_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Lab",
        id: expected.lab_id,
    })?;
    let _usage = lock_team_storage_usage_tx(tx, team_id).await?;
    acquire_storage_content_lease_tx(
        tx,
        StorageContentKind::ManagedArtifact,
        expected.lab_id,
        &expected.expected_content_hash,
    )
    .await?;
    let upload =
        lock_upload_session_tx(tx, upload_id, owner)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "ArtifactUpload",
                id: upload_id,
            })?;
    if upload.lab_id != expected.lab_id
        || upload.expected_content_hash != expected.expected_content_hash
        || upload.expected_size_bytes != expected.expected_size_bytes
    {
        return Err(StoreError::Conflict(
            "Artifact upload does not match its promotion claim".to_string(),
        ));
    }
    let upload_status = upload.status.parse::<UploadStatus>().ok();
    if upload_status.is_some_and(UploadStatus::is_publishable) {
        return Ok(());
    }
    if upload_status != Some(UploadStatus::Promoting) {
        return Err(StoreError::Conflict(
            "Artifact upload has no live promotion claim".to_string(),
        ));
    }
    let updated = sqlx::query!(
        r#"
        UPDATE artifact_uploads
        SET status = 'uploaded', uploaded_at = now(),
            promotion_claim_id = NULL, promotion_claim_expires_at = NULL
        WHERE id = $1 AND status = 'promoting'
          AND promotion_claim_id = $2 AND promotion_claim_expires_at > now()
        "#,
        upload_id,
        claim_id,
    )
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Artifact upload changed during promotion completion".to_string(),
        ));
    }
    Ok(())
}

pub async fn lock_upload_session_tx(
    tx: &mut Transaction<'_, Postgres>,
    upload_id: Uuid,
    owner: ArtifactUploadOwner,
) -> Result<Option<ArtifactUploadSessionRow>, StoreError> {
    sqlx::query_as!(
        ArtifactUploadSessionRow,
        r#"
        SELECT id, lab_id, expected_content_hash, expected_size_bytes,
               blob_key, staging_key, mime_type, status, artifact_id, execution_output_id,
               created_at, promotion_claim_id, promotion_claim_expires_at
        FROM artifact_uploads
        WHERE id = $1 AND owner_kind = $2
          AND created_by IS NOT DISTINCT FROM $3
          AND execution_attempt_id IS NOT DISTINCT FROM $4
          AND run_id IS NOT DISTINCT FROM $5
        FOR UPDATE
        "#,
        upload_id,
        owner.kind(),
        owner.user_id(),
        owner.execution_attempt_id(),
        owner.run_id(),
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(StoreError::from)
}

pub(crate) async fn observe_upload_session_tx(
    tx: &mut Transaction<'_, Postgres>,
    upload_id: Uuid,
    owner: ArtifactUploadOwner,
) -> Result<Option<ArtifactUploadSessionRow>, StoreError> {
    sqlx::query_as!(
        ArtifactUploadSessionRow,
        r#"
        SELECT id, lab_id, expected_content_hash, expected_size_bytes,
               blob_key, staging_key, mime_type, status, artifact_id, execution_output_id,
               created_at, promotion_claim_id, promotion_claim_expires_at
        FROM artifact_uploads
        WHERE id = $1 AND owner_kind = $2
          AND created_by IS NOT DISTINCT FROM $3
          AND execution_attempt_id IS NOT DISTINCT FROM $4
          AND run_id IS NOT DISTINCT FROM $5
        "#,
        upload_id,
        owner.kind(),
        owner.user_id(),
        owner.execution_attempt_id(),
        owner.run_id(),
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(StoreError::from)
}

pub async fn reserve_upload_session(
    pool: &PgPool,
    authorization: Option<&crate::store::authorization::AuthorizationService>,
    create: &UploadSessionCreate,
    storage_policy: StorageAdmissionPolicy,
) -> Result<ArtifactUploadSessionRow, StoreError> {
    let mut tx = pool.begin().await?;
    let upload = reserve_upload_session_tx(&mut tx, authorization, create, storage_policy).await?;
    tx.commit().await?;
    Ok(upload)
}

/// Persist an upload reservation while atomically checking the team's full
/// durable-plus-active projection. The content lease makes classification,
/// reservation, promotion, consumption, and sweeping one serialized lifecycle.
pub async fn reserve_upload_session_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: Option<&crate::store::authorization::AuthorizationService>,
    create: &UploadSessionCreate,
    storage_policy: StorageAdmissionPolicy,
) -> Result<ArtifactUploadSessionRow, StoreError> {
    validate_upload_session_create(create)?;
    if let ArtifactUploadOwner::User(user_id) = create.owner {
        let authorization = authorization.ok_or_else(|| {
            StoreError::Internal(
                "human artifact upload reservation requires an authorization service".to_string(),
            )
        })?;
        crate::store::lab_access::require_lab_access_tx(
            tx,
            authorization,
            create.lab_id,
            user_id,
            athena_core_control::LabAction::ManageArtifacts,
        )
        .await?;
    }
    let replay_lock = format!("artifact-upload:{}", create.upload_id);
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        replay_lock,
    )
    .execute(&mut **tx)
    .await?;
    let existing = sqlx::query!(
        r#"
        SELECT lab_id AS "lab_id!",
               expected_content_hash AS "expected_content_hash!",
               expected_size_bytes AS "expected_size_bytes!",
               mime_type,
               status AS "status!",
               owner_kind AS "owner_kind!",
               created_by,
               execution_attempt_id,
               run_id
        FROM artifact_uploads
        WHERE id = $1
        FOR UPDATE
        "#,
        create.upload_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    if let Some(existing) = existing {
        if existing.lab_id != create.lab_id
            || existing.expected_content_hash != create.content_hash
            || existing.expected_size_bytes != create.size_bytes
            || existing.mime_type != create.mime_type
            || existing.owner_kind != create.owner.kind()
            || existing.created_by != create.owner.user_id()
            || existing.execution_attempt_id != create.owner.execution_attempt_id()
            || existing.run_id != create.owner.run_id()
        {
            return Err(StoreError::Conflict(
                "artifact upload identity was reused for a different reservation".to_string(),
            ));
        }
        if !existing
            .status
            .parse::<UploadStatus>()
            .is_ok_and(UploadStatus::is_active_reservation)
        {
            return Err(StoreError::Conflict(
                "artifact upload reservation is no longer available".to_string(),
            ));
        }
        return lock_upload_session_tx(tx, create.upload_id, create.owner)
            .await?
            .ok_or_else(|| {
                StoreError::Conflict("replayed artifact upload is missing".to_string())
            });
    }
    let team_id = sqlx::query_scalar!(
        "SELECT team_id AS \"team_id!\" FROM labs WHERE id = $1 FOR KEY SHARE",
        create.lab_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Lab",
        id: create.lab_id,
    })?;
    let usage = lock_team_storage_usage_tx(tx, team_id).await?;
    acquire_storage_content_lease_tx(
        tx,
        StorageContentKind::ManagedArtifact,
        create.lab_id,
        &create.content_hash,
    )
    .await?;
    let tracked = sqlx::query!(
        r#"
        SELECT size_bytes AS "size_bytes!", gc_claim_id
        FROM managed_artifact_blobs
        WHERE lab_id = $1 AND content_hash = $2
        FOR UPDATE
        "#,
        create.lab_id,
        &create.content_hash,
    )
    .fetch_optional(&mut **tx)
    .await?;
    if tracked
        .as_ref()
        .is_some_and(|row| row.gc_claim_id.is_some())
    {
        return Err(StoreError::Conflict(
            "Managed artifact content is being reclaimed; retry the upload reservation".to_string(),
        ));
    }
    let tracked_size = tracked.map(|row| row.size_bytes);
    if tracked_size.is_some_and(|size| size != create.size_bytes) {
        return Err(StoreError::Conflict(
            "Managed artifact content identity has conflicting sizes".to_string(),
        ));
    }
    let status = if tracked_size.is_some() {
        UploadStatus::Reused
    } else {
        UploadStatus::Pending
    }
    .as_str();
    let active_uploads = sqlx::query!(
        r#"
        SELECT expected_size_bytes AS "expected_size_bytes!", status AS "status!"
        FROM artifact_uploads
        WHERE lab_id = $1 AND expected_content_hash = $2
          AND status IN ('pending', 'promoting', 'uploaded', 'abandoning')
        FOR UPDATE
        "#,
        create.lab_id,
        &create.content_hash,
    )
    .fetch_all(&mut **tx)
    .await?;
    if active_uploads
        .iter()
        .any(|upload| upload.status.parse::<UploadStatus>().ok() == Some(UploadStatus::Abandoning))
    {
        return Err(StoreError::Conflict(
            "Managed artifact content is being cleaned up; retry the reservation".to_string(),
        ));
    }
    if active_uploads
        .iter()
        .any(|upload| upload.expected_size_bytes != create.size_bytes)
    {
        return Err(StoreError::Conflict(
            "Managed artifact content identity has conflicting upload sizes".to_string(),
        ));
    }
    let blob_key =
        athena_data_plane::managed_blob_key(&create.lab_id.to_string(), &create.content_hash);
    let staging_key =
        athena_data_plane::managed_artifact_upload_staging_key(&create.upload_id.to_string());
    sqlx::query!(
        r#"
        INSERT INTO artifact_uploads
            (id, lab_id, expected_content_hash, expected_size_bytes, blob_key,
             staging_key, mime_type, status, owner_kind, created_by,
             execution_attempt_id, run_id, created_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, now())
        "#,
        create.upload_id,
        create.lab_id,
        &create.content_hash,
        create.size_bytes,
        blob_key,
        staging_key,
        create.mime_type.as_deref(),
        status,
        create.owner.kind(),
        create.owner.user_id(),
        create.owner.execution_attempt_id(),
        create.owner.run_id(),
    )
    .execute(&mut **tx)
    .await?;
    // The newly inserted active row is already part of the canonical
    // projection, so no caller-supplied byte delta is needed.
    enforce_team_storage_capacity_tx(tx, &usage, storage_policy, 0).await?;
    lock_upload_session_tx(tx, create.upload_id, create.owner)
        .await?
        .ok_or_else(|| StoreError::Conflict("Reserved artifact upload is missing".to_string()))
}

/// Bind the first semantic commit request to an upload. Exact replay is
/// accepted; reusing the upload identity for different artifact metadata is
/// rejected even after the upload has finalized.
pub async fn bind_upload_commit_hash(
    pool: &PgPool,
    upload_id: Uuid,
    owner: ArtifactUploadOwner,
    request_digest: &str,
) -> Result<(), StoreError> {
    if request_digest.len() != 64
        || !request_digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(StoreError::Validation(
            "artifact upload commit digest must be lowercase sha256 hex".to_string(),
        ));
    }
    let mut tx = pool.begin().await?;
    let row = sqlx::query!(
        r#"
        SELECT commit_request_digest
        FROM artifact_uploads
        WHERE id = $1 AND owner_kind = $2
          AND created_by IS NOT DISTINCT FROM $3
          AND execution_attempt_id IS NOT DISTINCT FROM $4
          AND run_id IS NOT DISTINCT FROM $5
        FOR UPDATE
        "#,
        upload_id,
        owner.kind(),
        owner.user_id(),
        owner.execution_attempt_id(),
        owner.run_id(),
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "ArtifactUpload",
        id: upload_id,
    })?;
    match row.commit_request_digest.as_deref() {
        Some(existing) if existing != request_digest => {
            return Err(StoreError::Conflict(
                "artifact upload was already committed with different registration metadata"
                    .to_string(),
            ));
        }
        Some(_) => {}
        None => {
            sqlx::query!(
                "UPDATE artifact_uploads SET commit_request_digest = $2 WHERE id = $1",
                upload_id,
                request_digest,
            )
            .execute(&mut *tx)
            .await?;
        }
    }
    tx.commit().await?;
    Ok(())
}

#[derive(Debug, Clone)]
pub(crate) struct ManagedUploadGuard {
    upload: ArtifactUploadSessionRow,
    usage: TeamStorageUsageLock,
    tracked_size: Option<i64>,
}

impl ManagedUploadGuard {
    pub(crate) fn is_finalized(&self) -> bool {
        self.upload.status.parse::<UploadStatus>().ok() == Some(UploadStatus::Finalized)
    }

    pub(crate) fn upload_id(&self) -> Uuid {
        self.upload.id
    }

    pub(crate) fn artifact_id(&self) -> Option<Uuid> {
        self.upload.artifact_id
    }
}

/// Lock and validate the concrete upload that authorizes a managed-content
/// reference. This is deliberately separate from consumption so callers can
/// insert their owner row first and avoid incrementing a blob reference for an
/// idempotent metadata conflict.
pub(crate) async fn lock_managed_upload_for_consumption_tx(
    tx: &mut Transaction<'_, Postgres>,
    provenance: ManagedArtifactUpload,
    lab_id: Uuid,
    content_hash: &str,
    size_bytes: i64,
) -> Result<ManagedUploadGuard, StoreError> {
    let team_id = sqlx::query_scalar!(
        "SELECT team_id AS \"team_id!\" FROM labs WHERE id = $1 FOR KEY SHARE",
        lab_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Lab",
        id: lab_id,
    })?;
    let usage = lock_team_storage_usage_tx(tx, team_id).await?;
    acquire_storage_content_lease_tx(
        tx,
        StorageContentKind::ManagedArtifact,
        lab_id,
        content_hash,
    )
    .await?;
    let upload = lock_upload_session_tx(tx, provenance.upload_id, provenance.owner)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "ArtifactUpload",
            id: provenance.upload_id,
        })?;
    if upload.lab_id != lab_id
        || upload.expected_content_hash != content_hash
        || upload.expected_size_bytes != size_bytes
    {
        return Err(StoreError::Conflict(
            "Managed artifact upload does not match the published content".to_string(),
        ));
    }
    let upload_status = upload.status.parse::<UploadStatus>().ok();
    if !upload_status.is_some_and(UploadStatus::is_publishable) {
        return Err(StoreError::Conflict(
            "Managed artifact upload is not ready for publication".to_string(),
        ));
    }
    let tracked = sqlx::query!(
        r#"
        SELECT size_bytes AS "size_bytes!", gc_claim_id
        FROM managed_artifact_blobs
        WHERE lab_id = $1 AND content_hash = $2
        FOR UPDATE
        "#,
        lab_id,
        content_hash,
    )
    .fetch_optional(&mut **tx)
    .await?;
    if tracked
        .as_ref()
        .is_some_and(|row| row.gc_claim_id.is_some())
    {
        return Err(StoreError::Conflict(
            "Managed artifact content is being reclaimed".to_string(),
        ));
    }
    let tracked_size = tracked.map(|row| row.size_bytes);
    if tracked_size.is_some_and(|tracked_size| tracked_size != size_bytes) {
        return Err(StoreError::Conflict(
            "Managed artifact blob size does not match its content identity".to_string(),
        ));
    }
    if matches!(
        upload_status,
        Some(UploadStatus::Reused | UploadStatus::Finalized)
    ) && tracked_size.is_none()
    {
        return Err(StoreError::Conflict(
            "Managed artifact upload references missing durable content".to_string(),
        ));
    }
    Ok(ManagedUploadGuard {
        upload,
        usage,
        tracked_size,
    })
}

/// Convert one active upload reservation into one durable managed-content
/// reference. Blob identity, refcount, usage, and upload finalization commit or
/// roll back with the caller's artifact/output row.
pub(crate) async fn consume_managed_upload_reference_tx(
    tx: &mut Transaction<'_, Postgres>,
    guard: &ManagedUploadGuard,
) -> Result<(), StoreError> {
    if guard.is_finalized() {
        return Err(StoreError::Conflict(
            "Managed artifact upload was already consumed".to_string(),
        ));
    }
    let mut added_bytes = 0;
    if guard.tracked_size.is_some() {
        let updated = sqlx::query!(
            r#"
            UPDATE managed_artifact_blobs
            SET ref_count = ref_count + 1, gc_pending_at = NULL, updated_at = now()
            WHERE lab_id = $1 AND content_hash = $2 AND size_bytes = $3
            "#,
            guard.upload.lab_id,
            &guard.upload.expected_content_hash,
            guard.upload.expected_size_bytes,
        )
        .execute(&mut **tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(StoreError::Conflict(
                "Managed artifact content changed during publication".to_string(),
            ));
        }
    } else {
        if guard.upload.status.parse::<UploadStatus>().ok() != Some(UploadStatus::Uploaded) {
            return Err(StoreError::Conflict(
                "Only a completed upload can establish managed content".to_string(),
            ));
        }
        sqlx::query!(
            r#"
            INSERT INTO managed_artifact_blobs
                (id, lab_id, content_hash, size_bytes, ref_count, created_at, updated_at)
            VALUES ($1, $2, $3, $4, 1, now(), now())
            "#,
            Uuid::new_v4(),
            guard.upload.lab_id,
            &guard.upload.expected_content_hash,
            guard.upload.expected_size_bytes,
        )
        .execute(&mut **tx)
        .await?;
        added_bytes = guard.upload.expected_size_bytes;
    }
    let finalized = sqlx::query!(
        r#"
        UPDATE artifact_uploads
        SET status = 'finalized', finalized_at = now()
        WHERE id = $1 AND status = $2
        "#,
        guard.upload.id,
        &guard.upload.status,
    )
    .execute(&mut **tx)
    .await?;
    if finalized.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Managed artifact upload changed during publication".to_string(),
        ));
    }
    if added_bytes > 0 {
        adjust_team_managed_blob_bytes_tx(tx, &guard.usage, added_bytes).await?;
    }
    Ok(())
}

pub(crate) async fn finalize_managed_upload_without_reference_tx(
    tx: &mut Transaction<'_, Postgres>,
    guard: &ManagedUploadGuard,
) -> Result<(), StoreError> {
    if guard.is_finalized() {
        return Ok(());
    }
    if guard.tracked_size.is_none() {
        return Err(StoreError::Conflict(
            "Idempotent publication requires durable managed content".to_string(),
        ));
    }
    let finalized = sqlx::query!(
        r#"
        UPDATE artifact_uploads
        SET status = 'finalized', finalized_at = now()
        WHERE id = $1 AND status = $2
        "#,
        guard.upload.id,
        &guard.upload.status,
    )
    .execute(&mut **tx)
    .await?;
    if finalized.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Managed artifact upload changed during publication".to_string(),
        ));
    }
    Ok(())
}

pub(crate) async fn link_upload_to_artifact_tx(
    tx: &mut Transaction<'_, Postgres>,
    upload_id: Uuid,
    artifact_id: Uuid,
) -> Result<(), StoreError> {
    let updated = sqlx::query!(
        r#"
        UPDATE artifact_uploads
        SET artifact_id = $2
        WHERE id = $1 AND status = 'finalized'
          AND (artifact_id IS NULL OR artifact_id = $2)
        "#,
        upload_id,
        artifact_id,
    )
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Managed artifact upload could not be linked to its artifact".to_string(),
        ));
    }
    Ok(())
}

pub(crate) async fn link_upload_to_execution_output_tx(
    tx: &mut Transaction<'_, Postgres>,
    upload_id: Uuid,
    execution_output_id: Uuid,
) -> Result<(), StoreError> {
    let updated = sqlx::query!(
        r#"
        UPDATE artifact_uploads
        SET execution_output_id = $2
        WHERE id = $1 AND status = 'finalized' AND artifact_id IS NULL
          AND (execution_output_id IS NULL OR execution_output_id = $2)
        "#,
        upload_id,
        execution_output_id,
    )
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Managed artifact upload could not be linked to its execution output".to_string(),
        ));
    }
    Ok(())
}

/// Add a reference to content whose durable owner already proves it exists.
/// This path can never create or bill a blob identity.
pub(crate) async fn reference_existing_managed_blob_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    content_hash: &str,
    size_bytes: Option<i64>,
) -> Result<(), StoreError> {
    let team_id = sqlx::query_scalar!(
        "SELECT team_id AS \"team_id!\" FROM labs WHERE id = $1 FOR KEY SHARE",
        lab_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Lab",
        id: lab_id,
    })?;
    let _usage = lock_team_storage_usage_tx(tx, team_id).await?;
    acquire_storage_content_lease_tx(
        tx,
        StorageContentKind::ManagedArtifact,
        lab_id,
        content_hash,
    )
    .await?;
    let updated = sqlx::query!(
        r#"
        UPDATE managed_artifact_blobs
        SET ref_count = ref_count + 1, gc_pending_at = NULL, updated_at = now()
        WHERE lab_id = $1 AND content_hash = $2
          AND gc_claim_id IS NULL
          AND ($3::bigint IS NULL OR size_bytes = $3)
        "#,
        lab_id,
        content_hash,
        size_bytes,
    )
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Execution output references missing managed content".to_string(),
        ));
    }
    Ok(())
}
