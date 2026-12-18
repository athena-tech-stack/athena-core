use super::{
    artifacts_write::{self, ArtifactUploadOwner, ArtifactUploadSessionRow, UploadSessionCreate},
    storage_usage::{
        acquire_storage_content_lease_tx, lock_team_storage_usage_tx, StorageAdmissionPolicy,
        StorageContentKind,
    },
    StoreError, UploadStatus,
};
use athena_core_control::logical_value::BlobRef;
use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

/// One upload reservation bound to the exact runtime-call input that owns it.
#[derive(Debug, Clone)]
pub struct RuntimeCallInputUploadCreate {
    pub parent_execution_attempt_id: Uuid,
    pub call_key: String,
    pub input_name: String,
    pub upload: UploadSessionCreate,
}

#[derive(Debug, Clone)]
pub struct RuntimeCallInputUploadProjection {
    pub upload: ArtifactUploadSessionRow,
    pub parent_execution_attempt_id: Uuid,
    pub call_key: String,
    pub input_name: String,
    pub value_ref: Option<BlobRef>,
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct RuntimeCallInputUploadReservation {
    pub projection: RuntimeCallInputUploadProjection,
    pub inserted: bool,
}

#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
struct RuntimeCallInputUploadLedgerRow {
    upload_id: Uuid,
    parent_execution_attempt_id: Uuid,
    call_key: String,
    input_name: String,
    value_ref: Option<sqlx::types::Json<BlobRef>>,
    completed_at: Option<DateTime<Utc>>,
}

fn validate_runtime_call_input_upload_identity(
    parent_execution_attempt_id: Uuid,
    call_key: &str,
    input_name: &str,
) -> Result<(), StoreError> {
    athena_core_control::validate_runtime_call_key(call_key)
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    if input_name.is_empty() || input_name.trim() != input_name {
        return Err(StoreError::Validation(
            "runtime call input path must be non-empty without surrounding whitespace".to_string(),
        ));
    }
    if parent_execution_attempt_id.is_nil() {
        return Err(StoreError::Validation(
            "runtime call input upload requires a parent execution attempt".to_string(),
        ));
    }
    Ok(())
}

async fn ledger_row_tx(
    tx: &mut Transaction<'_, Postgres>,
    parent_execution_attempt_id: Uuid,
    call_key: &str,
    input_name: &str,
    upload_id: Option<Uuid>,
    for_update: bool,
) -> Result<Option<RuntimeCallInputUploadLedgerRow>, StoreError> {
    let row = if for_update {
        sqlx::query_as!(
            RuntimeCallInputUploadLedgerRow,
            r#"
            SELECT upload_id AS "upload_id!",
                   parent_execution_attempt_id AS "parent_execution_attempt_id!",
                   call_key AS "call_key!",
                   input_name AS "input_name!",
                   value_ref AS "value_ref: sqlx::types::Json<BlobRef>",
                   completed_at
            FROM runtime_call_input_uploads
            WHERE parent_execution_attempt_id = $1
              AND call_key = $2
              AND input_name = $3
              AND ($4::uuid IS NULL OR upload_id = $4)
            FOR UPDATE
            "#,
            parent_execution_attempt_id,
            call_key,
            input_name,
            upload_id,
        )
        .fetch_optional(&mut **tx)
        .await?
    } else {
        sqlx::query_as!(
            RuntimeCallInputUploadLedgerRow,
            r#"
            SELECT upload_id AS "upload_id!",
                   parent_execution_attempt_id AS "parent_execution_attempt_id!",
                   call_key AS "call_key!",
                   input_name AS "input_name!",
                   value_ref AS "value_ref: sqlx::types::Json<BlobRef>",
                   completed_at
            FROM runtime_call_input_uploads
            WHERE parent_execution_attempt_id = $1
              AND call_key = $2
              AND input_name = $3
              AND ($4::uuid IS NULL OR upload_id = $4)
            "#,
            parent_execution_attempt_id,
            call_key,
            input_name,
            upload_id,
        )
        .fetch_optional(&mut **tx)
        .await?
    };
    Ok(row)
}

fn projection_from_rows(
    ledger: RuntimeCallInputUploadLedgerRow,
    upload: ArtifactUploadSessionRow,
) -> RuntimeCallInputUploadProjection {
    RuntimeCallInputUploadProjection {
        upload,
        parent_execution_attempt_id: ledger.parent_execution_attempt_id,
        call_key: ledger.call_key,
        input_name: ledger.input_name,
        value_ref: ledger.value_ref.map(|value| value.0),
        completed_at: ledger.completed_at,
    }
}

async fn projection_from_ledger_tx(
    tx: &mut Transaction<'_, Postgres>,
    ledger: RuntimeCallInputUploadLedgerRow,
) -> Result<RuntimeCallInputUploadProjection, StoreError> {
    let upload = artifacts_write::lock_upload_session_tx(
        tx,
        ledger.upload_id,
        ArtifactUploadOwner::Attempt(ledger.parent_execution_attempt_id),
    )
    .await?
    .ok_or(StoreError::NotFound {
        entity: "ArtifactUpload",
        id: ledger.upload_id,
    })?;
    Ok(projection_from_rows(ledger, upload))
}

/// Reserve the attempt-owned blob and its runtime-call input owner atomically.
/// Replaying the same tuple and byte identity returns the original reservation.
pub async fn reserve_runtime_call_input_upload_tx(
    tx: &mut Transaction<'_, Postgres>,
    create: &RuntimeCallInputUploadCreate,
    storage_policy: StorageAdmissionPolicy,
) -> Result<RuntimeCallInputUploadReservation, StoreError> {
    validate_runtime_call_input_upload_identity(
        create.parent_execution_attempt_id,
        &create.call_key,
        &create.input_name,
    )?;
    if create.upload.owner != ArtifactUploadOwner::Attempt(create.parent_execution_attempt_id) {
        return Err(StoreError::Validation(
            "runtime call input upload must be owned by its parent attempt".to_string(),
        ));
    }

    if let Some(ledger) = ledger_row_tx(
        tx,
        create.parent_execution_attempt_id,
        &create.call_key,
        &create.input_name,
        None,
        true,
    )
    .await?
    {
        let projection = projection_from_ledger_tx(tx, ledger).await?;
        if !projection
            .upload
            .status
            .parse::<UploadStatus>()
            .is_ok_and(UploadStatus::is_active_reservation)
        {
            return Err(StoreError::Conflict(
                "runtime call input upload is no longer available".to_string(),
            ));
        }
        if projection.upload.lab_id != create.upload.lab_id
            || projection.upload.expected_content_hash != create.upload.content_hash
            || projection.upload.expected_size_bytes != create.upload.size_bytes
            || projection.upload.mime_type != create.upload.mime_type
        {
            return Err(StoreError::Conflict(format!(
                "runtime call input {:?}/{:?} was already reserved for different bytes",
                create.call_key, create.input_name
            )));
        }
        return Ok(RuntimeCallInputUploadReservation {
            projection,
            inserted: false,
        });
    }

    let upload =
        artifacts_write::reserve_upload_session_tx(tx, None, &create.upload, storage_policy)
            .await?;
    sqlx::query!(
        r#"
        INSERT INTO runtime_call_input_uploads (
            upload_id,
            parent_execution_attempt_id,
            call_key,
            input_name,
            created_at
        )
        VALUES ($1, $2, $3, $4, now())
        "#,
        upload.id,
        create.parent_execution_attempt_id,
        &create.call_key,
        &create.input_name,
    )
    .execute(&mut **tx)
    .await?;
    Ok(RuntimeCallInputUploadReservation {
        projection: RuntimeCallInputUploadProjection {
            upload,
            parent_execution_attempt_id: create.parent_execution_attempt_id,
            call_key: create.call_key.clone(),
            input_name: create.input_name.clone(),
            value_ref: None,
            completed_at: None,
        },
        inserted: true,
    })
}

pub async fn runtime_call_input_upload(
    pool: &PgPool,
    parent_execution_attempt_id: Uuid,
    call_key: &str,
    input_name: &str,
    upload_id: Uuid,
) -> Result<Option<RuntimeCallInputUploadProjection>, StoreError> {
    validate_runtime_call_input_upload_identity(parent_execution_attempt_id, call_key, input_name)?;
    let mut tx = pool.begin().await?;
    let projection = match ledger_row_tx(
        &mut tx,
        parent_execution_attempt_id,
        call_key,
        input_name,
        Some(upload_id),
        false,
    )
    .await?
    {
        Some(ledger) => Some(projection_from_ledger_tx(&mut tx, ledger).await?),
        None => None,
    };
    tx.commit().await?;
    Ok(projection)
}

fn validate_finalized_value_ref(
    projection: &RuntimeCallInputUploadProjection,
    reference: &BlobRef,
) -> Result<(), StoreError> {
    reference
        .validate("runtime call input upload")
        .map_err(StoreError::Validation)?;
    if reference.blob_id != projection.upload.id.to_string()
        || reference.content_digest != projection.upload.expected_content_hash
        || i64::try_from(reference.size_bytes).ok() != Some(projection.upload.expected_size_bytes)
        || reference.media_type != projection.upload.mime_type
    {
        return Err(StoreError::Conflict(
            "runtime call input reference does not match its upload reservation".into(),
        ));
    }
    Ok(())
}

/// Finalize one promoted upload into the dedicated input owner. This is the
/// only point that turns its managed bytes into a durable blob reference.
pub async fn finalize_runtime_call_input_upload_tx(
    tx: &mut Transaction<'_, Postgres>,
    parent_execution_attempt_id: Uuid,
    call_key: &str,
    input_name: &str,
    upload_id: Uuid,
    value_ref: &BlobRef,
) -> Result<BlobRef, StoreError> {
    validate_runtime_call_input_upload_identity(parent_execution_attempt_id, call_key, input_name)?;
    let observed_ledger = ledger_row_tx(
        tx,
        parent_execution_attempt_id,
        call_key,
        input_name,
        Some(upload_id),
        false,
    )
    .await?
    .ok_or(StoreError::NotFound {
        entity: "RuntimeCallInputUpload",
        id: upload_id,
    })?;
    let observed_upload = artifacts_write::observe_upload_session_tx(
        tx,
        upload_id,
        ArtifactUploadOwner::Attempt(parent_execution_attempt_id),
    )
    .await?
    .ok_or(StoreError::NotFound {
        entity: "ArtifactUpload",
        id: upload_id,
    })?;
    let observed_projection =
        projection_from_rows(observed_ledger.clone(), observed_upload.clone());
    validate_finalized_value_ref(&observed_projection, value_ref)?;

    let team_id = sqlx::query_scalar!(
        "SELECT team_id AS \"team_id!\" FROM labs WHERE id = $1 FOR KEY SHARE",
        observed_upload.lab_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "Lab",
        id: observed_upload.lab_id,
    })?;
    let _usage = lock_team_storage_usage_tx(tx, team_id).await?;
    acquire_storage_content_lease_tx(
        tx,
        StorageContentKind::ManagedArtifact,
        observed_upload.lab_id,
        &observed_upload.expected_content_hash,
    )
    .await?;

    let ledger = ledger_row_tx(
        tx,
        parent_execution_attempt_id,
        call_key,
        input_name,
        Some(upload_id),
        true,
    )
    .await?
    .ok_or_else(|| {
        StoreError::Conflict("Runtime call input upload changed during completion".to_string())
    })?;
    let upload = artifacts_write::lock_upload_session_tx(
        tx,
        upload_id,
        ArtifactUploadOwner::Attempt(parent_execution_attempt_id),
    )
    .await?
    .ok_or_else(|| {
        StoreError::Conflict("Runtime call input upload changed during completion".to_string())
    })?;
    if ledger != observed_ledger || upload != observed_upload {
        return Err(StoreError::Conflict(
            "Runtime call input upload changed during completion".to_string(),
        ));
    }
    let projection = projection_from_rows(ledger, upload);
    validate_finalized_value_ref(&projection, value_ref)?;

    if let Some(existing) = projection.value_ref.as_ref() {
        if projection.upload.status.parse::<UploadStatus>().ok() != Some(UploadStatus::Finalized)
            || projection.completed_at.is_none()
            || existing != value_ref
        {
            return Err(StoreError::Conflict(
                "runtime call input upload completion conflicts with its first completion"
                    .to_string(),
            ));
        }
        return Ok(existing.clone());
    }
    if projection.upload.status.parse::<UploadStatus>().ok() == Some(UploadStatus::Finalized) {
        return Err(StoreError::Conflict(
            "runtime call input upload was finalized by a different consumer".to_string(),
        ));
    }

    let guard = artifacts_write::lock_managed_upload_for_consumption_tx(
        tx,
        artifacts_write::ManagedArtifactUpload {
            upload_id,
            owner: ArtifactUploadOwner::Attempt(parent_execution_attempt_id),
        },
        projection.upload.lab_id,
        &projection.upload.expected_content_hash,
        projection.upload.expected_size_bytes,
    )
    .await?;
    artifacts_write::consume_managed_upload_reference_tx(tx, &guard).await?;
    let updated = sqlx::query!(
        r#"
        UPDATE runtime_call_input_uploads
        SET value_ref = $2, completed_at = now()
        WHERE upload_id = $1 AND value_ref IS NULL AND completed_at IS NULL
        "#,
        upload_id,
        sqlx::types::Json(value_ref) as _,
    )
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "runtime call input upload changed during completion".to_string(),
        ));
    }
    Ok(value_ref.clone())
}

/// Runtime-call creation uses this hook before accepting a concrete input.
pub async fn validate_finalized_runtime_call_input_upload_tx(
    tx: &mut Transaction<'_, Postgres>,
    parent_execution_attempt_id: Uuid,
    call_key: &str,
    input_name: &str,
    upload_id: Uuid,
    reference: &athena_core_control::logical_value::BlobRef,
) -> Result<(), StoreError> {
    validate_runtime_call_input_upload_identity(parent_execution_attempt_id, call_key, input_name)?;
    let ledger = ledger_row_tx(
        tx,
        parent_execution_attempt_id,
        call_key,
        input_name,
        Some(upload_id),
        true,
    )
    .await?
    .ok_or_else(|| {
        StoreError::Validation(format!(
            "runtime call input {:?}/{:?} has no finalized upload owned by this parent attempt",
            call_key, input_name
        ))
    })?;
    let projection = projection_from_ledger_tx(tx, ledger).await?;
    let stored = projection.value_ref.as_ref().ok_or_else(|| {
        StoreError::Validation("runtime call input upload has no finalized value".to_string())
    })?;
    validate_finalized_value_ref(&projection, stored)?;
    if projection.upload.status.parse::<UploadStatus>().ok() != Some(UploadStatus::Finalized)
        || projection.completed_at.is_none()
        || reference != stored
    {
        return Err(StoreError::Validation(format!(
            "runtime call input {call_key:?}/{input_name:?} upload is not finalized with the requested value",
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn finalized_projection(expected_size_bytes: i64) -> RuntimeCallInputUploadProjection {
        let attempt_id = Uuid::new_v4();
        RuntimeCallInputUploadProjection {
            upload: ArtifactUploadSessionRow {
                id: Uuid::new_v4(),
                lab_id: Uuid::new_v4(),
                expected_content_hash: "ab".repeat(32),
                expected_size_bytes,
                blob_key: "managed/blob".to_string(),
                staging_key: None,
                mime_type: None,
                status: "uploaded".to_string(),
                artifact_id: None,
                execution_output_id: None,
                created_at: Utc::now(),
                promotion_claim_id: None,
                promotion_claim_expires_at: None,
            },
            parent_execution_attempt_id: attempt_id,
            call_key: "child-1".to_string(),
            input_name: "dataset".to_string(),
            value_ref: None,
            completed_at: None,
        }
    }

    #[test]
    fn runtime_call_input_names_are_canonical() {
        let attempt_id = Uuid::new_v4();
        assert!(
            validate_runtime_call_input_upload_identity(attempt_id, "child-1", "dataset").is_ok()
        );
        for invalid in ["", " dataset", "dataset "] {
            assert!(
                validate_runtime_call_input_upload_identity(attempt_id, "child-1", invalid)
                    .is_err()
            );
        }
    }

    #[test]
    fn finalized_upload_matches_its_exact_reservation() {
        let projection = finalized_projection(0);
        let base = BlobRef {
            blob_id: projection.upload.id.to_string(),
            content_digest: projection.upload.expected_content_hash.clone(),
            size_bytes: 0,
            media_type: None,
            codec: Some("pickle".into()),
        };
        validate_finalized_value_ref(&projection, &base).unwrap();
        let mut wrong_size = base.clone();
        wrong_size.size_bytes = 1;
        let mut wrong_owner = base.clone();
        wrong_owner.blob_id = Uuid::new_v4().to_string();
        let mut wrong_media = base.clone();
        wrong_media.media_type = Some("application/json".into());
        let mut wrong_digest = base.clone();
        wrong_digest.content_digest = "cd".repeat(32);
        for invalid in [wrong_size, wrong_owner, wrong_media, wrong_digest] {
            assert!(matches!(
                validate_finalized_value_ref(&projection, &invalid),
                Err(StoreError::Conflict(_))
            ));
        }
        let mut encoded = serde_json::to_value(base).unwrap();
        encoded["size_bytes"] = serde_json::json!(-1);
        assert!(serde_json::from_value::<BlobRef>(encoded.clone()).is_err());
        encoded.as_object_mut().unwrap().remove("size_bytes");
        assert!(serde_json::from_value::<BlobRef>(encoded).is_err());
    }
}
