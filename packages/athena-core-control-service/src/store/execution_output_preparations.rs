use super::{
    artifacts_write::{self, ArtifactUploadOwner, ArtifactUploadSessionRow, UploadSessionCreate},
    storage_usage::StorageAdmissionPolicy,
    StoreError, UploadStatus,
};
use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionOutputPreparationKind {
    Value,
    Artifact,
}

impl ExecutionOutputPreparationKind {
    const fn wire(self) -> &'static str {
        match self {
            Self::Value => "value",
            Self::Artifact => "artifact",
        }
    }
}

#[derive(Debug, Clone)]
pub struct ExecutionOutputPreparationCreate {
    pub id: Uuid,
    pub execution_attempt_id: Uuid,
    pub dispatch_id: String,
    pub lab_id: Uuid,
    pub output_name: String,
    pub kind: ExecutionOutputPreparationKind,
    pub content_hash: String,
    pub size_bytes: i64,
    pub mime_type: Option<String>,
    pub codec: Option<String>,
    pub source_artifact_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct ExecutionOutputPreparationRow {
    pub id: Uuid,
    pub execution_attempt_id: Uuid,
    pub dispatch_id: String,
    pub output_name: String,
    pub output_kind: String,
    pub expected_content_hash: String,
    pub expected_size_bytes: i64,
    pub mime_type: Option<String>,
    pub codec: Option<String>,
    pub source_artifact_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct ExecutionOutputPreparationReservation {
    pub preparation: ExecutionOutputPreparationRow,
    pub upload: Option<ArtifactUploadSessionRow>,
    pub inserted: bool,
}

fn validate_create(create: &ExecutionOutputPreparationCreate) -> Result<(), StoreError> {
    if create.id.is_nil() || create.execution_attempt_id.is_nil() || create.lab_id.is_nil() {
        return Err(StoreError::Validation(
            "output preparation identities must be non-nil".to_string(),
        ));
    }
    if create.dispatch_id.trim().is_empty()
        || create.dispatch_id.trim() != create.dispatch_id
        || create.dispatch_id.len() > 255
    {
        return Err(StoreError::Validation(
            "output preparation dispatch must be 1-255 normalized bytes".to_string(),
        ));
    }
    if create.output_name.is_empty() || create.output_name.trim() != create.output_name {
        return Err(StoreError::Validation(
            "output preparation path must be non-empty and trimmed".to_string(),
        ));
    }
    if !athena_core_control::content_hash::is_content_hash(&create.content_hash) {
        return Err(StoreError::Validation(
            "output preparation hash must be lowercase sha256 hex".to_string(),
        ));
    }
    if create.size_bytes < 0 {
        return Err(StoreError::Validation(
            "output preparation size must be non-negative".to_string(),
        ));
    }
    for (field, value) in [
        ("mime_type", create.mime_type.as_deref()),
        ("codec", create.codec.as_deref()),
    ] {
        if value.is_some_and(|value| value.is_empty() || value.trim() != value || value.len() > 255)
        {
            return Err(StoreError::Validation(format!(
                "output preparation {field} must be 1-255 normalized bytes"
            )));
        }
    }
    if create.source_artifact_id.is_some() && create.kind != ExecutionOutputPreparationKind::Value {
        return Err(StoreError::Validation(
            "only value outputs may reuse artifact bytes".to_string(),
        ));
    }
    Ok(())
}

async fn lock_by_name_tx(
    tx: &mut Transaction<'_, Postgres>,
    execution_attempt_id: Uuid,
    dispatch_id: &str,
    output_name: &str,
) -> Result<Option<ExecutionOutputPreparationRow>, StoreError> {
    sqlx::query_as!(
        ExecutionOutputPreparationRow,
        r#"
        SELECT id, execution_attempt_id, dispatch_id, output_name, output_kind,
               expected_content_hash, expected_size_bytes, mime_type, codec,
               source_artifact_id, created_at
        FROM execution_output_preparations
        WHERE execution_attempt_id = $1 AND dispatch_id = $2 AND output_name = $3
        FOR UPDATE
        "#,
        execution_attempt_id,
        dispatch_id,
        output_name,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(StoreError::from)
}

fn matches_create(
    row: &ExecutionOutputPreparationRow,
    create: &ExecutionOutputPreparationCreate,
) -> bool {
    row.execution_attempt_id == create.execution_attempt_id
        && row.output_name == create.output_name
        && row.output_kind == create.kind.wire()
        && row.expected_content_hash == create.content_hash
        && row.expected_size_bytes == create.size_bytes
        && row.mime_type == create.mime_type
        && row.codec == create.codec
        && row.source_artifact_id == create.source_artifact_id
}

async fn matching_upload_tx(
    tx: &mut Transaction<'_, Postgres>,
    row: &ExecutionOutputPreparationRow,
    create: &ExecutionOutputPreparationCreate,
) -> Result<Option<ArtifactUploadSessionRow>, StoreError> {
    if row.source_artifact_id.is_some() {
        return Ok(None);
    }
    let upload = artifacts_write::lock_upload_session_tx(
        tx,
        row.id,
        ArtifactUploadOwner::Attempt(row.execution_attempt_id),
    )
    .await?
    .ok_or_else(|| {
        StoreError::Conflict("prepared output upload is no longer available".to_string())
    })?;
    if upload.lab_id != create.lab_id
        || upload.expected_content_hash != create.content_hash
        || upload.expected_size_bytes != create.size_bytes
        || upload.mime_type != create.mime_type
        || !upload
            .status
            .parse::<UploadStatus>()
            .is_ok_and(UploadStatus::is_active_reservation)
    {
        return Err(StoreError::Conflict(
            "prepared output upload no longer matches its reservation".to_string(),
        ));
    }
    Ok(Some(upload))
}

/// Atomically reserve one output preparation per logical attempt, dispatch, and path.
/// Exact replay returns the original authoritative upload identity; conflicting
/// reuse is rejected before any new upload is allocated.
pub async fn reserve_execution_output_preparation_tx(
    tx: &mut Transaction<'_, Postgres>,
    create: &ExecutionOutputPreparationCreate,
    storage_policy: StorageAdmissionPolicy,
) -> Result<ExecutionOutputPreparationReservation, StoreError> {
    validate_create(create)?;
    let replay_lock = format!(
        "execution-output-preparation:{}:{}:{}",
        create.execution_attempt_id, create.dispatch_id, create.output_name
    );
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        replay_lock,
    )
    .execute(&mut **tx)
    .await?;
    if let Some(preparation) = lock_by_name_tx(
        tx,
        create.execution_attempt_id,
        &create.dispatch_id,
        &create.output_name,
    )
    .await?
    {
        if !matches_create(&preparation, create) {
            return Err(StoreError::Conflict(format!(
                "output {:?} was already prepared with different content metadata",
                create.output_name
            )));
        }
        let upload = matching_upload_tx(tx, &preparation, create).await?;
        return Ok(ExecutionOutputPreparationReservation {
            preparation,
            upload,
            inserted: false,
        });
    }

    let upload = if create.source_artifact_id.is_none() {
        Some(
            artifacts_write::reserve_upload_session_tx(
                tx,
                None,
                &UploadSessionCreate {
                    upload_id: create.id,
                    lab_id: create.lab_id,
                    content_hash: create.content_hash.clone(),
                    size_bytes: create.size_bytes,
                    mime_type: create.mime_type.clone(),
                    owner: ArtifactUploadOwner::Attempt(create.execution_attempt_id),
                },
                storage_policy,
            )
            .await?,
        )
    } else {
        None
    };
    let preparation = sqlx::query_as!(
        ExecutionOutputPreparationRow,
        r#"
        INSERT INTO execution_output_preparations (
            id, execution_attempt_id, dispatch_id, output_name, output_kind,
            expected_content_hash, expected_size_bytes, mime_type, codec,
            source_artifact_id, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, now())
        RETURNING id, execution_attempt_id, dispatch_id, output_name, output_kind,
                  expected_content_hash, expected_size_bytes, mime_type, codec,
                  source_artifact_id, created_at
        "#,
        create.id,
        create.execution_attempt_id,
        &create.dispatch_id,
        &create.output_name,
        create.kind.wire(),
        &create.content_hash,
        create.size_bytes,
        create.mime_type.as_deref(),
        create.codec.as_deref(),
        create.source_artifact_id,
    )
    .fetch_one(&mut **tx)
    .await?;
    Ok(ExecutionOutputPreparationReservation {
        preparation,
        upload,
        inserted: true,
    })
}

pub async fn execution_output_preparation(
    pool: &PgPool,
    execution_attempt_id: Uuid,
    preparation_id: Uuid,
    dispatch_id: &str,
) -> Result<Option<ExecutionOutputPreparationRow>, StoreError> {
    sqlx::query_as!(
        ExecutionOutputPreparationRow,
        r#"
        SELECT id, execution_attempt_id, dispatch_id, output_name, output_kind,
               expected_content_hash, expected_size_bytes, mime_type, codec,
               source_artifact_id, created_at
        FROM execution_output_preparations
        WHERE id = $1 AND execution_attempt_id = $2 AND dispatch_id = $3
        "#,
        preparation_id,
        execution_attempt_id,
        dispatch_id,
    )
    .fetch_optional(pool)
    .await
    .map_err(StoreError::from)
}
