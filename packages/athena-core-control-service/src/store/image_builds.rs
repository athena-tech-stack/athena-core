//! Durable image build receipts and the current image catalog share one owner.
use super::{session_attachment_mutations::AttachmentMutationClaim, StoreError};
use athena_core_control::FailureCertainty;
use athena_proto::runtime::endpoint::v1::ImageBuildResult;
use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ImageVersionRow {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub repo_url: String,
    pub commit_sha: Option<String>,
    pub is_dirty: bool,
    pub image_spec_hash: String,
    pub fingerprint_mode: String,
    pub image_fingerprint: String,
    pub platform: String,
    pub image_spec: Value,
    pub image_uri: String,
    pub image_digest: String,
    pub created_by: Option<Uuid>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ImageBuildRow {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub repo_url: String,
    pub commit_sha: Option<String>,
    pub is_dirty: bool,
    pub image_spec_hash: String,
    pub fingerprint_mode: String,
    pub image_fingerprint: String,
    pub platform: String,
    pub image_spec: Value,
    pub image_uri: Option<String>,
    pub status: String,
    pub created_by: Option<Uuid>,
    pub image_digest: Option<String>,
    pub mutation_claim_id: Option<Uuid>,
    pub mutation_claim_token: Option<Uuid>,
    pub log_summary: Option<String>,
    pub error_message: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
}

pub struct NewImageBuild<'a> {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub user_id: Uuid,
    pub repo_url: &'a str,
    pub commit_sha: Option<&'a str>,
    pub is_dirty: bool,
    pub image_spec_hash: &'a str,
    pub fingerprint_mode: &'a str,
    pub image_fingerprint: &'a str,
    pub platform: &'a str,
    pub image_spec: &'a Value,
    pub image_uri: &'a str,
    pub claim: Option<AttachmentMutationClaim>,
}

pub async fn insert_build_tx(
    tx: &mut Transaction<'_, Postgres>,
    input: NewImageBuild<'_>,
) -> Result<ImageBuildRow, StoreError> {
    let NewImageBuild {
        id: build_id,
        lab_id,
        user_id,
        repo_url,
        commit_sha,
        is_dirty,
        image_spec_hash: hash,
        fingerprint_mode: mode,
        image_fingerprint: fingerprint,
        platform,
        image_spec: spec,
        image_uri,
        claim,
    } = input;
    let row = crate::query_as_checked!(
        ImageBuildRow,
        "INSERT INTO image_builds \
         (id, lab_id, repo_url, commit_sha, is_dirty, image_spec_hash, fingerprint_mode, image_fingerprint, \
          platform, image_spec, image_uri, status, created_by, mutation_claim_id, mutation_claim_token, started_at) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'running',$12,$13,$14,now()) \
         RETURNING id, lab_id, repo_url, commit_sha, is_dirty, image_spec_hash, fingerprint_mode, image_fingerprint, \
         platform, image_spec, image_uri, status, created_by, image_digest, mutation_claim_id, mutation_claim_token, log_summary, error_message, created_at, started_at, completed_at",
        build_id,
        lab_id,
        repo_url,
        commit_sha,
        is_dirty,
        hash,
        mode,
        fingerprint,
        platform,
        spec,
        image_uri,
        user_id,
        claim.map(|claim| claim.id),
        claim.map(|claim| claim.claim_token),
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(StoreError::from)?;
    Ok(row)
}

pub enum CompletedImage<'a> {
    Built(&'a ImageBuildResult),
    Reused(&'a ImageVersionRow),
}

/// The existing finalization transaction owns both the immutable build result
/// and (for a new build) replacement of the single current fingerprint mapping.
pub async fn complete_build_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    build: &ImageBuildRow,
    completion: CompletedImage<'_>,
) -> Result<ImageBuildRow, StoreError> {
    let (uri, digest, log) = match &completion {
        CompletedImage::Built(result) => (
            &result.image_uri,
            &result.image_digest,
            result.log_summary.as_str(),
        ),
        CompletedImage::Reused(version) => {
            if (
                version.lab_id,
                &version.repo_url,
                &version.image_spec_hash,
                &version.fingerprint_mode,
                &version.image_fingerprint,
                &version.platform,
            ) != (
                build.lab_id,
                &build.repo_url,
                &build.image_spec_hash,
                &build.fingerprint_mode,
                &build.image_fingerprint,
                &build.platform,
            ) {
                return Err(StoreError::Conflict(
                    "Reused image does not match the build fingerprint".to_owned(),
                ));
            }
            (
                &version.image_uri,
                &version.image_digest,
                "Reused registered image version",
            )
        }
    };
    if build.image_uri.as_ref() != Some(uri) {
        return Err(StoreError::Conflict(
            "Image result destination does not match the build".to_owned(),
        ));
    }
    if !matches!(build.status.as_str(), "running" | "unknown") {
        if build.status == "succeeded" && build.image_digest.as_ref() == Some(digest) {
            return Ok(build.clone());
        }
        return Err(StoreError::Conflict(
            "Image build already has a different terminal result".to_owned(),
        ));
    }
    if matches!(completion, CompletedImage::Built(_)) {
        sqlx::query!(
            "INSERT INTO image_versions \
             (id, lab_id, repo_url, commit_sha, is_dirty, image_spec_hash, fingerprint_mode, image_fingerprint, \
              platform, image_spec, image_uri, image_digest, created_by) \
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) \
             ON CONFLICT (lab_id,repo_url,image_spec_hash,fingerprint_mode,image_fingerprint,platform) \
             DO UPDATE SET image_uri=EXCLUDED.image_uri, image_digest=EXCLUDED.image_digest, \
                 commit_sha=EXCLUDED.commit_sha, is_dirty=EXCLUDED.is_dirty, \
                 created_by=EXCLUDED.created_by, created_at=EXCLUDED.created_at",
            Uuid::new_v4(), build.lab_id, &build.repo_url, build.commit_sha.as_deref(), build.is_dirty,
            &build.image_spec_hash, &build.fingerprint_mode, &build.image_fingerprint,
            &build.platform, &build.image_spec, uri, digest, build.created_by,
        ).execute(&mut **tx).await.map_err(StoreError::from)?;
    }
    crate::query_as_checked!(
        ImageBuildRow,
        "UPDATE image_builds SET status='succeeded',image_digest=$2,error_message=NULL,log_summary=$3,completed_at=now() \
         WHERE id=$1 AND status IN ('running','unknown') \
         RETURNING id,lab_id,repo_url,commit_sha,is_dirty,image_spec_hash,fingerprint_mode,image_fingerprint, \
                   platform,image_spec,image_uri,status,created_by,image_digest,mutation_claim_id,mutation_claim_token,log_summary,error_message,created_at,started_at,completed_at",
        build.id, digest, log,
    ).fetch_one(&mut **tx).await.map_err(StoreError::from)
}

pub async fn lock_image_build(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    build_id: Uuid,
) -> Result<Option<ImageBuildRow>, StoreError> {
    crate::query_as_checked!(
        ImageBuildRow,
        "SELECT id,lab_id,repo_url,commit_sha,is_dirty,image_spec_hash,fingerprint_mode,image_fingerprint, \
                platform,image_spec,image_uri,status,created_by,image_digest,mutation_claim_id,mutation_claim_token,log_summary,error_message,created_at,started_at,completed_at \
         FROM image_builds WHERE id=$1 FOR UPDATE",
        build_id,
    ).fetch_optional(&mut **tx).await.map_err(StoreError::from)
}

pub async fn load_image_build(
    pool: &PgPool,
    image_build_id: Uuid,
) -> Result<Option<ImageBuildRow>, StoreError> {
    crate::query_as_checked!(
        ImageBuildRow,
        "SELECT id, lab_id, repo_url, commit_sha, is_dirty, image_spec_hash, fingerprint_mode, \
         image_fingerprint, platform, image_spec, image_uri, status, created_by, image_digest, mutation_claim_id, mutation_claim_token, \
         log_summary, error_message, created_at, started_at, completed_at FROM image_builds WHERE id = $1",
        image_build_id,
    )
    .fetch_optional(pool)
    .await
    .map_err(StoreError::from)
}

pub async fn find_image_version(
    pool: &PgPool,
    lab_id: Uuid,
    repo_url: &str,
    hash: &str,
    mode: &str,
    fingerprint: &str,
    platform: &str,
) -> Result<Option<ImageVersionRow>, StoreError> {
    crate::query_as_checked!(
        ImageVersionRow,
        "SELECT id, lab_id, repo_url, commit_sha, is_dirty, image_spec_hash, fingerprint_mode, \
         image_fingerprint, platform, image_spec, image_uri, image_digest, created_by, created_at \
         FROM image_versions WHERE lab_id = $1 AND repo_url = $2 AND image_spec_hash = $3 \
         AND fingerprint_mode = $4 AND image_fingerprint = $5 AND platform = $6",
        lab_id,
        repo_url,
        hash,
        mode,
        fingerprint,
        platform,
    )
    .fetch_optional(pool)
    .await
    .map_err(StoreError::from)
}

pub async fn captured_claim(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    build: &ImageBuildRow,
) -> Result<Option<AttachmentMutationClaim>, StoreError> {
    let missing =
        || StoreError::Conflict("Captured image build authority is no longer available".to_owned());
    let Some(id) = build.mutation_claim_id else {
        return if build.mutation_claim_token.is_some() {
            Err(missing())
        } else {
            Ok(None)
        };
    };
    let row = sqlx::query!(
        "SELECT id, claim_token, session_id, attachment_id, user_id, authoring_context_id \
         FROM session_attachment_mutation_claims WHERE id=$1 AND claim_token=$2",
        id,
        build.mutation_claim_token,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(StoreError::from)?;
    let row = row.ok_or_else(missing)?;
    if row.user_id != build.created_by {
        return Err(missing());
    }
    Ok(Some(AttachmentMutationClaim {
        id: row.id,
        claim_token: row.claim_token,
        session_id: row.session_id.ok_or_else(missing)?,
        attachment_id: row.attachment_id.ok_or_else(missing)?,
        user_id: row.user_id.ok_or_else(missing)?,
        authoring_context_id: row.authoring_context_id,
    }))
}

async fn release_captured_claim(
    tx: &mut Transaction<'_, Postgres>,
    build: &ImageBuildRow,
) -> Result<(), StoreError> {
    let claim = match captured_claim(tx, build).await {
        Ok(claim) => claim,
        Err(StoreError::Conflict(_)) => return Ok(()),
        Err(error) => return Err(error),
    };
    if let Some(claim) = claim {
        match super::session_attachment_mutations::abandon_attachment_mutation_claim_tx(tx, claim)
            .await
        {
            Ok(())
            | Err(
                StoreError::NotFound { .. } | StoreError::Conflict(_) | StoreError::Forbidden(_),
            ) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

pub async fn fail_build_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    build: &ImageBuildRow,
    message: &str,
    certainty: FailureCertainty,
    verified_output: Option<&ImageBuildResult>,
) -> Result<ImageBuildRow, StoreError> {
    if build.status == "unknown"
        && certainty == FailureCertainty::Unknown
        && build.error_message.as_deref() == Some(message)
    {
        return Ok(build.clone());
    }
    release_captured_claim(tx, build).await?;
    let status = if certainty == FailureCertainty::Unknown {
        "unknown"
    } else {
        "failed"
    };
    crate::query_as_checked!(
        ImageBuildRow,
        "UPDATE image_builds SET status=$2::varchar,error_message=$3,image_digest=$4,log_summary=$5, \
             completed_at=CASE WHEN $2='failed' THEN now() ELSE NULL END \
         WHERE id=$1 AND status IN ('running','unknown') \
         RETURNING id,lab_id,repo_url,commit_sha,is_dirty,image_spec_hash,fingerprint_mode,image_fingerprint, \
           platform,image_spec,image_uri,status,created_by,image_digest,mutation_claim_id,mutation_claim_token,log_summary,error_message,created_at,started_at,completed_at",
        build.id, status, message, verified_output.map(|output| output.image_digest.as_str()),
        verified_output.map(|output| output.log_summary.as_str()),
    ).fetch_one(&mut **tx).await.map_err(StoreError::from)
}

#[derive(sqlx::FromRow)]
pub struct ImageBuildRecoveryCandidate {
    pub id: Uuid,
    pub status: String,
}

pub async fn recovery_candidates(
    pool: &PgPool,
    cutoff: DateTime<Utc>,
) -> Result<Vec<ImageBuildRecoveryCandidate>, StoreError> {
    sqlx::query_as!(
        ImageBuildRecoveryCandidate,
        "SELECT build.id, build.status \
         FROM image_builds build LEFT JOIN compute_endpoint_outbound_commands command ON command.id=build.id \
         WHERE (build.status IN ('running','unknown') AND command.result_proto IS NOT NULL) \
            OR (build.status='running' AND build.started_at < $1 \
                AND NOT EXISTS (SELECT 1 FROM session_attachment_mutation_claims claim \
                    WHERE claim.id=build.mutation_claim_id AND claim.status='active' AND claim.lease_expires_at>now()) \
                AND (command.id IS NULL OR command.expires_at<=now())) \
         ORDER BY build.created_at, build.id",
        cutoff,
    ).fetch_all(pool).await.map_err(StoreError::from)
}
