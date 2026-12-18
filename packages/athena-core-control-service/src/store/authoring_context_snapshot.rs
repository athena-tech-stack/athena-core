use super::*;
use athena_core_control::discovery_model::NativeDiscoverySnapshot;

pub(crate) struct CanonicalPublishedSnapshot {
    pub(crate) discovery_payload: serde_json::Value,
    pub(crate) manifest: serde_json::Value,
    pub(crate) sdk_versions: serde_json::Value,
    pub(crate) scan_errors: serde_json::Value,
}

/// Build the immutable, commit-derived discovery projection for a published
/// snapshot. Daemon-local transport details deliberately remain only in live
/// discovery: a snapshot can be created by any daemon and later executed on
/// any compatible runner.
pub(crate) fn canonical_published_snapshot_parts(
    snapshot: &NativeDiscoverySnapshot,
) -> Result<CanonicalPublishedSnapshot, StoreError> {
    snapshot.validate().map_err(StoreError::Validation)?;
    let canonical_discovery_payload = snapshot.to_storage_json().map_err(StoreError::Validation)?;
    let sdk_versions = serde_json::to_value(&snapshot.sdk_versions).map_err(|error| {
        StoreError::Validation(format!("failed to project discovery SDK versions: {error}"))
    })?;
    let scan_errors = serde_json::to_value(&snapshot.issues).map_err(|error| {
        StoreError::Validation(format!("failed to project discovery issues: {error}"))
    })?;
    // `manifest` remains a private persistence projection. Keeping it equal to
    // the admitted storage projection avoids a second semantic registry shape.
    let manifest = canonical_discovery_payload.clone();
    Ok(CanonicalPublishedSnapshot {
        discovery_payload: canonical_discovery_payload,
        manifest,
        sdk_versions,
        scan_errors,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::discovery_model::{BlockRegistry, REGISTRY_REVISION_V2};
    use std::collections::BTreeMap;

    #[test]
    fn published_snapshot_has_one_private_storage_projection() {
        let native = NativeDiscoverySnapshot::try_new(
            BlockRegistry::try_new(REGISTRY_REVISION_V2, Vec::new(), Vec::new()).expect("registry"),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            BTreeMap::new(),
        )
        .expect("native snapshot");
        let snapshot = canonical_published_snapshot_parts(&native).expect("canonical snapshot");

        assert_eq!(snapshot.discovery_payload, snapshot.manifest);
        assert_eq!(
            NativeDiscoverySnapshot::from_storage_json(&snapshot.discovery_payload)
                .expect("stored snapshot"),
            native
        );
        assert_eq!(snapshot.sdk_versions, serde_json::json!({}));
        assert_eq!(snapshot.scan_errors, serde_json::json!([]));
    }
}

/// Persist one immutable published discovery snapshot for `(lab_id, repo_id, commit_sha)`
/// without mutating `published_branch_heads`. Idempotent for identical content.
pub async fn publish_commit_snapshot(
    pool: &PgPool,
    lab_id: Uuid,
    repo_id: &str,
    commit_sha: &str,
    snapshot: &NativeDiscoverySnapshot,
) -> Result<(), StoreError> {
    let parts = canonical_published_snapshot_parts(snapshot)?;
    let mut tx = crate::store::begin_bounded_tx(pool).await?;
    insert_published_snapshot_once_tx(
        &mut tx,
        lab_id,
        repo_id,
        commit_sha,
        &parts.manifest,
        &parts.discovery_payload,
        &parts.sdk_versions,
        &parts.scan_errors,
        Utc::now(),
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn insert_published_snapshot_once_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    repo_id: &str,
    commit_sha: &str,
    manifest: &serde_json::Value,
    discovery_payload: &serde_json::Value,
    sdk_versions: &serde_json::Value,
    scan_errors: &serde_json::Value,
    now: DateTime<Utc>,
) -> Result<(), StoreError> {
    // Published snapshots own only (lab_id, repo_id, commit_sha) -> immutable
    // discovery projection. Transport artifacts such as code bundles and block
    // images are prepared independently and validated per node at launch/placement.
    let _admitted_snapshot = NativeDiscoverySnapshot::from_storage_json(discovery_payload)
        .map_err(StoreError::Validation)?;
    let inserted = sqlx::query!(
        r#"
        INSERT INTO published_snapshots (
            id, lab_id, repo_id, commit_sha, manifest, discovery_payload,
            sdk_versions, scan_errors, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        ON CONFLICT (lab_id, repo_id, commit_sha) DO NOTHING
        "#,
        Uuid::new_v4(),
        lab_id,
        repo_id,
        commit_sha,
        manifest,
        discovery_payload,
        sdk_versions,
        scan_errors,
        now,
    )
    .execute(&mut **tx)
    .await?;
    if inserted.rows_affected() == 0 {
        let existing = athena_core_control_service::query_as_checked!(
            (
                serde_json::Value,
                serde_json::Value,
                serde_json::Value,
                serde_json::Value,
            ),
            "SELECT manifest, discovery_payload, sdk_versions, scan_errors \
             FROM published_snapshots \
             WHERE lab_id = $1 AND repo_id = $2 AND commit_sha = $3 \
             FOR UPDATE",
            lab_id,
            repo_id,
            commit_sha
        )
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| {
            StoreError::Conflict(
                "published snapshot disappeared during idempotent finalization".to_string(),
            )
        })?;
        if existing.0 != *manifest
            || existing.1 != *discovery_payload
            || existing.2 != *sdk_versions
            || existing.3 != *scan_errors
        {
            return Err(StoreError::Conflict(
                "published snapshot already exists with different immutable content".to_string(),
            ));
        }
    }
    Ok(())
}

/// Advance a lab-scoped published branch pointer only from the head observed
/// when Git publication was claimed. The target itself is also accepted so a
/// lost-response retry can finish idempotently.
///
/// The expected-head predicate belongs to the atomic write itself: a
/// conditional `UPDATE` when the claimed row existed, or the `ON CONFLICT`
/// clause for a first publication. PostgreSQL evaluates either path while
/// holding the branch-row lock, so a competing write cannot create a
/// check/write race.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn compare_and_set_published_branch_head_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    repo_id: &str,
    branch_name: &str,
    expected_head_sha: Option<&str>,
    target_head_sha: &str,
    now: DateTime<Utc>,
) -> Result<(), StoreError> {
    let result = if let Some(expected_head_sha) = expected_head_sha {
        // A claimed prior head proves that the branch row existed. Its
        // disappearance is a concurrent change, not permission to recreate it.
        sqlx::query!(
            "UPDATE published_branch_heads \
             SET commit_sha = $5, updated_at = $6 \
             WHERE lab_id = $1 AND repo_id = $2 AND branch_name = $3 \
               AND (commit_sha = $4 OR commit_sha = $5)",
            lab_id,
            repo_id,
            branch_name,
            expected_head_sha,
            target_head_sha,
            now
        )
        .execute(&mut **tx)
        .await?
    } else {
        // No prior head means the branch must still be absent. A row already at
        // the target is the sole idempotent lost-response exception.
        sqlx::query!(
            "INSERT INTO published_branch_heads \
                 (id, lab_id, repo_id, branch_name, commit_sha, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6) \
             ON CONFLICT (lab_id, repo_id, branch_name) DO UPDATE SET \
                 commit_sha = EXCLUDED.commit_sha, updated_at = EXCLUDED.updated_at \
             WHERE published_branch_heads.commit_sha = EXCLUDED.commit_sha",
            Uuid::new_v4(),
            lab_id,
            repo_id,
            branch_name,
            target_head_sha,
            now
        )
        .execute(&mut **tx)
        .await?
    };
    if result.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "published branch head advanced while publication was in flight".to_string(),
        ));
    }
    Ok(())
}
