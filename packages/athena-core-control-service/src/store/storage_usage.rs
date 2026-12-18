//! Canonical serialization, quota projection, and accounting for team-owned
//! durable storage.

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::BTreeMap;
use uuid::Uuid;

use super::StoreError;

/// The edition-owned storage policy supplied to the exact-byte admission
/// boundary. Core storage owns the projection and serialization; the caller
/// owns whether exceeding the configured limit is forbidden or metered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageAdmissionEnforcement {
    HardCap,
    MeteredOverage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageAdmissionPolicy {
    limit_bytes: i64,
    enforcement: StorageAdmissionEnforcement,
}

impl StorageAdmissionPolicy {
    pub fn new(
        limit_bytes: i64,
        enforcement: StorageAdmissionEnforcement,
    ) -> Result<Self, StoreError> {
        if limit_bytes < 0 {
            return Err(StoreError::Validation(
                "storage limit must be non-negative".to_string(),
            ));
        }
        Ok(Self {
            limit_bytes,
            enforcement,
        })
    }

    pub fn hard_cap(limit_bytes: i64) -> Result<Self, StoreError> {
        Self::new(limit_bytes, StorageAdmissionEnforcement::HardCap)
    }

    pub fn metered_overage(limit_bytes: i64) -> Result<Self, StoreError> {
        Self::new(limit_bytes, StorageAdmissionEnforcement::MeteredOverage)
    }

    pub const fn limit_bytes(self) -> i64 {
        self.limit_bytes
    }

    pub const fn enforcement(self) -> StorageAdmissionEnforcement {
        self.enforcement
    }
}

/// Physical content namespaces whose lifecycle is serialized across every
/// control-api process. The role is part of the key because code bundles and
/// managed artifacts live in distinct stores even when their digests match.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum StorageContentKind {
    ManagedArtifact,
    CodeBundle,
    InspectorBundle,
}

impl StorageContentKind {
    const fn key_prefix(self) -> &'static str {
        match self {
            Self::ManagedArtifact => "managed-artifact",
            Self::CodeBundle => "code-bundle",
            Self::InspectorBundle => "inspector-bundle",
        }
    }

    const fn store_role(self) -> &'static str {
        match self {
            Self::ManagedArtifact => "managed_artifact",
            Self::CodeBundle => "code_bundle",
            Self::InspectorBundle => "inspector_bundle",
        }
    }

    fn from_store_role(value: &str) -> Result<Self, StoreError> {
        match value {
            "managed_artifact" => Ok(Self::ManagedArtifact),
            "code_bundle" => Ok(Self::CodeBundle),
            "inspector_bundle" => Ok(Self::InspectorBundle),
            _ => Err(StoreError::Internal(format!(
                "managed storage deletion has invalid store role '{value}'"
            ))),
        }
    }
}

/// One durable remote-delete obligation claimed by the maintenance owner.
/// Team and Lab identifiers are immutable snapshots rather than foreign keys,
/// so the obligation survives deletion of the relational ownership graph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedStorageDeletionClaim {
    pub id: Uuid,
    pub team_id: Uuid,
    pub lab_id: Uuid,
    pub store_role: StorageContentKind,
    pub object_key: String,
    pub accounted_bytes: i64,
    claim_id: Uuid,
}

/// Acquire the cluster-wide lifecycle lease for one content-addressed object.
///
/// Every writer, promoter, and sweeper follows this lock order:
///
/// 1. an owning domain fence (run/attempt) when the command needs one;
/// 2. the owning team's `team_storage_usage` row;
/// 3. all `(store role, lab, content hash)` advisory leases needed by the
///    command, acquired in sorted key order;
/// 4. upload-session rows;
/// 5. durable content-identity and projection rows.
///
/// Remote I/O never runs while this transaction is open. A short leased
/// transaction first records a durable `promoting`/cleanup claim; remote work
/// follows; a second leased transaction revalidates and commits ownership.
pub async fn acquire_storage_content_lease_tx(
    tx: &mut Transaction<'_, Postgres>,
    kind: StorageContentKind,
    lab_id: Uuid,
    content_hash: &str,
) -> Result<(), StoreError> {
    let lease_key = format!("{}:{lab_id}:{content_hash}", kind.key_prefix());
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        lease_key,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Acquire several content leases in the one canonical order. The caller must
/// already hold the owning team's storage-usage row. Sorting and deduping here
/// makes bulk output/run release safe against another transaction touching
/// the same identities in a different input order.
pub async fn acquire_storage_content_leases_tx(
    tx: &mut Transaction<'_, Postgres>,
    identities: impl IntoIterator<Item = (StorageContentKind, Uuid, String)>,
) -> Result<(), StoreError> {
    let mut identities = identities.into_iter().collect::<Vec<_>>();
    identities.sort_by(|left, right| {
        (left.0.key_prefix(), left.1, left.2.as_str()).cmp(&(
            right.0.key_prefix(),
            right.1,
            right.2.as_str(),
        ))
    });
    identities.dedup();
    for (kind, lab_id, content_hash) in identities {
        acquire_storage_content_lease_tx(tx, kind, lab_id, &content_hash).await?;
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TeamStorageUsageLock {
    team_id: Uuid,
    managed_blob_bytes: i64,
}

impl TeamStorageUsageLock {
    pub const fn team_id(self) -> Uuid {
        self.team_id
    }
}

/// Serialize every quota-bearing storage transition for one team.
pub async fn lock_team_storage_usage_tx(
    tx: &mut Transaction<'_, Postgres>,
    team_id: Uuid,
) -> Result<TeamStorageUsageLock, StoreError> {
    let managed_blob_bytes = sqlx::query_scalar!(
        r#"
        SELECT managed_blob_bytes AS "managed_blob_bytes!"
        FROM team_storage_usage
        WHERE team_id = $1
        FOR UPDATE
        "#,
        team_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| {
        StoreError::Internal(format!(
            "team {team_id} is missing its canonical storage usage row"
        ))
    })?;
    Ok(TeamStorageUsageLock {
        team_id,
        managed_blob_bytes,
    })
}

/// Lock a set of team storage rows in canonical team-id order. Bulk storage
/// transitions use this before acquiring any content leases, while retaining
/// their own domain and response ordering.
pub async fn lock_team_storage_usages_tx(
    tx: &mut Transaction<'_, Postgres>,
    team_ids: impl IntoIterator<Item = Uuid>,
) -> Result<Vec<TeamStorageUsageLock>, StoreError> {
    let mut team_ids = team_ids.into_iter().collect::<Vec<_>>();
    team_ids.sort();
    team_ids.dedup();

    let mut usages = Vec::with_capacity(team_ids.len());
    for team_id in team_ids {
        usages.push(lock_team_storage_usage_tx(tx, team_id).await?);
    }
    Ok(usages)
}

/// Return active, not-yet-accounted upload reservations while `usage` remains
/// held. Reservations are content-addressed within each physical store role:
/// repeated sessions for one `(role, lab, hash)` reserve bytes once, and a
/// durable content identity makes the corresponding reservation zero.
pub async fn active_storage_reservation_bytes_tx(
    tx: &mut Transaction<'_, Postgres>,
    usage: &TeamStorageUsageLock,
) -> Result<i64, StoreError> {
    sqlx::query_scalar!(
        r#"
        SELECT COALESCE(SUM(reservation.expected_size_bytes), 0)::bigint AS "reserved_bytes!"
        FROM (
            SELECT MAX(au.expected_size_bytes) AS expected_size_bytes
            FROM artifact_uploads au
            JOIN labs l ON l.id = au.lab_id
            WHERE l.team_id = $1
              AND au.status IN ('pending', 'promoting', 'uploaded', 'reused', 'abandoning')
              AND NOT EXISTS (
                  SELECT 1 FROM managed_artifact_blobs blob
                  WHERE blob.lab_id = au.lab_id
                    AND blob.content_hash = au.expected_content_hash
              )
            GROUP BY au.lab_id, au.expected_content_hash
            UNION ALL
            SELECT MAX(cbu.expected_size_bytes) AS expected_size_bytes
            FROM code_bundle_uploads cbu
            JOIN labs l ON l.id = cbu.lab_id
            WHERE l.team_id = $1
              AND cbu.status IN ('pending', 'promoting', 'abandoning')
              AND NOT EXISTS (
                  SELECT 1 FROM code_bundles cb
                  WHERE cb.lab_id = cbu.lab_id
                    AND cb.content_hash = cbu.expected_content_hash
              )
            GROUP BY cbu.lab_id, cbu.expected_content_hash
            UNION ALL
            SELECT ib.size_bytes AS expected_size_bytes
            FROM inspector_bundles ib JOIN labs l ON l.id = ib.lab_id
            WHERE l.team_id = $1 AND NOT ib.accounted
        ) reservation
        "#,
        usage.team_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(Into::into)
}

/// Check the post-transition storage projection while `usage` remains held.
pub async fn enforce_team_storage_capacity_tx(
    tx: &mut Transaction<'_, Postgres>,
    usage: &TeamStorageUsageLock,
    policy: StorageAdmissionPolicy,
    additional_bytes: i64,
) -> Result<(), StoreError> {
    let active_reservation_bytes = active_storage_reservation_bytes_tx(tx, usage).await?;
    if usage.managed_blob_bytes < 0 || active_reservation_bytes < 0 || additional_bytes < 0 {
        return Err(StoreError::Conflict(
            "Managed storage accounting cannot be negative".to_string(),
        ));
    }
    let projected_bytes = usage
        .managed_blob_bytes
        .checked_add(active_reservation_bytes)
        .and_then(|bytes| bytes.checked_add(additional_bytes))
        .ok_or_else(|| StoreError::Conflict("Managed storage accounting overflowed".to_string()))?;
    if projected_bytes > policy.limit_bytes()
        && policy.enforcement() == StorageAdmissionEnforcement::HardCap
    {
        return Err(StoreError::Forbidden(
            "Delete old runs to free space or ask the deployment admin to raise the storage quota."
                .to_string(),
        ));
    }
    Ok(())
}

/// Apply a managed-content accounting delta while the team's usage lock is
/// held by the caller.
pub async fn adjust_team_managed_blob_bytes_tx(
    tx: &mut Transaction<'_, Postgres>,
    usage: &TeamStorageUsageLock,
    delta: i64,
) -> Result<(), StoreError> {
    let updated = sqlx::query!(
        r#"
        UPDATE team_storage_usage
        SET managed_blob_bytes = managed_blob_bytes + $2,
            updated_at = now()
        WHERE team_id = $1
          AND managed_blob_bytes + $2 >= 0
        "#,
        usage.team_id,
        delta,
    )
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Managed storage accounting cannot become negative".to_string(),
        ));
    }
    Ok(())
}

fn add_deletion_object(
    objects: &mut BTreeMap<(StorageContentKind, String), i64>,
    store_role: StorageContentKind,
    object_key: String,
    accounted_bytes: i64,
) -> Result<(), StoreError> {
    if object_key.is_empty() {
        return Err(StoreError::Conflict(
            "Managed storage object key cannot be empty".to_string(),
        ));
    }
    if accounted_bytes < 0 {
        return Err(StoreError::Conflict(
            "Managed storage accounting cannot be negative".to_string(),
        ));
    }
    let current = objects.entry((store_role, object_key)).or_default();
    *current = current
        .checked_add(accounted_bytes)
        .ok_or_else(|| StoreError::Conflict("Managed storage accounting overflowed".to_string()))?;
    Ok(())
}

/// Capture every remote object reachable from a Lab before the Lab cascade
/// erases its storage rows. The caller holds the Lab deletion fence and the
/// owning team's storage row, so the inventory and its accounted bytes are a
/// stable snapshot. Accounting remains charged until maintenance confirms the
/// corresponding remote object is absent.
pub async fn enqueue_lab_managed_storage_deletions_tx(
    tx: &mut Transaction<'_, Postgres>,
    usage: &TeamStorageUsageLock,
    lab_id: Uuid,
    not_before: DateTime<Utc>,
) -> Result<u64, StoreError> {
    let managed_artifacts = sqlx::query!(
        r#"
        SELECT content_hash AS "content_hash!", size_bytes AS "size_bytes!"
        FROM managed_artifact_blobs
        WHERE lab_id = $1
        ORDER BY content_hash
        "#,
        lab_id,
    )
    .fetch_all(&mut **tx)
    .await?;
    let code_bundle_rows = sqlx::query!(
        r#"
        SELECT content_hash AS "content_hash!", storage_key AS "storage_key!",
               size_bytes AS "size_bytes!"
        FROM code_bundles
        WHERE lab_id = $1
        ORDER BY content_hash, id
        "#,
        lab_id,
    )
    .fetch_all(&mut **tx)
    .await?;

    let mut code_bundles = BTreeMap::<String, (String, i64)>::new();
    for row in code_bundle_rows {
        match code_bundles.get(&row.content_hash) {
            Some((storage_key, size_bytes))
                if storage_key != &row.storage_key || *size_bytes != row.size_bytes =>
            {
                return Err(StoreError::Conflict(
                    "Code bundle content rows have conflicting physical identity".to_string(),
                ));
            }
            Some(_) => {}
            None => {
                code_bundles.insert(row.content_hash, (row.storage_key, row.size_bytes));
            }
        }
    }

    let inspector_bundles = sqlx::query!("SELECT revision, storage_key, size_bytes, accounted, upload_expires_at, lease_expires_at FROM inspector_bundles WHERE lab_id = $1 ORDER BY revision", lab_id).fetch_all(&mut **tx).await?;
    let not_before = inspector_bundles.iter().fold(not_before, |cutoff, bundle| {
        cutoff
            .max(bundle.upload_expires_at)
            .max(bundle.lease_expires_at.unwrap_or(cutoff))
    });
    acquire_storage_content_leases_tx(
        tx,
        managed_artifacts
            .iter()
            .map(|row| {
                (
                    StorageContentKind::ManagedArtifact,
                    lab_id,
                    row.content_hash.clone(),
                )
            })
            .chain(
                code_bundles.keys().map(|content_hash| {
                    (StorageContentKind::CodeBundle, lab_id, content_hash.clone())
                }),
            )
            .chain(inspector_bundles.iter().map(|bundle| {
                (
                    StorageContentKind::InspectorBundle,
                    lab_id,
                    bundle.revision.clone(),
                )
            })),
    )
    .await?;

    let artifact_uploads = sqlx::query!(
        r#"
        SELECT blob_key AS "blob_key!", staging_key
        FROM artifact_uploads
        WHERE lab_id = $1
        ORDER BY id
        "#,
        lab_id,
    )
    .fetch_all(&mut **tx)
    .await?;
    let code_bundle_uploads = sqlx::query!(
        r#"
        SELECT storage_key AS "storage_key!", staging_key
        FROM code_bundle_uploads
        WHERE lab_id = $1
        ORDER BY id
        "#,
        lab_id,
    )
    .fetch_all(&mut **tx)
    .await?;

    let mut objects = BTreeMap::new();
    for row in managed_artifacts {
        add_deletion_object(
            &mut objects,
            StorageContentKind::ManagedArtifact,
            athena_data_plane::managed_blob_key(&lab_id.to_string(), &row.content_hash),
            row.size_bytes,
        )?;
    }
    for (_content_hash, (storage_key, size_bytes)) in code_bundles {
        add_deletion_object(
            &mut objects,
            StorageContentKind::CodeBundle,
            storage_key,
            size_bytes,
        )?;
    }
    for row in artifact_uploads {
        add_deletion_object(
            &mut objects,
            StorageContentKind::ManagedArtifact,
            row.blob_key,
            0,
        )?;
        if let Some(staging_key) = row.staging_key {
            add_deletion_object(
                &mut objects,
                StorageContentKind::ManagedArtifact,
                staging_key,
                0,
            )?;
        }
    }
    for row in code_bundle_uploads {
        add_deletion_object(
            &mut objects,
            StorageContentKind::CodeBundle,
            row.storage_key,
            0,
        )?;
        if let Some(staging_key) = row.staging_key {
            add_deletion_object(&mut objects, StorageContentKind::CodeBundle, staging_key, 0)?;
        }
    }

    for bundle in inspector_bundles {
        add_deletion_object(
            &mut objects,
            StorageContentKind::InspectorBundle,
            bundle.storage_key,
            if bundle.accounted {
                bundle.size_bytes
            } else {
                0
            },
        )?;
    }
    if objects.is_empty() {
        return Ok(0);
    }

    let object_count = objects.len() as u64;
    let ids = (0..objects.len())
        .map(|_| Uuid::new_v4())
        .collect::<Vec<_>>();
    let team_ids = vec![usage.team_id; objects.len()];
    let lab_ids = vec![lab_id; objects.len()];
    let store_roles = objects
        .keys()
        .map(|(role, _)| role.store_role().to_string())
        .collect::<Vec<_>>();
    let object_keys = objects
        .keys()
        .map(|(_, key)| key.clone())
        .collect::<Vec<_>>();
    let accounted_bytes = objects.values().copied().collect::<Vec<_>>();
    sqlx::query!(
        r#"
        INSERT INTO managed_storage_deletions
            (id, team_id, lab_id, store_role, object_key, accounted_bytes,
             not_before, created_at)
        SELECT object.id, object.team_id, object.lab_id, object.store_role::varchar,
               object.object_key, object.accounted_bytes, $7, now()
        FROM UNNEST(
            $1::uuid[], $2::uuid[], $3::uuid[], $4::text[], $5::text[], $6::bigint[]
        ) AS object(id, team_id, lab_id, store_role, object_key, accounted_bytes)
        "#,
        &ids,
        &team_ids,
        &lab_ids,
        &store_roles,
        &object_keys,
        &accounted_bytes,
        not_before,
    )
    .execute(&mut **tx)
    .await?;
    Ok(object_count)
}

/// Claim the next due remote-delete obligation. Expiring claims make a crash
/// between remote deletion and database finalization replay as an idempotent
/// delete followed by an eligible 404.
pub async fn claim_next_managed_storage_deletion(
    pool: &PgPool,
    claim_expires_at: DateTime<Utc>,
) -> Result<Option<ManagedStorageDeletionClaim>, StoreError> {
    claim_next_managed_storage_deletion_for_lab(pool, None, claim_expires_at).await
}

/// Claim the next due deletion, optionally scoped to one Lab. The unscoped
/// form is used by maintenance; the scoped form keeps concurrent integration
/// tests and targeted operators from consuming another Lab's work item.
pub async fn claim_next_managed_storage_deletion_for_lab(
    pool: &PgPool,
    lab_id: Option<Uuid>,
    claim_expires_at: DateTime<Utc>,
) -> Result<Option<ManagedStorageDeletionClaim>, StoreError> {
    if claim_expires_at <= Utc::now() {
        return Err(StoreError::Validation(
            "Managed storage deletion claim must expire in the future".to_string(),
        ));
    }
    let claim_id = Uuid::new_v4();
    let row = sqlx::query!(
        r#"
        WITH candidate AS (
            SELECT id
            FROM managed_storage_deletions
            WHERE not_before <= now()
              AND (claim_id IS NULL OR claim_expires_at <= now())
              AND ($3::uuid IS NULL OR lab_id = $3)
            ORDER BY not_before, created_at, id
            FOR UPDATE SKIP LOCKED
            LIMIT 1
        )
        UPDATE managed_storage_deletions deletion
        SET claim_id = $1, claim_expires_at = $2
        FROM candidate
        WHERE deletion.id = candidate.id
        RETURNING deletion.id AS id, deletion.team_id AS team_id,
                  deletion.lab_id AS lab_id, deletion.store_role AS store_role,
                  deletion.object_key AS object_key,
                  deletion.accounted_bytes AS accounted_bytes
        "#,
        claim_id,
        claim_expires_at,
        lab_id,
    )
    .fetch_optional(pool)
    .await?;
    row.map(|row| {
        Ok(ManagedStorageDeletionClaim {
            id: row.id,
            team_id: row.team_id,
            lab_id: row.lab_id,
            store_role: StorageContentKind::from_store_role(&row.store_role)?,
            object_key: row.object_key,
            accounted_bytes: row.accounted_bytes,
            claim_id,
        })
    })
    .transpose()
}

/// Finalize a confirmed remote deletion and release its accounted bytes in the
/// same transaction. A deleted Team has no live aggregate to release; the
/// obligation still completes because its remote data has been erased.
pub async fn complete_managed_storage_deletion(
    pool: &PgPool,
    claim: &ManagedStorageDeletionClaim,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    let managed_blob_bytes = sqlx::query_scalar!(
        r#"
        SELECT managed_blob_bytes AS "managed_blob_bytes!"
        FROM team_storage_usage
        WHERE team_id = $1
        FOR UPDATE
        "#,
        claim.team_id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let row = sqlx::query!(
        r#"
        SELECT team_id AS "team_id!", lab_id AS "lab_id!",
               store_role AS "store_role!", object_key AS "object_key!",
               accounted_bytes AS "accounted_bytes!", claim_id,
               claim_expires_at
        FROM managed_storage_deletions
        WHERE id = $1
        FOR UPDATE
        "#,
        claim.id,
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        tx.commit().await?;
        return Ok(false);
    };
    if row.team_id != claim.team_id
        || row.lab_id != claim.lab_id
        || row.store_role != claim.store_role.store_role()
        || row.object_key != claim.object_key
        || row.accounted_bytes != claim.accounted_bytes
        || row.claim_id != Some(claim.claim_id)
        || !row
            .claim_expires_at
            .is_some_and(|expires_at| expires_at > Utc::now())
    {
        return Err(StoreError::Conflict(
            "Managed storage deletion claim is no longer current".to_string(),
        ));
    }

    if claim.accounted_bytes > 0 {
        if let Some(managed_blob_bytes) = managed_blob_bytes {
            let usage = TeamStorageUsageLock {
                team_id: claim.team_id,
                managed_blob_bytes,
            };
            adjust_team_managed_blob_bytes_tx(&mut tx, &usage, -claim.accounted_bytes).await?;
        } else {
            let team_exists = sqlx::query_scalar!(
                "SELECT EXISTS(SELECT 1 FROM teams WHERE id = $1) AS \"exists!\"",
                claim.team_id,
            )
            .fetch_one(&mut *tx)
            .await?;
            if team_exists {
                return Err(StoreError::Internal(format!(
                    "team {} is missing its canonical storage usage row",
                    claim.team_id
                )));
            }
        }
    }

    let deleted = sqlx::query!(
        "DELETE FROM managed_storage_deletions WHERE id = $1 AND claim_id = $2",
        claim.id,
        claim.claim_id,
    )
    .execute(&mut *tx)
    .await?;
    if deleted.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "Managed storage deletion changed during finalization".to_string(),
        ));
    }
    tx.commit().await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_admission_policy_rejects_negative_limits() {
        assert!(matches!(
            StorageAdmissionPolicy::hard_cap(-1),
            Err(StoreError::Validation(_))
        ));
        assert!(matches!(
            StorageAdmissionPolicy::metered_overage(-1),
            Err(StoreError::Validation(_))
        ));
    }

    #[test]
    fn storage_admission_policy_preserves_the_selected_enforcement() {
        let hard_cap = StorageAdmissionPolicy::hard_cap(10).unwrap();
        assert_eq!(hard_cap.limit_bytes(), 10);
        assert_eq!(hard_cap.enforcement(), StorageAdmissionEnforcement::HardCap);

        let metered = StorageAdmissionPolicy::metered_overage(20).unwrap();
        assert_eq!(metered.limit_bytes(), 20);
        assert_eq!(
            metered.enforcement(),
            StorageAdmissionEnforcement::MeteredOverage
        );
    }
}
