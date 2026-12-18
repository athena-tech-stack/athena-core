use chrono::Utc;
use sqlx::{Postgres, Transaction};
use std::collections::BTreeMap;
use uuid::Uuid;

use super::super::{
    storage_usage::{
        acquire_storage_content_leases_tx, lock_team_storage_usage_tx, StorageContentKind,
    },
    StoreError,
};

pub(crate) async fn release_managed_blob_references_tx(
    tx: &mut Transaction<'_, Postgres>,
    team_id: Uuid,
    references: Vec<(Uuid, String, i64)>,
) -> Result<(), StoreError> {
    let mut counts = BTreeMap::<(Uuid, String), i64>::new();
    for (lab_id, content_hash, count) in references {
        if count > 0 {
            let accumulated = counts.entry((lab_id, content_hash)).or_default();
            *accumulated = accumulated.checked_add(count).ok_or_else(|| {
                StoreError::Conflict("Managed artifact reference release overflowed".to_string())
            })?;
        }
    }
    if counts.is_empty() {
        return Ok(());
    }
    let _usage = lock_team_storage_usage_tx(tx, team_id).await?;
    acquire_storage_content_leases_tx(
        tx,
        counts
            .keys()
            .map(|(lab_id, hash)| (StorageContentKind::ManagedArtifact, *lab_id, hash.clone())),
    )
    .await?;
    let now = Utc::now();
    for ((lab_id, content_hash), count) in counts {
        let count = i32::try_from(count).map_err(|_| {
            StoreError::Conflict("Managed artifact reference release overflowed".to_string())
        })?;
        let result = sqlx::query!(
            r#"UPDATE managed_artifact_blobs
               SET ref_count = ref_count - $3,
                   gc_pending_at = CASE WHEN ref_count - $3 = 0
                       THEN COALESCE(gc_pending_at, $4) ELSE NULL END,
                   updated_at = $4
               WHERE lab_id = $1 AND content_hash = $2 AND ref_count >= $3"#,
            lab_id,
            content_hash,
            count,
            now,
        )
        .execute(&mut **tx)
        .await?;
        if result.rows_affected() != 1 {
            return Err(StoreError::Conflict(
                "Managed artifact reference accounting is missing or below the requested release count"
                    .to_string(),
            ));
        }
    }
    Ok(())
}
