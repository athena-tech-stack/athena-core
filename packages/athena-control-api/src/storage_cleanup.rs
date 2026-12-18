//! Continuously drain durable storage cleanup without blocking metadata maintenance.
//! Existing content claims fence deletion and quota finalization across replicas.

use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use futures_util::{stream, StreamExt};
use std::{future::Future, sync::OnceLock, time::Duration};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

const STORAGE_DELETE_TIMEOUT: Duration = Duration::from_secs(5);
const STORAGE_CLEANUP_STORE_TIMEOUT: Duration = Duration::from_secs(5);
// Resource bounds, not a throughput quota: fetch another page as soon as this one finishes.
const PAGE_SIZE: i64 = 32;
const CONCURRENCY: usize = 4;
const IDLE_POLL: Duration = Duration::from_secs(10);
static CLEANUP_SLOTS: Semaphore = Semaphore::const_new(CONCURRENCY);

pub fn spawn_storage_cleanup(
    store: PgCoreControlStore,
    data_plane: crate::data_plane::DataPlaneState,
    shutdown: CancellationToken,
    code_bundle_gc_grace: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // Cleanup sources share one process-wide concurrency bound.
        // They poll independently so retained bundles or idle uploads cannot delay blob deletion.
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => {},
            _ = async {
                tokio::join!(
                    cleanup_loop("managed_storage_deletions", || sweep_managed_storage_deletions(&store, &data_plane)),
                    cleanup_loop("managed_uploads", || sweep_abandoned_managed_uploads(&store, &data_plane)),
                    cleanup_loop("managed_blobs", || sweep_managed_blob_gc(&store, &data_plane)),
                    cleanup_loop("code_bundle_uploads", || sweep_abandoned_code_bundle_uploads(&store, &data_plane)),
                    cleanup_loop("inspector_bundles", || crate::inspector_bundles::sweep(&store, &data_plane)),
                    cleanup_loop("code_bundles", || sweep_unreferenced_code_bundles(&store, &data_plane, code_bundle_gc_grace)),
                );
            } => {},
        }
        // Interrupted items retain their durable claims for expiry-based recovery.
    })
}

async fn cleanup_loop<F, Fut, T>(source: &'static str, mut sweep: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, StoreError>>,
    T: std::fmt::Debug,
{
    loop {
        match sweep().await {
            Ok(result) => tracing::debug!(source, ?result, "storage cleanup scan complete"),
            Err(error) => warn!(source, %error, "storage cleanup scan failed"),
        }
        // Each sweep drains its complete finite scan in bounded pages, without sleeps between pages.
        // Poll only after exhausting that scan, or back off after a store failure.
        tokio::time::sleep(IDLE_POLL).await;
    }
}

pub(crate) async fn process_page<T, F, Fut, R>(
    source: &'static str,
    items: Vec<T>,
    process: F,
) -> Vec<R>
where
    F: Fn(T) -> Fut,
    Fut: Future<Output = Result<R, StoreError>>,
{
    stream::iter(items).map(|item| {
        let process = &process;
        async move {
            let _permit = CLEANUP_SLOTS.acquire().await.expect("cleanup semaphore stays open");
            match process(item).await {
                Ok(result) => Some(result),
                Err(error) => {
                    warn!(source, %error, "storage cleanup item failed; durable state retained");
                    None
                }
            }
        }
    }).buffer_unordered(CONCURRENCY).filter_map(|result| async move { result }).collect().await
}

// Database operations have their own deadline so an unavailable store cannot
// stall cleanup. Durable claims keep unfinished cleanup
// recoverable after ambiguous failures, just like a storage DELETE timeout.
pub(crate) async fn storage_cleanup_store_operation<T, E>(
    operation: impl Future<Output = Result<T, E>>,
) -> Result<T, StoreError>
where
    E: Into<StoreError>,
{
    tokio::time::timeout(STORAGE_CLEANUP_STORE_TIMEOUT, operation)
        .await
        .map_err(|_| {
            StoreError::Internal(
                "storage cleanup store operation exceeded its deadline".to_string(),
            )
        })?
        .map_err(Into::into)
}

#[cfg(test)]
mod storage_cleanup_tests {
    use super::*;

    #[tokio::test]
    async fn code_bundle_sweep_yields_to_the_replica_holding_its_cluster_lease() {
        let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
            println!("skipped: ATHENA_TEST_DATABASE_URL not set");
            return;
        };
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .unwrap();
        let first_replica = crate::cluster_lease::try_tick_lease(&pool, "athena:code-bundle-gc")
            .await
            .unwrap()
            .expect("first replica owns the scan");
        let store = PgCoreControlStore::new(pool.clone());
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(1),
                sweep_unreferenced_code_bundles(
                    &store,
                    &crate::data_plane::DataPlaneState::default(),
                    Duration::ZERO,
                )
            )
            .await
            .expect("another replica must skip without waiting or scanning")
            .unwrap(),
            (0, 0, 0)
        );
        first_replica.rollback().await.unwrap();
        let successor = crate::cluster_lease::try_tick_lease(&pool, "athena:code-bundle-gc")
            .await
            .unwrap()
            .expect("the next replica can own the next scan");
        successor.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn stalled_store_operation_has_an_independent_deadline() {
        let operation =
            storage_cleanup_store_operation(std::future::pending::<Result<(), StoreError>>());
        let error = tokio::time::timeout(
            STORAGE_CLEANUP_STORE_TIMEOUT + Duration::from_secs(1),
            operation,
        )
        .await
        .expect("a stalled database operation must not block later maintenance")
        .unwrap_err();
        assert!(matches!(error, StoreError::Internal(_)));
    }

    #[tokio::test]
    async fn delete_without_response_headers_has_an_operation_deadline() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let started = std::sync::Arc::new(tokio::sync::Notify::new());
        let request_started = started.clone();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                axum::Router::new().fallback(move || {
                    let started = request_started.clone();
                    async move {
                        started.notify_one();
                        std::future::pending::<axum::http::StatusCode>().await
                    }
                }),
            )
            .await
            .unwrap();
        });
        let data_plane = crate::data_plane::DataPlaneState::from_pairs(vec![
            ("CODE_BUNDLE_STORE_PROVIDER".into(), "s3".into()),
            ("CODE_BUNDLE_STORE_S3_BUCKET".into(), "bundles".into()),
            ("CODE_BUNDLE_STORE_S3_ENDPOINT_URL".into(), origin),
            ("CODE_BUNDLE_STORE_S3_ACCESS_KEY_ID".into(), "test".into()),
            (
                "CODE_BUNDLE_STORE_S3_SECRET_ACCESS_KEY".into(),
                "test-secret".into(),
            ),
        ]);
        let deletion = tokio::spawn(async move {
            delete_storage_object(
                &data_plane,
                athena_data_plane::StoreRole::CodeBundle,
                "unused",
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(2), started.notified())
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(STORAGE_DELETE_TIMEOUT + Duration::from_secs(1), deletion)
                .await
                .expect("delete deadline")
                .unwrap()
                .is_none()
        );
        server.abort();
    }
}

async fn delete_storage_object(
    data_plane: &crate::data_plane::DataPlaneState,
    store_role: athena_data_plane::StoreRole,
    key: &str,
) -> Option<bool> {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    let client = CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(2))
            .timeout(STORAGE_DELETE_TIMEOUT)
            .build()
            .expect("storage cleanup HTTP client")
    });
    // Include credential resolution/signing in the deadline. A timeout leaves
    // the durable claim intact; a later sweep confirms absence before accounting.
    tokio::time::timeout(STORAGE_DELETE_TIMEOUT, async {
        let delete_url =
            crate::data_plane::presigned_role_internal_delete(data_plane, store_role, key)
                .await
                .ok()?;
        let response = client.delete(&delete_url).send().await.ok()?;
        if response.status().is_success() {
            Some(true)
        } else if response.status() == reqwest::StatusCode::NOT_FOUND {
            Some(false)
        } else {
            None
        }
    })
    .await
    .ok()
    .flatten()
}

pub async fn sweep_abandoned_managed_uploads(
    store: &PgCoreControlStore,
    data_plane: &crate::data_plane::DataPlaneState,
) -> Result<(u64, u64), StoreError> {
    let expiry_seconds = crate::data_plane::managed_upload_url_expires_seconds(data_plane) as i64;
    let cutoff = chrono::Utc::now() - chrono::Duration::seconds(expiry_seconds);
    let claim_lifetime = chrono::Duration::seconds(expiry_seconds.max(60));
    let mut abandoned = 0u64;
    let mut deleted_objects = 0u64;
    let mut after = None;
    loop {
        let uploads = storage_cleanup_store_operation(
        athena_core_control_service::store::artifacts_write::artifact_upload_cleanup_candidate_ids(
            store.pool(),
            cutoff, after, PAGE_SIZE,
        ),
    )
    .await?;
        if uploads.is_empty() {
            break;
        }
        after = uploads.last().copied();
        let results = process_page("sweep_abandoned_managed_uploads", uploads, |upload_id| async move {
        let mut abandoned = 0u64;
        let mut deleted_objects = 0u64;
        let Some(claim) = storage_cleanup_store_operation(
            athena_core_control_service::store::artifacts_write::claim_artifact_upload_cleanup(
                store.pool(),
                upload_id,
                cutoff,
                chrono::Utc::now() + claim_lifetime,
            ),
        )
        .await?
        else {
            return Ok((0, 0));
        };
        let mut removed = 0u64;
        let mut cleanup_confirmed = true;
        for key in claim.staging_key.iter().chain(claim.final_blob_key.iter()) {
            let Some(did_delete) = delete_storage_object(
                data_plane,
                athena_data_plane::StoreRole::ManagedArtifact,
                key,
            )
            .await
            else {
                // Retain the durable claim for an expiry-bounded retry. Never
                // clear cleanup evidence before the object is confirmed absent.
                cleanup_confirmed = false;
                break;
            };
            removed += u64::from(did_delete);
        }
        if !cleanup_confirmed {
            return Ok((0, 0));
        }
        let finalized = storage_cleanup_store_operation(
            athena_core_control_service::store::artifacts_write::complete_artifact_upload_cleanup(
                store.pool(),
                &claim,
            ),
        )
        .await?;
        if !finalized {
            return Ok((0, 0));
        }
        if claim.kind
            == athena_core_control_service::store::artifacts_write::ArtifactUploadCleanupKind::Abandon
        {
            abandoned += 1;
        }
        deleted_objects += removed;
            Ok((abandoned, deleted_objects))
        }).await;
        for result in results {
            abandoned += result.0;
            deleted_objects += result.1;
        }
    }
    if abandoned > 0 {
        info!(
            abandoned,
            deleted_objects, "sweep_abandoned_managed_uploads"
        );
    }
    Ok((abandoned, deleted_objects))
}

pub async fn sweep_abandoned_code_bundle_uploads(
    store: &PgCoreControlStore,
    data_plane: &crate::data_plane::DataPlaneState,
) -> Result<(u64, u64), StoreError> {
    let expiry_seconds = crate::data_plane::managed_upload_url_expires_seconds(data_plane) as i64;
    let cutoff = chrono::Utc::now() - chrono::Duration::seconds(expiry_seconds);
    let claim_lifetime = chrono::Duration::seconds(expiry_seconds.max(60));
    let mut abandoned = 0u64;
    let mut deleted_objects = 0u64;
    let mut after = None;
    loop {
        let upload_ids = storage_cleanup_store_operation(
        athena_core_control_service::store::code_bundles::code_bundle_upload_cleanup_candidate_ids(
            store.pool(),
            cutoff, after, PAGE_SIZE,
        ),
    )
    .await?;
        if upload_ids.is_empty() {
            break;
        }
        after = upload_ids.last().copied();
        let results = process_page("sweep_abandoned_code_bundle_uploads", upload_ids, |upload_id| async move {
        let mut abandoned = 0u64;
        let mut deleted_objects = 0u64;
        let Some(claim) = storage_cleanup_store_operation(
            athena_core_control_service::store::code_bundles::claim_code_bundle_upload_cleanup(
                store.pool(),
                upload_id,
                cutoff,
                chrono::Utc::now() + claim_lifetime,
            ),
        )
        .await?
        else {
            return Ok((0, 0));
        };

        let mut removed = 0u64;
        if let Some(staging_key) = claim.upload.staging_key.as_deref() {
            let Some(did_delete) = delete_storage_object(
                data_plane,
                athena_data_plane::StoreRole::CodeBundle,
                staging_key,
            )
            .await
            else {
                // Keep the durable `abandoning` claim for an expiry-bounded
                // retry; never report abandonment before cleanup completes.
                return Ok((0, 0));
            };
            removed += u64::from(did_delete);
        }
        if claim.delete_final_object {
            let Some(did_delete) = delete_storage_object(
                data_plane,
                athena_data_plane::StoreRole::CodeBundle,
                &claim.upload.storage_key,
            )
            .await
            else {
                return Ok((0, 0));
            };
            removed += u64::from(did_delete);
        }
        let finalized = storage_cleanup_store_operation(
            athena_core_control_service::store::code_bundles::finalize_code_bundle_upload_cleanup(
                store.pool(),
                &claim,
            ),
        )
        .await?;
        if !finalized {
            return Ok((0, 0));
        }
        if claim.kind
            == athena_core_control_service::store::code_bundles::CodeBundleUploadCleanupKind::Abandon
        {
            abandoned += 1;
        }
        deleted_objects += removed;
            Ok((abandoned, deleted_objects))
        }).await;
        for result in results {
            abandoned += result.0;
            deleted_objects += result.1;
        }
    }
    if abandoned > 0 {
        info!(
            abandoned,
            deleted_objects, "sweep_abandoned_code_bundle_uploads"
        );
    }
    Ok((abandoned, deleted_objects))
}

pub async fn sweep_unreferenced_code_bundles(
    store: &PgCoreControlStore,
    data_plane: &crate::data_plane::DataPlaneState,
    grace: Duration,
) -> Result<(u64, u64, u64), StoreError> {
    // Retained bundles have no deletion claim to keep other replicas from
    // scanning them too. Reuse the background-clock lease for the whole scan;
    // per-object claims still own deletion safety and recovery.
    let Some(lease) =
        crate::cluster_lease::try_tick_lease(store.pool(), "athena:code-bundle-gc").await?
    else {
        return Ok((0, 0, 0));
    };
    let grace_seconds = grace.as_secs() as i64;
    let cutoff = chrono::Utc::now() - chrono::Duration::seconds(grace_seconds);
    let claim_seconds = crate::data_plane::managed_upload_url_expires_seconds(data_plane) as i64;
    let claim_lifetime = chrono::Duration::seconds(claim_seconds.max(60));
    let mut deleted_rows = 0u64;
    let mut deleted_objects = 0u64;
    let mut freed_bytes = 0u64;
    let mut after = None;
    loop {
        let candidates = storage_cleanup_store_operation(
            athena_core_control_service::store::code_bundles::code_bundle_gc_candidates(
                store.pool(),
                cutoff,
                after.as_ref(),
                PAGE_SIZE,
            ),
        )
        .await?;
        if candidates.is_empty() {
            break;
        }
        after = candidates.last().cloned();
        let results = process_page(
            "sweep_unreferenced_code_bundles",
            candidates,
            |candidate| async move {
                let mut deleted_rows = 0u64;
                let mut deleted_objects = 0u64;
                let mut freed_bytes = 0u64;
                let Some(claim) = storage_cleanup_store_operation(
                    athena_core_control_service::store::code_bundles::claim_code_bundle_gc(
                        store.pool(),
                        &candidate,
                        cutoff,
                        chrono::Utc::now() + claim_lifetime,
                    ),
                )
                .await?
                else {
                    return Ok((0, 0, 0));
                };
                let Some(did_delete) = delete_storage_object(
                    data_plane,
                    athena_data_plane::StoreRole::CodeBundle,
                    &claim.storage_key,
                )
                .await
                else {
                    // Leave the claim durable for an expiry-bounded retry. Rows and
                    // accounting remain untouched when storage deletion is ambiguous.
                    return Ok((0, 0, 0));
                };
                let (rows, bytes) = storage_cleanup_store_operation(
                    athena_core_control_service::store::code_bundles::finalize_code_bundle_gc(
                        store.pool(),
                        &claim,
                    ),
                )
                .await?;
                deleted_rows += rows;
                deleted_objects += u64::from(did_delete);
                freed_bytes += bytes;
                Ok((deleted_rows, deleted_objects, freed_bytes))
            },
        )
        .await;
        for result in results {
            deleted_rows += result.0;
            deleted_objects += result.1;
            freed_bytes += result.2;
        }
    }
    if deleted_rows > 0 {
        info!(
            deleted_rows,
            deleted_objects, freed_bytes, "sweep_unreferenced_code_bundles"
        );
    }
    lease.rollback().await?;
    Ok((deleted_rows, deleted_objects, freed_bytes))
}

pub async fn sweep_managed_blob_gc(
    store: &PgCoreControlStore,
    data_plane: &crate::data_plane::DataPlaneState,
) -> Result<(u64, u64), StoreError> {
    let mut deleted = 0u64;
    let mut freed_bytes = 0u64;
    let mut after = None;
    loop {
        let candidates = storage_cleanup_store_operation(
            sqlx::query!(
                "SELECT lab_id AS \"lab_id!\", content_hash AS \"content_hash!\" \
         FROM managed_artifact_blobs \
         WHERE ref_count <= 0 AND gc_pending_at IS NOT NULL \
           AND (gc_claim_expires_at IS NULL OR gc_claim_expires_at <= now()) \
           AND ($1::uuid IS NULL OR (lab_id, content_hash) > ($1, $2)) \
         ORDER BY lab_id, content_hash LIMIT $3",
                after.as_ref().map(|row: &(uuid::Uuid, String)| row.0),
                after.as_ref().map(|row| row.1.as_str()),
                PAGE_SIZE,
            )
            .fetch_all(store.pool()),
        )
        .await?
        .into_iter()
        .map(|row| (row.lab_id, row.content_hash))
        .collect::<Vec<_>>();
        if candidates.is_empty() {
            break;
        }
        after = candidates.last().cloned();
        let results = process_page(
            "sweep_managed_blob_gc",
            candidates,
            |(lab_id, content_hash)| async move {
                let mut deleted = 0u64;
                let mut freed_bytes = 0u64;
                let Some(claim) = storage_cleanup_store_operation(
                    athena_core_control_service::store::artifacts_write::claim_managed_blob_gc(
                        store.pool(),
                        lab_id,
                        &content_hash,
                    ),
                )
                .await?
                else {
                    return Ok((0, 0));
                };
                if delete_storage_object(
                    data_plane,
                    athena_data_plane::StoreRole::ManagedArtifact,
                    &claim.blob_key,
                )
                .await
                .is_none()
                {
                    return Ok((0, 0));
                }

                if storage_cleanup_store_operation(
                    athena_core_control_service::store::artifacts_write::complete_managed_blob_gc(
                        store.pool(),
                        &claim,
                    ),
                )
                .await?
                {
                    deleted += 1;
                    freed_bytes = freed_bytes.saturating_add(claim.size_bytes.max(0) as u64);
                }
                Ok((deleted, freed_bytes))
            },
        )
        .await;
        let page_deleted: u64 = results.iter().map(|result| result.0).sum();
        let page_bytes: u64 = results.iter().map(|result| result.1).sum();
        deleted += page_deleted;
        freed_bytes += page_bytes;
        if page_deleted > 0 {
            info!(
                deleted = page_deleted,
                freed_bytes = page_bytes,
                "swept managed blob(s)"
            );
        }
    }
    Ok((deleted, freed_bytes))
}

pub async fn sweep_managed_storage_deletions(
    store: &PgCoreControlStore,
    data_plane: &crate::data_plane::DataPlaneState,
) -> Result<(u64, u64), StoreError> {
    let claim_lifetime = chrono::Duration::minutes(5);
    let mut completed = 0u64;
    let mut released_bytes = 0u64;
    loop {
        let results = process_page("managed_storage_deletions", vec![(); CONCURRENCY], |()| async move {
            let mut completed = 0u64;
            let mut released_bytes = 0u64;
        let Some(claim) = storage_cleanup_store_operation(
            athena_core_control_service::store::storage_usage::claim_next_managed_storage_deletion(
                store.pool(),
                chrono::Utc::now() + claim_lifetime,
            ),
        )
        .await?
        else {
            return Ok(None);
        };
        let store_role = match claim.store_role {
            athena_core_control_service::store::storage_usage::StorageContentKind::InspectorBundle => athena_data_plane::StoreRole::InspectorBundle,
            athena_core_control_service::store::storage_usage::StorageContentKind::ManagedArtifact => {
                athena_data_plane::StoreRole::ManagedArtifact
            }
            athena_core_control_service::store::storage_usage::StorageContentKind::CodeBundle => {
                athena_data_plane::StoreRole::CodeBundle
            }
        };
        if delete_storage_object(data_plane, store_role, &claim.object_key)
            .await
            .is_none()
        {
            return Ok(Some((0, 0)));
        }
        if storage_cleanup_store_operation(
            athena_core_control_service::store::storage_usage::complete_managed_storage_deletion(
                store.pool(),
                &claim,
            ),
        )
        .await?
        {
            completed += 1;
            released_bytes =
                released_bytes.saturating_add(claim.accounted_bytes.try_into().map_err(|_| {
                    StoreError::Internal(
                        "managed storage deletion has negative accounted bytes".to_string(),
                    )
                })?);
        }
            Ok(Some((completed, released_bytes)))
        }).await;
        let claimed = results.iter().filter(|row| row.is_some()).count();
        let page_completed: u64 = results.iter().flatten().map(|result| result.0).sum();
        let page_bytes: u64 = results.iter().flatten().map(|result| result.1).sum();
        completed += page_completed;
        released_bytes += page_bytes;
        if page_completed > 0 {
            info!(
                completed = page_completed,
                released_bytes = page_bytes,
                "completed managed storage deletion(s)"
            );
        }
        if claimed == 0 {
            break;
        }
    }
    Ok((completed, released_bytes))
}
