//! Ordered list publication uses retained outputs for both roots and pages.
//! The last committed page is the cursor; append and ownership commit together.
use super::*;
use athena_core_control::logical_value::{ListRef, LogicalValue};

fn root_reference(output: &ExecutionOutputProjectionRow) -> Result<&ListRef, StoreError> {
    match &output.value {
        LogicalValue::ListRef(reference)
            if reference.execution_output_id == output.execution_output_id =>
        {
            Ok(reference)
        }
        _ => Err(StoreError::Validation(
            "output is not an ordered list root".into(),
        )),
    }
}

fn index(value: u64) -> Result<i64, StoreError> {
    i64::try_from(value)
        .map_err(|_| StoreError::Validation("list index is outside the storage range".into()))
}

async fn next_index_tx(tx: &mut Transaction<'_, Postgres>, id: Uuid) -> Result<u64, StoreError> {
    let end = sqlx::query_scalar!(
        r#"SELECT start_index + item_count AS "end!" FROM execution_output_list_pages
           WHERE list_output_id = $1 ORDER BY start_index DESC LIMIT 1"#,
        id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .unwrap_or(0);
    u64::try_from(end).map_err(|_| StoreError::Conflict("invalid committed list page".into()))
}

pub(in crate::store) async fn validate_list_reference_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab_id: Uuid,
    reference: &ListRef,
) -> Result<(), StoreError> {
    let row = sqlx::query!(
        "SELECT lab_id, value, deleted_at FROM execution_outputs WHERE id = $1 FOR KEY SHARE",
        reference.execution_output_id,
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound {
        entity: "ExecutionOutput",
        id: reference.execution_output_id,
    })?;
    if row.lab_id != lab_id {
        return Err(StoreError::Forbidden(
            "list is outside the output lab".into(),
        ));
    }
    if row.deleted_at.is_some() {
        return Err(StoreError::Conflict("list output was deleted".into()));
    }
    let value: LogicalValue = serde_json::from_value(row.value)
        .map_err(|error| StoreError::Conflict(format!("invalid list output: {error}")))?;
    if value != LogicalValue::ListRef(reference.clone()) {
        return Err(StoreError::Validation(
            "list reference does not match its canonical root".into(),
        ));
    }
    if next_index_tx(tx, reference.execution_output_id).await? != reference.item_count {
        return Err(StoreError::Conflict(
            "list publication is not complete".into(),
        ));
    }
    Ok(())
}

async fn ensure_owner_live_tx(
    tx: &mut Transaction<'_, Postgres>,
    target: &ExecutionOutputTarget,
) -> Result<(), StoreError> {
    let live = sqlx::query_scalar!(
        r#"SELECT EXISTS (
            SELECT 1 FROM runs
            WHERE id = $1 AND status NOT IN ('succeeded', 'failed', 'killed', 'killing')
              AND ($2::uuid IS NULL OR EXISTS (
                SELECT 1 FROM execution_attempts WHERE id = $2 AND run_id = $1
                  AND status NOT IN ('succeeded', 'failed', 'skipped', 'killed', 'killing')))
        ) AS "live!""#,
        target.run_id,
        target.owner.execution_attempt_id(),
    )
    .fetch_one(&mut **tx)
    .await?;
    if !live {
        return Err(StoreError::Conflict(
            "list publisher is no longer active".into(),
        ));
    }
    Ok(())
}

pub(in crate::store) async fn begin_output_list(
    pool: &PgPool,
    authority: RunMutationAuthority,
    validate_output: ExecutionOutputValidator,
    request_id: &str,
    target: ExecutionOutputTarget,
    item_count: u64,
) -> Result<ExecutionOutputCommandOutcome, StoreError> {
    index(item_count)?;
    let scope = execution_output_create_scope(target.run_id, &target.node_id, &target.output_name);
    let mut tx = authority.begin_for_run(pool, target.run_id).await?;
    super::super::lab_access::lock_lab_scope_tx(&mut tx, target.lab_id).await?;
    super::super::run_locking::lock_run_storage_tx(&mut tx, target.run_id).await?;
    if let Some(output) =
        idempotent_execution_output_replay(&mut tx, request_id, "create_execution_output", &scope)
            .await?
    {
        // A pre-upgrade, already published list remains authoritative as well.
        if let LogicalValue::ListRef(reference) = &output.value {
            if reference.item_count != item_count {
                return Err(StoreError::Conflict(
                    "list publication changed its item count".into(),
                ));
            }
        }
        tx.commit().await?;
        return Ok(ExecutionOutputCommandOutcome {
            output,
            idempotent_replay: true,
        });
    }
    ensure_owner_live_tx(&mut tx, &target).await?;
    let id = Uuid::new_v4();
    let output = create_execution_output_with_id_tx(
        &mut tx,
        ExecutionOutputCreate {
            owner: target.owner,
            lab_id: target.lab_id,
            run_id: target.run_id,
            node_id: target.node_id,
            output_name: target.output_name,
            resolution_origin: target.resolution_origin,
            effective_cache_key: target.effective_cache_key,
            output_generation_id: Uuid::new_v4(),
            value: LogicalValue::ListRef(ListRef {
                execution_output_id: id,
                item_count,
            }),
            name: None,
            tags: vec![],
            metadata: serde_json::json!({}),
            source_execution_output_id: None,
            code_sha: target.code_sha,
            blob_sources: BTreeMap::new(),
        },
        id,
        false,
    )
    .await?;
    validate_output(&output).map_err(StoreError::Validation)?;
    record_execution_output_idempotency(
        &mut tx,
        request_id,
        "create_execution_output",
        &scope,
        target.run_id,
        id,
    )
    .await?;
    tx.commit().await?;
    Ok(ExecutionOutputCommandOutcome {
        output,
        idempotent_replay: false,
    })
}

pub(in crate::store) async fn output_list_progress(
    pool: &PgPool,
    id: Uuid,
) -> Result<u64, StoreError> {
    let mut tx = pool.begin().await?;
    let output = get_execution_output_tx(&mut tx, id).await?;
    root_reference(&output)?;
    let next = next_index_tx(&mut tx, id).await?;
    tx.commit().await?;
    Ok(next)
}

pub(in crate::store) async fn append_output_list_page(
    pool: &PgPool,
    authority: RunMutationAuthority,
    validate_output: ExecutionOutputValidator,
    list_output_id: Uuid,
    start_index: u64,
    item_count: u32,
    page: &ExecutionOutputPublication,
) -> Result<ExecutionOutputListPage, StoreError> {
    if !(1..=128).contains(&item_count) {
        return Err(StoreError::Validation(
            "a list publication batch must contain 1..128 items".into(),
        ));
    }
    match &page.value {
        LogicalValue::List(items) if items.len() == item_count as usize => {}
        // The application's normal byte-budget planner may spill reference-free pages.
        LogicalValue::BlobRef(blob) if blob.codec.as_deref() == Some("json") => {}
        _ => {
            return Err(StoreError::Validation(
                "list page must contain the declared number of items".into(),
            ))
        }
    }
    let start = index(start_index)?;
    let mut tx = authority.begin_for_output(pool, list_output_id).await?;
    let observed = get_execution_output_tx(&mut tx, list_output_id).await?;
    super::super::lab_access::lock_lab_scope_tx(&mut tx, observed.lab_id).await?;
    super::super::run_locking::lock_run_storage_tx(&mut tx, observed.run_id).await?;
    sqlx::query!(
        "SELECT id FROM execution_outputs WHERE id = $1 FOR UPDATE",
        list_output_id
    )
    .fetch_one(&mut *tx)
    .await?;
    let root = get_execution_output_tx(&mut tx, list_output_id).await?;
    let reference = root_reference(&root)?;
    if root.deleted_at.is_some() {
        return Err(StoreError::Conflict("list output was deleted".into()));
    }
    if let Some(existing) = sqlx::query!(
        "SELECT page_output_id, item_count FROM execution_output_list_pages WHERE list_output_id = $1 AND start_index = $2",
        list_output_id, start,
    ).fetch_optional(&mut *tx).await? {
        if existing.item_count != item_count as i32 {
            return Err(StoreError::Conflict("committed list page has a different size".into()));
        }
        let output = get_execution_output_tx(&mut tx, existing.page_output_id).await?;
        tx.commit().await?;
        return Ok(ExecutionOutputListPage { start_index, item_count, output });
    }
    let end = start_index
        .checked_add(u64::from(item_count))
        .ok_or_else(|| StoreError::Validation("list page index overflow".into()))?;
    if start_index != next_index_tx(&mut tx, list_output_id).await? || end > reference.item_count {
        return Err(StoreError::Conflict(
            "list page does not extend the committed prefix".into(),
        ));
    }
    let target = ExecutionOutputTarget {
        owner: root.owner,
        lab_id: root.lab_id,
        run_id: root.run_id,
        node_id: root.node_id,
        output_name: format!("@list/{list_output_id}/{start_index}"),
        resolution_origin: root.resolution_origin,
        effective_cache_key: None,
        code_sha: root.code_sha,
    };
    ensure_owner_live_tx(&mut tx, &target).await?;
    let output =
        publication::publish_execution_output_tx(&mut tx, validate_output, page, target, true)
            .await?;
    sqlx::query!(
        "INSERT INTO execution_output_list_pages (list_output_id, start_index, item_count, page_output_id) VALUES ($1, $2, $3, $4)",
        list_output_id, start, item_count as i32, output.execution_output_id,
    ).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(ExecutionOutputListPage {
        start_index,
        item_count,
        output,
    })
}

/// Return the bounded page containing an index. Authorization belongs to the
/// caller's existing output/input scope; UUIDs alone never grant access.
pub(in crate::store) async fn read_output_list_page(
    pool: &PgPool,
    lab_id: Uuid,
    reference: &ListRef,
    item_index: u64,
) -> Result<Option<ExecutionOutputListPage>, StoreError> {
    let item = index(item_index)?;
    let mut tx = pool.begin().await?;
    super::super::run_locking::lock_lab_storage_tx(&mut tx, lab_id).await?;
    validate_list_reference_tx(&mut tx, lab_id, reference).await?;
    if item_index >= reference.item_count {
        if item_index > reference.item_count {
            return Err(StoreError::Validation(
                "list cursor exceeds its item count".into(),
            ));
        }
        tx.commit().await?;
        return Ok(None);
    }
    let row = sqlx::query!(
        r#"SELECT start_index, item_count, page_output_id FROM execution_output_list_pages
           WHERE list_output_id = $1 AND start_index <= $2
           ORDER BY start_index DESC LIMIT 1"#,
        reference.execution_output_id,
        item,
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| StoreError::Conflict("list page is missing".into()))?;
    if item >= row.start_index + i64::from(row.item_count) {
        return Err(StoreError::Conflict("list pages are not contiguous".into()));
    }
    let output = get_execution_output_tx(&mut tx, row.page_output_id).await?;
    if output.deleted_at.is_some() {
        return Err(StoreError::Conflict("list page was deleted".into()));
    }
    tx.commit().await?;
    Ok(Some(ExecutionOutputListPage {
        start_index: row.start_index as u64,
        item_count: row.item_count as u32,
        output,
    }))
}

/// Follow an explicit retained-value path from an output already authorized by
/// the caller. Each hop must be an indexed ownership edge; no descendant scan
/// or process-local download grants are needed for nested list data.
pub(in crate::store) async fn resolve_output_value_path(
    pool: &PgPool,
    lab_id: Uuid,
    root_output_id: Uuid,
    path: &[Uuid],
) -> Result<ExecutionOutputProjectionRow, StoreError> {
    let mut tx = pool.begin().await?;
    super::super::run_locking::lock_lab_storage_tx(&mut tx, lab_id).await?;
    let mut output = get_execution_output_tx(&mut tx, root_output_id).await?;
    if output.lab_id != lab_id || output.deleted_at.is_some() {
        return Err(StoreError::Forbidden(
            "value path root is unavailable".into(),
        ));
    }
    for next in path {
        let connected = sqlx::query_scalar!(
            r#"SELECT EXISTS (
                SELECT 1 FROM execution_output_value_links
                WHERE execution_output_id = $1 AND source_execution_output_id = $2
                UNION ALL
                SELECT 1 FROM execution_output_list_pages
                WHERE list_output_id = $1 AND page_output_id = $2
            ) AS "connected!""#,
            output.execution_output_id,
            next,
        )
        .fetch_one(&mut *tx)
        .await?;
        if !connected {
            return Err(StoreError::Forbidden(
                "value path is outside the authorized output".into(),
            ));
        }
        output = get_execution_output_tx(&mut tx, *next).await?;
        if output.lab_id != lab_id || output.deleted_at.is_some() {
            return Err(StoreError::Forbidden(
                "value path contains an unavailable output".into(),
            ));
        }
    }
    tx.commit().await?;
    Ok(output)
}
