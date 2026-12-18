use super::*;

/// Reject destructive source mutations while any durable consumer still
/// depends on the artifact or execution output.
///
/// This is the single pin owner for adaptive-call inputs, independent child
/// Run inputs, live attempt-owned outputs, and successful adaptive-call
/// outputs retained by a live parent attempt.
pub(crate) async fn ensure_durable_sources_unpinned_tx(
    tx: &mut Transaction<'_, Postgres>,
    artifact_ids: &[Uuid],
    execution_output_ids: &[Uuid],
) -> Result<(), StoreError> {
    if artifact_ids.is_empty() && execution_output_ids.is_empty() {
        return Ok(());
    }

    let retained = sqlx::query_scalar!(
        r#"SELECT EXISTS (
            SELECT 1 FROM execution_output_value_links link
            WHERE link.source_execution_output_id = ANY($1)
              AND NOT (link.execution_output_id = ANY($1))
            UNION ALL
            SELECT 1 FROM execution_output_list_pages page
            WHERE page.page_output_id = ANY($1)
              AND NOT (page.list_output_id = ANY($1))
        ) AS "retained!""#,
        execution_output_ids,
    )
    .fetch_one(&mut **tx)
    .await?;
    if retained {
        return Err(StoreError::Conflict(
            "source is owned by a retained list value".into(),
        ));
    }

    let pin = sqlx::query!(
        r#"
        SELECT owner_kind AS "owner_kind!",
               owner_id AS "owner_id!",
               input_name AS "input_name!"
        FROM (
            SELECT 'runtime_call'::text AS owner_kind,
                   input.runtime_call_id AS owner_id,
                   input.input_path AS input_name
            FROM runtime_call_input_lineage input
            JOIN runtime_calls call ON call.id = input.runtime_call_id
            WHERE call.state IN ('pending', 'running')
              AND (
                  input.artifact_id = ANY($1)
                  OR input.source_execution_output_id = ANY($2)
              )

            UNION ALL

            SELECT 'attempt'::text AS owner_kind,
                   input.execution_attempt_id AS owner_id,
                   input.input_path AS input_name
            FROM execution_input_lineage input
            JOIN execution_attempts attempt ON attempt.id = input.execution_attempt_id
            WHERE attempt.status NOT IN ('succeeded', 'failed', 'skipped', 'killed')
              AND input.source_execution_output_id = ANY($2)

            UNION ALL

            SELECT 'run'::text AS owner_kind,
                   input.run_id AS owner_id,
                   input.input_path AS input_name
            FROM run_input_lineage input
            JOIN runs ON runs.id = input.run_id
            WHERE runs.status NOT IN ('succeeded', 'failed', 'killed')
              AND (
                  input.artifact_id = ANY($1)
                  OR input.source_execution_output_id = ANY($2)
              )
        ) pins
        ORDER BY owner_kind, owner_id, input_name
        LIMIT 1
        "#,
        artifact_ids,
        execution_output_ids,
    )
    .fetch_optional(&mut **tx)
    .await?;

    if let Some(pin) = pin {
        return Err(StoreError::Conflict(format!(
            "source is required by active {} {} input {:?}",
            pin.owner_kind, pin.owner_id, pin.input_name
        )));
    }

    let pin = sqlx::query!(
        r#"
        SELECT value.id AS "execution_output_id!",
               value.output_name AS "output_name!",
               owner.id AS "execution_attempt_id!"
        FROM execution_outputs value
        JOIN execution_attempts owner
          ON owner.id = value.execution_attempt_id
        WHERE value.id = ANY($1)
          AND owner.status NOT IN ('succeeded', 'failed', 'skipped', 'killed')
        ORDER BY value.id
        LIMIT 1
        "#,
        execution_output_ids,
    )
    .fetch_optional(&mut **tx)
    .await?;

    if let Some(pin) = pin {
        return Err(StoreError::Conflict(format!(
            "execution output {} {:?} is pinned by its live owner attempt {}",
            pin.execution_output_id, pin.output_name, pin.execution_attempt_id
        )));
    }

    let pin = sqlx::query!(
        r#"
        SELECT call.id AS "runtime_call_id!",
               output.output_name AS "output_name!"
        FROM runtime_call_outputs output
        JOIN runtime_calls call
          ON call.id = output.runtime_call_id
        JOIN execution_attempts parent
          ON parent.id = call.parent_execution_attempt_id
        JOIN execution_outputs value
          ON value.id = output.execution_output_id
        WHERE call.state = 'succeeded'
          AND parent.status NOT IN ('succeeded', 'failed', 'skipped', 'killed')
          AND (
              EXISTS (SELECT 1 FROM execution_output_references reference WHERE reference.execution_output_id = value.id AND reference.artifact_id = ANY($1))
              OR output.execution_output_id = ANY($2)
          )
        ORDER BY call.id, output.output_name
        LIMIT 1
        "#,
        artifact_ids,
        execution_output_ids,
    )
    .fetch_optional(&mut **tx)
    .await?;

    if let Some(pin) = pin {
        return Err(StoreError::Conflict(format!(
            "source is a successful runtime call {} output {:?} pinned by its live parent attempt",
            pin.runtime_call_id, pin.output_name
        )));
    }
    Ok(())
}
