//! Immutable caller-private Agent construction snapshots for lazy Run wakes.

use super::*;

pub(crate) fn normalize_wake_transcript_seed(
    seed: &RunWakeTranscriptSeed,
) -> Result<RunWakeTranscriptSeed, StoreError> {
    Ok(RunWakeTranscriptSeed {
        controller: seed
            .controller
            .as_ref()
            .map(SessionControllerProvenance::normalized)
            .transpose()?,
    })
}

pub(crate) fn gates_need_lazy_wake_seed(gates: &[PreparedRunGate]) -> bool {
    gates.iter().any(|gate| {
        gate.wake_targets.iter().any(|target| {
            matches!(
                target.mode,
                GateWakeTargetMode::NewOnce | GateWakeTargetMode::NewEach
            )
        })
    })
}

/// Resolve the private construction snapshot only when admission installs a
/// lazy wake target. Credentials remain runtime-resolved.
pub(crate) async fn resolve_run_wake_transcript_seed_tx(
    tx: &mut Transaction<'_, Postgres>,
    launch_session_id: Option<Uuid>,
    launch_transcript_id: Option<Uuid>,
    principal_user_id: Uuid,
    needs_lazy_wake_seed: bool,
    supplied_seed: Option<&RunWakeTranscriptSeed>,
) -> Result<Option<RunWakeTranscriptSeed>, StoreError> {
    if !needs_lazy_wake_seed {
        if supplied_seed.is_some() {
            return Err(StoreError::Validation(
                "wake_transcript_seed requires a new_once or new_each wake target".to_string(),
            ));
        }
        return Ok(None);
    }

    let Some(session_id) = launch_session_id else {
        if supplied_seed.is_some() {
            return Err(StoreError::Validation(
                "wake_transcript_seed requires launch_session_id".to_string(),
            ));
        }
        return Ok(None);
    };

    let supplied_seed = supplied_seed
        .map(normalize_wake_transcript_seed)
        .transpose()?;

    if let Some(transcript_id) = launch_transcript_id {
        let row = sqlx::query!(
            r#"
            SELECT controller_run_id, controller_node_id
            FROM session_transcripts
            WHERE id = $1
              AND session_id = $2
              AND user_id = $3
            "#,
            transcript_id,
            session_id,
            principal_user_id,
        )
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "SessionTranscript",
            id: transcript_id,
        })?;
        let admitted_seed = normalize_wake_transcript_seed(&RunWakeTranscriptSeed {
            controller: SessionControllerProvenance::from_columns(
                row.controller_run_id,
                row.controller_node_id,
            )?,
        })?;
        if supplied_seed
            .as_ref()
            .is_some_and(|supplied_seed| supplied_seed != &admitted_seed)
        {
            return Err(StoreError::Conflict(
                "launch transcript construction state changed before run admission".to_string(),
            ));
        }
        return Ok(Some(admitted_seed));
    }

    if let Some(seed) = supplied_seed {
        return Ok(Some(seed));
    }

    Err(StoreError::Validation(
        "new_once and new_each wake targets require transcript construction context".to_string(),
    ))
}

pub(crate) async fn insert_run_wake_transcript_seed_tx(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    principal_user_id: Uuid,
    seed: Option<&RunWakeTranscriptSeed>,
) -> Result<(), StoreError> {
    let Some(seed) = seed else {
        return Ok(());
    };
    sqlx::query!(
        r#"
        INSERT INTO run_wake_transcript_seeds
            (run_id, principal_user_id,
             controller_run_id, controller_node_id)
        VALUES ($1, $2, $3, $4)
        "#,
        run_id,
        principal_user_id,
        seed.controller
            .as_ref()
            .map(SessionControllerProvenance::run_id),
        seed.controller
            .as_ref()
            .map(SessionControllerProvenance::node_id),
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}
