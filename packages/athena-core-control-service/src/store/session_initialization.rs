//! Construction of a shared Session and its creator's private initial state.
//! Callers hold their own authorization and transaction boundaries.
use super::{SessionControllerProvenance, StoreError};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

pub struct InitialSession<'a> {
    pub session_id: Uuid,
    pub lab_id: Uuid,
    pub user_id: Uuid,
    pub created_by_agent_id: Option<Uuid>,
    pub title: &'a str,
    pub visible: bool,
    pub controller: Option<&'a SessionControllerProvenance>,
    pub authoring_compute_pool_id: Option<Uuid>,
}

pub async fn initialize_session_tx(
    tx: &mut Transaction<'_, Postgres>,
    input: InitialSession<'_>,
) -> Result<(), StoreError> {
    let title = athena_core_control::normalize_session_title(input.title)
        .map_err(|error| StoreError::Validation(error.to_string()))?;
    if title != input.title {
        return Err(StoreError::Validation(
            "session title must be non-empty and trimmed".to_string(),
        ));
    }
    let controller_run_id = input.controller.map(SessionControllerProvenance::run_id);
    let controller_node_id = input.controller.map(SessionControllerProvenance::node_id);
    sqlx::query!(
        "INSERT INTO athena_sessions \
             (id, lab_id, created_by_user_id, controller_run_id, controller_node_id, title, visible, \
              input_tokens, output_tokens, total_turns, total_cost_microusd, \
              created_at, last_activity, created_by_agent_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, 0, 0, 0, 0, now(), now(), $8)",
        input.session_id,
        input.lab_id,
        input.user_id,
        controller_run_id,
        controller_node_id,
        title,
        input.visible,
        input.created_by_agent_id,
    )
    .execute(&mut **tx)
    .await?;
    sqlx::query!(
        "INSERT INTO session_user_states \
             (id, session_id, user_id, authoring_compute_pool_id, \
              authoring_pool_version, created_at, updated_at, last_activity) \
         VALUES ($1, $2, $3, $4, 1, now(), now(), now())",
        Uuid::new_v4(),
        input.session_id,
        input.user_id,
        input.authoring_compute_pool_id,
    )
    .execute(&mut **tx)
    .await?;

    Ok(())
}
