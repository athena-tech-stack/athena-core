//! Authorized reads of attached inspectors and their retained observations.

use athena_core_control::LabAction;
use athena_core_control_service::store::{
    discovery_projection::{read_retained_inspector_build, InspectorBuildObservation},
    lab_access, overlay_inspectors, session_api_authority, session_attachments, PgCoreControlStore,
};
use serde::Serialize;
use uuid::Uuid;

use crate::{session_api::lifecycle_store_error, ApplicationError};

async fn authorize(
    store: &PgCoreControlStore,
    session_id: Uuid,
    user_id: Uuid,
) -> Result<Uuid, ApplicationError> {
    let authorized = session_api_authority::authorize_session_read(
        store.pool(),
        store.authorization(),
        &session_api_authority::SessionApiPrincipal::Human { user_id },
        session_id,
    )
    .await
    .map_err(lifecycle_store_error)?;
    let lab_id = authorized.authority.lab_id;
    crate::session_api::active_session_row_for_user(store, lab_id, session_id, user_id).await?;
    lab_access::require_lab_access(
        store.pool(),
        store.authorization(),
        lab_id,
        user_id,
        LabAction::ViewOverlayInspectors,
    )
    .await
    .map_err(lifecycle_store_error)?;
    Ok(lab_id)
}

#[derive(Serialize)]
pub(crate) struct InspectorPage {
    pub inspectors: Vec<overlay_inspectors::OverlayInspectorSummary>,
    pub next_offset: Option<i64>,
}

pub(crate) async fn list_for_session(
    store: &PgCoreControlStore,
    session_id: Uuid,
    user_id: Uuid,
    source_id: Option<&str>,
    limit: i64,
    offset: i64,
) -> Result<InspectorPage, ApplicationError> {
    authorize(store, session_id, user_id).await?;
    if !(1..=100).contains(&limit) || offset < 0 {
        return Err(ApplicationError::known_invalid(
            "invalid_page",
            "page",
            "limit must be 1–100 and offset nonnegative",
        ));
    }
    let attachment_id = match source_id {
        Some(source_id) => Some(
            session_attachments::resolve_canonical_session_source(
                store.pool(),
                session_id,
                user_id,
                source_id,
            )
            .await
            .map_err(lifecycle_store_error)?
            .attachment_id(),
        ),
        None => None,
    };
    let mut inspectors = overlay_inspectors::list_session_inspectors(
        store.pool(),
        session_id,
        user_id,
        attachment_id,
        limit + 1,
        offset,
    )
    .await
    .map_err(lifecycle_store_error)?;
    let has_more = inspectors.len() > limit as usize;
    inspectors.truncate(limit as usize);
    Ok(InspectorPage {
        inspectors,
        next_offset: has_more.then(|| offset.saturating_add(limit)),
    })
}

#[derive(Serialize)]
pub(crate) struct InspectorDocument {
    #[serde(flatten)]
    pub inspection: overlay_inspectors::OverlayInspectorInspection,
    pub build: Option<InspectorBuildObservation>,
}

pub(crate) async fn inspect_for_session(
    store: &PgCoreControlStore,
    session_id: Uuid,
    user_id: Uuid,
    inspector_id: Uuid,
) -> Result<InspectorDocument, ApplicationError> {
    let lab_id = authorize(store, session_id, user_id).await?;
    let inspection = overlay_inspectors::inspect_overlay_inspector(
        store.pool(),
        session_id,
        user_id,
        inspector_id,
    )
    .await
    .map_err(lifecycle_store_error)?;
    let mut tx = store
        .pool()
        .begin()
        .await
        .map_err(|error| ApplicationError::known_internal(error.to_string()))?;
    let selection = session_attachments::resolve_attachment_availability_selection_tx(
        &mut tx,
        lab_id,
        session_id,
        user_id,
        inspection.inspector.attachment_id,
    )
    .await
    .map_err(lifecycle_store_error)?;
    tx.commit()
        .await
        .map_err(|error| ApplicationError::known_internal(error.to_string()))?;
    let build = match selection.and_then(|selection| {
        selection
            .surface
            .materialization_binding_id
            .map(|id| (id, selection.selected_authoring_context_id))
    }) {
        Some((binding_id, context_id)) => read_retained_inspector_build(
            store.pool(),
            binding_id,
            context_id,
            &inspection.inspector.package_name,
        )
        .await
        .map_err(lifecycle_store_error)?,
        None => None,
    };
    Ok(InspectorDocument { inspection, build })
}
