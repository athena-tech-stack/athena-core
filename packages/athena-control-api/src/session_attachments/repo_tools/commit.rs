use athena_core_control_service::store::{
    authorization::AuthorizationService,
    session_attachment_mutations::{
        claim_visible_attachment_binding_mutation,
        claim_visible_selected_attachment_context_mutation,
        wait_claim_visible_attachment_binding_mutation,
        wait_claim_visible_selected_attachment_context_mutation, AttachmentMutationClaim,
    },
    StoreError,
};
use chrono::Duration;
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const OPERATION_KIND: &str = "materialization_commit";

#[allow(clippy::too_many_arguments)]
pub(super) async fn claim_attachment_commit_mutation(
    pool: &PgPool,
    authorization: &AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
    pinned_binding_id: Option<Uuid>,
    wait_for_takeover: bool,
    lease_duration: Duration,
    cancellation: &CancellationToken,
) -> Result<AttachmentMutationClaim, StoreError> {
    match (pinned_binding_id, wait_for_takeover) {
        (Some(binding_id), true) => {
            wait_claim_visible_attachment_binding_mutation(
                pool,
                authorization,
                lab_id,
                session_id,
                user_id,
                attachment_id,
                authoring_context_id,
                binding_id,
                OPERATION_KIND,
                lease_duration,
                cancellation,
            )
            .await
        }
        (Some(binding_id), false) => {
            claim_visible_attachment_binding_mutation(
                pool,
                authorization,
                lab_id,
                session_id,
                user_id,
                attachment_id,
                authoring_context_id,
                binding_id,
                OPERATION_KIND,
                lease_duration,
            )
            .await
        }
        (None, true) => {
            wait_claim_visible_selected_attachment_context_mutation(
                pool,
                authorization,
                lab_id,
                session_id,
                user_id,
                attachment_id,
                authoring_context_id,
                OPERATION_KIND,
                lease_duration,
                cancellation,
            )
            .await
        }
        (None, false) => {
            claim_visible_selected_attachment_context_mutation(
                pool,
                authorization,
                lab_id,
                session_id,
                user_id,
                attachment_id,
                authoring_context_id,
                OPERATION_KIND,
                lease_duration,
            )
            .await
        }
    }
}

pub(super) fn attachment_commit_command_scope(
    mutation_claim_id: Uuid,
    mutation_claim_token: Uuid,
    preparing_run_id: Option<Uuid>,
) -> String {
    preparing_run_id.map_or_else(
        || format!("attachment-commit:{mutation_claim_id}:{mutation_claim_token}"),
        |run_id| format!("publish-and-run:{run_id}:git-commit"),
    )
}
