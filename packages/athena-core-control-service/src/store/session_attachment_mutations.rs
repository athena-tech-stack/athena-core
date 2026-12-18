//! Durable fencing claims for compute_endpoint-side attachment mutations.
//!
//! A claim is acquired while holding the active shared session and attachment
//! locks, then committed before compute_endpoint I/O. Session archive expires stale
//! claims and refuses to proceed while any live claim remains. Completion and
//! renewal are token-safe and re-enter through the same session-first lock
//! order, so no claim state can be written after archive.

use athena_core_control::LabAction;
use chrono::Duration;
use sqlx::{PgPool, Postgres, Transaction};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{authorization, session_lifecycle::LockedSessionAttachment, StoreError};

mod checkouts;
pub use checkouts::*;

const ACTIVE_ATTACHMENT_CLAIM_CONSTRAINT: &str =
    "uq_session_attachment_mutation_claims_active_attachment";
const MUTATION_CLAIM_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(250);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MutationClaimBusy {
    Attachment(Uuid),
    Checkout(Uuid),
}

impl MutationClaimBusy {
    pub(super) fn into_conflict(self) -> StoreError {
        StoreError::coded_conflict(super::StoreConflictKind::AttachmentMutationBusy)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MutationClaimAttempt<T> {
    Acquired(T),
    Busy(MutationClaimBusy),
}

impl<T> MutationClaimAttempt<T> {
    fn into_fail_fast_result(self) -> Result<T, StoreError> {
        match self {
            Self::Acquired(claim) => Ok(claim),
            Self::Busy(busy) => Err(busy.into_conflict()),
        }
    }
}

fn claim_insert_busy(error: &sqlx::Error, attachment_id: Uuid) -> Option<MutationClaimBusy> {
    match error
        .as_database_error()
        .and_then(|error| error.constraint())
    {
        Some(ACTIVE_ATTACHMENT_CLAIM_CONSTRAINT) => {
            Some(MutationClaimBusy::Attachment(attachment_id))
        }
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttachmentMutationClaim {
    pub id: Uuid,
    pub claim_token: Uuid,
    pub session_id: Uuid,
    pub attachment_id: Uuid,
    pub user_id: Uuid,
    pub authoring_context_id: Uuid,
}

async fn finish_claim_attempt<T>(
    tx: Transaction<'_, Postgres>,
    attempt: MutationClaimAttempt<T>,
) -> Result<MutationClaimAttempt<T>, StoreError> {
    match attempt {
        MutationClaimAttempt::Acquired(claim) => {
            tx.commit().await?;
            Ok(MutationClaimAttempt::Acquired(claim))
        }
        MutationClaimAttempt::Busy(busy) => {
            // A unique-index race leaves PostgreSQL's transaction aborted. A
            // rollback is therefore the one valid finish for every Busy path.
            tx.rollback().await?;
            Ok(MutationClaimAttempt::Busy(busy))
        }
    }
}

fn lease_seconds(lease_duration: Duration) -> Result<i64, StoreError> {
    if lease_duration <= Duration::zero() {
        return Err(StoreError::Validation(
            "attachment mutation lease duration must be positive".to_string(),
        ));
    }
    Ok(lease_duration.num_seconds())
}

async fn authorize_attachment_operation_tx(
    tx: &mut Transaction<'_, Postgres>,
    authorization: &authorization::AuthorizationService,
    lab_id: Uuid,
    user_id: Uuid,
    operation_kind: &str,
) -> Result<(), StoreError> {
    authorization::authorize_lab_action_tx(
        tx,
        authorization,
        lab_id,
        user_id,
        LabAction::ManageAttachments,
    )
    .await?;
    if operation_kind == super::session_attachments::PublicationOperation::Publish.claim_kind() {
        authorization::authorize_lab_action_tx(
            tx,
            authorization,
            lab_id,
            user_id,
            LabAction::PublishCode,
        )
        .await?;
    }
    Ok(())
}

pub async fn claim_visible_attachment_mutation(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    operation_kind: &str,
    lease_duration: Duration,
) -> Result<AttachmentMutationClaim, StoreError> {
    try_claim_visible_attachment_mutation(
        pool,
        authorization,
        lab_id,
        session_id,
        user_id,
        attachment_id,
        operation_kind,
        lease_duration,
    )
    .await?
    .into_fail_fast_result()
}

/// Observe the existing exclusion fence without acquiring or extending it.
pub async fn attachment_mutation_in_progress_tx(
    tx: &mut Transaction<'_, Postgres>,
    attachment_id: Uuid,
) -> Result<bool, StoreError> {
    Ok(sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM session_attachment_mutation_claims \
         WHERE status = 'active' AND lease_expires_at > now() \
           AND attachment_id = $1) AS \"busy!\"",
        attachment_id,
    )
    .fetch_one(&mut **tx)
    .await?)
}

#[derive(Clone, Copy, Debug)]
pub enum AttachmentSelectionFence<'a> {
    Version(i32),
    Sampled {
        agent_id: Option<Uuid>,
        route: &'a athena_core_control::SessionAttachmentRoute,
    },
}

impl<'a> From<i32> for AttachmentSelectionFence<'a> {
    fn from(version: i32) -> Self {
        Self::Version(version)
    }
}

impl AttachmentSelectionFence<'_> {
    pub fn version(self) -> i32 {
        match self {
            Self::Version(version) => version,
            Self::Sampled { route, .. } => route.selection_version,
        }
    }

    pub fn matches(
        self,
        selection: &super::session_attachments::AttachmentSelectionProjection,
    ) -> bool {
        if self.version() != selection.selection_version {
            return false;
        }
        match self {
            Self::Version(_) => true,
            Self::Sampled { route, .. } => {
                route.attachment_id == selection.attachment_id
                    && route.workspace_id == selection.workspace_id
                    && route.authoring_context_id == selection.selected_authoring_context_id
                    && route.branch_name == selection.branch_name
                    && route.published_head_sha == selection.published_head_sha
            }
        }
    }

    pub async fn authorize_sampled_selection(
        self,
        tx: &mut Transaction<'_, Postgres>,
        authorization: &authorization::AuthorizationService,
        lab_id: Uuid,
        session_id: Uuid,
        user_id: Uuid,
        attachment_id: Uuid,
        additional_action: Option<LabAction>,
    ) -> Result<(), StoreError> {
        let Self::Sampled { agent_id, .. } = self else {
            return Ok(());
        };
        if let Some(agent_id) = agent_id {
            let grant = super::rbac::resolve_agent_grant_tx(tx, lab_id, agent_id).await?;
            if grant.session_id != session_id || grant.user_id != user_id {
                return Err(StoreError::Forbidden(
                    "Agent does not own the sampled Session route".to_string(),
                ));
            }
            for action in std::iter::once(LabAction::ManageAttachments).chain(additional_action) {
                grant.authorize_tx(tx, authorization, action).await?;
            }
        }
        let selection = super::session_attachments::resolve_attachment_selection_tx(
            tx,
            lab_id,
            session_id,
            user_id,
            attachment_id,
        )
        .await?;
        if !selection
            .as_ref()
            .is_some_and(|selection| self.matches(selection))
        {
            return Err(StoreError::coded_conflict(
                super::StoreConflictKind::AttachmentSelectionChanged,
            ));
        }
        Ok(())
    }
}

/// Admit a public SessionRepo mutation with caller authority and the selected
/// attachment version fenced in the same transaction as the durable claim.
#[allow(clippy::too_many_arguments)]
pub async fn claim_public_attachment_selection_mutation<'a>(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    principal: &super::session_api_authority::SessionApiPrincipal,
    session_id: Uuid,
    attachment_id: Uuid,
    selection_fence: impl Into<AttachmentSelectionFence<'a>>,
    operation_kind: &str,
    lease_duration: Duration,
) -> Result<AttachmentMutationClaim, StoreError> {
    let selection_fence = selection_fence.into();
    if selection_fence.version() < 1 {
        return Err(StoreError::Validation(
            "attachment expected selection version must be at least 1".to_string(),
        ));
    }
    let (operation_kind, lease_seconds) = claim_inputs(operation_kind, lease_duration)?;
    let mut tx = pool.begin().await?;
    let publish =
        operation_kind == super::session_attachments::PublicationOperation::Publish.claim_kind();
    let authorized = if publish {
        super::session_api_authority::authorize_session_publication_tx(
            &mut tx,
            authorization,
            principal,
            session_id,
        )
        .await?
    } else {
        super::session_api_authority::authorize_session_attachment_mutation_tx(
            &mut tx,
            authorization,
            principal,
            session_id,
        )
        .await?
    };
    let user_id = authorized.authority.principal_user_id;
    let lab_id = authorized.authority.lab_id;
    let locked = super::session_lifecycle::lock_visible_active_session_attachment(
        &mut tx,
        lab_id,
        session_id,
        user_id,
        attachment_id,
    )
    .await?;
    if locked.version != selection_fence.version() {
        return Err(StoreError::coded_conflict(
            super::StoreConflictKind::AttachmentSelectionChanged,
        ));
    }
    selection_fence
        .authorize_sampled_selection(
            &mut tx,
            authorization,
            lab_id,
            session_id,
            user_id,
            attachment_id,
            publish.then_some(LabAction::PublishCode),
        )
        .await?;
    let authoring_context_id =
        resolve_effective_authoring_context_id_tx(&mut tx, locked, user_id).await?;
    let attempt = try_create_attachment_mutation_claim(
        &mut tx,
        locked,
        user_id,
        authoring_context_id,
        None,
        operation_kind,
        lease_seconds,
    )
    .await?;
    finish_claim_attempt(tx, attempt)
        .await?
        .into_fail_fast_result()
}

#[allow(clippy::too_many_arguments)]
async fn try_claim_visible_attachment_mutation(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    operation_kind: &str,
    lease_duration: Duration,
) -> Result<MutationClaimAttempt<AttachmentMutationClaim>, StoreError> {
    let (operation_kind, lease_seconds) = claim_inputs(operation_kind, lease_duration)?;
    let mut tx = pool.begin().await?;
    authorize_attachment_operation_tx(&mut tx, authorization, lab_id, user_id, operation_kind)
        .await?;
    let locked = super::session_lifecycle::lock_visible_active_session_attachment(
        &mut tx,
        lab_id,
        session_id,
        user_id,
        attachment_id,
    )
    .await?;
    let authoring_context_id =
        resolve_effective_authoring_context_id_tx(&mut tx, locked, user_id).await?;
    let attempt = try_create_attachment_mutation_claim(
        &mut tx,
        locked,
        user_id,
        authoring_context_id,
        None,
        operation_kind,
        lease_seconds,
    )
    .await?;
    finish_claim_attempt(tx, attempt).await
}

/// Acquire a claim for a trusted internal mutation that already carries the
/// canonical attachment identity. This preserves the same active
/// session -> attachment lock order and claim serialization as owner-scoped
/// mutations without requiring runtime code to impersonate a user.
pub async fn claim_attachment_mutation(
    pool: &PgPool,
    attachment_id: Uuid,
    user_id: Uuid,
    operation_kind: &str,
    lease_duration: Duration,
) -> Result<AttachmentMutationClaim, StoreError> {
    let (operation_kind, lease_seconds) = claim_inputs(operation_kind, lease_duration)?;
    let mut tx = pool.begin().await?;
    let locked =
        super::session_lifecycle::lock_active_session_attachment(&mut tx, attachment_id).await?;
    let authoring_context_id =
        resolve_effective_authoring_context_id_tx(&mut tx, locked, user_id).await?;
    let attempt = try_create_attachment_mutation_claim(
        &mut tx,
        locked,
        user_id,
        authoring_context_id,
        None,
        operation_kind,
        lease_seconds,
    )
    .await?;
    finish_claim_attempt(tx, attempt)
        .await?
        .into_fail_fast_result()
}

/// Acquire an attachment-scoped claim for an already pinned logical context.
/// This is used by durable staged work whose target must not follow a later
/// branch selection. The expected context must still belong to the attachment's
/// lab and workspace.
#[allow(clippy::too_many_arguments)]
pub async fn claim_visible_attachment_binding_mutation(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
    materialization_binding_id: Uuid,
    operation_kind: &str,
    lease_duration: Duration,
) -> Result<AttachmentMutationClaim, StoreError> {
    try_claim_visible_attachment_binding_mutation(
        pool,
        authorization,
        lab_id,
        session_id,
        user_id,
        attachment_id,
        authoring_context_id,
        materialization_binding_id,
        operation_kind,
        lease_duration,
    )
    .await?
    .into_fail_fast_result()
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn try_claim_visible_attachment_binding_mutation(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
    materialization_binding_id: Uuid,
    operation_kind: &str,
    lease_duration: Duration,
) -> Result<MutationClaimAttempt<AttachmentMutationClaim>, StoreError> {
    let (operation_kind, lease_seconds) = claim_inputs(operation_kind, lease_duration)?;
    let mut tx = pool.begin().await?;
    authorize_attachment_operation_tx(&mut tx, authorization, lab_id, user_id, operation_kind)
        .await?;
    let locked = super::session_lifecycle::lock_visible_active_session_attachment(
        &mut tx,
        lab_id,
        session_id,
        user_id,
        attachment_id,
    )
    .await?;
    validate_attachment_authoring_context_id_tx(&mut tx, locked, authoring_context_id).await?;
    let attempt = try_create_attachment_mutation_claim(
        &mut tx,
        locked,
        user_id,
        authoring_context_id,
        Some(materialization_binding_id),
        operation_kind,
        lease_seconds,
    )
    .await?;
    finish_claim_attempt(tx, attempt).await
}

#[allow(clippy::too_many_arguments)]
pub async fn wait_claim_visible_attachment_binding_mutation(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    authoring_context_id: Uuid,
    materialization_binding_id: Uuid,
    operation_kind: &str,
    lease_duration: Duration,
    cancellation: &CancellationToken,
) -> Result<AttachmentMutationClaim, StoreError> {
    loop {
        if cancellation.is_cancelled() {
            return Err(StoreError::InterruptPending);
        }
        match try_claim_visible_attachment_binding_mutation(
            pool,
            authorization,
            lab_id,
            session_id,
            user_id,
            attachment_id,
            authoring_context_id,
            materialization_binding_id,
            operation_kind,
            lease_duration,
        )
        .await?
        {
            MutationClaimAttempt::Acquired(claim) => return Ok(claim),
            MutationClaimAttempt::Busy(_) => {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err(StoreError::InterruptPending),
                    _ = tokio::time::sleep(MUTATION_CLAIM_POLL_INTERVAL) => {}
                }
            }
        }
    }
}

/// Claim the attachment's currently selected logical context and require it
/// to equal the context reserved by the caller. This is the server-owned
/// prepare-and-run fence: an actor branch switch rolls the claim
/// back before any compute_endpoint or Git request can be dispatched.
#[allow(clippy::too_many_arguments)]
pub async fn claim_visible_selected_attachment_context_mutation(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    expected_authoring_context_id: Uuid,
    operation_kind: &str,
    lease_duration: Duration,
) -> Result<AttachmentMutationClaim, StoreError> {
    try_claim_visible_selected_attachment_context_mutation(
        pool,
        authorization,
        lab_id,
        session_id,
        user_id,
        attachment_id,
        expected_authoring_context_id,
        operation_kind,
        lease_duration,
    )
    .await?
    .into_fail_fast_result()
}

/// Claim the exact attachment selection version compiled into a model step. This is
/// for selection-mutating commands such as placement, where merely matching
/// the branch context would still allow a newer preference/cwd state to be
/// overwritten.
#[allow(clippy::too_many_arguments)]
pub async fn claim_visible_attachment_selection_mutation(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    expected_authoring_context_id: Uuid,
    expected_selection_version: i32,
    operation_kind: &str,
    lease_duration: Duration,
) -> Result<AttachmentMutationClaim, StoreError> {
    if expected_selection_version < 1 {
        return Err(StoreError::Validation(
            "attachment expected selection version must be at least 1".to_string(),
        ));
    }
    let (operation_kind, lease_seconds) = claim_inputs(operation_kind, lease_duration)?;
    let mut tx = pool.begin().await?;
    authorize_attachment_operation_tx(&mut tx, authorization, lab_id, user_id, operation_kind)
        .await?;
    let locked = super::session_lifecycle::lock_visible_active_session_attachment(
        &mut tx,
        lab_id,
        session_id,
        user_id,
        attachment_id,
    )
    .await?;
    if locked.selected_authoring_context_id != expected_authoring_context_id
        || locked.version != expected_selection_version
    {
        return Err(StoreError::coded_conflict(
            super::StoreConflictKind::AttachmentSelectionChanged,
        ));
    }
    validate_attachment_authoring_context_id_tx(&mut tx, locked, expected_authoring_context_id)
        .await?;
    let attempt = try_create_attachment_mutation_claim(
        &mut tx,
        locked,
        user_id,
        expected_authoring_context_id,
        None,
        operation_kind,
        lease_seconds,
    )
    .await?;
    finish_claim_attempt(tx, attempt)
        .await?
        .into_fail_fast_result()
}

#[allow(clippy::too_many_arguments)]
async fn try_claim_visible_selected_attachment_context_mutation(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    expected_authoring_context_id: Uuid,
    operation_kind: &str,
    lease_duration: Duration,
) -> Result<MutationClaimAttempt<AttachmentMutationClaim>, StoreError> {
    let (operation_kind, lease_seconds) = claim_inputs(operation_kind, lease_duration)?;
    let mut tx = pool.begin().await?;
    authorize_attachment_operation_tx(&mut tx, authorization, lab_id, user_id, operation_kind)
        .await?;
    let locked = super::session_lifecycle::lock_visible_active_session_attachment(
        &mut tx,
        lab_id,
        session_id,
        user_id,
        attachment_id,
    )
    .await?;
    let authoring_context_id =
        resolve_effective_authoring_context_id_tx(&mut tx, locked, user_id).await?;
    if authoring_context_id != expected_authoring_context_id {
        return Err(StoreError::Conflict(
            "attachment authoring-context selection changed before mutation".to_string(),
        ));
    }
    let attempt = try_create_attachment_mutation_claim(
        &mut tx,
        locked,
        user_id,
        authoring_context_id,
        None,
        operation_kind,
        lease_seconds,
    )
    .await?;
    finish_claim_attempt(tx, attempt).await
}

#[allow(clippy::too_many_arguments)]
pub async fn wait_claim_visible_selected_attachment_context_mutation(
    pool: &PgPool,
    authorization: &authorization::AuthorizationService,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Uuid,
    expected_authoring_context_id: Uuid,
    operation_kind: &str,
    lease_duration: Duration,
    cancellation: &CancellationToken,
) -> Result<AttachmentMutationClaim, StoreError> {
    loop {
        if cancellation.is_cancelled() {
            return Err(StoreError::InterruptPending);
        }
        match try_claim_visible_selected_attachment_context_mutation(
            pool,
            authorization,
            lab_id,
            session_id,
            user_id,
            attachment_id,
            expected_authoring_context_id,
            operation_kind,
            lease_duration,
        )
        .await?
        {
            MutationClaimAttempt::Acquired(claim) => return Ok(claim),
            MutationClaimAttempt::Busy(_) => {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err(StoreError::InterruptPending),
                    _ = tokio::time::sleep(MUTATION_CLAIM_POLL_INTERVAL) => {}
                }
            }
        }
    }
}

fn claim_inputs(operation_kind: &str, lease_duration: Duration) -> Result<(&str, i64), StoreError> {
    let operation_kind = operation_kind.trim();
    if operation_kind.is_empty() || operation_kind.len() > 64 {
        return Err(StoreError::Validation(
            "attachment mutation operation kind must be 1-64 characters".to_string(),
        ));
    }
    Ok((operation_kind, lease_seconds(lease_duration)?))
}

async fn try_create_attachment_mutation_claim(
    tx: &mut Transaction<'_, Postgres>,
    locked: LockedSessionAttachment,
    user_id: Uuid,
    authoring_context_id: Uuid,
    exact_binding_id: Option<Uuid>,
    operation_kind: &str,
    lease_seconds: i64,
) -> Result<MutationClaimAttempt<AttachmentMutationClaim>, StoreError> {
    if locked.user_id != user_id {
        return Err(StoreError::NotFound {
            entity: "Session attachment",
            id: locked.attachment_id,
        });
    }
    // Claims share the session -> attachment lifecycle locks with archival and
    // compute_endpoint-result persistence. The attachment resolves through the
    // user's selected context while those locks are held. Expire the previous
    // attachment lease before creating another durable operation fence.
    sqlx::query!(
        "UPDATE session_attachment_mutation_claims \
         SET status = 'expired', completed_at = now() \
         WHERE status = 'active' AND lease_expires_at <= now() \
           AND attachment_id = $1",
        locked.attachment_id,
    )
    .execute(&mut **tx)
    .await?;
    let live_claim_id = sqlx::query_scalar!(
        "SELECT id FROM session_attachment_mutation_claims \
         WHERE attachment_id = $1 AND status = 'active' \
           AND lease_expires_at > now() \
         LIMIT 1 FOR UPDATE",
        locked.attachment_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    if live_claim_id.is_some() {
        return Ok(MutationClaimAttempt::Busy(MutationClaimBusy::Attachment(
            locked.attachment_id,
        )));
    }
    // Resolve and fence the checkout before inserting the claim: its foreign
    // key also takes a context lock, which must follow the endpoint lock.
    let surface =
        super::session_attachments::effective_context::resolve_mutation_admission_surface_tx(
            tx,
            locked.attachment_id,
            user_id,
            authoring_context_id,
            exact_binding_id,
        )
        .await?;
    if exact_binding_id.is_some() && surface.is_none() {
        return Err(StoreError::Conflict(
            "pinned mutation binding is unavailable".into(),
        ));
    }
    super::authoring_context_retirement::lock_active_context_tx(tx, authoring_context_id).await?;
    let claim = AttachmentMutationClaim {
        id: Uuid::new_v4(),
        claim_token: Uuid::new_v4(),
        session_id: locked.session_id,
        attachment_id: locked.attachment_id,
        user_id,
        authoring_context_id,
    };
    let inserted = sqlx::query!(
        "INSERT INTO session_attachment_mutation_claims \
             (id, session_id, attachment_id, user_id, authoring_context_id, claim_token, \
              operation_kind, status, lease_expires_at, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, 'active', \
                 now() + ($8::bigint * interval '1 second'), now())",
        claim.id,
        claim.session_id,
        claim.attachment_id,
        user_id,
        claim.authoring_context_id,
        claim.claim_token,
        operation_kind,
        lease_seconds,
    )
    .execute(&mut **tx)
    .await;
    if let Err(error) = inserted {
        return match claim_insert_busy(&error, claim.attachment_id) {
            Some(busy) => Ok(MutationClaimAttempt::Busy(busy)),
            None => Err(StoreError::Database(error)),
        };
    }
    if let Some(surface) = surface {
        if let (Some(binding), Some(endpoint), Some(generation)) = (
            surface.materialization_binding_id,
            surface.host_compute_endpoint_id,
            surface.connection_generation,
        ) {
            if checkout_mutation_in_progress_tx(
                tx,
                claim.authoring_context_id,
                endpoint,
                Some(claim.id),
            )
            .await?
            {
                return Ok(MutationClaimAttempt::Busy(MutationClaimBusy::Checkout(
                    binding,
                )));
            }
            reserve_mutation_checkout_tx(tx, claim, endpoint, generation, Some(binding)).await?;
        }
    }
    Ok(MutationClaimAttempt::Acquired(claim))
}

/// Resolve the logical mutable surface through the canonical attachment
/// effective-context resolver while the lifecycle locks are held.
pub async fn resolve_effective_authoring_context_id_tx(
    tx: &mut Transaction<'_, Postgres>,
    locked: LockedSessionAttachment,
    user_id: Uuid,
) -> Result<Uuid, StoreError> {
    if locked.user_id != user_id {
        return Err(StoreError::NotFound {
            entity: "Session attachment",
            id: locked.attachment_id,
        });
    }
    validate_attachment_authoring_context_id_tx(tx, locked, locked.selected_authoring_context_id)
        .await?;
    Ok(locked.selected_authoring_context_id)
}

/// Validate an explicitly pinned context through the same canonical resolver
/// used by reads, cloning, projection, and runtime targeting.
pub async fn validate_attachment_authoring_context_id_tx(
    tx: &mut Transaction<'_, Postgres>,
    locked: LockedSessionAttachment,
    authoring_context_id: Uuid,
) -> Result<(), StoreError> {
    let valid = sqlx::query_scalar!(
        "SELECT EXISTS ( \
             SELECT 1 FROM session_attachments attachment \
             JOIN athena_sessions session ON session.id = attachment.session_id \
             JOIN authoring_contexts context \
               ON context.id = $2 \
              AND context.lab_id = session.lab_id \
              AND context.workspace_id = attachment.workspace_id \
             WHERE attachment.id = $1 AND attachment.session_id = $3 \
               AND attachment.user_id = $4 \
               AND session.archived_at IS NULL \
               AND session.archive_operation_id IS NULL \
         ) AS \"value!\"",
        locked.attachment_id,
        authoring_context_id,
        locked.session_id,
        locked.user_id
    )
    .fetch_one(&mut **tx)
    .await?;
    if !valid {
        return Err(StoreError::Validation(
            "attachment mutation context belongs to another workspace".to_string(),
        ));
    }
    Ok(())
}

/// Hold the existing live claim and lifecycle fences without extending its
/// authority. Postflight transactions use this before committing their result.
pub async fn lock_live_attachment_mutation_claim_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: AttachmentMutationClaim,
) -> Result<(), StoreError> {
    let locked =
        super::session_lifecycle::lock_active_session_attachment(tx, claim.attachment_id).await?;
    if locked.session_id != claim.session_id || locked.user_id != claim.user_id {
        return Err(StoreError::NotFound {
            entity: "Session attachment mutation claim",
            id: claim.id,
        });
    }
    validate_attachment_authoring_context_id_tx(tx, locked, claim.authoring_context_id).await?;
    let active = sqlx::query_scalar!(
        "SELECT id FROM session_attachment_mutation_claims \
         WHERE id = $1 AND claim_token = $2 AND session_id = $3 \
           AND attachment_id = $4 AND user_id = $5 AND authoring_context_id = $6 \
           AND status = 'active' AND lease_expires_at > now() FOR UPDATE",
        claim.id,
        claim.claim_token,
        claim.session_id,
        claim.attachment_id,
        claim.user_id,
        claim.authoring_context_id,
    )
    .fetch_optional(&mut **tx)
    .await?;
    if active.is_none() {
        return Err(StoreError::Conflict(
            "attachment mutation claim is no longer active".to_string(),
        ));
    }
    Ok(())
}

pub async fn renew_attachment_mutation_claim(
    pool: &PgPool,
    claim: AttachmentMutationClaim,
    lease_duration: Duration,
) -> Result<(), StoreError> {
    let lease_seconds = lease_seconds(lease_duration)?;
    let mut tx = pool.begin().await?;
    lock_live_attachment_mutation_claim_tx(&mut tx, claim).await?;
    sqlx::query!(
        "UPDATE session_attachment_mutation_claims \
         SET lease_expires_at = GREATEST(lease_expires_at, now() + ($2::bigint * interval '1 second')) \
         WHERE id = $1",
        claim.id, lease_seconds,
    ).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}

/// Retain an existing live claim through a durable operation's exact deadline.
/// The caller admits the operation in the same transaction.
pub async fn extend_attachment_mutation_claim_until_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: AttachmentMutationClaim,
    expires_at: chrono::DateTime<chrono::Utc>,
) -> Result<(), StoreError> {
    lock_live_attachment_mutation_claim_tx(tx, claim).await?;
    sqlx::query!(
        "UPDATE session_attachment_mutation_claims \
         SET lease_expires_at = GREATEST(lease_expires_at, $2) WHERE id = $1",
        claim.id,
        expires_at,
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Bound how long an unresolved attachment mutation may continue blocking its
/// exact logical surface after the caller has stopped waiting for an outcome.
pub async fn cap_attachment_mutation_claim_lease(
    pool: &PgPool,
    claim: AttachmentMutationClaim,
    max_remaining: Duration,
) -> Result<(), StoreError> {
    let lease_seconds = lease_seconds(max_remaining)?;
    let mut tx = pool.begin().await?;
    let locked =
        super::session_lifecycle::lock_active_session_attachment(&mut tx, claim.attachment_id)
            .await?;
    if locked.session_id != claim.session_id || locked.user_id != claim.user_id {
        return Err(StoreError::NotFound {
            entity: "Session attachment mutation claim",
            id: claim.id,
        });
    }
    let updated = sqlx::query!(
        "UPDATE session_attachment_mutation_claims \
         SET lease_expires_at = LEAST( \
             lease_expires_at, now() + ($3::bigint * interval '1 second')) \
         WHERE id = $1 AND claim_token = $2 AND session_id = $4 \
           AND attachment_id = $5 AND user_id = $6 AND authoring_context_id = $7 \
           AND status = 'active' \
           AND lease_expires_at > now()",
        claim.id,
        claim.claim_token,
        lease_seconds,
        claim.session_id,
        claim.attachment_id,
        claim.user_id,
        claim.authoring_context_id,
    )
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "attachment mutation claim is no longer active".to_string(),
        ));
    }
    tx.commit().await?;
    Ok(())
}

pub async fn complete_attachment_mutation_claim(
    pool: &PgPool,
    claim: AttachmentMutationClaim,
    succeeded: bool,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    complete_attachment_mutation_claim_tx(&mut tx, claim, succeeded).await?;
    tx.commit().await?;
    Ok(())
}

/// Abandon one exact attachment mutation workflow without consulting the
/// attachment's current branch selection.
///
/// This is the cleanup boundary for daemon work that was admitted under an
/// older selection or authoring policy. The immutable claim token and geometry
/// identify what may be released; current mutable routing state must not make
/// cleanup impossible.
pub async fn abandon_attachment_mutation_claim(
    pool: &PgPool,
    claim: AttachmentMutationClaim,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    abandon_attachment_mutation_claim_tx(&mut tx, claim).await?;
    tx.commit().await?;
    Ok(())
}

pub async fn abandon_attachment_mutation_claim_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: AttachmentMutationClaim,
) -> Result<(), StoreError> {
    let locked =
        super::session_lifecycle::lock_active_session_attachment(tx, claim.attachment_id).await?;
    if locked.session_id != claim.session_id || locked.user_id != claim.user_id {
        return Err(StoreError::NotFound {
            entity: "Session attachment mutation claim",
            id: claim.id,
        });
    }
    let updated = sqlx::query!(
        "UPDATE session_attachment_mutation_claims \
         SET status = 'failed', completed_at = now() \
         WHERE id = $1 AND claim_token = $2 AND session_id = $3 \
           AND attachment_id = $4 AND user_id = $5 AND authoring_context_id = $6 \
           AND status = 'active'",
        claim.id,
        claim.claim_token,
        claim.session_id,
        claim.attachment_id,
        claim.user_id,
        claim.authoring_context_id,
    )
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "attachment mutation claim is no longer active".to_string(),
        ));
    }
    Ok(())
}

/// Complete a claim inside a caller-owned postflight transaction. The caller
/// may persist the compute_endpoint result after this function returns and commit both
/// effects atomically; the lifecycle locks remain held until that commit.
pub async fn complete_attachment_mutation_claim_tx(
    tx: &mut Transaction<'_, Postgres>,
    claim: AttachmentMutationClaim,
    succeeded: bool,
) -> Result<(), StoreError> {
    let locked =
        super::session_lifecycle::lock_active_session_attachment(tx, claim.attachment_id).await?;
    if locked.session_id != claim.session_id || locked.user_id != claim.user_id {
        return Err(StoreError::NotFound {
            entity: "Session attachment mutation claim",
            id: claim.id,
        });
    }
    validate_attachment_authoring_context_id_tx(tx, locked, claim.authoring_context_id).await?;
    let status = if succeeded { "completed" } else { "failed" };
    let updated = sqlx::query!(
        "UPDATE session_attachment_mutation_claims \
         SET status = $3, completed_at = now() \
         WHERE id = $1 AND claim_token = $2 AND session_id = $4 \
           AND attachment_id = $5 AND user_id = $6 AND authoring_context_id = $7 \
           AND status = 'active'",
        claim.id,
        claim.claim_token,
        status,
        claim.session_id,
        claim.attachment_id,
        claim.user_id,
        claim.authoring_context_id,
    )
    .execute(&mut **tx)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::Conflict(
            "attachment mutation claim is no longer active".to_string(),
        ));
    }
    Ok(())
}
