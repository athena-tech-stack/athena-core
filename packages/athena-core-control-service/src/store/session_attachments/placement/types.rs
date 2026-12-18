//! Placement intent, strategy, plan, and observation contracts.

use athena_core_control::authoring_placement::AuthoringPlacementScope;
use uuid::Uuid;

use crate::store::session_attachment_mutations::AttachmentMutationClaim;

/// Caller placement intent. Explicit adoption preserves the destination checkout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttachmentPlacementPolicy {
    Automatic,
    ReuseExisting,
    Portable,
    PublishedHead,
    Adopt,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttachmentPlacementStrategy {
    ReuseExisting,
    Portable,
    PublishedHead,
    Adopt,
    AdoptExisting,
}

impl AttachmentPlacementStrategy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReuseExisting => "reuse_existing",
            Self::Portable => "portable",
            Self::PublishedHead => "published_head",
            Self::Adopt => "adopt",
            Self::AdoptExisting => "adopt_existing",
        }
    }
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ManagedWorktreeAdoptionSource {
    pub binding_id: Uuid,
    pub compute_endpoint_id: Uuid,
    pub materialized_path: String,
}

/// Git-discovered checkout. Automatic continuity additionally pins its old binding.
#[derive(Debug, Clone)]
pub struct ManagedWorktreeAdoption {
    pub source_binding_id: Option<Uuid>,
    pub worktree_path: String,
}

#[derive(Debug, Clone)]
pub struct AttachmentPlacementPlan {
    pub intent_id: Uuid,
    pub operation_id: Uuid,
    pub claim: AttachmentMutationClaim,
    pub strategy: AttachmentPlacementStrategy,
    pub lab_id: Uuid,
    pub workspace_id: Uuid,
    pub authoring_context_id: Uuid,
    pub authoring_placement_scope: AuthoringPlacementScope,
    pub target_compute_endpoint_id: Uuid,
    pub target_connection_generation: i64,
    pub target_repository_mount_path: String,
    pub target_repository_remote_name: String,
    pub target_kind: String,
    pub target_materialization_binding_id: Option<Uuid>,
    pub target_materialized_path: Option<String>,
    pub source_materialization_binding_id: Option<Uuid>,
    pub source_compute_endpoint_id: Option<Uuid>,
    pub branch_name: String,
    pub published_head_sha: Option<String>,
    pub requires_ensure: bool,
}

#[derive(Debug, Clone)]
pub struct AttachmentPlacementObservation {
    pub target_kind: String,
    pub authoring_context_id: Uuid,
    pub branch_name: String,
    pub head_sha: String,
    pub is_dirty: bool,
    pub materialized_path: String,
}
