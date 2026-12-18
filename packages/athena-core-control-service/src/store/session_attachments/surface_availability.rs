//! Canonical, pure policy for session-surface availability.
//!
//! Persistence owns the facts. This module is the only owner that interprets
//! those facts into checkout, spawn, preview, publish, and run decisions.

fn clean(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SurfaceLifecycle {
    Ready,
    Dirty,
    Unpublished,
    Diverged,
    PendingInitialization,
    HostUnavailable,
    Error,
}

impl SurfaceLifecycle {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Dirty => "dirty",
            Self::Unpublished => "unpublished",
            Self::Diverged => "diverged",
            Self::PendingInitialization => "pending_initialization",
            Self::HostUnavailable => "host_unavailable",
            Self::Error => "error",
        }
    }

    /// Apply a verified live worktree observation without erasing lifecycle
    /// facts that require an explicit domain transition. In particular,
    /// divergence is cleared only by successful reconciliation, never by a
    /// later clean status probe.
    pub fn after_verified_live_observation(self, is_dirty: bool, unpublished: bool) -> Self {
        match self {
            Self::Diverged | Self::PendingInitialization | Self::Error => self,
            _ if is_dirty => Self::Dirty,
            _ if unpublished => Self::Unpublished,
            _ => Self::Ready,
        }
    }

    fn with_live_observation(
        self,
        head_sha: Option<&str>,
        published_head_sha: Option<&str>,
        is_dirty: bool,
    ) -> Self {
        // Dirty and unpublished are effective-provenance projections. A
        // private attachment may select a different context than the one that
        // last wrote its workspace handle state, so live selected-context
        // facts refine those three ordinary states. Durable divergence and
        // operational lifecycle states remain fail-closed until an explicit
        // transition.
        if !matches!(self, Self::Ready | Self::Dirty | Self::Unpublished) {
            return self;
        }
        if is_dirty {
            return Self::Dirty;
        }
        if head_sha.is_some() && head_sha != published_head_sha {
            return Self::Unpublished;
        }
        Self::Ready
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SurfaceFacts {
    pub lifecycle: SurfaceLifecycle,
    /// A preparation failure fenced to the current attachment selection.
    pub preparation_failed: bool,
    pub worktree_path: Option<String>,
    pub branch_name: Option<String>,
    pub attachment_seed_branch_name: Option<String>,
    /// Exact immutable seed while the attachment remains on its admitted
    /// authoring context. Callers must omit this after a branch switch.
    pub initial_seed_commit_sha: Option<String>,
    pub default_branch_name: String,
    pub head_sha: Option<String>,
    pub published_head_sha: Option<String>,
    pub is_dirty: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckoutStatus {
    WaitingForComputeEndpoint,
    HostUnavailable,
    InitializationFailed,
    WorktreeUnavailable,
    Uncommitted,
    Unpublished,
    Diverged,
    Ready,
}

impl CheckoutStatus {
    pub fn label(self) -> &'static str {
        match self {
            Self::WaitingForComputeEndpoint => "Waiting for compute_endpoint",
            Self::HostUnavailable => "Worktree unavailable — resync",
            Self::InitializationFailed => "Init failed",
            Self::WorktreeUnavailable => "Worktree unavailable",
            Self::Uncommitted => "Uncommitted",
            Self::Unpublished => "Unpublished",
            Self::Diverged => "Diverged",
            Self::Ready => "Ready",
        }
    }

    pub fn unavailable(self) -> bool {
        matches!(
            self,
            Self::HostUnavailable | Self::InitializationFailed | Self::WorktreeUnavailable
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpawnDecision {
    pub default_seed_branch_name: String,
    pub offline_helper_text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SurfaceBlockReason {
    PendingInitialization,
    PendingInitializationUnpublished,
    HostUnavailable,
    WorktreeUnavailable,
    MissingHead,
    MissingPublishedSnapshot,
    InitializationFailed,
    Diverged,
    Dirty,
    Unpublished,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunPinningReason {
    PreviewSourceUnavailable,
    DirtyLiveSource,
    UnpublishedLiveSource,
    OfflineNewerUnpublishedHead,
    MissingPublishedSnapshot,
}

impl RunPinningReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PreviewSourceUnavailable => "preview_source_unavailable",
            Self::DirtyLiveSource => "dirty_live_source",
            Self::UnpublishedLiveSource => "unpublished_live_source",
            Self::OfflineNewerUnpublishedHead => "offline_newer_unpublished_head",
            Self::MissingPublishedSnapshot => "missing_published_snapshot",
        }
    }

    pub fn requires_publish(self) -> bool {
        matches!(
            self,
            Self::DirtyLiveSource | Self::UnpublishedLiveSource | Self::MissingPublishedSnapshot
        )
    }
}

impl SurfaceBlockReason {
    pub fn code(self) -> &'static str {
        match self {
            Self::PendingInitialization => "pending_initialization",
            Self::PendingInitializationUnpublished => "pending_initialization_unpublished",
            Self::HostUnavailable => "host_unavailable",
            Self::WorktreeUnavailable => "worktree_unavailable",
            Self::MissingHead => "missing_head",
            Self::MissingPublishedSnapshot => "missing_published_snapshot",
            Self::InitializationFailed => "initialization_failed",
            Self::Diverged => "diverged",
            Self::Dirty => "dirty",
            Self::Unpublished => "unpublished",
        }
    }

    /// Stable browser run-preparation reason derived from the canonical
    /// surface decision. This is presentation metadata, not a second gate.
    pub fn run_pinning_reason(self) -> RunPinningReason {
        match self {
            Self::Dirty => RunPinningReason::DirtyLiveSource,
            Self::Unpublished => RunPinningReason::UnpublishedLiveSource,
            Self::PendingInitializationUnpublished => RunPinningReason::OfflineNewerUnpublishedHead,
            Self::MissingPublishedSnapshot => RunPinningReason::MissingPublishedSnapshot,
            Self::PendingInitialization
            | Self::HostUnavailable
            | Self::WorktreeUnavailable
            | Self::MissingHead
            | Self::InitializationFailed
            | Self::Diverged => RunPinningReason::PreviewSourceUnavailable,
        }
    }

    fn run_message(self, seed_branch: Option<&str>) -> String {
        match self {
            Self::PendingInitialization => pending_initialization_message(seed_branch),
            Self::PendingInitializationUnpublished => {
                "A session attachment is pending initialization and its latest committed head is not published. Reconnect and publish before running."
                    .to_string()
            }
            Self::HostUnavailable => {
                "A session attachment host is unavailable and no published commit is recorded. Reconnect and publish before running."
                    .to_string()
            }
            Self::WorktreeUnavailable => {
                "A session attachment worktree is unavailable. Reconnect or rematerialize it before running."
                    .to_string()
            }
            Self::MissingHead => "A session attachment has no commits yet.".to_string(),
            Self::MissingPublishedSnapshot => {
                "A session attachment has no published snapshot. Publish it before running."
                    .to_string()
            }
            Self::InitializationFailed => {
                "A session attachment failed to initialize.".to_string()
            }
            Self::Diverged => {
                "A session attachment diverged. Reconcile it before running.".to_string()
            }
            Self::Dirty => {
                "A session attachment has uncommitted changes. Commit before running.".to_string()
            }
            Self::Unpublished => {
                "A session attachment has unpublished changes. Publish before running.".to_string()
            }
        }
    }

    fn publish_message(self, seed_branch: Option<&str>) -> String {
        match self {
            Self::PendingInitialization | Self::PendingInitializationUnpublished => {
                pending_initialization_message(seed_branch)
            }
            Self::HostUnavailable => {
                "Session attachment host is unavailable. Reconnect or rematerialize this repo before publishing."
                    .to_string()
            }
            Self::WorktreeUnavailable => {
                "Session attachment worktree is unavailable. Reconnect or rematerialize this repo before publishing."
                    .to_string()
            }
            Self::MissingHead => "A session attachment has no commits yet.".to_string(),
            Self::MissingPublishedSnapshot => {
                "A session attachment has no published snapshot.".to_string()
            }
            Self::InitializationFailed => {
                "A session attachment failed to initialize.".to_string()
            }
            Self::Diverged => {
                "A session attachment diverged. Reconcile it before publishing.".to_string()
            }
            Self::Dirty => {
                "A session attachment has uncommitted changes. Commit before publishing."
                    .to_string()
            }
            Self::Unpublished => {
                "A session attachment has unpublished changes.".to_string()
            }
        }
    }

    fn reconcile_message(self, seed_branch: Option<&str>) -> String {
        match self {
            Self::PendingInitialization | Self::PendingInitializationUnpublished => {
                pending_initialization_message(seed_branch)
            }
            Self::HostUnavailable => {
                "Session attachment host is unavailable. Reconnect or rematerialize this repo before reconciling."
                    .to_string()
            }
            Self::WorktreeUnavailable => {
                "Session attachment worktree is unavailable. Reconnect or rematerialize this repo before reconciling."
                    .to_string()
            }
            Self::MissingHead => "A session attachment has no commits yet.".to_string(),
            Self::MissingPublishedSnapshot => {
                "A session attachment has no published snapshot.".to_string()
            }
            Self::InitializationFailed => {
                "A session attachment failed to initialize.".to_string()
            }
            Self::Diverged => {
                "A session attachment diverged and must be reconciled.".to_string()
            }
            Self::Dirty => {
                "A session attachment has uncommitted changes. Commit or discard them before reconciling."
                    .to_string()
            }
            Self::Unpublished => {
                "A session attachment has unpublished changes.".to_string()
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunAvailability {
    PublishedSnapshot {
        commit_sha: String,
        warning: Option<String>,
    },
    Blocked {
        reason: SurfaceBlockReason,
        message: String,
    },
}

impl RunAvailability {
    pub fn allowed(&self) -> bool {
        matches!(self, Self::PublishedSnapshot { .. })
    }

    pub fn warning(&self) -> Option<&str> {
        match self {
            Self::PublishedSnapshot { warning, .. } => warning.as_deref(),
            Self::Blocked { .. } => None,
        }
    }

    pub fn block_message(&self) -> Option<&str> {
        match self {
            Self::Blocked { message, .. } => Some(message),
            Self::PublishedSnapshot { .. } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishAvailability {
    Ready {
        head_sha: String,
    },
    Blocked {
        reason: SurfaceBlockReason,
        message: String,
    },
}

impl PublishAvailability {
    pub fn allowed(&self) -> bool {
        matches!(self, Self::Ready { .. })
    }

    pub fn block_message(&self) -> Option<&str> {
        match self {
            Self::Blocked { message, .. } => Some(message),
            Self::Ready { .. } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconcileAvailability {
    Ready {
        head_sha: String,
    },
    Blocked {
        reason: SurfaceBlockReason,
        message: String,
    },
}

impl ReconcileAvailability {
    pub fn allowed(&self) -> bool {
        matches!(self, Self::Ready { .. })
    }

    pub fn block_message(&self) -> Option<&str> {
        match self {
            Self::Blocked { message, .. } => Some(message),
            Self::Ready { .. } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreviewAvailability {
    Live { head_sha: String, is_dirty: bool },
    PublishedSnapshot { commit_sha: String },
    Blocked { reason: SurfaceBlockReason },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SurfaceAvailabilityDecision {
    pub lifecycle: SurfaceLifecycle,
    pub checkout: CheckoutStatus,
    pub spawn: SpawnDecision,
    pub preview: PreviewAvailability,
    pub run: RunAvailability,
    pub publish: PublishAvailability,
    pub reconcile: ReconcileAvailability,
}

impl SurfaceAvailabilityDecision {
    pub fn derive(facts: SurfaceFacts) -> Self {
        let worktree_path = clean(facts.worktree_path.as_deref());
        let branch_name = clean(facts.branch_name.as_deref());
        let seed_branch = clean(facts.attachment_seed_branch_name.as_deref());
        let initial_seed_commit_sha = clean(facts.initial_seed_commit_sha.as_deref());
        let default_branch =
            clean(Some(&facts.default_branch_name)).unwrap_or_else(|| "main".to_string());
        let head_sha = clean(facts.head_sha.as_deref());
        let published_head_sha = clean(facts.published_head_sha.as_deref());
        let lifecycle = facts.lifecycle.with_live_observation(
            head_sha.as_deref(),
            published_head_sha.as_deref(),
            facts.is_dirty,
        );
        let spawn = spawn_decision(
            branch_name.as_deref(),
            seed_branch.as_deref(),
            &default_branch,
            published_head_sha.as_deref(),
        );

        let checkout = checkout_status(
            lifecycle,
            worktree_path.as_deref(),
            facts.preparation_failed,
        );
        let run = run_availability(
            lifecycle,
            worktree_path.as_deref(),
            head_sha.as_deref(),
            published_head_sha.as_deref(),
            seed_branch.as_deref(),
            initial_seed_commit_sha.as_deref(),
        );
        let publish = publish_availability(
            lifecycle,
            worktree_path.as_deref(),
            head_sha.as_deref(),
            seed_branch.as_deref(),
        );
        let reconcile = reconcile_availability(
            lifecycle,
            worktree_path.as_deref(),
            head_sha.as_deref(),
            seed_branch.as_deref(),
        );
        let preview = preview_availability(
            lifecycle,
            worktree_path.as_deref(),
            head_sha.as_deref(),
            published_head_sha.as_deref(),
            initial_seed_commit_sha.as_deref(),
        );
        Self {
            lifecycle,
            checkout,
            spawn,
            preview,
            run,
            publish,
            reconcile,
        }
    }
}

fn checkout_status(
    lifecycle: SurfaceLifecycle,
    worktree_path: Option<&str>,
    preparation_failed: bool,
) -> CheckoutStatus {
    match lifecycle {
        SurfaceLifecycle::PendingInitialization if preparation_failed => {
            CheckoutStatus::InitializationFailed
        }
        SurfaceLifecycle::PendingInitialization => CheckoutStatus::WaitingForComputeEndpoint,
        SurfaceLifecycle::HostUnavailable => CheckoutStatus::HostUnavailable,
        SurfaceLifecycle::Error => CheckoutStatus::InitializationFailed,
        _ if worktree_path.is_none() => CheckoutStatus::WorktreeUnavailable,
        SurfaceLifecycle::Dirty => CheckoutStatus::Uncommitted,
        SurfaceLifecycle::Unpublished => CheckoutStatus::Unpublished,
        SurfaceLifecycle::Diverged => CheckoutStatus::Diverged,
        SurfaceLifecycle::Ready => CheckoutStatus::Ready,
    }
}

fn spawn_decision(
    branch_name: Option<&str>,
    seed_branch: Option<&str>,
    default_branch: &str,
    published_head_sha: Option<&str>,
) -> SpawnDecision {
    let effective_seed = branch_name.or(seed_branch);
    let default_seed_branch_name = if published_head_sha.is_some() {
        branch_name
            .or(effective_seed)
            .unwrap_or(default_branch)
            .to_string()
    } else {
        effective_seed.unwrap_or(default_branch).to_string()
    };
    let offline_helper_text = if published_head_sha.is_some() {
        format!(
            "Will initialize from published session branch {} when connected.",
            branch_name.unwrap_or(&default_seed_branch_name)
        )
    } else if effective_seed.is_some() {
        format!("Will initialize from seed branch {default_seed_branch_name} when connected.")
    } else {
        format!("Will initialize from repository default branch {default_branch} when connected.")
    };
    SpawnDecision {
        default_seed_branch_name,
        offline_helper_text,
    }
}

fn run_availability(
    lifecycle: SurfaceLifecycle,
    worktree_path: Option<&str>,
    head_sha: Option<&str>,
    published_head_sha: Option<&str>,
    seed_branch: Option<&str>,
    initial_seed_commit_sha: Option<&str>,
) -> RunAvailability {
    let blocked = |reason: SurfaceBlockReason| RunAvailability::Blocked {
        reason,
        message: reason.run_message(seed_branch),
    };
    let immutable_commit_sha = published_head_sha.or(initial_seed_commit_sha);

    if lifecycle == SurfaceLifecycle::Dirty {
        return blocked(SurfaceBlockReason::Dirty);
    }
    if lifecycle == SurfaceLifecycle::Diverged {
        return blocked(SurfaceBlockReason::Diverged);
    }
    if lifecycle == SurfaceLifecycle::Error {
        return blocked(SurfaceBlockReason::InitializationFailed);
    }
    if lifecycle == SurfaceLifecycle::Unpublished && head_sha != immutable_commit_sha {
        return blocked(SurfaceBlockReason::Unpublished);
    }
    if lifecycle == SurfaceLifecycle::PendingInitialization
        && head_sha.is_some()
        && head_sha != immutable_commit_sha
    {
        return blocked(SurfaceBlockReason::PendingInitializationUnpublished);
    }

    if let Some(commit_sha) = immutable_commit_sha {
        let warning = match lifecycle {
            SurfaceLifecycle::HostUnavailable if published_head_sha.is_some() => Some(
                "Session attachment host is unavailable. This run will use the last published commit recorded for this surface."
                    .to_string(),
            ),
            SurfaceLifecycle::HostUnavailable => Some(
                "Session attachment host is unavailable. This run will use the exact initial seed snapshot."
                    .to_string(),
            ),
            SurfaceLifecycle::PendingInitialization => {
                Some(pending_initialization_message(seed_branch))
            }
            _ if published_head_sha.is_none() => Some(
                "This run will use the exact initial seed snapshot until the session branch is published."
                    .to_string(),
            ),
            _ => None,
        };
        return RunAvailability::PublishedSnapshot {
            commit_sha: commit_sha.to_string(),
            warning,
        };
    }

    match lifecycle {
        SurfaceLifecycle::PendingInitialization => {
            return blocked(SurfaceBlockReason::PendingInitialization)
        }
        SurfaceLifecycle::HostUnavailable => return blocked(SurfaceBlockReason::HostUnavailable),
        SurfaceLifecycle::Ready | SurfaceLifecycle::Unpublished => {}
        SurfaceLifecycle::Dirty | SurfaceLifecycle::Diverged | SurfaceLifecycle::Error => {
            unreachable!("handled above")
        }
    }
    if worktree_path.is_none() {
        return blocked(SurfaceBlockReason::WorktreeUnavailable);
    }
    if head_sha.is_none() {
        return blocked(SurfaceBlockReason::MissingHead);
    }
    blocked(SurfaceBlockReason::MissingPublishedSnapshot)
}

fn publish_availability(
    lifecycle: SurfaceLifecycle,
    worktree_path: Option<&str>,
    head_sha: Option<&str>,
    seed_branch: Option<&str>,
) -> PublishAvailability {
    let blocked = |reason: SurfaceBlockReason| PublishAvailability::Blocked {
        reason,
        message: reason.publish_message(seed_branch),
    };
    match lifecycle {
        SurfaceLifecycle::PendingInitialization => {
            return blocked(SurfaceBlockReason::PendingInitialization)
        }
        SurfaceLifecycle::HostUnavailable => return blocked(SurfaceBlockReason::HostUnavailable),
        SurfaceLifecycle::Error => return blocked(SurfaceBlockReason::InitializationFailed),
        SurfaceLifecycle::Diverged => return blocked(SurfaceBlockReason::Diverged),
        SurfaceLifecycle::Dirty => return blocked(SurfaceBlockReason::Dirty),
        SurfaceLifecycle::Ready | SurfaceLifecycle::Unpublished => {}
    }
    if worktree_path.is_none() {
        return blocked(SurfaceBlockReason::WorktreeUnavailable);
    }
    head_sha.map_or_else(
        || blocked(SurfaceBlockReason::MissingHead),
        |head_sha| PublishAvailability::Ready {
            head_sha: head_sha.to_string(),
        },
    )
}

fn reconcile_availability(
    lifecycle: SurfaceLifecycle,
    worktree_path: Option<&str>,
    head_sha: Option<&str>,
    seed_branch: Option<&str>,
) -> ReconcileAvailability {
    let blocked = |reason: SurfaceBlockReason| ReconcileAvailability::Blocked {
        reason,
        message: reason.reconcile_message(seed_branch),
    };
    match lifecycle {
        SurfaceLifecycle::PendingInitialization => {
            return blocked(SurfaceBlockReason::PendingInitialization)
        }
        SurfaceLifecycle::HostUnavailable => return blocked(SurfaceBlockReason::HostUnavailable),
        SurfaceLifecycle::Error => return blocked(SurfaceBlockReason::InitializationFailed),
        SurfaceLifecycle::Dirty => return blocked(SurfaceBlockReason::Dirty),
        SurfaceLifecycle::Ready | SurfaceLifecycle::Unpublished | SurfaceLifecycle::Diverged => {}
    }
    if worktree_path.is_none() {
        return blocked(SurfaceBlockReason::WorktreeUnavailable);
    }
    head_sha.map_or_else(
        || blocked(SurfaceBlockReason::MissingHead),
        |head_sha| ReconcileAvailability::Ready {
            head_sha: head_sha.to_string(),
        },
    )
}

fn preview_availability(
    lifecycle: SurfaceLifecycle,
    worktree_path: Option<&str>,
    head_sha: Option<&str>,
    published_head_sha: Option<&str>,
    initial_seed_commit_sha: Option<&str>,
) -> PreviewAvailability {
    let immutable_commit_sha = published_head_sha.or(initial_seed_commit_sha);
    match lifecycle {
        SurfaceLifecycle::Diverged => PreviewAvailability::Blocked {
            reason: SurfaceBlockReason::Diverged,
        },
        SurfaceLifecycle::Error => PreviewAvailability::Blocked {
            reason: SurfaceBlockReason::InitializationFailed,
        },
        SurfaceLifecycle::Dirty => match (worktree_path, head_sha) {
            (Some(_), Some(head_sha)) => PreviewAvailability::Live {
                head_sha: head_sha.to_string(),
                is_dirty: true,
            },
            _ => PreviewAvailability::Blocked {
                reason: SurfaceBlockReason::Dirty,
            },
        },
        SurfaceLifecycle::Unpublished if head_sha != immutable_commit_sha => {
            match (worktree_path, head_sha) {
                (Some(_), Some(head_sha)) => PreviewAvailability::Live {
                    head_sha: head_sha.to_string(),
                    is_dirty: false,
                },
                (None, _) => PreviewAvailability::Blocked {
                    reason: SurfaceBlockReason::WorktreeUnavailable,
                },
                (_, None) => PreviewAvailability::Blocked {
                    reason: SurfaceBlockReason::MissingHead,
                },
            }
        }
        _ => immutable_commit_sha.map_or_else(
            || {
                let reason = match lifecycle {
                    SurfaceLifecycle::PendingInitialization => {
                        SurfaceBlockReason::PendingInitialization
                    }
                    SurfaceLifecycle::HostUnavailable => SurfaceBlockReason::HostUnavailable,
                    SurfaceLifecycle::Ready | SurfaceLifecycle::Unpublished => {
                        if worktree_path.is_none() {
                            SurfaceBlockReason::WorktreeUnavailable
                        } else if head_sha.is_none() {
                            SurfaceBlockReason::MissingHead
                        } else {
                            SurfaceBlockReason::MissingPublishedSnapshot
                        }
                    }
                    SurfaceLifecycle::Dirty
                    | SurfaceLifecycle::Diverged
                    | SurfaceLifecycle::Error => {
                        unreachable!("handled above")
                    }
                };
                PreviewAvailability::Blocked { reason }
            },
            |commit_sha| PreviewAvailability::PublishedSnapshot {
                commit_sha: commit_sha.to_string(),
            },
        ),
    }
}

fn pending_initialization_message(seed_branch: Option<&str>) -> String {
    match clean(seed_branch) {
        Some(branch) => format!(
            "Session attachment is pending initialization. It will initialize from '{branch}' when a compute_endpoint connects."
        ),
        None => {
            "Session attachment is pending initialization until a compute_endpoint connects.".to_string()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts(lifecycle: SurfaceLifecycle) -> SurfaceFacts {
        SurfaceFacts {
            lifecycle,
            preparation_failed: false,
            worktree_path: Some("/tmp/worktree".to_string()),
            branch_name: Some("session/branch".to_string()),
            attachment_seed_branch_name: Some("seed/branch".to_string()),
            initial_seed_commit_sha: None,
            default_branch_name: "main".to_string(),
            head_sha: Some("head-a".to_string()),
            published_head_sha: Some("head-a".to_string()),
            is_dirty: false,
        }
    }

    #[test]
    fn checkout_table_has_no_published_lifecycle_label() {
        let cases = [
            (
                SurfaceLifecycle::PendingInitialization,
                "Waiting for compute_endpoint",
            ),
            (
                SurfaceLifecycle::HostUnavailable,
                "Worktree unavailable — resync",
            ),
            (SurfaceLifecycle::Error, "Init failed"),
            (SurfaceLifecycle::Dirty, "Uncommitted"),
            (SurfaceLifecycle::Unpublished, "Unpublished"),
            (SurfaceLifecycle::Diverged, "Diverged"),
            (SurfaceLifecycle::Ready, "Ready"),
        ];
        for (lifecycle, label) in cases {
            let mut input = facts(lifecycle);
            if lifecycle == SurfaceLifecycle::Dirty {
                input.is_dirty = true;
            }
            if lifecycle == SurfaceLifecycle::Unpublished {
                input.head_sha = Some("head-b".to_string());
            }
            assert_eq!(
                SurfaceAvailabilityDecision::derive(input).checkout.label(),
                label
            );
        }
    }

    #[test]
    fn preparation_failure_marks_pending_checkout_without_blocking_published_runs() {
        let mut input = facts(SurfaceLifecycle::PendingInitialization);
        input.worktree_path = None;
        let pending = SurfaceAvailabilityDecision::derive(input.clone());
        assert_eq!(pending.checkout, CheckoutStatus::WaitingForComputeEndpoint);
        assert!(!pending.checkout.unavailable());

        input.preparation_failed = true;
        let failed = SurfaceAvailabilityDecision::derive(input);
        assert_eq!(failed.checkout, CheckoutStatus::InitializationFailed);
        assert!(failed.checkout.unavailable());
        assert_eq!(failed.run, pending.run);
        assert_eq!(failed.preview, pending.preview);
    }

    #[test]
    fn published_snapshot_remains_runnable_while_authoring_is_unavailable() {
        for lifecycle in [
            SurfaceLifecycle::HostUnavailable,
            SurfaceLifecycle::PendingInitialization,
        ] {
            let input = facts(lifecycle);
            assert!(SurfaceAvailabilityDecision::derive(input).run.allowed());
        }

        let mut pending_newer = facts(SurfaceLifecycle::PendingInitialization);
        pending_newer.head_sha = Some("head-b".to_string());
        assert!(!SurfaceAvailabilityDecision::derive(pending_newer)
            .run
            .allowed());

        let mut unavailable_unpublished = facts(SurfaceLifecycle::HostUnavailable);
        unavailable_unpublished.published_head_sha = None;
        assert!(
            !SurfaceAvailabilityDecision::derive(unavailable_unpublished)
                .run
                .allowed()
        );
    }

    #[test]
    fn exact_initial_seed_is_a_runnable_snapshot_before_materialization() {
        for lifecycle in [
            SurfaceLifecycle::PendingInitialization,
            SurfaceLifecycle::HostUnavailable,
        ] {
            let mut input = facts(lifecycle);
            input.worktree_path = None;
            input.head_sha = None;
            input.published_head_sha = None;
            input.initial_seed_commit_sha = Some("seed-a".to_string());

            let decision = SurfaceAvailabilityDecision::derive(input);
            assert!(matches!(
                decision.preview,
                PreviewAvailability::PublishedSnapshot { ref commit_sha }
                    if commit_sha == "seed-a"
            ));
            assert!(matches!(
                decision.run,
                RunAvailability::PublishedSnapshot { ref commit_sha, .. }
                    if commit_sha == "seed-a"
            ));
        }
    }

    #[test]
    fn newer_or_dirty_live_work_never_falls_back_to_the_initial_seed() {
        let mut dirty = facts(SurfaceLifecycle::Dirty);
        dirty.initial_seed_commit_sha = Some("head-a".to_string());
        dirty.published_head_sha = None;
        dirty.is_dirty = true;
        assert!(matches!(
            SurfaceAvailabilityDecision::derive(dirty).run,
            RunAvailability::Blocked {
                reason: SurfaceBlockReason::Dirty,
                ..
            }
        ));

        let mut newer = facts(SurfaceLifecycle::Unpublished);
        newer.initial_seed_commit_sha = Some("seed-a".to_string());
        newer.published_head_sha = None;
        newer.head_sha = Some("head-b".to_string());
        let decision = SurfaceAvailabilityDecision::derive(newer);
        assert!(matches!(
            decision.preview,
            PreviewAvailability::Live { ref head_sha, .. } if head_sha == "head-b"
        ));
        assert!(matches!(
            decision.run,
            RunAvailability::Blocked {
                reason: SurfaceBlockReason::Unpublished,
                ..
            }
        ));
    }

    #[test]
    fn final_run_requires_the_exact_published_snapshot() {
        let ready = SurfaceAvailabilityDecision::derive(facts(SurfaceLifecycle::Ready));
        assert_eq!(
            ready.run,
            RunAvailability::PublishedSnapshot {
                commit_sha: "head-a".to_string(),
                warning: None,
            }
        );

        for lifecycle in [
            SurfaceLifecycle::Dirty,
            SurfaceLifecycle::Unpublished,
            SurfaceLifecycle::Diverged,
            SurfaceLifecycle::Error,
        ] {
            let mut input = facts(lifecycle);
            if lifecycle == SurfaceLifecycle::Dirty {
                input.is_dirty = true;
            }
            if lifecycle == SurfaceLifecycle::Unpublished {
                input.head_sha = Some("head-b".to_string());
            }
            assert!(!SurfaceAvailabilityDecision::derive(input).run.allowed());
        }

        let mut missing_published = facts(SurfaceLifecycle::Ready);
        missing_published.published_head_sha = None;
        assert!(!SurfaceAvailabilityDecision::derive(missing_published)
            .run
            .allowed());
    }

    #[test]
    fn publish_is_fail_closed_but_accepts_clean_unpublished_heads() {
        let mut unpublished = facts(SurfaceLifecycle::Unpublished);
        unpublished.head_sha = Some("head-b".to_string());
        assert!(SurfaceAvailabilityDecision::derive(unpublished)
            .publish
            .allowed());

        for lifecycle in [
            SurfaceLifecycle::PendingInitialization,
            SurfaceLifecycle::HostUnavailable,
            SurfaceLifecycle::Dirty,
            SurfaceLifecycle::Diverged,
            SurfaceLifecycle::Error,
        ] {
            let mut input = facts(lifecycle);
            if lifecycle == SurfaceLifecycle::Dirty {
                input.is_dirty = true;
            }
            assert!(!SurfaceAvailabilityDecision::derive(input).publish.allowed());
        }

        let mut missing_worktree = facts(SurfaceLifecycle::Ready);
        missing_worktree.worktree_path = None;
        assert!(matches!(
            SurfaceAvailabilityDecision::derive(missing_worktree).publish,
            PublishAvailability::Blocked {
                reason: SurfaceBlockReason::WorktreeUnavailable,
                ..
            }
        ));

        let mut missing_head = facts(SurfaceLifecycle::Ready);
        missing_head.head_sha = None;
        assert!(matches!(
            SurfaceAvailabilityDecision::derive(missing_head).publish,
            PublishAvailability::Blocked {
                reason: SurfaceBlockReason::MissingHead,
                ..
            }
        ));
    }

    #[test]
    fn spawn_uses_the_selected_attachment_branch() {
        let mut attachment = facts(SurfaceLifecycle::Unpublished);
        attachment.head_sha = Some("head-b".to_string());
        attachment.published_head_sha = None;
        assert_eq!(
            SurfaceAvailabilityDecision::derive(attachment)
                .spawn
                .default_seed_branch_name,
            "session/branch"
        );
    }

    #[test]
    fn durable_divergence_is_not_flattened_by_a_clean_observation() {
        let decision = SurfaceAvailabilityDecision::derive(facts(SurfaceLifecycle::Diverged));
        assert_eq!(decision.lifecycle, SurfaceLifecycle::Diverged);
        assert_eq!(decision.checkout, CheckoutStatus::Diverged);
        assert!(!decision.run.allowed());
        assert!(!decision.publish.allowed());
        assert!(decision.reconcile.allowed());
    }

    #[test]
    fn selected_context_facts_refine_ordinary_dirty_and_unpublished_handle_states() {
        for lifecycle in [SurfaceLifecycle::Dirty, SurfaceLifecycle::Unpublished] {
            let decision = SurfaceAvailabilityDecision::derive(facts(lifecycle));
            assert_eq!(decision.lifecycle, SurfaceLifecycle::Ready);
            assert!(decision.run.allowed());
        }
    }

    #[test]
    fn reconcile_requires_a_clean_live_head_and_accepts_divergence() {
        for lifecycle in [
            SurfaceLifecycle::Ready,
            SurfaceLifecycle::Unpublished,
            SurfaceLifecycle::Diverged,
        ] {
            let mut input = facts(lifecycle);
            if lifecycle == SurfaceLifecycle::Unpublished {
                input.head_sha = Some("head-b".to_string());
            }
            assert!(
                SurfaceAvailabilityDecision::derive(input)
                    .reconcile
                    .allowed(),
                "{lifecycle:?}"
            );
        }

        for lifecycle in [
            SurfaceLifecycle::Dirty,
            SurfaceLifecycle::PendingInitialization,
            SurfaceLifecycle::HostUnavailable,
            SurfaceLifecycle::Error,
        ] {
            let mut input = facts(lifecycle);
            if lifecycle == SurfaceLifecycle::Dirty {
                input.is_dirty = true;
            }
            assert!(
                !SurfaceAvailabilityDecision::derive(input)
                    .reconcile
                    .allowed(),
                "{lifecycle:?}"
            );
        }

        let mut missing_worktree = facts(SurfaceLifecycle::Ready);
        missing_worktree.worktree_path = None;
        assert!(matches!(
            SurfaceAvailabilityDecision::derive(missing_worktree).reconcile,
            ReconcileAvailability::Blocked {
                reason: SurfaceBlockReason::WorktreeUnavailable,
                ..
            }
        ));

        let mut missing_head = facts(SurfaceLifecycle::Ready);
        missing_head.head_sha = None;
        assert!(matches!(
            SurfaceAvailabilityDecision::derive(missing_head).reconcile,
            ReconcileAvailability::Blocked {
                reason: SurfaceBlockReason::MissingHead,
                ..
            }
        ));
    }

    #[test]
    fn run_pinning_reasons_are_typed_projections_of_surface_blocks() {
        assert_eq!(
            SurfaceBlockReason::Dirty.run_pinning_reason().as_str(),
            "dirty_live_source"
        );
        assert_eq!(
            SurfaceBlockReason::Unpublished
                .run_pinning_reason()
                .as_str(),
            "unpublished_live_source"
        );
        assert_eq!(
            SurfaceBlockReason::MissingPublishedSnapshot
                .run_pinning_reason()
                .as_str(),
            "missing_published_snapshot"
        );
        assert!(SurfaceBlockReason::Dirty
            .run_pinning_reason()
            .requires_publish());
        assert!(SurfaceBlockReason::Unpublished
            .run_pinning_reason()
            .requires_publish());
        assert!(SurfaceBlockReason::MissingPublishedSnapshot
            .run_pinning_reason()
            .requires_publish());
        for reason in [
            SurfaceBlockReason::PendingInitialization,
            SurfaceBlockReason::HostUnavailable,
            SurfaceBlockReason::WorktreeUnavailable,
            SurfaceBlockReason::MissingHead,
            SurfaceBlockReason::InitializationFailed,
            SurfaceBlockReason::Diverged,
        ] {
            assert_eq!(
                reason.run_pinning_reason().as_str(),
                "preview_source_unavailable"
            );
            assert!(!reason.run_pinning_reason().requires_publish());
        }
    }
}
