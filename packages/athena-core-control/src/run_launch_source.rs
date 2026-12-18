//! Canonical durable source identity for a workflow run.
//!
//! A run stores exactly one typed source record. Every run is lab-owned;
//! attachment and published-reference variants describe immutable source
//! provenance only. Runtime authority, launch-session provenance, and private
//! transcript delivery remain separate run facts.

use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use crate::normalize_repo_identity;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RunLaunchSource {
    PublishedRef {
        repo_id: String,
        repo_url: String,
        requested_ref: PublishedRefSelector,
        commit_sha: String,
    },
    Attachment {
        attachment_id: Uuid,
        workspace_id: Uuid,
        authoring_context_id: Uuid,
        repo_id: String,
        repo_url: String,
        branch_name: String,
        revision: AttachmentSourceRevision,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PublishedRefSelector {
    Branch { branch_name: String },
    Commit { commit_sha: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum AttachmentSourceRevision {
    Preparing {
        observed_head_sha: String,
        is_dirty: bool,
    },
    Published {
        commit_sha: String,
    },
}

/// Admission-only fence for an attachment run's root selection.
///
/// This is carried alongside a create/finalize command and is never embedded
/// in the durable launch source. The monotonic version detects selection
/// changes even when a user switches A -> B -> A before final admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunAttachmentSelectionFence {
    pub attachment_id: Uuid,
    pub selected_authoring_context_id: Uuid,
    pub selection_version: i32,
}

impl RunAttachmentSelectionFence {
    pub fn validate(&self) -> Result<(), RunLaunchSourceError> {
        validate_id(self.attachment_id, "root_selection_fence.attachment_id")?;
        validate_id(
            self.selected_authoring_context_id,
            "root_selection_fence.selected_authoring_context_id",
        )?;
        if self.selection_version <= 0 {
            return Err(RunLaunchSourceError::InvalidSelectionVersion);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RunLaunchSourceError {
    #[error("{0} must be non-empty and have no surrounding whitespace")]
    InvalidText(&'static str),
    #[error("repo_id must be canonical")]
    NonCanonicalRepoId,
    #[error("{0} must not be the nil UUID")]
    NilId(&'static str),
    #[error("root selection fence version must be positive")]
    InvalidSelectionVersion,
    #[error("published-ref commit selector must equal the resolved commit")]
    PublishedCommitMismatch,
    #[error("only attachment sources can be preparing")]
    InvalidPreparingSource,
    #[error("runnable attachment sources require a published revision")]
    AttachmentNotPublished,
    #[error("prepared source logical identity changed during finalization")]
    PreparedSourceChanged,
}

fn validate_text(value: &str, field: &'static str) -> Result<(), RunLaunchSourceError> {
    if value.is_empty() || value.trim() != value {
        return Err(RunLaunchSourceError::InvalidText(field));
    }
    Ok(())
}

fn validate_id(value: Uuid, field: &'static str) -> Result<(), RunLaunchSourceError> {
    if value.is_nil() {
        return Err(RunLaunchSourceError::NilId(field));
    }
    Ok(())
}

fn validate_repo_id(repo_id: &str) -> Result<(), RunLaunchSourceError> {
    validate_text(repo_id, "repo_id")?;
    if normalize_repo_identity(repo_id) != repo_id {
        return Err(RunLaunchSourceError::NonCanonicalRepoId);
    }
    Ok(())
}

fn validate_repo(repo_id: &str, repo_url: &str) -> Result<(), RunLaunchSourceError> {
    validate_repo_id(repo_id)?;
    validate_text(repo_url, "repo_url")?;
    if normalize_repo_identity(repo_url) != repo_id {
        return Err(RunLaunchSourceError::NonCanonicalRepoId);
    }
    Ok(())
}

impl RunLaunchSource {
    pub fn validate(&self) -> Result<(), RunLaunchSourceError> {
        match self {
            Self::PublishedRef {
                repo_id,
                repo_url,
                requested_ref,
                commit_sha,
            } => {
                validate_repo(repo_id, repo_url)?;
                validate_text(commit_sha, "commit_sha")?;
                match requested_ref {
                    PublishedRefSelector::Branch { branch_name } => {
                        validate_text(branch_name, "requested_ref.branch_name")?;
                    }
                    PublishedRefSelector::Commit {
                        commit_sha: requested_commit,
                    } => {
                        validate_text(requested_commit, "requested_ref.commit_sha")?;
                        if requested_commit != commit_sha {
                            return Err(RunLaunchSourceError::PublishedCommitMismatch);
                        }
                    }
                }
                Ok(())
            }
            Self::Attachment {
                attachment_id,
                workspace_id,
                authoring_context_id,
                repo_id,
                repo_url,
                branch_name,
                revision,
            } => {
                validate_id(*attachment_id, "attachment_id")?;
                validate_id(*workspace_id, "workspace_id")?;
                validate_id(*authoring_context_id, "authoring_context_id")?;
                validate_repo(repo_id, repo_url)?;
                validate_text(branch_name, "branch_name")?;
                match revision {
                    AttachmentSourceRevision::Preparing {
                        observed_head_sha, ..
                    } => validate_text(observed_head_sha, "revision.observed_head_sha")?,
                    AttachmentSourceRevision::Published { commit_sha } => {
                        validate_text(commit_sha, "revision.commit_sha")?
                    }
                }

                Ok(())
            }
        }
    }

    pub fn workspace_id(&self) -> Option<Uuid> {
        match self {
            Self::PublishedRef { .. } => None,
            Self::Attachment { workspace_id, .. } => Some(*workspace_id),
        }
    }

    pub fn branch_name(&self) -> Option<&str> {
        match self {
            Self::PublishedRef { requested_ref, .. } => match requested_ref {
                PublishedRefSelector::Branch { branch_name } => Some(branch_name),
                PublishedRefSelector::Commit { .. } => None,
            },
            Self::Attachment { branch_name, .. } => Some(branch_name),
        }
    }

    pub fn is_dirty(&self) -> bool {
        matches!(
            self,
            Self::Attachment {
                revision: AttachmentSourceRevision::Preparing { is_dirty: true, .. },
                ..
            }
        )
    }

    pub fn commit_sha(&self) -> Option<&str> {
        match self {
            Self::PublishedRef { commit_sha, .. } => Some(commit_sha),
            Self::Attachment {
                revision: AttachmentSourceRevision::Published { commit_sha },
                ..
            } => Some(commit_sha),
            Self::Attachment {
                revision: AttachmentSourceRevision::Preparing { .. },
                ..
            } => None,
        }
    }

    pub fn repo_id(&self) -> &str {
        match self {
            Self::PublishedRef { repo_id, .. } | Self::Attachment { repo_id, .. } => repo_id,
        }
    }

    pub fn repo_url(&self) -> &str {
        match self {
            Self::PublishedRef { repo_url, .. } | Self::Attachment { repo_url, .. } => repo_url,
        }
    }

    pub fn attachment_id(&self) -> Option<Uuid> {
        match self {
            Self::PublishedRef { .. } => None,
            Self::Attachment { attachment_id, .. } => Some(*attachment_id),
        }
    }

    pub fn authoring_context_id(&self) -> Option<Uuid> {
        match self {
            Self::PublishedRef { .. } => None,
            Self::Attachment {
                authoring_context_id,
                ..
            } => Some(*authoring_context_id),
        }
    }

    pub fn require_preparing_attachment(&self) -> Result<(), RunLaunchSourceError> {
        match self {
            Self::Attachment {
                revision: AttachmentSourceRevision::Preparing { .. },
                ..
            } => Ok(()),
            _ => Err(RunLaunchSourceError::InvalidPreparingSource),
        }
    }

    pub fn require_runnable(&self) -> Result<(), RunLaunchSourceError> {
        match self {
            Self::PublishedRef { .. }
            | Self::Attachment {
                revision: AttachmentSourceRevision::Published { .. },
                ..
            } => Ok(()),
            Self::Attachment {
                revision: AttachmentSourceRevision::Preparing { .. },
                ..
            } => Err(RunLaunchSourceError::AttachmentNotPublished),
        }
    }

    pub fn validate_finalization_from(&self, finalized: &Self) -> Result<(), RunLaunchSourceError> {
        self.validate()?;
        finalized.validate()?;
        match (self, finalized) {
            (
                Self::Attachment {
                    attachment_id,
                    workspace_id,
                    authoring_context_id,
                    repo_id,
                    repo_url,
                    branch_name,
                    revision: AttachmentSourceRevision::Preparing { .. },
                },
                Self::Attachment {
                    attachment_id: finalized_attachment_id,
                    workspace_id: finalized_workspace_id,
                    authoring_context_id: finalized_authoring_context_id,
                    repo_id: finalized_repo_id,
                    repo_url: finalized_repo_url,
                    branch_name: finalized_branch_name,
                    revision: AttachmentSourceRevision::Published { .. },
                },
            ) if attachment_id == finalized_attachment_id
                && workspace_id == finalized_workspace_id
                && authoring_context_id == finalized_authoring_context_id
                && repo_id == finalized_repo_id
                && repo_url == finalized_repo_url
                && branch_name == finalized_branch_name =>
            {
                Ok(())
            }
            (Self::PublishedRef { .. }, Self::PublishedRef { .. }) if self == finalized => Ok(()),
            _ => Err(RunLaunchSourceError::PreparedSourceChanged),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attachment_finalization_only_changes_preparing_revision_and_root_commit() {
        let attachment_id = Uuid::new_v4();
        let authoring_context_id = Uuid::new_v4();
        let preparing = RunLaunchSource::Attachment {
            attachment_id,
            workspace_id: Uuid::new_v4(),
            authoring_context_id,
            repo_id: "github.com/acme/repo".to_string(),
            repo_url: "https://github.com/acme/repo.git".to_string(),
            branch_name: "main".to_string(),
            revision: AttachmentSourceRevision::Preparing {
                observed_head_sha: "before".to_string(),
                is_dirty: true,
            },
        };
        let mut finalized = preparing.clone();
        let RunLaunchSource::Attachment { revision, .. } = &mut finalized else {
            unreachable!()
        };
        *revision = AttachmentSourceRevision::Published {
            commit_sha: "after".to_string(),
        };

        assert_eq!(preparing.validate_finalization_from(&finalized), Ok(()));
        assert_eq!(finalized.commit_sha(), Some("after"));
        assert!(!finalized.is_dirty());
    }

    #[test]
    fn attachment_finalization_rejects_logical_retargeting() {
        let attachment_id = Uuid::new_v4();
        let authoring_context_id = Uuid::new_v4();
        let preparing = RunLaunchSource::Attachment {
            attachment_id,
            workspace_id: Uuid::new_v4(),
            authoring_context_id,
            repo_id: "github.com/acme/repo".to_string(),
            repo_url: "https://github.com/acme/repo.git".to_string(),
            branch_name: "main".to_string(),
            revision: AttachmentSourceRevision::Preparing {
                observed_head_sha: "before".to_string(),
                is_dirty: false,
            },
        };
        let mut finalized = preparing.clone();
        let RunLaunchSource::Attachment {
            branch_name,
            revision,
            ..
        } = &mut finalized
        else {
            unreachable!()
        };
        *branch_name = "other".to_string();
        *revision = AttachmentSourceRevision::Published {
            commit_sha: "after".to_string(),
        };

        assert_eq!(
            preparing.validate_finalization_from(&finalized),
            Err(RunLaunchSourceError::PreparedSourceChanged)
        );
    }

    #[test]
    fn published_commit_selector_must_match_resolved_commit() {
        let source = RunLaunchSource::PublishedRef {
            repo_id: "github.com/acme/repo".to_string(),
            repo_url: "https://github.com/acme/repo.git".to_string(),
            requested_ref: PublishedRefSelector::Commit {
                commit_sha: "requested".to_string(),
            },
            commit_sha: "resolved".to_string(),
        };
        assert_eq!(
            source.validate(),
            Err(RunLaunchSourceError::PublishedCommitMismatch)
        );
    }
}
