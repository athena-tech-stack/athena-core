//! Typed context ownership carried by endpoint command payloads.
use crate::runtime::endpoint::v1::{
    endpoint_command::Payload, image_build_source::Source, MaterializationFence,
};

impl Payload {
    pub fn materialization(&self) -> Option<&MaterializationFence> {
        match self {
            Self::EnsureMaterialization(c) => c.materialization.as_ref(),
            Self::DeleteMaterialization(c) => c.materialization.as_ref(),
            Self::GetMaterializationStatus(c) => c.materialization.as_ref(),
            Self::ListConfigs(c) => c.materialization.as_ref(),
            Self::ReadConfig(c) => c.materialization.as_ref(),
            Self::DiscoverWorkspace(c) => c.materialization.as_ref(),
            Self::InspectDiscovery(c) => c.materialization.as_ref(),
            Self::GitStatus(c) => c.materialization.as_ref(),
            Self::GitCommit(c) => c.materialization.as_ref(),
            Self::GitPush(c) => c.materialization.as_ref(),
            Self::ReadWorkspaceFile(c) => c.materialization.as_ref(),
            Self::WriteWorkspaceFile(c) => c.materialization.as_ref(),
            Self::SearchWorkspaceFiles(c) => c.materialization.as_ref(),
            Self::RefreshInspectors(c) => c.materialization.as_ref(),
            Self::ReconcileMaterialization(c) => c.materialization.as_ref(),
            Self::ExecuteRepositoryTool(c) => c.materialization.as_ref(),
            Self::StartProcessSession(c) => c.materialization.as_ref(),
            Self::RunPythonCell(c) => c.materialization.as_ref(),
            Self::PrepareExactPublication(c) => c.materialization.as_ref(),
            Self::AdoptManagedWorktree(c) => c.materialization.as_ref(),
            Self::InspectImage(c) => match c.source.as_ref()?.source.as_ref()? {
                Source::Scanner(source) => source.materialization.as_ref(),
                Source::Block(_) => None,
            },
            Self::BuildImage(c) => match c.source.as_ref()?.source.as_ref()? {
                Source::Scanner(source) => source.materialization.as_ref(),
                Source::Block(_) => None,
            },
            Self::Cancel(_)
            | Self::Drain(_)
            | Self::GetWorkspaceRegistry(_)
            | Self::ListRemoteBranches(_)
            | Self::GetRemoteHead(_)
            | Self::FindManagedWorktree(_)
            | Self::InteractProcessSession(_)
            | Self::TerminateProcessSession(_)
            | Self::UploadCodeBundle(_) => None,
        }
    }
}
