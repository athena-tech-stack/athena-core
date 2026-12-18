//! Canonical tenant authorization vocabulary and built-in role policy.
//!
//! This module owns the role-policy portion of authorization only. Credential
//! proof, action-attempt capabilities, resource relationships, private
//! transcript ownership, and lifecycle invariants remain with their domain
//! authorities and compose with the decision produced here.

use std::{collections::BTreeSet, fmt, str::FromStr};

use uuid::Uuid;

use crate::{EffectiveLabRole, LabRole};

/// The policy revision used by the built-in role policy.
pub const BUILTIN_ROLE_POLICY_REVISION: &str = "athena.builtin-roles.v5";

/// The closed team-membership role set that exists in durable storage today.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TeamRole {
    Admin,
    Member,
}

impl TeamRole {
    pub const ALL: [Self; 2] = [Self::Admin, Self::Member];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::Member => "member",
        }
    }

    pub fn actions(self) -> BTreeSet<TeamAction> {
        TeamAction::ALL
            .into_iter()
            .filter(|action| self.grants(*action))
            .collect()
    }

    /// The explicit current-role permission table.
    ///
    /// Do not replace this with an admin/member rank. Explicit action grants
    /// let policy evolve without changing route code or treating permissions
    /// as a hierarchy.
    pub const fn grants(self, action: TeamAction) -> bool {
        match self {
            Self::Admin => match action {
                TeamAction::View
                | TeamAction::Update
                | TeamAction::ListMembers
                | TeamAction::ManageMembers
                | TeamAction::ListInvites
                | TeamAction::ManageInvites
                | TeamAction::ListLabs
                | TeamAction::CreateLab
                | TeamAction::DeleteLab
                | TeamAction::ViewUsage
                | TeamAction::ViewStorage
                | TeamAction::ViewModelCatalog
                | TeamAction::ManageModelCatalog
                | TeamAction::ViewModelConnections
                | TeamAction::ManageModelConnections
                | TeamAction::ViewApiCredentials
                | TeamAction::ManageApiCredentials
                | TeamAction::ManageRoles => true,
            },
            Self::Member => match action {
                TeamAction::View
                | TeamAction::ListMembers
                | TeamAction::ListLabs
                | TeamAction::CreateLab
                | TeamAction::ViewStorage
                | TeamAction::ViewModelCatalog
                | TeamAction::ViewModelConnections => true,
                TeamAction::Update
                | TeamAction::ManageMembers
                | TeamAction::ListInvites
                | TeamAction::ManageInvites
                | TeamAction::DeleteLab
                | TeamAction::ViewUsage
                | TeamAction::ManageModelCatalog
                | TeamAction::ManageModelConnections
                | TeamAction::ViewApiCredentials
                | TeamAction::ManageApiCredentials
                | TeamAction::ManageRoles => false,
            },
        }
    }
}

impl fmt::Display for TeamRole {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid team role")]
pub struct InvalidTeamRole;

impl FromStr for TeamRole {
    type Err = InvalidTeamRole;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "admin" => Ok(Self::Admin),
            "member" => Ok(Self::Member),
            _ => Err(InvalidTeamRole),
        }
    }
}

/// Reference to either a built-in TeamRole or a team-scoped custom role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TeamRoleRef {
    BuiltIn { role: TeamRole },
    Custom { role_id: Uuid },
}

impl TeamRoleRef {
    pub const fn built_in(role: TeamRole) -> Self {
        Self::BuiltIn { role }
    }

    pub const fn custom(role_id: Uuid) -> Self {
        Self::Custom { role_id }
    }

    pub fn from_stored(role: &str, custom_role_id: Option<Uuid>) -> Result<Self, InvalidTeamRole> {
        match (role, custom_role_id) {
            ("custom", Some(role_id)) => Ok(Self::Custom { role_id }),
            ("custom", None) => Err(InvalidTeamRole),
            (built_in, None) => built_in.parse::<TeamRole>().map(Self::built_in),
            (_, Some(_)) => Err(InvalidTeamRole),
        }
    }

    pub const fn to_stored(self) -> (&'static str, Option<Uuid>) {
        match self {
            Self::BuiltIn { role } => (role.as_str(), None),
            Self::Custom { role_id } => ("custom", Some(role_id)),
        }
    }
}

/// Resolved effective Team Role carrying its exact granted action set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EffectiveTeamRole {
    BuiltIn(TeamRole),
    Custom {
        id: Uuid,
        name: String,
        actions: BTreeSet<TeamAction>,
    },
}

impl EffectiveTeamRole {
    pub fn grants(&self, action: TeamAction) -> bool {
        match self {
            Self::BuiltIn(role) => role.grants(action),
            Self::Custom { actions, .. } => actions.contains(&action),
        }
    }

    pub fn actions(&self) -> BTreeSet<TeamAction> {
        match self {
            Self::BuiltIn(role) => role.actions(),
            Self::Custom { actions, .. } => actions.clone(),
        }
    }

    pub const fn role_ref(&self) -> TeamRoleRef {
        match self {
            Self::BuiltIn(role) => TeamRoleRef::built_in(*role),
            Self::Custom { id, .. } => TeamRoleRef::custom(*id),
        }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::BuiltIn(role) => role.as_str(),
            Self::Custom { name, .. } => name.as_str(),
        }
    }

    pub const fn built_in(&self) -> Option<TeamRole> {
        match self {
            Self::BuiltIn(role) => Some(*role),
            Self::Custom { .. } => None,
        }
    }
}

/// Stable team-scoped permission identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TeamAction {
    View,
    Update,
    ListMembers,
    ManageMembers,
    ListInvites,
    ManageInvites,
    ListLabs,
    CreateLab,
    DeleteLab,
    ViewUsage,
    ViewStorage,
    ViewModelCatalog,
    ManageModelCatalog,
    ViewModelConnections,
    ManageModelConnections,
    ViewApiCredentials,
    ManageApiCredentials,
    ManageRoles,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid authorization action id")]
pub struct InvalidActionId;

impl TeamAction {
    pub const fn is_read_only(self) -> bool {
        match self {
            Self::View
            | Self::ListMembers
            | Self::ListInvites
            | Self::ListLabs
            | Self::ViewUsage
            | Self::ViewStorage
            | Self::ViewModelCatalog
            | Self::ViewModelConnections
            | Self::ViewApiCredentials => true,
            Self::Update
            | Self::ManageMembers
            | Self::ManageInvites
            | Self::CreateLab
            | Self::DeleteLab
            | Self::ManageModelCatalog
            | Self::ManageModelConnections
            | Self::ManageApiCredentials
            | Self::ManageRoles => false,
        }
    }

    pub const ALL: [Self; 18] = [
        Self::View,
        Self::Update,
        Self::ListMembers,
        Self::ManageMembers,
        Self::ListInvites,
        Self::ManageInvites,
        Self::ListLabs,
        Self::CreateLab,
        Self::DeleteLab,
        Self::ViewUsage,
        Self::ViewStorage,
        Self::ViewModelCatalog,
        Self::ManageModelCatalog,
        Self::ViewModelConnections,
        Self::ManageModelConnections,
        Self::ViewApiCredentials,
        Self::ManageApiCredentials,
        Self::ManageRoles,
    ];

    pub const fn id(self) -> &'static str {
        match self {
            Self::View => "team.view",
            Self::Update => "team.update",
            Self::ListMembers => "team.members.list",
            Self::ManageMembers => "team.members.manage",
            Self::ListInvites => "team.invites.list",
            Self::ManageInvites => "team.invites.manage",
            Self::ListLabs => "team.labs.list",
            Self::CreateLab => "team.labs.create",
            Self::DeleteLab => "team.labs.delete",
            Self::ViewUsage => "team.usage.view",
            Self::ViewStorage => "team.storage.view",
            Self::ViewModelCatalog => "team.models.view",
            Self::ManageModelCatalog => "team.models.manage",
            Self::ViewModelConnections => "team.model_connections.view",
            Self::ManageModelConnections => "team.model_connections.manage",
            Self::ViewApiCredentials => "team.api_credentials.view",
            Self::ManageApiCredentials => "team.api_credentials.manage",
            Self::ManageRoles => "team.roles.manage",
        }
    }

    pub const fn group(self) -> &'static str {
        match self {
            Self::View | Self::Update | Self::ManageRoles => "Team & Roles",
            Self::ListMembers | Self::ManageMembers | Self::ListInvites | Self::ManageInvites => {
                "Members & Invites"
            }
            Self::ListLabs | Self::CreateLab | Self::DeleteLab => "Labs",
            Self::ViewModelCatalog
            | Self::ManageModelCatalog
            | Self::ViewModelConnections
            | Self::ManageModelConnections => "Models & Connections",
            Self::ViewUsage
            | Self::ViewStorage
            | Self::ViewApiCredentials
            | Self::ManageApiCredentials => "Usage, Storage & API Keys",
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::View => "View team",
            Self::Update => "Edit team settings",
            Self::ManageRoles => "Manage custom team roles",
            Self::ListMembers => "List team members",
            Self::ManageMembers => "Manage team members",
            Self::ListInvites => "List team invites",
            Self::ManageInvites => "Send & revoke team invites",
            Self::ListLabs => "List team labs",
            Self::CreateLab => "Create labs",
            Self::DeleteLab => "Delete any team lab",
            Self::ViewUsage => "View team usage",
            Self::ViewStorage => "View team storage",
            Self::ViewModelCatalog => "View model catalog",
            Self::ManageModelCatalog => "Manage model catalog",
            Self::ViewModelConnections => "View model connections",
            Self::ManageModelConnections => "Manage model connections",
            Self::ViewApiCredentials => "View team API keys",
            Self::ManageApiCredentials => "Manage team API keys",
        }
    }
}

impl FromStr for TeamAction {
    type Err = InvalidActionId;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|action| action.id() == value)
            .ok_or(InvalidActionId)
    }
}

/// Stable lab-scoped permission identifiers.
///
/// These name business operations rather than minimum roles. Existing roles
/// map to them explicitly so callers never encode role ordering.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LabAction {
    View,
    Update,
    Delete,
    ViewAccess,
    ViewRoles,
    ViewApiCredentials,
    ManageAccess,
    ManageRoles,
    ManageApiCredentials,
    ViewSessions,
    /// Create and mutate caller-private Session state without granting shared
    /// Session administration.
    UseSessions,
    ManageSessions,
    ViewAttachments,
    ManageAttachments,
    ViewRuns,
    CreateRuns,
    ManageRuns,
    DeleteRuns,
    ViewNotes,
    ManageNotes,
    ViewArtifacts,
    ManageArtifacts,
    ViewWorkspaces,
    ManageWorkspaces,
    EditCode,
    ExecShell,
    PublishCode,
    ViewCompute,
    ManageCompute,
    ViewCredentials,
    ManageCredentials,
    UseInferenceConnections,
    ManageInferenceConnections,
    ViewGates,
    ManageGates,
    ViewRunProfiles,
    ManageRunProfiles,
    ViewOverlayInspectors,
    ManageOverlayInspectors,
    ManageSessionImages,
}

impl LabAction {
    pub(crate) fn is_granted_by(self, actions: &BTreeSet<Self>) -> bool {
        actions.contains(&self)
            || match self {
                Self::ViewAccess => actions.contains(&Self::ManageAccess),
                // Access and credential editors need the role catalog for their role pickers.
                Self::ViewRoles => {
                    actions.contains(&Self::ManageRoles)
                        || actions.contains(&Self::ManageAccess)
                        || actions.contains(&Self::ManageApiCredentials)
                }
                Self::ViewApiCredentials => actions.contains(&Self::ManageApiCredentials),
                _ => false,
            }
    }

    pub const fn is_read_only(self) -> bool {
        match self {
            Self::View
            | Self::ViewAccess
            | Self::ViewRoles
            | Self::ViewApiCredentials
            | Self::ViewSessions
            | Self::ViewAttachments
            | Self::ViewRuns
            | Self::ViewNotes
            | Self::ViewArtifacts
            | Self::ViewWorkspaces
            | Self::ViewCompute
            | Self::ViewCredentials
            | Self::ViewGates
            | Self::ViewRunProfiles
            | Self::ViewOverlayInspectors => true,
            Self::Update
            | Self::Delete
            | Self::ManageAccess
            | Self::ManageRoles
            | Self::ManageApiCredentials
            | Self::UseSessions
            | Self::UseInferenceConnections
            | Self::ManageInferenceConnections
            | Self::ManageSessions
            | Self::ManageAttachments
            | Self::CreateRuns
            | Self::ManageRuns
            | Self::DeleteRuns
            | Self::ManageNotes
            | Self::ManageArtifacts
            | Self::ManageWorkspaces
            | Self::EditCode
            | Self::ExecShell
            | Self::PublishCode
            | Self::ManageCompute
            | Self::ManageCredentials
            | Self::ManageGates
            | Self::ManageRunProfiles
            | Self::ManageOverlayInspectors
            | Self::ManageSessionImages => false,
        }
    }

    pub const ALL: [Self; 40] = [
        Self::View,
        Self::Update,
        Self::Delete,
        Self::ViewAccess,
        Self::ViewRoles,
        Self::ViewApiCredentials,
        Self::ManageAccess,
        Self::ManageRoles,
        Self::ManageApiCredentials,
        Self::ViewSessions,
        Self::UseSessions,
        Self::ManageSessions,
        Self::ViewAttachments,
        Self::ManageAttachments,
        Self::ViewRuns,
        Self::CreateRuns,
        Self::ManageRuns,
        Self::DeleteRuns,
        Self::ViewNotes,
        Self::ManageNotes,
        Self::ViewArtifacts,
        Self::ManageArtifacts,
        Self::ViewWorkspaces,
        Self::ManageWorkspaces,
        Self::EditCode,
        Self::ExecShell,
        Self::PublishCode,
        Self::ViewCompute,
        Self::ManageCompute,
        Self::ViewCredentials,
        Self::ManageCredentials,
        Self::UseInferenceConnections,
        Self::ManageInferenceConnections,
        Self::ViewGates,
        Self::ManageGates,
        Self::ViewRunProfiles,
        Self::ManageRunProfiles,
        Self::ViewOverlayInspectors,
        Self::ManageOverlayInspectors,
        Self::ManageSessionImages,
    ];

    pub const fn id(self) -> &'static str {
        match self {
            Self::View => "lab.view",
            Self::Update => "lab.update",
            Self::Delete => "lab.delete",
            Self::ViewAccess => "lab.access.view",
            Self::ViewRoles => "lab.roles.view",
            Self::ViewApiCredentials => "lab.api_credentials.view",
            Self::ManageAccess => "lab.access.manage",
            Self::ManageRoles => "lab.roles.manage",
            Self::ManageApiCredentials => "lab.api_credentials.manage",
            Self::ViewSessions => "lab.sessions.view",
            Self::UseSessions => "lab.sessions.use",
            Self::ManageSessions => "lab.sessions.manage",
            Self::ViewAttachments => "lab.attachments.view",
            Self::ManageAttachments => "lab.attachments.manage",
            Self::ViewRuns => "lab.runs.view",
            Self::CreateRuns => "lab.runs.create",
            Self::ManageRuns => "lab.runs.manage",
            Self::DeleteRuns => "lab.runs.delete",
            Self::ViewNotes => "lab.notes.view",
            Self::ManageNotes => "lab.notes.manage",
            Self::ViewArtifacts => "lab.artifacts.view",
            Self::ManageArtifacts => "lab.artifacts.manage",
            Self::ViewWorkspaces => "lab.workspaces.view",
            Self::ManageWorkspaces => "lab.workspaces.manage",
            Self::EditCode => "lab.code.edit",
            Self::ExecShell => "lab.code.exec",
            Self::PublishCode => "lab.code.publish",
            Self::ViewCompute => "lab.compute.view",
            Self::ManageCompute => "lab.compute.manage",
            Self::ViewCredentials => "lab.credentials.view",
            Self::UseInferenceConnections => "lab.inference_connections.use",
            Self::ManageInferenceConnections => "lab.inference_connections.manage",
            Self::ManageCredentials => "lab.credentials.manage",
            Self::ViewGates => "lab.gates.view",
            Self::ManageGates => "lab.gates.manage",
            Self::ViewRunProfiles => "lab.run_profiles.view",
            Self::ManageRunProfiles => "lab.run_profiles.manage",
            Self::ViewOverlayInspectors => "lab.inspectors.view",
            Self::ManageOverlayInspectors => "lab.inspectors.manage",
            Self::ManageSessionImages => "lab.session_images.manage",
        }
    }

    pub const fn group(self) -> &'static str {
        match self {
            Self::ViewRuns
            | Self::CreateRuns
            | Self::ManageRuns
            | Self::DeleteRuns
            | Self::ViewGates
            | Self::ManageGates
            | Self::ViewRunProfiles
            | Self::ManageRunProfiles => "Runs & Gates",
            Self::ViewWorkspaces
            | Self::ManageWorkspaces
            | Self::EditCode
            | Self::ExecShell
            | Self::PublishCode
            | Self::ManageSessionImages => "Workspace & Code",
            Self::ViewSessions
            | Self::UseSessions
            | Self::ManageSessions
            | Self::ViewAttachments
            | Self::ManageAttachments => "Sessions & Agents",
            Self::ViewArtifacts
            | Self::ManageArtifacts
            | Self::ViewNotes
            | Self::ManageNotes
            | Self::ViewOverlayInspectors
            | Self::ManageOverlayInspectors => "Artifacts, Memory & Inspectors",
            Self::ViewCompute
            | Self::ManageCompute
            | Self::ViewCredentials
            | Self::ManageCredentials
            | Self::UseInferenceConnections
            | Self::ManageInferenceConnections => "Compute & Secrets",
            Self::View
            | Self::Update
            | Self::Delete
            | Self::ViewAccess
            | Self::ViewRoles
            | Self::ViewApiCredentials
            | Self::ManageAccess
            | Self::ManageRoles
            | Self::ManageApiCredentials => "Lab Settings & Access",
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::View => "View lab",
            Self::Update => "Edit lab metadata",
            Self::Delete => "Delete lab",
            Self::ViewAccess => "View lab access & members",
            Self::ViewRoles => "View lab roles",
            Self::ViewApiCredentials => "View lab API keys & MCP connections",
            Self::ManageAccess => "Manage lab access & members",
            Self::ManageRoles => "Manage custom lab roles",
            Self::ManageApiCredentials => "Manage lab API keys & MCP connections",
            Self::ViewSessions => "View sessions",
            Self::UseSessions => "Use personal agents & sessions",
            Self::ManageSessions => "Manage shared sessions",
            Self::ViewAttachments => "View session attachments",
            Self::ManageAttachments => "Manage session attachments",
            Self::ViewRuns => "View runs, logs & events",
            Self::CreateRuns => "Launch runs",
            Self::ManageRuns => "Pause, resume & control runs",
            Self::DeleteRuns => "Delete runs",
            Self::ViewNotes => "View memory notes",
            Self::ManageNotes => "Edit memory notes",
            Self::ViewArtifacts => "View artifacts",
            Self::ManageArtifacts => "Create & manage artifacts",
            Self::ViewWorkspaces => "View workspaces & code",
            Self::ManageWorkspaces => "Manage workspaces & git branches",
            Self::EditCode => "Edit workspace files",
            Self::ExecShell => "Run shell commands",
            Self::PublishCode => "Publish commits & code bundles",
            Self::ViewCompute => "View compute pools & endpoints",
            Self::ManageCompute => "Manage compute pools & endpoints",
            Self::ViewCredentials => "View lab secret credentials",
            Self::ManageCredentials => "Manage lab secret credentials",
            Self::UseInferenceConnections => "Use inference connections",
            Self::ManageInferenceConnections => "Manage inference connections",
            Self::ViewGates => "View gates",
            Self::ManageGates => "Manage gates",
            Self::ViewRunProfiles => "View run profiles",
            Self::ManageRunProfiles => "Manage run profiles",
            Self::ViewOverlayInspectors => "View & use inspectors",
            Self::ManageOverlayInspectors => "Manage custom inspectors",
            Self::ManageSessionImages => "Build & manage session images",
        }
    }
}

impl FromStr for LabAction {
    type Err = InvalidActionId;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|action| action.id() == value)
            .ok_or(InvalidActionId)
    }
}

impl LabRole {
    /// The explicit current lab-role permission table.
    pub const fn grants(self, action: LabAction) -> bool {
        match self {
            Self::Admin => true,
            Self::Editor => match action {
                LabAction::View
                | LabAction::Update
                | LabAction::ViewSessions
                | LabAction::UseSessions
                | LabAction::UseInferenceConnections
                | LabAction::ManageSessions
                | LabAction::ViewAttachments
                | LabAction::ManageAttachments
                | LabAction::ViewRuns
                | LabAction::CreateRuns
                | LabAction::ManageRuns
                | LabAction::DeleteRuns
                | LabAction::ViewNotes
                | LabAction::ViewArtifacts
                | LabAction::ManageNotes
                | LabAction::ManageArtifacts
                | LabAction::ViewWorkspaces
                | LabAction::ManageWorkspaces
                | LabAction::EditCode
                | LabAction::ExecShell
                | LabAction::PublishCode
                | LabAction::ViewCompute
                | LabAction::ManageCompute
                | LabAction::ViewCredentials
                | LabAction::ManageInferenceConnections
                | LabAction::ManageCredentials
                | LabAction::ViewGates
                | LabAction::ManageGates
                | LabAction::ViewRunProfiles
                | LabAction::ManageRunProfiles
                | LabAction::ViewOverlayInspectors
                | LabAction::ManageOverlayInspectors
                | LabAction::ManageSessionImages => true,
                LabAction::Delete
                | LabAction::ViewAccess
                | LabAction::ViewRoles
                | LabAction::ViewApiCredentials
                | LabAction::ManageAccess
                | LabAction::ManageRoles
                | LabAction::ManageApiCredentials => false,
            },
            Self::Viewer => match action {
                LabAction::View
                | LabAction::ViewSessions
                | LabAction::UseSessions
                | LabAction::UseInferenceConnections
                | LabAction::ViewAttachments
                | LabAction::ViewRuns
                | LabAction::ViewNotes
                | LabAction::ViewArtifacts
                | LabAction::ViewWorkspaces
                | LabAction::ViewCompute
                | LabAction::ViewCredentials
                | LabAction::ViewGates
                | LabAction::ViewRunProfiles
                | LabAction::ViewOverlayInspectors => true,
                LabAction::Update
                | LabAction::Delete
                | LabAction::ViewAccess
                | LabAction::ViewRoles
                | LabAction::ViewApiCredentials
                | LabAction::ManageAccess
                | LabAction::ManageRoles
                | LabAction::ManageApiCredentials
                | LabAction::ManageSessions
                | LabAction::ManageAttachments
                | LabAction::CreateRuns
                | LabAction::ManageRuns
                | LabAction::DeleteRuns
                | LabAction::ManageNotes
                | LabAction::ManageArtifacts
                | LabAction::ManageWorkspaces
                | LabAction::EditCode
                | LabAction::ExecShell
                | LabAction::PublishCode
                | LabAction::ManageCompute
                | LabAction::ManageInferenceConnections
                | LabAction::ManageCredentials
                | LabAction::ManageGates
                | LabAction::ManageRunProfiles
                | LabAction::ManageOverlayInspectors
                | LabAction::ManageSessionImages => false,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScopeAction {
    Team(TeamAction),
    Lab(LabAction),
}

impl ScopeAction {
    pub const fn id(self) -> &'static str {
        match self {
            Self::Team(action) => action.id(),
            Self::Lab(action) => action.id(),
        }
    }

    pub const fn scope_kind(self) -> ScopeKind {
        match self {
            Self::Team(_) => ScopeKind::Team,
            Self::Lab(_) => ScopeKind::Lab,
        }
    }
}

impl From<TeamAction> for ScopeAction {
    fn from(value: TeamAction) -> Self {
        Self::Team(value)
    }
}

impl From<LabAction> for ScopeAction {
    fn from(value: LabAction) -> Self {
        Self::Lab(value)
    }
}

impl FromStr for ScopeAction {
    type Err = InvalidActionId;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.starts_with("team.") {
            value.parse::<TeamAction>().map(Self::Team)
        } else if value.starts_with("lab.") {
            value.parse::<LabAction>().map(Self::Lab)
        } else {
            Err(InvalidActionId)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScopeKind {
    Team,
    Lab,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScopeResourceRef {
    Team(Uuid),
    Lab(Uuid),
}

impl ScopeResourceRef {
    pub const fn id(self) -> Uuid {
        match self {
            Self::Team(id) | Self::Lab(id) => id,
        }
    }

    pub const fn kind(self) -> ScopeKind {
        match self {
            Self::Team(_) => ScopeKind::Team,
            Self::Lab(_) => ScopeKind::Lab,
        }
    }
}

impl ScopeKind {
    pub const fn id(self) -> &'static str {
        match self {
            Self::Team => "team",
            Self::Lab => "lab",
        }
    }
}

/// A principal identity that has already passed its own authentication stage.
///
/// Possessing this value is not credential proof. Non-human principals remain
/// subject to their exact capability and relationship authorities before a
/// role decision can be composed into a protected operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PrincipalRef {
    HumanUser(Uuid),
    TeamCredential(Uuid),
    LabCredential(Uuid),
    Agent(Uuid),
    ActionAttempt(Uuid),
    ComputeEndpoint(Uuid),
    InternalService(InternalServicePrincipal),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InternalServicePrincipal {
    ControlPlane,
    RuntimePlane,
    Scheduler,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RoleId {
    Team(TeamRole),
    CustomTeam(Uuid),
    Lab(LabRole),
    CustomLab(Uuid),
}

impl RoleId {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Team(role) => role.as_str(),
            Self::CustomTeam(_) => "custom",
            Self::Lab(role) => role.as_str(),
            Self::CustomLab(_) => "custom",
        }
    }
}

impl From<TeamRole> for RoleId {
    fn from(role: TeamRole) -> Self {
        Self::Team(role)
    }
}

impl From<LabRole> for RoleId {
    fn from(role: LabRole) -> Self {
        Self::Lab(role)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleGrant {
    scope: ScopeResourceRef,
    role: RoleId,
    custom_team_actions: Option<BTreeSet<TeamAction>>,
    custom_lab_actions: Option<BTreeSet<LabAction>>,
}

impl RoleGrant {
    pub const fn team(team_id: Uuid, role: TeamRole) -> Self {
        Self {
            scope: ScopeResourceRef::Team(team_id),
            role: RoleId::Team(role),
            custom_team_actions: None,
            custom_lab_actions: None,
        }
    }

    pub fn custom_team(team_id: Uuid, role_id: Uuid, actions: BTreeSet<TeamAction>) -> Self {
        Self {
            scope: ScopeResourceRef::Team(team_id),
            role: RoleId::CustomTeam(role_id),
            custom_team_actions: Some(actions),
            custom_lab_actions: None,
        }
    }

    pub fn effective_team(team_id: Uuid, role: &EffectiveTeamRole) -> Self {
        match role {
            EffectiveTeamRole::BuiltIn(built_in) => Self::team(team_id, *built_in),
            EffectiveTeamRole::Custom { id, actions, .. } => {
                Self::custom_team(team_id, *id, actions.clone())
            }
        }
    }

    pub const fn lab(lab_id: Uuid, role: LabRole) -> Self {
        Self {
            scope: ScopeResourceRef::Lab(lab_id),
            role: RoleId::Lab(role),
            custom_team_actions: None,
            custom_lab_actions: None,
        }
    }

    pub fn custom_lab(lab_id: Uuid, role_id: Uuid, actions: BTreeSet<LabAction>) -> Self {
        Self {
            scope: ScopeResourceRef::Lab(lab_id),
            role: RoleId::CustomLab(role_id),
            custom_team_actions: None,
            custom_lab_actions: Some(actions),
        }
    }

    pub fn effective_lab(lab_id: Uuid, role: &EffectiveLabRole) -> Self {
        match role {
            EffectiveLabRole::BuiltIn(built_in) => Self::lab(lab_id, *built_in),
            EffectiveLabRole::Custom { id, actions, .. } => {
                Self::custom_lab(lab_id, *id, actions.clone())
            }
        }
    }

    pub const fn scope(&self) -> ScopeResourceRef {
        self.scope
    }

    pub const fn role(&self) -> &RoleId {
        &self.role
    }

    pub fn custom_team_actions(&self) -> Option<&BTreeSet<TeamAction>> {
        self.custom_team_actions.as_ref()
    }

    pub fn custom_lab_actions(&self) -> Option<&BTreeSet<LabAction>> {
        self.custom_lab_actions.as_ref()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InvalidAuthorizationRequest {
    #[error("the action and resource belong to different authorization scopes")]
    ActionResourceScopeMismatch,
}

/// A typed principal/action/resource request plus the already-loaded grants
/// that may satisfy its role-policy component.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RolePolicyRequest {
    principal: PrincipalRef,
    action: ScopeAction,
    resource: ScopeResourceRef,
    grants: Vec<RoleGrant>,
}

impl RolePolicyRequest {
    pub fn new(
        principal: PrincipalRef,
        action: impl Into<ScopeAction>,
        resource: ScopeResourceRef,
        grants: Vec<RoleGrant>,
    ) -> Result<Self, InvalidAuthorizationRequest> {
        let action = action.into();
        if action.scope_kind() != resource.kind() {
            return Err(InvalidAuthorizationRequest::ActionResourceScopeMismatch);
        }
        Ok(Self {
            principal,
            action,
            resource,
            grants,
        })
    }

    pub const fn principal(&self) -> PrincipalRef {
        self.principal
    }

    pub const fn action(&self) -> ScopeAction {
        self.action
    }

    pub const fn resource(&self) -> ScopeResourceRef {
        self.resource
    }

    pub fn grants(&self) -> &[RoleGrant] {
        &self.grants
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorizationEffect {
    Allow,
    Deny,
}

impl AuthorizationEffect {
    pub const fn id(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Deny => "deny",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorizationReason {
    GrantedByRole,
    MissingApplicableGrant,
    ActionNotGranted,
    UnsupportedPrincipal,
}

impl AuthorizationReason {
    pub const fn id(self) -> &'static str {
        match self {
            Self::GrantedByRole => "granted_by_role",
            Self::MissingApplicableGrant => "missing_applicable_grant",
            Self::ActionNotGranted => "action_not_granted",
            Self::UnsupportedPrincipal => "unsupported_principal",
        }
    }
}

/// A policy decision safe to record in an audit envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizationDecision {
    effect: AuthorizationEffect,
    reason: AuthorizationReason,
    policy_revision: String,
    determining_role: Option<RoleId>,
}

impl AuthorizationDecision {
    /// Construct an allow returned by a trusted policy-evaluator adapter.
    pub fn allow(policy_revision: &str, determining_role: RoleId) -> Self {
        Self {
            effect: AuthorizationEffect::Allow,
            reason: AuthorizationReason::GrantedByRole,
            policy_revision: policy_revision.to_owned(),
            determining_role: Some(determining_role),
        }
    }

    /// Construct a deny returned by a trusted policy-evaluator adapter.
    pub fn deny(policy_revision: &str, reason: AuthorizationReason) -> Self {
        Self {
            effect: AuthorizationEffect::Deny,
            reason,
            policy_revision: policy_revision.to_owned(),
            determining_role: None,
        }
    }

    pub const fn effect(&self) -> AuthorizationEffect {
        self.effect
    }

    pub const fn reason(&self) -> AuthorizationReason {
        self.reason
    }

    pub fn policy_revision(&self) -> &str {
        &self.policy_revision
    }

    pub const fn determining_role(&self) -> Option<&RoleId> {
        self.determining_role.as_ref()
    }

    pub const fn is_allowed(&self) -> bool {
        matches!(self.effect, AuthorizationEffect::Allow)
    }
}

/// An evaluator fault is distinct from a valid deny decision. Callers must
/// fail closed and project it as an internal policy failure, never as allow.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("authorization policy evaluation failed: {message}")]
pub struct PolicyEvaluationError {
    message: String,
}

impl PolicyEvaluationError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

/// Pluggable role-policy seam implemented by the built-in table today and by
/// policy-engine adapters during parity qualification.
pub trait RolePolicyEvaluator: fmt::Debug + Send + Sync {
    fn policy_revision(&self) -> &str;

    fn evaluate(
        &self,
        request: &RolePolicyRequest,
    ) -> Result<AuthorizationDecision, PolicyEvaluationError>;

    /// Batch evaluation preserves request order and is the list/filter seam.
    /// Engines with native batching may override it without changing callers.
    fn evaluate_batch(
        &self,
        requests: &[RolePolicyRequest],
    ) -> Result<Vec<AuthorizationDecision>, PolicyEvaluationError> {
        requests
            .iter()
            .map(|request| self.evaluate(request))
            .collect()
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct BuiltInRolePolicy;

impl RolePolicyEvaluator for BuiltInRolePolicy {
    fn policy_revision(&self) -> &str {
        BUILTIN_ROLE_POLICY_REVISION
    }

    fn evaluate(
        &self,
        request: &RolePolicyRequest,
    ) -> Result<AuthorizationDecision, PolicyEvaluationError> {
        if !matches!(
            request.principal(),
            PrincipalRef::HumanUser(_)
                | PrincipalRef::TeamCredential(_)
                | PrincipalRef::LabCredential(_)
                | PrincipalRef::Agent(_)
        ) {
            return Ok(AuthorizationDecision::deny(
                self.policy_revision(),
                AuthorizationReason::UnsupportedPrincipal,
            ));
        }

        let applicable: Vec<&RoleGrant> = request
            .grants()
            .iter()
            .filter(|grant| grant.scope() == request.resource())
            .collect();
        if applicable.is_empty() {
            return Ok(AuthorizationDecision::deny(
                self.policy_revision(),
                AuthorizationReason::MissingApplicableGrant,
            ));
        }

        for grant in applicable {
            let granted = match (grant.role(), request.action()) {
                (RoleId::Team(role), ScopeAction::Team(action)) => role.grants(action),
                (RoleId::CustomTeam(_), ScopeAction::Team(action)) => grant
                    .custom_team_actions()
                    .is_some_and(|actions| actions.contains(&action)),
                (RoleId::Lab(role), ScopeAction::Lab(action)) => role.grants(action),
                (RoleId::CustomLab(_), ScopeAction::Lab(action)) => grant
                    .custom_lab_actions()
                    .is_some_and(|actions| action.is_granted_by(actions)),
                (RoleId::Team(_), ScopeAction::Lab(_))
                | (RoleId::CustomTeam(_), ScopeAction::Lab(_))
                | (RoleId::Lab(_), ScopeAction::Team(_))
                | (RoleId::CustomLab(_), ScopeAction::Team(_)) => false,
            };
            if granted {
                return Ok(AuthorizationDecision::allow(
                    self.policy_revision(),
                    *grant.role(),
                ));
            }
        }

        Ok(AuthorizationDecision::deny(
            self.policy_revision(),
            AuthorizationReason::ActionNotGranted,
        ))
    }
}

#[cfg(test)]
mod tests;
