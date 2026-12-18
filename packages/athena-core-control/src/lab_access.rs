use std::{collections::BTreeSet, fmt, str::FromStr};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::LabAction;

/// The closed built-in durable lab-membership role set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LabRole {
    Admin,
    Editor,
    Viewer,
}

impl LabRole {
    pub const ALL: [Self; 3] = [Self::Admin, Self::Editor, Self::Viewer];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::Editor => "editor",
            Self::Viewer => "viewer",
        }
    }

    pub fn actions(self) -> BTreeSet<LabAction> {
        LabAction::ALL
            .into_iter()
            .filter(|action| self.grants(*action))
            .collect()
    }
}

impl fmt::Display for LabRole {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid lab role")]
pub struct InvalidLabRole;

impl FromStr for LabRole {
    type Err = InvalidLabRole;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "admin" => Ok(Self::Admin),
            "editor" => Ok(Self::Editor),
            "viewer" => Ok(Self::Viewer),
            _ => Err(InvalidLabRole),
        }
    }
}

/// Reference to either an immutable built-in LabRole or a per-lab custom role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LabRoleRef {
    BuiltIn { role: LabRole },
    Custom { role_id: Uuid },
}

impl LabRoleRef {
    pub const fn built_in(role: LabRole) -> Self {
        Self::BuiltIn { role }
    }

    pub const fn custom(role_id: Uuid) -> Self {
        Self::Custom { role_id }
    }

    pub fn from_stored(role: &str, custom_role_id: Option<Uuid>) -> Result<Self, InvalidLabRole> {
        match (role, custom_role_id) {
            ("custom", Some(role_id)) => Ok(Self::Custom { role_id }),
            ("custom", None) => Err(InvalidLabRole),
            (built_in, None) => built_in.parse::<LabRole>().map(Self::built_in),
            (_, Some(_)) => Err(InvalidLabRole),
        }
    }

    pub const fn to_stored(self) -> (&'static str, Option<Uuid>) {
        match self {
            Self::BuiltIn { role } => (role.as_str(), None),
            Self::Custom { role_id } => ("custom", Some(role_id)),
        }
    }
}

/// Resolved effective Lab Role carrying its exact granted action set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EffectiveLabRole {
    BuiltIn(LabRole),
    Custom {
        id: Uuid,
        name: String,
        actions: BTreeSet<LabAction>,
    },
}

impl EffectiveLabRole {
    pub fn grants(&self, action: LabAction) -> bool {
        match self {
            Self::BuiltIn(role) => role.grants(action),
            Self::Custom { actions, .. } => action.is_granted_by(actions),
        }
    }

    pub fn actions(&self) -> BTreeSet<LabAction> {
        match self {
            Self::BuiltIn(role) => role.actions(),
            Self::Custom { actions, .. } => LabAction::ALL
                .into_iter()
                .filter(|action| action.is_granted_by(actions))
                .collect(),
        }
    }

    pub fn is_subset_of(&self, superset: &Self) -> bool {
        self.actions().is_subset(&superset.actions())
    }

    pub const fn role_ref(&self) -> LabRoleRef {
        match self {
            Self::BuiltIn(role) => LabRoleRef::built_in(*role),
            Self::Custom { id, .. } => LabRoleRef::custom(*id),
        }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::BuiltIn(role) => role.as_str(),
            Self::Custom { name, .. } => name.as_str(),
        }
    }

    pub const fn built_in(&self) -> Option<LabRole> {
        match self {
            Self::BuiltIn(role) => Some(*role),
            Self::Custom { .. } => None,
        }
    }
}

/// Whether a caller with `caller_role` is allowed to assign or delegate
/// `target_role` (to a Lab member, default Lab membership role, role-bound Lab
/// API/MCP credential, or managed Agent).
///
/// Strict subset attenuation: a caller can assign any existing Lab Role whose
/// effective action set is a subset of their own effective Lab Role. Built-in
/// `Admin` grants every `LabAction`, so it can assign any role without needing
/// a `ManageRoles` bypass.
pub fn can_assign_lab_role(caller_role: &EffectiveLabRole, target_role: &EffectiveLabRole) -> bool {
    target_role.is_subset_of(caller_role)
}

/// Whether a caller with `caller_role` is allowed to assign `target_role` to an Agent.
pub fn can_assign_agent_role(
    caller_role: &EffectiveLabRole,
    target_role: &EffectiveLabRole,
) -> bool {
    can_assign_lab_role(caller_role, target_role)
}

/// Whether a caller with `caller_role` is allowed to create or update a custom
/// Lab Role granting `requested_actions`.
///
/// Strict subset attenuation: a caller can never mint permissions outside its
/// own effective action set.
pub fn can_grant_lab_role_actions(
    caller_role: &EffectiveLabRole,
    requested_actions: &BTreeSet<LabAction>,
) -> bool {
    let caller_actions = caller_role.actions();
    requested_actions
        .iter()
        .all(|action| action.is_granted_by(&caller_actions))
}

/// Typed execution authority for a managed Agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AgentAuthority {
    /// Live-resolved from the owning user's current Lab Role.
    Owner,
    /// Explicit 1:1 Lab Role independent of the launching user.
    LabRole { role: LabRoleRef },
}

impl Default for AgentAuthority {
    fn default() -> Self {
        Self::Owner
    }
}

impl AgentAuthority {
    pub fn from_stored(
        kind: &str,
        role: Option<&str>,
        custom_role_id: Option<Uuid>,
    ) -> Result<Self, InvalidLabRole> {
        match kind {
            "owner" if role.is_none() && custom_role_id.is_none() => Ok(Self::Owner),
            "lab_role" => {
                let role = role.ok_or(InvalidLabRole)?;
                Ok(Self::LabRole {
                    role: LabRoleRef::from_stored(role, custom_role_id)?,
                })
            }
            _ => Err(InvalidLabRole),
        }
    }

    pub const fn to_stored(self) -> (&'static str, Option<&'static str>, Option<Uuid>) {
        match self {
            Self::Owner => ("owner", None, None),
            Self::LabRole { role } => {
                let (role_str, custom_id) = role.to_stored();
                ("lab_role", Some(role_str), custom_id)
            }
        }
    }
}

/// Closed set of scoped API / MCP credential families.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApiCredentialKind {
    TeamApiKey,
    LabApiKey,
    LabMcp,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid api credential kind")]
pub struct InvalidApiCredentialKind;

impl ApiCredentialKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TeamApiKey => "team_api_key",
            Self::LabApiKey => "lab_api_key",
            Self::LabMcp => "lab_mcp",
        }
    }

    pub const fn token_prefix(self) -> &'static str {
        match self {
            Self::TeamApiKey => "ath_team_",
            Self::LabApiKey => "ath_lab_",
            Self::LabMcp => "ath_mcp_",
        }
    }

    pub fn from_token(token: &str) -> Option<Self> {
        if token.starts_with(Self::TeamApiKey.token_prefix()) {
            Some(Self::TeamApiKey)
        } else if token.starts_with(Self::LabApiKey.token_prefix()) {
            Some(Self::LabApiKey)
        } else if token.starts_with(Self::LabMcp.token_prefix()) {
            Some(Self::LabMcp)
        } else {
            None
        }
    }

    pub const fn is_api_key(self) -> bool {
        matches!(self, Self::TeamApiKey | Self::LabApiKey)
    }

    pub const fn is_mcp(self) -> bool {
        matches!(self, Self::LabMcp)
    }
}

impl FromStr for ApiCredentialKind {
    type Err = InvalidApiCredentialKind;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "team_api_key" => Ok(Self::TeamApiKey),
            "lab_api_key" => Ok(Self::LabApiKey),
            "lab_mcp" => Ok(Self::LabMcp),
            _ => Err(InvalidApiCredentialKind),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durable_roles_are_a_closed_set() {
        assert_eq!("admin".parse::<LabRole>(), Ok(LabRole::Admin));
        assert_eq!("editor".parse::<LabRole>(), Ok(LabRole::Editor));
        assert_eq!("viewer".parse::<LabRole>(), Ok(LabRole::Viewer));
        assert!("owner".parse::<LabRole>().is_err());
    }

    #[test]
    fn agent_role_assignment_enforces_strict_subset() {
        let admin = EffectiveLabRole::BuiltIn(LabRole::Admin);
        let editor = EffectiveLabRole::BuiltIn(LabRole::Editor);
        let viewer = EffectiveLabRole::BuiltIn(LabRole::Viewer);
        let custom_auditor = EffectiveLabRole::Custom {
            id: Uuid::new_v4(),
            name: "Auditor".to_string(),
            actions: BTreeSet::from([LabAction::View, LabAction::ViewAccess]),
        };
        let narrow_role_manager = EffectiveLabRole::Custom {
            id: Uuid::new_v4(),
            name: "Role Manager".to_string(),
            actions: BTreeSet::from([LabAction::ManageRoles, LabAction::ViewRuns]),
        };
        let runs_viewer = EffectiveLabRole::Custom {
            id: Uuid::new_v4(),
            name: "Runs Viewer".to_string(),
            actions: BTreeSet::from([LabAction::ViewRuns]),
        };

        assert!(can_assign_agent_role(&admin, &admin));
        assert!(can_assign_agent_role(&admin, &custom_auditor));
        assert!(can_assign_agent_role(&editor, &viewer));
        assert!(can_assign_agent_role(&editor, &editor));
        assert!(!can_assign_agent_role(&editor, &admin));
        assert!(!can_assign_agent_role(&editor, &custom_auditor));
        assert!(!can_assign_agent_role(&viewer, &editor));
        // ManageRoles alone does not bypass strict subset attenuation.
        assert!(can_assign_agent_role(&narrow_role_manager, &runs_viewer));
        assert!(!can_assign_agent_role(&narrow_role_manager, &admin));
        assert!(!can_assign_agent_role(&narrow_role_manager, &editor));
    }

    #[test]
    fn lab_role_action_grant_enforces_strict_subset() {
        let admin = EffectiveLabRole::BuiltIn(LabRole::Admin);
        let narrow_role_manager = EffectiveLabRole::Custom {
            id: Uuid::new_v4(),
            name: "Role Manager".to_string(),
            actions: BTreeSet::from([LabAction::ManageRoles, LabAction::ViewRuns]),
        };

        assert!(can_grant_lab_role_actions(
            &admin,
            &BTreeSet::from([LabAction::ManageCredentials, LabAction::ManageRoles]),
        ));
        assert!(can_grant_lab_role_actions(
            &narrow_role_manager,
            &BTreeSet::from([LabAction::ViewRuns, LabAction::ViewRoles]),
        ));
        assert!(!can_grant_lab_role_actions(
            &narrow_role_manager,
            &BTreeSet::from([LabAction::ManageCredentials]),
        ));
    }

    #[test]
    fn credential_token_prefixes_identify_kind() {
        assert_eq!(
            ApiCredentialKind::from_token("ath_team_abc"),
            Some(ApiCredentialKind::TeamApiKey)
        );
        assert_eq!(
            ApiCredentialKind::from_token("ath_lab_abc"),
            Some(ApiCredentialKind::LabApiKey)
        );
        assert_eq!(
            ApiCredentialKind::from_token("ath_mcp_abc"),
            Some(ApiCredentialKind::LabMcp)
        );
        assert_eq!(ApiCredentialKind::from_token("eyJhbGciOi"), None);
    }
}
