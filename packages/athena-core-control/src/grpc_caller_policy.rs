//! Canonical caller-class policy matrix for public gRPC services.
//!
//! This module is the single Rust owner of `catalog/grpc_caller_policy.json`,
//! which is also projected into the generated Python SDK reference
//! (`packages/athena-sdk/python/API_REFERENCE.md`). Every public gRPC adapter
//! checks this matrix before evaluating Lab Role RBAC so caller-class
//! boundaries are enforced before the operation's resource checks.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use serde::Deserialize;

const POLICY_JSON: &str = include_str!("../catalog/grpc_caller_policy.json");

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrpcCallerKind {
    Human,
    McpRepl,
    ApiCredential,
    BlockAction,
    ManagedAgent,
}

impl GrpcCallerKind {
    pub const ALL: [Self; 5] = [
        Self::Human,
        Self::McpRepl,
        Self::ApiCredential,
        Self::BlockAction,
        Self::ManagedAgent,
    ];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrpcSurface {
    RunService,
    RunEventService,
    RunProfileService,
    RepoService,
    SessionService,
    AgentService,
    InferenceService,
}

impl GrpcSurface {
    pub const ALL: [Self; 7] = [
        Self::RunService,
        Self::RunEventService,
        Self::RunProfileService,
        Self::RepoService,
        Self::SessionService,
        Self::AgentService,
        Self::InferenceService,
    ];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrpcCallerDecision {
    Allow,
    Deny,
}

#[derive(Debug, Deserialize)]
struct PolicyDocument {
    surfaces: Vec<SurfacePolicyEntry>,
}

#[derive(Debug, Deserialize)]
struct SurfacePolicyEntry {
    id: GrpcSurface,
    policy: BTreeMap<GrpcCallerKind, GrpcCallerDecision>,
    #[serde(default)]
    deny_reason: Option<String>,
}

struct CompiledPolicy {
    entries: BTreeMap<GrpcSurface, SurfacePolicyEntry>,
}

fn compiled_policy() -> &'static CompiledPolicy {
    static POLICY: OnceLock<CompiledPolicy> = OnceLock::new();
    POLICY.get_or_init(|| {
        let doc: PolicyDocument = serde_json::from_str(POLICY_JSON)
            .expect("embedded grpc_caller_policy.json must be valid");
        let mut entries = BTreeMap::new();
        for entry in doc.surfaces {
            let prev = entries.insert(entry.id, entry);
            assert!(
                prev.is_none(),
                "duplicate gRPC surface in grpc_caller_policy.json"
            );
        }
        CompiledPolicy { entries }
    })
}

/// Evaluate whether `caller` is permitted to invoke RPCs on `surface`.
///
/// Returns `Ok(())` when allowed (subject to normal Lab RBAC), or `Err(reason)`
/// when the caller class is barred from the surface altogether.
pub fn authorize_grpc_caller(
    caller: GrpcCallerKind,
    surface: GrpcSurface,
) -> Result<(), &'static str> {
    let policy = compiled_policy();
    let Some(entry) = policy.entries.get(&surface) else {
        return Err("gRPC surface is not registered in the caller policy matrix");
    };
    match entry.policy.get(&caller).copied() {
        Some(GrpcCallerDecision::Allow) => Ok(()),
        Some(GrpcCallerDecision::Deny) | None => Err(entry
            .deny_reason
            .as_deref()
            .unwrap_or("This caller class is not permitted to invoke this gRPC service")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn policy_matrix_covers_every_surface_and_caller_kind() {
        let policy = compiled_policy();
        assert_eq!(policy.entries.len(), GrpcSurface::ALL.len());
        for surface in GrpcSurface::ALL {
            let entry = policy
                .entries
                .get(&surface)
                .unwrap_or_else(|| panic!("missing policy entry for {surface:?}"));
            assert_eq!(entry.policy.len(), GrpcCallerKind::ALL.len());
            for caller in GrpcCallerKind::ALL {
                assert!(
                    entry.policy.contains_key(&caller),
                    "missing decision for ({caller:?}, {surface:?})"
                );
            }
        }
    }

    #[test]
    fn managed_agents_and_mcp_repl_can_delegate_but_cannot_manage_inference() {
        for caller in [GrpcCallerKind::ManagedAgent, GrpcCallerKind::McpRepl] {
            for allowed in [
                GrpcSurface::RunService,
                GrpcSurface::RunEventService,
                GrpcSurface::RunProfileService,
                GrpcSurface::RepoService,
                GrpcSurface::SessionService,
                GrpcSurface::AgentService,
            ] {
                assert!(authorize_grpc_caller(caller, allowed).is_ok());
            }
            let denied = GrpcSurface::InferenceService;
            let err = authorize_grpc_caller(caller, denied)
                .expect_err("caller must be denied InferenceService");
            assert!(!err.is_empty());
        }
    }

    #[test]
    fn human_api_credential_and_block_action_callers_reach_all_public_surfaces() {
        for caller in [
            GrpcCallerKind::Human,
            GrpcCallerKind::ApiCredential,
            GrpcCallerKind::BlockAction,
        ] {
            for surface in GrpcSurface::ALL {
                assert!(
                    authorize_grpc_caller(caller, surface).is_ok(),
                    "{caller:?} should be allowed on {surface:?}"
                );
            }
        }
    }
}
