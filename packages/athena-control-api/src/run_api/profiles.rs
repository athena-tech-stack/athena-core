//! Transport-neutral application owner for immutable Run Profile resources.
//!
//! Protobuf, browser gRPC-Web, daemon CLI, and session-tool adapters all enter
//! through this owner. Profile normalization remains in `crate::run_api::launch::profiles`;
//! persistence remains in the core-control store.

use athena_core_control::LabAction;
use athena_core_control_service::store::run_profiles::{
    create_run_profile, create_run_profiles, delete_run_profile, delete_run_profile_by_id,
    get_run_profile, insert_run_profile_tx, list_run_profiles, CreateRunProfile, RunProfileRow,
};
use athena_core_control_service::store::session_api_authority::{self, SessionApiPrincipal};
use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use serde_json::{Map, Value};
use uuid::Uuid;

use super::{ApplicationError, RunCaller};

#[derive(Debug, Clone)]
pub(crate) struct RunProfileImport {
    pub name: String,
    pub spec: Map<String, Value>,
}

#[derive(Clone)]
pub(crate) struct RunProfileApplication {
    store: PgCoreControlStore,
}

impl RunProfileApplication {
    pub(crate) fn new(store: PgCoreControlStore) -> Self {
        Self { store }
    }

    pub(crate) async fn get_profile(
        &self,
        caller: &RunCaller,
        profile_id: Uuid,
    ) -> Result<RunProfileRow, ApplicationError> {
        let lab_id = match caller {
            RunCaller::McpRepl(scope) => {
                self.authorize_profile_lab(caller, scope.lab_id, LabAction::ViewRunProfiles, true)
                    .await?;
                scope.lab_id
            }
            RunCaller::Human { user_id } => {
                self.visible_profile_lab_id(*user_id, profile_id, LabAction::ViewRunProfiles)
                    .await?
            }
            RunCaller::ApiCredential(cred) => {
                let lab_id = self
                    .visible_profile_lab_id(
                        cred.created_by_user_id,
                        profile_id,
                        LabAction::ViewRunProfiles,
                    )
                    .await?;
                crate::auth::enforce_credential_lab_action(
                    &self.store,
                    cred,
                    Some(lab_id),
                    LabAction::ViewRunProfiles,
                )
                .await
                .map_err(|error| conceal_profile_authorization(error, profile_id))?;
                lab_id
            }
            RunCaller::Action { .. } => self.action_profile_lab(caller).await?,
            RunCaller::ManagedAgent(agent) => {
                crate::auth::enforce_managed_agent_lab_action(
                    &self.store,
                    agent,
                    None,
                    LabAction::ViewRunProfiles,
                )
                .await?;
                agent.lab_id
            }
        };
        get_run_profile(self.store.pool(), lab_id, profile_id)
            .await
            .map_err(ApplicationError::known_from_store_error)
    }

    /// Resolve a Profile only inside an already selected session/lab scope.
    pub(crate) async fn get_profile_in_lab(
        &self,
        caller: &RunCaller,
        lab_id: Uuid,
        profile_id: Uuid,
    ) -> Result<RunProfileRow, ApplicationError> {
        self.authorize_profile_lab(caller, lab_id, LabAction::ViewRunProfiles, false)
            .await?;
        get_run_profile(self.store.pool(), lab_id, profile_id)
            .await
            .map_err(ApplicationError::known_from_store_error)
    }

    pub(crate) async fn list_profiles(
        &self,
        caller: &RunCaller,
        lab_id: Uuid,
    ) -> Result<Vec<RunProfileRow>, ApplicationError> {
        self.authorize_profile_lab(caller, lab_id, LabAction::ViewRunProfiles, true)
            .await?;
        list_run_profiles(self.store.pool(), lab_id)
            .await
            .map_err(ApplicationError::known_from_store_error)
    }

    pub(crate) async fn list_profiles_for_optional_lab(
        &self,
        caller: &RunCaller,
        requested_lab_id: Option<Uuid>,
    ) -> Result<Vec<RunProfileRow>, ApplicationError> {
        let lab_id = match caller {
            RunCaller::Action { .. } => {
                let action_lab_id = self.action_profile_lab(caller).await?;
                if requested_lab_id.is_some_and(|id| id != action_lab_id) {
                    return Err(ApplicationError::known_forbidden(
                        "RunProfile is outside this action's lab",
                    ));
                }
                action_lab_id
            }
            RunCaller::ApiCredential(cred) => {
                let lab_id = requested_lab_id.or(cred.lab_id).ok_or_else(|| {
                    ApplicationError::known_invalid(
                        "required",
                        "lab_id",
                        "lab_id is required for API key callers",
                    )
                })?;
                self.authorize_profile_lab(caller, lab_id, LabAction::ViewRunProfiles, true)
                    .await?;
                lab_id
            }
            RunCaller::McpRepl(scope) => {
                self.authorize_profile_lab(
                    caller,
                    requested_lab_id.unwrap_or(scope.lab_id),
                    LabAction::ViewRunProfiles,
                    true,
                )
                .await?;
                scope.lab_id
            }
            RunCaller::Human { .. } => {
                let lab_id = requested_lab_id.ok_or_else(|| {
                    ApplicationError::known_invalid(
                        "required",
                        "lab_id",
                        "lab_id is required for human callers",
                    )
                })?;
                self.authorize_profile_lab(caller, lab_id, LabAction::ViewRunProfiles, true)
                    .await?;
                lab_id
            }
            RunCaller::ManagedAgent(agent) => {
                crate::auth::enforce_managed_agent_lab_action(
                    &self.store,
                    agent,
                    requested_lab_id,
                    LabAction::ViewRunProfiles,
                )
                .await?;
                agent.lab_id
            }
        };
        list_run_profiles(self.store.pool(), lab_id)
            .await
            .map_err(ApplicationError::known_from_store_error)
    }

    pub(crate) async fn create_profile(
        &self,
        caller: &RunCaller,
        lab_id: Uuid,
        name: &str,
        spec: Map<String, Value>,
    ) -> Result<RunProfileRow, ApplicationError> {
        caller.require_lab(lab_id)?;
        let principal = profile_mutator_principal(caller)?;
        create_run_profile(
            self.store.pool(),
            self.store.authorization(),
            &principal,
            self.normalized_create(lab_id, name, spec)?,
        )
        .await
        .map_err(ApplicationError::from_dispatched_store_mutation)
    }

    /// Validate the complete manifest before performing one atomic store
    /// operation. No Profile from a partially valid import can be committed.
    pub(crate) async fn import_profiles(
        &self,
        caller: &RunCaller,
        lab_id: Uuid,
        profiles: Vec<RunProfileImport>,
    ) -> Result<Vec<RunProfileRow>, ApplicationError> {
        caller.require_lab(lab_id)?;
        let principal = profile_mutator_principal(caller)?;
        if profiles.is_empty() {
            return Err(ApplicationError::known_invalid(
                "empty_profile_import",
                "profiles",
                "profiles must contain at least one profile",
            ));
        }
        let profiles = profiles
            .into_iter()
            .enumerate()
            .map(|(index, profile)| {
                self.normalized_create(lab_id, &profile.name, profile.spec)
                    .map_err(|mut error| {
                        for violation in &mut error.field_violations {
                            violation.field = format!("profiles[{index}].{}", violation.field);
                        }
                        error
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        create_run_profiles(
            self.store.pool(),
            self.store.authorization(),
            lab_id,
            &principal,
            profiles,
        )
        .await
        .map_err(ApplicationError::from_dispatched_store_mutation)
    }

    pub(crate) async fn create_profile_from_run(
        &self,
        caller: &RunCaller,
        lab_id: Uuid,
        run_id: Uuid,
        name: &str,
    ) -> Result<RunProfileRow, ApplicationError> {
        caller.require_lab(lab_id)?;
        let principal = profile_mutator_principal(caller)?;
        let mut tx = self
            .store
            .pool()
            .begin()
            .await
            .map_err(StoreError::from)
            .map_err(ApplicationError::known_from_store_error)?;
        session_api_authority::authorize_lab_tx(
            &mut tx,
            self.store.authorization(),
            &principal,
            lab_id,
            LabAction::ManageRunProfiles,
        )
        .await
        .map_err(ApplicationError::known_from_store_error)?;
        let row = sqlx::query!(
            r#"
            SELECT plan.payload
            FROM runs
            JOIN compiled_execution_plans plan ON plan.run_id = runs.id
            WHERE runs.id = $1 AND runs.lab_id = $2
            FOR KEY SHARE OF runs, plan
            "#,
            run_id,
            lab_id,
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(StoreError::from)
        .map_err(ApplicationError::known_from_store_error)?
        .ok_or_else(|| ApplicationError::known_not_found("Run", run_id))?;
        let name = crate::run_api::launch::profiles::normalized_name(name).map_err(|message| {
            ApplicationError::known_invalid("invalid_profile_name", "name", message)
        })?;
        let document =
            crate::run_api::launch::profiles::canonical_document_from_compiled_plan(&row.payload)
                .map_err(ApplicationError::known_internal)?;
        let profile = insert_run_profile_tx(
            &mut tx,
            CreateRunProfile {
                lab_id,
                name,
                document,
            },
        )
        .await
        .map_err(ApplicationError::known_from_store_error)?;
        tx.commit()
            .await
            .map_err(StoreError::from)
            .map_err(ApplicationError::outcome_unknown_from_store_error)?;
        Ok(profile)
    }

    pub(crate) async fn delete_profile(
        &self,
        caller: &RunCaller,
        profile_id: Uuid,
    ) -> Result<(), ApplicationError> {
        // Reject non-human callers before resolving the target UUID so the
        // result cannot reveal whether a Profile exists.
        let principal = profile_mutator_principal(caller)?;
        delete_run_profile_by_id(
            self.store.pool(),
            self.store.authorization(),
            &principal,
            profile_id,
        )
        .await
        .map_err(ApplicationError::from_dispatched_store_mutation)
        .map_err(|error| conceal_profile_authorization(error, profile_id))
    }

    /// Delete only inside an already selected session/lab scope.
    pub(crate) async fn delete_profile_in_lab(
        &self,
        caller: &RunCaller,
        lab_id: Uuid,
        profile_id: Uuid,
    ) -> Result<(), ApplicationError> {
        caller.require_lab(lab_id)?;
        let principal = profile_mutator_principal(caller)?;
        delete_run_profile(
            self.store.pool(),
            self.store.authorization(),
            &principal,
            lab_id,
            profile_id,
        )
        .await
        .map_err(ApplicationError::from_dispatched_store_mutation)
    }

    fn normalized_create(
        &self,
        lab_id: Uuid,
        name: &str,
        spec: Map<String, Value>,
    ) -> Result<CreateRunProfile, ApplicationError> {
        let name = crate::run_api::launch::profiles::normalized_name(name).map_err(|message| {
            ApplicationError::known_invalid("invalid_profile_name", "name", message)
        })?;
        let document =
            crate::run_api::launch::profiles::normalize_saved_document(&Value::Object(spec))
                .map_err(|message| {
                    ApplicationError::known_invalid("invalid_run_profile", "spec", message)
                })?;
        Ok(CreateRunProfile {
            lab_id,
            name,
            document,
        })
    }

    /// Resolve an unscoped Profile UUID only through the caller's membership
    /// and required role. Missing, foreign, and insufficient-role resources
    /// therefore share the same concealed result.
    async fn visible_profile_lab_id(
        &self,
        user_id: Uuid,
        profile_id: Uuid,
        action: LabAction,
    ) -> Result<Uuid, ApplicationError> {
        let lab_id =
            sqlx::query_scalar!("SELECT lab_id FROM run_profiles WHERE id = $1", profile_id,)
                .fetch_optional(self.store.pool())
                .await
                .map_err(StoreError::from)
                .map_err(ApplicationError::known_from_store_error)?
                .ok_or_else(|| ApplicationError::known_not_found("RunProfile", profile_id))?;
        match self
            .store
            .authorize_lab_action(lab_id, user_id, action)
            .await
        {
            Ok(_) => Ok(lab_id),
            Err(StoreError::Forbidden(_)) => {
                Err(ApplicationError::known_not_found("RunProfile", profile_id))
            }
            Err(error) => Err(ApplicationError::known_from_store_error(error)),
        }
    }

    async fn authorize_profile_lab(
        &self,
        caller: &RunCaller,
        lab_id: Uuid,
        action: LabAction,
        allow_action_read: bool,
    ) -> Result<(), ApplicationError> {
        match caller {
            RunCaller::Human { user_id }
            | RunCaller::McpRepl(
                athena_core_control_service::store::session_api_authority::McpReplScope {
                    user_id,
                    ..
                },
            ) => {
                caller.require_lab(lab_id)?;
                athena_core_control_service::store::lab_access::require_lab_access(
                    self.store.pool(),
                    self.store.authorization(),
                    lab_id,
                    *user_id,
                    action,
                )
                .await
                .map(|_| ())
                .map_err(ApplicationError::known_from_store_error)
            }
            RunCaller::ApiCredential(cred) => {
                crate::auth::enforce_credential_lab_action(&self.store, cred, Some(lab_id), action)
                    .await
            }
            RunCaller::Action { .. }
                if allow_action_read && action == LabAction::ViewRunProfiles =>
            {
                let action_lab_id = self.action_profile_lab(caller).await?;
                if action_lab_id != lab_id {
                    return Err(ApplicationError::known_forbidden(
                        "RunProfile is outside this action's lab",
                    ));
                }
                Ok(())
            }
            RunCaller::Action { .. } => Err(ApplicationError::known_forbidden(
                "Run Profile resources require a human user",
            )),
            RunCaller::ManagedAgent(agent) => {
                crate::auth::enforce_managed_agent_lab_action(
                    &self.store,
                    agent,
                    Some(lab_id),
                    action,
                )
                .await
            }
        }
    }

    /// Resolve action scope independently of the requested Profile UUID. A
    /// valid action can then read only inside its own lab, while an invalid
    /// capability has the same result for existing and absent Profile IDs.
    async fn action_profile_lab(&self, caller: &RunCaller) -> Result<Uuid, ApplicationError> {
        let RunCaller::Action { action_match } = caller else {
            return Err(ApplicationError::known_internal(
                "action Profile authorization requires an action caller",
            ));
        };
        let outcome = self
            .store
            .match_action_attempt(action_match.clone())
            .await
            .map_err(ApplicationError::known_from_store_error)?;
        let attempt = outcome.attempt.ok_or_else(|| {
            ApplicationError::known_forbidden("Action attempt capability is no longer current")
        })?;
        let row = sqlx::query!(
            "SELECT lab_id, authority_kind, authority_role, authority_custom_role_id \
             FROM runs WHERE id = $1",
            attempt.run_id
        )
        .fetch_optional(self.store.pool())
        .await
        .map_err(StoreError::from)
        .map_err(ApplicationError::known_from_store_error)?
        .ok_or_else(|| ApplicationError::known_not_found("Run", attempt.run_id))?;
        let run_authority = athena_core_control::AgentAuthority::from_stored(
            &row.authority_kind,
            row.authority_role.as_deref(),
            row.authority_custom_role_id,
        )
        .map_err(|_| {
            ApplicationError::known_internal("invalid stored run authority".to_string())
        })?;
        let mut conn = self
            .store
            .pool()
            .acquire()
            .await
            .map_err(StoreError::from)
            .map_err(ApplicationError::known_from_store_error)?;
        athena_core_control_service::store::authorization::authorize_run_authority_action_tx(
            &mut conn,
            row.lab_id,
            run_authority,
            LabAction::ViewRunProfiles,
        )
        .await
        .map_err(ApplicationError::known_from_store_error)?;
        Ok(row.lab_id)
    }
}

fn conceal_profile_authorization(error: ApplicationError, profile_id: Uuid) -> ApplicationError {
    if error.failure.kind == athena_core_control::FailureKind::PermissionDenied {
        ApplicationError::known_not_found("RunProfile", profile_id)
    } else {
        error
    }
}

fn profile_mutator_principal(caller: &RunCaller) -> Result<SessionApiPrincipal, ApplicationError> {
    match caller {
        RunCaller::Human { .. } | RunCaller::McpRepl(_) | RunCaller::ApiCredential(_) => {
            Ok(crate::session_api::principal(caller))
        }
        RunCaller::Action { .. } | RunCaller::ManagedAgent(_) => {
            Err(ApplicationError::known_forbidden(
                "Run Profile mutations require a human user or API key",
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profile_concealment_applies_only_to_valid_permission_denials() {
        let profile_id = Uuid::new_v4();
        let concealed =
            conceal_profile_authorization(ApplicationError::known_forbidden("denied"), profile_id);
        assert_eq!(
            concealed.failure.kind,
            athena_core_control::FailureKind::NotFound
        );

        let fault = conceal_profile_authorization(
            ApplicationError::known_internal("policy evaluator unavailable"),
            profile_id,
        );
        assert_eq!(
            fault.failure.kind,
            athena_core_control::FailureKind::Internal
        );
    }
}
