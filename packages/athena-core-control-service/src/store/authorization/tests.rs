use std::sync::Arc;

use athena_core_control::{
    AuthorizationDecision, PolicyEvaluationError, RoleId, RolePolicyRequest,
};

use super::*;

#[derive(Debug)]
struct WrongLengthBatchPolicy;

impl RolePolicyEvaluator for WrongLengthBatchPolicy {
    fn policy_revision(&self) -> &str {
        "test.wrong-length"
    }

    fn evaluate(
        &self,
        request: &RolePolicyRequest,
    ) -> Result<AuthorizationDecision, PolicyEvaluationError> {
        BuiltInRolePolicy.evaluate(request)
    }

    fn evaluate_batch(
        &self,
        _requests: &[RolePolicyRequest],
    ) -> Result<Vec<AuthorizationDecision>, PolicyEvaluationError> {
        Ok(Vec::new())
    }
}

#[derive(Debug)]
struct WrongRevisionPolicy;

impl RolePolicyEvaluator for WrongRevisionPolicy {
    fn policy_revision(&self) -> &str {
        "test.expected-revision"
    }

    fn evaluate(
        &self,
        _request: &RolePolicyRequest,
    ) -> Result<AuthorizationDecision, PolicyEvaluationError> {
        Ok(AuthorizationDecision::allow(
            "test.unexpected-revision",
            RoleId::Team(TeamRole::Admin),
        ))
    }
}

#[derive(Debug)]
struct WrongDeterminingGrantPolicy;

impl RolePolicyEvaluator for WrongDeterminingGrantPolicy {
    fn policy_revision(&self) -> &str {
        "test.wrong-determining-grant"
    }

    fn evaluate(
        &self,
        _request: &RolePolicyRequest,
    ) -> Result<AuthorizationDecision, PolicyEvaluationError> {
        Ok(AuthorizationDecision::allow(
            self.policy_revision(),
            RoleId::Team(TeamRole::Admin),
        ))
    }
}

#[test]
fn capability_projection_has_current_team_parity() {
    let service = AuthorizationService::default();
    let team_id = Uuid::new_v4();
    let user_id = Uuid::new_v4();
    let admin = service
        .effective_team_capabilities(
            PrincipalRef::HumanUser(user_id),
            team_id,
            &EffectiveTeamRole::BuiltIn(TeamRole::Admin),
        )
        .expect("admin capabilities");
    assert!(admin.can_manage_members);
    assert!(admin.can_manage_invites);
    assert!(admin.can_view_team_usage);
    assert!(admin.can_manage_model_catalog);
    assert!(admin.can_manage_model_connections);

    let member = service
        .effective_team_capabilities(
            PrincipalRef::HumanUser(user_id),
            team_id,
            &EffectiveTeamRole::BuiltIn(TeamRole::Member),
        )
        .expect("member capabilities");
    assert!(member.can_list_members);
    assert!(member.can_create_lab);
    assert!(member.can_view_team_storage);
    assert!(member.can_view_model_catalog);
    assert!(member.can_view_model_connections);
    assert!(!member.can_manage_model_catalog);
    assert!(!member.can_manage_members);
    assert!(!member.can_list_invites);
    assert!(!member.can_view_team_usage);
    assert!(!member.can_manage_model_connections);
}

#[test]
fn malformed_batch_result_fails_closed() {
    let service = AuthorizationService::new(Arc::new(WrongLengthBatchPolicy));
    let error = service
        .effective_team_capabilities(
            PrincipalRef::HumanUser(Uuid::new_v4()),
            Uuid::new_v4(),
            &EffectiveTeamRole::BuiltIn(TeamRole::Admin),
        )
        .expect_err("wrong-length result must fail");
    assert!(matches!(error, StoreError::Internal(_)));
}

#[test]
fn durable_team_role_binding_accepts_only_built_in_roles() {
    assert_eq!(
        parse_team_role("admin").expect("built-in role"),
        TeamRole::Admin
    );
    assert_eq!(
        parse_team_role("member").expect("built-in role"),
        TeamRole::Member
    );
    assert!(parse_team_role("membership_operator").is_err());
    assert!(parse_team_role(" invalid role ").is_err());
}

#[test]
fn evaluator_revision_mismatch_fails_closed() {
    let service = AuthorizationService::new(Arc::new(WrongRevisionPolicy));
    let error = service
        .effective_team_decision(
            PrincipalRef::HumanUser(Uuid::new_v4()),
            Uuid::new_v4(),
            &EffectiveTeamRole::BuiltIn(TeamRole::Admin),
            TeamAction::View,
        )
        .expect_err("revision mismatch must fail");
    assert!(matches!(error, StoreError::Internal(_)));
    assert!(error.to_string().contains("revision mismatch"));
}

#[test]
fn evaluator_cannot_allow_with_an_unscoped_determining_role() {
    let service = AuthorizationService::new(Arc::new(WrongDeterminingGrantPolicy));
    let error = service
        .effective_team_decision(
            PrincipalRef::HumanUser(Uuid::new_v4()),
            Uuid::new_v4(),
            &EffectiveTeamRole::BuiltIn(TeamRole::Member),
            TeamAction::View,
        )
        .expect_err("an allow must be attributed to the request's exact scoped grant");
    assert!(matches!(error, StoreError::Internal(_)));
    assert!(error.to_string().contains("applicable determining grant"));
}
