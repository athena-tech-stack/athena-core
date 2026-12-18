use std::collections::HashSet;

use super::*;

fn evaluate_team(role: TeamRole, action: TeamAction) -> AuthorizationDecision {
    let team_id = Uuid::new_v4();
    BuiltInRolePolicy
        .evaluate(
            &RolePolicyRequest::new(
                PrincipalRef::HumanUser(Uuid::new_v4()),
                action,
                ScopeResourceRef::Team(team_id),
                vec![RoleGrant::team(team_id, role)],
            )
            .expect("valid team request"),
        )
        .expect("infallible built-in evaluation")
}

fn evaluate_lab(role: LabRole, action: LabAction) -> AuthorizationDecision {
    let lab_id = Uuid::new_v4();
    BuiltInRolePolicy
        .evaluate(
            &RolePolicyRequest::new(
                PrincipalRef::HumanUser(Uuid::new_v4()),
                action,
                ScopeResourceRef::Lab(lab_id),
                vec![RoleGrant::lab(lab_id, role)],
            )
            .expect("valid lab request"),
        )
        .expect("infallible built-in evaluation")
}

#[test]
fn current_team_roles_match_the_explicit_grant_table() {
    for action in TeamAction::ALL {
        assert!(
            evaluate_team(TeamRole::Admin, action).is_allowed(),
            "admin grant table for {}",
            action.id()
        );
        assert_eq!(
            evaluate_team(TeamRole::Member, action).is_allowed(),
            matches!(
                action,
                TeamAction::View
                    | TeamAction::ListMembers
                    | TeamAction::ListLabs
                    | TeamAction::CreateLab
                    | TeamAction::ViewStorage
                    | TeamAction::ViewModelCatalog
                    | TeamAction::ViewModelConnections
            ),
            "member grant table for {}",
            action.id()
        );
    }
}

#[test]
fn permission_ids_are_unique_and_scope_prefixed() {
    let mut ids = HashSet::new();
    for action in TeamAction::ALL {
        assert!(action.id().starts_with("team."));
        assert!(ids.insert(action.id()), "duplicate action {}", action.id());
        assert_eq!(action.id().parse::<TeamAction>(), Ok(action));
        assert_eq!(
            action.id().parse::<ScopeAction>(),
            Ok(ScopeAction::Team(action))
        );
    }
    for action in LabAction::ALL {
        assert!(action.id().starts_with("lab."));
        assert!(ids.insert(action.id()), "duplicate action {}", action.id());
        assert_eq!(action.id().parse::<LabAction>(), Ok(action));
        assert_eq!(
            action.id().parse::<ScopeAction>(),
            Ok(ScopeAction::Lab(action))
        );
    }
    assert_eq!("team.unknown".parse::<TeamAction>(), Err(InvalidActionId));
    assert_eq!("unknown".parse::<ScopeAction>(), Err(InvalidActionId));
    assert_eq!(
        "lab.settings.view".parse::<LabAction>(),
        Err(InvalidActionId)
    );
}

#[test]
fn current_lab_roles_match_the_explicit_grant_table() {
    for action in LabAction::ALL {
        for role in [LabRole::Admin, LabRole::Editor, LabRole::Viewer] {
            let expected = match role {
                LabRole::Admin => true,
                LabRole::Editor => !matches!(
                    action,
                    LabAction::Delete
                        | LabAction::ViewAccess
                        | LabAction::ViewRoles
                        | LabAction::ViewApiCredentials
                        | LabAction::ManageAccess
                        | LabAction::ManageRoles
                        | LabAction::ManageApiCredentials
                ),
                LabRole::Viewer => matches!(
                    action,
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
                        | LabAction::ViewOverlayInspectors
                ),
            };
            assert_eq!(
                evaluate_lab(role, action).is_allowed(),
                expected,
                "{role} grant table for {}",
                action.id()
            );
        }
    }
}

#[test]
fn custom_lab_roles_and_credential_principals_evaluate_canonically() {
    let lab_id = Uuid::new_v4();
    let role_id = Uuid::new_v4();
    let actions = BTreeSet::from([LabAction::View, LabAction::ViewRuns, LabAction::CreateRuns]);
    let allow = BuiltInRolePolicy
        .evaluate(
            &RolePolicyRequest::new(
                PrincipalRef::LabCredential(Uuid::new_v4()),
                LabAction::CreateRuns,
                ScopeResourceRef::Lab(lab_id),
                vec![RoleGrant::custom_lab(lab_id, role_id, actions.clone())],
            )
            .expect("valid request"),
        )
        .expect("evaluation succeeds");
    assert!(allow.is_allowed());
    assert_eq!(allow.determining_role(), Some(&RoleId::CustomLab(role_id)));

    let deny = BuiltInRolePolicy
        .evaluate(
            &RolePolicyRequest::new(
                PrincipalRef::LabCredential(Uuid::new_v4()),
                LabAction::ManageRoles,
                ScopeResourceRef::Lab(lab_id),
                vec![RoleGrant::custom_lab(lab_id, role_id, actions)],
            )
            .expect("valid request"),
        )
        .expect("evaluation succeeds");
    assert!(!deny.is_allowed());
    assert_eq!(deny.reason(), AuthorizationReason::ActionNotGranted);
}

#[test]
fn settings_read_permissions_do_not_grant_mutations_or_other_sections() {
    for (read, write) in [
        (LabAction::ViewAccess, LabAction::ManageAccess),
        (LabAction::ViewRoles, LabAction::ManageRoles),
        (
            LabAction::ViewApiCredentials,
            LabAction::ManageApiCredentials,
        ),
    ] {
        let role = EffectiveLabRole::Custom {
            id: Uuid::new_v4(),
            name: "Section reader".into(),
            actions: BTreeSet::from([LabAction::View, read]),
        };
        assert!(role.grants(read));
        assert!(!role.grants(write));
        for other in [
            LabAction::ViewAccess,
            LabAction::ViewRoles,
            LabAction::ViewApiCredentials,
        ] {
            assert_eq!(role.grants(other), other == read);
        }
    }
}

#[test]
fn settings_managers_can_read_their_section_and_role_picker() {
    for (write, read) in [
        (LabAction::ManageAccess, LabAction::ViewAccess),
        (LabAction::ManageRoles, LabAction::ViewRoles),
        (
            LabAction::ManageApiCredentials,
            LabAction::ViewApiCredentials,
        ),
    ] {
        let lab_id = Uuid::new_v4();
        let role = EffectiveLabRole::Custom {
            id: Uuid::new_v4(),
            name: "Section manager".into(),
            actions: BTreeSet::from([LabAction::View, write]),
        };
        for action in LabAction::ALL {
            let expected = [LabAction::View, write, read, LabAction::ViewRoles].contains(&action);
            assert_eq!(role.grants(action), expected, "{write:?}: {action:?}");
            assert_eq!(role.actions().contains(&action), expected);
            let request = RolePolicyRequest::new(
                PrincipalRef::HumanUser(Uuid::new_v4()),
                action,
                ScopeResourceRef::Lab(lab_id),
                vec![RoleGrant::effective_lab(lab_id, &role)],
            )
            .unwrap();
            assert_eq!(
                BuiltInRolePolicy.evaluate(&request).unwrap().is_allowed(),
                expected
            );
        }
    }
}

#[test]
fn action_and_resource_scope_mismatches_are_rejected_before_evaluation() {
    let error = RolePolicyRequest::new(
        PrincipalRef::HumanUser(Uuid::new_v4()),
        TeamAction::View,
        ScopeResourceRef::Lab(Uuid::new_v4()),
        Vec::new(),
    )
    .expect_err("team action cannot target a lab resource");
    assert_eq!(
        error,
        InvalidAuthorizationRequest::ActionResourceScopeMismatch
    );
}

#[test]
fn wrong_scope_grants_and_non_human_principals_fail_closed() {
    let team_id = Uuid::new_v4();
    let other_team_id = Uuid::new_v4();
    let wrong_scope = BuiltInRolePolicy
        .evaluate(
            &RolePolicyRequest::new(
                PrincipalRef::HumanUser(Uuid::new_v4()),
                TeamAction::View,
                ScopeResourceRef::Team(team_id),
                vec![RoleGrant::team(other_team_id, TeamRole::Admin)],
            )
            .expect("valid request"),
        )
        .expect("infallible built-in evaluation");
    assert_eq!(
        wrong_scope.reason(),
        AuthorizationReason::MissingApplicableGrant
    );

    let non_human = BuiltInRolePolicy
        .evaluate(
            &RolePolicyRequest::new(
                PrincipalRef::ActionAttempt(Uuid::new_v4()),
                TeamAction::View,
                ScopeResourceRef::Team(team_id),
                vec![RoleGrant::team(team_id, TeamRole::Admin)],
            )
            .expect("valid request"),
        )
        .expect("infallible built-in evaluation");
    assert_eq!(
        non_human.reason(),
        AuthorizationReason::UnsupportedPrincipal
    );
}

#[test]
fn batch_evaluation_preserves_order_and_deny_semantics() {
    let team_id = Uuid::new_v4();
    let principal = PrincipalRef::HumanUser(Uuid::new_v4());
    let requests = [
        TeamAction::View,
        TeamAction::ManageMembers,
        TeamAction::ViewStorage,
    ]
    .into_iter()
    .map(|action| {
        RolePolicyRequest::new(
            principal,
            action,
            ScopeResourceRef::Team(team_id),
            vec![RoleGrant::team(team_id, TeamRole::Member)],
        )
        .expect("valid request")
    })
    .collect::<Vec<_>>();
    let decisions = BuiltInRolePolicy
        .evaluate_batch(&requests)
        .expect("infallible built-in evaluation");
    assert_eq!(
        decisions
            .iter()
            .map(AuthorizationDecision::is_allowed)
            .collect::<Vec<_>>(),
        vec![true, false, true]
    );
}
