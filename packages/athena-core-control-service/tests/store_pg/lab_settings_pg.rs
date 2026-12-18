use super::*;
use athena_core_control::{ApiCredentialKind, LabAction, LabRole, LabRoleRef};

fn assert_section_access<T>(result: Result<T, StoreError>, allowed: bool) {
    match result {
        Ok(_) => assert!(allowed, "unauthorized section read succeeded"),
        Err(StoreError::Forbidden(_)) => assert!(!allowed, "authorized section read was denied"),
        Err(error) => panic!("section read failed unexpectedly: {error}"),
    }
}

async fn teammate(store: &PgCoreControlStore, seed: &Seed) -> Uuid {
    let user = Uuid::new_v4();
    test_support::seed_user_with_personal_team(
        store.pool(),
        user,
        format!("settings-{user}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO team_members (id, team_id, user_id, role) VALUES ($1, $2, $3, 'member')",
        Uuid::new_v4(),
        seed.team_id,
        user,
    )
    .execute(store.pool())
    .await
    .unwrap();
    user
}

#[tokio::test]
async fn editor_updates_general_but_cannot_read_administrative_settings() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let user = teammate(&store, &seed).await;

    store
        .update_lab(user, seed.lab_id, Some("Editor update".into()), None)
        .await
        .unwrap();
    assert!(matches!(
        store.get_lab_access(seed.lab_id, user).await,
        Err(StoreError::Forbidden(_))
    ));
    assert!(matches!(
        store.list_lab_roles(seed.lab_id, user).await,
        Err(StoreError::Forbidden(_))
    ));
    assert!(matches!(
        store.list_lab_credentials(seed.lab_id, user, None).await,
        Err(StoreError::Forbidden(_))
    ));
}

#[tokio::test]
async fn custom_settings_roles_enforce_section_reads_and_live_revocation() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let user = teammate(&store, &seed).await;

    for (action, access, roles, credentials) in [
        (LabAction::ViewAccess, true, false, false),
        (LabAction::ViewRoles, false, true, false),
        (LabAction::ViewApiCredentials, false, false, true),
        (LabAction::ManageAccess, true, true, false),
        (LabAction::ManageRoles, false, true, false),
        (LabAction::ManageApiCredentials, false, true, true),
    ] {
        let role = store
            .create_lab_role(
                seed.lab_id,
                seed.user_id,
                action.id(),
                None,
                &[LabAction::View.id().into(), action.id().into()],
            )
            .await
            .unwrap();
        store
            .upsert_lab_member(seed.lab_id, seed.user_id, user, LabRoleRef::custom(role.id))
            .await
            .unwrap();

        let authorized = store
            .authorize_lab_action(seed.lab_id, user, LabAction::View)
            .await
            .unwrap();
        let capabilities = store
            .authorization()
            .effective_lab_capabilities(
                athena_core_control::PrincipalRef::HumanUser(user),
                seed.lab_id,
                &authorized.effective_role,
            )
            .unwrap();
        assert_eq!(capabilities.can_view_access, access);
        assert_eq!(capabilities.can_view_roles, roles);
        assert_eq!(capabilities.can_view_api_credentials, credentials);
        assert_section_access(store.get_lab_access(seed.lab_id, user).await, access);
        assert_section_access(store.list_lab_roles(seed.lab_id, user).await, roles);
        assert_section_access(
            store.list_lab_credentials(seed.lab_id, user, None).await,
            credentials,
        );
        if action.is_read_only() {
            assert!(matches!(
                store
                    .update_lab_default_team_role(seed.lab_id, user, None)
                    .await,
                Err(StoreError::Forbidden(_)),
            ));
        }
    }

    store
        .upsert_lab_member(
            seed.lab_id,
            seed.user_id,
            user,
            LabRoleRef::built_in(LabRole::Viewer),
        )
        .await
        .unwrap();
    assert!(matches!(
        store.list_lab_credentials(seed.lab_id, user, None).await,
        Err(StoreError::Forbidden(_))
    ));
    assert!(matches!(
        store.list_lab_roles(seed.lab_id, user).await,
        Err(StoreError::Forbidden(_))
    ));
}

#[tokio::test]
async fn narrowed_custom_role_cannot_escalate_via_member_default_role_or_credential() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let helper = teammate(&store, &seed).await;
    let peer = teammate(&store, &seed).await;

    let delegator = store
        .create_lab_role(
            seed.lab_id,
            seed.user_id,
            "delegator",
            None,
            &[
                LabAction::View.id().into(),
                LabAction::ManageAccess.id().into(),
                LabAction::ManageApiCredentials.id().into(),
            ],
        )
        .await
        .unwrap();
    let subset_role = store
        .create_lab_role(
            seed.lab_id,
            seed.user_id,
            "subset-viewer",
            None,
            &[LabAction::View.id().into()],
        )
        .await
        .unwrap();
    store
        .upsert_lab_member(
            seed.lab_id,
            seed.user_id,
            helper,
            LabRoleRef::custom(delegator.id),
        )
        .await
        .unwrap();

    // Subset assignments succeed across all three delegation surfaces.
    store
        .upsert_lab_member(
            seed.lab_id,
            helper,
            peer,
            LabRoleRef::custom(subset_role.id),
        )
        .await
        .unwrap();
    store
        .update_lab_default_team_role(
            seed.lab_id,
            helper,
            Some(LabRoleRef::custom(subset_role.id)),
        )
        .await
        .unwrap();
    store
        .update_lab_default_team_role(seed.lab_id, helper, None)
        .await
        .unwrap();
    store
        .create_lab_credential(
            seed.lab_id,
            helper,
            ApiCredentialKind::LabApiKey,
            "subset-key",
            LabRoleRef::custom(delegator.id),
            None,
        )
        .await
        .unwrap();

    // Privilege escalation beyond the caller's effective role is rejected on all three paths.
    for higher_role in [
        LabRoleRef::built_in(LabRole::Admin),
        LabRoleRef::built_in(LabRole::Editor),
    ] {
        assert!(
            matches!(
                store
                    .upsert_lab_member(seed.lab_id, helper, peer, higher_role)
                    .await,
                Err(StoreError::Forbidden(_))
            ),
            "upsert_lab_member must reject role exceeding caller authority: {higher_role:?}"
        );
        assert!(
            matches!(
                store
                    .update_lab_default_team_role(seed.lab_id, helper, Some(higher_role))
                    .await,
                Err(StoreError::Forbidden(_))
            ),
            "update_lab_default_team_role must reject role exceeding caller authority: {higher_role:?}"
        );
        assert!(
            matches!(
                store
                    .create_lab_credential(
                        seed.lab_id,
                        helper,
                        ApiCredentialKind::LabApiKey,
                        "escalated-key",
                        higher_role,
                        None,
                    )
                    .await,
                Err(StoreError::Forbidden(_))
            ),
            "create_lab_credential must reject role exceeding caller authority: {higher_role:?}"
        );
    }
}
