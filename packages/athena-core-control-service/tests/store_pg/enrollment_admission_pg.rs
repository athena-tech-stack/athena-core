use super::*;
use athena_core_control_service::store::compute_endpoints::{
    enroll_compute_endpoint, ComputeEnrollmentAuthority, EnrollComputeEndpoint,
};
use athena_core_control_service::store::compute_identities::{
    create_compute_identity, rotate_compute_identity_token, CreateComputeIdentity,
};

fn command(
    seed: &Seed,
    authority: ComputeEnrollmentAuthority,
    profile: Uuid,
) -> EnrollComputeEndpoint {
    EnrollComputeEndpoint {
        kubernetes_config: None,
        compute_pool_id: seed.compute_pool_id,
        authority,
        kind: "daemon".into(),
        machine_id: format!("admission-{profile}"),
        endpoint_instance_id: profile,
        expected_connection_generation: None,
        launch_id: profile,
        name: "admission".into(),
        worker_limit: Some(0),
        telemetry: serde_json::json!({}),
        initial_status: "disconnected".into(),
        reservation_expires_at: None,
    }
}

async fn credential(store: &PgCoreControlStore, seed: &Seed) -> (Uuid, String) {
    let hash = Uuid::new_v4().to_string();
    let identity = create_compute_identity(
        store.pool(),
        store.authorization(),
        CreateComputeIdentity {
            lab_id: seed.lab_id,
            created_by_user_id: seed.user_id,
            compute_pool_id: seed.compute_pool_id,
            name: "admission".into(),
            daemon_enabled: true,
            allowed_backends: serde_json::json!([]),
            metadata: serde_json::json!({}),
            token_hash: hash.clone(),
        },
    )
    .await
    .unwrap();
    (identity.identity.id, hash)
}

async fn assert_not_enrolled(pool: &PgPool, profile: Uuid) {
    let count = sqlx::query_scalar!(
        "SELECT count(*) AS \"value!\" FROM compute_endpoints WHERE endpoint_instance_id = $1",
        profile
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(count, 0, "denied admission must leave no endpoint");
}

#[tokio::test]
async fn enrollment_rechecks_human_membership_at_admission() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    require_explicit_lab_membership(&store, &seed).await;
    let profile = Uuid::new_v4();
    let enrollment = command(
        &seed,
        ComputeEnrollmentAuthority::Human {
            user_id: seed.user_id,
        },
        profile,
    );
    let mut removal = store.pool().begin().await.unwrap();
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id
    )
    .execute(&mut *removal)
    .await
    .unwrap();
    let name = format!("admission-human-{}", Uuid::new_v4());
    let admission_pool = connect_named_pool(&name).await;
    let admission = tokio::spawn(async move {
        enroll_compute_endpoint(&admission_pool, &Default::default(), enrollment).await
    });
    wait_for_database_lock(store.pool(), &name).await;
    removal.commit().await.unwrap();
    let error = timeout(Duration::from_secs(5), admission)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(error, StoreError::Forbidden(_)));
    assert_not_enrolled(store.pool(), profile).await;
}

#[tokio::test]
async fn enrollment_rechecks_the_presented_token_after_rotation_wins() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let (identity_id, token_hash) = credential(&store, &seed).await;
    // Hold the token so the real rotation acquires identity authority first.
    let mut token_lock = store.pool().begin().await.unwrap();
    sqlx::query!(
        "SELECT id FROM compute_identity_tokens WHERE token_hash = $1 FOR UPDATE",
        &token_hash
    )
    .fetch_one(&mut *token_lock)
    .await
    .unwrap();
    let rotation_name = format!("admission-rotation-{}", Uuid::new_v4());
    let rotation_pool = connect_named_pool(&rotation_name).await;
    let lab_id = seed.lab_id;
    let user_id = seed.user_id;
    let replacement_hash = Uuid::new_v4().to_string();
    let rotated_hash = replacement_hash.clone();
    let rotation = tokio::spawn(async move {
        rotate_compute_identity_token(
            &rotation_pool,
            &Default::default(),
            lab_id,
            user_id,
            identity_id,
            rotated_hash,
        )
        .await
    });
    wait_for_database_lock(store.pool(), &rotation_name).await;
    let profile = Uuid::new_v4();
    let enrollment = command(
        &seed,
        ComputeEnrollmentAuthority::IdentityCredential { token_hash },
        profile,
    );
    let admission_name = format!("admission-token-{}", Uuid::new_v4());
    let admission_pool = connect_named_pool(&admission_name).await;
    let admission = tokio::spawn(async move {
        enroll_compute_endpoint(&admission_pool, &Default::default(), enrollment).await
    });
    wait_for_database_lock(store.pool(), &admission_name).await;
    token_lock.commit().await.unwrap();
    timeout(Duration::from_secs(5), rotation)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let error = timeout(Duration::from_secs(5), admission)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(error, StoreError::Forbidden(_)));
    assert_not_enrolled(store.pool(), profile).await;
    enroll_compute_endpoint(
        store.pool(),
        store.authorization(),
        command(
            &seed,
            ComputeEnrollmentAuthority::IdentityCredential {
                token_hash: replacement_hash,
            },
            profile,
        ),
    )
    .await
    .expect("replacement credential can enroll the same profile");
}

#[tokio::test]
async fn enrollment_holds_authority_until_commit_for_both_principals() {
    let Some(store) = connect_store().await else {
        return;
    };
    for identity_credential in [false, true] {
        let seed = seed(store.pool()).await;
        require_explicit_lab_membership(&store, &seed).await;
        let identity = if identity_credential {
            Some(credential(&store, &seed).await)
        } else {
            None
        };
        let authority = match &identity {
            Some((_, token_hash)) => ComputeEnrollmentAuthority::IdentityCredential {
                token_hash: token_hash.clone(),
            },
            None => ComputeEnrollmentAuthority::Human {
                user_id: seed.user_id,
            },
        };
        let profile = Uuid::new_v4();
        let mut profile_lock = store.pool().begin().await.unwrap();
        sqlx::query!(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            format!("endpoint-instance:{profile}")
        )
        .execute(&mut *profile_lock)
        .await
        .unwrap();
        let admission_name = format!("admission-first-{}", Uuid::new_v4());
        let admission_pool = connect_named_pool(&admission_name).await;
        let enrollment = command(&seed, authority.clone(), profile);
        let admission = tokio::spawn(async move {
            enroll_compute_endpoint(&admission_pool, &Default::default(), enrollment).await
        });
        // Admission has authorized and now waits at the durable profile lock.
        wait_for_database_lock(store.pool(), &admission_name).await;
        let revoke_name = format!("admission-revoke-{}", Uuid::new_v4());
        let revoke_pool = connect_named_pool(&revoke_name).await;
        let lab_id = seed.lab_id;
        let user_id = seed.user_id;
        let revocation = tokio::spawn(async move {
            if let Some((identity_id, _)) = identity {
                rotate_compute_identity_token(
                    &revoke_pool,
                    &Default::default(),
                    lab_id,
                    user_id,
                    identity_id,
                    Uuid::new_v4().to_string(),
                )
                .await
                .unwrap();
            } else {
                sqlx::query!(
                    "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
                    lab_id,
                    user_id
                )
                .execute(&revoke_pool)
                .await
                .unwrap();
            }
        });
        wait_for_database_lock(store.pool(), &revoke_name).await;
        profile_lock.commit().await.unwrap();
        let admitted = timeout(Duration::from_secs(5), admission)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        timeout(Duration::from_secs(5), revocation)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            admitted.endpoint.compute_identity_id.is_some(),
            identity_credential
        );
        let replay = enroll_compute_endpoint(
            store.pool(),
            store.authorization(),
            command(&seed, authority, profile),
        )
        .await;
        assert!(
            matches!(replay, Err(StoreError::Forbidden(_))),
            "same-launch replay must reauthorize"
        );
    }
}

#[tokio::test]
async fn interactive_admission_requires_an_active_user_with_manage_compute() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    require_explicit_lab_membership(&store, &seed).await;
    let profile = Uuid::new_v4();
    sqlx::query!(
        "UPDATE lab_members SET role = 'viewer' WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    let admit = || {
        enroll_compute_endpoint(
            store.pool(),
            store.authorization(),
            command(
                &seed,
                ComputeEnrollmentAuthority::Human {
                    user_id: seed.user_id,
                },
                profile,
            ),
        )
    };
    assert!(matches!(admit().await, Err(StoreError::Forbidden(_))));
    sqlx::query!(
        "UPDATE lab_members SET role = 'editor' WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    sqlx::query!(
        "UPDATE users SET is_active = false WHERE id = $1",
        seed.user_id
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert!(matches!(admit().await, Err(StoreError::Forbidden(_))));
    assert_not_enrolled(store.pool(), profile).await;
}

#[tokio::test]
async fn enrollment_reports_the_actual_immutable_identity_conflict() {
    let Some(store) = connect_store().await else {
        return;
    };
    for conflict in ["compute pool", "compute identity", "user"] {
        let seed = seed(store.pool()).await;
        let profile = Uuid::new_v4();
        let first = if conflict == "compute identity" {
            let (_, token_hash) = credential(&store, &seed).await;
            ComputeEnrollmentAuthority::IdentityCredential { token_hash }
        } else {
            ComputeEnrollmentAuthority::Human {
                user_id: seed.user_id,
            }
        };
        let enrolled = enroll_compute_endpoint(
            store.pool(),
            store.authorization(),
            command(&seed, first.clone(), profile),
        )
        .await
        .unwrap()
        .endpoint;
        let mut replacement = command(&seed, first, profile);
        match conflict {
            "compute pool" => {
                replacement.compute_pool_id = Uuid::new_v4();
                sqlx::query!(
                    "INSERT INTO compute_pools (id, lab_id, scope, name, metadata) VALUES ($1, $2, 'lab', 'second', '{}'::jsonb)",
                    replacement.compute_pool_id, seed.lab_id,
                ).execute(store.pool()).await.unwrap();
            }
            "compute identity" => {
                let token_hash = Uuid::new_v4().to_string();
                create_compute_identity(
                    store.pool(),
                    store.authorization(),
                    CreateComputeIdentity {
                        lab_id: seed.lab_id,
                        created_by_user_id: seed.user_id,
                        compute_pool_id: seed.compute_pool_id,
                        name: "second".into(),
                        daemon_enabled: true,
                        allowed_backends: serde_json::json!([]),
                        metadata: serde_json::json!({}),
                        token_hash: token_hash.clone(),
                    },
                )
                .await
                .unwrap();
                replacement.authority =
                    ComputeEnrollmentAuthority::IdentityCredential { token_hash };
            }
            _ => {
                let user_id = Uuid::new_v4();
                test_support::seed_user_with_personal_team(
                    store.pool(),
                    user_id,
                    format!("enrollment-{user_id}@test.local"),
                )
                .await;
                sqlx::query!(
                    "INSERT INTO team_members (id, team_id, user_id, role) VALUES ($1, $2, $3, 'member')",
                    Uuid::new_v4(), seed.team_id, user_id,
                ).execute(store.pool()).await.unwrap();
                sqlx::query!(
                    "INSERT INTO lab_members (id, lab_id, user_id, role) VALUES ($1, $2, $3, 'editor')",
                    Uuid::new_v4(), seed.lab_id, user_id,
                ).execute(store.pool()).await.unwrap();
                replacement.authority = ComputeEnrollmentAuthority::Human { user_id };
            }
        }
        let error = enroll_compute_endpoint(store.pool(), store.authorization(), replacement)
            .await
            .unwrap_err();
        assert!(matches!(error, StoreError::Conflict(_)));
        assert!(
            error.to_string().contains(&format!("different {conflict}")),
            "{error}"
        );
        let retained = sqlx::query!(
            "SELECT compute_pool_id, compute_identity_id, enrolled_by_user_id, connection_generation FROM compute_endpoints WHERE id = $1",
            enrolled.id,
        ).fetch_one(store.pool()).await.unwrap();
        assert_eq!(retained.compute_pool_id, enrolled.compute_pool_id);
        assert_eq!(retained.compute_identity_id, enrolled.compute_identity_id);
        assert_eq!(retained.enrolled_by_user_id, enrolled.enrolled_by_user_id);
        assert_eq!(
            retained.connection_generation,
            enrolled.connection_generation
        );
    }
}
