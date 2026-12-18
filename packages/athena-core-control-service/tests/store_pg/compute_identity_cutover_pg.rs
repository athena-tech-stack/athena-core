use super::*;
use athena_core_control_service::store::compute_identities::{
    create_compute_identity, list_compute_identities, require_identity_use,
    revoke_compute_identity, rotate_compute_identity_token, CreateComputeIdentity,
};

async fn identity_endpoint(store: &PgCoreControlStore, seed: &Seed) {
    let identity = create_compute_identity(
        store.pool(),
        store.authorization(),
        CreateComputeIdentity {
            lab_id: seed.lab_id,
            created_by_user_id: seed.user_id,
            compute_pool_id: seed.compute_pool_id,
            name: "private-dispatch".into(),
            daemon_enabled: true,
            allowed_backends: serde_json::json!([]),
            metadata: serde_json::json!({}),
            token_hash: Uuid::new_v4().to_string(),
        },
    )
    .await
    .unwrap();
    sqlx::query!("UPDATE compute_endpoints SET compute_identity_id = $2, enrolled_by_user_id = NULL WHERE id = $1",
        seed.compute_endpoint_id, identity.identity.id).execute(store.pool()).await.unwrap();
    require_identity_use(store.pool(), store.authorization(), identity.identity.id)
        .await
        .unwrap();
}

#[tokio::test]
async fn identity_dispatch_rechecks_membership_after_poll_admission() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    require_explicit_lab_membership(&store, &seed).await;
    let (_, attempt_id) = placed_attempt(&store, &seed).await;
    identity_endpoint(&store, &seed).await;
    // The poll-time check above succeeded. Removal now wins before durable admission.
    let mut removal = store.pool().begin().await.unwrap();
    sqlx::query!(
        "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
        seed.lab_id,
        seed.user_id
    )
    .execute(&mut *removal)
    .await
    .unwrap();
    let name = format!("identity-dispatch-{}", Uuid::new_v4());
    let claimant = PgCoreControlStore::new(connect_named_pool(&name).await);
    let claim = dispatch_claim("revoked-owner", &seed);
    let task = tokio::spawn(async move {
        claimant
            .claim_attempt_dispatch(&request_id("revoked-owner"), attempt_id, claim)
            .await
    });
    wait_for_database_lock(store.pool(), &name).await;
    removal.commit().await.unwrap();
    let error = timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(error, StoreError::Forbidden(_)));
    let attempt = store.get_attempt(attempt_id).await.unwrap();
    assert_eq!(attempt.status, AttemptStatus::PendingPlacement);
    assert!(attempt.dispatch_id.is_none());
}

#[tokio::test]
async fn identity_dispatch_holds_membership_until_commit_and_fences_replay() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    require_explicit_lab_membership(&store, &seed).await;
    let (_, attempt_id) = placed_attempt(&store, &seed).await;
    identity_endpoint(&store, &seed).await;
    let mut endpoint_lock = store.pool().begin().await.unwrap();
    sqlx::query!(
        "SELECT id FROM compute_endpoints WHERE id = $1 FOR UPDATE",
        seed.compute_endpoint_id
    )
    .fetch_one(&mut *endpoint_lock)
    .await
    .unwrap();
    let claim_name = format!("identity-claim-{}", Uuid::new_v4());
    let claimant = PgCoreControlStore::new(connect_named_pool(&claim_name).await);
    let claim = dispatch_claim("authorized-owner", &seed);
    let replay = claim.clone();
    let request = request_id("authorized-owner");
    let replay_request = request.clone();
    let claim_task = tokio::spawn(async move {
        claimant
            .claim_attempt_dispatch(&request, attempt_id, claim)
            .await
    });
    // The claim holds membership authorization while waiting for the endpoint.
    wait_for_database_lock(store.pool(), &claim_name).await;
    let removal_name = format!("identity-removal-{}", Uuid::new_v4());
    let remover = connect_named_pool(&removal_name).await;
    let removal_task = tokio::spawn(async move {
        sqlx::query!(
            "DELETE FROM lab_members WHERE lab_id = $1 AND user_id = $2",
            seed.lab_id,
            seed.user_id
        )
        .execute(&remover)
        .await
        .unwrap();
    });
    wait_for_database_lock(store.pool(), &removal_name).await;
    endpoint_lock.commit().await.unwrap();
    timeout(Duration::from_secs(5), claim_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(5), removal_task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        store.get_attempt(attempt_id).await.unwrap().status,
        AttemptStatus::Dispatched
    );
    let error = store
        .claim_attempt_dispatch(&replay_request, attempt_id, replay)
        .await
        .unwrap_err();
    assert!(
        matches!(error, StoreError::Forbidden(_)),
        "replay cannot bypass owner access loss"
    );
}

#[derive(Debug, Default)]
struct CountingPolicy(std::sync::atomic::AtomicUsize);
impl athena_core_control::RolePolicyEvaluator for CountingPolicy {
    fn policy_revision(&self) -> &str {
        athena_core_control::BUILTIN_ROLE_POLICY_REVISION
    }
    fn evaluate(
        &self,
        request: &athena_core_control::RolePolicyRequest,
    ) -> Result<
        athena_core_control::AuthorizationDecision,
        athena_core_control::PolicyEvaluationError,
    > {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        athena_core_control::RolePolicyEvaluator::evaluate(
            &athena_core_control::BuiltInRolePolicy,
            request,
        )
    }
}

#[tokio::test]
async fn identity_permissions_are_returned_by_authorized_operations_without_per_row_policy_reads() {
    let Some(store) = connect_store().await else {
        return;
    };
    let seed = seed(store.pool()).await;
    let policy = std::sync::Arc::new(CountingPolicy::default());
    let authorization =
        athena_core_control_service::store::authorization::AuthorizationService::new(
            policy.clone(),
        );
    let mut identity_id = Uuid::nil();
    for index in 0..4 {
        policy.0.store(0, std::sync::atomic::Ordering::SeqCst);
        let result = create_compute_identity(
            store.pool(),
            &authorization,
            CreateComputeIdentity {
                lab_id: seed.lab_id,
                created_by_user_id: seed.user_id,
                compute_pool_id: seed.compute_pool_id,
                name: format!("private-{index}"),
                daemon_enabled: true,
                allowed_backends: serde_json::json!([]),
                metadata: serde_json::json!({}),
                token_hash: Uuid::new_v4().to_string(),
            },
        )
        .await
        .unwrap();
        assert!(result.permissions.can_rotate_token && result.permissions.can_revoke);
        assert_eq!(policy.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        identity_id = result.identity.id;
    }
    policy.0.store(0, std::sync::atomic::Ordering::SeqCst);
    let listed = list_compute_identities(
        store.pool(),
        &authorization,
        seed.lab_id,
        seed.user_id,
        false,
    )
    .await
    .unwrap();
    assert_eq!(listed.identities.len(), 4);
    assert!(listed.permissions.can_create_identity);
    assert!(listed
        .identities
        .iter()
        .all(|result| result.permissions.can_rotate_token));
    assert_eq!(
        policy.0.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "one View/Manage decision pair for the collection"
    );
    let rotated = rotate_compute_identity_token(
        store.pool(),
        &authorization,
        seed.lab_id,
        seed.user_id,
        identity_id,
        Uuid::new_v4().to_string(),
    )
    .await
    .unwrap();
    assert!(rotated.permissions.can_rotate_token);
    let revoked = revoke_compute_identity(
        store.pool(),
        &authorization,
        seed.lab_id,
        seed.user_id,
        identity_id,
    )
    .await
    .unwrap();
    assert!(!revoked.permissions.can_rotate_token && !revoked.permissions.can_revoke);
}
