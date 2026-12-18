use athena_core_control_service::store::{run_context::run_context_summaries, RunListFilter};
use uuid::Uuid;

#[tokio::test]
async fn model_run_context_matches_canonical_run_projection_and_lab_scope() {
    let Some(fixture) = crate::run_engine::test_support::fixture(true).await else {
        return;
    };
    let session_id = Uuid::new_v4();
    let focus = [Uuid::new_v4(), fixture.run_id];
    let summaries = run_context_summaries(fixture.store.pool(), fixture.lab_id, session_id, &focus)
        .await
        .unwrap();
    assert_eq!(summaries.len(), 1);
    let context = &summaries[0];
    let public = fixture
        .store
        .list_run_summaries(RunListFilter {
            principal_user_id: None,
            lab_id: fixture.lab_id,
            experiment_id: None,
            launch_session_id: None,
            statuses: vec![],
            limit: 100,
            offset: 0,
        })
        .await
        .unwrap();
    let public = public
        .runs
        .iter()
        .find(|run| run.run_id == fixture.run_id)
        .unwrap();
    assert_eq!(context.id, public.run_id);
    assert_eq!(context.launch_source, public.launch_source);
    assert_eq!(context.status, public.status);
    assert_eq!(context.failure, public.failure);
    assert_eq!(Some(context.node_count as usize), public.node_count);
    assert_eq!(context.node_count as usize, fixture.plan.execution.len());
    assert!(context.node_count > 0);
    assert!(
        run_context_summaries(fixture.store.pool(), Uuid::new_v4(), session_id, &focus)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(run_context_summaries(
        fixture.store.pool(),
        fixture.lab_id,
        session_id,
        &[Uuid::new_v4()]
    )
    .await
    .unwrap()
    .is_empty());
}

#[tokio::test]
async fn initial_session_construction_rolls_back_with_its_callers_transaction() {
    use athena_core_control_service::store::session_initialization::{
        initialize_session_tx, InitialSession,
    };
    let Some(fixture) = crate::run_engine::test_support::fixture(true).await else {
        return;
    };
    let session_id = Uuid::new_v4();
    let mut tx = fixture.store.pool().begin().await.unwrap();
    initialize_session_tx(
        &mut tx,
        InitialSession {
            created_by_agent_id: None,
            session_id,
            lab_id: fixture.lab_id,
            user_id: fixture.user_id,
            title: "Session",
            visible: true,
            controller: None,
            authoring_compute_pool_id: None,
        },
    )
    .await
    .unwrap();
    let initial = sqlx::query!(
        "SELECT session.title, session.visible, session.controller_run_id, session.controller_node_id, \
         state.user_id, state.authoring_compute_pool_id, state.authoring_pool_version \
         FROM athena_sessions session JOIN session_user_states state ON state.session_id = session.id \
         WHERE session.id = $1", session_id
    ).fetch_one(&mut *tx).await.unwrap();
    assert_eq!(initial.title, "Session");
    assert!(initial.visible);
    assert_eq!(initial.user_id, fixture.user_id);
    assert_eq!(initial.authoring_pool_version, 1);
    assert!(initial.authoring_compute_pool_id.is_none());
    assert!(initial.controller_run_id.is_none());
    assert!(initial.controller_node_id.is_none());
    tx.rollback().await.unwrap();
    let exists = sqlx::query_scalar!(
        "SELECT EXISTS(SELECT 1 FROM athena_sessions WHERE id = $1) AS \"exists!\"",
        session_id
    )
    .fetch_one(fixture.store.pool())
    .await
    .unwrap();
    assert!(!exists);
}
