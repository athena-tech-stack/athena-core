use sqlx::PgPool;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ModelRouteFixture {
    pub(crate) model_id: Uuid,
    pub(crate) model_route_id: Uuid,
    pub(crate) inference_connection_id: Uuid,
}

pub(crate) async fn seed_model_route(
    pool: &PgPool,
    team_id: Uuid,
    adapter: &str,
    model_key: &str,
) -> ModelRouteFixture {
    let fixture = ModelRouteFixture {
        model_id: Uuid::new_v4(),
        model_route_id: Uuid::new_v4(),
        inference_connection_id: Uuid::new_v4(),
    };
    let unique = fixture.model_route_id.simple().to_string();
    sqlx::query!(
        "INSERT INTO models \
             (id, scope, team_id, model_key, name, label, provenance, \
              context_window_tokens, auto_compact_input_tokens, is_active, sort_order) \
         VALUES ($1, 'team', $2, $3, $3, $3, 'test', 100000, 90000, true, 0)",
        fixture.model_id,
        team_id,
        model_key,
    )
    .execute(pool)
    .await
    .expect("seed test model");
    sqlx::query!(
        "INSERT INTO inference_connections \
             (id, scope, team_id, name, endpoint_url, auth_mode, secret_source, is_active) \
         VALUES ($1, 'team', $2, $3, 'https://inference.test/v1', 'none', 'none', true)",
        fixture.inference_connection_id,
        team_id,
        format!("test-inference-{unique}"),
    )
    .execute(pool)
    .await
    .expect("seed test inference connection");
    sqlx::query!(
        "INSERT INTO model_routes \
             (id, model_id, inference_connection_id, adapter, is_active, sort_order) \
         VALUES ($1, $2, $3, $4, true, 0)",
        fixture.model_route_id,
        fixture.model_id,
        fixture.inference_connection_id,
        adapter,
    )
    .execute(pool)
    .await
    .expect("seed test model route");
    fixture
}
