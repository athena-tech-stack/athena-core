use athena_core_control_service::store::session_api_authority::McpReplScope;
use sqlx::PgPool;
use uuid::Uuid;

pub(super) async fn mcp_grant(
    pool: &PgPool,
    user_id: Uuid,
    lab_id: Uuid,
    session_id: Uuid,
) -> McpReplScope {
    let grant_id = Uuid::new_v4();
    let client_id = grant_id.to_string();
    sqlx::query!(
        "INSERT INTO mcp_oauth_clients (id, name, redirect_uris) VALUES ($1, 'test', '[]')",
        client_id
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query!("INSERT INTO mcp_oauth_grants (id,user_id,client_id,resource,scope,redirect_uri,code_hash,code_challenge,code_expires_at,expires_at)
        VALUES ($1,$2,$3,'https://test.example/mcp','athena:tools','https://test.example/redirect',$3,'test',now(),now()+interval '1 hour')",
        grant_id, user_id, client_id).execute(pool).await.unwrap();
    McpReplScope {
        grant_id,
        user_id,
        resource: "https://test.example/mcp".into(),
        lab_id,
        session_id,
    }
}
