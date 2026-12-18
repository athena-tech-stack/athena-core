//! A delegated kernel can use human SDK operations only for its admitted grant and Session.

use super::AuthConfig;
use crate::ApplicationError;
use athena_core_control_service::store::session_api_authority::McpReplScope;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub(crate) struct McpGrant {
    pub grant_id: Uuid,
    pub resource: String,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind")]
enum Claims {
    #[serde(rename = "mcp_repl")]
    McpRepl {
        exp: i64,
        #[serde(flatten)]
        scope: McpReplScope,
    },
}

const MAX_MCP_REPL_TTL_SECONDS: i64 = 3600;

pub(crate) fn issue(
    auth: &AuthConfig,
    scope: McpReplScope,
    ttl: i64,
) -> Result<String, ApplicationError> {
    if scope.grant_id.is_nil()
        || scope.user_id.is_nil()
        || scope.lab_id.is_nil()
        || scope.session_id.is_nil()
    {
        return Err(ApplicationError::known_invalid(
            "invalid_uuid",
            "claims",
            "MCP REPL JWT claims must be non-nil UUIDs",
        ));
    }
    let ttl = ttl.clamp(1, MAX_MCP_REPL_TTL_SECONDS);
    let claims = Claims::McpRepl {
        exp: (chrono::Utc::now() + chrono::Duration::seconds(ttl)).timestamp(),
        scope,
    };
    auth.encode_token(&claims)
        .map_err(|err| ApplicationError::known_internal(format!("JWT encoding failed: {err}")))
}

pub(crate) async fn authenticate(
    pool: &sqlx::PgPool,
    auth: &AuthConfig,
    token: &str,
) -> Result<Option<McpReplScope>, ApplicationError> {
    if !super::has_jwt_kind(token, "mcp_repl") {
        return Ok(None);
    }
    let Claims::McpRepl { scope, .. } = auth.decode_token::<Claims>(token).map_err(|_| {
        ApplicationError::known_unauthenticated("Invalid or expired MCP kernel token")
    })?;
    scope
        .verify(pool)
        .await
        .map_err(ApplicationError::known_from_store_error)?;
    Ok(Some(scope))
}
