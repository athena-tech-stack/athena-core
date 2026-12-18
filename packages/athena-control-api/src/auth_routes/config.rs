//! Public authentication capability projection for the login surface.

use athena_core_control_service::store::PgCoreControlStore;
use axum::{extract::State, response::Response, routing::get, Json, Router};
use serde_json::{json, Value};

use super::{store_error, AuthConfig};
use crate::edition::EditionExtension;

#[derive(Clone)]
struct AuthConfigState {
    store: PgCoreControlStore,
    edition: EditionExtension,
    auth: AuthConfig,
    oidc_providers: Vec<Value>,
    public_server_url: String,
}

pub fn config_routes(
    store: PgCoreControlStore,
    edition: EditionExtension,
    auth: AuthConfig,
    oidc_providers: &[crate::config::OidcProviderConfig],
    public_server_url: String,
) -> Router {
    Router::new()
        .route("/api/auth/config", get(auth_config))
        .with_state(AuthConfigState {
            store,
            edition,
            auth,
            oidc_providers: oidc_provider_projection(oidc_providers),
            public_server_url,
        })
}

async fn auth_config(State(state): State<AuthConfigState>) -> Result<Json<Value>, Response> {
    let registration_open = state
        .edition
        .limits
        .is_registration_open(state.store.pool())
        .await
        .map_err(store_error)?;
    Ok(Json(auth_config_payload(
        &state.auth,
        &state.oidc_providers,
        &state.public_server_url,
        registration_open,
    )))
}

fn auth_config_payload(
    auth: &AuthConfig,
    oidc_providers: &[Value],
    public_server_url: &str,
    registration_open: bool,
) -> Value {
    json!({
        "local_password_enabled": auth.local_password_enabled,
        "password_reset_enabled": auth.local_password_enabled,
        "email_verification_required": auth.email_verification_required,
        "registration_open": registration_open,
        "oidc_providers": oidc_providers,
        "public_server_url": public_server_url,
    })
}

pub(super) fn oidc_provider_projection(
    providers: &[crate::config::OidcProviderConfig],
) -> Vec<Value> {
    providers
        .iter()
        .map(|provider| {
            json!({
                "id": provider.id,
                "label": provider.label,
                "type": "oidc",
                "start_url": format!("/api/auth/oidc/{}/start", provider.id),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_auth_config_has_one_local_password_capability() {
        let value = auth_config_payload(
            &AuthConfig {
                local_password_enabled: false,
                ..AuthConfig::default()
            },
            &[],
            "https://athena.example.test",
            false,
        );

        assert_eq!(
            value,
            json!({
                "local_password_enabled": false,
                "password_reset_enabled": false,
                "email_verification_required": true,
                "registration_open": false,
                "oidc_providers": [],
                "public_server_url": "https://athena.example.test",
            })
        );
    }
}
