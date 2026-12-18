use athena_control_api::{
    auth::AuthConfig,
    edition::{core_edition, DeploymentLimitsProvider, RegistrationDecision, ResolvedTeamLimits},
    oidc,
};
use athena_core_control_service::store::PgCoreControlStore;
use axum::{
    body::Body,
    extract::{Form, State},
    http::{header, Request, StatusCode},
    routing::{get, post},
    Json, Router,
};
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use serde_json::{json, Value};
use sqlx::{postgres::PgPoolOptions, PgConnection, PgPool};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::Mutex;
use tower::ServiceExt;
use uuid::Uuid;

const TEST_RSA_PRIVATE_KEY: &str = r#"-----BEGIN PRIVATE KEY-----
MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQDs8yi534ZpHXRl
lK205/wGO76qG1j94+baup1V2hmccGHuhF37S394KwQRqBHa2XD/Hlp65Sk10VfU
wDdo6LxyR5LZ1MDlnsMq9JVnEr3CbVAInDNKlrKvcRdThv0AFdks2fZcrgopBip4
4ATjSvzA/GXFWcyDBkkE7JS6mClpD+oV45ytlovEXDRfr8B3O5RMjeKu8WN+csq1
OchGkjwNmVqtROTrG5faDtrPmNMwoLSJPiE9EJxh4YJEHewbNXQol/t2B/iGNV+r
1djue7ndiCs206qGOyX6x8resM55hLOERWmPVcQhIc7kgJrxJ1+1vv049vRibUvt
EM+gqmX7AgMBAAECggEAIvVZC9tLlFSRKK9/1VHon+7OmYBBZ+vo0lp3/gOYhbka
6brDtuCTpOILzqMSR0yPXERZKwqGQvdo0u2s/yBfNSkUJGk8MGR0/PBq3nMoZfgE
t9B7zMRhBntT6rHev9V5XiGmNFRFEXpkZ8L9VZ9pnPtf9HbkMmyJ910EMGdkrKgw
vzWTp/Qb4Drmp2QEJHBhQTSXC9wR/DyaLgfZTGDH1SjZyZfSYhbyVaKuHD/b9ukh
6VX6iSA3Qc8jGhcYGqBk8s/DU1cRP4SoA4C6mVHC8wheaPgPecCN/4K6sS93ZBDP
s59X6beaCietBDvryHz/J3X9LIlh8ECJZWiQxeDlCQKBgQD3v4flaa77f1zuuW2A
1Ykxi4ilGc1bwiHellFtowHeOYt3SrSJ6V2k7wd+ZzuWj/VJTPS9hPRukilyuzH4
w09p9FEp13/bEwBDd5nRZ+kBmL2OwvXd1u9cEzbbS8nSpoot7637fSaipNTiGtSz
PDGsnbCys2gF8/CVYUA2z2jNNwKBgQD0143rK97HJWPpbK5xgEUSrIgo1vU5XuRU
7IW4i2pXQ4c0T7/hlqmu6U6x7Z7dt0chkNroNEOr6u0fJl8XVQakvcaraUA3VBLj
fMlbiK6DS4IN3lC/h+zFiMLxv0XA+sRpBwVs0zWtSYa+qxfLvKuTQdu0VXZm1E19
EUG5xMtvXQKBgExMIPbm6Cut2pnuYynVGU430Zo+6v6CN9oL4wHnvJCKmkffqt/6
DYvYzS8Bbdl9diXf3FNtWbWfr8IUolwhEhjoVAKVyltWa7NbZvSVkq2aM25+3ic2
pTpu9Gru2TXVciKZeLRFo5tdNe54It8b/5RQb/VoyPVkXcgzTgpTL8xbAoGBAKza
sTriUflOkGbvb4h6AknYvJf4ik/iiljaUt2ir4TEC+QGmXTuJQVzeTdshsgI6JLt
7V4Z59yrkpR3RpL2WCZeRLAnMkrddChepNmWeX4ABOU9msxdbe9XSinZ26kOYTO0
3UOjKTYZvqNFrxsLLCZeTHnYDCs0nzA4yqoYIXeRAoGAEoj2fTACoX3LqN7TL0Wh
P8iSdg3iGPLmTL/PL0K5IT98Z0zG1w6X+ACLhkhyhtbzle4WhRjxhAf/2AMoxax0
hR3LKxllp+AozL1o+NhFXIGsi/taxNGfNvUziVaewmNWL4+vrFrOvT5miAczqcOc
d/kQBYzDVK/XI+Q1iZrp7EE=
-----END PRIVATE KEY-----"#;

const TEST_RSA_MODULUS: &str = "7PMoud-GaR10ZZSttOf8Bju-qhtY_ePm2rqdVdoZnHBh7oRd-0t_eCsEEagR2tlw_x5aeuUpNdFX1MA3aOi8ckeS2dTA5Z7DKvSVZxK9wm1QCJwzSpayr3EXU4b9ABXZLNn2XK4KKQYqeOAE40r8wPxlxVnMgwZJBOyUupgpaQ_qFeOcrZaLxFw0X6_AdzuUTI3irvFjfnLKtTnIRpI8DZlarUTk6xuX2g7az5jTMKC0iT4hPRCcYeGCRB3sGzV0KJf7dgf4hjVfq9XY7nu53YgrNtOqhjsl-sfK3rDOeYSzhEVpj1XEISHO5ICa8Sdftb79OPb0Ym1L7RDPoKpl-w";

#[derive(Clone)]
struct MockProvider {
    issuer: String,
    email: String,
    nonce: Arc<Mutex<String>>,
    email_verified: Arc<Mutex<bool>>,
    token_requests: Arc<Mutex<Vec<HashMap<String, String>>>>,
}

async fn discovery(State(provider): State<MockProvider>) -> Json<Value> {
    Json(json!({
        "issuer": provider.issuer,
        "authorization_endpoint": format!("{}/authorize", provider.issuer),
        "token_endpoint": format!("{}/token", provider.issuer),
        "jwks_uri": format!("{}/jwks", provider.issuer),
    }))
}

async fn jwks() -> Json<Value> {
    Json(json!({
        "keys": [{
            "kty": "RSA",
            "use": "sig",
            "alg": "RS256",
            "kid": "test-key",
            "n": TEST_RSA_MODULUS,
            "e": "AQAB",
        }],
    }))
}

async fn token(
    State(provider): State<MockProvider>,
    Form(form): Form<HashMap<String, String>>,
) -> Json<Value> {
    provider.token_requests.lock().await.push(form);
    let now = chrono::Utc::now().timestamp();
    let nonce = provider.nonce.lock().await.clone();
    let email_verified = *provider.email_verified.lock().await;
    let mut header = Header::new(Algorithm::RS256);
    header.kid = Some("test-key".to_string());
    let id_token = encode(
        &header,
        &json!({
            "iss": provider.issuer,
            "sub": "provider-subject-1",
            "aud": "athena-test-client",
            "exp": now + 300,
            "iat": now,
            "nonce": nonce,
            "email": provider.email,
            "email_verified": email_verified,
        }),
        &EncodingKey::from_rsa_pem(TEST_RSA_PRIVATE_KEY.as_bytes()).expect("test RSA key"),
    )
    .expect("sign test ID token");
    Json(json!({"token_type": "Bearer", "id_token": id_token}))
}

struct StartedFlow {
    state: String,
    nonce: String,
    cookie: String,
}

async fn start_flow(router: &Router, return_to: &str) -> StartedFlow {
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("return_to", return_to)
        .finish();
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/auth/oidc/mock/start?{query}"))
                .body(Body::empty())
                .expect("OIDC start request"),
        )
        .await
        .expect("OIDC start response");
    assert_eq!(response.status(), StatusCode::TEMPORARY_REDIRECT);
    let location = response
        .headers()
        .get(header::LOCATION)
        .expect("authorization redirect")
        .to_str()
        .expect("authorization URL");
    let authorize = url::Url::parse(location).expect("authorization URL parses");
    let params: HashMap<String, String> = authorize.query_pairs().into_owned().collect();
    assert_eq!(
        params.get("client_id").map(String::as_str),
        Some("athena-test-client")
    );
    assert_eq!(
        params.get("redirect_uri").map(String::as_str),
        Some("https://api.example.test/api/auth/oidc/mock/callback")
    );
    let state = params.get("state").expect("state parameter").clone();
    let nonce = params.get("nonce").expect("nonce parameter").clone();
    let cookie = response
        .headers()
        .get(header::SET_COOKIE)
        .expect("state cookie")
        .to_str()
        .expect("state cookie value")
        .split(';')
        .next()
        .expect("state cookie pair")
        .to_string();
    assert_eq!(cookie, format!("athena_oidc_state={state}"));
    StartedFlow {
        state,
        nonce,
        cookie,
    }
}

async fn callback(router: &Router, flow: &StartedFlow, cookie: &str) -> axum::response::Response {
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("code", "authorization-code")
        .append_pair("state", &flow.state)
        .finish();
    router
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/auth/oidc/mock/callback?{query}"))
                .header(header::COOKIE, cookie)
                .body(Body::empty())
                .expect("OIDC callback request"),
        )
        .await
        .expect("OIDC callback response")
}

fn redirect_location(response: &axum::response::Response) -> &str {
    response
        .headers()
        .get(header::LOCATION)
        .expect("redirect location")
        .to_str()
        .expect("redirect location text")
}

struct ConnectionRegistrationLimits;

#[tonic::async_trait]
impl DeploymentLimitsProvider for ConnectionRegistrationLimits {
    async fn default_team_limits(
        &self,
        _pool: &PgPool,
    ) -> Result<ResolvedTeamLimits, athena_core_control_service::store::StoreError> {
        Ok(ResolvedTeamLimits::core_defaults())
    }

    async fn check_registration(
        &self,
        connection: &mut PgConnection,
        _email: &str,
    ) -> Result<RegistrationDecision, athena_core_control_service::store::StoreError> {
        sqlx::query_scalar!("SELECT 1")
            .fetch_one(connection)
            .await
            .expect("registration admission uses the held OIDC connection");
        Ok(RegistrationDecision {
            allowed: true,
            reason: String::new(),
        })
    }
}

#[tokio::test]
async fn oidc_callback_enforces_state_nonce_and_verified_identity_before_issuing_session() {
    let Ok(database_url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    // The policy below executes SQL while the callback holds its transaction.
    // One connection proves admission uses that same transaction connection.
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&database_url)
        .await
        .expect("connect OIDC test database");
    let email = format!("oidc-{}@example.test", Uuid::new_v4().simple());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock OIDC provider");
    let issuer = format!(
        "http://{}",
        listener.local_addr().expect("provider address")
    );
    let provider = MockProvider {
        issuer: issuer.clone(),
        email: email.clone(),
        nonce: Arc::new(Mutex::new(String::new())),
        email_verified: Arc::new(Mutex::new(true)),
        token_requests: Arc::new(Mutex::new(Vec::new())),
    };
    let provider_app = Router::new()
        .route("/.well-known/openid-configuration", get(discovery))
        .route("/token", post(token))
        .route("/jwks", get(jwks))
        .with_state(provider.clone());
    let provider_server = tokio::spawn(async move {
        axum::serve(listener, provider_app)
            .await
            .expect("serve mock OIDC provider");
    });

    let mut edition = core_edition();
    edition.limits = Arc::new(ConnectionRegistrationLimits);
    let router = oidc::routes(
        PgCoreControlStore::new(pool.clone()),
        AuthConfig::default(),
        edition,
        oidc::OidcRouteConfig::new(
            vec![athena_control_api::config::OidcProviderConfig {
                id: "mock".to_string(),
                label: "Mock OIDC".to_string(),
                issuer: issuer.clone(),
                client_id: "athena-test-client".to_string(),
                client_secret: "athena-test-secret".to_string(),
                scopes: vec![
                    "openid".to_string(),
                    "email".to_string(),
                    "profile".to_string(),
                ],
                auto_link_verified_email: false,
            }],
            "https://app.example.test",
            "https://api.example.test",
        ),
    );

    let mismatched_cookie = start_flow(&router, "/runs").await;
    let response = callback(&router, &mismatched_cookie, "athena_oidc_state=wrong").await;
    assert_eq!(response.status(), StatusCode::TEMPORARY_REDIRECT);
    assert!(redirect_location(&response).contains("auth_error=oidc_invalid_state"));
    assert!(provider.token_requests.lock().await.is_empty());

    let wrong_nonce = start_flow(&router, "/runs").await;
    *provider.nonce.lock().await = "wrong-nonce".to_string();
    let response = callback(&router, &wrong_nonce, &wrong_nonce.cookie).await;
    assert!(redirect_location(&response).contains("auth_error=oidc_invalid_state"));
    let user_count = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM users WHERE email = $1",
        &email,
    )
    .fetch_one(&pool)
    .await
    .expect("count users after nonce rejection");
    assert_eq!(user_count, 0);

    let unverified = start_flow(&router, "/runs").await;
    *provider.nonce.lock().await = unverified.nonce.clone();
    *provider.email_verified.lock().await = false;
    let response = callback(&router, &unverified, &unverified.cookie).await;
    assert!(redirect_location(&response).contains("auth_error=oidc_email_unverified"));
    let user_count = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM users WHERE email = $1",
        &email,
    )
    .fetch_one(&pool)
    .await
    .expect("count users after unverified email rejection");
    assert_eq!(user_count, 0);

    let valid = start_flow(&router, "/runs?tab=mine").await;
    *provider.nonce.lock().await = valid.nonce.clone();
    *provider.email_verified.lock().await = true;
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        callback(&router, &valid, &valid.cookie),
    )
    .await
    .expect("OIDC registration must not require a second pool checkout");
    assert_eq!(response.status(), StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(
        redirect_location(&response),
        "https://app.example.test/runs?tab=mine"
    );
    let cookies: Vec<&str> = response
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|value| value.to_str().expect("session cookie"))
        .collect();
    assert!(cookies
        .iter()
        .any(|cookie| cookie.starts_with("refresh_token=")));
    assert!(cookies
        .iter()
        .any(|cookie| cookie.starts_with("athena_oidc_state=;") && cookie.contains("Max-Age=0")));

    let user = sqlx::query!(
        "SELECT id, display_name, email_verified FROM users WHERE email = $1",
        &email,
    )
    .fetch_one(&pool)
    .await
    .expect("persisted OIDC user");
    assert_eq!(user.display_name, None);
    assert!(user.email_verified);
    let identity = sqlx::query!(
        "SELECT provider_id, issuer, subject, email_verified FROM identity_links WHERE user_id = $1",
        user.id,
    )
    .fetch_one(&pool)
    .await
    .expect("persisted OIDC identity");
    assert_eq!(identity.provider_id, "mock");
    assert_eq!(identity.issuer, provider.issuer);
    assert_eq!(identity.subject, "provider-subject-1");
    assert!(identity.email_verified);
    let active_refresh = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM refresh_tokens \
         WHERE user_id = $1 AND revoked_at IS NULL",
        user.id,
    )
    .fetch_one(&pool)
    .await
    .expect("persisted browser refresh session");
    assert_eq!(active_refresh, 1);
    let personal_teams = sqlx::query_scalar!(
        "SELECT count(*) AS \"count!\" FROM users u \
         JOIN team_members tm ON tm.team_id = u.personal_team_id AND tm.user_id = u.id \
         WHERE u.id = $1",
        user.id,
    )
    .fetch_one(&pool)
    .await
    .expect("persisted personal team");
    assert_eq!(personal_teams, 1);

    let requests = provider.token_requests.lock().await;
    assert_eq!(requests.len(), 3);
    for request in requests.iter() {
        assert_eq!(
            request.get("grant_type").map(String::as_str),
            Some("authorization_code")
        );
        assert_eq!(
            request.get("client_id").map(String::as_str),
            Some("athena-test-client")
        );
        assert_eq!(
            request.get("redirect_uri").map(String::as_str),
            Some("https://api.example.test/api/auth/oidc/mock/callback")
        );
    }
    drop(requests);

    sqlx::query!("DELETE FROM users WHERE id = $1", user.id)
        .execute(&pool)
        .await
        .expect("clean OIDC fixture");
    provider_server.abort();
}
