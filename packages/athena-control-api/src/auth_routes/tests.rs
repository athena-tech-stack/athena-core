use super::*;
use axum::{
    body::{to_bytes, Body},
    http::{header::CONTENT_TYPE, Request},
};
use sqlx::postgres::PgPoolOptions;
use tower::ServiceExt;

#[test]
fn every_refresh_credential_has_a_unique_identity_and_hash() {
    let auth = AuthConfig {
        secret_key: "refresh-identity-test-secret".to_string(),
        ..AuthConfig::default()
    };
    let user_id = Uuid::new_v4();
    let (first_id, first_token) = issue_refresh_token(&auth, user_id).expect("first token");
    let (second_id, second_token) = issue_refresh_token(&auth, user_id).expect("second token");

    assert_ne!(first_id, second_id);
    assert_ne!(first_token, second_token);
    assert_ne!(hash_token(&first_token), hash_token(&second_token));
}

#[test]
fn registration_email_validation_enforces_syntax_and_bounds() {
    assert_eq!(
        normalize_registration_email(" Person+tag@Example.COM ").unwrap(),
        "person+tag@example.com"
    );
    for invalid in [
        "missing-at.example.com",
        "local@localhost",
        ".local@example.com",
        "local..part@example.com",
        "local@-example.com",
    ] {
        assert!(normalize_registration_email(invalid).is_err(), "{invalid}");
    }
    let oversized = format!("{}@example.com", "a".repeat(245));
    assert!(normalize_registration_email(&oversized).is_err());
}

#[test]
fn auth_return_target_accepts_only_local_routes() {
    for valid in ["/auth/mcp?client_id=client", "/app/labs"] {
        let body = json!({ "return_to": valid });
        assert_eq!(auth_return_to(&body), Some(valid));
    }
    for invalid in [
        "https://attacker.test",
        "//attacker.test/path",
        "/safe\\redirect",
        "/safe\nredirect",
    ] {
        let body = json!({ "return_to": invalid });
        assert_eq!(auth_return_to(&body), None);
    }
}

#[test]
fn registration_display_name_validation_rejects_wrong_types_and_oversized_values() {
    assert_eq!(registration_display_name(&json!({})).unwrap(), None);
    assert_eq!(
        registration_display_name(&json!({ "display_name": "Athena" })).unwrap(),
        Some("Athena")
    );
    assert!(registration_display_name(&json!({ "display_name": 42 })).is_err());
    assert!(registration_display_name(&json!({
        "display_name": "a".repeat(256)
    }))
    .is_err());
}

#[tokio::test]
async fn ordinary_registration_requires_the_local_password_capability() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgresql://athena:athena@127.0.0.1/athena")
        .expect("lazy pool");
    let router = register_routes(
        PgCoreControlStore::new(pool),
        AuthConfig {
            local_password_enabled: false,
            ..AuthConfig::default()
        },
        crate::edition::core_edition(),
        "http://localhost:5173".to_string(),
        crate::config::EmailConfig::default(),
    );
    let response = router
        .oneshot(
            Request::post("/api/auth/register")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "email": "person@example.com",
                        "password": "long-enough-password",
                    })
                    .to_string(),
                ))
                .expect("request"),
        )
        .await
        .expect("response");

    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    assert_eq!(
        serde_json::from_slice::<Value>(&body).expect("json response"),
        json!({
            "failure": {
                "kind": "permission_denied",
                "code": "permission_denied",
                "message": "Local email/password authentication is disabled.",
                "retryable": false,
                "certainty": "known",
            }
        })
    );
}

#[test]
fn generic_auth_email_responses_preserve_the_public_contracts() {
    assert_eq!(
        resend_verification_response().into_response().status(),
        StatusCode::OK
    );
    assert_eq!(
        resend_verification_response().0,
        json!({
            "message": "If that address has an unverified account, a new link is on its way."
        })
    );
    assert_eq!(
        forgot_password_response().into_response().status(),
        StatusCode::OK
    );
    assert_eq!(
        forgot_password_response().0,
        json!({
            "message": "If that address has an account, a reset link is on its way."
        })
    );
}

#[tokio::test]
async fn auth_email_delivery_failures_are_internal_only() {
    for (flow, error) in [
        (
            AuthEmailFlow::RegistrationVerification,
            AuthEmailError::Provider("registration delivery rejected".to_string()),
        ),
        (
            AuthEmailFlow::ResendVerification,
            AuthEmailError::Provider("resend delivery rejected".to_string()),
        ),
        (
            AuthEmailFlow::PasswordReset,
            AuthEmailError::TokenIssuance("token configuration rejected".to_string()),
        ),
    ] {
        deliver_auth_email_best_effort(flow, Uuid::new_v4(), async { Err(error) }).await;
    }
}

#[test]
fn production_session_cookies_are_secure_on_set_and_clear() {
    let auth = AuthConfig {
        secret_key: "cookie-test-secret".to_string(),
        algorithm: jsonwebtoken::Algorithm::HS256,
        secure_cookies: true,
        refresh_token_expire_minutes: 7,
        ..AuthConfig::default()
    };
    let cookie = refresh_cookie(&auth, "refresh");
    assert!(cookie.contains("Max-Age=420"));
    assert!(cookie.ends_with("; Secure"));
    assert!(clear_refresh_cookie(&auth).ends_with("; Secure"));
}

#[test]
fn oidc_provider_projection_matches_the_browser_discriminated_union() {
    assert_eq!(
        config::oidc_provider_projection(&[crate::config::OidcProviderConfig {
            id: "google".to_string(),
            label: "Google".to_string(),
            issuer: "https://accounts.google.com".to_string(),
            client_id: "client".to_string(),
            client_secret: "hidden".to_string(),
            scopes: vec!["openid".to_string()],
            auto_link_verified_email: false,
        }]),
        vec![json!({
            "id": "google",
            "label": "Google",
            "type": "oidc",
            "start_url": "/api/auth/oidc/google/start",
        })]
    );
}

#[test]
fn development_session_cookies_remain_usable_over_http() {
    let auth = AuthConfig {
        secret_key: "cookie-test-secret".to_string(),
        algorithm: jsonwebtoken::Algorithm::HS256,
        secure_cookies: false,
        ..AuthConfig::default()
    };
    assert!(!refresh_cookie(&auth, "refresh").contains("; Secure"));
    assert!(!clear_refresh_cookie(&auth).contains("; Secure"));
}

async fn mock_resend(
    status: StatusCode,
) -> (
    String,
    tokio::sync::mpsc::UnboundedReceiver<(HeaderMap, Value)>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("mock listener");
    let endpoint = format!("http://{}/emails", listener.local_addr().unwrap());
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    let router = Router::new().route(
        "/emails",
        post(
            move |headers: HeaderMap, Json(body): Json<Value>| async move {
                sender.send((headers, body)).expect("capture request");
                (status, Json(json!({ "id": "mock-email-id" })))
            },
        ),
    );
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (endpoint, receiver, server)
}

#[tokio::test]
async fn resend_delivery_posts_authenticated_email_payload() {
    let (endpoint, mut requests, server) = mock_resend(StatusCode::OK).await;
    let email = crate::config::EmailConfig {
        resend_api_key: Some("re_test_only".to_string()),
        from: "Athena <test@example.com>".to_string(),
    };
    send_simple_email_to(
        &email,
        "person@example.com",
        "Verify your Athena email",
        "<p>Verification link</p>",
        &endpoint,
    )
    .await
    .expect("accepted delivery");
    let (headers, body) = requests.try_recv().expect("one delivery request");
    assert_eq!(headers[header::AUTHORIZATION], "Bearer re_test_only");
    assert_eq!(headers[CONTENT_TYPE], "application/json");
    assert_eq!(
        body,
        json!({
            "from": "Athena <test@example.com>",
            "to": ["person@example.com"],
            "subject": "Verify your Athena email",
            "html": "<p>Verification link</p>",
        })
    );
    assert!(requests.try_recv().is_err(), "email is sent once");
    server.abort();
}

#[tokio::test]
async fn resend_rejections_and_outages_are_delivery_errors() {
    for status in [
        StatusCode::UNAUTHORIZED,
        StatusCode::UNPROCESSABLE_ENTITY,
        StatusCode::TOO_MANY_REQUESTS,
        StatusCode::INTERNAL_SERVER_ERROR,
    ] {
        let (endpoint, mut requests, server) = mock_resend(status).await;
        let email = crate::config::EmailConfig {
            resend_api_key: Some("re_test_only".to_string()),
            ..Default::default()
        };
        let result = send_simple_email_to(
            &email,
            "person@example.com",
            "Subject",
            "<p>Hello</p>",
            &endpoint,
        )
        .await;
        assert!(
            matches!(result, Err(AuthEmailError::Provider(_))),
            "{status}: {result:?}"
        );
        requests.try_recv().expect("provider received the request");
        assert!(
            requests.try_recv().is_err(),
            "no duplicate dispatch after rejection"
        );
        server.abort();
    }
}

#[tokio::test]
async fn resend_lost_response_is_a_delivery_error() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/emails", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (connection, _) = listener.accept().await.unwrap();
        drop(connection);
    });
    let email = crate::config::EmailConfig {
        resend_api_key: Some("re_test_only".to_string()),
        ..Default::default()
    };
    let result = send_simple_email_to(
        &email,
        "person@example.com",
        "Subject",
        "<p>Hello</p>",
        &endpoint,
    )
    .await;
    assert!(matches!(result, Err(AuthEmailError::Provider(_))));
    server.await.unwrap();
}

#[tokio::test]
async fn unconfigured_email_does_not_dispatch() {
    send_simple_email_to(
        &crate::config::EmailConfig::default(),
        "person@example.com",
        "Subject",
        "<p>Hello</p>",
        "invalid://must-not-dispatch",
    )
    .await
    .expect("email is optional without a key");
}
