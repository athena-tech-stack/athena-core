use super::*;

#[test]
fn explicit_blank_settings_do_not_select_defaults() {
    for name in [
        "ENVIRONMENT",
        "RUST_LOG",
        "DB_POOL_SIZE",
        "ATHENA_RUNTIME_WORKER_REQUIRED",
        "ATHENA_WEB_SEARCH_PROVIDER",
        "ATHENA_WORKER_GRPC_BIND_ADDR",
        "ATHENA_CONTROL_API_SECRET_KEY",
        "MANAGED_ARTIFACT_STORE_S3_REGION",
        "MANAGED_ARTIFACT_STORE_S3_PREFIX",
        "MANAGED_ARTIFACT_STORE_S3_FORCE_PATH_STYLE",
    ] {
        let mut values = base_values();
        values.insert(name.to_owned(), " ".to_owned());
        let error = CoreConfig::from_values(&values)
            .err()
            .expect("blank setting must fail")
            .to_string();
        assert!(error.contains(name), "{name}: {error}");
    }
}

#[test]
fn explicit_intervals_below_the_supported_minimum_fail() {
    for (name, value) in [
        ("ATHENA_USAGE_RECOVERY_INTERVAL_SECONDS", "4"),
        ("SESSION_STREAM_EVENT_RETENTION_SECONDS", "59"),
        ("ATHENA_IMAGE_BUILD_RECOVERY_SECONDS", "899"),
    ] {
        let mut values = base_values();
        values.insert(name.to_owned(), value.to_owned());
        assert!(CoreConfig::from_values(&values)
            .err()
            .expect("invalid interval must fail")
            .to_string()
            .contains(name));
    }
}

#[test]
fn logging_and_readiness_follow_declared_configuration() {
    let mut values = base_values();
    values.insert("DEBUG".into(), "true".into());
    let config = CoreConfig::from_values(&values).unwrap();
    assert_eq!(
        config.logging.filter_directive,
        defaults::value::<String>("RUST_LOG")
    );
    assert_eq!(
        config.runtime_worker_required,
        defaults::value::<bool>("ATHENA_RUNTIME_WORKER_REQUIRED")
    );
    values.insert("RUST_LOG".into(), "warn".into());
    values.insert("ATHENA_RUNTIME_WORKER_REQUIRED".into(), "false".into());
    let config = CoreConfig::from_values(&values).unwrap();
    assert_eq!(config.logging.filter_directive, "warn");
    assert!(!config.runtime_worker_required);
}

#[test]
fn oidc_rejects_supplied_values_with_wrong_types() {
    let base = serde_json::json!({"id":"test", "label":"Test", "issuer":"https://login.example.test", "client_id":"client", "client_secret":"secret"});
    for (name, value) in [
        ("auto_link_verified_email", serde_json::json!("false")),
        ("scopes", serde_json::json!(["openid", 7])),
    ] {
        let mut provider = base.clone();
        provider[name] = value;
        assert!(parse_oidc_providers(Some(&serde_json::json!([provider]).to_string())).is_err());
    }
    let defaults = parse_oidc_providers(Some(&serde_json::json!([base]).to_string())).unwrap();
    assert_eq!(defaults[0].scopes, super::defaults::oidc_provider().scopes);
    assert_eq!(
        defaults[0].auto_link_verified_email,
        super::defaults::oidc_provider().auto_link_verified_email
    );
}

#[test]
fn embedded_defaults_and_explicit_environment_use_the_same_values() {
    let mut source: serde_json::Value =
        serde_json::from_str(include_str!("../../config/defaults.json")).unwrap();
    source.as_object_mut().unwrap().remove("oidc_provider");
    source.as_object_mut().unwrap().remove("inputs");
    let groups: HashMap<String, HashMap<String, String>> = serde_json::from_value(source).unwrap();
    assert_eq!(
        groups["core"]
            .keys()
            .map(String::as_str)
            .filter(|name| name.starts_with("ATHENA_CORE_"))
            .collect::<HashSet<_>>(),
        crate::edition::CORE_DEPLOYMENT_LIMIT_ENV_NAMES
            .into_iter()
            .collect::<HashSet<_>>(),
    );
    let mut explicit = groups["shared"].clone();
    explicit.extend(base_values());
    let config = CoreConfig::from_values(&explicit).expect("explicit defaults must validate");
    let implicit =
        CoreConfig::from_values(&base_values()).expect("implicit defaults must validate");
    assert_eq!(config.runtime, implicit.runtime);
    assert_eq!(config.runtime, RuntimeConfig::default());
    assert_eq!(config.auth, implicit.auth);
    assert_eq!(config.run_engine, implicit.run_engine);
    assert_eq!(config.db_max_connections, implicit.db_max_connections);
    assert_eq!(config.web_search.timeout, implicit.web_search.timeout);
    assert_eq!(config.frontend_url, implicit.frontend_url);

    let explicit_limits = crate::edition::parse_core_deployment_limits(
        &|name| groups["core"].get(name).cloned(),
        Environment::Production,
    )
    .expect("all embedded Core defaults must pass production validation");
    assert_eq!(
        explicit_limits,
        crate::edition::ResolvedTeamLimits::core_defaults()
    );
}

fn base_values() -> HashMap<String, String> {
    HashMap::from([
        ("ENVIRONMENT".to_string(), "development".to_string()),
        (
            "MANAGED_ARTIFACT_STORE_PROVIDER".to_string(),
            "s3".to_string(),
        ),
        (
            "MANAGED_ARTIFACT_STORE_S3_BUCKET".to_string(),
            "athena-test".to_string(),
        ),
        (
            "ATHENA_CREDENTIAL_KEY".to_string(),
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_string(),
        ),
    ])
}

fn production_values(bind_addr: &str) -> HashMap<String, String> {
    let mut values = base_values();
    values.extend([
        ("ENVIRONMENT".to_string(), "production".to_string()),
        (
            "ATHENA_KUBERNETES_MATERIALIZER_IMAGE".to_string(),
            format!("example.test/worker@sha256:{}", "a".repeat(64)),
        ),
        (
            "ATHENA_CONTROL_API_BIND_ADDR".to_string(),
            bind_addr.to_string(),
        ),
        (
            "ATHENA_EDGE_BIND_ADDR".to_string(),
            "0.0.0.0:8000".to_string(),
        ),
        (
            "DATABASE_URL".to_string(),
            "postgresql://athena@localhost/athena".to_string(),
        ),
        (
            "ATHENA_CONTROL_API_SECRET_KEY".to_string(),
            "production-test-secret-key-at-least-32-bytes".to_string(),
        ),
        (
            "CORS_ORIGINS".to_string(),
            "https://app.example.test".to_string(),
        ),
        (
            "FRONTEND_URL".to_string(),
            "https://app.example.test".to_string(),
        ),
        (
            "SERVER_PUBLIC_URL".to_string(),
            "https://api.example.test".to_string(),
        ),
        (
            "ATHENA_INSPECTOR_ORIGIN".to_string(),
            "https://inspectors.example.test".to_string(),
        ),
        ("RESEND_API_KEY".to_string(), "re_test".to_string()),
    ]);
    values
}

#[test]
fn credential_key_is_required_in_every_environment() {
    for environment in ["development", "production"] {
        let mut values = if environment == "production" {
            production_values("127.0.0.1:50100")
        } else {
            base_values()
        };
        values.remove("ATHENA_CREDENTIAL_KEY");

        let error = CoreConfig::from_values(&values)
            .err()
            .unwrap_or_else(|| panic!("{environment} accepted a missing credential key"))
            .to_string();
        assert!(error.contains("ATHENA_CREDENTIAL_KEY is required"));
    }
}

#[test]
fn credential_key_must_be_valid() {
    let mut values = base_values();
    values.insert("ATHENA_CREDENTIAL_KEY".to_string(), "invalid".to_string());

    let error = CoreConfig::from_values(&values)
        .err()
        .expect("invalid credential key must fail")
        .to_string();
    assert!(error.contains("invalid credential encryption key"));
}

#[test]
fn runtime_worker_gateway_accepts_ipv4_and_ipv6_loopback() {
    for address in ["127.0.0.1:50061", "127.42.0.7:6000", "[::1]:50061"] {
        let mut values = base_values();
        values.insert(
            "ATHENA_WORKER_GRPC_BIND_ADDR".to_string(),
            address.to_string(),
        );
        let config = CoreConfig::from_values(&values).expect("loopback worker gateway");
        assert!(config.worker_grpc_bind_addr.ip().is_loopback());
    }
}

#[test]
fn platform_materializer_image_is_optional_and_exact_when_configured() {
    let defaults = CoreConfig::from_values(&base_values()).expect("development defaults");
    assert_eq!(
        defaults.platform_execution_images.kubernetes_materializer(),
        None
    );
    assert!(!defaults.platform_execution_images.supports_kubernetes());

    let exact = format!(
        "ghcr.io/athena-tech-stack/athena-compute@sha256:{}",
        "a".repeat(64)
    );
    let mut values = base_values();
    values.insert(
        "ATHENA_KUBERNETES_MATERIALIZER_IMAGE".to_string(),
        exact.clone(),
    );
    let configured = CoreConfig::from_values(&values).expect("exact materializer image");
    assert_eq!(
        configured
            .platform_execution_images
            .kubernetes_materializer(),
        Some(exact.as_str())
    );
    assert!(configured.platform_execution_images.supports_kubernetes());

    for invalid in [
        "ghcr.io/athena-tech-stack/athena-compute:latest".to_string(),
        format!(
            "ghcr.io/athena-tech-stack/athena-compute@sha256:{}",
            "a".repeat(63)
        ),
        format!(
            "ghcr.io/athena-tech-stack/athena-compute@sha256:{}",
            "A".repeat(64)
        ),
    ] {
        values.insert("ATHENA_KUBERNETES_MATERIALIZER_IMAGE".to_string(), invalid);
        let error = CoreConfig::from_values(&values)
            .err()
            .expect("noncanonical materializer image must fail")
            .to_string();
        assert!(error.contains("ATHENA_KUBERNETES_MATERIALIZER_IMAGE"));
    }
}

#[test]
fn runtime_worker_gateway_rejects_non_loopback_in_every_environment() {
    for environment in ["development", "production"] {
        for address in [
            "0.0.0.0:50061",
            "[::]:50061",
            "10.0.0.5:50061",
            "192.0.2.5:50061",
            "[2001:db8::5]:50061",
        ] {
            let mut values = if environment == "production" {
                production_values("127.0.0.1:50100")
            } else {
                base_values()
            };
            values.insert("ENVIRONMENT".to_string(), environment.to_string());
            values.insert(
                "ATHENA_WORKER_GRPC_BIND_ADDR".to_string(),
                address.to_string(),
            );
            let error = CoreConfig::from_values(&values)
                .err()
                .unwrap_or_else(|| panic!("{environment} accepted {address}"))
                .to_string();
            assert!(error.contains("local-only"), "unexpected error: {error}");
        }
    }
}

#[test]
fn runtime_worker_token_does_not_authorize_remote_binding() {
    let mut values = production_values("127.0.0.1:50100");
    values.insert(
        "ATHENA_WORKER_GRPC_BIND_ADDR".to_string(),
        "10.0.0.5:50061".to_string(),
    );
    values.insert("ATHENA_WORKER_TOKEN".to_string(), "secret".to_string());
    let error = CoreConfig::from_values(&values)
        .err()
        .expect("token must not authorize a remote worker gateway")
        .to_string();
    assert!(error.contains("local-only"));
}

#[test]
fn runtime_worker_gateway_rejects_unusable_addresses() {
    for address in [
        "localhost:50061",
        "unix:///tmp/athena-worker.sock",
        "127.0.0.1:0",
        "[::1]:0",
    ] {
        let mut values = base_values();
        values.insert(
            "ATHENA_WORKER_GRPC_BIND_ADDR".to_string(),
            address.to_string(),
        );
        let error = CoreConfig::from_values(&values)
            .err()
            .unwrap_or_else(|| panic!("accepted unusable gateway address: {address}"))
            .to_string();
        assert!(error.contains("ATHENA_WORKER_GRPC_BIND_ADDR"));
    }
}

#[test]
fn cors_origins_accept_json_and_comma_forms() {
    assert_eq!(
        parse_cors_origins(r#"["https://one.test","https://two.test"]"#).unwrap(),
        vec!["https://one.test", "https://two.test"]
    );
    assert_eq!(
        parse_cors_origins("'https://one.test', https://two.test").unwrap(),
        vec!["https://one.test", "https://two.test"]
    );
}

#[test]
fn transcript_capacity_is_independent_of_database_pool_size() {
    let mut values = base_values();
    values.extend([
        (
            "ATHENA_SESSION_TRANSCRIPT_CAPACITY_PER_REPLICA".to_string(),
            "100".to_string(),
        ),
        ("DB_POOL_SIZE".to_string(), "10".to_string()),
        ("DB_MAX_OVERFLOW".to_string(), "0".to_string()),
    ]);
    let config = CoreConfig::from_values(&values).expect("durable claims do not pin connections");
    assert_eq!(config.runtime.transcript_capacity_per_replica, 100);
    assert_eq!(config.db_max_connections, 10);
}

#[test]
fn session_tool_capacity_is_a_positive_per_replica_limit() {
    let defaults = CoreConfig::from_values(&base_values()).expect("runtime defaults");
    assert_eq!(defaults.runtime.session_tool_execution_capacity, 256);

    let mut values = base_values();
    values.insert(
        "ATHENA_SESSION_TOOL_EXECUTION_CAPACITY".to_string(),
        "512".to_string(),
    );
    let configured = CoreConfig::from_values(&values).expect("valid tool capacity");
    assert_eq!(configured.runtime.session_tool_execution_capacity, 512);

    values.insert(
        "ATHENA_SESSION_TOOL_EXECUTION_CAPACITY".to_string(),
        "0".to_string(),
    );
    assert!(CoreConfig::from_values(&values).is_err());
}

#[test]
fn transcript_scheduler_uses_canonical_configuration() {
    let mut values = base_values();
    values.extend([
        (
            "ATHENA_SESSION_MAX_CONCURRENT_TRANSCRIPTS".to_string(),
            "7".to_string(),
        ),
        (
            "ATHENA_SESSION_TURN_SCHEDULER_INTERVAL_MS".to_string(),
            "275".to_string(),
        ),
    ]);
    let config = CoreConfig::from_values(&values).expect("valid transcript scheduler settings");
    assert_eq!(config.runtime.transcript_capacity_per_replica, 100);
    assert_eq!(
        config.runtime.transcript_scheduler_interval,
        Duration::from_millis(275)
    );
}

#[test]
fn transcript_claim_heartbeat_must_fit_inside_lease() {
    let mut values = base_values();
    values.extend([
        (
            "ATHENA_SESSION_TRANSCRIPT_CLAIM_TTL_SECONDS".to_string(),
            "30".to_string(),
        ),
        (
            "ATHENA_SESSION_TRANSCRIPT_CLAIM_HEARTBEAT_SECONDS".to_string(),
            "30".to_string(),
        ),
    ]);
    let error = CoreConfig::from_values(&values)
        .err()
        .expect("heartbeat equal to lease must fail")
        .to_string();
    assert!(error.contains("CLAIM_HEARTBEAT_SECONDS"));
}

#[test]
fn interactive_connection_capacity_is_deployment_scoped() {
    let mut values = base_values();
    values.insert(
        "ATHENA_INTERACTIVE_CONNECTION_CAPACITY".to_string(),
        "12000".to_string(),
    );
    let config = CoreConfig::from_values(&values).expect("valid deployment capacity");
    assert_eq!(config.runtime.interactive_connection_capacity, 12_000);
}

#[test]
fn configured_public_urls_must_be_http_origins() {
    for (name, value) in [
        ("FRONTEND_URL", "frontend.example.test"),
        ("SERVER_PUBLIC_URL", "ftp://api.example.test"),
        ("FRONTEND_URL", "https://user@example.test"),
        ("SERVER_PUBLIC_URL", "https://api.example.test/base"),
        ("FRONTEND_URL", "https://app.example.test?tenant=one"),
        (
            "ATHENA_INSPECTOR_ORIGIN",
            "https://inspectors.example.test/path",
        ),
    ] {
        let mut values = base_values();
        values.insert(name.to_string(), value.to_string());
        let error = CoreConfig::from_values(&values)
            .err()
            .unwrap_or_else(|| panic!("{name}={value} should be rejected"))
            .to_string();
        assert!(error.contains(name), "unexpected error: {error}");
    }

    let mut values = base_values();
    values.insert(
        "CORS_ORIGINS".to_string(),
        "http://localhost:3000, https://app.example.test/path".to_string(),
    );
    let error = CoreConfig::from_values(&values)
        .err()
        .expect("CORS path origin should be rejected")
        .to_string();
    assert!(error.contains("CORS_ORIGINS"));
    assert!(error.contains("scheme, host, and optional port"));
}

#[test]
fn development_accepts_http_origins_and_production_requires_https() {
    let mut development = base_values();
    development.extend([
        (
            "FRONTEND_URL".to_string(),
            "http://localhost:3000/athena".to_string(),
        ),
        (
            "SERVER_PUBLIC_URL".to_string(),
            "http://127.0.0.1:8000".to_string(),
        ),
        (
            "CORS_ORIGINS".to_string(),
            "http://localhost:5173".to_string(),
        ),
        (
            "ATHENA_INSPECTOR_ORIGIN".to_string(),
            "http://localhost:8000".to_string(),
        ),
    ]);
    let development =
        CoreConfig::from_values(&development).expect("development HTTP URL configuration");
    assert_eq!(development.frontend_url, "http://localhost:3000/athena");
    assert_eq!(development.inspector_origin, "http://localhost:8000");

    let mut production = production_values("127.0.0.1:50100");
    production.insert(
        "SERVER_PUBLIC_URL".to_string(),
        "http://api.example.test".to_string(),
    );
    let error = CoreConfig::from_values(&production)
        .err()
        .expect("production HTTP origin should be rejected")
        .to_string();
    assert!(error.contains("SERVER_PUBLIC_URL"));
    assert!(error.contains("must use HTTPS"));

    let mut production = production_values("127.0.0.1:50100");
    production.insert(
        "ATHENA_INSPECTOR_ORIGIN".to_string(),
        "http://inspectors.example.test".to_string(),
    );
    let error = CoreConfig::from_values(&production)
        .err()
        .expect("production inspector HTTP origin should be rejected")
        .to_string();
    assert!(error.contains("ATHENA_INSPECTOR_ORIGIN"));
    assert!(error.contains("must use HTTPS"));
}

#[test]
fn inspector_origin_must_be_distinct_from_trusted_origins() {
    for (name, value) in [
        ("FRONTEND_URL", "https://inspectors.example.test"),
        ("SERVER_PUBLIC_URL", "https://inspectors.example.test"),
    ] {
        let mut values = production_values("127.0.0.1:50100");
        values.insert(name.to_string(), value.to_string());
        let error = CoreConfig::from_values(&values)
            .err()
            .expect("shared inspector origin should fail closed")
            .to_string();
        assert!(error.contains("ATHENA_INSPECTOR_ORIGIN must be distinct"));
    }
}

#[test]
fn inspector_origin_must_be_same_site_with_the_frontend() {
    for inspector_origin in [
        "https://inspectors.example.net",
        "https://inspectors.other.co.uk",
    ] {
        let mut values = production_values("127.0.0.1:50100");
        values.insert(
            "ATHENA_INSPECTOR_ORIGIN".to_string(),
            inspector_origin.to_string(),
        );
        if inspector_origin.ends_with(".co.uk") {
            values.insert(
                "FRONTEND_URL".to_string(),
                "https://app.example.co.uk".to_string(),
            );
        }
        let error = CoreConfig::from_values(&values)
            .err()
            .expect("cross-site inspector origin should fail closed")
            .to_string();
        assert!(error.contains("must be same-site with FRONTEND_URL"));
    }

    let mut values = base_values();
    values.insert(
        "ATHENA_INSPECTOR_ORIGIN".to_string(),
        "https://inspector.localhost:8000".to_string(),
    );
    let error = CoreConfig::from_values(&values)
        .err()
        .expect("cross-scheme inspector origin should fail closed")
        .to_string();
    assert!(error.contains("must be same-site with FRONTEND_URL"));

    let mut values = base_values();
    values.extend([
        (
            "FRONTEND_URL".to_string(),
            "http://localhost:3000".to_string(),
        ),
        (
            "ATHENA_INSPECTOR_ORIGIN".to_string(),
            "http://inspector.localhost:8000".to_string(),
        ),
    ]);
    let error = CoreConfig::from_values(&values)
        .err()
        .expect("sibling localhost names are different browser sites")
        .to_string();
    assert!(error.contains("must be same-site with FRONTEND_URL"));

    let mut values = production_values("127.0.0.1:50100");
    values.insert(
        "FRONTEND_URL".to_string(),
        "https://app.example.co.uk".to_string(),
    );
    values.insert(
        "ATHENA_INSPECTOR_ORIGIN".to_string(),
        "https://inspectors.example.co.uk".to_string(),
    );
    CoreConfig::from_values(&values).expect("same-site inspector origin");
}

#[test]
fn exa_provider_requires_an_api_key() {
    let mut values = base_values();
    values.insert("ATHENA_WEB_SEARCH_PROVIDER".to_string(), "exa".to_string());
    let error = CoreConfig::from_values(&values)
        .err()
        .expect("Exa without an API key should be rejected")
        .to_string();
    assert!(error.contains("EXA_API_KEY is required"));

    values.insert("EXA_API_KEY".to_string(), "exa-test-key".to_string());
    let config = CoreConfig::from_values(&values).expect("configured Exa provider");
    assert_eq!(config.web_search.provider, WebSearchProvider::Exa);
    assert_eq!(
        config.web_search.exa_api_key.as_deref(),
        Some("exa-test-key")
    );
}

#[test]
fn service_base_urls_are_validated_without_echoing_values() {
    for name in ["ENDPOINT_RELEASE_BASE_URL", "EXA_API_BASE_URL"] {
        let mut values = base_values();
        let secret_value = "https://user:do-not-log@example.test/path?token=secret";
        values.insert(name.to_string(), secret_value.to_string());
        let error = CoreConfig::from_values(&values)
            .err()
            .unwrap_or_else(|| panic!("{name} credentials should be invalid"))
            .to_string();
        assert!(error.contains(name));
        assert!(!error.contains(secret_value));
        assert!(!error.contains("do-not-log"));
    }
}

#[test]
fn urls_and_cors_origins_are_canonicalized_when_loaded() {
    let mut values = base_values();
    values.extend([
        (
            "CORS_ORIGINS".to_string(),
            "HTTP://LOCALHOST:80/, HTTPS://APP.EXAMPLE.TEST:443/".to_string(),
        ),
        (
            "FRONTEND_URL".to_string(),
            "HTTP://LOCALHOST:80/app/".to_string(),
        ),
        (
            "SERVER_PUBLIC_URL".to_string(),
            "HTTP://LOCALHOST:80/".to_string(),
        ),
        (
            "ATHENA_INSPECTOR_ORIGIN".to_string(),
            "HTTP://LOCALHOST:8000/".to_string(),
        ),
        (
            "ENDPOINT_RELEASE_BASE_URL".to_string(),
            "HTTPS://BUILDS.EXAMPLE.TEST:443/releases/".to_string(),
        ),
        (
            "EXA_API_BASE_URL".to_string(),
            "HTTPS://API.EXAMPLE.TEST:443/v1/".to_string(),
        ),
    ]);

    let config = CoreConfig::from_values(&values).expect("canonical HTTP configuration");
    assert_eq!(
        config.cors_origins,
        vec!["http://localhost", "https://app.example.test"]
    );
    assert_eq!(config.frontend_url, "http://localhost/app");
    assert_eq!(config.public_server_url, "http://localhost");
    assert_eq!(config.inspector_origin, "http://localhost:8000");
    assert_eq!(
        config.endpoint_release_base_url,
        "https://builds.example.test/releases"
    );
    assert_eq!(
        config.web_search.exa_api_base_url,
        "https://api.example.test/v1"
    );
}

#[test]
fn email_from_uses_the_registration_mailbox_contract() {
    let mut values = base_values();
    values.insert(
        "EMAIL_FROM".to_string(),
        "  NoReply+Product@EXAMPLE.TEST  ".to_string(),
    );
    let config = CoreConfig::from_values(&values).expect("valid sender mailbox");
    assert_eq!(config.email.from, "noreply+product@example.test");

    for invalid in [
        "do-not-log",
        "Athena <noreply@example.test>",
        "noreply@example.test,other@example.test",
    ] {
        values.insert("EMAIL_FROM".to_string(), invalid.to_string());
        let error = CoreConfig::from_values(&values)
            .err()
            .expect("invalid sender mailbox must fail")
            .to_string();
        assert!(error.contains("EMAIL_FROM"));
        assert!(!error.contains(invalid));
    }
}

#[test]
fn production_password_auth_requires_email_delivery() {
    let mut values = production_values("127.0.0.1:50100");
    values.remove("RESEND_API_KEY");
    let error = CoreConfig::from_values(&values)
        .err()
        .expect("password auth without email delivery should fail")
        .to_string();
    assert!(error.contains("RESEND_API_KEY"));

    values.insert(
        "ATHENA_AUTH_LOCAL_PASSWORD_ENABLED".to_string(),
        "false".to_string(),
    );
    CoreConfig::from_values(&values)
        .expect("production without local password auth does not need Resend");
}

#[test]
fn database_url_encodes_postgres_parts() {
    let url = build_postgres_database_url(
        "db.internal",
        "5433",
        "athena user",
        Some("p@ss:/word"),
        "athena hosted",
    )
    .expect("database URL");
    assert_eq!(
        url,
        "postgresql://athena%20user:p%40ss%3A%2Fword@db.internal:5433/athena%20hosted"
    );
}

#[test]
fn canonical_boolean_spellings_apply_to_the_typed_config() {
    for raw in ["1", "true", "yes", "on"] {
        let mut values = base_values();
        values.insert("DEBUG".to_string(), raw.to_string());
        assert!(CoreConfig::from_values(&values).unwrap().debug);
    }
    for raw in ["0", "false", "no", "off"] {
        let mut values = base_values();
        values.insert("DEBUG".to_string(), raw.to_string());
        assert!(!CoreConfig::from_values(&values).unwrap().debug);
    }
}

#[test]
fn production_internal_listener_accepts_ipv4_and_ipv6_loopback() {
    for bind_addr in ["127.0.0.1:50100", "[::1]:50100"] {
        let config = CoreConfig::from_values(&production_values(bind_addr))
            .unwrap_or_else(|error| panic!("{bind_addr} should be accepted: {error}"));
        assert!(config.bind_addr.ip().is_loopback());
    }
}

#[test]
fn production_internal_listener_rejects_non_loopback_addresses() {
    for bind_addr in [
        "0.0.0.0:50100",
        "[::]:50100",
        "10.0.0.8:50100",
        "203.0.113.8:50100",
    ] {
        let error = CoreConfig::from_values(&production_values(bind_addr))
            .err()
            .unwrap_or_else(|| panic!("{bind_addr} should be rejected"))
            .to_string();
        assert!(error.contains(
            "ATHENA_CONTROL_API_BIND_ADDR must use an IPv4 or IPv6 loopback address in production"
        ));
        assert!(error.contains("ATHENA_EDGE_BIND_ADDR"));
    }
}

#[test]
fn development_internal_listener_policy_is_unchanged() {
    let mut values = base_values();
    values.insert(
        "ATHENA_CONTROL_API_BIND_ADDR".to_string(),
        "0.0.0.0:50100".to_string(),
    );

    let config = CoreConfig::from_values(&values).expect("development should be accepted");
    assert_eq!(config.bind_addr, "0.0.0.0:50100".parse().unwrap());
}

#[test]
fn startup_snapshot_applies_to_runtime_edge_auth_and_oidc() {
    let mut values = base_values();
    values.extend([
        ("DEBUG".to_string(), "on".to_string()),
        (
            "RUST_LOG".to_string(),
            "athena_control_api=trace".to_string(),
        ),
        (
            "CORS_ORIGINS".to_string(),
            "https://one.test, https://two.test".to_string(),
        ),
        (
            "ATHENA_TRUSTED_PROXIES".to_string(),
            "10.0.0.1,10.0.0.2".to_string(),
        ),
        (
            "ATHENA_CONTROL_API_SECRET_KEY".to_string(),
            "typed-secret".to_string(),
        ),
        (
            "ATHENA_AUTH_OIDC_PROVIDERS_JSON".to_string(),
            serde_json::json!([{
                "id": "google",
                "label": "Google",
                "issuer": "https://accounts.google.com/",
                "client_id": "client",
                "client_secret": "secret",
                "scopes": ["openid", "email"]
            }])
            .to_string(),
        ),
    ]);

    let config = CoreConfig::from_values(&values).unwrap();
    let edge = crate::edge::middleware::EdgeMiddlewareConfig::from_core_config(&config);

    assert_eq!(config.logging.environment, Environment::Development);
    assert_eq!(config.logging.filter_directive, "athena_control_api=trace");
    assert_eq!(config.auth.secret_key, "typed-secret");
    assert_eq!(edge.cors_origins, config.cors_origins);
    assert_eq!(edge.trusted_proxies, config.trusted_proxies);
    assert_eq!(config.oidc_providers.len(), 1);
    assert_eq!(config.oidc_providers[0].id, "google");
    assert_eq!(
        config.oidc_providers[0].issuer,
        "https://accounts.google.com"
    );
}

#[test]
fn shared_core_config_does_not_parse_edition_limit_policy() {
    let mut values = base_values();
    for name in crate::edition::CORE_DEPLOYMENT_LIMIT_ENV_NAMES {
        values.insert(name.to_string(), "not-a-limit".to_string());
    }

    CoreConfig::from_values(&values)
        .expect("edition-owned limit settings are outside shared CoreConfig");
}

#[test]
fn run_tick_permits_apply_with_store_headroom() {
    assert!(validate_run_tick_pool_headroom(1, 2).is_ok());
    assert!(validate_run_tick_pool_headroom(2, 3).is_ok());
}

#[test]
fn expansion_byte_budgets_have_defaults_and_reject_zero() {
    let defaults = CoreConfig::from_values(&base_values())
        .unwrap()
        .run_engine
        .expansion_safety;
    assert_eq!(defaults.max_control_value_bytes, 10 * 1024 * 1024);
    assert_eq!(defaults.max_state_bytes, 10 * 1024 * 1024);
    for field in [
        "ATHENA_EXPANSION_MAX_CONTROL_VALUE_BYTES",
        "ATHENA_EXPANSION_MAX_STATE_BYTES",
    ] {
        let mut values = base_values();
        values.insert(field.into(), "0".into());
        assert!(CoreConfig::from_values(&values)
            .err()
            .expect("zero byte budget must be rejected")
            .to_string()
            .contains(field));
        values.insert(field.into(), "4096".into());
        assert!(CoreConfig::from_values(&values).is_ok());
    }
}

#[test]
fn production_requires_materializer_before_accepting_work() {
    let mut values = production_values("127.0.0.1:50100");
    values.remove("ATHENA_KUBERNETES_MATERIALIZER_IMAGE");
    let error = CoreConfig::from_values(&values)
        .err()
        .expect("missing materializer must fail startup");
    assert!(error
        .to_string()
        .contains("ATHENA_KUBERNETES_MATERIALIZER_IMAGE is required in production"));
    assert!(CoreConfig::from_values(&base_values()).is_ok());
}
