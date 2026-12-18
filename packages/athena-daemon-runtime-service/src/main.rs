use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

fn install_tls_provider() {
    // Workspace builds can enable both rustls providers through different clients.
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("the CLI selects its TLS provider before constructing clients");
}

#[tokio::main]
async fn main() {
    install_tls_provider();
    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn")))
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
        .init();

    if let Err(error) = athena_daemon_runtime_service::cli::run().await {
        eprintln!("error: {error}");
        std::process::exit(1);
    }
}

// Select the Hosted API alongside the daemon in Cargo to exercise both TLS providers.
#[tokio::test]
async fn sync_can_construct_a_tls_gateway_with_unified_features() {
    install_tls_provider();
    let endpoint = tonic::transport::Endpoint::new("https://127.0.0.1:0").unwrap();
    assert!(endpoint.connect().await.is_err());
}
