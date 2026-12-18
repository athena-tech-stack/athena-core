use super::deliver_invite_email;
use axum::{extract::State, http::StatusCode, routing::post, Router};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

async fn resend_response(State(calls): State<Arc<AtomicUsize>>) -> StatusCode {
    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
        StatusCode::TOO_MANY_REQUESTS
    } else {
        StatusCode::ACCEPTED
    }
}

#[tokio::test]
async fn invite_email_rejects_non_successful_resend_responses() {
    let calls = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route("/api/test-email", post(resend_response))
        .with_state(calls.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock Resend");
    let address = listener.local_addr().expect("mock Resend address");
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve mock Resend");
    });
    let url = format!("http://{address}/api/test-email");
    let client = reqwest::Client::new();

    let error = deliver_invite_email(
        &client,
        &url,
        "resend-test-key",
        "from@example.test",
        "to@example.test",
        "Test Team",
        "https://app.example.test/invite",
    )
    .await
    .expect_err("429 must not be treated as delivered");
    assert_eq!(error.status(), Some(StatusCode::TOO_MANY_REQUESTS));

    deliver_invite_email(
        &client,
        &url,
        "resend-test-key",
        "from@example.test",
        "to@example.test",
        "Test Team",
        "https://app.example.test/invite",
    )
    .await
    .expect("202 is a successful delivery response");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    server.abort();
}
