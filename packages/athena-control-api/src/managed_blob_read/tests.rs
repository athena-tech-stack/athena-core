use super::*;

#[tokio::test]
async fn cumulative_budget_charges_serialized_growth_without_double_counting_downloads() {
    // This five-byte number document expands to six bytes when serialized by
    // serde_json. Earlier inline content has already consumed two bytes.
    for limit in [7, 8, 11] {
        let server = storage(vec![(
            "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n[1e1]",
            false,
        )])
        .await;
        let mut budget = JsonByteBudget::new(limit);
        budget.charge(2).unwrap();
        let result = read_managed_json_with_budget(
            &server.state,
            Uuid::nil(),
            &"ab".repeat(32),
            Some(5),
            &mut budget,
        )
        .await;
        if limit == 7 {
            assert!(matches!(result, Err(ManagedJsonReadError::TooLarge)));
        } else {
            let value = result.unwrap();
            assert_eq!(value[0].as_f64(), Some(10.0));
            assert_eq!(serde_json::to_vec(&value).unwrap().len(), 6);
            assert_eq!(budget.remaining(), limit - 2 - 6);
        }
        assert_eq!(server.requests.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn cumulative_budget_charges_actual_download_bytes_including_whitespace() {
    // The declared size is deliberately wrong. Actual streamed bytes own the
    // charge, even when parsing produces a much smaller JSON representation.
    let server = storage(vec![(
        "HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\n   1  ",
        false,
    )])
    .await;
    let mut budget = JsonByteBudget::new(8);
    let value = read_managed_json_with_budget(
        &server.state,
        Uuid::nil(),
        &"ab".repeat(32),
        Some(1),
        &mut budget,
    )
    .await
    .unwrap();
    assert_eq!(value, serde_json::json!(1));
    assert_eq!(budget.remaining(), 2);
    assert!(matches!(
        read_managed_json_with_budget(
            &server.state,
            Uuid::nil(),
            &"ab".repeat(32),
            Some(3),
            &mut budget
        )
        .await,
        Err(ManagedJsonReadError::TooLarge)
    ));
    assert_eq!(server.requests.load(Ordering::SeqCst), 1);
}
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::Semaphore,
    task::JoinHandle,
};

pub(crate) struct FakeStorage {
    pub(crate) state: DataPlaneState,
    pub(crate) url: String,
    pub(crate) received: Arc<Semaphore>,
    pub(crate) requests: Arc<AtomicUsize>,
    task: JoinHandle<()>,
}

impl Drop for FakeStorage {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) async fn storage(responses: Vec<(&str, bool)>) -> FakeStorage {
    let responses: Vec<_> = responses
        .into_iter()
        .map(|(raw, stall)| (raw.to_owned(), stall))
        .collect();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let state = DataPlaneState::from_pairs(
        [
            ("MANAGED_ARTIFACT_STORE_PROVIDER", "s3".to_string()),
            ("MANAGED_ARTIFACT_STORE_S3_BUCKET", "test".to_string()),
            ("MANAGED_ARTIFACT_STORE_S3_ENDPOINT_URL", url.clone()),
            ("MANAGED_ARTIFACT_STORE_S3_RUNNER_ENDPOINT_URL", url.clone()),
            (
                "MANAGED_ARTIFACT_STORE_S3_FORCE_PATH_STYLE",
                "true".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID",
                "test".to_string(),
            ),
            (
                "MANAGED_ARTIFACT_STORE_S3_SECRET_ACCESS_KEY",
                "secret".to_string(),
            ),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect(),
    );
    let received = Arc::new(Semaphore::new(0));
    let requests = Arc::new(AtomicUsize::new(0));
    let task = tokio::spawn({
        let received = received.clone();
        let requests = requests.clone();
        async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let index = requests.fetch_add(1, Ordering::SeqCst);
                let (raw, stall) = responses.get(index).cloned().unwrap_or_else(|| (
                    "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into(), false));
                let received = received.clone();
                connections.spawn(async move {
                    let mut request = vec![0; 8192];
                    assert!(socket.read(&mut request).await.unwrap() > 0);
                    let reply =
                        if raw.is_empty() || raw.to_ascii_lowercase().contains("connection:") {
                            raw.to_string()
                        } else {
                            raw.replacen("\r\n\r\n", "\r\nConnection: close\r\n\r\n", 1)
                        };
                    socket.write_all(reply.as_bytes()).await.unwrap();
                    received.add_permits(1);
                    if stall {
                        std::future::pending::<()>().await;
                    }
                });
            }
        }
    });
    FakeStorage {
        state,
        url,
        received,
        requests,
        task,
    }
}

async fn read(
    state: &DataPlaneState,
    declared: Option<u64>,
    limit: usize,
) -> Result<Value, ManagedJsonReadError> {
    read_managed_json_bounded(state, Uuid::nil(), &"ab".repeat(32), declared, limit).await
}

#[tokio::test]
async fn transient_status_recovers_on_a_later_read_without_inner_retries() {
    let server = storage(vec![
        (
            "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            false,
        ),
        (
            "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\ntrue",
            false,
        ),
    ])
    .await;
    assert!(matches!(
        read(&server.state, None, 1024).await,
        Err(ManagedJsonReadError::Transient(_))
    ));
    assert_eq!(server.requests.load(Ordering::SeqCst), 1);
    assert_eq!(
        read(&server.state, None, 1024).await.unwrap(),
        serde_json::json!(true)
    );
    assert_eq!(server.requests.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn content_and_nontransient_access_failures_keep_their_classification() {
    for status in [
        "403 Forbidden",
        "404 Not Found",
        "400 Bad Request",
        "501 Not Implemented",
    ] {
        // Distinct status responses are fixed so the fixture never needs a
        // leaked allocation or a process-wide storage configuration.
        let response = match status {
            "403 Forbidden" => "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n",
            "404 Not Found" => "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n",
            "400 Bad Request" => "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n",
            _ => "HTTP/1.1 501 Not Implemented\r\nContent-Length: 0\r\n\r\n",
        };
        let server = storage(vec![(response, false)]).await;
        assert!(
            matches!(
                read(&server.state, None, 1024).await,
                Err(ManagedJsonReadError::Unavailable(_))
            ),
            "{status}"
        );
    }
    let server = storage(vec![(
        "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n{",
        false,
    )])
    .await;
    assert!(matches!(
        read(&server.state, None, 1024).await,
        Err(ManagedJsonReadError::InvalidJson(_))
    ));
    assert!(matches!(
        read(&DataPlaneState::default(), None, 1024).await,
        Err(ManagedJsonReadError::Unavailable(_))
    ));
}

#[tokio::test]
async fn interrupted_transport_is_transient_but_invalid_http_is_not() {
    for raw in ["", "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nt"] {
        let server = storage(vec![(raw, false)]).await;
        let error = read(&server.state, None, 1024).await.unwrap_err();
        assert!(
            matches!(error, ManagedJsonReadError::Transient(_)),
            "{error:?}"
        );
        assert_eq!(server.requests.load(Ordering::SeqCst), 1);
    }
    let server = storage(vec![("HTTP/1.1 invalid\r\n\r\n", false)]).await;
    assert!(matches!(
        read(&server.state, None, 1024).await,
        Err(ManagedJsonReadError::Unavailable(_))
    ));
}

#[tokio::test]
async fn enforces_metadata_header_and_actual_byte_bounds() {
    let server = storage(vec![]).await;
    assert!(matches!(
        read(&server.state, Some(1025), 1024).await,
        Err(ManagedJsonReadError::TooLarge)
    ));
    assert_eq!(server.requests.load(Ordering::SeqCst), 0);
    let server = storage(vec![(
        "HTTP/1.1 200 OK\r\nContent-Length: 1025\r\n\r\n",
        true,
    )])
    .await;
    assert!(matches!(
        read(&server.state, None, 1024).await,
        Err(ManagedJsonReadError::TooLarge)
    ));
    for declared in [None, Some(1)] {
        let server = storage(vec![(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\ntrue\r\n0\r\n\r\n",
            false,
        )])
        .await;
        assert!(matches!(
            read(&server.state, declared, 3).await,
            Err(ManagedJsonReadError::TooLarge)
        ));
    }
}

#[tokio::test]
async fn get_deadline_covers_headers_and_stalled_streamed_body() {
    for raw in [
        "",
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n{\r\n",
    ] {
        let server = storage(vec![(raw, true)]).await;
        let task = tokio::spawn({
            let state = server.state.clone();
            async move { read(&state, None, 1024).await }
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), server.received.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        tokio::time::pause();
        tokio::time::advance(std::time::Duration::from_secs(31)).await;
        assert!(matches!(
            tokio::time::timeout(std::time::Duration::from_secs(1), task)
                .await
                .unwrap()
                .unwrap(),
            Err(ManagedJsonReadError::Transient(_))
        ));
        tokio::time::resume();
        assert_eq!(server.requests.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn connection_deadline_bounds_a_stalled_tls_handshake() {
    let server = storage(vec![("", true)]).await;
    let client = server.state.managed_http_client().clone();
    let url = server.url.replace("http:", "https:");
    let task = tokio::spawn(async move { client.get(url).send().await });
    tokio::time::timeout(std::time::Duration::from_secs(5), server.received.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(6)).await;
    let error = tokio::time::timeout(std::time::Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(error.is_timeout());
    assert!(matches!(
        classify_transport_error(error),
        ManagedJsonReadError::Transient(_)
    ));
}
