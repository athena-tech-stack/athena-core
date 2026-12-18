use super::DataPlaneState;
use crate::managed_blob_read::tests::storage;
use athena_core_control::FailureCertainty;
use sha2::{Digest, Sha256};
use std::{sync::atomic::Ordering, time::Duration};

#[tokio::test]
async fn control_promotion_deadlines_cover_every_remote_stage_without_replay() {
    // Staging size/hash, final absence, copy, and final size/hash. The client
    // must survive every application/helper boundary with its deadline intact.
    let replies = [
        "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ntrue",
        "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ntrue",
        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n",
        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
        "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ntrue",
        "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ntrue",
    ];
    for stalled_stage in 0..replies.len() {
        let mut responses = replies.map(|reply| (reply, false)).to_vec();
        responses[stalled_stage] = ("", true);
        let server = storage(responses).await;
        let task = tokio::spawn({
            let state = server.state.clone();
            async move {
                crate::compute_actions::validate_staged_upload_application(
                    &state,
                    state.managed_http_client(),
                    &Some("staging/output".into()),
                    &format!("{:x}", Sha256::digest(b"true")),
                    4,
                    Some("application/json"),
                    "final/output",
                )
                .await
            }
        });
        let observed = tokio::time::timeout(
            Duration::from_secs(5),
            server.received.acquire_many((stalled_stage + 1) as u32),
        )
        .await;
        if observed.is_err() && task.is_finished() {
            panic!(
                "stage {stalled_stage} stopped before its request: {:?}",
                task.await
            );
        }
        observed
            .unwrap_or_else(|_| {
                panic!(
                    "stage {stalled_stage}: only {} requests received",
                    server.requests.load(Ordering::SeqCst)
                )
            })
            .unwrap()
            .forget();
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(31)).await;
        let error = tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("promotion stage must stop at its deadline")
            .unwrap()
            .unwrap_err();
        tokio::time::resume();
        assert_eq!(
            error.failure.certainty,
            if stalled_stage < 3 {
                FailureCertainty::Known
            } else {
                FailureCertainty::Unknown
            },
            "stage {stalled_stage}: {error:?}",
        );
        assert_eq!(server.requests.load(Ordering::SeqCst), stalled_stage + 1);
        assert!(!error.failure.message.contains("X-Amz-"));
    }
}

#[tokio::test]
async fn bulk_hash_stops_on_stalled_headers_or_body() {
    for raw in [
        "",
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nx\r\n",
    ] {
        let server = storage(vec![(raw, true)]).await;
        let task = tokio::spawn({
            let state = server.state.clone();
            let url = server.url.clone();
            async move {
                crate::compute_actions::remote_sha256_public(state.managed_bulk_http_client(), &url)
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(5), server.received.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        // A read deadline starts again after headers and each body chunk.
        // Use real time here: the server writing headers does not establish
        // when the client consumed them and began its next read.
        assert!(tokio::time::timeout(Duration::from_secs(35), task)
            .await
            .expect("stalled bulk read must finish")
            .unwrap()
            .is_err());
        assert_eq!(server.requests.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn progressing_bulk_body_can_exceed_the_control_request_deadline() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let state = DataPlaneState::default();
    let request = tokio::spawn({
        let client = state.managed_bulk_http_client().clone();
        async move { client.get(url).send().await.unwrap() }
    });
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut headers = [0; 4096];
    assert!(socket.read(&mut headers).await.unwrap() > 0);
    socket
        .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n")
        .await
        .unwrap();
    let mut response = request.await.unwrap();
    assert_eq!(response.chunk().await.unwrap().unwrap().as_ref(), b"a");
    let started = tokio::time::Instant::now();
    for _ in 0..3 {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(20)).await;
        // Do not let a paused clock auto-advance while waiting for real TCP IO.
        tokio::time::resume();
        socket.write_all(b"1\r\nb\r\n").await.unwrap();
        assert_eq!(response.chunk().await.unwrap().unwrap().as_ref(), b"b");
    }
    socket.write_all(b"0\r\n\r\n").await.unwrap();
    assert!(response.chunk().await.unwrap().is_none());
    assert!(started.elapsed() >= Duration::from_secs(60));
}

#[tokio::test]
async fn staging_delete_has_a_deadline_without_replaying_cleanup() {
    let server = storage(vec![("", true)]).await;
    let task = tokio::spawn({
        let client = server.state.managed_http_client().clone();
        let url = server.url.clone();
        async move { client.delete(url).send().await }
    });
    tokio::time::timeout(Duration::from_secs(5), server.received.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    assert!(tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err()
        .is_timeout());
    assert_eq!(server.requests.load(Ordering::SeqCst), 1);
}
