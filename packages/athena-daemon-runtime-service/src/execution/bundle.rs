use std::{
    collections::BTreeSet,
    error::Error,
    io,
    path::{Component, Path},
    time::Duration,
};

use athena_core_control::FailureKind;
use athena_proto::runtime::endpoint::v1::CodeBundleRef;
use flate2::read::GzDecoder;
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use tar::Archive;
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::endpoint_runtime::EndpointApplicationError;

const MAX_DOWNLOAD_ATTEMPTS: u32 = 5;
const DOWNLOAD_TOTAL_TIMEOUT: Duration = Duration::from_secs(120);
const DOWNLOAD_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);

pub async fn materialize_code_bundle(
    bundle: &CodeBundleRef,
    archive_path: &Path,
    destination: &Path,
    cancellation: &CancellationToken,
) -> Result<(), EndpointApplicationError> {
    let expected_size = validate_bundle_ref(bundle)?;
    require_empty_destination(destination).await?;
    let parent = archive_path.parent().ok_or_else(|| {
        EndpointApplicationError::known_failed_precondition(
            "code_bundle_failed",
            "code bundle archive path has no parent",
        )
    })?;
    tokio::fs::create_dir_all(parent).await.map_err(|error| {
        EndpointApplicationError::known_unavailable("code_bundle_failed", error.to_string())
    })?;

    let result = async {
        download_bundle(
            bundle,
            archive_path,
            expected_size,
            cancellation,
            DOWNLOAD_TOTAL_TIMEOUT,
        )
        .await?;
        if cancellation.is_cancelled() {
            return Err(cancelled());
        }
        tokio::task::spawn_blocking({
            let archive_path = archive_path.to_owned();
            let destination = destination.to_owned();
            move || extract_bundle(&archive_path, &destination)
        })
        .await
        .map_err(|error| {
            EndpointApplicationError::known_unavailable("code_bundle_failed", error.to_string())
        })?
    }
    .await;
    let _ = tokio::fs::remove_file(archive_path).await;
    result
}

async fn download_bundle(
    bundle: &CodeBundleRef,
    archive_path: &Path,
    expected_size: u64,
    cancellation: &CancellationToken,
    total_timeout: Duration,
) -> Result<(), EndpointApplicationError> {
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(DOWNLOAD_ATTEMPT_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(download_transport_error)?;
    let started = tokio::time::Instant::now();
    let deadline = started + total_timeout;
    let mut last_error = String::from("no response received");
    for attempt in 1..=MAX_DOWNLOAD_ATTEMPTS {
        let result = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(cancelled()),
            result = tokio::time::timeout_at(
                deadline, download_once(&client, bundle, archive_path, expected_size),
            ) => result.unwrap_or_else(|_| Err(EndpointApplicationError::known_unavailable(
                "code_bundle_download_failed", format!("download deadline exceeded; last error: {last_error}"),
            ))),
        };
        let mut error = match result {
            Ok(()) => return Ok(()),
            Err(error) => error,
        };
        // No bytes or hash state from a failed request may enter the next one.
        let _ = tokio::fs::remove_file(archive_path).await;
        last_error = error.message.clone();
        if !error.retryable
            || error.code != "code_bundle_download_failed"
            || attempt == MAX_DOWNLOAD_ATTEMPTS
            || tokio::time::Instant::now() >= deadline
        {
            error.message = format!(
                "{} (after {attempt} attempt(s), {:?})",
                error.message,
                started.elapsed()
            );
            return Err(error);
        }
        let delay = download_retry_delay(attempt);
        tracing::warn!(attempt, ?delay, error = %error, "retrying code bundle download");
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(cancelled()),
            _ = tokio::time::sleep_until((tokio::time::Instant::now() + delay).min(deadline)) => {},
        }
        if tokio::time::Instant::now() >= deadline {
            error.message = format!(
                "{} (download deadline exceeded after {attempt} attempt(s))",
                error.message
            );
            return Err(error);
        }
    }
    unreachable!("bounded download loop returns its last error")
}

fn download_retry_delay(attempt: u32) -> Duration {
    let base_ms = 500_u64.saturating_mul(1 << attempt.saturating_sub(1).min(4));
    let jitter = 750 + (uuid::Uuid::new_v4().as_u128() % 501) as u64;
    Duration::from_millis(base_ms * jitter / 1000)
}

/// Include the source chain without exposing the request URL (which may carry
/// a signed bundle capability).
fn download_transport_diagnostic(error: &reqwest::Error) -> String {
    let category = if error.is_timeout() {
        "HTTP request timed out"
    } else if error.is_connect() {
        "HTTP connection failed"
    } else if error.is_body() || error.is_decode() {
        "HTTP response body failed"
    } else {
        "HTTP request failed"
    };
    let mut diagnostic = category.to_owned();
    let mut source = error.source();
    while let Some(cause) = source {
        diagnostic.push_str(": ");
        diagnostic.push_str(&cause.to_string());
        source = cause.source();
    }
    diagnostic
}

fn download_transport_error(error: reqwest::Error) -> EndpointApplicationError {
    EndpointApplicationError::known(
        FailureKind::Unavailable,
        "code_bundle_download_failed",
        download_transport_diagnostic(&error),
        error.is_timeout() || error.is_connect() || error.is_body() || error.is_decode(),
    )
}

async fn download_once(
    client: &reqwest::Client,
    bundle: &CodeBundleRef,
    archive_path: &Path,
    expected_size: u64,
) -> Result<(), EndpointApplicationError> {
    // File::create truncates any previous partial archive. Hash and byte count
    // belong to this request only; extraction is outside the retry loop.
    let mut file = tokio::fs::File::create(archive_path)
        .await
        .map_err(|error| {
            EndpointApplicationError::known_unavailable("code_bundle_failed", error.to_string())
        })?;
    let response = client
        .get(&bundle.download_url)
        .send()
        .await
        .map_err(download_transport_error)?;
    if !response.status().is_success() {
        let retryable = matches!(
            response.status().as_u16(),
            408 | 429 | 500 | 502 | 503 | 504
        );
        return Err(EndpointApplicationError::known(
            if retryable {
                FailureKind::Unavailable
            } else {
                FailureKind::FailedPrecondition
            },
            "code_bundle_download_failed",
            format!("bundle download returned HTTP {}", response.status()),
            retryable,
        ));
    }
    let mut stream = response.bytes_stream();
    let mut hasher = Sha256::new();
    let mut length = 0_u64;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(download_transport_error)?;
        length = length
            .checked_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX))
            .filter(|length| *length <= expected_size)
            .ok_or_else(|| {
                EndpointApplicationError::known_failed_precondition(
                    "code_bundle_integrity_failed",
                    "code bundle download exceeds its durable size",
                )
            })?;
        hasher.update(&chunk);
        file.write_all(&chunk).await.map_err(|error| {
            EndpointApplicationError::known_unavailable("code_bundle_failed", error.to_string())
        })?;
    }
    file.sync_all().await.map_err(|error| {
        EndpointApplicationError::known_unavailable("code_bundle_failed", error.to_string())
    })?;
    if length != expected_size {
        return Err(EndpointApplicationError::known_failed_precondition(
            "code_bundle_integrity_failed",
            "code bundle size does not match its durable reference",
        ));
    }
    if format!("{:x}", hasher.finalize()) != bundle.content_hash.to_ascii_lowercase() {
        return Err(EndpointApplicationError::known_failed_precondition(
            "code_bundle_integrity_failed",
            "code bundle SHA-256 does not match its durable reference",
        ));
    }
    Ok(())
}

pub fn validate_bundle_ref(bundle: &CodeBundleRef) -> Result<u64, EndpointApplicationError> {
    let size_bytes = bundle.size_bytes.ok_or_else(|| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_assignment",
            "code bundle size_bytes is required",
        )
    })?;
    let url = Url::parse(&bundle.download_url).map_err(|error| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_assignment",
            format!("code bundle download URL is invalid: {error}"),
        )
    })?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || bundle.archive_format != "tar.gz"
        || bundle.content_hash.len() != 64
        || !bundle
            .content_hash
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_assignment",
            "code bundle must use an HTTP(S) tar.gz SHA-256 reference",
        ));
    }
    Ok(size_bytes)
}

async fn require_empty_destination(destination: &Path) -> Result<(), EndpointApplicationError> {
    match tokio::fs::read_dir(destination).await {
        Ok(mut entries) => {
            if entries
                .next_entry()
                .await
                .map_err(|error| {
                    EndpointApplicationError::known_unavailable(
                        "code_bundle_extract_failed",
                        error.to_string(),
                    )
                })?
                .is_some()
            {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "code_bundle_extract_failed",
                    "code bundle destination must be empty",
                ));
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            tokio::fs::create_dir_all(destination)
                .await
                .map_err(|error| {
                    EndpointApplicationError::known_unavailable(
                        "code_bundle_extract_failed",
                        error.to_string(),
                    )
                })?;
        }
        Err(error) => {
            return Err(EndpointApplicationError::known_unavailable(
                "code_bundle_extract_failed",
                error.to_string(),
            ));
        }
    }
    Ok(())
}

fn extract_bundle(archive_path: &Path, destination: &Path) -> Result<(), EndpointApplicationError> {
    let file = std::fs::File::open(archive_path).map_err(|error| {
        EndpointApplicationError::known_unavailable("code_bundle_extract_failed", error.to_string())
    })?;
    let mut archive = Archive::new(GzDecoder::new(file));
    let mut paths = BTreeSet::new();
    for entry in archive.entries().map_err(|error| {
        EndpointApplicationError::known_failed_precondition(
            "code_bundle_extract_failed",
            error.to_string(),
        )
    })? {
        let mut entry = entry.map_err(|error| {
            EndpointApplicationError::known_failed_precondition(
                "code_bundle_extract_failed",
                error.to_string(),
            )
        })?;
        // `git archive` records the source commit in one PAX global metadata
        // entry. It has no destination path and creates no filesystem object.
        if entry.header().entry_type().is_pax_global_extensions() {
            continue;
        }
        let path = entry.path().map_err(|error| {
            EndpointApplicationError::known_failed_precondition(
                "code_bundle_extract_failed",
                error.to_string(),
            )
        })?;
        if path.as_os_str().is_empty()
            || path.is_absolute()
            || path.components().any(|component| {
                matches!(
                    component,
                    Component::ParentDir | Component::RootDir | Component::Prefix(_)
                )
            })
            || !paths.insert(path.to_path_buf())
            || !(entry.header().entry_type().is_file() || entry.header().entry_type().is_dir())
        {
            return Err(EndpointApplicationError::known_failed_precondition(
                "code_bundle_extract_failed",
                "code bundle contains an unsafe or duplicate entry",
            ));
        }
        if !entry.unpack_in(destination).map_err(|error| {
            EndpointApplicationError::known_failed_precondition(
                "code_bundle_extract_failed",
                error.to_string(),
            )
        })? {
            return Err(EndpointApplicationError::known_failed_precondition(
                "code_bundle_extract_failed",
                "code bundle entry escaped its destination",
            ));
        }
    }
    Ok(())
}

fn cancelled() -> EndpointApplicationError {
    EndpointApplicationError::known_failed_precondition(
        "attempt_cancelled",
        "attempt was cancelled while materializing its code bundle",
    )
}

#[cfg(test)]
mod tests {
    use sha2::{Digest, Sha256};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        task::JoinHandle,
    };

    use super::*;

    fn source_archive() -> Vec<u8> {
        let repository = tempfile::tempdir().expect("source repository");
        std::fs::write(
            repository.path().join("workflows.py"),
            "def train(ctx):\n    return {'value': 42}\n",
        )
        .expect("source file");
        for arguments in [
            vec!["init", "--quiet"],
            vec!["add", "workflows.py"],
            vec![
                "-c",
                "user.name=Athena Test",
                "-c",
                "user.email=athena@example.invalid",
                "commit",
                "--quiet",
                "-m",
                "source",
            ],
        ] {
            assert!(std::process::Command::new("git")
                .args(arguments)
                .current_dir(repository.path())
                .status()
                .expect("run Git")
                .success());
        }
        let output = std::process::Command::new("git")
            .args(["archive", "--format=tar.gz", "HEAD"])
            .current_dir(repository.path())
            .output()
            .expect("create Git archive");
        assert!(output.status.success());
        output.stdout
    }

    async fn serve_once(body: Vec<u8>) -> (String, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("request");
            let mut request = [0_u8; 1024];
            let request_size = stream.read(&mut request).await.expect("request headers");
            assert!(request_size > 0);
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream
                .write_all(headers.as_bytes())
                .await
                .expect("response headers");
            stream.write_all(&body).await.expect("response body");
        });
        (format!("http://{address}/bundle.tar.gz"), server)
    }

    #[tokio::test]
    async fn materializes_a_real_exact_git_archive() {
        let archive = source_archive();
        let content_hash = format!("{:x}", Sha256::digest(&archive));
        let (download_url, server) = serve_once(archive.clone()).await;
        let bundle = CodeBundleRef {
            bundle_id: "bundle-one".to_owned(),
            storage_key: "bundles/source.tar.gz".to_owned(),
            content_hash,
            size_bytes: Some(archive.len() as u64),
            download_url,
            archive_format: "tar.gz".to_owned(),
        };
        let temp = tempfile::tempdir().expect("temporary directory");
        let archive_path = temp.path().join("download.tar.gz");
        let destination = temp.path().join("workspace");

        materialize_code_bundle(
            &bundle,
            &archive_path,
            &destination,
            &CancellationToken::new(),
        )
        .await
        .expect("materialized bundle");
        server.await.expect("download server");

        assert_eq!(
            std::fs::read_to_string(destination.join("workflows.py")).expect("source"),
            "def train(ctx):\n    return {'value': 42}\n"
        );
        assert!(!archive_path.exists());
    }

    fn bundle_ref(download_url: String, archive: &[u8]) -> CodeBundleRef {
        CodeBundleRef {
            download_url,
            archive_format: "tar.gz".into(),
            size_bytes: Some(archive.len() as u64),
            content_hash: format!("{:x}", Sha256::digest(archive)),
            ..Default::default()
        }
    }

    // A length larger than the supplied body simulates a broken connection.
    async fn serve_responses(
        responses: Vec<(u16, Vec<u8>, usize)>,
    ) -> (String, Arc<AtomicUsize>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let count = requests.clone();
        let server = tokio::spawn(async move {
            for (status, body, length) in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0; 4096];
                assert!(stream.read(&mut request).await.unwrap() > 0);
                count.fetch_add(1, Ordering::SeqCst);
                stream.write_all(format!(
                    "HTTP/1.1 {status} Test\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n",
                ).as_bytes()).await.unwrap();
                stream.write_all(&body).await.unwrap();
            }
        });
        (
            format!("http://{address}/bundle?signature=secret"),
            requests,
            server,
        )
    }

    #[tokio::test]
    async fn retries_transient_status_and_partial_body_with_fresh_bytes_and_hash() {
        let archive = source_archive();
        let (url, requests, server) = serve_responses(vec![
            (503, Vec::new(), 0),
            (200, archive[..archive.len() / 2].to_vec(), archive.len()),
            (200, archive.clone(), archive.len()),
        ])
        .await;
        let directory = tempfile::tempdir().unwrap();
        let archive_path = directory.path().join("download.tar.gz");
        let destination = directory.path().join("workspace");
        materialize_code_bundle(
            &bundle_ref(url, &archive),
            &archive_path,
            &destination,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        server.await.unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 3);
        assert!(destination.join("workflows.py").exists());
        assert!(!archive_path.exists());
    }

    #[tokio::test]
    async fn terminal_http_and_integrity_errors_never_retry_or_extract() {
        let archive = source_archive();
        for (status, body, expected_code) in [
            (403, Vec::new(), "code_bundle_download_failed"),
            (404, Vec::new(), "code_bundle_download_failed"),
            (302, Vec::new(), "code_bundle_download_failed"),
            (200, vec![0; archive.len()], "code_bundle_integrity_failed"),
            (
                200,
                archive[..archive.len() / 2].to_vec(),
                "code_bundle_integrity_failed",
            ),
            (
                200,
                vec![0; archive.len() + 1],
                "code_bundle_integrity_failed",
            ),
        ] {
            let length = body.len();
            let (url, requests, server) = serve_responses(vec![
                (status, body, length),
                (200, archive.clone(), archive.len()),
            ])
            .await;
            let directory = tempfile::tempdir().unwrap();
            let archive_path = directory.path().join("download.tar.gz");
            let destination = directory.path().join("workspace");
            let error = materialize_code_bundle(
                &bundle_ref(url, &archive),
                &archive_path,
                &destination,
                &CancellationToken::new(),
            )
            .await
            .unwrap_err();
            assert_eq!(error.code, expected_code);
            assert!(!error.retryable);
            assert_eq!(requests.load(Ordering::SeqCst), 1);
            assert!(!archive_path.exists());
            assert!(std::fs::read_dir(&destination).unwrap().next().is_none());
            server.abort();
        }
    }

    async fn serve_stalled(
        headers: bool,
    ) -> (String, tokio::sync::oneshot::Receiver<()>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (ready, received) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            if headers {
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nx")
                    .await
                    .unwrap();
            }
            ready.send(()).unwrap();
            std::future::pending::<()>().await;
            drop(stream);
        });
        (format!("http://{address}/bundle"), received, server)
    }

    #[tokio::test]
    async fn cancellation_interrupts_headers_body_and_backoff_and_removes_partial_archive() {
        for headers in [false, true] {
            let (url, ready, server) = serve_stalled(headers).await;
            let directory = tempfile::tempdir().unwrap();
            let archive_path = directory.path().join("download.tar.gz");
            let destination = directory.path().join("workspace");
            let bundle = bundle_ref(url, b"xxxx");
            let cancellation = CancellationToken::new();
            let download =
                materialize_code_bundle(&bundle, &archive_path, &destination, &cancellation);
            tokio::pin!(download);
            tokio::select! {
                _ = ready => {},
                result = &mut download => panic!("download completed before cancellation: {result:?}"),
            }
            cancellation.cancel();
            let error = tokio::time::timeout(Duration::from_secs(1), download)
                .await
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code, "attempt_cancelled");
            assert!(!archive_path.exists());
            assert!(std::fs::read_dir(&destination).unwrap().next().is_none());
            server.abort();
        }

        let (url, requests, server) = serve_responses(vec![(503, Vec::new(), 0); 2]).await;
        let directory = tempfile::tempdir().unwrap();
        let archive_path = directory.path().join("download.tar.gz");
        let destination = directory.path().join("workspace");
        let bundle = bundle_ref(url, b"xxxx");
        let cancellation = CancellationToken::new();
        let download = materialize_code_bundle(&bundle, &archive_path, &destination, &cancellation);
        tokio::pin!(download);
        tokio::select! {
            _ = async {
                while requests.load(Ordering::SeqCst) == 0 || archive_path.exists() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            } => {},
            result = &mut download => panic!("download completed before backoff cancellation: {result:?}"),
        }
        cancellation.cancel();
        let error = tokio::time::timeout(Duration::from_secs(1), download)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code, "attempt_cancelled");
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        assert!(!archive_path.exists());
        server.abort();
    }

    #[tokio::test]
    async fn total_deadline_bounds_a_stalled_request_and_backoff() {
        let (url, _ready, server) = serve_stalled(false).await;
        let directory = tempfile::tempdir().unwrap();
        let archive_path = directory.path().join("download.tar.gz");
        let error = tokio::time::timeout(
            Duration::from_secs(1),
            download_bundle(
                &bundle_ref(url, b"xxxx"),
                &archive_path,
                4,
                &CancellationToken::new(),
                Duration::from_millis(100),
            ),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(error.code, "code_bundle_download_failed");
        assert!(error.message.contains("deadline exceeded"));
        assert!(!archive_path.exists());
        server.abort();

        let (url, requests, server) = serve_responses(vec![(503, Vec::new(), 0); 2]).await;
        let error = download_bundle(
            &bundle_ref(url, b"xxxx"),
            &archive_path,
            4,
            &CancellationToken::new(),
            Duration::from_millis(200),
        )
        .await
        .unwrap_err();
        assert!(error.message.contains("deadline exceeded after 1 attempt"));
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[tokio::test]
    async fn transient_errors_stop_at_the_attempt_limit() {
        let (url, requests, server) = serve_responses(vec![(503, Vec::new(), 0); 6]).await;
        let directory = tempfile::tempdir().unwrap();
        let error = download_bundle(
            &bundle_ref(url, b"xxxx"),
            &directory.path().join("bundle"),
            4,
            &CancellationToken::new(),
            DOWNLOAD_TOTAL_TIMEOUT,
        )
        .await
        .unwrap_err();
        assert_eq!(requests.load(Ordering::SeqCst), 5);
        assert!(error.message.contains("HTTP 503"));
        server.abort();
    }

    #[tokio::test]
    async fn transport_diagnostics_preserve_the_cause_without_signed_urls() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let error = reqwest::Client::new()
            .get(format!("http://{address}/bundle?signature=secret"))
            .send()
            .await
            .unwrap_err();
        let mut root: &dyn std::error::Error = &error;
        while let Some(source) = root.source() {
            root = source;
        }
        let cause = root.to_string();
        let failure = download_transport_error(error);
        assert!(failure.retryable);
        assert!(failure.message.contains(&cause));
        assert!(failure.message.starts_with("HTTP connection failed: "));
        assert!(!failure.message.contains("signature"));
        assert!(!failure.message.contains("secret"));
    }
}
