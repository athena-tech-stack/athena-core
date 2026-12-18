use athena_data_plane::{gcs::canonical_service_account_email, SigningError};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use futures_util::StreamExt;
use reqwest::{redirect::Policy, StatusCode, Url};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::time::{Duration, Instant};

const METADATA_TOKEN_URL: &str =
    "http://169.254.169.254/computeMetadata/v1/instance/service-accounts/default/token";
const IAM_SIGN_BLOB_BASE_URL: &str =
    "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/";
const TOKEN_REFRESH_MARGIN: Duration = Duration::from_secs(225);
const MAX_RESPONSE_BYTES: usize = 64 * 1024;
const MAX_ACCESS_TOKEN_BYTES: usize = 16 * 1024;
const MAX_SIGNATURE_BYTES: usize = 16 * 1024;

struct CachedAccessToken {
    value: String,
    refresh_at: Instant,
}

pub(super) struct GcsIamSigner {
    service_account_email: String,
    client: reqwest::Client,
    metadata_token_url: Url,
    iam_sign_blob_url: Url,
    token: tokio::sync::Mutex<Option<CachedAccessToken>>,
}

impl GcsIamSigner {
    pub(super) fn production(service_account_email: &str) -> Result<Self, SigningError> {
        Self::new(
            service_account_email,
            METADATA_TOKEN_URL,
            IAM_SIGN_BLOB_BASE_URL,
        )
    }

    fn new(
        service_account_email: &str,
        metadata_token_url: &str,
        iam_sign_blob_base_url: &str,
    ) -> Result<Self, SigningError> {
        let service_account_email = canonical_service_account_email(service_account_email)?;
        let metadata_token_url = Url::parse(metadata_token_url)
            .map_err(|_| SigningError::Config("invalid GCS metadata token endpoint".to_string()))?;
        let iam_sign_blob_url = Url::parse(&format!(
            "{iam_sign_blob_base_url}{service_account_email}:signBlob"
        ))
        .map_err(|_| SigningError::Config("invalid IAM Credentials endpoint".to_string()))?;
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(8))
            .redirect(Policy::none())
            .no_proxy()
            .build()
            .map_err(|_| {
                SigningError::Config("failed to initialize GCS IAM signing client".to_string())
            })?;
        Ok(Self {
            service_account_email,
            client,
            metadata_token_url,
            iam_sign_blob_url,
            token: tokio::sync::Mutex::new(None),
        })
    }

    pub(super) fn service_account_email(&self) -> &str {
        &self.service_account_email
    }

    pub(super) async fn sign(&self, payload: &[u8]) -> Result<Vec<u8>, SigningError> {
        let access_token = self.access_token().await?;
        let response = self
            .client
            .post(self.iam_sign_blob_url.clone())
            .bearer_auth(access_token)
            .json(&SignBlobRequest {
                payload: BASE64.encode(payload),
            })
            .send()
            .await
            .map_err(|error| transport_error(error, "IAM Credentials signing request"))?;
        if response.status() != StatusCode::OK {
            return Err(status_error(
                response.status(),
                "IAM Credentials signing request",
            ));
        }
        let response: SignBlobResponse = bounded_json(response, "IAM Credentials response").await?;
        let signature = BASE64.decode(response.signed_blob).map_err(|_| {
            SigningError::Signing("IAM Credentials returned an invalid signature".to_string())
        })?;
        if signature.is_empty() || signature.len() > MAX_SIGNATURE_BYTES {
            return Err(SigningError::Signing(
                "IAM Credentials returned an invalid signature".to_string(),
            ));
        }
        Ok(signature)
    }

    async fn access_token(&self) -> Result<String, SigningError> {
        let mut cached = self.token.lock().await;
        if let Some(token) = cached.as_ref() {
            if Instant::now() < token.refresh_at {
                return Ok(token.value.clone());
            }
        }

        let response = self
            .client
            .get(self.metadata_token_url.clone())
            .header("Metadata-Flavor", "Google")
            .send()
            .await
            .map_err(|error| transport_error(error, "GCS metadata token request"))?;
        if response.status() != StatusCode::OK {
            return Err(status_error(
                response.status(),
                "GCS metadata token request",
            ));
        }
        let response: MetadataTokenResponse =
            bounded_json(response, "GCS metadata response").await?;
        if response.access_token.is_empty()
            || response.access_token.len() > MAX_ACCESS_TOKEN_BYTES
            || !response.token_type.eq_ignore_ascii_case("bearer")
            || response.expires_in == 0
        {
            return Err(SigningError::Signing(
                "GCS metadata server returned invalid token metadata".to_string(),
            ));
        }
        let refresh_after =
            Duration::from_secs(response.expires_in).saturating_sub(TOKEN_REFRESH_MARGIN);
        let refresh_at = Instant::now().checked_add(refresh_after).ok_or_else(|| {
            SigningError::Signing("GCS metadata server returned invalid token metadata".to_string())
        })?;
        let value = response.access_token;
        *cached = Some(CachedAccessToken {
            value: value.clone(),
            refresh_at,
        });
        Ok(value)
    }
}

#[derive(Serialize)]
struct SignBlobRequest {
    payload: String,
}

#[derive(Deserialize)]
struct SignBlobResponse {
    #[serde(rename = "signedBlob")]
    signed_blob: String,
}

#[derive(Deserialize)]
struct MetadataTokenResponse {
    access_token: String,
    expires_in: u64,
    token_type: String,
}

async fn bounded_json<T: DeserializeOwned>(
    response: reqwest::Response,
    context: &str,
) -> Result<T, SigningError> {
    if response
        .content_length()
        .is_some_and(|length| length > MAX_RESPONSE_BYTES as u64)
    {
        return Err(SigningError::Signing(format!(
            "{context} exceeded the response size limit"
        )));
    }
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| transport_error(error, context))?;
        if body.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            return Err(SigningError::Signing(format!(
                "{context} exceeded the response size limit"
            )));
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body)
        .map_err(|_| SigningError::Signing(format!("{context} was not valid JSON")))
}

// Report operation names only: URLs, credentials, and upstream bodies stay private.
fn transport_error(error: reqwest::Error, context: &str) -> SigningError {
    let message = format!("{context} failed");
    if super::http_error::is_transient_transport(&error) {
        SigningError::Transient(message)
    } else {
        SigningError::Signing(message)
    }
}

fn status_error(status: StatusCode, context: &str) -> SigningError {
    let message = format!("{context} returned HTTP {status}");
    if super::http_error::is_transient_status(status) {
        SigningError::Transient(message)
    } else if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        SigningError::Authorization(message)
    } else {
        SigningError::Signing(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_data_plane::gcs::GcsUrlBuilder;
    use axum::{
        body::Bytes,
        extract::{OriginalUri, State},
        http::{HeaderMap, Method},
        response::{IntoResponse, Response},
        Router,
    };
    use chrono::TimeZone;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    #[derive(Clone)]
    struct MockState {
        metadata_calls: Arc<AtomicUsize>,
        iam_calls: Arc<AtomicUsize>,
        observations: Arc<tokio::sync::Mutex<Vec<Observation>>>,
        metadata_status: StatusCode,
        iam_status: StatusCode,
    }

    struct Observation {
        method: Method,
        path: String,
        metadata_flavor: Option<String>,
        authorization: Option<String>,
        body: Vec<u8>,
    }

    async fn mock_google(
        State(state): State<MockState>,
        method: Method,
        OriginalUri(uri): OriginalUri,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        state.observations.lock().await.push(Observation {
            method: method.clone(),
            path: uri.path().to_string(),
            metadata_flavor: headers
                .get("metadata-flavor")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string),
            authorization: headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string),
            body: body.to_vec(),
        });
        if uri.path() == "/computeMetadata/v1/instance/service-accounts/default/token" {
            state.metadata_calls.fetch_add(1, Ordering::SeqCst);
            if state.metadata_status != StatusCode::OK {
                return (state.metadata_status, "sensitive-upstream-response").into_response();
            }
            return axum::Json(serde_json::json!({
                "access_token": "metadata-secret-token",
                "expires_in": 3600,
                "token_type": "Bearer",
            }))
            .into_response();
        }
        state.iam_calls.fetch_add(1, Ordering::SeqCst);
        if state.iam_status != StatusCode::OK {
            return (state.iam_status, "sensitive-upstream-response").into_response();
        }
        axum::Json(serde_json::json!({
            "signedBlob": BASE64.encode(b"remote-rsa-signature"),
        }))
        .into_response()
    }

    async fn mock_signer(iam_failure: bool) -> (GcsIamSigner, MockState) {
        mock_signer_status(
            StatusCode::OK,
            if iam_failure {
                StatusCode::INTERNAL_SERVER_ERROR
            } else {
                StatusCode::OK
            },
        )
        .await
    }

    async fn mock_signer_status(
        metadata_status: StatusCode,
        iam_status: StatusCode,
    ) -> (GcsIamSigner, MockState) {
        let state = MockState {
            metadata_calls: Arc::new(AtomicUsize::new(0)),
            iam_calls: Arc::new(AtomicUsize::new(0)),
            observations: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            metadata_status,
            iam_status,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new()
            .fallback(mock_google)
            .with_state(state.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let signer = GcsIamSigner::new(
            "Runtime@Athena-Test.IAM.GServiceAccount.Com",
            &format!("{origin}/computeMetadata/v1/instance/service-accounts/default/token"),
            &format!("{origin}/v1/projects/-/serviceAccounts/"),
        )
        .unwrap();
        (signer, state)
    }

    fn managed_state(signer: GcsIamSigner) -> super::super::DataPlaneState {
        let state = super::super::DataPlaneState::from_pairs(vec![
            ("MANAGED_ARTIFACT_STORE_PROVIDER".into(), "gcs".into()),
            ("MANAGED_ARTIFACT_STORE_GCS_BUCKET".into(), "test".into()),
            (
                "ATHENA_GCS_SIGNING_SERVICE_ACCOUNT".into(),
                signer.service_account_email().into(),
            ),
        ]);
        assert!(state.gcs_iam_signer.set(signer).is_ok());
        state
    }

    async fn read_control(
        state: &super::super::DataPlaneState,
    ) -> crate::managed_blob_read::ManagedJsonReadError {
        crate::managed_blob_read::read_managed_json_bounded(
            state,
            uuid::Uuid::nil(),
            &"ab".repeat(32),
            None,
            1024,
        )
        .await
        .unwrap_err()
    }

    #[tokio::test]
    async fn managed_reads_preserve_signing_failure_kind_from_both_remote_stages() {
        use crate::managed_blob_read::ManagedJsonReadError;
        for status in [
            StatusCode::REQUEST_TIMEOUT,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::INTERNAL_SERVER_ERROR,
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::UNAUTHORIZED,
            StatusCode::FORBIDDEN,
            StatusCode::BAD_REQUEST,
            StatusCode::NOT_FOUND,
            StatusCode::NOT_IMPLEMENTED,
        ] {
            for metadata_failure in [true, false] {
                let (signer, observations) = mock_signer_status(
                    if metadata_failure {
                        status
                    } else {
                        StatusCode::OK
                    },
                    if metadata_failure {
                        StatusCode::OK
                    } else {
                        status
                    },
                )
                .await;
                let error = read_control(&managed_state(signer)).await;
                let transient = matches!(status.as_u16(), 408 | 429 | 500 | 503);
                assert_eq!(
                    matches!(error, ManagedJsonReadError::Transient(_)),
                    transient,
                    "{status}: {error:?}"
                );
                if !transient {
                    assert!(
                        matches!(error, ManagedJsonReadError::Unavailable(_)),
                        "{error:?}"
                    );
                }
                assert_eq!(observations.metadata_calls.load(Ordering::SeqCst), 1);
                assert_eq!(
                    observations.iam_calls.load(Ordering::SeqCst),
                    usize::from(!metadata_failure)
                );
                assert!(!format!("{error:?}").contains("sensitive-upstream-response"));
            }
        }
    }

    #[tokio::test]
    async fn signing_outage_recovers_on_later_request_without_inner_retries() {
        use crate::managed_blob_read::{tests::storage, ManagedJsonReadError};
        let server = storage(vec![
            ("HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n", false),
            ("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{\"access_token\":\"secret\",\"expires_in\":3600,\"token_type\":\"Bearer\"}", false),
            ("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{\"signedBlob\":\"c2lnbmF0dXJl\"}", false),
        ]).await;
        let signer = GcsIamSigner::new(
            "runtime@test.iam.gserviceaccount.com",
            &server.url,
            &format!("{}/", server.url),
        )
        .unwrap();
        let state = managed_state(signer);
        assert!(matches!(
            read_control(&state).await,
            ManagedJsonReadError::Transient(_)
        ));
        assert_eq!(server.requests.load(Ordering::SeqCst), 1);
        let url = super::super::presigned_managed_internal_get_url(&state, "objects/test", 300)
            .await
            .unwrap();
        assert!(url.contains("X-Goog-Signature="));
        assert_eq!(server.requests.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn signing_transport_timeouts_remain_transient_through_managed_read() {
        use crate::managed_blob_read::{tests::storage, ManagedJsonReadError};
        for raw in [
            "",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n{\r\n",
        ] {
            let server = storage(vec![(raw, true)]).await;
            let signer = GcsIamSigner::new(
                "runtime@test.iam.gserviceaccount.com",
                &server.url,
                &format!("{}/", server.url),
            )
            .unwrap();
            let state = managed_state(signer);
            let task = tokio::spawn(async move { read_control(&state).await });
            tokio::time::timeout(Duration::from_secs(5), server.received.acquire())
                .await
                .unwrap()
                .unwrap()
                .forget();
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(9)).await;
            let error = tokio::time::timeout(Duration::from_secs(1), task)
                .await
                .unwrap()
                .unwrap();
            tokio::time::resume();
            assert!(
                matches!(error, ManagedJsonReadError::Transient(_)),
                "{error:?}"
            );
            assert_eq!(server.requests.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn malformed_signing_responses_remain_permanent() {
        use crate::managed_blob_read::{tests::storage, ManagedJsonReadError};
        for raw in [
            "HTTP/1.1 invalid\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n{",
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}",
        ] {
            let server = storage(vec![(raw, false)]).await;
            let signer = GcsIamSigner::new(
                "runtime@test.iam.gserviceaccount.com",
                &server.url,
                &format!("{}/", server.url),
            )
            .unwrap();
            assert!(matches!(
                read_control(&managed_state(signer)).await,
                ManagedJsonReadError::Unavailable(_)
            ));
            assert_eq!(server.requests.load(Ordering::SeqCst), 1);
        }
    }

    fn now() -> chrono::DateTime<chrono::Utc> {
        chrono::Utc.with_ymd_and_hms(2026, 8, 7, 12, 0, 0).unwrap()
    }

    #[tokio::test]
    async fn signs_all_gcs_operations_through_cached_metadata_identity() {
        let (signer, state) = mock_signer(false).await;
        assert_eq!(
            signer.service_account_email(),
            "runtime@athena-test.iam.gserviceaccount.com"
        );
        let builder = GcsUrlBuilder {
            bucket: "athena-artifacts".to_string(),
        };
        let get = builder
            .prepare_get(
                signer.service_account_email(),
                "objects/a",
                300,
                None,
                now(),
            )
            .unwrap();
        let put = builder
            .prepare_put(
                signer.service_account_email(),
                "objects/b",
                300,
                Some("application/json"),
                now(),
            )
            .unwrap();
        let delete = builder
            .prepare_delete(signer.service_account_email(), "objects/c", 300, now())
            .unwrap();
        let (copy, _) = builder
            .prepare_copy(
                signer.service_account_email(),
                "objects/a",
                "objects/d",
                300,
                None,
                now(),
            )
            .unwrap();
        let expected_payloads =
            [&get, &put, &delete, &copy].map(|request| BASE64.encode(request.string_to_sign()));

        for request in [get, put, delete, copy] {
            let signature = signer.sign(request.string_to_sign()).await.unwrap();
            let url = request.finish(&signature).unwrap();
            assert!(url.ends_with(&hex::encode(b"remote-rsa-signature")));
        }

        assert_eq!(state.metadata_calls.load(Ordering::SeqCst), 1);
        assert_eq!(state.iam_calls.load(Ordering::SeqCst), 4);
        let observations = state.observations.lock().await;
        let metadata = &observations[0];
        assert_eq!(metadata.method, Method::GET);
        assert_eq!(metadata.metadata_flavor.as_deref(), Some("Google"));
        assert!(metadata.authorization.is_none());
        for (observation, expected_payload) in observations[1..].iter().zip(expected_payloads) {
            assert_eq!(observation.method, Method::POST);
            assert_eq!(
                observation.path,
                "/v1/projects/-/serviceAccounts/runtime@athena-test.iam.gserviceaccount.com:signBlob"
            );
            assert_eq!(
                observation.authorization.as_deref(),
                Some("Bearer metadata-secret-token")
            );
            let body: serde_json::Value = serde_json::from_slice(&observation.body).unwrap();
            assert_eq!(body, serde_json::json!({ "payload": expected_payload }));
        }
    }

    #[tokio::test]
    async fn upstream_failures_do_not_echo_tokens_or_response_bodies() {
        let (signer, _) = mock_signer(true).await;
        let error = signer.sign(b"canonical-string-to-sign").await.unwrap_err();
        let message = error.to_string();
        assert!(message.contains("HTTP 500"));
        assert!(!message.contains("metadata-secret-token"));
        assert!(!message.contains("sensitive-upstream-response"));
    }

    #[test]
    fn credential_client_ignores_ambient_proxy_configuration() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "data_plane::gcs_iam::tests::credential_client_ignores_ambient_proxy_configuration_child",
                "--nocapture",
            ])
            .env("HTTP_PROXY", "http://127.0.0.1:1")
            .env("HTTPS_PROXY", "http://127.0.0.1:1")
            .env("ALL_PROXY", "http://127.0.0.1:1")
            .env("NO_PROXY", "")
            .env("http_proxy", "http://127.0.0.1:1")
            .env("https_proxy", "http://127.0.0.1:1")
            .env("all_proxy", "http://127.0.0.1:1")
            .env("no_proxy", "")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "proxy-isolated child failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
    }

    #[test]
    fn credential_client_ignores_ambient_proxy_configuration_child() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (signer, state) = mock_signer(false).await;
                let signature = signer.sign(b"canonical-string-to-sign").await.unwrap();
                assert_eq!(signature, b"remote-rsa-signature");
                assert_eq!(state.metadata_calls.load(Ordering::SeqCst), 1);
                assert_eq!(state.iam_calls.load(Ordering::SeqCst), 1);
            });
    }
}
