//! Live MinIO round-trip for the S3 presigner. Gated on
//! `ATHENA_DATA_PLANE_MINIO_URL` (set by
//! scripts/test-data-plane-signing-isolated.sh); skips cleanly otherwise so
//! plain `cargo test --workspace` needs no Docker.

use athena_data_plane::S3Signer;
use chrono::Utc;

fn minio_url() -> Option<String> {
    match std::env::var("ATHENA_DATA_PLANE_MINIO_URL") {
        Ok(url) if !url.trim().is_empty() => Some(url),
        _ => {
            println!("skipped: ATHENA_DATA_PLANE_MINIO_URL not set");
            None
        }
    }
}

#[tokio::test]
async fn presigned_put_then_get_round_trip() {
    let Some(endpoint) = minio_url() else {
        return;
    };
    let client = reqwest::Client::new();
    let bucket = format!("athena-signing-test-{}", std::process::id());

    // Create the bucket with a presigned bucket-level PUT? Bucket creation
    // needs its own signed request: PUT on the bucket path with empty key.
    let signer = S3Signer {
        bucket: bucket.clone(),
        region: "us-east-1".to_string(),
        endpoint_url: Some(endpoint.clone()),
        access_key_id: "athena".to_string(),
        secret_access_key: "athena-secret".to_string(),
        session_token: None,
        force_path_style: true,
    };

    // Bucket creation via presigned PUT of the empty key path: presign_put
    // signs content-type, and MinIO accepts bucket creation with it.
    let create_bucket = signer
        .presign_put("", 300, None, Utc::now())
        .expect("bucket presign");
    // The empty key yields a trailing slash path (/bucket/); MinIO treats
    // PUT /bucket/ as CreateBucket.
    let response = client
        .put(&create_bucket.url)
        .header("content-type", "application/octet-stream")
        .send()
        .await
        .expect("bucket create request");
    assert!(
        response.status().is_success(),
        "bucket create failed: {} {}",
        response.status(),
        response.text().await.unwrap_or_default()
    );

    let body = b"athena-data-plane-live-roundtrip".to_vec();
    let key = "labs/l1/sha256/ab/cd/abcd1234";

    let put = signer
        .presign_put(key, 300, Some("application/octet-stream"), Utc::now())
        .expect("put presign");
    let response = client
        .put(&put.url)
        .header("content-type", "application/octet-stream")
        .body(body.clone())
        .send()
        .await
        .expect("upload");
    assert!(
        response.status().is_success(),
        "upload failed: {} {}",
        response.status(),
        response.text().await.unwrap_or_default()
    );

    let get = signer
        .presign_get(key, 300, Some("application/octet-stream"), Utc::now())
        .expect("get presign");
    let response = client.get(&get.url).send().await.expect("download");
    assert!(
        response.status().is_success(),
        "download failed: {}",
        response.status()
    );
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("application/octet-stream"),
        "response-content-type override must apply"
    );
    let fetched = response.bytes().await.expect("bytes");
    assert_eq!(fetched.as_ref(), body.as_slice());

    // Wrong-signature rejection: tamper with the signature.
    let tampered = format!("{}0", get.url);
    let response = client
        .get(&tampered)
        .send()
        .await
        .expect("tampered request");
    assert!(
        response.status().is_client_error(),
        "tampered signature must be rejected, got {}",
        response.status()
    );

    let create = signer
        .presign_create("immutable", 300, None, Utc::now())
        .unwrap();
    let upload = |bytes: &'static str, include_precondition: bool| {
        let mut request = client.put(&create.url).body(bytes);
        for (name, value) in &create.headers {
            if include_precondition || name != "if-none-match" {
                request = request.header(name, value);
            }
        }
        request.send()
    };
    assert!(upload("first", true).await.unwrap().status().is_success());
    assert_eq!(
        upload("replacement", true).await.unwrap().status(),
        reqwest::StatusCode::PRECONDITION_FAILED
    );
    assert!(upload("unsigned overwrite", false)
        .await
        .unwrap()
        .status()
        .is_client_error());
    let get = signer
        .presign_get("immutable", 300, None, Utc::now())
        .unwrap();
    assert_eq!(
        client
            .get(get.url)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap(),
        "first"
    );
}
