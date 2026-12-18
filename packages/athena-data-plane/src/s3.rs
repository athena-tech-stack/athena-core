//! S3 SigV4 presigned URLs using the public endpoint for browser-facing requests.
//!
//! GET response overrides are signed query parameters; PUT uploads must send
//! the signed headers returned with the URL.

use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use sha2::{Digest, Sha256};
use url::Url;

use crate::errors::SigningError;

type HmacSha256 = Hmac<Sha256>;

/// SigV4 "URI encode" set: everything except unreserved characters.
/// (RFC 3986 unreserved: ALPHA / DIGIT / "-" / "." / "_" / "~".)
pub(crate) const SIGV4_ENCODE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

#[derive(Debug, Clone)]
pub struct S3Signer {
    pub bucket: String,
    pub region: String,
    /// Public endpoint for browser-facing URLs; defaults to the AWS regional endpoint.
    pub endpoint_url: Option<String>,
    pub access_key_id: String,
    pub secret_access_key: String,
    /// STS session token (X-Amz-Security-Token, part of the signed query)
    /// for temporary credentials from external provider connections.
    pub session_token: Option<String>,
    pub force_path_style: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PresignedUrl {
    pub url: String,
    /// Headers the caller must send with the request (signed headers beyond
    /// `host`). Empty for GET; `Content-Type` for PUT.
    pub headers: Vec<(String, String)>,
    pub expires_at: DateTime<Utc>,
}

impl S3Signer {
    /// Presigned GET with `response-content-type` as a signed query parameter when requested.
    pub fn presign_get(
        &self,
        key: &str,
        expires_in_seconds: u64,
        response_content_type: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<PresignedUrl, SigningError> {
        self.presign_get_with_response_headers(
            key,
            expires_in_seconds,
            response_content_type,
            None,
            now,
        )
    }

    /// Presigned GET with optional response header overrides. Downloads use
    /// `response-content-disposition` so browsers can stream directly from
    /// object storage while retaining the user-visible artifact filename.
    pub fn presign_get_with_response_headers(
        &self,
        key: &str,
        expires_in_seconds: u64,
        response_content_type: Option<&str>,
        response_content_disposition: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<PresignedUrl, SigningError> {
        let mut extra_query: Vec<(String, String)> = Vec::new();
        if let Some(content_type) = response_content_type {
            extra_query.push((
                "response-content-type".to_string(),
                content_type.to_string(),
            ));
        }
        if let Some(content_disposition) = response_content_disposition {
            extra_query.push((
                "response-content-disposition".to_string(),
                content_disposition.to_string(),
            ));
        }
        let url = self.presign("GET", key, expires_in_seconds, &extra_query, &[], now)?;
        Ok(PresignedUrl {
            url,
            headers: Vec::new(),
            expires_at: now + chrono::Duration::seconds(expires_in_seconds as i64),
        })
    }

    /// Presigned PUT. The uploader must send the exact returned `Content-Type`
    /// signed header (default `application/octet-stream`).
    pub fn presign_put(
        &self,
        key: &str,
        expires_in_seconds: u64,
        content_type: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<PresignedUrl, SigningError> {
        let upload_content_type = content_type.unwrap_or("application/octet-stream");
        let signed_headers = [("content-type".to_string(), upload_content_type.to_string())];
        let url = self.presign("PUT", key, expires_in_seconds, &[], &signed_headers, now)?;
        Ok(PresignedUrl {
            url,
            headers: vec![("Content-Type".to_string(), upload_content_type.to_string())],
            expires_at: now + chrono::Duration::seconds(expires_in_seconds as i64),
        })
    }

    /// Create-only PUT. Signing the precondition prevents a holder from turning
    /// this capability into an overwrite by omitting the header.
    pub fn presign_create(
        &self,
        key: &str,
        expires_in_seconds: u64,
        content_type: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<PresignedUrl, SigningError> {
        let headers = vec![
            (
                "content-type".to_string(),
                content_type
                    .unwrap_or("application/octet-stream")
                    .to_string(),
            ),
            ("if-none-match".to_string(), "*".to_string()),
        ];
        let url = self.presign("PUT", key, expires_in_seconds, &[], &headers, now)?;
        Ok(PresignedUrl {
            url,
            headers,
            expires_at: now + chrono::Duration::seconds(expires_in_seconds as i64),
        })
    }

    /// Presigned DELETE (staging cleanup after promotion).
    pub fn presign_delete(
        &self,
        key: &str,
        expires_in_seconds: u64,
        now: DateTime<Utc>,
    ) -> Result<PresignedUrl, SigningError> {
        let url = self.presign("DELETE", key, expires_in_seconds, &[], &[], now)?;
        Ok(PresignedUrl {
            url,
            headers: Vec::new(),
            expires_at: now + chrono::Duration::seconds(expires_in_seconds as i64),
        })
    }

    /// Presigned CopyObject: a PUT to `dest_key` carrying the signed
    /// `x-amz-copy-source` header (the caller must send the same header).
    pub fn presign_copy(
        &self,
        source_key: &str,
        dest_key: &str,
        expires_in_seconds: u64,
        content_type: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<PresignedUrl, SigningError> {
        let copy_source = format!("/{}/{}", self.bucket, source_key.trim_start_matches('/'));
        let mut signed_headers = vec![("x-amz-copy-source".to_string(), copy_source.clone())];
        let mut response_headers = vec![("x-amz-copy-source".to_string(), copy_source)];
        if let Some(content_type) = content_type {
            signed_headers.push(("content-type".to_string(), content_type.to_string()));
            signed_headers.push((
                "x-amz-metadata-directive".to_string(),
                "REPLACE".to_string(),
            ));
            response_headers.push(("Content-Type".to_string(), content_type.to_string()));
            response_headers.push((
                "x-amz-metadata-directive".to_string(),
                "REPLACE".to_string(),
            ));
        }
        signed_headers.sort();
        let url = self.presign(
            "PUT",
            dest_key,
            expires_in_seconds,
            &[],
            &signed_headers,
            now,
        )?;
        Ok(PresignedUrl {
            url,
            headers: response_headers,
            expires_at: now + chrono::Duration::seconds(expires_in_seconds as i64),
        })
    }

    fn host_and_uri_path(&self, key: &str) -> Result<(String, String, String), SigningError> {
        let endpoint = match &self.endpoint_url {
            Some(endpoint) => endpoint.clone(),
            None => format!("https://s3.{}.amazonaws.com", self.region),
        };
        let parsed = Url::parse(&endpoint)
            .map_err(|error| SigningError::Config(format!("invalid endpoint URL: {error}")))?;
        let scheme = parsed.scheme().to_string();
        let host_only = parsed
            .host_str()
            .ok_or_else(|| SigningError::Config("endpoint URL has no host".to_string()))?
            .to_string();
        let host = match parsed.port() {
            Some(port) => format!("{host_only}:{port}"),
            None => host_only,
        };

        let encoded_key = key
            .split('/')
            .map(|segment| utf8_percent_encode(segment, SIGV4_ENCODE).to_string())
            .collect::<Vec<_>>()
            .join("/");

        if self.force_path_style {
            Ok((scheme, host, format!("/{}/{}", self.bucket, encoded_key)))
        } else {
            Ok((
                scheme,
                format!("{}.{host}", self.bucket),
                format!("/{encoded_key}"),
            ))
        }
    }

    fn presign(
        &self,
        method: &str,
        key: &str,
        expires_in_seconds: u64,
        extra_query: &[(String, String)],
        signed_headers_extra: &[(String, String)],
        now: DateTime<Utc>,
    ) -> Result<String, SigningError> {
        if expires_in_seconds == 0 || expires_in_seconds > 604_800 {
            return Err(SigningError::Invalid(format!(
                "expires_in_seconds must be in 1..=604800, got {expires_in_seconds}"
            )));
        }
        let (scheme, host, uri_path) = self.host_and_uri_path(key)?;

        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let datestamp = now.format("%Y%m%d").to_string();
        let scope = format!("{datestamp}/{}/s3/aws4_request", self.region);
        let credential = format!("{}/{scope}", self.access_key_id);

        // Signed headers: host plus any extras, sorted by name.
        let mut header_pairs: Vec<(String, String)> = vec![("host".to_string(), host.clone())];
        header_pairs.extend(signed_headers_extra.iter().cloned());
        header_pairs.sort();
        let signed_header_names = header_pairs
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>()
            .join(";");
        let canonical_headers: String = header_pairs
            .iter()
            .map(|(name, value)| format!("{name}:{}\n", value.trim()))
            .collect();

        // Query parameters: X-Amz-* auth params plus extras, sorted by
        // encoded name (all our names are ASCII so plain sort matches).
        let mut query: Vec<(String, String)> = vec![
            (
                "X-Amz-Algorithm".to_string(),
                "AWS4-HMAC-SHA256".to_string(),
            ),
            ("X-Amz-Credential".to_string(), credential),
            ("X-Amz-Date".to_string(), amz_date.clone()),
            ("X-Amz-Expires".to_string(), expires_in_seconds.to_string()),
            (
                "X-Amz-SignedHeaders".to_string(),
                signed_header_names.clone(),
            ),
        ];
        if let Some(token) = &self.session_token {
            query.push(("X-Amz-Security-Token".to_string(), token.clone()));
        }
        query.extend(extra_query.iter().cloned());
        query.sort();
        let canonical_query = query
            .iter()
            .map(|(name, value)| {
                format!(
                    "{}={}",
                    utf8_percent_encode(name, SIGV4_ENCODE),
                    utf8_percent_encode(value, SIGV4_ENCODE)
                )
            })
            .collect::<Vec<_>>()
            .join("&");

        let canonical_request = format!(
            "{method}\n{uri_path}\n{canonical_query}\n{canonical_headers}\n{signed_header_names}\nUNSIGNED-PAYLOAD"
        );
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            hex::encode(Sha256::digest(canonical_request.as_bytes()))
        );

        let signature = hex::encode(
            hmac_chain(
                self.secret_access_key.as_bytes(),
                &datestamp,
                &self.region,
                &string_to_sign,
            )
            .map_err(|_| SigningError::Signing("HMAC key initialization failed".to_string()))?,
        );

        Ok(format!(
            "{scheme}://{host}{uri_path}?{canonical_query}&X-Amz-Signature={signature}"
        ))
    }
}

fn hmac_chain(
    secret: &[u8],
    datestamp: &str,
    region: &str,
    string_to_sign: &str,
) -> Result<Vec<u8>, hmac::digest::InvalidLength> {
    let mut key = Vec::with_capacity(secret.len() + 4);
    key.extend_from_slice(b"AWS4");
    key.extend_from_slice(secret);
    let k_date = hmac_sha256(&key, datestamp.as_bytes())?;
    let k_region = hmac_sha256(&k_date, region.as_bytes())?;
    let k_service = hmac_sha256(&k_region, b"s3")?;
    let k_signing = hmac_sha256(&k_service, b"aws4_request")?;
    hmac_sha256(&k_signing, string_to_sign.as_bytes())
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Result<Vec<u8>, hmac::digest::InvalidLength> {
    let mut mac = HmacSha256::new_from_slice(key)?;
    mac.update(data);
    Ok(mac.finalize().into_bytes().to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    /// The official AWS SigV4 presigned-GET test vector
    /// (docs.aws.amazon.com "Authenticating Requests: Using Query
    /// Parameters"): examplebucket/test.txt, us-east-1, 86400s,
    /// 2013-05-24T00:00:00Z, virtual-hosted addressing.
    #[test]
    fn matches_official_aws_presign_test_vector() {
        let signer = S3Signer {
            bucket: "examplebucket".to_string(),
            region: "us-east-1".to_string(),
            endpoint_url: Some("https://s3.amazonaws.com".to_string()),
            access_key_id: "AKIAIOSFODNN7EXAMPLE".to_string(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            session_token: None,
            force_path_style: false,
        };
        let now = Utc.with_ymd_and_hms(2013, 5, 24, 0, 0, 0).unwrap();
        let presigned = signer.presign_get("test.txt", 86_400, None, now).unwrap();
        assert_eq!(
            presigned.url,
            "https://examplebucket.s3.amazonaws.com/test.txt\
             ?X-Amz-Algorithm=AWS4-HMAC-SHA256\
             &X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request\
             &X-Amz-Date=20130524T000000Z\
             &X-Amz-Expires=86400\
             &X-Amz-SignedHeaders=host\
             &X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
        );
        assert!(presigned.headers.is_empty());
    }

    #[test]
    fn path_style_minio_shape() {
        let signer = minio_signer();
        let now = Utc.with_ymd_and_hms(2026, 7, 6, 12, 0, 0).unwrap();
        let presigned = signer
            .presign_get(
                "labs/l1/sha256/ab/cd/abcd",
                900,
                Some("application/json"),
                now,
            )
            .unwrap();
        assert!(presigned
            .url
            .starts_with("http://localhost:9000/athena-dev/labs/l1/sha256/ab/cd/abcd?"));
        assert!(presigned
            .url
            .contains("response-content-type=application%2Fjson"));
        assert!(presigned.url.contains("X-Amz-SignedHeaders=host"));
        assert!(presigned.url.contains("X-Amz-Expires=900"));
    }

    #[test]
    fn get_signs_download_content_disposition() {
        let signer = minio_signer();
        let now = Utc.with_ymd_and_hms(2026, 7, 6, 12, 0, 0).unwrap();
        let presigned = signer
            .presign_get_with_response_headers(
                "labs/l1/result.json",
                900,
                Some("application/json"),
                Some("attachment; filename=\"result.json\""),
                now,
            )
            .unwrap();

        assert!(presigned
            .url
            .contains("response-content-disposition=attachment%3B%20filename%3D%22result.json%22"));
    }

    #[test]
    fn put_signs_content_type_header() {
        let signer = minio_signer();
        let now = Utc.with_ymd_and_hms(2026, 7, 6, 12, 0, 0).unwrap();
        let presigned = signer.presign_put("staging/x", 900, None, now).unwrap();
        assert!(presigned
            .url
            .contains("X-Amz-SignedHeaders=content-type%3Bhost"));
        assert_eq!(
            presigned.headers,
            vec![(
                "Content-Type".to_string(),
                "application/octet-stream".to_string()
            )]
        );
    }

    #[test]
    fn create_signs_the_overwrite_precondition() {
        let now = Utc.with_ymd_and_hms(2026, 7, 6, 12, 0, 0).unwrap();
        let signed = minio_signer()
            .presign_create("bundle", 900, None, now)
            .unwrap();
        assert!(signed
            .url
            .contains("X-Amz-SignedHeaders=content-type%3Bhost%3Bif-none-match"));
        assert!(signed
            .headers
            .contains(&("if-none-match".into(), "*".into())));
    }

    #[test]
    fn rejects_out_of_range_expiry() {
        let signer = minio_signer();
        let now = Utc.with_ymd_and_hms(2026, 7, 6, 12, 0, 0).unwrap();
        assert!(signer.presign_get("k", 0, None, now).is_err());
        assert!(signer.presign_get("k", 604_801, None, now).is_err());
    }

    fn minio_signer() -> S3Signer {
        S3Signer {
            bucket: "athena-dev".to_string(),
            region: "us-east-1".to_string(),
            endpoint_url: Some("http://localhost:9000".to_string()),
            access_key_id: "athena".to_string(),
            secret_access_key: "athena-secret".to_string(),
            session_token: None,
            force_path_style: true,
        }
    }
}
