//! Object-key derivation, byte-for-byte matching the Python data plane
//! (`artifact_core_service.managed_blob_key`, `code_bundle_service.code_bundle_key`,
//! and `BlobStore._make_key`'s prefix join).

/// Lab-scoped managed-blob key for a content hash.
///
/// Mirrors `artifact_core_service.managed_blob_key`:
/// `labs/{lab_id}/sha256/{h[:2]}/{h[2:4]}/{h}`.
pub fn managed_blob_key(lab_id: &str, content_hash: &str) -> String {
    let (a, b) = hash_shards(content_hash);
    format!("labs/{lab_id}/sha256/{a}/{b}/{content_hash}")
}

/// Staging key for an in-flight managed-artifact upload.
pub fn managed_artifact_upload_staging_key(upload_id: &str) -> String {
    format!("artifact-uploads/{upload_id}/payload")
}

/// Lab-scoped code-bundle archive key.
///
/// Mirrors `code_bundle_service.code_bundle_key`:
/// `labs/{lab_id}/code-bundles/sha256/{h[:2]}/{h[2:4]}/{h}.tar.gz`.
pub fn code_bundle_key(lab_id: &str, content_hash: &str) -> String {
    let (a, b) = hash_shards(content_hash);
    format!("labs/{lab_id}/code-bundles/sha256/{a}/{b}/{content_hash}.tar.gz")
}

/// Staging key for an in-flight code-bundle upload.
///
/// Mirrors `code_bundle_service.code_bundle_upload_staging_key`:
/// `code-bundle-uploads/{upload_id}/payload.tar.gz`.
pub fn code_bundle_upload_staging_key(upload_id: &str) -> String {
    format!("code-bundle-uploads/{upload_id}/payload.tar.gz")
}

/// Join a store prefix and a domain key the way `BlobStore._make_key` does:
/// both sides are `strip("/")`-ed and joined with a single `/`; an empty prefix
/// yields the cleaned key unchanged.
pub fn make_object_key(prefix: &str, key: &str) -> String {
    let clean_prefix = prefix.trim_matches('/');
    let clean_key = key.trim_matches('/');
    if clean_prefix.is_empty() {
        clean_key.to_string()
    } else {
        format!("{clean_prefix}/{clean_key}")
    }
}

fn hash_shards(content_hash: &str) -> (&str, &str) {
    // Python slices `content_hash[:2]` / `content_hash[2:4]`; on shorter strings
    // Python returns whatever is available rather than panicking. Match that.
    let first = content_hash.get(0..2).unwrap_or(content_hash);
    let second = content_hash.get(2..4).unwrap_or("");
    (first, second)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_blob_key_matches_python_layout() {
        assert_eq!(
            managed_blob_key("11111111-2222-3333-4444-555555555555", "abcdef0123456789"),
            "labs/11111111-2222-3333-4444-555555555555/sha256/ab/cd/abcdef0123456789"
        );
    }

    #[test]
    fn code_bundle_key_matches_python_layout() {
        assert_eq!(
            code_bundle_key("lab-1", "abcdef0123456789"),
            "labs/lab-1/code-bundles/sha256/ab/cd/abcdef0123456789.tar.gz"
        );
    }

    #[test]
    fn staging_key_matches_python_layout() {
        assert_eq!(
            managed_artifact_upload_staging_key("upload-8"),
            "artifact-uploads/upload-8/payload"
        );
        assert_eq!(
            code_bundle_upload_staging_key("upload-9"),
            "code-bundle-uploads/upload-9/payload.tar.gz"
        );
    }

    #[test]
    fn make_object_key_joins_and_strips_like_make_key() {
        assert_eq!(
            make_object_key("artifacts", "labs/x/y"),
            "artifacts/labs/x/y"
        );
        assert_eq!(
            make_object_key("/artifacts/", "/labs/x/"),
            "artifacts/labs/x"
        );
        assert_eq!(make_object_key("", "labs/x"), "labs/x");
    }
}
