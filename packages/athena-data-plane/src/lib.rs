//! Rust data-plane blob-signing domain (in progress).
//!
//! Reproduces the presigned-URL surface of the Python data plane
//! (`blob_store.py` S3 sigv4 + GCS v4 signing, `artifact_access_service`
//! access resolution) so execution-output/artifact/code-bundle routes become
//! transport moves. Landed: key derivation; S3 SigV4 presigning proven by
//! the AWS vector and live MinIO; GCS V4 presigning with local key-file and
//! service-account key-file or IAM Credentials signing.

pub mod artifact_access;
pub mod config;
pub mod errors;
pub mod gcs;
pub mod keys;
pub mod s3;

pub use config::{BlobStoreConfig, GcsSigningConfig, StoreRole};
pub use errors::SigningError;
pub use gcs::{BlobSigner, GcsSigningRequest, GcsUrlBuilder, KeyFileSigner};
pub use keys::{
    code_bundle_key, code_bundle_upload_staging_key, managed_artifact_upload_staging_key,
    managed_blob_key,
};
pub use s3::{PresignedUrl, S3Signer};
