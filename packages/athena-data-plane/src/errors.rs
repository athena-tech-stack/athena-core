use thiserror::Error;

/// Errors raised while resolving config or generating presigned URLs.
#[derive(Debug, Clone, Error)]
pub enum SigningError {
    #[error("blob-store config error: {0}")]
    Config(String),
    #[error("invalid signing input: {0}")]
    Invalid(String),
    #[error("credential signing failed: {0}")]
    Signing(String),
    #[error("credential signing denied: {0}")]
    Authorization(String),
    #[error("credential signing temporarily unavailable: {0}")]
    Transient(String),
}
