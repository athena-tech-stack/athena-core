use serde::{Deserialize, Serialize};

/// Authentication modes supported by inference connections.
///
/// Keep this type at construction boundaries so configuration and API inputs
/// cannot represent an authentication mode the runtime cannot execute.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InferenceConnectionAuthMode {
    None,
    Bearer,
    ApiKeyHeader,
}

impl InferenceConnectionAuthMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Bearer => "bearer",
            Self::ApiKeyHeader => "api_key_header",
        }
    }
}
